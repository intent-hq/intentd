//! Workspace repository: insert + list, mapping rows ↔ [`Workspace`] (§9.2).

use intent_core::{
    now_iso, AgentId, CheckoutMode, ClientId, ContextLink, Error, PullRequestInfo,
    PullRequestWorkspace, Result, SetupScript, TokenUsage, Workspace, WorkspaceAttention,
    WorkspaceId, WorkspaceListFilter, WorkspaceStatus, CHIEF_WORKSPACE_ID,
};
use sqlx::sqlite::SqliteRow;
use sqlx::Row;
use std::collections::{HashMap, HashSet};

use crate::agent_repo::{
    delete_in_bounded_batches, fetch_agent_usage_rows, DELETE_CASCADE_BATCH,
    UNREAD_TOP_LEVEL_SESSION_INDEX, UNREAD_TOP_LEVEL_SESSION_PREDICATE,
};
use crate::event_repo::{CommittedEvents, EventSeq, NewEvent, SqliteEventTx};
use crate::{enum_from_db, enum_to_db, tags_from_db, tags_to_db, AgentUsageRow, Store};
use intent_core::Event;

#[cfg(test)]
tokio::task_local! {
    /// Test-only seam: entered just before the workspace desktop cleanup
    /// transaction, so a test can saturate the writer at exactly that step.
    pub(crate) static DESKTOP_CLEANUP_ENTRY: std::sync::Arc<intentd_test_support::PausePoint>;
}

pub(crate) const WORKSPACE_COLUMNS: &str = "id, title, branch, base_ref, base_commit_sha, status, \
    status_message, status_image_asset_id, attention, path, repository_path, repository_owner, \
    repository_name, worktree_path, scope, skip_worktree, is_remote, default_model, pr_number, \
    pr_url, pr_status, active_pull_request, pull_requests, context_links, archived, archived_at, \
    tags, created_at, updated_at, last_activity, token_usage, setup_script, checkout_mode, \
    browser_client_id, last_content_activity, retired_at, label, auto_archive_disabled, plain_folder, \
    work_done, parent_workspace_id";

// Shared with deletion query-cost regressions so they exercise the exact
// production statements, including their candidate-selection work.
pub(crate) const CLEAR_NOTE_PARENT_BATCH_SQL: &str =
    "UPDATE note SET parent_id = NULL WHERE rowid IN \
    (SELECT rowid FROM note WHERE workspace_id = ? AND parent_id IS NOT NULL LIMIT ?)";
pub(crate) const DELETE_NOTE_COMMENT_BATCH_SQL: &str = "DELETE FROM comment WHERE rowid IN \
    (SELECT rowid FROM comment WHERE workspace_id = ? AND note_id IS NOT NULL LIMIT ?)";
pub(crate) const DELETE_WORKSPACE_BROWSER_BATCH_SQL: &str =
    "DELETE FROM browser_tab WHERE rowid IN \
    (SELECT rowid FROM browser_tab WHERE workspace_id = ? LIMIT ?) RETURNING tab_id";
pub(crate) const DELETE_WORKSPACE_SQL: &str = "DELETE FROM workspace WHERE id = ?";

/// The SQL predicate that leaves out a machine's hidden home records
/// ([`intent_core::HOME_RECORD_PREFIX`]) on `workspace.id`: they are never
/// listed.
pub(crate) const NOT_HOME_RECORD: &str = "substr(id, 1, 9) <> '__home__:'";

/// Facts from the original Store deletion, never Services/cleanup completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepositoryWorkspaceDeleteDisposition {
    /// The original initial query proved absence before deletion work began.
    NoEffect,
    /// The original final commit and owned Store completion were acknowledged.
    Committed,
    /// The original attempt has not established either of those facts.
    Unknown,
}

/// Checkout-path fields of a workspace row used by `CheckoutReferenceGuard`
/// and ownership validation (`intent-hq/intent#6229`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceCheckoutReference {
    pub workspace_id: WorkspaceId,
    pub path: Option<String>,
    pub worktree_path: Option<String>,
    pub repository_path: Option<String>,
    pub checkout_mode: Option<CheckoutMode>,
    pub skip_worktree: bool,
    pub plain_folder: bool,
}

/// Snapshot of every persisted path that destructive workspace cleanup must
/// keep intact (other workspaces' rows across all lifecycle states, secondary
/// `workspace_git_root` entries, and plain-folder paths including tombstones).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkspaceCheckoutReferences {
    pub workspaces: Vec<WorkspaceCheckoutReference>,
    pub git_root_paths: Vec<(WorkspaceId, String)>,
    pub plain_folder_paths: Vec<String>,
}

/// A delete that started and did not finish; see [`Store::pending_deletes`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingDelete {
    Workspace(WorkspaceId),
    Agent {
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    },
}

/// Original result and independent Store-phase facts from the same operation.
/// A later ownership/worker error does not erase an already acknowledged commit.
#[derive(Debug)]
pub struct RepositoryWorkspaceDeleteOutcome {
    pub result: Result<()>,
    pub disposition: RepositoryWorkspaceDeleteDisposition,
}

/// SQL behind [`Store::clear_workspace_unread_if_all_seen`], extracted so the
/// monorepo#4190 plan-shape guard runs `EXPLAIN` on the exact production
/// statement (see `SESSION_MESSAGE_STATS_SQL` for the precedent).
pub(crate) fn clear_workspace_unread_if_all_seen_sql() -> String {
    format!(
        "UPDATE workspace SET attention='none' \
         WHERE id = ? AND attention = 'unread' \
           AND NOT EXISTS(\
               SELECT 1 FROM agent_session INDEXED BY {UNREAD_TOP_LEVEL_SESSION_INDEX} \
               WHERE workspace_id = workspace.id \
                 AND {UNREAD_TOP_LEVEL_SESSION_PREDICATE}\
           )"
    )
}

/// Timestamp-only projection for automatic workspace checks. Kept independent
/// of mutable workspace/PR bookkeeping and content payloads.
pub struct WorkspaceContentClock {
    pub created_at: String,
    pub last_content_activity: Option<String>,
}

struct HostWorkspaceAdmission<'a> {
    expected: &'a crate::RepositoryHostAuthoritySnapshot,
    token_hash: Option<&'a str>,
    admit: Box<dyn FnOnce() -> Result<()> + Send + 'a>,
}

impl Store {
    /// Read content clocks for distinct requested IDs in bounded SQL batches.
    ///
    /// # Errors
    /// Returns an internal error if the metadata query fails.
    pub async fn workspace_content_clocks(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<HashMap<WorkspaceId, WorkspaceContentClock>> {
        dispatch!(self, backend => backend.workspace_content_clocks(workspace_ids).await)
    }

    /// Requested workspaces whose known PRs are all finished: at least one PR
    /// snapshot exists on the workspace or its git roots, and every one of
    /// them (link status, active PR, discovered pools) is `Merged` or
    /// `Closed`. A link without a status or a malformed snapshot counts as
    /// unknown, so the workspace is not settled. An active PR monitor watches
    /// an open PR, so it also keeps the workspace unsettled. Read in bounded
    /// batches.
    ///
    /// # Errors
    /// Returns an internal error if the metadata query fails.
    pub async fn workspaces_with_settled_pull_requests(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<HashSet<WorkspaceId>> {
        dispatch!(self, backend => backend.workspaces_with_settled_pull_requests(workspace_ids).await)
    }

    /// Insert a workspace row. `activity` is derived and never persisted (§9.9).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if encoding workspace fields or the insert fails.
    pub async fn insert_workspace(&self, ws: &Workspace) -> Result<()> {
        dispatch!(self, backend => backend.insert_workspace(ws).await)
    }

    /// Insert a workspace row with the per-workspace `auto_commit_enabled`
    /// override seeded in the same INSERT (mirror-at-creation, spec Diagnosis
    /// §3b). Atomic: the row can never exist without its seed, so a created
    /// workspace never silently degrades to global-tracking semantics.
    /// `None` leaves the column NULL (resolves against the global at read
    /// time).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn insert_workspace_with_auto_commit(
        &self,
        ws: &Workspace,
        auto_commit: Option<bool>,
    ) -> Result<()> {
        dispatch!(self, backend => backend.insert_workspace_with_auto_commit(ws, auto_commit).await)
    }

    /// Insert from an original pre-workspace host admission. The durable facts
    /// are compared while authority writers are serialized; the synchronous
    /// callback admits the already-prepared insert after all pool waits.
    ///
    /// # Errors
    /// Refuses changed original authority or a retired caller/source callback.
    pub async fn insert_workspace_with_host_admission(
        &self,
        ws: &Workspace,
        auto_commit: Option<bool>,
        expected: &crate::RepositoryHostAuthoritySnapshot,
        token_hash: Option<&str>,
        admit: impl FnOnce() -> Result<()> + Send,
    ) -> Result<()> {
        dispatch!(self, backend => backend.insert_workspace_with_host_admission(ws, auto_commit, expected, token_hash, admit).await)
    }

    /// Fetch a single workspace by id, or `NotFound`.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn get_workspace(&self, id: &WorkspaceId) -> Result<Workspace> {
        dispatch!(self, backend => backend.get_workspace(id).await)
    }

    /// Every workspace whose `parent_workspace_id` names `parent` (§5.1
    /// "Workspace lineage"), oldest first, in any status. Home records and
    /// the Assistant workspace are never children.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_workspace_children(&self, parent: &WorkspaceId) -> Result<Vec<Workspace>> {
        dispatch!(self, backend => backend.list_workspace_children(parent).await)
    }

    /// Update an existing workspace, preserving `branch`, `id`, the
    /// guarded `last_activity` and archive lifecycle columns, or return
    /// `NotFound`. Returns the stored branch.
    /// `activity` is derived and never persisted (§9.9).
    ///
    /// Explicit branch changes use [`Self::update_workspace_with_branch`].
    /// `last_activity` is one exception to the full-row replace
    /// (monorepo#1585): it goes through the same monotonic guard as
    /// [`Self::bump_workspace_last_activity`] — the candidate writes only when
    /// it parses AND the stored value is NULL, unparseable, or strictly older.
    /// Otherwise the stored column holds, so a get → mutate → write flow whose
    /// read predated a concurrent bump can never silently revert it (the
    /// `attention` clobber shape fixed by #1481).
    ///
    /// The archive lifecycle is another exception: `archived` /
    /// `archived_at` are NEVER written here, and `status` holds whenever the
    /// row is archived or the candidate is `Archived`. Those columns move
    /// only through the scoped, fenced flips
    /// ([`Self::archive_workspace_detaching_guests`] /
    /// [`Self::unarchive_workspace_if_archived`]), so a full-row write from a
    /// snapshot read before a concurrent archive can never resurrect the
    /// workspace behind the archive's guest sweep (the `workspace.archive`
    /// fence relies on this — see `ArchiveFence` in `intent-services`).
    ///
    /// `label` is never written here either: it moves only through
    /// [`Self::set_workspace_label`], so a stale snapshot cannot revert it.
    /// Likewise `auto_archive_disabled` moves only through
    /// [`Self::set_workspace_auto_archive_disabled`].
    /// `plain_folder` is insert-only: no update path ever writes it (§5.1
    /// "Plain-folder workspaces"). So is `parent_workspace_id` (§5.1
    /// "Workspace lineage").
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn update_workspace(&self, ws: &Workspace) -> Result<String> {
        dispatch!(self, backend => backend.update_workspace(ws).await)
    }

    /// Update workspace fields and optionally apply an explicit branch edit.
    /// Returns the stored branch so responses cannot echo a stale snapshot.
    ///
    /// # Errors
    /// Returns `Error::NotFound` for a missing workspace or an error on database failure.
    pub async fn update_workspace_with_branch(
        &self,
        ws: &Workspace,
        branch: Option<&str>,
    ) -> Result<String> {
        dispatch!(self, backend => backend.update_workspace_with_branch(ws, branch).await)
    }

    /// Reconcile an observed branch without overwriting concurrent workspace edits.
    /// A renamed or switched branch is no longer eligible for automatic deletion.
    ///
    /// # Errors
    /// Returns an error if the database write fails.
    pub async fn reconcile_workspace_branch(
        &self,
        expected: &Workspace,
        branch: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.reconcile_workspace_branch(expected, branch).await)
    }

    /// Scoped PR-linkage write: set ONLY the PR columns (`pr_number`,
    /// `pr_url`, `pr_status`, `active_pull_request`, `pull_requests`) plus
    /// `updated_at` — never a full-row replace, so a PR refresh whose
    /// workspace read predates a concurrent mutation (archive, title edit,
    /// relink) can never clobber the other columns (same scoped-update
    /// discipline as [`Self::set_workspace_attention`] /
    /// [`Self::update_workspace_token_usage`]). The PR columns themselves are
    /// last-writer-wins by design — refreshes are idempotent against the
    /// forge and the next sweep converges. `NotFound` when the workspace
    /// does not exist.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn update_workspace_pr_linkage(&self, ws: &Workspace) -> Result<()> {
        dispatch!(self, backend => backend.update_workspace_pr_linkage(ws).await)
    }

    /// [`Self::update_workspace_pr_linkage`] rebased on the row at write
    /// time (intent-hq/intent#5654): inside ONE `BEGIN IMMEDIATE` write-pool
    /// transaction, read the stored `pull_requests`, hand it to the caller's
    /// synchronous `rebase` closure together with the entity about to be
    /// written, then perform the same scoped PR-columns `UPDATE` from the
    /// (possibly amended) entity. The REST-only PR refreshes build their
    /// list from a row read that predates the forge round trip, so a
    /// signal-bearing fold landing in between would otherwise be clobbered;
    /// the closure (intent-services owns the merge rule) re-derives the
    /// `is_in_merge_queue` carry against the current row instead. Same
    /// envelope and layering as [`Self::update_workspace_token_usage`];
    /// a malformed stored list decodes to `None` (the closure then keeps
    /// the entity's list). `NotFound` when the workspace does not exist.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn update_workspace_pr_linkage_rebased<F>(
        &self,
        ws: &mut Workspace,
        rebase: F,
    ) -> Result<()>
    where
        F: FnOnce(&mut Workspace, Option<Vec<PullRequestInfo>>),
    {
        dispatch!(self, backend => backend.update_workspace_pr_linkage_rebased(ws, rebase).await)
    }

    /// Project onto a workspace's persisted PR snapshots atomically
    /// (intent-hq/intent#5654, the cache-hit fold): inside ONE
    /// `BEGIN IMMEDIATE` write-pool transaction, read the stored
    /// `pull_requests` and `active_pull_request`, hand both to the caller's
    /// synchronous `project` closure, and — when it returns `true` — write
    /// back ONLY those two columns plus `updated_at`. The closure never
    /// sees a pre-read entity, so a REST refresh that committed between
    /// the caller's row lookup and this write is what gets projected onto,
    /// never rolled back; the linked scalars (`pr_number`, `pr_url`,
    /// `pr_status`) are untouched. Returns the written pair on a committed
    /// write, `None` when the closure declined. `NotFound` when the
    /// workspace does not exist.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails or a stored snapshot is malformed.
    pub async fn project_workspace_pr_snapshots<F>(
        &self,
        id: &WorkspaceId,
        updated_at: &str,
        project: F,
    ) -> Result<Option<(Option<Vec<PullRequestInfo>>, Option<PullRequestInfo>)>>
    where
        F: FnOnce(&mut Option<Vec<PullRequestInfo>>, &mut Option<PullRequestInfo>) -> bool,
    {
        dispatch!(self, backend => backend.project_workspace_pr_snapshots(id, updated_at, project).await)
    }

    /// Recompute-and-store a workspace's `token_usage` snapshot atomically
    /// (§5.23, monorepo#738): inside ONE write-pool transaction, read the
    /// per-session usage rows and the stored workspace `token_usage`, invoke
    /// the caller's synchronous `compute` closure with both, and — when it
    /// returns `Some(new_usage)` — perform a scoped
    /// `UPDATE workspace SET token_usage=?` (never a full-row replace, so a
    /// concurrent title/status update is never clobbered). Usage bookkeeping
    /// preserves activity timestamps: a background recount is not new work.
    /// Returns the written [`TokenUsage`] on a committed write, `None` when
    /// the closure declined. `NotFound` if the workspace row is absent.
    /// Layering: aggregation stays in intent-services via the closure; the
    /// store only supplies the transactional read→write envelope.
    ///
    /// Uses raw `BEGIN IMMEDIATE` (same pattern as `insert_events`):
    /// IMMEDIATE mode acquires the exclusive write lock upfront, avoiding the
    /// DEFERRED-mode lock-upgrade race (read → write inside one transaction)
    /// that intermittently fails with `SQLITE_BUSY` (code 5). With
    /// `max_connections=1` on the write pool, concurrent recomputes serialize
    /// at `pool.acquire()` instead.
    ///
    /// Trade-off: the in-transaction row read (`fetch_agent_usage_rows`) reads
    /// `agent_message` for sessions still on the per-message fallback (no
    /// snapshot/baseline token report), and that work happens while holding
    /// the daemon's sole write connection and the `SQLite` write lock. The
    /// report-backed skip keeps the common case cheap, and the fallback read
    /// projects each message's usage object in SQL and filters to
    /// usage-bearing rows off a partial index instead of materializing message
    /// bodies (monorepo#1571) — so what a workspace of long-history fallback
    /// sessions pays for is its usage-bearing rows, not its transcript bytes.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn update_workspace_token_usage<F>(
        &self,
        workspace_id: &WorkspaceId,
        compute: F,
    ) -> Result<Option<TokenUsage>>
    where
        F: FnOnce(&[AgentUsageRow], Option<&TokenUsage>) -> Option<TokenUsage>,
    {
        dispatch!(self, backend => backend.update_workspace_token_usage(workspace_id, compute).await)
    }

    /// Scoped, conditional attention write (monorepo#1481): set ONLY the
    /// `attention` column — plus `updated_at` when the caller intends an
    /// activity bump — guarded on the current value, so the write and the
    /// "did it change" decision are a single atomic statement and a
    /// concurrent mutation of any other column is never clobbered (same
    /// scoped-update discipline as [`Self::update_workspace_token_usage`]
    /// and [`Self::set_workspace_branch_auto_generated`]).
    ///
    /// `expected = Some(from)` writes only when the current attention equals
    /// `from` (markSeen's clear-only-when-unread; must differ from
    /// `attention` — debug-asserted — or the write degenerates to a
    /// same-value rewrite reported as a change); `None` writes whenever the
    /// current attention differs from `attention`. Returns whether a row was
    /// written (`true` ⇒ the value actually changed); `NotFound` when the
    /// workspace does not exist.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` when the workspace does not exist; `Error::Internal` if the update or presence check fails.
    pub async fn set_workspace_attention(
        &self,
        id: &WorkspaceId,
        attention: WorkspaceAttention,
        updated_at: Option<&str>,
        expected: Option<WorkspaceAttention>,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_workspace_attention(id, attention, updated_at, expected).await)
    }

    /// Atomic settle-clear of the stored `unread` flag (§5.1): set
    /// `attention = none` ONLY when the current value is `unread` AND the
    /// workspace has no unread top-level session — the derivation re-checked
    /// INSIDE the same guarded UPDATE (shared predicate with
    /// [`Store::workspace_has_unread_top_level_session`]), so a message that
    /// lands between a caller's probe and this write flips the NOT EXISTS
    /// and the clear declines instead of retiring a freshly-raised unread.
    /// Scoped to the attention column, `updated_at` untouched (acknowledging
    /// is not "activity", monorepo#1466). Returns whether a row was written
    /// (`true` ⇒ stored `unread` was cleared); a missing workspace reads as
    /// `false` — settle callers are best-effort and never need `NotFound`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn clear_workspace_unread_if_all_seen(&self, id: &WorkspaceId) -> Result<bool> {
        dispatch!(self, backend => backend.clear_workspace_unread_if_all_seen(id).await)
    }

    /// Scoped, conditional unarchive flip: set `status`/`archived`/
    /// `archived_at` (plus `updated_at`) back to Active ONLY when the row is
    /// currently archived, so the write and the "did this call flip it"
    /// decision are a single atomic statement — two concurrent unarchivers
    /// (or an unarchive racing a turn-start auto-unarchive) can both read
    /// `archived: true`, but exactly one write affects a row. Same
    /// scoped-update discipline as [`Self::set_workspace_attention`]. Returns
    /// whether a row was written (`true` ⇒ this call performed the flip);
    /// `NotFound` when the workspace does not exist.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn unarchive_workspace_if_archived(
        &self,
        id: &WorkspaceId,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.unarchive_workspace_if_archived(id, updated_at).await)
    }

    /// Scoped, monotonic `last_activity` write (monorepo#1580): set ONLY the
    /// `last_activity` column — never `updated_at`, never a full-row replace —
    /// and only when the supplied timestamp is strictly newer than the stored
    /// one (or the column is NULL / unparseable). Same scoped-update
    /// discipline as [`Self::set_workspace_attention`].
    ///
    /// Backs the debounced `lastActivity` derivation in intent-services so the
    /// persisted column tracks the derived value and cheap read paths
    /// (`list_workspaces_lite`, the `workspace.subscribe` seq-0 snapshot) serve
    /// a fresh timestamp after a restart.
    ///
    /// Comparison runs through `SQLite`'s `julianday()` rather than raw TEXT so
    /// timestamps of differing fractional-second precision order correctly
    /// (lexicographic `…:00Z` vs `…:00.5Z` compares backwards). A malformed
    /// `last_activity` parses to NULL and is treated as "older" (overwritten);
    /// a malformed input never writes. Returns whether a row was written;
    /// `NotFound` when the workspace does not exist.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn bump_workspace_last_activity(
        &self,
        id: &WorkspaceId,
        last_activity: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.bump_workspace_last_activity(id, last_activity).await)
    }

    /// Delete a workspace by id, or `NotFound`. Records a tombstone in
    /// `deleted_workspace_id` (same transaction as the row delete) so
    /// `workspace.create` never recycles the id for a later workspace (FE
    /// `recentlyDeletedWorkspaces` parity, persisted across restarts).
    /// Also removes the workspace's `draft` rows explicitly — `draft` has no
    /// workspace FK (opaque keys, PROTOCOL §5.16), so no cascade applies.
    /// The `browser_tab` rows and their process-local `displayed`
    /// overlay entries are removed together after each committed batch (see
    /// `browser_tab_repo`).
    ///
    /// Callers must stop the workspace's runtime writers before deletion.
    /// Histories and other growing children are swept in committed batches,
    /// releasing the writer between steps (intent-hq/intent#5337). Failure or
    /// cancellation can leave a live workspace with partially removed data;
    /// retry resumes cleanup. Only the final row delete and tombstone are
    /// atomic. Cleanup errors propagate without falling back to a cascade.
    /// A started browser batch or final transaction finishes its commit and
    /// overlay eviction even if the caller is cancelled.
    ///
    /// The final transaction uses whole-transaction retry to eliminate
    /// `SQLITE_BUSY` (code 5) lock-upgrade failures under concurrent load (STAB-7).
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn delete_workspace(&self, id: &WorkspaceId) -> Result<()> {
        dispatch!(self, backend => backend.delete_workspace(id).await)
    }

    /// Workspace and agent deletes that started and did not finish: on
    /// Postgres, a bounded delete stopped part-way (a crash, a failed batch)
    /// leaves its workspace or agent half-purged until it is deleted again,
    /// as `SQLite` does; re-issuing the full delete (service teardown
    /// included) finishes it. Always empty on `SQLite`, which keeps no record.
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the database read fails.
    pub async fn pending_deletes(&self) -> Result<Vec<PendingDelete>> {
        dispatch!(self, backend => backend.pending_deletes().await)
    }

    /// Test seam for the services startup sweep: `SQLite` records no delete,
    /// so a test adds the record a stopped Postgres delete would have left.
    /// [`Self::pending_deletes`] lists it while its workspace or agent row
    /// exists, as the Postgres record lives until its delete finishes.
    /// `SQLite` only.
    #[cfg(any(test, feature = "test-support"))]
    pub fn inject_pending_delete(&self, record: PendingDelete) {
        sqlite_only!(panic "inject_pending_delete", self, backend => backend.inject_pending_delete(record));
    }

    /// Run the same deletion once, retaining facts before projecting its result.
    ///
    /// `NoEffect` is only the original initial absent observation. A later
    /// zero-row delete may follow committed cleanup and remains `Unknown`.
    /// `Committed` describes the acknowledged final commit and owned Store
    /// completion, not earlier Services teardown or later filesystem cleanup.
    /// Cancellation yields no returned outcome; it never proves settlement.
    pub async fn delete_workspace_with_outcome(
        &self,
        id: &WorkspaceId,
    ) -> RepositoryWorkspaceDeleteOutcome {
        dispatch!(self, backend => backend.delete_workspace_with_outcome(id).await)
    }

    /// The folder of every plain-folder workspace the store knows (PROTOCOL
    /// §5.1 "Plain-folder workspaces"): live, archived and retired rows plus
    /// deleted ones remembered on their tombstone. Path-based cleanup sweeps
    /// never remove a directory overlapping one of these.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails; callers
    /// then skip the sweep (fail closed).
    pub async fn plain_folder_paths(&self) -> Result<Vec<String>> {
        dispatch!(self, backend => backend.plain_folder_paths().await)
    }

    /// Checkout-path references across all persisted workspaces (active,
    /// archived, and retired) excluding `excluding_id`, plus secondary
    /// `workspace_git_root` entries and plain-folder paths (including deleted
    /// tombstones). Used by destructive cleanup guards and create/update
    /// ownership checks (`intent-hq/intent#6229`).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database query fails; callers fail
    /// closed.
    pub async fn list_workspace_checkout_references(
        &self,
        excluding_id: Option<&WorkspaceId>,
    ) -> Result<WorkspaceCheckoutReferences> {
        dispatch!(
            self,
            backend => backend.list_workspace_checkout_references(excluding_id).await
        )
    }

    /// Whether a workspace id was ever used — a live row exists **or** a
    /// delete tombstone is recorded. `workspace.create` uses this to uniquify
    /// derived slug ids so a deleted workspace's id is never recycled.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn workspace_id_ever_used(&self, id: &WorkspaceId) -> Result<bool> {
        dispatch!(self, backend => backend.workspace_id_ever_used(id).await)
    }

    /// Record whether the workspace's branch was auto-generated by the daemon
    /// at create time (vs supplied by the caller). Read back by the
    /// `workspace.delete` cleanup guard: only an auto-generated branch is ever
    /// deleted with the worktree (TS `removeGitWorktree` parity). Store-only —
    /// the flag never appears on the wire, so it lives outside [`Workspace`].
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn set_workspace_branch_auto_generated(
        &self,
        id: &WorkspaceId,
        auto_generated: bool,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_workspace_branch_auto_generated(id, auto_generated).await)
    }

    /// Whether the workspace's branch was auto-generated at create time.
    /// `NotFound` when the workspace does not exist.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn workspace_branch_auto_generated(&self, id: &WorkspaceId) -> Result<bool> {
        dispatch!(self, backend => backend.workspace_branch_auto_generated(id).await)
    }

    /// Set the persisted per-workspace auto-commit override (spec Diagnosis
    /// §3b). Mirrored from the global `git.autoCommit` at create time and
    /// toggled via `workspace.setAutoCommit`. Store-only column — the value
    /// is surfaced through the dedicated getter RPC, not on [`Workspace`].
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn set_workspace_auto_commit(&self, id: &WorkspaceId, enabled: bool) -> Result<()> {
        dispatch!(self, backend => backend.set_workspace_auto_commit(id, enabled).await)
    }

    /// Scoped write of the Home workspace label (`workspace.update { label }`):
    /// `None` clears it. After insert this is the only writer of the column —
    /// `update_workspace` never touches it — so a stale [`Workspace`]
    /// snapshot passed to a full-row update cannot revert a newer label.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn set_workspace_label(&self, id: &WorkspaceId, label: Option<&str>) -> Result<()> {
        dispatch!(self, backend => backend.set_workspace_label(id, label).await)
    }

    /// Scoped write of the per-workspace auto-archive opt-out
    /// (`workspace.update { autoArchiveDisabled }`). After insert this is the
    /// only writer of the column — `update_workspace` never touches it — so a
    /// stale [`Workspace`] snapshot passed to a full-row update cannot revert
    /// a newer value.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn set_workspace_auto_archive_disabled(
        &self,
        id: &WorkspaceId,
        disabled: bool,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_workspace_auto_archive_disabled(id, disabled).await)
    }

    /// The persisted per-workspace auto-commit override. `Ok(None)` for
    /// pre-migration rows (NULL column) — the caller resolves NULL against
    /// the global `git.autoCommit` setting. `NotFound` when the workspace
    /// does not exist.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn workspace_auto_commit(&self, id: &WorkspaceId) -> Result<Option<bool>> {
        dispatch!(self, backend => backend.workspace_auto_commit(id).await)
    }

    /// Scoped write of the per-workspace browser-client pin (REV-2,
    /// `workspace.setBrowserClient`): `None` clears it. This setter is the
    /// only writer of the column after insert — `update_workspace` never
    /// touches it (like `auto_commit_enabled`), so a stale `Workspace`
    /// snapshot passed to a general update cannot revert a concurrent pin.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn set_workspace_browser_client(
        &self,
        id: &WorkspaceId,
        client_id: Option<&ClientId>,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_workspace_browser_client(id, client_id).await)
    }

    /// [`Store::set_workspace_browser_client`], appending `event` (the
    /// pin's `workspace:updated` delta) in the same transaction: the delta
    /// commits with the pin or not at all, so the event log's seq order is
    /// the pin's commit order across every writer of the tenant. Once
    /// committed, the event goes to `after_commit` ([`CommittedEvents`]).
    /// Returns the appended event and its seq.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist (nothing
    /// is written or handed off); `Error::Internal` if the database
    /// operation fails.
    pub async fn set_workspace_browser_client_with_event(
        &self,
        id: &WorkspaceId,
        client_id: Option<&ClientId>,
        event: &NewEvent,
        after_commit: std::sync::Arc<dyn CommittedEvents>,
    ) -> Result<(Event, EventSeq)> {
        dispatch!(self, backend => backend
            .set_workspace_browser_client_with_event(id, client_id, event, after_commit)
            .await)
    }

    /// The persisted per-workspace browser-client pin; `Ok(None)` when
    /// unpinned. `NotFound` when the workspace does not exist.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn workspace_browser_client(&self, id: &WorkspaceId) -> Result<Option<ClientId>> {
        dispatch!(self, backend => backend.workspace_browser_client(id).await)
    }

    /// List workspaces admitted by `filter`: archived rows only with
    /// `include_archived`, retired rows only with `include_retired`
    /// (`include_archived` alone never returns a retired row — retired is
    /// opt-in on every list surface, PROTOCOL §5.1). The seeded virtual
    /// [`CHIEF_WORKSPACE_ID`] row is always excluded — Chief is synthesized
    /// on read by the service layer and never surfaces via `workspace.list`
    /// (TS `findAll` parity, `workspace.repository.ts`).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_workspaces(&self, filter: WorkspaceListFilter) -> Result<Vec<Workspace>> {
        dispatch!(self, backend => backend.list_workspaces(filter).await)
    }

    /// One keyset page of [`Store::list_workspaces`] in `(created_at, id)`
    /// order: at most `limit` rows strictly after `after` (`(created_at,
    /// id)` of the previous page's last row), so the read costs O(page).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_workspaces_page(
        &self,
        filter: WorkspaceListFilter,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> Result<Vec<Workspace>> {
        dispatch!(self, backend => backend.list_workspaces_page(filter, after, limit).await)
    }

    /// The retired workspace a call is scoped to: `workspace_id` when that
    /// row is `Retired`, else the workspace of the agent session `agent_id`
    /// when it is `Retired`; `None` otherwise (including unknown ids). One
    /// indexed statement — the RPC read-only gate for retired workspaces.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn retired_workspace_for(
        &self,
        workspace_id: Option<&WorkspaceId>,
        agent_id: Option<&AgentId>,
    ) -> Result<Option<WorkspaceId>> {
        dispatch!(self, backend => backend.retired_workspace_for(workspace_id, agent_id).await)
    }

    /// Scoped, conditional retire flip (`workspace.retire`, PROTOCOL §5.1):
    /// set `status = Retired`, `retired_at`, `updated_at` and the purge
    /// `status_message` ([`intent_core::WORKSPACE_PURGED_STATUS_MESSAGE`],
    /// replacing the previous message) ONLY when the
    /// row is currently archived and not already retired. The caller runs
    /// the archive flip first for an Active workspace, so a retired row is
    /// always `archived = 1` (`archived_at` kept). Every other column —
    /// including the persisted checkout paths and branch — is untouched, and
    /// no other row is deleted. Returns whether this call performed the flip;
    /// `NotFound` when the workspace does not exist.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn retire_workspace_if_archived(
        &self,
        id: &WorkspaceId,
        retired_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.retire_workspace_if_archived(id, retired_at).await)
    }

    /// Scoped, conditional revive flip (PROTOCOL §5.1 "Revive"): flip a
    /// `Retired` row back to `Active` — clear `archived`, `archived_at` and
    /// `retired_at` — and record the fresh checkout's `branch` and
    /// `base_commit_sha`, ONLY when the row is currently retired. The purge
    /// `status_message` is cleared when it still equals
    /// [`intent_core::WORKSPACE_PURGED_STATUS_MESSAGE`]; a message changed
    /// since the retire is kept. Every other column is untouched. Returns whether this call performed the flip;
    /// `NotFound` when the workspace does not exist. Same archive-binding
    /// lifecycle bracket as [`Self::unarchive_workspace_if_archived`] (a
    /// retired row is always archived).
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn revive_workspace_if_retired(
        &self,
        id: &WorkspaceId,
        branch: &str,
        base_commit_sha: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.revive_workspace_if_retired(id, branch, base_commit_sha, updated_at).await)
    }

    /// [`Self::revive_workspace_if_retired`] that also leaves a one-time
    /// prompt notice pending on the workspace's agent sessions **in the same
    /// `BEGIN IMMEDIATE` transaction** as the flip: no reader can observe the
    /// revived (Active) row without the notices, and a crash can never commit
    /// one without the other. `notice` is `(metadata key, text, excluded
    /// session)`; every session of the workspace except the excluded one
    /// gets the key set. Nothing is written when the row is not retired.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the workspace does not exist; `Error::Internal` if the database operation fails.
    pub async fn revive_workspace_if_retired_with_notice(
        &self,
        id: &WorkspaceId,
        branch: &str,
        base_commit_sha: Option<&str>,
        updated_at: &str,
        notice: Option<(&str, &str, Option<&AgentId>)>,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.revive_workspace_if_retired_with_notice(id, branch, base_commit_sha, updated_at, notice).await)
    }

    /// The ids of the machine's hidden home records
    /// ([`intent_core::HOME_RECORD_PREFIX`]), for the executor's purge of
    /// records whose home is gone.
    ///
    /// # Errors
    /// Returns `Internal` on a database failure.
    pub async fn home_record_ids(&self) -> Result<Vec<WorkspaceId>> {
        dispatch!(self, backend => backend.home_record_ids().await)
    }

    /// Remove a machine's hidden home record and (by cascade) its rows,
    /// leaving no deletion marker: a record lives as long as its home
    /// checkout, and its id is never reused or transferred once removed.
    /// Any other id is refused.
    ///
    /// # Errors
    /// `InvalidParams` for an id that is not a home record; `Internal` on a
    /// database failure.
    pub async fn delete_home_record(&self, id: &WorkspaceId) -> Result<()> {
        dispatch!(self, backend => backend.delete_home_record(id).await)
    }

    /// Ordinary workspace keys for inherited host access, without hydrating
    /// rows or issuing a role lookup per workspace. Includes archived rows.
    ///
    /// # Errors
    /// Returns `Internal` on a database failure.
    pub async fn ordinary_workspace_ids(&self) -> Result<Vec<WorkspaceId>> {
        dispatch!(self, backend => backend.ordinary_workspace_ids().await)
    }

    /// Live (non-archived, non-remote) workspaces referencing a PR by URL —
    /// linked via `pr_url` or carrying a `pull_requests` pool entry with that
    /// URL — oldest first. Backs the passive `github.pulls.get` fold: the
    /// match runs in SQL (`json_each` over the pool column) so only the
    /// referencing rows are decoded, and compares `COLLATE NOCASE` because
    /// forge slugs are case-insensitive while persisted URLs may carry a
    /// client-supplied casing. The seeded virtual [`CHIEF_WORKSPACE_ID`]
    /// row is excluded like [`Self::list_workspaces`].
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_workspaces_referencing_pr_url(&self, url: &str) -> Result<Vec<Workspace>> {
        dispatch!(self, backend => backend.list_workspaces_referencing_pr_url(url).await)
    }

    /// Workspaces linked to the PR whose canonical key is `pr_key`
    /// (`workspace.findByPullRequest`, §5.1 "Pull request workspace lookup"),
    /// most recently linked first, ties by id ascending. Links are recorded
    /// by the migration 0161 triggers whenever a workspace or git root
    /// persists a changed PR snapshot. Archived rows are included; remote rows
    /// and the seeded virtual [`CHIEF_WORKSPACE_ID`] row never are. Reads only
    /// the four projected columns. `pr_key` must already be canonical — see
    /// `intent_core::pull_request_key`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_pull_request_workspaces(
        &self,
        pr_key: &str,
        include_retired: bool,
    ) -> Result<Vec<PullRequestWorkspace>> {
        dispatch!(self, backend => backend.list_pull_request_workspaces(pr_key, include_retired).await)
    }

    /// Every PR link recorded for the workspaces in `workspace_ids`
    /// (`ws.crossWorkspace.search({ pr })`), most recently linked first, ties
    /// by key then workspace id. The caller resolves which keys a reference
    /// names (`intent_core::PullRequestSelector`); this read uses the
    /// `workspace_id` index, so its cost tracks the scoped workspaces' links
    /// rather than the whole table. An empty scope reads nothing.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_pull_request_links_for_workspaces(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<Vec<PullRequestLink>> {
        dispatch!(self, backend => backend.list_pull_request_links_for_workspaces(workspace_ids).await)
    }
}

impl crate::SqliteStore {
    /// `SQLite` records no delete, so none is pending (see
    /// [`Store::pending_deletes`]).
    #[cfg(not(any(test, feature = "test-support")))]
    #[expect(clippy::unused_async, reason = "same signature as the Postgres store")]
    pub(crate) async fn pending_deletes(&self) -> Result<Vec<PendingDelete>> {
        Ok(Vec::new())
    }

    /// Test builds: the records [`Store::inject_pending_delete`] added for
    /// this database whose workspace or agent row still exists (a finished
    /// delete drops its Postgres record in its final transaction).
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) async fn pending_deletes(&self) -> Result<Vec<PendingDelete>> {
        let injected = injected_pending_deletes::for_store(self)?;
        let mut pending = Vec::with_capacity(injected.len());
        for record in injected {
            let exists = match &record {
                PendingDelete::Workspace(id) => self.get_workspace(id).await.map(|_| ()),
                PendingDelete::Agent { agent_id, .. } => self
                    .get_agent_session_with_transcript(agent_id)
                    .await
                    .map(|_| ()),
            };
            match exists {
                Ok(()) => pending.push(record),
                Err(Error::NotFound(_)) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(pending)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn inject_pending_delete(&self, record: PendingDelete) {
        injected_pending_deletes::push(self, record);
    }

    pub async fn workspace_content_clocks(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<HashMap<WorkspaceId, WorkspaceContentClock>> {
        let ids: Vec<_> = workspace_ids
            .iter()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let mut clocks = HashMap::with_capacity(ids.len());
        for batch in ids.chunks(400) {
            let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
                "SELECT id, created_at, last_content_activity FROM workspace WHERE id IN (",
            );
            let mut separated = query.separated(", ");
            for id in batch {
                separated.push_bind(&id.0);
            }
            separated.push_unseparated(")");
            let rows = query
                .build()
                .persistent(false)
                .fetch_all(&self.read_pool)
                .await
                .map_err(|e| {
                    Error::Internal(format!("workspace content clocks read failed: {e}"))
                })?;
            for row in rows {
                clocks.insert(
                    WorkspaceId(col(&row, "id")?),
                    WorkspaceContentClock {
                        created_at: col(&row, "created_at")?,
                        last_content_activity: col(&row, "last_content_activity")?,
                    },
                );
            }
        }
        Ok(clocks)
    }

    pub async fn workspaces_with_settled_pull_requests(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<HashSet<WorkspaceId>> {
        const SQL: &str = "WITH ids(id) AS (SELECT DISTINCT value FROM json_each(?1)), \
             pools(workspace_id, pool) AS ( \
               SELECT w.id, w.pull_requests FROM workspace w JOIN ids ON ids.id = w.id \
                 WHERE w.pull_requests IS NOT NULL \
               UNION ALL \
               SELECT r.workspace_id, r.pull_requests FROM workspace_git_root r \
                 JOIN ids ON ids.id = r.workspace_id WHERE r.pull_requests IS NOT NULL), \
             statuses(workspace_id, status) AS ( \
               SELECT w.id, w.pr_status FROM workspace w JOIN ids ON ids.id = w.id \
                 WHERE w.pr_status IS NOT NULL OR w.pr_url IS NOT NULL \
               UNION ALL \
               SELECT r.workspace_id, r.pr_status FROM workspace_git_root r \
                 JOIN ids ON ids.id = r.workspace_id \
                 WHERE r.pr_status IS NOT NULL OR r.pr_url IS NOT NULL \
               UNION ALL \
               SELECT m.workspace_id, NULL FROM pr_monitor m \
                 JOIN ids ON ids.id = m.workspace_id WHERE m.state = 'active' \
               UNION ALL \
               SELECT w.id, CASE WHEN json_valid(w.active_pull_request) \
                 THEN json_extract(w.active_pull_request, '$.status') END \
                 FROM workspace w JOIN ids ON ids.id = w.id \
                 WHERE w.active_pull_request IS NOT NULL \
               UNION ALL \
               SELECT p.workspace_id, CASE WHEN j.type = 'object' \
                 THEN json_extract(j.value, '$.status') END \
                 FROM pools p, json_each(CASE WHEN json_valid(p.pool) \
                   AND json_type(p.pool) = 'array' THEN p.pool ELSE '[null]' END) j) \
             SELECT workspace_id FROM statuses GROUP BY workspace_id \
             HAVING SUM(COALESCE(status IN ('Merged', 'Closed'), 0) = 0) = 0";
        let ids: Vec<&str> = workspace_ids
            .iter()
            .map(|id| id.0.as_str())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let mut settled = HashSet::new();
        for batch in ids.chunks(400) {
            let encoded = serde_json::to_string(batch)
                .map_err(|e| Error::Internal(format!("encode workspace ids failed: {e}")))?;
            let rows: Vec<String> = sqlx::query_scalar(SQL)
                .bind(encoded)
                .fetch_all(&self.read_pool)
                .await
                .map_err(|e| {
                    Error::Internal(format!("workspace settled pull requests read failed: {e}"))
                })?;
            settled.extend(rows.into_iter().map(WorkspaceId));
        }
        Ok(settled)
    }

    pub async fn insert_workspace(&self, ws: &Workspace) -> Result<()> {
        self.insert_workspace_with_auto_commit(ws, None).await
    }

    pub async fn insert_workspace_with_auto_commit(
        &self,
        ws: &Workspace,
        auto_commit: Option<bool>,
    ) -> Result<()> {
        self.insert_workspace_inner(ws, auto_commit, None).await
    }

    pub async fn insert_workspace_with_host_admission(
        &self,
        ws: &Workspace,
        auto_commit: Option<bool>,
        expected: &crate::RepositoryHostAuthoritySnapshot,
        token_hash: Option<&str>,
        admit: impl FnOnce() -> Result<()> + Send,
    ) -> Result<()> {
        self.insert_workspace_inner(
            ws,
            auto_commit,
            Some(HostWorkspaceAdmission {
                expected,
                token_hash,
                admit: Box::new(admit),
            }),
        )
        .await
    }

    async fn insert_workspace_inner(
        &self,
        ws: &Workspace,
        auto_commit: Option<bool>,
        admission: Option<HostWorkspaceAdmission<'_>>,
    ) -> Result<()> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let expected = admission.as_ref().map(|a| (a.expected, a.token_hash));
        if let Some((expected, token_hash)) = expected {
            let actual = self
                .repository_host_authority_snapshot(&expected.principal_id, token_hash)
                .await?;
            if actual != *expected {
                return Err(Error::Forbidden("Repository checkout unavailable".into()));
            }
        }
        let sql = format!(
            "INSERT INTO workspace ({WORKSPACE_COLUMNS}, auto_commit_enabled) VALUES \
             (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
        );
        let query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&ws.id.0)
            .bind(&ws.title)
            .bind(&ws.branch)
            .bind(&ws.base_ref)
            .bind(&ws.base_commit_sha)
            .bind(enum_to_db(&ws.status)?)
            .bind(&ws.status_message)
            .bind(&ws.status_image_asset_id)
            .bind(enum_to_db(&ws.attention)?)
            .bind(&ws.path)
            .bind(&ws.repository_path)
            .bind(&ws.repository_owner)
            .bind(&ws.repository_name)
            .bind(&ws.worktree_path)
            .bind(&ws.scope)
            .bind(i64::from(ws.skip_worktree))
            .bind(i64::from(ws.is_remote))
            .bind(&ws.default_model)
            .bind(ws.pr_number.map(u64::cast_signed))
            .bind(&ws.pr_url)
            .bind(pr_status_to_db(ws)?)
            .bind(active_pr_to_db(ws)?)
            .bind(pull_requests_to_db(ws)?)
            .bind(context_links_to_db(ws)?)
            .bind(i64::from(ws.archived))
            .bind(&ws.archived_at)
            .bind(tags_to_db(&ws.tags)?)
            .bind(&ws.created_at)
            .bind(&ws.updated_at)
            .bind(&ws.last_activity)
            .bind(token_usage_to_db(ws)?)
            .bind(setup_script_to_db(ws)?)
            .bind(checkout_mode_to_db(ws)?)
            .bind(ws.browser_client_id.as_ref().map(|c| c.0.clone()))
            .bind(&ws.last_content_activity)
            .bind(&ws.retired_at)
            .bind(&ws.label)
            .bind(i64::from(ws.auto_archive_disabled))
            .bind(i64::from(ws.plain_folder))
            .bind(i64::from(ws.work_done))
            .bind(ws.parent_workspace_id.as_ref().map(WorkspaceId::as_str))
            .bind(auto_commit.map(i64::from));
        lifecycle.begin(&[crate::RepositoryLifecycleKey::Workspace(ws.id.clone())])?;
        if let Some(admission) = admission {
            let mut connection =
                self.write_pool().acquire().await.map_err(|e| {
                    Error::Internal(format!("insert workspace connection failed: {e}"))
                })?;
            (admission.admit)()?;
            query
                .execute(&mut *connection)
                .await
                .map_err(|e| Error::Internal(format!("insert workspace failed: {e}")))?;
        } else {
            query
                .execute(self.write_pool())
                .await
                .map_err(|e| Error::Internal(format!("insert workspace failed: {e}")))?;
        }
        self.bump_auth_epoch();
        lifecycle.settle_after_retirement().await?;
        Ok(())
    }

    pub async fn list_workspace_children(&self, parent: &WorkspaceId) -> Result<Vec<Workspace>> {
        let sql = format!(
            "SELECT {WORKSPACE_COLUMNS} FROM workspace WHERE parent_workspace_id = ? \
             AND id <> ? AND {NOT_HOME_RECORD} ORDER BY created_at, rowid"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&parent.0)
            .bind(CHIEF_WORKSPACE_ID)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list workspace children failed: {e}")))?;
        rows.iter().map(map_workspace_row).collect()
    }

    pub async fn get_workspace(&self, id: &WorkspaceId) -> Result<Workspace> {
        let sql = format!("SELECT {WORKSPACE_COLUMNS} FROM workspace WHERE id = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get workspace failed: {e}")))?;
        match row {
            Some(r) => map_workspace_row(&r),
            None => Err(Error::NotFound(format!("workspace {id}"))),
        }
    }

    pub async fn update_workspace(&self, ws: &Workspace) -> Result<String> {
        self.update_workspace_with_branch(ws, None).await
    }

    pub async fn update_workspace_with_branch(
        &self,
        ws: &Workspace,
        branch: Option<&str>,
    ) -> Result<String> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let current = self.get_workspace(&ws.id).await?;
        if current.path != ws.path
            || current.repository_path != ws.repository_path
            || current.worktree_path != ws.worktree_path
            || current.scope != ws.scope
            || current.skip_worktree != ws.skip_worktree
            || current.is_remote != ws.is_remote
            || branch.is_some_and(|branch| current.branch != branch)
        {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::Workspace(ws.id.clone())])?;
        }
        let status = enum_to_db(&ws.status)?;
        let row = sqlx::query(
            "UPDATE workspace SET title=?, branch=COALESCE(?, branch), base_ref=?, base_commit_sha=?, \
             status=CASE WHEN archived = 1 OR ? = ? THEN status ELSE ? END, \
             status_message=?, status_image_asset_id=?, attention=?, path=?, repository_path=?, \
             repository_owner=?, repository_name=?, worktree_path=?, scope=?, skip_worktree=?, \
             is_remote=?, default_model=?, pr_number=?, pr_url=?, pr_status=?, \
             active_pull_request=?, pull_requests=?, context_links=?, \
             tags=?, created_at=?, updated_at=?, \
             last_activity=CASE WHEN julianday(?) IS NOT NULL \
               AND (last_activity IS NULL OR julianday(last_activity) IS NULL \
               OR julianday(last_activity) < julianday(?)) THEN ? ELSE last_activity END, \
             token_usage=?, setup_script=?, checkout_mode=?, work_done=? WHERE id=? RETURNING branch",
        )
        .bind(&ws.title)
        .bind(branch)
        .bind(&ws.base_ref)
        .bind(&ws.base_commit_sha)
        .bind(&status)
        .bind(enum_to_db(&WorkspaceStatus::Archived)?)
        .bind(&status)
        .bind(&ws.status_message)
        .bind(&ws.status_image_asset_id)
        .bind(enum_to_db(&ws.attention)?)
        .bind(&ws.path)
        .bind(&ws.repository_path)
        .bind(&ws.repository_owner)
        .bind(&ws.repository_name)
        .bind(&ws.worktree_path)
        .bind(&ws.scope)
        .bind(i64::from(ws.skip_worktree))
        .bind(i64::from(ws.is_remote))
        .bind(&ws.default_model)
        .bind(ws.pr_number.map(u64::cast_signed))
        .bind(&ws.pr_url)
        .bind(pr_status_to_db(ws)?)
        .bind(active_pr_to_db(ws)?)
        .bind(pull_requests_to_db(ws)?)
        .bind(context_links_to_db(ws)?)
        .bind(tags_to_db(&ws.tags)?)
        .bind(&ws.created_at)
        .bind(&ws.updated_at)
        .bind(&ws.last_activity)
        .bind(&ws.last_activity)
        .bind(&ws.last_activity)
        .bind(token_usage_to_db(ws)?)
        .bind(setup_script_to_db(ws)?)
        .bind(checkout_mode_to_db(ws)?)
        .bind(i64::from(ws.work_done))
        .bind(&ws.id.0)
        .fetch_optional(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("update workspace failed: {e}")))?;
        lifecycle.settle_after_retirement().await?;
        match row {
            Some(row) => col(&row, "branch"),
            None => Err(Error::NotFound(format!("workspace {}", ws.id))),
        }
    }

    pub async fn reconcile_workspace_branch(
        &self,
        expected: &Workspace,
        branch: &str,
    ) -> Result<bool> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let changes: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM workspace WHERE id=? AND branch=? AND branch<>? AND worktree_path IS ? AND repository_path IS ? AND is_remote=0)",
        ).bind(&expected.id.0).bind(&expected.branch).bind(branch)
            .bind(&expected.worktree_path).bind(&expected.repository_path)
            .fetch_one(self.read_pool()).await
            .map_err(|e| Error::Internal(format!("read branch binding failed: {e}")))?;
        if changes {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::Workspace(
                expected.id.clone(),
            )])?;
        }
        let result = sqlx::query(
            "UPDATE workspace SET branch = ?, branch_auto_generated = 0 \
             WHERE id = ? AND branch = ? AND branch <> ? \
             AND worktree_path IS ? AND repository_path IS ? AND is_remote = 0",
        )
        .bind(branch)
        .bind(&expected.id.0)
        .bind(&expected.branch)
        .bind(branch)
        .bind(&expected.worktree_path)
        .bind(&expected.repository_path)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("reconcile workspace branch failed: {e}")))?;
        lifecycle.settle_after_retirement().await?;
        Ok(result.rows_affected() != 0)
    }

    pub async fn update_workspace_pr_linkage(&self, ws: &Workspace) -> Result<()> {
        let res = pr_linkage_update(ws)?
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("update workspace pr linkage failed: {e}")))?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound(format!("workspace {}", ws.id)));
        }
        Ok(())
    }

    pub async fn update_workspace_pr_linkage_rebased<F>(
        &self,
        ws: &mut Workspace,
        rebase: F,
    ) -> Result<()>
    where
        F: FnOnce(&mut Workspace, Option<Vec<PullRequestInfo>>),
    {
        let mut conn = self.write_pool().acquire().await.map_err(|e| {
            Error::Internal(format!("update workspace pr linkage acquire failed: {e}"))
        })?;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .map_err(|e| {
                Error::Internal(format!("update workspace pr linkage begin failed: {e}"))
            })?;

        let body_result = async {
            let row = sqlx::query("SELECT pull_requests FROM workspace WHERE id = ?")
                .bind(&ws.id.0)
                .fetch_optional(&mut *conn)
                .await
                .map_err(|e| {
                    Error::Internal(format!("update workspace pr linkage read failed: {e}"))
                })?;
            let Some(row) = row else {
                return Err(Error::NotFound(format!("workspace {}", ws.id)));
            };
            let persisted = row
                .get::<Option<String>, _>("pull_requests")
                .and_then(|s| serde_json::from_str::<Vec<PullRequestInfo>>(&s).ok());
            rebase(ws, persisted);
            let res = pr_linkage_update(ws)?
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("update workspace pr linkage failed: {e}")))?;
            if res.rows_affected() == 0 {
                return Err(Error::NotFound(format!("workspace {}", ws.id)));
            }
            Ok(())
        }
        .await;

        crate::commit_with_rollback_guard(
            conn,
            body_result,
            "update workspace pr linkage commit failed",
        )
        .await
    }

    pub async fn project_workspace_pr_snapshots<F>(
        &self,
        id: &WorkspaceId,
        updated_at: &str,
        project: F,
    ) -> Result<Option<(Option<Vec<PullRequestInfo>>, Option<PullRequestInfo>)>>
    where
        F: FnOnce(&mut Option<Vec<PullRequestInfo>>, &mut Option<PullRequestInfo>) -> bool,
    {
        let mut conn = self.write_pool().acquire().await.map_err(|e| {
            Error::Internal(format!(
                "project workspace pr snapshots acquire failed: {e}"
            ))
        })?;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .map_err(|e| {
                Error::Internal(format!("project workspace pr snapshots begin failed: {e}"))
            })?;

        let body_result = async {
            let row = sqlx::query(
                "SELECT pull_requests, active_pull_request FROM workspace WHERE id = ?",
            )
            .bind(&id.0)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| {
                Error::Internal(format!("project workspace pr snapshots read failed: {e}"))
            })?;
            let Some(row) = row else {
                return Err(Error::NotFound(format!("workspace {id}")));
            };
            let mut pool = pull_requests_from_db(row.get::<Option<String>, _>("pull_requests"))?;
            let mut active =
                active_pr_from_db(row.get::<Option<String>, _>("active_pull_request"))?;
            if !project(&mut pool, &mut active) {
                return Ok(None);
            }
            let pool_json = pool
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| Error::Internal(format!("encode pull_requests failed: {e}")))?;
            let active_json = active
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| Error::Internal(format!("encode active_pull_request failed: {e}")))?;
            let res = sqlx::query(
                "UPDATE workspace SET pull_requests=?, active_pull_request=?, updated_at=? \
                 WHERE id=?",
            )
            .bind(pool_json)
            .bind(active_json)
            .bind(updated_at)
            .bind(&id.0)
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("project workspace pr snapshots failed: {e}")))?;
            if res.rows_affected() == 0 {
                return Err(Error::NotFound(format!("workspace {id}")));
            }
            Ok(Some((pool, active)))
        }
        .await;

        crate::commit_with_rollback_guard(
            conn,
            body_result,
            "project workspace pr snapshots commit failed",
        )
        .await
    }

    pub async fn update_workspace_token_usage<F>(
        &self,
        workspace_id: &WorkspaceId,
        compute: F,
    ) -> Result<Option<TokenUsage>>
    where
        F: FnOnce(&[AgentUsageRow], Option<&TokenUsage>) -> Option<TokenUsage>,
    {
        let mut conn =
            self.write_pool().acquire().await.map_err(|e| {
                Error::Internal(format!("token usage recompute acquire failed: {e}"))
            })?;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("token usage recompute begin failed: {e}")))?;

        let body_result = async {
            let row = sqlx::query("SELECT token_usage FROM workspace WHERE id = ?")
                .bind(&workspace_id.0)
                .fetch_optional(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("token usage recompute read failed: {e}")))?;
            let Some(row) = row else {
                return Err(Error::NotFound(format!("workspace {workspace_id}")));
            };
            // Best-effort decode: a malformed stored snapshot degrades to None so
            // the recompute writes a fresh one rather than failing.
            let current: Option<TokenUsage> = row
                .get::<Option<String>, _>("token_usage")
                .and_then(|s| serde_json::from_str(&s).ok());
            let usage_rows = fetch_agent_usage_rows(&mut conn, workspace_id).await?;
            let Some(new_usage) = compute(&usage_rows, current.as_ref()) else {
                return Ok(None);
            };
            let json = serde_json::to_string(&new_usage)
                .map_err(|e| Error::Internal(format!("encode token_usage failed: {e}")))?;
            let res = sqlx::query("UPDATE workspace SET token_usage=? WHERE id=?")
                .bind(json)
                .bind(&workspace_id.0)
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("token usage recompute write failed: {e}")))?;
            if res.rows_affected() == 0 {
                return Err(Error::NotFound(format!("workspace {workspace_id}")));
            }
            Ok(Some(new_usage))
        }
        .await;

        crate::commit_with_rollback_guard(conn, body_result, "token usage recompute commit failed")
            .await
    }

    pub async fn set_workspace_attention(
        &self,
        id: &WorkspaceId,
        attention: WorkspaceAttention,
        updated_at: Option<&str>,
        expected: Option<WorkspaceAttention>,
    ) -> Result<bool> {
        debug_assert!(
            expected.as_ref() != Some(&attention),
            "expected == attention degenerates to a same-value rewrite that \
             reports `changed = true`"
        );
        let target = enum_to_db(&attention)?;
        let guard = match &expected {
            Some(from) => enum_to_db(from)?,
            None => target.clone(),
        };
        let sql = match (updated_at.is_some(), expected.is_some()) {
            (true, true) => {
                "UPDATE workspace SET attention=?, updated_at=? WHERE id=? AND attention = ?"
            }
            (true, false) => {
                "UPDATE workspace SET attention=?, updated_at=? WHERE id=? AND attention <> ?"
            }
            (false, true) => "UPDATE workspace SET attention=? WHERE id=? AND attention = ?",
            (false, false) => "UPDATE workspace SET attention=? WHERE id=? AND attention <> ?",
        };
        let mut query = sqlx::query(sql).bind(&target);
        if let Some(ts) = updated_at {
            query = query.bind(ts);
        }
        let res = query
            .bind(&id.0)
            .bind(&guard)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("set attention failed: {e}")))?;
        if res.rows_affected() > 0 {
            return Ok(true);
        }
        // Zero rows: either the guard declined (no change) or the workspace
        // is missing — distinguish so callers keep NotFound semantics.
        let row = sqlx::query("SELECT EXISTS(SELECT 1 FROM workspace WHERE id = ?) AS present")
            .bind(&id.0)
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("set attention presence check failed: {e}")))?;
        if col::<i64>(&row, "present")? == 0 {
            return Err(Error::NotFound(format!("workspace {id}")));
        }
        Ok(false)
    }

    pub async fn clear_workspace_unread_if_all_seen(&self, id: &WorkspaceId) -> Result<bool> {
        let sql = clear_workspace_unread_if_all_seen_sql();
        let res = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("settle unread clear failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn unarchive_workspace_if_archived(
        &self,
        id: &WorkspaceId,
        updated_at: &str,
    ) -> Result<bool> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let archived: Option<bool> =
            sqlx::query_scalar("SELECT archived FROM workspace WHERE id=?")
                .bind(&id.0)
                .fetch_optional(self.read_pool())
                .await
                .map_err(|e| Error::Internal(format!("read archive binding failed: {e}")))?;
        if archived == Some(true) {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::Workspace(id.clone())])?;
        }
        let res = sqlx::query(
            "UPDATE workspace SET status=?, archived=0, archived_at=NULL, updated_at=? \
             WHERE id=? AND archived=1 AND status <> ?",
        )
        .bind(enum_to_db(&WorkspaceStatus::Active)?)
        .bind(updated_at)
        .bind(&id.0)
        .bind(enum_to_db(&WorkspaceStatus::Retired)?)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("conditional unarchive failed: {e}")))?;
        if res.rows_affected() > 0 {
            self.bump_auth_epoch();
            lifecycle.settle_after_retirement().await?;
            return Ok(true);
        }
        // Zero rows: either the row is already active (no flip) or the
        // workspace is missing — distinguish so callers keep NotFound
        // semantics.
        let row = sqlx::query("SELECT EXISTS(SELECT 1 FROM workspace WHERE id = ?) AS present")
            .bind(&id.0)
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| {
                Error::Internal(format!("conditional unarchive presence check failed: {e}"))
            })?;
        if col::<i64>(&row, "present")? == 0 {
            return Err(Error::NotFound(format!("workspace {id}")));
        }
        lifecycle.settle_after_retirement().await?;
        Ok(false)
    }

    pub async fn bump_workspace_last_activity(
        &self,
        id: &WorkspaceId,
        last_activity: &str,
    ) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE workspace SET last_activity=? WHERE id=? AND julianday(?) IS NOT NULL \
             AND (last_activity IS NULL OR julianday(last_activity) IS NULL \
             OR julianday(last_activity) < julianday(?))",
        )
        .bind(last_activity)
        .bind(&id.0)
        .bind(last_activity)
        .bind(last_activity)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("bump last_activity failed: {e}")))?;
        if res.rows_affected() > 0 {
            return Ok(true);
        }
        // Zero rows: either the monotonic guard declined (not newer) or the
        // workspace is missing — distinguish so callers keep NotFound semantics.
        let row = sqlx::query("SELECT EXISTS(SELECT 1 FROM workspace WHERE id = ?) AS present")
            .bind(&id.0)
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| {
                Error::Internal(format!("bump last_activity presence check failed: {e}"))
            })?;
        if col::<i64>(&row, "present")? == 0 {
            return Err(Error::NotFound(format!("workspace {id}")));
        }
        Ok(false)
    }

    pub async fn delete_workspace(&self, id: &WorkspaceId) -> Result<()> {
        self.delete_workspace_with_outcome(id).await.result
    }

    pub async fn delete_workspace_with_outcome(
        &self,
        id: &WorkspaceId,
    ) -> RepositoryWorkspaceDeleteOutcome {
        let mut disposition = RepositoryWorkspaceDeleteDisposition::Unknown;
        let committed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let result = self
            .delete_workspace_observed(id, &mut disposition, committed.clone())
            .await;
        if committed.load(std::sync::atomic::Ordering::Acquire) {
            disposition = RepositoryWorkspaceDeleteDisposition::Committed;
        }
        RepositoryWorkspaceDeleteOutcome {
            result,
            disposition,
        }
    }

    async fn delete_workspace_observed(
        &self,
        id: &WorkspaceId,
        disposition: &mut RepositoryWorkspaceDeleteDisposition,
        committed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<()> {
        // Hold through every bounded sweep and final commit/failure. All private
        // desktop producers use this same Store-level admission gate.
        // Wait before taking database-wide lifecycle serialization: another
        // deletion holding this guard needs that serialization for agent cleanup.
        let _desktop_deletion = self.desktop_writes.delete(id).await;
        let mut lifecycle = self.repository_lifecycle_write().await?;
        // In particular, a missing workspace must not delete opaque draft
        // keys. The final transaction also checks existence for racing deletes.
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM workspace WHERE id = ?)")
                .bind(&id.0)
                .fetch_one(self.read_pool())
                .await
                .map_err(|e| Error::Internal(format!("delete workspace check failed: {e}")))?;
        if !exists {
            *disposition = RepositoryWorkspaceDeleteDisposition::NoEffect;
            return Err(Error::NotFound(format!("workspace {id}")));
        }

        lifecycle.begin(&[crate::RepositoryLifecycleKey::Workspace(id.clone())])?;
        // Preserve the existing bounded sweep's writer interleaving and nested
        // agent deletion; the original barrier remains owned through completion.
        lifecycle.release_serialization();
        // With runtime writers stopped, drain recovery history once BEFORE
        // deleting sessions. Match this workspace's rows, including orphans,
        // but protect any live session owned by another workspace. A failed
        // or cancelled batch leaves the sessions intact; retry drains the
        // remainder before the internal session path skips recovery cleanup.
        delete_in_bounded_batches(
            self.write_pool(),
            "DELETE FROM interrupted_agent WHERE rowid IN \
             (SELECT rowid FROM interrupted_agent WHERE workspace_id = ?1 \
              AND NOT EXISTS (SELECT 1 FROM agent_session \
                              WHERE id = interrupted_agent.agent_id AND workspace_id != ?1) \
              LIMIT ?2)",
            &id.0,
            DELETE_CASCADE_BATCH,
        )
        .await?;

        // Runtime writers are stopped. Revoke/drain private desktop state once
        // before deleting any agent, just like the recovery sweep above. A
        // failure leaves all sessions intact; a later failure may revoke grants
        // early but cannot leave authority attached to a deleted agent.
        #[cfg(test)]
        if let Ok(barrier) = DESKTOP_CLEANUP_ENTRY.try_with(std::sync::Arc::clone) {
            barrier.pause().await;
        }
        // A busy or saturated writer retries the whole idempotent cleanup
        // transaction, so it cannot fail the delete half-way (intent-hq/intent#7705).
        crate::with_write_txn_retry(|| async {
            let mut desktop_tx =
                self.write_pool().begin().await.map_err(|e| {
                    Error::Internal(format!("begin workspace desktop cleanup: {e}"))
                })?;
            crate::desktop_repo::delete_desktop_scope(&mut desktop_tx, id, None).await?;
            desktop_tx
                .commit()
                .await
                .map_err(|e| Error::Internal(format!("commit workspace desktop cleanup: {e}")))
        })
        .await?;

        #[cfg(test)]
        {
            let barrier = self
                .desktop_delete_barrier
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if let Some(barrier) = barrier {
                barrier.pause().await;
            }
        }

        // IDs only: never hydrate sessions or their transcripts. Each session
        // uses the same bounded payload/message cleanup as agent.delete.
        while let Some(agent_id) = sqlx::query_scalar::<_, String>(
            "SELECT id FROM agent_session WHERE workspace_id = ? LIMIT 1",
        )
        .bind(&id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list workspace deletion agents failed: {e}")))?
        {
            self.delete_workspace_agent_session(id, &AgentId(agent_id))
                .await?;
            tokio::task::yield_now().await;
        }

        // These registries have no workspace FK. Sweep `script` rows directly
        // in detached batches so every committed batch bumps `auth_epoch`
        // immediately (if workspace deletion stalls or aborts before the final
        // workspace commit, MembershipGate must not retain stale script rows).
        loop {
            let store = self.clone();
            let id = id.clone();
            let removed = intent_core::spawn_detached(async move {
                let res = crate::with_write_txn_retry(|| async {
                    sqlx::query(
                        "DELETE FROM script WHERE rowid IN \
                         (SELECT rowid FROM script WHERE workspace_id = ?1 LIMIT ?2)",
                    )
                    .bind(&id.0)
                    .bind(DELETE_CASCADE_BATCH)
                    .execute(store.write_pool())
                    .await
                    .map_err(|e| Error::Internal(format!("batched script delete failed: {e}")))
                })
                .await;
                match res {
                    Ok(done) => {
                        let rows = done.rows_affected();
                        if rows > 0 {
                            store.bump_auth_epoch();
                        }
                        Ok::<_, Error>(rows)
                    }
                    Err(e) => {
                        // Bump defensively in case the statement committed before returning an error.
                        store.bump_auth_epoch();
                        Err(e)
                    }
                }
            })
            .await
            .map_err(|e| Error::Internal(format!("delete workspace script task failed: {e}")))??;
            if removed < DELETE_CASCADE_BATCH.unsigned_abs() {
                break;
            }
            tokio::task::yield_now().await;
        }
        // Retry keys must precede attachments (their FK is NO ACTION). A
        // foreign workspace's reference must block deletion, never be swept.
        for (table, predicate) in [
            (
                "attachment_idempotency_keys",
                "workspace_id = ?1 AND EXISTS (SELECT 1 FROM attachments \
                 WHERE id = attachment_id AND workspace_id = ?1)",
            ),
            ("attachments", "workspace_id = ?1"),
        ] {
            let sql = format!(
                "DELETE FROM {table} WHERE rowid IN \
                 (SELECT rowid FROM {table} WHERE {predicate} LIMIT ?2)"
            );
            delete_in_bounded_batches(self.write_pool(), &sql, &id.0, DELETE_CASCADE_BATCH).await?;
        }

        // A note's parent-clear trigger can otherwise update every child in
        // one statement. Clear the links first, then sweep its heavy children
        // before the notes themselves. All predicates remain workspace-scoped.
        delete_in_bounded_batches(
            self.write_pool(),
            CLEAR_NOTE_PARENT_BATCH_SQL,
            &id.0,
            DELETE_CASCADE_BATCH,
        )
        .await?;
        // Retired note paging rows (intent-hq/intent#7515) can greatly
        // outnumber notes until the post-startup cleanup drops their tables.
        // Remove them in bounded batches so no note batch cascades into them.
        self.delete_workspace_retired_note_paging(&id.0).await?;
        // Partial indexes contain only remaining parent links and note-bound
        // comments, so batches do not rescan processed notes or no-note rows.
        // Preserve comments with no note (no cascade before).
        delete_in_bounded_batches(
            self.write_pool(),
            DELETE_NOTE_COMMENT_BATCH_SQL,
            &id.0,
            DELETE_CASCADE_BATCH,
        )
        .await?;
        for table in [
            "note_version",
            "note_line_attribution",
            "note",
            "tracked_changes",
            "diffs",
            "delegation_group",
            "task_agent_link",
            "agent_metrics",
            "workspace_context_item",
            "workspace_git_root",
            "pull_request_workspace",
            "workspace_invite",
            "workspace_mcp_disabled_server",
            "draft",
        ] {
            let sql = format!(
                "DELETE FROM {table} WHERE rowid IN \
                 (SELECT rowid FROM {table} WHERE workspace_id = ? LIMIT ?)"
            );
            delete_in_bounded_batches(self.write_pool(), &sql, &id.0, DELETE_CASCADE_BATCH).await?;
        }

        // SQLite can commit RETURNING while fetch_all's caller is suspended.
        // Give each started batch independent ownership through eviction;
        // cancelling the caller detaches only that batch, not the whole sweep.
        loop {
            let store = self.clone();
            let id = id.clone();
            let deleted = intent_core::spawn_detached(async move {
                // Keep the writer until eviction so a subsequent writer also
                // observes the completed batch's overlay cleanup. Only the
                // acquire is retried (nothing has run yet), so a saturated
                // writer does not fail the sweep (intent-hq/intent#7705).
                let mut conn = crate::with_write_txn_retry(|| async {
                    store.write_pool().acquire().await.map_err(|e| {
                        Error::Internal(format!("delete workspace browser acquire failed: {e}"))
                    })
                })
                .await?;
                let tab_ids: Vec<String> = sqlx::query_scalar(DELETE_WORKSPACE_BROWSER_BATCH_SQL)
                    .bind(&id.0)
                    .bind(DELETE_CASCADE_BATCH)
                    .fetch_all(&mut *conn)
                    .await
                    .map_err(|e| {
                        Error::Internal(format!("delete workspace browser tabs failed: {e}"))
                    })?;
                store
                    .browser_tab_displayed
                    .forget_all(tab_ids.iter().map(String::as_str));
                Ok::<_, Error>(tab_ids.len())
            })
            .await
            .map_err(|e| Error::Internal(format!("delete workspace browser task failed: {e}")))??;
            if i64::try_from(deleted) != Ok(DELETE_CASCADE_BATCH) {
                break;
            }
            tokio::task::yield_now().await;
        }

        // The final commit can also remove late browser rows; its eviction
        // must survive cancellation at the commit boundary for the same reason.
        let store = self.clone();
        let id = id.clone();
        intent_core::spawn_detached(async move {
            let result = store.finish_workspace_delete(&id).await;
            if result.is_ok() {
                // Receipt only: the original commit and overlay eviction have
                // completed. Preserve this fact even if ticket settlement panics.
                committed.store(true, std::sync::atomic::Ordering::Release);
            }
            lifecycle.finish(result).await
        })
        .await
        .map_err(|e| Error::Internal(format!("delete workspace final task failed: {e}")))?
    }

    async fn finish_workspace_delete(&self, id: &WorkspaceId) -> Result<()> {
        let pool = self.write_pool();

        let tab_ids = crate::with_write_txn_retry(|| async {
            let mut tx = pool
                .begin()
                .await
                .map_err(|e| Error::Internal(format!("delete workspace tx failed: {e}")))?;
            // A newly created session after the pre-sweep must not silently
            // reintroduce a workspace-wide history cascade. Let callers retry
            // after fencing the writer that raced with deletion.
            let new_session: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM agent_session WHERE workspace_id = ?)",
            )
            .bind(&id.0)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| {
                Error::Internal(format!("check workspace deletion remainder failed: {e}"))
            })?;
            if new_session {
                return Err(Error::Internal(format!(
                    "workspace {id} gained an agent during deletion; retry cleanup"
                )));
            }
            let tab_ids = crate::browser_tab_repo::workspace_tab_ids(&mut tx, id).await?;
            // Child-table cleanup first (defensive ordering); on the NotFound
            // early-return below the rollback undoes it.
            sqlx::query("DELETE FROM draft WHERE workspace_id = ?")
                .bind(&id.0)
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("delete workspace drafts failed: {e}")))?;
            crate::desktop_repo::delete_desktop_scope(&mut tx, id, None).await?;
            sqlx::query("DELETE FROM settings WHERE key = ?")
                .bind(crate::settings_repo::agent_creation_preferences_key(id))
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("delete agent creation preferences: {e}")))?;
            // A plain-folder row's folder outlives the row on the tombstone
            // (migration 0178), read in the same transaction as the delete.
            let plain_folder_path: Option<String> = sqlx::query_scalar(
                "SELECT repository_path FROM workspace \
                 WHERE id = ? AND plain_folder = 1 AND repository_path != ''",
            )
            .bind(&id.0)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("read plain folder path failed: {e}")))?
            .flatten();
            // The workspace's home ends with it (node-link.md "Home final
            // stop"): its stop outlives the row, which cascades the home's.
            crate::home_stop_repo::retire_workspace_home(&mut tx, id, &now_iso(), true).await?;
            let res = sqlx::query(DELETE_WORKSPACE_SQL)
                .bind(&id.0)
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("delete workspace failed: {e}")))?;
            if res.rows_affected() == 0 {
                return Err(Error::NotFound(format!("workspace {id}")));
            }
            sqlx::query(
                "INSERT OR REPLACE INTO deleted_workspace_id (id, deleted_at, plain_folder_path) \
                 VALUES (?, ?, ?)",
            )
            .bind(&id.0)
            .bind(now_iso())
            .bind(plain_folder_path)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("record deleted workspace id failed: {e}")))?;
            let commit_res = tx
                .commit()
                .await
                .map_err(|e| Error::Internal(format!("delete workspace commit failed: {e}")));
            // Always bump inside the detached final task, even on an ambiguous commit error.
            self.bump_auth_epoch();
            commit_res?;
            Ok(tab_ids)
        })
        .await?;
        self.browser_tab_displayed
            .forget_all(tab_ids.iter().map(String::as_str));
        Ok(())
    }

    pub async fn plain_folder_paths(&self) -> Result<Vec<String>> {
        sqlx::query_scalar(
            "SELECT repository_path FROM workspace \
             WHERE plain_folder = 1 AND repository_path IS NOT NULL AND repository_path != '' \
             UNION SELECT plain_folder_path FROM deleted_workspace_id \
             WHERE plain_folder_path IS NOT NULL AND plain_folder_path != ''",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("plain folder paths lookup failed: {e}")))
    }

    pub async fn list_workspace_checkout_references(
        &self,
        excluding_id: Option<&WorkspaceId>,
    ) -> Result<WorkspaceCheckoutReferences> {
        let ws_rows = match excluding_id {
            Some(excluded) => {
                sqlx::query(
                    "SELECT id, path, worktree_path, repository_path, checkout_mode, \
                     skip_worktree, plain_folder FROM workspace WHERE id != ?",
                )
                .bind(&excluded.0)
                .fetch_all(self.read_pool())
                .await
            }
            None => {
                sqlx::query(
                    "SELECT id, path, worktree_path, repository_path, checkout_mode, \
                     skip_worktree, plain_folder FROM workspace",
                )
                .fetch_all(self.read_pool())
                .await
            }
        }
        .map_err(|e| {
            Error::Internal(format!("workspace checkout references lookup failed: {e}"))
        })?;

        let mut workspaces = Vec::with_capacity(ws_rows.len());
        for row in &ws_rows {
            let checkout_mode = col::<Option<String>>(row, "checkout_mode")?
                .map(|s| enum_from_db::<CheckoutMode>(&s))
                .transpose()?;
            workspaces.push(WorkspaceCheckoutReference {
                workspace_id: WorkspaceId(col(row, "id")?),
                path: col(row, "path")?,
                worktree_path: col(row, "worktree_path")?,
                repository_path: col(row, "repository_path")?,
                checkout_mode,
                skip_worktree: col::<i64>(row, "skip_worktree")? != 0,
                plain_folder: col::<i64>(row, "plain_folder")? != 0,
            });
        }

        let root_rows = match excluding_id {
            Some(excluded) => {
                sqlx::query(
                    "SELECT workspace_id, path FROM workspace_git_root \
                     WHERE workspace_id != ? AND path IS NOT NULL AND path != ''",
                )
                .bind(&excluded.0)
                .fetch_all(self.read_pool())
                .await
            }
            None => {
                sqlx::query(
                    "SELECT workspace_id, path FROM workspace_git_root \
                     WHERE path IS NOT NULL AND path != ''",
                )
                .fetch_all(self.read_pool())
                .await
            }
        }
        .map_err(|e| {
            Error::Internal(format!("workspace git root references lookup failed: {e}"))
        })?;

        let mut git_root_paths = Vec::with_capacity(root_rows.len());
        for row in &root_rows {
            git_root_paths.push((WorkspaceId(col(row, "workspace_id")?), col(row, "path")?));
        }

        let plain_folder_paths = self.plain_folder_paths().await?;
        Ok(WorkspaceCheckoutReferences {
            workspaces,
            git_root_paths,
            plain_folder_paths,
        })
    }

    pub async fn workspace_id_ever_used(&self, id: &WorkspaceId) -> Result<bool> {
        let row = sqlx::query(
            "SELECT EXISTS(SELECT 1 FROM workspace WHERE id = ?) \
             OR EXISTS(SELECT 1 FROM deleted_workspace_id WHERE id = ?) AS used",
        )
        .bind(&id.0)
        .bind(&id.0)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("workspace id lookup failed: {e}")))?;
        Ok(col::<i64>(&row, "used")? != 0)
    }

    pub async fn set_workspace_branch_auto_generated(
        &self,
        id: &WorkspaceId,
        auto_generated: bool,
    ) -> Result<()> {
        let res = sqlx::query("UPDATE workspace SET branch_auto_generated = ? WHERE id = ?")
            .bind(i64::from(auto_generated))
            .bind(&id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("set branch_auto_generated failed: {e}")))?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound(format!("workspace {id}")));
        }
        Ok(())
    }

    pub async fn workspace_branch_auto_generated(&self, id: &WorkspaceId) -> Result<bool> {
        let row = sqlx::query("SELECT branch_auto_generated FROM workspace WHERE id = ?")
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get branch_auto_generated failed: {e}")))?;
        match row {
            Some(r) => Ok(col::<i64>(&r, "branch_auto_generated")? != 0),
            None => Err(Error::NotFound(format!("workspace {id}"))),
        }
    }

    pub async fn set_workspace_auto_commit(&self, id: &WorkspaceId, enabled: bool) -> Result<()> {
        let res = sqlx::query("UPDATE workspace SET auto_commit_enabled = ? WHERE id = ?")
            .bind(i64::from(enabled))
            .bind(&id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("set auto_commit_enabled failed: {e}")))?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound(format!("workspace {id}")));
        }
        Ok(())
    }

    pub async fn set_workspace_label(&self, id: &WorkspaceId, label: Option<&str>) -> Result<()> {
        let res = sqlx::query("UPDATE workspace SET label = ? WHERE id = ?")
            .bind(label)
            .bind(&id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("set workspace label failed: {e}")))?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound(format!("workspace {id}")));
        }
        Ok(())
    }

    pub async fn set_workspace_auto_archive_disabled(
        &self,
        id: &WorkspaceId,
        disabled: bool,
    ) -> Result<()> {
        let res = sqlx::query("UPDATE workspace SET auto_archive_disabled = ? WHERE id = ?")
            .bind(i64::from(disabled))
            .bind(&id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| {
                Error::Internal(format!("set workspace auto-archive opt-out failed: {e}"))
            })?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound(format!("workspace {id}")));
        }
        Ok(())
    }

    pub async fn workspace_auto_commit(&self, id: &WorkspaceId) -> Result<Option<bool>> {
        let row = sqlx::query("SELECT auto_commit_enabled FROM workspace WHERE id = ?")
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get auto_commit_enabled failed: {e}")))?;
        match row {
            Some(r) => Ok(col::<Option<i64>>(&r, "auto_commit_enabled")?.map(|v| v != 0)),
            None => Err(Error::NotFound(format!("workspace {id}"))),
        }
    }

    pub async fn set_workspace_browser_client(
        &self,
        id: &WorkspaceId,
        client_id: Option<&ClientId>,
    ) -> Result<()> {
        let res = sqlx::query("UPDATE workspace SET browser_client_id = ? WHERE id = ?")
            .bind(client_id.map(|c| c.0.as_str()))
            .bind(&id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("set browser_client_id failed: {e}")))?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound(format!("workspace {id}")));
        }
        Ok(())
    }

    pub async fn set_workspace_browser_client_with_event(
        &self,
        id: &WorkspaceId,
        client_id: Option<&ClientId>,
        event: &NewEvent,
        after_commit: std::sync::Arc<dyn CommittedEvents>,
    ) -> Result<(Event, EventSeq)> {
        let mut tx = SqliteEventTx::begin(self).await?;
        let body = async {
            let res = sqlx::query("UPDATE workspace SET browser_client_id = ? WHERE id = ?")
                .bind(client_id.map(|c| c.0.as_str()))
                .bind(&id.0)
                .execute(tx.conn())
                .await
                .map_err(|e| Error::Internal(format!("set browser_client_id failed: {e}")))?;
            if res.rows_affected() == 0 {
                return Err(Error::NotFound(format!("workspace {id}")));
            }
            tx.append_event(event).await
        }
        .await;
        let (_, appended) = tx.finish(body, after_commit).await?;
        appended
            .into_iter()
            .next()
            .map(|(event, link)| (event, link.seq))
            .ok_or_else(|| Error::Internal("browser pin: no appended event".into()))
    }

    pub async fn workspace_browser_client(&self, id: &WorkspaceId) -> Result<Option<ClientId>> {
        let row = sqlx::query("SELECT browser_client_id FROM workspace WHERE id = ?")
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get browser_client_id failed: {e}")))?;
        match row {
            Some(r) => Ok(col::<Option<String>>(&r, "browser_client_id")?.map(ClientId)),
            None => Err(Error::NotFound(format!("workspace {id}"))),
        }
    }

    pub async fn list_workspaces(&self, filter: WorkspaceListFilter) -> Result<Vec<Workspace>> {
        let retired = enum_to_db(&WorkspaceStatus::Retired)?;
        // A retired row is also `archived = 1`, so the two predicates are
        // composed explicitly: retired rows pass only on `include_retired`,
        // other archived rows only on `include_archived`.
        let predicate = match (filter.include_archived, filter.include_retired) {
            (true, true) => "1 = 1 OR status = ?",
            (true, false) => "status <> ?",
            (false, true) => "archived = 0 OR status = ?",
            (false, false) => "archived = 0 AND status <> ?",
        };
        let sql = format!(
            "SELECT {WORKSPACE_COLUMNS} FROM workspace WHERE id <> ? AND {NOT_HOME_RECORD} \
             AND ({predicate}) ORDER BY created_at"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(CHIEF_WORKSPACE_ID)
            .bind(&retired)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list workspaces failed: {e}")))?;
        rows.iter().map(map_workspace_row).collect()
    }

    pub async fn list_workspaces_page(
        &self,
        filter: WorkspaceListFilter,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> Result<Vec<Workspace>> {
        let retired = enum_to_db(&WorkspaceStatus::Retired)?;
        let predicate = match (filter.include_archived, filter.include_retired) {
            (true, true) => "1 = 1 OR status = ?",
            (true, false) => "status <> ?",
            (false, true) => "archived = 0 OR status = ?",
            (false, false) => "archived = 0 AND status <> ?",
        };
        let keyset = if after.is_some() {
            " AND (created_at > ? OR (created_at = ? AND id > ?))"
        } else {
            ""
        };
        let sql = format!(
            "SELECT {WORKSPACE_COLUMNS} FROM workspace WHERE id <> ? AND {NOT_HOME_RECORD} \
             AND ({predicate}){keyset} ORDER BY created_at, id LIMIT ?"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(CHIEF_WORKSPACE_ID)
            .bind(&retired);
        if let Some((created_at, id)) = after {
            query = query.bind(created_at).bind(created_at).bind(id);
        }
        let rows = query
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list workspaces page failed: {e}")))?;
        rows.iter().map(map_workspace_row).collect()
    }

    pub async fn retired_workspace_for(
        &self,
        workspace_id: Option<&WorkspaceId>,
        agent_id: Option<&AgentId>,
    ) -> Result<Option<WorkspaceId>> {
        let id: Option<String> = sqlx::query_scalar(
            "SELECT w.id FROM workspace AS w WHERE w.status = ? AND (w.id = ? OR w.id = \
             (SELECT a.workspace_id FROM agent_session AS a WHERE a.id = ?)) LIMIT 1",
        )
        .bind(enum_to_db(&WorkspaceStatus::Retired)?)
        .bind(workspace_id.map(|w| w.0.as_str()))
        .bind(agent_id.map(|a| a.0.as_str()))
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("retired workspace lookup failed: {e}")))?;
        Ok(id.map(WorkspaceId))
    }

    pub async fn retire_workspace_if_archived(
        &self,
        id: &WorkspaceId,
        retired_at: &str,
    ) -> Result<bool> {
        let retired = enum_to_db(&WorkspaceStatus::Retired)?;
        let res = sqlx::query(
            "UPDATE workspace SET status=?, retired_at=?, updated_at=?, status_message=? \
             WHERE id=? AND archived=1 AND status <> ?",
        )
        .bind(&retired)
        .bind(retired_at)
        .bind(retired_at)
        .bind(intent_core::WORKSPACE_PURGED_STATUS_MESSAGE)
        .bind(&id.0)
        .bind(&retired)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("conditional retire failed: {e}")))?;
        if res.rows_affected() > 0 {
            self.bump_auth_epoch();
            return Ok(true);
        }
        let present: i64 =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM workspace WHERE id = ?)")
                .bind(&id.0)
                .fetch_one(self.read_pool())
                .await
                .map_err(|e| {
                    Error::Internal(format!("conditional retire presence check failed: {e}"))
                })?;
        if present == 0 {
            return Err(Error::NotFound(format!("workspace {id}")));
        }
        Ok(false)
    }

    pub async fn revive_workspace_if_retired(
        &self,
        id: &WorkspaceId,
        branch: &str,
        base_commit_sha: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        self.revive_workspace_if_retired_with_notice(id, branch, base_commit_sha, updated_at, None)
            .await
    }

    pub async fn revive_workspace_if_retired_with_notice(
        &self,
        id: &WorkspaceId,
        branch: &str,
        base_commit_sha: Option<&str>,
        updated_at: &str,
        notice: Option<(&str, &str, Option<&AgentId>)>,
    ) -> Result<bool> {
        let retired = enum_to_db(&WorkspaceStatus::Retired)?;
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let status: Option<String> = sqlx::query_scalar("SELECT status FROM workspace WHERE id=?")
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("read retired binding failed: {e}")))?;
        let Some(status) = status else {
            return Err(Error::NotFound(format!("workspace {id}")));
        };
        if status != retired {
            lifecycle.settle_after_retirement().await?;
            return Ok(false);
        }
        lifecycle.begin(&[crate::RepositoryLifecycleKey::Workspace(id.clone())])?;
        let mut conn = self
            .write_pool()
            .acquire()
            .await
            .map_err(|e| Error::Internal(format!("revive workspace acquire failed: {e}")))?;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("revive workspace begin failed: {e}")))?;
        let body: Result<bool> = async {
            let res = sqlx::query(
                "UPDATE workspace SET status=?, archived=0, archived_at=NULL, retired_at=NULL, \
                 branch=?, base_commit_sha=?, updated_at=?, \
                 status_message=CASE WHEN status_message=? THEN NULL ELSE status_message END \
                 WHERE id=? AND status=?",
            )
            .bind(enum_to_db(&WorkspaceStatus::Active)?)
            .bind(branch)
            .bind(base_commit_sha)
            .bind(updated_at)
            .bind(intent_core::WORKSPACE_PURGED_STATUS_MESSAGE)
            .bind(&id.0)
            .bind(&retired)
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("conditional revive failed: {e}")))?;
            if res.rows_affected() == 0 {
                return Ok(false);
            }
            if let Some((key, text, excluded)) = notice {
                sqlx::query(
                    "UPDATE agent_session SET \
                     metadata = json_set(\
                         CASE \
                             WHEN metadata IS NULL THEN '{}' \
                             WHEN json_type(metadata) = 'object' THEN metadata \
                             ELSE json_object('priorNonObjectMetadata', json(metadata)) \
                         END, \
                         '$.' || ?, ?) \
                     WHERE workspace_id = ? AND (? IS NULL OR id <> ?)",
                )
                .bind(key)
                .bind(text)
                .bind(&id.0)
                .bind(excluded.map(|a| a.0.as_str()))
                .bind(excluded.map(|a| a.0.as_str()))
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("revive pending notice write failed: {e}")))?;
            }
            // Mark any pending pre-revive WorkspaceRetired final stops as
            // post-revive so late node pushes land in a disposable sink rather
            // than recreating pre-purge refs over the revived checkout, while
            // keeping normal pre-retire drains targeting `repo_path`.
            sqlx::query(
                "UPDATE remote_final_stop SET repo_path = '', submodules = '[]' \
                 WHERE workspace_id = ? AND reason = ?",
            )
            .bind(&id.0)
            .bind(intent_core::remote_launch::FinalStopReason::WorkspaceRetired.as_str())
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("revive final-stop invalidation failed: {e}")))?;
            Ok(true)
        }
        .await;
        let result =
            crate::commit_with_rollback_guard(conn, body, "revive workspace commit failed").await;
        if !matches!(result, Ok(false)) {
            self.bump_auth_epoch();
        }
        let settled = lifecycle.settle_after_retirement().await;
        let flipped = result?;
        settled?;
        Ok(flipped)
    }

    pub async fn home_record_ids(&self) -> Result<Vec<WorkspaceId>> {
        let ids: Vec<String> =
            sqlx::query_scalar("SELECT id FROM workspace WHERE substr(id, 1, 9) = '__home__:'")
                .fetch_all(self.read_pool())
                .await
                .map_err(|e| Error::Internal(format!("home record ids failed: {e}")))?;
        Ok(ids.into_iter().map(WorkspaceId).collect())
    }

    pub async fn delete_home_record(&self, id: &WorkspaceId) -> Result<()> {
        if !id.is_home_record() {
            return Err(Error::InvalidParams(format!("{id} is not a home record")));
        }
        sqlx::query("DELETE FROM workspace WHERE id = ?")
            .bind(&id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("delete home record failed: {e}")))?;
        self.bump_auth_epoch();
        Ok(())
    }

    pub async fn ordinary_workspace_ids(&self) -> Result<Vec<WorkspaceId>> {
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT id FROM workspace WHERE id <> ? AND substr(id, 1, 9) <> '__home__:'",
        )
        .bind(CHIEF_WORKSPACE_ID)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("workspace keys failed: {e}")))?;
        Ok(ids.into_iter().map(WorkspaceId).collect())
    }

    pub async fn list_workspaces_referencing_pr_url(&self, url: &str) -> Result<Vec<Workspace>> {
        let sql = format!(
            "SELECT {WORKSPACE_COLUMNS} FROM workspace WHERE id <> ? AND {NOT_HOME_RECORD} \
             AND archived = 0 AND is_remote = 0 AND (pr_url = ? COLLATE NOCASE OR (pull_requests IS NOT NULL \
             AND json_valid(pull_requests) AND EXISTS (\
             SELECT 1 FROM json_each(workspace.pull_requests) AS je \
             WHERE je.value ->> '$.url' = ? COLLATE NOCASE))) ORDER BY created_at"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(CHIEF_WORKSPACE_ID)
            .bind(url)
            .bind(url)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| {
                Error::Internal(format!("list workspaces referencing pr url failed: {e}"))
            })?;
        rows.iter().map(map_workspace_row).collect()
    }

    pub async fn list_pull_request_workspaces(
        &self,
        pr_key: &str,
        include_retired: bool,
    ) -> Result<Vec<PullRequestWorkspace>> {
        let rows = sqlx::query(
            "SELECT w.id, w.title, w.archived, p.linked_at FROM pull_request_workspace AS p \
             JOIN workspace AS w ON w.id = p.workspace_id \
             WHERE p.pr_key = ? AND w.id <> ? AND substr(w.id, 1, 9) <> '__home__:' \
             AND w.is_remote = 0 \
             AND (? OR w.status <> ?) \
             ORDER BY p.linked_at DESC, w.id ASC",
        )
        .bind(pr_key)
        .bind(CHIEF_WORKSPACE_ID)
        .bind(include_retired)
        .bind(enum_to_db(&WorkspaceStatus::Retired)?)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list pull request workspaces failed: {e}")))?;
        rows.iter()
            .map(|row| {
                Ok(PullRequestWorkspace {
                    id: WorkspaceId(col(row, "id")?),
                    title: col(row, "title")?,
                    archived: col::<i64>(row, "archived")? != 0,
                    linked_at: col(row, "linked_at")?,
                })
            })
            .collect()
    }

    pub async fn list_pull_request_links_for_workspaces(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<Vec<PullRequestLink>> {
        if workspace_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids = serde_json::to_string(workspace_ids)
            .map_err(|e| Error::Internal(format!("encode workspace ids failed: {e}")))?;
        let rows = sqlx::query(
            "SELECT pr_key, workspace_id, linked_at FROM pull_request_workspace \
             WHERE workspace_id IN (SELECT value FROM json_each(?)) \
             ORDER BY linked_at DESC, pr_key ASC, workspace_id ASC",
        )
        .bind(ids)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list pull request links failed: {e}")))?;
        rows.iter()
            .map(|row| {
                Ok(PullRequestLink {
                    pr_key: col(row, "pr_key")?,
                    workspace_id: WorkspaceId(col(row, "workspace_id")?),
                    linked_at: col(row, "linked_at")?,
                })
            })
            .collect()
    }
}

/// One recorded PR <-> workspace link (migration 0161): the canonical
/// `<host>/<owner>/<repo>/pull/<number>` key, the linked workspace, and when
/// the link was first recorded (RFC 3339).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRequestLink {
    pub pr_key: String,
    pub workspace_id: WorkspaceId,
    pub linked_at: String,
}

fn col<'r, T>(row: &'r SqliteRow, name: &str) -> Result<T>
where
    T: sqlx::Decode<'r, sqlx::Sqlite> + sqlx::Type<sqlx::Sqlite>,
{
    row.try_get::<T, _>(name)
        .map_err(|e| Error::Internal(format!("column {name}: {e}")))
}

/// Encode the optional `pr_status` enum to its `PascalCase` DB word, or `None`.
pub(crate) fn pr_status_to_db(ws: &Workspace) -> Result<Option<String>> {
    ws.pr_status.map(|s| enum_to_db(&s)).transpose()
}

/// Encode the optional `active_pull_request` snapshot to a JSON TEXT column.
pub(crate) fn active_pr_to_db(ws: &Workspace) -> Result<Option<String>> {
    ws.active_pull_request
        .as_ref()
        .map(|pr| {
            serde_json::to_string(pr)
                .map_err(|e| Error::Internal(format!("encode active_pull_request failed: {e}")))
        })
        .transpose()
}

/// Decode the optional `active_pull_request` JSON TEXT column.
pub(crate) fn active_pr_from_db(s: Option<String>) -> Result<Option<PullRequestInfo>> {
    s.map(|json| {
        serde_json::from_str::<PullRequestInfo>(&json)
            .map_err(|e| Error::Internal(format!("decode active_pull_request failed: {e}")))
    })
    .transpose()
}

/// The scoped PR-columns `UPDATE` (PR columns + `updated_at`, never a
/// full-row replace) shared by [`Store::update_workspace_pr_linkage`] and
/// [`Store::update_workspace_pr_linkage_rebased`].
fn pr_linkage_update(
    ws: &Workspace,
) -> Result<sqlx::query::Query<'_, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>> {
    Ok(sqlx::query(
        "UPDATE workspace SET pr_number=?, pr_url=?, pr_status=?, \
         active_pull_request=?, pull_requests=?, updated_at=? WHERE id=?",
    )
    .bind(ws.pr_number.map(u64::cast_signed))
    .bind(&ws.pr_url)
    .bind(pr_status_to_db(ws)?)
    .bind(active_pr_to_db(ws)?)
    .bind(pull_requests_to_db(ws)?)
    .bind(&ws.updated_at)
    .bind(&ws.id.0))
}

/// Encode the optional `pull_requests` snapshot list to a JSON TEXT column.
pub(crate) fn pull_requests_to_db(ws: &Workspace) -> Result<Option<String>> {
    ws.pull_requests
        .as_ref()
        .map(|prs| {
            serde_json::to_string(prs)
                .map_err(|e| Error::Internal(format!("encode pull_requests failed: {e}")))
        })
        .transpose()
}

/// Decode the optional `pull_requests` JSON TEXT column.
pub(crate) fn pull_requests_from_db(s: Option<String>) -> Result<Option<Vec<PullRequestInfo>>> {
    s.map(|json| {
        serde_json::from_str::<Vec<PullRequestInfo>>(&json)
            .map_err(|e| Error::Internal(format!("decode pull_requests failed: {e}")))
    })
    .transpose()
}

/// Encode the optional `context_links` list to a JSON TEXT column (§5.1).
pub(crate) fn context_links_to_db(ws: &Workspace) -> Result<Option<String>> {
    ws.context_links
        .as_ref()
        .map(|links| {
            serde_json::to_string(links)
                .map_err(|e| Error::Internal(format!("encode context_links failed: {e}")))
        })
        .transpose()
}

/// Decode the optional `context_links` JSON TEXT column (§5.1).
pub(crate) fn context_links_from_db(s: Option<String>) -> Result<Option<Vec<ContextLink>>> {
    s.map(|json| {
        serde_json::from_str::<Vec<ContextLink>>(&json)
            .map_err(|e| Error::Internal(format!("decode context_links failed: {e}")))
    })
    .transpose()
}

/// Encode the optional `token_usage` snapshot to a JSON TEXT column (§5.23).
pub(crate) fn token_usage_to_db(ws: &Workspace) -> Result<Option<String>> {
    ws.token_usage
        .as_ref()
        .map(|tu| {
            serde_json::to_string(tu)
                .map_err(|e| Error::Internal(format!("encode token_usage failed: {e}")))
        })
        .transpose()
}

/// Decode the optional `token_usage` JSON TEXT column (§5.23).
pub(crate) fn token_usage_from_db(s: Option<String>) -> Result<Option<TokenUsage>> {
    s.map(|json| {
        serde_json::from_str::<TokenUsage>(&json)
            .map_err(|e| Error::Internal(format!("decode token_usage failed: {e}")))
    })
    .transpose()
}

/// Encode the optional `setup_script` record to a JSON TEXT column (§5.25).
pub(crate) fn setup_script_to_db(ws: &Workspace) -> Result<Option<String>> {
    ws.setup_script
        .as_ref()
        .map(|s| {
            serde_json::to_string(s)
                .map_err(|e| Error::Internal(format!("encode setup_script failed: {e}")))
        })
        .transpose()
}

/// Decode the optional `setup_script` JSON TEXT column (§5.25).
pub(crate) fn setup_script_from_db(s: Option<String>) -> Result<Option<SetupScript>> {
    s.map(|json| {
        serde_json::from_str::<SetupScript>(&json)
            .map_err(|e| Error::Internal(format!("decode setup_script failed: {e}")))
    })
    .transpose()
}

/// Encode the optional `checkout_mode` enum to a TEXT column (§5.1).
pub(crate) fn checkout_mode_to_db(ws: &Workspace) -> Result<Option<String>> {
    ws.checkout_mode.as_ref().map(enum_to_db).transpose()
}

fn map_workspace_row(row: &SqliteRow) -> Result<Workspace> {
    let pr_number: Option<i64> = col(row, "pr_number")?;
    let pr_status = col::<Option<String>>(row, "pr_status")?
        .map(|s| enum_from_db::<intent_core::PullRequestStatus>(&s))
        .transpose()?;
    let active_pull_request =
        active_pr_from_db(col::<Option<String>>(row, "active_pull_request")?)?;
    let pull_requests = pull_requests_from_db(col::<Option<String>>(row, "pull_requests")?)?;
    let context_links = context_links_from_db(col::<Option<String>>(row, "context_links")?)?;
    let token_usage = token_usage_from_db(col::<Option<String>>(row, "token_usage")?)?;
    let setup_script = setup_script_from_db(col::<Option<String>>(row, "setup_script")?)?;
    let checkout_mode = col::<Option<String>>(row, "checkout_mode")?
        .map(|s| enum_from_db::<CheckoutMode>(&s))
        .transpose()?;
    Ok(Workspace {
        id: WorkspaceId(col(row, "id")?),
        title: col(row, "title")?,
        branch: col(row, "branch")?,
        base_ref: col(row, "base_ref")?,
        base_commit_sha: col(row, "base_commit_sha")?,
        status: enum_from_db::<WorkspaceStatus>(&col::<String>(row, "status")?)?,
        status_message: col(row, "status_message")?,
        status_image_asset_id: col(row, "status_image_asset_id")?,
        attention: enum_from_db::<WorkspaceAttention>(&col::<String>(row, "attention")?)?,
        created_at: col(row, "created_at")?,
        updated_at: col(row, "updated_at")?,
        last_activity: col(row, "last_activity")?,
        last_content_activity: col(row, "last_content_activity")?,
        tags: tags_from_db(&col::<String>(row, "tags")?)?,
        path: col(row, "path")?,
        repository_path: col(row, "repository_path")?,
        repository_owner: col(row, "repository_owner")?,
        repository_name: col(row, "repository_name")?,
        worktree_path: col(row, "worktree_path")?,
        scope: col(row, "scope")?,
        skip_worktree: col::<i64>(row, "skip_worktree")? != 0,
        setup_script,
        is_remote: col::<i64>(row, "is_remote")? != 0,
        default_model: col(row, "default_model")?,
        pr_number: pr_number.map(i64::cast_unsigned),
        pr_url: col(row, "pr_url")?,
        pr_status,
        active_pull_request,
        pull_requests,
        context_links,
        archived: col::<i64>(row, "archived")? != 0,
        archived_at: col(row, "archived_at")?,
        retired_at: col(row, "retired_at")?,
        token_usage,
        checkout_mode,
        browser_client_id: col::<Option<String>>(row, "browser_client_id")?.map(ClientId),
        label: col(row, "label")?,
        auto_archive_disabled: col::<i64>(row, "auto_archive_disabled")? != 0,
        plain_folder: col::<i64>(row, "plain_folder")? != 0,
        work_done: col::<i64>(row, "work_done")? != 0,
        parent_workspace_id: col::<Option<String>>(row, "parent_workspace_id")?
            .map(WorkspaceId::from_string),
        // The remaining fields are never persisted: `activity` is derived
        // (§9.9), the emit-only fields (card aggregates, `displayStatus`, the
        // wait/script/background flags, `diskUsage`,
        // `pendingDeleteAt`, `membership`) are filled by intent-services, and
        // `pullRequestsTotal` by list-row slimming (intent-core). A new
        // persisted column must be read above;
        // `every_selected_column_is_read_by_the_row_mapper` enforces that.
        ..Default::default()
    })
}

#[cfg(test)]
mod row_mapper_tests {
    use super::WORKSPACE_COLUMNS;

    /// `map_workspace_row` ends in `..Default::default()`, so the compiler no
    /// longer forces it to read a new field. A column added to
    /// `WORKSPACE_COLUMNS` (written by INSERT, served by SELECT) but never
    /// read here would round-trip as the default; fail instead.
    #[test]
    fn every_selected_column_is_read_by_the_row_mapper() {
        let src = include_str!("workspace_repo.rs");
        let start = src
            .find("fn map_workspace_row(")
            .expect("map_workspace_row in workspace_repo.rs");
        let len = src[start..]
            .find("\n}\n")
            .expect("end of map_workspace_row");
        let body = &src[start..start + len];
        let missing: Vec<&str> = WORKSPACE_COLUMNS
            .split(',')
            .map(str::trim)
            .filter(|column| !body.contains(&format!("\"{column}\"")))
            .collect();
        assert!(
            missing.is_empty(),
            "WORKSPACE_COLUMNS lists columns map_workspace_row never reads: {missing:?}"
        );
    }

    #[tokio::test]
    async fn list_workspace_checkout_references_includes_active_archived_retired_git_roots_and_plain_tombstones(
    ) {
        use intent_core::{
            CheckoutMode, Workspace, WorkspaceGitRoot, WorkspaceId, WorkspaceStatus,
        };

        let store = crate::Store::open_in_memory().await.unwrap();
        let now = intent_core::now_iso();

        let make_ws =
            |id: &str, repo: &str, wt: Option<&str>, archived: bool, retired: bool| Workspace {
                id: WorkspaceId::from_string(id),
                title: id.into(),
                branch: "main".into(),
                status: if retired {
                    WorkspaceStatus::Deleted
                } else if archived {
                    WorkspaceStatus::Archived
                } else {
                    WorkspaceStatus::Active
                },
                created_at: now.clone(),
                updated_at: now.clone(),
                last_activity: Some(now.clone()),
                last_content_activity: Some(now.clone()),
                path: Some(wt.unwrap_or(repo).into()),
                repository_path: Some(repo.into()),
                worktree_path: wt.map(str::to_string),
                checkout_mode: Some(CheckoutMode::Direct),
                archived,
                archived_at: archived.then(|| now.clone()),
                retired_at: retired.then(|| now.clone()),
                ..Default::default()
            };

        let ws_target = make_ws(
            "ws-target",
            "/tmp/shared",
            Some("/tmp/shared"),
            false,
            false,
        );
        let ws_active = make_ws("ws-active", "/tmp/active-repo", None, false, false);
        let ws_archived = make_ws(
            "ws-archived",
            "/tmp/arch-repo",
            Some("/tmp/arch-wt"),
            true,
            false,
        );
        let ws_retired = make_ws(
            "ws-retired",
            "/tmp/ret-repo",
            Some("/tmp/ret-wt"),
            false,
            true,
        );
        for ws in [&ws_target, &ws_active, &ws_archived, &ws_retired] {
            store.insert_workspace(ws).await.unwrap();
        }
        let active_root: WorkspaceGitRoot = serde_json::from_value(serde_json::json!({
            "id": "gitroot-active",
            "workspaceId": ws_active.id,
            "path": "/tmp/active-extra-root",
            "source": "agent",
            "createdAt": now,
            "updatedAt": now,
        }))
        .unwrap();
        let target_root: WorkspaceGitRoot = serde_json::from_value(serde_json::json!({
            "id": "gitroot-target",
            "workspaceId": ws_target.id,
            "path": "/tmp/target-extra-root",
            "source": "agent",
            "createdAt": now,
            "updatedAt": now,
        }))
        .unwrap();
        store.upsert_workspace_git_root(&active_root).await.unwrap();
        store.upsert_workspace_git_root(&target_root).await.unwrap();
        let mut ws_plain = make_ws("ws-plain", "/tmp/plain-tombstone", None, false, false);
        ws_plain.plain_folder = true;
        ws_plain.branch = String::new();
        store.insert_workspace(&ws_plain).await.unwrap();
        store.delete_workspace(&ws_plain.id).await.unwrap();

        let refs = store
            .list_workspace_checkout_references(Some(&ws_target.id))
            .await
            .unwrap();
        let ids: Vec<&str> = refs
            .workspaces
            .iter()
            .map(|w| w.workspace_id.as_str())
            .collect();
        assert!(!ids.contains(&"ws-target"));
        assert!(ids.contains(&"ws-active"));
        assert!(ids.contains(&"ws-archived"));
        assert!(ids.contains(&"ws-retired"));
        assert!(refs
            .git_root_paths
            .iter()
            .any(|(_, p)| p == "/tmp/active-extra-root"));
        assert!(!refs
            .git_root_paths
            .iter()
            .any(|(_, p)| p == "/tmp/target-extra-root"));
        assert!(refs
            .plain_folder_paths
            .iter()
            .any(|p| p == "/tmp/plain-tombstone"));
    }
}

/// Records [`Store::inject_pending_delete`] added, per database. Kept off
/// `SqliteStore` so test-support builds keep its size (service futures that
/// hold a `Store` have stack budgets). Keyed by the database's lifecycle
/// domain, which every store handle of one database file shares; held
/// weakly, so a dropped database's records go with it.
#[cfg(any(test, feature = "test-support"))]
mod injected_pending_deletes {
    use std::sync::{Arc, Mutex, Weak};

    use intent_core::{Error, Result};

    use crate::repository_lifecycle::LifecycleDomain;
    use crate::PendingDelete;

    type Records = Vec<(Weak<LifecycleDomain>, PendingDelete)>;

    static RECORDS: Mutex<Records> = Mutex::new(Vec::new());

    fn domain(store: &crate::SqliteStore) -> &Arc<LifecycleDomain> {
        &store.repository_lifecycle
    }

    pub(super) fn push(store: &crate::SqliteStore, record: PendingDelete) {
        if let Ok(mut records) = RECORDS.lock() {
            records.retain(|(owner, _)| owner.strong_count() > 0);
            records.push((Arc::downgrade(domain(store)), record));
        }
    }

    pub(super) fn for_store(store: &crate::SqliteStore) -> Result<Vec<PendingDelete>> {
        let domain = domain(store);
        let records = RECORDS
            .lock()
            .map_err(|_| Error::Internal("injected pending deletes poisoned".into()))?;
        Ok(records
            .iter()
            .filter(|(owner, _)| std::ptr::eq(owner.as_ptr(), Arc::as_ptr(domain)))
            .map(|(_, record)| record.clone())
            .collect())
    }
}
