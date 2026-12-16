//! Note repository: insert + list, mapping rows ↔ [`Note`] (§9.2).

use std::collections::{BTreeMap, HashMap, HashSet};

use intent_core::{
    AgentId, ContentType, Error, Note, NoteId, NoteMetadata, NoteVisibility, Result,
    TaskListResult, TaskMetadata, TaskStatus, WorkspaceId, WorkspaceTask, WorkspaceTaskStats,
};
use sqlx::sqlite::SqliteRow;
use sqlx::Row;

use crate::{enum_from_db, enum_to_db, tags_from_db, tags_to_db, Store};

/// Result of [`Store::move_note_atomic`].
#[derive(Debug, Clone)]
pub enum MoveNoteAtomicOutcome {
    /// Target `parent_id` already matched the stored row; nothing was written.
    Unchanged(Note),
    /// The note's `parent_id` was updated inside the atomic transaction.
    Moved {
        note: Note,
        previous_parent_id: Option<NoteId>,
        notes_before: Vec<Note>,
    },
}

/// Decision returned by the mutation closure passed to
/// [`Store::update_note_metadata_atomic`].
#[derive(Debug, Clone)]
pub enum AtomicMetadataPlan<T> {
    /// No row change is needed; skip the UPDATE and return `T`.
    NoChange(T),
    /// Persist the mutated [`Note`] metadata inside the transaction and return `T`.
    Write(T),
}

/// Result of [`Store::update_note_metadata_atomic`].
#[derive(Debug, Clone)]
pub struct AtomicMetadataOutcome<T> {
    /// Target note after the transaction (with bumped `rev` when written).
    pub note: Note,
    /// Workspace notes snapshot read inside the serialized transaction,
    /// updated with `note` when written.
    pub all_notes: Vec<Note>,
    /// Whether the metadata UPDATE ran.
    pub written: bool,
    /// Payload returned by the mutation closure.
    pub value: T,
}

pub(crate) const NOTE_COLUMNS: &str =
    "id, workspace_id, title, content, content_type, tags, is_pinned, \
    is_archived, is_default, parent_id, visibility, task_json, created_at, rev, updated_at";

/// Serialize `metadata.task` for the `task_json` column, stripping the
/// computed `unmet_depends_on` projection so it is never persisted
/// (monorepo#1979) — readers recompute it from `depends_on` + task statuses.
pub(crate) fn encode_task_json(task: &intent_core::TaskMetadata) -> Result<String> {
    let mut stored = task.clone();
    stored.unmet_depends_on = Vec::new();
    serde_json::to_string(&stored)
        .map_err(|e| Error::Internal(format!("encode task_json failed: {e}")))
}

impl Store {
    /// Insert a note row. `metadata.task` is stored opaquely as `task_json` TEXT.
    ///
    /// **Raw row insert — records no version snapshot.** A note created this
    /// way has no recoverable base for its rev 0, so a later stale-rev
    /// `note.setContent` degrades to last-writer-wins. Production note creation
    /// goes through [`Store::insert_note_with_version`], which commits the row
    /// and its initial snapshot in one transaction; this method remains for
    /// fixtures.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn insert_note(&self, note: &Note) -> Result<()> {
        dispatch!(self, backend => backend.insert_note(note).await)
    }

    /// List notes in a workspace, ordered by creation time.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_notes(&self, workspace_id: &WorkspaceId) -> Result<Vec<Note>> {
        dispatch!(self, backend => backend.list_notes(workspace_id).await)
    }

    /// Read task summaries, dependency statuses and unfiltered stats in one snapshot.
    /// Only the spec body is needed for link membership. Nonmatching tasks still
    /// contribute their id, parent and status, but SQL omits their summary fields.
    /// The workspace-wide scan (including spec) and creation-time ordering match
    /// `list_notes`; in particular, do not sort task ids to break timestamp ties.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the query or projected metadata decoding fails.
    pub async fn list_workspace_tasks(
        &self,
        workspace_id: &WorkspaceId,
        filter: Option<TaskStatus>,
    ) -> Result<TaskListResult> {
        dispatch!(self, backend => backend.list_workspace_tasks(workspace_id, filter).await)
    }

    /// [`Self::list_workspace_tasks`] plus each returned task's `created_at`
    /// (same index as `tasks`), the sort key of the paged `task.list` and the
    /// `task.subscribe` snapshot.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the query or projected metadata decoding fails.
    pub async fn list_workspace_tasks_keyed(
        &self,
        workspace_id: &WorkspaceId,
        filter: Option<TaskStatus>,
    ) -> Result<(TaskListResult, Vec<String>)> {
        dispatch!(self, backend => backend.list_workspace_tasks_keyed(workspace_id, filter).await)
    }

    /// Test whether a workspace owns a note without hydrating its row.
    ///
    /// The query runs under [`crate::with_read_retry`] for the same transient
    /// `SQLITE_BUSY` protection as [`Store::get_note`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Internal`] when the underlying query fails.
    pub async fn note_exists(&self, workspace_id: &WorkspaceId, id: &NoteId) -> Result<bool> {
        dispatch!(self, backend => backend.note_exists(workspace_id, id).await)
    }

    /// Newest `updated_at` across a workspace's notes, or `None` when the
    /// workspace has none — the note half of the `lastActivity` derivation
    /// (`enrich_workspace_aggregates` / `derive_last_activity`) as a single
    /// aggregate answered from the covering
    /// `idx_note_workspace_updated_at(workspace_id, updated_at)` index, so
    /// the hot list/get emit paths never hydrate note bodies just to fold
    /// timestamps (monorepo#3058).
    ///
    /// `MAX` here is a lexicographic TEXT max: it assumes uniform
    /// daemon-written RFC3339 UTC strings (`now_iso()`), where lexicographic
    /// order ≈ chronological order. Sub-second skew is possible when
    /// fractional-second precision varies within the same second (a bare
    /// `..:00Z` sorts above `..:00.5Z`) — acceptable for `lastActivity`,
    /// which is a sidebar sort/label.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Internal`] when the underlying query fails.
    pub async fn max_note_updated_at(&self, workspace_id: &WorkspaceId) -> Result<Option<String>> {
        dispatch!(self, backend => backend.max_note_updated_at(workspace_id).await)
    }

    /// Maximum note timestamp per requested workspace in one statement.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` when the aggregate query or row projection fails.
    pub async fn max_note_updated_at_by_workspace(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<HashMap<WorkspaceId, String>> {
        dispatch!(self, backend => backend.max_note_updated_at_by_workspace(workspace_ids).await)
    }

    /// List every note across all workspaces, oldest first. Backs the global
    /// `search.notes` adapter (PROTOCOL §5.15), which has no `workspaceId`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_all_notes(&self) -> Result<Vec<Note>> {
        dispatch!(self, backend => backend.list_all_notes().await)
    }

    /// Fetch a single note by (workspace, id), or `NotFound`. Note identity is
    /// composite (`(id, workspace_id)`, migration 0030) so callers must supply
    /// both halves; bare-id lookups would silently match a same-id note owned
    /// by another workspace.
    ///
    /// The query runs under [`crate::with_read_retry`]: this is the exact read
    /// that surfaced a transient "get note failed: ... (code: 5) database is
    /// locked" to a production client under heavy write load (monorepo#1139).
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the note does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn get_note(&self, workspace_id: &WorkspaceId, id: &NoteId) -> Result<Note> {
        dispatch!(self, backend => backend.get_note(workspace_id, id).await)
    }

    /// Read the note metadata used by change events without loading its body.
    /// The returned content is empty; emitters omit it from the wire projection.
    ///
    /// # Errors
    /// Returns `NotFound` for an absent note, or a database/decoding error.
    pub async fn get_note_metadata(&self, workspace_id: &WorkspaceId, id: &NoteId) -> Result<Note> {
        dispatch!(self, backend => backend.get_note_metadata(workspace_id, id).await)
    }

    /// Update an existing note (full-row replace, except `id` and
    /// `workspace_id`), or `NotFound`. Unconditional last-writer-wins bump of
    /// `rev`; `metadata.task` is stored opaquely as `task_json` TEXT. The write
    /// is scoped by the note's own `workspace_id` so same-id notes across
    /// workspaces never collide. Returns the post-write `rev`.
    ///
    /// **Raw row update — no gate, no snapshot.** It rewrites `content` from
    /// the caller's copy and records no version for the bumped rev, so it can
    /// clobber a concurrent content write and leaves the new rev without a
    /// recoverable base. Production content writes go through
    /// [`Store::update_note_with_version`]; metadata-only writes through
    /// [`Store::update_note_metadata`] / [`Store::update_note_metadata_versioned`],
    /// which leave `content` alone. This method remains for fixtures.
    ///
    /// Takes `note`'s [`NoteWriteLock`](crate::NoteWriteLock) from this store;
    /// any other lock is refused with `Error::Internal` before anything is
    /// written.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the note does not exist in the workspace; `Error::Internal` if encoding fields or the update fails.
    pub async fn update_note(&self, lock: &crate::NoteWriteLock, note: &Note) -> Result<i64> {
        dispatch!(self, backend => backend.update_note(lock, note).await)
    }

    /// Update an existing note, optionally gating on `expected_version`
    /// (optimistic concurrency, PROTOCOL §5.6). Scoped by
    /// `(id, workspace_id)` (migration 0030 composite PK). When
    /// `expected_version` is `Some(rev)`, the write is a conditional
    /// `... WHERE id = ? AND workspace_id = ? AND rev = ?` that only succeeds
    /// if the stored `rev` matches; on a 0-row result the row is re-read to
    /// distinguish a [`Error::Conflict`] (row present, carrying the current
    /// entity) from a [`Error::NotFound`] (row absent). When `None`, this is
    /// the unconditional last-writer-wins bump. In all cases `rev` increments;
    /// the post-write `rev` is returned (`UPDATE … RETURNING rev`) so callers
    /// can record it on the version snapshot without a second read.
    ///
    /// **Raw gated update — records no snapshot.** Pairing it with a separate
    /// [`Store::append_note_version`] reintroduces the row/snapshot visibility
    /// gap described there; production content writes use
    /// [`Store::update_note_with_version`], which runs this same conditional
    /// UPDATE and the snapshot in one transaction.
    ///
    /// Takes `note`'s [`NoteWriteLock`](crate::NoteWriteLock) from this store;
    /// any other lock is refused with `Error::Internal` before anything is
    /// written.
    ///
    /// # Errors
    ///
    /// Returns `Error::Conflict` (carrying the current entity) when `expected_version` is supplied and does not match the stored `rev`; `Error::NotFound` if the note does not exist in the workspace; `Error::Internal` if encoding fields or the update fails.
    pub async fn update_note_versioned(
        &self,
        lock: &crate::NoteWriteLock,
        note: &Note,
        expected_version: Option<i64>,
    ) -> Result<i64> {
        dispatch!(self, backend => backend.update_note_versioned(lock, note, expected_version).await)
    }

    /// Metadata-only update: rewrites every column *except* `content` and
    /// `content_type`, so a writer that read the row before a concurrent
    /// content write committed can never rewrite the stored content with its
    /// stale copy (the metadata race in the intentd#1817 review). Unconditional
    /// last-writer-wins bump of `rev`; a metadata write records no version
    /// snapshot, and the base lookup for its rev falls back to the newest
    /// content snapshot at or below it, which is the content the row still
    /// holds. Returns the post-write `rev`.
    ///
    /// Takes `note`'s [`NoteWriteLock`](crate::NoteWriteLock) from this store
    /// like the content writers: a metadata write that bumped `rev` outside
    /// the lane could land inside a laned writer's read→persist window, be
    /// reverted by a whole-row writer's stale copy, or burn a gated writer's
    /// bounded retries. Any other lock is refused with `Error::Internal`.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the note does not exist in the workspace; `Error::Internal` if encoding fields or the update fails.
    pub async fn update_note_metadata(
        &self,
        lock: &crate::NoteWriteLock,
        note: &Note,
    ) -> Result<i64> {
        dispatch!(self, backend => backend.update_note_metadata(lock, note).await)
    }

    /// [`Store::update_note_metadata`] optionally gated on `expected_version`,
    /// with the same conflict / not-found classification as
    /// [`Store::update_note_versioned`]. Takes `note`'s
    /// [`NoteWriteLock`](crate::NoteWriteLock), like [`Store::update_note_metadata`].
    ///
    /// # Errors
    ///
    /// Returns `Error::Conflict` (carrying the current entity) when `expected_version` is supplied and does not match the stored `rev`; `Error::NotFound` if the note does not exist in the workspace; `Error::Internal` if encoding fields or the update fails.
    pub async fn update_note_metadata_versioned(
        &self,
        lock: &crate::NoteWriteLock,
        note: &Note,
        expected_version: Option<i64>,
    ) -> Result<i64> {
        dispatch!(self, backend => backend.update_note_metadata_versioned(lock, note, expected_version).await)
    }

    /// Update recovery metadata only while this agent is still linked to the
    /// note in the same workspace. The revision and session link are checked
    /// in one `SQLite` UPDATE, so a session-only relink cannot slip past the CAS.
    /// Returns None on a stale revision, missing note, or changed agent link.
    /// Takes `note`'s [`NoteWriteLock`](crate::NoteWriteLock), like
    /// [`Store::update_note_metadata`].
    ///
    /// # Errors
    /// Returns `Error::Internal` if encoding or the database write fails.
    pub async fn update_note_metadata_if_agent_linked(
        &self,
        lock: &crate::NoteWriteLock,
        note: &Note,
        expected_version: i64,
        agent_id: &AgentId,
    ) -> Result<Option<i64>> {
        dispatch!(self, backend => backend.update_note_metadata_if_agent_linked(lock, note, expected_version, agent_id).await)
    }

    /// Atomically read all notes in `workspace_id`, run `validate(note, all_notes)`,
    /// and update `note_id`'s `parent_id` under a single serialized write transaction
    /// (`SQLite` `BEGIN IMMEDIATE` or Postgres `tenant_writer FOR UPDATE`).
    ///
    /// Prevents concurrent hierarchy mutations (overlapping moves, parent deletions,
    /// or task relation writes) from observing stale tree snapshots or persisting
    /// parent cycles.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NotFound`] if `note_id` is absent, [`Error::Conflict`]
    /// if `expected_version` does not match the stored `rev`, any error returned
    /// by `validate`, or [`Error::Internal`] on database failure.
    #[expect(clippy::too_many_arguments)]
    pub async fn move_note_atomic<F>(
        &self,
        lock: &crate::NoteWriteLock,
        workspace_id: &WorkspaceId,
        note_id: &NoteId,
        parent_id: Option<&NoteId>,
        expected_version: Option<i64>,
        updated_at: &str,
        validate: F,
    ) -> Result<MoveNoteAtomicOutcome>
    where
        F: FnOnce(&Note, &[Note]) -> Result<()> + Send,
    {
        dispatch!(
            self,
            backend => backend
                .move_note_atomic(
                    lock,
                    workspace_id,
                    note_id,
                    parent_id,
                    expected_version,
                    updated_at,
                    validate,
                )
                .await
        )
    }

    /// Atomically read all notes in `workspace_id`, run `mutate(&mut note, all_notes)`,
    /// and persist metadata updates under the same serialized write transaction
    /// (`SQLite` `BEGIN IMMEDIATE` or Postgres `tenant_writer FOR UPDATE`) used by
    /// [`Store::move_note_atomic`].
    ///
    /// Keeps cross-note metadata invariants (such as task `dependsOn` cycle and
    /// tree-relative dependency checks) serialized against concurrent `note.move`,
    /// `task.setRelations`, `task.markAsTask`, and `note.delete` mutations.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NotFound`] if `note_id` is absent, any error returned by
    /// `mutate`, or [`Error::Internal`] on database failure.
    pub async fn update_note_metadata_atomic<T, F>(
        &self,
        lock: &crate::NoteWriteLock,
        workspace_id: &WorkspaceId,
        note_id: &NoteId,
        mutate: F,
    ) -> Result<AtomicMetadataOutcome<T>>
    where
        T: Send,
        F: FnOnce(&mut Note, &[Note]) -> Result<AtomicMetadataPlan<T>> + Send,
    {
        dispatch!(
            self,
            backend => backend
                .update_note_metadata_atomic(lock, workspace_id, note_id, mutate)
                .await
        )
    }

    /// Delete a note by (workspace, id), unconditional. `NotFound` if absent.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the note does not exist in the workspace; `Error::Internal` if the delete fails.
    pub async fn delete_note(&self, workspace_id: &WorkspaceId, id: &NoteId) -> Result<()> {
        dispatch!(self, backend => backend.delete_note(workspace_id, id).await)
    }

    /// Delete a note, optionally gating on `expected_version` (optimistic
    /// concurrency, PROTOCOL §5.6). Scoped by `(id, workspace_id)` (migration
    /// 0030 composite PK). When `expected_version` is `Some(rev)`, the delete
    /// is conditional (`... WHERE id = ? AND workspace_id = ? AND rev = ?`);
    /// on a 0-row result the row is re-read to distinguish a
    /// [`Error::Conflict`] (row present, carrying the current entity snapshot
    /// prior to deletion) from a [`Error::NotFound`] (row absent). When
    /// `None`, this is the unconditional delete.
    ///
    /// # Errors
    ///
    /// Returns `Error::Conflict` (carrying the current entity snapshot prior to deletion) when `expected_version` is supplied and does not match the stored `rev`; `Error::NotFound` if the note does not exist in the workspace; `Error::Internal` if the delete fails.
    pub async fn delete_note_versioned(
        &self,
        workspace_id: &WorkspaceId,
        id: &NoteId,
        expected_version: Option<i64>,
    ) -> Result<()> {
        dispatch!(self, backend => backend.delete_note_versioned(workspace_id, id, expected_version).await)
    }

    /// List a workspace's task notes (those carrying `task_json`), using the
    /// `idx_note_task` partial index. Ordered by creation time.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_tasks(&self, workspace_id: &WorkspaceId) -> Result<Vec<Note>> {
        dispatch!(self, backend => backend.list_tasks(workspace_id).await)
    }

    /// Cheap per-workspace `taskStats` counting query (no note-body
    /// hydration). Semantics mirror the enriched `compute_task_stats` in
    /// intent-services (the canonical TS `computeTaskStats` port): count the
    /// spec's direct child task notes, restricted to the spec-linked ids when
    /// the spec body carries `intent://local/task/{id}` links (TS
    /// backward-compat fallback: no links → all direct children with task
    /// metadata count). `cancelled` is excluded from `total`, `complete`
    /// counts as `completed`, and `in_progress`/`review_required` count as
    /// `in_progress`.
    ///
    /// Reads only the spec note's `content` (needed for the linked-id filter)
    /// plus `id` + `json_extract(task_json, '$.status')` for the spec's child
    /// task rows — never the task notes' content bodies — so it stays cheap
    /// on workspaces with large notes.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_task_stats(&self, workspace_id: &WorkspaceId) -> Result<WorkspaceTaskStats> {
        dispatch!(self, backend => backend.count_task_stats(workspace_id).await)
    }

    /// Per-workspace task-note count per status as a single aggregate
    /// statement over `json_extract(task_json, '$.status')` — every task
    /// note in the workspace except the spec itself (any parent, archived
    /// included; the same population as `task.list`), never the note bodies.
    /// Keys are the wire `snake_case` [`TaskStatus`] strings. A NULL or
    /// unrecognised stored status is counted under `not_started` (the
    /// [`TaskStatus`] default) as a best-effort fold for this count only —
    /// such a row does NOT deserialize that way (`map_note_row` fails on it),
    /// so the fold keeps the aggregate total honest without hiding the row.
    /// Statuses with no rows are absent.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_tasks_by_status(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<BTreeMap<String, u64>> {
        dispatch!(self, backend => backend.count_tasks_by_status(workspace_id).await)
    }

    /// Task statistics for every requested workspace in one projected read.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` when the query or row projection fails.
    pub async fn count_task_stats_by_workspace(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<HashMap<WorkspaceId, WorkspaceTaskStats>> {
        dispatch!(self, backend => backend.count_task_stats_by_workspace(workspace_ids).await)
    }

    /// Self-heal for workspaces damaged by the pre-#110 global-note-identity
    /// bug: if the workspace has no `id='spec'` note but *exactly one*
    /// top-level (`parent_id IS NULL`), non-task (`task_json IS NULL`),
    /// non-archived note titled "Spec" (trim + case-insensitive), adopt it as
    /// the reserved spec in a single transaction — rewrite `note.id` to
    /// `'spec'`, re-parent children, move `note_version`,
    /// `note_line_attribution`, and `comment` rows to the new id, set
    /// `is_pinned=1, is_default=1`, and ensure the `spec` tag is present.
    /// Foreign keys are deferred to commit so the referenced key can be
    /// rewritten alongside its dependents (§9.4 keeps `foreign_keys = ON`
    /// outside this window). Returns `Some((old_id, title))` on adoption, or
    /// `None` when zero or ≥2 candidates match — both fall through to the
    /// caller's empty-seed path. The caller (`ensure_spec_note`) has already
    /// confirmed no `id='spec'` note exists; a concurrent adoption race is
    /// resolved by the composite PK on `(id, workspace_id)`.
    ///
    /// Uses the house raw `BEGIN IMMEDIATE` + [`crate::commit_with_rollback_guard`]
    /// write-transaction pattern (monorepo#783/#796, same shape as
    /// `Store::write_acp_session_id` / `Store::update_workspace_token_usage`):
    /// IMMEDIATE mode acquires the RESERVED (write) lock upfront, avoiding the
    /// DEFERRED-mode lock-upgrade race (read → write inside one transaction)
    /// that intermittently fails with `SQLITE_BUSY` (code 5). With
    /// `max_connections=1` on the write pool, in-process writers serialize at
    /// `pool.acquire()`. The `with_write_txn_retry` wrapper (STAB-7) is kept as
    /// belt-and-braces: `BEGIN IMMEDIATE` can still return BUSY when a
    /// connection outside the write pool (e.g. an external process on the same
    /// DB) holds the write lock past `busy_timeout`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn adopt_stray_spec_note(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Option<(NoteId, String)>> {
        dispatch!(self, backend => backend.adopt_stray_spec_note(workspace_id).await)
    }
}

impl crate::SqliteStore {
    pub async fn insert_note(&self, note: &Note) -> Result<()> {
        self.prepare_task_events(&note.workspace_id).await;
        let mut conn = self
            .write_pool()
            .acquire()
            .await
            .map_err(|e| Error::Internal(format!("note insert connection: {e}")))?;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("note insert transaction: {e}")))?;
        let result = exec_insert_note(&mut conn, note).await;
        crate::commit_with_rollback_guard(conn, result, "commit note insert").await
    }

    pub async fn list_notes(&self, workspace_id: &WorkspaceId) -> Result<Vec<Note>> {
        let sql =
            format!("SELECT {NOTE_COLUMNS} FROM note WHERE workspace_id = ? ORDER BY created_at");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list notes failed: {e}")))?;
        rows.iter().map(map_note_row).collect()
    }

    pub async fn list_workspace_tasks(
        &self,
        workspace_id: &WorkspaceId,
        filter: Option<TaskStatus>,
    ) -> Result<TaskListResult> {
        Ok(self
            .list_workspace_tasks_keyed(workspace_id, filter)
            .await?
            .0)
    }

    pub async fn list_workspace_tasks_keyed(
        &self,
        workspace_id: &WorkspaceId,
        filter: Option<TaskStatus>,
    ) -> Result<(TaskListResult, Vec<String>)> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Summary {
            title: String,
            updated_at: String,
            depends_on: Vec<NoteId>,
            conflicts_with: Vec<NoteId>,
        }

        let filter = filter.map(|s| enum_to_db(&s)).transpose()?;
        let rows = sqlx::query(
            "SELECT id, parent_id, created_at, json_extract(task_json, '$.status') AS status, \
             CASE WHEN id = 'spec' THEN content END AS spec_content, \
             CASE WHEN id != 'spec' AND (?2 IS NULL OR json_extract(task_json, '$.status') = ?2) \
             THEN json_object('title', title, 'updatedAt', updated_at, \
                 'dependsOn', json(COALESCE(json_extract(task_json, '$.dependsOn'), '[]')), \
                 'conflictsWith', json(COALESCE(json_extract(task_json, '$.conflictsWith'), '[]'))) \
             END AS summary \
             FROM note WHERE workspace_id = ?1 AND (id = 'spec' OR task_json IS NOT NULL) \
             ORDER BY created_at",
        )
        .bind(workspace_id.as_str())
        .bind(filter)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list workspace tasks failed: {e}")))?;

        let mut linked = HashSet::new();
        let mut status_by_id = HashMap::new();
        let mut children = Vec::new();
        let mut tasks = Vec::new();
        let mut keys = Vec::new();
        for row in &rows {
            let id: String = col(row, "id")?;
            let status: Option<String> = col(row, "status")?;
            let status = status
                .as_deref()
                .map(enum_from_db::<TaskStatus>)
                .transpose()?;
            if let Some(status) = status {
                status_by_id.insert(id.clone(), status);
            }
            if id == "spec" {
                let content: String = col(row, "spec_content")?;
                linked = intent_core::extract_spec_task_ids(&content);
                continue;
            }
            let status =
                status.ok_or_else(|| Error::Internal(format!("missing task status: {id}")))?;
            let parent_id: Option<String> = col(row, "parent_id")?;
            if parent_id.as_deref() == Some("spec") {
                children.push((id.clone(), status));
            }
            let summary: Option<String> = col(row, "summary")?;
            if let Some(summary) = summary {
                let summary: Summary = serde_json::from_str(&summary)
                    .map_err(|e| Error::Internal(format!("decode task summary failed: {e}")))?;
                keys.push(col::<String>(row, "created_at")?);
                tasks.push(WorkspaceTask {
                    id: NoteId::from(id),
                    title: if summary.title.is_empty() {
                        "Untitled task".into()
                    } else {
                        summary.title
                    },
                    status,
                    updated_at: summary.updated_at,
                    parent_id: parent_id.map(NoteId::from),
                    spec_linked: false,
                    depends_on: summary.depends_on,
                    conflicts_with: summary.conflicts_with,
                    unmet_depends_on: Vec::new(),
                });
            }
        }
        for task in &mut tasks {
            task.spec_linked = linked.contains(task.id.as_str());
            task.unmet_depends_on = task
                .depends_on
                .iter()
                .filter(|id| status_by_id.get(id.as_str()) != Some(&TaskStatus::Complete))
                .cloned()
                .collect();
        }
        let mut stats = WorkspaceTaskStats::default();
        for (id, status) in children {
            if !linked.is_empty() && !linked.contains(&id) {
                continue;
            }
            match status {
                TaskStatus::Cancelled => {}
                TaskStatus::Complete => {
                    stats.total += 1;
                    stats.completed += 1;
                }
                TaskStatus::InProgress | TaskStatus::ReviewRequired => {
                    stats.total += 1;
                    stats.in_progress += 1;
                }
                _ => stats.total += 1,
            }
        }
        Ok((TaskListResult { tasks, stats }, keys))
    }

    pub async fn note_exists(&self, workspace_id: &WorkspaceId, id: &NoteId) -> Result<bool> {
        let present = crate::with_read_retry(|| async {
            sqlx::query_scalar::<_, i64>(
                "SELECT 1 FROM note WHERE id = ? AND workspace_id = ? LIMIT 1",
            )
            .bind(&id.0)
            .bind(&workspace_id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("note existence check failed: {e}")))
        })
        .await?;
        Ok(present.is_some())
    }

    pub async fn max_note_updated_at(&self, workspace_id: &WorkspaceId) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT MAX(updated_at) FROM note WHERE workspace_id = ?")
            .bind(&workspace_id.0)
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("max note updated_at failed: {e}")))
    }

    pub async fn max_note_updated_at_by_workspace(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<HashMap<WorkspaceId, String>> {
        if workspace_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let placeholders = vec!["?"; workspace_ids.len()].join(",");
        let sql = format!(
            "SELECT workspace_id, MAX(updated_at) AS updated_at FROM note \
             WHERE workspace_id IN ({placeholders}) GROUP BY workspace_id"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
        for id in workspace_ids {
            query = query.bind(&id.0);
        }
        let rows = query
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("batch max note updated_at failed: {e}")))?;
        rows.iter()
            .map(|row| {
                Ok((
                    WorkspaceId(col(row, "workspace_id")?),
                    col(row, "updated_at")?,
                ))
            })
            .collect()
    }

    pub async fn list_all_notes(&self) -> Result<Vec<Note>> {
        let sql = format!("SELECT {NOTE_COLUMNS} FROM note ORDER BY created_at");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list all notes failed: {e}")))?;
        rows.iter().map(map_note_row).collect()
    }

    pub async fn get_note(&self, workspace_id: &WorkspaceId, id: &NoteId) -> Result<Note> {
        let sql = format!("SELECT {NOTE_COLUMNS} FROM note WHERE id = ? AND workspace_id = ?");
        let row = crate::with_read_retry(|| async {
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&id.0)
                .bind(&workspace_id.0)
                .fetch_optional(self.read_pool())
                .await
                .map_err(|e| Error::Internal(format!("get note failed: {e}")))
        })
        .await?;
        match row {
            Some(r) => map_note_row(&r),
            None => Err(Error::NotFound(format!("note {id}"))),
        }
    }

    pub async fn get_note_metadata(&self, workspace_id: &WorkspaceId, id: &NoteId) -> Result<Note> {
        let columns = NOTE_COLUMNS.replace(" content,", " '' AS content,");
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {columns} FROM note WHERE id = ? AND workspace_id = ?"
        )))
        .bind(id.as_str())
        .bind(workspace_id.as_str())
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get note metadata failed: {e}")))?;
        row.as_ref()
            .map(map_note_row)
            .transpose()?
            .ok_or_else(|| Error::NotFound(format!("note {id}")))
    }

    pub async fn update_note(&self, lock: &crate::NoteWriteLock, note: &Note) -> Result<i64> {
        self.update_note_versioned(lock, note, None).await
    }

    pub async fn update_note_versioned(
        &self,
        lock: &crate::NoteWriteLock,
        note: &Note,
        expected_version: Option<i64>,
    ) -> Result<i64> {
        lock.ensure_covers(&self.note_write_lanes, note)?;
        self.exec_note_update(note, expected_version, NoteUpdateScope::FullRow)
            .await
    }

    pub async fn update_note_metadata(
        &self,
        lock: &crate::NoteWriteLock,
        note: &Note,
    ) -> Result<i64> {
        self.update_note_metadata_versioned(lock, note, None).await
    }

    pub async fn update_note_metadata_versioned(
        &self,
        lock: &crate::NoteWriteLock,
        note: &Note,
        expected_version: Option<i64>,
    ) -> Result<i64> {
        lock.ensure_covers(&self.note_write_lanes, note)?;
        self.exec_note_update(note, expected_version, NoteUpdateScope::Metadata)
            .await
    }

    pub async fn update_note_metadata_if_agent_linked(
        &self,
        lock: &crate::NoteWriteLock,
        note: &Note,
        expected_version: i64,
        agent_id: &AgentId,
    ) -> Result<Option<i64>> {
        lock.ensure_covers(&self.note_write_lanes, note)?;
        self.prepare_task_events(&note.workspace_id).await;
        let mut conn = crate::note_write_connection::NoteWriteConnection::begin(self).await?;
        let result = exec_update_note_with_link_guard(
            &mut conn,
            note,
            Some(expected_version),
            NoteUpdateScope::Metadata,
            Some(agent_id),
        )
        .await;
        conn.finish(result, "commit linked note metadata update")
            .await
    }

    #[expect(clippy::too_many_arguments)]
    pub async fn move_note_atomic<F>(
        &self,
        lock: &crate::NoteWriteLock,
        workspace_id: &WorkspaceId,
        note_id: &NoteId,
        parent_id: Option<&NoteId>,
        expected_version: Option<i64>,
        updated_at: &str,
        validate: F,
    ) -> Result<MoveNoteAtomicOutcome>
    where
        F: FnOnce(&Note, &[Note]) -> Result<()> + Send,
    {
        lock.ensure_store(&self.note_write_lanes)?;
        if lock.workspace_id() != workspace_id || lock.note_id() != note_id {
            return Err(Error::Internal(format!(
                "NoteWriteLock for ({}, {}) does not cover ({workspace_id}, {note_id})",
                lock.workspace_id(),
                lock.note_id()
            )));
        }
        self.prepare_task_events(workspace_id).await;
        let mut conn = crate::note_write_connection::NoteWriteConnection::begin(self).await?;
        let result: Result<MoveNoteAtomicOutcome> = async {
            let sql = format!(
                "SELECT {NOTE_COLUMNS} FROM note WHERE workspace_id = ? ORDER BY created_at"
            );
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&workspace_id.0)
                .fetch_all(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("list notes in move tx failed: {e}")))?;
            let all_notes: Vec<Note> = rows.iter().map(map_note_row).collect::<Result<_>>()?;
            let Some(existing) = all_notes.iter().find(|n| &n.id == note_id) else {
                return Err(Error::NotFound(format!(
                    "Note not found: {}",
                    note_id.as_str()
                )));
            };
            if expected_version.is_some_and(|v| v != existing.rev) {
                let current = serde_json::to_value(existing)
                    .map_err(|e| Error::Internal(format!("encode current note failed: {e}")))?;
                return Err(Error::Conflict { current });
            }
            let target_parent = parent_id.cloned();
            if existing.parent_id == target_parent {
                return Ok(MoveNoteAtomicOutcome::Unchanged(existing.clone()));
            }
            validate(existing, &all_notes)?;
            let previous_parent_id = existing.parent_id.clone();
            let mut updated = existing.clone();
            updated.parent_id = target_parent;
            updated.updated_at = updated_at.to_string();
            let Some(rev) = exec_update_note(
                &mut conn,
                &updated,
                Some(existing.rev),
                NoteUpdateScope::Metadata,
            )
            .await?
            else {
                let current = serde_json::to_value(existing)
                    .map_err(|e| Error::Internal(format!("encode current note failed: {e}")))?;
                return Err(Error::Conflict { current });
            };
            updated.rev = rev;
            Ok(MoveNoteAtomicOutcome::Moved {
                note: updated,
                previous_parent_id,
                notes_before: all_notes,
            })
        }
        .await;
        conn.finish(result, "commit atomic note move").await
    }

    pub async fn update_note_metadata_atomic<T, F>(
        &self,
        lock: &crate::NoteWriteLock,
        workspace_id: &WorkspaceId,
        note_id: &NoteId,
        mutate: F,
    ) -> Result<AtomicMetadataOutcome<T>>
    where
        T: Send,
        F: FnOnce(&mut Note, &[Note]) -> Result<AtomicMetadataPlan<T>> + Send,
    {
        lock.ensure_store(&self.note_write_lanes)?;
        if lock.workspace_id() != workspace_id || lock.note_id() != note_id {
            return Err(Error::Internal(format!(
                "NoteWriteLock for ({}, {}) does not cover ({workspace_id}, {note_id})",
                lock.workspace_id(),
                lock.note_id()
            )));
        }
        self.prepare_task_events(workspace_id).await;
        let mut conn = crate::note_write_connection::NoteWriteConnection::begin(self).await?;
        let result: Result<AtomicMetadataOutcome<T>> = async {
            let sql = format!(
                "SELECT {NOTE_COLUMNS} FROM note WHERE workspace_id = ? ORDER BY created_at"
            );
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&workspace_id.0)
                .fetch_all(&mut *conn)
                .await
                .map_err(|e| {
                    Error::Internal(format!("list notes in atomic metadata tx failed: {e}"))
                })?;
            let mut all_notes: Vec<Note> = rows.iter().map(map_note_row).collect::<Result<_>>()?;
            let Some(idx) = all_notes.iter().position(|n| &n.id == note_id) else {
                return Err(Error::NotFound(format!(
                    "Note not found: {}",
                    note_id.as_str()
                )));
            };
            let existing = all_notes[idx].clone();
            let mut updated = existing.clone();
            match mutate(&mut updated, &all_notes)? {
                AtomicMetadataPlan::NoChange(value) => Ok(AtomicMetadataOutcome {
                    note: existing,
                    all_notes,
                    written: false,
                    value,
                }),
                AtomicMetadataPlan::Write(value) => {
                    let Some(rev) = exec_update_note(
                        &mut conn,
                        &updated,
                        Some(existing.rev),
                        NoteUpdateScope::Metadata,
                    )
                    .await?
                    else {
                        let current = serde_json::to_value(&existing).map_err(|e| {
                            Error::Internal(format!("encode current note failed: {e}"))
                        })?;
                        return Err(Error::Conflict { current });
                    };
                    updated.rev = rev;
                    all_notes[idx].clone_from(&updated);
                    Ok(AtomicMetadataOutcome {
                        note: updated,
                        all_notes,
                        written: true,
                        value,
                    })
                }
            }
        }
        .await;
        conn.finish(result, "commit atomic note metadata update")
            .await
    }

    async fn exec_note_update(
        &self,
        note: &Note,
        expected_version: Option<i64>,
        scope: NoteUpdateScope,
    ) -> Result<i64> {
        self.prepare_task_events(&note.workspace_id).await;
        let mut conn = crate::note_write_connection::NoteWriteConnection::begin(self).await?;
        let result = exec_update_note(&mut conn, note, expected_version, scope).await;
        match conn.finish(result, "commit note update").await? {
            Some(rev) => Ok(rev),
            None => Err(self.note_update_miss(note).await),
        }
    }

    /// Classify a 0-row note UPDATE by re-reading the composite key: a present
    /// row means the `expected_version` gate failed ([`Error::Conflict`]
    /// carrying the current entity); an absent row is a genuine
    /// [`Error::NotFound`].
    pub(crate) async fn note_update_miss(&self, note: &Note) -> Error {
        match self.get_note(&note.workspace_id, &note.id).await {
            Ok(current) => match serde_json::to_value(&current) {
                Ok(current) => Error::Conflict { current },
                Err(e) => Error::Internal(format!("encode current note failed: {e}")),
            },
            Err(Error::NotFound(_)) => Error::NotFound(format!("note {}", note.id)),
            Err(e) => e,
        }
    }

    pub async fn delete_note(&self, workspace_id: &WorkspaceId, id: &NoteId) -> Result<()> {
        self.delete_note_versioned(workspace_id, id, None).await
    }

    pub async fn delete_note_versioned(
        &self,
        workspace_id: &WorkspaceId,
        id: &NoteId,
        expected_version: Option<i64>,
    ) -> Result<()> {
        self.prepare_task_events(workspace_id).await;
        let mut conn = crate::note_write_connection::NoteWriteConnection::begin(self).await?;
        let result = async {
            let res = match expected_version {
                Some(rev) => {
                    sqlx::query("DELETE FROM note WHERE id = ? AND workspace_id = ? AND rev = ?")
                        .bind(&id.0)
                        .bind(&workspace_id.0)
                        .bind(rev)
                        .execute(&mut *conn)
                        .await
                        .map_err(|e| Error::Internal(format!("delete note failed: {e}")))?
                }
                None => sqlx::query("DELETE FROM note WHERE id = ? AND workspace_id = ?")
                    .bind(&id.0)
                    .bind(&workspace_id.0)
                    .execute(&mut *conn)
                    .await
                    .map_err(|e| Error::Internal(format!("delete note failed: {e}")))?,
            };
            Ok(res)
        }
        .await;
        let res = conn.finish(result, "commit note delete").await?;
        if res.rows_affected() == 0 {
            // Re-read by composite key: a present row means the
            // `expected_version` gate failed (conflict, carrying the current
            // snapshot); an absent row is a genuine not-found.
            return match self.get_note(workspace_id, id).await {
                Ok(current) => {
                    let current = serde_json::to_value(&current)
                        .map_err(|e| Error::Internal(format!("encode current note failed: {e}")))?;
                    Err(Error::Conflict { current })
                }
                Err(Error::NotFound(_)) => Err(Error::NotFound(format!("note {id}"))),
                Err(e) => Err(e),
            };
        }
        Ok(())
    }

    pub async fn list_tasks(&self, workspace_id: &WorkspaceId) -> Result<Vec<Note>> {
        let sql = format!(
            "SELECT {NOTE_COLUMNS} FROM note WHERE workspace_id = ? AND task_json IS NOT NULL \
             ORDER BY created_at"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list tasks failed: {e}")))?;
        rows.iter().map(map_note_row).collect()
    }

    #[expect(clippy::similar_names)] // stats/status are both the natural domain names
    pub async fn count_task_stats(&self, workspace_id: &WorkspaceId) -> Result<WorkspaceTaskStats> {
        let spec_content: Option<String> =
            sqlx::query_scalar("SELECT content FROM note WHERE workspace_id = ? AND id = 'spec'")
                .bind(&workspace_id.0)
                .fetch_optional(self.read_pool())
                .await
                .map_err(|e| Error::Internal(format!("task stats spec read failed: {e}")))?;
        let linked: HashSet<String> = spec_content
            .as_deref()
            .map(intent_core::extract_spec_task_ids)
            .unwrap_or_default();
        let has_links = !linked.is_empty();

        let rows = sqlx::query(
            "SELECT id, json_extract(task_json, '$.status') AS status FROM note \
             WHERE workspace_id = ? AND task_json IS NOT NULL \
               AND id != 'spec' AND parent_id = 'spec'",
        )
        .bind(&workspace_id.0)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("task stats count failed: {e}")))?;

        let mut stats = WorkspaceTaskStats::default();
        for row in &rows {
            let id: String = col(row, "id")?;
            if has_links && !linked.contains(&id) {
                continue;
            }
            let status: Option<String> = col(row, "status")?;
            match status.as_deref() {
                Some("cancelled") => {}
                Some("complete") => {
                    stats.total += 1;
                    stats.completed += 1;
                }
                Some("in_progress" | "review_required") => {
                    stats.total += 1;
                    stats.in_progress += 1;
                }
                _ => stats.total += 1,
            }
        }
        Ok(stats)
    }

    pub async fn count_tasks_by_status(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<BTreeMap<String, u64>> {
        let rows = sqlx::query(
            "SELECT json_extract(task_json, '$.status') AS status, COUNT(*) AS n FROM note \
             WHERE workspace_id = ? AND task_json IS NOT NULL AND id != 'spec' \
             GROUP BY status",
        )
        .bind(&workspace_id.0)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("task status counts failed: {e}")))?;

        let mut counts: BTreeMap<String, u64> = BTreeMap::new();
        for row in &rows {
            let status: Option<String> = col(row, "status")?;
            let n: i64 = col(row, "n")?;
            let status = status
                .and_then(|s| {
                    serde_json::from_value::<TaskStatus>(serde_json::Value::String(s)).ok()
                })
                .unwrap_or_default();
            let key = serde_json::to_value(status)
                .ok()
                .and_then(|v| v.as_str().map(str::to_owned))
                .ok_or_else(|| Error::Internal("task status key encode failed".into()))?;
            *counts.entry(key).or_insert(0) += u64::try_from(n).unwrap_or(0);
        }
        Ok(counts)
    }

    pub async fn count_task_stats_by_workspace(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<HashMap<WorkspaceId, WorkspaceTaskStats>> {
        let mut out: HashMap<WorkspaceId, WorkspaceTaskStats> = workspace_ids
            .iter()
            .cloned()
            .map(|id| (id, WorkspaceTaskStats::default()))
            .collect();
        if workspace_ids.is_empty() {
            return Ok(out);
        }
        let placeholders = vec!["?"; workspace_ids.len()].join(",");
        let sql = format!(
            "SELECT workspace_id, id, \
                CASE WHEN id = 'spec' THEN content END AS spec_content, \
                CASE WHEN task_json IS NOT NULL THEN json_extract(task_json, '$.status') END AS status \
             FROM note WHERE workspace_id IN ({placeholders}) AND \
                (id = 'spec' OR (task_json IS NOT NULL AND id != 'spec' AND parent_id = 'spec'))"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
        for id in workspace_ids {
            query = query.bind(&id.0);
        }
        let rows = query
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("batch task stats read failed: {e}")))?;
        let mut linked_by_workspace: HashMap<WorkspaceId, HashSet<String>> = HashMap::new();
        for row in &rows {
            let workspace_id = WorkspaceId(col(row, "workspace_id")?);
            if let Some(content) = col::<Option<String>>(row, "spec_content")? {
                linked_by_workspace
                    .insert(workspace_id, intent_core::extract_spec_task_ids(&content));
            }
        }
        for row in &rows {
            let workspace_id = WorkspaceId(col(row, "workspace_id")?);
            let id: String = col(row, "id")?;
            if id == "spec" {
                continue;
            }
            let linked = linked_by_workspace.get(&workspace_id);
            if linked.is_some_and(|ids| !ids.is_empty() && !ids.contains(&id)) {
                continue;
            }
            let stats = out.entry(workspace_id).or_default();
            match col::<Option<String>>(row, "status")?.as_deref() {
                Some("cancelled") => {}
                Some("complete") => {
                    stats.total += 1;
                    stats.completed += 1;
                }
                Some("in_progress" | "review_required") => {
                    stats.total += 1;
                    stats.in_progress += 1;
                }
                _ => stats.total += 1,
            }
        }
        Ok(out)
    }

    pub async fn adopt_stray_spec_note(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Option<(NoteId, String)>> {
        let workspace_id = workspace_id.clone();

        crate::with_write_txn_retry(|| async {
            self.prepare_task_events(&workspace_id).await;
            let mut conn = crate::note_write_connection::NoteWriteConnection::begin(self).await?;

            let body_result = async {
                // Re-check the "no `id='spec'`" precondition *inside* the tx: the
                // caller's `fetch_note(spec)` runs on a fresh connection before we
                // begin, so a racing `workspace.create` or a sibling `note.list`
                // may have committed a real spec in the gap. Bailing here lets that
                // caller list the freshly-created spec on its next round-trip
                // rather than surfacing a UNIQUE PK conflict from the UPDATE.
                let existing_spec: Option<String> = sqlx::query_scalar(
                    "SELECT id FROM note WHERE workspace_id = ? AND id = 'spec'",
                )
                .bind(&workspace_id.0)
                .fetch_optional(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("recheck spec precondition failed: {e}")))?;
                if existing_spec.is_some() {
                    // Early return before any write statement: the guard's COMMIT
                    // closes a read-only transaction — there is no partial write
                    // to undo and the connection never returns to the pool with a
                    // transaction open.
                    return Ok(None);
                }
                // Scan for candidates inside the tx so the caller's "no `id='spec'`"
                // precondition still holds at commit. `LIMIT 2` is enough to
                // distinguish "exactly one" from "≥2".
                let rows = sqlx::query(
                    "SELECT id, title, tags FROM note \
                     WHERE workspace_id = ? \
                       AND id != 'spec' \
                       AND parent_id IS NULL \
                       AND task_json IS NULL \
                       AND is_archived = 0 \
                       AND LOWER(TRIM(title)) = 'spec' \
                     LIMIT 2",
                )
                .bind(&workspace_id.0)
                .fetch_all(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("scan stray spec candidates failed: {e}")))?;
                if rows.len() != 1 {
                    // Still read-only at this point — guard-COMMIT closes the
                    // transaction with nothing written (see above).
                    return Ok(None);
                }
                let row = &rows[0];
                let old_id: String = col(row, "id")?;
                let title: String = col(row, "title")?;
                let existing_tags: Vec<String> = tags_from_db(&col::<String>(row, "tags")?)?;
                let mut new_tags = existing_tags;
                if !new_tags.iter().any(|t| t == "spec") {
                    new_tags.push("spec".to_string());
                }
                let tags_json = tags_to_db(&new_tags)?;
                // Defer FK enforcement to commit so the composite `(note_id,
                // workspace_id)` FKs on note_version / note_line_attribution /
                // comment stay consistent while we rewrite the referenced key.
                // `defer_foreign_keys` is scoped to the open transaction and
                // auto-resets at COMMIT or ROLLBACK regardless of how the
                // transaction was started (DEFERRED vs IMMEDIATE); deferred FK
                // violations still fail the COMMIT.
                sqlx::query("PRAGMA defer_foreign_keys = ON")
                    .execute(&mut *conn)
                    .await
                    .map_err(|e| Error::Internal(format!("defer FKs failed: {e}")))?;
                // Belt-and-braces alongside `id != 'spec'` in the SELECT: if another
                // transaction adopted the same stray between our SELECT and this
                // UPDATE, the row would already be gone and `rows_affected` would be
                // 0 — bail out rather than emit spurious delete/create events for a
                // no-op rewrite.
                let rewrite = sqlx::query(
                    "UPDATE note SET id = 'spec', is_pinned = 1, is_default = 1, tags = ? \
                     WHERE id = ? AND workspace_id = ? AND id != 'spec'",
                )
                .bind(&tags_json)
                .bind(&old_id)
                .bind(&workspace_id.0)
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("rewrite spec note id failed: {e}")))?;
                if rewrite.rows_affected() != 1 {
                    // Early return after the defer-FK pragma, but with zero rows
                    // written (the only write statement executed matched nothing),
                    // so guard-COMMIT is still the right close: it commits an
                    // empty transaction, and `defer_foreign_keys` resets at that
                    // COMMIT exactly as it would at a ROLLBACK.
                    return Ok(None);
                }
                sqlx::query(
                    "UPDATE note SET parent_id = 'spec', rev = rev + 1 \
                     WHERE parent_id = ? AND workspace_id = ?",
                )
                .bind(&old_id)
                .bind(&workspace_id.0)
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("reparent spec children failed: {e}")))?;
                sqlx::query(
                    "UPDATE note_version SET note_id = 'spec' \
                     WHERE note_id = ? AND workspace_id = ?",
                )
                .bind(&old_id)
                .bind(&workspace_id.0)
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("move spec versions failed: {e}")))?;
                sqlx::query(
                    "UPDATE note_line_attribution SET note_id = 'spec' \
                     WHERE note_id = ? AND workspace_id = ?",
                )
                .bind(&old_id)
                .bind(&workspace_id.0)
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("move spec line attribution failed: {e}")))?;
                sqlx::query(
                    "UPDATE comment SET note_id = 'spec' WHERE note_id = ? AND workspace_id = ?",
                )
                .bind(&old_id)
                .bind(&workspace_id.0)
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("move spec comments failed: {e}")))?;
                Ok(Some((NoteId(old_id), title)))
            }
            .await;

            conn.finish(body_result, "commit adopt_spec tx failed")
                .await
        })
        .await
    }
}

/// The one note INSERT statement, on a connection in an open
/// transaction alongside the initial version snapshot
/// ([`Store::insert_note_with_version`]).
pub(crate) async fn exec_insert_note(
    executor: &mut sqlx::SqliteConnection,
    note: &Note,
) -> Result<()> {
    exec_insert_note_on_conflict(executor, note, "").await?;
    Ok(())
}

/// [`exec_insert_note`] that skips a note whose `(id, workspace_id)` is
/// taken instead of failing: `true` when it inserted the row.
pub(crate) async fn exec_insert_note_if_absent(
    executor: &mut sqlx::SqliteConnection,
    note: &Note,
) -> Result<bool> {
    let inserted =
        exec_insert_note_on_conflict(executor, note, " ON CONFLICT (id, workspace_id) DO NOTHING")
            .await?;
    Ok(inserted == 1)
}

/// The note INSERT with `on_conflict` appended; the rows it inserted.
async fn exec_insert_note_on_conflict(
    executor: &mut sqlx::SqliteConnection,
    note: &Note,
    on_conflict: &str,
) -> Result<u64> {
    let parent_id = note.parent_id.as_ref().map(|n| n.0.clone());
    let task_json = note
        .metadata
        .task
        .as_ref()
        .map(encode_task_json)
        .transpose()?;
    let sql = format!(
        "INSERT INTO note ({NOTE_COLUMNS}) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?){on_conflict}"
    );
    let done = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(&note.id.0)
        .bind(&note.workspace_id.0)
        .bind(&note.title)
        .bind(&note.content)
        .bind(enum_to_db(&note.content_type)?)
        .bind(tags_to_db(&note.tags)?)
        .bind(i64::from(note.is_pinned))
        .bind(i64::from(note.is_archived))
        .bind(i64::from(note.is_default))
        .bind(parent_id)
        .bind(enum_to_db(&note.visibility)?)
        .bind(task_json)
        .bind(&note.created_at)
        .bind(note.rev)
        .bind(&note.updated_at)
        .execute(&mut *executor)
        .await
        .map_err(|e| Error::Internal(format!("insert note failed: {e}")))?;
    Ok(done.rows_affected())
}

/// Which columns a note UPDATE rewrites.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoteUpdateScope {
    /// Every column but `id` / `workspace_id` — content writes.
    FullRow,
    /// Every column but `content` / `content_type` — metadata writes, which
    /// must leave whatever content the row holds at write time untouched.
    Metadata,
}

/// The one note UPDATE statement every content/metadata write runs (row
/// replace over the columns `scope` selects, keyed by `(id, workspace_id)`,
/// with the store-owned `rev = rev + 1` bump), against any executor so it can
/// ride an open transaction alongside the version snapshot. `Some(rev)` is the
/// post-write rev (`RETURNING rev`); `None` means no row matched — either the
/// `expected_version` gate failed or the note is absent, which
/// [`Store::note_update_miss`] tells apart.
pub(crate) async fn exec_update_note(
    executor: &mut sqlx::SqliteConnection,
    note: &Note,
    expected_version: Option<i64>,
    scope: NoteUpdateScope,
) -> Result<Option<i64>> {
    exec_update_note_with_link_guard(executor, note, expected_version, scope, None).await
}

async fn exec_update_note_with_link_guard(
    executor: &mut sqlx::SqliteConnection,
    note: &Note,
    expected_version: Option<i64>,
    scope: NoteUpdateScope,
    required_link: Option<&AgentId>,
) -> Result<Option<i64>> {
    let parent_id = note.parent_id.as_ref().map(|n| n.0.clone());
    let task_json = note
        .metadata
        .task
        .as_ref()
        .map(encode_task_json)
        .transpose()?;
    let mut sql = String::from("UPDATE note SET title=?, ");
    if scope == NoteUpdateScope::FullRow {
        sql.push_str("content=?, content_type=?, ");
    }
    sql.push_str(
        "tags=?, is_pinned=?, is_archived=?, is_default=?, parent_id=?, visibility=?, \
         task_json=?, created_at=?, updated_at=?, rev = rev + 1 WHERE id=? AND workspace_id=?",
    );
    if expected_version.is_some() {
        sql.push_str(" AND rev=?");
    }
    if required_link.is_some() {
        sql.push_str(
            " AND EXISTS (SELECT 1 FROM agent_session \
             WHERE agent_session.id=? AND agent_session.workspace_id=note.workspace_id \
             AND agent_session.task_note_id=note.id)",
        );
    }
    sql.push_str(" RETURNING rev");
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .persistent(false)
        .bind(&note.title);
    if scope == NoteUpdateScope::FullRow {
        query = query
            .bind(&note.content)
            .bind(enum_to_db(&note.content_type)?);
    }
    query = query
        .bind(tags_to_db(&note.tags)?)
        .bind(i64::from(note.is_pinned))
        .bind(i64::from(note.is_archived))
        .bind(i64::from(note.is_default))
        .bind(parent_id)
        .bind(enum_to_db(&note.visibility)?)
        .bind(task_json)
        .bind(&note.created_at)
        .bind(&note.updated_at)
        .bind(&note.id.0)
        .bind(&note.workspace_id.0);
    if let Some(rev) = expected_version {
        query = query.bind(rev);
    }
    if let Some(agent_id) = required_link {
        query = query.bind(&agent_id.0);
    }
    let row = query
        .fetch_optional(&mut *executor)
        .await
        .map_err(|e| Error::Internal(format!("update note failed: {e}")))?;
    row.as_ref().map(|r| col(r, "rev")).transpose()
}

fn col<'r, T>(row: &'r SqliteRow, name: &str) -> Result<T>
where
    T: sqlx::Decode<'r, sqlx::Sqlite> + sqlx::Type<sqlx::Sqlite>,
{
    row.try_get::<T, _>(name)
        .map_err(|e| Error::Internal(format!("column {name}: {e}")))
}

pub(crate) fn map_note_row(row: &SqliteRow) -> Result<Note> {
    let parent_id: Option<String> = col(row, "parent_id")?;
    let task_json: Option<String> = col(row, "task_json")?;
    let task: Option<TaskMetadata> = match task_json {
        Some(s) => Some(
            serde_json::from_str(&s)
                .map_err(|e| Error::Internal(format!("decode task_json failed: {e}")))?,
        ),
        None => None,
    };
    Ok(Note {
        id: NoteId(col(row, "id")?),
        workspace_id: WorkspaceId(col(row, "workspace_id")?),
        title: col(row, "title")?,
        content: col(row, "content")?,
        content_type: enum_from_db::<ContentType>(&col::<String>(row, "content_type")?)?,
        tags: tags_from_db(&col::<String>(row, "tags")?)?,
        is_pinned: col::<i64>(row, "is_pinned")? != 0,
        is_archived: col::<i64>(row, "is_archived")? != 0,
        is_default: col::<i64>(row, "is_default")? != 0,
        parent_id: parent_id.map(NoteId),
        visibility: enum_from_db::<NoteVisibility>(&col::<String>(row, "visibility")?)?,
        metadata: NoteMetadata { task },
        created_at: col(row, "created_at")?,
        rev: col::<i64>(row, "rev")?,
        updated_at: col(row, "updated_at")?,
    })
}
