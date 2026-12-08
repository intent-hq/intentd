//! Per-note content-write lock (intent-hq/intent#7184).
//!
//! Every [`Store`] method that rewrites a note's text — or bumps its `rev`
//! with a metadata-only write — takes a [`NoteWriteLock`] for that note, and the only way to get one is
//! [`Store::lock_note_content`], so a writer that never took the note's lock
//! does not compile. A writer holds it from the read its new text derives
//! from through the gated persist, so N parallel writers to one note apply one
//! after another against the latest text instead of racing a bounded
//! `Conflict` retry loop. Locks are per `(workspace_id, note_id)`: writers to
//! different notes never wait on each other, and an entry is dropped once
//! nobody holds or awaits it.
//!
//! Hold one lock for one read→persist window, and never while taking another
//! note's lock (or the same note's again): locks never nest, so they cannot
//! deadlock.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use intent_core::{
    AgentId, Comment, Error, Note, NoteId, NoteVersion, NoteVersionAuthor, Result, WorkspaceId,
};

use crate::{Backend, SqliteStore, Store};

type NoteKey = (WorkspaceId, NoteId);

/// One note's lock plus the callers holding or awaiting it.
struct Lane {
    mutex: Arc<tokio::sync::Mutex<()>>,
    users: usize,
}

/// The registry behind [`Store::lock_note_content`], shared by every clone
/// of one [`Store`].
#[derive(Default)]
pub(crate) struct NoteWriteLanes {
    lanes: Mutex<HashMap<NoteKey, Lane>>,
}

/// Proof that the caller holds one note's content-write lock; the lock is
/// released on drop. Obtained only from [`Store::lock_note_content`].
#[must_use = "the note's write lock is released as soon as this is dropped"]
pub struct NoteWriteLock {
    // Field order matters: the mutex guard is released before the slot
    // gives up its registry entry.
    _guard: tokio::sync::OwnedMutexGuard<()>,
    slot: LaneSlot,
}

/// One caller's registration on a note's lane, taken before it starts
/// waiting so a lock future dropped mid-wait still deregisters.
struct LaneSlot {
    registry: Arc<NoteWriteLanes>,
    key: NoteKey,
}

impl Drop for LaneSlot {
    fn drop(&mut self) {
        let mut lanes = self
            .registry
            .lanes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(lane) = lanes.get_mut(&self.key) {
            lane.users -= 1;
            if lane.users == 0 {
                lanes.remove(&self.key);
            }
        }
    }
}

impl NoteWriteLanes {
    /// Not a request-write tripwire: on a shared (Postgres) store every
    /// write under the lock is the note's `rev` compare-and-swap, so the lane
    /// only queues this process's writers and another process's writer gets
    /// a `Conflict`, never a lost update.
    ///
    /// Inside one process the lane also makes a write with no expected
    /// version conflict-free. Across processes it does not: such a write can
    /// get a `Conflict`, so the metadata writers that send no expected
    /// version (task status, task relations and assignees, note metadata,
    /// `note.restoreVersion` and the `note.update` content arm) re-read the
    /// note and retry (`retry_metadata_conflict` in
    /// intent-services).
    pub(crate) async fn lock(self: &Arc<Self>, key: NoteKey) -> NoteWriteLock {
        let mutex = {
            let mut lanes = self
                .lanes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let lane = lanes.entry(key.clone()).or_insert_with(|| Lane {
                mutex: Arc::default(),
                users: 0,
            });
            lane.users += 1;
            Arc::clone(&lane.mutex)
        };
        let slot = LaneSlot {
            registry: Arc::clone(self),
            key,
        };
        let guard = mutex.lock_owned().await;
        NoteWriteLock {
            _guard: guard,
            slot,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn users(&self, key: &NoteKey) -> usize {
        self.lanes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(key)
            .map_or(0, |lane| lane.users)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn is_empty(&self) -> bool {
        self.lanes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }
}

impl NoteWriteLock {
    /// Workspace of the note this lock covers.
    #[must_use]
    pub fn workspace_id(&self) -> &WorkspaceId {
        &self.slot.key.0
    }

    /// The note this lock covers.
    #[must_use]
    pub fn note_id(&self) -> &NoteId {
        &self.slot.key.1
    }

    /// Refuse a transaction unless this lock was taken from `store`'s
    /// registry.
    pub(crate) fn ensure_store(&self, lanes: &Arc<NoteWriteLanes>) -> Result<()> {
        if !Arc::ptr_eq(&self.slot.registry, lanes) {
            return Err(Error::Internal(format!(
                "note write lock for {}/{} was taken from another store",
                self.workspace_id().0,
                self.note_id().0
            )));
        }
        Ok(())
    }

    /// Refuse a write of `note` unless this lock was taken from `store`'s
    /// registry for exactly that note.
    pub(crate) fn ensure_covers(&self, lanes: &Arc<NoteWriteLanes>, note: &Note) -> Result<()> {
        self.ensure_store(lanes)?;
        if self.workspace_id() != &note.workspace_id || self.note_id() != &note.id {
            return Err(Error::Internal(format!(
                "note write lock for {}/{} cannot write note {}/{}",
                self.workspace_id().0,
                self.note_id().0,
                note.workspace_id.0,
                note.id.0
            )));
        }
        Ok(())
    }
}

impl Store {
    /// Take `note_id`'s content-write lock, waiting for the current holder.
    /// Every method that rewrites a note's text or metadata requires it. Hold it from
    /// the read a write derives from through its persist, and drop it before
    /// any follow-up that may write a note (locks never nest).
    pub async fn lock_note_content(
        &self,
        workspace_id: &WorkspaceId,
        note_id: &NoteId,
    ) -> NoteWriteLock {
        dispatch!(self, backend => backend.lock_note_content(workspace_id, note_id).await)
    }

    /// Open a cross-process serialized note write transaction under `lock`.
    ///
    /// On Postgres this opens a single write transaction (`begin_write()`),
    /// and [`NoteWriteTx::get_note`] locks the note row `FOR UPDATE`, so
    /// read→merge/mutate→persist cannot lose a compare-and-swap race to
    /// another process. On `SQLite` (already single-writer with an in-process
    /// [`NoteWriteLock`]) this is a zero-cost passthrough.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Internal`] if `lock` belongs to a different store, or
    /// any Postgres transaction-open error (`StoreBusy`, `NotOwner`, etc.).
    #[cfg_attr(
        not(feature = "postgres"),
        expect(clippy::unused_async, reason = "async on the postgres backend")
    )]
    pub async fn begin_note_write<'a>(
        &'a self,
        lock: &'a NoteWriteLock,
    ) -> Result<NoteWriteTx<'a>> {
        match &self.backend {
            Backend::Sqlite(sqlite) => {
                lock.ensure_store(&sqlite.note_write_lanes)?;
                Ok(NoteWriteTx {
                    lock,
                    inner: NoteWriteTxInner::Sqlite(sqlite),
                })
            }
            #[cfg(feature = "postgres")]
            Backend::Postgres(pg) => {
                let tx = crate::postgres::boxed_call(|| pg.begin_note_write(lock)).await?;
                Ok(NoteWriteTx {
                    lock,
                    inner: NoteWriteTxInner::Postgres(tx),
                })
            }
        }
    }

    /// Callers holding or awaiting `note_id`'s content-write lock. A test
    /// seam for observing that a writer is queued.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn note_content_lock_users(&self, workspace_id: &WorkspaceId, note_id: &NoteId) -> usize {
        dispatch!(self, backend => backend.note_content_lock_users(workspace_id, note_id))
    }

    /// `true` when no note's content-write lock is held or awaited. A test
    /// seam for checking that locks are released.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn note_content_locks_idle(&self) -> bool {
        dispatch!(self, backend => backend.note_content_locks_idle())
    }
}

impl crate::SqliteStore {
    pub async fn lock_note_content(
        &self,
        workspace_id: &WorkspaceId,
        note_id: &NoteId,
    ) -> NoteWriteLock {
        self.note_write_lanes
            .lock((workspace_id.clone(), note_id.clone()))
            .await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn note_content_lock_users(&self, workspace_id: &WorkspaceId, note_id: &NoteId) -> usize {
        self.note_write_lanes
            .users(&(workspace_id.clone(), note_id.clone()))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn note_content_locks_idle(&self) -> bool {
        self.note_write_lanes.is_empty()
    }
}

/// Cross-process serialized read-modify-write handle for one note, opened from
/// [`Store::begin_note_write`] under a [`NoteWriteLock`].
///
/// On Postgres, holds a single `WriteTx` (`begin_write()`) and locks the note
/// row `FOR UPDATE` on [`Self::get_note`]. On `SQLite`, forwards directly to
/// the store with no behavior change.
pub struct NoteWriteTx<'a> {
    lock: &'a NoteWriteLock,
    inner: NoteWriteTxInner<'a>,
}

enum NoteWriteTxInner<'a> {
    Sqlite(&'a SqliteStore),
    #[cfg(feature = "postgres")]
    Postgres(crate::postgres::PgNoteWriteTx<'a>),
}

impl NoteWriteTx<'_> {
    /// `true` when [`Self::get_note`] acquires a cross-process row lock
    /// (Postgres) so callers should always read fresh under the lock instead
    /// of reusing a pre-lock seed.
    #[must_use]
    pub fn locks_note_row(&self) -> bool {
        match &self.inner {
            NoteWriteTxInner::Sqlite(_) => false,
            #[cfg(feature = "postgres")]
            NoteWriteTxInner::Postgres(_) => true,
        }
    }

    /// Read the locked note row (on Postgres, with `SELECT ... FOR UPDATE`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::NotFound`] if the note does not exist, or
    /// [`Error::Internal`] on a store failure.
    pub async fn get_note(&mut self) -> Result<Note> {
        match &mut self.inner {
            NoteWriteTxInner::Sqlite(sqlite) => {
                sqlite
                    .get_note(self.lock.workspace_id(), self.lock.note_id())
                    .await
            }
            #[cfg(feature = "postgres")]
            NoteWriteTxInner::Postgres(tx) => crate::postgres::boxed_call(|| tx.get_note()).await,
        }
    }

    /// Read the locked note's metadata without loading its `content` body
    /// (on Postgres, with `SELECT ... FOR UPDATE`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::NotFound`] if the note does not exist, or
    /// [`Error::Internal`] on a store failure.
    pub async fn get_note_metadata(&mut self) -> Result<Note> {
        match &mut self.inner {
            NoteWriteTxInner::Sqlite(sqlite) => {
                sqlite
                    .get_note_metadata(self.lock.workspace_id(), self.lock.note_id())
                    .await
            }
            #[cfg(feature = "postgres")]
            NoteWriteTxInner::Postgres(tx) => {
                crate::postgres::boxed_call(|| tx.get_note_metadata()).await
            }
        }
    }

    /// Look up `agent_id`'s linked `task_note_id` inside this transaction
    /// without opening a second pool connection.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Internal`] on a store failure.
    pub async fn get_agent_session_task_note_id(
        &mut self,
        agent_id: &AgentId,
    ) -> Result<Option<NoteId>> {
        match &mut self.inner {
            NoteWriteTxInner::Sqlite(sqlite) => Ok(sqlite
                .get_agent_session_summary(agent_id)
                .await
                .ok()
                .and_then(|s| s.task_note_id.clone())),
            #[cfg(feature = "postgres")]
            NoteWriteTxInner::Postgres(tx) => {
                crate::postgres::boxed_call(|| tx.get_agent_session_task_note_id(agent_id)).await
            }
        }
    }

    /// Read another note in the same workspace inside this transaction.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NotFound`] if the note does not exist, or
    /// [`Error::Internal`] on a store failure.
    pub async fn get_note_by_id(&mut self, id: &NoteId) -> Result<Note> {
        match &mut self.inner {
            NoteWriteTxInner::Sqlite(sqlite) => sqlite.get_note(self.lock.workspace_id(), id).await,
            #[cfg(feature = "postgres")]
            NoteWriteTxInner::Postgres(tx) => {
                crate::postgres::boxed_call(|| tx.get_note_by_id(id)).await
            }
        }
    }

    /// Read a specific version snapshot of the locked note inside this
    /// transaction.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NotFound`] if the version does not exist, or
    /// [`Error::Internal`] on a store failure.
    pub async fn get_note_version(&mut self, v: i64) -> Result<NoteVersion> {
        match &mut self.inner {
            NoteWriteTxInner::Sqlite(sqlite) => {
                sqlite
                    .get_note_version(self.lock.workspace_id(), self.lock.note_id(), v)
                    .await
            }
            #[cfg(feature = "postgres")]
            NoteWriteTxInner::Postgres(tx) => {
                crate::postgres::boxed_call(|| tx.get_note_version(v)).await
            }
        }
    }

    /// Look up the merge-base version content at or before `rev` inside this
    /// transaction.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Internal`] on a store failure.
    pub async fn get_note_version_content_by_rev(&mut self, rev: i64) -> Result<Option<String>> {
        match &mut self.inner {
            NoteWriteTxInner::Sqlite(sqlite) => {
                sqlite
                    .get_note_version_content_by_rev(
                        self.lock.workspace_id(),
                        self.lock.note_id(),
                        rev,
                    )
                    .await
            }
            #[cfg(feature = "postgres")]
            NoteWriteTxInner::Postgres(tx) => {
                crate::postgres::boxed_call(|| tx.get_note_version_content_by_rev(rev)).await
            }
        }
    }

    /// List all comments on the locked note inside this transaction.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Internal`] on a store failure.
    pub async fn list_comments_in_workspace(&mut self) -> Result<Vec<Comment>> {
        match &mut self.inner {
            NoteWriteTxInner::Sqlite(sqlite) => {
                sqlite
                    .list_comments_in_workspace(self.lock.workspace_id(), self.lock.note_id())
                    .await
            }
            #[cfg(feature = "postgres")]
            NoteWriteTxInner::Postgres(tx) => {
                crate::postgres::boxed_call(|| tx.list_comments_in_workspace()).await
            }
        }
    }

    /// Persist a full-row content update and its version snapshot inside this
    /// transaction. Returns `(new_rev, new_version)`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Conflict`] on an `expected_version` mismatch,
    /// [`Error::NotFound`] if the note was deleted, or [`Error::Internal`] on
    /// a store failure.
    pub async fn update_note_with_version(
        &mut self,
        note: &Note,
        expected_version: Option<i64>,
        author: &NoteVersionAuthor,
        date: &str,
    ) -> Result<(i64, i64)> {
        match &mut self.inner {
            NoteWriteTxInner::Sqlite(sqlite) => {
                sqlite
                    .update_note_with_version(self.lock, note, expected_version, author, date)
                    .await
            }
            #[cfg(feature = "postgres")]
            NoteWriteTxInner::Postgres(tx) => {
                crate::postgres::boxed_call(|| {
                    tx.update_note_with_version(note, expected_version, author, date)
                })
                .await
            }
        }
    }

    /// Persist a metadata-only note update inside this transaction. Returns
    /// the new `rev`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Conflict`] on an `expected_version` mismatch,
    /// [`Error::NotFound`] if the note was deleted, or [`Error::Internal`] on
    /// a store failure.
    pub async fn update_note_metadata_versioned(
        &mut self,
        note: &Note,
        expected_version: Option<i64>,
    ) -> Result<i64> {
        match &mut self.inner {
            NoteWriteTxInner::Sqlite(sqlite) => {
                sqlite
                    .update_note_metadata_versioned(self.lock, note, expected_version)
                    .await
            }
            #[cfg(feature = "postgres")]
            NoteWriteTxInner::Postgres(tx) => {
                crate::postgres::boxed_call(|| {
                    tx.update_note_metadata_versioned(note, expected_version)
                })
                .await
            }
        }
    }

    /// Persist a metadata-only note update gated on `expected_version` and an
    /// active `agent_id` session link inside this transaction.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Internal`] on a store failure.
    pub async fn update_note_metadata_if_agent_linked(
        &mut self,
        note: &Note,
        expected_version: i64,
        agent_id: &AgentId,
    ) -> Result<Option<i64>> {
        match &mut self.inner {
            NoteWriteTxInner::Sqlite(sqlite) => {
                sqlite
                    .update_note_metadata_if_agent_linked(
                        self.lock,
                        note,
                        expected_version,
                        agent_id,
                    )
                    .await
            }
            #[cfg(feature = "postgres")]
            NoteWriteTxInner::Postgres(tx) => {
                crate::postgres::boxed_call(|| {
                    tx.update_note_metadata_if_agent_linked(note, expected_version, agent_id)
                })
                .await
            }
        }
    }

    /// Commit the transaction (no-op on `SQLite`).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Internal`] if the Postgres commit fails.
    #[cfg_attr(
        not(feature = "postgres"),
        expect(clippy::unused_async, reason = "async on the postgres backend")
    )]
    pub async fn commit(self) -> Result<()> {
        match self.inner {
            NoteWriteTxInner::Sqlite(_) => Ok(()),
            #[cfg(feature = "postgres")]
            NoteWriteTxInner::Postgres(tx) => crate::postgres::boxed_call(|| tx.commit()).await,
        }
    }

    /// Release the transaction without committing (rolling back on Postgres)
    /// so the caller can drop the parent [`NoteWriteLock`].
    pub fn rollback(self) {
        let _ = self.inner;
    }
}
