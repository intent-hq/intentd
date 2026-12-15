//! Pre-write baselines for changed-only task projection events.
use crate::{CommittedEvents, NewEvent, Store};
use intent_core::{Result, TaskListResult, WorkspaceId};
use std::{
    collections::HashMap,
    sync::{atomic::Ordering, Arc, Mutex},
};

type Baseline = Arc<tokio::sync::Mutex<Option<TaskListResult>>>;

/// The event bus holds a workspace's lock through projection and publication.
/// Independent workspaces never block each other's note mutations. Baselines
/// are process-local; reconnects hydrate from the authoritative store.
#[derive(Default)]
pub struct TaskEventBaselines {
    workspaces: Mutex<HashMap<WorkspaceId, Baseline>>,
}

impl TaskEventBaselines {
    /// Serialize projection publication for one workspace.
    ///
    /// # Panics
    /// Panics if the baseline registry mutex was poisoned.
    pub async fn lock(
        &self,
        workspace_id: &WorkspaceId,
    ) -> tokio::sync::OwnedMutexGuard<Option<TaskListResult>> {
        let baseline = self
            .workspaces
            .lock()
            .expect("task baseline registry")
            .entry(workspace_id.clone())
            .or_default()
            .clone();
        baseline.lock_owned().await
    }

    /// Release the baseline when a workspace is deleted.
    ///
    /// # Panics
    /// Panics if the baseline registry mutex was poisoned.
    pub fn remove(&self, workspace_id: &WorkspaceId) {
        self.workspaces
            .lock()
            .expect("task baseline registry")
            .remove(workspace_id);
    }
}

/// A workspace's last published task projection as the store keeps it for
/// every process of a shared tenant (Postgres; see
/// [`Store::shares_task_baselines`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedTaskBaseline {
    /// Bumped by every [`Store::commit_task_projection`]; its compare-and-swap
    /// key.
    pub version: i64,
    pub snapshot: TaskListResult,
}

impl Store {
    /// Enable task projection events and obtain their shared publication baselines.
    #[must_use]
    pub fn task_event_baselines(&self) -> Arc<TaskEventBaselines> {
        dispatch!(self, backend => backend.task_event_baselines())
    }

    /// Whether other processes publish this tenant's task projections too
    /// (Postgres). Then a projection diffs against
    /// [`Self::task_projection_baseline`] and commits with
    /// [`Self::commit_task_projection`]; the in-memory baseline of
    /// [`TaskEventBaselines`] only serializes this process's publications.
    /// `SQLite` has one process, so its in-memory baseline is the baseline.
    #[must_use]
    pub fn shares_task_baselines(&self) -> bool {
        match &self.backend {
            crate::Backend::Sqlite(_) => false,
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(_) => true,
        }
    }

    /// The workspace's last published task projection, `None` before the
    /// first. Always `None` on `SQLite` (see [`Self::shares_task_baselines`]).
    ///
    /// # Errors
    ///
    /// `Error::Internal` if the read or the snapshot's decoding fails.
    #[cfg_attr(
        not(feature = "postgres"),
        expect(
            clippy::unused_async,
            reason = "only the Postgres backend awaits; the signature is shared"
        )
    )]
    pub async fn task_projection_baseline(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Option<SharedTaskBaseline>> {
        match &self.backend {
            crate::Backend::Sqlite(_) => {
                let _ = workspace_id;
                Ok(None)
            }
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(backend) => {
                crate::postgres::boxed_call(|| backend.task_projection_baseline(workspace_id)).await
            }
        }
    }

    /// Publish a task projection: in one write transaction, replace the
    /// workspace's baseline with `snapshot` if it is still the one at
    /// `expected_version` (`None`: no baseline yet), and append `events`
    /// (the diff against that baseline), which go to `after_commit` once
    /// committed. `Ok(false)` when another process published first: nothing
    /// is written; read the baseline again and recompute the diff.
    ///
    /// # Errors
    ///
    /// `Error::NotFound` when the workspace is gone; `Error::InvalidInput` on
    /// `SQLite` (its baseline is in memory); otherwise a write error. Nothing
    /// is written or handed off on an error.
    #[cfg_attr(
        not(feature = "postgres"),
        expect(
            clippy::unused_async,
            reason = "only the Postgres backend awaits; the signature is shared"
        )
    )]
    pub async fn commit_task_projection(
        &self,
        workspace_id: &WorkspaceId,
        expected_version: Option<i64>,
        snapshot: &TaskListResult,
        events: &[NewEvent],
        after_commit: Arc<dyn CommittedEvents>,
    ) -> Result<bool> {
        match &self.backend {
            crate::Backend::Sqlite(_) => {
                let _ = (
                    workspace_id,
                    expected_version,
                    snapshot,
                    events,
                    after_commit,
                );
                Err(intent_core::Error::InvalidInput(
                    "task projection baselines are process-local on SQLite".into(),
                ))
            }
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(backend) => {
                crate::postgres::boxed_call(|| {
                    backend.commit_task_projection(
                        workspace_id,
                        expected_version,
                        snapshot,
                        events,
                        after_commit,
                    )
                })
                .await
            }
        }
    }
}

impl crate::SqliteStore {
    pub fn task_event_baselines(&self) -> Arc<TaskEventBaselines> {
        self.process_flags
            .task_events_enabled
            .store(true, Ordering::Release);
        self.task_event_baselines.clone()
    }

    /// Capture the first baseline BEFORE a mutation, never on an initial read.
    /// This avoids falsely reporting a statistics change on the first ordinary
    /// note edit after restart. Once primed, writes perform no additional query.
    pub(crate) async fn prepare_task_events(&self, workspace_id: &WorkspaceId) {
        if !self
            .process_flags
            .task_events_enabled
            .load(Ordering::Acquire)
        {
            return;
        }
        let mut baseline = self.task_event_baselines.lock(workspace_id).await;
        if baseline.is_some() {
            return;
        }
        match Box::pin(self.list_workspace_tasks(workspace_id, None)).await {
            Ok(snapshot) => {
                *baseline = Some(snapshot);
            }
            Err(error) => tracing::warn!(%workspace_id, %error, "task event baseline unavailable"),
        }
    }
}
