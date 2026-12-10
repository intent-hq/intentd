//! `services::tracked_changes_sweep` — prune `tracked_changes` rows stuck at a
//! working stage (intent-hq/intent#7266).
//!
//! An `unstaged`/`staged` attribution row leaves its working stage only when
//! a daemon commit or stage action picks its path up. A path git will never
//! report — git-ignored scratch, an untracked file since deleted, a file
//! reverted to `HEAD` or committed from a terminal — keeps its row forever,
//! bloating every `file-tracking.*` read and metrics recompute. This sweep
//! deletes such rows.
//!
//! A row is clean when git, asked by the repository that owns the path
//! ([`intent_git::attribution::classify_paths`], submodule-aware), reports the
//! path as [`PathState::Clean`]. A row is deleted only when **two consecutive
//! passes** (one [`DEFAULT_TRACKED_CHANGES_SWEEP_INTERVAL`] apart) both judge it clean with the same
//! `updated_at`, so a momentary clean state never costs attribution:
//!
//! - the daemon's own commits (`agentCommit`, accept-changes) advance HEAD
//!   before moving their rows to `committed`; a pass landing in that gap
//!   only marks the row, and the stage move rescues it before the next pass;
//! - a `git stash` / branch switch / rebase window shorter than the interval
//!   leaves the path dirty again by the confirming pass.
//!
//! The delete also matches each row's exact `updated_at` and working stage,
//! so a row re-recorded or committed after it was judged survives. Rows are
//! listed before each status scan, so every listed row's file write is
//! visible to that scan. Any scan failure deletes nothing; paths git cannot
//! judge ([`PathState::Unknown`]) are kept.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use intent_core::{Result, WorkspaceId};
use intent_git::attribution::PathState;
use intent_store::LeaseFence;
use tokio::time::Instant;

use crate::jobs::{JobClass, JobContext, JobFuture, JobHandler, JobNext, JobPlacement, JobSpec};
use crate::{git_ops, Services};

/// The job kind of the stale tracked-changes sweep ([`TrackedChangesSweepJob`]).
pub const TRACKED_CHANGES_SWEEP_JOB: &str = "git.tracked-changes-sweep";

/// Delay before the first sweep once the job's row is first seeded: keeps the
/// first scan out of the daemon's startup critical path. The first pass only
/// marks clean rows; the confirming pass one
/// [`DEFAULT_TRACKED_CHANGES_SWEEP_INTERVAL`] later deletes them.
pub const DEFAULT_TRACKED_CHANGES_SWEEP_START_DELAY: Duration = Duration::from_secs(120);

/// Interval between sweeps — also the minimum time a row must stay clean
/// before it is deleted. Locks already ignore clean paths between sweeps
/// (`agent_locks`), so this only bounds how long dead rows linger.
pub const DEFAULT_TRACKED_CHANGES_SWEEP_INTERVAL: Duration = Duration::from_secs(30 * 60);

/// The stale tracked-changes sweep as a periodic [`JobPlacement::RuntimeHost`]
/// job. The handler keeps the two-pass confirmation memory ([`CleanRows`] per
/// workspace) in process memory: after a restart or owner takeover the memory
/// starts empty, so the first pass only marks clean rows and the next pass
/// confirms and deletes them.
#[derive(Debug)]
pub struct TrackedChangesSweepJob {
    interval: Duration,
    start_delay: Duration,
    memory: Arc<tokio::sync::Mutex<HashMap<WorkspaceId, CleanRows>>>,
}

impl TrackedChangesSweepJob {
    #[must_use]
    pub fn new(interval: Duration, start_delay: Duration) -> Self {
        Self {
            interval,
            start_delay,
            memory: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        }
    }
}

impl Default for TrackedChangesSweepJob {
    fn default() -> Self {
        Self::new(
            DEFAULT_TRACKED_CHANGES_SWEEP_INTERVAL,
            DEFAULT_TRACKED_CHANGES_SWEEP_START_DELAY,
        )
    }
}

impl JobHandler for TrackedChangesSweepJob {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(TRACKED_CHANGES_SWEEP_JOB, self.interval)
            .with_class(JobClass::Upkeep)
            .with_first_delay(self.start_delay)
            .with_placement(JobPlacement::RuntimeHost)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let memory = Arc::clone(&self.memory);
        let min_confirm_age = self.interval;
        Box::pin(async move {
            let mut guard = memory.lock().await;
            let deleted = ctx
                .services()
                .sweep_stale_tracked_changes(&mut guard, min_confirm_age, Some(ctx.fence()))
                .await;
            if deleted > 0 {
                tracing::info!(deleted, "tracked-changes sweep: pass complete");
            }
            Ok(JobNext::Period)
        })
    }
}

/// One row's identity for confirmation: `(id, updated_at)`.
type RowKey = (String, String);

/// Rows a pass judged clean, mapped to the monotonic instant each row was
/// first observed clean in the current streak — the confirmation input of the
/// next pass. Requiring `now - first_seen >= min_confirm_age` preserves the
/// minimum confirmation window even if a job retries early (e.g. after a
/// transient `finish_job` failure or lease loss).
pub(crate) type CleanRows = HashMap<RowKey, Instant>;

/// The result of one workspace prune.
#[derive(Debug, Default)]
pub(crate) struct PruneOutcome {
    /// Rows deleted (clean in this pass and the previous one).
    pub(crate) deleted: u64,
    /// Rows clean in this pass but not yet confirmed.
    pub(crate) clean: CleanRows,
}

impl Services {
    /// One prune pass over `workspace_id`: judge its working-stage rows,
    /// delete those that were already judged clean (unchanged) by the
    /// previous pass (`previously_clean`), and return the newly clean ones
    /// for the next pass to confirm. After deleting, recompute the workspace
    /// metrics and publish `changes:metrics-changed` (which also re-triggers
    /// the agent-locks recompute). Remote, pathless, unreadable, or
    /// non-repository workspaces delete and mark nothing.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` when a store read or delete fails.
    #[cfg(test)]
    pub(crate) async fn prune_stale_tracked_changes(
        &self,
        workspace_id: &WorkspaceId,
        previously_clean: &CleanRows,
    ) -> Result<PruneOutcome> {
        self.prune_stale_tracked_changes_fenced(
            workspace_id,
            previously_clean,
            Duration::ZERO,
            None,
        )
        .await
    }

    async fn prune_stale_tracked_changes_fenced(
        &self,
        workspace_id: &WorkspaceId,
        previously_clean: &CleanRows,
        min_confirm_age: Duration,
        fence: Option<&LeaseFence>,
    ) -> Result<PruneOutcome> {
        let ws = self.store.get_workspace(workspace_id).await?;
        if ws.is_remote {
            return Ok(PruneOutcome::default());
        }
        let Some(worktree) = git_ops::worktree_path(&ws) else {
            return Ok(PruneOutcome::default());
        };
        // Missing checkout (intent-hq/intent#7183): nothing to scan, and the
        // shared presence map owns the one transition warning.
        if !self.worktree_presence.observe_workspace(&ws, &worktree) {
            return Ok(PruneOutcome::default());
        }
        // Listed before the scan starts — see the module docs.
        let rows: Vec<_> = self
            .store
            .list_tracked_changes(workspace_id)
            .await?
            .into_iter()
            .filter(|r| r.stage == "unstaged" || r.stage == "staged")
            .collect();
        if rows.is_empty() {
            return Ok(PruneOutcome::default());
        }
        let paths: Vec<String> = rows
            .iter()
            .map(|r| crate::file_tracking::normalize_path(&r.path))
            .collect();
        #[cfg(test)]
        if let Some(hook) = take_before_scan_hook(workspace_id) {
            hook().await;
        }
        // Confirm against the start of this scan and stamp newly clean rows at
        // scan completion so neither time spent on earlier workspaces nor slow
        // scan duration counts toward `min_confirm_age`.
        let scan_started_at = Instant::now();
        let scan_root = worktree.clone();
        let states = match tokio::task::spawn_blocking(move || {
            intent_git::attribution::classify_paths(&scan_root, &paths)
        })
        .await
        {
            Ok(Ok(states)) => states,
            Ok(Err(e)) => {
                tracing::debug!(
                    workspace = %workspace_id.0,
                    error = %e,
                    "tracked-changes sweep: status scan failed; nothing pruned"
                );
                return Ok(PruneOutcome::default());
            }
            Err(e) => {
                tracing::warn!(
                    workspace = %workspace_id.0,
                    error = %e,
                    "tracked-changes sweep: scan task failed; nothing pruned"
                );
                return Ok(PruneOutcome::default());
            }
        };
        let observed_at = Instant::now();
        let mut confirmed = Vec::new();
        let mut clean = CleanRows::new();
        for (row, state) in rows.into_iter().zip(states) {
            if state != PathState::Clean {
                continue;
            }
            let key = (row.id, row.updated_at);
            match previously_clean.get(&key) {
                Some(&first_seen)
                    if scan_started_at.saturating_duration_since(first_seen) >= min_confirm_age =>
                {
                    confirmed.push(key);
                }
                Some(&first_seen) => {
                    // Clean again, but the minimum confirmation interval has
                    // not elapsed yet (e.g. an early job retry): keep the
                    // original observation instant without deleting yet.
                    clean.insert(key, first_seen);
                }
                None => {
                    clean.insert(key, observed_at);
                }
            }
        }
        let mut outcome = PruneOutcome { deleted: 0, clean };
        if fence.is_some_and(LeaseFence::is_fired) {
            tracing::info!(
                workspace = %workspace_id.0,
                "tracked-changes sweep: job lease lost before delete; skipping"
            );
            return Ok(PruneOutcome::default());
        }
        if confirmed.is_empty() {
            return Ok(outcome);
        }
        outcome.deleted = self
            .store
            .delete_unchanged_working_tracked_changes(workspace_id, &confirmed)
            .await?;
        if outcome.deleted > 0 {
            tracing::info!(
                workspace = %workspace_id.0,
                deleted = outcome.deleted,
                "tracked-changes sweep: pruned working-stage rows for paths git reports clean"
            );
            self.recompute_and_publish_metrics(workspace_id).await;
        }
        Ok(outcome)
    }

    /// One sweep over every workspace holding working-stage rows, one
    /// workspace at a time, confirming against `memory` (the previous pass's
    /// clean rows per workspace) and replacing it with this pass's. Each
    /// workspace's prune runs as a finite `store_tasks` writer that inherits
    /// the job lease's write guard, so shutdown drains an in-flight delete +
    /// metrics publication instead of aborting it midway, and a lost job lease
    /// fences writes and stops the pass before the next workspace. A failure
    /// in one workspace is logged and does not stop the pass.
    /// Returns the total number of rows deleted.
    pub(crate) async fn sweep_stale_tracked_changes(
        &self,
        memory: &mut HashMap<WorkspaceId, CleanRows>,
        min_confirm_age: Duration,
        fence: Option<&LeaseFence>,
    ) -> u64 {
        let workspaces = match self
            .store
            .list_workspaces_with_working_tracked_changes()
            .await
        {
            Ok(ids) => ids,
            Err(e) => {
                tracing::warn!(error = %e, "tracked-changes sweep: listing workspaces failed");
                return 0;
            }
        };
        let mut previous = std::mem::take(memory);
        let mut next = HashMap::new();
        let mut interrupted = false;
        let mut total = 0;
        for workspace_id in workspaces {
            if self.settings_tasks.is_closed() {
                interrupted = true;
                break;
            }
            if fence.is_some_and(LeaseFence::is_fired) {
                tracing::info!("tracked-changes sweep: job lease lost mid-run; stopping");
                interrupted = true;
                break;
            }
            let services = self.clone();
            let id = workspace_id.clone();
            let prior = previous.remove(&workspace_id).unwrap_or_default();
            let task_fence = fence.cloned();
            let Some(prune) =
                self.store_tasks
                    .spawn_draining(intent_store::inherit_lease_write_guards(async move {
                        services
                            .prune_stale_tracked_changes_fenced(
                                &id,
                                &prior,
                                min_confirm_age,
                                task_fence.as_ref(),
                            )
                            .await
                    }))
            else {
                interrupted = true;
                break;
            };
            match prune.await {
                Ok(Ok(outcome)) => {
                    total += outcome.deleted;
                    if !outcome.clean.is_empty() {
                        next.insert(workspace_id, outcome.clean);
                    }
                }
                Ok(Err(e)) => tracing::warn!(
                    workspace = %workspace_id.0,
                    error = %e,
                    "tracked-changes sweep: workspace prune failed"
                ),
                Err(_) => {
                    interrupted = true;
                    break;
                }
            }
        }
        if !interrupted
            && !self.settings_tasks.is_closed()
            && !fence.is_some_and(LeaseFence::is_fired)
        {
            *memory = next;
        }
        total
    }
}

/// Test seam: a one-shot future run after a workspace's rows are listed and
/// before its status scan starts, to interleave a concurrent write.
#[cfg(test)]
type BeforeScanHook = Box<dyn FnOnce() -> intent_core::BoxFuture<'static, ()> + Send>;

#[cfg(test)]
static BEFORE_SCAN_HOOKS: std::sync::Mutex<Vec<(WorkspaceId, BeforeScanHook)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) fn set_before_scan_hook(workspace_id: &WorkspaceId, hook: BeforeScanHook) {
    BEFORE_SCAN_HOOKS
        .lock()
        .unwrap()
        .push((workspace_id.clone(), hook));
}

#[cfg(test)]
fn take_before_scan_hook(workspace_id: &WorkspaceId) -> Option<BeforeScanHook> {
    let mut hooks = BEFORE_SCAN_HOOKS.lock().unwrap();
    let at = hooks.iter().position(|(id, _)| id == workspace_id)?;
    Some(hooks.remove(at).1)
}

#[cfg(test)]
pub(crate) fn clear_before_scan_hooks(workspace_ids: &[&WorkspaceId]) {
    let mut hooks = BEFORE_SCAN_HOOKS.lock().unwrap();
    hooks.retain(|(id, _)| !workspace_ids.contains(&id));
}

#[cfg(test)]
mod tests;
