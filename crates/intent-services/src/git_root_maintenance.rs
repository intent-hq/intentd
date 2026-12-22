//! Local git-root maintenance as a periodic job, [`GIT_ROOT_MAINTENANCE_JOB`]
//! ([`GitRootMaintenanceJob`]), on the job runner of both daemons
//! (`crate::jobs`): the desktop daemon's and each orchestrator tenant's.
//!
//! One run walks the active workspaces (not plain folders, remote or
//! archived ones) and, for each due one
//! ([`crate::pr_ops::local_root_maintenance_due`]):
//! 1. auto-detects the worktree's initialized git submodules (`.gitmodules`
//!    entries with a nested `.git`) and registers them as `source: "auto"`
//!    roots. Already-tracked paths are left untouched, and a root removed
//!    with `ws.git.unregisterRoot` comes back while the submodule exists;
//! 2. prunes roots whose path is gone: only a positive
//!    `NotFound`/`NotADirectory` stat prunes (emitting
//!    `gitRoot:unregistered`); any other stat error logs and skips;
//! 3. backfills a NULL `registered_commit_sha` with the root's current HEAD
//!    through the `IS NULL`-guarded store write.
//!
//! The job runs every three minutes. A run maintains the workspaces active
//! in the last 30 minutes; the first run after a runner starts and every
//! tenth run after it maintain all of them (about every 30 minutes). The
//! run counter is process-local: the work needs the worktrees on disk, so it
//! runs on the process that holds them, which today is the only runner (only
//! the owner runs jobs). A runner in a process without the worktrees would
//! prune every root as gone, so it needs gating first, and a full-run count
//! shared by alternating processes would then belong in the job's state.
//!
//! The per-root PR refresh (forge work) runs in each workspace's
//! `pr.refresh` job (`Services::sweep_workspace_git_roots_tallied`), so disk
//! and forge work are apart. Every step is fail-soft per root and
//! idempotent, so a repeated run is harmless. One run at a time per tenant
//! across processes (the job lease); a run whose lease was lost stops
//! before the next workspace.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use intent_core::{GitRemoteUrl, Workspace, WorkspaceGitRootId, WorkspaceListFilter};
use intent_store::LeaseFence;
use time::OffsetDateTime;

use crate::jobs::{JobClass, JobContext, JobFuture, JobHandler, JobNext, JobPlacement, JobSpec};
use crate::{
    git_ops, git_root_changed_event, now_iso, pr_ops, publish_event, Services, GIT_ROOT_UPDATED,
    SWEEP_INTER_WORKSPACE_PAUSE,
};

/// The job kind of the git-root maintenance ([`GitRootMaintenanceJob`]).
pub const GIT_ROOT_MAINTENANCE_JOB: &str = "git.root-maintenance";

/// Time between runs: the old loop's three-minute active scan cadence.
pub const DEFAULT_GIT_ROOT_MAINTENANCE_INTERVAL: Duration = Duration::from_secs(180);

/// Delay before the first run once the job's row is first seeded: the old
/// loop's first tick.
pub const DEFAULT_GIT_ROOT_MAINTENANCE_START_DELAY: Duration = Duration::from_secs(60);

/// Every this many runs (and the first) maintain idle workspaces too.
pub const FULL_RUN_EVERY: u64 = 10;

/// The git-root maintenance as a periodic job. See the [module docs](self).
#[derive(Debug)]
pub struct GitRootMaintenanceJob {
    interval: Duration,
    start_delay: Duration,
    /// Runs started by this handler (this process).
    runs: Arc<AtomicU64>,
}

impl GitRootMaintenanceJob {
    #[must_use]
    pub fn new(interval: Duration, start_delay: Duration) -> Self {
        Self {
            interval,
            start_delay,
            runs: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Count a run, and whether it maintains every workspace (the first
    /// run and every [`FULL_RUN_EVERY`]th one after it).
    #[must_use]
    pub fn next_run_is_full(&self) -> bool {
        self.runs
            .fetch_add(1, Ordering::Relaxed)
            .is_multiple_of(FULL_RUN_EVERY)
    }
}

impl Default for GitRootMaintenanceJob {
    fn default() -> Self {
        Self::new(
            DEFAULT_GIT_ROOT_MAINTENANCE_INTERVAL,
            DEFAULT_GIT_ROOT_MAINTENANCE_START_DELAY,
        )
    }
}

impl JobHandler for GitRootMaintenanceJob {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(GIT_ROOT_MAINTENANCE_JOB, self.interval)
            .with_class(JobClass::Upkeep)
            .with_first_delay(self.start_delay)
            .with_placement(JobPlacement::RuntimeHost)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let full = self.next_run_is_full();
        Box::pin(async move {
            // Per-root failures are logged; the run still succeeds and the
            // next one is a period later, as the loop's next tick was.
            let report = ctx
                .services()
                .maintain_git_roots(full, OffsetDateTime::now_utc(), Some(ctx.fence()))
                .await;
            tracing::debug!(
                full,
                workspaces = report.workspaces,
                "git root maintenance: run complete"
            );
            Ok(JobNext::Period)
        })
    }
}

/// What one maintenance run did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GitRootMaintenanceReport {
    /// Workspaces whose roots this run maintained.
    pub workspaces: usize,
}

impl Services {
    /// One maintenance run over the active workspaces: every eligible one
    /// when `full`, else those active in the 30 minutes before `now`. Stops
    /// before the next workspace once `fence` fired or the drain began.
    pub(crate) async fn maintain_git_roots(
        &self,
        full: bool,
        now: OffsetDateTime,
        fence: Option<&LeaseFence>,
    ) -> GitRootMaintenanceReport {
        let mut report = GitRootMaintenanceReport::default();
        if !self.repository_host().holds_local_mirror() {
            return report;
        }
        let workspaces = match self
            .store
            .list_workspaces(WorkspaceListFilter::ACTIVE)
            .await
        {
            Ok(list) => list,
            Err(e) => {
                tracing::warn!(error = %e, "git root maintenance: listing workspaces failed");
                return report;
            }
        };
        let mut first = true;
        for ws in workspaces {
            if ws.is_remote
                || ws.archived
                || ws.plain_folder
                || !pr_ops::local_root_maintenance_due(&ws, full, now)
            {
                continue;
            }
            if self.settings_tasks.is_closed() {
                break;
            }
            if fence.is_some_and(LeaseFence::is_fired) {
                tracing::info!("git root maintenance: job lease lost mid-run; stopping");
                break;
            }
            // Release the SQLite pool slot between workspaces so queued
            // interactive acquires win it (intent-hq/monorepo#703).
            if !first {
                tokio::time::sleep(SWEEP_INTER_WORKSPACE_PAUSE).await;
            }
            first = false;
            // Each workspace's maintenance runs on a writer task of its own
            // that inherits the job lease's write guard, so a run the job
            // runner drops (its lease lost, the drain) cannot cut a root
            // write short between its commit and its `gitRoot:*` event.
            let this = self.clone();
            let Some(task) =
                self.store_tasks
                    .spawn_draining(intent_store::inherit_lease_write_guards(async move {
                        this.maintain_workspace_git_roots(&ws).await;
                    }))
            else {
                // The writer tasks are closed: the daemon is stopping.
                break;
            };
            if let Err(e) = task.await {
                tracing::warn!(error = %e, "git root maintenance: workspace task failed");
                continue;
            }
            report.workspaces += 1;
        }
        report
    }

    /// Maintain one workspace's git roots: submodule auto-detect, prune and
    /// commit-SHA backfill (see the [module docs](self)). Fail-soft per
    /// root. A remote, archived or plain-folder workspace is left alone.
    pub(crate) async fn maintain_workspace_git_roots(&self, ws: &Workspace) {
        if !self.repository_host().holds_local_mirror() {
            return;
        }
        if ws.is_remote || ws.archived || ws.plain_folder {
            return;
        }
        if let Some(worktree) = git_ops::worktree_path(ws) {
            self.register_workspace_submodules(ws, &worktree).await;
        }
        let roots = match self.store.list_workspace_git_roots(&ws.id).await {
            Ok(roots) => roots,
            Err(e) => {
                tracing::warn!(
                    workspace = %ws.id.as_str(),
                    error = %e,
                    "git root maintenance: listing roots failed"
                );
                return;
            }
        };
        for root in roots {
            // Auto-prune only on a genuine path-gone (`NotFound`, or a
            // parent component that is no longer a directory). Roots may
            // live anywhere on the host (network/FUSE mounts included), so a
            // transient `PermissionDenied`/EIO must never delete an
            // agent-registered root with its attribution and PR history —
            // those kinds log and skip the root until the next run.
            if let Err(e) = tokio::fs::metadata(&root.path).await {
                match e.kind() {
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory => {
                        if let Err(e) = self.unregister_git_root(&root.id).await {
                            tracing::warn!(
                                workspace = %ws.id.as_str(),
                                git_root = %root.id.as_str(),
                                error = %e,
                                "git root maintenance: auto-prune failed"
                            );
                        }
                    }
                    _ => {
                        tracing::warn!(
                            workspace = %ws.id.as_str(),
                            git_root = %root.id.as_str(),
                            error = %e,
                            "git root maintenance: root path unreadable, skipping (not pruned)"
                        );
                    }
                }
                continue;
            }
            // Best-effort backfill: stamp a NULL `registered_commit_sha`
            // with the root's CURRENT HEAD. The store write is `IS
            // NULL`-guarded, so a set value is never overwritten; a still
            // unreadable HEAD leaves the row NULL for the next run.
            if root.registered_commit_sha.is_some() {
                continue;
            }
            let Some(sha) = Self::read_git_root_head_sha(std::path::Path::new(&root.path)).await
            else {
                continue;
            };
            let ts = now_iso();
            match self
                .store
                .backfill_workspace_git_root_commit_sha(&root.id, &sha, &ts)
                .await
            {
                Ok(true) => {
                    let mut root = root;
                    root.registered_commit_sha = Some(sha);
                    root.updated_at = ts;
                    publish_event(
                        self.event_bus.as_ref(),
                        git_root_changed_event(GIT_ROOT_UPDATED, &root),
                    )
                    .await;
                }
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!(
                        workspace = %ws.id.as_str(),
                        git_root = %root.id.as_str(),
                        error = %e,
                        "git root maintenance: commit-sha backfill failed"
                    );
                }
            }
        }
    }

    /// Register the worktree's initialized submodules that are not tracked
    /// yet as `source: "auto"` roots.
    async fn register_workspace_submodules(&self, ws: &Workspace, worktree: &std::path::Path) {
        let gitmodules = tokio::fs::read_to_string(worktree.join(".gitmodules"))
            .await
            .unwrap_or_default();
        let primary = intent_core::canonicalize_async(worktree).await.ok();
        for rel in git_ops::parse_gitmodules_paths(&gitmodules) {
            let Ok(canonical) = intent_core::canonicalize_async(worktree.join(&rel)).await else {
                continue;
            };
            // Only initialized submodules (a nested `.git` entry) are
            // registrable roots; the primary root stays implicit.
            if !canonical.join(".git").exists() || primary.as_ref() == Some(&canonical) {
                continue;
            }
            let path = canonical.to_string_lossy().into_owned();
            match self
                .store
                .find_workspace_git_root_by_path(&ws.id, &path)
                .await
            {
                // Already tracked — no churn (a re-register upsert would
                // emit `gitRoot:updated` on every run).
                Ok(Some(_)) => continue,
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(
                        workspace = %ws.id.as_str(),
                        error = %e,
                        "git root maintenance: root lookup failed"
                    );
                    continue;
                }
            }
            // Best-effort repo detection, mirroring `ws.git.registerRoot`;
            // non-GitHub remotes leave owner/name unset. The remote read is
            // git I/O (roots may live on network/FUSE mounts), so it runs on
            // the blocking pool — never inline on the runtime.
            let origin_dir = canonical.clone();
            let (repo_owner, repo_name) =
                tokio::task::spawn_blocking(move || intent_git::remote::origin_url(&origin_dir))
                    .await
                    .ok()
                    .and_then(std::result::Result::ok)
                    .flatten()
                    .and_then(|url| GitRemoteUrl::parse(&url)?.github_repo())
                    .map_or((None, None), |r| (Some(r.owner), Some(r.name)));
            // Stamp the root's HEAD at registration time (fail-soft:
            // unreadable HEAD ⇒ NULL, backfilled by a later run).
            let registered_commit_sha = Self::read_git_root_head_sha(&canonical).await;
            let ts = now_iso();
            let root = intent_core::WorkspaceGitRoot {
                id: WorkspaceGitRootId::new(),
                workspace_id: ws.id.clone(),
                path,
                source: intent_core::WorkspaceGitRootSource::Auto,
                repo_owner,
                repo_name,
                registered_by_agent_ids: vec![],
                registered_commit_sha,
                pr_number: None,
                pr_url: None,
                pr_status: None,
                pull_requests: None,
                created_at: ts.clone(),
                updated_at: ts,
            };
            if let Err(e) = self.register_git_root_existing(&root).await {
                tracing::warn!(
                    workspace = %ws.id.as_str(),
                    path = %root.path,
                    error = %e,
                    "git root maintenance: submodule auto-register failed"
                );
            }
        }
    }
}
