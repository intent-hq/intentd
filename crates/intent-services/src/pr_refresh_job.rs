//! The background PR refresh as a keyed job, [`PR_REFRESH_JOB`]
//! ([`PrRefreshJob`]), on the job runner of both daemons (`crate::jobs`).
//!
//! Each workspace the refresh serves (not archived, remote, retired or a
//! plain folder) has one `pr.refresh` row keyed by its id, which the
//! workspace's own writes keep (`intent_store`'s `pr_refresh_job_repo`).
//! One run ([`Services::refresh_workspace_prs_once`]):
//! 1. re-reads the workspace; when it is gone or no longer served the run
//!    returns [`JobNext::Remove`];
//! 2. computes its check interval, the shared idle tier
//!    (`workspace_check_cadence`): the run's next due time, so a workspace
//!    that was active recently is due sooner, and the cadence survives a
//!    restart;
//! 3. while the forge rate-limit pause is in force, makes no forge call and
//!    defers the run (a success, not a failure, with jitter) by at most an
//!    interval, so a pause lifted early does not hold the row to its old
//!    deadline. The run takes no tokens itself: each PR read takes its cost
//!    from the shared forge budget and settles it with its counted requests
//!    (`pr_discovery`), so an empty bucket defers those reads without a
//!    forge call or a failure (one summary WARN per repository), and the
//!    row comes back at its interval;
//! 4. refreshes the workspace's PR linkage, then each of its git roots'
//!    (forge work only; the local root upkeep is the `git.root-maintenance`
//!    job).
//!
//! The job lease makes the refresh single-flight per workspace across every
//! process of the tenant, and the run's writes guard it. Two other paths
//! use the same row:
//! - `pr.refreshAutomatic` runs the same body inline under the job lease when
//!   the row is due ([`Services::run_job_now`]), so its wire result stays
//!   synchronous; otherwise it answers `skipped`.
//! - An agent finishing (`agent:idle`) makes the row due now unless a run
//!   finished within the idle gate or one is in flight; an agent starting
//!   in an idle workspace pulls the row due within the active interval.

use std::time::Duration;

use intent_core::{Error, Result, Workspace, WorkspaceId, WorkspaceStatus};
use intent_store::{JobState, JobStatus, PR_REFRESH_JOB_KIND};

use crate::jobs::{JobClass, JobContext, JobFuture, JobHandler, JobNext, JobSpec};
use crate::pr_ops::PrRefreshOutcome;
use crate::{pr_discovery, pr_ops, Services};

/// The job kind of a workspace's background PR refresh; the key is the
/// workspace id.
pub const PR_REFRESH_JOB: &str = PR_REFRESH_JOB_KIND;

/// How long a run waits when the pause's end cannot be read.
const PAUSE_FALLBACK_WAIT: Duration = Duration::from_secs(60);

/// The background PR refresh of one workspace per run. See the
/// [module docs](self).
#[derive(Debug, Default)]
pub struct PrRefreshJob;

impl JobHandler for PrRefreshJob {
    fn spec(&self) -> JobSpec {
        JobSpec::keyed(PR_REFRESH_JOB, JobClass::Forge)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        Box::pin(async move {
            let workspace_id = WorkspaceId(ctx.run().key.clone());
            let (next, refreshed) = ctx
                .services()
                .refresh_workspace_prs_once(&workspace_id)
                .await?;
            // The workspace refresh's own errors are logged in the run; the
            // job goes on at its interval.
            drop(refreshed);
            Ok(next)
        })
    }
}

/// Whether the background PR refresh serves `ws`: the store's triggers
/// keep a row for exactly these (with the chief and home records left out).
pub(crate) fn served(ws: &Workspace) -> bool {
    !(ws.archived
        || ws.is_remote
        || ws.plain_folder
        || matches!(
            ws.status,
            WorkspaceStatus::Archived | WorkspaceStatus::Retired | WorkspaceStatus::Deleted
        ))
}

/// Whether `pr.refreshAutomatic` may run the refresh now: the row is due,
/// or its last run finished at least `interval` (the workspace's current
/// check interval) ago, or none finished since the last start. A run in
/// flight holds the job lease, so the call then skips; one whose holder died
/// is taken over once its lease lapses.
pub(crate) fn automatic_refresh_ready(status: &JobStatus, interval: Duration) -> bool {
    status.due_in.is_zero() || status.since_finished.is_none_or(|age| age >= interval)
}

/// `wait` plus up to a tenth of `interval`, so the keys a denial or a pause
/// deferred together do not all come back at once.
fn spread(wait: Duration, interval: Duration) -> Duration {
    wait + interval.mul_f64(0.1 * crate::jobs::unit_random())
}

impl Services {
    /// One background PR refresh of `workspace_id` (see the
    /// [module docs](self)): the next due time, and the workspace
    /// refresh's outcome (`Skipped` when no forge call was made).
    ///
    /// # Errors
    ///
    /// A store error reading the workspace, its interval or its roots. The
    /// workspace refresh's own error is the second value, not an error of
    /// the run.
    pub(crate) async fn refresh_workspace_prs_once(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<(JobNext, Result<PrRefreshOutcome>)> {
        let skipped = || Ok(PrRefreshOutcome::Skipped);
        let ws = match self.store.get_workspace(workspace_id).await {
            Ok(ws) => ws,
            Err(Error::NotFound(_)) => return Ok((JobNext::Remove, skipped())),
            Err(e) => return Err(e),
        };
        if !served(&ws) {
            return Ok((JobNext::Remove, skipped()));
        }
        let interval_secs = self
            .workspace_automatic_check_intervals(
                std::slice::from_ref(workspace_id),
                time::OffsetDateTime::now_utc(),
            )
            .await?
            .get(workspace_id)
            .copied()
            .unwrap_or(60);
        let interval = Duration::from_secs(interval_secs);
        let next = JobNext::After(interval);
        // No provider (no credentials, no gh setup): nothing to refresh.
        let sc = match pr_ops::resolve_source_control(
            self.source_control.clone(),
            self.github_api_base_uri.as_deref(),
            &self.secret_source(),
        )
        .await
        {
            Ok(sc) => sc,
            Err(error) => {
                tracing::debug!(workspace = %workspace_id, %error, "pr refresh: source control unavailable");
                return Ok((next, skipped()));
            }
        };
        // A paused budget consults the shared quota probe: the pause lifts
        // early once the quota has recovered (monorepo#2961).
        intent_sourcecontrol::traffic::with_caller(
            intent_sourcecontrol::traffic::Caller::WorkspaceRefresh,
            self.maybe_lift_rate_limit_pause(&sc),
        )
        .await;
        // The pause makes no forge call. It defers the run at most an
        // interval, so a pause lifted early releases the row on its cadence.
        if let Some(left) = self.sweep_rate_limit_remaining().await {
            return Ok((
                JobNext::After(spread(left.min(interval), interval)),
                skipped(),
            ));
        }
        let roots = self.store.list_workspace_git_roots(workspace_id).await?;
        let mut deferrals = pr_discovery::DeferralTally::default();
        let refreshed = pr_discovery::automatically_refresh(
            interval_secs,
            self.refresh_workspace_pr_with_sc(ws.clone(), &sc),
        )
        .await;
        match &refreshed {
            Err(Error::RateLimited(detail)) => {
                intent_sourcecontrol::traffic::with_caller(
                    intent_sourcecontrol::traffic::Caller::WorkspaceRefresh,
                    self.pause_sweeps_for_rate_limit(&sc, detail),
                )
                .await;
                // The roots would hit the same limit: they wait for the
                // pause, as the workspace does.
                let left = self
                    .sweep_rate_limit_remaining()
                    .await
                    .unwrap_or(PAUSE_FALLBACK_WAIT);
                return Ok((
                    JobNext::After(spread(left.min(interval), interval)),
                    refreshed,
                ));
            }
            Err(e) if pr_discovery::is_budget_deferral(e) => {
                tracing::debug!(workspace = %workspace_id, "pr refresh: workspace refresh deferred by request budget");
                deferrals.workspace(ws.repo());
            }
            Err(error) => {
                tracing::warn!(workspace = %workspace_id, %error, "pr refresh: workspace refresh failed");
            }
            Ok(_) => {}
        }
        self.sweep_workspace_git_roots_tallied(&ws, roots, &sc, interval_secs, &mut deferrals)
            .await;
        deferrals.log(&self.pr_discovery);
        Ok((next, refreshed))
    }

    /// `pr.refreshAutomatic`: one [`Self::refresh_workspace_prs_once`] run
    /// inline under the workspace's `pr.refresh` job lease once its last run
    /// finished at least its current check interval ago (or the row is due),
    /// recorded as the runner records a run; `Skipped` otherwise (a recent
    /// check, a run in flight on any process, the rate-limit pause, or no
    /// row).
    pub(crate) async fn refresh_workspace_pr_automatically(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<PrRefreshOutcome> {
        // The pause defers the call without touching the row's cadence.
        if self.sweeps_rate_limited().await {
            return Ok(PrRefreshOutcome::Skipped);
        }
        let interval = self
            .workspace_automatic_check_intervals(
                std::slice::from_ref(workspace_id),
                time::OffsetDateTime::now_utc(),
            )
            .await?
            .get(workspace_id)
            .copied()
            .map_or(Duration::from_secs(60), Duration::from_secs);
        let services = self.clone();
        let workspace_id = workspace_id.clone();
        let caller = intent_core::current_caller().unwrap_or(intent_core::Caller::Daemon);
        let wire = intent_core::caller::current_wire_credential();
        // Owned by the store writers, so a client that goes away does not
        // cut the run short between its writes and its finish.
        let owner = self
            .store_tasks
            .spawn_draining(intent_sourcecontrol::traffic::inherit_context(
                intent_core::with_caller(
                    caller,
                    intent_core::caller::with_wire_credential(wire, async move {
                        services
                            .run_job_now(
                                PR_REFRESH_JOB,
                                workspace_id.as_str(),
                                JobClass::Forge,
                                true,
                                |status| automatic_refresh_ready(status, interval),
                                |_| services.refresh_workspace_prs_once(&workspace_id),
                            )
                            .await
                    }),
                ),
            ))
            .ok_or_else(|| Error::Internal("PR refresh writers are shutting down".into()))?;
        let ran = owner
            .await
            .map_err(|e| Error::Internal(format!("PR refresh worker failed: {e}")))??;
        ran.unwrap_or(Ok(PrRefreshOutcome::Skipped))
    }

    /// Test hook: the automatic refresh of `pr.refreshAutomatic`, without
    /// its membership check; the outcome as on the wire.
    ///
    /// # Errors
    /// As the refresh.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub async fn refresh_workspace_pr_automatically_for_test(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<&'static str> {
        self.refresh_workspace_pr_automatically(workspace_id)
            .await
            .map(PrRefreshOutcome::as_wire_str)
    }

    /// The `agent:idle` nudge: makes `workspace_id`'s `pr.refresh` row due
    /// now, unless a run finished within `gate` or one is in flight (a check
    /// that recent already serves the idle agent). No forge call here.
    pub(crate) async fn nudge_pr_refresh_job(&self, workspace_id: &WorkspaceId, gate: Duration) {
        let status = match self
            .store
            .job_status(PR_REFRESH_JOB, workspace_id.as_str())
            .await
        {
            Ok(Some(status)) if status.state == JobState::Scheduled => status,
            Ok(_) => return,
            Err(error) => {
                tracing::debug!(workspace = %workspace_id, %error, "idle PR refresh: reading the job failed");
                return;
            }
        };
        let running = status.started && !status.finished;
        let fresh = status.since_finished.is_some_and(|age| age < gate);
        if running || fresh {
            return;
        }
        if let Err(error) = self
            .pull_job_due(PR_REFRESH_JOB, workspace_id.as_str(), Duration::ZERO)
            .await
        {
            tracing::debug!(workspace = %workspace_id, %error, "idle PR refresh: waking the job failed");
        }
    }

    /// An agent started in an idle workspace: its interval drops to the
    /// active one, so its `pr.refresh` row is pulled due within it. In the
    /// background (a store write), never holding up the turn.
    pub(crate) fn pull_pr_refresh_on_activity(&self, workspace_id: &WorkspaceId) {
        let services = self.clone();
        let workspace_id = workspace_id.clone();
        let within = self.pr_monitor_poll_interval();
        let _ = self.store_tasks.spawn_draining(async move {
            if let Err(error) = services
                .pull_job_due(PR_REFRESH_JOB, workspace_id.as_str(), within)
                .await
            {
                tracing::debug!(workspace = %workspace_id, %error, "pr refresh: pulling the job on activity failed");
            }
        });
    }

    /// Runs every due `pr.refresh` job here, one at a time, as one runner
    /// pass would; how many ran. For tests that drive the refresh without a
    /// runner.
    #[cfg(test)]
    pub(crate) async fn run_due_pr_refresh_jobs(&self) -> usize {
        let due = self
            .store
            .due_jobs_fair(&[PR_REFRESH_JOB], u32::MAX)
            .await
            .expect("read the due pr.refresh jobs");
        let mut ran = 0;
        for job in due {
            let id = WorkspaceId(job.key.clone());
            let done = self
                .run_job_now(
                    PR_REFRESH_JOB,
                    &job.key,
                    JobClass::Forge,
                    true,
                    |status| status.due_in.is_zero(),
                    |_| self.refresh_workspace_prs_once(&id),
                )
                .await
                .expect("run a pr.refresh job");
            if done.is_some() {
                ran += 1;
            }
        }
        ran
    }

    /// Moves `workspace_id`'s `pr.refresh` row `seconds` into the past: its
    /// due time and its last run's start and finish. For tests.
    #[cfg(test)]
    pub(crate) async fn age_pr_refresh_job(&self, workspace_id: &WorkspaceId, seconds: u64) {
        assert!(
            self.store
                .age_job(
                    PR_REFRESH_JOB,
                    workspace_id.as_str(),
                    Duration::from_secs(seconds)
                )
                .await
                .unwrap(),
            "a pr.refresh row"
        );
    }
}
