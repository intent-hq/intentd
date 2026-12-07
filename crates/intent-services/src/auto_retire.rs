//! Automatic purge (PROTOCOL §5.1 "Automatic purge", §5.12
//! `workspace.purgeArchivedAfterDays`, formerly
//! `workspace.autoRetireArchivedAfterDays`): a periodic sweep that retires
//! (purges the folder of) every workspace archived longer than the
//! configured number of days, through the same path and `workspace:updated`
//! delta as `workspace.retire`.
//!
//! The setting is read live at every sweep (absent = off). Remote,
//! guest-shared and retire-unsupported workspaces are skipped, and so is a
//! workspace with a pending grace-window delete, and one whose folder holds
//! work the purge would destroy. For a linked worktree that is
//! [`crate::local_work::LocalWorkRule::Purge`]: uncommitted changes in any
//! root, unpushed commits in a secondary root inside the folder (unless a
//! merged PR covers that root's `HEAD`), or a root that could not be
//! evaluated. A standalone `cow` / `direct` checkout is its own repository,
//! so its branches exist nowhere else: it takes the stricter
//! [`crate::local_work::LocalWorkRule::PurgeStandalone`] deep scan of every
//! repository in the folder, after its remote agents are stopped and their
//! machines' last pushes have landed; a machine that has not confirmed yet
//! skips the workspace until the next sweep. Each workspace is retired
//! independently: a
//! failure is logged and counted, never aborts the sweep. Retired rows are
//! not archived-and-due any more, so a sweep is idempotent. The sweep
//! summary counts skips per reason, so a setting that cannot act on most
//! workspaces is visible in the log.
//!
//! The sweep runs as the hourly job [`AUTO_RETIRE_JOB`] ([`AutoRetireJob`])
//! on the job runner of both daemons (`crate::jobs`), where orchestration
//! runs (not node mode). Each purge runs on a store writer task that
//! inherits the job lease's write guard: on Postgres a run whose job lease
//! was lost commits no flip (`LeaseLost`, the workspace stays archived and
//! untouched) and the sweep stops before the next workspace (also once the
//! job fence fired or the drain began). A run the runner drops cannot cut a
//! started purge short, and once the flip committed the rest of the purge
//! no longer guards the job lease, so every workspace ends either retired
//! (folder removed) or untouched. Unlike the old loop, which was aborted, a
//! purge in flight is finished at shutdown (the writer tasks drain).

use std::time::Duration;

use intent_core::{Error, Workspace, WorkspaceListFilter};
use intent_store::LeaseFence;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::jobs::{JobContext, JobFuture, JobHandler, JobNext, JobSpec};
use crate::retire::RetireAttempt;
use crate::Services;

/// The job kind of the auto-retire sweep ([`AutoRetireJob`]).
pub const AUTO_RETIRE_JOB: &str = "workspace.auto-retire";

/// Time between sweeps. The window is configured in days.
pub const DEFAULT_AUTO_RETIRE_INTERVAL: Duration = Duration::from_secs(3600);

/// Delay before the first sweep once the job's row is first seeded, so it
/// stays clear of the startup burst.
pub const DEFAULT_AUTO_RETIRE_START_DELAY: Duration = Duration::from_secs(120);

/// The auto-retire sweep as a periodic job: one sweep per run, reading
/// `workspace.purgeArchivedAfterDays` live (absent = off: the run retires
/// nothing and the job stays on its period), every `interval`, the first
/// `start_delay` after its row is first seeded. A row that exists keeps its
/// due time, so a restart runs an overdue sweep on the runner's first pass.
/// See the [module docs](self).
#[derive(Debug, Clone, Copy)]
pub struct AutoRetireJob {
    interval: Duration,
    start_delay: Duration,
}

impl AutoRetireJob {
    #[must_use]
    pub fn new(interval: Duration, start_delay: Duration) -> Self {
        Self {
            interval,
            start_delay,
        }
    }
}

impl Default for AutoRetireJob {
    fn default() -> Self {
        Self::new(
            DEFAULT_AUTO_RETIRE_INTERVAL,
            DEFAULT_AUTO_RETIRE_START_DELAY,
        )
    }
}

impl JobHandler for AutoRetireJob {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(AUTO_RETIRE_JOB, self.interval).with_first_delay(self.start_delay)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        Box::pin(async move {
            // Per-workspace failures are logged and counted; the run still
            // succeeds and the next one is a period later, as the loop's
            // next tick was.
            let services = ctx.services();
            let days = crate::settings::purge_archived_after_days(&services.effective_settings());
            let report = services
                .sweep_auto_retire_fenced(days, OffsetDateTime::now_utc(), Some(ctx.fence()))
                .await;
            if report != AutoRetireReport::default() {
                tracing::info!(
                    retired = report.retired,
                    skipped = report.skipped,
                    skipped_unsupported = report.skipped_unsupported,
                    skipped_local_work = report.skipped_local_work,
                    skipped_remote_agents = report.skipped_remote_agents,
                    skipped_shared = report.skipped_shared,
                    skipped_pending_delete = report.skipped_pending_delete,
                    skipped_undated = report.skipped_undated,
                    skipped_no_longer_due = report.skipped_no_longer_due,
                    failed = report.failed,
                    "auto-retire: sweep complete"
                );
            }
            Ok(JobNext::Period)
        })
    }
}

/// What one auto-retire sweep did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AutoRetireReport {
    /// Workspaces retired by this sweep.
    pub retired: usize,
    /// Overdue-looking archived workspaces skipped, for any reason: the sum
    /// of the `skipped_*` counts.
    pub skipped: usize,
    /// Skipped as retire-unsupported (remote, skipIsolation, plain folder,
    /// a folder the daemon cannot prove it owns), including a refused
    /// retire attempt.
    pub skipped_unsupported: usize,
    /// Skipped because the workspace is shared with guests (or the guest
    /// lookup failed).
    pub skipped_shared: usize,
    /// Skipped inside a pending delete's grace window.
    pub skipped_pending_delete: usize,
    /// Skipped because the folder holds work the purge would destroy (or
    /// could not be evaluated).
    pub skipped_local_work: usize,
    /// Skipped because a remote agent's machine has not confirmed its final
    /// stop, so it may still push into a standalone checkout's folder.
    pub skipped_remote_agents: usize,
    /// Skipped for an unreadable `archivedAt`.
    pub skipped_undated: usize,
    /// Skipped because the workspace stopped being due while it was being
    /// retired (unarchived, or new work appeared under the fence).
    pub skipped_no_longer_due: usize,
    /// Workspaces whose retire attempt failed with any other error (logged
    /// as a warning; retried next sweep).
    pub failed: usize,
}

/// Why the sweep skipped a workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Skip {
    Unsupported,
    Shared,
    PendingDelete,
    LocalWork,
    RemoteAgents,
    Undated,
    NoLongerDue,
}

impl AutoRetireReport {
    fn skip(&mut self, reason: Skip) {
        self.skipped += 1;
        let count = match reason {
            Skip::Unsupported => &mut self.skipped_unsupported,
            Skip::Shared => &mut self.skipped_shared,
            Skip::PendingDelete => &mut self.skipped_pending_delete,
            Skip::LocalWork => &mut self.skipped_local_work,
            Skip::RemoteAgents => &mut self.skipped_remote_agents,
            Skip::Undated => &mut self.skipped_undated,
            Skip::NoLongerDue => &mut self.skipped_no_longer_due,
        };
        *count += 1;
    }
}

/// How one retire attempt counts in an [`AutoRetireReport`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Attempt {
    Retired,
    /// Skipped for good (`retire-unsupported`) or until it is due again.
    Skipped(Skip),
    /// Any other error; retried on the next sweep.
    Failed,
    /// `LeaseLost`: the job lease (or the archive fence's) is gone. The
    /// sweep stops there (a lost job lease fails every later write); the
    /// rest wait for the next run.
    LeaseLost,
}

/// [`RetireAttempt::NoLongerDue`] is the automatic op declining because the
/// workspace is no longer due (unarchived, re-archived or retired since the
/// sweep listed it, or a standalone checkout that gained work under the
/// fence).
fn classify(result: &intent_core::Result<RetireAttempt>) -> Attempt {
    match result {
        Ok(RetireAttempt::Retired(_)) => Attempt::Retired,
        Ok(RetireAttempt::NoLongerDue) => Attempt::Skipped(Skip::NoLongerDue),
        Ok(RetireAttempt::RemoteAgentsPending) => Attempt::Skipped(Skip::RemoteAgents),
        Err(Error::RetireUnsupported { .. }) => Attempt::Skipped(Skip::Unsupported),
        Err(Error::LeaseLost(_)) => Attempt::LeaseLost,
        Err(_) => Attempt::Failed,
    }
}

impl Services {
    /// One sweep at `now`, reading `workspace.purgeArchivedAfterDays` (or
    /// its legacy predecessor) from the live settings snapshot. A no-op when
    /// the setting is off.
    #[cfg(test)]
    pub(crate) async fn sweep_auto_retire_at(&self, now: OffsetDateTime) -> AutoRetireReport {
        let days = crate::settings::purge_archived_after_days(&self.effective_settings());
        self.sweep_auto_retire_after(days, now).await
    }

    /// One sweep at `now` with an explicit window: retire every archived,
    /// not yet retired workspace whose `archivedAt` is older than
    /// `now − days`. `None` does nothing.
    #[cfg(test)]
    pub(crate) async fn sweep_auto_retire_after(
        &self,
        days: Option<u32>,
        now: OffsetDateTime,
    ) -> AutoRetireReport {
        self.sweep_auto_retire_fenced(days, now, None).await
    }

    /// [`Self::sweep_auto_retire_after`] under a job lease's `fence`: the
    /// sweep stops before the next workspace once the fence fired, the
    /// drain began, or a purge failed with `LeaseLost` (logged as
    /// `"auto-retire: lease lost; stopping"`).
    pub(crate) async fn sweep_auto_retire_fenced(
        &self,
        days: Option<u32>,
        now: OffsetDateTime,
        fence: Option<&LeaseFence>,
    ) -> AutoRetireReport {
        let mut report = AutoRetireReport::default();
        let Some(days) = days else {
            return report;
        };
        // A window reaching before the earliest representable date (e.g.
        // u32::MAX days) can never be due: skip the sweep instead of
        // overflowing the subtraction.
        let Some(cutoff) = now.checked_sub(time::Duration::days(i64::from(days))) else {
            return report;
        };
        let workspaces = match self
            .store
            .list_workspaces(WorkspaceListFilter::WITH_ARCHIVED)
            .await
        {
            Ok(list) => list,
            Err(e) => {
                tracing::warn!(error = %e, "auto-retire: listing workspaces failed");
                return report;
            }
        };
        for ws in workspaces {
            if !ws.archived || ws.is_retired() || ws.id.is_chief() {
                continue;
            }
            let dated = ws
                .archived_at
                .as_deref()
                .is_some_and(|stamp| OffsetDateTime::parse(stamp, &Rfc3339).is_ok());
            if !dated {
                report.skip(Skip::Undated);
                continue;
            }
            if !crate::retire::auto_retire_due(&ws, cutoff) {
                continue;
            }
            // Under the job runner the drain drops the run at its next
            // await instead; this check covers a direct caller.
            if self.settings_tasks.is_closed() {
                break;
            }
            if fence.is_some_and(LeaseFence::is_fired) {
                tracing::info!("auto-retire: job lease lost mid-sweep; stopping");
                break;
            }
            if let Some(reason) = self.auto_retire_ineligible(&ws).await {
                report.skip(reason);
                continue;
            }
            let rule = if crate::retire::is_standalone_checkout(&ws) {
                crate::local_work::LocalWorkRule::PurgeStandalone
            } else {
                crate::local_work::LocalWorkRule::Purge
            };
            if let Some(reason) = self.blocked_by_local_work(&ws, rule).await {
                tracing::debug!(workspace = %ws.id, reason, "auto-retire: local work in the folder, skipped");
                report.skip(Skip::LocalWork);
                continue;
            }
            // The listed row may be stale: the automatic op re-checks
            // "still archived before the cutoff" under the archive fence and
            // never archives an Active workspace.
            //
            // The purge runs on a writer task of its own, which inherits the
            // job lease's write guard for the flip (a run whose lease was
            // lost retires nothing), so a run the job runner drops (its
            // lease lost, the drain) cannot cut a purge short between its
            // flip and its folder removal: the task finishes it, and the
            // steps after the flip no longer guard the job lease.
            let this = self.clone();
            let id = ws.id.clone();
            let Some(purge) =
                self.store_tasks
                    .spawn_draining(intent_store::inherit_lease_write_guards(async move {
                        this.auto_retire_attempt(id, cutoff).await
                    }))
            else {
                // The writer tasks are closed: the daemon is stopping.
                break;
            };
            let result = purge.await.unwrap_or_else(|e| {
                Err(Error::Internal(format!(
                    "auto-retire: purge task failed: {e}"
                )))
            });
            match classify(&result) {
                Attempt::Retired => {
                    report.retired += 1;
                    tracing::info!(
                        workspace = %ws.id,
                        archived_at = ws.archived_at.as_deref().unwrap_or_default(),
                        retire_after_days = days,
                        "auto-retire: retired archived workspace"
                    );
                }
                // A refusal the workspace will keep returning every sweep
                // (e.g. a folder the daemon does not own): expected, so it is
                // skipped quietly instead of warning every hour.
                Attempt::Skipped(reason) => {
                    report.skip(reason);
                    match &result {
                        Err(e) => {
                            tracing::debug!(workspace = %ws.id, error = %e, "auto-retire: retire unsupported, skipped");
                        }
                        Ok(RetireAttempt::RemoteAgentsPending) => {
                            tracing::debug!(workspace = %ws.id, "auto-retire: remote agents have not confirmed their final stop, skipped");
                        }
                        Ok(_) => {
                            tracing::debug!(workspace = %ws.id, "auto-retire: no longer due, skipped");
                        }
                    }
                }
                Attempt::Failed => {
                    report.failed += 1;
                    if let Err(e) = &result {
                        tracing::warn!(workspace = %ws.id, error = %e, "auto-retire: retire failed");
                    }
                }
                Attempt::LeaseLost => {
                    report.failed += 1;
                    if let Err(e) = &result {
                        tracing::info!(workspace = %ws.id, error = %e, "auto-retire: lease lost; stopping");
                    }
                    break;
                }
            }
        }
        report
    }

    /// Why an overdue archived workspace may not be retired automatically:
    /// remote / retire-unsupported or a folder the daemon cannot prove it
    /// owns, shared with guests, or inside a pending delete's grace window.
    /// `None` = eligible. A failed lookup is treated as not eligible
    /// (retried next sweep).
    async fn auto_retire_ineligible(&self, ws: &Workspace) -> Option<Skip> {
        if crate::retire::retire_supported(ws).is_err() || self.require_owned_worktree(ws).is_err()
        {
            return Some(Skip::Unsupported);
        }
        match self.store.count_workspace_guests(&ws.id).await {
            Ok(guests) if guests.collaborators == 0 && guests.open_invites == 0 => {}
            Ok(_) => return Some(Skip::Shared),
            Err(e) => {
                tracing::warn!(workspace = %ws.id, error = %e, "auto-retire: guest lookup failed");
                return Some(Skip::Shared);
            }
        }
        match self.pending_workspace_deletes.deadline(
            &crate::delete_grace::PendingDeleteSubject::Workspace(ws.id.clone()),
        ) {
            Ok(None) => None,
            _ => Some(Skip::PendingDelete),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{classify, Attempt, Skip};
    use crate::retire::RetireAttempt;
    use intent_core::Error;

    /// A retire-unsupported refusal is skipped (debug only, it would repeat
    /// every sweep), and so are the declines; any other error is a failure;
    /// success is a retire.
    #[test]
    fn classify_separates_unsupported_refusals_from_failures() {
        assert_eq!(
            classify(&Ok(RetireAttempt::Retired(Box::new(
                crate::test_support::fixtures::workspace(&"ws-1".into())
            )))),
            Attempt::Retired
        );
        assert_eq!(
            classify(&Ok(RetireAttempt::NoLongerDue)),
            Attempt::Skipped(Skip::NoLongerDue)
        );
        assert_eq!(
            classify(&Ok(RetireAttempt::RemoteAgentsPending)),
            Attempt::Skipped(Skip::RemoteAgents)
        );
        let unsupported: intent_core::Result<RetireAttempt> = Err(Error::RetireUnsupported {
            workspace_id: "ws-1".to_string(),
            checkout_mode: None,
            plain_folder: true,
        });
        assert_eq!(classify(&unsupported), Attempt::Skipped(Skip::Unsupported));
        for err in [
            Error::Internal("disk".to_string()),
            Error::InvalidInput("unarchived while retiring".to_string()),
            Error::InvalidParams("pending delete".to_string()),
        ] {
            assert_eq!(classify(&Err(err)), Attempt::Failed);
        }
    }

    /// The auto-retire sweep as a job on the job runner.
    mod job {
        use std::sync::Arc;
        use std::time::Duration;

        use intent_core::{WorkspaceApi as _, WorkspaceId};
        use intent_store::{JobSeed, Store};
        use time::format_description::well_known::Rfc3339;
        use time::OffsetDateTime;

        use crate::auto_retire::{
            AutoRetireJob, AutoRetireReport, AUTO_RETIRE_JOB, DEFAULT_AUTO_RETIRE_INTERVAL,
            DEFAULT_AUTO_RETIRE_START_DELAY,
        };
        use crate::jobs::{JobHandler, JobLimits};
        use crate::lifecycle_fence::{
            lifecycle_step_guards_for_test, park_lifecycle_step_for_test,
            steps::RETIRE_WORKSPACE_AFTER_FLIP,
        };
        use crate::test_support::retire_workspace::{create_workspace, fixture, Fixture};
        use crate::Services;

        const HOUR: Duration = Duration::from_secs(3600);

        fn wait() -> Duration {
            intentd_test_support::test_timeout(Duration::from_secs(30))
        }

        fn fast() -> JobLimits {
            JobLimits {
                caps: crate::jobs::JobCaps::all(2),
                poll_min: Duration::from_millis(10),
                poll_max: Duration::from_millis(50),
                stop_grace: Duration::from_secs(5),
            }
        }

        fn job() -> Vec<Arc<dyn JobHandler>> {
            vec![Arc::new(AutoRetireJob::new(HOUR, Duration::ZERO))]
        }

        /// `svc` with `workspace.purgeArchivedAfterDays` set to `days`.
        fn with_purge_days(f: &Fixture, days: u32) -> Services {
            let registry = Arc::new(
                crate::SettingsRegistry::load(f.root.join("auto-retire-job.config.toml"))
                    .expect("registry"),
            );
            registry
                .apply(&[(
                    "workspace.purgeArchivedAfterDays".to_string(),
                    serde_json::json!(days),
                )])
                .expect("set the purge window");
            f.svc.clone().with_settings_registry(registry)
        }

        /// A workspace with a checkout, archived `days` ago.
        async fn archived_for(f: &Fixture, days: i64) -> intent_core::Workspace {
            let ws = create_workspace(f).await;
            f.svc
                .archive_workspace(ws.id.clone(), None)
                .await
                .expect("archive");
            let stamp = (OffsetDateTime::now_utc() - time::Duration::days(days))
                .format(&Rfc3339)
                .unwrap();
            sqlx::query("UPDATE workspace SET archived_at = ? WHERE id = ?")
                .bind(stamp)
                .bind(ws.id.as_str())
                .execute(f.store.write_pool())
                .await
                .unwrap();
            ws
        }

        fn folder(ws: &intent_core::Workspace) -> std::path::PathBuf {
            std::path::PathBuf::from(ws.worktree_path.as_deref().expect("a checkout"))
        }

        /// Make the job due now, as a row an earlier run left behind would be.
        async fn due_now(store: &Store) {
            store
                .ensure_job(&JobSeed {
                    kind: AUTO_RETIRE_JOB,
                    key: "",
                    period: Some(HOUR),
                    first_delay: Duration::ZERO,
                    payload: None,
                })
                .await
                .unwrap();
        }

        /// Wait until a run newer than `after` (a run token) recorded its
        /// result.
        async fn finished_run(store: &Store, after: Option<u64>) -> intent_store::JobStatus {
            tokio::time::timeout(wait(), async {
                loop {
                    let status = store.job_status(AUTO_RETIRE_JOB, "").await.unwrap();
                    if let Some(status) = status {
                        if status.finished && status.last_token != after {
                            break status;
                        }
                    }
                    // timing-guard: poll until the run recorded its result
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the auto-retire job runs")
        }

        async fn retired(store: &Store, id: &WorkspaceId) -> bool {
            store.get_workspace(id).await.unwrap().is_retired()
        }

        /// Wait until `path` is gone (the folder sweep runs detached).
        async fn gone(path: &std::path::Path) {
            tokio::time::timeout(wait(), async {
                while path.exists() {
                    // timing-guard: poll until the detached folder sweep ends
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{} removed", path.display()));
        }

        /// One sweep an hour, the first two minutes after its row is first
        /// seeded, as the loop it replaces ran.
        #[test]
        fn the_sweep_is_one_hourly_job_that_waits_out_the_startup_burst() {
            assert_eq!(AUTO_RETIRE_JOB, "workspace.auto-retire");
            assert_eq!(DEFAULT_AUTO_RETIRE_INTERVAL, HOUR);
            assert_eq!(DEFAULT_AUTO_RETIRE_START_DELAY, Duration::from_secs(120));
            let spec = AutoRetireJob::default().spec();
            assert_eq!(spec.kind, AUTO_RETIRE_JOB);
            assert_eq!(spec.key, "");
            assert_eq!(spec.period, Some(HOUR));
            assert_eq!(spec.first_delay, Duration::from_secs(120));
            let fast = AutoRetireJob::new(Duration::from_secs(60), Duration::ZERO).spec();
            assert_eq!(fast.period, Some(Duration::from_secs(60)));
            assert_eq!(fast.first_delay, Duration::ZERO);
        }

        /// A due run reads the window live, retires the workspace archived
        /// past it (its folder removed) and keeps the recent one, and the
        /// job is due again after its period. A repeated run retires
        /// nothing more and fails on nothing.
        #[intent_test_macros::daemon_test]
        async fn a_due_run_purges_overdue_workspaces_and_repeats_harmlessly() {
            let f = fixture().await;
            let old = archived_for(&f, 30).await;
            let recent = archived_for(&f, 2).await;
            let svc = with_purge_days(&f, 7);
            due_now(&f.store).await;
            let runner = svc.spawn_job_runner(job(), fast()).expect("a runner");
            let first = finished_run(&f.store, None).await;
            runner.abort();
            assert!(
                first.due_in > HOUR.saturating_sub(Duration::from_secs(60)),
                "due again after its period"
            );
            assert_eq!(first.last_error, None);
            assert!(retired(&f.store, &old.id).await, "archived past 7 days");
            gone(&folder(&old)).await;
            assert!(!retired(&f.store, &recent.id).await, "archived 2 days");
            assert!(folder(&recent).is_dir());

            sqlx::query("UPDATE job SET due_at = 0 WHERE kind = ?")
                .bind(AUTO_RETIRE_JOB)
                .execute(f.store.write_pool())
                .await
                .unwrap();
            let runner = svc.spawn_job_runner(job(), fast()).expect("a runner");
            let second = finished_run(&f.store, first.last_token).await;
            runner.abort();
            assert_eq!(second.last_error, None);
            assert!(retired(&f.store, &old.id).await);
            assert!(!retired(&f.store, &recent.id).await);
            assert!(folder(&recent).is_dir());
        }

        /// A repeated pass over a workspace whose folder is already gone
        /// (removed by hand, or by an earlier purge cut short before its
        /// flip) retires it without a failure, and the pass after that does
        /// nothing.
        #[intent_test_macros::daemon_test]
        async fn a_purge_of_an_already_gone_folder_does_not_fail() {
            let f = fixture().await;
            let ws = archived_for(&f, 30).await;
            let checkout = folder(&ws);
            std::fs::remove_dir_all(&checkout).unwrap();
            let report = f
                .svc
                .sweep_auto_retire_after(Some(7), OffsetDateTime::now_utc())
                .await;
            assert_eq!(report.failed, 0, "{report:?}");
            assert_eq!(report.retired, 1, "{report:?}");
            assert!(retired(&f.store, &ws.id).await);
            let again = f
                .svc
                .sweep_auto_retire_after(Some(7), OffsetDateTime::now_utc())
                .await;
            assert_eq!(again, AutoRetireReport::default());
        }

        /// With the window off (the default), a run retires nothing and
        /// still succeeds: the job stays on its period, so turning the
        /// setting on applies at the next run, without a restart.
        #[intent_test_macros::daemon_test]
        async fn a_run_with_auto_retire_off_retires_nothing() {
            let f = fixture().await;
            let ws = archived_for(&f, 3650).await;
            due_now(&f.store).await;
            let runner = f.svc.spawn_job_runner(job(), fast()).expect("a runner");
            let status = finished_run(&f.store, None).await;
            runner.abort();
            assert_eq!(status.period, Some(HOUR));
            assert_eq!(status.last_error, None);
            assert!(!retired(&f.store, &ws.id).await);
            assert!(folder(&ws).is_dir());
        }

        /// A run cancelled between two workspaces (the job runner drops it
        /// once its lease is lost or the drain begins) leaves each either
        /// retired, folder removed, or untouched: the purge it started
        /// finishes on its own task, and the next workspace is never begun.
        #[intent_test_macros::daemon_test]
        async fn a_run_dropped_between_two_workspaces_leaves_each_retired_or_untouched() {
            let f = fixture().await;
            let a = archived_for(&f, 30).await;
            let b = archived_for(&f, 30).await;
            let park_a = park_lifecycle_step_for_test(RETIRE_WORKSPACE_AFTER_FLIP, a.id.as_str());
            let park_b = park_lifecycle_step_for_test(RETIRE_WORKSPACE_AFTER_FLIP, b.id.as_str());
            // Spawned as the job runner spawns a run (a daemon task).
            let svc = f.svc.clone();
            let sweep = f
                .svc
                .settings_tasks
                .spawn_draining(async move {
                    svc.sweep_auto_retire_after(Some(7), OffsetDateTime::now_utc())
                        .await
                })
                .expect("the daemon is running");
            let (first, second) = tokio::time::timeout(wait(), async {
                tokio::select! {
                    () = park_a.wait_reached() => ((&a, &park_a), (&b, &park_b)),
                    () = park_b.wait_reached() => ((&b, &park_b), (&a, &park_a)),
                }
            })
            .await
            .expect("a purge reached its flip");
            // The runner drops the run right after the first flip.
            sweep.abort();
            assert!(sweep.await.unwrap_err().is_cancelled());
            first.1.release();
            second.1.release();
            assert!(retired(&f.store, &first.0.id).await);
            gone(&folder(first.0)).await;
            let untouched = f.store.get_workspace(&second.0.id).await.unwrap();
            assert!(untouched.archived && !untouched.is_retired());
            assert!(folder(second.0).is_dir(), "the next workspace is untouched");
        }

        /// The flip commits under the job lease, but the purge after it
        /// guards none of the caller's leases: a run that loses its job
        /// lease (or is drained) right after the flip still stops the
        /// agents, records the final stops and removes the folder.
        #[intent_test_macros::daemon_test]
        async fn the_purge_after_the_flip_does_not_guard_the_job_lease() {
            let f = fixture().await;
            let ws = archived_for(&f, 30).await;
            let svc = with_purge_days(&f, 7);
            let park = park_lifecycle_step_for_test(RETIRE_WORKSPACE_AFTER_FLIP, ws.id.as_str());
            due_now(&f.store).await;
            let runner = svc.spawn_job_runner(job(), fast()).expect("a runner");
            tokio::time::timeout(wait(), park.wait_reached())
                .await
                .expect("the purge reached its flip");
            park.release();
            finished_run(&f.store, None).await;
            runner.abort();
            assert!(retired(&f.store, &ws.id).await);
            gone(&folder(&ws)).await;
            assert_eq!(
                lifecycle_step_guards_for_test(RETIRE_WORKSPACE_AFTER_FLIP, ws.id.as_str()),
                Some(0),
                "the steps after the flip do not guard the job lease"
            );
        }
    }
}
