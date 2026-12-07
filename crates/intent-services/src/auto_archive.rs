//! Automatic archive (PROTOCOL §5.1 "Automatic archive", §5.12
//! `workspace.autoArchiveIdleAfterDays`): a periodic sweep that archives
//! every workspace idle longer than the configured number of days, through
//! the same path and `workspace:updated` delta as `workspace.archive`.
//!
//! The setting is read live at every sweep (absent or `0` = off). A
//! workspace is idle when the newest of `lastContentActivity`,
//! `lastActivity` and `createdAt` is older than the cutoff. Skipped: the
//! Chief workspace, remote workspaces, workspaces that are already archived,
//! retired or deleted, workspaces opted out with `autoArchiveDisabled`
//! (never due, so not counted as skipped), a pending grace-window delete, guest-shared
//! workspaces (archiving would remove the guests), and any workspace with
//! work in flight — a running agent turn, a running script or background
//! worker, an active hook or an active PR monitor — and any workspace whose
//! folder's git roots hold uncommitted changes or unpushed commits
//! ([`crate::local_work::LocalWorkRule::Archive`]). The final archive runs in
//! automatic mode, whose transaction re-reads the opt-out, so an opt-out that
//! commits after the sweep's last read still wins. Each workspace is
//! archived independently: a failure is logged and counted, never aborts the
//! sweep. Archived rows are not due any more, so a sweep is idempotent.
//!
//! The sweep runs as the hourly job [`AUTO_ARCHIVE_JOB`]
//! ([`AutoArchiveJob`]) on the job runner of both daemons (`crate::jobs`),
//! where orchestration runs (not node mode). Its archive flip runs inside the
//! job lease's write guard as well as the workspace's archive fence, so on
//! Postgres a run whose job lease was lost archives nothing; the sweep then
//! stops before the next workspace. The archive script runs on this
//! process's disk (`archive_script_gates`): only the owner runs jobs, so a
//! runner in a non-owner process would need that gated first.

use std::time::Duration;

use intent_core::{
    Workspace, WorkspaceActivity, WorkspaceId, WorkspaceListFilter, WorkspaceStatus,
};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use intent_core::Error;
use intent_store::LeaseFence;

use crate::jobs::{JobContext, JobFuture, JobHandler, JobNext, JobSpec};
use crate::Services;

/// The job kind of the auto-archive sweep ([`AutoArchiveJob`]).
pub const AUTO_ARCHIVE_JOB: &str = "workspace.auto-archive";

/// Time between sweeps. The window is configured in days.
pub const DEFAULT_AUTO_ARCHIVE_INTERVAL: Duration = Duration::from_secs(3600);

/// Delay before the first sweep once the job's row is first seeded, so it
/// stays clear of the startup burst (and of the auto-retire sweep's first
/// run).
pub const DEFAULT_AUTO_ARCHIVE_START_DELAY: Duration = Duration::from_secs(180);

/// The auto-archive sweep as a periodic job: one sweep per run, reading
/// `workspace.autoArchiveIdleAfterDays` live (`0` = off: the run archives
/// nothing and the job stays on its period), every `interval`, the first
/// `start_delay` after its row is first seeded. A row that exists keeps its
/// due time, so a restart runs an overdue sweep on the runner's first pass.
/// See the [module docs](self).
#[derive(Debug, Clone, Copy)]
pub struct AutoArchiveJob {
    interval: Duration,
    start_delay: Duration,
}

impl AutoArchiveJob {
    #[must_use]
    pub fn new(interval: Duration, start_delay: Duration) -> Self {
        Self {
            interval,
            start_delay,
        }
    }
}

impl Default for AutoArchiveJob {
    fn default() -> Self {
        Self::new(
            DEFAULT_AUTO_ARCHIVE_INTERVAL,
            DEFAULT_AUTO_ARCHIVE_START_DELAY,
        )
    }
}

impl JobHandler for AutoArchiveJob {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(AUTO_ARCHIVE_JOB, self.interval).with_first_delay(self.start_delay)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        Box::pin(async move {
            // Per-workspace failures are logged and counted; the run still
            // succeeds and the next one is a period later, as the loop's
            // next tick was.
            let services = ctx.services();
            let days =
                crate::settings::auto_archive_idle_after_days(&services.effective_settings());
            let report = services
                .sweep_auto_archive_fenced(days, OffsetDateTime::now_utc(), Some(ctx.fence()))
                .await;
            if report != AutoArchiveReport::default() {
                tracing::info!(
                    archived = report.archived,
                    skipped = report.skipped,
                    failed = report.failed,
                    "auto-archive: sweep complete"
                );
            }
            Ok(JobNext::Period)
        })
    }
}

/// What one auto-archive sweep did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AutoArchiveReport {
    /// Workspaces archived by this sweep.
    pub archived: usize,
    /// Idle workspaces skipped (guest-shared, pending delete, work in
    /// flight, or uncommitted / unpushed git work in the folder).
    pub skipped: usize,
    /// Workspaces whose archive attempt failed (logged as a warning;
    /// retried next sweep).
    pub failed: usize,
}

/// How [`Services::archive_if_still_idle`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdleArchive {
    Archived,
    /// Activity, an archive or a delete since the sweep listed it.
    NoLongerDue,
    AgentRunning,
    Failed,
    /// The archive failed with `LeaseLost`: the job lease or the
    /// workspace's archive fence is gone. The sweep stops there (a lost job
    /// lease fails every later write); the rest wait for the next run.
    LeaseLost,
}

/// The newest parseable idle-clock timestamp of `ws`: `lastContentActivity`,
/// `lastActivity` or `createdAt`. `None` when none parses.
fn last_activity_at(ws: &Workspace) -> Option<OffsetDateTime> {
    [
        ws.last_content_activity.as_deref(),
        ws.last_activity.as_deref(),
        Some(ws.created_at.as_str()),
    ]
    .into_iter()
    .flatten()
    .filter_map(|stamp| OffsetDateTime::parse(stamp, &Rfc3339).ok())
    .max()
}

/// Whether `ws` is an archivable lifecycle state, has not opted out of
/// auto-archive, and has been idle since before `cutoff`. A workspace with no
/// parseable timestamp is never due.
pub(crate) fn auto_archive_due(ws: &Workspace, cutoff: OffsetDateTime) -> bool {
    if ws.id.is_chief()
        || ws.is_remote
        || ws.auto_archive_disabled
        || ws.archived
        || matches!(
            ws.status,
            WorkspaceStatus::Archived | WorkspaceStatus::Retired | WorkspaceStatus::Deleted
        )
    {
        return false;
    }
    last_activity_at(ws).is_some_and(|last| last < cutoff)
}

impl Services {
    /// One sweep at `now`, reading `workspace.autoArchiveIdleAfterDays`
    /// from the live settings snapshot. A no-op when the setting is `0`.
    #[cfg(test)]
    pub(crate) async fn sweep_auto_archive_at(&self, now: OffsetDateTime) -> AutoArchiveReport {
        let days = crate::settings::auto_archive_idle_after_days(&self.effective_settings());
        self.sweep_auto_archive_after(days, now).await
    }

    /// One sweep at `now` with an explicit window: archive every eligible
    /// workspace idle since before `now − days`. `None` does nothing.
    #[cfg(test)]
    pub(crate) async fn sweep_auto_archive_after(
        &self,
        days: Option<u32>,
        now: OffsetDateTime,
    ) -> AutoArchiveReport {
        self.sweep_auto_archive_fenced(days, now, None).await
    }

    /// [`Self::sweep_auto_archive_after`] under a job lease's `fence`: the
    /// sweep stops before the next workspace once the fence fired, the
    /// drain began, or an archive failed with `LeaseLost` (logged as
    /// `"auto-archive: lease lost; stopping"`).
    async fn sweep_auto_archive_fenced(
        &self,
        days: Option<u32>,
        now: OffsetDateTime,
        fence: Option<&LeaseFence>,
    ) -> AutoArchiveReport {
        let mut report = AutoArchiveReport::default();
        let Some(days) = days else {
            return report;
        };
        let Some(cutoff) = now.checked_sub(time::Duration::days(i64::from(days))) else {
            return report;
        };
        let workspaces = match self
            .store
            .list_workspaces(WorkspaceListFilter::ACTIVE)
            .await
        {
            Ok(list) => list,
            Err(e) => {
                tracing::warn!(error = %e, "auto-archive: listing workspaces failed");
                return report;
            }
        };
        for ws in workspaces {
            if !auto_archive_due(&ws, cutoff) {
                continue;
            }
            // Under the job runner the drain drops the run at its next
            // await instead; this check covers a direct caller.
            if self.settings_tasks.is_closed() {
                break;
            }
            if fence.is_some_and(LeaseFence::is_fired) {
                tracing::info!("auto-archive: job lease lost mid-sweep; stopping");
                break;
            }
            if let Some(reason) = self.auto_archive_blocker(&ws).await {
                tracing::debug!(workspace = %ws.id, reason, "auto-archive: skipped");
                report.skipped += 1;
                continue;
            }
            // The listed row may be stale: re-read so a message or a manual
            // archive since the listing wins, and evaluate the folder of the
            // fresh row.
            let fresh = match self.store.get_workspace(&ws.id).await {
                Ok(fresh) if auto_archive_due(&fresh, cutoff) => fresh,
                Ok(_) => continue,
                Err(e) => {
                    tracing::warn!(workspace = %ws.id, error = %e, "auto-archive: re-read failed");
                    report.failed += 1;
                    continue;
                }
            };
            // The only check that runs git, after the cheap ones.
            if let Some(reason) = self
                .blocked_by_local_work(&fresh, crate::local_work::LocalWorkRule::Archive)
                .await
            {
                tracing::debug!(workspace = %ws.id, reason, "auto-archive: local git work, skipped");
                report.skipped += 1;
                continue;
            }
            // The archive runs on a writer task of its own, which inherits
            // the job lease's write guard for the commit (a run whose lease
            // was lost archives nothing), so a run the job runner drops
            // (its lease lost, the drain) cannot cut an archive short
            // between its commit and its tail: the task finishes it, and
            // the cleanup after the commit no longer guards the job lease.
            let this = self.clone();
            let id = ws.id.clone();
            let Some(archive) =
                self.store_tasks
                    .spawn_draining(intent_store::inherit_lease_write_guards(async move {
                        this.archive_if_still_idle(&id, cutoff).await
                    }))
            else {
                // The writer tasks are closed: the daemon is stopping.
                break;
            };
            let outcome = archive.await.unwrap_or_else(|e| {
                tracing::warn!(workspace = %ws.id, error = %e, "auto-archive: archive task failed");
                IdleArchive::Failed
            });
            match outcome {
                IdleArchive::Archived => {
                    report.archived += 1;
                    tracing::info!(
                        workspace = %ws.id,
                        idle_after_days = days,
                        "auto-archive: archived idle workspace"
                    );
                }
                IdleArchive::NoLongerDue => {}
                IdleArchive::AgentRunning => report.skipped += 1,
                IdleArchive::Failed => report.failed += 1,
                IdleArchive::LeaseLost => {
                    report.failed += 1;
                    break;
                }
            }
        }
        report
    }

    /// The last step of a sweep, after the git scan (which can take a
    /// while): re-read `id` and archive it only if it is still idle past
    /// `cutoff` with no agent turn running, so activity that arrived during
    /// the scan (a message, a note edit) wins.
    pub(crate) async fn archive_if_still_idle(
        &self,
        id: &WorkspaceId,
        cutoff: OffsetDateTime,
    ) -> IdleArchive {
        match self.store.get_workspace(id).await {
            Ok(fresh) if auto_archive_due(&fresh, cutoff) => {}
            Ok(_) => return IdleArchive::NoLongerDue,
            Err(e) => {
                tracing::warn!(workspace = %id, error = %e, "auto-archive: re-read failed");
                return IdleArchive::Failed;
            }
        }
        if self.workspace_activity(id) == WorkspaceActivity::AgentRunning {
            return IdleArchive::AgentRunning;
        }
        // Automatic mode: the archive transaction itself refuses the flip if
        // the owner opted out after the re-read above.
        match self
            .archive_workspace_with_mode(id.clone(), None, true)
            .await
        {
            Ok(Some(_)) => IdleArchive::Archived,
            Ok(None) => IdleArchive::NoLongerDue,
            Err(e @ Error::LeaseLost(_)) => {
                tracing::info!(workspace = %id, error = %e, "auto-archive: lease lost; stopping");
                IdleArchive::LeaseLost
            }
            Err(e) => {
                tracing::warn!(workspace = %id, error = %e, "auto-archive: archive failed");
                IdleArchive::Failed
            }
        }
    }

    /// Why an idle workspace must not be archived automatically right now;
    /// `None` = archive it. A failed lookup blocks (retried next sweep).
    async fn auto_archive_blocker(&self, ws: &Workspace) -> Option<&'static str> {
        if self.workspace_activity(&ws.id) == WorkspaceActivity::AgentRunning {
            return Some("agent running");
        }
        if self.workspace_scripts_running(&ws.id) {
            return Some("script running");
        }
        if self.agent_workers().workspace_has_running_workers(&ws.id) {
            return Some("background task running");
        }
        if !matches!(
            self.pending_workspace_deletes.deadline(
                &crate::delete_grace::PendingDeleteSubject::Workspace(ws.id.clone())
            ),
            Ok(None)
        ) {
            return Some("pending delete");
        }
        match self.store.count_workspace_guests(&ws.id).await {
            Ok(guests) if guests.collaborators == 0 && guests.open_invites == 0 => {}
            Ok(_) => return Some("shared with guests"),
            Err(_) => return Some("guest lookup failed"),
        }
        match self.store.count_active_hooks_by_workspace(&ws.id).await {
            Ok(0) => {}
            Ok(_) => return Some("active hook"),
            Err(_) => return Some("hook lookup failed"),
        }
        match self
            .store
            .list_active_pr_monitors_by_workspace(&ws.id)
            .await
        {
            Ok(monitors) if monitors.is_empty() => {}
            Ok(_) => return Some("active PR monitor"),
            Err(_) => return Some("PR monitor lookup failed"),
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::auto_archive_due;
    use intent_core::{Workspace, WorkspaceId, WorkspaceStatus};
    use time::format_description::well_known::Rfc3339;
    use time::OffsetDateTime;

    fn ts(s: &str) -> OffsetDateTime {
        OffsetDateTime::parse(s, &Rfc3339).unwrap()
    }

    fn ws(created: &str, activity: Option<&str>, content: Option<&str>) -> Workspace {
        Workspace {
            id: WorkspaceId::new(),
            created_at: created.to_string(),
            last_activity: activity.map(str::to_string),
            last_content_activity: content.map(str::to_string),
            ..Workspace::default()
        }
    }

    /// The idle clock is the newest of content activity, activity and
    /// creation; any of them after the cutoff keeps the workspace active.
    #[test]
    fn idle_clock_uses_the_newest_timestamp() {
        let cutoff = ts("2026-10-20T00:00:00Z");
        assert!(auto_archive_due(
            &ws("2026-10-01T00:00:00Z", None, None),
            cutoff
        ));
        assert!(auto_archive_due(
            &ws(
                "2026-09-01T00:00:00Z",
                Some("2026-10-10T00:00:00Z"),
                Some("2026-10-12T00:00:00Z")
            ),
            cutoff
        ));
        assert!(
            !auto_archive_due(&ws("2026-10-21T00:00:00Z", None, None), cutoff),
            "new workspace"
        );
        assert!(!auto_archive_due(
            &ws("2026-09-01T00:00:00Z", Some("2026-10-25T00:00:00Z"), None),
            cutoff
        ));
        assert!(!auto_archive_due(
            &ws("2026-09-01T00:00:00Z", None, Some("2026-10-25T00:00:00Z")),
            cutoff
        ));
        // Unparseable stamps are ignored; with none parseable it is never due.
        assert!(auto_archive_due(
            &ws("2026-09-01T00:00:00Z", Some("garbage"), None),
            cutoff
        ));
        assert!(!auto_archive_due(&ws("garbage", None, None), cutoff));
    }

    /// Only live, local, non-Chief workspaces are ever due.
    #[test]
    fn only_live_local_workspaces_are_due() {
        let cutoff = ts("2026-10-20T00:00:00Z");
        let old = || ws("2026-01-01T00:00:00Z", None, None);
        let mut remote = old();
        remote.is_remote = true;
        assert!(!auto_archive_due(&remote, cutoff));
        let mut archived = old();
        archived.archived = true;
        archived.status = WorkspaceStatus::Archived;
        assert!(!auto_archive_due(&archived, cutoff));
        for status in [WorkspaceStatus::Retired, WorkspaceStatus::Deleted] {
            let mut gone = old();
            gone.status = status;
            assert!(!auto_archive_due(&gone, cutoff), "{status:?}");
        }
        let mut inactive = old();
        inactive.status = WorkspaceStatus::Inactive;
        assert!(auto_archive_due(&inactive, cutoff));
        let mut chief = old();
        chief.id = WorkspaceId::from(intent_core::CHIEF_WORKSPACE_ID);
        assert!(!auto_archive_due(&chief, cutoff));
    }

    /// A workspace that opted out of auto-archive is never due, however long
    /// it has been idle; clearing the flag makes it due again.
    #[test]
    fn opted_out_workspace_is_never_due() {
        let cutoff = ts("2026-10-20T00:00:00Z");
        let mut idle = ws("2026-01-01T00:00:00Z", None, None);
        assert!(auto_archive_due(&idle, cutoff));
        idle.auto_archive_disabled = true;
        assert!(!auto_archive_due(&idle, cutoff));
        idle.auto_archive_disabled = false;
        assert!(auto_archive_due(&idle, cutoff));
    }

    /// The auto-archive sweep as a job on the job runner.
    mod job {
        use std::sync::Arc;
        use std::time::Duration;

        use intent_core::WorkspaceId;
        use intent_store::{JobSeed, Store};
        use time::format_description::well_known::Rfc3339;
        use time::OffsetDateTime;

        use crate::auto_archive::{
            AutoArchiveJob, AUTO_ARCHIVE_JOB, DEFAULT_AUTO_ARCHIVE_INTERVAL,
            DEFAULT_AUTO_ARCHIVE_START_DELAY,
        };
        use crate::jobs::{JobHandler, JobLimits};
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

        /// `svc` with `workspace.autoArchiveIdleAfterDays` set to `days`.
        fn with_idle_days(f: &Fixture, days: u32) -> Services {
            let registry = Arc::new(
                crate::SettingsRegistry::load(f.root.join("auto-archive-job.config.toml"))
                    .expect("registry"),
            );
            registry
                .apply(&[(
                    "workspace.autoArchiveIdleAfterDays".to_string(),
                    serde_json::json!(days),
                )])
                .expect("set the idle window");
            f.svc.clone().with_settings_registry(registry)
        }

        /// Make `id` idle for `days`: its only activity stamp is its
        /// creation, `days` ago.
        async fn idle_for(store: &Store, id: &WorkspaceId, days: i64) {
            let stamp = (OffsetDateTime::now_utc() - time::Duration::days(days))
                .format(&Rfc3339)
                .unwrap();
            sqlx::query(
                "UPDATE workspace SET created_at = ?, last_activity = NULL, \
                 last_content_activity = NULL WHERE id = ?",
            )
            .bind(stamp)
            .bind(id.as_str())
            .execute(store.write_pool())
            .await
            .unwrap();
        }

        /// Make the job due now, as a row an earlier run left behind would be.
        async fn due_now(store: &Store) {
            store
                .ensure_job(&JobSeed {
                    kind: AUTO_ARCHIVE_JOB,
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
                    let status = store.job_status(AUTO_ARCHIVE_JOB, "").await.unwrap();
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
            .expect("the auto-archive job runs")
        }

        async fn archived(store: &Store, id: &WorkspaceId) -> bool {
            store.get_workspace(id).await.unwrap().archived
        }

        /// One sweep an hour, the first three minutes after its row is
        /// first seeded, as the loop it replaces ran.
        #[test]
        fn the_sweep_is_one_hourly_job_that_waits_out_the_startup_burst() {
            assert_eq!(AUTO_ARCHIVE_JOB, "workspace.auto-archive");
            assert_eq!(DEFAULT_AUTO_ARCHIVE_INTERVAL, HOUR);
            assert_eq!(DEFAULT_AUTO_ARCHIVE_START_DELAY, Duration::from_secs(180));
            let spec = AutoArchiveJob::default().spec();
            assert_eq!(spec.kind, AUTO_ARCHIVE_JOB);
            assert_eq!(spec.key, "");
            assert_eq!(spec.period, Some(HOUR));
            assert_eq!(spec.first_delay, Duration::from_secs(180));
            let fast = AutoArchiveJob::new(Duration::from_secs(60), Duration::ZERO).spec();
            assert_eq!(fast.period, Some(Duration::from_secs(60)));
            assert_eq!(fast.first_delay, Duration::ZERO);
        }

        /// A due run reads the window live and archives the workspace idle
        /// past it, keeps the recent one, and the job is due again after
        /// its period. A repeated run archives nothing more.
        #[intent_test_macros::daemon_test]
        async fn a_due_run_archives_idle_workspaces_and_repeats_harmlessly() {
            let f = fixture().await;
            let idle = create_workspace(&f).await;
            let recent = create_workspace(&f).await;
            idle_for(&f.store, &idle.id, 30).await;
            idle_for(&f.store, &recent.id, 2).await;
            let svc = with_idle_days(&f, 7);
            due_now(&f.store).await;
            let job = || -> Vec<Arc<dyn JobHandler>> {
                vec![Arc::new(AutoArchiveJob::new(HOUR, Duration::ZERO))]
            };
            let runner = svc.spawn_job_runner(job(), fast()).expect("a runner");
            let first = finished_run(&f.store, None).await;
            runner.abort();
            assert!(
                first.due_in > HOUR.saturating_sub(Duration::from_secs(60)),
                "due again after its period"
            );
            assert!(archived(&f.store, &idle.id).await, "idle past 7 days");
            assert!(!archived(&f.store, &recent.id).await, "idle 2 days");

            sqlx::query("UPDATE job SET due_at = 0 WHERE kind = ?")
                .bind(AUTO_ARCHIVE_JOB)
                .execute(f.store.write_pool())
                .await
                .unwrap();
            let runner = svc.spawn_job_runner(job(), fast()).expect("a runner");
            finished_run(&f.store, first.last_token).await;
            runner.abort();
            assert!(archived(&f.store, &idle.id).await);
            assert!(!archived(&f.store, &recent.id).await);
        }

        /// The archive commits under the job lease, but the cleanup after
        /// the commit does not guard it (only the archive fence's lease,
        /// which a store only this process uses does not take): a run that
        /// loses its job lease (or is drained) right after the commit still
        /// cancels the archived workspace's script monitors.
        #[intent_test_macros::daemon_test]
        async fn the_cleanup_after_the_commit_does_not_guard_the_job_lease() {
            let f = fixture().await;
            let idle = create_workspace(&f).await;
            idle_for(&f.store, &idle.id, 30).await;
            let svc =
                crate::test_support::fake_runtime::FakeRuntime::install(with_idle_days(&f, 7));
            due_now(&f.store).await;
            let runner = svc
                .spawn_job_runner(
                    vec![Arc::new(AutoArchiveJob::new(HOUR, Duration::ZERO))],
                    fast(),
                )
                .expect("a runner");
            finished_run(&f.store, None).await;
            runner.abort();
            assert!(archived(&f.store, &idle.id).await);
            assert_eq!(
                crate::test_support::fake_runtime::FakeRuntime::of(&svc).monitor_cancel_guards(),
                vec![0],
                "the monitor cancel does not guard the job lease"
            );
        }

        /// With the window off (the default), a run archives nothing and
        /// still succeeds: the job stays on its period, so turning the
        /// setting on applies at the next run, without a restart.
        #[intent_test_macros::daemon_test]
        async fn a_run_with_auto_archive_off_archives_nothing() {
            let f = fixture().await;
            let idle = create_workspace(&f).await;
            idle_for(&f.store, &idle.id, 3650).await;
            due_now(&f.store).await;
            let runner = f
                .svc
                .spawn_job_runner(
                    vec![Arc::new(AutoArchiveJob::new(HOUR, Duration::ZERO))],
                    fast(),
                )
                .expect("a runner");
            let status = finished_run(&f.store, None).await;
            runner.abort();
            assert_eq!(status.period, Some(HOUR));
            assert!(!archived(&f.store, &idle.id).await);
        }
    }
}
