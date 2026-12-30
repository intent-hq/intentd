//! The token-usage reconciliation scan as a job, [`TOKEN_USAGE_SCAN_JOB`],
//! on the job runner of both daemons (`crate::jobs`): the desktop daemon's
//! and each orchestrator tenant's.
//!
//! The end-of-turn live update (`agent_session.rs`) is the primary writer
//! of a workspace's durable `tokenUsage` (§5.23 / §19.1). This scan catches
//! up what the live path cannot see (providers without end-of-turn usage
//! reports, legacy per-message usage metadata): each run re-tallies every
//! active workspace whose message watermark moved
//! ([`Services::scan_workspace_token_usage`]), writes only a changed tally,
//! never regresses a live tally to zeros, and emits
//! `workspace:tokenUsage-changed` for each change, pausing between
//! workspaces so the sweep never monopolizes `SQLite` pool slots.
//!
//! One run at a time per tenant across processes: the job lease
//! (`job.usage.token-scan`) replaces the old loop's own lease. The run's
//! tally writes guard that lease (they inherit its write guard on the store
//! writer task that runs them), so on Postgres a run whose lease was lost
//! writes nothing, and the sweep stops at that write or before the next
//! workspace once the lease's fence fired. The drain drops a run at its
//! next await (a tally already handed to its writer task still commits);
//! the run records nothing and is due again at its retry time. Repeating a
//! run is harmless: it re-tallies
//! and writes only a change.

use std::time::Duration;

use crate::jobs::{JobContext, JobFuture, JobHandler, JobNext, JobSpec};

/// The job kind of the token-usage scan ([`TokenUsageScanJob`]).
pub const TOKEN_USAGE_SCAN_JOB: &str = "usage.token-scan";

/// The scan's period, and the delay before its first run once its row is
/// first seeded: the old loop's 300 s interval.
pub const DEFAULT_SCAN_INTERVAL: Duration = Duration::from_secs(300);

/// The token-usage scan as a periodic job: one sweep of the active
/// workspaces per run, every `interval`, the first `interval` after its
/// row is first seeded. A row that exists keeps its due time, so a restart
/// runs an overdue scan on the runner's first pass. See the
/// [module docs](self).
#[derive(Debug, Clone, Copy)]
pub struct TokenUsageScanJob {
    interval: Duration,
}

impl TokenUsageScanJob {
    #[must_use]
    pub fn new(interval: Duration) -> Self {
        Self { interval }
    }
}

impl Default for TokenUsageScanJob {
    fn default() -> Self {
        Self::new(DEFAULT_SCAN_INTERVAL)
    }
}

impl JobHandler for TokenUsageScanJob {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(TOKEN_USAGE_SCAN_JOB, self.interval).with_first_delay(self.interval)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        Box::pin(async move {
            // A failed listing or workspace is logged and the run still
            // succeeds: the next run is a period later, as the loop's next
            // tick was.
            ctx.services().scan_all_token_usage(Some(ctx.fence())).await;
            Ok(JobNext::Period)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use intent_core::WorkspaceId;
    use intent_store::{EventQuery, JobSeed, Store};

    use super::{TokenUsageScanJob, DEFAULT_SCAN_INTERVAL, TOKEN_USAGE_SCAN_JOB};
    use crate::events::{EventBus, SubscriptionFilter};
    use crate::jobs::{JobHandler, JobLimits};
    use crate::periodic_shutdown_tests::{entered, hold};
    use crate::Services;

    const HOUR: Duration = Duration::from_secs(3600);

    fn wait() -> Duration {
        intentd_test_support::test_timeout(Duration::from_secs(20))
    }

    fn fast() -> JobLimits {
        JobLimits {
            caps: crate::jobs::JobCaps::all(2),
            poll_min: Duration::from_millis(10),
            poll_max: Duration::from_millis(50),
            stop_grace: Duration::from_secs(5),
        }
    }

    async fn services() -> (
        Services,
        Store,
        EventBus,
        Vec<WorkspaceId>,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let mut workspaces = Vec::new();
        for _ in 0..2 {
            let ws = WorkspaceId::new();
            store
                .insert_workspace(&crate::tests::workspace(&ws))
                .await
                .unwrap();
            workspaces.push(ws);
        }
        let bus = EventBus::new(store.clone());
        let svc = Services::new_with_file_secrets(
            store.clone(),
            intent_core::FileSecretStore::with_path(dir.path().join("secrets.json")),
        )
        .with_event_bus(bus.clone());
        (svc, store, bus, workspaces, dir)
    }

    /// Make the scan due now, as a row an earlier run left behind would be.
    async fn due_now(store: &Store, period: Duration) {
        store
            .ensure_job(&JobSeed {
                kind: TOKEN_USAGE_SCAN_JOB,
                key: "",
                period: Some(period),
                first_delay: Duration::ZERO,
                payload: None,
            })
            .await
            .unwrap();
    }

    async fn scanned(store: &Store, workspaces: &[WorkspaceId]) -> usize {
        let mut scanned = 0;
        for ws in workspaces {
            scanned += usize::from(store.get_workspace(ws).await.unwrap().token_usage.is_some());
        }
        scanned
    }

    /// The scan keeps the old loop's cadence: one job per tenant, every
    /// five minutes, the first five minutes after its row is first seeded.
    #[test]
    fn the_scan_is_one_periodic_job_every_five_minutes() {
        assert_eq!(TOKEN_USAGE_SCAN_JOB, "usage.token-scan");
        assert_eq!(DEFAULT_SCAN_INTERVAL, Duration::from_secs(300));
        let spec = TokenUsageScanJob::default().spec();
        assert_eq!(spec.kind, TOKEN_USAGE_SCAN_JOB);
        assert_eq!(spec.key, "");
        assert_eq!(spec.period, Some(DEFAULT_SCAN_INTERVAL));
        assert_eq!(spec.first_delay, DEFAULT_SCAN_INTERVAL);
        let fast = TokenUsageScanJob::new(Duration::from_millis(100)).spec();
        assert_eq!(fast.period, Some(Duration::from_millis(100)));
        assert_eq!(fast.first_delay, Duration::from_millis(100));
    }

    /// A due scan runs on the job runner: every active workspace gets its
    /// tally, each change is announced once with
    /// `workspace:tokenUsage-changed`, and the job is due again after its
    /// period.
    #[tokio::test]
    async fn a_due_scan_runs_as_a_job_and_announces_each_change() {
        let (svc, store, bus, workspaces, _dir) = services().await;
        let mut sub = bus.subscribe(SubscriptionFilter {
            event_types: vec!["workspace:tokenUsage-changed".into()],
            ..Default::default()
        });
        due_now(&store, HOUR).await;
        let runner = svc
            .spawn_job_runner(vec![Arc::new(TokenUsageScanJob::new(HOUR))], fast())
            .expect("a runner");
        let status = tokio::time::timeout(wait(), async {
            loop {
                let status = store.job_status(TOKEN_USAGE_SCAN_JOB, "").await.unwrap();
                if status.as_ref().is_some_and(|s| s.finished) {
                    break status.unwrap();
                }
                // timing-guard: poll until the run recorded its result
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the scan job runs");
        assert_eq!(status.attempt, 0);
        assert_eq!(status.last_error, None);
        assert!(
            status.due_in > HOUR.saturating_sub(Duration::from_secs(60)),
            "due after its period"
        );
        assert_eq!(scanned(&store, &workspaces).await, workspaces.len());
        let mut announced = std::collections::HashMap::<WorkspaceId, usize>::new();
        while announced.values().sum::<usize>() < workspaces.len() {
            let batch = tokio::time::timeout(wait(), sub.recv())
                .await
                .expect("tokenUsage-changed broadcast")
                .expect("subscription open");
            for ev in batch {
                *announced.entry(ev.workspace_id).or_default() += 1;
            }
        }
        runner.abort();
        bus.shutdown().await.unwrap();
        for ws in &workspaces {
            assert_eq!(
                announced.get(ws).copied(),
                Some(1),
                "one change, one broadcast"
            );
            let events = store
                .query_events(&EventQuery {
                    workspace_id: Some(ws.clone()),
                    event_types: vec!["workspace:tokenUsage-changed".into()],
                    ..Default::default()
                })
                .await
                .unwrap();
            assert!(
                events.is_empty(),
                "workspace:tokenUsage-changed must be broadcast-only (never persisted to event table)"
            );
        }
    }

    /// A drain that lands mid-sweep (a graceful stop's `close_admission`)
    /// ends the sweep before the next workspace; the runner then ends on its
    /// own, records no result for the cut-short run and frees the job lease,
    /// so the next start takes the job at once.
    #[tokio::test]
    async fn a_drain_mid_sweep_stops_before_the_next_workspace_and_frees_the_job() {
        let (svc, store, _bus, workspaces, _dir) = services().await;
        due_now(&store, HOUR).await;
        let commit = hold(&svc, "token");
        let runner = svc
            .spawn_job_runner(vec![Arc::new(TokenUsageScanJob::new(HOUR))], fast())
            .expect("a runner");
        entered(&commit).await;
        assert!(
            store
                .acquire_job_lease(TOKEN_USAGE_SCAN_JOB, "", HOUR, 2)
                .await
                .unwrap()
                .is_none(),
            "the running scan holds its job lease"
        );
        svc.begin_settings_shutdown();
        commit.release();
        tokio::time::timeout(wait(), runner)
            .await
            .expect("the runner ends on its own once the drain began")
            .expect("the runner was not aborted");
        assert!(
            store
                .acquire_job_lease(TOKEN_USAGE_SCAN_JOB, "", HOUR, 2)
                .await
                .unwrap()
                .is_some(),
            "the stopped run freed its job lease"
        );
        let status = store
            .job_status(TOKEN_USAGE_SCAN_JOB, "")
            .await
            .unwrap()
            .unwrap();
        assert!(!status.finished, "a cut-short run records no result");
        assert_eq!(
            scanned(&store, &workspaces).await,
            1,
            "the sweep stopped before the next workspace"
        );
    }
}
