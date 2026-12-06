//! [`intent_app::tenant`]: the startup sweeps and background loops one
//! backend runs, started under its admissions and stopped as a set.

use intent_app::tenant::{self, Admission};
use intent_services::{EventBus, Services};
use intent_store::Store;

/// An admission fixed at construction.
struct Fixed(bool);

impl Admission for Fixed {
    fn allowed(&self) -> bool {
        self.0
    }
}

async fn composed(dir: &tempfile::TempDir) -> Services {
    let store = Store::open(&dir.path().join("svc.db"))
        .await
        .expect("open store");
    // The daemon's backend has an event bus: without one, the event-driven
    // loops end at once.
    let bus = EventBus::new(store.clone());
    intent_app::compose(
        Services::new_isolated(store)
            .with_event_bus(bus)
            .with_workspaces_root(dir.path().join("workspaces"))
            .with_assets_root(dir.path().join("assets")),
    )
}

async fn settled() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn refused_admissions_start_no_loop() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    tenant::restore_registries(&services, &Fixed(false), &Fixed(false)).await;
    let mut background =
        tenant::start_background(&services, dir.path(), &Fixed(false), &Fixed(false));
    settled().await;
    assert_eq!(background.loops_running(), 0);
    background.stop_loops().await;
    background
        .attachment_retention
        .await
        .expect("a refused sweep settles");
}

#[tokio::test]
async fn admitted_loops_run_until_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    tenant::restore_registries(&services, &Fixed(true), &Fixed(true)).await;
    let mut background =
        tenant::start_background(&services, dir.path(), &Fixed(true), &Fixed(true));
    settled().await;
    assert_eq!(background.loops_running(), tenant::LOOPS);
    background.stop_loops().await;
    assert_eq!(background.loops_running(), 0);
}

#[tokio::test]
async fn node_mode_runs_only_the_backends_own_upkeep() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    let mut background =
        tenant::start_background(&services, dir.path(), &Fixed(true), &Fixed(false));
    settled().await;
    assert_eq!(background.loops_running(), tenant::UPKEEP_LOOPS);
    background.stop_loops().await;
    assert_eq!(background.loops_running(), 0);
}

/// The scan every 50 ms, the first at once; the runner polls fast.
fn fast_jobs() -> intent_services::retention::TenantSweepTiming {
    intent_services::retention::TenantSweepTiming {
        token_usage_scan_interval: std::time::Duration::from_millis(50),
        limits: intent_services::jobs::JobLimits {
            poll_min: std::time::Duration::from_millis(10),
            poll_max: std::time::Duration::from_millis(50),
            ..intent_services::jobs::JobLimits::default()
        },
        ..Default::default()
    }
}

/// Both daemons run the same shared jobs: today the token-usage scan. They
/// are orchestration work, so node mode runs none.
#[test]
fn the_shared_jobs_are_the_token_usage_scan() {
    let timing = intent_services::retention::TenantSweepTiming::default();
    let kinds: Vec<String> = tenant::shared_jobs(&Fixed(true), &timing)
        .iter()
        .map(|job| job.spec().kind)
        .collect();
    assert_eq!(
        kinds,
        [intent_services::token_usage_scan::TOKEN_USAGE_SCAN_JOB]
    );
    let spec = tenant::shared_jobs(&Fixed(true), &timing)[0].spec();
    assert_eq!(spec.period, Some(std::time::Duration::from_secs(300)));
    assert!(tenant::shared_jobs(&Fixed(false), &timing).is_empty());
}

/// The desktop daemon's job runner runs the token-usage scan: a scan job
/// row is seeded and runs, and the workspace gets its tally.
#[tokio::test]
async fn the_daemon_job_runner_runs_the_token_usage_scan() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    let ws = intent_core::WorkspaceId::new();
    services
        .store()
        .insert_workspace(&intent_services::test_support::fixtures::workspace(&ws))
        .await
        .unwrap();
    let runner =
        tenant::start_daemon_job_runner(&services, &Fixed(true), &Fixed(true), fast_jobs())
            .expect("the daemon starts a job runner");
    let store = services.store().clone();
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(20)),
        async {
            loop {
                let status = store
                    .job_status(intent_services::token_usage_scan::TOKEN_USAGE_SCAN_JOB, "")
                    .await
                    .unwrap();
                let tallied = store
                    .get_workspace(&ws)
                    .await
                    .unwrap()
                    .token_usage
                    .is_some();
                if tallied && status.is_some_and(|s| s.finished) {
                    break;
                }
                // timing-guard: poll until the scan job ran
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the scan runs as the daemon's job");
    runner.abort();
}

/// Node mode (orchestration refused) and a refused upkeep start no job
/// runner: the daemon has no job to run there.
#[tokio::test]
async fn node_mode_starts_no_daemon_job_runner() {
    let dir = tempfile::tempdir().unwrap();
    let services = composed(&dir).await;
    assert!(
        tenant::start_daemon_job_runner(&services, &Fixed(true), &Fixed(false), fast_jobs())
            .is_none()
    );
    assert!(
        tenant::start_daemon_job_runner(&services, &Fixed(false), &Fixed(true), fast_jobs())
            .is_none()
    );
}
