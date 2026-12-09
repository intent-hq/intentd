//! The background PR refresh as the keyed `pr.refresh` job
//! (`crate::pr_refresh_job`): a runner refreshes each served workspace on
//! its interval, a run whose workspace is gone removes its row, a pause
//! defers a run without a failure (an empty bucket: `discovery_http`'s
//! `budget_deferral_logs_one_summary_per_repository_not_per_root`, which
//! needs a forge whose reads draw from the budget), and an agent starting in
//! an idle workspace pulls its row due within the active interval.
use super::*;
use crate::jobs::{JobHandler, JobLimits};
use crate::pr_refresh_job::{PrRefreshJob, PR_REFRESH_JOB};

async fn setup(forge: Arc<StubForge>, pr_number: Option<u64>) -> (TempDb, Services, WorkspaceId) {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws_id = WorkspaceId::new();
    let mut ws = workspace(&ws_id);
    ws.branch = "feature".into();
    ws.repository_owner = Some("o".into());
    ws.repository_name = Some("r".into());
    ws.pr_number = pr_number;
    ws.updated_at = now_iso();
    store.insert_workspace(&ws).await.expect("ws");
    let bus = crate::EventBus::new(store.clone());
    let svc = Services::new_isolated(store)
        .with_event_bus(bus)
        .with_source_control(forge)
        .with_pr_monitor_poll_seconds(60);
    (tmp, svc, ws_id)
}

async fn row(svc: &Services, ws: &WorkspaceId) -> Option<intent_store::JobStatus> {
    svc.store()
        .job_status(PR_REFRESH_JOB, ws.as_str())
        .await
        .unwrap()
}

fn fast() -> JobLimits {
    JobLimits {
        poll_min: std::time::Duration::from_millis(10),
        poll_max: std::time::Duration::from_millis(50),
        ..JobLimits::default()
    }
}

async fn eventually(what: &str, mut done: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        async {
            while !done().await {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .unwrap_or_else(|_| panic!("timed out waiting: {what}"));
}

#[test]
fn the_job_is_keyed_and_of_the_forge_class() {
    let spec = PrRefreshJob.spec();
    assert_eq!(spec.kind, "pr.refresh");
    assert!(spec.keyed);
    assert_eq!(spec.class, crate::jobs::JobClass::Forge);
}

/// The job runner refreshes a new workspace (its row is due at once),
/// records the run, and makes the row due again after the workspace's
/// interval; archiving the workspace deletes the row, so the runner runs
/// it no more.
#[tokio::test]
async fn the_runner_refreshes_a_new_workspace_on_its_interval() {
    let forge = Arc::new(StubForge {
        discover: true,
        ..Default::default()
    });
    let (_t, svc, ws) = setup(forge.clone(), None).await;
    let runner = svc
        .spawn_job_runner(vec![Arc::new(PrRefreshJob)], fast())
        .expect("an owner runs jobs");
    eventually("the runner linked the PR", async || {
        svc.store().get_workspace(&ws).await.unwrap().pr_number == Some(42)
    })
    .await;
    eventually("the run was recorded", async || {
        row(&svc, &ws).await.is_some_and(|r| r.finished)
    })
    .await;
    let status = row(&svc, &ws).await.unwrap();
    assert_eq!(status.attempt, 0);
    assert!(
        status.due_in > std::time::Duration::from_secs(50),
        "due again after the 60 s active interval: {:?}",
        status.due_in
    );
    let discoveries = forge.seen_pr_queries.lock().unwrap().len();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(
        forge.seen_pr_queries.lock().unwrap().len(),
        discoveries,
        "no second run inside the interval"
    );

    svc.store()
        .archive_workspace_detaching_guests(&ws, &now_iso())
        .await
        .unwrap();
    assert!(row(&svc, &ws).await.is_none(), "archive deleted the row");
    runner.abort();
}

/// A row whose workspace is gone (a missed delete) is removed by its own
/// run, without a forge call.
#[tokio::test]
async fn a_run_whose_workspace_is_gone_removes_its_row() {
    let forge = Arc::new(StubForge::default());
    let (_t, svc, _ws) = setup(forge.clone(), Some(42)).await;
    let gone = WorkspaceId::new();
    svc.store()
        .ensure_keyed_job(
            PR_REFRESH_JOB,
            gone.as_str(),
            std::time::Duration::ZERO,
            Some(intent_store::PR_REFRESH_JOB_PERIOD),
            None,
        )
        .await
        .unwrap();
    assert_eq!(svc.run_due_pr_refresh_jobs().await, 2);
    assert!(row(&svc, &gone).await.is_none(), "the run removed the row");
    assert_eq!(
        forge.seen_get_pr.lock().unwrap().len(),
        1,
        "only the live one"
    );
}

/// The rate-limit pause defers the run without a forge call or a failure,
/// by at most the workspace's interval (plus its spread).
#[tokio::test]
async fn a_pause_defers_the_run_without_a_failure() {
    let forge = Arc::new(StubForge::default());
    let (_t, svc, ws) = setup(forge.clone(), Some(42)).await;
    svc.pause_forge_budget_for(std::time::Duration::from_secs(3600), false)
        .await;
    assert_eq!(svc.run_due_pr_refresh_jobs().await, 1);
    assert!(forge.seen_get_pr.lock().unwrap().is_empty());
    let status = row(&svc, &ws).await.unwrap();
    assert_eq!(status.attempt, 0);
    assert!(status.last_error.is_none());
    assert!(
        status.due_in <= std::time::Duration::from_secs(66),
        "{:?}",
        status.due_in
    );
}

/// An agent starting in an idle workspace pulls its row due within the
/// active interval, instead of the idle tier's hour.
#[tokio::test]
async fn an_agent_starting_pulls_the_row_due_within_the_active_interval() {
    let forge = Arc::new(StubForge::default());
    let (_t, svc, ws) = setup(forge.clone(), Some(42)).await;
    svc.store()
        .delete_keyed_job(PR_REFRESH_JOB, ws.as_str())
        .await
        .unwrap();
    svc.store()
        .ensure_keyed_job(
            PR_REFRESH_JOB,
            ws.as_str(),
            std::time::Duration::from_secs(3600),
            Some(intent_store::PR_REFRESH_JOB_PERIOD),
            None,
        )
        .await
        .unwrap();
    svc.agent_activity_begin(&ws).await;
    eventually("the row was pulled", async || {
        row(&svc, &ws)
            .await
            .is_some_and(|r| r.due_in <= std::time::Duration::from_secs(60))
    })
    .await;
    svc.agent_activity_end(&ws);
}

/// An automatic refresh decides readiness under the job lease, not only on
/// the status it read before taking it: a call that read a run in flight
/// (no finish since its start, so ready), and whose run then finished and
/// released the lease before this call took it, skips with no forge read
/// instead of repeating the refresh just done.
#[tokio::test]
async fn an_automatic_refresh_rechecks_readiness_under_the_job_lease() {
    let forge = Arc::new(StubForge::default());
    let (_t, svc, ws) = setup(forge.clone(), Some(42)).await;
    let store = svc.store().clone();
    let hour = std::time::Duration::from_secs(3600);
    // Another run is in flight: it holds the job lease and started the row.
    let lease = store
        .acquire_job_lease(PR_REFRESH_JOB, ws.as_str(), hour, u32::MAX)
        .await
        .unwrap()
        .expect("the job lease is free");
    store
        .start_job(&lease, hour)
        .await
        .unwrap()
        .expect("the run starts");
    let before = row(&svc, &ws).await.unwrap();
    assert!(before.since_finished.is_none() && !before.due_in.is_zero());

    let park = crate::jobs::run_now_park::add(PR_REFRESH_JOB, ws.as_str());
    let call = tokio::spawn({
        let (svc, ws) = (svc.clone(), ws.clone());
        async move { svc.refresh_workspace_pr_automatically_for_test(&ws).await }
    });
    park.wait_reached().await;
    // The run finishes and frees the lease before the call takes it.
    store
        .finish_job(&lease, intent_store::JobResult::Done { next: Some(hour) })
        .await
        .unwrap();
    store.release_lease(lease).await.unwrap();
    park.release();

    assert_eq!(call.await.unwrap().unwrap(), "skipped");
    assert!(
        forge.seen_get_pr.lock().unwrap().is_empty(),
        "no second forge read inside the interval"
    );
    let after = row(&svc, &ws).await.unwrap();
    assert!(after.finished && !after.due_in.is_zero(), "{after:?}");
}
