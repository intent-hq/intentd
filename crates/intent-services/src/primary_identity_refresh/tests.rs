//! The primary identity refresh job on `SQLite`, with a scripted forge:
//! success deletes its row, an unreachable forge takes the runner's retries
//! and goes dead at the cap, and a restart while dead runs it again.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use intent_store::{JobSeed, JobState, JobStatus, Store};

use super::{PrimaryIdentityRefreshJob, PRIMARY_IDENTITY_REFRESH_JOB};
use crate::jobs::{
    JobContext, JobFuture, JobHandler, JobLimits, JobSpec, WantedFuture, DEFAULT_MAX_ATTEMPTS,
};
use crate::test_support::stub_forge::StubForge;
use crate::Services;

const HOUR: Duration = Duration::from_secs(3600);

fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(20))
}

/// Polls fast, so a test waits on the runner, not its sleep.
fn fast() -> JobLimits {
    JobLimits {
        caps: crate::jobs::JobCaps::all(2),
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(50),
        stop_grace: Duration::from_secs(5),
    }
}

/// A store whose primary row predates the GitHub connection (`login`
/// unset), and services on `forge`.
async fn unlinked(forge: &Arc<StubForge>) -> (tempfile::TempDir, Services) {
    let dir = crate::test_support::test_tempdir("intentd-identity-job-");
    let store = Store::open(&dir.path().join("db.sqlite")).await.unwrap();
    let primary = store.get_primary_principal().await.unwrap();
    assert!(primary.login.is_none(), "fixture precondition: {primary:?}");
    let services = Services::new_isolated(store).with_source_control(forge.clone());
    (dir, services)
}

fn handlers() -> Vec<Arc<dyn JobHandler>> {
    vec![Arc::new(PrimaryIdentityRefreshJob)]
}

/// The job, counting the runs that ended (a run can seed, run and delete
/// its row between two polls of the row).
#[derive(Default)]
struct Counted(Arc<AtomicU32>);

impl JobHandler for Counted {
    fn spec(&self) -> JobSpec {
        PrimaryIdentityRefreshJob.spec()
    }

    fn wanted(&self, services: &Services) -> WantedFuture {
        PrimaryIdentityRefreshJob.wanted(services)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let ended = Arc::clone(&self.0);
        let run = PrimaryIdentityRefreshJob.run(ctx);
        Box::pin(async move {
            let result = run.await;
            ended.fetch_add(1, Ordering::SeqCst);
            result
        })
    }
}

async fn until_runs(runs: &AtomicU32, n: u32, what: &str) {
    tokio::time::timeout(wait(), async {
        while runs.load(Ordering::SeqCst) < n {
            // timing-guard: poll interval while waiting for the runner
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

async fn status(store: &Store) -> Option<JobStatus> {
    store
        .job_status(PRIMARY_IDENTITY_REFRESH_JOB, "")
        .await
        .unwrap()
}

async fn until_row(store: &Store, what: &str, mut done: impl FnMut(Option<&JobStatus>) -> bool) {
    tokio::time::timeout(wait(), async {
        loop {
            if done(status(store).await.as_ref()) {
                return;
            }
            // timing-guard: poll interval while waiting for the runner
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

/// The job is the first production one-shot job: key "", due at once,
/// the default attempt cap, revived when dead.
#[test]
fn the_job_is_a_reviving_one_shot_job() {
    let spec = PrimaryIdentityRefreshJob.spec();
    assert_eq!(spec.kind, "identity.primary-refresh");
    assert_eq!(spec.key, "");
    assert_eq!(spec.period, None);
    assert_eq!(spec.first_delay, Duration::ZERO);
    assert_eq!(spec.max_attempts, DEFAULT_MAX_ATTEMPTS);
    assert_eq!(DEFAULT_MAX_ATTEMPTS, 5);
    assert!(spec.revive_dead, "each start revives a dead refresh");
}

/// A run links the unlinked primary from `GET /user` and its row goes; the
/// next start runs it again and, the primary now linked, asks the forge
/// nothing and leaves no row.
#[tokio::test]
async fn a_refresh_links_the_primary_and_its_row_goes() {
    let forge = Arc::new(StubForge::default());
    let (_dir, services) = unlinked(&forge).await;
    let store = services.store().clone();

    let counted = Arc::new(Counted::default());
    let runs = Arc::clone(&counted.0);
    let runner = services
        .spawn_job_runner(vec![counted as Arc<dyn JobHandler>], fast())
        .unwrap();
    until_runs(&runs, 1, "the refresh's run").await;
    until_row(&store, "the refresh's row to go", |s| s.is_none()).await;
    let primary = store.get_primary_principal().await.unwrap();
    assert_eq!(primary.login.as_deref(), Some("octocat"), "{primary:?}");
    assert_eq!(primary.github_user_id, Some(583_231));
    assert_eq!(forge.get_user_calls.load(Ordering::SeqCst), 1);
    runner.abort();
    let _ = runner.await;

    // A restart seeds the job again; a linked primary is a success with no
    // forge call.
    let counted = Arc::new(Counted::default());
    let runs = Arc::clone(&counted.0);
    let runner = services
        .spawn_job_runner(vec![counted as Arc<dyn JobHandler>], fast())
        .unwrap();
    until_runs(&runs, 1, "the restart's run").await;
    until_row(&store, "the restart's row to go", |s| s.is_none()).await;
    assert_eq!(
        forge.get_user_calls.load(Ordering::SeqCst),
        1,
        "a linked primary is not refreshed"
    );
    runner.abort();
}

/// An unreachable forge fails the run: the runner retries it with its
/// backoff and the job goes dead at the cap, kept for diagnostics, with the
/// primary left unlinked. A restart while dead revives it: the forge is
/// reachable again, the run links the primary and the row goes.
///
/// The row starts with four attempts that never finished (as four crashed
/// starts would leave it), so the runner's fifth attempt is the last one
/// without waiting out the real backoff.
#[tokio::test]
async fn an_unreachable_forge_goes_dead_at_the_cap_and_a_restart_revives_it() {
    let forge = Arc::new(StubForge::default());
    forge.get_user_unreachable.store(true, Ordering::SeqCst);
    let (_dir, services) = unlinked(&forge).await;
    let store = services.store().clone();
    store
        .ensure_job(&JobSeed {
            kind: PRIMARY_IDENTITY_REFRESH_JOB,
            key: "",
            period: None,
            first_delay: Duration::ZERO,
            payload: None,
        })
        .await
        .unwrap();
    for _ in 1..DEFAULT_MAX_ATTEMPTS {
        let lease = store
            .acquire_job_lease(PRIMARY_IDENTITY_REFRESH_JOB, "", HOUR, 1)
            .await
            .unwrap()
            .unwrap();
        store
            .start_job(&lease, Duration::ZERO)
            .await
            .unwrap()
            .unwrap();
        store.release_lease(lease).await.unwrap();
    }

    let runner = services.spawn_job_runner(handlers(), fast()).unwrap();
    until_row(&store, "the refresh to go dead", |s| {
        s.is_some_and(|s| s.state == JobState::Dead)
    })
    .await;
    let dead = status(&store).await.unwrap();
    assert_eq!(dead.attempt, DEFAULT_MAX_ATTEMPTS, "dead at the cap");
    assert!(
        dead.last_error
            .as_deref()
            .is_some_and(|e| e.contains("the forge identity is unreachable")),
        "the run's own failure is kept: {dead:?}"
    );
    assert_eq!(
        forge.get_user_calls.load(Ordering::SeqCst),
        1,
        "only the last attempt ran here"
    );
    assert!(store.get_primary_principal().await.unwrap().login.is_none());
    runner.abort();
    let _ = runner.await;

    forge.get_user_unreachable.store(false, Ordering::SeqCst);
    let runner = services.spawn_job_runner(handlers(), fast()).unwrap();
    until_row(&store, "the revived refresh's row to go", |s| s.is_none()).await;
    assert_eq!(
        store
            .get_primary_principal()
            .await
            .unwrap()
            .login
            .as_deref(),
        Some("octocat")
    );
    assert_eq!(forge.get_user_calls.load(Ordering::SeqCst), 2);
    runner.abort();
}

/// A forge that rejects the credential is not connected: the run succeeds
/// with nothing to retry, so the row goes after one forge call and the
/// primary stays unlinked.
#[tokio::test]
async fn a_rejected_credential_is_a_success_with_nothing_to_retry() {
    let forge = Arc::new(StubForge::unauthenticated());
    let (_dir, services) = unlinked(&forge).await;
    let store = services.store().clone();
    let counted = Arc::new(Counted::default());
    let runs = Arc::clone(&counted.0);
    let runner = services
        .spawn_job_runner(vec![counted as Arc<dyn JobHandler>], fast())
        .unwrap();
    until_runs(&runs, 1, "the run").await;
    until_row(&store, "the row to go", |s| s.is_none()).await;
    assert_eq!(forge.get_user_calls.load(Ordering::SeqCst), 1);
    assert!(store.get_primary_principal().await.unwrap().login.is_none());
    runner.abort();
}

/// The job is wanted while the daemon has a GitHub credential (here, the
/// injected forge), so a runner seeds it.
#[tokio::test]
async fn a_daemon_with_a_github_connection_wants_the_job() {
    let forge = Arc::new(StubForge::default());
    let (_dir, services) = unlinked(&forge).await;
    assert!(PrimaryIdentityRefreshJob.wanted(&services).await);
}
