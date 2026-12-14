//! The job runner on `SQLite` (one process): what it runs, what it records,
//! and how it stops. The two-handle and tenant-state tests run on Postgres
//! (`intentd-orchestrator/tests/job_runner.rs`).

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use intent_core::{Error, Result};
use intent_store::{JobSeed, JobState, Store};
use tokio::sync::{watch, Notify};

use super::{
    jittered, job_retry_after, JobContext, JobFuture, JobHandler, JobLimits, JobNext, JobSpec,
    WantedFuture, DEFAULT_MAX_ATTEMPTS,
};
use crate::replica::ReplicaState;
use crate::Services;

const HOUR: Duration = Duration::from_secs(3600);
/// Slack for the time between a store call and the read that checks it.
const SLACK: Duration = Duration::from_secs(30);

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

async fn services() -> (tempfile::TempDir, Services) {
    let dir = crate::test_support::test_tempdir("intentd-jobs-");
    let store = Store::open(&dir.path().join("db.sqlite")).await.unwrap();
    (dir, Services::new_isolated(store))
}

/// What a [`Probe`] run does.
#[derive(Clone)]
enum Behavior {
    Succeed(JobNext),
    Fail,
    /// Signals `started`, then waits forever; sets `dropped` when the run is
    /// dropped.
    Block {
        started: Arc<Notify>,
        dropped: Arc<AtomicBool>,
    },
}

/// A handler that counts its runs and behaves as told.
struct Probe {
    spec: JobSpec,
    runs: Arc<AtomicU32>,
    behavior: Behavior,
    /// The attempt each run saw.
    attempts: Arc<std::sync::Mutex<Vec<u32>>>,
    /// What [`JobHandler::wanted`] answers.
    wanted: bool,
}

impl Probe {
    fn new(spec: JobSpec, behavior: Behavior) -> Arc<Self> {
        Arc::new(Self {
            spec,
            runs: Arc::default(),
            behavior,
            attempts: Arc::default(),
            wanted: true,
        })
    }

    fn unwanted(spec: JobSpec) -> Arc<Self> {
        Arc::new(Self {
            spec,
            runs: Arc::default(),
            behavior: Behavior::Succeed(JobNext::Period),
            attempts: Arc::default(),
            wanted: false,
        })
    }

    fn runs(&self) -> u32 {
        self.runs.load(Ordering::SeqCst)
    }
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl JobHandler for Probe {
    fn spec(&self) -> JobSpec {
        self.spec.clone()
    }

    fn wanted(&self, _services: &Services) -> WantedFuture {
        let wanted = self.wanted;
        Box::pin(async move { wanted })
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        self.runs.fetch_add(1, Ordering::SeqCst);
        self.attempts.lock().unwrap().push(ctx.run().attempt);
        let behavior = self.behavior.clone();
        Box::pin(async move {
            match behavior {
                Behavior::Succeed(next) => Ok(next),
                Behavior::Fail => Err(Error::Internal("probe failed".into())),
                Behavior::Block { started, dropped } => {
                    let _flag = DropFlag(dropped);
                    started.notify_one();
                    std::future::pending::<Result<JobNext>>().await
                }
            }
        })
    }
}

fn periodic(kind: &str) -> JobSpec {
    JobSpec::periodic(kind, HOUR)
}

fn blocking() -> (Behavior, Arc<Notify>, Arc<AtomicBool>) {
    let started = Arc::new(Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    (
        Behavior::Block {
            started: Arc::clone(&started),
            dropped: Arc::clone(&dropped),
        },
        started,
        dropped,
    )
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    tokio::time::timeout(wait(), async {
        while !done() {
            // timing-guard: poll interval while waiting for the runner
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

async fn until_status(
    store: &Store,
    kind: &str,
    what: &str,
    mut done: impl FnMut(&intent_store::JobStatus) -> bool,
) -> intent_store::JobStatus {
    tokio::time::timeout(wait(), async {
        loop {
            if let Some(status) = store.job_status(kind, "").await.unwrap() {
                if done(&status) {
                    return status;
                }
            }
            // timing-guard: poll interval while waiting for the runner
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
}

fn assert_within(actual: Duration, low: Duration, high: Duration, what: &str) {
    assert!(
        low <= actual && actual <= high,
        "{what}: {actual:?} not in {low:?}..={high:?}"
    );
}

fn handlers(probes: &[&Arc<Probe>]) -> Vec<Arc<dyn JobHandler>> {
    probes
        .iter()
        .map(|p| Arc::clone(*p) as Arc<dyn JobHandler>)
        .collect()
}

#[test]
fn the_retry_delay_has_ten_percent_jitter_and_stays_bounded() {
    assert_eq!(
        jittered(Duration::from_secs(100), 0.0),
        Duration::from_secs(90)
    );
    assert_eq!(
        jittered(Duration::from_secs(100), 0.5),
        Duration::from_secs(100)
    );
    assert_eq!(
        jittered(Duration::from_secs(100), 1.0),
        Duration::from_secs(110)
    );
    assert_eq!(
        jittered(intent_store::JOB_DELAY_MAX, 1.0),
        intent_store::JOB_DELAY_MAX,
        "never past the store's limit"
    );
    for attempt in 1..=12 {
        let base = intent_store::job_retry_delay(attempt, HOUR);
        let delay = job_retry_after(attempt, Some(HOUR));
        assert_within(delay, base * 9 / 10, base * 11 / 10, "jittered retry");
    }
    let one_shot = job_retry_after(30, None);
    assert!(
        one_shot <= HOUR * 11 / 10,
        "a one-shot job backs off to an hour"
    );
}

#[tokio::test]
async fn a_due_job_runs_once_and_is_due_again_after_its_period() {
    let (_dir, services) = services().await;
    let probe = Probe::new(periodic("test.once"), Behavior::Succeed(JobNext::Period));
    let runner = services
        .spawn_job_runner(handlers(&[&probe]), fast())
        .expect("an owner starts the runner");

    let status = until_status(services.store(), "test.once", "the run to finish", |s| {
        s.finished
    })
    .await;
    // timing-guard: several polls, to see that the runner does not run it again
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        probe.runs(),
        1,
        "a done job is not due again before its period"
    );
    assert_eq!(*probe.attempts.lock().unwrap(), vec![1]);
    assert_eq!(status.attempt, 0);
    assert_eq!(status.last_error, None);
    assert_within(
        status.due_in,
        HOUR.saturating_sub(SLACK),
        HOUR,
        "due after its period",
    );
    let lease = services
        .store()
        .acquire_job_lease("test.once", "", HOUR, 1)
        .await
        .unwrap();
    assert!(lease.is_some(), "the runner released the job lease");
    runner.abort();
}

#[tokio::test]
async fn the_handler_sets_the_next_delay() {
    let (_dir, services) = services().await;
    let next = Duration::from_secs(300);
    let probe = Probe::new(
        periodic("test.next"),
        Behavior::Succeed(JobNext::After(next)),
    );
    let runner = services
        .spawn_job_runner(handlers(&[&probe]), fast())
        .unwrap();
    let status = until_status(services.store(), "test.next", "the run", |s| s.finished).await;
    assert_within(
        status.due_in,
        next.saturating_sub(SLACK),
        next,
        "due after the handler's delay",
    );
    runner.abort();
}

#[tokio::test]
async fn a_failure_backs_off_with_jitter() {
    let (_dir, services) = services().await;
    let probe = Probe::new(periodic("test.fail"), Behavior::Fail);
    let runner = services
        .spawn_job_runner(handlers(&[&probe]), fast())
        .unwrap();
    let status = until_status(services.store(), "test.fail", "the failure", |s| s.finished).await;
    assert_eq!(status.attempt, 1);
    assert!(status
        .last_error
        .as_deref()
        .unwrap()
        .contains("probe failed"));
    assert_eq!(
        status.state,
        JobState::Scheduled,
        "a periodic job never goes dead"
    );
    // 30 s ± 10 %, less the time since the finish.
    assert_within(
        status.due_in,
        Duration::from_secs(22),
        Duration::from_secs(33),
        "the first retry delay",
    );
    assert_eq!(probe.runs(), 1);
    runner.abort();
}

#[tokio::test]
async fn a_one_shot_job_goes_dead_after_its_max_attempts() {
    let (_dir, services) = services().await;
    let spec = JobSpec::one_shot("test.one-shot", "").with_max_attempts(1);
    let probe = Probe::new(spec, Behavior::Fail);
    let runner = services
        .spawn_job_runner(handlers(&[&probe]), fast())
        .unwrap();
    let status = until_status(services.store(), "test.one-shot", "the job to die", |s| {
        s.state == JobState::Dead
    })
    .await;
    assert_eq!(status.attempt, 1);
    assert!(status
        .last_error
        .as_deref()
        .unwrap()
        .contains("probe failed"));
    assert_eq!(probe.runs(), 1);
    runner.abort();
}

#[tokio::test]
async fn a_one_shot_job_past_its_max_attempts_goes_dead_without_running() {
    let (_dir, services) = services().await;
    let store = services.store();
    let kind = "test.crashed";
    store
        .ensure_job(&JobSeed {
            kind,
            key: "",
            period: None,
            first_delay: Duration::ZERO,
            payload: None,
        })
        .await
        .unwrap();
    // Two runs that never finished (a crash each), due again at once.
    for _ in 0..2 {
        let lease = store
            .acquire_job_lease(kind, "", HOUR, 1)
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
    let probe = Probe::new(
        JobSpec::one_shot(kind, "").with_max_attempts(2),
        Behavior::Succeed(JobNext::Period),
    );
    let runner = services
        .spawn_job_runner(handlers(&[&probe]), fast())
        .unwrap();
    let status = until_status(store, kind, "the job to die", |s| s.state == JobState::Dead).await;
    assert_eq!(
        probe.runs(),
        0,
        "a job past its attempts does not run again"
    );
    assert!(status.last_error.unwrap().contains("attempts"));
    runner.abort();
}

#[tokio::test]
async fn a_one_shot_job_that_succeeds_is_deleted() {
    let (_dir, services) = services().await;
    let probe = Probe::new(
        JobSpec::one_shot("test.once-only", "k1"),
        Behavior::Succeed(JobNext::Period),
    );
    let runner = services
        .spawn_job_runner(handlers(&[&probe]), fast())
        .unwrap();
    until("the one-shot run", || probe.runs() == 1).await;
    tokio::time::timeout(wait(), async {
        while services
            .store()
            .job_status("test.once-only", "k1")
            .await
            .unwrap()
            .is_some()
        {
            // timing-guard: poll interval while waiting for the runner
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the row goes on success");
    runner.abort();
}

#[tokio::test]
async fn a_drain_stops_the_runner_and_releases_the_running_job_lease() {
    let (_dir, services) = services().await;
    let (behavior, started, dropped) = blocking();
    let probe = Probe::new(periodic("test.block"), behavior);
    let runner = services
        .spawn_job_runner(handlers(&[&probe]), fast())
        .unwrap();
    tokio::time::timeout(wait(), started.notified())
        .await
        .expect("the handler starts");

    services.settings_tasks.close();
    tokio::time::timeout(wait(), runner)
        .await
        .expect("the drain stops the runner")
        .unwrap();
    assert!(
        dropped.load(Ordering::SeqCst),
        "the running handler was cancelled"
    );
    let status = services
        .store()
        .job_status("test.block", "")
        .await
        .unwrap()
        .unwrap();
    assert!(!status.finished, "a cancelled run records no result");
    assert_eq!(status.attempt, 1, "it counts as an attempt");
    assert!(
        services
            .store()
            .acquire_job_lease("test.block", "", HOUR, 1)
            .await
            .unwrap()
            .is_some(),
        "the stopping runner released the job lease"
    );
}

/// A stop that cuts a pass short after its job lease was committed but
/// before the runner keeps it leaves no lease behind: a successor takes the
/// job at once, not after the lease's TTL.
#[tokio::test]
async fn a_stop_between_the_lease_commit_and_its_keeper_leaves_no_lease() {
    let (_dir, services) = services().await;
    let probe = Probe::new(periodic("test.cut"), Behavior::Succeed(JobNext::Period));
    let mut runner = super::runner::JobRunner::new(services.clone(), handlers(&[&probe]), fast());
    let reached = runner.pause_after_acquire_for_tests();
    let running = intent_core::spawn_daemon(runner.run());
    tokio::time::timeout(wait(), reached.notified())
        .await
        .expect("the take acquires the job lease");

    services.settings_tasks.close();
    tokio::time::timeout(wait(), running)
        .await
        .expect("the drain stops the runner")
        .unwrap();
    assert_eq!(
        probe.runs.load(Ordering::SeqCst),
        0,
        "the job never started"
    );
    assert!(
        services
            .store()
            .acquire_job_lease("test.cut", "", HOUR, 1)
            .await
            .unwrap()
            .is_some(),
        "the stopping runner released the lease its cut-short take committed"
    );
}

/// A handler that keeps its thread past the drain's grace still holds its
/// job lease when the runner stops: the lease lapses on its own, so no
/// successor runs the job while this process still does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_still_running_past_the_grace_keeps_its_lease() {
    struct Stuck {
        started: Arc<Notify>,
        free: Arc<AtomicBool>,
    }
    impl JobHandler for Stuck {
        fn spec(&self) -> JobSpec {
            periodic("test.stuck")
        }
        fn run(&self, _ctx: JobContext) -> JobFuture {
            let started = Arc::clone(&self.started);
            let free = Arc::clone(&self.free);
            Box::pin(async move {
                started.notify_one();
                // Blocks its thread, so the stop cannot drop the run.
                while !free.load(Ordering::SeqCst) {
                    // timing-guard: a handler that holds its thread on purpose
                    std::thread::sleep(Duration::from_millis(10));
                }
                Ok(JobNext::Period)
            })
        }
    }
    let (_dir, services) = services().await;
    let stuck = Arc::new(Stuck {
        started: Arc::new(Notify::new()),
        free: Arc::new(AtomicBool::new(false)),
    });
    let free = Arc::clone(&stuck.free);
    let started = Arc::clone(&stuck.started);
    let limits = JobLimits {
        stop_grace: Duration::from_millis(200),
        ..fast()
    };
    let runner = services
        .spawn_job_runner(vec![stuck as Arc<dyn JobHandler>], limits)
        .unwrap();
    tokio::time::timeout(wait(), started.notified())
        .await
        .expect("the handler starts");

    services.settings_tasks.close();
    let stopped = tokio::time::timeout(wait(), runner).await;
    let successor = services
        .store()
        .acquire_job_lease("test.stuck", "", HOUR, 1)
        .await;
    free.store(true, Ordering::SeqCst);
    stopped.expect("the runner stops after the grace").unwrap();
    assert!(
        successor.unwrap().is_none(),
        "the lease of a handler still running is not released"
    );
}

/// Hands its run's [`intent_store::LeaseLoss`] to the test, then blocks
/// until dropped.
struct Losable {
    loss: Arc<std::sync::Mutex<Option<Arc<intent_store::LeaseLoss>>>>,
    started: Arc<Notify>,
    dropped: Arc<AtomicBool>,
}

impl JobHandler for Losable {
    fn spec(&self) -> JobSpec {
        periodic("test.losable")
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        *self.loss.lock().unwrap() = Some(ctx.lease_loss());
        let started = Arc::clone(&self.started);
        let dropped = Arc::clone(&self.dropped);
        Box::pin(async move {
            let _flag = DropFlag(dropped);
            started.notify_one();
            std::future::pending::<Result<JobNext>>().await
        })
    }
}

/// The lease-loss test seam (`JobContext::lease_loss`) on `SQLite`: losing
/// a running job's lease hands it to a newer holder and fires the run's
/// fence, so the runner drops the run, records nothing, and cannot run the
/// job again until that holder lets go.
#[tokio::test]
async fn a_run_whose_lease_the_test_loses_is_dropped_and_records_nothing() {
    let (_dir, services) = services().await;
    let handler = Arc::new(Losable {
        loss: Arc::default(),
        started: Arc::new(Notify::new()),
        dropped: Arc::new(AtomicBool::new(false)),
    });
    let runner = services
        .spawn_job_runner(vec![Arc::clone(&handler) as Arc<dyn JobHandler>], fast())
        .unwrap();
    tokio::time::timeout(wait(), handler.started.notified())
        .await
        .expect("the handler starts");
    let loss = handler.loss.lock().unwrap().take().expect("the run's seam");

    let taken = loss.lose().await.unwrap();
    until("the runner to drop the run", || {
        handler.dropped.load(Ordering::SeqCst)
    })
    .await;
    let status = services
        .store()
        .job_status("test.losable", "")
        .await
        .unwrap()
        .unwrap();
    assert!(!status.finished, "a lost run records no result");
    assert!(
        status.last_token.unwrap() < taken.token(),
        "the test's holder is newer than the run's"
    );
    assert!(
        services
            .store()
            .acquire_job_lease("test.losable", "", HOUR, 2)
            .await
            .unwrap()
            .is_none(),
        "the test's holder keeps the job lease"
    );
    services.store().release_lease(taken).await.unwrap();
    runner.abort();
}

#[tokio::test]
async fn an_aborted_runner_cancels_its_running_handlers() {
    let (_dir, services) = services().await;
    let (behavior, started, dropped) = blocking();
    let probe = Probe::new(periodic("test.abort"), behavior);
    let runner = services
        .spawn_job_runner(handlers(&[&probe]), fast())
        .unwrap();
    tokio::time::timeout(wait(), started.notified())
        .await
        .expect("the handler starts");
    runner.abort();
    until("the handler to be dropped", || {
        dropped.load(Ordering::SeqCst)
    })
    .await;
}

#[tokio::test]
async fn the_local_cap_limits_concurrent_runs() {
    let (_dir, services) = services().await;
    let (first, started_a, _) = blocking();
    let (second, started_b, _) = blocking();
    let a = Probe::new(periodic("test.cap-a"), first);
    let b = Probe::new(periodic("test.cap-b"), second);
    let limits = JobLimits {
        caps: crate::jobs::JobCaps::all(1),
        ..fast()
    };
    let runner = services
        .spawn_job_runner(handlers(&[&a, &b]), limits)
        .unwrap();
    tokio::select! {
        () = started_a.notified() => {}
        () = started_b.notified() => {}
        () = tokio::time::sleep(wait()) => panic!("no job started"),
    }
    // timing-guard: several polls, to see that the runner starts no second job
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(a.runs() + b.runs(), 1, "one running job under a cap of 1");
    runner.abort();
}

#[tokio::test]
async fn a_failed_seed_does_not_stop_the_other_jobs() {
    let (_dir, services) = services().await;
    services
        .store()
        .ensure_job(&JobSeed {
            kind: "test.reshaped",
            key: "",
            period: None,
            first_delay: HOUR,
            payload: None,
        })
        .await
        .unwrap();
    let reshaped = Probe::new(
        periodic("test.reshaped"),
        Behavior::Succeed(JobNext::Period),
    );
    let fine = Probe::new(periodic("test.fine"), Behavior::Succeed(JobNext::Period));
    let runner = services
        .spawn_job_runner(handlers(&[&reshaped, &fine]), fast())
        .unwrap();
    until("the other job to run", || fine.runs() == 1).await;
    assert!(!runner.is_finished(), "the runner keeps running");
    assert_eq!(reshaped.runs(), 0);
    runner.abort();
}

#[tokio::test]
async fn jobs_of_other_kinds_are_left_alone() {
    let (_dir, services) = services().await;
    services
        .store()
        .ensure_job(&JobSeed {
            kind: "test.unknown",
            key: "",
            period: Some(HOUR),
            first_delay: Duration::ZERO,
            payload: None,
        })
        .await
        .unwrap();
    let known = Probe::new(periodic("test.known"), Behavior::Succeed(JobNext::Period));
    let runner = services
        .spawn_job_runner(handlers(&[&known]), fast())
        .unwrap();
    until("the known job to run", || known.runs() == 1).await;
    let unknown = services
        .store()
        .job_status("test.unknown", "")
        .await
        .unwrap()
        .unwrap();
    assert!(!unknown.started, "no handler, no run");
    runner.abort();
}

#[tokio::test]
async fn a_replica_starts_no_runner() {
    let (_dir, services) = services().await;
    let (_holder, watching) = watch::channel(Some("orch-a".to_owned()));
    let replica = services.with_replica(ReplicaState::new(watching));
    let probe = Probe::new(periodic("test.replica"), Behavior::Succeed(JobNext::Period));
    assert!(replica
        .spawn_job_runner(handlers(&[&probe]), fast())
        .is_none());
    assert_eq!(replica.replica().unwrap().refused_starts(), 1);
    assert!(
        replica
            .store()
            .job_status("test.replica", "")
            .await
            .unwrap()
            .is_none(),
        "a replica seeds no job"
    );
    assert_eq!(probe.runs(), 0);
}

#[test]
fn spec_defaults() {
    let spec = JobSpec::periodic("test.defaults", HOUR);
    assert_eq!(spec.lease_ttl, Duration::from_secs(60));
    assert_eq!(spec.max_attempts, DEFAULT_MAX_ATTEMPTS);
    assert_eq!(spec.first_delay, Duration::ZERO);
    assert_eq!(spec.period, Some(HOUR));
    assert_eq!(
        JobLimits::default().caps,
        super::JobCaps {
            upkeep: 2,
            forge: 2,
            hook: 4,
            agent: 4,
        }
    );
    assert_eq!(spec.class, super::JobClass::Upkeep);
    assert!(!spec.keyed);
    assert_eq!(JobLimits::default().poll_max, Duration::from_secs(30));
    assert_eq!(JobLimits::default().poll_min, Duration::from_secs(1));
}

/// Due rows of kinds this runner has no handler for (a retired kind, a newer
/// release's kind) never move; more of them than the due list holds must not
/// hide this runner's own jobs.
#[tokio::test]
async fn due_rows_of_other_kinds_do_not_hide_this_runners_jobs() {
    let (_dir, services) = services().await;
    let limits = fast();
    let rows = limits.caps.upkeep * 4 + 1;
    for n in 0..rows {
        let key = format!("k{n}");
        services
            .store()
            .ensure_job(&JobSeed {
                kind: "test.gone",
                key: &key,
                period: Some(HOUR),
                first_delay: Duration::ZERO,
                payload: None,
            })
            .await
            .unwrap();
    }
    // timing-guard: the retired rows must be due before the known one (SQLite due times are in ms)
    tokio::time::sleep(Duration::from_millis(20)).await;
    let known = Probe::new(periodic("test.known"), Behavior::Succeed(JobNext::Period));
    let runner = services
        .spawn_job_runner(handlers(&[&known]), limits)
        .unwrap();
    until("the known job to run", || known.runs() == 1).await;
    runner.abort();
}

/// The settings drain waits for a running job: by the time
/// `shutdown_settings` returns, the run was cancelled and its lease
/// released, so the store can close after it.
#[tokio::test]
async fn the_settings_drain_waits_for_running_jobs_to_release_their_leases() {
    let (_dir, services) = services().await;
    let (behavior, started, dropped) = blocking();
    let probe = Probe::new(periodic("test.drained"), behavior);
    let runner = services
        .spawn_job_runner(handlers(&[&probe]), fast())
        .unwrap();
    tokio::time::timeout(wait(), started.notified())
        .await
        .expect("the handler starts");

    tokio::time::timeout(wait(), services.shutdown_settings())
        .await
        .expect("the drain finishes");
    assert!(
        dropped.load(Ordering::SeqCst),
        "the drain waited for the run to be cancelled"
    );
    assert!(
        services
            .store()
            .acquire_job_lease("test.drained", "", HOUR, 1)
            .await
            .unwrap()
            .is_some(),
        "the drain waited for the run's lease to be released"
    );
    tokio::time::timeout(wait(), runner)
        .await
        .expect("the runner stops")
        .unwrap();
}

/// A handler that asks to run again at once still waits `poll_min`: the
/// runner never spins on the store.
#[tokio::test]
async fn a_zero_next_delay_waits_at_least_poll_min() {
    let (_dir, services) = services().await;
    let limits = JobLimits {
        poll_min: Duration::from_millis(200),
        poll_max: Duration::from_secs(1),
        ..fast()
    };
    let probe = Probe::new(
        periodic("test.eager"),
        Behavior::Succeed(JobNext::After(Duration::ZERO)),
    );
    let runner = services
        .spawn_job_runner(handlers(&[&probe]), limits)
        .unwrap();
    until("the first run", || probe.runs() >= 1).await;
    // timing-guard: a window of a few poll_min periods, to count the runs in it
    tokio::time::sleep(Duration::from_millis(500)).await;
    let runs = probe.runs();
    assert!(runs <= 5, "{runs} runs in about 0.5 s at a 200 ms floor");
    runner.abort();
}

/// A one-shot job with `max_attempts` 0 still gets one run.
#[tokio::test]
async fn a_one_shot_job_always_gets_one_attempt() {
    let (_dir, services) = services().await;
    let probe = Probe::new(
        JobSpec::one_shot("test.zero-attempts", "").with_max_attempts(0),
        Behavior::Succeed(JobNext::Period),
    );
    let runner = services
        .spawn_job_runner(handlers(&[&probe]), fast())
        .unwrap();
    until("the run", || probe.runs() == 1).await;
    runner.abort();
}

/// A due job whose lease another runner still holds (a killed process's,
/// never renewed or released) runs once that lease lapses, not a
/// `poll_max` later: the runner sleeps until the held lease's expiry.
#[tokio::test]
async fn a_job_held_by_a_dead_runner_runs_soon_after_its_lease_lapses() {
    let (_dir, services) = services().await;
    let ttl = Duration::from_millis(500);
    // Before the acquire, which sets the lease's deadline.
    let acquired = tokio::time::Instant::now();
    let held = services
        .store()
        .acquire_job_lease("test.held", "", ttl, 2)
        .await
        .unwrap()
        .expect("no other holder");
    let probe = Probe::new(periodic("test.held"), Behavior::Succeed(JobNext::Period));
    // A `poll_max` far past the bound below: only the lease's expiry can
    // wake the runner in time.
    let limits = JobLimits {
        poll_max: HOUR,
        ..fast()
    };
    let runner = services
        .spawn_job_runner(handlers(&[&probe]), limits)
        .unwrap();
    let bound = ttl + intentd_test_support::test_timeout(Duration::from_secs(5));
    tokio::time::timeout(bound, async {
        while probe.runs() == 0 {
            // timing-guard: poll interval while waiting for the runner
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the job did not run within {bound:?} of the lease's acquire"));
    assert!(
        acquired.elapsed() >= ttl,
        "the job ran before the held lease lapsed"
    );
    assert_eq!(*probe.attempts.lock().unwrap(), vec![1]);
    drop(held);
    runner.abort();
}

/// A due job left untaken because its class's cap is full of another
/// kind's leases of the class (a killed runner held them) runs once that
/// lease lapses, not a `poll_max` later. (That the wait follows
/// any kind's lease is `with_no_live_job_lease_the_held_wait_is_poll_min`.)
#[tokio::test]
async fn a_job_blocked_by_the_cap_runs_soon_after_another_kinds_lease_lapses() {
    let (_dir, services) = services().await;
    let ttl = Duration::from_millis(500);
    // Before the acquire, which sets the lease's deadline.
    let acquired = tokio::time::Instant::now();
    let held = services
        .store()
        .acquire_job_lease("test.unhandled", "", ttl, 1)
        .await
        .unwrap()
        .expect("no other holder");
    let probe = Probe::new(periodic("test.capped"), Behavior::Succeed(JobNext::Period));
    // The held kind is in the runner's (upkeep) class, so its lease counts
    // against the class cap of 1.
    let other = Probe::new(
        periodic("test.unhandled"),
        Behavior::Succeed(JobNext::Period),
    );
    let limits = JobLimits {
        caps: super::JobCaps::all(1),
        poll_max: HOUR,
        ..fast()
    };
    let runner = services
        .spawn_job_runner(handlers(&[&probe, &other]), limits)
        .unwrap();
    let bound = ttl + intentd_test_support::test_timeout(Duration::from_secs(5));
    tokio::time::timeout(bound, async {
        while probe.runs() == 0 {
            // timing-guard: poll interval while waiting for the runner
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the job did not run within {bound:?} of the lease's acquire"));
    assert!(
        acquired.elapsed() >= ttl,
        "the job ran while the cap was full"
    );
    drop(held);
    runner.abort();
}

/// The boundary between a pass and its expiry read: the lease that kept
/// a due job from this pass lapsed before the read, so no job lease is
/// live and the job may be free now. The runner looks again after
/// `poll_min`, not `poll_max`; while a lease is live it sleeps until that
/// lease's expiry.
#[tokio::test]
async fn with_no_live_job_lease_the_held_wait_is_poll_min() {
    let (_dir, services) = services().await;
    let limits = JobLimits {
        poll_max: HOUR,
        ..fast()
    };
    let runner = super::runner::JobRunner::new(services.clone(), Vec::new(), limits);
    assert_eq!(
        runner.held_lease_wait(tokio::time::Instant::now()).await,
        limits.poll_min
    );

    let ttl = Duration::from_secs(60);
    let held = services
        .store()
        .acquire_job_lease("test.other", "", ttl, 2)
        .await
        .unwrap()
        .expect("no other holder");
    let wait = runner.held_lease_wait(tokio::time::Instant::now()).await;
    assert_within(
        wait,
        ttl.saturating_sub(SLACK),
        ttl,
        "until the live lease lapses",
    );
    services.store().release_lease(held).await.unwrap();
    assert_eq!(
        runner.held_lease_wait(tokio::time::Instant::now()).await,
        limits.poll_min
    );
}

/// A take that failed (a store error, or a job no longer due at its
/// start) leaves nothing held, so the held wait would be `poll_min`: a
/// write that keeps failing would be retried every second. After a failed
/// take the runner waits `poll_max`, as after any store error.
#[tokio::test]
async fn after_a_failed_take_the_untaken_wait_is_poll_max() {
    let (_dir, services) = services().await;
    let limits = JobLimits {
        poll_max: HOUR,
        ..fast()
    };
    let mut runner = super::runner::JobRunner::new(services.clone(), Vec::new(), limits);
    assert_eq!(
        runner.untaken_wait().await,
        limits.poll_min,
        "only held jobs: the held wait"
    );
    runner.fail_take_for_tests();
    assert_eq!(runner.untaken_wait().await, limits.poll_max);
}

/// A due job's blocking lease that lapsed during the pass (between the
/// refused acquire and the expiry read) is not masked by another job's
/// longer live lease: the held wait counts a lease that lapsed since the
/// pass began as lapsed just now, so the runner looks again after
/// `poll_min`, not at the other lease's expiry.
#[tokio::test]
async fn a_blocker_that_lapsed_during_the_pass_is_not_masked_by_a_longer_lease() {
    let (_dir, services) = services().await;
    let limits = JobLimits {
        poll_max: HOUR,
        ..fast()
    };
    let runner = super::runner::JobRunner::new(services.clone(), Vec::new(), limits);
    let store = services.store();
    let ttl = Duration::from_secs(60);
    let _long = store
        .acquire_job_lease("test.long", "", ttl, 4)
        .await
        .unwrap()
        .expect("free");
    let pass_started = tokio::time::Instant::now();
    let short = Duration::from_millis(100);
    let _blocker = store
        .acquire_job_lease("test.blocked", "", short, 4)
        .await
        .unwrap()
        .expect("free");
    // timing-guard: the blocker must lapse; nothing to observe before it
    tokio::time::sleep(short * 3).await;
    assert_eq!(
        runner.held_lease_wait(pass_started).await,
        limits.poll_min,
        "the blocker lapsed during the pass"
    );
    assert_within(
        runner.held_lease_wait(tokio::time::Instant::now()).await,
        ttl.saturating_sub(SLACK),
        ttl,
        "a lapse before the pass does not count",
    );
}

/// A handler that is not wanted when the runner starts gets no row and no
/// run; the runner runs its other handlers.
#[tokio::test]
async fn a_handler_that_is_not_wanted_seeds_nothing() {
    let (_dir, services) = services().await;
    let skipped = Probe::unwanted(JobSpec::one_shot("test.unwanted", ""));
    let other = Probe::new(
        JobSpec::one_shot("test.wanted", ""),
        Behavior::Succeed(JobNext::Period),
    );
    let runner = services
        .spawn_job_runner(handlers(&[&skipped, &other]), fast())
        .unwrap();
    until("the wanted job's run", || other.runs() == 1).await;
    // A few more passes: the unwanted kind is not seeded later either.
    // timing-guard: several poll_max passes of the fast runner
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        services
            .store()
            .job_status("test.unwanted", "")
            .await
            .unwrap()
            .is_none(),
        "an unwanted job is not seeded"
    );
    assert_eq!(skipped.runs(), 0);
    runner.abort();
}

/// A dead one-shot job whose spec revives it is scheduled again, with its
/// attempts reset, when a runner starts again; without the revive it stays
/// dead.
#[tokio::test]
async fn a_reviving_one_shot_job_runs_again_after_a_restart_while_dead() {
    let (_dir, services) = services().await;
    let reviving = Probe::new(
        JobSpec::one_shot("test.revived", "")
            .with_max_attempts(1)
            .with_revive_dead(),
        Behavior::Fail,
    );
    let staying = Probe::new(
        JobSpec::one_shot("test.stays-dead", "").with_max_attempts(1),
        Behavior::Fail,
    );
    let runner = services
        .spawn_job_runner(handlers(&[&reviving, &staying]), fast())
        .unwrap();
    for kind in ["test.revived", "test.stays-dead"] {
        until_status(services.store(), kind, "the job to die", |s| {
            s.state == JobState::Dead
        })
        .await;
    }
    runner.abort();
    let _ = runner.await;
    assert_eq!((reviving.runs(), staying.runs()), (1, 1));

    let runner = services
        .spawn_job_runner(handlers(&[&reviving, &staying]), fast())
        .unwrap();
    until("the revived run", || reviving.runs() == 2).await;
    let status = until_status(
        services.store(),
        "test.revived",
        "the revived job to die again",
        |s| s.state == JobState::Dead,
    )
    .await;
    assert_eq!(status.attempt, 1, "the revive reset its attempts");
    assert_eq!(
        reviving.attempts.lock().unwrap().as_slice(),
        [1, 1],
        "each start's run is its first attempt"
    );
    // timing-guard: several poll_max passes of the fast runner
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        staying.runs(),
        1,
        "a dead job without the revive stays dead"
    );
    assert_eq!(
        services
            .store()
            .job_status("test.stays-dead", "")
            .await
            .unwrap()
            .unwrap()
            .state,
        JobState::Dead
    );
    runner.abort();
}

/// `run_job_now` cut short at each await: its job lease is released by the
/// acquire's id unless the run itself was in flight.
mod run_now_drop {
    use super::{services, wait, HOUR};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use intent_core::Result;
    use intent_store::{JobCap, JobState};
    use tokio::sync::Notify;
    use tokio::task::JoinHandle;

    use crate::jobs::run_now_park::{self, Stage};
    use crate::jobs::{JobClass, JobNext, DEFAULT_LEASE_TTL};
    use crate::Services;

    const KIND: &str = "test.now";
    const KEY: &str = "k";

    async fn due_row(services: &Services) {
        services
            .store()
            .ensure_keyed_job(KIND, KEY, Duration::ZERO, Some(HOUR), None)
            .await
            .unwrap();
    }

    /// Whether another holder takes the job lease now; it keeps it.
    async fn another_holder_takes_it(services: &Services) -> bool {
        let kinds = [KIND];
        let cap = JobCap {
            kinds: &kinds,
            cap: 4,
        };
        services
            .store()
            .acquire_class_job_lease(KIND, KEY, HOUR, cap)
            .await
            .unwrap()
            .is_some()
    }

    /// Whether another holder takes the job lease well before a leaked one
    /// would lapse (half its TTL, whatever the test time multiplier).
    async fn another_holder_takes_it_soon(services: &Services) -> bool {
        tokio::time::timeout(DEFAULT_LEASE_TTL / 2, async {
            while !another_holder_takes_it(services).await {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok()
    }

    /// Lets a release the drop spawned run, if there was one.
    async fn settle() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    /// Calls `run_job_now` on its own task; the run signals `started`,
    /// sets `ran`, and then blocks when `block` (else it succeeds).
    fn call(
        services: &Services,
        started: Arc<Notify>,
        ran: Arc<AtomicBool>,
        block: bool,
    ) -> JoinHandle<Result<Option<()>>> {
        let services = services.clone();
        tokio::spawn(async move {
            services
                .run_job_now(
                    KIND,
                    KEY,
                    JobClass::Upkeep,
                    true,
                    |_| true,
                    move |_| async move {
                        ran.store(true, Ordering::SeqCst);
                        started.notify_one();
                        if block {
                            std::future::pending::<()>().await;
                        }
                        Ok((JobNext::Period, ()))
                    },
                )
                .await
        })
    }

    async fn drop_call(call: JoinHandle<Result<Option<()>>>) {
        call.abort();
        assert!(
            call.await.unwrap_err().is_cancelled(),
            "the call was dropped, not finished"
        );
    }

    /// F1: a call dropped once its acquire committed, before the keeper
    /// holds the lease, leaves no lease: another holder takes the job at
    /// once, not after the lease's TTL.
    #[tokio::test]
    async fn a_call_dropped_after_its_acquire_committed_leaves_no_lease() {
        let (_dir, services) = services().await;
        due_row(&services).await;
        let park = run_now_park::add_at(Stage::AfterAcquire, KIND, KEY);
        let ran = Arc::new(AtomicBool::new(false));
        let call = call(&services, Arc::new(Notify::new()), Arc::clone(&ran), false);
        park.wait_reached().await;

        drop_call(call).await;
        assert!(
            another_holder_takes_it_soon(&services).await,
            "the dropped call released the lease its acquire committed"
        );
        assert!(!ran.load(Ordering::SeqCst), "the run never started");
    }

    /// F2: a call dropped after it started the run, before `run` was
    /// called, leaves no lease; the row keeps the started attempt, as a run
    /// that never finished.
    #[tokio::test]
    async fn a_call_dropped_before_its_run_leaves_no_lease() {
        let (_dir, services) = services().await;
        due_row(&services).await;
        let park = run_now_park::add_at(Stage::BeforeRun, KIND, KEY);
        let ran = Arc::new(AtomicBool::new(false));
        let call = call(&services, Arc::new(Notify::new()), Arc::clone(&ran), false);
        park.wait_reached().await;

        drop_call(call).await;
        assert!(
            another_holder_takes_it_soon(&services).await,
            "the dropped call released the lease of a run it never ran"
        );
        assert!(!ran.load(Ordering::SeqCst), "the run never ran");
        let status = services
            .store()
            .job_status(KIND, KEY)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.state, JobState::Scheduled);
        assert_eq!(status.attempt, 1, "the start counted the attempt");
    }

    /// F3: a call dropped while its run is in flight does not release the
    /// lease early: it lapses by its TTL, as a run cut short anywhere, so
    /// no other holder starts the job while any of the run may still go on.
    #[tokio::test]
    async fn a_call_dropped_during_its_run_keeps_the_lease() {
        let (_dir, services) = services().await;
        due_row(&services).await;
        let started = Arc::new(Notify::new());
        let ran = Arc::new(AtomicBool::new(false));
        let call = call(&services, Arc::clone(&started), ran, true);
        tokio::time::timeout(wait(), started.notified())
            .await
            .expect("the run starts");
        assert!(
            !another_holder_takes_it(&services).await,
            "the running call holds the lease"
        );

        drop_call(call).await;
        settle().await;
        assert!(
            !another_holder_takes_it(&services).await,
            "a dropped run's lease is not released"
        );
    }

    /// F4: a call that finishes releases its lease and leaves nothing
    /// behind that frees the next holder's.
    #[tokio::test]
    async fn a_finished_call_frees_the_lease_once() {
        let (_dir, services) = services().await;
        due_row(&services).await;
        let ran = Arc::new(AtomicBool::new(false));
        let call = call(&services, Arc::new(Notify::new()), Arc::clone(&ran), false);
        assert_eq!(
            tokio::time::timeout(wait(), call)
                .await
                .expect("the call finishes")
                .unwrap()
                .unwrap(),
            Some(())
        );
        assert!(ran.load(Ordering::SeqCst));
        assert!(
            another_holder_takes_it(&services).await,
            "the finished call released the lease"
        );
        settle().await;
        assert!(
            !another_holder_takes_it(&services).await,
            "the next holder keeps the lease"
        );
    }
}

/// Cancel-at-every-waiting-point sweeps for [`JobRunner::pass`] / `take`
/// (intentd#4309) and [`Services::run_job_now`] (intentd#4315).
mod cancel_safety {
    use super::{fast, handlers, periodic, until, wait, Behavior, Probe, HOUR};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use intent_store::{JobSeed, JobState, Store};
    use intentd_test_support::{
        assert_boundaries_covered, cancel_after_pending, cancel_at_point_local, cancel_point,
        test_timeout, CancelOutcome, CancelPointHandle, CancelPointId, CancelPointOutcome,
        CancelledAt,
    };

    use crate::jobs::cancel_harness::{
        sweep_job_handler_cancellations, sync_successor, JobCancelCase, JobCancelConfig,
    };
    use crate::jobs::{
        JobClass, JobContext, JobFuture, JobHandler, JobNext, JobSpec, DEFAULT_LEASE_TTL,
    };
    use crate::Services;

    /// Once-migrated template `SQLite` file cloned per cancel-sweep iteration so
    /// sweeping waiting points does not re-run 100+ schema migrations per step.
    struct TemplateDb {
        _dir: tempfile::TempDir,
        template_path: PathBuf,
    }

    impl TemplateDb {
        async fn new() -> Self {
            let dir = crate::test_support::test_tempdir("intentd-jobs-cancel-tpl-");
            let template_path = dir.path().join("template.db");
            let store = Store::open(&template_path).await.expect("migrate template");
            store.close().await;
            Self {
                _dir: dir,
                template_path,
            }
        }

        async fn clone_services(&self) -> (tempfile::TempDir, Services) {
            let dir = crate::test_support::test_tempdir("intentd-jobs-cancel-");
            let db_path = dir.path().join("db.sqlite");
            std::fs::copy(&self.template_path, &db_path).expect("copy template db");
            let store = Store::open(&db_path).await.expect("open cloned store");
            (dir, Services::new_isolated(store))
        }
    }

    async fn services() -> (tempfile::TempDir, Services) {
        static TEMPLATE: tokio::sync::OnceCell<TemplateDb> = tokio::sync::OnceCell::const_new();
        let tpl = TEMPLATE.get_or_init(TemplateDb::new).await;
        tpl.clone_services().await
    }

    /// Waits briefly for a dropped `HeldRunLease`'s background release task to
    /// clear all live leases; bounded well below `DEFAULT_LEASE_TTL` so a
    /// leaked lease fails instead of lapsing.
    async fn wait_no_live_leases(services: &Services, context: &str) {
        let budget = test_timeout(Duration::from_secs(3)).min(DEFAULT_LEASE_TTL / 4);
        let ok = tokio::time::timeout(budget, async {
            loop {
                if services
                    .store()
                    .live_leases_for_tests()
                    .await
                    .unwrap()
                    .is_empty()
                {
                    return;
                }
                // timing-guard: let HeldRunLease::drop's spawned release task complete
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .is_ok();
        if !ok {
            let live = services.store().live_leases_for_tests().await.unwrap();
            panic!("{context}: leaked live leases after cancel: {live:?}");
        }
    }

    async fn verify_runner_pass_takeover(services: &Services, kind: &str, label: &str) {
        services
            .store()
            .quiesce_writes_for_tests()
            .await
            .expect("quiesce_writes_for_tests");
        let successor = Services::new_isolated(services.store().clone());
        if let Some(status) = successor.store().job_status(kind, "").await.unwrap() {
            assert_eq!(
                status.state,
                JobState::Scheduled,
                "job row remained scheduled after cancel at {label}"
            );
            if !status.due_in.is_zero() {
                successor.wake_job(kind, "").await.unwrap();
            }
        }
        let succ_probe = Probe::new(periodic(kind), Behavior::Succeed(JobNext::Period));
        let succ_runner = successor
            .spawn_job_runner(handlers(&[&succ_probe]), fast())
            .unwrap();
        until("successor runs job at once", || succ_probe.runs() >= 1).await;
        successor.shutdown_settings().await;
        tokio::time::timeout(wait(), succ_runner)
            .await
            .expect("successor runner stops")
            .unwrap();
        let after = successor.store().live_leases_for_tests().await.unwrap();
        assert!(
            after.is_empty(),
            "successor leaked leases after cancel at {label}: {after:?}"
        );
    }

    /// Cancelling `JobRunner::pass()` at every stable store boundary and every
    /// raw `Poll::Pending` waiting point (`seed`, `due_jobs_fair`,
    /// `acquire_class_job_lease_as`, `start_job`, `spawn_draining`,
    /// `next_job_due_in`) followed by `shut_down()` must leave zero live leases
    /// and let a successor runner run the job at once (intentd#4309).
    #[tokio::test]
    async fn runner_pass_cancel_at_every_waiting_point_leaves_no_lease() {
        const KIND: &str = "test.take-cancel";

        // Phase 1: stable instrumented store boundaries.
        let mut cancelled_boundaries = Vec::new();
        let mut covered_boundaries = None;
        for target in 1..=256 {
            let (_dir, services) = services().await;
            let probe = Probe::new(periodic(KIND), Behavior::Succeed(JobNext::Period));
            let mut runner =
                crate::jobs::runner::JobRunner::new(services.clone(), handlers(&[&probe]), fast());

            let outcome = cancel_at_point_local(runner.pass(), target).await;

            runner.shut_down().await;
            services.shutdown_settings().await;

            let live = services.store().live_leases_for_tests().await.unwrap();
            assert!(
                live.is_empty(),
                "runner pass cancelled at boundary #{target} leaked live leases: {live:?}"
            );

            match outcome {
                CancelPointOutcome::Cancelled { point } => {
                    let label = point.to_string();
                    cancelled_boundaries.push(point);
                    verify_runner_pass_takeover(&services, KIND, &label).await;
                }
                CancelPointOutcome::Finished {
                    observed_points, ..
                } => {
                    assert_boundaries_covered(
                        "runner.pass()",
                        &cancelled_boundaries,
                        &observed_points,
                    );
                    assert!(
                        observed_points
                            .iter()
                            .any(|p| p.label == "store.class_job_lease_acquire.after"),
                        "runner.pass() must exercise class job lease acquire boundary: {observed_points:?}"
                    );
                    covered_boundaries = Some(observed_points);
                    break;
                }
            }
        }
        let covered_boundaries = covered_boundaries
            .expect("runner_pass boundary sweep did not finish within 256 points");

        // Phase 2: raw Poll::Pending sweep.
        for target in 1..=256 {
            let (_dir, services) = services().await;
            let probe = Probe::new(periodic(KIND), Behavior::Succeed(JobNext::Period));
            let mut runner =
                crate::jobs::runner::JobRunner::new(services.clone(), handlers(&[&probe]), fast());

            let handle = CancelPointHandle::observe();
            let outcome = cancel_after_pending(handle.run(runner.pass()), target).await;

            runner.shut_down().await;
            services.shutdown_settings().await;

            let live = services.store().live_leases_for_tests().await.unwrap();
            assert!(
                live.is_empty(),
                "runner pass cancelled at pending #{target} leaked live leases: {live:?}"
            );

            match outcome {
                CancelOutcome::Cancelled { pending_polls } => {
                    verify_runner_pass_takeover(
                        &services,
                        KIND,
                        &format!("pending #{pending_polls}"),
                    )
                    .await;
                }
                CancelOutcome::Finished { .. } => {
                    assert_boundaries_covered(
                        "runner.pass() (raw-pending verification)",
                        &covered_boundaries,
                        &handle.seen(),
                    );
                    return;
                }
            }
        }
        panic!("runner_pass_cancel_at_every_waiting_point did not finish within 256 points");
    }

    /// Cancelling `JobRunner::pass()` on the one-shot past-`max_attempts` path
    /// (which takes a lease, starts the job, records `Dead`, and releases the
    /// lease inside `take`) must leave zero live leases at every boundary and
    /// waiting point.
    #[tokio::test]
    async fn runner_take_dead_job_cancel_at_every_waiting_point_leaves_no_lease() {
        const KIND: &str = "test.take-dead-cancel";

        async fn seed_dead_candidate() -> (tempfile::TempDir, Services, Arc<Probe>) {
            let (dir, services) = services().await;
            let store = services.store();
            store
                .ensure_job(&JobSeed {
                    kind: KIND,
                    key: "",
                    period: None,
                    first_delay: Duration::ZERO,
                    payload: None,
                })
                .await
                .unwrap();
            let lease = store
                .acquire_job_lease(KIND, "", HOUR, 1)
                .await
                .unwrap()
                .unwrap();
            store
                .start_job(&lease, Duration::ZERO)
                .await
                .unwrap()
                .unwrap();
            store.release_lease(lease).await.unwrap();

            let probe = Probe::new(
                JobSpec::one_shot(KIND, "").with_max_attempts(1),
                Behavior::Succeed(JobNext::Period),
            );
            (dir, services, probe)
        }

        // Phase 1: stable instrumented store boundaries.
        let mut cancelled_boundaries = Vec::new();
        let mut covered_boundaries = None;
        for target in 1..=256 {
            let (_dir, services, probe) = seed_dead_candidate().await;
            let store = services.store();
            let mut runner =
                crate::jobs::runner::JobRunner::new(services.clone(), handlers(&[&probe]), fast());

            let outcome = cancel_at_point_local(runner.pass(), target).await;

            runner.shut_down().await;
            services.shutdown_settings().await;
            store
                .quiesce_writes_for_tests()
                .await
                .expect("quiesce_writes_for_tests");

            let live = store.live_leases_for_tests().await.unwrap();
            assert!(
                live.is_empty(),
                "dead-job take cancelled at boundary #{target} leaked live leases: {live:?}"
            );
            assert_eq!(probe.runs(), 0, "past-max-attempts job never runs handler");

            match outcome {
                CancelPointOutcome::Cancelled { point } => {
                    let status = store.job_status(KIND, "").await.unwrap().unwrap();
                    assert!(
                        matches!(status.state, JobState::Scheduled | JobState::Dead),
                        "unexpected state {:?} after cancel at {point}",
                        status.state
                    );
                    cancelled_boundaries.push(point);
                }
                CancelPointOutcome::Finished {
                    observed_points, ..
                } => {
                    let status = store.job_status(KIND, "").await.unwrap().unwrap();
                    assert_eq!(status.state, JobState::Dead);
                    assert_boundaries_covered(
                        "runner.pass() dead-job",
                        &cancelled_boundaries,
                        &observed_points,
                    );
                    assert!(
                        observed_points
                            .iter()
                            .any(|p| p.label == "store.lease_release.before"),
                        "dead-job take must exercise lease_release boundary: {observed_points:?}"
                    );
                    covered_boundaries = Some(observed_points);
                    break;
                }
            }
        }
        let covered_boundaries = covered_boundaries
            .expect("runner_take_dead_job boundary sweep did not finish within 256 points");

        // Phase 2: raw Poll::Pending sweep.
        for target in 1..=256 {
            let (_dir, services, probe) = seed_dead_candidate().await;
            let store = services.store();
            let mut runner =
                crate::jobs::runner::JobRunner::new(services.clone(), handlers(&[&probe]), fast());

            let handle = CancelPointHandle::observe();
            let outcome = cancel_after_pending(handle.run(runner.pass()), target).await;

            runner.shut_down().await;
            services.shutdown_settings().await;
            store
                .quiesce_writes_for_tests()
                .await
                .expect("quiesce_writes_for_tests");

            let live = store.live_leases_for_tests().await.unwrap();
            assert!(
                live.is_empty(),
                "dead-job take cancelled at pending #{target} leaked live leases: {live:?}"
            );
            assert_eq!(probe.runs(), 0, "past-max-attempts job never runs handler");

            match outcome {
                CancelOutcome::Cancelled { pending_polls } => {
                    let status = store.job_status(KIND, "").await.unwrap().unwrap();
                    assert!(
                        matches!(status.state, JobState::Scheduled | JobState::Dead),
                        "unexpected state {:?} after cancel at pending #{pending_polls}",
                        status.state
                    );
                }
                CancelOutcome::Finished { .. } => {
                    let status = store.job_status(KIND, "").await.unwrap().unwrap();
                    assert_eq!(status.state, JobState::Dead);
                    assert_boundaries_covered(
                        "runner.pass() dead-job (raw-pending verification)",
                        &covered_boundaries,
                        &handle.seen(),
                    );
                    return;
                }
            }
        }
        panic!("runner_take_dead_job_cancel did not finish within 256 points");
    }

    async fn verify_run_job_now_takeover(services: &Services, kind: &str, key: &str, label: &str) {
        services
            .store()
            .quiesce_writes_for_tests()
            .await
            .expect("quiesce_writes_for_tests");
        wait_no_live_leases(services, &format!("run_job_now cancel at {label}")).await;
        let status = services
            .store()
            .job_status(kind, key)
            .await
            .unwrap()
            .expect("periodic keyed row remains");
        assert_eq!(status.state, JobState::Scheduled);

        // Another runner can take and run it at once.
        let successor = Services::new_isolated(services.store().clone());
        let ran = successor
            .run_job_now(
                kind,
                key,
                JobClass::Upkeep,
                true,
                |_| true,
                |_| std::future::ready(Ok((JobNext::Period, ()))),
            )
            .await
            .unwrap();
        assert_eq!(
            ran,
            Some(()),
            "successor could not run job at once after cancel at {label}"
        );
        let after = successor.store().live_leases_for_tests().await.unwrap();
        assert!(
            after.is_empty(),
            "successor leaked leases after cancel at {label}: {after:?}"
        );
    }

    /// Cancelling `Services::run_job_now` at every stable store boundary and
    /// waiting point outside its `run` closure (`job_status`,
    /// `acquire_class_job_lease_as`, re-check, `pull_job_due`, `start_job`,
    /// `finish`, `release`) must leave zero live leases and let another runner
    /// run the job at once (intentd#4315).
    #[tokio::test]
    async fn run_job_now_cancel_at_every_waiting_point_leaves_no_lease() {
        const KIND: &str = "test.run-now-cancel";
        const KEY: &str = "k1";

        // Phase 1: stable instrumented store boundaries.
        let mut cancelled_boundaries = Vec::new();
        let mut covered_boundaries = None;
        for target in 1..=256 {
            let (_dir, services) = services().await;
            // Seed due in the future so `ready` accepts it and `pull_job_due`
            // executes under the lease as well.
            services
                .store()
                .ensure_keyed_job(KIND, KEY, Duration::from_secs(60), Some(HOUR), None)
                .await
                .unwrap();

            let outcome = cancel_at_point_local(
                services.run_job_now(
                    KIND,
                    KEY,
                    JobClass::Upkeep,
                    true,
                    |_| true,
                    |_| std::future::ready(Ok((JobNext::Period, ()))),
                ),
                target,
            )
            .await;

            match outcome {
                CancelPointOutcome::Cancelled { point } => {
                    let label = point.to_string();
                    cancelled_boundaries.push(point);
                    verify_run_job_now_takeover(&services, KIND, KEY, &label).await;
                }
                CancelPointOutcome::Finished {
                    output,
                    observed_points,
                } => {
                    assert_eq!(output.unwrap(), Some(()));
                    let live = services.store().live_leases_for_tests().await.unwrap();
                    assert!(
                        live.is_empty(),
                        "finished run_job_now leaked leases: {live:?}"
                    );
                    assert_boundaries_covered(
                        "run_job_now",
                        &cancelled_boundaries,
                        &observed_points,
                    );
                    assert!(
                        observed_points
                            .iter()
                            .any(|p| p.label == "store.class_job_lease_acquire.after"),
                        "run_job_now must exercise class job lease acquire boundary: {observed_points:?}"
                    );
                    assert!(
                        observed_points
                            .iter()
                            .any(|p| p.label == "store.lease_release.before"),
                        "run_job_now must exercise lease release boundary: {observed_points:?}"
                    );
                    covered_boundaries = Some(observed_points);
                    break;
                }
            }
        }
        let covered_boundaries = covered_boundaries
            .expect("run_job_now boundary sweep did not finish within 256 points");

        // Phase 2: raw Poll::Pending sweep.
        for target in 1..=256 {
            let (_dir, services) = services().await;
            services
                .store()
                .ensure_keyed_job(KIND, KEY, Duration::from_secs(60), Some(HOUR), None)
                .await
                .unwrap();

            let handle = CancelPointHandle::observe();
            let outcome = cancel_after_pending(
                handle.run(services.run_job_now(
                    KIND,
                    KEY,
                    JobClass::Upkeep,
                    true,
                    |_| true,
                    |_| std::future::ready(Ok((JobNext::Period, ()))),
                )),
                target,
            )
            .await;

            match outcome {
                CancelOutcome::Cancelled { pending_polls } => {
                    verify_run_job_now_takeover(
                        &services,
                        KIND,
                        KEY,
                        &format!("pending #{pending_polls}"),
                    )
                    .await;
                }
                CancelOutcome::Finished { output, .. } => {
                    assert_eq!(output.unwrap(), Some(()));
                    let live = services.store().live_leases_for_tests().await.unwrap();
                    assert!(
                        live.is_empty(),
                        "finished run_job_now leaked leases: {live:?}"
                    );
                    assert_boundaries_covered(
                        "run_job_now (raw-pending verification)",
                        &covered_boundaries,
                        &handle.seen(),
                    );
                    return;
                }
            }
        }
        panic!("run_job_now_cancel_at_every_waiting_point did not finish within 256 points");
    }

    /// Cancelling `Services::run_job_now` across a multi-await `run` closure:
    /// every boundary and waiting point outside `run` releases the lease
    /// immediately, while a drop while `run` is in flight intentionally leaves
    /// the lease to lapse.
    #[tokio::test]
    async fn run_job_now_with_async_run_preserves_in_flight_lease_contract() {
        const KIND: &str = "test.run-now-async";
        const KEY: &str = "k1";

        // Phase 1: stable instrumented boundaries.
        let mut saw_outside_boundary = 0usize;
        let mut saw_in_flight_boundary = 0usize;
        let mut cancelled_boundaries = Vec::new();
        let mut covered_boundaries = None;
        for target in 1..=256 {
            let (_dir, services) = services().await;
            services
                .store()
                .ensure_keyed_job(KIND, KEY, Duration::ZERO, Some(HOUR), None)
                .await
                .unwrap();
            let in_flight = Arc::new(AtomicBool::new(false));
            let in_flight_run = Arc::clone(&in_flight);

            let outcome = cancel_at_point_local(
                services.run_job_now(
                    KIND,
                    KEY,
                    JobClass::Upkeep,
                    true,
                    |_| true,
                    move |_| async move {
                        in_flight_run.store(true, Ordering::SeqCst);
                        cancel_point("test.in_flight_run").await;
                        tokio::task::yield_now().await;
                        cancel_point("test.in_flight_run.after_yield").await;
                        in_flight_run.store(false, Ordering::SeqCst);
                        Ok((JobNext::Period, ()))
                    },
                ),
                target,
            )
            .await;

            match outcome {
                CancelPointOutcome::Cancelled { point } => {
                    if in_flight.load(Ordering::SeqCst) {
                        saw_in_flight_boundary += 1;
                        for _ in 0..10 {
                            tokio::task::yield_now().await;
                        }
                        let live = services.store().live_leases_for_tests().await.unwrap();
                        assert_eq!(
                            live,
                            vec![(format!("job.{KIND}"), KEY.to_owned())],
                            "in-flight run drop at {point} must keep its lease"
                        );
                    } else {
                        saw_outside_boundary += 1;
                        wait_no_live_leases(
                            &services,
                            &format!("run_job_now outside-run cancel at {point}"),
                        )
                        .await;
                    }
                    cancelled_boundaries.push(point);
                }
                CancelPointOutcome::Finished {
                    output,
                    observed_points,
                } => {
                    assert_eq!(output.unwrap(), Some(()));
                    let live = services.store().live_leases_for_tests().await.unwrap();
                    assert!(live.is_empty());
                    assert_boundaries_covered(
                        "run_job_now_with_async_run",
                        &cancelled_boundaries,
                        &observed_points,
                    );
                    assert!(
                        saw_outside_boundary >= 1,
                        "must test boundaries outside run"
                    );
                    assert_eq!(
                        saw_in_flight_boundary, 2,
                        "must test boundaries inside run before and after yield"
                    );
                    covered_boundaries = Some(observed_points);
                    break;
                }
            }
        }
        let covered_boundaries = covered_boundaries
            .expect("run_job_now_with_async_run boundary sweep did not finish within 256 points");

        // Phase 2: raw Poll::Pending sweep. Checks the lease contract at every
        // uninstrumented Poll::Pending encountered; deterministic outside-run
        // and in-flight coverage is guaranteed by Phase 1 and Phase 3 below so
        // variable SQLite poll counts across iterations cannot flake the test.
        let mut phase2_finished = false;
        for target in 1..=256 {
            let (_dir, services) = services().await;
            services
                .store()
                .ensure_keyed_job(KIND, KEY, Duration::ZERO, Some(HOUR), None)
                .await
                .unwrap();
            let in_flight = Arc::new(AtomicBool::new(false));
            let in_flight_run = Arc::clone(&in_flight);

            let handle = CancelPointHandle::observe();
            let outcome = cancel_after_pending(
                handle.run(services.run_job_now(
                    KIND,
                    KEY,
                    JobClass::Upkeep,
                    true,
                    |_| true,
                    move |_| async move {
                        in_flight_run.store(true, Ordering::SeqCst);
                        cancel_point("test.in_flight_run").await;
                        tokio::task::yield_now().await;
                        cancel_point("test.in_flight_run.after_yield").await;
                        in_flight_run.store(false, Ordering::SeqCst);
                        Ok((JobNext::Period, ()))
                    },
                )),
                target,
            )
            .await;

            match outcome {
                CancelOutcome::Cancelled { pending_polls } => {
                    if in_flight.load(Ordering::SeqCst) {
                        // Intentionally held so no other holder overlaps an in-flight run.
                        for _ in 0..10 {
                            tokio::task::yield_now().await;
                        }
                        let live = services.store().live_leases_for_tests().await.unwrap();
                        assert_eq!(
                            live,
                            vec![(format!("job.{KIND}"), KEY.to_owned())],
                            "in-flight run drop at #{pending_polls} must keep its lease"
                        );
                    } else {
                        wait_no_live_leases(
                            &services,
                            &format!("run_job_now outside-run cancel at #{pending_polls}"),
                        )
                        .await;
                    }
                }
                CancelOutcome::Finished { output, .. } => {
                    assert_eq!(output.unwrap(), Some(()));
                    let live = services.store().live_leases_for_tests().await.unwrap();
                    assert!(live.is_empty());
                    assert_boundaries_covered(
                        "run_job_now_with_async_run (raw-pending verification)",
                        &covered_boundaries,
                        &handle.seen(),
                    );
                    phase2_finished = true;
                    break;
                }
            }
        }
        assert!(
            phase2_finished,
            "run_job_now_with_async_run did not finish within 256 points"
        );

        // Phase 3: deterministically drop `run_job_now` while `run` is
        // suspended at an uninstrumented `.await`, independent of earlier
        // SQLite poll counts.
        let (_dir, services) = services().await;
        services
            .store()
            .ensure_keyed_job(KIND, KEY, Duration::ZERO, Some(HOUR), None)
            .await
            .unwrap();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let mut fut = Box::pin(services.run_job_now(
            KIND,
            KEY,
            JobClass::Upkeep,
            true,
            |_| true,
            move |_| async move {
                let _ = entered_tx.send(());
                std::future::pending::<intent_core::Result<(JobNext, ())>>().await
            },
        ));
        tokio::select! {
            biased;
            res = entered_rx => res.expect("run closure must be entered"),
            outcome = &mut fut => panic!("pending run closure must not finish: {outcome:?}"),
        }
        drop(fut);
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let live = services.store().live_leases_for_tests().await.unwrap();
        assert_eq!(
            live,
            vec![(format!("job.{KIND}"), KEY.to_owned())],
            "dropping run_job_now while run is suspended at an uninstrumented await must keep its lease"
        );
    }

    struct VariableEarlyWaitJob {
        early_pends: usize,
        stage: Arc<AtomicUsize>,
    }

    impl JobHandler for VariableEarlyWaitJob {
        fn spec(&self) -> JobSpec {
            JobSpec::periodic("test.variable-early-wait", HOUR)
        }

        fn run(&self, _ctx: JobContext) -> JobFuture {
            let early_pends = self.early_pends;
            let stage = Arc::clone(&self.stage);
            Box::pin(async move {
                for _ in 0..early_pends {
                    tokio::task::yield_now().await;
                }
                stage.store(1, Ordering::SeqCst);
                cancel_point("handler.commit_boundary").await;
                stage.store(2, Ordering::SeqCst);
                Ok(JobNext::Period)
            })
        }
    }

    /// Regression (PR #4335 review): even when an early async wait varies its
    /// `Poll::Pending` count between fresh iterations (3 pending polls on early
    /// runs, dropping to 1 on later runs), `sweep_job_handler_cancellations`
    /// must still deterministically cancel at a later instrumented boundary
    /// instead of finishing early on a faster run.
    #[tokio::test]
    async fn handler_sweep_covers_late_boundary_when_early_pending_count_varies() {
        let cancelled_at_commit = Arc::new(AtomicBool::new(false));
        let report = sweep_job_handler_cancellations(
            JobCancelConfig::default(),
            |step_index| async move {
                let (dir, services) = services().await;
                let early_pends = if step_index <= 2 { 3 } else { 1 };
                let stage = Arc::new(AtomicUsize::new(0));
                let handler = Arc::new(VariableEarlyWaitJob {
                    early_pends,
                    stage: Arc::clone(&stage),
                });
                JobCancelCase {
                    services,
                    make_successor: sync_successor(Services::new_isolated),
                    handler,
                    key: String::new(),
                    context: (dir, stage),
                }
            },
            |_services, ctx, cancelled_at, _status| {
                let flag = Arc::clone(&cancelled_at_commit);
                async move {
                    if matches!(
                        &cancelled_at,
                        CancelledAt::Boundary(point) if point.label == "handler.commit_boundary"
                    ) {
                        assert_eq!(
                            ctx.1.load(Ordering::SeqCst),
                            1,
                            "must drop right at handler.commit_boundary before stage 2"
                        );
                        flag.store(true, Ordering::SeqCst);
                    }
                }
            },
            |_services, _ctx, _point| async {},
        )
        .await;

        assert!(
            cancelled_at_commit.load(Ordering::SeqCst),
            "sweep_job_handler_cancellations must cancel at handler.commit_boundary despite \
             variable early Poll::Pending counts"
        );
        assert_eq!(
            report.covered_boundaries,
            vec![CancelPointId {
                ordinal: 1,
                label: "handler.commit_boundary",
            }]
        );
    }
}
