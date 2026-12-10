//! Keyed jobs, job classes and wakes in the runner, on `SQLite` (one
//! process). The Postgres runs are in `intentd-orchestrator/tests/job_runner.rs`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_store::{JobRun, KeyedKind, KeyedKindSql, Store};
use tokio::sync::Notify;

use super::reconcile::{ReconcileKeyedJobsJob, RECONCILE_KEYED_JOB};
use super::{JobCaps, JobClass, JobContext, JobFuture, JobHandler, JobLimits, JobNext, JobSpec};
use crate::Services;

const HOUR: Duration = Duration::from_secs(3600);

fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(20))
}

/// Polls fast, so a test waits on the runner, not its sleep.
fn fast() -> JobLimits {
    JobLimits {
        caps: JobCaps::default(),
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(50),
        stop_grace: Duration::from_secs(5),
    }
}

/// [`fast`] that never polls on its own within a test: only a run's end or
/// a wake starts a pass after the first.
fn deaf() -> JobLimits {
    JobLimits {
        poll_max: HOUR,
        ..fast()
    }
}

async fn services() -> (tempfile::TempDir, Services) {
    let dir = crate::test_support::test_tempdir("intentd-keyed-jobs-");
    let store = Store::open(&dir.path().join("db.sqlite")).await.unwrap();
    (dir, Services::new_isolated(store))
}

type Act = Arc<dyn Fn(&JobRun) -> JobFuture + Send + Sync>;

/// A handler that logs each run's (kind, key) and does `act`.
struct Logged {
    spec: JobSpec,
    log: Arc<Mutex<Vec<(String, String)>>>,
    act: Act,
}

impl JobHandler for Logged {
    fn spec(&self) -> JobSpec {
        self.spec.clone()
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let run = ctx.run().clone();
        self.log
            .lock()
            .unwrap()
            .push((run.kind.clone(), run.key.clone()));
        (self.act)(&run)
    }
}

fn logged(
    spec: JobSpec,
    log: &Arc<Mutex<Vec<(String, String)>>>,
    act: impl Fn(&JobRun) -> JobFuture + Send + Sync + 'static,
) -> Arc<dyn JobHandler> {
    Arc::new(Logged {
        spec,
        log: Arc::clone(log),
        act: Arc::new(act),
    })
}

fn succeed(next: JobNext) -> impl Fn(&JobRun) -> JobFuture + Send + Sync + 'static {
    move |_| Box::pin(async move { Ok(next) })
}

fn runs_of(log: &Mutex<Vec<(String, String)>>, kind: &str) -> usize {
    log.lock()
        .unwrap()
        .iter()
        .filter(|(k, _)| k == kind)
        .count()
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

/// 200 due rows of one forge kind do not hide the other kinds: a hook (its
/// own class) and a second forge kind (the same class, its own page) run in
/// the first pass, long before the backlog drains.
#[tokio::test]
async fn a_kind_backlog_does_not_hide_other_kinds() {
    let (_dir, services) = services().await;
    let store = services.store();
    for n in 0..200 {
        store
            .ensure_keyed_job(
                "test.backlog",
                &format!("k{n:03}"),
                Duration::ZERO,
                Some(HOUR),
                None,
            )
            .await
            .unwrap();
    }
    // timing-guard: the backlog must be due before the other rows (SQLite due times are in ms)
    tokio::time::sleep(Duration::from_millis(20)).await;
    store
        .ensure_keyed_job("test.forge-other", "f", Duration::ZERO, Some(HOUR), None)
        .await
        .unwrap();
    store
        .ensure_keyed_job("test.hook", "h", Duration::ZERO, Some(HOUR), None)
        .await
        .unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    // The backlog's runs hold their places until released, so a later pass
    // cannot be what runs the others.
    let release = Arc::new(Notify::new());
    let held = {
        let release = Arc::clone(&release);
        move |_: &JobRun| -> JobFuture {
            let release = Arc::clone(&release);
            Box::pin(async move {
                release.notified().await;
                Ok(JobNext::Period)
            })
        }
    };
    let handlers = vec![
        logged(JobSpec::keyed("test.backlog", JobClass::Forge), &log, held),
        logged(
            JobSpec::keyed("test.forge-other", JobClass::Forge),
            &log,
            succeed(JobNext::Period),
        ),
        logged(
            JobSpec::keyed("test.hook", JobClass::Hook),
            &log,
            succeed(JobNext::Period),
        ),
    ];
    let runner = services.spawn_job_runner(handlers, deaf()).unwrap();
    until("the hook and the other forge kind to run", || {
        runs_of(&log, "test.hook") == 1 && runs_of(&log, "test.forge-other") == 1
    })
    .await;
    assert!(
        runs_of(&log, "test.backlog") <= 2,
        "the backlog runs only in the forge class's two places"
    );
    release.notify_waiters();
    runner.abort();
}

/// A keyed kind has no seeded row: the runner runs only the rows its
/// resources wrote, and a run that finds its resource gone deletes the row.
#[tokio::test]
async fn a_keyed_kind_runs_its_rows_and_removes_a_gone_one() {
    let (_dir, services) = services().await;
    let log = Arc::new(Mutex::new(Vec::new()));
    let handler = logged(JobSpec::keyed("test.keyed", JobClass::Forge), &log, |run| {
        let gone = run.key == "gone";
        Box::pin(async move {
            Ok(if gone {
                JobNext::Remove
            } else {
                JobNext::After(HOUR)
            })
        })
    });
    let runner = services.spawn_job_runner(vec![handler], fast()).unwrap();
    // timing-guard: several passes, to see that a keyed kind seeds no row
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(services
        .store()
        .job_status("test.keyed", "")
        .await
        .unwrap()
        .is_none());
    assert_eq!(runs_of(&log, "test.keyed"), 0);
    for key in ["kept", "gone"] {
        services
            .store()
            .ensure_keyed_job("test.keyed", key, Duration::ZERO, Some(HOUR), None)
            .await
            .unwrap();
    }
    until("both rows to run", || runs_of(&log, "test.keyed") == 2).await;
    tokio::time::timeout(wait(), async {
        while services
            .store()
            .job_status("test.keyed", "gone")
            .await
            .unwrap()
            .is_some()
        {
            // timing-guard: poll interval while waiting for the finish
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the gone row is removed");
    let kept = services
        .store()
        .job_status("test.keyed", "kept")
        .await
        .unwrap()
        .expect("the kept row stays");
    assert!(kept.finished && kept.due_in > HOUR / 2);
    runner.abort();
}

/// A job the runner seeds cannot remove its row: the run is a failure and
/// the row stays.
#[tokio::test]
async fn a_seeded_job_cannot_remove_its_row() {
    let (_dir, services) = services().await;
    let log = Arc::new(Mutex::new(Vec::new()));
    let handler = logged(
        JobSpec::periodic("test.seeded", HOUR),
        &log,
        succeed(JobNext::Remove),
    );
    let runner = services.spawn_job_runner(vec![handler], fast()).unwrap();
    until("the run", || runs_of(&log, "test.seeded") == 1).await;
    tokio::time::timeout(wait(), async {
        loop {
            let status = services
                .store()
                .job_status("test.seeded", "")
                .await
                .unwrap()
                .expect("the row stays");
            if status.finished {
                assert!(status.last_error.is_some(), "recorded as a failure");
                break;
            }
            // timing-guard: poll interval while waiting for the finish
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the run finishes");
    runner.abort();
}

/// `Services::wake_job` makes a job due now and wakes this process's
/// runner, which otherwise would not look again within the test.
#[tokio::test]
async fn a_wake_runs_the_job_at_once() {
    let (_dir, services) = services().await;
    services
        .store()
        .ensure_keyed_job("test.keyed", "k", HOUR, Some(HOUR), None)
        .await
        .unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let handler = logged(
        JobSpec::keyed("test.keyed", JobClass::Hook),
        &log,
        succeed(JobNext::Period),
    );
    let runner = services.spawn_job_runner(vec![handler], deaf()).unwrap();
    // timing-guard: let the first pass find nothing due and go to sleep
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(runs_of(&log, "test.keyed"), 0);
    assert!(services.wake_job("test.keyed", "k").await.unwrap());
    until("the woken run", || runs_of(&log, "test.keyed") == 1).await;
    assert!(!services.wake_job("test.keyed", "none").await.unwrap());
    runner.abort();
}

/// A wake while the job runs is not lost: the job runs again right after.
#[tokio::test]
async fn a_wake_during_a_run_runs_the_job_again() {
    let (_dir, services) = services().await;
    services
        .store()
        .ensure_keyed_job("test.keyed", "k", Duration::ZERO, Some(HOUR), None)
        .await
        .unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let act = {
        let (started, release) = (Arc::clone(&started), Arc::clone(&release));
        move |_: &JobRun| -> JobFuture {
            let (started, release) = (Arc::clone(&started), Arc::clone(&release));
            Box::pin(async move {
                started.notify_one();
                release.notified().await;
                Ok(JobNext::Period)
            })
        }
    };
    let handler = logged(JobSpec::keyed("test.keyed", JobClass::Forge), &log, act);
    let runner = services.spawn_job_runner(vec![handler], deaf()).unwrap();
    tokio::time::timeout(wait(), started.notified())
        .await
        .expect("the first run starts");
    assert!(services.wake_job("test.keyed", "k").await.unwrap());
    release.notify_one();
    tokio::time::timeout(wait(), started.notified())
        .await
        .expect("the wake during the run runs the job again");
    release.notify_one();
    assert_eq!(runs_of(&log, "test.keyed"), 2);
    runner.abort();
}

/// A full class does not hold up another class's due job.
#[tokio::test]
async fn a_full_class_does_not_block_another_class() {
    let (_dir, services) = services().await;
    let log = Arc::new(Mutex::new(Vec::new()));
    let forever = |_: &JobRun| -> JobFuture {
        Box::pin(async { std::future::pending::<intent_core::Result<JobNext>>().await })
    };
    let handlers = vec![
        logged(
            JobSpec::periodic("test.forge-a", HOUR).with_class(JobClass::Forge),
            &log,
            forever,
        ),
        logged(
            JobSpec::periodic("test.forge-b", HOUR).with_class(JobClass::Forge),
            &log,
            forever,
        ),
        logged(
            JobSpec::periodic("test.upkeep", HOUR),
            &log,
            succeed(JobNext::Period),
        ),
    ];
    let limits = JobLimits {
        caps: JobCaps {
            upkeep: 1,
            forge: 1,
            hook: 1,
            agent: 1,
        },
        ..fast()
    };
    let runner = services.spawn_job_runner(handlers, limits).unwrap();
    until("the upkeep job", || runs_of(&log, "test.upkeep") == 1).await;
    // timing-guard: several polls, to see that the forge class stays at its cap
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        runs_of(&log, "test.forge-a") + runs_of(&log, "test.forge-b"),
        1,
        "the forge class runs one job at its cap of 1"
    );
    runner.abort();
}

/// Test resources for the reconcile: `test.resource` rows stand in for a
/// resource table (`SQLite` only; the Postgres statements are never run).
static TEST_KEYED: [KeyedKind; 1] = [KeyedKind {
    kind: "test.keyed",
    sqlite: KeyedKindSql {
        insert_missing: "INSERT INTO job (kind, job_key, period_ms, due_at, created_at) \
             SELECT 'test.keyed', r.job_key, 3600000, ?1, ?1 FROM job r \
             WHERE r.kind = 'test.resource' \
             ON CONFLICT (kind, job_key) DO NOTHING",
        delete_orphans: "DELETE FROM job WHERE kind = 'test.keyed' AND NOT EXISTS \
             (SELECT 1 FROM job r WHERE r.kind = 'test.resource' AND r.job_key = job.job_key)",
    },
    postgres: KeyedKindSql {
        insert_missing: "SELECT 1 WHERE tenant_id = $1 ON CONFLICT",
        delete_orphans: "SELECT 1 WHERE tenant_id = $1",
    },
}];

/// `jobs.reconcile-keyed` runs at once on a fresh store and creates the
/// rows of a keyed kind's resources, which the kind's handler then runs.
#[tokio::test]
async fn the_reconcile_job_creates_missing_keyed_rows_at_once() {
    let (_dir, services) = services().await;
    for key in ["a", "b"] {
        services
            .store()
            .ensure_job(&intent_store::JobSeed {
                kind: "test.resource",
                key,
                period: Some(HOUR),
                first_delay: HOUR,
                payload: None,
            })
            .await
            .unwrap();
    }
    let log = Arc::new(Mutex::new(Vec::new()));
    let handlers: Vec<Arc<dyn JobHandler>> = vec![
        Arc::new(ReconcileKeyedJobsJob::with_kinds(HOUR, &TEST_KEYED)),
        logged(
            JobSpec::keyed("test.keyed", JobClass::Forge),
            &log,
            succeed(JobNext::Period),
        ),
    ];
    let spec = handlers[0].spec();
    assert_eq!(spec.kind, RECONCILE_KEYED_JOB);
    assert_eq!(spec.class, JobClass::Upkeep);
    assert_eq!(spec.period, Some(HOUR));
    let runner = services.spawn_job_runner(handlers, fast()).unwrap();
    until("both reconciled rows to run", || {
        runs_of(&log, "test.keyed") == 2
    })
    .await;
    runner.abort();
}

/// A process that is not a runtime host (`with_runtime_host(false)` or node
/// mode) refuses to register `JobPlacement::RuntimeHost` kinds and leaves
/// their due rows untouched, while still running `JobPlacement::Any` kinds.
#[tokio::test]
async fn a_non_host_runner_takes_no_runtime_kind() {
    for mode in ["non-host", "node-mode"] {
        let (_dir, base) = services().await;
        let non_host = match mode {
            "non-host" => base.clone().with_runtime_host(false),
            "node-mode" => base.clone().with_node_mode(true),
            _ => unreachable!(),
        };
        assert!(!non_host.hosts_runtimes(), "{mode} must not host runtimes");

        non_host
            .store()
            .ensure_keyed_job("test.any", "a", Duration::ZERO, Some(HOUR), None)
            .await
            .unwrap();
        non_host
            .store()
            .ensure_keyed_job("test.rt-keyed", "r", Duration::ZERO, Some(HOUR), None)
            .await
            .unwrap();

        let log = Arc::new(Mutex::new(Vec::new()));
        let make_handlers = |log: &Arc<Mutex<Vec<(String, String)>>>| -> Vec<Arc<dyn JobHandler>> {
            vec![
                logged(
                    JobSpec::keyed("test.any", JobClass::Upkeep),
                    log,
                    succeed(JobNext::Period),
                ),
                logged(
                    JobSpec::keyed("test.rt-keyed", JobClass::Agent)
                        .with_placement(super::JobPlacement::RuntimeHost),
                    log,
                    succeed(JobNext::Period),
                ),
                logged(
                    JobSpec::periodic("test.rt-periodic", HOUR)
                        .with_placement(super::JobPlacement::RuntimeHost),
                    log,
                    succeed(JobNext::Period),
                ),
            ]
        };

        let runner = non_host
            .spawn_job_runner(make_handlers(&log), fast())
            .expect("non-host owner still spawns a runner for Any kinds");
        until("the Any kind to run", || runs_of(&log, "test.any") == 1).await;
        // Give the runner a couple of passes to prove RuntimeHost kinds stay untouched.
        tokio::time::sleep(Duration::from_millis(80)).await;
        runner.abort();

        assert_eq!(
            runs_of(&log, "test.rt-keyed"),
            0,
            "{mode}: non-host runner must never run a RuntimeHost keyed kind"
        );
        assert_eq!(
            runs_of(&log, "test.rt-periodic"),
            0,
            "{mode}: non-host runner must never run a RuntimeHost periodic kind"
        );
        let rt_status = non_host
            .store()
            .job_status("test.rt-keyed", "r")
            .await
            .unwrap()
            .expect("RuntimeHost row remains intact");
        assert!(
            !rt_status.started,
            "{mode}: RuntimeHost row was never started"
        );
        assert!(
            non_host
                .store()
                .job_status("test.rt-periodic", "")
                .await
                .unwrap()
                .is_none(),
            "{mode}: RuntimeHost periodic kind was not seeded"
        );

        // On a runtime host (base), the RuntimeHost kinds DO run.
        assert!(base.hosts_runtimes());
        let host_runner = base
            .spawn_job_runner(make_handlers(&log), fast())
            .expect("runtime host runs all kinds");
        until("both RuntimeHost kinds to run on the host", || {
            runs_of(&log, "test.rt-keyed") == 1 && runs_of(&log, "test.rt-periodic") == 1
        })
        .await;
        host_runner.abort();
    }
}

/// A job spec with a custom `retry_base` (e.g. 1 s for `JobClass::Agent`
/// kinds) retries on that pace instead of the 30 s default.
#[tokio::test]
async fn custom_retry_base_paces_failed_retries() {
    let (_dir, services) = services().await;
    services
        .store()
        .ensure_keyed_job("test.fast-retry", "k", Duration::ZERO, None, None)
        .await
        .unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let handler = logged(
        JobSpec::keyed("test.fast-retry", JobClass::Agent).with_retry_base(Duration::from_secs(1)),
        &log,
        |run| {
            let attempt = run.attempt;
            Box::pin(async move {
                if attempt == 1 {
                    Err(intent_core::Error::Internal("boom".into()))
                } else {
                    std::future::pending().await
                }
            })
        },
    );
    let runner = services.spawn_job_runner(vec![handler], fast()).unwrap();
    until("first failed attempt recorded", || {
        runs_of(&log, "test.fast-retry") >= 1
    })
    .await;
    // Wait until finish_job has recorded the failure.
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            loop {
                if let Some(status) = services
                    .store()
                    .job_status("test.fast-retry", "k")
                    .await
                    .unwrap()
                {
                    if status.finished || status.attempt >= 2 {
                        // Either attempt 1's failure is visible (`finished`, ~1 s) or
                        // attempt 2 already started after the ~1 s retry (`attempt >= 2`,
                        // `start_job` sets ~2 s retry delay) -> well under 10 s (not 27-33 s).
                        assert!(
                            status.due_in <= Duration::from_secs(10),
                            "expected ~1 s retry delay, got {:?}",
                            status.due_in
                        );
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("failure recorded");
    runner.abort();
}
