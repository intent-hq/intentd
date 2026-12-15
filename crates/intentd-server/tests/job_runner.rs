//! The job runner (`intent_services::jobs`) on Postgres: two runners on two
//! store handles of one tenant run a due job once, and a tenant that is not
//! open takes no job (its runner logs no error and resumes once the tenant
//! opens again). The replica case is in `replica_mode.rs`.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_app::tenant::JobRunnerSlot;
use intent_core::Result;
use intent_services::jobs::{JobContext, JobFuture, JobHandler, JobLimits, JobNext, JobSpec};
use intent_services::Services;
use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId};
use intent_store::{OrchestratorOnly, Store, TenantState};
use tracing_subscriber::layer::SubscriberExt as _;

const HOUR: Duration = Duration::from_secs(3600);

async fn pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let pool = postgres::connect(&url, 8).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    Some(pool)
}

fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(30))
}

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

fn fast() -> JobLimits {
    JobLimits {
        caps: intent_services::jobs::JobCaps::all(2),
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(50),
        stop_grace: Duration::from_secs(5),
    }
}

/// A store of `tenant` opened as if by another process named `process`.
async fn open_as_process(pool: &PgPool, tenant: &str, process: &str) -> Store {
    Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        process,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant store as a process")
}

/// Counts its runs; each run takes `hold` before it succeeds, so a second
/// runner gets a chance to race it.
struct Counter {
    kind: String,
    runs: Arc<AtomicU32>,
    hold: Duration,
}

impl JobHandler for Counter {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(&self.kind, HOUR)
    }

    fn run(&self, _ctx: JobContext) -> JobFuture {
        self.runs.fetch_add(1, Ordering::SeqCst);
        let hold = self.hold;
        Box::pin(async move {
            // timing-guard: a run that lasts, so the other runner overlaps it
            tokio::time::sleep(hold).await;
            Result::Ok(JobNext::Period)
        })
    }
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    tokio::time::timeout(wait(), async {
        while !done() {
            // timing-guard: poll interval while waiting for a runner
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

/// Two runners, each on its own store handle (two processes), share one due
/// job: it runs once, and its row records one run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_due_job_runs_once_across_two_runners() {
    let Some(pool) = pool().await else { return };
    let tenant = format!("job-runner-{}", run_id());
    let a = Services::new_isolated(open_as_process(&pool, &tenant, "process-a").await);
    let b = Services::new_isolated(open_as_process(&pool, &tenant, "process-b").await);
    let runs = Arc::new(AtomicU32::new(0));
    let handler = |runs: &Arc<AtomicU32>| -> Vec<Arc<dyn JobHandler>> {
        vec![Arc::new(Counter {
            kind: "test.shared".into(),
            runs: Arc::clone(runs),
            hold: Duration::from_millis(300),
        })]
    };
    let runner_a = a.spawn_job_runner(handler(&runs), fast()).unwrap();
    let runner_b = b.spawn_job_runner(handler(&runs), fast()).unwrap();

    tokio::time::timeout(wait(), async {
        loop {
            let status = a.store().job_status("test.shared", "").await.unwrap();
            if status.is_some_and(|s| s.finished) {
                break;
            }
            // timing-guard: poll interval while waiting for the run
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the job runs");
    // timing-guard: many polls of both runners, to see that neither runs it again
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        runs.load(Ordering::SeqCst),
        1,
        "one run across both runners"
    );
    let status = b
        .store()
        .job_status("test.shared", "")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.attempt, 0);
    assert!(
        status.due_in > HOUR.saturating_sub(Duration::from_secs(60)),
        "due after its period"
    );
    runner_a.abort();
    runner_b.abort();
}

/// Every event of the job runner (or of the targets under `prefix`), as
/// `(level, rendered fields)`.
#[derive(Clone)]
struct Captured(Arc<Mutex<Vec<(tracing::Level, String)>>>, &'static str);

impl Default for Captured {
    fn default() -> Self {
        Self::under("intent_services::jobs")
    }
}

impl Captured {
    fn under(prefix: &'static str) -> Self {
        Self(Arc::default(), prefix)
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Captured {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write as _;
                let _ = write!(self.0, "{}={value:?} ", field.name());
            }
        }
        let meta = event.metadata();
        if !meta.target().starts_with(self.1) {
            return;
        }
        let mut fields = Fields(format!("{}: ", meta.target()));
        event.record(&mut fields);
        self.0.lock().unwrap().push((*meta.level(), fields.0));
    }
}

/// A tenant that is not open takes no job: the runner seeds nothing, runs
/// nothing and logs no error or warning; once the tenant opens again, it
/// seeds and runs the job.
// Current thread: the runner's tasks run on this thread, under the
// thread-local subscriber that captures their logs.
#[tokio::test]
async fn a_closing_tenant_takes_no_job_until_it_opens_again() {
    let captured = Captured::default();
    let _logs =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let Some(pool) = pool().await else { return };
    let tenant = format!("job-runner-closing-{}", run_id());
    let services = Services::new_isolated(open_as_process(&pool, &tenant, "process-a").await);
    let id = TenantId::new(&tenant).unwrap();
    Store::postgres_move_tenant_state(pool.clone(), id.clone(), TenantState::Closing)
        .await
        .unwrap();

    let runs = Arc::new(AtomicU32::new(0));
    let runner = services
        .spawn_job_runner(
            vec![Arc::new(Counter {
                kind: "test.closing".into(),
                runs: Arc::clone(&runs),
                hold: Duration::ZERO,
            })],
            fast(),
        )
        .unwrap();
    // timing-guard: many polls while closing, to see that the runner takes nothing
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(runs.load(Ordering::SeqCst), 0, "no job while closing");
    assert!(
        services
            .store()
            .job_status("test.closing", "")
            .await
            .unwrap()
            .is_none(),
        "no seed while closing"
    );
    assert!(
        !runner.is_finished(),
        "the runner waits for the tenant to open"
    );
    let loud: Vec<_> = captured
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|(level, _)| *level <= tracing::Level::WARN)
        .cloned()
        .collect();
    assert!(loud.is_empty(), "a closed tenant is not an error: {loud:?}");

    Store::postgres_move_tenant_state(pool.clone(), id, TenantState::Open)
        .await
        .unwrap();
    until("the job to run once the tenant opens", || {
        runs.load(Ordering::SeqCst) == 1
    })
    .await;
    runner.abort();
}

/// A pass stalled on the store does not hold up the drain: while another
/// session holds the tenant's writer lock, the runner's first seed waits on
/// it (up to the 15 s writer budget), and closing the settings tasks still
/// stops the runner at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_drain_stops_a_runner_whose_pass_waits_on_the_store() {
    let Some(pool) = pool().await else { return };
    let tenant = format!("job-runner-stalled-{}", run_id());
    let services = Services::new_isolated(open_as_process(&pool, &tenant, "process-a").await);
    let mut held = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM tenant_writer WHERE tenant_id = $1 FOR UPDATE")
        .bind(&tenant)
        .fetch_one(&mut *held)
        .await
        .expect("hold the tenant writer lock");

    let runs = Arc::new(AtomicU32::new(0));
    let runner = services
        .spawn_job_runner(
            vec![Arc::new(Counter {
                kind: "test.stalled".into(),
                runs: Arc::clone(&runs),
                hold: Duration::ZERO,
            })],
            fast(),
        )
        .unwrap();
    // timing-guard: let the first pass reach the locked seed; the test holds either way
    tokio::time::sleep(Duration::from_millis(300)).await;
    services.begin_settings_shutdown();
    // fixed-deadline: allow — stays under the 15 s writer wait budget the stalled seed waits on
    tokio::time::timeout(Duration::from_secs(5), runner)
        .await
        .expect("the drain stops the runner while its pass waits on the store")
        .unwrap();
    held.rollback().await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 0);
}

/// The live job leases of `tenant` (any holder).
async fn live_job_leases(pool: &PgPool, tenant: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM lease WHERE tenant_id = $1 AND scope LIKE 'job.%' \
         AND holder IS NOT NULL AND expires_at > clock_timestamp()",
    )
    .bind(tenant)
    .fetch_one(pool)
    .await
    .expect("count the live job leases")
}

/// Start a runner whose one job runs for an hour, and wait until the run
/// holds its job lease.
async fn runner_mid_run(pool: &PgPool, tenant: &str) -> (Services, JobRunnerSlot) {
    let services = Services::new_isolated(open_as_process(pool, tenant, "process-a").await);
    let runs = Arc::new(AtomicU32::new(0));
    let runner = services.spawn_job_runner(
        vec![Arc::new(Counter {
            kind: "test.long".into(),
            runs: Arc::clone(&runs),
            hold: HOUR,
        })],
        fast(),
    );
    let slot = JobRunnerSlot::new(runner, &fast());
    until("the run to start", || runs.load(Ordering::SeqCst) == 1).await;
    assert_eq!(
        live_job_leases(pool, tenant).await,
        1,
        "the run holds its lease"
    );
    (services, slot)
}

/// A graceful stop of the tenant's runner (`JobRunnerSlot::stop`, which a
/// drain runs before the loops' abort) lets the run in flight release its
/// job lease, so the next owner takes the job at once instead of after the
/// lease TTL. The fence's abort leaves it held until the TTL: the case the
/// graceful stop must not fall back to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graceful_stop_releases_the_job_lease_of_a_run_in_flight() {
    let Some(pool) = pool().await else { return };
    let tenant = format!("job-runner-graceful-{}", run_id());
    let (services, slot) = runner_mid_run(&pool, &tenant).await;
    slot.stop(&services).await;
    // The runner is gone (ended or aborted); the lease count below tells
    // which: an abort would leave the lease live.
    assert!(slot.abort_handle().is_none(), "the runner was stopped");
    assert_eq!(
        live_job_leases(&pool, &tenant).await,
        0,
        "the run released its job lease"
    );

    let aborted = format!("job-runner-aborted-{}", run_id());
    let (_services, slot) = runner_mid_run(&pool, &aborted).await;
    slot.abort().await;
    assert_eq!(
        live_job_leases(&pool, &aborted).await,
        1,
        "an aborted run keeps its lease until the TTL"
    );
}

/// Runs a job after its job lease went to a newer holder
/// (`JobContext::lease_loss`'s `take`), while this run's keeper has not
/// noticed yet (it renews at half the TTL).
struct AfterLosingTheLease {
    job: Arc<dyn JobHandler>,
    taken: Arc<AtomicU32>,
    ended: Arc<AtomicU32>,
}

impl JobHandler for AfterLosingTheLease {
    fn spec(&self) -> JobSpec {
        self.job.spec().with_first_delay(Duration::ZERO)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let taken = Arc::clone(&self.taken);
        let ended = Arc::clone(&self.ended);
        let loss = ctx.lease_loss();
        let job = self.job.run(ctx);
        Box::pin(async move {
            let lease = loss.take().await.expect("take the job lease");
            assert!(lease.token() >= 2, "a newer holder");
            taken.fetch_add(1, Ordering::SeqCst);
            let result = job.await;
            ended.fetch_add(1, Ordering::SeqCst);
            result
        })
    }
}

/// The token-usage scan's tally write keeps the job lease's write guard,
/// though it runs on a store writer task of its own: a scan whose job lease
/// a newer holder took writes no tally (`LeaseLost`), and its run records
/// no result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_token_usage_scan_that_lost_its_job_lease_writes_nothing() {
    let Some(pool) = pool().await else { return };
    let tenant = format!("job-runner-scan-guard-{}", run_id());
    let services = Services::new_isolated(open_as_process(&pool, &tenant, "process-a").await);
    let other = open_as_process(&pool, &tenant, "process-b").await;
    let ws = intent_core::WorkspaceId::new();
    services
        .store()
        .insert_workspace(&intent_services::test_support::fixtures::workspace(&ws))
        .await
        .expect("insert a workspace");
    let taken = Arc::new(AtomicU32::new(0));
    let ended = Arc::new(AtomicU32::new(0));
    let runner = services
        .spawn_job_runner(
            vec![Arc::new(AfterLosingTheLease {
                job: Arc::new(intent_services::token_usage_scan::TokenUsageScanJob::new(
                    HOUR,
                )),
                taken: Arc::clone(&taken),
                ended: Arc::clone(&ended),
            })],
            fast(),
        )
        .unwrap();
    until("the scan to lose its lease", || {
        taken.load(Ordering::SeqCst) == 1
    })
    .await;
    // The run awaited its tally writes, so they have landed or failed.
    until("the scan to end", || ended.load(Ordering::SeqCst) == 1).await;
    assert!(
        services
            .store()
            .get_workspace(&ws)
            .await
            .unwrap()
            .token_usage
            .is_none(),
        "a scan that lost its job lease writes no tally"
    );
    let status = other
        .job_status(intent_services::token_usage_scan::TOKEN_USAGE_SCAN_JOB, "")
        .await
        .unwrap()
        .unwrap();
    assert!(!status.finished, "the lost run records no result");
    runner.abort();
}

/// The auto-archive's flip runs inside the job lease's write guard (with
/// the archive fence's), though on a writer task of its own: a sweep whose
/// job lease a newer holder took archives nothing (`LeaseLost`), stops at
/// the first workspace, and its run records no result.
// Current thread: the archive task runs on this thread, under the
// thread-local subscriber that captures its logs.
#[tokio::test]
async fn an_auto_archive_that_lost_its_job_lease_archives_nothing() {
    let captured = Captured::under("intent_services::auto_archive");
    let _logs =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let Some(pool) = pool().await else { return };
    let tenant = format!("job-runner-archive-guard-{}", run_id());
    let dir = tempfile::tempdir().unwrap();
    let registry = Arc::new(
        intent_services::SettingsRegistry::load(dir.path().join("config.toml")).expect("registry"),
    );
    registry
        .apply(&[(
            "workspace.autoArchiveIdleAfterDays".to_string(),
            serde_json::json!(7),
        )])
        .expect("turn auto-archive on");
    let services = Services::new_isolated(open_as_process(&pool, &tenant, "process-a").await)
        .with_settings_registry(registry);
    let other = open_as_process(&pool, &tenant, "process-b").await;
    let mut idle = Vec::new();
    for _ in 0..2 {
        let id = intent_core::WorkspaceId::new();
        let mut ws = intent_services::test_support::fixtures::workspace(&id);
        ws.created_at = "2020-01-01T00:00:00Z".into();
        services
            .store()
            .insert_workspace(&ws)
            .await
            .expect("insert an idle workspace");
        idle.push(id);
    }
    let taken = Arc::new(AtomicU32::new(0));
    let ended = Arc::new(AtomicU32::new(0));
    let runner = services
        .spawn_job_runner(
            vec![Arc::new(AfterLosingTheLease {
                job: Arc::new(intent_services::auto_archive::AutoArchiveJob::new(
                    HOUR,
                    Duration::ZERO,
                )),
                taken: Arc::clone(&taken),
                ended: Arc::clone(&ended),
            })],
            fast(),
        )
        .unwrap();
    until("the sweep to lose its lease", || {
        taken.load(Ordering::SeqCst) == 1
    })
    .await;
    until("the sweep to end", || ended.load(Ordering::SeqCst) == 1).await;
    for id in &idle {
        assert!(
            !services.store().get_workspace(id).await.unwrap().archived,
            "a sweep that lost its job lease archives nothing"
        );
    }
    let status = other
        .job_status(intent_services::auto_archive::AUTO_ARCHIVE_JOB, "")
        .await
        .unwrap()
        .unwrap();
    assert!(!status.finished, "the lost run records no result");
    let lost: Vec<_> = captured
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, fields)| fields.contains("lease lost; stopping"))
        .cloned()
        .collect();
    assert_eq!(
        lost.len(),
        1,
        "the archive failed with LeaseLost and the sweep stopped there: {lost:?}"
    );
    runner.abort();
}

/// The automatic purge's flip runs inside the job lease's write guard,
/// though on a writer task of its own: a sweep whose job lease a newer
/// holder took retires nothing (`LeaseLost`), leaves every folder in
/// place, stops at the first workspace, and its run records no result.
// Current thread: the purge task runs on this thread, under the
// thread-local subscriber that captures its logs.
#[tokio::test]
async fn an_auto_retire_that_lost_its_job_lease_purges_nothing() {
    let captured = Captured::under("intent_services::auto_retire");
    let _logs =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let Some(pool) = pool().await else { return };
    let tenant = format!("job-runner-retire-guard-{}", run_id());
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("workspaces");
    let registry = Arc::new(
        intent_services::SettingsRegistry::load(dir.path().join("config.toml")).expect("registry"),
    );
    registry
        .apply(&[(
            "workspace.purgeArchivedAfterDays".to_string(),
            serde_json::json!(7),
        )])
        .expect("turn the automatic purge on");
    let services = Services::new_isolated(open_as_process(&pool, &tenant, "process-a").await)
        .with_workspaces_root(root.clone())
        .with_settings_registry(registry);
    let other = open_as_process(&pool, &tenant, "process-b").await;
    let mut due = Vec::new();
    for _ in 0..2 {
        let id = intent_core::WorkspaceId::new();
        let parent = root.join(id.as_str());
        std::fs::create_dir_all(&parent).unwrap();
        std::fs::write(parent.join("leftover.txt"), "kept").unwrap();
        let mut ws = intent_services::test_support::fixtures::workspace(&id);
        ws.repository_path = Some(root.join("repo").to_string_lossy().to_string());
        ws.worktree_path = Some(parent.join("repo").to_string_lossy().to_string());
        ws.checkout_mode = Some(intent_core::CheckoutMode::Worktree);
        ws.archived = true;
        ws.archived_at = Some("2020-01-01T00:00:00Z".into());
        services
            .store()
            .insert_workspace(&ws)
            .await
            .expect("insert an overdue archived workspace");
        due.push(id);
    }
    let taken = Arc::new(AtomicU32::new(0));
    let ended = Arc::new(AtomicU32::new(0));
    let runner = services
        .spawn_job_runner(
            vec![Arc::new(AfterLosingTheLease {
                job: Arc::new(intent_services::auto_retire::AutoRetireJob::new(
                    HOUR,
                    Duration::ZERO,
                )),
                taken: Arc::clone(&taken),
                ended: Arc::clone(&ended),
            })],
            fast(),
        )
        .unwrap();
    until("the sweep to lose its lease", || {
        taken.load(Ordering::SeqCst) == 1
    })
    .await;
    until("the sweep to end", || ended.load(Ordering::SeqCst) == 1).await;
    for id in &due {
        let ws = services.store().get_workspace(id).await.unwrap();
        assert!(
            ws.archived && !ws.is_retired(),
            "a sweep that lost its job lease retires nothing"
        );
        assert!(
            root.join(id.as_str()).join("leftover.txt").is_file(),
            "and removes no folder"
        );
    }
    let status = other
        .job_status(intent_services::auto_retire::AUTO_RETIRE_JOB, "")
        .await
        .unwrap()
        .unwrap();
    assert!(!status.finished, "the lost run records no result");
    let lost: Vec<_> = captured
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, fields)| fields.contains("lease lost; stopping"))
        .cloned()
        .collect();
    assert_eq!(
        lost.len(),
        1,
        "the purge failed with LeaseLost and the sweep stopped there: {lost:?}"
    );
    runner.abort();
}

/// Hands its run's lease-loss seam (`JobContext::lease_loss`) to the test,
/// then runs the job.
struct HandsOverItsLease {
    job: Arc<dyn JobHandler>,
    loss: Arc<Mutex<Option<Arc<intent_store::LeaseLoss>>>>,
}

impl JobHandler for HandsOverItsLease {
    fn spec(&self) -> JobSpec {
        self.job.spec().with_first_delay(Duration::ZERO)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        *self.loss.lock().unwrap() = Some(ctx.lease_loss());
        self.job.run(ctx)
    }
}

/// Opens the FIFO at `path` for reading and writing on drop and closes it
/// at once, before the temporary directory holding it goes: a reader blocked
/// on it then reads end of file, and a writer blocked opening it gets its
/// reader, so no blocking thread outlives a failed test. A read-write open
/// of a FIFO never blocks on Linux (fifo(7)) or macOS.
struct FifoRelease(std::path::PathBuf);

impl Drop for FifoRelease {
    fn drop(&mut self) {
        drop(
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&self.0),
        );
    }
}

/// A workspace created at `created_at` whose worktree is `worktree`, with a
/// tracked git root at the missing path `gone` (a root maintenance prunes).
async fn workspace_with_a_gone_root(
    store: &Store,
    created_at: &str,
    worktree: &std::path::Path,
    gone: &std::path::Path,
) -> intent_core::WorkspaceGitRoot {
    let id = intent_core::WorkspaceId::new();
    let mut ws = intent_services::test_support::fixtures::workspace(&id);
    ws.created_at = created_at.into();
    ws.worktree_path = Some(worktree.to_string_lossy().into_owned());
    store
        .insert_workspace(&ws)
        .await
        .expect("insert a workspace");
    let root = intent_core::WorkspaceGitRoot {
        id: intent_core::WorkspaceGitRootId::new(),
        workspace_id: id,
        path: gone.to_string_lossy().into_owned(),
        source: intent_core::WorkspaceGitRootSource::Agent,
        repo_owner: None,
        repo_name: None,
        registered_by_agent_ids: vec![],
        registered_commit_sha: Some("0".repeat(40)),
        pr_number: None,
        pr_url: None,
        pr_status: None,
        pull_requests: None,
        created_at: created_at.into(),
        updated_at: created_at.into(),
    };
    store
        .upsert_workspace_git_root(&root)
        .await
        .expect("track a root whose path is gone");
    root
}

/// The git-root maintenance runs each workspace on a writer task that
/// inherits the job lease's write guard: when the lease is lost while a
/// workspace's maintenance is under way, the run stops (no later workspace
/// is maintained, no result is recorded) and that workspace's later prune
/// is refused (`LeaseLost`), though its task outlives the dropped run.
// Current thread: the workspace task runs on this thread, under the
// thread-local subscriber that captures its logs.
#[cfg(unix)]
#[tokio::test]
async fn a_git_root_maintenance_that_lost_its_job_lease_mid_run_prunes_nothing() {
    use intent_services::git_root_maintenance::{GitRootMaintenanceJob, GIT_ROOT_MAINTENANCE_JOB};

    let captured = Captured::under("intent_services::git_root_maintenance");
    let _logs =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let Some(pool) = pool().await else { return };
    let tenant = format!("job-runner-git-root-guard-{}", run_id());
    let services = Services::new_isolated(open_as_process(&pool, &tenant, "process-a").await);
    let dir = tempfile::tempdir().unwrap();
    let (first_tree, second_tree) = (dir.path().join("first"), dir.path().join("second"));
    std::fs::create_dir_all(&first_tree).unwrap();
    std::fs::create_dir_all(&second_tree).unwrap();
    // The first workspace's maintenance starts by reading `.gitmodules`: as
    // a FIFO, it holds the task there until the test writes it.
    let gitmodules = first_tree.join(".gitmodules");
    let made = std::process::Command::new("mkfifo")
        .arg(&gitmodules)
        .status()
        .expect("run mkfifo");
    assert!(made.success(), "mkfifo {}", gitmodules.display());
    let _release = FifoRelease(gitmodules.clone());
    let first = workspace_with_a_gone_root(
        services.store(),
        "2020-01-01T00:00:00Z",
        &first_tree,
        &dir.path().join("gone-first"),
    )
    .await;
    let second = workspace_with_a_gone_root(
        services.store(),
        "2020-01-02T00:00:00Z",
        &second_tree,
        &dir.path().join("gone-second"),
    )
    .await;
    let loss = Arc::new(Mutex::new(None));
    let runner = services
        .spawn_job_runner(
            vec![Arc::new(HandsOverItsLease {
                job: Arc::new(GitRootMaintenanceJob::new(HOUR, Duration::ZERO)),
                loss: Arc::clone(&loss),
            })],
            fast(),
        )
        .unwrap();

    // Opening the FIFO for writing returns once the first workspace's task
    // opened it for reading.
    let writer = tokio::time::timeout(
        wait(),
        tokio::task::spawn_blocking({
            let path = gitmodules.clone();
            move || std::fs::OpenOptions::new().write(true).open(path)
        }),
    )
    .await
    .expect("the first workspace's maintenance reads .gitmodules")
    .unwrap()
    .expect("open the FIFO");
    let loss = loss.lock().unwrap().take().expect("the run's seam");
    let taken = loss.lose().await.expect("lose the job lease");
    drop(writer);

    let refused = || {
        captured
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, fields)| fields.contains("auto-prune failed"))
            .cloned()
            .collect::<Vec<_>>()
    };
    let roots = |ws: intent_core::WorkspaceId| {
        let store = services.store().clone();
        async move {
            store
                .list_workspace_git_roots(&ws)
                .await
                .expect("list the roots")
        }
    };
    tokio::time::timeout(wait(), async {
        while refused().is_empty() && !roots(first.workspace_id.clone()).await.is_empty() {
            // timing-guard: poll interval while the workspace task finishes
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first workspace's prune ends");
    assert_eq!(
        roots(first.workspace_id.clone()).await.len(),
        1,
        "the prune after the lease was lost is refused"
    );
    let refused = refused();
    assert!(
        refused.len() == 1 && refused[0].1.contains("no longer held"),
        "the prune failed with LeaseLost: {refused:?}"
    );
    assert_eq!(
        roots(second.workspace_id.clone()).await.len(),
        1,
        "the run stopped before the next workspace"
    );
    let status = services
        .store()
        .job_status(GIT_ROOT_MAINTENANCE_JOB, "")
        .await
        .unwrap()
        .unwrap();
    assert!(!status.finished, "the lost run records no result");
    assert!(status.last_token.unwrap() < taken.token(), "a newer holder");
    runner.abort();
}

/// Logs the kind of each run; a `test.backlog` run holds its place until
/// `release` fires.
struct Fair {
    spec: JobSpec,
    log: Arc<Mutex<Vec<String>>>,
    release: Arc<tokio::sync::Notify>,
}

impl JobHandler for Fair {
    fn spec(&self) -> JobSpec {
        self.spec.clone()
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let kind = ctx.run().kind.clone();
        self.log.lock().unwrap().push(kind.clone());
        let release = Arc::clone(&self.release);
        Box::pin(async move {
            if kind == "test.backlog" {
                release.notified().await;
            }
            Result::Ok(JobNext::Period)
        })
    }
}

/// On Postgres, with two runners on two handles: 200 due rows of one forge
/// kind hide neither a hook (its own class) nor a second forge kind (its own
/// page); the backlog runs only in the forge class's two places across both
/// processes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kind_backlog_does_not_hide_other_kinds() {
    use intent_services::jobs::JobClass;
    let Some(pool) = pool().await else { return };
    let tenant = format!("job-runner-{}", run_id());
    let a = Services::new_isolated(open_as_process(&pool, &tenant, "process-a").await);
    let b = Services::new_isolated(open_as_process(&pool, &tenant, "process-b").await);
    for n in 0..200 {
        a.store()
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
    for kind in ["test.forge-other", "test.hook"] {
        a.store()
            .ensure_keyed_job(kind, "x", Duration::ZERO, Some(HOUR), None)
            .await
            .unwrap();
    }
    let log = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(tokio::sync::Notify::new());
    let handlers = || -> Vec<Arc<dyn JobHandler>> {
        [
            ("test.backlog", JobClass::Forge),
            ("test.forge-other", JobClass::Forge),
            ("test.hook", JobClass::Hook),
        ]
        .into_iter()
        .map(|(kind, class)| -> Arc<dyn JobHandler> {
            Arc::new(Fair {
                spec: JobSpec::keyed(kind, class),
                log: Arc::clone(&log),
                release: Arc::clone(&release),
            })
        })
        .collect()
    };
    let limits = JobLimits {
        poll_max: HOUR,
        ..fast()
    };
    let runner_a = a.spawn_job_runner(handlers(), limits).unwrap();
    let runner_b = b.spawn_job_runner(handlers(), limits).unwrap();
    let count = |kind: &str| log.lock().unwrap().iter().filter(|k| *k == kind).count();
    until("the hook and the other forge kind to run", || {
        count("test.hook") == 1 && count("test.forge-other") == 1
    })
    .await;
    assert!(
        count("test.backlog") <= 2,
        "the backlog runs only in the forge class's two places across both processes"
    );
    release.notify_waiters();
    runner_a.abort();
    runner_b.abort();
}
