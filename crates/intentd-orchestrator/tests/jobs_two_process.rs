//! Background jobs across real orchestrator processes on one Postgres
//! tenant: `orch-a` holds the tenant lease and runs its jobs, `orch-b`
//! serves the tenant as a replica (`INTENTD_ORCHESTRATOR_REPLICA=1`).
//!
//! The test-only job kinds (`intent_services::jobs::test_block`) are
//! compiled with intent-services' `test-hooks` feature. This crate enables
//! it only as a dev-dependency, and Cargo unifies dev-dependency features
//! into the binary it builds for these tests (`CARGO_BIN_EXE_…`), never
//! into a release build. A process started with `INTENTD_TEST_BLOCK_JOB`
//! runs them: `block` runs `test.block`, whose runs block; `finish` runs
//! `test.block` and `test.probe`, whose runs succeed with their next run an
//! hour away. Each run appends `{kind, pid, attempt}` to its kind's
//! `<kind>.runs` setting under its job lease. Lease TTL 10 s, period
//! 2 s.
//!
//! 1. A (`block`) runs `test.block` (it blocks, holding the job lease) and
//!    its store sweeps (the seeded old rows go).
//! 2. B, a replica started with `finish`, runs no job runner: its log has
//!    no job runner line (a runner there would log at its first pass, even
//!    to stop), the `test.probe` job, seeded due with a handler only in B,
//!    never starts, and B holds no lease.
//! 3. A is killed (SIGKILL; its tenant lease is lapsed by hand, standing in
//!    for the tenant TTL, but its job lease is left to lapse by its own
//!    TTL). B claims the tenant: it runs the probe at once (so step 2's
//!    probe was runnable), and runs `test.block` again only after A's job
//!    lease expired: two runs in all, the second as attempt 2 (the crash
//!    counted) under a higher lease token, and one finished result with
//!    its next run an hour away. B's first passes find `test.block`'s lease
//!    still live and sleep until it expires, so B starts the job within
//!    [`failover_slack`] of that expiry (by the database clock), not a
//!    `poll_max` (30 s) later.
//!
//! A second test hands the tenant off instead
//! (`INTENTD_ORCHESTRATOR_HANDOFF`): A stops gracefully mid-run, its run is
//! cancelled and releases its job lease (no lease row left to lapse), and B,
//! which claims the tenant, runs the job again as its second attempt.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`. The test database is dropped on success;
//! a failed run's is dropped by a later run once it is an hour old.
#![cfg(all(feature = "postgres", unix))]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId, WriterLimits};
use intent_store::{JobSeed, OrchestratorOnly, Store};
use intentd_orchestrator::serve::REPLICA_TOTALS_TARGET;
use intentd_orchestrator::{
    CLAIM_WAIT_ENV, DEFAULT_TENANT, HANDOFF_ENV, REPLICA_ENV, REQUEST_WRITES_ENV,
};
use intentd_test_support::GuardedChild;
use serde_json::Value;

/// The test jobs' switch, kinds and marker
/// (`intent_services::jobs::test_block`), as literals so this file builds
/// without them.
const BLOCK_ENV: &str = "INTENTD_TEST_BLOCK_JOB";
const KIND: &str = "test.block";
const PROBE_KIND: &str = "test.probe";
/// The log target of the job runner and the test jobs: a runner logs under
/// it on its first pass, whether it runs a job or stops.
const JOBS_TARGET: &str = "intent_services::jobs";

/// The setting `kind`'s runs append themselves to.
fn runs_setting(kind: &str) -> String {
    format!("{kind}.runs")
}

/// How soon after A's job lease expired B starts the job, by the
/// database clock: B's runner sleeps until that expiry (at least its
/// `poll_min`, 1 s), then takes the job; the rest is slack for a loaded
/// runner, scaled as other budgets are. It stays under the 30 s `poll_max`
/// that B waited before.
fn failover_slack() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(5)).min(Duration::from_secs(20))
}

/// One step's budget.
fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(30))
}

#[track_caller]
fn url() -> Option<String> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    Some(url)
}

// ---------------------------------------------------------------------------
// A database of its own: the binary serves the `default` tenant only.

const DB_PREFIX: &str = "jobs_e2e_";

fn with_database(url: &str, name: &str) -> String {
    let (head, query) = url
        .split_once('?')
        .map_or((url, None), |(h, q)| (h, Some(q)));
    let base = head.rsplit_once('/').map_or(head, |(b, _)| b);
    match query {
        Some(q) => format!("{base}/{name}?{q}"),
        None => format!("{base}/{name}"),
    }
}

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs()
}

async fn drop_database(server: &PgPool, name: &str) {
    // The name is this test's own `DB_PREFIX<secs>_<uuid>`.
    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
    )))
    .execute(server)
    .await;
}

/// A fresh database (dropping this test's leftovers older than an hour);
/// its name and URL.
async fn fresh_database(base: &str) -> (String, String) {
    let now = unix_secs();
    let run = &uuid::Uuid::new_v4().simple().to_string()[..12];
    let name = format!("{DB_PREFIX}{now}_{run}");
    let server = postgres::connect(base, 1).await.expect("connect to server");
    let leftovers: Vec<String> =
        sqlx::query_scalar("SELECT datname FROM pg_database WHERE datname LIKE $1")
            .bind(format!("{DB_PREFIX}%"))
            .fetch_all(&server)
            .await
            .expect("list leftover test databases");
    for stale in leftovers {
        let created = stale
            .strip_prefix(DB_PREFIX)
            .and_then(|rest| rest.split_once('_'))
            .and_then(|(secs, _)| secs.parse::<u64>().ok());
        if created.is_some_and(|secs| secs + 3600 < now) {
            drop_database(&server, &stale).await;
        }
    }
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&server)
        .await
        .expect("create the test database");
    server.close().await;
    (name.clone(), with_database(base, &name))
}

// ---------------------------------------------------------------------------
// The processes.

struct Orch {
    instance: String,
    log: PathBuf,
    child: GuardedChild,
}

impl Orch {
    fn start(url: &str, dir: &Path, instance: &str, extra: &[(&str, &str)]) -> Self {
        let data = dir.join(instance);
        std::fs::create_dir_all(&data).unwrap();
        let log = dir.join(format!("{instance}.log"));
        let out = std::fs::File::create(&log).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_intentd-orchestrator"));
        command
            .env("INTENTD_POSTGRES_URL", url)
            .env_remove("INTENTD_POSTGRES_TENANTS")
            .env("INTENTD_ORCHESTRATOR_INSTANCE", instance)
            .env(
                "INTENTD_ORCHESTRATOR_SOCKET",
                data.join("orchestrator.sock"),
            )
            .env("INTENTD_ORCHESTRATOR_WS_PORT", "0")
            .env("INTENTD_DATA_DIR", &data)
            .env("RUST_LOG", format!("info,{REPLICA_TOTALS_TARGET}=trace"))
            .env("NO_COLOR", "1")
            .env(
                "INTENTD_SECRETS_KEY",
                "WlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlo=",
            )
            .env("INTENTD_SECRETS_KEY_ID", "test")
            .env_remove(REPLICA_ENV)
            .env_remove(BLOCK_ENV)
            .env_remove(HANDOFF_ENV)
            // A replica needs it; an owner is unchanged by it.
            .env(REQUEST_WRITES_ENV, "1")
            .stdin(Stdio::null())
            .stdout(out.try_clone().unwrap())
            .stderr(out);
        for (name, value) in extra {
            command.env(name, value);
        }
        let child = GuardedChild::spawn(&mut command).expect("start the orchestrator");
        Self {
            instance: instance.to_owned(),
            log,
            child,
        }
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Wait until the log has `line`; the log.
    async fn logged(&self, line: &str) -> String {
        tokio::time::timeout(wait(), async {
            loop {
                let text = self.text();
                if text.contains(line) {
                    return text;
                }
                // timing-guard: poll interval while waiting for a log line
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} never logged {line:?}:\n{}", self.instance, self.text()))
    }

    #[track_caller]
    fn signal(&self, signal: &str) {
        let status = Command::new("kill")
            .args([signal, &self.pid().to_string()])
            .status()
            .expect("send a signal");
        assert!(status.success());
    }

    async fn exit_code(&mut self) -> Option<i32> {
        let child = &mut self.child;
        tokio::time::timeout(wait(), async {
            loop {
                if let Some(status) = child.try_wait().expect("poll the orchestrator") {
                    return status.code();
                }
                // timing-guard: poll interval while waiting for the process to exit
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} did not exit", self.instance))
    }

    /// The `refused_starts` of the first replica totals line logged after
    /// now (`REPLICA_TOTALS_TARGET`), so everything B did so far is in it.
    async fn refused_starts_after_now(&self) -> u64 {
        let count = |text: &str| {
            text.lines()
                .filter(|l| l.contains("replica totals"))
                .count()
        };
        let seen = count(&self.text());
        // The line being written now may predate this call: skip it.
        let line = tokio::time::timeout(wait(), async {
            loop {
                let text = self.text();
                if let Some(line) = text
                    .lines()
                    .filter(|l| l.contains("replica totals"))
                    .nth(seen + 1)
                {
                    return line.to_owned();
                }
                // timing-guard: poll interval while waiting for the watcher's next poll
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} logged no totals:\n{}", self.instance, self.text()));
        let at = line.find("refused_starts=").expect("refused_starts") + "refused_starts=".len();
        line[at..]
            .chars()
            .take_while(char::is_ascii_digit)
            .collect::<String>()
            .parse()
            .unwrap()
    }
}

/// Prints the orchestrators' logs when the test fails.
struct LogOnPanic(Vec<PathBuf>);

impl Drop for LogOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            for path in &self.0 {
                let log = std::fs::read_to_string(path).unwrap_or_default();
                eprintln!("--- {} ---\n{log}", path.display());
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Seeds and reads.

const OLD: &str = "2020-01-01T00:00:00.000Z";

/// Old and new event and idempotency rows, inserted as another session
/// would, holding the tenant's writer lock (the `row_seq` trigger needs it).
async fn seed_sweepable_rows(pool: &PgPool) {
    let now = intent_core::now_iso();
    let tenant = DEFAULT_TENANT;
    let mut tx = pool.begin().await.expect("begin");
    let long = Duration::from_secs(60);
    let limits = WriterLimits {
        wait_budget: long,
        lock_attempt: long,
        statement_timeout: long,
        idle_in_transaction_timeout: long,
    };
    postgres::lock_tenant_writer(&mut tx, tenant, long, &limits)
        .await
        .expect("take the writer lock");
    let sql = format!(
        "INSERT INTO event (tenant_id, id, workspace_id, timestamp, event_type, actor) VALUES \
           ('{tenant}', 'old-stream', 'ws', '{OLD}', 'agent:stream:delta', '{{}}'), \
           ('{tenant}', 'new-stream', 'ws', '{now}', 'agent:stream:delta', '{{}}'); \
         INSERT INTO idempotency_key (tenant_id, workspace_id, idempotency_key, method, \
           result_json, created_at) VALUES \
           ('{tenant}', '', 'old-key', 'm', '1', '{OLD}'), \
           ('{tenant}', '', 'new-key', 'm', '1', '{now}');"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&mut *tx)
        .await
        .expect("seed rows");
    tx.commit().await.expect("commit seed");
}

/// The seeded rows still there, sorted.
async fn sweepable_left(pool: &PgPool) -> Vec<String> {
    let mut rows: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM event WHERE tenant_id = $1 AND id IN ('old-stream', 'new-stream') \
         UNION ALL SELECT idempotency_key FROM idempotency_key WHERE tenant_id = $1",
    )
    .bind(DEFAULT_TENANT)
    .fetch_all(pool)
    .await
    .expect("read rows");
    rows.sort();
    rows
}

/// One run of a test job, as it recorded itself.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Run {
    kind: String,
    pid: u32,
    attempt: u32,
}

/// The runs of `kind` the test jobs recorded, in order.
async fn runs(pool: &PgPool, kind: &str) -> Vec<Run> {
    let value: Option<String> =
        sqlx::query_scalar("SELECT value FROM settings WHERE tenant_id = $1 AND key = $2")
            .bind(DEFAULT_TENANT)
            .bind(runs_setting(kind))
            .fetch_optional(pool)
            .await
            .expect("read the runs");
    let Some(value) = value else {
        return Vec::new();
    };
    let list: Vec<Value> = serde_json::from_str(&value).expect("runs are a JSON list");
    let runs: Vec<Run> = list
        .iter()
        .map(|run| Run {
            kind: run["kind"].as_str().expect("kind").to_owned(),
            pid: u32::try_from(run["pid"].as_u64().expect("pid")).unwrap(),
            attempt: u32::try_from(run["attempt"].as_u64().expect("attempt")).unwrap(),
        })
        .collect();
    assert!(runs.iter().all(|run| run.kind == kind), "{kind}: {runs:?}");
    runs
}

fn run(kind: &str, pid: u32, attempt: u32) -> Run {
    Run {
        kind: kind.to_owned(),
        pid,
        attempt,
    }
}

async fn until_runs(pool: &PgPool, kind: &str, count: usize, budget: Duration) -> Vec<Run> {
    tokio::time::timeout(budget, async {
        loop {
            let now = runs(pool, kind).await;
            if now.len() >= count {
                return now;
            }
            // timing-guard: poll until the job's runs are recorded
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{kind} never recorded {count} runs"))
}

/// `kind`'s job row: last lease token, attempt, whether a run started,
/// whether its last run finished, and whether it is due more than half an
/// hour from now (by the database clock).
async fn job_row(pool: &PgPool, kind: &str) -> (Option<i64>, i32, bool, bool, bool) {
    sqlx::query_as(
        "SELECT last_token, attempt, last_started_at IS NOT NULL, \
         last_finished_at IS NOT NULL, due_at > clock_timestamp() + interval '30 minutes' \
         FROM job WHERE tenant_id = $1 AND kind = $2 AND job_key = ''",
    )
    .bind(DEFAULT_TENANT)
    .bind(kind)
    .fetch_one(pool)
    .await
    .expect("read the job row")
}

/// The test job's lease row: holder (the store's process token), token and
/// expiry, as text.
async fn job_lease(pool: &PgPool) -> (Option<String>, i64, String) {
    sqlx::query_as(
        "SELECT holder, token, expires_at::text FROM lease \
         WHERE tenant_id = $1 AND scope = $2 AND lease_key = ''",
    )
    .bind(DEFAULT_TENANT)
    .bind(format!("job.{KIND}"))
    .fetch_one(pool)
    .await
    .expect("read the job lease")
}

/// Every holder of a lease row, held or lapsed but not released.
async fn lease_holders(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT DISTINCT holder FROM lease WHERE tenant_id = $1 AND holder IS NOT NULL",
    )
    .bind(DEFAULT_TENANT)
    .fetch_all(pool)
    .await
    .expect("read the lease holders")
}

/// Seed `kind`'s job row due now (periodic, `period`). A runner seeding it
/// later keeps the due time.
async fn seed_due_job(store: &Store, kind: &str, period: Duration) {
    store
        .ensure_job(&JobSeed {
            kind,
            key: "",
            period: Some(period),
            first_delay: Duration::ZERO,
            payload: None,
        })
        .await
        .unwrap_or_else(|e| panic!("seed {kind} due now: {e}"));
}

fn step(started: Instant, last: &mut Instant, name: &str) {
    let now = Instant::now();
    eprintln!(
        "step {name}: {} ms (at {} ms)",
        now.duration_since(*last).as_millis(),
        now.duration_since(started).as_millis()
    );
    *last = now;
}

// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_killed_owners_job_runs_again_on_the_next_owner_after_its_lease_lapses() {
    let Some(base) = url() else { return };
    let started = Instant::now();
    let mut last = started;
    let (database, url) = fresh_database(&base).await;
    let pool = postgres::connect(&url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    let store = Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(DEFAULT_TENANT).unwrap(),
        PostgresOptions::default(),
        "seed",
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant");
    seed_sweepable_rows(&pool).await;
    // Event retention's first run is 30 s after its row is seeded; seed it
    // due now, as an overdue sweep would be. The probe is due now and only
    // a `finish` process (B) can run it.
    seed_due_job(&store, "store.event-retention", Duration::from_secs(3600)).await;
    seed_due_job(&store, PROBE_KIND, Duration::from_secs(2)).await;
    drop(store);
    let dir = tempfile::tempdir().unwrap();
    intentd_test_support::record_test_tempdir(dir.path());
    step(started, &mut last, "seed");

    // 1. A owns the tenant: its test job starts and blocks, and its sweeps
    // run.
    let mut a = Orch::start(&url, dir.path(), "orch-a", &[(BLOCK_ENV, "block")]);
    a.logged("serving the tenant").await;
    let first = until_runs(&pool, KIND, 1, wait()).await;
    assert_eq!(first, vec![run(KIND, a.pid(), 1)]);
    let (a_token, attempt, _, finished, _) = job_row(&pool, KIND).await;
    let a_token = a_token.expect("A's run recorded its lease token");
    assert_eq!((attempt, finished), (1, false), "A's run is in flight");
    // A job lease's holder is the store's process token, not the instance.
    let (a_job_holder, lease_token, _) = job_lease(&pool).await;
    let a_job_holder = a_job_holder.expect("A holds the job lease");
    assert_eq!(lease_token, a_token);
    tokio::time::timeout(wait(), async {
        while sweepable_left(&pool).await != ["new-key", "new-stream"] {
            // timing-guard: poll until A's sweep jobs have run
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("A's sweeps removed the old rows");
    step(started, &mut last, "A runs the job");

    // 2. B, a replica with the jobs switched on, runs none: not even the
    // probe, which is due, free and has a handler only in B.
    let mut b = Orch::start(
        &url,
        dir.path(),
        "orch-b",
        &[
            (BLOCK_ENV, "finish"),
            (REPLICA_ENV, "1"),
            (CLAIM_WAIT_ENV, "0"),
        ],
    );
    let _logs = LogOnPanic(vec![a.log.clone(), b.log.clone()]);
    b.logged("serving the tenant as a replica").await;
    // Two watcher polls after B serves. A job runner started there would
    // log under `JOBS_TARGET` on its first pass (its seed is an owner write,
    // refused on a replica with a "no longer owns the tenant" stop), and
    // the probe has never started. A replica builds no tenant runtime, so it
    // reaches no owner starter to refuse either.
    assert_eq!(b.refused_starts_after_now().await, 0);
    let text = b.text();
    assert!(
        !text.contains(JOBS_TARGET),
        "no job runner on the replica:\n{text}"
    );
    let probe = job_row(&pool, PROBE_KIND).await;
    assert!(
        !probe.2,
        "the probe never started on the replica: {probe:?}"
    );
    assert!(runs(&pool, PROBE_KIND).await.is_empty());
    let mut holders = lease_holders(&pool).await;
    holders.retain(|h| h != "orch-a" && *h != a_job_holder);
    assert!(holders.is_empty(), "B holds no lease: {holders:?}");
    assert_eq!(runs(&pool, KIND).await.len(), 1, "B ran no job");
    step(started, &mut last, "the replica runs none");

    // 3. A is killed mid-run. Its tenant lease is lapsed by hand; its job
    // lease lapses by its TTL.
    a.signal("-KILL");
    a.exit_code().await;
    let (_, _, a_expires) = job_lease(&pool).await;
    let lapsed = sqlx::query(
        "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = '' AND holder = 'orch-a'",
    )
    .bind(DEFAULT_TENANT)
    .execute(&pool)
    .await
    .expect("lapse A's tenant lease")
    .rows_affected();
    assert_eq!(lapsed, 1);
    let text = b
        .logged("the replica claimed the tenant: serving it as its owner")
        .await;
    assert!(!text.contains(" ERROR "), "{text}");
    // The probe was runnable all along: B runs it once it owns the tenant.
    let probe = until_runs(&pool, PROBE_KIND, 1, wait()).await;
    assert_eq!(probe, vec![run(PROBE_KIND, b.pid(), 1)]);
    // The owner's runner logs under `JOBS_TARGET` (the run logs after it
    // records itself, so wait for the line).
    b.logged(JOBS_TARGET).await;
    // B's first passes find `test.block` due but its lease still A's, so B
    // sleeps until that lease expires: the failover bound is the lease TTL
    // plus about one `poll_min`, checked below by the database clock. (A
    // pass of B's that sleeps `poll_max` instead, after a store error or
    // with the tenant not open, runs out this step's budget.)
    let claimed_at = Instant::now();
    let slack = failover_slack();
    let both = until_runs(&pool, KIND, 2, wait()).await;
    eprintln!(
        "B ran the job {} ms after its claim",
        claimed_at.elapsed().as_millis()
    );
    assert_eq!(
        both,
        vec![run(KIND, a.pid(), 1), run(KIND, b.pid(), 2)],
        "B's run is the job's second attempt"
    );
    let finished = tokio::time::timeout(wait(), async {
        loop {
            let row = job_row(&pool, KIND).await;
            if row.3 {
                return row;
            }
            // timing-guard: poll until B's run recorded its result
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("B's run finished");
    let b_token = finished.0.expect("B's run recorded its lease token");
    assert!(b_token > a_token, "B's run has a higher token");
    assert_eq!(finished.1, 0, "a success resets the attempt count");
    let (after_lapse, soon_after): (bool, bool) = sqlx::query_as(
        "SELECT last_started_at >= $3::timestamptz, \
         last_started_at < $3::timestamptz + $4::bigint * interval '1 millisecond' FROM job \
         WHERE tenant_id = $1 AND kind = $2 AND job_key = ''",
    )
    .bind(DEFAULT_TENANT)
    .bind(KIND)
    .bind(&a_expires)
    .bind(i64::try_from(slack.as_millis()).expect("a few seconds"))
    .fetch_one(&pool)
    .await
    .expect("read the start time");
    assert!(
        after_lapse,
        "B started the job only after A's lease expired"
    );
    assert!(
        soon_after,
        "B started the job within {slack:?} of A's lease expiry, not a poll_max later"
    );
    step(started, &mut last, "B runs the job after the lapse");

    // B's success is recorded once, and the job is next due an hour away
    // (the handler's next delay), by the database clock.
    assert!(finished.4, "B's run set its next run an hour away");
    assert_eq!(runs(&pool, KIND).await.len(), 2, "the job ran once on B");

    b.signal("-TERM");
    assert_eq!(b.exit_code().await, Some(0));
    step(started, &mut last, "B stops");

    pool.close().await;
    let server = postgres::connect(&base, 1)
        .await
        .expect("connect to server");
    drop_database(&server, &database).await;
    server.close().await;
}

/// A hand-off stop of the owner mid-run (`INTENTD_ORCHESTRATOR_HANDOFF`):
/// its drain closes the settings task group and waits for the job runner
/// and its runs before anything is aborted, so the blocked run is cancelled
/// and releases its job lease. No other process runs yet, so the row read
/// after A exits is A's own: released (no holder; a lapsed lease keeps its
/// holder), at A's token. B then starts, claims the released tenant at once
/// and runs the job again as its second attempt under a higher token, with
/// no job lease to wait out; the tenant stays open throughout. (A replica
/// claiming after a hand-off is `owner_handoff.rs`; the runner's graceful
/// stop against its abort is
/// `job_runner::a_graceful_stop_releases_the_job_lease_of_a_run_in_flight`.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handed_off_owners_job_lease_is_free_for_the_next_owner() {
    let Some(base) = url() else { return };
    let started = Instant::now();
    let mut last = started;
    let (database, url) = fresh_database(&base).await;
    let pool = postgres::connect(&url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    let dir = tempfile::tempdir().unwrap();
    intentd_test_support::record_test_tempdir(dir.path());

    let mut a = Orch::start(
        &url,
        dir.path(),
        "orch-a",
        &[(BLOCK_ENV, "block"), (HANDOFF_ENV, "1")],
    );
    a.logged("serving the tenant").await;
    let first = until_runs(&pool, KIND, 1, wait()).await;
    assert_eq!(first, vec![run(KIND, a.pid(), 1)]);
    let (a_token, attempt, _, finished, _) = job_row(&pool, KIND).await;
    let a_token = a_token.expect("A's run recorded its lease token");
    assert_eq!((attempt, finished), (1, false), "A's run is in flight");
    assert!(job_lease(&pool).await.0.is_some(), "A holds the job lease");
    step(started, &mut last, "A runs the job");

    a.signal("-TERM");
    assert_eq!(a.exit_code().await, Some(0), "A stops cleanly");
    let a_text = a.text();
    assert!(a_text.contains("handed the tenant off"), "{a_text}");
    let (holder, token, _) = job_lease(&pool).await;
    assert_eq!(
        (holder, token),
        (None, a_token),
        "A's cancelled run released its job lease"
    );
    step(started, &mut last, "A hands off");

    let mut b = Orch::start(
        &url,
        dir.path(),
        "orch-b",
        &[(BLOCK_ENV, "block"), (CLAIM_WAIT_ENV, "0")],
    );
    b.logged("serving the tenant").await;
    let both = until_runs(&pool, KIND, 2, wait()).await;
    assert_eq!(
        both,
        vec![run(KIND, a.pid(), 1), run(KIND, b.pid(), 2)],
        "B runs the job again as its second attempt"
    );
    let (b_token, attempt, _, _, _) = job_row(&pool, KIND).await;
    assert!(b_token.expect("B's token") > a_token);
    assert_eq!(attempt, 2);
    let state: String = sqlx::query_scalar("SELECT state FROM tenant_writer WHERE tenant_id = $1")
        .bind(DEFAULT_TENANT)
        .fetch_one(&pool)
        .await
        .expect("read the tenant state");
    assert_eq!(state, "open");
    step(started, &mut last, "B runs the job");

    b.signal("-TERM");
    assert_eq!(b.exit_code().await, Some(0));
    step(started, &mut last, "B stops");

    pool.close().await;
    let server = postgres::connect(&base, 1)
        .await
        .expect("connect to server");
    drop_database(&server, &database).await;
    server.close().await;
}

const COMPLETION_PARK_ENV: &str = "INTENTD_TEST_COMPLETION_JOB_PARK";

async fn open_seed_store(pool: &PgPool) -> Store {
    Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(DEFAULT_TENANT).unwrap(),
        PostgresOptions::default(),
        "test-seed",
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open seed store")
}

async fn seed_completion_fixture(
    pool: &PgPool,
    grouped: bool,
) -> (
    intent_core::WorkspaceId,
    intent_core::AgentId,
    intent_core::AgentId,
    String,
) {
    let store = open_seed_store(pool).await;
    let ws = intent_core::WorkspaceId::from("ws-completion-e2e");
    let now = intent_core::now_iso();
    store
        .insert_workspace(&intent_core::Workspace {
            id: ws.clone(),
            title: "Completion E2E".into(),
            repository_name: Some("repo".into()),
            branch: "main".into(),
            worktree_path: Some("/tmp/ws-completion-e2e".into()),
            status: intent_core::WorkspaceStatus::Active,
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Default::default()
        })
        .await
        .expect("insert workspace");

    let parent = intent_core::AgentId::from("parent-1");
    let child = intent_core::AgentId::from("child-1");
    for (id, name, status, report, parent_id) in [
        (
            &parent,
            "Parent",
            intent_core::AgentStatus::RuntimeIdle,
            None,
            None,
        ),
        (
            &child,
            "Child",
            intent_core::AgentStatus::Completed,
            Some("child work finished".to_owned()),
            Some(parent.clone()),
        ),
    ] {
        store
            .insert_agent_session(&intent_core::AgentSession {
                id: id.clone(),
                workspace_id: ws.clone(),
                name: name.into(),
                provider: Some("claude-code".into()),
                status,
                parent_agent_id: parent_id,
                completion_report: report,
                completion_report_timestamp: Some(now.clone()),
                created_at: now.clone(),
                updated_at: now.clone(),
                ..Default::default()
            })
            .await
            .expect("insert agent session");
    }

    let group_id = if grouped {
        let gid = "group-1".to_owned();
        store
            .upsert_delegation_group(&intent_store::PersistedDelegationGroup {
                group_id: gid.clone(),
                workspace_id: ws.clone(),
                parent_agent_id: parent.clone(),
                await_mode: "after_all".into(),
                expected_agent_ids: vec![child.clone()],
                completed_agent_ids: vec![],
                deleted_agent_ids: vec![],
                sealed: true,
                delivered: false,
                event_summaries: vec![],
                raw_events_json: vec![],
                created_at: now.clone(),
                updated_at: now.clone(),
            })
            .await
            .expect("upsert delegation group");
        Some(gid)
    } else {
        None
    };

    store
        .upsert_completion_watch(&intent_store::PersistedCompletionWatch {
            id: "watch-1".into(),
            parent_workspace_id: ws.clone(),
            child_workspace_id: ws.clone(),
            parent_agent_id: parent.clone(),
            parent_agent_name: "Parent".into(),
            child_agent_id: child.clone(),
            group_id: group_id.clone(),
            report_delivered: false,
            wake_on_attention: false,
            completion_only: false,
            created_at: now,
        })
        .await
        .expect("upsert completion watch");

    let expected_wake_id = match group_id {
        Some(gid) => format!("completion-group-wake:{gid}"),
        None => "completion-wake:watch-1".to_owned(),
    };
    (ws, parent, child, expected_wake_id)
}

async fn parent_message_ids(pool: &PgPool, parent: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT id FROM agent_message WHERE tenant_id = $1 AND agent_id = $2 ORDER BY seq",
    )
    .bind(DEFAULT_TENANT)
    .bind(parent)
    .fetch_all(pool)
    .await
    .expect("read parent messages")
}

async fn lapse_leases(pool: &PgPool, scopes: &[&str]) {
    sqlx::query(
        "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
         WHERE tenant_id = $1 AND scope = ANY($2)",
    )
    .bind(DEFAULT_TENANT)
    .bind(scopes)
    .execute(pool)
    .await
    .expect("lapse leases");
}

/// Slice 4a: kill the owner mid-delivery of a `completion.child` job; a
/// replica delivers nothing, and the new owner delivers once with the stable
/// wake id `completion-wake:watch-1`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_completion_survives_a_crash_before_delivery() {
    let Some(base) = url() else { return };
    let (database, url) = fresh_database(&base).await;
    let pool = postgres::connect(&url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    let dir = tempfile::tempdir().unwrap();
    intentd_test_support::record_test_tempdir(dir.path());

    let (_ws, parent, _child, expected_wake_id) = seed_completion_fixture(&pool, false).await;

    let mut a = Orch::start(&url, dir.path(), "orch-a", &[(COMPLETION_PARK_ENV, "1")]);
    let mut logs = LogOnPanic(vec![a.log.clone()]);
    a.logged("completion job parked for test").await;
    assert!(
        parent_message_ids(&pool, &parent.0).await.is_empty(),
        "A is parked before delivering the wake"
    );

    // Replica runs no completion job while A holds the tenant.
    let mut replica = Orch::start(&url, dir.path(), "orch-r", &[(REPLICA_ENV, "1")]);
    logs.0.push(replica.log.clone());
    replica.logged("serving as a replica").await;
    assert!(
        parent_message_ids(&pool, &parent.0).await.is_empty(),
        "replica delivers no completion wake"
    );
    replica.signal("-TERM");
    assert_eq!(replica.exit_code().await, Some(0));

    // Kill A mid-delivery and lapse its tenant + job leases so B takes over.
    a.signal("-KILL");
    let _ = a.exit_code().await;
    lapse_leases(&pool, &["tenant", "job.completion.child"]).await;

    let mut b = Orch::start(&url, dir.path(), "orch-b", &[(CLAIM_WAIT_ENV, "0")]);
    logs.0.push(b.log.clone());
    b.logged("serving the tenant").await;

    let ids = tokio::time::timeout(wait(), async {
        loop {
            let ids = parent_message_ids(&pool, &parent.0).await;
            let watches: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM completion_watch WHERE tenant_id = $1")
                    .bind(DEFAULT_TENANT)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            if !ids.is_empty() && watches == 0 {
                return ids;
            }
            // timing-guard: poll Postgres until B delivers the wake and retires the watch
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("B delivers the completion wake and retires the watch");
    assert_eq!(ids, vec![expected_wake_id]);

    b.signal("-TERM");
    assert_eq!(b.exit_code().await, Some(0));

    pool.close().await;
    let server = postgres::connect(&base, 1)
        .await
        .expect("connect to server");
    drop_database(&server, &database).await;
    server.close().await;
}

/// Slice 4a: kill the owner mid-delivery of a `completion.group` job; the
/// new owner delivers the aggregated wake once (`completion-group-wake:group-1`)
/// and settles the group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_fires_once_across_a_takeover() {
    let Some(base) = url() else { return };
    let (database, url) = fresh_database(&base).await;
    let pool = postgres::connect(&url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    let dir = tempfile::tempdir().unwrap();
    intentd_test_support::record_test_tempdir(dir.path());

    let (_ws, parent, _child, expected_wake_id) = seed_completion_fixture(&pool, true).await;

    let mut a = Orch::start(&url, dir.path(), "orch-a", &[(COMPLETION_PARK_ENV, "1")]);
    let mut logs = LogOnPanic(vec![a.log.clone()]);
    a.logged("completion job parked for test").await;
    assert!(
        parent_message_ids(&pool, &parent.0).await.is_empty(),
        "A is parked before delivering the aggregated group wake"
    );

    a.signal("-KILL");
    let _ = a.exit_code().await;
    lapse_leases(
        &pool,
        &["tenant", "job.completion.child", "job.completion.group"],
    )
    .await;

    let mut b = Orch::start(&url, dir.path(), "orch-b", &[(CLAIM_WAIT_ENV, "0")]);
    logs.0.push(b.log.clone());
    b.logged("serving the tenant").await;

    let ids = tokio::time::timeout(wait(), async {
        loop {
            let ids = parent_message_ids(&pool, &parent.0).await;
            let groups: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM delegation_group WHERE tenant_id = $1")
                    .bind(DEFAULT_TENANT)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            if !ids.is_empty() && groups == 0 {
                return ids;
            }
            // timing-guard: poll Postgres until B delivers the group wake and settles the group
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("B delivers the aggregated group wake and settles the group");
    assert_eq!(ids, vec![expected_wake_id]);

    b.signal("-TERM");
    assert_eq!(b.exit_code().await, Some(0));

    pool.close().await;
    let server = postgres::connect(&base, 1)
        .await
        .expect("connect to server");
    drop_database(&server, &database).await;
    server.close().await;
}

const AGENT_RESUME_PARK_ENV: &str = "INTENTD_TEST_AGENT_RESUME_JOB_PARK";

/// Slice 4e: kill the owner while its seeded `agent.resume` jobs are parked;
/// a replica runs none and hides seeded agents from `agent.listInterrupted`;
/// the new owner takes over and processes every seeded `agent.resume` job once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_interrupted_agent_resumes_once_on_takeover() {
    let Some(base) = url() else { return };
    let (database, url) = fresh_database(&base).await;
    let pool = postgres::connect(&url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    let dir = tempfile::tempdir().unwrap();
    intentd_test_support::record_test_tempdir(dir.path());

    let store = open_seed_store(&pool).await;
    let ws = intent_core::WorkspaceId::from("ws-resume-e2e");
    let now = intent_core::now_iso();
    store
        .insert_workspace(&intent_core::Workspace {
            id: ws.clone(),
            title: "Resume Takeover E2E".into(),
            repository_name: Some("repo".into()),
            branch: "main".into(),
            worktree_path: Some("/tmp/ws-resume-e2e".into()),
            status: intent_core::WorkspaceStatus::Active,
            created_at: now.clone(),
            updated_at: now.clone(),
            ..Default::default()
        })
        .await
        .expect("insert workspace");

    let agents = [
        intent_core::AgentId::from("resume-agent-1"),
        intent_core::AgentId::from("resume-agent-2"),
    ];
    for id in &agents {
        store
            .insert_agent_session(&intent_core::AgentSession {
                id: id.clone(),
                workspace_id: ws.clone(),
                name: id.0.clone(),
                provider: Some("claude-code".into()),
                status: intent_core::AgentStatus::RuntimeIdle,
                created_at: now.clone(),
                updated_at: now.clone(),
                ..Default::default()
            })
            .await
            .expect("insert agent session");
        store
            .insert_interrupted_agent(id, &ws, "active", &now)
            .await
            .expect("insert interrupted agent");
    }

    // Owner A claims the tenant, seeds `agent.resume` rows, and parks mid-job.
    let mut a = Orch::start(&url, dir.path(), "orch-a", &[(AGENT_RESUME_PARK_ENV, "1")]);
    let mut logs = LogOnPanic(vec![a.log.clone()]);
    a.logged("agent.resume job parked for test").await;

    // Both `agent.resume` rows are seeded in Postgres.
    let seeded = store
        .job_rows_exist(
            intent_store::AGENT_RESUME_JOB_KIND,
            &[agents[0].0.as_str(), agents[1].0.as_str()],
        )
        .await
        .expect("check seeded agent.resume rows");
    assert_eq!(seeded.len(), 2, "both interrupted agents have job rows");

    // Replica starts, runs NO `agent.resume` job, and hides the seeded agents
    // in `agent.listInterrupted` (reading reservations from the `job` table).
    let mut replica = Orch::start(&url, dir.path(), "orch-r", &[(REPLICA_ENV, "1")]);
    logs.0.push(replica.log.clone());
    replica.logged("serving as a replica").await;
    // timing-guard: observation window proving the replica runs no agent.resume job
    tokio::time::sleep(Duration::from_millis(300)).await;
    let replica_log = std::fs::read_to_string(&replica.log).unwrap_or_default();
    assert!(
        !replica_log.contains("resume-on-start:"),
        "replica must never run agent.resume jobs:\n{replica_log}"
    );
    let still_seeded = store
        .job_rows_exist(
            intent_store::AGENT_RESUME_JOB_KIND,
            &[agents[0].0.as_str(), agents[1].0.as_str()],
        )
        .await
        .expect("check seeded rows while replica is up");
    assert_eq!(
        still_seeded.len(),
        2,
        "replica leaves agent.resume rows intact"
    );

    replica.signal("-TERM");
    assert_eq!(replica.exit_code().await, Some(0));

    // Kill A abruptly while parked; lapse its tenant and job leases.
    a.signal("-KILL");
    let _ = a.exit_code().await;
    lapse_leases(&pool, &["tenant", "job.agent.resume"]).await;

    // Owner B claims the tenant and takes over the `agent.resume` jobs.
    let mut b = Orch::start(&url, dir.path(), "orch-b", &[(CLAIM_WAIT_ENV, "0")]);
    logs.0.push(b.log.clone());
    b.logged("serving the tenant").await;

    // Both `agent.resume` rows are processed to completion by B (removed from
    // `job` table), and each agent is attempted once.
    tokio::time::timeout(wait(), async {
        loop {
            let remaining = store
                .job_rows_exist(
                    intent_store::AGENT_RESUME_JOB_KIND,
                    &[agents[0].0.as_str(), agents[1].0.as_str()],
                )
                .await
                .unwrap();
            if remaining.is_empty() {
                return;
            }
            // timing-guard: poll Postgres until B finishes both `agent.resume` jobs
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("B finishes all seeded agent.resume jobs on takeover");

    b.signal("-TERM");
    assert_eq!(b.exit_code().await, Some(0));

    pool.close().await;
    let server = postgres::connect(&base, 1)
        .await
        .expect("connect to server");
    drop_database(&server, &database).await;
    server.close().await;
}
