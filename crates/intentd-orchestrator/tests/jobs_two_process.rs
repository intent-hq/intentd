//! Background jobs across real orchestrator processes on one Postgres
//! tenant: `orch-a` holds the tenant lease and runs its jobs, `orch-b`
//! serves the tenant as a replica (`INTENTD_ORCHESTRATOR_REPLICA=1`).
//!
//! The test-only job kind `test.block` (`intent_services::jobs::test_block`,
//! compiled with intent-services' `test-hooks` feature, which this crate's
//! tests turn on) runs in a process started with `INTENTD_TEST_BLOCK_JOB`:
//! each run appends `{pid, attempt}` to the `test.block.runs` setting under
//! its job lease, then blocks (`block`) or succeeds with its next run an
//! hour away (`finish`). Its job lease TTL is 3 s and its period 2 s.
//!
//! 1. A runs `test.block` (it blocks, holding the job lease) and its store
//!    sweeps (the seeded old rows go).
//! 2. B, a replica started with the job switched on too, runs none: it
//!    holds no lease, counts no refused owner start, and the job has one
//!    run.
//! 3. A is killed (SIGKILL; its tenant lease is lapsed by hand, standing in
//!    for the tenant TTL, but its job lease is left to lapse by its own
//!    TTL). B claims the tenant and its runner runs the job again only
//!    after A's job lease expired: two runs in all, the second as attempt 2
//!    (the crash counted) under a higher lease token, and one finished
//!    result that is not repeated. B's first pass finds the job's lease
//!    still live and looks again after its runner's `poll_max` (30 s), so
//!    this step takes about that long.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(feature = "postgres", unix))]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use intent_services::jobs::JobLimits;
use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId, WriterLimits};
use intent_store::{JobSeed, OrchestratorOnly, Store};
use intentd_orchestrator::serve::REPLICA_TOTALS_TARGET;
use intentd_orchestrator::{CLAIM_WAIT_ENV, DEFAULT_TENANT, REPLICA_ENV, REQUEST_WRITES_ENV};
use intentd_test_support::GuardedChild;
use serde_json::Value;

/// The test job's switch, kind and marker
/// (`intent_services::jobs::test_block`), as literals so this file builds
/// without them.
const BLOCK_ENV: &str = "INTENTD_TEST_BLOCK_JOB";
const KIND: &str = "test.block";
const RUNS_SETTING: &str = "test.block.runs";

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

/// One run of the test job, as it recorded itself.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Run {
    pid: u32,
    attempt: u32,
}

/// The runs the test job recorded, in order.
async fn runs(pool: &PgPool) -> Vec<Run> {
    let value: Option<String> =
        sqlx::query_scalar("SELECT value FROM settings WHERE tenant_id = $1 AND key = $2")
            .bind(DEFAULT_TENANT)
            .bind(RUNS_SETTING)
            .fetch_optional(pool)
            .await
            .expect("read the runs");
    let Some(value) = value else {
        return Vec::new();
    };
    let list: Vec<Value> = serde_json::from_str(&value).expect("runs are a JSON list");
    list.iter()
        .map(|run| Run {
            pid: u32::try_from(run["pid"].as_u64().expect("pid")).unwrap(),
            attempt: u32::try_from(run["attempt"].as_u64().expect("attempt")).unwrap(),
        })
        .collect()
}

async fn until_runs(pool: &PgPool, count: usize, budget: Duration) -> Vec<Run> {
    tokio::time::timeout(budget, async {
        loop {
            let now = runs(pool).await;
            if now.len() >= count {
                return now;
            }
            // timing-guard: poll until the job's runs are recorded
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the test job never recorded {count} runs"))
}

/// The job row's last lease token, attempt and whether its last run
/// finished.
async fn job_row(pool: &PgPool) -> (Option<i64>, i32, bool) {
    sqlx::query_as(
        "SELECT last_token, attempt, last_finished_at IS NOT NULL FROM job \
         WHERE tenant_id = $1 AND kind = $2 AND job_key = ''",
    )
    .bind(DEFAULT_TENANT)
    .bind(KIND)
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

async fn leases_held_by(pool: &PgPool, holder: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM lease WHERE tenant_id = $1 AND holder = $2")
        .bind(DEFAULT_TENANT)
        .bind(holder)
        .fetch_one(pool)
        .await
        .expect("count the lease rows")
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
    // due now (a row keeps its due time), as an overdue sweep would be.
    store
        .ensure_job(&JobSeed {
            kind: "store.event-retention",
            key: "",
            period: Some(Duration::from_secs(3600)),
            first_delay: Duration::ZERO,
            payload: None,
        })
        .await
        .expect("seed the retention job due now");
    drop(store);
    let dir = tempfile::tempdir().unwrap();
    intentd_test_support::record_test_tempdir(dir.path());
    step(started, &mut last, "seed");

    // 1. A owns the tenant: its test job starts and blocks, and its sweeps
    // run.
    let mut a = Orch::start(&url, dir.path(), "orch-a", &[(BLOCK_ENV, "block")]);
    a.logged("serving the tenant").await;
    let first = until_runs(&pool, 1, wait()).await;
    assert_eq!(
        first,
        vec![Run {
            pid: a.pid(),
            attempt: 1
        }]
    );
    let (a_token, attempt, finished) = job_row(&pool).await;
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

    // 2. B, a replica with the job switched on, runs none.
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
    assert_eq!(b.refused_starts_after_now().await, 0);
    assert_eq!(leases_held_by(&pool, "orch-b").await, 0);
    let mut holders = lease_holders(&pool).await;
    holders.retain(|h| h != "orch-a" && *h != a_job_holder);
    assert!(holders.is_empty(), "B holds no lease: {holders:?}");
    assert_eq!(runs(&pool).await.len(), 1, "B ran no job");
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
    // B's first pass finds the job due but its lease still A's, so B looks
    // again after its runner's `poll_max`: the failover bound is the lease
    // TTL plus `poll_max`.
    let claimed_at = Instant::now();
    let both = until_runs(&pool, 2, wait() + JobLimits::default().poll_max).await;
    eprintln!(
        "B ran the job {} ms after its claim",
        claimed_at.elapsed().as_millis()
    );
    assert_eq!(
        both,
        vec![
            Run {
                pid: a.pid(),
                attempt: 1
            },
            Run {
                pid: b.pid(),
                attempt: 2
            },
        ],
        "B's run is the job's second attempt"
    );
    let finished = tokio::time::timeout(wait(), async {
        loop {
            let row = job_row(&pool).await;
            if row.2 {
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
    let after_lapse: bool = sqlx::query_scalar(
        "SELECT last_started_at >= $3::timestamptz FROM job \
         WHERE tenant_id = $1 AND kind = $2 AND job_key = ''",
    )
    .bind(DEFAULT_TENANT)
    .bind(KIND)
    .bind(&a_expires)
    .fetch_one(&pool)
    .await
    .expect("read the start time");
    assert!(
        after_lapse,
        "B started the job only after A's lease expired"
    );
    step(started, &mut last, "B runs the job after the lapse");

    // B's success is recorded once: no further run within several polls.
    // timing-guard: a window longer than the runner's poll and the job's period
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(runs(&pool).await.len(), 2, "the job ran once on B");
    assert_eq!(job_row(&pool).await, (Some(b_token), 0, true));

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
