//! A graceful owner stop that hands the tenant off
//! (`INTENTD_SERVER_HANDOFF`): the owner stops its work and releases
//! the tenant lease with the tenant still open, so a replica claims it at
//! once (no lease TTL wait) and serves it as its owner. Without the switch a
//! stop still closes the tenant, and its replicas exit. With no replica, the
//! next start claims the released lease at once, as today.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(feature = "postgres", unix))]

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use intent_store::postgres::{self, PgPool, LEASE_TTL};
use intentd_server::{CLAIM_WAIT_ENV, HANDOFF_ENV, REPLICA_ENV, REQUEST_WRITES_ENV};
use intentd_test_support::GuardedChild;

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

fn wait() -> Duration {
    intentd_test_support::test_timeout(LEASE_TTL + Duration::from_secs(60))
}

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

async fn connect(url: &str) -> PgPool {
    let pool = postgres::connect(url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    pool
}

/// Every lease row of `tenant` held by `holder` (any scope: the tenant
/// lease and job leases).
async fn leases_held_by(pool: &PgPool, tenant: &str, holder: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM lease WHERE tenant_id = $1 AND holder = $2")
        .bind(tenant)
        .bind(holder)
        .fetch_one(pool)
        .await
        .expect("count the lease rows")
}

/// The tenant lease's holder (`""` once released).
async fn tenant_holder(pool: &PgPool, tenant: &str) -> Option<String> {
    sqlx::query_scalar(
        "SELECT COALESCE(holder, '') FROM lease \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(tenant)
    .fetch_optional(pool)
    .await
    .expect("read the tenant lease")
}

/// The tenant lease's expiry, as the database stores it (text, to compare
/// in SQL).
async fn tenant_lease_expiry(pool: &PgPool, tenant: &str) -> String {
    sqlx::query_scalar(
        "SELECT expires_at::text FROM lease \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(tenant)
    .fetch_one(pool)
    .await
    .expect("read the tenant lease expiry")
}

/// Whether the database clock is still before `at`.
async fn before(pool: &PgPool, at: &str) -> bool {
    sqlx::query_scalar("SELECT clock_timestamp() < $1::timestamptz")
        .bind(at)
        .fetch_one(pool)
        .await
        .expect("read the database clock")
}

async fn tenant_state(pool: &PgPool, tenant: &str) -> String {
    sqlx::query_scalar("SELECT state FROM tenant_writer WHERE tenant_id = $1")
        .bind(tenant)
        .fetch_one(pool)
        .await
        .expect("read the tenant state")
}

/// Start the orchestrator binary serving `tenant` as `instance`, its output
/// in `log`, with `extra` set in its environment.
fn start(
    url: &str,
    tenant: &str,
    instance: &str,
    dir: &Path,
    log: &Path,
    extra: &[(&str, &str)],
) -> GuardedChild {
    let out = std::fs::File::create(log).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_intentd-server"));
    command
        .env("INTENTD_POSTGRES_URL", url)
        .env("INTENTD_POSTGRES_TENANTS", tenant)
        .env("INTENTD_SERVER_INSTANCE", instance)
        .env("INTENTD_SERVER_WS_PORT", "0")
        .env("INTENTD_DATA_DIR", dir)
        .env("RUST_LOG", "info")
        .env(
            "INTENTD_SECRETS_KEY",
            "WlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlo=",
        )
        .env("INTENTD_SECRETS_KEY_ID", "test")
        .env_remove(REPLICA_ENV)
        .env_remove(REQUEST_WRITES_ENV)
        .env_remove(HANDOFF_ENV)
        .env(CLAIM_WAIT_ENV, "0")
        .stdin(Stdio::null())
        .stdout(out.try_clone().unwrap())
        .stderr(out);
    for (name, value) in extra {
        command.env(name, value);
    }
    GuardedChild::spawn(&mut command).expect("start the orchestrator")
}

const REPLICA: &[(&str, &str)] = &[(REPLICA_ENV, "1"), (REQUEST_WRITES_ENV, "1")];

/// Wait until `log` contains `line`.
async fn logged(log: &Path, line: &str) -> String {
    tokio::time::timeout(wait(), async {
        loop {
            let text = std::fs::read_to_string(log).unwrap_or_default();
            if text.contains(line) {
                return text;
            }
            // timing-guard: poll interval while waiting for a log line
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "never logged {line:?}: {}",
            std::fs::read_to_string(log).unwrap_or_default()
        )
    })
}

/// Wait for `child` to exit; its exit code.
async fn exit_code(child: &mut GuardedChild) -> Option<i32> {
    tokio::time::timeout(wait(), async {
        loop {
            if let Some(status) = child.try_wait().expect("poll the orchestrator") {
                return status.code();
            }
            // timing-guard: poll interval while waiting for the process to exit
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the orchestrator exits")
}

#[track_caller]
fn sigterm(child: &GuardedChild) {
    let status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .expect("send SIGTERM");
    assert!(status.success());
}

/// Wait until `tenant`'s lease is held by `holder`; whether that happened
/// while `deadline` (the stopped owner's last lease expiry) was still ahead
/// by the database clock.
async fn held_by_before(pool: &PgPool, tenant: &str, holder: &str, deadline: &str) -> bool {
    tokio::time::timeout(wait(), async {
        loop {
            if tenant_holder(pool, tenant).await.as_deref() == Some(holder) {
                return before(pool, deadline).await;
            }
            // timing-guard: poll interval while waiting for the claim
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{holder} never held the tenant lease"))
}

/// A hand-off stop of the owner keeps the tenant open and releases its
/// lease: the replica claims it while the owner's last lease would still
/// have been live (no TTL wait) and serves the tenant as its owner. The old
/// owner holds no lease row (tenant or job) afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handoff_stop_hands_the_tenant_to_a_replica() {
    let Some(url) = url() else { return };
    let pool = connect(&url).await;
    let run = run_id();
    let (tenant, a, b) = (
        format!("handoff-{run}"),
        format!("a-{run}"),
        format!("b-{run}"),
    );
    let dir = tempfile::tempdir().unwrap();
    let (a_log, b_log) = (dir.path().join("a.log"), dir.path().join("b.log"));
    let mut owner = start(
        &url,
        &tenant,
        &a,
        &dir.path().join("a"),
        &a_log,
        &[(HANDOFF_ENV, "1")],
    );
    logged(&a_log, "serving the tenant").await;
    let mut replica = start(&url, &tenant, &b, &dir.path().join("b"), &b_log, REPLICA);
    logged(&b_log, "serving the tenant as a replica").await;

    let last_expiry = tenant_lease_expiry(&pool, &tenant).await;
    sigterm(&owner);
    assert_eq!(
        exit_code(&mut owner).await,
        Some(0),
        "the owner stops cleanly"
    );
    let a_text = std::fs::read_to_string(&a_log).unwrap();
    assert!(
        a_text.contains("handed the tenant off"),
        "the owner logs the hand-off: {a_text}"
    );
    assert!(
        !a_text.contains("the tenant is closing"),
        "a hand-off never closes the tenant: {a_text}"
    );
    assert!(
        held_by_before(&pool, &tenant, &b, &last_expiry).await,
        "the replica claimed a released lease, not a lapsed one"
    );
    let b_text = logged(
        &b_log,
        "the replica claimed the tenant: serving it as its owner",
    )
    .await;
    assert!(
        !b_text.contains("the tenant is closed: this replica stops serving it"),
        "{b_text}"
    );
    assert_eq!(tenant_state(&pool, &tenant).await, "open");
    assert_eq!(
        leases_held_by(&pool, &tenant, &a).await,
        0,
        "the old owner holds no tenant or job lease"
    );
    assert!(replica.try_wait().unwrap().is_none(), "B keeps serving");

    // B, now the owner (no hand-off switch), closes the tenant on stop.
    sigterm(&replica);
    assert_eq!(exit_code(&mut replica).await, Some(0));
    assert_eq!(tenant_state(&pool, &tenant).await, "closed");
}

/// Without the switch, a stop still closes the tenant, and its replica
/// stops (exit 1) instead of claiming.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_close_stop_still_stops_the_replicas() {
    let Some(url) = url() else { return };
    let pool = connect(&url).await;
    let run = run_id();
    let (tenant, a, b) = (
        format!("close-{run}"),
        format!("a-{run}"),
        format!("b-{run}"),
    );
    let dir = tempfile::tempdir().unwrap();
    let (a_log, b_log) = (dir.path().join("a.log"), dir.path().join("b.log"));
    let mut owner = start(
        &url,
        &tenant,
        &a,
        &dir.path().join("a"),
        &a_log,
        &[(HANDOFF_ENV, "0")],
    );
    logged(&a_log, "serving the tenant").await;
    let mut replica = start(&url, &tenant, &b, &dir.path().join("b"), &b_log, REPLICA);
    logged(&b_log, "serving the tenant as a replica").await;

    sigterm(&owner);
    assert_eq!(exit_code(&mut owner).await, Some(0));
    assert_eq!(exit_code(&mut replica).await, Some(1), "the replica stops");
    assert_eq!(tenant_state(&pool, &tenant).await, "closed");
    assert_eq!(
        leases_held_by(&pool, &tenant, &b).await,
        0,
        "B claimed nothing"
    );
    let b_text = std::fs::read_to_string(&b_log).unwrap();
    assert!(
        b_text.contains("the tenant is closed: this replica stops serving it"),
        "{b_text}"
    );
}

/// With no replica, a hand-off stop leaves the tenant open with its lease
/// released, and the next start claims it at once (no wait for the lease),
/// as it claims a closed one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_no_replica_the_next_start_claims_at_once() {
    let Some(url) = url() else { return };
    let pool = connect(&url).await;
    let run = run_id();
    let (tenant, a, c) = (
        format!("alone-{run}"),
        format!("a-{run}"),
        format!("c-{run}"),
    );
    let dir = tempfile::tempdir().unwrap();
    let (a_log, c_log) = (dir.path().join("a.log"), dir.path().join("c.log"));
    let mut owner = start(
        &url,
        &tenant,
        &a,
        &dir.path().join("a"),
        &a_log,
        &[(HANDOFF_ENV, "1")],
    );
    logged(&a_log, "serving the tenant").await;
    let last_expiry = tenant_lease_expiry(&pool, &tenant).await;
    sigterm(&owner);
    assert_eq!(exit_code(&mut owner).await, Some(0));
    assert_eq!(tenant_state(&pool, &tenant).await, "open");
    assert_eq!(tenant_holder(&pool, &tenant).await.as_deref(), Some(""));
    assert_eq!(leases_held_by(&pool, &tenant, &a).await, 0);

    // CLAIM_WAIT_ENV=0: a start that found the lease held would exit 1.
    let mut next = start(&url, &tenant, &c, &dir.path().join("c"), &c_log, &[]);
    let text = logged(&c_log, "serving the tenant").await;
    assert!(
        !text.contains("waiting for the tenant lease"),
        "the released lease is claimed at once: {text}"
    );
    assert!(held_by_before(&pool, &tenant, &c, &last_expiry).await);
    sigterm(&next);
    assert_eq!(exit_code(&mut next).await, Some(0));
}

/// A bad switch value is a startup error: nothing is claimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bad_handoff_value_does_not_start() {
    let Some(url) = url() else { return };
    let pool = connect(&url).await;
    let run = run_id();
    let (tenant, a) = (format!("bad-{run}"), format!("a-{run}"));
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("a.log");
    let mut child = start(
        &url,
        &tenant,
        &a,
        &dir.path().join("a"),
        &log,
        &[(HANDOFF_ENV, "maybe")],
    );
    assert_eq!(exit_code(&mut child).await, Some(1));
    assert_eq!(leases_held_by(&pool, &tenant, &a).await, 0);
    let text = std::fs::read_to_string(&log).unwrap();
    assert!(text.contains(HANDOFF_ENV), "{text}");
}
