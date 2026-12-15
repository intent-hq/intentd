//! The orchestrator binary's replica switch (`INTENTD_SERVER_REPLICA`,
//! stage D): off by default, a start that finds the tenant's lease held
//! waits for it as before; on, it serves the tenant as a replica beside the
//! lease holder, claiming nothing. On without request writes
//! (`INTENTD_SERVER_REQUEST_WRITES`) it is a startup error, so a
//! replica never dispatches outside the request-write scope.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(feature = "postgres", unix))]

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use intent_store::postgres::{
    self, PgPool, PostgresOptions, TenantId, TenantLeaseKeeper, LEASE_TTL,
};
use intent_store::{OrchestratorOnly, Store};
use intentd_server::{CLAIM_WAIT_ENV, REPLICA_ENV, REQUEST_WRITES_ENV};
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

/// Every lease row of `tenant` held by `holder` (any scope).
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
        .stdin(Stdio::null())
        .stdout(out.try_clone().unwrap())
        .stderr(out);
    for (name, value) in extra {
        command.env(name, value);
    }
    GuardedChild::spawn(&mut command).expect("start the orchestrator")
}

/// Another instance claims `tenant` and keeps renewing until the returned
/// keeper is dropped.
async fn hold(pool: &PgPool, tenant: &str, instance: &str) -> (Store, TenantLeaseKeeper) {
    let (store, claim) = Store::open_postgres_owned(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        instance,
        LEASE_TTL,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("the holder claims the tenant");
    let keeper = TenantLeaseKeeper::spawn(store.clone(), claim);
    (store, keeper)
}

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

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

async fn connect(url: &str) -> PgPool {
    let pool = postgres::connect(url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    pool
}

/// With the switch on, a start that finds the tenant's lease held serves it
/// as a replica: it claims no lease row, the holder keeps the tenant, and
/// SIGTERM stops it cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_the_switch_on_a_held_tenant_is_served_as_a_replica() {
    let Some(url) = url() else { return };
    let pool = connect(&url).await;
    let run = run_id();
    let (tenant, owner, replica) = (
        format!("replica-{run}"),
        format!("a-{run}"),
        format!("b-{run}"),
    );
    let (_store, keeper) = hold(&pool, &tenant, &owner).await;
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("b.log");
    let mut child = start(
        &url,
        &tenant,
        &replica,
        &dir.path().join("b"),
        &log,
        &[
            (REPLICA_ENV, "1"),
            (REQUEST_WRITES_ENV, "1"),
            (CLAIM_WAIT_ENV, "0"),
        ],
    );
    let text = logged(&log, "serving the tenant as a replica").await;
    assert!(text.contains(&owner), "names the lease holder: {text}");
    assert!(
        child.try_wait().unwrap().is_none(),
        "the replica keeps running: {text}"
    );
    assert_eq!(leases_held_by(&pool, &tenant, &replica).await, 0);
    assert_eq!(
        tenant_holder(&pool, &tenant).await.as_deref(),
        Some(owner.as_str())
    );
    for owner_line in [
        "agent manager ready",
        "waiting for the tenant lease",
        "interrupted-agent resume decision",
    ] {
        assert!(
            !text.contains(owner_line),
            "{owner_line:?} on a replica: {text}"
        );
    }
    sigterm(&child);
    assert_eq!(exit_code(&mut child).await, Some(0));
    let text = std::fs::read_to_string(&log).unwrap();
    assert!(!text.contains(" ERROR "), "{text}");
    assert_eq!(leases_held_by(&pool, &tenant, &replica).await, 0);
    drop(keeper);
}

/// The switch off (unset, or `0`) keeps today's start: a held tenant is
/// waited for, and with no claim wait left the process exits 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_the_switch_off_a_held_tenant_is_still_refused() {
    let Some(url) = url() else { return };
    let pool = connect(&url).await;
    for switch in [None, Some("0")] {
        let run = run_id();
        let (tenant, owner, other) = (
            format!("replica-off-{run}"),
            format!("a-{run}"),
            format!("b-{run}"),
        );
        let (_store, keeper) = hold(&pool, &tenant, &owner).await;
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("b.log");
        let mut extra = vec![(REQUEST_WRITES_ENV, "1"), (CLAIM_WAIT_ENV, "0")];
        if let Some(switch) = switch {
            extra.push((REPLICA_ENV, switch));
        }
        let mut child = start(&url, &tenant, &other, &dir.path().join("b"), &log, &extra);
        assert_eq!(exit_code(&mut child).await, Some(1), "switch {switch:?}");
        let text = std::fs::read_to_string(&log).unwrap();
        assert!(text.contains("waiting for the tenant lease"), "{text}");
        assert!(!text.contains("as a replica"), "{text}");
        assert_eq!(leases_held_by(&pool, &tenant, &other).await, 0);
        drop(keeper);
    }
}

/// The switch on without request writes, or with a value that is not
/// 1/true/0/false, is a startup error: the process exits 1 before it
/// claims or serves anything, even with the tenant free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_without_request_writes_does_not_start() {
    let Some(url) = url() else { return };
    let pool = connect(&url).await;
    for (extra, why) in [
        (vec![(REPLICA_ENV, "1")], REQUEST_WRITES_ENV),
        (
            vec![(REPLICA_ENV, "true"), (REQUEST_WRITES_ENV, "0")],
            REQUEST_WRITES_ENV,
        ),
        (
            vec![(REPLICA_ENV, "yes"), (REQUEST_WRITES_ENV, "1")],
            "is not 1/true/0/false",
        ),
    ] {
        let run = run_id();
        let (tenant, instance) = (format!("replica-bad-{run}"), format!("b-{run}"));
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("b.log");
        let mut child = start(
            &url,
            &tenant,
            &instance,
            &dir.path().join("b"),
            &log,
            &extra,
        );
        let code = exit_code(&mut child).await;
        let text = std::fs::read_to_string(&log).unwrap();
        assert_eq!(code, Some(1), "{extra:?}: {text}");
        assert!(
            text.contains(REPLICA_ENV) && text.contains(why),
            "{extra:?}: {text}"
        );
        assert!(!text.contains("serving the tenant"), "{extra:?}: {text}");
        assert_eq!(
            leases_held_by(&pool, &tenant, &instance).await,
            0,
            "{extra:?}"
        );
        assert_eq!(tenant_holder(&pool, &tenant).await, None, "{extra:?}");
    }
}

/// A restart of the lease holder itself (the same instance id, back within
/// the lease's TTL) never becomes a replica of its own lease: it waits for
/// that lease as before, so the tenant gets an owner again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_of_the_holder_waits_for_its_own_lease_instead_of_replicating() {
    let Some(url) = url() else { return };
    let pool = connect(&url).await;
    let run = run_id();
    let (tenant, instance) = (format!("replica-self-{run}"), format!("a-{run}"));
    // The holder's previous life: its lease is still live.
    let (_store, keeper) = hold(&pool, &tenant, &instance).await;
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("a.log");
    let mut child = start(
        &url,
        &tenant,
        &instance,
        &dir.path().join("a"),
        &log,
        &[
            (REPLICA_ENV, "1"),
            (REQUEST_WRITES_ENV, "1"),
            (CLAIM_WAIT_ENV, "0"),
        ],
    );
    assert_eq!(exit_code(&mut child).await, Some(1));
    let text = std::fs::read_to_string(&log).unwrap();
    assert!(text.contains("waiting for the tenant lease"), "{text}");
    assert!(!text.contains("serving the tenant as a replica"), "{text}");
    drop(keeper);
}

/// Once the tenant is closed, a replica stops serving it; with nothing
/// else served, the process exits 1 ("every tenant stopped").
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_stops_once_the_tenant_is_closed() {
    let Some(url) = url() else { return };
    let pool = connect(&url).await;
    let run = run_id();
    let (tenant, owner, replica) = (
        format!("replica-close-{run}"),
        format!("a-{run}"),
        format!("b-{run}"),
    );
    let (store, keeper) = hold(&pool, &tenant, &owner).await;
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("b.log");
    let mut child = start(
        &url,
        &tenant,
        &replica,
        &dir.path().join("b"),
        &log,
        &[
            (REPLICA_ENV, "1"),
            (REQUEST_WRITES_ENV, "1"),
            (CLAIM_WAIT_ENV, "0"),
        ],
    );
    logged(&log, "serving the tenant as a replica").await;
    // A clean stop of the owner: it closes the tenant, then releases the
    // lease. The replica stops; it does not claim the closed tenant.
    for state in [
        intent_store::TenantState::Closing,
        intent_store::TenantState::Closed,
    ] {
        store.move_tenant_state(state).await.unwrap();
    }
    keeper.fence().fire("test: the owner stopped cleanly");
    assert!(keeper.release().await.unwrap());
    assert_eq!(exit_code(&mut child).await, Some(1));
    let text = std::fs::read_to_string(&log).unwrap();
    assert!(
        text.contains("stopped serving the tenant as a replica"),
        "{text}"
    );
    assert!(text.contains("every tenant stopped"), "{text}");
    assert!(!text.contains("claiming it"), "{text}");
    assert_eq!(leases_held_by(&pool, &tenant, &replica).await, 0);
    assert_eq!(tenant_holder(&pool, &tenant).await.as_deref(), Some(""));
}

/// Where `line` first appears in `text`, failing when it does not.
#[track_caller]
fn at(text: &str, line: &str) -> usize {
    text.find(line)
        .unwrap_or_else(|| panic!("never logged {line:?}: {text}"))
}

/// Two replicas race for a lease its owner gave up with the tenant still
/// open (a crash, or a lost lease): exactly one claims it and serves the
/// tenant as its owner, starting the owner's work only after the claim; the
/// other claims nothing, starts nothing and keeps serving as a replica,
/// following the new holder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_replicas_race_for_a_freed_lease_and_exactly_one_becomes_the_owner() {
    let Some(url) = url() else { return };
    let pool = connect(&url).await;
    let run = run_id();
    let (tenant, owner, b, c) = (
        format!("reclaim-race-{run}"),
        format!("a-{run}"),
        format!("b-{run}"),
        format!("c-{run}"),
    );
    let (_store, keeper) = hold(&pool, &tenant, &owner).await;
    let dir = tempfile::tempdir().unwrap();
    let replica_env = [
        (REPLICA_ENV, "1"),
        (REQUEST_WRITES_ENV, "1"),
        (CLAIM_WAIT_ENV, "0"),
    ];
    let (b_log, c_log) = (dir.path().join("b.log"), dir.path().join("c.log"));
    let mut b_child = start(
        &url,
        &tenant,
        &b,
        &dir.path().join("b"),
        &b_log,
        &replica_env,
    );
    let mut c_child = start(
        &url,
        &tenant,
        &c,
        &dir.path().join("c"),
        &c_log,
        &replica_env,
    );
    for log in [&b_log, &c_log] {
        let text = logged(log, "serving the tenant as a replica").await;
        assert!(!text.contains("agent manager ready"), "{text}");
    }

    // The owner is gone, the tenant still open.
    keeper.fence().fire("test: the owner is gone");
    assert!(keeper.release().await.unwrap());
    let winner = tokio::time::timeout(wait(), async {
        loop {
            match tenant_holder(&pool, &tenant).await.as_deref() {
                Some(holder) if holder == b || holder == c => return holder.to_owned(),
                _ => {}
            }
            // timing-guard: poll interval while waiting for a replica's claim
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a replica claims the freed lease");
    let (win_log, lose_log, loser) = if winner == b {
        (&b_log, &c_log, &c)
    } else {
        (&c_log, &b_log, &b)
    };

    let text = logged(
        win_log,
        "the replica claimed the tenant: serving it as its owner",
    )
    .await;
    assert!(
        at(&text, "the tenant lease is free: claiming it") < at(&text, "agent manager ready"),
        "the owner's work starts only after the claim: {text}"
    );
    // The loser's watcher logs the new holder (quoted; the log is colored).
    logged(lose_log, "the tenant lease holder changed").await;
    let text = logged(lose_log, &format!("\"{winner}\"")).await;
    assert!(!text.contains("agent manager ready"), "{text}");
    assert!(!text.contains("serving it as its owner"), "{text}");
    assert_eq!(leases_held_by(&pool, &tenant, loser).await, 0);
    assert!(leases_held_by(&pool, &tenant, &winner).await >= 1);
    assert!(b_child.try_wait().unwrap().is_none(), "b keeps running");
    assert!(c_child.try_wait().unwrap().is_none(), "c keeps running");

    // The winner crashes: its lease lapses (no release, the tenant still
    // open). The loser, still armed, claims it in turn.
    let (win_child, lose_child) = if winner == b {
        (&mut b_child, &mut c_child)
    } else {
        (&mut c_child, &mut b_child)
    };
    let killed = Command::new("kill")
        .args(["-KILL", &win_child.id().to_string()])
        .status()
        .expect("send SIGKILL");
    assert!(killed.success());
    exit_code(win_child).await;
    let lapsed = sqlx::query(
        "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(&tenant)
    .execute(&pool)
    .await
    .expect("lapse the winner's lease")
    .rows_affected();
    assert_eq!(lapsed, 1);
    logged(
        lose_log,
        "the replica claimed the tenant: serving it as its owner",
    )
    .await;
    assert_eq!(
        tenant_holder(&pool, &tenant).await.as_deref(),
        Some(loser.as_str())
    );

    sigterm(lose_child);
    assert_eq!(exit_code(lose_child).await, Some(0));
    let text = std::fs::read_to_string(lose_log).unwrap();
    assert!(!text.contains(" ERROR "), "{text}");
    // Its clean stop released the lease.
    assert_eq!(tenant_holder(&pool, &tenant).await.as_deref(), Some(""));
}
