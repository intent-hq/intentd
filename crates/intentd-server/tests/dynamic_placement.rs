//! Dynamic tenant placement (`INTENTD_SERVER_PLACEMENT=dynamic`), end to
//! end with real `intentd-server` processes: a server claims a tenant added
//! to `tenant_placement` at runtime, stops at its capacity, gives tenants to
//! a new server on scale-out, hands every tenant off on SIGTERM, and
//! unmounts a suspended tenant. A lease audit over the servers' logs shows
//! no tenant served by two processes at once.
//!
//! Each test makes its own database: `tenant_placement` is cluster-wide, so
//! servers of two tests sharing one would claim each other's tenants.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(feature = "postgres", unix))]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use intent_store::postgres::{
    self, add_tenant_placement, set_tenant_placement_status, PgPool, PlacementKind,
    PlacementStatus, TenantId,
};
use intentd_server::placement::{MAX_TENANTS_ENV, PLACEMENT_ENV, PLACEMENT_TICK, REBALANCE_ENV};
use intentd_server::{CLAIM_WAIT_ENV, HANDOFF_ENV, REPLICA_ENV, REQUEST_WRITES_ENV};
use intentd_test_support::GuardedChild;

const DB_PREFIX: &str = "intent_store_test_";

fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(90))
}

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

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

/// A fresh migrated database of this test's own: its URL and a pool.
async fn fresh_db() -> Option<(String, PgPool)> {
    let Ok(base) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    // The store tests' prefix and layout: their harness drops it once stale.
    let name = format!("{DB_PREFIX}{now}_{}", uuid::Uuid::new_v4().simple());
    let server = postgres::connect(&base, 1).await.expect("connect");
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&server)
        .await
        .expect("create the test database");
    server.close().await;
    let url = with_database(&base, &name);
    let pool = postgres::connect(&url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    Some((url, pool))
}

fn tid(tenant: &str) -> TenantId {
    TenantId::new(tenant).unwrap()
}

/// One dynamic server process and its log.
struct Server {
    instance: String,
    log: PathBuf,
    child: GuardedChild,
}

/// Start a dynamic server as `instance` with capacity `max`, its output in
/// a log under `dir`.
fn start(url: &str, instance: &str, dir: &Path, max: u32, extra: &[(&str, &str)]) -> Server {
    let data = dir.join(instance);
    std::fs::create_dir_all(&data).unwrap();
    let log = dir.join(format!("{instance}.log"));
    let out = std::fs::File::create(&log).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_intentd-server"));
    command
        .env("INTENTD_POSTGRES_URL", url)
        .env_remove("INTENTD_POSTGRES_TENANTS")
        .env(PLACEMENT_ENV, "dynamic")
        .env(MAX_TENANTS_ENV, max.to_string())
        .env("INTENTD_SERVER_INSTANCE", instance)
        .env("INTENTD_SERVER_INTERNAL_ADDR", "127.0.0.1:9")
        .env("INTENTD_SERVER_WS_PORT", "0")
        .env("INTENTD_DATA_DIR", &data)
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .env(
            "INTENTD_SECRETS_KEY",
            "WlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlo=",
        )
        .env("INTENTD_SECRETS_KEY_ID", "test")
        .env_remove(REPLICA_ENV)
        .env_remove(REQUEST_WRITES_ENV)
        .env_remove(HANDOFF_ENV)
        .env_remove(REBALANCE_ENV)
        .env(CLAIM_WAIT_ENV, "0")
        .stdin(Stdio::null())
        .stdout(out.try_clone().unwrap())
        .stderr(out);
    for (name, value) in extra {
        command.env(name, value);
    }
    let child = GuardedChild::spawn(&mut command).expect("start the server");
    Server {
        instance: instance.to_owned(),
        log,
        child,
    }
}

fn log_of(server: &Server) -> String {
    std::fs::read_to_string(&server.log).unwrap_or_default()
}

/// Poll `check` until it is true, or fail with `what` and the logs.
async fn until<F, Fut>(what: &str, servers: &[&Server], within: Duration, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let done = tokio::time::timeout(within, async {
        loop {
            if check().await {
                return;
            }
            // timing-guard: poll interval while waiting for the placement loop
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if done.is_err() {
        let logs: Vec<String> = servers
            .iter()
            .map(|s| format!("--- {} ---\n{}", s.instance, log_of(s)))
            .collect();
        panic!("{what} did not happen in {within:?}\n{}", logs.join("\n"));
    }
}

/// Every live tenant lease holder, by tenant.
async fn holders(pool: &PgPool) -> BTreeMap<String, String> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT tenant_id, holder FROM lease \
         WHERE scope = 'tenant' AND lease_key = '' AND holder IS NOT NULL AND holder <> '' \
           AND expires_at > clock_timestamp()",
    )
    .fetch_all(pool)
    .await
    .expect("read the tenant leases");
    rows.into_iter().collect()
}

fn held_by(holders: &BTreeMap<String, String>, instance: &str) -> usize {
    holders.values().filter(|h| *h == instance).count()
}

async fn registered(pool: &PgPool, instance: &str) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM server_process \
         WHERE instance_id = $1 AND max_tenants IS NOT NULL AND expires_at > clock_timestamp())",
    )
    .bind(instance)
    .fetch_one(pool)
    .await
    .expect("read server_process")
}

async fn add(pool: &PgPool, tenants: &[String]) {
    for tenant in tenants {
        assert!(
            add_tenant_placement(pool, &tid(tenant), PlacementKind::Cloud)
                .await
                .unwrap()
        );
    }
}

#[track_caller]
fn sigterm(server: &Server) {
    let status = Command::new("kill")
        .args(["-TERM", &server.child.id().to_string()])
        .status()
        .expect("send SIGTERM");
    assert!(status.success());
}

async fn exit_code(server: &mut Server) -> Option<i32> {
    tokio::time::timeout(wait(), async {
        loop {
            if let Some(status) = server.child.try_wait().expect("poll the server") {
                return status.code();
            }
            // timing-guard: poll interval while waiting for the process to exit
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the server exits")
}

/// One serving interval from a server's log: from just before it mounted
/// the tenant (after its claim) to just after it unmounted it (before its
/// release), `None` while still serving.
#[derive(Debug, Clone)]
struct Interval {
    instance: String,
    epoch: i64,
    from: String,
    to: Option<String>,
}

fn field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    let at = line.find(&format!(" {name}="))? + name.len() + 2;
    line[at..]
        .split_whitespace()
        .next()
        .map(|value| value.trim_matches('"'))
}

/// The serving intervals in `log`, by tenant.
fn intervals(instance: &str, log: &str) -> BTreeMap<String, Vec<Interval>> {
    let mut out: BTreeMap<String, Vec<Interval>> = BTreeMap::new();
    for line in log.lines() {
        let Some(stamp) = line.split_whitespace().next() else {
            continue;
        };
        let serving = line.contains("placement: serving tenant");
        let stopped = line.contains("placement: stopped serving tenant");
        if !serving && !stopped {
            continue;
        }
        let tenant = field(line, "tenant").expect("tenant field").to_owned();
        let epoch: i64 = field(line, "epoch")
            .expect("epoch field")
            .parse()
            .expect("epoch");
        let list = out.entry(tenant).or_default();
        if serving {
            list.push(Interval {
                instance: instance.to_owned(),
                epoch,
                from: stamp.to_owned(),
                to: None,
            });
        } else {
            let open = list
                .iter_mut()
                .rev()
                .find(|i| i.epoch == epoch && i.to.is_none())
                .unwrap_or_else(|| panic!("{instance} stopped epoch {epoch} it never served"));
            open.to = Some(stamp.to_owned());
        }
    }
    out
}

/// The lease audit: across every server, no two serving intervals of one
/// tenant overlap, and each later interval serves a newer lease epoch.
/// The intervals it saw.
#[track_caller]
fn audit(servers: &[&Server]) -> BTreeMap<String, Vec<Interval>> {
    let mut all: BTreeMap<String, Vec<Interval>> = BTreeMap::new();
    for server in servers {
        for (tenant, list) in intervals(&server.instance, &log_of(server)) {
            all.entry(tenant).or_default().extend(list);
        }
    }
    for (tenant, list) in &mut all {
        // RFC 3339 UTC stamps of one clock sort as text.
        list.sort_by(|a, b| a.from.cmp(&b.from));
        for pair in list.windows(2) {
            let (a, b) = (&pair[0], &pair[1]);
            let a_end = a.to.as_deref().unwrap_or_else(|| {
                panic!(
                    "{tenant}: {} still serves while {} serves too",
                    a.instance, b.instance
                )
            });
            assert!(
                a_end <= b.from.as_str(),
                "{tenant} served twice: {a:?} overlaps {b:?}"
            );
            assert!(
                b.epoch > a.epoch,
                "{tenant}: epochs not increasing: {a:?} then {b:?}"
            );
        }
    }
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tenant_added_at_runtime_is_claimed_within_three_seconds() {
    let Some((url, pool)) = fresh_db().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let a = start(&url, &format!("a-{}", run_id()), dir.path(), 10, &[]);
    until("a registers", &[&a], wait(), || {
        registered(&pool, &a.instance)
    })
    .await;

    let tenant = format!("t-{}", run_id());
    add(&pool, std::slice::from_ref(&tenant)).await;
    // A0: claimed within 3 s of the row (one 2 s tick plus the claim),
    // stretched like every test budget on a slow runner.
    let within = intentd_test_support::test_timeout(Duration::from_secs(3));
    until("the new tenant is claimed", &[&a], within, || async {
        holders(&pool).await.get(&tenant) == Some(&a.instance)
    })
    .await;
    until("a mounts it", &[&a], wait(), || async {
        log_of(&a).contains("placement: serving tenant")
    })
    .await;
    audit(&[&a]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_at_capacity_claims_nothing_more() {
    let Some((url, pool)) = fresh_db().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let a = start(&url, &format!("a-{}", run_id()), dir.path(), 1, &[]);
    until("a registers", &[&a], wait(), || {
        registered(&pool, &a.instance)
    })
    .await;
    let tenants = [format!("t1-{}", run_id()), format!("t2-{}", run_id())];
    add(&pool, &tenants).await;
    until("a claims one tenant", &[&a], wait(), || async {
        held_by(&holders(&pool).await, &a.instance) == 1
    })
    .await;
    // Past the orphan grace plus two ticks, the other is still unclaimed.
    // timing-guard: proving nothing more is claimed needs the grace to pass
    tokio::time::sleep(intentd_server::placement::ORPHAN_GRACE + Duration::from_secs(4)).await;
    let now = holders(&pool).await;
    assert_eq!(held_by(&now, &a.instance), 1, "{now:?}");
    let (max, served): (Option<i32>, i32) = sqlx::query_as(
        "SELECT max_tenants, served_tenants FROM server_process WHERE instance_id = $1",
    )
    .bind(&a.instance)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((max, served), (Some(1), 1));
    audit(&[&a]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scale_out_moves_about_half_and_no_tenant_is_served_twice() {
    let Some((url, pool)) = fresh_db().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let fast = [(REBALANCE_ENV, "1")];
    let a = start(&url, &format!("a-{}", run_id()), dir.path(), 20, &fast);
    until("a registers", &[&a], wait(), || {
        registered(&pool, &a.instance)
    })
    .await;
    let tenants: Vec<String> = (0..6).map(|i| format!("t{i}-{}", run_id())).collect();
    add(&pool, &tenants).await;
    until("a claims all six", &[&a], wait(), || async {
        held_by(&holders(&pool).await, &a.instance) == 6
    })
    .await;

    let b = start(&url, &format!("b-{}", run_id()), dir.path(), 20, &fast);
    // Target 3 each; a hands off until it is within 20% of it.
    until(
        "the tenants spread over both",
        &[&a, &b],
        wait(),
        || async {
            let now = holders(&pool).await;
            now.len() == 6 && held_by(&now, &a.instance) == 3 && held_by(&now, &b.instance) == 3
        },
    )
    .await;
    // Both have mounted what they hold before the audit reads the logs.
    until("both log their mounts", &[&a, &b], wait(), || async {
        let all = audit(&[&a, &b]);
        let open = |instance: &str| {
            all.values()
                .filter(|list| {
                    list.last()
                        .is_some_and(|i| i.instance == instance && i.to.is_none())
                })
                .count()
        };
        open(&a.instance) == 3 && open(&b.instance) == 3
    })
    .await;
    let moved = audit(&[&a, &b])
        .values()
        .filter(|list| list.len() > 1)
        .count();
    assert_eq!(moved, 3, "each moved tenant was handed off once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigterm_hands_every_tenant_off_and_none_is_orphaned() {
    let Some((url, pool)) = fresh_db().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let mut a = start(&url, &format!("a-{}", run_id()), dir.path(), 20, &[]);
    let b = start(&url, &format!("b-{}", run_id()), dir.path(), 20, &[]);
    until("both register", &[&a, &b], wait(), || async {
        registered(&pool, &a.instance).await && registered(&pool, &b.instance).await
    })
    .await;
    let tenants: Vec<String> = (0..4).map(|i| format!("t{i}-{}", run_id())).collect();
    add(&pool, &tenants).await;
    until("every tenant is held", &[&a, &b], wait(), || async {
        holders(&pool).await.len() == 4
    })
    .await;
    // Make sure a holds at least one, so the stop hands something off.
    if held_by(&holders(&pool).await, &a.instance) == 0 {
        let extra = format!("t-extra-{}", run_id());
        let only_a = intentd_server::placement::rendezvous_score(&extra, &a.instance)
            > intentd_server::placement::rendezvous_score(&extra, &b.instance);
        let extra = if only_a {
            extra
        } else {
            (0..10_000)
                .map(|i| format!("t-extra{i}-{}", run_id()))
                .find(|t| {
                    intentd_server::placement::rendezvous_score(t, &a.instance)
                        > intentd_server::placement::rendezvous_score(t, &b.instance)
                })
                .unwrap()
        };
        add(&pool, std::slice::from_ref(&extra)).await;
        until("a holds a tenant", &[&a, &b], wait(), || async {
            held_by(&holders(&pool).await, &a.instance) >= 1
        })
        .await;
    }
    let total = holders(&pool).await.len();

    sigterm(&a);
    assert_eq!(exit_code(&mut a).await, Some(0), "{}", log_of(&a));
    until("b holds every tenant", &[&a, &b], wait(), || async {
        let now = holders(&pool).await;
        now.len() == total && held_by(&now, &b.instance) == total
    })
    .await;
    let draining: Option<bool> =
        sqlx::query_scalar("SELECT draining FROM server_process WHERE instance_id = $1")
            .bind(&a.instance)
            .fetch_optional(&pool)
            .await
            .unwrap();
    assert_eq!(draining, None, "a deregistered on its way out");
    let states: Vec<String> = sqlx::query_scalar("SELECT state FROM tenant_writer")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(
        states.iter().all(|s| s == "open"),
        "a hand-off leaves every tenant open: {states:?}"
    );
    until("b mounts every tenant", &[&a, &b], wait(), || async {
        audit(&[&a, &b])
            .values()
            .filter(|list| {
                list.last()
                    .is_some_and(|i| i.instance == b.instance && i.to.is_none())
            })
            .count()
            == total
    })
    .await;
    let all = audit(&[&a, &b]);
    assert!(
        all.values()
            .flatten()
            .filter(|i| i.instance == a.instance)
            .all(|i| i.to.is_some()),
        "a stopped serving everything it served"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_suspended_tenant_is_closed_and_unmounted() {
    let Some((url, pool)) = fresh_db().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let mut a = start(&url, &format!("a-{}", run_id()), dir.path(), 10, &[]);
    until("a registers", &[&a], wait(), || {
        registered(&pool, &a.instance)
    })
    .await;
    let kept = format!("kept-{}", run_id());
    let suspended = format!("suspended-{}", run_id());
    add(&pool, &[kept.clone(), suspended.clone()]).await;
    until("a holds both", &[&a], wait(), || async {
        held_by(&holders(&pool).await, &a.instance) == 2
    })
    .await;
    until("a mounts both", &[&a], wait(), || async {
        log_of(&a).matches("placement: serving tenant").count() == 2
    })
    .await;

    assert!(
        set_tenant_placement_status(&pool, &tid(&suspended), PlacementStatus::Suspended)
            .await
            .unwrap()
    );
    until(
        "the suspended tenant is released",
        &[&a],
        wait(),
        || async {
            let now = holders(&pool).await;
            !now.contains_key(&suspended) && now.get(&kept) == Some(&a.instance)
        },
    )
    .await;
    let state: String = sqlx::query_scalar("SELECT state FROM tenant_writer WHERE tenant_id = $1")
        .bind(&suspended)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(state, "closed");
    let all = audit(&[&a]);
    let of = |tenant: &str| {
        all.get(tenant)
            .unwrap_or_else(|| panic!("no serving interval of {tenant}:\n{}", log_of(&a)))
    };
    assert!(of(&suspended).iter().all(|i| i.to.is_some()));
    assert!(of(&kept).last().unwrap().to.is_none());
    assert!(
        a.child.try_wait().unwrap().is_none(),
        "the server keeps serving its other tenants"
    );
    // timing-guard: the suspended tenant stays unclaimed past a few ticks
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(!holders(&pool).await.contains_key(&suspended));
    sigterm(&a);
    assert_eq!(exit_code(&mut a).await, Some(0));
}

/// Suspending a tenant's row (what the account API's provisioner does when
/// a tenant is suspended) releases it within about one placement tick, and
/// no server claims it while it is suspended, not even one with room.
/// Resuming it makes it claimable again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_suspended_tenant_stays_unclaimed_until_it_is_resumed() {
    let Some((url, pool)) = fresh_db().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let mut a = start(&url, &format!("a-{}", run_id()), dir.path(), 10, &[]);
    until("a registers", &[&a], wait(), || {
        registered(&pool, &a.instance)
    })
    .await;
    let tenant = format!("paused-{}", run_id());
    add(&pool, std::slice::from_ref(&tenant)).await;
    until("a holds the tenant", &[&a], wait(), || async {
        holders(&pool).await.get(&tenant) == Some(&a.instance)
    })
    .await;
    let mut b = start(&url, &format!("b-{}", run_id()), dir.path(), 10, &[]);
    until("b registers", &[&a, &b], wait(), || {
        registered(&pool, &b.instance)
    })
    .await;

    assert!(
        set_tenant_placement_status(&pool, &tid(&tenant), PlacementStatus::Suspended)
            .await
            .unwrap()
    );
    // One tick to notice, then the close and the lease release; the slack
    // covers a loaded runner.
    let within = intentd_test_support::test_timeout(PLACEMENT_TICK + Duration::from_secs(20));
    until(
        "the suspended tenant is released",
        &[&a, &b],
        within,
        || async { !holders(&pool).await.contains_key(&tenant) },
    )
    .await;
    // timing-guard: several ticks of both servers pass with it unclaimed
    tokio::time::sleep(PLACEMENT_TICK * 3).await;
    assert!(
        !holders(&pool).await.contains_key(&tenant),
        "a server claimed a suspended tenant"
    );

    assert!(
        set_tenant_placement_status(&pool, &tid(&tenant), PlacementStatus::Active)
            .await
            .unwrap()
    );
    until(
        "the resumed tenant is served again",
        &[&a, &b],
        wait(),
        || async {
            let mounts = |s: &Server| {
                log_of(s)
                    .lines()
                    .filter(|l| l.contains("placement: serving tenant") && l.contains(&tenant))
                    .count()
            };
            holders(&pool).await.contains_key(&tenant) && mounts(&a) + mounts(&b) == 2
        },
    )
    .await;
    let all = audit(&[&a, &b]);
    let served = all.get(&tenant).expect("the tenant's serving intervals");
    assert_eq!(
        served.len(),
        2,
        "served, released, served again: {served:?}"
    );
    assert!(served[0].to.is_some() && served[1].to.is_none());
    sigterm(&a);
    sigterm(&b);
    assert_eq!(exit_code(&mut a).await, Some(0));
    assert_eq!(exit_code(&mut b).await, Some(0));
}

/// The placement row's kind decides how the tenant is served: a `cloud`
/// row opens a cloud-hardened tenant, a `static` row a self-hosted one
/// (monorepo cloud accounts design §6.8). Read from the log line each
/// mount writes, beside the tenant and epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_placed_tenant_is_served_with_its_rows_kind() {
    let Some((url, pool)) = fresh_db().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let a = start(&url, &format!("a-{}", run_id()), dir.path(), 10, &[]);
    until("a registers", &[&a], wait(), || {
        registered(&pool, &a.instance)
    })
    .await;

    let cloud = format!("c-{}", run_id());
    let self_hosted = format!("s-{}", run_id());
    add(&pool, std::slice::from_ref(&cloud)).await;
    assert!(
        add_tenant_placement(&pool, &tid(&self_hosted), PlacementKind::Static)
            .await
            .unwrap()
    );
    let kind_of = |tenant: &str| {
        log_of(&a)
            .lines()
            .filter(|line| line.contains("placement: serving tenant"))
            .find(|line| field(line, "tenant") == Some(tenant))
            .and_then(|line| field(line, "kind").map(str::to_owned))
    };
    until("a mounts both", &[&a], wait(), || {
        let both = kind_of(&cloud).is_some() && kind_of(&self_hosted).is_some();
        async move { both }
    })
    .await;
    assert_eq!(kind_of(&cloud).as_deref(), Some("cloud"));
    assert_eq!(kind_of(&self_hosted).as_deref(), Some("self-hosted"));
    audit(&[&a]);
}
