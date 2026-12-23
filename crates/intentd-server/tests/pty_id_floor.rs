//! A tenant's terminal (`pty-{n}`) ids come from a counter in its Postgres
//! settings (`pty.idFloor`), not from a file in one instance's tenant dir:
//! clients key scrollback and history by these ids, so an owner that takes
//! the tenant over on another instance must never hand one out again. Only
//! an owner reserves ids; a replica mints none, and an owner whose counter
//! is not usable gives the lease back instead of serving.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(unix, feature = "postgres"))]

mod common;
mod lease_timing;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use intent_core::TenantKind;
use intent_pty::SpawnSpec;
use intent_store::postgres::{self, PgPool, PostgresOptions, SecretKeyring, TenantId, TenantLease};
use intent_store::{OrchestratorOnly, Store};
use intentd_server::serve::{
    serve_replica_with, serve_tenant_with_kind, ReplicaTiming, ServedTenant,
};
use lease_timing::lease_timing;

const FLOOR: &str = "pty.idFloor";
/// Above every id an instance could reach counting from 0 in its own tenant
/// dir, as tenants did before the shared counter.
const PER_INSTANCE_CEILING: u64 = 1 << 40;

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

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x44; 32]).unwrap())
}

/// Serve `tenant` as its owner, as instance `instance` keeping its files in
/// `dir`.
async fn serve(
    pool: &PgPool,
    tenant: &str,
    dir: &Path,
    instance: &str,
) -> intent_core::Result<ServedTenant> {
    serve_tenant_with_kind(
        pool.clone(),
        tenant,
        dir,
        instance,
        lease_timing(),
        intent_services::retention::TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
    )
    .await
}

/// Open a terminal on `owner` and return its id's number.
#[track_caller]
fn mint(owner: &ServedTenant) -> u64 {
    let id = owner
        .services()
        .pty()
        .spawn(SpawnSpec::new("pty-id-floor-test", "true"))
        .expect("open a terminal");
    id.to_string()
        .strip_prefix("pty-")
        .and_then(|n| n.parse().ok())
        .expect("a pty-{n} id")
}

/// The owner stops as a crashed one would: its work (and its terminals)
/// ends and its lease is freed with the tenant still open, so another
/// instance can claim it at once.
async fn stop(mut owner: ServedTenant) {
    owner.fence().fire("test: the owner is gone");
    tokio::time::timeout(common::wait(), owner.stopped())
        .await
        .expect("the owner stopped");
    assert!(owner.lease().release().await.expect("release the lease"));
}

/// The tenant's stored counter.
async fn floor(pool: &PgPool, tenant: &str) -> Option<String> {
    sqlx::query_scalar("SELECT value FROM settings WHERE tenant_id = $1 AND key = $2")
        .bind(tenant)
        .bind(FLOOR)
        .fetch_optional(pool)
        .await
        .expect("read the counter")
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

/// Set the tenant's counter to `value` as a short-lived owner would, then
/// free the lease.
async fn set_floor(pool: &PgPool, tenant: &str, value: &str) {
    let (store, lease): (Store, TenantLease) = Store::open_postgres_owned_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        "seeder",
        "seeder",
        Duration::from_secs(60),
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("claim the tenant");
    store.set_setting(FLOOR, value).await.unwrap();
    store.tenant_fence().expect("claimed").fire("test: seeded");
    assert!(store.release_tenant_lease(lease.epoch).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_after_a_failover_never_reissues_a_terminal_id() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("pty-failover-{run}");
    // Each instance keeps its own tenant dir: nothing on disk carries over.
    let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());

    let a = serve(&pool, &tenant, dir_a.path(), &format!("orch-a-{run}"))
        .await
        .expect("serve as the first owner");
    let first = mint(&a);
    let last = mint(&a);
    assert!(
        first >= PER_INSTANCE_CEILING,
        "the first id {first} could collide with an id minted before the shared counter"
    );
    assert_eq!(last, first + 1);
    let after_a = floor(&pool, &tenant).await.expect("the owner reserved ids");
    stop(a).await;

    let b = serve(&pool, &tenant, dir_b.path(), &format!("orch-b-{run}"))
        .await
        .expect("serve as the owner after the failover");
    let next = mint(&b);
    assert!(
        next > last,
        "the new owner reissued id {next} (the last owner reached {last})"
    );
    let reserved_by_a = PER_INSTANCE_CEILING + after_a.parse::<u64>().unwrap();
    assert!(
        next >= reserved_by_a,
        "the new owner's id {next} is inside the last owner's block (up to {reserved_by_a})"
    );
    let after_b = floor(&pool, &tenant).await.expect("the owner reserved ids");
    assert!(
        after_b.parse::<u64>().unwrap() > after_a.parse::<u64>().unwrap(),
        "the new owner did not reserve a fresh block ({after_a} then {after_b})"
    );
    stop(b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_reserves_no_terminal_ids() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("pty-replica-{run}");
    let (owner_dir, replica_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());

    let owner = serve(&pool, &tenant, owner_dir.path(), &format!("orch-o-{run}"))
        .await
        .expect("serve as the owner");
    let reserved = floor(&pool, &tenant).await;
    assert!(reserved.is_some(), "the owner reserved no ids");

    common::request_writes_from_env();
    intent_transport::request_role::enable_request_write_scope();
    let replica = serve_replica_with(
        pool.clone(),
        &tenant,
        replica_dir.path(),
        &format!("orch-r-{run}"),
        keyring(),
        OrchestratorOnly::for_tests(),
        ReplicaTiming {
            poll: Duration::from_millis(100),
        },
    )
    .await
    .expect("serve as a replica");
    assert_eq!(
        floor(&pool, &tenant).await,
        reserved,
        "the replica reserved ids"
    );

    tokio::time::timeout(common::wait(), replica.shutdown())
        .await
        .expect("the replica stopped");
    stop(owner).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_with_an_unusable_counter_gives_the_tenant_back() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("pty-corrupt-{run}");
    let instance = format!("orch-c-{run}");
    let dir = tempfile::tempdir().unwrap();

    set_floor(&pool, &tenant, "-5").await;
    assert!(
        serve(&pool, &tenant, dir.path(), &instance).await.is_err(),
        "served the tenant with a negative counter"
    );
    assert_eq!(
        leases_held_by(&pool, &tenant, &instance).await,
        0,
        "kept the lease"
    );
    assert_eq!(floor(&pool, &tenant).await.as_deref(), Some("-5"));

    // Once the counter is repaired the next start serves, past its value.
    set_floor(&pool, &tenant, "7").await;
    let owner = serve(&pool, &tenant, dir.path(), &instance)
        .await
        .expect("serve with a repaired counter");
    assert!(mint(&owner) >= PER_INSTANCE_CEILING + 7);
    stop(owner).await;
}
