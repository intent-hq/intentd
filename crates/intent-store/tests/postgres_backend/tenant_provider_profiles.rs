//! A tenant's provider profile metadata and remote-compatibility choices in
//! Postgres: both documents follow the tenant to the process that takes it
//! over, tenants are isolated, and a process that lost the tenant or whose
//! self-fence fired cannot write.
//!
//! Each "process" is a store opened through the `*_as_process` test seams.
//! The tests run on the multi-thread runtime, which the store requires.

use std::time::Duration;

use intent_store::postgres::{
    PgPool, PostgresOptions, TenantId, TenantProviderProfilesStore, WriterLimits,
};
use intent_store::{Error, Store};
use intentd_test_support::test_timeout;
use intentd_test_support::uncapped_test_timeout;

use super::harness::{open_trapped, sqlite_store, test_db, trapped_db};

const LONG_TTL: Duration = Duration::from_secs(60);
const SHORT_TTL: Duration = Duration::from_millis(500);

fn options() -> PostgresOptions {
    // uncapped-budget: allow — a writer budget that must outlast this test's capped waits
    let long = uncapped_test_timeout(Duration::from_secs(60));
    PostgresOptions {
        writer: WriterLimits {
            wait_budget: long,
            lock_attempt: long,
            ..WriterLimits::default()
        },
        ..PostgresOptions::default()
    }
}

async fn open_owned(pool: &PgPool, tenant: &str, process: &str, ttl: Duration) -> Store {
    Store::open_postgres_owned_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        options(),
        process,
        process,
        ttl,
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .map(|(store, _lease)| store)
    .expect("open and claim the tenant")
}

async fn open_unclaimed(pool: &PgPool, tenant: &str, process: &str) -> Store {
    Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        options(),
        process,
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open tenant store")
}

async fn wait_for_expiry(admin: &PgPool, tenant: &str) {
    tokio::time::timeout(test_timeout(Duration::from_secs(30)), async {
        loop {
            let expired: bool = sqlx::query_scalar(
                "SELECT expires_at <= clock_timestamp() FROM lease \
                 WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
            )
            .bind(tenant)
            .fetch_one(admin)
            .await
            .expect("read lease expiry");
            if expired {
                return;
            }
            // timing-guard: poll interval while waiting for the lease to expire by the database clock
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the lease expires");
}

#[track_caller]
fn assert_not_owner<T: std::fmt::Debug>(result: intent_store::Result<T>, what: &str) {
    match result {
        Err(Error::NotOwner(_)) => {}
        other => panic!("{what}: expected NotOwner, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn profiles_and_remote_choices_round_trip_and_isolate_tenants() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let a =
        TenantProviderProfilesStore::new(&open_unclaimed(&db.app, "pp-a", "proc-a").await).unwrap();
    let b =
        TenantProviderProfilesStore::new(&open_unclaimed(&db.app, "pp-b", "proc-a").await).unwrap();

    assert_eq!(a.load_profiles().await.unwrap(), None);
    assert_eq!(a.load_remote_choices().await.unwrap(), None);

    a.save_profiles(r#"{"version":1,"profiles":[{"id":"p1"}]}"#)
        .await
        .unwrap();
    a.save_remote_choices(r#"{"version":1,"profiles":{"p1":true},"defaults":{}}"#)
        .await
        .unwrap();

    assert_eq!(
        a.load_profiles().await.unwrap().as_deref(),
        Some(r#"{"version":1,"profiles":[{"id":"p1"}]}"#)
    );
    assert_eq!(
        a.load_remote_choices().await.unwrap().as_deref(),
        Some(r#"{"version":1,"profiles":{"p1":true},"defaults":{}}"#)
    );
    // Tenant B sees nothing from Tenant A.
    assert_eq!(b.load_profiles().await.unwrap(), None);
    assert_eq!(b.load_remote_choices().await.unwrap(), None);

    // Updating overwrites in place.
    a.save_profiles(r#"{"version":1,"profiles":[{"id":"p2"}]}"#)
        .await
        .unwrap();
    assert_eq!(
        a.load_profiles().await.unwrap().as_deref(),
        Some(r#"{"version":1,"profiles":[{"id":"p2"}]}"#)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_profiles_follow_the_tenant_and_the_old_owner_cannot_write() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "pp-takeover";
    let old =
        TenantProviderProfilesStore::new(&open_owned(&db.app, tenant, "proc-a", SHORT_TTL).await)
            .unwrap();
    old.save_profiles(r#"{"version":1,"profiles":[{"id":"p1"}]}"#)
        .await
        .unwrap();
    old.save_remote_choices(r#"{"version":1,"profiles":{"p1":true},"defaults":{}}"#)
        .await
        .unwrap();

    wait_for_expiry(&db.admin, tenant).await;

    let new =
        TenantProviderProfilesStore::new(&open_owned(&db.app, tenant, "proc-b", LONG_TTL).await)
            .unwrap();
    assert_eq!(
        new.load_profiles().await.unwrap().as_deref(),
        Some(r#"{"version":1,"profiles":[{"id":"p1"}]}"#)
    );
    assert_eq!(
        new.load_remote_choices().await.unwrap().as_deref(),
        Some(r#"{"version":1,"profiles":{"p1":true},"defaults":{}}"#)
    );

    // The stale holder's writes are fenced by the tenant lease.
    assert_not_owner(
        old.save_profiles(r#"{"version":1,"profiles":[]}"#).await,
        "stale owner's profile write",
    );
    assert_not_owner(
        old.save_remote_choices(r#"{"version":1,"profiles":{},"defaults":{}}"#)
            .await,
        "stale owner's remote-choices write",
    );
    assert_eq!(
        new.load_profiles().await.unwrap().as_deref(),
        Some(r#"{"version":1,"profiles":[{"id":"p1"}]}"#)
    );
    assert_eq!(
        new.load_remote_choices().await.unwrap().as_deref(),
        Some(r#"{"version":1,"profiles":{"p1":true},"defaults":{}}"#)
    );

    // The new holder can write.
    new.save_profiles(r#"{"version":1,"profiles":[{"id":"p1"},{"id":"p2"}]}"#)
        .await
        .unwrap();
    assert_eq!(
        new.load_profiles().await.unwrap().as_deref(),
        Some(r#"{"version":1,"profiles":[{"id":"p1"},{"id":"p2"}]}"#)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fired_self_fence_blocks_provider_profile_writes() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let store = open_owned(&db.app, "pp-self-fence", "proc-a", LONG_TTL).await;
    let profiles = TenantProviderProfilesStore::new(&store).unwrap();
    profiles
        .save_profiles(r#"{"version":1,"profiles":[]}"#)
        .await
        .unwrap();
    store
        .tenant_fence()
        .expect("owned store has a fence")
        .fire("test: self-fence");
    assert_not_owner(
        profiles
            .save_profiles(r#"{"version":1,"profiles":[{"id":"p1"}]}"#)
            .await,
        "self-fenced profile write",
    );
    assert_not_owner(
        profiles
            .save_remote_choices(r#"{"version":1,"profiles":{"p1":true},"defaults":{}}"#)
            .await,
        "self-fenced remote-choices write",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_methods_work_on_multi_thread_and_reject_other_tenants() {
    let Some(db) = trapped_db().await else { return };
    let a = TenantProviderProfilesStore::new(&open_trapped(&db, "pp-trap-a").await).unwrap();
    let b = TenantProviderProfilesStore::new(&open_trapped(&db, "pp-trap-b").await).unwrap();

    a.save_profiles_blocking(r#"{"version":1,"profiles":[{"id":"p1"}]}"#)
        .unwrap();
    a.save_remote_choices_blocking(r#"{"version":1,"profiles":{"p1":true},"defaults":{}}"#)
        .unwrap();
    assert_eq!(
        a.load_profiles_blocking().unwrap().as_deref(),
        Some(r#"{"version":1,"profiles":[{"id":"p1"}]}"#)
    );
    assert_eq!(
        a.load_remote_choices_blocking().unwrap().as_deref(),
        Some(r#"{"version":1,"profiles":{"p1":true},"defaults":{}}"#)
    );
    assert_eq!(b.load_profiles_blocking().unwrap(), None);
    assert_eq!(b.load_remote_choices_blocking().unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sqlite_store_has_no_tenant_provider_profiles() {
    let (store, _dir) = sqlite_store().await;
    let err = TenantProviderProfilesStore::new(&store)
        .unwrap_err()
        .to_string();
    assert!(err.contains("Postgres"), "{err}");
}
