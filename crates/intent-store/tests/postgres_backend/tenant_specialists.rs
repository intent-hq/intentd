//! Per-tenant user specialist definitions in Postgres
//! (`specialist_definition` via [`TenantSpecialistsStore`]): CRUD semantics,
//! tenant isolation, blocking round-trip, and stale-holder lease fencing.

use std::collections::BTreeMap;
use std::time::Duration;

use intent_store::postgres::{
    PgPool, PostgresOptions, TenantId, TenantSpecialistsStore, WriterLimits,
};
use intent_store::{Error, Store};
use intentd_test_support::{test_timeout, uncapped_test_timeout};

use super::harness::{sqlite_store, test_db};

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
async fn round_trips_crud_and_isolates_tenants() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let specs_a =
        TenantSpecialistsStore::new(&open_unclaimed(&db.app, "spec-a", "proc-a").await).unwrap();
    let specs_b =
        TenantSpecialistsStore::new(&open_unclaimed(&db.app, "spec-b", "proc-a").await).unwrap();

    assert!(specs_a.list().await.unwrap().is_empty());
    assert_eq!(specs_a.get("auditor").await.unwrap(), None);

    // Create succeeds once, duplicate create returns Ok(false).
    assert!(specs_a
        .create("auditor", "---\nname: \"Auditor\"\n---\n\nCheck A.")
        .await
        .unwrap());
    assert!(!specs_a
        .create("auditor", "---\nname: \"Duplicate\"\n---\n\nNope.")
        .await
        .unwrap());

    // Tenant B cannot see, edit, or delete tenant A's specialist.
    assert!(specs_b.list().await.unwrap().is_empty());
    assert_eq!(specs_b.get("auditor").await.unwrap(), None);
    assert!(!specs_b.edit("auditor", "tamper").await.unwrap());
    assert!(!specs_b.delete("auditor").await.unwrap());

    // Edit updates existing, returns Ok(false) on missing.
    assert!(specs_a
        .edit("auditor", "---\nname: \"Auditor v2\"\n---\n\nCheck A v2.")
        .await
        .unwrap());
    assert!(!specs_a.edit("missing", "body").await.unwrap());
    assert_eq!(
        specs_a.get("auditor").await.unwrap().as_deref(),
        Some("---\nname: \"Auditor v2\"\n---\n\nCheck A v2.")
    );
    assert_eq!(
        specs_a.list_blocking().unwrap(),
        BTreeMap::from([(
            "auditor".to_owned(),
            "---\nname: \"Auditor v2\"\n---\n\nCheck A v2.".to_owned(),
        )])
    );

    // Delete removes existing, returns Ok(false) on missing.
    assert!(specs_a.delete_blocking("auditor").unwrap());
    assert!(!specs_a.delete_blocking("auditor").unwrap());
    assert!(specs_a.list().await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_holder_writes_fail_the_tenant_lease_fence() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let first_store = open_owned(&db.app, "spec-fence", "inst-1", SHORT_TTL).await;
    let first = TenantSpecialistsStore::new(&first_store).unwrap();
    assert!(first.create("s1", "v1").await.unwrap());

    wait_for_expiry(&db.admin, "spec-fence").await;

    let second_store = open_owned(&db.app, "spec-fence", "inst-2", LONG_TTL).await;
    let second = TenantSpecialistsStore::new(&second_store).unwrap();

    // Every write from the stale first holder is fenced with NotOwner.
    assert_not_owner(first.create("s2", "stale").await, "stale create");
    assert_not_owner(first.edit("s1", "stale").await, "stale edit");
    assert_not_owner(first.delete("s1").await, "stale delete");

    // The new holder still sees the pre-takeover row and can write.
    assert_eq!(second.get("s1").await.unwrap().as_deref(), Some("v1"));
    assert_eq!(second.get("s2").await.unwrap(), None);
    assert!(second.edit("s1", "v2").await.unwrap());
    assert_eq!(second.get("s1").await.unwrap().as_deref(), Some("v2"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sqlite_store_has_no_tenant_specialists() {
    let (store, _dir) = sqlite_store().await;
    assert!(TenantSpecialistsStore::new(&store).is_err());
}
