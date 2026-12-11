//! The tenant owner's published agent counts (`tenant_agent_counts`): only
//! the live owner writes them, and a reader sees them only while they were
//! written under the live tenant lease and have not expired (database
//! clock). A fenced old owner's late write is refused and leaves its
//! successor's counts; a request handle (a replica) cannot write them.

use std::time::Duration;

use intent_store::postgres::{PgPool, PostgresOptions, TenantId, TenantLease};
use intent_store::{AgentCounts, Error, Store};
use intentd_test_support::test_timeout;

use crate::harness::{sqlite_store, test_db};

const LONG: Duration = Duration::from_secs(600);
const SHORT_TTL: Duration = Duration::from_millis(500);

const BUSY: AgentCounts = AgentCounts {
    agents: 2,
    max_agents: 8,
    busy_agents: 1,
};

fn tid(tenant: &str) -> TenantId {
    TenantId::new(tenant).unwrap()
}

async fn open_owned(
    pool: &PgPool,
    tenant: &str,
    process: &str,
    ttl: Duration,
) -> (Store, TenantLease) {
    Store::open_postgres_owned_as_process(
        pool.clone(),
        tid(tenant),
        PostgresOptions::default(),
        process,
        process,
        ttl,
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .expect("claim the tenant")
}

async fn open_request(pool: &PgPool, tenant: &str, process: &str) -> Store {
    Store::open_postgres_request_as_process(
        pool.clone(),
        tid(tenant),
        PostgresOptions::default(),
        process,
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant for requests")
}

/// Wait until the tenant lease has expired by the database clock.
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

/// The row's `busy_agents` and lease token, read as the admin.
async fn row(admin: &PgPool, tenant: &str) -> Option<(i64, i64)> {
    sqlx::query_as("SELECT busy_agents, token FROM tenant_agent_counts WHERE tenant_id = $1")
        .bind(tenant)
        .fetch_optional(admin)
        .await
        .expect("read the counts row")
}

/// The owner's counts reach a replica's request handle; the replica
/// cannot write them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_owner_publishes_and_a_replica_reads_but_cannot_write() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "agent-counts-publish";
    let (owner, _lease) = open_owned(&db.app, tenant, "orch-a", LONG).await;
    let replica = open_request(&db.app, tenant, "orch-b").await;
    assert_eq!(
        replica.owner_agent_counts().await.unwrap(),
        None,
        "nothing published yet"
    );

    assert!(owner.publish_agent_counts(BUSY, LONG).await.unwrap());
    assert_eq!(replica.owner_agent_counts().await.unwrap(), Some(BUSY));
    let idle = AgentCounts {
        busy_agents: 0,
        ..BUSY
    };
    assert!(owner.publish_agent_counts(idle, LONG).await.unwrap());
    assert_eq!(
        replica.owner_agent_counts().await.unwrap(),
        Some(idle),
        "the latest write wins"
    );

    let refused = replica.publish_agent_counts(BUSY, LONG).await;
    assert!(matches!(refused, Err(Error::NotOwner(_))), "{refused:?}");
    assert_eq!(
        row(&db.admin, tenant).await.map(|r| r.0),
        Some(0),
        "the replica wrote nothing"
    );
}

/// Counts past their freshness are not reported, though the lease is live.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_counts_are_not_reported() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "agent-counts-stale";
    let (owner, _lease) = open_owned(&db.app, tenant, "orch-a", LONG).await;
    let replica = open_request(&db.app, tenant, "orch-b").await;
    assert!(owner.publish_agent_counts(BUSY, LONG).await.unwrap());
    sqlx::query(
        "UPDATE tenant_agent_counts SET expires_at = clock_timestamp() - interval '1 millisecond' \
         WHERE tenant_id = $1",
    )
    .bind(tenant)
    .execute(&db.admin)
    .await
    .unwrap();
    assert_eq!(replica.owner_agent_counts().await.unwrap(), None);
}

/// After a takeover, the old owner's counts are not reported (they were
/// written under the old lease) before the successor publishes, and the
/// fenced old owner's late write is refused, leaving the successor's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fenced_old_owners_late_write_is_refused() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "agent-counts-takeover";
    let (old, _old_lease) = open_owned(&db.app, tenant, "orch-a", SHORT_TTL).await;
    let replica = open_request(&db.app, tenant, "orch-c").await;
    assert!(old.publish_agent_counts(BUSY, LONG).await.unwrap());
    wait_for_expiry(&db.admin, tenant).await;
    let (new, _new_lease) = open_owned(&db.app, tenant, "orch-b", LONG).await;
    assert_eq!(
        replica.owner_agent_counts().await.unwrap(),
        None,
        "counts of a lease that is no longer the tenant's are not reported"
    );

    let idle = AgentCounts {
        busy_agents: 0,
        ..BUSY
    };
    assert!(new.publish_agent_counts(idle, LONG).await.unwrap());
    let successor = row(&db.admin, tenant).await.expect("the successor's row");

    let late = old.publish_agent_counts(BUSY, LONG).await;
    assert!(matches!(late, Err(Error::NotOwner(_))), "{late:?}");
    assert_eq!(
        row(&db.admin, tenant).await,
        Some(successor),
        "the late write changed nothing"
    );
    assert_eq!(replica.owner_agent_counts().await.unwrap(), Some(idle));
}

/// A released lease (a clean stop) ends its counts at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_released_lease_ends_its_counts() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "agent-counts-release";
    let (owner, lease) = open_owned(&db.app, tenant, "orch-a", LONG).await;
    let replica = open_request(&db.app, tenant, "orch-b").await;
    assert!(owner.publish_agent_counts(BUSY, LONG).await.unwrap());
    sqlx::query(
        "UPDATE lease SET holder = NULL, lease_id = NULL \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(tenant)
    .execute(&db.admin)
    .await
    .unwrap();
    drop(lease);
    assert_eq!(replica.owner_agent_counts().await.unwrap(), None);
}

/// `SQLite` (the desktop daemon) has no replicas: publishing writes nothing
/// and the read finds nothing.
#[tokio::test]
async fn sqlite_publishes_nothing() {
    let (store, _dir) = sqlite_store().await;
    assert!(!store.publish_agent_counts(BUSY, LONG).await.unwrap());
    assert_eq!(store.owner_agent_counts().await.unwrap(), None);
}
