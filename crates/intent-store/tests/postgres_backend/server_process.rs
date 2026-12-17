//! Cluster-scoped `server_process` registry and two-step holder lookup:
//! - Each `intentd-server` process registers its internal address with a
//!   database-clock heartbeat TTL, renews it, and deregisters on clean stop.
//! - Looking up a tenant's live holder resolves `tenant_id -> instance_id`
//!   (tenant shard) and then `instance_id -> server_process` (default shard
//!   group) in two separate queries, with no cross-shard JOIN.
//! - A stopped, expired, or superseded process is never returned.

use std::time::Duration;

use intent_store::postgres::{
    deregister_server_process, live_server_process, live_tenant_holder_process,
    register_server_process, renew_server_process, PgPool, PostgresOptions, ServerProcessInfo,
    ServerProcessKeeper, TenantId, TenantLease, ROUTER_PROTOCOL_VERSION,
};
use intent_store::{Error, OrchestratorOnly, Store};
use intentd_test_support::test_timeout;

use crate::harness::test_db;

const LONG: Duration = Duration::from_secs(600);
const SHORT_TTL: Duration = Duration::from_millis(500);

fn tid(tenant: &str) -> TenantId {
    TenantId::new(tenant).unwrap()
}

async fn open_owned(
    pool: &PgPool,
    tenant: &str,
    instance: &str,
    ttl: Duration,
) -> (Store, TenantLease) {
    Store::open_postgres_owned_as_process(
        pool.clone(),
        tid(tenant),
        PostgresOptions::default(),
        instance,
        instance,
        ttl,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("claim the tenant")
}

async fn wait_for_process_expiry(admin: &PgPool, instance_id: &str) {
    tokio::time::timeout(test_timeout(Duration::from_secs(30)), async {
        loop {
            let expired: Option<bool> = sqlx::query_scalar(
                "SELECT expires_at <= clock_timestamp() FROM server_process \
                 WHERE instance_id = $1",
            )
            .bind(instance_id)
            .fetch_optional(admin)
            .await
            .expect("read server_process expiry");
            if expired != Some(false) {
                return;
            }
            // timing-guard: poll interval while waiting for the heartbeat to expire by the database clock
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("server_process heartbeat expires");
}

async fn wait_for_lease_expiry(admin: &PgPool, tenant: &str) {
    tokio::time::timeout(test_timeout(Duration::from_secs(30)), async {
        loop {
            let expired: bool = sqlx::query_scalar(
                "SELECT expires_at <= clock_timestamp() FROM lease \
                 WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
            )
            .bind(tenant)
            .fetch_one(admin)
            .await
            .expect("read tenant lease expiry");
            if expired {
                return;
            }
            // timing-guard: poll interval while waiting for the tenant lease to expire by the database clock
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("tenant lease expires");
}

/// Core R1 contract: a stopped, expired, or superseded process is never
/// returned, and a takeover returns the new holder's address.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopped_or_expired_process_is_not_returned_and_takeover_updates_holder_addr() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "registry-lifecycle";

    // Unclaimed tenant has no holder.
    assert_eq!(
        live_tenant_holder_process(&db.app, tid(tenant))
            .await
            .unwrap(),
        None
    );

    // Claim tenant as srv-a before registering its process row -> still None.
    let (owner_a, lease_a) = open_owned(&db.app, tenant, "srv-a", LONG).await;
    assert_eq!(
        live_tenant_holder_process(&db.app, tid(tenant))
            .await
            .unwrap(),
        None,
        "a lease holder without a server_process row must return None"
    );

    // Register srv-a -> two-step lookup returns srv-a's metadata.
    let reg_a = register_server_process(
        &db.app,
        "srv-a",
        "10.0.0.1:5191",
        ROUTER_PROTOCOL_VERSION,
        "aaaa111",
        LONG,
    )
    .await
    .expect("register srv-a");
    let expected_a = ServerProcessInfo {
        instance_id: "srv-a".into(),
        internal_addr: "10.0.0.1:5191".into(),
        router_protocol_version: ROUTER_PROTOCOL_VERSION,
        build_commit: "aaaa111".into(),
    };
    assert_eq!(
        live_server_process(&db.app, "srv-a").await.unwrap(),
        Some(expected_a.clone())
    );
    assert_eq!(
        live_tenant_holder_process(&db.app, tid(tenant))
            .await
            .unwrap(),
        Some(expected_a)
    );

    // Clean stop (deregister) -> never returned.
    assert!(deregister_server_process(&db.app, &reg_a).await.unwrap());
    assert!(
        !deregister_server_process(&db.app, &reg_a).await.unwrap(),
        "second deregister is a no-op"
    );
    assert_eq!(live_server_process(&db.app, "srv-a").await.unwrap(), None);
    assert_eq!(
        live_tenant_holder_process(&db.app, tid(tenant))
            .await
            .unwrap(),
        None,
        "a stopped process must never be returned"
    );

    // Re-register with a short TTL and let it expire by the DB clock -> never returned.
    let _expiring = register_server_process(
        &db.app,
        "srv-a",
        "10.0.0.1:5191",
        ROUTER_PROTOCOL_VERSION,
        "aaaa111",
        SHORT_TTL,
    )
    .await
    .expect("register expiring srv-a");
    wait_for_process_expiry(&db.admin, "srv-a").await;
    assert_eq!(
        live_server_process(&db.app, "srv-a").await.unwrap(),
        None,
        "an expired process must never be returned"
    );
    assert_eq!(
        live_tenant_holder_process(&db.app, tid(tenant))
            .await
            .unwrap(),
        None,
        "an expired holder process must never be returned"
    );

    // Re-register srv-a as live, then release srv-a's tenant lease and let srv-b take over.
    let _live_a = register_server_process(
        &db.app,
        "srv-a",
        "10.0.0.1:5191",
        ROUTER_PROTOCOL_VERSION,
        "aaaa111",
        LONG,
    )
    .await
    .expect("re-register srv-a");
    owner_a
        .tenant_fence()
        .expect("fence")
        .fire("handoff to srv-b");
    assert!(owner_a.release_tenant_lease(lease_a.epoch).await.unwrap());

    // Released lease -> srv-a is still in server_process, but tenant has no live holder.
    assert_eq!(
        live_tenant_holder_process(&db.app, tid(tenant))
            .await
            .unwrap(),
        None,
        "released lease must not return the old holder even while its process row is live"
    );

    // srv-b takes over the tenant lease before registering its own process row -> None, never srv-a.
    let (_owner_b, _lease_b) = open_owned(&db.app, tenant, "srv-b", LONG).await;
    assert_eq!(
        live_tenant_holder_process(&db.app, tid(tenant))
            .await
            .unwrap(),
        None,
        "takeover to an unregistered holder must return None, never the old holder"
    );

    // srv-b registers -> lookup returns srv-b's address.
    let _reg_b = register_server_process(
        &db.app,
        "srv-b",
        "10.0.0.2:5191",
        ROUTER_PROTOCOL_VERSION,
        "bbbb222",
        LONG,
    )
    .await
    .expect("register srv-b");
    assert_eq!(
        live_tenant_holder_process(&db.app, tid(tenant))
            .await
            .unwrap(),
        Some(ServerProcessInfo {
            instance_id: "srv-b".into(),
            internal_addr: "10.0.0.2:5191".into(),
            router_protocol_version: ROUTER_PROTOCOL_VERSION,
            build_commit: "bbbb222".into(),
        })
    );
}

/// If a tenant's lease expires while its old holder's process row is still
/// heartbeating, the tenant lookup must return None.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_tenant_lease_never_returns_live_process_row() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "registry-expired-lease";
    let (_owner, _lease) = open_owned(&db.app, tenant, "srv-a", SHORT_TTL).await;
    let _reg = register_server_process(
        &db.app,
        "srv-a",
        "10.0.0.1:5191",
        ROUTER_PROTOCOL_VERSION,
        "aaaa111",
        LONG,
    )
    .await
    .expect("register srv-a");
    wait_for_lease_expiry(&db.admin, tenant).await;

    assert!(
        live_server_process(&db.app, "srv-a")
            .await
            .unwrap()
            .is_some(),
        "process row itself is still live"
    );
    assert_eq!(
        live_tenant_holder_process(&db.app, tid(tenant))
            .await
            .unwrap(),
        None,
        "expired tenant lease must never return a holder"
    );
}

/// A superseded registration for the same `instance_id` cannot renew or
/// deregister the newer process's row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn superseded_instance_cannot_renew_or_deregister_its_successor() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let old = register_server_process(
        &db.app,
        "srv-same",
        "10.0.0.1:5191",
        ROUTER_PROTOCOL_VERSION,
        "old1111",
        LONG,
    )
    .await
    .expect("register old");
    let new = register_server_process(
        &db.app,
        "srv-same",
        "10.0.0.2:5192",
        ROUTER_PROTOCOL_VERSION,
        "new2222",
        LONG,
    )
    .await
    .expect("register new");

    let expected_new = ServerProcessInfo {
        instance_id: "srv-same".into(),
        internal_addr: "10.0.0.2:5192".into(),
        router_protocol_version: ROUTER_PROTOCOL_VERSION,
        build_commit: "new2222".into(),
    };
    assert_eq!(
        live_server_process(&db.app, "srv-same").await.unwrap(),
        Some(expected_new.clone())
    );

    // Old registration cannot renew or delete the successor.
    assert_eq!(
        renew_server_process(&db.app, &old, LONG).await.unwrap(),
        None,
        "superseded registration must not renew"
    );
    assert!(
        !deregister_server_process(&db.app, &old).await.unwrap(),
        "superseded registration must not deregister its successor"
    );
    assert_eq!(
        live_server_process(&db.app, "srv-same").await.unwrap(),
        Some(expected_new)
    );

    // Current registration can renew and deregister cleanly.
    assert!(renew_server_process(&db.app, &new, LONG)
        .await
        .unwrap()
        .is_some());

    // In-place restart reusing both the same instance_id and the same internal_addr:
    // monotonic started_at must still prevent the superseded handle from renewing or deleting.
    let restarted = register_server_process(
        &db.app,
        "srv-same",
        "10.0.0.2:5192",
        ROUTER_PROTOCOL_VERSION,
        "new3333",
        LONG,
    )
    .await
    .expect("re-register same instance_id and internal_addr");
    assert_eq!(
        renew_server_process(&db.app, &new, LONG).await.unwrap(),
        None,
        "same-addr superseded registration must not renew"
    );
    assert!(
        !deregister_server_process(&db.app, &new).await.unwrap(),
        "same-addr superseded registration must not deregister"
    );
    assert_eq!(
        live_server_process(&db.app, "srv-same").await.unwrap(),
        Some(ServerProcessInfo {
            instance_id: "srv-same".into(),
            internal_addr: "10.0.0.2:5192".into(),
            router_protocol_version: ROUTER_PROTOCOL_VERSION,
            build_commit: "new3333".into(),
        })
    );

    assert!(deregister_server_process(&db.app, &restarted)
        .await
        .unwrap());
    assert_eq!(
        live_server_process(&db.app, "srv-same").await.unwrap(),
        None
    );
}

/// `ServerProcessKeeper` renews a short-TTL row past its initial expiry and
/// deletes it on `deregister`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keeper_renews_heartbeat_and_deregisters_on_stop() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let ttl = Duration::from_millis(1500);
    let interval = Duration::from_millis(250);
    let keeper = ServerProcessKeeper::register_and_spawn(
        db.app.clone(),
        "srv-keeper",
        "10.0.0.9:5191",
        ROUTER_PROTOCOL_VERSION,
        "keep123",
        ttl,
        interval,
    )
    .await
    .expect("register and spawn keeper");

    // Sleep past the initial TTL so multiple renewals must succeed.
    // timing-guard: real-clock wait to prove the keeper renews past the initial database-clock TTL
    tokio::time::sleep(Duration::from_millis(1800)).await;
    assert_eq!(
        live_server_process(&db.app, "srv-keeper").await.unwrap(),
        Some(ServerProcessInfo {
            instance_id: "srv-keeper".into(),
            internal_addr: "10.0.0.9:5191".into(),
            router_protocol_version: ROUTER_PROTOCOL_VERSION,
            build_commit: "keep123".into(),
        })
    );

    assert!(keeper.deregister().await.unwrap());
    assert_eq!(
        live_server_process(&db.app, "srv-keeper").await.unwrap(),
        None
    );
}

/// Input validation rejects empty/invalid fields before touching the database.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_rejects_invalid_inputs() {
    let Some(db) = test_db(false).await else {
        return;
    };
    assert!(matches!(
        register_server_process(&db.app, "", "10.0.0.1:5191", 1, "abc", LONG).await,
        Err(Error::InvalidParams(_))
    ));
    assert!(matches!(
        register_server_process(&db.app, "srv", "", 1, "abc", LONG).await,
        Err(Error::InvalidParams(_))
    ));
    assert!(matches!(
        register_server_process(&db.app, "srv", "10.0.0.1:5191", 0, "abc", LONG).await,
        Err(Error::InvalidParams(_))
    ));
    assert!(matches!(
        register_server_process(&db.app, "srv", "10.0.0.1:5191", 1, "abc", Duration::ZERO).await,
        Err(Error::InvalidParams(_))
    ));
}

/// P5: spread mode lists every live, protocol-compatible process with its
/// NATS and forwarding state; an expired row (a crashed process's stale
/// `nats_healthy = true`) and an incompatible one are never listed, and the
/// `/ready` predicate only counts other live, healthy processes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_server_processes_report_nats_and_forwarding_and_skip_expired_rows() {
    use intent_store::postgres::{
        live_server_processes, other_nats_healthy_process_exists,
        register_server_process_advertising, set_server_process_nats_healthy, ServerProcessAdvert,
    };

    let Some(db) = test_db(false).await else {
        return;
    };
    let advert = |nats_healthy, forwarding| ServerProcessAdvert {
        nats_healthy,
        forwarding,
    };
    let reg_a = register_server_process_advertising(
        &db.app,
        "srv-a",
        "10.0.0.1:1",
        ROUTER_PROTOCOL_VERSION,
        "c",
        LONG,
        advert(true, true),
    )
    .await
    .unwrap();
    // Older code: the column defaults (healthy, no forwarding).
    register_server_process(
        &db.app,
        "srv-b",
        "10.0.0.2:1",
        ROUTER_PROTOCOL_VERSION,
        "c",
        LONG,
    )
    .await
    .unwrap();
    register_server_process_advertising(
        &db.app,
        "srv-v2",
        "10.0.0.3:1",
        ROUTER_PROTOCOL_VERSION + 1,
        "c",
        LONG,
        advert(true, true),
    )
    .await
    .unwrap();
    register_server_process_advertising(
        &db.app,
        "srv-crashed",
        "10.0.0.4:1",
        ROUTER_PROTOCOL_VERSION,
        "c",
        SHORT_TTL,
        advert(true, true),
    )
    .await
    .unwrap();
    wait_for_process_expiry(&db.admin, "srv-crashed").await;

    let listed = live_server_processes(&db.app, ROUTER_PROTOCOL_VERSION)
        .await
        .unwrap();
    let summary: Vec<(&str, bool, bool)> = listed
        .iter()
        .map(|c| (c.info.instance_id.as_str(), c.nats_healthy, c.forwarding))
        .collect();
    assert_eq!(summary, [("srv-a", true, true), ("srv-b", true, false)]);

    // srv-a loses NATS: listed unhealthy; srv-a's /ready predicate sees
    // healthy srv-b, srv-b's sees no other healthy process.
    assert!(set_server_process_nats_healthy(&db.app, &reg_a, false)
        .await
        .unwrap());
    let listed = live_server_processes(&db.app, ROUTER_PROTOCOL_VERSION)
        .await
        .unwrap();
    assert!(!listed[0].nats_healthy);
    assert!(
        other_nats_healthy_process_exists(&db.app, "srv-a", ROUTER_PROTOCOL_VERSION)
            .await
            .unwrap()
    );
    assert!(
        !other_nats_healthy_process_exists(&db.app, "srv-b", ROUTER_PROTOCOL_VERSION)
            .await
            .unwrap(),
        "an unhealthy, an incompatible and an expired process do not count"
    );

    // A re-registration replaces both flags.
    register_server_process(
        &db.app,
        "srv-a",
        "10.0.0.1:1",
        ROUTER_PROTOCOL_VERSION,
        "c",
        LONG,
    )
    .await
    .unwrap();
    let listed = live_server_processes(&db.app, ROUTER_PROTOCOL_VERSION)
        .await
        .unwrap();
    assert_eq!(
        (listed[0].nats_healthy, listed[0].forwarding),
        (true, false)
    );
    assert!(
        !set_server_process_nats_healthy(&db.app, &reg_a, false)
            .await
            .unwrap(),
        "a superseded registration cannot write the new row's state"
    );
}

/// P5: the keeper records each NATS transition at once (not only on the
/// next heartbeat) and advertises forwarding.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keeper_records_nats_transitions_at_once() {
    use intent_store::postgres::live_server_processes;

    let Some(db) = test_db(false).await else {
        return;
    };
    let (tx, rx) = tokio::sync::watch::channel(false);
    let keeper = ServerProcessKeeper::register_and_spawn_with_health(
        db.app.clone(),
        "srv-k",
        "10.0.0.9:1",
        ROUTER_PROTOCOL_VERSION,
        "c",
        LONG,
        // A heartbeat far beyond the test: only transitions write.
        Duration::from_secs(300),
        true,
        Some(rx),
    )
    .await
    .unwrap();
    let state = || async {
        let listed = live_server_processes(&db.app, ROUTER_PROTOCOL_VERSION)
            .await
            .unwrap();
        (listed[0].nats_healthy, listed[0].forwarding)
    };
    assert_eq!(
        state().await,
        (false, true),
        "registered with the link's state"
    );
    for want in [true, false, true] {
        tx.send_replace(want);
        tokio::time::timeout(test_timeout(Duration::from_secs(10)), async {
            while state().await.0 != want {
                // timing-guard: poll interval while the keeper records the transition
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("keeper records nats_healthy={want}"));
    }
    assert!(keeper.deregister().await.unwrap());
}

/// P5: once the NATS link is gone (its sender dropped), heartbeats keep
/// recording its last state instead of reporting it healthy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keeper_keeps_the_last_nats_state_after_the_link_closes() {
    use intent_store::postgres::live_server_processes;

    let Some(db) = test_db(false).await else {
        return;
    };
    let (tx, rx) = tokio::sync::watch::channel(true);
    let keeper = ServerProcessKeeper::register_and_spawn_with_health(
        db.app.clone(),
        "srv-closed",
        "10.0.0.10:1",
        ROUTER_PROTOCOL_VERSION,
        "c",
        LONG,
        Duration::from_millis(100),
        false,
        Some(rx),
    )
    .await
    .unwrap();
    let healthy = || async {
        live_server_processes(&db.app, ROUTER_PROTOCOL_VERSION)
            .await
            .unwrap()[0]
            .nats_healthy
    };
    let expires_ms = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT (extract(epoch FROM expires_at) * 1000)::bigint FROM server_process \
             WHERE instance_id = 'srv-closed'",
        )
        .fetch_one(&db.admin)
        .await
        .unwrap()
    };
    tx.send_replace(false);
    tokio::time::timeout(test_timeout(Duration::from_secs(10)), async {
        while healthy().await {
            // timing-guard: poll interval while the keeper records the transition
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("keeper records the disconnect");
    drop(tx);
    // Two heartbeats after the link closed.
    for _ in 0..2 {
        let before = expires_ms().await;
        tokio::time::timeout(test_timeout(Duration::from_secs(10)), async {
            while expires_ms().await <= before {
                // timing-guard: poll interval while the heartbeat renews the row
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("heartbeat renews the row");
    }
    assert!(!healthy().await, "a closed link keeps its last state");
    assert!(keeper.deregister().await.unwrap());
}
