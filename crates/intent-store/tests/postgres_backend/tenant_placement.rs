//! Dynamic tenant placement (cluster-scoped, Neki's default shard group):
//! - `tenant_placement` lists the tenants servers place at runtime, with
//!   their kind, status and a holder hint aged on the database clock.
//! - `server_process` rows of dynamic servers carry their capacity, load and
//!   draining flag; a static server (no capacity) is never a placement
//!   candidate.

use std::time::Duration;

use intent_store::postgres::{
    add_tenant_placement, clear_holder_hint, deregister_server_process, live_placement_processes,
    record_holder_hints, register_server_process, set_server_process_placement,
    set_tenant_placement_status, tenant_placement, tenant_placements, PlacementKind, PlacementLoad,
    PlacementStatus, TenantId, ROUTER_PROTOCOL_VERSION,
};

use crate::harness::test_db;

const LONG: Duration = Duration::from_secs(600);

fn tid(tenant: &str) -> TenantId {
    TenantId::new(tenant).unwrap()
}

#[tokio::test]
async fn a_placement_row_is_added_once_and_listed_active_without_a_holder() {
    let Some(db) = test_db(false).await else {
        return;
    };
    assert!(
        add_tenant_placement(&db.app, &tid("t-a"), PlacementKind::Cloud)
            .await
            .unwrap()
    );
    assert!(
        !add_tenant_placement(&db.app, &tid("t-a"), PlacementKind::Static)
            .await
            .unwrap(),
        "a retried provision keeps the first row"
    );
    add_tenant_placement(&db.app, &tid("t-b"), PlacementKind::Static)
        .await
        .unwrap();

    let rows = tenant_placements(&db.app).await.unwrap();
    let names: Vec<&str> = rows.iter().map(|r| r.tenant.as_str()).collect();
    assert_eq!(names, ["t-a", "t-b"]);
    assert_eq!(rows[0].kind, PlacementKind::Cloud);
    assert_eq!(rows[1].kind, PlacementKind::Static);
    assert!(rows.iter().all(|r| r.status == PlacementStatus::Active));
    assert!(rows
        .iter()
        .all(|r| r.holder_hint.is_none() && r.hint_age.is_none()));

    let one = tenant_placement(&db.app, &tid("t-a")).await.unwrap();
    assert_eq!(one.map(|r| r.kind), Some(PlacementKind::Cloud));
    assert!(tenant_placement(&db.app, &tid("missing"))
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn holder_hints_are_recorded_and_only_their_holder_clears_them() {
    let Some(db) = test_db(false).await else {
        return;
    };
    for tenant in ["t-a", "t-b", "t-c"] {
        add_tenant_placement(&db.app, &tid(tenant), PlacementKind::Cloud)
            .await
            .unwrap();
    }
    let hinted = record_holder_hints(&db.app, "proc-1", &["t-a".to_owned(), "t-b".to_owned()])
        .await
        .unwrap();
    assert_eq!(hinted, 2);

    let rows = tenant_placements(&db.app).await.unwrap();
    let hint = |t: &str| rows.iter().find(|r| r.tenant == t).unwrap().clone();
    assert_eq!(hint("t-a").holder_hint.as_deref(), Some("proc-1"));
    assert!(
        hint("t-a").hint_age.unwrap() < Duration::from_secs(10),
        "aged on the database clock from the write"
    );
    assert!(hint("t-c").holder_hint.is_none());

    assert!(
        !clear_holder_hint(&db.app, "proc-2", &tid("t-a"))
            .await
            .unwrap(),
        "another process never clears a hint it does not hold"
    );
    assert!(clear_holder_hint(&db.app, "proc-1", &tid("t-a"))
        .await
        .unwrap());
    let a = tenant_placement(&db.app, &tid("t-a"))
        .await
        .unwrap()
        .unwrap();
    assert!(a.holder_hint.is_none() && a.hint_age.is_none());
}

#[tokio::test]
async fn suspend_and_delete_move_the_status_of_an_existing_row_only() {
    let Some(db) = test_db(false).await else {
        return;
    };
    add_tenant_placement(&db.app, &tid("t-a"), PlacementKind::Cloud)
        .await
        .unwrap();
    assert!(
        set_tenant_placement_status(&db.app, &tid("t-a"), PlacementStatus::Suspended)
            .await
            .unwrap()
    );
    let a = tenant_placement(&db.app, &tid("t-a"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.status, PlacementStatus::Suspended);
    assert!(
        set_tenant_placement_status(&db.app, &tid("t-a"), PlacementStatus::Deleted)
            .await
            .unwrap()
    );
    assert!(
        !set_tenant_placement_status(&db.app, &tid("missing"), PlacementStatus::Active)
            .await
            .unwrap()
    );
}

/// A suspended tenant can be resumed; a deleted one stays deleted, whoever
/// writes the row (the schema's status guard).
#[tokio::test]
async fn a_suspended_placement_resumes_and_a_deleted_one_is_final() {
    let Some(db) = test_db(false).await else {
        return;
    };
    add_tenant_placement(&db.app, &tid("t-a"), PlacementKind::Cloud)
        .await
        .unwrap();
    for status in [PlacementStatus::Suspended, PlacementStatus::Active] {
        assert!(set_tenant_placement_status(&db.app, &tid("t-a"), status)
            .await
            .unwrap());
        let a = tenant_placement(&db.app, &tid("t-a"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(a.status, status);
    }
    assert!(
        set_tenant_placement_status(&db.app, &tid("t-a"), PlacementStatus::Deleted)
            .await
            .unwrap()
    );
    for status in [
        PlacementStatus::Active,
        PlacementStatus::Suspended,
        PlacementStatus::Deleted,
    ] {
        assert!(
            !set_tenant_placement_status(&db.app, &tid("t-a"), status)
                .await
                .unwrap(),
            "a deleted placement moved to {status:?}"
        );
    }
    for reopen in ["active", "suspended"] {
        let refused = sqlx::query("UPDATE tenant_placement SET status = $1 WHERE tenant = 't-a'")
            .bind(reopen)
            .execute(&db.admin)
            .await;
        assert!(refused.is_err(), "a deleted placement was set {reopen}");
    }
    let a = tenant_placement(&db.app, &tid("t-a"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.status, PlacementStatus::Deleted);
}

#[tokio::test]
async fn only_live_dynamic_processes_are_placement_candidates() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let dynamic = register_server_process(
        &db.app,
        "dyn-1",
        "10.0.0.1:9443",
        ROUTER_PROTOCOL_VERSION,
        "abc",
        LONG,
    )
    .await
    .unwrap();
    let draining = register_server_process(
        &db.app,
        "dyn-2",
        "10.0.0.2:9443",
        ROUTER_PROTOCOL_VERSION,
        "abc",
        LONG,
    )
    .await
    .unwrap();
    let _static = register_server_process(
        &db.app,
        "static-1",
        "10.0.0.3:9443",
        ROUTER_PROTOCOL_VERSION,
        "abc",
        LONG,
    )
    .await
    .unwrap();
    assert!(set_server_process_placement(
        &db.app,
        &dynamic,
        PlacementLoad {
            max_tenants: 4,
            served_tenants: 1,
            draining: false,
        },
    )
    .await
    .unwrap());
    assert!(set_server_process_placement(
        &db.app,
        &draining,
        PlacementLoad {
            max_tenants: 8,
            served_tenants: 3,
            draining: true,
        },
    )
    .await
    .unwrap());

    let live = live_placement_processes(&db.app, ROUTER_PROTOCOL_VERSION)
        .await
        .unwrap();
    let ids: Vec<&str> = live.iter().map(|p| p.instance_id.as_str()).collect();
    assert_eq!(ids, ["dyn-1", "dyn-2"], "a static server takes no tenants");
    assert_eq!(
        live[0].load,
        PlacementLoad {
            max_tenants: 4,
            served_tenants: 1,
            draining: false
        }
    );
    assert!(live[1].load.draining);

    assert!(deregister_server_process(&db.app, &draining).await.unwrap());
    assert!(
        !set_server_process_placement(
            &db.app,
            &draining,
            PlacementLoad {
                max_tenants: 8,
                served_tenants: 0,
                draining: true,
            },
        )
        .await
        .unwrap(),
        "a stopped registration records nothing"
    );
    let live = live_placement_processes(&db.app, ROUTER_PROTOCOL_VERSION)
        .await
        .unwrap();
    assert_eq!(live.len(), 1);
}
