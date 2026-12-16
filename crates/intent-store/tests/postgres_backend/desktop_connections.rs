//! Cluster desktop connection registry (`desktop_connection`): schema, upsert,
//! batched renewal, expiry, per-instance deletion, and tenant isolation tests.

use std::time::Duration;

use intent_store::postgres::{DesktopConnectionUpsert, DESKTOP_CONNECTION_TTL};
use serde_json::json;

use crate::harness::{open_as_process, trapped_db, TestDb};

fn sample_upsert(
    epoch: &str,
    client_id: &str,
    principal_id: &str,
    host_role: &str,
    instance_id: &str,
    device_name: Option<&str>,
    hello_seq: i64,
) -> DesktopConnectionUpsert {
    DesktopConnectionUpsert {
        connection_epoch: epoch.to_owned(),
        client_id: client_id.to_owned(),
        principal_id: principal_id.to_owned(),
        host_role: host_role.to_owned(),
        instance_id: instance_id.to_owned(),
        device_name: device_name.map(str::to_owned),
        capabilities_json: json!({ "browserExec": true, "desktopControl": 1 }),
        hello_seq,
    }
}

async fn age_desktop_connections(db: &TestDb, tenant: &str, instance_id: &str, by: Duration) {
    sqlx::query(
        "UPDATE desktop_connection \
         SET expires_at = clock_timestamp() - $3::bigint * interval '1 millisecond' \
         WHERE tenant_id = $1 AND instance_id = $2",
    )
    .bind(tenant)
    .bind(instance_id)
    .bind(i64::try_from(by.as_millis()).unwrap())
    .execute(&db.admin)
    .await
    .expect("age desktop connections");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desktop_connection_table_exists_and_tracks_live_rows() {
    let Some(db) = trapped_db().await else { return };
    let tenant = "desktop-conn-lifecycle";
    let replica = open_as_process(&db, tenant, "replica-1").await;
    let holder = open_as_process(&db, tenant, "holder-1").await;

    let row1 = sample_upsert(
        "epoch-1",
        "client-a",
        "principal-owner",
        "owner",
        "replica-1",
        Some("MacBook Pro"),
        1,
    );
    let row2 = sample_upsert(
        "epoch-2",
        "client-b",
        "principal-member",
        "member",
        "replica-1",
        Some("Linux Desktop"),
        2,
    );

    replica
        .upsert_desktop_connection(&row1, DESKTOP_CONNECTION_TTL)
        .await
        .expect("upsert row1");
    replica
        .upsert_desktop_connection(&row2, DESKTOP_CONNECTION_TTL)
        .await
        .expect("upsert row2");

    // Holder reads both live rows in order.
    let live = holder
        .list_live_desktop_connections()
        .await
        .expect("list live");
    assert_eq!(live.len(), 2);
    assert_eq!(live[0].connection_epoch, "epoch-1");
    assert_eq!(live[0].device_name.as_deref(), Some("MacBook Pro"));
    assert_eq!(live[1].connection_epoch, "epoch-2");
    assert_eq!(live[1].host_role, "member");

    // Upsert on conflict updates device_name and hello_seq.
    let mut updated_row1 = row1.clone();
    updated_row1.device_name = Some("MacBook Pro Renamed".to_owned());
    updated_row1.hello_seq = 5;
    replica
        .upsert_desktop_connection(&updated_row1, DESKTOP_CONNECTION_TTL)
        .await
        .expect("upsert conflict");
    let live = holder
        .list_live_desktop_connections()
        .await
        .expect("list live after update");
    let r1 = live
        .iter()
        .find(|r| r.connection_epoch == "epoch-1")
        .expect("epoch-1 present");
    assert_eq!(r1.device_name.as_deref(), Some("MacBook Pro Renamed"));
    assert_eq!(r1.hello_seq, 5);

    // Batched renewal only renews rows owned by the given instance_id.
    let renewed = replica
        .renew_desktop_connections(
            "replica-1",
            &["epoch-1".to_owned(), "epoch-2".to_owned()],
            DESKTOP_CONNECTION_TTL,
        )
        .await
        .expect("batch renew");
    assert_eq!(renewed, 2);

    let wrong_instance_renewed = holder
        .renew_desktop_connections(
            "other-instance",
            &["epoch-1".to_owned()],
            DESKTOP_CONNECTION_TTL,
        )
        .await
        .expect("wrong instance renew");
    assert_eq!(wrong_instance_renewed, 0);

    // Single delete respects instance_id ownership.
    assert!(!holder
        .delete_desktop_connection("other-instance", "epoch-1")
        .await
        .expect("delete wrong instance"));
    assert!(replica
        .delete_desktop_connection("replica-1", "epoch-1")
        .await
        .expect("delete epoch-1"));
    let live = holder
        .list_live_desktop_connections()
        .await
        .expect("list live after delete");
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].connection_epoch, "epoch-2");

    // Expired rows are excluded by clock_timestamp().
    age_desktop_connections(&db, tenant, "replica-1", Duration::from_secs(60)).await;
    let live = holder
        .list_live_desktop_connections()
        .await
        .expect("list live after expiry");
    assert!(live.is_empty());

    // Delete all for instance cleans up remaining rows.
    replica
        .upsert_desktop_connection(&row1, DESKTOP_CONNECTION_TTL)
        .await
        .expect("re-upsert row1");
    let deleted = replica
        .delete_desktop_connections_for_instance("replica-1")
        .await
        .expect("delete for instance");
    assert!(deleted >= 1);
    assert!(holder
        .list_live_desktop_connections()
        .await
        .expect("list empty")
        .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desktop_connection_rows_are_tenant_isolated() {
    let Some(db) = trapped_db().await else { return };
    let tenant_a = open_as_process(&db, "desktop-iso-a", "replica-1").await;
    let tenant_b = open_as_process(&db, "desktop-iso-b", "replica-1").await;

    let row = sample_upsert(
        "shared-epoch",
        "client-a",
        "principal-a",
        "owner",
        "replica-1",
        Some("Tenant A Desktop"),
        1,
    );
    tenant_a
        .upsert_desktop_connection(&row, DESKTOP_CONNECTION_TTL)
        .await
        .expect("upsert tenant A");

    assert!(tenant_b
        .list_live_desktop_connections()
        .await
        .expect("list tenant B")
        .is_empty());
    assert!(!tenant_b
        .delete_desktop_connection("replica-1", "shared-epoch")
        .await
        .expect("delete from tenant B"));
    assert_eq!(
        tenant_a
            .list_live_desktop_connections()
            .await
            .expect("list tenant A")
            .len(),
        1
    );
}
