//! Provisioning a cloud tenant (`provision_tenant`): the account API's one
//! write to the tenant database. It adds the tenant's cloud placement row,
//! then its `tenant_writer` row (which makes `tenant_exists` true, so the
//! router reaches it only once both exist). Every step is idempotent, so a
//! provisioner that died part-way simply runs it again.

use intent_store::postgres::{
    add_tenant_placement, provision_tenant, set_tenant_placement_status, suspend_tenant_placement,
    tenant_exists, tenant_placement, tenant_placements, PlacementKind, PlacementStatus, TenantId,
    PROVISIONER_GRANTS,
};

use crate::harness::test_db;

fn tid(tenant: &str) -> TenantId {
    TenantId::new(tenant).unwrap()
}

async fn writer_rows(db: &crate::harness::TestDb, tenant: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM tenant_writer WHERE tenant_id = $1")
        .bind(tenant)
        .fetch_one(&db.admin)
        .await
        .unwrap()
}

#[tokio::test]
async fn provisioning_seeds_the_writer_and_a_cloud_placement() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = tid("t9k2m4q7x1z3a");
    assert!(!tenant_exists(&db.app, &tenant).await.unwrap());
    provision_tenant(&db.app, &tenant).await.unwrap();
    assert!(tenant_exists(&db.app, &tenant).await.unwrap());
    let row = tenant_placement(&db.app, &tenant).await.unwrap().unwrap();
    assert_eq!(row.kind, PlacementKind::Cloud);
    assert_eq!(row.status, PlacementStatus::Active);
    assert!(row.holder_hint.is_none());
}

#[tokio::test]
async fn a_provisioning_retry_is_idempotent() {
    let Some(db) = test_db(false).await else {
        return;
    };
    // A provisioner that died after the placement row, before the writer.
    let partial = tid("tpartial00001");
    add_tenant_placement(&db.app, &partial, PlacementKind::Cloud)
        .await
        .unwrap();
    provision_tenant(&db.app, &partial).await.unwrap();
    assert!(tenant_exists(&db.app, &partial).await.unwrap());

    // A full provision run again, twice.
    let done = tid("tdone00000001");
    for _ in 0..3 {
        provision_tenant(&db.app, &done).await.unwrap();
    }
    assert_eq!(writer_rows(&db, done.as_str()).await, 1);
    assert_eq!(writer_rows(&db, partial.as_str()).await, 1);
    let rows = tenant_placements(&db.app).await.unwrap();
    let tenants: Vec<&str> = rows.iter().map(|r| r.tenant.as_str()).collect();
    assert_eq!(tenants, [done.as_str(), partial.as_str()]);
    assert!(rows.iter().all(|r| r.kind == PlacementKind::Cloud));
}

#[tokio::test]
async fn provisioning_keeps_a_suspended_placement_suspended() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = tid("tsuspended001");
    provision_tenant(&db.app, &tenant).await.unwrap();
    set_tenant_placement_status(&db.app, &tenant, PlacementStatus::Suspended)
        .await
        .unwrap();
    // A late retry of the first provision must not reopen the tenant.
    provision_tenant(&db.app, &tenant).await.unwrap();
    let row = tenant_placement(&db.app, &tenant).await.unwrap().unwrap();
    assert_eq!(row.status, PlacementStatus::Suspended);
}

#[tokio::test]
async fn the_documented_grants_are_enough_to_provision() {
    let Some(db) = test_db(false).await else {
        return;
    };
    // Roles are cluster-wide and tests run in parallel.
    sqlx::raw_sql(
        "DO $$ BEGIN CREATE ROLE intent_store_test_provisioner NOSUPERUSER NOLOGIN; \
         EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$",
    )
    .execute(&db.admin)
    .await
    .unwrap();
    let grants = PROVISIONER_GRANTS.join(" TO intent_store_test_provisioner; ");
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "GRANT USAGE ON SCHEMA public TO intent_store_test_provisioner; \
         {grants} TO intent_store_test_provisioner;"
    )))
    .execute(&db.admin)
    .await
    .unwrap();
    let narrow = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::raw_sql("SET ROLE intent_store_test_provisioner")
                    .execute(&mut *conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&db.url)
        .await
        .unwrap();
    let tenant = tid("tnarrow000001");
    provision_tenant(&narrow, &tenant).await.unwrap();
    provision_tenant(&narrow, &tenant).await.unwrap();
    assert!(tenant_exists(&db.app, &tenant).await.unwrap());
    // It moves the placement's status when the account API suspends the
    // tenant, and back when it resumes it.
    assert!(
        set_tenant_placement_status(&narrow, &tenant, PlacementStatus::Suspended)
            .await
            .unwrap()
    );
    let row = tenant_placement(&db.app, &tenant).await.unwrap().unwrap();
    assert_eq!(row.status, PlacementStatus::Suspended);
    assert!(
        set_tenant_placement_status(&narrow, &tenant, PlacementStatus::Active)
            .await
            .unwrap()
    );
    assert!(!set_tenant_placement_status(
        &narrow,
        &tid("tnoplacement1"),
        PlacementStatus::Suspended
    )
    .await
    .unwrap());
    // Suspending a tenant that was never seeded leaves a suspended row, so
    // a late seed (one that timed out in the account API but still
    // committed) keeps it suspended rather than adding an active row.
    let late = tid("tnarrowlate01");
    suspend_tenant_placement(&narrow, &late).await.unwrap();
    suspend_tenant_placement(&narrow, &late).await.unwrap();
    provision_tenant(&narrow, &late).await.unwrap();
    let row = tenant_placement(&db.app, &late).await.unwrap().unwrap();
    assert_eq!(
        (row.kind, row.status),
        (PlacementKind::Cloud, PlacementStatus::Suspended)
    );
    // A deleted placement stays deleted, even for a direct update.
    let gone = tid("tnarrowgone01");
    provision_tenant(&narrow, &gone).await.unwrap();
    assert!(
        set_tenant_placement_status(&narrow, &gone, PlacementStatus::Deleted)
            .await
            .unwrap()
    );
    assert!(
        !set_tenant_placement_status(&narrow, &gone, PlacementStatus::Active)
            .await
            .unwrap()
    );
    let reopen = sqlx::raw_sql(
        "UPDATE tenant_placement SET status = 'active' WHERE tenant = 'tnarrowgone01'",
    )
    .execute(&narrow)
    .await;
    assert!(
        reopen.is_err(),
        "the provisioner role reopened a deleted placement"
    );
    suspend_tenant_placement(&narrow, &gone).await.unwrap();
    let row = tenant_placement(&db.app, &gone).await.unwrap().unwrap();
    assert_eq!(row.status, PlacementStatus::Deleted);
    // And nothing more: the role cannot read or change tenant state, the
    // holder hint or the kind.
    for refused in [
        "SELECT state FROM tenant_writer",
        "SELECT status, holder_hint FROM tenant_placement",
        "SELECT kind FROM tenant_placement",
        "UPDATE tenant_placement SET holder_hint = 'srv-x', hint_at = now()",
        "UPDATE tenant_placement SET kind = 'static'",
        "UPDATE tenant_placement SET status = 'paused'",
        "DELETE FROM tenant_placement",
        "DELETE FROM tenant_writer",
        "SELECT id FROM principal",
        // On a new row it sets only the keys, the kind and (to add a
        // suspended tenant) the status: no preset state, sequence or holder
        // hint that a later provision would keep.
        "INSERT INTO tenant_writer (tenant_id, state) VALUES ('tplanted00001', 'closed')",
        "INSERT INTO tenant_placement (tenant, kind, holder_hint) \
         VALUES ('tplanted00002', 'cloud', 'srv-x')",
    ] {
        let answer = sqlx::raw_sql(refused).execute(&narrow).await;
        assert!(answer.is_err(), "the provisioner role ran {refused}");
    }
}
