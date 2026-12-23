//! Tenant object pointers (`attachments.object_key`/`sha256`, `note_assets`,
//! `script_output_snapshot`) and object storage quota (`tenant_object_usage`)
//! in Postgres (A7-O5).
//!
//! Covers:
//! - CRUD and tenant isolation for `attachments` object pointers,
//!   `note_assets`, `script_output_snapshot`, and `tenant_object_usage`
//! - Atomic monotonic pointer move on `script_output_snapshot`
//! - Row-level lock (`SELECT ... FOR UPDATE`) serialization on
//!   `tenant_object_usage` across concurrent writers
//! - Tenant lease fencing (stale holder after takeover and fired self-fence)
//!   on every write path
//! - Workspace deletion draining `note_assets` and `script_output_snapshot`
//! - `SQLite` rejection of `TenantObjectStore::new`

use std::time::Duration;

use intent_core::{Workspace, WorkspaceId};
use intent_store::postgres::{
    NoteAssetRecord, ObjectQuotaOutcome, PgPool, PostgresOptions, ScriptOutputSnapshotRecord,
    SnapshotPointerMove, TenantId, TenantObjectStore, WriterLimits,
};
use intent_store::{AttachmentRecord, Error, Store};
use intentd_test_support::{test_timeout, uncapped_test_timeout};

use super::harness::{open_as_process, open_trapped, sqlite_store, test_db, trapped_db};

const LONG_TTL: Duration = Duration::from_secs(60);
const SHORT_TTL: Duration = Duration::from_millis(500);
const T1: &str = "2026-01-01T00:00:00.000Z";
const T2: &str = "2026-01-02T00:00:00.000Z";

fn wid(id: &str) -> WorkspaceId {
    WorkspaceId(id.into())
}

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

fn sample_asset(ws: &str, asset_id: &str, tenant: &str) -> NoteAssetRecord {
    NoteAssetRecord {
        workspace_id: wid(ws),
        asset_id: asset_id.into(),
        mime_type: "image/png".into(),
        original_name: Some(format!("{tenant}-{asset_id}.png")),
        size: 1024,
        sha256: format!("sha-{tenant}-{asset_id}"),
        object_key: format!("tenants/{tenant}/note-assets/{ws}/{asset_id}"),
        created_at: T1.into(),
    }
}

fn sample_snapshot(
    ws: &str,
    script_id: &str,
    run_id: &str,
    seq: i64,
    bytes: i64,
    tenant: &str,
) -> ScriptOutputSnapshotRecord {
    ScriptOutputSnapshotRecord {
        workspace_id: wid(ws),
        script_id: script_id.into(),
        run_id: run_id.into(),
        seq,
        bytes,
        object_key: format!("tenants/{tenant}/script-output/{ws}/{script_id}/{run_id}/{seq}.log"),
        updated_at: if seq == 1 { T1.into() } else { T2.into() },
    }
}

fn sample_attachment(id: &str, ws: &str, tenant: &str) -> AttachmentRecord {
    AttachmentRecord {
        id: id.into(),
        workspace_id: wid(ws),
        file_name: format!("{id}.bin"),
        mime_type: Some("application/octet-stream".into()),
        size: 4096,
        uploaded_at: T1.into(),
        stored_path: format!(".intent/attachments/{id}.bin"),
        object_key: Some(format!("tenants/{tenant}/attachments/{ws}/{id}")),
        sha256: Some(format!("sha-{tenant}-{id}")),
    }
}

/// Sessions of `admin`'s database waiting for a lock in a statement on
/// `tenant_object_usage`.
async fn object_usage_lock_waiters(admin: &PgPool) -> usize {
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_activity \
         WHERE wait_event_type = 'Lock' AND datname = current_database() \
         AND query LIKE '%FROM tenant_object_usage%'",
    )
    .fetch_one(admin)
    .await
    .expect("list tenant_object_usage lock waiters");
    n.try_into().unwrap()
}

/// Poll until a session waits on the `tenant_object_usage` row lock.
async fn until_waiting_on_object_usage(admin: &PgPool) {
    tokio::time::timeout(test_timeout(Duration::from_secs(15)), async {
        while object_usage_lock_waiters(admin).await == 0 {
            // timing-guard: poll interval; Postgres emits no event for lock waits.
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a reservation waits on the tenant_object_usage row lock");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attachments_object_pointers_and_path_lookup_isolate_tenants() {
    let Some(db) = trapped_db().await else { return };
    let store_a = open_trapped(&db, "obj-att-a").await;
    let store_b = open_trapped(&db, "obj-att-b").await;
    let obj_a = TenantObjectStore::new(&store_a).unwrap();
    let obj_b = TenantObjectStore::new(&store_b).unwrap();

    let att_a = sample_attachment("att-1", "ws-1", "obj-att-a");
    let att_b = sample_attachment("att-1", "ws-1", "obj-att-b");

    store_a
        .insert_attachment_with_idempotency_key(&att_a, "idem-1", "fp-a", "2000")
        .await
        .unwrap();
    store_b.insert_attachment(&att_b).await.unwrap();

    assert_eq!(store_a.get_attachment("att-1").await.unwrap(), att_a);
    assert_eq!(store_b.get_attachment("att-1").await.unwrap(), att_b);

    let (_, keyed) = store_a
        .get_attachment_by_idempotency_key(&wid("ws-1"), "idem-1", "2000")
        .await
        .unwrap()
        .expect("live binding");
    assert_eq!(keyed, att_a);

    assert_eq!(
        store_a
            .get_attachment_by_stored_path(&wid("ws-1"), &att_a.stored_path)
            .await
            .unwrap(),
        Some(att_a.clone())
    );
    assert_eq!(
        store_a
            .get_attachment_by_stored_path(&wid("ws-1"), ".intent/attachments/missing.bin")
            .await
            .unwrap(),
        None
    );

    let key_a = att_a.object_key.as_deref().unwrap();
    let key_b = att_b.object_key.as_deref().unwrap();
    assert!(obj_a.has_live_object_key(key_a).await.unwrap());
    assert!(!obj_a.has_live_object_key(key_b).await.unwrap());
    assert!(obj_b.has_live_object_key(key_b).await.unwrap());
    assert!(!obj_b.has_live_object_key(key_a).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn note_assets_crud_and_tenant_isolation() {
    let Some(db) = trapped_db().await else { return };
    let a = TenantObjectStore::new(&open_trapped(&db, "obj-na-a").await).unwrap();
    let b = TenantObjectStore::new(&open_trapped(&db, "obj-na-b").await).unwrap();

    let a1 = sample_asset("ws-1", "asset-b", "obj-na-a");
    let a2 = sample_asset("ws-1", "asset-A", "obj-na-a");
    let b1 = sample_asset("ws-1", "asset-b", "obj-na-b");

    assert!(a.insert_note_asset(&a1).await.unwrap());
    assert!(
        !a.insert_note_asset(&a1).await.unwrap(),
        "duplicate PK returns false"
    );
    assert!(a.insert_note_asset(&a2).await.unwrap());
    assert!(b.insert_note_asset(&b1).await.unwrap());

    assert_eq!(
        a.get_note_asset(&wid("ws-1"), "asset-b").await.unwrap(),
        Some(a1.clone())
    );
    assert_eq!(
        b.get_note_asset(&wid("ws-1"), "asset-b").await.unwrap(),
        Some(b1.clone())
    );
    assert_eq!(
        b.get_note_asset(&wid("ws-1"), "asset-A").await.unwrap(),
        None
    );

    // Bytewise ("C") order: "asset-A" sorts before "asset-b".
    assert_eq!(
        a.list_note_assets(&wid("ws-1")).await.unwrap(),
        vec![a2.clone(), a1.clone()]
    );

    assert!(a.has_live_object_key(&a1.object_key).await.unwrap());
    assert!(!b.has_live_object_key(&a1.object_key).await.unwrap());

    let deleted = a.delete_note_asset(&wid("ws-1"), "asset-b").await.unwrap();
    assert_eq!(deleted, Some(a1.clone()));
    assert_eq!(
        a.delete_note_asset(&wid("ws-1"), "asset-b").await.unwrap(),
        None
    );
    assert!(!a.has_live_object_key(&a1.object_key).await.unwrap());
    // Tenant B's row with the same PK is untouched.
    assert_eq!(
        b.get_note_asset(&wid("ws-1"), "asset-b").await.unwrap(),
        Some(b1)
    );

    let wiped = a.delete_workspace_note_assets(&wid("ws-1")).await.unwrap();
    assert_eq!(wiped, vec![a2]);
    assert!(a.list_note_assets(&wid("ws-1")).await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn script_output_snapshot_pointer_move_is_monotonic_and_isolated() {
    let Some(db) = trapped_db().await else { return };
    let a = TenantObjectStore::new(&open_trapped(&db, "obj-snap-a").await).unwrap();
    let b = TenantObjectStore::new(&open_trapped(&db, "obj-snap-b").await).unwrap();

    let s1 = sample_snapshot("ws-1", "scr-1", "run-1", 1, 500, "obj-snap-a");
    let s2 = sample_snapshot("ws-1", "scr-1", "run-1", 2, 1200, "obj-snap-a");
    let s1_stale = sample_snapshot("ws-1", "scr-1", "run-1", 1, 999, "obj-snap-a");
    let s2_dup = sample_snapshot("ws-1", "scr-1", "run-1", 2, 999, "obj-snap-a");
    let b1 = sample_snapshot("ws-1", "scr-1", "run-1", 1, 300, "obj-snap-b");

    assert_eq!(
        a.move_script_output_snapshot(&s1).await.unwrap(),
        SnapshotPointerMove::Inserted
    );
    assert_eq!(
        b.move_script_output_snapshot(&b1).await.unwrap(),
        SnapshotPointerMove::Inserted
    );

    // Advance pointer from seq 1 -> seq 2 returns previous snapshot.
    assert_eq!(
        a.move_script_output_snapshot(&s2).await.unwrap(),
        SnapshotPointerMove::Moved {
            previous: s1.clone()
        }
    );
    assert_eq!(
        a.get_script_output_snapshot(&wid("ws-1"), "scr-1", "run-1")
            .await
            .unwrap(),
        Some(s2.clone())
    );
    // Old object key is no longer live; new key is live.
    assert!(!a.has_live_object_key(&s1.object_key).await.unwrap());
    assert!(a.has_live_object_key(&s2.object_key).await.unwrap());

    // Stale (seq < current) and duplicate (seq == current) moves are rejected.
    assert_eq!(
        a.move_script_output_snapshot(&s1_stale).await.unwrap(),
        SnapshotPointerMove::Stale {
            current: s2.clone()
        }
    );
    assert_eq!(
        a.move_script_output_snapshot(&s2_dup).await.unwrap(),
        SnapshotPointerMove::Stale {
            current: s2.clone()
        }
    );
    assert_eq!(
        a.get_script_output_snapshot(&wid("ws-1"), "scr-1", "run-1")
            .await
            .unwrap(),
        Some(s2.clone())
    );

    // Tenant B is unaffected.
    assert_eq!(
        b.get_script_output_snapshot(&wid("ws-1"), "scr-1", "run-1")
            .await
            .unwrap(),
        Some(b1.clone())
    );

    // List and delete.
    let s_other = sample_snapshot("ws-1", "scr-2", "run-1", 1, 100, "obj-snap-a");
    assert_eq!(
        a.move_script_output_snapshot(&s_other).await.unwrap(),
        SnapshotPointerMove::Inserted
    );
    assert_eq!(
        a.list_script_output_snapshots(&wid("ws-1"), Some("scr-1"))
            .await
            .unwrap(),
        vec![s2.clone()]
    );
    assert_eq!(
        a.list_script_output_snapshots(&wid("ws-1"), None)
            .await
            .unwrap(),
        vec![s2.clone(), s_other.clone()]
    );

    assert_eq!(
        a.delete_script_output_snapshot(&wid("ws-1"), "scr-1", "run-1")
            .await
            .unwrap(),
        Some(s2)
    );
    assert_eq!(
        a.delete_workspace_script_output_snapshots(&wid("ws-1"))
            .await
            .unwrap(),
        vec![s_other]
    );
    assert!(a
        .list_script_output_snapshots(&wid("ws-1"), None)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn object_quota_reservation_waits_for_row_lock_and_checks_committed_bytes() {
    let Some(db) = trapped_db().await else { return };
    let tenant = "obj-quota-lock";
    let store = open_as_process(&db, tenant, "process-a").await;
    let obj = TenantObjectStore::new(&store).unwrap();

    // Seed the tenant_object_usage row with 100 bytes under a 1000-byte quota.
    assert_eq!(obj.get_object_usage().await.unwrap(), 0);
    assert_eq!(
        obj.try_reserve_object_usage(100, 1000).await.unwrap(),
        ObjectQuotaOutcome::Admitted { used_bytes: 100 }
    );

    // Another transaction locks the quota row FOR UPDATE and adds 850 bytes
    // (total 950, uncommitted).
    let mut other = db.admin.begin().await.unwrap();
    let locked: i64 =
        sqlx::query_scalar("SELECT bytes FROM tenant_object_usage WHERE tenant_id = $1 FOR UPDATE")
            .bind(tenant)
            .fetch_one(&mut *other)
            .await
            .unwrap();
    assert_eq!(locked, 100);
    sqlx::query("UPDATE tenant_object_usage SET bytes = 950 WHERE tenant_id = $1")
        .bind(tenant)
        .execute(&mut *other)
        .await
        .unwrap();

    // This process requests 100 more bytes (would fit against 100, exceeds 1000 against 950).
    let reserve = tokio::spawn({
        let obj = obj.clone();
        async move { obj.try_reserve_object_usage(100, 1000).await }
    });
    until_waiting_on_object_usage(&db.admin).await;
    assert!(
        !reserve.is_finished(),
        "reservation must wait on the tenant_object_usage row lock"
    );

    other.commit().await.unwrap();
    assert_eq!(
        reserve.await.unwrap().unwrap(),
        ObjectQuotaOutcome::Exceeded {
            used_bytes: 950,
            requested_bytes: 100,
            quota_bytes: 1000,
        }
    );
    assert_eq!(obj.get_object_usage().await.unwrap(), 950);

    // Exact boundary (50 more -> 1000) is admitted.
    assert_eq!(
        obj.try_reserve_object_usage(50, 1000).await.unwrap(),
        ObjectQuotaOutcome::Admitted { used_bytes: 1000 }
    );
    // Release clamps at 0.
    assert_eq!(obj.release_object_usage(400).await.unwrap(), 600);
    assert_eq!(obj.release_object_usage(9999).await.unwrap(), 0);

    // Adjust positive (with quota), negative, and set_object_usage.
    assert_eq!(
        obj.adjust_object_usage(700, Some(1000)).await.unwrap(),
        ObjectQuotaOutcome::Admitted { used_bytes: 700 }
    );
    assert_eq!(
        obj.adjust_object_usage(400, Some(1000)).await.unwrap(),
        ObjectQuotaOutcome::Exceeded {
            used_bytes: 700,
            requested_bytes: 400,
            quota_bytes: 1000,
        }
    );
    assert_eq!(
        obj.adjust_object_usage(-250, Some(1000)).await.unwrap(),
        ObjectQuotaOutcome::Admitted { used_bytes: 450 }
    );
    obj.set_object_usage(123).await.unwrap();
    assert_eq!(obj.get_object_usage().await.unwrap(), 123);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_holder_and_self_fence_block_all_object_pointer_and_quota_writes() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "obj-fence";

    let old_store = open_owned(&db.app, tenant, "proc-a", SHORT_TTL).await;
    let old = TenantObjectStore::new(&old_store).unwrap();

    // Seed initial rows while old holds the lease.
    let asset = sample_asset("ws-1", "a1", tenant);
    let snap1 = sample_snapshot("ws-1", "scr-1", "run-1", 1, 100, tenant);
    assert!(old.insert_note_asset(&asset).await.unwrap());
    assert_eq!(
        old.move_script_output_snapshot(&snap1).await.unwrap(),
        SnapshotPointerMove::Inserted
    );
    assert_eq!(
        old.try_reserve_object_usage(100, 10_000).await.unwrap(),
        ObjectQuotaOutcome::Admitted { used_bytes: 100 }
    );

    wait_for_expiry(&db.admin, tenant).await;

    let new_store = open_owned(&db.app, tenant, "proc-b", LONG_TTL).await;
    let new = TenantObjectStore::new(&new_store).unwrap();

    // Every write from the stale holder is fenced with Error::NotOwner.
    assert_not_owner(
        old.insert_note_asset(&sample_asset("ws-1", "a2", tenant))
            .await,
        "stale insert_note_asset",
    );
    assert_not_owner(
        old.delete_note_asset(&wid("ws-1"), "a1").await,
        "stale delete_note_asset",
    );
    assert_not_owner(
        old.delete_workspace_note_assets(&wid("ws-1")).await,
        "stale delete_workspace_note_assets",
    );
    assert_not_owner(
        old.move_script_output_snapshot(&sample_snapshot("ws-1", "scr-1", "run-1", 2, 200, tenant))
            .await,
        "stale move_script_output_snapshot",
    );
    assert_not_owner(
        old.delete_script_output_snapshot(&wid("ws-1"), "scr-1", "run-1")
            .await,
        "stale delete_script_output_snapshot",
    );
    assert_not_owner(
        old.delete_workspace_script_output_snapshots(&wid("ws-1"))
            .await,
        "stale delete_workspace_script_output_snapshots",
    );
    assert_not_owner(
        old.try_reserve_object_usage(50, 10_000).await,
        "stale try_reserve_object_usage",
    );
    assert_not_owner(
        old.release_object_usage(50).await,
        "stale release_object_usage",
    );
    assert_not_owner(
        old.adjust_object_usage(50, Some(10_000)).await,
        "stale adjust_object_usage",
    );
    assert_not_owner(old.set_object_usage(0).await, "stale set_object_usage");
    assert_not_owner(
        old_store
            .insert_attachment(&sample_attachment("att-stale", "ws-1", tenant))
            .await,
        "stale insert_attachment",
    );

    // State committed before takeover is intact, and the new holder can write.
    assert_eq!(
        new.get_note_asset(&wid("ws-1"), "a1").await.unwrap(),
        Some(asset)
    );
    assert_eq!(new.get_object_usage().await.unwrap(), 100);
    assert_eq!(
        new.move_script_output_snapshot(
            &sample_snapshot("ws-1", "scr-1", "run-1", 2, 250, tenant,)
        )
        .await
        .unwrap(),
        SnapshotPointerMove::Moved { previous: snap1 }
    );

    // Fired self-fence on the current holder blocks writes too.
    new_store
        .tenant_fence()
        .expect("owned store has a fence")
        .fire("test: self-fence");
    assert_not_owner(
        new.insert_note_asset(&sample_asset("ws-1", "a3", tenant))
            .await,
        "self-fenced insert_note_asset",
    );
    assert_not_owner(
        new.move_script_output_snapshot(&sample_snapshot("ws-1", "scr-1", "run-1", 3, 300, tenant))
            .await,
        "self-fenced move_script_output_snapshot",
    );
    assert_not_owner(
        new.try_reserve_object_usage(10, 10_000).await,
        "self-fenced try_reserve_object_usage",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_workspace_removes_note_assets_and_script_output_snapshots() {
    let Some(db) = trapped_db().await else { return };
    let store = open_trapped(&db, "obj-ws-del").await;
    let obj = TenantObjectStore::new(&store).unwrap();

    store
        .insert_workspace(&Workspace {
            id: wid("ws-del"),
            title: "delete me".into(),
            branch: "main".into(),
            created_at: T1.into(),
            updated_at: T1.into(),
            ..Default::default()
        })
        .await
        .unwrap();

    assert!(obj
        .insert_note_asset(&sample_asset("ws-del", "a1", "obj-ws-del"))
        .await
        .unwrap());
    assert_eq!(
        obj.move_script_output_snapshot(&sample_snapshot(
            "ws-del",
            "scr-1",
            "run-1",
            1,
            256,
            "obj-ws-del",
        ))
        .await
        .unwrap(),
        SnapshotPointerMove::Inserted
    );

    store
        .delete_workspace_with_outcome(&wid("ws-del"))
        .await
        .result
        .unwrap();

    assert!(obj
        .list_note_assets(&wid("ws-del"))
        .await
        .unwrap()
        .is_empty());
    assert!(obj
        .list_script_output_snapshots(&wid("ws-del"), None)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_sqlite_store_has_no_tenant_object_store() {
    let (store, _dir) = sqlite_store().await;
    let err = TenantObjectStore::new(&store).unwrap_err().to_string();
    assert!(err.contains("Postgres"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn has_live_object_key_recognizes_installed_app_bundle_files() {
    let Some(db) = trapped_db().await else { return };
    let tenant = "obj-live-apps";
    let store = open_trapped(&db, tenant).await;
    let obj = TenantObjectStore::new(&store).unwrap();

    let hash_hex = "a".repeat(64);
    let file_sha = "b".repeat(64);
    let other_sha = "c".repeat(64);
    let record_json = serde_json::json!({
        "id": "demo-app",
        "bundleHash": format!("sha256:{hash_hex}"),
        "bundleFiles": {
            "index.html": file_sha,
            "nested/my file.js": file_sha,
        }
    })
    .to_string();
    store
        .put_app_record("demo-app", &record_json, T1)
        .await
        .unwrap();

    let live_key = format!("tenants/{tenant}/apps/demo-app/{hash_hex}/{file_sha}");
    let wrong_sha_key = format!("tenants/{tenant}/apps/demo-app/{hash_hex}/{other_sha}");
    let wrong_hash_key = format!("tenants/{tenant}/apps/demo-app/{other_sha}/{file_sha}");
    let wrong_app_key = format!("tenants/{tenant}/apps/other-app/{hash_hex}/{file_sha}");

    assert!(
        obj.has_live_object_key(&live_key).await.unwrap(),
        "live installed app bundle file must be reported as live"
    );
    assert!(!obj.has_live_object_key(&wrong_sha_key).await.unwrap());
    assert!(!obj.has_live_object_key(&wrong_hash_key).await.unwrap());
    assert!(!obj.has_live_object_key(&wrong_app_key).await.unwrap());

    // After uninstalling the app, its bundle objects are no longer live.
    assert!(store.delete_app("demo-app").await.unwrap());
    assert!(!obj.has_live_object_key(&live_key).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_maintenance_lease_coordinates_deleted_tenants_and_rejects_bad_scopes() {
    let Some(db) = trapped_db().await else { return };
    let tenant = TenantId::new("obj-maint-lease").unwrap();

    // Non-storage scopes must be refused.
    for bad in ["", "tenant", "job.foo", "repos.tenant-delete", "storage."] {
        let err = intent_store::postgres::acquire_server_maintenance_lease(
            &db.app,
            &tenant,
            bad,
            "",
            "holder-a",
            Duration::from_secs(5),
        )
        .await
        .expect_err("bad scope must fail");
        assert!(
            matches!(err, Error::InvalidParams(_)),
            "scope={bad:?} err={err:?}"
        );
    }

    // Works even when no tenant_state row is open (e.g. deleted tenant).
    let lease_a = intent_store::postgres::acquire_server_maintenance_lease(
        &db.app,
        &tenant,
        "storage.tenant-delete",
        "",
        "holder-a",
        Duration::from_secs(10),
    )
    .await
    .unwrap()
    .expect("first holder acquires lease");

    // Second holder is blocked while lease_a is live.
    let blocked = intent_store::postgres::acquire_server_maintenance_lease(
        &db.app,
        &tenant,
        "storage.tenant-delete",
        "",
        "holder-b",
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    assert!(
        blocked.is_none(),
        "second holder must see None while leased"
    );

    // Renewal succeeds for lease_a.
    assert!(intent_store::postgres::renew_server_maintenance_lease(
        &db.app,
        &lease_a,
        Duration::from_secs(10),
    )
    .await
    .unwrap());

    // Release frees the lease for holder-b with a higher token.
    intent_store::postgres::release_server_maintenance_lease(&db.app, &lease_a)
        .await
        .unwrap();
    assert!(!intent_store::postgres::renew_server_maintenance_lease(
        &db.app,
        &lease_a,
        Duration::from_secs(10),
    )
    .await
    .unwrap());

    let lease_b = intent_store::postgres::acquire_server_maintenance_lease(
        &db.app,
        &tenant,
        "storage.tenant-delete",
        "",
        "holder-b",
        Duration::from_millis(120),
    )
    .await
    .unwrap()
    .expect("holder-b acquires after release");
    assert!(lease_b.token > lease_a.token);

    // Crash simulation: let lease_b expire without release, then holder-c takes over.
    // timing-guard: wait past 120ms lease TTL on DB clock to exercise crash takeover
    tokio::time::sleep(Duration::from_millis(200)).await;
    let lease_c = intent_store::postgres::acquire_server_maintenance_lease(
        &db.app,
        &tenant,
        "storage.tenant-delete",
        "",
        "holder-c",
        Duration::from_secs(5),
    )
    .await
    .unwrap()
    .expect("holder-c takes over after expiry");
    assert!(lease_c.token > lease_b.token);
    intent_store::postgres::release_server_maintenance_lease(&db.app, &lease_c)
        .await
        .unwrap();
}
