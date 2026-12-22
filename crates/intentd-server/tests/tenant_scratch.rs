//! Tenant `scratch/` lifecycle on `intentd-server` (A7 design §2.4):
//! `serve_tenant` deletes any leftover `<tenant>/scratch` and recreates it
//! empty when the tenant opens, and deletes it when the tenant stops/closes.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

mod lease_timing;

use std::time::Duration;

use intent_store::postgres::{self, PgPool};
use intent_store::OrchestratorOnly;
use intentd_server::serve::serve_tenant;
use intentd_server::{tenant_dir, tenant_scratch_dir};
use lease_timing::lease_timing;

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

fn keyring() -> std::sync::Arc<postgres::SecretKeyring> {
    std::sync::Arc::new(postgres::SecretKeyring::new("test", &[0x5a; 32]).unwrap())
}

fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(60))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenant_scratch_is_wiped_at_open_and_deleted_on_close() {
    let Some(pool) = pool().await else { return };
    let data_dir = tempfile::tempdir().unwrap();
    let run = uuid::Uuid::new_v4().simple().to_string();
    let tenant = format!("scratch-{run}");

    let tdir = tenant_dir(data_dir.path(), &tenant);
    let scratch = tenant_scratch_dir(&tdir);
    let stale_file = scratch.join("leftover/stale.bin");
    std::fs::create_dir_all(stale_file.parent().unwrap()).unwrap();
    std::fs::write(&stale_file, b"from-previous-run").unwrap();

    let mut served = tokio::time::timeout(
        wait(),
        serve_tenant(
            pool.clone(),
            &tenant,
            data_dir.path(),
            &format!("orchestrator-{run}"),
            lease_timing(),
            keyring(),
            OrchestratorOnly::for_tests(),
        ),
    )
    .await
    .expect("serving starts")
    .expect("serve tenant");

    assert!(scratch.is_dir(), "scratch dir recreated at open");
    assert!(!stale_file.exists(), "stale scratch file wiped at open");
    assert_eq!(
        served.services().configured_scratch_root(),
        Some(scratch.as_path()),
        "services wired to tenant scratch root"
    );

    let live_file = scratch.join("live.tmp");
    std::fs::write(&live_file, b"ephemeral").unwrap();
    assert!(live_file.exists());

    tokio::time::timeout(wait(), served.drain(None))
        .await
        .expect("drain ends");
    tokio::time::timeout(wait(), served.close())
        .await
        .expect("close ends");
    assert!(served.fence().fire("stopping"));
    tokio::time::timeout(wait(), served.stopped())
        .await
        .expect("tenant stops");
    let _ = served.mark_closed().await.expect("mark closed");
    assert!(served.lease().release().await.expect("release"));

    assert!(!scratch.exists(), "scratch dir deleted on close");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenant_scratch_is_deleted_when_stopped_via_watch_report() {
    let Some(pool) = pool().await else { return };
    let data_dir = tempfile::tempdir().unwrap();
    let run = uuid::Uuid::new_v4().simple().to_string();
    let tenant = format!("scratch-watch-{run}");

    let tdir = tenant_dir(data_dir.path(), &tenant);
    let scratch = tenant_scratch_dir(&tdir);

    let mut served = tokio::time::timeout(
        wait(),
        serve_tenant(
            pool.clone(),
            &tenant,
            data_dir.path(),
            &format!("orchestrator-{run}"),
            lease_timing(),
            keyring(),
            OrchestratorOnly::for_tests(),
        ),
    )
    .await
    .expect("serving starts")
    .expect("serve tenant");

    let live_file = scratch.join("live.tmp");
    std::fs::write(&live_file, b"ephemeral").unwrap();
    assert!(live_file.exists());

    let (tx, rx) = tokio::sync::oneshot::channel();
    served.watch_report(move |_report| {
        let _ = tx.send(());
    });
    assert!(served.fence().fire("handoff"));
    tokio::time::timeout(wait(), rx)
        .await
        .expect("watch_report fires")
        .expect("sender alive");
    assert!(served.lease().release().await.expect("release"));

    assert!(!scratch.exists(), "scratch dir deleted via watch_report");
}
