//! `intentd-server` binary process registry lifecycle:
//! - With `INTENTD_SERVER_INTERNAL_ADDR` set, the server registers its
//!   `server_process` row at startup so `live_tenant_holder_process` resolves
//!   its owned tenant to that internal address.
//! - On SIGTERM, the server deregisters its `server_process` row and exits 0,
//!   so neither `live_server_process` nor `live_tenant_holder_process` returns
//!   it afterward.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL`; skipped without
//! the URL unless `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(feature = "postgres", unix))]

use std::process::{Command, Stdio};
use std::time::Duration;

use intent_store::postgres::{
    self, live_server_process, live_tenant_holder_process, TenantId, ROUTER_PROTOCOL_VERSION,
};
use intentd_test_support::GuardedChild;

#[track_caller]
fn url() -> Option<String> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    Some(url)
}

fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(60))
}

#[tokio::test]
async fn server_registers_internal_addr_and_deregisters_on_sigterm() {
    let Some(url) = url() else { return };
    let pool = postgres::connect(&url, 4).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    let run = uuid::Uuid::new_v4().simple().to_string();
    let tenant = format!("proc-reg-{run}");
    let instance = format!("server-{run}");
    let internal_addr = "127.0.0.1:15191";
    let dir = tempfile::tempdir().unwrap();

    let mut child = GuardedChild::spawn(
        Command::new(env!("CARGO_BIN_EXE_intentd-server"))
            .env("INTENTD_POSTGRES_URL", &url)
            .env("INTENTD_POSTGRES_TENANTS", &tenant)
            .env("INTENTD_SERVER_INSTANCE", &instance)
            .env("INTENTD_SERVER_INTERNAL_ADDR", internal_addr)
            .env("INTENTD_DATA_DIR", dir.path())
            .env("RUST_LOG", "info")
            .env(
                "INTENTD_SECRETS_KEY",
                "WlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlpaWlo=",
            )
            .env("INTENTD_SECRETS_KEY_ID", "test")
            .stdin(Stdio::null()),
    )
    .expect("start intentd-server");
    let pid = child.id();

    let tid = TenantId::new(&tenant).unwrap();
    let found = tokio::time::timeout(wait(), async {
        loop {
            if let Some(info) = live_tenant_holder_process(&pool, tid.clone())
                .await
                .expect("lookup holder process")
            {
                return info;
            }
            // timing-guard: poll interval while waiting for intentd-server to register its process row
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("intentd-server never registered {instance} for {tenant}"));

    assert_eq!(found.instance_id, instance);
    assert_eq!(found.internal_addr, internal_addr);
    assert_eq!(found.router_protocol_version, ROUTER_PROTOCOL_VERSION);

    let status = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("send SIGTERM");
    assert!(status.success());
    let exited = child
        .wait_with_timeout(wait())
        .expect("wait for intentd-server")
        .expect("intentd-server exits on SIGTERM");
    assert_eq!(exited.code(), Some(0), "clean stop exits 0: {exited:?}");

    assert_eq!(
        live_server_process(&pool, &instance).await.unwrap(),
        None,
        "clean stop must remove the server_process row"
    );
    assert_eq!(
        live_tenant_holder_process(&pool, tid).await.unwrap(),
        None,
        "clean stop must leave no live holder process"
    );
}
