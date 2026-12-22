//! Tenant provider profiles and remote-compatibility choices live in the
//! tenant's Postgres rows, not under its directory: a profile created over the
//! WSS listener is listed back by the instance that takes the tenant over on a
//! fresh data dir, no `provider-profiles.json` or
//! `provider-remote-compatible.json` is ever written, a stale holder's writes
//! are fenced by the tenant lease, and journaled orphan secrets are swept when
//! the tenant reopens.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(unix, feature = "postgres"))]

mod common;
mod lease_timing;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use common::{result, ws_rpc, wss};
use intent_core::{Error, WorkspaceApi as _};
use intent_store::postgres::{self, PgPool, SecretKeyring};
use intent_store::OrchestratorOnly;
use intent_transport::auth::TOKEN_ACCOUNT;
use intentd_server::listen::ListenConfig;
use intentd_server::serve::{serve_tenant, LeaseTiming, ServedTenant};
use lease_timing::{lease_timing, short_lease};
use serde_json::{json, Value};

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

fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x55; 32]).unwrap())
}

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

fn listen_config(dir: &Path) -> ListenConfig {
    ListenConfig {
        socket_path: dir.join("o.sock"),
        bind_addresses: vec![std::net::IpAddr::from([127, 0, 0, 1])],
        ws_port: 0,
        tls_dir: dir.join("tls"),
        insecure: false,
    }
}

fn short() -> LeaseTiming {
    short_lease(Duration::from_secs(3), Duration::from_millis(500))
}

async fn serve_when_free(
    pool: &PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    timing: LeaseTiming,
) -> ServedTenant {
    crate::common::request_writes_from_env();
    tokio::time::timeout(common::wait(), async {
        loop {
            match serve_tenant(
                pool.clone(),
                tenant,
                data_dir,
                instance,
                timing,
                keyring(),
                OrchestratorOnly::for_tests(),
            )
            .await
            {
                Ok(served) => return served,
                Err(Error::NotOwner(_)) => {
                    // timing-guard: poll interval while the previous instance's lease runs out
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(other) => panic!("serve {tenant}: {other:?}"),
            }
        }
    })
    .await
    .expect("the lease frees up")
}

/// Every file under `root` named like the desktop's provider profile files.
fn desktop_profile_files(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if name == "provider-profiles.json"
                || name == "provider-remote-compatible.json"
                || name.starts_with(".provider-profiles.json.tmp")
            {
                found.push(path.clone());
            }
            if path.is_dir() {
                dirs.push(path);
            }
        }
    }
    found
}

async fn connect(
    served: &ServedTenant,
    listen_dir: &Path,
) -> (common::Wss, intentd_server::listen::ClientListeners) {
    let listeners = served.listen(&listen_config(listen_dir)).await.unwrap();
    let fingerprint = listeners.fingerprint().unwrap().to_owned();
    let token = served
        .services()
        .secret_source()
        .load(TOKEN_ACCOUNT)
        .unwrap()
        .expect("the owner token is in the tenant's rows");
    let ws = wss(listeners.ws_port(), &fingerprint, Some(&token))
        .await
        .unwrap();
    (ws, listeners)
}

/// Definition of done: a profile and Default override created over WSS on one
/// process are listed back after the tenant reopens on another process with a
/// fresh data dir, mutations on the new holder persist to Postgres, and
/// neither data dir ever holds `provider-profiles.json` or
/// `provider-remote-compatible.json`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn profile_created_over_wss_survives_a_restart_on_a_fresh_data_dir() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("profiles-{run}");
    let first_dir = tempfile::tempdir().unwrap();
    let mut first = serve_when_free(
        &pool,
        &tenant,
        first_dir.path(),
        &format!("first-{run}"),
        short(),
    )
    .await;
    let (mut ws, listeners) = connect(&first, first_dir.path()).await;
    result(
        &ws_rpc(
            &mut ws,
            1,
            "client.hello",
            json!({ "clientId": "web-profiles" }),
        )
        .await,
    );

    let created_resp = ws_rpc(
        &mut ws,
        2,
        "providers.profiles.create",
        json!({
            "baseProviderId": "codex",
            "name": "Work",
            "backup": true,
            "remoteCompatible": true,
            "env": [{ "key": "OPENAI_API_KEY", "kind": "set", "value": "sk-work-secret" }],
        }),
    )
    .await;
    let created = result(&created_resp);
    let profile_id = created["profile"]["id"]
        .as_str()
        .expect("created profile id")
        .to_owned();

    result(
        &ws_rpc(
            &mut ws,
            3,
            "providers.profiles.updateDefault",
            json!({
                "baseProviderId": "claude-code",
                "name": "Primary Claude",
                "remoteCompatible": true,
                "env": [{ "key": "ANTHROPIC_API_KEY", "kind": "set", "value": "sk-ant-default" }],
            }),
        )
        .await,
    );

    let profiles_row: String =
        sqlx::query_scalar("SELECT body FROM tenant_provider_profiles WHERE tenant_id = $1")
            .bind(&tenant)
            .fetch_one(&pool)
            .await
            .expect("profiles row exists in Postgres");
    assert!(profiles_row.contains(&profile_id), "{profiles_row}");

    let choices_row: String =
        sqlx::query_scalar("SELECT body FROM tenant_provider_remote_choices WHERE tenant_id = $1")
            .bind(&tenant)
            .fetch_one(&pool)
            .await
            .expect("remote choices row exists in Postgres");
    assert!(choices_row.contains(&profile_id), "{choices_row}");

    assert_eq!(
        desktop_profile_files(first_dir.path()),
        Vec::<PathBuf>::new(),
        "orchestrator must not write provider profile files under the tenant dir"
    );

    // Stop the first holder and reopen the tenant on a second instance with a
    // brand new data dir (simulating pod restart / tenant move).
    first.fence().fire("test: the first instance stops");
    tokio::time::timeout(common::wait(), first.stopped())
        .await
        .expect("the first instance stops");
    listeners.stop().await;

    let second_dir = tempfile::tempdir().unwrap();
    let second = serve_when_free(
        &pool,
        &tenant,
        second_dir.path(),
        &format!("second-{run}"),
        lease_timing(),
    )
    .await;
    let (mut ws2, listeners2) = connect(&second, second_dir.path()).await;
    result(
        &ws_rpc(
            &mut ws2,
            1,
            "client.hello",
            json!({ "clientId": "web-profiles-2" }),
        )
        .await,
    );

    let listed_resp = ws_rpc(&mut ws2, 2, "providers.profiles.list", json!({})).await;
    let listed = result(&listed_resp);
    let profiles = listed["profiles"].as_array().expect("profiles array");
    assert_eq!(
        profiles.len(),
        1,
        "expected 1 profile after reopen: {listed}"
    );
    assert_eq!(profiles[0]["id"], json!(profile_id));
    assert_eq!(profiles[0]["name"], json!("Work"));
    assert_eq!(profiles[0]["backup"], json!(true));
    assert_eq!(profiles[0]["remoteCompatible"], json!(true));
    assert_eq!(
        profiles[0]["env"],
        json!([{ "key": "OPENAI_API_KEY", "kind": "set", "value": "********" }])
    );

    let defaults = listed["defaults"].as_array().expect("defaults array");
    let claude_default = defaults
        .iter()
        .find(|d| d["baseProviderId"] == json!("claude-code"))
        .expect("claude-code default row");
    assert_eq!(claude_default["name"], json!("Primary Claude"));
    assert_eq!(claude_default["remoteCompatible"], json!(true));
    assert_eq!(
        claude_default["env"],
        json!([{ "key": "ANTHROPIC_API_KEY", "kind": "set", "value": "********" }])
    );

    // Delete on the second holder cleans up both Postgres metadata and the
    // profile's encrypted secret row.
    result(
        &ws_rpc(
            &mut ws2,
            3,
            "providers.profiles.delete",
            json!({ "profileId": profile_id }),
        )
        .await,
    );
    let secret_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM tenant_secrets WHERE tenant_id = $1 AND account = $2",
    )
    .bind(&tenant)
    .bind(format!("providerProfiles.{profile_id}.env"))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(secret_rows, 0, "deleted profile's secret must be removed");

    assert_eq!(
        desktop_profile_files(second_dir.path()),
        Vec::<PathBuf>::new(),
        "second holder must not write provider profile files under its tenant dir"
    );

    second.fence().fire("test: done");
    listeners2.stop().await;
}

/// A stale holder whose lease was taken over by another process cannot write
/// provider profiles or remote choices into Postgres.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_holder_cannot_write_provider_profiles_after_takeover() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("profiles-fence-{run}");

    let first_dir = tempfile::tempdir().unwrap();
    let mut first = serve_when_free(
        &pool,
        &tenant,
        first_dir.path(),
        &format!("first-{run}"),
        short(),
    )
    .await;
    let stale_services = first.services().clone();

    // Stop the first holder and let a distinct process claim the tenant lease
    // (using `open_postgres_owned_as_process` so the second claim has its own
    // process identity instead of replacing this test process's claim slot).
    first.fence().fire("test: takeover");
    tokio::time::timeout(common::wait(), first.stopped())
        .await
        .expect("first holder stops");

    let other_proc = format!("other-proc-{run}");
    let (_new_store, _new_lease) = tokio::time::timeout(common::wait(), async {
        loop {
            match intent_store::Store::open_postgres_owned_as_process(
                pool.clone(),
                postgres::TenantId::new(&tenant).unwrap(),
                postgres::PostgresOptions::default(),
                &other_proc,
                &other_proc,
                Duration::from_secs(60),
                OrchestratorOnly::for_tests(),
            )
            .await
            {
                Ok(claimed) => return claimed,
                Err(Error::NotOwner(_)) => {
                    // timing-guard: poll interval while the previous instance's lease runs out
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(other) => panic!("reclaim {tenant}: {other:?}"),
            }
        }
    })
    .await
    .expect("second process claims the tenant lease");

    // A write attempted through the stale holder's Services must fail with
    // NotOwner and leave Postgres untouched.
    let err = intent_core::with_caller(
        intent_core::Caller::Daemon,
        stale_services.provider_profiles_create(json!({
            "baseProviderId": "codex",
            "name": "Stale",
            "remoteCompatible": true,
            "env": [{ "key": "OPENAI_API_KEY", "kind": "set", "value": "sk-stale" }],
        })),
    )
    .await
    .expect_err("stale holder write must be fenced");
    assert!(
        matches!(err, Error::NotOwner(_)),
        "expected Error::NotOwner from stale holder, got {err:?}"
    );

    let profile_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM tenant_provider_profiles WHERE tenant_id = $1")
            .bind(&tenant)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        profile_rows, 0,
        "stale holder must not have persisted any profile metadata row"
    );

    let secret_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM tenant_secrets WHERE tenant_id = $1 AND account LIKE 'providerProfiles.%'",
    )
    .bind(&tenant)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        secret_rows, 0,
        "stale holder must not have leaked any profile secret"
    );
}

/// Journal and secret cleanup semantics survive a holder restart: an orphan
/// secret recorded in `pendingEnvCleanup` without metadata is deleted from
/// `tenant_secrets` and cleared from the journal when the next holder opens
/// the tenant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupted_journal_secret_is_swept_when_tenant_reopens() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("profiles-sweep-{run}");
    let orphan_id = "porphan123456";
    let orphan_account = format!("providerProfiles.{orphan_id}.env");

    let first_dir = tempfile::tempdir().unwrap();
    let mut first = serve_when_free(
        &pool,
        &tenant,
        first_dir.path(),
        &format!("first-{run}"),
        short(),
    )
    .await;

    // Simulate a crash right after journaling `orphan_id` and writing its
    // secret, before the profile metadata committed.
    first
        .services()
        .secret_source()
        .store(&orphan_account, r#"{"fingerprint":"f1","entries":[]}"#)
        .unwrap();
    sqlx::query(
        "INSERT INTO tenant_provider_profiles (tenant_id, body, updated_at) \
         VALUES ($1, $2, $3) \
         ON CONFLICT (tenant_id) DO UPDATE SET body = excluded.body, updated_at = excluded.updated_at",
    )
    .bind(&tenant)
    .bind(
        json!({
            "version": 1,
            "profiles": [],
            "pendingEnvCleanup": [orphan_id],
        })
        .to_string(),
    )
    .bind(intent_core::now_iso())
    .execute(&pool)
    .await
    .unwrap();

    first.fence().fire("test: simulated crash");
    tokio::time::timeout(common::wait(), first.stopped())
        .await
        .expect("first holder stops");

    // Reopen on a second holder: startup recovery sweeps the journaled secret
    // and clears `pendingEnvCleanup`.
    let second_dir = tempfile::tempdir().unwrap();
    let second = serve_when_free(
        &pool,
        &tenant,
        second_dir.path(),
        &format!("second-{run}"),
        lease_timing(),
    )
    .await;

    let secret_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM tenant_secrets WHERE tenant_id = $1 AND account = $2",
    )
    .bind(&tenant)
    .bind(&orphan_account)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        secret_rows, 0,
        "journaled orphan secret must be swept on reopen"
    );

    let body: String =
        sqlx::query_scalar("SELECT body FROM tenant_provider_profiles WHERE tenant_id = $1")
            .bind(&tenant)
            .fetch_one(&pool)
            .await
            .unwrap();
    let parsed: Value = serde_json::from_str(&body).unwrap();
    assert!(
        parsed.get("pendingEnvCleanup").is_none()
            || parsed["pendingEnvCleanup"]
                .as_array()
                .is_some_and(Vec::is_empty),
        "pendingEnvCleanup journal must be cleared after sweep: {parsed}"
    );

    second.fence().fire("test: done");
}
