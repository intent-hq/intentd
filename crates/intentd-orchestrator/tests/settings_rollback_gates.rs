//! Settings rollbacks on a Postgres tenant shared by two processes
//! (docs/ARCHITECTURE.md, gate conversion table: `settings_revision_gate`
//! and `settings_secret_gates`). Each `Services` runs on its own unclaimed
//! store of the tenant, as two daemons would, so one process's in-memory
//! settings gates do not order the other's writes.
//!
//! A failed `settings.update` puts back what it wrote. Process A writes,
//! parks before its failure (a server hook or a sibling delete), process B
//! commits its own value meanwhile, then A fails and compensates. The
//! restore must leave B's newer value in place: it is a guarded restore
//! that writes only while the row still holds what A wrote.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use intent_core::{with_caller, Caller, Error, Result, SecretStore, ServerControl, WorkspaceApi};
use intent_services::Services;
use intent_store::postgres::{self, PgPool, PostgresOptions, SecretKeyring, TenantId};
use intent_store::{OrchestratorOnly, Store};
use intentd_orchestrator::secrets::TenantSecrets;
use intentd_test_support::PausePoint;
use serde_json::{json, Value};

const LINEAR: &str = "linear.token";
const GITHUB: &str = "sourceControl.github.token";
const GITHUB_METHOD: &str = "sourceControl.github.tokenMethod";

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

/// An unclaimed store of `tenant` with its own process-local state, as if
/// opened by the daemon `process`.
async fn open(pool: &PgPool, tenant: &str, process: &str) -> Store {
    Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        process,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant store")
}

fn tenant(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )
}

fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x5a; 32]).unwrap())
}

/// Process `store`'s `Services` over the tenant's encrypted secret rows,
/// optionally behind a test wrapper.
fn services(store: Store, secrets: Arc<dyn SecretStore>) -> Services {
    Services::new_isolated(store).with_secret_store(secrets)
}

async fn update(services: &Services, changes: Value) -> Result<Value> {
    with_caller(Caller::Daemon, services.settings_update(changes)).await
}

/// A server control whose listener start parks at `park`, then fails, so
/// the batch that enabled the listener runs its hook-failure rollback.
struct ParkThenFailStart(Arc<PausePoint>);

impl ServerControl for ParkThenFailStart {
    fn start_ws_listener(&self) -> Pin<Box<dyn Future<Output = Result<u16>> + Send + '_>> {
        Box::pin(async {
            self.0.pause().await;
            Err(Error::Internal("listener start failed (test)".into()))
        })
    }

    fn stop_ws_listener(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
    }

    fn ws_listener_port(&self) -> Pin<Box<dyn Future<Output = Option<u16>> + Send + '_>> {
        Box::pin(async { None })
    }

    fn is_tcp_connection(&self) -> bool {
        false
    }
}

/// Run `changes` in process A until its listener hook parks, let `meanwhile`
/// (process B's write) commit, then let the hook fail. Returns A's result.
async fn fail_after<F>(a: &Services, changes: Value, meanwhile: F) -> Result<Value>
where
    F: Future<Output = ()>,
{
    let park = PausePoint::new("listener start hook");
    a.attach_server_control(Arc::new(ParkThenFailStart(park.clone())));
    let mut batch = tokio::spawn({
        let a = a.clone();
        async move { update(&a, changes).await }
    });
    assert!(
        park.reached(&mut batch).await.is_none(),
        "A parks in its hook"
    );
    meanwhile.await;
    park.open();
    batch.await.expect("A's settings.update task")
}

// Failure mode 5a: A stores secret S=a, its server hook fails, and A's
// rollback restores S's earlier value. B stored S=b in between; A's restore
// must not erase it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_batch_does_not_restore_a_secret_over_another_process_write() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("secret-rollback");
    let (store_a, store_b) = (
        open(&pool, &tenant, "process-a").await,
        open(&pool, &tenant, "process-b").await,
    );
    let secrets_a = TenantSecrets::new(&store_a, keyring()).unwrap();
    let secrets_b = TenantSecrets::new(&store_b, keyring()).unwrap();
    secrets_a.store(LINEAR, "old").unwrap();
    let a = services(store_a, Arc::new(secrets_a));
    let b = services(store_b, Arc::new(secrets_b.clone()));

    let failed = fail_after(
        &a,
        json!([
            { "path": LINEAR, "value": "a" },
            { "path": "server.wsApi.enabled", "value": true }
        ]),
        async {
            update(&b, json!([{ "path": LINEAR, "value": "b" }]))
                .await
                .expect("B's settings.update");
        },
    )
    .await;

    assert!(failed.is_err(), "A's batch fails in its hook: {failed:?}");
    assert_eq!(
        secrets_b.load(LINEAR).unwrap().as_deref(),
        Some("b"),
        "A's rollback must keep B's newer secret"
    );
}

// Failure mode 5a, same value: B stores the very value A wrote. B's write is
// still a newer write that A's rollback must not undo; a value comparison
// alone would take it for A's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_batch_keeps_another_process_write_of_the_same_secret_value() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("secret-same-value");
    let (store_a, store_b) = (
        open(&pool, &tenant, "process-a").await,
        open(&pool, &tenant, "process-b").await,
    );
    let secrets_a = TenantSecrets::new(&store_a, keyring()).unwrap();
    let secrets_b = TenantSecrets::new(&store_b, keyring()).unwrap();
    secrets_a.store(LINEAR, "old").unwrap();
    let a = services(store_a, Arc::new(secrets_a));

    let failed = fail_after(
        &a,
        json!([
            { "path": LINEAR, "value": "same" },
            { "path": "server.wsApi.enabled", "value": true }
        ]),
        async {
            secrets_b
                .store(LINEAR, "same")
                .expect("B stores the secret");
        },
    )
    .await;

    assert!(failed.is_err(), "A's batch fails in its hook: {failed:?}");
    assert_eq!(
        secrets_b.load(LINEAR).unwrap().as_deref(),
        Some("same"),
        "A's rollback must keep B's write"
    );
}

// Control: with no other writer, the failed batch still restores its secret.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_batch_restores_its_own_secret_write() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("secret-own-rollback");
    let store_a = open(&pool, &tenant, "process-a").await;
    let secrets_a = TenantSecrets::new(&store_a, keyring()).unwrap();
    secrets_a.store(LINEAR, "old").unwrap();
    let a = services(store_a, Arc::new(secrets_a.clone()));

    let failed = fail_after(
        &a,
        json!([
            { "path": LINEAR, "value": "a" },
            { "path": "server.wsApi.enabled", "value": true }
        ]),
        async {},
    )
    .await;

    assert!(failed.is_err(), "A's batch fails in its hook: {failed:?}");
    assert_eq!(secrets_a.load(LINEAR).unwrap().as_deref(), Some("old"));
}

/// A secret store whose first delete of `GITHUB_METHOD` parks at `park`,
/// then fails without deleting: the token is already stored, so A
/// compensates the token and its sibling.
struct FailSiblingDelete {
    inner: TenantSecrets,
    park: Arc<PausePoint>,
    failed: std::sync::atomic::AtomicBool,
}

impl SecretStore for FailSiblingDelete {
    fn load(&self, account: &str) -> Result<Option<String>> {
        self.inner.load(account)
    }

    fn store(&self, account: &str, value: &str) -> Result<()> {
        self.inner.store(account, value)
    }

    fn delete(&self, account: &str) -> Result<()> {
        if account == GITHUB_METHOD && !self.failed.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            self.park.pause_blocking();
            return Err(Error::Internal("sibling delete failed (test)".into()));
        }
        self.inner.delete(account)
    }
}

// Failure mode 5b: A stores the GitHub token, then clearing its method
// sibling fails, so A restores token and sibling. B stored its own token
// (and cleared the sibling) in between; A's restore must not erase B's token
// or pair it with the old sibling.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_forge_token_write_does_not_restore_over_another_process_token() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("forge-rollback");
    let (store_a, store_b) = (
        open(&pool, &tenant, "process-a").await,
        open(&pool, &tenant, "process-b").await,
    );
    let secrets_a = TenantSecrets::new(&store_a, keyring()).unwrap();
    let secrets_b = TenantSecrets::new(&store_b, keyring()).unwrap();
    secrets_a.store(GITHUB, "old").unwrap();
    secrets_a.store(GITHUB_METHOD, "device").unwrap();
    let park = PausePoint::new("github method sibling delete");
    let a = services(
        store_a,
        Arc::new(FailSiblingDelete {
            inner: secrets_a,
            park: park.clone(),
            failed: std::sync::atomic::AtomicBool::new(false),
        }),
    );
    let b = services(store_b, Arc::new(secrets_b.clone()));

    let mut write = tokio::spawn({
        let a = a.clone();
        async move { update(&a, json!([{ "path": GITHUB, "value": "a" }])).await }
    });
    assert!(
        park.reached(&mut write).await.is_none(),
        "A parks in the sibling delete"
    );
    update(&b, json!([{ "path": GITHUB, "value": "b" }]))
        .await
        .expect("B's settings.update");
    park.open();
    let failed = write.await.expect("A's settings.update task");

    assert!(
        failed.is_err(),
        "A's write fails on the sibling: {failed:?}"
    );
    assert_eq!(
        secrets_b.load(GITHUB).unwrap().as_deref(),
        Some("b"),
        "A's compensation must keep B's newer token"
    );
    assert_eq!(
        secrets_b.load(GITHUB_METHOD).unwrap(),
        None,
        "B's token must not be paired with the old method"
    );
}

// Failure mode 6: A writes a database-backed setting K=a, its server hook
// fails, and A restores K's earlier value. B wrote K=b in between; A's
// restore must not erase it. A's other key is still rolled back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_batch_does_not_restore_a_setting_over_another_process_write() {
    let Some(pool) = pool().await else { return };
    let tenant = tenant("setting-rollback");
    let (store_a, store_b) = (
        open(&pool, &tenant, "process-a").await,
        open(&pool, &tenant, "process-b").await,
    );
    let secrets = |store: &Store| -> Arc<dyn SecretStore> {
        Arc::new(TenantSecrets::new(store, keyring()).unwrap())
    };
    let a = services(store_a.clone(), secrets(&store_a));
    let b = services(store_b.clone(), secrets(&store_b));

    let failed = fail_after(
        &a,
        json!([
            { "path": "notifications.volume", "value": 0.75 },
            { "path": "server.wsApi.enabled", "value": true }
        ]),
        async {
            update(
                &b,
                json!([{ "path": "notifications.volume", "value": 0.25 }]),
            )
            .await
            .expect("B's settings.update");
        },
    )
    .await;

    assert!(failed.is_err(), "A's batch fails in its hook: {failed:?}");
    assert_eq!(
        store_b.get_setting("notifications.volume").await.unwrap(),
        Some("0.25".to_owned()),
        "A's rollback must keep B's newer value"
    );
    assert_eq!(
        store_b.get_setting("server.wsApi.enabled").await.unwrap(),
        None,
        "A's own write is still rolled back"
    );
}
