//! Tenant user specialists live in the tenant's Postgres rows
//! (`specialist_definition`), not under the pod's ephemeral tenant directory:
//! a user specialist created over WSS on one process is listed and resolves
//! after the tenant reopens on another process with a fresh data dir, no
//! `<tenant dir>/specialists` folder is written, a stale holder's writes are
//! fenced by the tenant lease, and the specialists watcher emits
//! `specialists:changed` when rows change.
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
use intent_core::Error;
use intent_store::postgres::{self, PgPool, SecretKeyring};
use intent_store::OrchestratorOnly;
use intent_transport::auth::TOKEN_ACCOUNT;
use intentd_server::listen::ListenConfig;
use intentd_server::serve::{serve_tenant, LeaseTiming, ServedTenant};
use lease_timing::{lease_timing, short_lease};
use serde_json::json;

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

/// Any `specialists` folder written under `root` (the ephemeral tenant dir).
fn tenant_specialists_dirs(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if entry.file_name().to_string_lossy() == "specialists" {
                    found.push(path.clone());
                }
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

/// Definition of done: a user specialist created over WSS on one process is
/// listed and resolves after the tenant reopens on another process with a fresh
/// data dir, mutations on the new holder persist to Postgres, and neither data
/// dir ever holds a `specialists/` folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn user_specialist_created_over_wss_survives_restart_on_fresh_data_dir() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("specialists-{run}");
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
            json!({ "clientId": "web-specialists" }),
        )
        .await,
    );

    let created_resp = ws_rpc(
        &mut ws,
        2,
        "specialist.create",
        json!({
            "id": "custom-auditor",
            "scope": "user",
            "spec": {
                "name": "Custom Auditor",
                "description": "Audits tenant code",
                "prompt": "Review every change carefully."
            }
        }),
    )
    .await;
    let created = result(&created_resp);
    assert_eq!(created["specialist"]["id"], "custom-auditor");
    assert_eq!(created["specialist"]["source"], "user");

    assert_eq!(
        tenant_specialists_dirs(first_dir.path()),
        Vec::<PathBuf>::new(),
        "orchestrator must not write a specialists/ folder under the tenant dir"
    );

    // Stop the first holder and reopen the tenant on a second instance with a
    // brand new data dir (simulating pod restart / tenant move).
    first.fence().fire("test: the first instance stops");
    tokio::time::timeout(common::wait(), first.stopped())
        .await
        .expect("the first instance stops");
    listeners.stop().await;

    let second_dir = tempfile::tempdir().unwrap();
    let mut second = serve_when_free(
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
            json!({ "clientId": "web-specialists-2" }),
        )
        .await,
    );

    let listed_resp = ws_rpc(&mut ws2, 2, "specialist.list", json!({})).await;
    let listed = result(&listed_resp);
    let ids: Vec<&str> = listed["specialists"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|def| def["source"] == "user")
        .filter_map(|def| def["id"].as_str())
        .collect();
    assert_eq!(ids, ["custom-auditor"]);

    let fetched_resp = ws_rpc(
        &mut ws2,
        3,
        "specialist.get",
        json!({ "id": "custom-auditor" }),
    )
    .await;
    let fetched = result(&fetched_resp);
    assert_eq!(fetched["specialist"]["name"], "Custom Auditor");
    assert_eq!(
        fetched["specialist"]["prompt"],
        "Review every change carefully."
    );

    // Edit and delete on the second holder persist too.
    result(
        &ws_rpc(
            &mut ws2,
            4,
            "specialist.edit",
            json!({
                "id": "custom-auditor",
                "scope": "user",
                "spec": {
                    "name": "Custom Auditor v2",
                    "description": "Updated",
                    "prompt": "Check invariants first."
                }
            }),
        )
        .await,
    );
    let updated_resp = ws_rpc(
        &mut ws2,
        5,
        "specialist.get",
        json!({ "id": "custom-auditor" }),
    )
    .await;
    let updated = result(&updated_resp);
    assert_eq!(updated["specialist"]["name"], "Custom Auditor v2");

    result(
        &ws_rpc(
            &mut ws2,
            6,
            "specialist.delete",
            json!({ "id": "custom-auditor", "scope": "user" }),
        )
        .await,
    );
    let after_delete = ws_rpc(
        &mut ws2,
        7,
        "specialist.get",
        json!({ "id": "custom-auditor" }),
    )
    .await;
    assert!(
        after_delete.get("error").is_some(),
        "deleted specialist should no longer resolve: {after_delete:?}"
    );
    assert_eq!(
        tenant_specialists_dirs(second_dir.path()),
        Vec::<PathBuf>::new(),
        "second holder must not write a specialists/ folder under the tenant dir"
    );

    listeners2.stop().await;
    second.fence().fire("test: done");
    tokio::time::timeout(common::wait(), second.stopped())
        .await
        .expect("the second instance stops");
}

/// A stale holder whose lease expired and was taken over by a new instance
/// cannot create, edit, or delete user specialists: every write fails the
/// tenant lease fence (`Error::NotOwner`) and leaves the new holder's rows
/// untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_holder_specialist_writes_fail_the_tenant_lease_fence() {
    use intent_core::WorkspaceApi as _;

    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("spec-fence-{run}");
    let first_dir = tempfile::tempdir().unwrap();
    let mut first = serve_when_free(
        &pool,
        &tenant,
        first_dir.path(),
        &format!("first-{run}"),
        short(),
    )
    .await;
    let first_services = first.services().clone();
    intent_core::with_caller(
        intent_core::Caller::Daemon,
        first_services.specialist_create(
            "seeded".into(),
            json!({"name": "Seeded", "description": "d", "prompt": "v1"}),
            Some("user".into()),
            None,
        ),
    )
    .await
    .expect("initial create succeeds");

    // Stop the first holder and let a distinct process claim the tenant lease
    // (using `open_postgres_owned_as_process` so the second claim has its own
    // process identity instead of replacing this test process's claim slot).
    first.fence().fire("test: simulate lease loss");
    tokio::time::timeout(common::wait(), first.stopped())
        .await
        .expect("first stops");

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

    // Every mutation on the stale first holder's Services must fail NotOwner.
    let stale_create = intent_core::with_caller(
        intent_core::Caller::Daemon,
        first_services.specialist_create(
            "rogue".into(),
            json!({"name": "Rogue", "description": "d", "prompt": "stale"}),
            Some("user".into()),
            None,
        ),
    )
    .await;
    assert!(
        matches!(stale_create, Err(Error::NotOwner(_))),
        "stale create must fail NotOwner, got {stale_create:?}"
    );

    let stale_edit = intent_core::with_caller(
        intent_core::Caller::Daemon,
        first_services.specialist_edit(
            "seeded".into(),
            json!({"name": "Hijacked", "description": "d", "prompt": "stale"}),
            "user".into(),
            None,
        ),
    )
    .await;
    assert!(
        matches!(stale_edit, Err(Error::NotOwner(_))),
        "stale edit must fail NotOwner, got {stale_edit:?}"
    );

    let stale_delete = intent_core::with_caller(
        intent_core::Caller::Daemon,
        first_services.specialist_delete("seeded".into(), "user".into(), None),
    )
    .await;
    assert!(
        matches!(stale_delete, Err(Error::NotOwner(_))),
        "stale delete must fail NotOwner, got {stale_delete:?}"
    );

    // Only the pre-takeover row exists in Postgres, with its original content.
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT id, content FROM specialist_definition WHERE tenant_id = $1 ORDER BY id",
    )
    .bind(&tenant)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        rows.len(),
        1,
        "only the pre-takeover row should exist: {rows:?}"
    );
    assert_eq!(rows[0].0, "seeded");
    assert!(rows[0].1.contains("name: \"Seeded\""), "{}", rows[0].1);
}

/// Creating, editing, and deleting a user specialist on a served Postgres
/// tenant causes the tenant's `SpecialistsWatcher` to emit
/// `specialists:changed` for its workspaces.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn user_specialist_row_change_emits_specialists_changed_for_served_tenant() {
    use intent_core::{events::SPECIALISTS_CHANGED, WorkspaceApi as _};
    use intent_services::SubscriptionFilter;

    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("spec-watch-{run}");
    let dir = tempfile::tempdir().unwrap();
    let ws_dir = tempfile::tempdir().unwrap();
    let mut served = serve_when_free(
        &pool,
        &tenant,
        dir.path(),
        &format!("watch-{run}"),
        lease_timing(),
    )
    .await;

    let mut sub = served.bus().subscribe(SubscriptionFilter::default());

    // Insert a workspace row directly and publish `workspace:created` so the
    // tenant's `WatcherRegistry` registers it without needing a git remote.
    let ws_id = intent_core::WorkspaceId::from(format!("ws-spec-watch-{run}"));
    let now = intent_core::now_iso();
    let mut workspace = intent_core::chief_workspace();
    workspace.id = ws_id.clone();
    workspace.title = "Watch Target".into();
    workspace.path = Some(ws_dir.path().to_string_lossy().into_owned());
    served
        .services()
        .store()
        .insert_workspace(&workspace)
        .await
        .expect("insert workspace");
    served
        .bus()
        .publish(&intent_store::NewEvent {
            workspace_id: ws_id.clone(),
            timestamp: now,
            event_type: intent_core::events::WORKSPACE_OPENED.to_owned(),
            actor: intent_core::EventActor {
                actor_type: intent_core::ActorType::System,
                id: None,
                name: None,
                email: None,
                metadata: None,
                model: None,
            },
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: json!({ "workspaceId": ws_id.as_str(), "workspace": workspace }),
        })
        .await
        .expect("publish workspace:created");

    // timing-guard: wait for WatcherRegistry to process workspace:opened and prime its fingerprint
    tokio::time::sleep(Duration::from_millis(500)).await;

    intent_core::with_caller(
        intent_core::Caller::Daemon,
        served.services().specialist_create(
            "watcher-probe".into(),
            json!({"name": "Watcher Probe", "description": "d", "prompt": "p"}),
            Some("user".into()),
            None,
        ),
    )
    .await
    .expect("create user specialist");

    let got_event = tokio::time::timeout(common::wait(), async {
        loop {
            let Some(batch) = sub.recv().await else {
                return false;
            };
            if batch
                .iter()
                .any(|ev| ev.event_type == SPECIALISTS_CHANGED && ev.workspace_id == ws_id)
            {
                return true;
            }
        }
    })
    .await
    .unwrap_or(false);
    assert!(
        got_event,
        "creating a Postgres-backed user specialist must emit specialists:changed for {ws_id}"
    );

    served.fence().fire("test: done");
    tokio::time::timeout(common::wait(), served.stopped())
        .await
        .expect("served stops");
}
