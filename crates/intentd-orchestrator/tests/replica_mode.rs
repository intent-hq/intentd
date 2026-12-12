//! A tenant served as a replica (stage D, `serve::serve_replica`): another
//! process holds the tenant lease, and this one serves the tenant's
//! clients through a request store handle. It claims nothing, starts none
//! of the owner's work, dispatches every call inside the request-write
//! scope, follows the lease holder and the tenant state, and adopts newer
//! settings without running the owner's settings hooks. See
//! `docs/ARCHITECTURE.md` (monorepo), "Replica mode".
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(unix, feature = "postgres"))]

mod common;
mod lease_timing;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use common::{result, until};
use intent_app::tenant::Admission;
use intent_core::{with_caller, Caller, WorkspaceApi, WorkspaceId};
use intent_services::test_support::fixtures;
use intent_services::SettingsRegistry;
use intent_store::postgres::{self, PgPool, PostgresOptions, SecretKeyring, TenantId, TenantLease};
use intent_store::{OrchestratorOnly, Store, TenantState};
use intent_transport::router::handle_message;
use intentd_orchestrator::listen::ListenConfig;
use intentd_orchestrator::serve::{serve_replica_with, serve_tenant, ReplicaTiming, ServedReplica};
use intentd_orchestrator::settings::TenantSettings;
use lease_timing::lease_timing;
use serde_json::{json, Value};

const LONG_TTL: Duration = Duration::from_secs(60);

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

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x44; 32]).unwrap())
}

/// Process `process` claims `tenant` as instance `process` for `ttl`: the
/// owner the replica serves beside. Its own process-local gates, as another
/// daemon's would be.
async fn claim_as(
    pool: &PgPool,
    tenant: &str,
    process: &str,
    ttl: Duration,
) -> (Store, TenantLease) {
    Store::open_postgres_owned_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        process,
        process,
        ttl,
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("claim the tenant")
}

/// The replica's watcher re-reads the lease and the tenant state quickly,
/// so the tests see changes without waiting a second each.
fn fast() -> ReplicaTiming {
    ReplicaTiming {
        poll: Duration::from_millis(100),
    }
}

/// This test process serves `tenant` as a replica, as instance `instance`.
async fn replica(pool: &PgPool, tenant: &str, dir: &Path, instance: &str) -> ServedReplica {
    common::request_writes_from_env();
    intent_transport::request_role::enable_request_write_scope();
    serve_replica_with(
        pool.clone(),
        tenant,
        dir,
        instance,
        keyring(),
        OrchestratorOnly::for_tests(),
        fast(),
    )
    .await
    .expect("serve the tenant as a replica")
}

/// Every lease row of `tenant` held by `holder` (any scope).
async fn leases_held_by(pool: &PgPool, tenant: &str, holder: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM lease WHERE tenant_id = $1 AND holder = $2")
        .bind(tenant)
        .bind(holder)
        .fetch_one(pool)
        .await
        .expect("count the lease rows")
}

async fn seed_workspace(store: &Store) -> WorkspaceId {
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("seed the workspace");
    ws
}

/// Call `method` on `api` through the router, as the daemon.
async fn call(api: &impl WorkspaceApi, method: &str, params: Value) -> Value {
    let msg = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }).to_string();
    let reply = with_caller(Caller::Daemon, handle_message(api, &msg))
        .await
        .expect("a reply");
    serde_json::from_str(&reply).expect("a JSON reply")
}

async fn create_note(api: &impl WorkspaceApi, ws: &WorkspaceId, title: &str) -> String {
    let reply = call(
        api,
        "note.create",
        json!({ "workspaceId": ws, "title": title, "content": "body" }),
    )
    .await;
    result(&reply)["note"]["id"]
        .as_str()
        .unwrap_or_else(|| panic!("a note id: {reply}"))
        .to_owned()
}

/// Every admission open, for calling the owner starters directly.
struct Open;

impl Admission for Open {
    fn allowed(&self) -> bool {
        true
    }
}

/// A replica claims no lease row, starts no owner work (no agent manager,
/// no loops, no starter refused on the way) and names the lease holder.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_claims_nothing_and_starts_no_owner_work() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-claims-{run}");
    let owner = format!("orch-a-{run}");
    let (_owner_store, _lease) = claim_as(&pool, &tenant, &owner, LONG_TTL).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;

    let services = served.services();
    assert!(services.is_replica());
    assert!(WorkspaceApi::is_replica(services));
    assert_eq!(served.lease_holder().as_deref(), Some(owner.as_str()));
    assert_eq!(
        WorkspaceApi::replica_lease_holder(services).as_deref(),
        Some(owner.as_str())
    );
    assert!(services.agent_manager().is_none(), "no agent manager");
    assert!(served.settings_follower_running());
    assert_eq!(
        leases_held_by(&pool, &tenant, &format!("orch-b-{run}")).await,
        0
    );
    let replica_state = services.replica().expect("replica state");
    assert_eq!(replica_state.refused_starts(), 0);

    served.shutdown().await;
    assert!(!served.settings_follower_running());
    assert_eq!(replica_state.refused_starts(), 0);
    assert_eq!(
        leases_held_by(&pool, &tenant, &format!("orch-b-{run}")).await,
        0
    );
}

/// The owner starters refuse to run on a replica's `Services`: each does
/// nothing, logs an error and counts the refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn owner_starters_do_nothing_on_a_replica() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-starters-{run}");
    let (_owner_store, _lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let services = served.services();
    let state = services.replica().unwrap().clone();

    intent_app::tenant::restore_registries(services, &Open).await;
    assert_eq!(state.refused_starts(), 1);
    intent_app::tenant::seed_startup_jobs(services, &Open).await;
    assert_eq!(state.refused_starts(), 2);
    assert!(
        services
            .store()
            .job_rows_exist(
                intent_services::event_subscriptions::EVENT_SUBSCRIPTION_CATCH_UP_JOB,
                &["sub-any"],
            )
            .await
            .unwrap()
            .is_empty(),
        "a replica never seeds event-subscription.catch-up rows"
    );
    let background = intent_app::tenant::start_background(services, dir.path(), &Open, &Open);
    assert_eq!(background.loops_running(), 0);
    assert_eq!(state.refused_starts(), 3);
    let sweeps = intent_app::tenant::start_job_runner(
        services,
        &Open,
        &Open,
        intent_services::retention::TenantSweepTiming::default(),
    );
    assert!(
        sweeps.is_none(),
        "a replica runs no store sweep or scan jobs"
    );
    assert_eq!(state.refused_starts(), 4);
    let jobs = services.spawn_job_runner(Vec::new(), intent_services::jobs::JobLimits::default());
    assert!(jobs.is_none(), "a replica builds no job runner");
    assert_eq!(state.refused_starts(), 5);
    served.shutdown().await;
}

/// Every call a replica dispatches runs inside the request-write scope,
/// whatever its label: a request-safe write, a read and an owner-only
/// method alike. The request-safe write opens request writes and reaches
/// no process-local gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_dispatch_on_a_replica_runs_in_the_request_scope() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-scope-{run}");
    let (owner_store, _lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let ws = seed_workspace(&owner_store).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let services = served.services();
    let totals = services.replica().unwrap().scope_totals().clone();
    assert_eq!(totals.dispatches(), 0);

    let note = create_note(services, &ws, "from the replica").await;
    assert_eq!(totals.dispatches(), 1);
    let writes = totals.writes_opened();
    assert!(writes >= 1, "the write ran in the scope");
    assert_eq!(
        totals.owner_local(),
        0,
        "a request-safe write reaches no local gate"
    );
    assert_eq!(totals.owner_writes(), 0);

    let read = call(
        services,
        "note.get",
        json!({ "workspaceId": ws, "noteId": note }),
    )
    .await;
    let got = result(&read);
    assert_eq!(
        got.get("note").unwrap_or(got)["title"],
        "from the replica",
        "{read}"
    );
    assert_eq!(totals.dispatches(), 2, "a read is scoped too");

    // An owner-only method is refused (method routing), inside the scope
    // as well: it runs nothing and writes nothing.
    let refused = call(services, "workspace.archive", json!({ "workspaceId": ws })).await;
    assert_eq!(
        refused["error"]["data"]["code"], "owner-required",
        "{refused}"
    );
    assert_eq!(totals.dispatches(), 3, "a refused method is scoped too");
    let workspace = owner_store
        .get_workspace(&ws)
        .await
        .expect("read the workspace");
    assert!(
        !workspace.archived,
        "nothing archived the workspace from the replica"
    );

    // The note is in the tenant's rows: the owner reads it.
    let stored = owner_store
        .get_note(&ws, &intent_core::NoteId::from(note.as_str()))
        .await
        .expect("the replica's note is stored");
    assert_eq!(stored.title, "from the replica");
    served.shutdown().await;
}

/// A replica's writes are request writes: they go on across a takeover
/// (the owner releases, a third process claims), and the replica follows
/// the lease holder through it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_writes_through_a_takeover_and_follows_the_holder() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-takeover-{run}");
    let (a, b, c) = (
        format!("orch-a-{run}"),
        format!("orch-b-{run}"),
        format!("orch-c-{run}"),
    );
    let (owner_store, lease) = claim_as(&pool, &tenant, &a, LONG_TTL).await;
    let ws = seed_workspace(&owner_store).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &b).await;
    let services = served.services().clone();
    create_note(&services, &ws, "before").await;

    owner_store
        .tenant_fence()
        .expect("claimed")
        .fire("test: the owner stops");
    assert!(owner_store.release_tenant_lease(lease.epoch).await.unwrap());
    until("the replica to see the lease released", || {
        served.lease_holder().is_none()
    })
    .await;
    create_note(&services, &ws, "between owners").await;

    let (_third, _third_lease) = claim_as(&pool, &tenant, &c, LONG_TTL).await;
    until("the replica to see the new holder", || {
        served.lease_holder().as_deref() == Some(c.as_str())
    })
    .await;
    create_note(&services, &ws, "after").await;
    assert_eq!(leases_held_by(&pool, &tenant, &b).await, 0);
    assert_eq!(services.replica().unwrap().refused_starts(), 0);
    served.shutdown().await;
}

/// Closing the tenant closes the replica: its listeners stop and
/// [`ServedReplica::closed`] resolves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closed_tenant_stops_the_replica_listeners() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-closed-{run}");
    let (owner_store, _lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let config = ListenConfig {
        socket_path: dir.path().join("r.sock"),
        bind_addresses: vec![std::net::IpAddr::from([127, 0, 0, 1])],
        ws_port: 0,
        tls_dir: dir.path().join("tls"),
        insecure: true,
    };
    let listeners = served.listen(&config).await.expect("the replica listens");
    let stop = listeners.stopper();
    assert!(config.socket_path.exists());

    for state in [TenantState::Closing, TenantState::Closed] {
        owner_store.move_tenant_state(state).await.unwrap();
    }
    tokio::time::timeout(common::wait(), served.closed())
        .await
        .expect("the replica sees the tenant closed");
    tokio::time::timeout(common::wait(), stop.stopped())
        .await
        .expect("the replica's listeners stop");
    served.shutdown().await;
}

/// A burst of request-safe calls leaves no task running on a replica: the
/// runtime's live tasks return to the replica's baseline (its event writer,
/// settings follower and lease watcher).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_of_requests_leaves_no_task_behind_on_a_replica() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-tasks-{run}");
    let (owner_store, _lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let ws = seed_workspace(&owner_store).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &format!("orch-b-{run}")).await;
    let services = served.services().clone();
    // Warm up once (first-use caches, the event writer), then measure.
    create_note(&services, &ws, "warm-up").await;
    let alive = || {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    };
    // Settled: the same count on 10 reads in a row.
    let (mut last, mut same) = (alive(), 0);
    until("the replica's task count to settle", || {
        let now = alive();
        same = if now == last { same + 1 } else { 0 };
        last = now;
        same >= 10
    })
    .await;
    let baseline = last;

    for i in 0..20 {
        let note = create_note(&services, &ws, &format!("burst {i}")).await;
        let reply = call(
            &services,
            "note.update",
            json!({ "workspaceId": ws, "noteId": note, "content": format!("edited {i}") }),
        )
        .await;
        result(&reply);
    }
    until("every task the burst started to end", || {
        alive() <= baseline
    })
    .await;
    assert_eq!(services.replica().unwrap().refused_starts(), 0);
    assert_eq!(services.replica().unwrap().scope_totals().owner_local(), 0);
    served.shutdown().await;
}

/// Another process's settings write.
async fn write_settings(pool: &PgPool, tenant: &str, process: &str, path: &str, value: Value) {
    let store = Store::open_postgres_request_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        PostgresOptions::default(),
        process,
        OrchestratorOnly::for_tests(),
    )
    .await
    .unwrap();
    let registry =
        SettingsRegistry::load_from_store(Arc::new(TenantSettings::new(&store).unwrap())).unwrap();
    registry
        .apply(&[(path.to_owned(), value)])
        .expect("another process writes the tenant's settings");
}

async fn wait_for_setting(api: &intent_services::Services, path: &str, want: &Value) {
    tokio::time::timeout(common::wait(), async {
        loop {
            let got = with_caller(Caller::Daemon, WorkspaceApi::settings_get(api, path.into()))
                .await
                .unwrap();
            if &got["value"] == want {
                return;
            }
            // timing-guard: poll interval while the settings follower re-reads the revision
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{path} never became {want}"));
}

/// A replica's settings follower adopts another process's write but runs
/// none of the owner's settings hooks: an `identity.provider` change starts
/// no identity re-key there, while the owner's follower starts one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_adopts_settings_without_the_owner_hooks() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-settings-{run}");
    let dir = tempfile::tempdir().unwrap();
    // The owner, served in this process as the binary serves it.
    common::request_writes_from_env();
    let owner = serve_tenant(
        pool.clone(),
        &tenant,
        &dir.path().join("a"),
        &format!("orch-a-{run}"),
        lease_timing(),
        keyring(),
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("serve the owner");
    let served = replica(
        &pool,
        &tenant,
        &dir.path().join("b"),
        &format!("orch-b-{run}"),
    )
    .await;
    let before_owner = owner.services().identity_rekeys_started();

    write_settings(
        &pool,
        &tenant,
        "writer",
        "identity.provider",
        json!("gitlab"),
    )
    .await;
    wait_for_setting(served.services(), "identity.provider", &json!("gitlab")).await;
    wait_for_setting(owner.services(), "identity.provider", &json!("gitlab")).await;
    // A follower adopts one revision at a time, hooks included, before it
    // polls again: once each has adopted a later write, the hooks of the
    // `identity.provider` adoption have run (or were skipped).
    write_settings(&pool, &tenant, "writer", "git.autoCommit", json!(false)).await;
    wait_for_setting(served.services(), "git.autoCommit", &json!(false)).await;
    wait_for_setting(owner.services(), "git.autoCommit", &json!(false)).await;
    until("the owner's re-key to start", || {
        owner.services().identity_rekeys_started() > before_owner
    })
    .await;
    assert_eq!(
        served.services().identity_rekeys_started(),
        0,
        "the replica adopts without the re-key"
    );
    assert_eq!(served.services().replica().unwrap().refused_starts(), 0);
    served.shutdown().await;
    owner.fence().fire("test: done");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replica_shutdown_with_stuck_write_runs_all_later_steps_and_aborts_task() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("t-replica-stuck-write-{run}");
    let dir = tempfile::tempdir().unwrap();
    let (_owner_store, _owner_lease) =
        claim_as(&pool, &tenant, &format!("owner-{run}"), LONG_TTL).await;
    let served = replica(&pool, &tenant, dir.path(), &format!("replica-{run}")).await;

    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let (held, mut dropped_rx) = tokio::sync::oneshot::channel::<()>();
    let stuck = served
        .services()
        .spawn_store_task_for_test(async move {
            let _held = held;
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        })
        .expect("store_tasks open before shutdown");
    started_rx.await.unwrap();

    // fixed-deadline: allow — verifying bounded per-step replica shutdown
    tokio::time::timeout(
        Duration::from_secs(2),
        served.shutdown_with_budget(Duration::from_millis(400)),
    )
    .await
    .expect("replica shutdown must complete within budget even when a write never finishes");

    assert!(
        !served.settings_follower_running(),
        "settings follower stopped"
    );
    assert!(
        matches!(
            dropped_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ),
        "stuck store_tasks future must be aborted and dropped before shutdown returns"
    );
    assert!(stuck.await.unwrap_err().is_cancelled());
    assert!(served.services().store_tasks_closed(), "store_tasks closed");
    assert!(
        served.services().secret_mutations_closed(),
        "secrets.shutdown_mutations must still run after store_tasks times out"
    );
    assert!(
        served.services().terminal_tasks_closed(),
        "terminal_tasks.drain_finite must still run after store_tasks times out"
    );
    assert!(
        served.services().group_persistence_closed(),
        "shutdown_group_persistence must still run after store_tasks times out"
    );
}

/// Neither private monitor lane (`BroadcastEvent::Monitor`,
/// `BroadcastEvent::HistoryChanged`) has a recipient on any process of a
/// Postgres tenant, owner or replica: both recipients hang off the native
/// repository wire, which needs the store's repository lifecycle observer,
/// and a Postgres store refuses it. So the lanes' process-local delivery
/// drops nothing a client could receive (design note N0 §7). A change that
/// gives Postgres the observer must first carry the lanes across processes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_process_of_a_postgres_tenant_has_a_monitor_recipient() {
    use intent_core::repository_request::RepositoryWireEntry;
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("replica-monitor-lanes-{run}");
    let dir = tempfile::tempdir().unwrap();
    common::request_writes_from_env();
    let owner = serve_tenant(
        pool.clone(),
        &tenant,
        &dir.path().join("a"),
        &format!("orch-a-{run}"),
        lease_timing(),
        keyring(),
        OrchestratorOnly::for_tests(),
    )
    .await
    .expect("serve the owner");
    let served = replica(
        &pool,
        &tenant,
        &dir.path().join("b"),
        &format!("orch-b-{run}"),
    )
    .await;
    for (role, services) in [("owner", owner.services()), ("replica", served.services())] {
        // As `listen::start_client_listeners` installs it.
        let api = Arc::new(services.clone());
        assert!(
            api.initialize_repository_wire().await.is_err(),
            "the {role} has no native repository wire on Postgres"
        );
        for entry in [
            RepositoryWireEntry::Bearer,
            RepositoryWireEntry::AdmittedLocal,
        ] {
            assert!(
                api.repository_read_connection(entry).is_none(),
                "the {role} builds no repository read connection, so no monitor \
                 or history recipient"
            );
        }
    }
    served.shutdown().await;
    owner.fence().fire("test: done");
}
