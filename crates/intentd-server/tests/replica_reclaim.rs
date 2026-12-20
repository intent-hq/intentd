//! A replica claims a free lease (stage D, "drop and reclaim"): once the
//! lease watcher reads no live lease on a tenant that is still open (its
//! owner crashed or lost the lease), the replica tries to claim it
//! (`ServedReplica::try_claim`). On a win this process builds the tenant's
//! owner as a normal start does, and the replica stops; on a loss nothing is
//! claimed, written or started, and it keeps serving as a replica. See
//! `docs/ARCHITECTURE.md` (monorepo), "Replica mode".
//!
//! The race between two replica processes runs the binary
//! (`replica_start.rs`); these tests drive one replica through the library.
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
use intent_core::{with_caller, AgentId, Caller, WorkspaceApi, WorkspaceId};
use intent_services::test_support::fixtures;
use intent_store::postgres::{self, PgPool, PostgresOptions, SecretKeyring, TenantId, TenantLease};
use intent_store::{OrchestratorOnly, Store};
use intent_transport::router::handle_message;
use intentd_server::serve::{
    serve_replica_with, serve_replica_with_kind, serve_tenant_with_kind, Reclaim, ReplicaTiming,
    ServedReplica,
};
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

/// Process `process` claims `tenant` as instance `process` for `ttl`, with
/// its own process-local gates, as another daemon would.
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

/// The owner `store` (claimed at `lease`) stops and gives the lease back,
/// leaving the tenant open: as a crashed owner whose lease lapsed.
async fn free(store: &Store, lease: &TenantLease) {
    store
        .tenant_fence()
        .expect("claimed")
        .fire("test: the owner is gone");
    assert!(store.release_tenant_lease(lease.epoch).await.unwrap());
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
        ReplicaTiming {
            poll: Duration::from_millis(100),
        },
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

/// Whether agent session `agent` is still flagged active: the owner's
/// startup recovery (`reset_all_active_flags`) clears every flag, so a set
/// flag says no owner recovery ran.
async fn session_active(pool: &PgPool, tenant: &str, agent: &AgentId) -> bool {
    let active: i64 =
        sqlx::query_scalar("SELECT is_active FROM agent_session WHERE tenant_id = $1 AND id = $2")
            .bind(tenant)
            .bind(&agent.0)
            .fetch_one(pool)
            .await
            .expect("read the session flag");
    active != 0
}

/// Call `method` on `api` through the router, as the daemon.
async fn call(api: &impl WorkspaceApi, method: &str, params: Value) -> Value {
    let msg = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }).to_string();
    let reply = with_caller(Caller::Daemon, handle_message(api, &msg))
        .await
        .expect("a reply");
    serde_json::from_str(&reply).expect("a JSON reply")
}

fn create_note(ws: &WorkspaceId, title: &str) -> Value {
    json!({ "workspaceId": ws, "title": title, "content": "body" })
}

/// Seed a workspace and an agent session flagged active, as an owner that
/// crashed mid-turn leaves them.
async fn seed(store: &Store) -> (WorkspaceId, AgentId) {
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("seed the workspace");
    let agent = AgentId(format!("agent-{}", uuid::Uuid::new_v4().simple()));
    let mut session = fixtures::session(&agent, &ws);
    session.is_active = true;
    store
        .insert_agent_session(&session)
        .await
        .expect("seed the agent session");
    (ws, agent)
}

/// While another instance holds the lease, a claim attempt claims, writes
/// and starts nothing: the replica keeps serving. Once the owner is gone
/// (the lease released, the tenant still open), the lease watcher reports
/// it free, the claim wins, and this process serves the tenant as its
/// owner: its recovery runs only then. The replica's old request handle
/// now compares the owner (the claim is the process's), so once a third
/// process takes the tenant over, it refuses to write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_claims_a_freed_lease_and_its_old_handle_then_compares_the_owner() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("reclaim-{run}");
    let (a, b, c) = (
        format!("orch-a-{run}"),
        format!("orch-b-{run}"),
        format!("orch-c-{run}"),
    );
    let (owner_store, lease) = claim_as(&pool, &tenant, &a, LONG_TTL).await;
    let (ws, agent) = seed(&owner_store).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &b).await;
    let old = served.services().clone();

    // Held: the claim attempt loses, and nothing of the owner's started.
    match served
        .try_claim(
            pool.clone(),
            dir.path(),
            &b,
            lease_timing(),
            keyring(),
            OrchestratorOnly::for_tests(),
        )
        .await
    {
        Reclaim::Held(held) => assert_eq!(held.owner, a),
        other => panic!("a held lease is not claimed: {}", other.describe()),
    }
    assert_eq!(leases_held_by(&pool, &tenant, &b).await, 0);
    assert!(
        session_active(&pool, &tenant, &agent).await,
        "no owner recovery before the claim"
    );
    assert!(old.agent_manager().is_none());
    assert_eq!(old.replica().unwrap().refused_starts(), 0);
    assert!(old.store().tenant_fence().is_none(), "nothing claimed");
    result(&call(&old, "note.create", create_note(&ws, "still a replica")).await);

    // The owner is gone: the watcher reports the lease free.
    free(&owner_store, &lease).await;
    tokio::time::timeout(common::wait(), served.lease_freed())
        .await
        .expect("the replica sees the lease freed");
    assert!(
        session_active(&pool, &tenant, &agent).await,
        "no owner recovery before the claim"
    );

    let mut owner = match served
        .try_claim(
            pool.clone(),
            dir.path(),
            &b,
            lease_timing(),
            keyring(),
            OrchestratorOnly::for_tests(),
        )
        .await
    {
        Reclaim::Owner(owner) => owner,
        other => panic!("a free lease is claimed: {}", other.describe()),
    };
    assert!(!owner.services().is_replica());
    assert!(owner.services().agent_manager().is_some());
    assert!(owner.runtime().loops_running() > 0);
    assert_eq!(
        Store::postgres_lease_expires_in(pool.clone(), TenantId::new(&tenant).unwrap())
            .await
            .unwrap()
            .map(|left| !left.is_zero()),
        Some(true)
    );
    assert_eq!(leases_held_by(&pool, &tenant, &b).await, 1);
    assert!(
        !session_active(&pool, &tenant, &agent).await,
        "the owner's recovery ran after the claim"
    );
    assert_eq!(old.replica().unwrap().refused_starts(), 0);

    // The old request handle shares the process's claim: it writes while
    // the claim holds...
    result(&call(&old, "note.create", create_note(&ws, "under the claim")).await);
    // ...and compares the owner, so a takeover by a third process stops it
    // (a replica that never claimed would write on).
    let lapsed = sqlx::query(
        "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(&tenant)
    .execute(&pool)
    .await
    .expect("lapse the claim")
    .rows_affected();
    assert_eq!(lapsed, 1);
    let (_third, _third_lease) = claim_as(&pool, &tenant, &c, LONG_TTL).await;
    let refused = call(&old, "note.create", create_note(&ws, "after the takeover")).await;
    assert!(refused.get("error").is_some(), "{refused}");
    until("the owner's fence to fire", || owner.fence().is_fenced()).await;

    served.shutdown().await;
    owner.fence().fire("test: done");
    owner.stopped().await;
}

/// A clean stop closes the tenant before it releases the lease, and a
/// closed tenant's released lease is not reported free (a closed tenant
/// stops its replicas instead). This cannot pin the watcher's publish
/// order (state, then holder) on its own: both land within one poll. What
/// makes the order safe is the claim's own check, tested here too: a claim
/// on a closed tenant (a close after the watcher's read) claims nothing and
/// leaves it closed, because the reclaim reads the state under the writer
/// lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closed_tenant_is_never_reported_free_or_reopened() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("reclaim-closed-{run}");
    let b = format!("orch-b-{run}");
    let (owner_store, lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &b).await;
    // Watching from before the stop, so a holder published ahead of the
    // close would resolve it.
    let freed = tokio::spawn(served.lease_freed());
    for state in [
        intent_store::TenantState::Closing,
        intent_store::TenantState::Closed,
    ] {
        owner_store.move_tenant_state(state).await.unwrap();
    }
    free(&owner_store, &lease).await;
    tokio::time::timeout(common::wait(), served.closed())
        .await
        .expect("the replica sees the tenant closed");
    until("the replica to see the lease released", || {
        served.lease_holder().is_none()
    })
    .await;
    // timing-guard: a few watcher polls, for a wrong report to arrive
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !freed.is_finished(),
        "a closed tenant's lease is not reported free"
    );

    match served
        .try_claim(
            pool.clone(),
            dir.path(),
            &b,
            lease_timing(),
            keyring(),
            OrchestratorOnly::for_tests(),
        )
        .await
    {
        Reclaim::NotOpen(state) => assert_eq!(state, intent_store::TenantState::Closed),
        other => panic!("a closed tenant is not claimed: {}", other.describe()),
    }
    assert_eq!(leases_held_by(&pool, &tenant, &b).await, 0);
    assert_eq!(
        owner_store.tenant_state().await.unwrap(),
        intent_store::TenantState::Closed,
        "the claim did not reopen the tenant"
    );
    assert!(served.services().store().tenant_fence().is_none());
    freed.abort();
    served.shutdown().await;
}

/// A claim that fails before it claims anything (here, the database is
/// unreachable) leaves the replica serving: it retries later. One that
/// fails after the claim (here, the tenant's directory cannot be made)
/// fires the claim's fence and gives the lease back at once, so another
/// instance can claim the tenant; the replica's handle shares the fired
/// claim and writes nothing more, so the replica must stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_claim_retries_and_a_failure_after_the_claim_gives_the_lease_back() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("reclaim-failed-{run}");
    let (b, c) = (format!("orch-b-{run}"), format!("orch-c-{run}"));
    let (owner_store, lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let (ws, _agent) = seed(&owner_store).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &b).await;
    let old = served.services().clone();
    free(&owner_store, &lease).await;

    // Before the claim: an unreachable database.
    let unreachable = postgres::connect(&std::env::var("INTENT_STORE_TEST_PG_URL").unwrap(), 1)
        .await
        .expect("connect");
    unreachable.close().await;
    match served
        .try_claim(
            unreachable,
            dir.path(),
            &b,
            lease_timing(),
            keyring(),
            OrchestratorOnly::for_tests(),
        )
        .await
    {
        Reclaim::Retry(_) => {}
        other => panic!("a failure before the claim retries: {}", other.describe()),
    }
    assert_eq!(leases_held_by(&pool, &tenant, &b).await, 0);
    assert!(old.store().tenant_fence().is_none());
    result(&call(&old, "note.create", create_note(&ws, "after a retry")).await);

    // After the claim: the tenant's directory is a file.
    let blocked = tempfile::tempdir().unwrap();
    let tenant_dir = intentd_server::tenant_dir(blocked.path(), &tenant);
    std::fs::create_dir_all(tenant_dir.parent().unwrap()).unwrap();
    std::fs::write(&tenant_dir, b"not a directory").unwrap();
    match served
        .try_claim(
            pool.clone(),
            blocked.path(),
            &b,
            lease_timing(),
            keyring(),
            OrchestratorOnly::for_tests(),
        )
        .await
    {
        Reclaim::Failed(_) => {}
        other => panic!("a failure after the claim fails: {}", other.describe()),
    }
    assert!(
        old.store()
            .tenant_fence()
            .is_some_and(|fence| fence.is_fenced()),
        "the claim's fence fired"
    );
    assert_eq!(
        Store::postgres_lease_expires_in(pool.clone(), TenantId::new(&tenant).unwrap())
            .await
            .unwrap(),
        Some(Duration::ZERO),
        "the lease was given back"
    );
    let refused = call(&old, "note.create", create_note(&ws, "after the failure")).await;
    assert!(refused.get("error").is_some(), "{refused}");
    // Another instance claims at once, without waiting out a TTL.
    let (_next, _next_lease) = claim_as(&pool, &tenant, &c, LONG_TTL).await;
    served.shutdown().await;
}

/// The other side of the closed case: an owner that crashed leaves the
/// tenant open and its lease lapses (never released). The watcher reports
/// it free, and the replica's claim wins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lapsed_lease_on_an_open_tenant_is_reported_free_and_claimed() {
    let Some(pool) = pool().await else { return };
    let run = run_id();
    let tenant = format!("reclaim-lapsed-{run}");
    let b = format!("orch-b-{run}");
    let (owner_store, _lease) = claim_as(&pool, &tenant, &format!("orch-a-{run}"), LONG_TTL).await;
    let dir = tempfile::tempdir().unwrap();
    let served = replica(&pool, &tenant, dir.path(), &b).await;
    // The owner crashed: no renewal, no release, no close.
    owner_store
        .tenant_fence()
        .expect("claimed")
        .fire("test: the owner crashed");
    let lapsed = sqlx::query(
        "UPDATE lease SET expires_at = clock_timestamp() - interval '1 second' \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(&tenant)
    .execute(&pool)
    .await
    .expect("lapse the owner's lease")
    .rows_affected();
    assert_eq!(lapsed, 1);
    tokio::time::timeout(common::wait(), served.lease_freed())
        .await
        .expect("the replica sees the lapsed lease as free");
    assert_eq!(served.tenant_state(), intent_store::TenantState::Open);
    let mut owner = match served
        .try_claim(
            pool.clone(),
            dir.path(),
            &b,
            lease_timing(),
            keyring(),
            OrchestratorOnly::for_tests(),
        )
        .await
    {
        Reclaim::Owner(owner) => owner,
        other => panic!("a lapsed lease is claimed: {}", other.describe()),
    };
    assert_eq!(leases_held_by(&pool, &tenant, &b).await, 1);
    served.shutdown().await;
    owner.fence().fire("test: done");
    owner.stopped().await;
}

/// A3b (monorepo cloud accounts design §6.8): the kind given when a tenant
/// is served is the kind its `Services` carry from the start, through the
/// real startup paths: a cloud owner (`serve_tenant_with_kind`), a cloud
/// replica (`serve_replica_with_kind`), and the owner a cloud replica
/// becomes when it claims a freed lease (the reclaim keeps the kind). Each
/// refuses to run anything on this host.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cloud_tenant_keeps_its_kind_through_start_replica_and_reclaim() {
    use intent_core::TenantKind;

    let Some(pool) = pool().await else { return };
    let run = run_id();

    // A cloud owner, served by a normal start.
    let started = format!("cloud-start-{run}");
    let dir = tempfile::tempdir().unwrap();
    let mut owner = serve_tenant_with_kind(
        pool.clone(),
        &started,
        dir.path(),
        &format!("orch-s-{run}"),
        lease_timing(),
        intent_services::retention::TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
    )
    .await
    .expect("serve the cloud tenant");
    assert_eq!(owner.services().tenant_kind(), TenantKind::Cloud);
    assert!(owner.services().require_head_execution("a test").is_err());
    owner.fence().fire("test: done");
    owner.stopped().await;

    // A cloud replica, and the owner it becomes on a reclaim.
    let tenant = format!("cloud-reclaim-{run}");
    let (a, b) = (format!("orch-a-{run}"), format!("orch-b-{run}"));
    let (owner_store, lease) = claim_as(&pool, &tenant, &a, LONG_TTL).await;
    let dir = tempfile::tempdir().unwrap();
    common::request_writes_from_env();
    intent_transport::request_role::enable_request_write_scope();
    let served = serve_replica_with_kind(
        pool.clone(),
        &tenant,
        dir.path(),
        &b,
        keyring(),
        OrchestratorOnly::for_tests(),
        ReplicaTiming {
            poll: Duration::from_millis(100),
        },
        TenantKind::Cloud,
    )
    .await
    .expect("serve the cloud tenant as a replica");
    assert_eq!(served.services().tenant_kind(), TenantKind::Cloud);
    assert!(served.services().require_head_execution("a test").is_err());
    free(&owner_store, &lease).await;
    tokio::time::timeout(common::wait(), served.lease_freed())
        .await
        .expect("the replica sees the lease freed");
    let mut owner = match served
        .try_claim(
            pool.clone(),
            dir.path(),
            &b,
            lease_timing(),
            keyring(),
            OrchestratorOnly::for_tests(),
        )
        .await
    {
        Reclaim::Owner(owner) => owner,
        other => panic!("a free lease is claimed: {}", other.describe()),
    };
    assert_eq!(
        owner.services().tenant_kind(),
        TenantKind::Cloud,
        "the reclaimed owner keeps the replica's kind"
    );
    assert!(owner.services().require_head_execution("a test").is_err());
    served.shutdown().await;
    owner.fence().fire("test: done");
    owner.stopped().await;
}
