//! The write role of a store handle (`WriteRole`): owner work vs request
//! writes in orchestrator mode.
//!
//! - An **owner** handle (`open_postgres_owned`) writes only while the
//!   tenant lease names its process's claim.
//! - An **unclaimed** handle (`open_postgres`) keeps today's rule: it writes
//!   only while no process ever claimed the tenant.
//! - A **request** handle (`open_postgres_request`, `Store::request_writer`)
//!   still takes the tenant writer lock, reads the tenant state and guards
//!   the leases of its work. In a process that never claimed the tenant it
//!   skips the owner comparison, so an owner takeover does not refuse it. In
//!   a process that holds a claim it still compares the owner (a mismatch
//!   fires the claim's fence), because that process's in-memory gates are
//!   not converted yet.
//! - Owner-only writes (store lease rows, tenant claims, state moves and
//!   lease renew/release, and the machine link ownership rows through
//!   `begin_owner_write`) refuse a request handle with `Error::NotOwner`.
//!
//! Each "process" here is a store opened through the `*_as_process` test
//! seams: its own process-local gates and claim, as between two daemons.

use std::time::Duration;

use intent_core::nodes::{
    LeaseFence, LeaseFenceKind, LeaseOwner, LeaseState, NodeArch, NodeCapacity, NodeCounter,
    NodeKind, NodeLease, NodeOs, NodeRecord, NodeState,
};
use intent_core::{ActorType, AgentId, EventActor, WorkspaceId};
use intent_store::postgres::{
    PgPool, PostgresOptions, TenantId, TenantLease, WriteRole, WriterLimits,
};
use intent_store::{
    Error, LeaseKeeper, NewEvent, PersistedCompletionWatch, PersistedDelegationGroup, Store,
    TenantState,
};
use intentd_test_support::test_timeout;
use intentd_test_support::uncapped_test_timeout;

use super::harness::{hold_writer_lock, sqlite_store, test_db, writer_lock_waiters, TestDb};

const LONG_TTL: Duration = Duration::from_secs(60);
const SHORT_TTL: Duration = Duration::from_millis(500);
const SCOPE: &str = "write-role-test";

/// Patient writers: one lock attempt outlasts every wait in these tests.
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

fn tid(tenant: &str) -> TenantId {
    TenantId::new(tenant).unwrap()
}

async fn open_owned(
    pool: &PgPool,
    tenant: &str,
    process: &str,
    ttl: Duration,
) -> (Store, TenantLease) {
    Store::open_postgres_owned_as_process(
        pool.clone(),
        tid(tenant),
        options(),
        process,
        process,
        ttl,
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .expect("claim the tenant")
}

async fn open_unclaimed(pool: &PgPool, tenant: &str, process: &str) -> Store {
    Store::open_postgres_as_process(
        pool.clone(),
        tid(tenant),
        options(),
        process,
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant")
}

async fn open_request(pool: &PgPool, tenant: &str, process: &str) -> Store {
    Store::open_postgres_request_as_process(
        pool.clone(),
        tid(tenant),
        options(),
        process,
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant for requests")
}

fn event(n: usize) -> NewEvent {
    NewEvent {
        workspace_id: WorkspaceId("ws-write-role".into()),
        timestamp: "2026-11-27T00:00:00Z".into(),
        event_type: "test:write-role".into(),
        actor: EventActor {
            actor_type: ActorType::System,
            ..Default::default()
        },
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: serde_json::json!({ "n": n }),
    }
}

/// The `n` of every event row of `tenant`, in `row_seq` order.
async fn event_ns(admin: &PgPool, tenant: &str) -> Vec<i64> {
    sqlx::query_scalar(
        "SELECT (data_json::jsonb ->> 'n')::bigint FROM event WHERE tenant_id = $1 ORDER BY row_seq",
    )
    .bind(tenant)
    .fetch_all(admin)
    .await
    .expect("read the event rows")
}

/// The tenant lease as `(holder, token)`.
async fn tenant_lease(admin: &PgPool, tenant: &str) -> Option<(Option<String>, i64)> {
    sqlx::query_as(
        "SELECT holder, token FROM lease \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(tenant)
    .fetch_optional(admin)
    .await
    .expect("read the tenant lease")
}

/// The rows of `tenant`'s store leases of [`SCOPE`].
async fn scoped_leases(admin: &PgPool, tenant: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM lease WHERE tenant_id = $1 AND scope = $2")
        .bind(tenant)
        .bind(SCOPE)
        .fetch_one(admin)
        .await
        .expect("count the scoped leases")
}

async fn state_row(admin: &PgPool, tenant: &str) -> String {
    sqlx::query_scalar("SELECT state FROM tenant_writer WHERE tenant_id = $1")
        .bind(tenant)
        .fetch_one(admin)
        .await
        .expect("read the tenant state")
}

/// Wait until the tenant's lease has expired by the database clock.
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

/// Wait until `n` sessions wait for a `tenant_writer` row lock.
async fn wait_for_lock_waiters(db: &TestDb, n: usize) {
    tokio::time::timeout(test_timeout(Duration::from_secs(30)), async {
        while writer_lock_waiters(&db.admin).await.len() < n {
            // timing-guard: poll interval while waiting for the lock waiters to appear in pg_stat_activity
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{n} writers wait for the writer lock"));
}

#[track_caller]
fn assert_not_owner<T: std::fmt::Debug>(result: intent_store::Result<T>, what: &str) -> String {
    match result {
        Err(Error::NotOwner(message)) => message,
        other => panic!("{what}: expected NotOwner, got {other:?}"),
    }
}

/// A request handle of a process that never claimed the tenant writes
/// before any claim, under the first owner, and across a takeover, while
/// the old owner's writes are refused.
#[tokio::test]
async fn a_request_handle_writes_across_an_owner_takeover() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "write-role-takeover";
    let request = open_request(&db.app, tenant, "replica").await;
    assert_eq!(request.postgres_write_role(), Some(WriteRole::Request));
    request
        .insert_event_seq(&event(1))
        .await
        .expect("before any claim");

    let (a, _lease_a) = open_owned(&db.app, tenant, "a", SHORT_TTL).await;
    a.insert_event_seq(&event(2))
        .await
        .expect("the owner writes");
    request
        .insert_event_seq(&event(3))
        .await
        .expect("a request write under the first owner");

    wait_for_expiry(&db.admin, tenant).await;
    let (b, _lease_b) = open_owned(&db.app, tenant, "b", LONG_TTL).await;
    assert_eq!(
        tenant_lease(&db.admin, tenant).await,
        Some((Some("b".into()), 2))
    );

    assert_not_owner(a.insert_event_seq(&event(99)).await, "the old owner");
    request
        .insert_event_seq(&event(4))
        .await
        .expect("a request write across the takeover");
    b.insert_event_seq(&event(5))
        .await
        .expect("the new owner writes");

    assert_eq!(event_ns(&db.admin, tenant).await, vec![1, 2, 3, 4, 5]);
}

/// `Store::request_writer` of an owner store: a request handle in a process
/// that holds a claim. That process's in-memory gates are not converted
/// yet, so its request writes stop as soon as it lost the tenant: the first
/// one to see the takeover under the writer lock fires the claim's fence
/// and refuses, as an owner write would. Owner-only writes refuse it all
/// along. The owner store it came from keeps its owner role.
#[tokio::test]
async fn a_request_writer_of_an_owner_store_stops_at_a_takeover() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "write-role-request-writer";
    let (a, _lease_a) = open_owned(&db.app, tenant, "a", SHORT_TTL).await;
    let requests = a.request_writer();
    assert_eq!(a.postgres_write_role(), Some(WriteRole::Owner));
    assert_eq!(requests.postgres_write_role(), Some(WriteRole::Request));
    let gates = requests.postgres_shared_gates(&a).expect("postgres stores");
    assert!(gates.iter().all(|(_, shared)| *shared), "{gates:?}");
    requests
        .insert_event_seq(&event(1))
        .await
        .expect("request write");

    wait_for_expiry(&db.admin, tenant).await;
    let (_b, _lease_b) = open_owned(&db.app, tenant, "b", LONG_TTL).await;
    let fence = a.tenant_fence().expect("a's claim");
    assert!(!fence.is_fenced(), "nothing in a has seen the takeover yet");
    assert_not_owner(
        requests.insert_event_seq(&event(98)).await,
        "a request write in a process that lost the tenant",
    );
    assert!(fence.is_fenced(), "the request write fired a's fence");
    let message = assert_not_owner(
        requests.insert_event_seq(&event(99)).await,
        "a request write in a fenced process",
    );
    assert!(message.contains("fenced itself"), "{message}");
    assert_not_owner(a.insert_event_seq(&event(97)).await, "the owner store");

    assert_eq!(event_ns(&db.admin, tenant).await, vec![1]);
}

/// An unclaimed handle keeps today's rule: it writes while no process ever
/// claimed the tenant, and never again once one did, even after that lease
/// expired. Store lease writes are not owner-fenced for it.
#[tokio::test]
async fn an_unclaimed_handle_keeps_todays_rule() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "write-role-unclaimed";
    let unclaimed = open_unclaimed(&db.app, tenant, "tool").await;
    assert_eq!(unclaimed.postgres_write_role(), Some(WriteRole::Unclaimed));
    unclaimed
        .insert_event_seq(&event(1))
        .await
        .expect("never claimed");
    unclaimed
        .probe_owner_write()
        .await
        .expect("an owner-only write while never claimed");
    unclaimed
        .acquire_lease(SCOPE, "before", LONG_TTL)
        .await
        .expect("acquire")
        .expect("free key");

    let (_a, _lease_a) = open_owned(&db.app, tenant, "a", SHORT_TTL).await;
    assert_not_owner(unclaimed.insert_event_seq(&event(98)).await, "claimed");
    wait_for_expiry(&db.admin, tenant).await;
    let message = assert_not_owner(
        unclaimed.insert_event_seq(&event(99)).await,
        "claimed once, lease expired",
    );
    assert!(message.contains("never claimed"), "{message}");
    assert_not_owner(
        unclaimed.probe_owner_write().await,
        "owner-only, claimed once",
    );
    unclaimed
        .acquire_lease(SCOPE, "after", LONG_TTL)
        .await
        .expect("a store lease is fenced by its own token, not the owner")
        .expect("free key");

    assert_eq!(event_ns(&db.admin, tenant).await, vec![1]);
    assert_eq!(scoped_leases(&db.admin, tenant).await, 2);
}

/// Owner-only writes refuse a request handle, from another process or from
/// the owner's own process, and write nothing: store lease rows, the tenant
/// lease (claim, renew, release) and tenant state moves. The owner handle
/// still makes them.
#[tokio::test]
async fn owner_only_writes_refuse_a_request_handle() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "write-role-owner-only";
    let (a, lease_a) = open_owned(&db.app, tenant, "a", LONG_TTL).await;
    let replica = open_request(&db.app, tenant, "replica").await;
    let mut held = a
        .acquire_lease(SCOPE, "held", LONG_TTL)
        .await
        .unwrap()
        .expect("the owner acquires");

    for (who, store) in [
        ("replica", &replica),
        ("owner's request writer", &a.request_writer()),
    ] {
        assert_not_owner(store.acquire_lease(SCOPE, who, LONG_TTL).await, who);
        assert_not_owner(store.renew_lease(&mut held, LONG_TTL).await, who);
        let other = a
            .acquire_lease(SCOPE, &format!("release-{who}"), LONG_TTL)
            .await
            .unwrap()
            .expect("the owner acquires");
        assert_not_owner(store.release_lease(other).await, who);
        assert_not_owner(store.claim_tenant(who, LONG_TTL).await, who);
        assert_not_owner(store.renew_tenant_lease(LONG_TTL).await, who);
        assert_not_owner(store.release_tenant_lease(lease_a.epoch).await, who);
        assert_not_owner(store.move_tenant_state(TenantState::Closing).await, who);
        assert_not_owner(store.probe_owner_write().await, who);
        // Request writes still pass.
        store
            .insert_event_seq(&event(1))
            .await
            .expect("request write");
    }

    assert_eq!(
        scoped_leases(&db.admin, tenant).await,
        3,
        "only the owner's, none released"
    );
    assert!(
        a.lease_is_held(&held).await.unwrap(),
        "the owner's lease is untouched"
    );
    assert_eq!(
        tenant_lease(&db.admin, tenant).await,
        Some((Some("a".into()), 1))
    );
    assert_eq!(state_row(&db.admin, tenant).await, "open");

    a.probe_owner_write().await.expect("the owner passes");
    a.move_tenant_state(TenantState::Closing)
        .await
        .expect("the owner moves the state");
}

fn node(id: &str) -> NodeRecord {
    NodeRecord {
        id: id.into(),
        head_id: "head-1".into(),
        node_identity: format!("identity-{id}"),
        name: id.into(),
        kind: NodeKind::Static,
        os: NodeOs::Linux,
        arch: NodeArch::X86_64,
        state: NodeState::Offline,
        draining: false,
        capacity: NodeCapacity {
            max_agents: 4,
            reserved_agents: 0,
            memory_budget_bytes: 1 << 30,
            used_memory_bytes: 0,
            exclusive_reserved: false,
        },
        version: "1.0.0".into(),
        endpoint: Some("wss://node.example:443/node".into()),
        certificate_sha256: Some("a".repeat(64)),
        last_seen_at: None,
    }
}

fn node_lease(record: &NodeRecord, lease_id: &str) -> NodeLease {
    NodeLease {
        owner: LeaseOwner {
            head_id: record.head_id.clone(),
            node_id: record.id.clone(),
            node_identity: record.node_identity.clone(),
            lease_id: lease_id.into(),
            incarnation: "00000000-0000-4000-8000-000000000001".into(),
        },
        state: LeaseState::Acquiring,
        created_at: "2026-11-27T00:00:00.000Z".into(),
        last_seen_at: None,
        ack_seq: NodeCounter(0),
        link_generation: NodeCounter(0),
        release_requested: false,
        fence: None,
    }
}

/// The machine link ownership rows (`execution_node`, `node_lease`) are
/// owner work: every write of them refuses a request handle, from another
/// process or from the owner's own, and changes nothing. The owner still
/// writes them.
#[tokio::test]
async fn link_ownership_writes_refuse_a_request_handle() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "write-role-links";
    let (a, _lease_a) = open_owned(&db.app, tenant, "a", LONG_TTL).await;
    let replica = open_request(&db.app, tenant, "replica").await;
    let record = node("node-a");
    let initial = node_lease(&record, "lease-a");
    let owner = initial.owner.clone();
    a.enroll_node(&record, &initial)
        .await
        .expect("the owner enrolls");

    for (who, store) in [
        ("replica", &replica),
        ("owner's request writer", &a.request_writer()),
    ] {
        let other = node("node-b");
        assert_not_owner(
            store
                .enroll_node(&other, &node_lease(&other, "lease-b"))
                .await,
            who,
        );
        assert_not_owner(
            store
                .renew_machine_lease(&record, &node_lease(&record, "lease-c"), NodeCounter(1))
                .await,
            who,
        );
        assert_not_owner(store.end_machine_leases(&record.id, "head-1").await, who);
        assert_not_owner(
            store.transition_node_lease(&owner, LeaseState::Ready).await,
            who,
        );
        assert_not_owner(store.next_node_link_generation(&owner).await, who);
        assert_not_owner(store.request_node_lease_release(&owner).await, who);
        assert_not_owner(
            store
                .record_node_welcome(&owner, NodeOs::Macos, NodeArch::Aarch64, 8, "2.0.0")
                .await,
            who,
        );
        assert_not_owner(
            store.advance_node_lease_ack(&owner, NodeCounter(5)).await,
            who,
        );
        assert_not_owner(
            store
                .finish_node_lease(
                    &owner,
                    LeaseState::Lost,
                    LeaseFence {
                        kind: LeaseFenceKind::ProcessesStopped,
                        recorded_at: "2026-11-27T00:00:01.000Z".into(),
                    },
                )
                .await,
            who,
        );
    }

    let unchanged = a.get_node_lease(&owner).await.unwrap();
    assert_eq!(unchanged, initial, "no request write reached the lease");
    assert!(a.find_execution_node("node-b").await.unwrap().is_none());
    a.record_node_welcome(&owner, NodeOs::Macos, NodeArch::Aarch64, 8, "2.0.0")
        .await
        .expect("the owner records the welcome");
    assert_eq!(
        a.advance_node_lease_ack(&owner, NodeCounter(5))
            .await
            .unwrap(),
        NodeCounter(5)
    );
}

/// Rows of `tenant` in `table`, by an admin read.
async fn count_rows(admin: &PgPool, table: &str, tenant: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {table} WHERE tenant_id = $1"
    )))
    .bind(tenant)
    .fetch_one(admin)
    .await
    .expect("count rows")
}

/// Held delivery claims of `tenant` (live lease rows of the completion
/// watch and delegation group scopes).
async fn held_delivery_claims(admin: &PgPool, tenant: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM lease WHERE tenant_id = $1 \
         AND scope IN ('completion-watch', 'delegation-group') AND lease_id IS NOT NULL",
    )
    .bind(tenant)
    .fetch_one(admin)
    .await
    .expect("count delivery claims")
}

fn completion_watch(id: &str, group: Option<&str>) -> PersistedCompletionWatch {
    PersistedCompletionWatch {
        id: id.into(),
        parent_workspace_id: WorkspaceId("__chief__".into()),
        child_workspace_id: WorkspaceId("ws-child".into()),
        parent_agent_id: AgentId("parent".into()),
        parent_agent_name: "parent".into(),
        child_agent_id: AgentId(format!("child-{id}")),
        group_id: group.map(Into::into),
        report_delivered: false,
        wake_on_attention: false,
        completion_only: false,
        created_at: "2026-11-27T00:00:00.000Z".into(),
    }
}

fn delegation_group(id: &str) -> PersistedDelegationGroup {
    PersistedDelegationGroup {
        group_id: id.into(),
        workspace_id: WorkspaceId("__chief__".into()),
        parent_agent_id: AgentId("parent".into()),
        await_mode: "after_all".into(),
        expected_agent_ids: vec![AgentId("child-w2".into())],
        completed_agent_ids: vec![AgentId("child-w2".into())],
        deleted_agent_ids: vec![],
        sealed: true,
        delivered: false,
        event_summaries: vec![],
        raw_events_json: vec![],
        created_at: "2026-11-27T00:00:00.000Z".into(),
        updated_at: "2026-11-27T00:00:00.000Z".into(),
    }
}

/// Settling a delivery retires its claim, a store lease row, so it is owner
/// work: with a valid keeper the owner acquired, both settlement paths
/// refuse a request handle and change nothing (the watch, group and claim
/// rows, and no delivery marker). The owner then settles them.
#[tokio::test]
async fn delivery_settlement_refuses_a_request_handle() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "write-role-delivery";
    let (a, _lease_a) = open_owned(&db.app, tenant, "a", LONG_TTL).await;
    let replica = open_request(&db.app, tenant, "replica").await;
    a.upsert_completion_watch(&completion_watch("w1", None))
        .await
        .unwrap();
    a.upsert_completion_watch(&completion_watch("w2", Some("g1")))
        .await
        .unwrap();
    a.upsert_delegation_group(&delegation_group("g1"))
        .await
        .unwrap();
    let watch_claim = a
        .claim_completion_watch("w1", LONG_TTL)
        .await
        .unwrap()
        .expect("the owner claims the watch");
    let group_claim = a
        .claim_delegation_group("g1", LONG_TTL)
        .await
        .unwrap()
        .expect("the owner claims the group");
    let (parent, child) = (AgentId("parent".into()), AgentId("child-w1".into()));

    for (who, store) in [
        ("replica", &replica),
        ("owner's request writer", &a.request_writer()),
    ] {
        assert_not_owner(
            store
                .retire_completion_watch_after_delivery(
                    "w1",
                    &parent,
                    &child,
                    Some("completion-1"),
                    "2026-11-27T00:00:01.000Z",
                    &watch_claim,
                )
                .await,
            who,
        );
        assert_not_owner(
            store
                .settle_delegation_group_after_delivery("g1", &[], &group_claim)
                .await,
            who,
        );
    }

    assert_eq!(count_rows(&db.admin, "completion_watch", tenant).await, 2);
    assert_eq!(count_rows(&db.admin, "delegation_group", tenant).await, 1);
    assert_eq!(
        count_rows(&db.admin, "completion_wake_delivery", tenant).await,
        0
    );
    assert_eq!(held_delivery_claims(&db.admin, tenant).await, 2);

    // No delivery marker here: it references agent rows this test has not
    // seeded. The refused calls above passed one, and wrote none.
    a.retire_completion_watch_after_delivery(
        "w1",
        &parent,
        &child,
        None,
        "2026-11-27T00:00:01.000Z",
        &watch_claim,
    )
    .await
    .expect("the owner retires the watch");
    a.settle_delegation_group_after_delivery("g1", &[], &group_claim)
        .await
        .expect("the owner settles the group");
    assert_eq!(count_rows(&db.admin, "completion_watch", tenant).await, 0);
    assert_eq!(count_rows(&db.admin, "delegation_group", tenant).await, 0);
    assert_eq!(held_delivery_claims(&db.admin, tenant).await, 0);
}

/// A request write still takes the tenant writer lock (so commit order
/// stays `row_seq` order), still reads the tenant state, and still guards
/// the leases of the work it runs under.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_write_keeps_the_writer_lock_the_tenant_state_and_lease_guards() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "write-role-lock";
    let (a, _lease_a) = open_owned(&db.app, tenant, "a", LONG_TTL).await;
    let replica = open_request(&db.app, tenant, "replica").await;

    // The writer lock.
    let held = hold_writer_lock(&db.admin, tenant).await;
    let write = tokio::spawn({
        let replica = replica.clone();
        async move { replica.insert_event_seq(&event(1)).await }
    });
    wait_for_lock_waiters(&db, 1).await;
    assert!(!write.is_finished(), "the request write waits for the lock");
    held.rollback().await.unwrap();
    write
        .await
        .unwrap()
        .expect("it commits once the lock is free");

    // The lease guard of the work it runs under.
    let keeper = LeaseKeeper::acquire(&a, SCOPE, "work", LONG_TTL)
        .await
        .unwrap()
        .expect("free key");
    keeper
        .guard_writes(replica.insert_event_seq(&event(2)))
        .await
        .expect("guarded while held");
    sqlx::query(
        "UPDATE lease SET expires_at = clock_timestamp() \
         WHERE tenant_id = $1 AND scope = $2 AND lease_key = 'work'",
    )
    .bind(tenant)
    .bind(SCOPE)
    .execute(&db.admin)
    .await
    .unwrap();
    a.acquire_lease(SCOPE, "work", LONG_TTL)
        .await
        .unwrap()
        .expect("the lapsed lease is taken again");
    let lost = keeper
        .guard_writes(replica.insert_event_seq(&event(98)))
        .await;
    assert!(matches!(lost, Err(Error::LeaseLost(_))), "{lost:?}");

    // The tenant state.
    a.move_tenant_state(TenantState::Closing).await.unwrap();
    match replica.insert_event_seq(&event(99)).await {
        Err(Error::TenantClosed(message)) => {
            assert!(message.contains("nothing was written"), "{message}");
        }
        other => panic!("expected TenantClosed, got {other:?}"),
    }

    assert_eq!(event_ns(&db.admin, tenant).await, vec![1, 2]);
}

/// `SQLite` has one process per database: a request writer is the same
/// store and writes as it does.
#[tokio::test]
async fn a_sqlite_request_writer_writes_as_the_store() {
    let (store, _dir) = sqlite_store().await;
    store
        .request_writer()
        .insert_event_seq(&event(1))
        .await
        .expect("request write on SQLite");
    assert_eq!(store.request_writer().postgres_write_role(), None);
    store
        .probe_owner_write()
        .await
        .expect("SQLite owns its database");
}

/// Inside the router's request-write scope (`intent_core::request_scope`)
/// an owner store writes as a request handle: owner-only work refuses it
/// with `NotOwner` and writes nothing, ordinary writes pass, and the scope's
/// log records both. An unclaimed store keeps its own fence but refuses
/// owner-only work there too. Outside the scope both are back to normal.
#[tokio::test]
async fn request_scope_refuses_owner_only_writes() {
    use intent_core::request_scope::{scope, ScopeLog};

    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "write-role-scope";
    let (a, lease_a) = open_owned(&db.app, tenant, "a", LONG_TTL).await;
    let mut held = a
        .acquire_lease(SCOPE, "held", LONG_TTL)
        .await
        .unwrap()
        .expect("the owner acquires");
    let releasable = a
        .acquire_lease(SCOPE, "releasable", LONG_TTL)
        .await
        .unwrap()
        .expect("the owner acquires");
    let record = node("node-scope");

    let log = ScopeLog::default();
    scope(log.clone(), async {
        assert_eq!(
            a.postgres_write_role(),
            Some(WriteRole::Owner),
            "the handle keeps its role; only its writes change"
        );
        assert_not_owner(a.acquire_lease(SCOPE, "new", LONG_TTL).await, "acquire");
        assert_not_owner(a.renew_lease(&mut held, LONG_TTL).await, "renew");
        assert_not_owner(a.release_lease(releasable).await, "release");
        assert_not_owner(a.claim_tenant("a", LONG_TTL).await, "claim");
        assert_not_owner(a.renew_tenant_lease(LONG_TTL).await, "tenant renew");
        assert_not_owner(
            a.release_tenant_lease(lease_a.epoch).await,
            "tenant release",
        );
        assert_not_owner(
            a.move_tenant_state(TenantState::Closing).await,
            "state move",
        );
        let message = assert_not_owner(a.probe_owner_write().await, "owner write");
        assert!(message.contains("request-write scope"), "{message}");
        assert_not_owner(
            a.enroll_node(&record, &node_lease(&record, "lease-scope"))
                .await,
            "link ownership",
        );
        a.insert_event_seq(&event(1))
            .await
            .expect("an ordinary write passes as a request write");
    })
    .await;
    let counts = log.counts();
    assert_eq!(counts.owner_writes.len(), 9, "{counts:?}");
    assert!(counts.writes_opened >= 1, "{counts:?}");
    assert!(counts.owner_local.is_empty(), "{counts:?}");

    assert_eq!(
        scoped_leases(&db.admin, tenant).await,
        2,
        "none added or released"
    );
    assert!(a.lease_is_held(&held).await.unwrap());
    assert_eq!(
        tenant_lease(&db.admin, tenant).await,
        Some((Some("a".into()), 1))
    );
    assert_eq!(state_row(&db.admin, tenant).await, "open");
    assert!(a.find_execution_node("node-scope").await.unwrap().is_none());
    assert_eq!(event_ns(&db.admin, tenant).await, vec![1]);

    // Outside the scope the owner does its owner work again.
    a.probe_owner_write().await.expect("the owner passes");
    a.acquire_lease(SCOPE, "after", LONG_TTL)
        .await
        .unwrap()
        .expect("the owner acquires");

    // An unclaimed store (never claimed: it may write) refuses owner-only
    // work inside the scope, and keeps its write rule.
    let other = "write-role-scope-unclaimed";
    let tool = open_unclaimed(&db.app, other, "tool").await;
    scope(ScopeLog::default(), async {
        assert_not_owner(tool.probe_owner_write().await, "unclaimed owner write");
        assert_not_owner(
            tool.acquire_lease(SCOPE, "tool", LONG_TTL).await,
            "unclaimed store lease",
        );
        tool.insert_event_seq(&event(2))
            .await
            .expect("an unclaimed store's ordinary write");
    })
    .await;
    tool.probe_owner_write().await.expect("outside the scope");
    assert_eq!(event_ns(&db.admin, other).await, vec![2]);
}

/// An owner store's write inside the scope takes the request fence, which
/// in a process that holds a claim still compares the owner: once another
/// process took the tenant over, the write refuses with `NotOwner` (and
/// fires the claim's fence) instead of slipping through as a request write.
/// This proves the scope does not loosen the claim fence (an unscoped owner
/// write is refused the same way); `request_scope_refuses_owner_only_writes`
/// proves the mapping to the request role.
#[tokio::test]
async fn a_scoped_owner_write_stops_at_a_takeover() {
    use intent_core::request_scope::{scope, ScopeLog};

    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "write-role-scope-takeover";
    let (a, _lease_a) = open_owned(&db.app, tenant, "a", SHORT_TTL).await;
    scope(ScopeLog::default(), a.insert_event_seq(&event(1)))
        .await
        .expect("a scoped write while a owns the tenant");

    wait_for_expiry(&db.admin, tenant).await;
    let (_b, _lease_b) = open_owned(&db.app, tenant, "b", LONG_TTL).await;
    let fence = a.tenant_fence().expect("a's claim");
    assert_not_owner(
        scope(ScopeLog::default(), a.insert_event_seq(&event(99))).await,
        "a scoped write after the takeover",
    );
    assert!(fence.is_fenced(), "the scoped write fired a's fence");
    assert_eq!(event_ns(&db.admin, tenant).await, vec![1]);
}

/// `SQLite` (one daemon per database): the scope only logs; owner-only
/// work passes.
#[tokio::test]
async fn request_scope_only_logs_on_sqlite() {
    use intent_core::request_scope::{scope, ScopeLog};

    let (store, _dir) = sqlite_store().await;
    let log = ScopeLog::default();
    scope(log.clone(), async {
        store.probe_owner_write().await.expect("owner work passes");
        store
            .acquire_lease(SCOPE, "sqlite", LONG_TTL)
            .await
            .expect("acquire")
            .expect("a store lease (in memory on SQLite)");
        store
            .set_setting("userRules", "\"scoped\"")
            .await
            .expect("a row write");
    })
    .await;
    let counts = log.counts();
    assert!(counts.writes_opened >= 1, "{counts:?}");
    assert!(counts.owner_writes.is_empty(), "{counts:?}");
}
