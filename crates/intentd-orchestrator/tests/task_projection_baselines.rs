//! Task projections on a Postgres tenant shared by two processes (stateless
//! replicas groundwork; docs/ARCHITECTURE.md, "Owner work vs request
//! writes"): each `Services` runs on its own unclaimed store of the tenant,
//! with its own event bus, as two daemons would. A note write publishes a
//! `task:updated` / `workspace:task-stats-changed` diff against the last
//! projection. Read in seq order, the durable log's last projection of a
//! task must be the task's committed state, whichever process wrote last.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

use intent_core::{
    with_caller, Caller, NoteId, TaskMetadata, TaskStatus, WorkspaceApi, WorkspaceId,
};
use intent_services::events::EventBus;
use intent_services::test_support::fixtures::{note, workspace};
use intent_services::Services;
use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId};
use intent_store::{OrchestratorOnly, Store};
use intentd_test_support::PausePoint;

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

/// `Services` over `store` with its own bus, as one daemon runs.
fn process(store: Store) -> (Services, EventBus) {
    let bus = EventBus::new(store.clone());
    (
        Services::new_isolated(store).with_event_bus(bus.clone()),
        bus,
    )
}

async fn set_status(services: &Services, ws: &WorkspaceId, task: &NoteId, status: &str) {
    with_caller(
        Caller::Daemon,
        services.task_update_note_status(ws.clone(), task.clone(), status.into(), None, None),
    )
    .await
    .unwrap_or_else(|e| panic!("set {task} to {status}: {e}"));
}

/// The durable log's projections of `ws`, in seq order: the last
/// `task:updated` row of `task`, and the last `workspace:task-stats-changed`
/// payload.
async fn last_projection(
    store: &Store,
    ws: &WorkspaceId,
    task: &NoteId,
) -> (Option<serde_json::Value>, Option<serde_json::Value>) {
    let events = store.events_after(0, 10_000).await.expect("read the log");
    let mut row = None;
    let mut stats = None;
    for (event, _) in events {
        if event.workspace_id != *ws {
            continue;
        }
        match event.event_type.as_str() {
            "task:updated" => {
                if let Some(t) = event.data["tasks"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|t| t["id"] == task.as_str())
                {
                    row = Some(t.clone());
                }
            }
            "workspace:task-stats-changed" => stats = Some(event.data["taskStats"].clone()),
            _ => {}
        }
    }
    (row, stats)
}

/// A projection diffs against the last one *published by any process*: a
/// write that puts back what this process last saw still publishes, because
/// another process published a change in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_projection_in_the_log_is_the_committed_task_state() {
    let Some(pool) = pool().await else { return };
    let tenant = format!(
        "task-projection-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    let (store_a, store_b) = (
        open(&pool, &tenant, "process-a").await,
        open(&pool, &tenant, "process-b").await,
    );
    let ws = WorkspaceId::from("projection");
    store_a.insert_workspace(&workspace(&ws)).await.unwrap();
    store_a
        .insert_note(&note(&ws, "spec", "[Task](intent://local/task/task)"))
        .await
        .unwrap();
    let task = NoteId::from("task");
    let mut row = note(&ws, task.as_str(), "body");
    row.parent_id = Some(NoteId::from("spec"));
    row.metadata.task = Some(TaskMetadata {
        status: TaskStatus::NotStarted,
        ..Default::default()
    });
    store_a.insert_note(&row).await.unwrap();
    let (a, bus_a) = process(store_a.clone());
    let (b, bus_b) = process(store_b);

    set_status(&a, &ws, &task, "in_progress").await;
    set_status(&b, &ws, &task, "complete").await;
    // Back to what process A last projected.
    set_status(&a, &ws, &task, "in_progress").await;

    let current = with_caller(Caller::Daemon, a.task_list(ws.clone(), None))
        .await
        .expect("task.list");
    let committed = current
        .tasks
        .iter()
        .find(|t| t.id == task)
        .expect("the task is listed");
    let (row, stats) = last_projection(&store_a, &ws, &task).await;
    assert_eq!(
        row,
        Some(serde_json::to_value(committed).unwrap()),
        "the log's last task:updated row of the task is its committed state"
    );
    assert_eq!(
        stats,
        Some(serde_json::to_value(&current.stats).unwrap()),
        "the log's last task statistics are the committed ones"
    );
    bus_a.shutdown().await.unwrap();
    bus_b.shutdown().await.unwrap();
}

/// Two processes' stores of one fresh tenant, seeded with a workspace whose
/// spec links one not-started task.
async fn seeded(pool: &PgPool, prefix: &str) -> (Store, Store, WorkspaceId, NoteId) {
    let tenant = format!(
        "{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    let (store_a, store_b) = (
        open(pool, &tenant, "process-a").await,
        open(pool, &tenant, "process-b").await,
    );
    let ws = WorkspaceId::from("projection-race");
    store_a.insert_workspace(&workspace(&ws)).await.unwrap();
    store_a
        .insert_note(&note(&ws, "spec", "[Task](intent://local/task/task)"))
        .await
        .unwrap();
    let task = NoteId::from("task");
    let mut row = note(&ws, task.as_str(), "body");
    row.parent_id = Some(NoteId::from("spec"));
    row.metadata.task = Some(TaskMetadata {
        status: TaskStatus::NotStarted,
        ..Default::default()
    });
    store_a.insert_note(&row).await.unwrap();
    (store_a, store_b, ws, task)
}

/// Process A's write commits `a_status` and its projection parks right
/// before the baseline swap; process B then writes `b_status` and projects.
/// Returns A's bus, B's services and bus, and the park, after A finished.
async fn race_parked_projection(
    store_a: &Store,
    store_b: Store,
    ws: &WorkspaceId,
    task: &NoteId,
    a_status: &'static str,
    b_status: &'static str,
) -> (EventBus, Services, EventBus, std::sync::Arc<PausePoint>) {
    let park = PausePoint::new("task projection baseline swap");
    let bus_a = EventBus::new(store_a.clone()).with_projection_commit_park_for_test(park.clone());
    let a = Services::new_isolated(store_a.clone()).with_event_bus(bus_a.clone());
    let (b, bus_b) = process(store_b);
    let mut write = tokio::spawn({
        let (ws, task) = (ws.clone(), task.clone());
        async move { set_status(&a, &ws, &task, a_status).await }
    });
    assert!(park.reached(&mut write).await.is_none());
    set_status(&b, ws, task, b_status).await;
    park.open();
    write.await.expect("A's write");
    (bus_a, b, bus_b, park)
}

/// The log's last projection of `task` and the statistics are the committed
/// state (a task never projected must not be in the log at all).
async fn assert_log_is_committed(
    store: &Store,
    services: &Services,
    ws: &WorkspaceId,
    task: &NoteId,
) {
    let current = with_caller(Caller::Daemon, services.task_list(ws.clone(), None))
        .await
        .expect("task.list");
    let committed = current.tasks.iter().find(|t| t.id == *task).unwrap();
    let (row, stats) = last_projection(store, ws, task).await;
    if let Some(row) = row {
        assert_eq!(
            row,
            serde_json::to_value(committed).unwrap(),
            "the log's last task:updated row of the task is its committed state"
        );
    }
    if let Some(stats) = stats {
        assert_eq!(
            stats,
            serde_json::to_value(&current.stats).unwrap(),
            "the log's last task statistics are the committed ones"
        );
    }
}

/// A projection whose baseline swap loses to another process's re-reads the
/// new baseline and swaps again, instead of committing its older read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_projection_that_loses_the_baseline_swap_diffs_again() {
    let Some(pool) = pool().await else { return };
    let (store_a, store_b, ws, task) = seeded(&pool, "task-projection-lost").await;
    let (bus_a, b, bus_b, park) =
        race_parked_projection(&store_a, store_b, &ws, &task, "in_progress", "complete").await;
    assert_eq!(
        park.arrivals(),
        2,
        "A's swap lost to B's, so A re-read the baseline and swapped again"
    );
    let committed = with_caller(Caller::Daemon, b.task_list(ws.clone(), None))
        .await
        .unwrap();
    assert_eq!(committed.tasks[0].status, TaskStatus::Complete);
    assert_log_is_committed(&store_a, &b, &ws, &task).await;
    bus_a.shutdown().await.unwrap();
    bus_b.shutdown().await.unwrap();
}

/// A write that leaves the tasks as the stored baseline still moves its
/// version: B puts the task back to not started while A's projection of
/// "in progress" is pending, so A's swap must lose, or A's older state
/// would land last.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unchanged_projection_still_invalidates_an_older_pending_one() {
    let Some(pool) = pool().await else { return };
    let (store_a, store_b, ws, task) = seeded(&pool, "task-projection-aba").await;
    let (bus_a, b, bus_b, park) =
        race_parked_projection(&store_a, store_b, &ws, &task, "in_progress", "not_started").await;
    assert_eq!(park.arrivals(), 2, "A's stale swap lost and was redone");
    let committed = with_caller(Caller::Daemon, b.task_list(ws.clone(), None))
        .await
        .unwrap();
    assert_eq!(committed.tasks[0].status, TaskStatus::NotStarted);
    assert_log_is_committed(&store_a, &b, &ws, &task).await;
    bus_a.shutdown().await.unwrap();
    bus_b.shutdown().await.unwrap();
}
