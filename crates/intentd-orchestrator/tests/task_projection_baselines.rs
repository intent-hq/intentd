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
