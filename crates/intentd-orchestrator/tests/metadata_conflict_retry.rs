//! Unversioned note metadata writes on a Postgres tenant shared by two
//! processes. Each Postgres note write compares the `rev` the writer read,
//! and a note's write lane orders writers of one process only. A metadata
//! writer the caller sent no `expectedVersion` (task status, relations,
//! assignees, title and tags) must therefore re-read and retry when another
//! process wrote the note between its read and its write, instead of
//! failing the request with `Conflict`.
//!
//! Each test parks process A's write right before the store write, commits
//! process B's write of a different field of the same note in that window,
//! then checks that A's request succeeds and both changes are stored.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

use std::future::Future;
use std::sync::Arc;

use intent_core::{
    now_iso, with_caller, AgentId, Caller, Error, Note, NoteId, NoteUpdateInput, TaskMetadata,
    TaskStatus, WorkspaceApi, WorkspaceId,
};
use intent_services::test_support::fixtures;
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

/// An unclaimed store of `tenant` with its own process-local state (its own
/// note write lanes), as if opened by the daemon `process`.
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

/// Process A and B stores of a fresh tenant, a workspace, and process A's
/// `Services` with the metadata write park armed.
struct Rig {
    a: Services,
    b: Store,
    park: Arc<PausePoint>,
    ws: WorkspaceId,
}

async fn rig(pool: &PgPool, prefix: &str) -> Rig {
    let tenant = format!(
        "{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    let store_a = open(pool, &tenant, "process-a").await;
    let b = open(pool, &tenant, "process-b").await;
    let ws = WorkspaceId::new();
    store_a
        .insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("workspace");
    let park = PausePoint::new("note metadata write");
    let a = Services::new_isolated(store_a).with_note_metadata_write_park_for_test(park.clone());
    Rig { a, b, park, ws }
}

impl Rig {
    async fn insert(&self, id: &str, task: Option<TaskMetadata>) -> NoteId {
        let mut note = fixtures::note(&self.ws, id, "body");
        note.metadata.task = task;
        self.b.insert_note(&note).await.expect("insert note");
        note.id
    }

    async fn stored(&self, id: &NoteId) -> Note {
        self.b.get_note(&self.ws, id).await.expect("stored note")
    }

    /// Process B's metadata write of `id`, from its own read, under its own
    /// lane: the write process A's parked read did not see.
    async fn b_writes(&self, id: &NoteId, change: impl FnOnce(&mut Note)) {
        let lock = self.b.lock_note_content(&self.ws, id).await;
        let mut note = self.b.get_note(&self.ws, id).await.expect("B reads");
        change(&mut note);
        note.updated_at = now_iso();
        self.b
            .update_note_metadata(&lock, &note)
            .await
            .expect("B writes");
    }

    /// Run `op` on process A as the daemon, park it right before its write, let B commit
    /// `change` to the same note, then release A and return its result.
    async fn race<T: Send + std::fmt::Debug + 'static>(
        &self,
        id: &NoteId,
        op: impl Future<Output = intent_core::Result<T>> + Send + 'static,
        change: impl FnOnce(&mut Note),
    ) -> intent_core::Result<T> {
        let mut op = tokio::spawn(with_caller(Caller::Daemon, op));
        assert!(
            self.park.reached(&mut op).await.is_none(),
            "A ended before its write"
        );
        self.b_writes(id, change).await;
        self.park.release();
        op.await.expect("A's task")
    }
}

fn task(status: TaskStatus) -> TaskMetadata {
    TaskMetadata {
        status,
        ..TaskMetadata::default()
    }
}

fn tag_b(note: &mut Note) {
    note.tags.push("from-b".into());
}

fn title_b(note: &mut Note) {
    note.title = "Title from B".into();
}

fn status_of(note: &Note) -> TaskStatus {
    note.metadata.task.as_ref().expect("a task").status
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn task_status_retries_another_process_write() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "meta-status").await;
    let id = rig.insert("t1", Some(task(TaskStatus::NotStarted))).await;

    let a = rig.a.clone();
    let (ws, note) = (rig.ws.clone(), id.clone());
    let done = rig
        .race(
            &id,
            async move {
                a.task_update_note_status(ws, note, "in_progress".into(), None, None)
                    .await
            },
            tag_b,
        )
        .await;

    let done = done.expect("the status write retries instead of failing");
    assert_eq!(done.status, TaskStatus::InProgress);
    let stored = rig.stored(&id).await;
    assert_eq!(status_of(&stored), TaskStatus::InProgress);
    assert_eq!(stored.tags, vec!["from-b".to_string()], "B's write is kept");
    assert_eq!(stored.rev, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn task_status_with_expected_version_still_conflicts() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "meta-status-cas").await;
    let id = rig.insert("t1", Some(task(TaskStatus::NotStarted))).await;

    let a = rig.a.clone();
    let (ws, note) = (rig.ws.clone(), id.clone());
    let done = rig
        .race(
            &id,
            async move {
                a.task_update_note_status(ws, note, "in_progress".into(), Some(0), None)
                    .await
            },
            tag_b,
        )
        .await;

    assert!(
        matches!(done, Err(Error::Conflict { .. })),
        "a caller's expectedVersion is a compare-and-swap, never retried: {done:?}"
    );
    let stored = rig.stored(&id).await;
    assert_eq!(status_of(&stored), TaskStatus::NotStarted);
    assert_eq!(stored.rev, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn note_update_metadata_retries_another_process_write() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "meta-title").await;
    let id = rig.insert("n1", None).await;

    let a = rig.a.clone();
    let (ws, note) = (rig.ws.clone(), id.clone());
    let done = rig
        .race(
            &id,
            async move {
                a.update_note_metadata(ws, note, Some("Title from A".into()), None, None, None)
                    .await
            },
            tag_b,
        )
        .await;

    done.expect("note.updateMetadata retries instead of failing");
    let stored = rig.stored(&id).await;
    assert_eq!(stored.title, "Title from A");
    assert_eq!(stored.tags, vec!["from-b".to_string()]);
    assert_eq!(stored.rev, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn note_update_tags_retries_another_process_write() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "meta-tags").await;
    let id = rig.insert("n1", None).await;

    let a = rig.a.clone();
    let (ws, note) = (rig.ws.clone(), id.clone());
    let input = NoteUpdateInput {
        tags: Some(vec!["from-a".into()]),
        ..NoteUpdateInput::default()
    };
    let done = rig
        .race(
            &id,
            async move { a.update_note(ws, note, input).await },
            title_b,
        )
        .await;

    let done = done.expect("note.update (tags) retries instead of failing");
    assert_eq!(done.rev, 2);
    let stored = rig.stored(&id).await;
    assert_eq!(stored.tags, vec!["from-a".to_string()]);
    assert_eq!(stored.title, "Title from B");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mark_as_task_retries_another_process_write() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "meta-mark").await;
    let id = rig.insert("t1", Some(task(TaskStatus::NotStarted))).await;

    let a = rig.a.clone();
    let (ws, note) = (rig.ws.clone(), id.clone());
    let done = rig
        .race(
            &id,
            async move {
                a.mark_as_task(ws, note, "complete".into(), vec![], None, None, None, None)
                    .await
            },
            title_b,
        )
        .await;

    done.expect("task.markAsTask retries instead of failing");
    let stored = rig.stored(&id).await;
    assert_eq!(status_of(&stored), TaskStatus::Complete);
    assert_eq!(stored.title, "Title from B");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_relations_retries_another_process_write() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "meta-relations").await;
    let blocker = rig.insert("t0", Some(task(TaskStatus::NotStarted))).await;
    let id = rig.insert("t1", Some(task(TaskStatus::NotStarted))).await;

    let a = rig.a.clone();
    let (ws, note, deps) = (rig.ws.clone(), id.clone(), vec![blocker.clone()]);
    let done = rig
        .race(
            &id,
            async move { a.task_set_relations(ws, note, Some(deps), None).await },
            tag_b,
        )
        .await;

    done.expect("task.setRelations retries instead of failing");
    let stored = rig.stored(&id).await;
    assert_eq!(
        stored.metadata.task.as_ref().unwrap().depends_on,
        vec![blocker]
    );
    assert_eq!(stored.tags, vec!["from-b".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn assign_agent_retries_another_process_write() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "meta-assign").await;
    let id = rig.insert("t1", Some(task(TaskStatus::NotStarted))).await;
    let agent = AgentId::from(format!("agent-{}", uuid::Uuid::new_v4()).as_str());

    let a = rig.a.clone();
    let (ws, note, agent_id) = (rig.ws.clone(), id.clone(), agent.0.clone());
    let done = rig
        .race(
            &id,
            async move { a.assign_agent(ws, note, agent_id, None).await },
            tag_b,
        )
        .await;

    done.expect("task.assignAgent retries instead of failing");
    let stored = rig.stored(&id).await;
    let task = stored.metadata.task.as_ref().unwrap();
    assert_eq!(task.assigned_agent_ids, vec![agent]);
    assert_eq!(task.status, TaskStatus::InProgress);
    assert_eq!(stored.tags, vec!["from-b".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_agent_from_tasks_retries_another_process_write() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "meta-strip").await;
    let agent = AgentId::from(format!("agent-{}", uuid::Uuid::new_v4()).as_str());
    let id = rig
        .insert(
            "t1",
            Some(TaskMetadata {
                status: TaskStatus::InProgress,
                assigned_agent_ids: vec![agent.clone()],
                ..TaskMetadata::default()
            }),
        )
        .await;

    let a = rig.a.clone();
    let (ws, removed) = (rig.ws.clone(), agent.clone());
    let done = rig
        .race(
            &id,
            async move { a.remove_agent_from_all_tasks(ws, removed).await },
            tag_b,
        )
        .await;

    let done = done.expect("task.removeAgentFromAllTasks retries instead of failing");
    assert_eq!(done.updated_count, 1);
    let stored = rig.stored(&id).await;
    assert!(stored
        .metadata
        .task
        .as_ref()
        .unwrap()
        .assigned_agent_ids
        .is_empty());
    assert_eq!(stored.tags, vec!["from-b".to_string()]);
}
