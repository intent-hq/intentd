//! Unversioned whole-row note writes, and the stray spec adoption, on a
//! Postgres tenant shared by two processes.
//!
//! `note.restoreVersion` and the `note.update` content arm write the whole
//! row gated on the `rev` they read, and a note's write lane orders writers
//! of one process only. A caller who sent no `expectedVersion` must not see
//! another process's write between that read and the write as `Conflict`
//! (or, for a size-guarded write, as `ContentBaseMismatch`): the write
//! re-reads and runs again. A caller's `expectedVersion` stays a
//! compare-and-swap.
//!
//! The stray spec adoption reparents the stray note's children to `spec`;
//! it bumps each child's `rev` so another process's writer that read the
//! child before cannot write the old parent back through its compare.
//!
//! Each test parks process A's write right before the store write, commits
//! process B's write in that window, then releases A.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

use std::future::Future;
use std::sync::Arc;

use intent_core::{
    now_iso, with_caller, Caller, Error, Note, NoteId, NoteUpdateInput, NoteVersionAuthor,
    TaskMetadata, TaskStatus, WorkspaceApi, WorkspaceId,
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

/// Which of process A's writes the rig parks.
#[derive(Clone, Copy)]
enum Park {
    /// An unversioned whole-row note write (`note_content_write`).
    Content,
    /// An unversioned note metadata write (`note_metadata_write`).
    Metadata,
}

/// Process A and B stores of a fresh tenant, a workspace, and process A's
/// `Services` with one write park armed.
struct Rig {
    a: Services,
    b: Store,
    park: Arc<PausePoint>,
    ws: WorkspaceId,
}

async fn rig(pool: &PgPool, prefix: &str, parked: Park) -> Rig {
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
    let park = PausePoint::new("note write");
    let a = Services::new_isolated(store_a);
    let a = match parked {
        Park::Content => a.with_note_content_write_park_for_test(park.clone()),
        Park::Metadata => a.with_note_metadata_write_park_for_test(park.clone()),
    };
    Rig { a, b, park, ws }
}

fn author() -> NoteVersionAuthor {
    NoteVersionAuthor {
        id: "user".into(),
        name: "User".into(),
        author_type: "user".into(),
    }
}

impl Rig {
    /// Insert note `id` with `content` and its first version snapshot.
    async fn insert(&self, id: &str, content: &str) -> NoteId {
        let note = fixtures::note(&self.ws, id, content);
        self.b
            .insert_note_with_version(&note, &author(), &note.updated_at)
            .await
            .expect("insert note");
        note.id
    }

    async fn stored(&self, id: &NoteId) -> Note {
        self.b.get_note(&self.ws, id).await.expect("stored note")
    }

    /// Process B's text write of `id`, recorded as a new version.
    async fn b_writes_content(&self, id: &NoteId, content: &str) {
        let lock = self.b.lock_note_content(&self.ws, id).await;
        let mut note = self.b.get_note(&self.ws, id).await.expect("B reads");
        note.content = content.into();
        note.updated_at = now_iso();
        self.b
            .update_note_with_version(&lock, &note, None, &author(), &note.updated_at)
            .await
            .expect("B writes content");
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

    /// Run `op` on process A as the daemon, park it right before its write,
    /// run process B's `b`, then release A and return its result.
    async fn race<T, B>(
        &self,
        op: impl Future<Output = intent_core::Result<T>> + Send + 'static,
        b: B,
    ) -> intent_core::Result<T>
    where
        T: Send + std::fmt::Debug + 'static,
        B: Future<Output = ()>,
    {
        let mut op = tokio::spawn(with_caller(Caller::Daemon, op));
        assert!(
            self.park.reached(&mut op).await.is_none(),
            "A ended before its write"
        );
        b.await;
        self.park.release();
        op.await.expect("A's task")
    }
}

fn tag_b(note: &mut Note) {
    note.tags.push("from-b".into());
}

fn content_update(content: &str) -> NoteUpdateInput {
    NoteUpdateInput {
        content: Some(content.into()),
        ..NoteUpdateInput::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restore_version_retries_another_process_write() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "content-restore", Park::Content).await;
    let id = rig.insert("n1", "first body").await;
    rig.b_writes_content(&id, "second body").await;

    let a = rig.a.clone();
    let (ws, note) = (rig.ws.clone(), id.clone());
    let done = rig
        .race(
            async move { a.restore_note_version(ws, note, 1, None).await },
            rig.b_writes(&id, tag_b),
        )
        .await;

    let done = done.expect("the restore retries instead of failing");
    assert_eq!(done.restored_from, 1);
    let stored = rig.stored(&id).await;
    assert_eq!(stored.content, "first body", "the restore is applied");
    assert_eq!(stored.tags, vec!["from-b".to_string()], "B's write is kept");
    assert_eq!(stored.rev, 3);
    assert_eq!(done.note.rev, stored.rev);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restore_version_retry_restores_over_another_process_text() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "content-restore-text", Park::Content).await;
    let id = rig.insert("n1", "first body").await;
    rig.b_writes_content(&id, "second body").await;

    let a = rig.a.clone();
    let (ws, note) = (rig.ws.clone(), id.clone());
    let done = rig
        .race(
            async move { a.restore_note_version(ws, note, 1, None).await },
            rig.b_writes_content(&id, "third body"),
        )
        .await;

    let done = done.expect("the restore retries instead of failing");
    assert_eq!(
        rig.stored(&id).await.content,
        "first body",
        "a restore replaces whatever text is current when it lands"
    );
    let restored = rig
        .b
        .get_note_version(&rig.ws, &id, done.v)
        .await
        .expect("the restore's version");
    assert_eq!(restored.content, "first body");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn note_update_content_retries_another_process_write() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "content-update", Park::Content).await;
    let id = rig.insert("n1", "first body").await;

    let a = rig.a.clone();
    let (ws, note) = (rig.ws.clone(), id.clone());
    let done = rig
        .race(
            async move { a.update_note(ws, note, content_update("A's body")).await },
            rig.b_writes(&id, tag_b),
        )
        .await;

    let done = done.expect("the text write retries instead of failing");
    let stored = rig.stored(&id).await;
    assert_eq!(stored.content, "A's body");
    assert_eq!(stored.tags, vec!["from-b".to_string()], "B's write is kept");
    assert_eq!(stored.rev, 2);
    assert_eq!(done.rev, stored.rev);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn note_update_guarded_content_retries_when_the_base_still_matches() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "content-update-base", Park::Content).await;
    let id = rig.insert("n1", "first body").await;

    let a = rig.a.clone();
    let (ws, note) = (rig.ws.clone(), id.clone());
    let input = NoteUpdateInput {
        base_content_bytes: Some("first body".len() as u64),
        ..content_update("A's body")
    };
    let done = rig
        .race(
            async move { a.update_note(ws, note, input).await },
            rig.b_writes(&id, tag_b),
        )
        .await;

    done.expect("B left the text alone, so A's base still matches");
    let stored = rig.stored(&id).await;
    assert_eq!(stored.content, "A's body");
    assert_eq!(stored.tags, vec!["from-b".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn note_update_guarded_content_rechecks_the_base_on_retry() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "content-update-base-moved", Park::Content).await;
    let id = rig.insert("n1", "first body").await;

    let a = rig.a.clone();
    let (ws, note) = (rig.ws.clone(), id.clone());
    let input = NoteUpdateInput {
        base_content_bytes: Some("first body".len() as u64),
        ..content_update("A's body")
    };
    let done = rig
        .race(
            async move { a.update_note(ws, note, input).await },
            rig.b_writes_content(&id, "a longer body from B"),
        )
        .await;

    assert!(
        matches!(
            done,
            Err(Error::ContentBaseMismatch {
                base_content_bytes: 10,
                resolved_base_bytes: Some(20),
            })
        ),
        "B changed the text A's base measured: {done:?}"
    );
    assert_eq!(rig.stored(&id).await.content, "a longer body from B");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn note_update_content_with_expected_version_still_conflicts() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "content-update-cas", Park::Content).await;
    let id = rig.insert("n1", "first body").await;

    let a = rig.a.clone();
    let (ws, note) = (rig.ws.clone(), id.clone());
    let input = NoteUpdateInput {
        expected_version: Some(0),
        ..content_update("A's body")
    };
    let done = rig
        .race(
            async move { a.update_note(ws, note, input).await },
            rig.b_writes(&id, tag_b),
        )
        .await;

    assert!(
        matches!(done, Err(Error::Conflict { .. })),
        "a caller's expectedVersion is a compare-and-swap, never retried: {done:?}"
    );
    let stored = rig.stored(&id).await;
    assert_eq!(stored.content, "first body");
    assert_eq!(stored.rev, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stray_spec_adoption_is_not_reverted_by_a_stale_child_write() {
    let Some(pool) = pool().await else { return };
    let rig = rig(&pool, "stray-spec-child", Park::Metadata).await;
    let mut stray = fixtures::note(&rig.ws, "stray", "spec body");
    stray.title = "Spec".into();
    rig.b.insert_note(&stray).await.expect("stray spec");
    let mut child = fixtures::note(&rig.ws, "c1", "child body");
    child.parent_id = Some(stray.id.clone());
    child.metadata.task = Some(TaskMetadata {
        status: TaskStatus::NotStarted,
        ..TaskMetadata::default()
    });
    rig.b.insert_note(&child).await.expect("child");

    let a = rig.a.clone();
    let (ws, note) = (rig.ws.clone(), child.id.clone());
    let adopted = async {
        let adopted = rig.b.adopt_stray_spec_note(&rig.ws).await.expect("adopt");
        assert_eq!(adopted.map(|(id, _)| id), Some(stray.id.clone()));
    };
    let done = rig
        .race(
            async move {
                a.task_update_note_status(ws, note, "in_progress".into(), None, None)
                    .await
            },
            adopted,
        )
        .await;

    done.expect("the status write retries instead of failing");
    let stored = rig.stored(&child.id).await;
    assert_eq!(
        stored.parent_id.as_ref().map(NoteId::as_str),
        Some("spec"),
        "A's write must not restore the parent it read before the adoption"
    );
    assert_eq!(
        stored.metadata.task.as_ref().map(|t| t.status),
        Some(TaskStatus::InProgress)
    );
}
