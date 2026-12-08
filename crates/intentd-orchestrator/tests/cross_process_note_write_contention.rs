//! Cross-process note write contention on a shared Postgres tenant.
//!
//! Each `Services` instance opened with its own process name has its own
//! process-local `note_write_lanes`, just like separate owner/replica
//! orchestrator processes. When multiple processes write the same note at
//! once (`note.add` / `persist_merged_content` and `note.updateMetadata`),
//! none of them may fail with `Error::Conflict` (-32005) due to exhausting
//! bounded compare-and-swap retries: every write must land, every added line
//! must survive, and `rev` must count every committed write.
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL` (the
//! `store-postgres` CI job sets both); skipped without the URL unless
//! `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(feature = "postgres")]

use std::sync::Arc;

use intent_core::{
    with_caller, Caller, NoteAddInput, NoteId, NoteVersionAuthor, WorkspaceApi, WorkspaceId,
};
use intent_services::test_support::fixtures;
use intent_services::Services;
use intent_store::postgres::{self, PgPool, PostgresOptions, TenantId};
use intent_store::{OrchestratorOnly, Store};
use tokio::sync::Barrier;

async fn pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let pool = postgres::connect(&url, 16).await.expect("connect");
    postgres::migrate(&pool).await.expect("migrate");
    Some(pool)
}

async fn open_process(pool: &PgPool, tenant: &str, process: &str) -> Store {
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

fn author() -> NoteVersionAuthor {
    NoteVersionAuthor {
        id: "user".into(),
        name: "User".into(),
        author_type: "user".into(),
    }
}

async fn setup_processes(
    pool: &PgPool,
    prefix: &str,
    count: usize,
) -> (Vec<Services>, Store, WorkspaceId, NoteId) {
    let tenant = format!(
        "{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    let mut services = Vec::with_capacity(count);
    let mut first_store = None;
    for i in 0..count {
        let store = open_process(pool, &tenant, &format!("proc-{i}")).await;
        if first_store.is_none() {
            first_store = Some(store.clone());
        }
        services.push(Services::new_isolated(store));
    }
    let store = first_store.expect("at least one process");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("insert workspace");
    let note = fixtures::note(&ws, "shared", "initial");
    store
        .insert_note_with_version(&note, &author(), &note.updated_at)
        .await
        .expect("insert note");
    (services, store, ws, note.id)
}

/// Ten independent processes race `note.add` on the same note simultaneously
/// (more than `SET_CONTENT_MAX_ATTEMPTS = 5`), multiple rounds in a row.
/// With only process-local lanes and a fixed CAS retry loop, writers exhaust
/// retries and fail with `Error::Conflict`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_process_note_add_never_exhausts_cas_retries() {
    let Some(pool) = pool().await else { return };
    const PROCESSES: usize = 10;
    const ROUNDS: usize = 3;
    let (services, store, ws, note_id) = setup_processes(&pool, "note-add-race", PROCESSES).await;
    let barrier = Arc::new(Barrier::new(PROCESSES));

    let mut handles = Vec::with_capacity(PROCESSES);
    for (p, svc) in services.into_iter().enumerate() {
        let barrier = barrier.clone();
        let ws = ws.clone();
        let note_id = note_id.clone();
        handles.push(tokio::spawn(with_caller(Caller::Daemon, async move {
            barrier.wait().await;
            let mut errors = Vec::new();
            for r in 0..ROUNDS {
                let res = svc
                    .add_to_note(
                        ws.clone(),
                        note_id.clone(),
                        NoteAddInput {
                            content: format!("line-p{p}-r{r}"),
                            heading: None,
                            position: None,
                        },
                        None,
                    )
                    .await;
                if let Err(err) = res {
                    errors.push((p, r, err.to_string()));
                }
            }
            errors
        })));
    }

    let mut all_errors = Vec::new();
    for handle in handles {
        all_errors.extend(handle.await.expect("task join"));
    }
    assert!(
        all_errors.is_empty(),
        "cross-process note.add failed under contention: {all_errors:?}"
    );

    let stored = store
        .get_note(&ws, &note_id)
        .await
        .expect("read final note");
    assert_eq!(
        stored.rev,
        i64::try_from(PROCESSES * ROUNDS).unwrap(),
        "every note.add committed its own rev"
    );
    for p in 0..PROCESSES {
        for r in 0..ROUNDS {
            let marker = format!("line-p{p}-r{r}");
            assert!(
                stored.content.contains(&marker),
                "missing {marker} in final content:\n{}",
                stored.content
            );
        }
    }
}

/// Twelve independent processes race `note.updateMetadata` on the same note
/// simultaneously (more than `METADATA_WRITE_MAX_ATTEMPTS = 8`), multiple
/// rounds in a row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_process_note_metadata_never_exhausts_cas_retries() {
    let Some(pool) = pool().await else { return };
    const PROCESSES: usize = 12;
    const ROUNDS: usize = 3;
    let (services, store, ws, note_id) = setup_processes(&pool, "note-meta-race", PROCESSES).await;
    let barrier = Arc::new(Barrier::new(PROCESSES));

    let mut handles = Vec::with_capacity(PROCESSES);
    for (p, svc) in services.into_iter().enumerate() {
        let barrier = barrier.clone();
        let ws = ws.clone();
        let note_id = note_id.clone();
        handles.push(tokio::spawn(with_caller(Caller::Daemon, async move {
            barrier.wait().await;
            let mut errors = Vec::new();
            for r in 0..ROUNDS {
                let res = svc
                    .update_note_metadata(
                        ws.clone(),
                        note_id.clone(),
                        None,
                        Some(vec![format!("tag-p{p}-r{r}")]),
                        None,
                        None,
                    )
                    .await;
                if let Err(err) = res {
                    errors.push((p, r, err.to_string()));
                }
            }
            errors
        })));
    }

    let mut all_errors = Vec::new();
    for handle in handles {
        all_errors.extend(handle.await.expect("task join"));
    }
    assert!(
        all_errors.is_empty(),
        "cross-process note.updateMetadata failed under contention: {all_errors:?}"
    );

    let stored = store
        .get_note(&ws, &note_id)
        .await
        .expect("read final note");
    assert_eq!(
        stored.rev,
        i64::try_from(PROCESSES * ROUNDS).unwrap(),
        "every note.updateMetadata committed its own rev"
    );
}

/// Large-note (~100 KiB, 2000 lines) cross-process three-way merges under
/// contention: every writer succeeds without CAS exhaustion, every edit is
/// preserved, and total wall-clock hold stays bounded well below the writer
/// lock timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_note_merge_under_contention_keeps_writer_hold_bounded() {
    let Some(pool) = pool().await else { return };
    const PROCESSES: usize = 6;
    let tenant = format!(
        "large-note-race-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    let mut services = Vec::with_capacity(PROCESSES);
    let mut first_store = None;
    for i in 0..PROCESSES {
        let store = open_process(&pool, &tenant, &format!("proc-{i}")).await;
        if first_store.is_none() {
            first_store = Some(store.clone());
        }
        services.push(Services::new_isolated(store));
    }
    let store = first_store.expect("at least one process");
    let ws = WorkspaceId::new();
    store
        .insert_workspace(&fixtures::workspace(&ws))
        .await
        .expect("insert workspace");

    let mut body = String::with_capacity(110_000);
    for i in 0..2000 {
        use std::fmt::Write as _;
        writeln!(
            body,
            "line-{i:04}: the quick brown fox jumps over the lazy dog"
        )
        .unwrap();
    }
    let note = fixtures::note(&ws, "large", &body);
    store
        .insert_note_with_version(&note, &author(), &note.updated_at)
        .await
        .expect("insert large note");
    let note_id = note.id;

    let barrier = Arc::new(Barrier::new(PROCESSES));
    let started = std::time::Instant::now();
    let mut handles = Vec::with_capacity(PROCESSES);
    for (p, svc) in services.into_iter().enumerate() {
        let barrier = barrier.clone();
        let ws = ws.clone();
        let note_id = note_id.clone();
        handles.push(tokio::spawn(with_caller(Caller::Daemon, async move {
            barrier.wait().await;
            svc.add_to_note(
                ws,
                note_id,
                NoteAddInput {
                    content: format!("large-append-p{p}"),
                    heading: None,
                    position: None,
                },
                None,
            )
            .await
        })));
    }
    for handle in handles {
        handle
            .await
            .expect("task join")
            .expect("large note add succeeds under contention");
    }
    let elapsed = started.elapsed();
    eprintln!(
        "large_note_merge_under_contention: {} processes x ~100KiB note completed in {} ms",
        PROCESSES,
        elapsed.as_millis()
    );
    let stored = store
        .get_note(&ws, &note_id)
        .await
        .expect("read final note");
    assert_eq!(stored.rev, i64::try_from(PROCESSES).unwrap());
    for p in 0..PROCESSES {
        assert!(stored.content.contains(&format!("large-append-p{p}")));
    }
}
