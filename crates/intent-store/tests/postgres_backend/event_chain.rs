//! The event chain: on Postgres every event row records the seq of the
//! tenant's previous event (`event.prev_seq`), so a receiver that sees an
//! event can tell whether it missed one. `row_seq` alone cannot: other
//! tables take numbers from the same tenant counter, so event seqs have
//! gaps. A trigger keeps the chain on every insert path (the batching
//! writer, `insert_event_on`, a `WriteTx` append); the inserts and the
//! after-commit hand-off return each event's [`EventLink`]. `SQLite` keeps
//! no chain: its links have no `prev`.
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::{ActorType, ClientId, Event, EventActor, Workspace, WorkspaceId};
use intent_store::postgres::{PgPool, PostgresOptions, TenantId, WriterLimits};
use intent_store::{CommittedEvents, EventLink, EventSeq, NewEvent, Store};
use intentd_test_support::uncapped_test_timeout;
use serde_json::json;

use crate::harness::{hold_writer_lock, parity_test, test_db};

const T0: &str = "2026-12-11T00:00:00Z";
const WS: &str = "ws-chain";
/// Write rounds per store handle in the interleaving test.
const ROUNDS: usize = 20;

fn event(n: &str) -> NewEvent {
    NewEvent {
        workspace_id: WorkspaceId(WS.into()),
        timestamp: T0.into(),
        event_type: "test:chain".into(),
        actor: EventActor {
            actor_type: ActorType::System,
            ..Default::default()
        },
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: json!({ "n": n }),
    }
}

/// Records the links of every hand-off.
#[derive(Default)]
struct Recorder(Mutex<Vec<(String, EventLink)>>);

impl CommittedEvents for Recorder {
    fn committed(&self, events: &[(Event, EventLink)]) {
        let mut seen = self.0.lock().unwrap();
        seen.extend(events.iter().map(|(e, link)| (e.id.clone(), *link)));
    }
}

/// `(row_seq, prev_seq)` of the tenant's events above `after`, in seq order.
async fn chain(admin: &PgPool, tenant: &str, after: EventSeq) -> Vec<(i64, Option<i64>)> {
    sqlx::query_as(
        "SELECT row_seq, prev_seq FROM event WHERE tenant_id = $1 AND row_seq > $2 \
         ORDER BY row_seq",
    )
    .bind(tenant)
    .bind(i64::try_from(after).unwrap())
    .fetch_all(admin)
    .await
    .unwrap()
}

/// The chain above `start` is unbroken: the first event links to `start`,
/// each later one to the event before it.
#[track_caller]
fn assert_unbroken(rows: &[(i64, Option<i64>)], start: EventSeq) {
    let mut prev = i64::try_from(start).unwrap();
    for (seq, link) in rows {
        assert_eq!(
            *link,
            Some(prev),
            "event {seq} must link to {prev}: {rows:?}"
        );
        prev = *seq;
    }
}

fn link_of(rows: &[(i64, Option<i64>)], seq: EventSeq) -> EventLink {
    let (_, prev) = rows
        .iter()
        .find(|(s, _)| u64::try_from(*s).unwrap() == seq)
        .unwrap_or_else(|| panic!("no event row {seq}: {rows:?}"));
    EventLink {
        seq,
        prev: prev.map(|p| u64::try_from(p).unwrap()),
    }
}

parity_test!(every_insert_path_extends_one_chain, |store, tenant, db| {
    store
        .insert_workspace(&Workspace {
            id: WorkspaceId(WS.into()),
            title: "chain".into(),
            branch: "main".into(),
            created_at: T0.into(),
            updated_at: T0.into(),
            ..Workspace::default()
        })
        .await
        .unwrap();
    let start = store.max_event_seq().await.unwrap();
    let recorder = Arc::new(Recorder::default());

    // The batching writer's insert.
    let mut returned = store
        .insert_events_linked(&[event("w1"), event("w2")])
        .await
        .unwrap();
    // Other row_seq tables take numbers from the same counter in between.
    store.set_setting("chain-gap", "1").await.unwrap();
    // insert_event_on, in its own transaction.
    store.insert_event_seq(&event("one")).await.unwrap();
    store.set_setting("chain-gap", "2").await.unwrap();
    // A WriteTx append, handed off after commit.
    store
        .set_workspace_browser_client_with_event(
            &WorkspaceId(WS.into()),
            Some(&ClientId::from_string("desktop-a")),
            &event("tx"),
            recorder.clone(),
        )
        .await
        .unwrap();
    returned.extend(store.insert_events_linked(&[event("w3")]).await.unwrap());
    let handed_off = recorder.0.lock().unwrap().clone();
    assert_eq!(handed_off.len(), 1, "{handed_off:?}");

    let Some(db) = db else {
        // SQLite keeps no chain.
        assert!(
            returned.iter().all(|(_, link)| link.prev.is_none()),
            "{returned:?}"
        );
        assert_eq!(handed_off[0].1.prev, None);
        return;
    };
    let rows = chain(&db.admin, tenant, start).await;
    assert_eq!(rows.len(), 5, "{rows:?}");
    assert_unbroken(&rows, start);
    // The returned and handed-off links are the stored ones.
    for (_, link) in &returned {
        assert_eq!(*link, link_of(&rows, link.seq));
    }
    assert_eq!(handed_off[0].1, link_of(&rows, handed_off[0].1.seq));
    // The batch links within itself.
    assert_eq!(returned[1].1.prev, Some(returned[0].1.seq));
});

/// Patient writers: one lock attempt outlasts every wait here.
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

async fn open_as(pool: &PgPool, tenant: &str, process: &str) -> Store {
    Store::open_postgres_as_process(
        pool.clone(),
        TenantId::new(tenant).unwrap(),
        options(),
        process,
        intent_store::OrchestratorOnly::for_tests(),
    )
    .await
    .expect("open the tenant")
}

/// Two store handles (two processes' writer slots) write the tenant at
/// once, through the batching insert and in-transaction appends, with
/// other tables written in between: the chain has no gap and no fork, and
/// every returned link is the stored one.
#[tokio::test]
async fn two_store_handles_interleave_into_one_chain() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "event-chain-two-handles";
    let a = open_as(&db.app, tenant, "a").await;
    let b = open_as(&db.app, tenant, "b").await;
    a.insert_workspace(&Workspace {
        id: WorkspaceId(WS.into()),
        title: "chain".into(),
        branch: "main".into(),
        created_at: T0.into(),
        updated_at: T0.into(),
        ..Workspace::default()
    })
    .await
    .unwrap();
    let start = a.max_event_seq().await.unwrap();

    let mut writers = tokio::task::JoinSet::new();
    for (name, store) in [("a", a), ("b", b)] {
        writers.spawn(async move {
            let recorder = Arc::new(Recorder::default());
            let mut links = Vec::new();
            for i in 0..ROUNDS {
                let n = format!("{name}{i}");
                links.extend(
                    store
                        .insert_events_linked(&[event(&n), event(&n)])
                        .await
                        .unwrap()
                        .into_iter()
                        .map(|(_, link)| link),
                );
                store.set_setting(&format!("gap-{name}"), &n).await.unwrap();
                store
                    .set_workspace_browser_client_with_event(
                        &WorkspaceId(WS.into()),
                        Some(&ClientId::from_string(&n)),
                        &event(&n),
                        recorder.clone(),
                    )
                    .await
                    .unwrap();
            }
            links.extend(recorder.0.lock().unwrap().iter().map(|(_, link)| *link));
            links
        });
    }
    let mut returned = Vec::new();
    while let Some(links) = writers.join_next().await {
        returned.extend(links.unwrap());
    }

    let rows = chain(&db.admin, tenant, start).await;
    assert_eq!(rows.len(), 2 * ROUNDS * 3);
    assert_unbroken(&rows, start);
    returned.sort_by_key(|link| link.seq);
    let stored: Vec<EventLink> = rows
        .iter()
        .map(|(s, _)| link_of(&rows, u64::try_from(*s).unwrap()))
        .collect();
    assert_eq!(returned, stored, "returned links must be the stored ones");
    let last: i64 =
        sqlx::query_scalar("SELECT last_event_seq FROM tenant_writer WHERE tenant_id = $1")
            .bind(tenant)
            .fetch_one(&db.admin)
            .await
            .unwrap();
    assert_eq!(last, rows.last().unwrap().0);
}

/// An event insert that rolls back, whole or to a savepoint, does not move
/// the chain: the next event links to the last committed one.
#[tokio::test]
async fn a_rolled_back_insert_does_not_move_the_chain() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "event-chain-rollback";
    let store = open_as(&db.app, tenant, "a").await;
    let (_, first) = store
        .insert_events_linked(&[event("first")])
        .await
        .unwrap()
        .remove(0);
    let insert = format!(
        "INSERT INTO event (tenant_id, id, workspace_id, timestamp, event_type, actor) \
         VALUES ('{tenant}', gen_random_uuid()::text, '{WS}', '{T0}', 'test:chain', '{{}}')"
    );

    // A whole transaction rolls back.
    let mut tx = hold_writer_lock(&db.admin, tenant).await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(insert.clone()))
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    let (_, second) = store
        .insert_events_linked(&[event("second")])
        .await
        .unwrap()
        .remove(0);
    assert_eq!(second.prev, Some(first.seq));

    // A savepoint rolls back; the transaction then inserts and commits.
    let mut tx = hold_writer_lock(&db.admin, tenant).await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SAVEPOINT s; {insert}; {insert}; ROLLBACK TO SAVEPOINT s; {insert};"
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let rows = chain(&db.admin, tenant, 0).await;
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_unbroken(&rows, 0);
    let (_, fourth) = store
        .insert_events_linked(&[event("fourth")])
        .await
        .unwrap()
        .remove(0);
    assert_eq!(fourth.prev, Some(u64::try_from(rows[2].0).unwrap()));

    // The head is cached before the savepoint: rolling back to it restores
    // the cached head, so the next insert links to the event before it.
    let mut tx = hold_writer_lock(&db.admin, tenant).await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "{insert}; SAVEPOINT s; {insert}; ROLLBACK TO SAVEPOINT s; {insert};"
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let rows = chain(&db.admin, tenant, 0).await;
    assert_eq!(rows.len(), 6, "{rows:?}");
    assert_unbroken(&rows, 0);
}

/// An event whose `row_seq` is not above the chain head (an explicit value)
/// is refused instead of forking the chain.
#[tokio::test]
async fn an_event_below_the_chain_head_is_refused() {
    let Some(db) = test_db(false).await else {
        return;
    };
    let tenant = "event-chain-below-head";
    let store = open_as(&db.app, tenant, "a").await;
    let (_, first) = store
        .insert_events_linked(&[event("first")])
        .await
        .unwrap()
        .remove(0);
    let mut tx = hold_writer_lock(&db.admin, tenant).await;
    let err = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "INSERT INTO event (tenant_id, id, workspace_id, timestamp, event_type, actor, row_seq) \
         VALUES ('{tenant}', 'explicit', '{WS}', '{T0}', 'test:chain', '{{}}', {})",
        first.seq
    )))
    .execute(&mut *tx)
    .await
    .expect_err("an event at or below the head must be refused");
    let db_err = err.as_database_error().expect("a database error");
    assert_eq!(db_err.code().as_deref(), Some("55000"), "{db_err}");
    assert!(
        db_err.message().contains("not above the chain head"),
        "{db_err}"
    );
}
