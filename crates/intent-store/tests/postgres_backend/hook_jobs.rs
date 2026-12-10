//! Hooks as keyed jobs on both backends (`hook_job_repo.rs`): an active
//! hook's `hook` job row is written and deleted by the hook's own writes,
//! every state change of a run is guarded by the hook still being active (so
//! a cancel on any handle stops a run in flight on another), the wake outbox
//! (`hook.pending_wake`) is written with the terminal state, and the reconcile
//! repairs rows that drifted (an upgrade, an import).
//!
//! The parity tests run on `SQLite` and on Postgres (decoy, then subject).

use std::time::Duration;

use intent_core::{
    AgentId, AgentSession, AgentStatus, Hook, HookId, HookState, Workspace, WorkspaceId,
};
use intent_store::{HookColumn, HookRunEnd, HookRunRecord, Store, HOOK_JOB_KIND, HOOK_KEYED_KIND};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::harness::{parity_test, TestDb};

const WS: &str = "ws-hooks";
const AGENT: &str = "a-hooks";
const HOUR: Duration = Duration::from_secs(3600);
/// Slack for the time between a store call and the read that checks it.
const SLACK: Duration = Duration::from_secs(30);

fn iso_in(d: Duration) -> String {
    (OffsetDateTime::now_utc() + d).format(&Rfc3339).unwrap()
}

fn iso_ago(d: Duration) -> String {
    (OffsetDateTime::now_utc() - d).format(&Rfc3339).unwrap()
}

fn hook(id: &str, state: HookState) -> Hook {
    Hook {
        hook_id: HookId(id.into()),
        workspace_id: WorkspaceId(WS.into()),
        agent_id: AgentId(AGENT.into()),
        name: format!("hook {id}"),
        code: "return { dispatch: false }".into(),
        delay_ms: 60_000,
        cron: None,
        run_at: None,
        state,
        created_at: iso_ago(Duration::from_secs(60)),
        last_run_at: None,
        next_run_at: Some(iso_in(HOUR)),
        run_count: 1,
        last_error: None,
        last_logs: None,
        last_state: None,
        expires_at: Some(iso_in(HOUR * 20)),
        perpetual: false,
        dispatch_count: 0,
    }
}

async fn seed_parents(store: &Store) {
    store
        .insert_workspace(&Workspace {
            id: WorkspaceId(WS.into()),
            title: "hooks".into(),
            branch: "main".into(),
            created_at: iso_ago(HOUR),
            updated_at: iso_ago(HOUR),
            ..Default::default()
        })
        .await
        .unwrap();
    store
        .insert_agent_session(&AgentSession {
            id: AgentId(AGENT.into()),
            workspace_id: WorkspaceId(WS.into()),
            name: "owner".into(),
            status: AgentStatus::Idle,
            created_at: iso_ago(HOUR),
            updated_at: iso_ago(HOUR),
            ..AgentSession::default()
        })
        .await
        .unwrap();
}

#[track_caller]
fn assert_about(actual: Duration, expected: Duration, what: &str) {
    assert!(
        actual <= expected && actual + SLACK >= expected,
        "{what}: {actual:?} is not about {expected:?}"
    );
}

async fn job_due_in(store: &Store, id: &str) -> Option<Duration> {
    store
        .job_status(HOOK_JOB_KIND, id)
        .await
        .unwrap()
        .map(|s| s.due_in)
}

fn wakes(ids: &[&str]) -> String {
    serde_json::Value::Array(
        ids.iter()
            .map(|id| serde_json::json!({ "id": id, "content": format!("wake {id}") }))
            .collect(),
    )
    .to_string()
}

async fn pending_ids(store: &Store, id: &str) -> Vec<String> {
    let pending = store.hook_pending_wakes().await.unwrap();
    pending
        .into_iter()
        .filter(|p| p.hook_id.0 == id)
        .flat_map(|p| {
            let v: serde_json::Value = serde_json::from_str(&p.wakes).unwrap();
            v.as_array()
                .unwrap()
                .iter()
                .map(|w| w["id"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// A second handle of the same tenant: another leak-trapped Postgres
/// handle, a clone on `SQLite` (one process per database file).
async fn second_handle(store: &Store, tenant: &str, db: Option<&TestDb>) -> Store {
    match db {
        Some(db) => crate::harness::open_trapped(db, tenant).await,
        None => store.clone(),
    }
}

// The hook's own writes keep its job row: an active insert writes it, due
// at `next_run_at` (capped at `expires_at`), a terminal insert writes none,
// and the terminal write of a run deletes it.
parity_test!(a_hook_job_row_follows_its_hook, |store| {
    seed_parents(&store).await;
    let active = hook("h-active", HookState::Scheduled);
    store.insert_hook(&active).await.unwrap();
    assert_about(
        job_due_in(&store, "h-active")
            .await
            .expect("an active hook has a job row"),
        HOUR,
        "due at next_run_at",
    );

    let mut short = hook("h-short", HookState::Scheduled);
    short.expires_at = Some(iso_in(Duration::from_secs(600)));
    store.insert_hook(&short).await.unwrap();
    assert_about(
        job_due_in(&store, "h-short").await.unwrap(),
        Duration::from_secs(600),
        "capped at expires_at",
    );

    store
        .insert_hook(&hook("h-done", HookState::Dispatched))
        .await
        .unwrap();
    assert_eq!(
        job_due_in(&store, "h-done").await,
        None,
        "a terminal hook has no row"
    );

    let id = HookId("h-active".into());
    assert!(store.claim_hook_run(&id).await.unwrap());
    assert_eq!(store.get_hook(&id).await.unwrap().state, HookState::Running);
    let next = iso_in(HOUR * 2);
    assert!(store.reschedule_hook(&id, &next, None).await.unwrap());
    let rescheduled = store.get_hook(&id).await.unwrap();
    assert_eq!(rescheduled.state, HookState::Scheduled);
    assert_eq!(rescheduled.next_run_at.as_deref(), Some(next.as_str()));
    assert!(
        job_due_in(&store, "h-active").await.is_some(),
        "a reschedule keeps the row"
    );

    assert!(store
        .finish_hook(&id, HookState::Dispatched, Some(&wakes(&["w1"])))
        .await
        .unwrap());
    let finished = store.get_hook(&id).await.unwrap();
    assert_eq!(finished.state, HookState::Dispatched);
    assert_eq!(finished.next_run_at, None);
    assert_eq!(
        job_due_in(&store, "h-active").await,
        None,
        "a terminal write deletes the row"
    );
    assert_eq!(pending_ids(&store, "h-active").await, ["w1"]);

    assert!(
        store
            .finish_hook(&id, HookState::Running, None)
            .await
            .is_err(),
        "finish takes a terminal state only"
    );
});

// A run's outcome is one guarded write: count, logs, state, error,
// dispatch count, end and wakes land together. A retried write (same
// `last_run_at`) counts the run once and never lowers the dispatch count; a
// `None` field keeps its column, `Some(None)` clears it; a terminal end
// deletes the job row; and a hook that has ended takes no further outcome.
parity_test!(a_run_outcome_is_one_guarded_write, |store| {
    seed_parents(&store).await;
    let mut h = hook("h-run", HookState::Scheduled);
    h.last_error = Some("old error".into());
    h.last_logs = Some("old logs".into());
    store.insert_hook(&h).await.unwrap();
    let id = HookId("h-run".into());
    assert!(store.claim_hook_run(&id).await.unwrap());

    let first_at = iso_ago(Duration::from_secs(5));
    let next = iso_in(HOUR * 2);
    let w1 = wakes(&["w1"]);
    let rescheduled = HookRunRecord {
        last_run_at: &first_at,
        last_logs: HookColumn::Set("logs 2"),
        last_state: HookColumn::Set(r#"{"n":2}"#),
        last_error: HookColumn::Keep,
        dispatch_count: Some(3),
        end: HookRunEnd::Reschedule { next_run_at: &next },
        wakes: Some(&w1),
    };
    for attempt in ["first", "retry"] {
        assert!(
            store.record_hook_run(&id, &rescheduled).await.unwrap(),
            "{attempt}"
        );
        let row = store.get_hook(&id).await.unwrap();
        assert_eq!(row.run_count, 2, "{attempt}: the run counts once");
        assert_eq!(row.last_run_at.as_deref(), Some(first_at.as_str()));
        assert_eq!(row.last_logs.as_deref(), Some("logs 2"));
        assert_eq!(row.last_state.as_deref(), Some(r#"{"n":2}"#));
        assert_eq!(row.last_error.as_deref(), Some("old error"), "kept");
        assert_eq!(row.dispatch_count, 3);
        assert_eq!(row.state, HookState::Scheduled);
        assert_eq!(row.next_run_at.as_deref(), Some(next.as_str()));
    }
    assert!(
        job_due_in(&store, "h-run").await.is_some(),
        "a reschedule keeps the row"
    );

    assert!(store.claim_hook_run(&id).await.unwrap());
    let second_at = iso_ago(Duration::from_secs(1));
    let w2 = wakes(&["w2"]);
    let finished = HookRunRecord {
        last_run_at: &second_at,
        last_logs: HookColumn::Keep,
        last_state: HookColumn::Clear,
        last_error: HookColumn::Clear,
        dispatch_count: Some(1),
        end: HookRunEnd::Finish(HookState::Dispatched),
        wakes: Some(&w2),
    };
    assert!(store.record_hook_run(&id, &finished).await.unwrap());
    let row = store.get_hook(&id).await.unwrap();
    assert_eq!(row.run_count, 3);
    assert_eq!(row.last_logs.as_deref(), Some("logs 2"), "kept");
    assert_eq!(row.last_state, None, "cleared");
    assert_eq!(row.last_error, None, "cleared");
    assert_eq!(row.dispatch_count, 3, "a floor, never lowered");
    assert_eq!(row.state, HookState::Dispatched);
    assert_eq!(row.next_run_at, None);
    assert_eq!(
        job_due_in(&store, "h-run").await,
        None,
        "a terminal end deletes the row"
    );
    // A retried write may repeat a wake; delivery and clearing go by id.
    let mut pending = pending_ids(&store, "h-run").await;
    pending.dedup();
    assert_eq!(pending, ["w1", "w2"]);

    let late_at = iso_in(Duration::from_secs(1));
    let late = HookRunRecord {
        last_run_at: &late_at,
        last_state: HookColumn::Set(r#"{"n":9}"#),
        ..finished
    };
    assert!(
        !store.record_hook_run(&id, &late).await.unwrap(),
        "an ended hook takes no outcome"
    );
    let after = store.get_hook(&id).await.unwrap();
    assert_eq!((after.run_count, after.last_state), (3, None));

    let active_end = HookRunRecord {
        end: HookRunEnd::Finish(HookState::Scheduled),
        ..finished
    };
    assert!(store.record_hook_run(&id, &active_end).await.is_err());
});

// `a_cancelled_hook_never_dispatches`: handle A runs the hook; handle B
// cancels it. Every later state write of A's run is refused, so it neither
// dispatches nor reschedules, and it leaves no wake in the outbox.
parity_test!(a_cancelled_hook_never_dispatches, |store, tenant, db| {
    seed_parents(&store).await;
    store
        .insert_hook(&hook("h-race", HookState::Scheduled))
        .await
        .unwrap();
    let id = HookId("h-race".into());
    let other = second_handle(&store, tenant, db).await;

    assert!(store.claim_hook_run(&id).await.unwrap(), "A claims the run");
    assert!(other.cancel_hook(&id, None).await.unwrap(), "B cancels it");
    assert_eq!(
        job_due_in(&store, "h-race").await,
        None,
        "the cancel deletes the row"
    );

    assert!(
        !store
            .finish_hook(&id, HookState::Dispatched, Some(&wakes(&["dispatch"])))
            .await
            .unwrap(),
        "A's dispatch is refused"
    );
    assert!(
        !store
            .reschedule_hook(&id, &iso_in(HOUR), Some(&wakes(&["perpetual"])))
            .await
            .unwrap(),
        "A's reschedule is refused"
    );
    assert!(
        !store.claim_hook_run(&id).await.unwrap(),
        "no new run starts"
    );
    assert!(
        !other.cancel_hook(&id, None).await.unwrap(),
        "a second cancel is refused too"
    );
    let row = store.get_hook(&id).await.unwrap();
    assert_eq!(row.state, HookState::Cancelled);
    assert_eq!(row.next_run_at, None);
    assert!(
        pending_ids(&store, "h-race").await.is_empty(),
        "no wake is pending"
    );
    assert_eq!(job_due_in(&store, "h-race").await, None, "no row came back");
});

// The outbox keeps every wake a write added until each one is cleared by
// id, so a wake written while an older one is still pending is not lost.
parity_test!(the_hook_wake_outbox_appends_and_clears_by_id, |store| {
    seed_parents(&store).await;
    let mut perpetual = hook("h-outbox", HookState::Scheduled);
    perpetual.perpetual = true;
    store.insert_hook(&perpetual).await.unwrap();
    let id = HookId("h-outbox".into());

    assert!(store.claim_hook_run(&id).await.unwrap());
    assert!(store
        .reschedule_hook(&id, &iso_in(HOUR), Some(&wakes(&["d1"])))
        .await
        .unwrap());
    assert!(store.claim_hook_run(&id).await.unwrap());
    assert!(store
        .finish_hook(&id, HookState::Expired, Some(&wakes(&["d2", "expired"])))
        .await
        .unwrap());
    assert_eq!(
        pending_ids(&store, "h-outbox").await,
        ["d1", "d2", "expired"]
    );

    store
        .clear_hook_wakes(&id, &["d1", "expired"])
        .await
        .unwrap();
    assert_eq!(pending_ids(&store, "h-outbox").await, ["d2"]);
    store.clear_hook_wakes(&id, &["d2"]).await.unwrap();
    assert!(store.hook_pending_wakes().await.unwrap().is_empty());

    store
        .insert_hook_with_wakes(
            &hook("h-inline", HookState::Dispatched),
            Some(&wakes(&["v1"])),
        )
        .await
        .unwrap();
    assert_eq!(pending_ids(&store, "h-inline").await, ["v1"]);
});

// `reconcile_creates_and_deletes` for hooks: a pre-upgrade active hook gets
// its row, due at its next run; a running hook interrupted with no row gets
// a fresh countdown; an overdue one is due now; one whose next run does
// not parse waits its delay (and does not fail the pass); rows of terminal
// or deleted hooks go.
parity_test!(reconcile_creates_rows_for_pre_upgrade_hooks, |store| {
    seed_parents(&store).await;
    store
        .insert_hook(&hook("h-old", HookState::Scheduled))
        .await
        .unwrap();
    let mut overdue = hook("h-overdue", HookState::Scheduled);
    overdue.next_run_at = Some(iso_ago(HOUR));
    store.insert_hook(&overdue).await.unwrap();
    let mut running = hook("h-running", HookState::Running);
    running.next_run_at = Some(iso_ago(Duration::from_secs(5)));
    store.insert_hook(&running).await.unwrap();
    let mut cron = hook("h-cron", HookState::Scheduled);
    cron.delay_ms = 0;
    cron.cron = Some("0 * * * *".into());
    cron.next_run_at = Some(iso_in(Duration::from_secs(1200)));
    store.insert_hook(&cron).await.unwrap();
    let mut garbled = hook("h-garbled", HookState::Scheduled);
    garbled.next_run_at = Some("not a time".into());
    store.insert_hook(&garbled).await.unwrap();
    // The right shape with an impossible date.
    let mut feb30 = hook("h-feb30", HookState::Scheduled);
    feb30.next_run_at = Some("2026-02-30T10:00:00Z".into());
    store.insert_hook(&feb30).await.unwrap();
    store
        .insert_hook(&hook("h-gone", HookState::Cancelled))
        .await
        .unwrap();
    // As before the upgrade: active hooks without rows, orphan rows.
    for id in [
        "h-old",
        "h-overdue",
        "h-running",
        "h-cron",
        "h-garbled",
        "h-feb30",
    ] {
        assert!(store.delete_keyed_job(HOOK_JOB_KIND, id).await.unwrap());
    }
    for id in ["h-gone", "h-deleted"] {
        store
            .ensure_keyed_job(HOOK_JOB_KIND, id, Duration::ZERO, Some(HOUR), None)
            .await
            .unwrap();
    }

    let changed = store.reconcile_keyed_jobs(&HOOK_KEYED_KIND).await.unwrap();
    assert_eq!((changed.inserted, changed.deleted), (6, 2));
    assert_about(job_due_in(&store, "h-old").await.unwrap(), HOUR, "next run");
    assert_eq!(job_due_in(&store, "h-overdue").await, Some(Duration::ZERO));
    assert_about(
        job_due_in(&store, "h-running").await.unwrap(),
        Duration::from_secs(60),
        "an interrupted delay hook waits a fresh delay",
    );
    assert_about(
        job_due_in(&store, "h-cron").await.unwrap(),
        Duration::from_secs(1200),
        "cron next run",
    );
    assert_about(
        job_due_in(&store, "h-garbled").await.unwrap(),
        Duration::from_secs(60),
        "an unparsable next run counts as absent",
    );
    let feb30_due = job_due_in(&store, "h-feb30").await.unwrap();
    assert!(
        feb30_due <= Duration::from_secs(61),
        "{feb30_due:?}: due now or after its delay"
    );
    assert_eq!(job_due_in(&store, "h-gone").await, None);
    assert_eq!(job_due_in(&store, "h-deleted").await, None);

    let again = store.reconcile_keyed_jobs(&HOOK_KEYED_KIND).await.unwrap();
    assert_eq!(
        (again.inserted, again.deleted),
        (0, 0),
        "a second pass changes nothing"
    );
});
