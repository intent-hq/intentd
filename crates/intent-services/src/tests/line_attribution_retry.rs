//! End-to-end service checks for delayed attribution writes and cancellation.
use std::time::Duration;

use intent_core::{events::LINE_ATTRIBUTION_UPDATED, NoteId, NoteVersionAuthor, WorkspaceId};
use serde_json::Value;

use super::{note, workspace, TempDb};
use crate::{EventBus, Services, Subscription, SubscriptionFilter};

async fn setup() -> (TempDb, Services, EventBus, WorkspaceId, WorkspaceId, NoteId) {
    let tmp = TempDb::new();
    let store = intent_store::Store::open(&tmp.path).await.unwrap();
    let bus = EventBus::new(store.clone());
    let services = Services::new_isolated(store.clone()).with_event_bus(bus.clone());
    let ws = WorkspaceId::new();
    let other_ws = WorkspaceId::new();
    let id = NoteId::from("same-note");
    for (workspace_id, content) in [(&ws, "old"), (&other_ws, "other workspace")] {
        store
            .insert_workspace(&workspace(workspace_id))
            .await
            .unwrap();
        let note = note(workspace_id, id.as_str(), content);
        store
            .insert_note_with_version(
                &note,
                &NoteVersionAuthor {
                    id: workspace_id.to_string(),
                    name: "Author".into(),
                    author_type: "user".into(),
                },
                "2026-10-01T00:00:00Z",
            )
            .await
            .unwrap();
    }
    (tmp, services, bus, ws, other_ws, id)
}

async fn attribution_event(sub: &mut Subscription) -> Value {
    let events = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(20)),
        sub.recv(),
    )
    .await
    .expect("attribution event without another edit")
    .expect("subscription open");
    assert_eq!(events.len(), 1);
    let event = serde_json::to_value(&events[0]).unwrap();
    assert_eq!(event["type"], LINE_ATTRIBUTION_UPDATED);
    event
}

#[intent_test_macros::daemon_test]
async fn attribution_retry_persists_and_emits_without_another_edit() {
    let (_tmp, services, bus, ws, _other_ws, id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter {
        workspace_id: Some(ws.to_string()),
        ..Default::default()
    });
    let held = services.store.write_pool().acquire().await.unwrap();
    services.schedule_line_attribution_recompute(&ws, &id);
    // Store coverage shortens the pool timeout and observes the exact retry.
    // Here the public Store uses its production timeout; hold across debounce
    // and the first acquisition window to exercise the scheduler/event path.
    let hold = crate::LINE_ATTRIBUTION_DEBOUNCE
        + services.store.write_pool().options().get_acquire_timeout()
        + Duration::from_secs(1);
    tokio::time::sleep(hold).await;
    drop(held);
    let event = attribution_event(&mut sub).await;
    let snapshot = services
        .store
        .get_note_line_attribution(&ws, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event["data"]["workspaceId"], ws.as_str());
    assert_eq!(event["data"]["noteId"], id.as_str());
    assert_eq!(
        event["data"]["attributions"],
        serde_json::to_value(snapshot.attributions).unwrap()
    );
    assert_eq!(
        event["data"]["attributions"]["1"]["author"]["id"],
        ws.as_str()
    );
    assert!(
        sub.try_recv_delivery().is_none(),
        "one completed refresh emits once"
    );
}

#[intent_test_macros::daemon_test]
async fn newer_attribution_schedule_cancels_retry_without_cross_workspace_cancellation() {
    let (_tmp, services, bus, ws, other_ws, id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter {
        workspace_id: Some(ws.to_string()),
        ..Default::default()
    });
    let mut other_sub = bus.subscribe(SubscriptionFilter {
        workspace_id: Some(other_ws.to_string()),
        ..Default::default()
    });
    let mut held = services.store.write_pool().acquire().await.unwrap();
    services.schedule_line_attribution_recompute(&ws, &id);
    services.schedule_line_attribution_recompute(&other_ws, &id);
    let old =
        services.line_attribution_debouncers.lock().unwrap()[&(ws.clone(), id.clone())].clone();
    let hold = crate::LINE_ATTRIBUTION_DEBOUNCE
        + services.store.write_pool().options().get_acquire_timeout()
        + Duration::from_secs(1);
    tokio::time::sleep(hold).await;
    assert!(!old.is_finished(), "old refresh must still be retrying");
    // Simulate the committed newer edit with the connection we already own.
    // Its new first line has no history attribution; the old line moves to line 2.
    sqlx::query("UPDATE note SET content = 'new first line\nold', rev = rev + 1 WHERE workspace_id = ? AND id = ?")
        .bind(ws.as_str()).bind(id.as_str()).execute(&mut *held).await.unwrap();
    services.schedule_line_attribution_recompute(&ws, &id);
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        async {
            while !old.is_finished() {
                tokio::task::yield_now().await;
            }
        },
    )
    .await
    .expect("new schedule aborts old retry");
    drop(held);
    let event = attribution_event(&mut sub).await;
    let other_event = attribution_event(&mut other_sub).await;
    assert!(event["data"]["attributions"].get("1").is_none());
    assert_eq!(
        event["data"]["attributions"]["2"]["author"]["id"],
        ws.as_str()
    );
    assert_eq!(
        other_event["data"]["attributions"]["1"]["author"]["id"],
        other_ws.as_str()
    );
    let snapshot = services
        .store
        .get_note_line_attribution(&ws, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        event["data"]["attributions"],
        serde_json::to_value(snapshot.attributions).unwrap()
    );
    assert!(
        sub.try_recv_delivery().is_none(),
        "cancelled retry cannot emit stale attribution"
    );
}

/// Two processes recompute one note's attribution (stage D: a replica
/// recomputes after its own writes, the owner after its own). A recompute
/// that read the note before a newer edit, and writes after the newer
/// edit's recompute, must not replace the newer attribution: the write is
/// guarded by the note content the recompute read.
#[intent_test_macros::daemon_test]
async fn a_stale_recompute_does_not_overwrite_a_newer_attribution() {
    let (_tmp, services, bus, ws, _other_ws, id) = setup().await;
    let park = intentd_test_support::PausePoint::new("line attribution persist");
    let stale = Services::new_isolated(services.store.clone())
        .with_event_bus(bus)
        .with_write_step_park("line_attribution_persist", park.clone());
    let mut first = Box::pin({
        let (ws, id) = (ws.clone(), id.clone());
        async move { stale.compute_and_persist_line_attribution(&ws, &id).await }
    });
    // The stale recompute read the note at its first revision ("old" on
    // line 1) and holds before its write.
    assert!(park.reached(&mut first).await.is_none());

    // A newer edit, and its recompute, land meanwhile.
    sqlx::query(
        "UPDATE note SET content = 'new first line\nold', rev = rev + 1 \
         WHERE workspace_id = ? AND id = ?",
    )
    .bind(ws.as_str())
    .bind(id.as_str())
    .execute(services.store.write_pool())
    .await
    .unwrap();
    services
        .compute_and_persist_line_attribution(&ws, &id)
        .await
        .expect("the newer recompute");

    park.release();
    let _ = first.await;
    let stored = services
        .store
        .get_note_line_attribution(&ws, &id)
        .await
        .unwrap()
        .expect("an attribution");
    assert!(
        !stored.attributions.contains_key("1"),
        "the stale attribution of line 1 replaced the newer one: {:?}",
        stored.attributions
    );
    assert_eq!(
        stored.attributions["2"].author.as_ref().unwrap().id,
        ws.as_str()
    );
}

/// A metadata write (title, tags, task status) raises the note's revision
/// but leaves its content and schedules no recompute: a recompute that read
/// the content before it still writes, or the attribution would stay stale
/// until the next content edit.
#[intent_test_macros::daemon_test]
async fn a_metadata_write_during_a_recompute_does_not_drop_it() {
    let (_tmp, services, bus, ws, _other_ws, id) = setup().await;
    let park = intentd_test_support::PausePoint::new("line attribution persist");
    let parked = Services::new_isolated(services.store.clone())
        .with_event_bus(bus)
        .with_write_step_park("line_attribution_persist", park.clone());
    let mut recompute = Box::pin({
        let (ws, id) = (ws.clone(), id.clone());
        async move { parked.compute_and_persist_line_attribution(&ws, &id).await }
    });
    assert!(park.reached(&mut recompute).await.is_none());
    sqlx::query(
        "UPDATE note SET title = 'Renamed', rev = rev + 1 WHERE workspace_id = ? AND id = ?",
    )
    .bind(ws.as_str())
    .bind(id.as_str())
    .execute(services.store.write_pool())
    .await
    .unwrap();
    park.release();
    recompute.await.expect("the recompute");
    let stored = services
        .store
        .get_note_line_attribution(&ws, &id)
        .await
        .unwrap()
        .expect("the recompute wrote its attribution");
    assert_eq!(
        stored.attributions["1"].author.as_ref().unwrap().id,
        ws.as_str()
    );
}

#[intent_test_macros::daemon_test]
async fn line_attribution_debounce_flushes_promptly_on_shutdown() {
    let (_tmp, services, bus, ws, _other_ws, id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter {
        workspace_id: Some(ws.to_string()),
        ..Default::default()
    });
    services.schedule_line_attribution_recompute(&ws, &id);
    // fixed-deadline: allow — stays under LINE_ATTRIBUTION_DEBOUNCE (5 s)
    tokio::time::timeout(Duration::from_secs(1), services.shutdown_store_writers())
        .await
        .expect("shutdown_store_writers must not wait out LINE_ATTRIBUTION_DEBOUNCE");

    let snapshot = services
        .store
        .get_note_line_attribution(&ws, &id)
        .await
        .unwrap()
        .expect("line attribution persisted during shutdown flush");
    assert_eq!(
        snapshot.attributions["1"].author.as_ref().unwrap().id,
        ws.as_str()
    );
    let event = attribution_event(&mut sub).await;
    assert_eq!(event["data"]["workspaceId"], ws.as_str());
    assert_eq!(event["data"]["noteId"], id.as_str());
}

#[intent_test_macros::daemon_test]
async fn last_activity_debounce_flushes_promptly_on_shutdown() {
    let (_tmp, services, bus, ws, _other_ws, _id) = setup().await;
    // Give the note a newer updated_at than the workspace's last_activity so
    // derive_last_activity produces a change to persist and emit.
    let newer_ts = "2099-01-01T00:00:00Z";
    sqlx::query("UPDATE note SET updated_at = ? WHERE workspace_id = ?")
        .bind(newer_ts)
        .bind(ws.as_str())
        .execute(services.store.write_pool())
        .await
        .unwrap();
    let mut sub = bus.subscribe(SubscriptionFilter {
        workspace_id: Some(ws.to_string()),
        ..Default::default()
    });
    services.schedule_last_activity_event(ws.clone());
    // fixed-deadline: allow — stays under LAST_ACTIVITY_DEBOUNCE_MS (3 s)
    tokio::time::timeout(Duration::from_secs(1), services.shutdown_store_writers())
        .await
        .expect("shutdown_store_writers must not wait out LAST_ACTIVITY_DEBOUNCE_MS");

    let updated = services.store.get_workspace(&ws).await.unwrap();
    assert_eq!(
        updated.last_activity.as_deref(),
        Some(newer_ts),
        "lastActivity persisted during shutdown flush"
    );
    let events = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("workspace:updated emitted during shutdown flush")
    .expect("subscription open");
    assert!(
        events.iter().any(|e| {
            let v = serde_json::to_value(e).unwrap();
            v["type"] == intent_core::events::WORKSPACE_UPDATED
                && v["data"]["changes"]["lastActivity"] == newer_ts
        }),
        "expected workspace:updated with lastActivity={newer_ts}, got {events:?}"
    );
}

#[intent_test_macros::daemon_test]
async fn idle_debounce_flushes_promptly_on_shutdown() {
    let (_tmp, services, bus, ws, _other_ws, _id) = setup().await;
    let mut sub = bus.subscribe(SubscriptionFilter {
        workspace_id: Some(ws.to_string()),
        ..Default::default()
    });
    services.schedule_idle_debounce(ws.clone());
    // fixed-deadline: allow — stays under WORKSPACE_IDLE_DEBOUNCE_MS (3 s)
    tokio::time::timeout(Duration::from_secs(1), services.shutdown_store_writers())
        .await
        .expect("shutdown_store_writers must not wait out WORKSPACE_IDLE_DEBOUNCE_MS");

    let events = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(2)),
        sub.recv(),
    )
    .await
    .expect("workspace:activityChanged emitted during shutdown flush")
    .expect("subscription open");
    assert!(
        events.iter().any(|e| {
            let v = serde_json::to_value(e).unwrap();
            v["type"] == intent_core::events::WORKSPACE_ACTIVITY_CHANGED
                && v["data"]["activity"] == "idle"
        }),
        "expected workspace:activityChanged(idle), got {events:?}"
    );
}

#[intent_test_macros::daemon_test]
async fn stuck_store_write_still_runs_later_shutdown_steps_within_budget_and_aborts_task() {
    let (_tmp, services, _bus, _ws, _other_ws, _id) = setup().await;
    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let (held, mut dropped_rx) = tokio::sync::oneshot::channel::<()>();
    let stuck = services
        .spawn_store_task_for_test(async move {
            let _held = held;
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        })
        .expect("store_tasks open before shutdown");
    started_rx.await.unwrap();

    // fixed-deadline: allow — verifying bounded per-step shutdown under a stuck write
    let report = tokio::time::timeout(
        Duration::from_millis(800),
        services.shutdown_store_writers_with_budget(Duration::from_millis(200)),
    )
    .await
    .expect("budgeted store-writer shutdown must finish within its budget");

    assert_eq!(report.timed_out_steps, vec!["store_tasks"]);
    assert_eq!(report.aborted_tasks, 1);
    assert!(
        matches!(
            dropped_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ),
        "stuck store_tasks future must be aborted and dropped before shutdown returns"
    );
    assert!(stuck.await.unwrap_err().is_cancelled());
    assert!(services.store_tasks_closed(), "store_tasks closed");
    assert!(
        services.secret_mutations_closed(),
        "secrets.shutdown_mutations must still run after store_tasks times out"
    );
    assert!(
        services.terminal_tasks_closed(),
        "terminal_tasks.drain_finite must still run after store_tasks times out"
    );
    assert!(
        services.group_persistence_closed(),
        "shutdown_group_persistence must still run after store_tasks times out"
    );
}
