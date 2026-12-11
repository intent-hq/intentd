//! The shared task projection baseline (`task_projection_baseline`): one
//! row per workspace that every process of the tenant replaces by a
//! compare-and-swap on its version, appending the projection's events in
//! the same transaction.
//!
//! Each "process" here is a store opened through the `*_as_process` test
//! seam: its own process-local gates, as between two daemons.

use std::sync::{Arc, Mutex};

use intent_core::{Event, TaskListResult, WorkspaceId, WorkspaceTaskStats};
use intent_store::{CommittedEvents, EventLink, NewEvent, Store};

use super::harness::{open_as_process, test_db};

#[derive(Default)]
struct HandOffs(Mutex<Vec<String>>);

impl CommittedEvents for HandOffs {
    fn committed(&self, events: &[(Event, EventLink)]) {
        self.0
            .lock()
            .unwrap()
            .extend(events.iter().map(|(e, _)| e.event_type.clone()));
    }
}

fn snapshot(total: usize) -> TaskListResult {
    TaskListResult {
        tasks: Vec::new(),
        stats: WorkspaceTaskStats {
            total,
            ..WorkspaceTaskStats::default()
        },
    }
}

fn projection(ws: &WorkspaceId) -> NewEvent {
    NewEvent {
        event_type: "task:updated".into(),
        workspace_id: ws.clone(),
        timestamp: intent_core::now_iso(),
        actor: intent_core::EventActor::default(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: serde_json::json!({ "workspaceId": ws, "tasks": [], "removedIds": [] }),
    }
}

async fn seed_workspace(store: &Store, ws: &WorkspaceId) {
    store
        .insert_workspace(&intent_core::Workspace {
            id: ws.clone(),
            title: "projection".into(),
            branch: "main".into(),
            created_at: intent_core::now_iso(),
            updated_at: intent_core::now_iso(),
            ..intent_core::Workspace::default()
        })
        .await
        .unwrap();
}

/// Two processes that read the same baseline: the first replacement wins
/// and appends its events; the second writes nothing, hands off nothing,
/// and succeeds after reading the new baseline.
#[tokio::test]
async fn a_projection_replaces_only_the_baseline_it_read() {
    let Some(db) = test_db(true).await else {
        return;
    };
    let tenant = "task-projection-cas";
    let (a, b) = (
        open_as_process(&db, tenant, "process-a").await,
        open_as_process(&db, tenant, "process-b").await,
    );
    let ws = WorkspaceId::from("ws-projection");
    seed_workspace(&a, &ws).await;
    assert!(a.shares_task_baselines());
    assert_eq!(a.task_projection_baseline(&ws).await.unwrap(), None);

    let handed = Arc::new(HandOffs::default());
    assert!(a
        .commit_task_projection(&ws, None, &snapshot(1), &[], handed.clone())
        .await
        .unwrap());
    assert!(
        !b.commit_task_projection(&ws, None, &snapshot(9), &[projection(&ws)], handed.clone())
            .await
            .unwrap(),
        "a second first baseline loses"
    );
    let read = b.task_projection_baseline(&ws).await.unwrap().unwrap();
    assert_eq!(read.snapshot, snapshot(1));

    // Both read version `read.version`; A replaces it first.
    assert!(a
        .commit_task_projection(
            &ws,
            Some(read.version),
            &snapshot(2),
            &[projection(&ws)],
            handed.clone()
        )
        .await
        .unwrap());
    let before = b.max_event_seq().await.unwrap();
    assert!(
        !b.commit_task_projection(
            &ws,
            Some(read.version),
            &snapshot(3),
            &[projection(&ws)],
            handed.clone()
        )
        .await
        .unwrap(),
        "a replacement of a baseline another process replaced loses"
    );
    assert_eq!(
        b.max_event_seq().await.unwrap(),
        before,
        "the lost replacement appended nothing"
    );
    assert_eq!(*handed.0.lock().unwrap(), ["task:updated"]);

    let read = b.task_projection_baseline(&ws).await.unwrap().unwrap();
    assert_eq!(read.snapshot, snapshot(2));
    assert!(b
        .commit_task_projection(
            &ws,
            Some(read.version),
            &snapshot(3),
            &[projection(&ws)],
            handed.clone()
        )
        .await
        .unwrap());
    assert_eq!(
        b.task_projection_baseline(&ws)
            .await
            .unwrap()
            .unwrap()
            .snapshot,
        snapshot(3)
    );
    assert_eq!(*handed.0.lock().unwrap(), ["task:updated", "task:updated"]);
}

/// The baseline goes with its workspace, and a projection of a workspace
/// that is gone stores nothing.
#[tokio::test]
async fn the_baseline_goes_with_its_workspace() {
    let Some(db) = test_db(true).await else {
        return;
    };
    let store = open_as_process(&db, "task-projection-delete", "process-a").await;
    let ws = WorkspaceId::from("ws-deleted");
    seed_workspace(&store, &ws).await;
    let none = Arc::new(intent_store::NoHandOff);
    assert!(store
        .commit_task_projection(&ws, None, &snapshot(1), &[], none.clone())
        .await
        .unwrap());
    let version = store
        .task_projection_baseline(&ws)
        .await
        .unwrap()
        .unwrap()
        .version;
    store.delete_workspace(&ws).await.unwrap();
    assert_eq!(store.task_projection_baseline(&ws).await.unwrap(), None);
    // Neither a first baseline nor a swap of the old one stores anything,
    // and both say the workspace is gone rather than "retry".
    for expected in [None, Some(version)] {
        let result = store
            .commit_task_projection(
                &ws,
                expected,
                &snapshot(1),
                &[projection(&ws)],
                none.clone(),
            )
            .await;
        assert!(
            matches!(result, Err(intent_store::Error::NotFound(_))),
            "{expected:?}: {result:?}"
        );
    }
    assert_eq!(store.task_projection_baseline(&ws).await.unwrap(), None);
}
