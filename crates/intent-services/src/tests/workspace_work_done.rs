//! `Workspace.workDone` (PROTOCOL §5.1): the declared "work is done" flag.
//! `workspace.update { workDone }` sets it, clearing `statusMessage` clears
//! it, it rides `workspace:updated { changes }`, collaborators may write it,
//! and it stands in for the all-tasks-complete `complete` displayStatus rung
//! only while the workspace has no counted tasks.

use intent_core::{
    Error, Note, NoteId, NoteMetadata, TaskMetadata, TaskStatus, WorkspaceApi,
    WorkspaceDisplayStatus, WorkspaceId, WorkspaceListFilter, WorkspaceUpdate,
};
use intent_store::Store;
use serde_json::{json, Value};

use super::{workspace, TempDb, WorkspacesRoot};
use crate::test_support::capability_fixtures::{fixture, Role};
use crate::{now_iso, EventBus, Services};

struct Harness {
    _tmp: TempDb,
    _ws_root: WorkspacesRoot,
    services: Services,
    ws: WorkspaceId,
}

async fn harness() -> Harness {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let ws = WorkspaceId::new();
    store.insert_workspace(&workspace(&ws)).await.expect("ws");
    let bus = EventBus::new(store.clone());
    let ws_root = WorkspacesRoot::new();
    let services = Services::new_isolated(store)
        .with_workspaces_root(ws_root.path().to_path_buf())
        .with_event_bus(bus);
    Harness {
        _tmp: tmp,
        _ws_root: ws_root,
        services,
        ws,
    }
}

fn update(fields: &Value) -> WorkspaceUpdate {
    serde_json::from_value(fields.clone()).expect("deserialize update")
}

async fn apply(h: &Harness, fields: &Value) -> intent_core::Workspace {
    h.services
        .update_workspace(h.ws.clone(), update(fields))
        .await
        .expect("update")
}

async fn listed_status(h: &Harness) -> Option<WorkspaceDisplayStatus> {
    let rows = h
        .services
        .list_workspaces(WorkspaceListFilter::ACTIVE)
        .await
        .expect("list");
    rows.into_iter()
        .find(|w| w.id == h.ws)
        .expect("listed")
        .display_status
}

/// Persisted `workspace:displayStatus-changed` values, oldest first.
async fn display_status_events(h: &Harness) -> Vec<Value> {
    h.services
        .store()
        .events_by_type(&h.ws, "workspace:displayStatus-changed", 10)
        .await
        .expect("events")
        .into_iter()
        .rev()
        .map(|e| e.data["displayStatus"].clone())
        .collect()
}

/// Latest persisted `workspace:updated` delta.
async fn last_changes(h: &Harness) -> Value {
    h.services
        .store()
        .events_by_type(&h.ws, "workspace:updated", 1)
        .await
        .expect("events")
        .pop()
        .expect("workspace:updated")
        .data["changes"]
        .clone()
}

fn open_task(ws: &WorkspaceId) -> Note {
    let ts = now_iso();
    Note {
        id: NoteId::from("t1"),
        workspace_id: ws.clone(),
        title: "Task".into(),
        content: String::new(),
        content_type: intent_core::ContentType::Markdown,
        tags: vec![],
        is_pinned: false,
        is_archived: false,
        is_default: false,
        parent_id: Some(NoteId::from("spec")),
        visibility: intent_core::NoteVisibility::Workspace,
        metadata: NoteMetadata {
            task: Some(TaskMetadata {
                status: TaskStatus::InProgress,
                ..Default::default()
            }),
        },
        created_at: ts.clone(),
        rev: 0,
        updated_at: ts,
    }
}

#[test]
fn update_param_deserializes_as_optional_bool() {
    assert_eq!(update(&json!({})).work_done, None);
    assert_eq!(update(&json!({ "workDone": true })).work_done, Some(true));
    assert_eq!(update(&json!({ "workDone": false })).work_done, Some(false));
    for bad in [json!("yes"), Value::Null, json!(1)] {
        assert!(
            serde_json::from_value::<WorkspaceUpdate>(json!({ "workDone": bad })).is_err(),
            "{bad} must be rejected"
        );
    }
}

/// With no tasks the flag moves the derived status between `idle` and
/// `complete`, persists, shows on the row, and emits one transition each
/// way; omitted from the payload while off.
#[intent_test_macros::daemon_test]
async fn work_done_without_tasks_reads_complete() {
    let h = harness().await;
    assert_eq!(listed_status(&h).await, Some(WorkspaceDisplayStatus::Idle));

    let ws = apply(
        &h,
        &json!({ "statusMessage": "Audit done.", "workDone": true }),
    )
    .await;
    assert!(ws.work_done);
    assert_eq!(serde_json::to_value(&ws).unwrap()["workDone"], true);
    assert_eq!(last_changes(&h).await["workDone"], true);
    assert_eq!(display_status_events(&h).await, vec![json!("complete")]);
    assert_eq!(
        listed_status(&h).await,
        Some(WorkspaceDisplayStatus::Complete)
    );

    let ws = apply(&h, &json!({ "title": "Renamed" })).await;
    assert!(ws.work_done, "missing = untouched");

    let ws = apply(
        &h,
        &json!({ "statusMessage": "Fixing a bug.", "workDone": false }),
    )
    .await;
    assert!(!ws.work_done);
    assert!(
        serde_json::to_value(&ws).unwrap().get("workDone").is_none(),
        "omitted while off"
    );
    assert_eq!(
        display_status_events(&h).await,
        vec![json!("complete"), json!("idle")]
    );
}

/// Clearing the status message clears the flag (and the delta says so),
/// unless the same call sets it.
#[intent_test_macros::daemon_test]
async fn clearing_status_message_clears_work_done() {
    let h = harness().await;
    apply(&h, &json!({ "statusMessage": "Done.", "workDone": true })).await;

    let ws = apply(&h, &json!({ "statusMessage": "  " })).await;
    assert_eq!(ws.status_message, None);
    assert!(!ws.work_done);
    assert_eq!(
        last_changes(&h).await,
        json!({ "statusMessage": "", "workDone": false })
    );
    assert_eq!(listed_status(&h).await, Some(WorkspaceDisplayStatus::Idle));

    let ws = apply(&h, &json!({ "statusMessage": "", "workDone": true })).await;
    assert!(ws.work_done, "an explicit set wins over the clear");
}

/// Tasks, when used, drive the rung: an open task keeps the workspace off
/// `complete` whatever the flag says.
#[intent_test_macros::daemon_test]
async fn open_tasks_win_over_work_done() {
    let h = harness().await;
    h.services
        .store()
        .insert_note(&open_task(&h.ws))
        .await
        .expect("task");
    apply(&h, &json!({ "statusMessage": "Done.", "workDone": true })).await;
    assert_eq!(listed_status(&h).await, Some(WorkspaceDisplayStatus::Idle));
}

/// Card metadata: a collaborator may set the flag like the status message.
#[tokio::test]
async fn collaborator_can_set_work_done() {
    let tmp = TempDb::new();
    let f = fixture(&tmp).await;
    let svc = f.services.clone();
    let ws = f.ws.clone();
    let got = f
        .run(
            Role::Collaborator,
            svc.update_workspace(
                ws.clone(),
                update(&json!({ "statusMessage": "Done.", "workDone": true })),
            ),
        )
        .await;
    assert!(!matches!(got, Err(Error::Forbidden(_))), "{got:?}");
    assert!(svc.store.get_workspace(&ws).await.expect("get").work_done);
}
