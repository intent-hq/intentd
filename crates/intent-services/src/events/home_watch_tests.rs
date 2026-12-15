//! A home checkout watched under its hidden record: its file and git status
//! events reach the home tap only, with checkout-relative paths, and stop
//! when the watch is dropped.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use intent_core::{BoxFuture, Error, Event, Result, Workspace, WorkspaceApi, WorkspaceId};
use intent_store::Store;
use tokio::sync::broadcast;

use super::*;
use crate::events::LIVENESS;

struct Api(Workspace);

impl WorkspaceApi for Api {
    fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
        let found = (id == self.0.id).then(|| self.0.clone());
        Box::pin(async move { found.ok_or_else(|| Error::NotFound(id.0)) })
    }
}

fn git(root: &Path, args: &[&str]) {
    let out = std::process::Command::new("git")
        .args(args)
        .current_dir(root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .expect("run git");
    assert!(out.status.success(), "git {args:?}: {out:?}");
}

fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(20))
}

/// The next tapped event of `record` that `accept` takes.
async fn next(
    rx: &mut broadcast::Receiver<Arc<Event>>,
    record: &WorkspaceId,
    accept: impl Fn(&Event) -> bool,
) -> Arc<Event> {
    tokio::time::timeout(wait(), async {
        loop {
            match rx.recv().await {
                Ok(event) if &event.workspace_id == record && accept(&event) => return event,
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => panic!("tap closed"),
            }
        }
    })
    .await
    .expect("no tapped event")
}

#[tokio::test]
#[expect(clippy::await_holding_lock)]
async fn a_watched_home_checkout_reaches_the_tap_only() {
    let _serial = super::super::WATCHER_TEST_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let work: PathBuf = intent_core::canonicalize(dir.path()).unwrap().join("work");
    std::fs::create_dir_all(&work).unwrap();
    git(&work, &["init", "--quiet"]);
    std::fs::write(work.join("README.md"), "base\n").unwrap();
    git(&work, &["add", "README.md"]);
    git(
        &work,
        &[
            "-c",
            "user.name=T",
            "-c",
            "user.email=t@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "base",
        ],
    );
    let db = tempfile::tempdir().unwrap();
    let store = Store::open(&db.path().join("t.db")).await.unwrap();
    let bus = EventBus::new(store);
    let mut seen = bus.subscribe(crate::events::SubscriptionFilter::default());
    let record = WorkspaceId::new_home_record();
    let mut row = intent_core::chief_workspace();
    row.id = record.clone();
    row.worktree_path = Some(work.to_string_lossy().into_owned());
    let watches = HomeWatches::start(
        bus.clone(),
        Arc::new(Api(row)),
        Arc::new(crate::git_status_cache::GitStatusCache::new()),
        crate::worktree_presence::WorktreePresence::default(),
    );
    let mut rx = watches.events();
    let watch = watches.watch(&record, &work);
    watch.wait_established(LIVENESS).await;
    // The watch starts with a fresh status.
    next(&mut rx, &record, |event| {
        event.event_type == "changes:git-status"
    })
    .await;

    std::fs::write(work.join("new.txt"), "x\n").unwrap();
    let file = next(&mut rx, &record, |event| {
        event.event_type.starts_with("file:")
    })
    .await;
    assert_eq!(file.data["path"], "new.txt", "{:?}", file.data);
    let status = next(&mut rx, &record, |event| {
        event.event_type == "changes:git-status" && event.data["status"]["uncommittedCount"] == 1
    })
    .await;
    assert!(
        !status.data.to_string().contains(&*work.to_string_lossy()),
        "{:?}",
        status.data
    );

    // None of it was published to the machine's own subscribers.
    let marker = bus
        .publish(&intent_store::NewEvent {
            workspace_id: WorkspaceId::from("ws-local"),
            timestamp: intent_core::now_iso(),
            event_type: "note:created".into(),
            actor: intent_core::EventActor::default(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: serde_json::json!({}),
        })
        .await
        .unwrap();
    let first = tokio::time::timeout(wait(), seen.recv())
        .await
        .expect("no event")
        .expect("closed");
    assert_eq!(first[0].id, marker.id, "{first:?}");

    // Dropped, the watch ends: a later change gives no event of it, and a
    // refresh asked for after it is the next event of the record.
    drop(watch);
    std::fs::write(work.join("after.txt"), "x\n").unwrap();
    watches.refresh(&record);
    let after = next(&mut rx, &record, |_| true).await;
    assert_eq!(after.event_type, "changes:git-status", "{:?}", after.data);
}

#[tokio::test]
#[expect(clippy::await_holding_lock)]
async fn home_attachment_edits_deletes_and_dir_renames_reach_home_tap() {
    let _serial = super::super::WATCHER_TEST_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let work: PathBuf = intent_core::canonicalize(dir.path()).unwrap().join("work");
    let att_dir = work.join(crate::file_ops::ATTACHMENTS_DIR);
    std::fs::create_dir_all(&att_dir).unwrap();
    let db = tempfile::tempdir().unwrap();
    let store = Store::open(&db.path().join("t.db")).await.unwrap();
    let bus = EventBus::new(store);
    let record = WorkspaceId::new_home_record();
    let mut row = intent_core::chief_workspace();
    row.id = record.clone();
    row.worktree_path = Some(work.to_string_lossy().into_owned());
    let watches = HomeWatches::start(
        bus.clone(),
        Arc::new(Api(row)),
        Arc::new(crate::git_status_cache::GitStatusCache::new()),
        crate::worktree_presence::WorktreePresence::default(),
    );
    let mut rx = watches.events();
    let watch = watches.watch(&record, &work);
    watch.wait_established(LIVENESS).await;

    // 1. Direct file creation inside `.intent/attachments/` emits `file:created` with sha256.
    let shot = att_dir.join("shot.png");
    std::fs::write(&shot, b"first-bytes").unwrap();
    let created = next(&mut rx, &record, |event| {
        event.event_type == "file:created" && event.data["path"] == ".intent/attachments/shot.png"
    })
    .await;
    let first_sha = created.data["sha256"]
        .as_str()
        .expect("sha256 on created attachment")
        .to_owned();

    // 2. In-place edit with the exact same byte length emits `file:changed` with a new sha256.
    std::fs::write(&shot, b"other-bytes").unwrap();
    let changed = next(&mut rx, &record, |event| {
        event.event_type == "file:changed" && event.data["path"] == ".intent/attachments/shot.png"
    })
    .await;
    let second_sha = changed.data["sha256"]
        .as_str()
        .expect("sha256 on modified attachment")
        .to_owned();
    assert_ne!(first_sha, second_sha);

    // 3. Direct file deletion emits `file:deleted`.
    std::fs::remove_file(&shot).unwrap();
    let deleted = next(&mut rx, &record, |event| {
        event.event_type == "file:deleted" && event.data["path"] == ".intent/attachments/shot.png"
    })
    .await;
    assert_eq!(deleted.data["action"], "delete");

    // 4. Renaming `.intent/attachments` emits directory-level `file:deleted`.
    std::fs::write(att_dir.join("keep.png"), b"keep").unwrap();
    next(&mut rx, &record, |event| {
        event.event_type == "file:created" && event.data["path"] == ".intent/attachments/keep.png"
    })
    .await;
    std::fs::rename(&att_dir, work.join(".intent").join("attachments-moved")).unwrap();
    let dir_deleted = next(&mut rx, &record, |event| {
        event.event_type == "file:deleted" && event.data["path"] == ".intent/attachments"
    })
    .await;
    assert_eq!(dir_deleted.data["action"], "delete");
}

#[tokio::test]
#[expect(clippy::await_holding_lock)]
async fn home_attachment_watch_reconciles_on_startup_and_refresh() {
    let _serial = super::super::WATCHER_TEST_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let work: PathBuf = intent_core::canonicalize(dir.path()).unwrap().join("work");
    let att_dir = work.join(crate::file_ops::ATTACHMENTS_DIR);
    std::fs::create_dir_all(&att_dir).unwrap();
    std::fs::write(att_dir.join("keep.png"), b"keep-v1").unwrap();
    std::fs::write(att_dir.join("edit.png"), b"edit-v1").unwrap();
    std::fs::write(att_dir.join("gone.png"), b"gone-v1").unwrap();

    let db = tempfile::tempdir().unwrap();
    let store = Store::open(&db.path().join("t.db")).await.unwrap();
    let bus = EventBus::new(store);
    let record = WorkspaceId::new_home_record();
    let mut row = intent_core::chief_workspace();
    row.id = record.clone();
    row.worktree_path = Some(work.to_string_lossy().into_owned());
    let watches = HomeWatches::start(
        bus.clone(),
        Arc::new(Api(row)),
        Arc::new(crate::git_status_cache::GitStatusCache::new()),
        crate::worktree_presence::WorktreePresence::default(),
    );
    let mut rx = watches.events();
    let watch = watches.watch(&record, &work);
    watch.wait_established(LIVENESS).await;

    // Startup emits an authoritative attachmentSnapshot covering pre-existing files.
    let startup = next(&mut rx, &record, |event| {
        event.event_type == "file:changed" && event.data["attachmentSnapshot"] == true
    })
    .await;
    let startup_files = startup.data["files"].as_object().expect("files map");
    assert_eq!(startup_files.len(), 3, "{startup_files:?}");
    let edit_v1_sha = startup_files["edit.png"]
        .as_str()
        .expect("edit.png sha")
        .to_owned();

    // Mutate and delete files while "disconnected" (discarding incremental events),
    // then trigger `refresh` on reconnect with NO further file mutations.
    std::fs::write(att_dir.join("edit.png"), b"edit-v2").unwrap();
    std::fs::remove_file(att_dir.join("gone.png")).unwrap();
    let _ = next(&mut rx, &record, |event| {
        event.event_type == "file:deleted" && event.data["path"] == ".intent/attachments/gone.png"
    })
    .await;
    watches.refresh(&record);
    let reconnect = next(&mut rx, &record, |event| {
        event.event_type == "file:changed" && event.data["attachmentSnapshot"] == true
    })
    .await;
    let reconnect_files = reconnect.data["files"].as_object().expect("files map");
    assert_eq!(reconnect_files.len(), 2, "{reconnect_files:?}");
    assert!(reconnect_files.contains_key("keep.png"));
    assert!(!reconnect_files.contains_key("gone.png"));
    let edit_v2_sha = reconnect_files["edit.png"].as_str().expect("edit-v2 sha");
    assert_ne!(edit_v1_sha, edit_v2_sha);
}
