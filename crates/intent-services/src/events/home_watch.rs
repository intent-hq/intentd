//! A machine's watches of its home checkouts (monorepo
//! `docs/protocol/node-link.md`, "File and git events of a home",
//! nodeProtocol 19).
//!
//! A home checkout is watched as a local workspace is, under the machine's
//! hidden record of it ([`WorkspaceId::is_home_record`]): a [`FileWatcher`]
//! gives its `file:*` events, and file or `.git` changes a debounced
//! `changes:git-status`. Those events, like the ones home calls emit, never
//! reach the machine's own subscribers or store. They go to the bus's home
//! tap ([`EventBus::subscribe_home_records`]), from which the machine relays
//! them to the home's backend.
//!
//! The watches use their own [`SharedWatchHub`] and a trigger-only
//! [`GitStatusRefresher`], so they add no work to the daemon's watches of
//! its local workspaces.

use std::collections::HashMap;
use std::io::Read as _;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use intent_core::{now_iso, ActorType, Event, EventActor, WorkspaceApi, WorkspaceId};
use intent_store::NewEvent;
use notify::RecursiveMode;
use serde_json::{json, Map, Value};
use sha2::Digest as _;
use tokio::sync::{broadcast, Notify};
use tokio::task::JoinHandle;

use super::bus::EventBus;
use super::git_metadata_watcher::{GitCommonDirWatches, GitMetadataWatcher};
use super::git_status_refresher::GitStatusRefresher;
use super::root_watch::{watch_root, RootWatch};
use super::shared_watch::{SharedWatchHub, SubHandle};
use super::watcher::FileWatcher;

/// Upper bound on file size hashed inline by the home attachment mirror
/// watcher (64 MiB). Larger files still emit invalidation events without a
/// `sha256` field so the orchestrator fails safe and evicts its mirror.
const ATTACHMENT_WATCH_HASH_MAX_BYTES: u64 = 64 * 1024 * 1024;

/// Maximum entries serialized in one `attachmentSnapshot` reconciliation frame.
/// Beyond this bound the runner emits a truncated marker so the orchestrator
/// stays fail-closed rather than shipping an oversized frame.
const ATTACHMENT_SNAPSHOT_MAX_FILES: usize = 2000;

type AttachmentReconcilers =
    Arc<std::sync::Mutex<HashMap<WorkspaceId, (Arc<AtomicBool>, Arc<Notify>)>>>;

/// The machine's watches of its home checkouts. Cloning shares them.
#[derive(Clone)]
pub struct HomeWatches {
    inner: Arc<Inner>,
}

struct Inner {
    bus: EventBus,
    hub: Arc<SharedWatchHub>,
    common: Arc<GitCommonDirWatches>,
    refresher: Arc<GitStatusRefresher>,
    attachment_reconcilers: AttachmentReconcilers,
    /// Turns a home record's `file:*` events into git status refreshes.
    forward: JoinHandle<()>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.forward.abort();
    }
}

/// One home checkout's watches; dropping it ends them.
pub struct HomeWatch {
    _file: FileWatcher,
    _git: Option<GitMetadataWatcher>,
    _attachments: AttachmentMirrorWatch,
}

impl HomeWatch {
    /// Wait until the file watch is live with the OS (test seam).
    #[cfg(test)]
    #[expect(clippy::used_underscore_binding)] // RAII field; read only by this test seam
    pub(super) async fn wait_established(&self, timeout: std::time::Duration) {
        self._file.wait_established(timeout).await;
        self._attachments.wait_established(timeout).await;
    }
}

/// Watches `<worktree>/.intent/attachments` on a home machine so runner-side
/// edits, deletions, directory renames, and reconnect/startup reconciliation
/// keep the orchestrator's mirrored attachment copy fresh via `homeEvents`.
struct AttachmentMirrorWatch {
    record: WorkspaceId,
    reconcilers: AttachmentReconcilers,
    _root_watch: Arc<tokio::sync::Mutex<RootWatch>>,
    _worktree_sub: SubHandle,
    parent_task: JoinHandle<()>,
    scan_task: JoinHandle<()>,
}

impl Drop for AttachmentMirrorWatch {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.reconcilers.lock() {
            guard.remove(&self.record);
        }
        self.parent_task.abort();
        self.scan_task.abort();
    }
}

impl AttachmentMirrorWatch {
    fn start(
        hub: &Arc<SharedWatchHub>,
        bus: EventBus,
        reconcilers: AttachmentReconcilers,
        record: WorkspaceId,
        worktree: &Path,
    ) -> Self {
        let worktree = worktree.to_path_buf();
        let att_dir = worktree.join(crate::file_ops::ATTACHMENTS_DIR);
        let initial = snapshot_attachments_dir(&worktree);
        let wake = Arc::new(Notify::new());
        let reconcile_pending = Arc::new(AtomicBool::new(false));
        if let Ok(mut guard) = reconcilers.lock() {
            guard.insert(
                record.clone(),
                (Arc::clone(&reconcile_pending), Arc::clone(&wake)),
            );
        }

        let wake_root = Arc::clone(&wake);
        let root_watch = Arc::new(tokio::sync::Mutex::new(watch_root(
            hub,
            att_dir.clone(),
            |_| true,
            move || wake_root.notify_one(),
        )));

        // Share the worktree's existing watch (zero extra OS descriptors) to
        // notice renames/deletes of `.intent` itself.
        let (worktree_sub, mut parent_rx, canonical_worktree) =
            hub.subscribe_with(&worktree, RecursiveMode::NonRecursive);
        let dot_intent_raw = worktree.join(".intent");
        let dot_intent_canon = canonical_worktree.join(".intent");
        let wake_parent = Arc::clone(&wake);
        let parent_task = intent_core::spawn_daemon(async move {
            while let Some(event) = parent_rx.recv().await {
                let touches_intent = event
                    .paths
                    .iter()
                    .any(|p| p == &dot_intent_raw || p == &dot_intent_canon);
                if touches_intent {
                    wake_parent.notify_one();
                }
            }
        });

        let hub_rearm = Arc::clone(hub);
        let root_watch_rearm = Arc::clone(&root_watch);
        let wake_rearm = Arc::clone(&wake);
        let record_for_task = record.clone();
        let scan_task = intent_core::spawn_daemon(async move {
            let mut prev = initial;
            loop {
                wake.notified().await;
                let reconcile = reconcile_pending.swap(false, Ordering::AcqRel);
                let dir_for_scan = worktree.clone();
                let Ok(next) =
                    tokio::task::spawn_blocking(move || snapshot_attachments_dir(&dir_for_scan))
                        .await
                else {
                    return;
                };
                let dir_disappeared = prev.dir_present && !next.dir_present;
                let changes = if reconcile {
                    let should_emit = prev.dir_present || next.dir_present;
                    prev = next;
                    if should_emit {
                        vec![("file:changed", attachment_snapshot_event_data(&prev))]
                    } else {
                        Vec::new()
                    }
                } else {
                    let diff = diff_attachment_snapshots(&prev, &next);
                    prev = next;
                    diff
                };
                if dir_disappeared {
                    // Re-arm `RootWatch` so a later re-creation of
                    // `.intent/attachments` promotes cleanly back to watching it.
                    let wake_again = Arc::clone(&wake_rearm);
                    let replacement = watch_root(
                        &hub_rearm,
                        att_dir.clone(),
                        |_| true,
                        move || wake_again.notify_one(),
                    );
                    *root_watch_rearm.lock().await = replacement;
                }
                for (event_type, data) in changes {
                    let event = NewEvent {
                        workspace_id: record_for_task.clone(),
                        timestamp: now_iso(),
                        event_type: event_type.to_owned(),
                        actor: EventActor {
                            actor_type: ActorType::System,
                            id: Some("system".to_owned()),
                            name: Some("System".to_owned()),
                            ..Default::default()
                        },
                        session_id: None,
                        correlation_id: None,
                        parent_event_id: None,
                        metadata: None,
                        data,
                    };
                    if let Err(error) = bus.publish(&event).await {
                        tracing::warn!(%error, "failed to publish home attachment invalidation event");
                    }
                }
            }
        });

        Self {
            record,
            reconcilers,
            _root_watch: root_watch,
            _worktree_sub: worktree_sub,
            parent_task,
            scan_task,
        }
    }

    #[cfg(test)]
    #[expect(clippy::used_underscore_binding)] // RAII field; read only by this test seam
    async fn wait_established(&self, timeout: std::time::Duration) {
        self._root_watch
            .lock()
            .await
            .wait_established(timeout)
            .await;
    }
}

#[derive(Debug, PartialEq, Eq)]
enum AttachmentEntry {
    Regular {
        len: u64,
        mtime_nanos: Option<u128>,
        sha256: Option<String>,
    },
    Other,
}

#[derive(Debug, Default)]
struct AttachmentSnapshot {
    dir_present: bool,
    files: HashMap<String, AttachmentEntry>,
}

fn snapshot_attachments_dir(worktree: &Path) -> AttachmentSnapshot {
    let dot_intent = worktree.join(".intent");
    if !std::fs::symlink_metadata(&dot_intent).is_ok_and(|meta| meta.is_dir()) {
        return AttachmentSnapshot::default();
    }
    let att_dir = dot_intent.join("attachments");
    if !std::fs::symlink_metadata(&att_dir).is_ok_and(|meta| meta.is_dir()) {
        return AttachmentSnapshot::default();
    }
    let Ok(entries) = std::fs::read_dir(&att_dir) else {
        return AttachmentSnapshot::default();
    };
    let mut files = HashMap::new();
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if name == ".gitignore" {
            continue;
        }
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        let state = if meta.is_file() {
            let len = meta.len();
            let mtime_nanos = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_nanos());
            let sha256 = (len <= ATTACHMENT_WATCH_HASH_MAX_BYTES)
                .then(|| hash_regular_file(&path))
                .flatten();
            AttachmentEntry::Regular {
                len,
                mtime_nanos,
                sha256,
            }
        } else {
            AttachmentEntry::Other
        };
        files.insert(name, state);
    }
    AttachmentSnapshot {
        dir_present: true,
        files,
    }
}

fn hash_regular_file(path: &Path) -> Option<String> {
    let mut file = std::fs::File::open(path).ok()?;
    let mut hasher = sha2::Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Some(
        hasher
            .finalize()
            .iter()
            .fold(String::with_capacity(64), |mut hex, byte| {
                use std::fmt::Write as _;
                let _ = write!(hex, "{byte:02x}");
                hex
            }),
    )
}

fn diff_attachment_snapshots(
    prev: &AttachmentSnapshot,
    next: &AttachmentSnapshot,
) -> Vec<(&'static str, Value)> {
    let mut out = Vec::new();
    if prev.dir_present && !next.dir_present {
        out.push((
            "file:deleted",
            json!({
                "path": crate::file_ops::ATTACHMENTS_DIR,
                "relativePath": crate::file_ops::ATTACHMENTS_DIR,
                "action": "delete",
            }),
        ));
        return out;
    }
    let mut removed: Vec<&String> = prev
        .files
        .keys()
        .filter(|name| !next.files.contains_key(*name))
        .collect();
    removed.sort();
    for name in removed {
        let rel = format!("{}/{name}", crate::file_ops::ATTACHMENTS_DIR);
        out.push((
            "file:deleted",
            json!({
                "path": rel,
                "relativePath": rel,
                "action": "delete",
            }),
        ));
    }
    let mut present: Vec<&String> = next.files.keys().collect();
    present.sort();
    for name in present {
        let next_entry = &next.files[name];
        let (event_type, action) = match prev.files.get(name) {
            None => ("file:created", "create"),
            Some(prev_entry) if prev_entry != next_entry => ("file:changed", "modify"),
            Some(_) => continue,
        };
        let rel = format!("{}/{name}", crate::file_ops::ATTACHMENTS_DIR);
        let mut data = json!({
            "path": rel,
            "relativePath": rel,
            "action": action,
        });
        if let AttachmentEntry::Regular {
            sha256: Some(hex), ..
        } = next_entry
        {
            data["sha256"] = json!(hex);
        }
        out.push((event_type, data));
    }
    out
}

fn attachment_snapshot_event_data(snapshot: &AttachmentSnapshot) -> Value {
    if snapshot.files.len() > ATTACHMENT_SNAPSHOT_MAX_FILES {
        return json!({
            "path": crate::file_ops::ATTACHMENTS_DIR,
            "relativePath": crate::file_ops::ATTACHMENTS_DIR,
            "action": "modify",
            "attachmentSnapshot": true,
            "truncated": true,
        });
    }
    let mut files = Map::with_capacity(snapshot.files.len());
    for (name, entry) in &snapshot.files {
        let sha = match entry {
            AttachmentEntry::Regular {
                sha256: Some(hex), ..
            } => Value::String(hex.clone()),
            AttachmentEntry::Regular { sha256: None, .. } | AttachmentEntry::Other => Value::Null,
        };
        files.insert(name.clone(), sha);
    }
    json!({
        "path": crate::file_ops::ATTACHMENTS_DIR,
        "relativePath": crate::file_ops::ATTACHMENTS_DIR,
        "action": "modify",
        "attachmentSnapshot": true,
        "files": Value::Object(files),
    })
}

fn is_attachment_file_event(event: &Event) -> bool {
    event
        .data
        .get("path")
        .and_then(Value::as_str)
        .is_some_and(|path| {
            path == crate::file_ops::ATTACHMENTS_DIR
                || path.starts_with(&format!("{}/", crate::file_ops::ATTACHMENTS_DIR))
        })
}

impl HomeWatches {
    /// Start the shared parts. `services` reads the hidden records when a
    /// git status is refreshed.
    #[must_use]
    pub fn start(
        bus: EventBus,
        services: Arc<dyn WorkspaceApi>,
        status_cache: Arc<crate::git_status_cache::GitStatusCache>,
        presence: crate::worktree_presence::WorktreePresence,
    ) -> Self {
        let refresher = Arc::new(GitStatusRefresher::start_triggered(
            bus.clone(),
            services,
            status_cache,
            presence,
        ));
        let mut tap = bus.subscribe_home_records();
        let trigger = Arc::clone(&refresher);
        let forward = intent_core::spawn_daemon(async move {
            loop {
                match tap.recv().await {
                    Ok(event)
                        if event.event_type.starts_with("file:")
                            && !is_attachment_file_event(&event) =>
                    {
                        trigger.trigger(event.workspace_id.clone());
                    }
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            }
        });
        Self {
            inner: Arc::new(Inner {
                bus,
                hub: SharedWatchHub::new(),
                common: GitCommonDirWatches::new(),
                refresher,
                attachment_reconcilers: Arc::default(),
                forward,
            }),
        }
    }

    /// Watch the home checkout `worktree` under its hidden `record`, until
    /// the returned watch is dropped. A git status refresh follows at once.
    ///
    /// # Panics
    ///
    /// When `record` is not a hidden home record: a local workspace is
    /// watched by the daemon's watcher registry.
    #[must_use]
    pub fn watch(&self, record: &WorkspaceId, worktree: &Path) -> HomeWatch {
        assert!(record.is_home_record(), "{record} is not a home record");
        let file = FileWatcher::start(
            &self.inner.hub,
            self.inner.bus.clone(),
            record.clone(),
            worktree,
        );
        let git = GitMetadataWatcher::start(
            &self.inner.hub,
            &self.inner.common,
            Arc::clone(&self.inner.refresher),
            record.clone(),
            &worktree.to_path_buf(),
        );
        let attachments = AttachmentMirrorWatch::start(
            &self.inner.hub,
            self.inner.bus.clone(),
            Arc::clone(&self.inner.attachment_reconcilers),
            record.clone(),
            worktree,
        );
        self.refresh(record);
        HomeWatch {
            _file: file,
            _git: git,
            _attachments: attachments,
        }
    }

    /// Refresh `record`'s git status and attachment mirror inventory soon: a
    /// `changes:git-status` (and an `attachmentSnapshot` when `.intent/attachments`
    /// is or was present) reaches the home tap.
    pub fn refresh(&self, record: &WorkspaceId) {
        self.inner.refresher.trigger(record.clone());
        if let Ok(guard) = self.inner.attachment_reconcilers.lock() {
            if let Some((pending, wake)) = guard.get(record) {
                pending.store(true, Ordering::Release);
                wake.notify_one();
            }
        }
    }

    /// The events of every hidden home record ([`EventBus::subscribe_home_records`]).
    #[must_use]
    pub fn events(&self) -> broadcast::Receiver<Arc<Event>> {
        self.inner.bus.subscribe_home_records()
    }
}

impl crate::Services {
    /// The machine's home watches; `None` without an event bus.
    #[must_use]
    pub fn home_watches(&self) -> Option<HomeWatches> {
        let bus = self.event_bus.clone()?;
        Some(HomeWatches::start(
            bus,
            Arc::new(self.clone()),
            self.git_status_cache(),
            self.worktree_presence(),
        ))
    }
}

#[cfg(test)]
#[path = "home_watch_tests.rs"]
mod tests;
