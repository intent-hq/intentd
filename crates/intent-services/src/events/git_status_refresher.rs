//! `file:*` → debounced `changes:git-status` bridge (monorepo#1397).
//!
//! External (hand) edits reach the bus as `file:created`/`file:changed`/
//! `file:deleted` via [`super::watcher::FileWatcher`], but nothing converted
//! them into the `changes:git-status` refresh signal the FE Changes panel
//! subscribes to (§6.5) — that event was published only after daemon-initiated
//! git mutations. [`GitStatusRefresher`] closes the gap: it subscribes to the
//! internal bus for `file:*` events, coalesces per workspace within
//! [`DEBOUNCE`], recomputes the `WorkspaceGitStatus`
//! (`accept_changes::build_git_status_value`, on the blocking pool like
//! `accept-changes.getStatus`), and publishes the existing
//! `changes:git-status` event.
//!
//! No feedback loop: the subscription matches only the three `file:*` types,
//! so the refresher never sees its own `changes:*` output, and the status
//! recompute is a pure read (`git.status`-style reads emit no events).
//!
//! [`GitStatusRefresher::trigger`] exposes the same debounced path to
//! additional trigger sources (e.g. a `.git` metadata watch).
//!
//! The recompute also owns the read path's cache invalidation
//! (monorepo#1648): the observed change is exactly what makes the cached
//! [`crate::git_status_cache::GitStatusCache`] entry stale, so the refresh
//! discards it and repopulates it with the scan it was going to run anyway —
//! reads landing after the refresh hit a warm, current entry instead of
//! paying (or racing) a second scan.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use intent_core::events::{FILE_CHANGED, FILE_CREATED, FILE_DELETED};
use intent_core::{WorkspaceApi, WorkspaceId};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::bus::EventBus;
use super::filter::SubscriptionFilter;
use crate::git_status_cache::GitStatusCache;
use crate::worktree_presence::WorktreePresence;
use crate::{accept_changes, changes_git_status_event, git_ops};

/// Per-workspace coalescing window. Scheduled on the FIRST trigger in a burst
/// (not reset by later ones), so a sustained churn — e.g. a branch switch
/// touching many files — still refreshes within `DEBOUNCE` of its first event
/// while everything inside the window collapses into one recompute.
pub(super) const DEBOUNCE: Duration = Duration::from_secs(1);

/// Bridges `file:*` events to debounced `changes:git-status` refreshes.
/// Dropping the handle tears both tasks down (clean-shutdown contract shared
/// with the watchers).
pub struct GitStatusRefresher {
    trigger_tx: mpsc::UnboundedSender<WorkspaceId>,
    forward_task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    refresh_task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    stopping: tokio::sync::watch::Sender<bool>,
}

impl Drop for GitStatusRefresher {
    fn drop(&mut self) {
        if let Some(task) = self.forward_task.get_mut() {
            task.abort();
        }
        if let Some(task) = self.refresh_task.get_mut() {
            task.abort();
        }
    }
}

impl GitStatusRefresher {
    /// Stop admitting refreshes and join the current branch reconciliation and
    /// its event publication. Pending scans are rebuilt by startup watching.
    pub async fn shutdown(&self) {
        self.stopping.send_replace(true);
        let mut forward = self.forward_task.lock().await;
        if let Some(task) = forward.as_mut() {
            task.abort();
            let _ = task.await;
        }
        *forward = None;
        let mut refresh = self.refresh_task.lock().await;
        if let Some(task) = refresh.as_mut() {
            let _ = task.await;
        }
        *refresh = None;
    }

    /// Subscribe to `file:*` on `bus` and start the debounced refresh loop.
    /// `services` resolves workspace rows (worktree path, remote flag) at
    /// refresh time so the bridge always sees the current workspace state.
    /// `status_cache` is the read path's cache: each refresh invalidates and
    /// repopulates the recomputed worktree's entry (see the module note).
    pub fn start(
        bus: EventBus,
        services: Arc<dyn WorkspaceApi>,
        status_cache: Arc<GitStatusCache>,
    ) -> Self {
        Self::start_with_presence(bus, services, status_cache, WorktreePresence::default())
    }

    /// [`Self::start`] sharing the daemon's missing-checkout map
    /// (`Services::worktree_presence`, intent-hq/intent#7183), so a refresh
    /// for a missing checkout is skipped and logged once with the other
    /// worktree gates.
    pub fn start_with_presence(
        bus: EventBus,
        services: Arc<dyn WorkspaceApi>,
        status_cache: Arc<GitStatusCache>,
        presence: WorktreePresence,
    ) -> Self {
        let sub = bus.subscribe(SubscriptionFilter {
            event_types: vec![
                FILE_CREATED.to_string(),
                FILE_CHANGED.to_string(),
                FILE_DELETED.to_string(),
            ],
            // A `file:*` event another process published was refreshed by
            // that process, which publishes its own `changes:git-status`.
            local_origin_only: true,
            ..SubscriptionFilter::default()
        });
        Self::start_inner(bus, services, status_cache, presence, Some(sub))
    }

    /// A refresher fed by [`Self::trigger`] only, with no `file:*`
    /// subscription of its own: the machine's home watches
    /// ([`super::home_watch::HomeWatches`]) trigger it for their hidden
    /// records, whose events no subscription sees.
    pub(crate) fn start_triggered(
        bus: EventBus,
        services: Arc<dyn WorkspaceApi>,
        status_cache: Arc<GitStatusCache>,
        presence: WorktreePresence,
    ) -> Self {
        Self::start_inner(bus, services, status_cache, presence, None)
    }

    fn start_inner(
        bus: EventBus,
        services: Arc<dyn WorkspaceApi>,
        status_cache: Arc<GitStatusCache>,
        presence: WorktreePresence,
        sub: Option<super::bus::Subscription>,
    ) -> Self {
        let (trigger_tx, trigger_rx) = mpsc::unbounded_channel::<WorkspaceId>();
        let forward_tx = trigger_tx.clone();
        let forward_task = intent_core::spawn_daemon(async move {
            let Some(mut sub) = sub else {
                return;
            };
            while let Some(batch) = sub.recv().await {
                for ev in batch {
                    let _ = forward_tx.send(ev.workspace_id.clone());
                }
            }
        });
        let (stopping, stopped) = tokio::sync::watch::channel(false);
        let refresh_task = intent_core::spawn_daemon(refresh_loop(
            bus,
            services,
            status_cache,
            presence,
            trigger_rx,
            stopped,
        ));
        Self {
            trigger_tx,
            forward_task: tokio::sync::Mutex::new(Some(forward_task)),
            refresh_task: tokio::sync::Mutex::new(Some(refresh_task)),
            stopping,
        }
    }

    /// Request a debounced git-status refresh for `workspace_id` from an
    /// additional trigger source (same coalescing as the `file:*` path).
    pub fn trigger(&self, workspace_id: WorkspaceId) {
        if !*self.stopping.borrow() {
            let _ = self.trigger_tx.send(workspace_id);
        }
    }
}

/// Coalesce triggers per workspace, then recompute + publish once per due
/// workspace. The deadline is set when a workspace first becomes pending and
/// deliberately NOT reset by further triggers (see [`DEBOUNCE`]).
async fn refresh_loop(
    bus: EventBus,
    services: Arc<dyn WorkspaceApi>,
    status_cache: Arc<GitStatusCache>,
    presence: WorktreePresence,
    mut trigger_rx: mpsc::UnboundedReceiver<WorkspaceId>,
    mut stopped: tokio::sync::watch::Receiver<bool>,
) {
    let mut pending: HashMap<WorkspaceId, tokio::time::Instant> = HashMap::new();
    loop {
        if *stopped.borrow() {
            return;
        }
        let next_deadline = pending.values().min().copied();
        tokio::select! {
            biased;
            _ = stopped.changed() => return,
            maybe = trigger_rx.recv() => match maybe {
                Some(ws_id) => {
                    pending
                        .entry(ws_id)
                        .or_insert_with(|| tokio::time::Instant::now() + DEBOUNCE);
                }
                None => return,
            },
            () = sleep_until(next_deadline), if next_deadline.is_some() => {
                let now = tokio::time::Instant::now();
                let due: Vec<WorkspaceId> = pending
                    .iter()
                    .filter(|(_, at)| **at <= now)
                    .map(|(id, _)| id.clone())
                    .collect();
                for ws_id in due {
                    if *stopped.borrow() { return; }
                    pending.remove(&ws_id);
                    refresh_workspace(&bus, services.as_ref(), status_cache.as_ref(), &presence, &ws_id).await;
                }
            }
        }
    }
}

async fn sleep_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Recompute the `WorkspaceGitStatus` for one workspace and publish it as a
/// `changes:git-status` event. Remote workspaces and workspaces without a
/// resolvable worktree are skipped (their status cannot change via local
/// `file:*` events), as are workspaces whose checkout folder is missing
/// (intent-hq/intent#7183) and plain-folder workspaces, which emit no git
/// events even if the folder holds a `.git` (§5.1). Failures are logged,
/// never fatal to the loop.
pub(crate) async fn refresh_workspace(
    bus: &EventBus,
    services: &dyn WorkspaceApi,
    status_cache: &GitStatusCache,
    presence: &WorktreePresence,
    ws_id: &WorkspaceId,
) {
    let mut ws = match services.get_workspace(ws_id.clone()).await {
        Ok(ws) => ws,
        Err(e) => {
            tracing::debug!(workspace = %ws_id, error = %e, "git-status refresh skipped: workspace lookup failed");
            return;
        }
    };
    if ws.is_remote || ws.plain_folder {
        return;
    }
    let Some(worktree) = git_ops::worktree_path(&ws) else {
        return;
    };
    // A checkout folder missing on disk (deleted or unmounted outside Intent,
    // intent-hq/intent#7183) has no status to report. Publishing the minimal
    // status here would tell the app the workspace is clean, so keep the last
    // published status instead. The watcher registry's presence probe logs
    // the transition and re-triggers a refresh when the folder returns.
    if !presence.observe_workspace(&ws, &worktree) {
        status_cache.invalidate(&worktree);
        tracing::debug!(workspace = %ws_id, path = %worktree.display(), "git-status refresh skipped: checkout missing");
        return;
    }
    // The change that triggered this refresh is exactly what invalidates the
    // read path's cached scan (monorepo#1648): discard the stale entry and let
    // this recompute's scan repopulate it, so reads land on a warm, current
    // entry instead of paying a second walk. A non-repo worktree has no scan
    // to cache — `build_git_status_value_with` returns the minimal status
    // without touching libgit2 — so it only invalidates.
    let scanned = if worktree.join(".git").exists() {
        match status_cache.refresh(&worktree).await {
            Ok(status) => Some(status),
            Err(e) => {
                tracing::warn!(workspace = %ws_id, error = %e, "git-status refresh failed");
                return;
            }
        }
    } else {
        status_cache.invalidate(&worktree);
        None
    };
    if let Some(status) = &scanned {
        crate::workspace_branch::reconcile_workspace_branch(bus, &mut ws, &status.branch).await;
    }
    // Bounded history walk + remote/trunk resolution (libgit2) — run on the
    // blocking pool so a slow repo cannot stall the runtime (parity with
    // `accept-changes.getStatus`). The working-tree scan itself was already
    // paid above, and is handed in so it is not repeated.
    let scan_root = worktree.clone();
    let status = tokio::task::spawn_blocking(move || {
        accept_changes::build_git_status_value_with(&scan_root, &ws, scanned)
    })
    .await;
    let status = match status {
        Ok(Ok(status)) => status,
        Ok(Err(e)) => {
            tracing::warn!(workspace = %ws_id, error = %e, "git-status refresh failed");
            return;
        }
        Err(e) => {
            tracing::warn!(workspace = %ws_id, error = %e, "git-status refresh task failed");
            return;
        }
    };
    #[cfg(test)]
    if let Some(hook) = take_before_publish_hook(ws_id) {
        hook();
    }
    // The checkout may have vanished while the scan ran: a scan of a folder
    // that disappeared mid-way degrades to the minimal (clean) status, so
    // re-check before publishing and drop the result instead.
    if !presence.observe(ws_id, &worktree) {
        status_cache.invalidate(&worktree);
        tracing::debug!(workspace = %ws_id, path = %worktree.display(), "git-status refresh dropped: checkout vanished during scan");
        return;
    }
    if let Err(e) = bus.publish(&changes_git_status_event(ws_id, &status)).await {
        tracing::warn!(workspace = %ws_id, error = %e, "changes:git-status publish failed");
    }
}

/// Test seam: a one-shot callback run after a workspace's status is computed
/// and before it is published, to remove the checkout mid-refresh.
#[cfg(test)]
type BeforePublishHook = Box<dyn FnOnce() + Send>;

#[cfg(test)]
static BEFORE_PUBLISH_HOOKS: std::sync::Mutex<Vec<(WorkspaceId, BeforePublishHook)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
fn take_before_publish_hook(ws_id: &WorkspaceId) -> Option<BeforePublishHook> {
    let mut hooks = BEFORE_PUBLISH_HOOKS.lock().unwrap();
    let at = hooks.iter().position(|(id, _)| id == ws_id)?;
    Some(hooks.remove(at).1)
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    use intent_core::events::CHANGES_GIT_STATUS;
    use intent_core::{
        chief_workspace, now_iso, ActorType, BoxFuture, Error, Event, EventActor, Result, Workspace,
    };
    use intent_store::{NewEvent, Store};
    use tokio::time::{timeout, Instant};

    use super::super::bus::Subscription;
    use super::*;

    /// Self-cleaning temp directory (workspace worktrees).
    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(tag: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("intentd-gsr-{tag}-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&path).expect("create temp dir");
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    struct TempDb {
        path: PathBuf,
    }

    impl TempDb {
        fn new() -> Self {
            let path =
                std::env::temp_dir().join(format!("intentd-gsr-{}.db", uuid::Uuid::new_v4()));
            Self { path }
        }
    }

    impl Drop for TempDb {
        fn drop(&mut self) {
            for suffix in ["", "-wal", "-shm"] {
                let _ =
                    std::fs::remove_file(PathBuf::from(format!("{}{suffix}", self.path.display())));
            }
        }
    }

    /// Minimal [`WorkspaceApi`] over a fixed workspace list: the refresher
    /// resolves workspaces via `get_workspace` at refresh time.
    struct FakeApi {
        workspaces: Mutex<Vec<Workspace>>,
    }

    impl FakeApi {
        fn new(workspaces: Vec<Workspace>) -> Self {
            Self {
                workspaces: Mutex::new(workspaces),
            }
        }
    }

    impl WorkspaceApi for FakeApi {
        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
            let found = self
                .workspaces
                .lock()
                .unwrap()
                .iter()
                .find(|ws| ws.id == id)
                .cloned();
            Box::pin(async move {
                found.ok_or_else(|| Error::NotFound(format!("workspace {}", id.as_str())))
            })
        }
    }

    /// Workspace whose worktree resolves to `path` (branch `feature/x`).
    fn test_workspace(id: &str, path: &Path) -> Workspace {
        let mut ws = chief_workspace();
        ws.id = WorkspaceId::from(id);
        ws.title = id.to_string();
        ws.branch = "feature/x".to_string();
        ws.worktree_path = Some(path.to_string_lossy().into_owned());
        ws
    }

    /// A `file:changed` event as the [`super::super::watcher::FileWatcher`]
    /// would publish it (system actor, TS `FileChangedEvent` data shape).
    fn file_event(ws_id: &WorkspaceId, path: &str) -> NewEvent {
        NewEvent {
            workspace_id: ws_id.clone(),
            timestamp: now_iso(),
            event_type: FILE_CHANGED.to_string(),
            actor: EventActor {
                actor_type: ActorType::System,
                id: None,
                name: None,
                email: None,
                metadata: None,
                model: None,
            },
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: serde_json::json!({
                "path": path,
                "relativePath": path,
                "action": "modify",
            }),
        }
    }

    async fn bus_and_status_sub() -> (TempDb, EventBus, Subscription) {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.expect("open store");
        let bus = EventBus::new(store);
        let sub = bus.subscribe(SubscriptionFilter {
            event_types: vec![CHANGES_GIT_STATUS.to_string()],
            ..SubscriptionFilter::default()
        });
        (db, bus, sub)
    }

    /// Await the next `changes:git-status` event for `ws_id` within `overall`.
    async fn next_status_event(
        sub: &mut Subscription,
        ws_id: &WorkspaceId,
        overall: Duration,
    ) -> Option<Event> {
        let deadline = Instant::now() + overall;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match timeout(remaining, sub.recv()).await {
                Ok(Some(batch)) => {
                    if let Some(ev) = batch.into_iter().find(|ev| &ev.workspace_id == ws_id) {
                        return Some(ev);
                    }
                }
                _ => return None,
            }
        }
    }

    #[intent_test_macros::daemon_test]
    async fn shutdown_finishes_admitted_branch_refresh_before_store_close() {
        struct HeldApi {
            workspace: Workspace,
            pause: intentd_test_support::PausePoint,
            calls: std::sync::atomic::AtomicUsize,
        }
        impl WorkspaceApi for HeldApi {
            fn get_workspace(&self, _: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
                Box::pin(async move {
                    self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    self.pause.pause().await;
                    Ok(self.workspace.clone())
                })
            }
        }
        let db = TempDb::new();
        let root = TempDir::new("shutdown-branch");
        {
            let repo = git2::Repository::init(&root.path).unwrap();
            repo.set_head("refs/heads/renamed").unwrap();
            let tree_id = repo.index().unwrap().write_tree().unwrap();
            let sig = git2::Signature::now("Test", "test@example.com").unwrap();
            repo.commit(
                Some("HEAD"),
                &sig,
                &sig,
                "seed",
                &repo.find_tree(tree_id).unwrap(),
                &[],
            )
            .unwrap();
        }
        let store = Store::open(&db.path).await.unwrap();
        let ws = test_workspace("shutdown-refresh", &root.path);
        store.insert_workspace(&ws).await.unwrap();
        store
            .set_workspace_branch_auto_generated(&ws.id, true)
            .await
            .unwrap();
        let bus = EventBus::new(store.clone());
        let api = Arc::new(HeldApi {
            workspace: ws.clone(),
            pause: intentd_test_support::PausePoint::unshared("branch refresh get_workspace"),
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let refresher =
            GitStatusRefresher::start(bus.clone(), api.clone(), Arc::new(GitStatusCache::new()));
        refresher.trigger(ws.id.clone());
        api.pause.wait_reached().await;
        let late_trigger = refresher.trigger_tx.clone();
        let shutdown = refresher.shutdown();
        tokio::pin!(shutdown);
        let escaped = tokio::select! {
            biased;
            () = &mut shutdown => true,
            () = std::future::ready(()) => false,
        };
        // Queue another trigger after shutdown admission closes. It must never
        // reach get_workspace, even while the first admitted refresh settles.
        let _ = late_trigger.send(ws.id.clone());
        api.pause.release();
        if !escaped {
            timeout(
                intentd_test_support::test_timeout(Duration::from_secs(10)),
                &mut shutdown,
            )
            .await
            .unwrap();
        }
        bus.shutdown().await.unwrap();
        store.close().await;
        let reopened = Store::open(&db.path).await.unwrap();
        let persisted = reopened.get_workspace(&ws.id).await.unwrap();
        let events = reopened
            .query_events(&intent_store::EventQuery::default())
            .await
            .unwrap();
        reopened.close().await;
        assert_eq!(
            persisted.branch, "renamed",
            "shutdown discarded an admitted branch reconciliation"
        );
        assert!(events.iter().any(|event| event.event_type
            == intent_core::events::WORKSPACE_UPDATED
            && event.data["changes"]["branch"] == "renamed"));
        assert!(events
            .iter()
            .any(|event| event.event_type == CHANGES_GIT_STATUS));
        assert_eq!(
            api.calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "shutdown admitted a fresh refresh"
        );
        assert!(!escaped, "shutdown escaped a held refresh");
    }

    #[tokio::test]
    async fn file_event_triggers_debounced_git_status() {
        let (_db, bus, mut sub) = bus_and_status_sub().await;
        let root = TempDir::new("single");
        let ws = test_workspace("ws-single", &root.path);
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));
        let _refresher =
            GitStatusRefresher::start(bus.clone(), api, Arc::new(GitStatusCache::new()));

        bus.publish(&file_event(&ws.id, "src/main.rs"))
            .await
            .expect("publish file event");

        let ev = next_status_event(&mut sub, &ws.id, crate::events::LIVENESS)
            .await
            .expect("file event must yield a changes:git-status event");
        assert_eq!(ev.event_type, CHANGES_GIT_STATUS);
        assert_eq!(ev.data["workspaceId"], ws.id.as_str());
        // No `.git` under the worktree → the minimal status, still carrying
        // the workspace branch (payload shape check).
        assert_eq!(ev.data["status"]["branch"], "feature/x");
        assert!(ev.data["status"].get("uncommittedCount").is_some());
    }

    /// intent-hq/intent#7183: a workspace whose checkout folder is gone must
    /// not publish the minimal (clean, zero-change) status, which would tell
    /// the app the workspace is clean. A present workspace refreshed right
    /// after still publishes, and its event is the first one on the bus.
    #[tokio::test]
    async fn missing_checkout_publishes_no_git_status() {
        let (_db, bus, mut sub) = bus_and_status_sub().await;
        let gone = TempDir::new("gone");
        let missing_root = gone.path.join("checkout-deleted");
        let present = TempDir::new("present");
        let ws_missing = test_workspace("ws-missing", &missing_root);
        let ws_present = test_workspace("ws-present", &present.path);
        let api = FakeApi::new(vec![ws_missing.clone(), ws_present.clone()]);
        let cache = GitStatusCache::new();

        let presence = WorktreePresence::default();
        refresh_workspace(&bus, &api, &cache, &presence, &ws_missing.id).await;
        refresh_workspace(&bus, &api, &cache, &presence, &ws_present.id).await;

        let batch = timeout(crate::events::LIVENESS, sub.recv())
            .await
            .expect("present workspace status must publish")
            .expect("subscription open");
        let first = batch.first().expect("non-empty batch");
        assert_eq!(
            first.workspace_id, ws_present.id,
            "missing checkout published a status: {first:?}"
        );
        assert!(batch.iter().all(|ev| ev.workspace_id != ws_missing.id));
    }

    /// intent-hq/intent#7183 review: a checkout that disappears while its
    /// status is being computed must not publish the result (a scan of a
    /// vanishing folder degrades to the minimal clean status).
    #[tokio::test]
    async fn checkout_vanishing_mid_refresh_publishes_no_git_status() {
        let (_db, bus, mut sub) = bus_and_status_sub().await;
        let base = TempDir::new("mid-scan");
        let root = base.path.join("checkout");
        git2::Repository::init(&root).expect("init repo");
        let present = TempDir::new("mid-scan-present");
        let ws_vanish = test_workspace("ws-vanish", &root);
        let ws_present = test_workspace("ws-mid-present", &present.path);
        let api = FakeApi::new(vec![ws_vanish.clone(), ws_present.clone()]);
        let cache = GitStatusCache::new();
        let presence = WorktreePresence::default();
        let away = base.path.join("away");
        let (from, to) = (root.clone(), away.clone());
        BEFORE_PUBLISH_HOOKS.lock().unwrap().push((
            ws_vanish.id.clone(),
            Box::new(move || std::fs::rename(&from, &to).expect("move checkout away")),
        ));

        refresh_workspace(&bus, &api, &cache, &presence, &ws_vanish.id).await;
        assert!(presence.is_missing(&ws_vanish.id));
        refresh_workspace(&bus, &api, &cache, &presence, &ws_present.id).await;

        let batch = timeout(crate::events::LIVENESS, sub.recv())
            .await
            .expect("present workspace status must publish")
            .expect("subscription open");
        assert!(
            batch.iter().all(|ev| ev.workspace_id != ws_vanish.id),
            "vanished checkout published a status: {batch:?}"
        );
        assert_eq!(batch[0].workspace_id, ws_present.id);
    }

    /// N4: a `file:*` event another process published (a remote envelope on
    /// the fabric) was refreshed by that process, which publishes its own
    /// `changes:git-status`. The refresher must not scan again and publish a
    /// duplicate; this process's own `file:*` events still refresh.
    #[tokio::test]
    async fn remote_file_event_triggers_no_git_status_refresh() {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.expect("open store");
        let (bus, fabric) = EventBus::with_remote_seam(store);
        let mut sub = bus.subscribe(SubscriptionFilter {
            event_types: vec![CHANGES_GIT_STATUS.to_string()],
            ..SubscriptionFilter::default()
        });
        let remote_root = TempDir::new("remote");
        let local_root = TempDir::new("local");
        let ws_remote = test_workspace("ws-remote-origin", &remote_root.path);
        let ws_local = test_workspace("ws-local-origin", &local_root.path);
        let api: Arc<dyn WorkspaceApi> =
            Arc::new(FakeApi::new(vec![ws_remote.clone(), ws_local.clone()]));
        let _refresher =
            GitStatusRefresher::start(bus.clone(), api, Arc::new(GitStatusCache::new()));

        let new = file_event(&ws_remote.id, "src/remote.rs");
        let remote = Event {
            id: uuid::Uuid::new_v4().to_string(),
            workspace_id: new.workspace_id,
            timestamp: new.timestamp,
            event_type: new.event_type,
            actor: new.actor,
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: new.data,
        };
        fabric.inject_remote(remote, None, "proc-b");
        bus.publish(&file_event(&ws_local.id, "src/local.rs"))
            .await
            .expect("publish local file event");

        // Every status up to and including the local one, then a quiet
        // period: none may be for the remote event's workspace.
        let mut seen = Vec::new();
        let deadline = Instant::now() + crate::events::LIVENESS;
        while !seen.iter().any(|ev: &Event| ev.workspace_id == ws_local.id) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let batch = timeout(remaining, sub.recv())
                .await
                .expect("a local file event must still refresh")
                .expect("subscription open");
            seen.extend(batch);
        }
        let quiet = DEBOUNCE + Duration::from_secs(2);
        if let Ok(Some(batch)) = timeout(quiet, sub.recv()).await {
            seen.extend(batch);
        }
        assert!(
            seen.iter().all(|ev| ev.workspace_id != ws_remote.id),
            "a remote file event must not trigger a refresh here, got {seen:?}"
        );
    }

    #[tokio::test]
    async fn burst_of_file_events_coalesces_into_one_refresh() {
        let (_db, bus, mut sub) = bus_and_status_sub().await;
        let root = TempDir::new("burst");
        let ws = test_workspace("ws-burst", &root.path);
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));
        let _refresher =
            GitStatusRefresher::start(bus.clone(), api, Arc::new(GitStatusCache::new()));

        // A branch-switch-like burst: many file events well inside DEBOUNCE.
        for i in 0..25 {
            bus.publish(&file_event(&ws.id, &format!("src/file{i}.rs")))
                .await
                .expect("publish file event");
        }

        let first = next_status_event(&mut sub, &ws.id, crate::events::LIVENESS).await;
        assert!(first.is_some(), "burst must yield a changes:git-status");
        // The whole burst fell inside one debounce window → exactly one
        // recompute; a quiet period after the flush must stay silent.
        let second = next_status_event(&mut sub, &ws.id, DEBOUNCE + Duration::from_secs(2)).await;
        assert!(
            second.is_none(),
            "burst must coalesce into one refresh, got {second:?}"
        );
    }

    #[tokio::test]
    async fn hand_edit_in_real_repo_reports_uncommitted_change() {
        use git2::{Repository, Signature};

        let (_db, bus, mut sub) = bus_and_status_sub().await;
        let root = TempDir::new("repo");
        // Real repo with a seed commit on `main`, then a hand edit.
        let repo = Repository::init(&root.path).unwrap();
        {
            let mut cfg = repo.config().unwrap();
            cfg.set_str("user.name", "Test").unwrap();
            cfg.set_str("user.email", "test@example.com").unwrap();
        }
        repo.set_head("refs/heads/main").unwrap();
        std::fs::write(root.path.join("seed.txt"), "seed\n").unwrap();
        let mut index = repo.index().unwrap();
        index.add_path(Path::new("seed.txt")).unwrap();
        index.write().unwrap();
        let tree_oid = index.write_tree().unwrap();
        let tree = repo.find_tree(tree_oid).unwrap();
        let sig = Signature::now("Test", "test@example.com").unwrap();
        repo.commit(Some("HEAD"), &sig, &sig, "seed", &tree, &[])
            .unwrap();

        let ws = test_workspace("ws-repo", &root.path);
        let before = accept_changes::build_git_status_value(&root.path, &ws).unwrap();
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));
        let cache = Arc::new(GitStatusCache::new());
        let _refresher = GitStatusRefresher::start(bus.clone(), api, Arc::clone(&cache));

        // The external hand edit + the file event the watcher would emit.
        std::fs::write(root.path.join("seed.txt"), "edited outside the app\n").unwrap();
        bus.publish(&file_event(&ws.id, "seed.txt"))
            .await
            .expect("publish file event");

        let ev = next_status_event(&mut sub, &ws.id, crate::events::LIVENESS)
            .await
            .expect("hand edit must yield a changes:git-status event");
        assert_eq!(ev.data["status"]["branch"], "main");
        assert_eq!(ev.data["status"]["uncommittedCount"], 1);
        // The refresh repopulated the read path's cache with the scan it just
        // paid for (monorepo#1648): a read landing now serves the post-edit
        // snapshot without walking the tree again.
        let cached = cache
            .get(&root.path, None)
            .await
            .expect("refresh must leave a cached status");
        assert_eq!(cached.files.len(), 1);
        assert!(ev.data["status"]["historyIdentity"].is_string());
        assert_eq!(
            ev.data["status"]["historyIdentity"],
            before["historyIdentity"]
        );
        assert_eq!(
            ev.data["status"]["gitStatus"],
            serde_json::to_value(cached.as_ref()).unwrap()
        );
    }
}
