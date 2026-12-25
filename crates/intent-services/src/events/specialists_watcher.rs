//! Specialist directory watcher → `specialists:changed` events.
//!
//! Watches the writable specialist tiers — user (`~/.intent/specialists/`) and
//! project (`<workspace>/.intent/specialists/` per workspace) — and emits
//! `specialists:changed` events when `<id>.md` files are created, modified, or
//! deleted — or when a tier directory itself appears or disappears (#612).
//! User-tier changes affect all workspaces, so they recheck the workspaces
//! only when the user-tier set itself changed; project-tier changes are
//! scoped to their workspace. Debounce is 500ms per workspace to coalesce rapid
//! edits, and an event is emitted only when the resolved specialist set
//! actually changed (fingerprint check, analogous to `check_skills_changed`).
//! The bundled/embedded tiers are static at runtime and are not watched.
//! Workspaces can be registered/deregistered at runtime (#611) via
//! [`SpecialistsWatcher::add_workspace`] / [`SpecialistsWatcher::remove_workspace`].

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::{
    events::SPECIALISTS_CHANGED, now_iso, ActorType, EventActor, HostCatalogPolicy,
    UserSpecialistsSnapshot, WorkspaceId,
};
use intent_store::NewEvent;
use serde_json::json;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::bus::EventBus;
use super::linked_watch::{uncovered_directories, ScopedLinkedWatches};
use super::root_watch::{watch_root, RootWatch};
use super::shared_watch::{watch_tiers, SharedWatchHub, TierWatch};
use crate::specialists::{claude_agents, default_user_dir, SpecialistsService};

const DEBOUNCE: Duration = Duration::from_millis(500);

/// Holds watchers for all specialist directories (user-tier + project-tier).
/// Dropping this tears down all watchers.
///
/// The user tier keeps a [`RootWatch`] — it is shared once per daemon, so it
/// does not scale with the workspace count. The project tier per workspace no
/// longer owns a stream at all: it rides the shared workspace-root stream via
/// [`watch_tiers`].
pub(crate) struct SpecialistsWatcher {
    hub: Arc<SharedWatchHub>,
    _user_watchers: Vec<RootWatch>,
    workspace_watchers: Mutex<HashMap<WorkspaceId, TierWatch>>,
    raw_tx: mpsc::UnboundedSender<SpecialistsMsg>,
    task: JoinHandle<()>,
}

impl Drop for SpecialistsWatcher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl SpecialistsWatcher {
    pub(super) async fn shutdown(mut self) {
        let _ = self.raw_tx.send(SpecialistsMsg::Stop);
        let _ = (&mut self.task).await;
    }

    /// Start watching specialist directories for all workspaces.
    /// `workspaces` is a list of (`workspace_id`, `workspace_path`) pairs;
    /// `user_store` is a row-backed user tier (`WorkspaceApi::specialists_user_store`,
    /// used by `intentd-server` tenants); otherwise `user_dir` is the services'
    /// own user tier (`WorkspaceApi::specialists_user_dir`), else the process
    /// default.
    pub(super) fn start(
        hub: &Arc<SharedWatchHub>,
        bus: EventBus,
        workspaces: Vec<(WorkspaceId, PathBuf)>,
        user_dir: Option<PathBuf>,
        user_store: Option<Arc<dyn UserSpecialistsSnapshot>>,
        host_catalog: HostCatalogPolicy,
    ) -> Self {
        let resolved_dir = if user_store.is_some() || host_catalog.is_isolated() {
            None
        } else {
            user_dir.or_else(default_user_dir)
        };
        Self::start_with_user_tier(hub, bus, workspaces, resolved_dir, user_store, host_catalog)
    }

    /// Like [`Self::start`] but with an explicit user-tier root (tests inject a
    /// temp dir for hermetic coverage; production passes the default).
    #[cfg(test)]
    fn start_with_user_dir(
        hub: &Arc<SharedWatchHub>,
        bus: EventBus,
        workspaces: Vec<(WorkspaceId, PathBuf)>,
        user_dir: Option<PathBuf>,
    ) -> Self {
        Self::start_with_user_tier(
            hub,
            bus,
            workspaces,
            user_dir,
            None,
            HostCatalogPolicy::HostLocal,
        )
    }

    fn start_with_user_tier(
        hub: &Arc<SharedWatchHub>,
        bus: EventBus,
        workspaces: Vec<(WorkspaceId, PathBuf)>,
        user_dir: Option<PathBuf>,
        user_store: Option<Arc<dyn UserSpecialistsSnapshot>>,
        host_catalog: HostCatalogPolicy,
    ) -> Self {
        let (raw_tx, raw_rx) = mpsc::unbounded_channel::<SpecialistsMsg>();

        // Start the user-tier filesystem watcher only when backed by a local
        // directory (a row-backed store notifies the debounce loop directly).
        let mut user_watchers = Vec::new();
        if user_store.is_none() && !host_catalog.is_isolated() {
            if let Some(root) = &user_dir {
                user_watchers.push(watch_directory(hub, root.clone(), None, raw_tx.clone()));
            }
        }

        // Start project-tier watchers (per-workspace)
        let mut workspace_watchers: HashMap<WorkspaceId, TierWatch> = HashMap::new();
        for (ws_id, ws_path) in &workspaces {
            workspace_watchers.insert(
                ws_id.clone(),
                start_project_watch(hub, ws_id, ws_path, &raw_tx),
            );
        }

        let task = intent_core::spawn_daemon(debounce_loop(
            bus,
            workspaces,
            user_dir,
            user_store,
            host_catalog,
            raw_rx,
            Arc::clone(hub),
            raw_tx.clone(),
        ));

        Self {
            hub: Arc::clone(hub),
            _user_watchers: user_watchers,
            workspace_watchers: Mutex::new(workspace_watchers),
            raw_tx,
            task,
        }
    }

    /// Register a workspace at runtime (#611). The debounce loop learns the
    /// path first (and primes the fingerprint so pre-existing specialists do
    /// not emit a spurious event), then the project tier is watched.
    /// Re-registering replaces the watch.
    pub(crate) fn add_workspace(&self, workspace_id: WorkspaceId, workspace_path: &Path) {
        let _ = self.raw_tx.send(SpecialistsMsg::Add(
            workspace_id.clone(),
            workspace_path.to_path_buf(),
        ));
        let watch = start_project_watch(&self.hub, &workspace_id, workspace_path, &self.raw_tx);
        if let Ok(mut map) = self.workspace_watchers.lock() {
            map.insert(workspace_id, watch);
        }
    }

    /// Await the user-tier root watch and every project-tier shared watch
    /// actually being established. Both registrations are deferred off the
    /// caller's thread (monorepo#1572) — subscribing to the shared stream is
    /// synchronous bookkeeping, but the OS `watch()` behind it is not — so
    /// tests must wait for both before mutating either tier
    /// (intent-hq/intent#4852). Panics with a diagnostic on a dead watch or on
    /// `timeout`, which bounds ALL the tiers together, not each one afresh.
    #[cfg(test)]
    #[expect(clippy::used_underscore_binding)] // RAII field; underscore documents production lifetime-only intent
    async fn wait_established(&self, timeout: Duration) {
        let budget = crate::events::TestBudget::new(timeout);
        for watch in &self._user_watchers {
            watch.wait_established(budget.remaining()).await;
        }
        super::shared_watch::wait_tier_watches_live(&self.workspace_watchers, &budget).await;
    }

    /// Flush any pending window (e.g. from watch-setup events) and wait
    /// until the debounce loop has done so.
    #[cfg(test)]
    async fn settle(&self) {
        let done = Arc::new(tokio::sync::Notify::new());
        if self
            .raw_tx
            .send(SpecialistsMsg::Settle(Arc::clone(&done)))
            .is_ok()
        {
            done.notified().await;
        }
    }

    /// Deregister a workspace at runtime (#611): tear down its project-tier
    /// watch and drop any pending flush so it stops emitting.
    pub(crate) fn remove_workspace(&self, workspace_id: &WorkspaceId) {
        if let Ok(mut map) = self.workspace_watchers.lock() {
            map.remove(workspace_id);
        }
        let _ = self
            .raw_tx
            .send(SpecialistsMsg::Remove(workspace_id.clone()));
    }

    /// Suspend a workspace (archive): tear down its project-tier watch but
    /// KEEP the fingerprint, so the [`Self::resume_workspace`] catch-up can
    /// tell whether the set changed while the workspace was unwatched.
    pub(crate) fn pause_workspace(&self, workspace_id: &WorkspaceId) {
        if let Ok(mut map) = self.workspace_watchers.lock() {
            map.remove(workspace_id);
        }
        let _ = self
            .raw_tx
            .send(SpecialistsMsg::Pause(workspace_id.clone()));
    }

    /// Resume a suspended workspace (unarchive): re-watch the project tier and
    /// schedule one catch-up flush against the retained fingerprint, so edits
    /// made while suspended emit exactly one `specialists:changed` and an
    /// untouched tree emits nothing. That silence holds only when the pause
    /// happened in this process: a workspace archived before daemon start is
    /// never seeded (boot lists unarchived workspaces only), so its resume has
    /// no baseline and emits one benign event.
    pub(crate) fn resume_workspace(&self, workspace_id: WorkspaceId, workspace_path: &Path) {
        let _ = self.raw_tx.send(SpecialistsMsg::Resume(
            workspace_id.clone(),
            workspace_path.to_path_buf(),
        ));
        let watch = start_project_watch(&self.hub, &workspace_id, workspace_path, &self.raw_tx);
        if let Ok(mut map) = self.workspace_watchers.lock() {
            map.insert(workspace_id, watch);
        }
    }
}

/// Watch the project-tier specialists root of one workspace over the shared
/// workspace-root stream — one subscription, no stream of its own (previously a
/// [`RootWatch`], its own stream even when the tier was missing).
fn start_project_watch(
    hub: &Arc<SharedWatchHub>,
    workspace_id: &WorkspaceId,
    workspace_path: &Path,
    raw_tx: &mpsc::UnboundedSender<SpecialistsMsg>,
) -> TierWatch {
    let ws_id = workspace_id.clone();
    let tx = raw_tx.clone();
    watch_tiers(hub, workspace_path, PROJECT_TIERS, is_md, move || {
        let _ = tx.send(SpecialistsMsg::Change(Some(ws_id.clone())));
    })
}

/// Message into the debounce loop: a raw filesystem change, or a runtime
/// (de)registration of a workspace (#611).
#[derive(Debug, Clone)]
enum SpecialistsMsg {
    Stop,
    /// Raw change from a root watch; `None` = user tier (all workspaces).
    Change(Option<WorkspaceId>),
    /// Workspace registered after start.
    Add(WorkspaceId, PathBuf),
    /// Workspace deregistered; its pending flush is dropped.
    Remove(WorkspaceId),
    /// Workspace suspended (archive): stops emitting like `Remove`, but the
    /// fingerprint is retained for the later `Resume` catch-up.
    Pause(WorkspaceId),
    /// Workspace resumed (unarchive): re-registers the path WITHOUT re-priming
    /// the fingerprint, plus a flush so changes missed while suspended emit.
    Resume(WorkspaceId, PathBuf),
    /// Test seam: flush every pending window now, then notify. Lets a test
    /// start from an empty schedule instead of racing watch-setup noise.
    #[cfg(test)]
    Settle(Arc<tokio::sync::Notify>),
}

/// Watch a single root, forwarding `*.md` and directory-level events.
/// Missing roots are handled by [`watch_root`]: a non-recursive watch on the
/// nearest existing ancestor is promoted to a recursive watch on the root
/// once it appears.
fn watch_directory(
    hub: &Arc<SharedWatchHub>,
    root: PathBuf,
    workspace_id: Option<WorkspaceId>,
    tx: mpsc::UnboundedSender<SpecialistsMsg>,
) -> RootWatch {
    watch_root(hub, root, is_md, move || {
        let _ = tx.send(SpecialistsMsg::Change(workspace_id.clone()));
    })
}

fn is_md(path: &Path) -> bool {
    path.extension().and_then(|e| e.to_str()) == Some("md")
        || path
            .symlink_metadata()
            .is_ok_and(|metadata| metadata.is_symlink())
}

/// The project-tier specialists directory, relative to the workspace root.
pub(super) const PROJECT_TIERS: &[&str] = &[".intent/specialists", ".claude/agents"];

/// The project-tier specialists directory for a workspace.
#[cfg(test)]
fn project_dir(workspace_path: &Path) -> PathBuf {
    workspace_path.join(".intent").join("specialists")
}

/// Fingerprint the resolved specialist set for a workspace: a hash of the
/// serialized `specialist.list` view (ids + tier-resolved content), so an
/// event is emitted only when the resolved set actually changed (analogous to
/// `check_skills_changed`).
async fn specialists_fingerprint(
    user_dir: Option<&PathBuf>,
    user_store: Option<&Arc<dyn UserSpecialistsSnapshot>>,
    host_catalog: HostCatalogPolicy,
    workspace_path: &Path,
) -> u64 {
    #[cfg(test)]
    record_check(workspace_path);
    let user_dir = user_dir.cloned();
    let user_store = user_store.cloned();
    let workspace_path = workspace_path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let svc = match user_store {
            Some(store) => SpecialistsService::new(None, None)
                .with_user_snapshot(store)
                .with_host_catalog(host_catalog),
            None => SpecialistsService::new(user_dir, None).with_host_catalog(host_catalog),
        };
        let list = svc
            .list(Some(&workspace_path))
            .unwrap_or(serde_json::Value::Null);
        let mut hasher = DefaultHasher::new();
        list.to_string().hash(&mut hasher);
        hasher.finish()
    })
    .await
    .unwrap_or_default()
}

/// Fingerprint everything a user-tier change can alter: the set with no
/// workspace (user tier over the bundled tiers) plus the raw Claude user
/// agents (filesystem tier only). The set alone hides a Claude user agent
/// shadowed by a native id or alias, and a project tier can unshadow it.
async fn user_fingerprint(
    user_dir: Option<&PathBuf>,
    user_store: Option<&Arc<dyn UserSpecialistsSnapshot>>,
    host_catalog: HostCatalogPolicy,
) -> u64 {
    #[cfg(test)]
    record_check(user_dir.map_or(Path::new(""), PathBuf::as_path));
    let user_dir = user_dir.cloned();
    let user_store = user_store.cloned();
    tokio::task::spawn_blocking(move || {
        let (svc, claude) = if let Some(store) = user_store {
            (
                SpecialistsService::new(None, None)
                    .with_user_snapshot(store)
                    .with_host_catalog(host_catalog),
                None,
            )
        } else {
            let claude = (!host_catalog.is_isolated())
                .then(|| claude_agents::user_root(user_dir.as_deref()))
                .flatten()
                .map(|root| claude_agents::collect(&root, "user").definitions);
            (
                SpecialistsService::new(user_dir, None).with_host_catalog(host_catalog),
                claude,
            )
        };
        let list = svc.list(None).unwrap_or(serde_json::Value::Null);
        let mut hasher = DefaultHasher::new();
        list.to_string().hash(&mut hasher);
        serde_json::to_string(&claude)
            .unwrap_or_default()
            .hash(&mut hasher);
        hasher.finish()
    })
    .await
    .unwrap_or_default()
}

#[cfg(test)]
static CHECKS: std::sync::LazyLock<Mutex<HashMap<PathBuf, usize>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(test)]
fn record_check(workspace_path: &Path) {
    *CHECKS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .entry(workspace_path.to_path_buf())
        .or_default() += 1;
}

/// Test-only: how many times the set was resolved for a workspace path, or
/// the user-tier fingerprint taken for a user dir.
#[cfg(test)]
fn check_count(workspace_path: &Path) -> usize {
    CHECKS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(workspace_path)
        .copied()
        .unwrap_or(0)
}

/// Debounce loop that coalesces rapid specialist file or row changes per
/// workspace. `Add`/`Remove` messages keep the workspace map and fingerprints
/// in step with runtime (de)registrations (#611).
#[expect(
    clippy::too_many_arguments,
    reason = "watcher debounce loop threads bus, workspaces, user tier, host catalog policy, and watch hub"
)]
async fn debounce_loop(
    bus: EventBus,
    workspaces: Vec<(WorkspaceId, PathBuf)>,
    user_dir: Option<PathBuf>,
    user_store: Option<Arc<dyn UserSpecialistsSnapshot>>,
    host_catalog: HostCatalogPolicy,
    mut raw_rx: mpsc::UnboundedReceiver<SpecialistsMsg>,
    hub: Arc<SharedWatchHub>,
    raw_tx: mpsc::UnboundedSender<SpecialistsMsg>,
) {
    let mut pending: HashMap<WorkspaceId, tokio::time::Instant> = HashMap::new();
    let mut workspace_paths: HashMap<WorkspaceId, PathBuf> = workspaces.into_iter().collect();

    // Capture the initial store revision BEFORE priming the baseline so a
    // write landing during priming still triggers a change notification.
    let mut seen_revision = user_store.as_ref().map_or(0, |s| s.revision());
    let mut store_open = user_store.is_some();

    // Prime the per-workspace fingerprints so the first flush compares against
    // the set as it stood at watcher start (no spurious first event).
    // The user baseline comes first: a user-tier edit landing during the
    // priming then still differs from it, so the workspaces get rechecked.
    let mut user_baseline =
        user_fingerprint(user_dir.as_ref(), user_store.as_ref(), host_catalog).await;
    let mut fingerprints: HashMap<WorkspaceId, u64> = HashMap::new();
    for (id, path) in &workspace_paths {
        fingerprints.insert(
            id.clone(),
            specialists_fingerprint(user_dir.as_ref(), user_store.as_ref(), host_catalog, path)
                .await,
        );
    }

    let mut linked = ScopedLinkedWatches::new(hub, move |scope| {
        let _ = raw_tx.send(SpecialistsMsg::Change(scope));
    });
    if user_store.is_none() && !host_catalog.is_isolated() {
        refresh_claude_user_watches(user_dir.as_deref(), &mut linked).await;
    }
    let mut user_deadline: Option<tokio::time::Instant> = None;
    for (id, path) in &workspace_paths {
        refresh_claude_watches(id, path, &mut linked).await;
    }

    loop {
        let next_deadline = pending.values().copied().chain(user_deadline).min();

        tokio::select! {
            changed = wait_store_change(user_store.as_deref(), seen_revision), if store_open => {
                if changed {
                    if let Some(store) = &user_store {
                        seen_revision = store.revision();
                    }
                    user_deadline.get_or_insert(tokio::time::Instant::now() + DEBOUNCE);
                } else {
                    store_open = false;
                }
            }
            maybe = raw_rx.recv() => match maybe {
                Some(SpecialistsMsg::Stop) => raw_rx.close(),
                Some(SpecialistsMsg::Change(workspace_id)) => {
                    let now = tokio::time::Instant::now();
                    match workspace_id {
                        // User-tier change: the workspaces are rechecked only if
                        // the user-tier set changed, once its window closes.
                        None => {
                            user_deadline.get_or_insert(now + DEBOUNCE);
                        }
                        // Project-tier change: affects specific workspace
                        Some(ws_id) => {
                            if workspace_paths.contains_key(&ws_id) {
                                schedule_change(&mut pending, ws_id, now);
                            }
                        }
                    }
                }
                Some(SpecialistsMsg::Add(ws_id, path)) => {
                    // Prime the fingerprint like the start-time priming above.
                    fingerprints.insert(ws_id.clone(), specialists_fingerprint(user_dir.as_ref(), user_store.as_ref(), host_catalog, &path).await);
                    refresh_claude_watches(&ws_id, &path, &mut linked).await;
                    workspace_paths.insert(ws_id, path);
                }
                Some(SpecialistsMsg::Remove(ws_id)) => {
                    workspace_paths.remove(&ws_id);
                    fingerprints.remove(&ws_id);
                    pending.remove(&ws_id);
                    linked.remove(&ws_id);
                }
                Some(SpecialistsMsg::Pause(ws_id)) => {
                    // Path drop stops emission (user-tier fan-out and flushes
                    // both key on `workspace_paths`); the fingerprint stays.
                    workspace_paths.remove(&ws_id);
                    pending.remove(&ws_id);
                    linked.remove(&ws_id);
                }
                Some(SpecialistsMsg::Resume(ws_id, path)) => {
                    refresh_claude_watches(&ws_id, &path, &mut linked).await;
                    workspace_paths.insert(ws_id.clone(), path);
                    // Catch-up: flush after the normal debounce so the
                    // re-registered watch's own events coalesce into it.
                    pending.insert(ws_id, tokio::time::Instant::now() + DEBOUNCE);
                }
                #[cfg(test)]
                Some(SpecialistsMsg::Settle(done)) => {
                    if user_deadline.take().is_some() {
                        close_user_window(user_dir.as_ref(), user_store.as_ref(), host_catalog, &mut linked, &mut user_baseline, &workspace_paths, &mut pending).await;
                    }
                    flush_all(&bus, &workspace_paths, user_dir.as_ref(), user_store.as_ref(), host_catalog, &mut fingerprints, &mut pending).await;
                    done.notify_one();
                }
                None => {
                    // All senders dropped: flush and exit
                    if user_deadline.take().is_some() {
                        close_user_window(user_dir.as_ref(), user_store.as_ref(), host_catalog, &mut linked, &mut user_baseline, &workspace_paths, &mut pending).await;
                    }
                    flush_all(&bus, &workspace_paths, user_dir.as_ref(), user_store.as_ref(), host_catalog, &mut fingerprints, &mut pending).await;
                    return;
                }
            },
            () = sleep_until(next_deadline), if next_deadline.is_some() => {
                if user_deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) {
                    user_deadline = None;
                    close_user_window(user_dir.as_ref(), user_store.as_ref(), host_catalog, &mut linked, &mut user_baseline, &workspace_paths, &mut pending).await;
                }
                for (id, deadline) in &pending {
                    if *deadline <= tokio::time::Instant::now() {
                        if let Some(path) = workspace_paths.get(id) {
                            refresh_claude_watches(id, path, &mut linked).await;
                        }
                    }
                }
                flush_due(&bus, &workspace_paths, user_dir.as_ref(), user_store.as_ref(), host_catalog, &mut fingerprints, &mut pending).await;
            }
        }
    }
}

async fn wait_store_change(store: Option<&dyn UserSpecialistsSnapshot>, seen: u64) -> bool {
    match store {
        Some(store) => store.wait_changed(seen).await,
        None => std::future::pending().await,
    }
}

/// Close the user-tier window: resolve the user-tier set once and, only if
/// it changed, make every workspace due for a recheck now. One shared-folder
/// edit used to resolve every workspace's full set.
async fn close_user_window(
    user_dir: Option<&PathBuf>,
    user_store: Option<&Arc<dyn UserSpecialistsSnapshot>>,
    host_catalog: HostCatalogPolicy,
    linked: &mut ScopedLinkedWatches,
    user_baseline: &mut u64,
    workspace_paths: &HashMap<WorkspaceId, PathBuf>,
    pending: &mut HashMap<WorkspaceId, tokio::time::Instant>,
) {
    if user_store.is_none() && !host_catalog.is_isolated() {
        refresh_claude_user_watches(user_dir.map(PathBuf::as_path), linked).await;
    }
    let fingerprint = user_fingerprint(user_dir, user_store, host_catalog).await;
    if fingerprint != *user_baseline {
        *user_baseline = fingerprint;
        let now = tokio::time::Instant::now();
        for ws_id in workspace_paths.keys() {
            pending.insert(ws_id.clone(), now);
        }
    }
}

async fn refresh_claude_user_watches(user_dir: Option<&Path>, linked: &mut ScopedLinkedWatches) {
    let root = claude_agents::user_root(user_dir);
    if let Ok(directories) = tokio::task::spawn_blocking(move || {
        root.map_or_else(Vec::new, |root| {
            let directories = claude_agents::watch_directories(&root);
            directories
                .ordinary
                .into_iter()
                .chain(directories.linked)
                .collect()
        })
    })
    .await
    {
        linked.sync_user(directories);
    }
}

async fn refresh_claude_watches(
    id: &WorkspaceId,
    workspace_path: &Path,
    linked: &mut ScopedLinkedWatches,
) {
    let workspace = workspace_path.to_path_buf();
    let Ok(directories) = tokio::task::spawn_blocking(move || {
        let workspace = intent_core::canonicalize(&workspace).unwrap_or(workspace);
        let root = workspace.join(".claude/agents");
        let covered: Vec<_> = PROJECT_TIERS
            .iter()
            .map(|tier| workspace.join(tier))
            .collect();
        let directories = claude_agents::watch_directories(&root);
        let mut supplemental = uncovered_directories(directories.ordinary, &covered);
        supplemental.extend(directories.linked);
        supplemental
    })
    .await
    else {
        return;
    };
    linked.sync_project(id.clone(), directories);
}

/// Record a raw change for `ws_id` seen at `now`. The window opens at the
/// FIRST change and is not extended by later ones, so a continuous stream of
/// writes still reloads every `DEBOUNCE` (bounded latency) instead of
/// starving; a burst longer than one window yields one flush per window,
/// each emitting at most one event and only if the resolved set changed.
fn schedule_change(
    pending: &mut HashMap<WorkspaceId, tokio::time::Instant>,
    ws_id: WorkspaceId,
    now: tokio::time::Instant,
) {
    pending.entry(ws_id).or_insert(now + DEBOUNCE);
}

/// Remove and return the workspaces whose window has closed at `now`.
fn take_due(
    pending: &mut HashMap<WorkspaceId, tokio::time::Instant>,
    now: tokio::time::Instant,
) -> Vec<WorkspaceId> {
    let due: Vec<WorkspaceId> = pending
        .iter()
        .filter(|(_, &deadline)| deadline <= now)
        .map(|(ws_id, _)| ws_id.clone())
        .collect();
    for ws_id in &due {
        pending.remove(ws_id);
    }
    due
}

async fn flush_due(
    bus: &EventBus,
    workspace_paths: &HashMap<WorkspaceId, PathBuf>,
    user_dir: Option<&PathBuf>,
    user_store: Option<&Arc<dyn UserSpecialistsSnapshot>>,
    host_catalog: HostCatalogPolicy,
    fingerprints: &mut HashMap<WorkspaceId, u64>,
    pending: &mut HashMap<WorkspaceId, tokio::time::Instant>,
) {
    for ws_id in take_due(pending, tokio::time::Instant::now()) {
        if let Some(path) = workspace_paths.get(&ws_id) {
            emit_specialists_changed(
                bus,
                &ws_id,
                path,
                user_dir,
                user_store,
                host_catalog,
                fingerprints,
            )
            .await;
        }
    }
}

async fn flush_all(
    bus: &EventBus,
    workspace_paths: &HashMap<WorkspaceId, PathBuf>,
    user_dir: Option<&PathBuf>,
    user_store: Option<&Arc<dyn UserSpecialistsSnapshot>>,
    host_catalog: HostCatalogPolicy,
    fingerprints: &mut HashMap<WorkspaceId, u64>,
    pending: &mut HashMap<WorkspaceId, tokio::time::Instant>,
) {
    let due: Vec<WorkspaceId> = pending.drain().map(|(ws_id, _)| ws_id).collect();
    for ws_id in due {
        if let Some(path) = workspace_paths.get(&ws_id) {
            emit_specialists_changed(
                bus,
                &ws_id,
                path,
                user_dir,
                user_store,
                host_catalog,
                fingerprints,
            )
            .await;
        }
    }
}

async fn emit_specialists_changed(
    bus: &EventBus,
    workspace_id: &WorkspaceId,
    workspace_path: &Path,
    user_dir: Option<&PathBuf>,
    user_store: Option<&Arc<dyn UserSpecialistsSnapshot>>,
    host_catalog: HostCatalogPolicy,
    fingerprints: &mut HashMap<WorkspaceId, u64>,
) {
    // Re-resolve the set to check if it actually changed
    let fingerprint =
        specialists_fingerprint(user_dir, user_store, host_catalog, workspace_path).await;
    let changed = fingerprints.get(workspace_id) != Some(&fingerprint);
    fingerprints.insert(workspace_id.clone(), fingerprint);

    if changed {
        let event = NewEvent {
            workspace_id: workspace_id.clone(),
            timestamp: now_iso(),
            event_type: SPECIALISTS_CHANGED.to_string(),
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
            data: json!({ "workspaceId": workspace_id.as_str() }),
        };
        let _ = bus.publish(&event).await;
    }
}

async fn sleep_until(deadline: Option<tokio::time::Instant>) {
    if let Some(d) = deadline {
        tokio::time::sleep_until(d).await;
    } else {
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use intent_core::Event;
    use intent_store::Store;
    use tokio::time::{timeout, Instant};

    use super::super::filter::SubscriptionFilter;
    use super::*;
    use crate::events::LIVENESS;

    /// Self-cleaning temp directory (workspace root / user specialists tier).
    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir()
                .join(format!("intentd-spec-watch-{tag}-{}", uuid::Uuid::new_v4()));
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
            let path = std::env::temp_dir()
                .join(format!("intentd-spec-watch-{}.db", uuid::Uuid::new_v4()));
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

    async fn bus_and_sub() -> (TempDb, EventBus, super::super::bus::Subscription) {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.expect("open store");
        let bus = EventBus::new(store);
        let sub = bus.subscribe(SubscriptionFilter::default());
        (db, bus, sub)
    }

    /// Drain `specialists:changed` events from the subscription. Waits up to
    /// the full `deadline` for the FIRST matching event; once at least one has
    /// been collected, applies the `quiet` coalescing window (stop after
    /// `quiet` elapses with no new batch, or when `deadline` passes).
    async fn drain_specialists_events(
        sub: &mut super::super::bus::Subscription,
        quiet: Duration,
        deadline: Duration,
    ) -> Vec<Event> {
        let mut events: Vec<Event> = Vec::new();
        let end = Instant::now() + deadline;
        loop {
            let remaining = end.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let wait = if events.is_empty() {
                remaining
            } else {
                quiet.min(remaining)
            };
            match timeout(wait, sub.recv()).await {
                Ok(Some(batch)) => {
                    for ev in batch {
                        if ev.event_type == SPECIALISTS_CHANGED {
                            events.push(ev);
                        }
                    }
                }
                _ => break,
            }
        }
        events
    }

    fn specialist_md(name: &str, body: &str) -> String {
        format!("---\nname: \"{name}\"\ndescription: \"d\"\n---\n\n{body}")
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn tier_directory_deletion_emits_event() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Registration recovery and the event wait share ONE liveness budget
        // so the test always fails with a diagnostic before nextest's 180s
        // kill (intent-hq/intent#4852).
        let budget = crate::events::TestBudget::liveness();
        let (_db, bus, mut sub) = bus_and_sub().await;
        let user = TempDir::new("rmdir-user");
        let ws = TempDir::new("rmdir-ws");
        let ws_id = WorkspaceId::from("ws-rmdir");
        let proj = project_dir(&ws.path);
        std::fs::create_dir_all(&proj).expect("mk project tier");
        // Seed BEFORE the watcher starts so the primed fingerprint includes
        // this specialist.
        std::fs::write(proj.join("doomed.md"), specialist_md("Doomed", "body"))
            .expect("seed specialist");

        let watcher = SpecialistsWatcher::start_with_user_dir(
            &SharedWatchHub::new(),
            bus.clone(),
            vec![(ws_id.clone(), ws.path.clone())],
            Some(user.path.clone()),
        );
        watcher.wait_established(budget.remaining()).await;
        tokio::time::sleep(Duration::from_millis(250)).await;

        // `rm -rf` of the whole tier directory: possibly only directory-level
        // events surface, which the filter must still forward (#612).
        std::fs::remove_dir_all(&proj).expect("remove tier dir");

        let events =
            drain_specialists_events(&mut sub, Duration::from_secs(2), budget.remaining()).await;
        assert_eq!(
            events.len(),
            1,
            "tier-directory deletion must emit one event, got {events:?}"
        );
        assert_eq!(events[0].workspace_id, ws_id);
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn missing_root_promotes_on_creation_and_detects_changes() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let user = TempDir::new("late-user");
        let ws = TempDir::new("late-ws");
        let ws_id = WorkspaceId::from("ws-late");
        let proj = project_dir(&ws.path);
        // The project tier does NOT exist when the watcher starts.

        let watcher = SpecialistsWatcher::start_with_user_dir(
            &SharedWatchHub::new(),
            bus.clone(),
            vec![(ws_id.clone(), ws.path.clone())],
            Some(user.path.clone()),
        );
        // Warm-up widened 250ms -> 750ms: the missing-root promotion path must
        // establish its parent watch before the tier dir is created below, and
        // under nextest's oversubscribed parallelism a 250ms warm-up can lose
        // that race, so the creation is never observed and the drain returns
        // empty. The drains here wait up to `LIVENESS` for the first event
        // (monorepo#1630) with a generous quiet window, so only the headroom
        // before the "no event" verdict widens — behavior under test is
        // unchanged.
        watcher.wait_established(LIVENESS).await;
        tokio::time::sleep(Duration::from_millis(750)).await;

        std::fs::create_dir_all(&proj).expect("create tier dir");
        std::fs::write(proj.join("late.md"), specialist_md("Late", "body"))
            .expect("write specialist");

        let events = drain_specialists_events(&mut sub, Duration::from_secs(8), LIVENESS).await;
        assert!(
            !events.is_empty(),
            "root created after start must emit, got {events:?}"
        );
        assert!(events.iter().all(|e| e.workspace_id == ws_id));

        // Subsequent changes under the promoted root are detected.
        std::fs::write(proj.join("late.md"), specialist_md("Late", "new body"))
            .expect("modify specialist");
        let events = drain_specialists_events(&mut sub, Duration::from_secs(6), LIVENESS).await;
        assert!(
            !events.is_empty(),
            "changes under the promoted root must emit, got {events:?}"
        );
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn project_tier_burst_debounces_to_one_event() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let user = TempDir::new("debounce-user");
        let ws = TempDir::new("debounce-ws");
        let ws_id = WorkspaceId::from("ws-debounce");
        let proj = project_dir(&ws.path);
        std::fs::create_dir_all(&proj).expect("mk project tier");

        let watcher = SpecialistsWatcher::start_with_user_dir(
            &SharedWatchHub::new(),
            bus.clone(),
            vec![(ws_id.clone(), ws.path.clone())],
            Some(user.path.clone()),
        );
        watcher.wait_established(LIVENESS).await;
        // Let the OS watch establish before mutating (FSEvents/inotify warm-up).
        tokio::time::sleep(Duration::from_millis(250)).await;
        // Watch setup itself emits raw changes that open a (silent) window.
        // Flush it now: otherwise a runner stall spanning both that window's
        // deadline and this warm-up lets the burst's first write race the
        // flush, which then emits for a partial burst (#8710, seen 8/200
        // under STALL=1).
        watcher.settle().await;

        // Rapid burst of three writes, 50 ms apart. The awaits matter: on
        // this current-thread runtime they let the debounce loop receive
        // each raw change separately, so without the debounce every write
        // would emit its own event (a mutation that bypasses the window
        // fails here). The window is fixed from the first change (the
        // schedule tests below pin that deterministically), so when the
        // burst takes less than `DEBOUNCE` the first flush reads the
        // fingerprint after every write has landed, and any later flush (a
        // late notification) is suppressed by the unchanged fingerprint:
        // exactly one event. A loaded or stalled runner can stretch the
        // burst past `DEBOUNCE` (intent-hq/intent#8710); a split is then
        // correct behaviour, so only a missing event or more events than
        // writes is a failure there.
        let burst_start = Instant::now();
        for i in 0..3 {
            if i > 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            std::fs::write(
                proj.join(format!("custom{i}.md")),
                specialist_md(&format!("Custom {i}"), "body"),
            )
            .expect("write specialist");
        }
        let burst = burst_start.elapsed();

        let events = drain_specialists_events(&mut sub, Duration::from_secs(2), LIVENESS).await;
        if burst < DEBOUNCE {
            assert_eq!(
                events.len(),
                1,
                "burst of {burst:?} inside one window must coalesce to one event, got {events:?}"
            );
        } else {
            assert!(
                (1..=3).contains(&events.len()),
                "burst of {burst:?} straddled the window: expected 1..=3 events, got {events:?}"
            );
        }
        assert_eq!(events[0].workspace_id, ws_id);
        assert_eq!(events[0].data["workspaceId"], ws_id.as_str());
        assert_eq!(events[0].actor.actor_type, ActorType::System);
    }

    /// Replay change arrivals (ms offsets) against the pure flush schedule,
    /// checking due windows at every millisecond. Returns the offsets at
    /// which the workspace flushed. No clock, IO or watcher involved, so the
    /// coalescing contract is pinned deterministically (#8710).
    fn simulated_flush_offsets(change_offsets_ms: &[u64]) -> Vec<u64> {
        let ws_id = WorkspaceId::from("ws-schedule");
        let t0 = tokio::time::Instant::now();
        let mut pending = HashMap::new();
        let mut flushes = Vec::new();
        let horizon = change_offsets_ms.iter().copied().max().unwrap_or_default()
            + u64::try_from(DEBOUNCE.as_millis()).expect("fits") * 2;
        for ms in 0..=horizon {
            let now = t0 + Duration::from_millis(ms);
            if change_offsets_ms.contains(&ms) {
                schedule_change(&mut pending, ws_id.clone(), now);
            }
            for due in take_due(&mut pending, now) {
                assert_eq!(due, ws_id);
                flushes.push(ms);
            }
        }
        flushes
    }

    /// Changes spread across one window (including one just before it
    /// closes) coalesce into ONE flush, a full `DEBOUNCE` after the first.
    #[test]
    fn burst_within_window_flushes_once() {
        let window = u64::try_from(DEBOUNCE.as_millis()).expect("fits");
        assert_eq!(
            simulated_flush_offsets(&[0, 50, 100, window - 1]),
            vec![window]
        );
    }

    /// The window is fixed from the FIRST change (bounded latency: a steady
    /// stream of writes cannot postpone the reload forever), so a change that
    /// lands after the flush opens a new window. A wall-clock burst stretched
    /// past `DEBOUNCE` on a loaded runner splits exactly this way, which is
    /// what failed `project_tier_burst_debounces_to_one_event` (#8710).
    #[test]
    fn change_after_window_opens_a_new_window() {
        let window = u64::try_from(DEBOUNCE.as_millis()).expect("fits");
        assert_eq!(
            simulated_flush_offsets(&[0, 50, window + 1, window + 100]),
            vec![window, window * 2 + 1]
        );
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn user_tier_change_fans_out_to_all_workspaces() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let user = TempDir::new("fanout-user");
        let ws1 = TempDir::new("fanout-ws1");
        let ws2 = TempDir::new("fanout-ws2");
        let ws1_id = WorkspaceId::from("ws-fanout-1");
        let ws2_id = WorkspaceId::from("ws-fanout-2");

        let watcher = SpecialistsWatcher::start_with_user_dir(
            &SharedWatchHub::new(),
            bus.clone(),
            vec![
                (ws1_id.clone(), ws1.path.clone()),
                (ws2_id.clone(), ws2.path.clone()),
            ],
            Some(user.path.clone()),
        );
        watcher.wait_established(LIVENESS).await;
        tokio::time::sleep(Duration::from_millis(250)).await;

        std::fs::write(
            user.path.join("shared.md"),
            specialist_md("Shared", "user-tier body"),
        )
        .expect("write user specialist");

        let events = drain_specialists_events(&mut sub, Duration::from_secs(2), LIVENESS).await;
        let mut ws_ids: Vec<&str> = events.iter().map(|e| e.workspace_id.as_str()).collect();
        ws_ids.sort_unstable();
        assert_eq!(
            ws_ids,
            vec![ws1_id.as_str(), ws2_id.as_str()],
            "user-tier change must emit exactly one event per workspace, got {events:?}"
        );
    }

    /// A user-tier change re-resolves the workspaces only when the user-tier
    /// set changed. A no-op rewrite in the shared folder used to re-resolve
    /// every workspace's full set, one resolution per workspace.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn user_tier_noop_rewrite_does_not_recheck_workspaces() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let user = TempDir::new("noop-fan-user");
        let ws1 = TempDir::new("noop-fan-ws1");
        let ws2 = TempDir::new("noop-fan-ws2");
        let ws1_id = WorkspaceId::from("ws-noop-fan-1");
        let ws2_id = WorkspaceId::from("ws-noop-fan-2");
        let shared = user.path.join("shared.md");
        let content = specialist_md("Shared", "same body");
        std::fs::write(&shared, &content).expect("seed user specialist");

        let watcher = SpecialistsWatcher::start_with_user_dir(
            &SharedWatchHub::new(),
            bus.clone(),
            vec![
                (ws1_id.clone(), ws1.path.clone()),
                (ws2_id.clone(), ws2.path.clone()),
            ],
            Some(user.path.clone()),
        );
        watcher.wait_established(LIVENESS).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        watcher.settle().await;
        let checks = || [&ws1, &ws2].map(|ws| check_count(&ws.path));
        let before = checks();
        let user_before = check_count(&user.path);

        std::fs::write(&shared, &content).expect("rewrite identical content");
        // Wait for the change to be handled: the user-tier set is resolved
        // when its window closes (a workspace check means it fanned out).
        let deadline = Instant::now() + LIVENESS;
        while check_count(&user.path) == user_before && checks() == before {
            assert!(
                Instant::now() < deadline,
                "the user-tier rewrite was never handled"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        watcher.settle().await;
        assert_eq!(
            checks(),
            before,
            "an unchanged user-tier set must not re-resolve any workspace"
        );

        std::fs::write(&shared, specialist_md("Shared", "new body")).expect("edit specialist");
        let events = drain_specialists_events(&mut sub, Duration::from_secs(2), LIVENESS).await;
        let mut ws_ids: Vec<&str> = events.iter().map(|e| e.workspace_id.as_str()).collect();
        ws_ids.sort_unstable();
        assert_eq!(
            ws_ids,
            vec![ws1_id.as_str(), ws2_id.as_str()],
            "a changed user-tier set must still emit once per workspace, got {events:?}"
        );
    }

    /// A Claude user agent can be shadowed by a native id or alias in the
    /// workspace-free set while a project tier unshadows it, so an edit to it
    /// must still move the user-tier fingerprint.
    #[tokio::test]
    async fn user_fingerprint_covers_claude_user_agents() {
        let home = TempDir::new("claude-user-fp");
        let user_dir = home.path.join(".intent/specialists");
        let agents = home.path.join(".claude/agents");
        std::fs::create_dir_all(&user_dir).expect("mk user tier");
        std::fs::create_dir_all(&agents).expect("mk claude agents");
        let agent = agents.join("coordinator.md");
        std::fs::write(
            &agent,
            "---\nname: coordinator\ndescription: d\n---\n\nfirst",
        )
        .expect("write claude agent");
        let before = user_fingerprint(Some(&user_dir), None, HostCatalogPolicy::HostLocal).await;

        std::fs::write(
            &agent,
            "---\nname: coordinator\ndescription: d\n---\n\nsecond",
        )
        .expect("edit claude agent");
        assert_ne!(
            user_fingerprint(Some(&user_dir), None, HostCatalogPolicy::HostLocal).await,
            before,
            "an edit to a Claude user agent must change the user-tier fingerprint"
        );
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn unchanged_set_emits_nothing() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let user = TempDir::new("noop-user");
        let ws = TempDir::new("noop-ws");
        let ws_id = WorkspaceId::from("ws-noop");
        let proj = project_dir(&ws.path);
        std::fs::create_dir_all(&proj).expect("mk project tier");
        let file = proj.join("steady.md");
        let content = specialist_md("Steady", "same body");
        // Pre-seed BEFORE the watcher starts so the primed fingerprint already
        // includes this specialist.
        std::fs::write(&file, &content).expect("seed specialist");

        let watcher = SpecialistsWatcher::start_with_user_dir(
            &SharedWatchHub::new(),
            bus.clone(),
            vec![(ws_id.clone(), ws.path.clone())],
            Some(user.path.clone()),
        );
        watcher.wait_established(LIVENESS).await;
        tokio::time::sleep(Duration::from_millis(250)).await;

        // Rewrite the identical bytes: the file event fires but the resolved
        // set is unchanged, so the fingerprint check must suppress the event.
        std::fs::write(&file, &content).expect("rewrite identical content");

        let events = drain_specialists_events(
            &mut sub,
            Duration::from_millis(1500),
            Duration::from_secs(3),
        )
        .await;
        assert!(
            events.is_empty(),
            "unchanged specialist set must not emit, got {events:?}"
        );

        // A real content change afterwards still emits (the watcher is live).
        std::fs::write(&file, specialist_md("Steady", "different body"))
            .expect("write changed content");
        let events = drain_specialists_events(&mut sub, Duration::from_secs(2), LIVENESS).await;
        assert_eq!(
            events.len(),
            1,
            "real change after a no-op must emit exactly one event, got {events:?}"
        );
        assert_eq!(events[0].workspace_id, ws_id);
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn workspace_added_after_start_gains_watching_and_removal_stops_it() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let user = TempDir::new("dyn-user");
        let ws = TempDir::new("dyn-ws");
        let ws_id = WorkspaceId::from("ws-dyn");
        let proj = project_dir(&ws.path);
        std::fs::create_dir_all(&proj).expect("mk project tier");
        // Seed BEFORE registration: the primed fingerprint must include this
        // specialist so registration itself does not emit.
        std::fs::write(proj.join("seed.md"), specialist_md("Seed", "body"))
            .expect("seed specialist");

        // Start with NO workspaces; register at runtime (#611).
        let watcher = SpecialistsWatcher::start_with_user_dir(
            &SharedWatchHub::new(),
            bus.clone(),
            vec![],
            Some(user.path.clone()),
        );
        watcher.wait_established(LIVENESS).await;
        tokio::time::sleep(Duration::from_millis(250)).await;

        watcher.add_workspace(ws_id.clone(), &ws.path.clone());
        watcher.wait_established(LIVENESS).await;
        tokio::time::sleep(Duration::from_millis(250)).await;

        // Registration alone must not emit (fingerprint primed at add time).
        let events = drain_specialists_events(
            &mut sub,
            Duration::from_millis(1500),
            Duration::from_secs(3),
        )
        .await;
        assert!(
            events.is_empty(),
            "runtime registration must not emit for the pre-existing set, got {events:?}"
        );

        // A project-tier change after registration emits for the new workspace.
        std::fs::write(proj.join("added.md"), specialist_md("Added", "body"))
            .expect("write specialist");
        let events = drain_specialists_events(&mut sub, Duration::from_secs(2), LIVENESS).await;
        assert_eq!(
            events.len(),
            1,
            "change after runtime registration must emit one event, got {events:?}"
        );
        assert_eq!(events[0].workspace_id, ws_id);

        // Deregister: further project-tier changes no longer emit.
        watcher.remove_workspace(&ws_id);
        tokio::time::sleep(Duration::from_millis(250)).await;

        std::fs::write(proj.join("late.md"), specialist_md("Late", "body"))
            .expect("write specialist after removal");
        let events = drain_specialists_events(
            &mut sub,
            Duration::from_millis(1500),
            Duration::from_secs(3),
        )
        .await;
        assert!(
            events.is_empty(),
            "deregistered workspace must stop emitting, got {events:?}"
        );
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn pause_retains_fingerprint_so_resume_only_emits_on_real_change() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let user = TempDir::new("pause-user");
        let ws = TempDir::new("pause-ws");
        let ws_id = WorkspaceId::from("ws-pause");
        let proj = project_dir(&ws.path);
        std::fs::create_dir_all(&proj).expect("mk project tier");
        let file = proj.join("steady.md");
        std::fs::write(&file, specialist_md("Steady", "body")).expect("seed specialist");

        let watcher = SpecialistsWatcher::start_with_user_dir(
            &SharedWatchHub::new(),
            bus.clone(),
            vec![(ws_id.clone(), ws.path.clone())],
            Some(user.path.clone()),
        );
        tokio::time::sleep(Duration::from_millis(250)).await;

        // Suspend, change nothing, resume: the retained fingerprint still
        // matches, so the catch-up flush must stay silent.
        watcher.pause_workspace(&ws_id);
        tokio::time::sleep(Duration::from_millis(250)).await;
        watcher.resume_workspace(ws_id.clone(), &ws.path.clone());

        let events = drain_specialists_events(
            &mut sub,
            Duration::from_millis(1500),
            Duration::from_secs(3),
        )
        .await;
        assert!(
            events.is_empty(),
            "resume with an unchanged set must not emit, got {events:?}"
        );

        // Suspend, edit while suspended, resume: the retained fingerprint is
        // stale, so the catch-up flush emits exactly once.
        watcher.pause_workspace(&ws_id);
        tokio::time::sleep(Duration::from_millis(250)).await;
        std::fs::write(&file, specialist_md("Steady", "edited while suspended"))
            .expect("edit while suspended");
        tokio::time::sleep(Duration::from_millis(250)).await;

        let events = drain_specialists_events(
            &mut sub,
            Duration::from_millis(1500),
            Duration::from_secs(3),
        )
        .await;
        assert!(
            events.is_empty(),
            "a suspended workspace must not emit for its own edits, got {events:?}"
        );

        watcher.resume_workspace(ws_id.clone(), &ws.path.clone());
        let events = drain_specialists_events(&mut sub, Duration::from_secs(2), LIVENESS).await;
        assert_eq!(
            events.len(),
            1,
            "resume after a suspended-window edit must emit exactly one event, got {events:?}"
        );
        assert_eq!(events[0].workspace_id, ws_id);
    }

    #[tokio::test]
    #[expect(clippy::used_underscore_binding)]
    async fn row_backed_user_store_changes_emit_specialists_changed() {
        let (_db, bus, mut sub) = bus_and_sub().await;
        let ws = TempDir::new("store-ws");
        let ws_id = WorkspaceId::from("ws-store");
        let store = Arc::new(crate::UserSpecialistsStore::in_memory());
        let snapshot: Arc<dyn UserSpecialistsSnapshot> = store.clone();

        let watcher = SpecialistsWatcher::start(
            &SharedWatchHub::new(),
            bus.clone(),
            vec![(ws_id.clone(), ws.path.clone())],
            None,
            Some(snapshot),
            HostCatalogPolicy::TenantIsolated,
        );
        assert!(
            watcher._user_watchers.is_empty(),
            "row-backed user tier must not start a filesystem user watcher"
        );
        watcher.settle().await;

        assert!(store
            .create("auditor", &specialist_md("Auditor", "Check everything."))
            .unwrap());
        let events = drain_specialists_events(&mut sub, Duration::from_secs(1), LIVENESS).await;
        assert_eq!(
            events.len(),
            1,
            "creating a row-backed user specialist must emit one specialists:changed, got {events:?}"
        );
        assert_eq!(events[0].workspace_id, ws_id);

        assert!(store
            .edit("auditor", &specialist_md("Auditor v2", "Check more."))
            .unwrap());
        let events = drain_specialists_events(&mut sub, Duration::from_secs(1), LIVENESS).await;
        assert_eq!(
            events.len(),
            1,
            "editing a row-backed user specialist must emit one specialists:changed, got {events:?}"
        );

        assert!(store.delete("auditor").unwrap());
        let events = drain_specialists_events(&mut sub, Duration::from_secs(1), LIVENESS).await;
        assert_eq!(
            events.len(),
            1,
            "deleting a row-backed user specialist must emit one specialists:changed, got {events:?}"
        );

        watcher.shutdown().await;
    }
}
