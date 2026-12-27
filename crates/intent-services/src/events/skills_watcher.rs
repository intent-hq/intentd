//! Skills directory watcher → `skills:changed` events.
//!
//! Watches the 8-tier skills scan roots (4 user-tier + 4 project-tier per workspace)
//! and emits `skills:changed` events when SKILL.md files are created, modified, or
//! deleted — or when a tier directory itself appears or disappears (#612).
//! User-tier changes affect all workspaces, so they rescan the workspaces only
//! when the user-tier catalog itself changed; project-tier changes are scoped
//! to their workspace. Debounce is 500ms per workspace to coalesce rapid edits.
//! Workspaces can be registered/deregistered at runtime (#611) via
//! [`SkillsWatcher::add_workspace`] / [`SkillsWatcher::remove_workspace`].

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::{
    events::SKILLS_CHANGED, now_iso, ActorType, EventActor, HostCatalogPolicy, WorkspaceId,
};
use intent_store::NewEvent;
use serde_json::json;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::bus::EventBus;
use super::linked_watch::ScopedLinkedWatches;
use super::root_watch::{watch_root, RootWatch};
use super::shared_watch::{watch_tiers, SharedWatchHub, TierWatch};

const DEBOUNCE: Duration = Duration::from_millis(500);

/// Fingerprints the user-tier catalog (discovery with no workspace).
/// Injected so tests, whose discovery has no home, can drive it.
type UserCatalog =
    Arc<dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = u64> + Send>> + Send + Sync>;

fn user_catalog(policy: HostCatalogPolicy, bundled_skills: Option<PathBuf>) -> UserCatalog {
    Arc::new(move || {
        let bundled = bundled_skills.clone();
        Box::pin(async move { skills_fingerprint(Path::new(""), policy, bundled.as_deref()).await })
    })
}

/// Holds watchers for all skills directories (user-tier + project-tier).
/// Dropping this tears down all watchers.
///
/// The four user tiers keep a [`RootWatch`] each — they are shared once per
/// daemon, so they do not scale with the workspace count. The four project
/// tiers per workspace no longer own streams at all: they ride the shared
/// workspace-root stream via [`watch_tiers`].
pub(crate) struct SkillsWatcher {
    hub: Arc<SharedWatchHub>,
    _user_watchers: Vec<RootWatch>,
    workspace_watchers: Mutex<HashMap<WorkspaceId, TierWatch>>,
    raw_tx: mpsc::UnboundedSender<SkillsMsg>,
    task: JoinHandle<()>,
}

impl Drop for SkillsWatcher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl SkillsWatcher {
    pub(super) async fn shutdown(mut self) {
        let _ = self.raw_tx.send(SkillsMsg::Stop);
        let _ = (&mut self.task).await;
    }

    /// Start watching skills directories for all workspaces.
    /// `workspaces` is a list of (`workspace_id`, `workspace_path`) pairs.
    /// Under [`HostCatalogPolicy::TenantIsolated`] (cloud tenants and
    /// self-hosted orchestrators), no skill is read from the daemon process's
    /// `$HOME` user tiers or plugin folder ([`crate::skills::for_catalog`]), so
    /// its watcher neither watches them nor counts them in a change.
    pub(super) fn start(
        hub: &Arc<SharedWatchHub>,
        bus: EventBus,
        workspaces: Vec<(WorkspaceId, PathBuf)>,
        policy: HostCatalogPolicy,
        bundled_skills: Option<PathBuf>,
    ) -> Self {
        let catalog = user_catalog(policy, bundled_skills.clone());
        Self::start_with(hub, bus, workspaces, catalog, policy, bundled_skills)
    }

    fn start_with(
        hub: &Arc<SharedWatchHub>,
        bus: EventBus,
        workspaces: Vec<(WorkspaceId, PathBuf)>,
        user_catalog: UserCatalog,
        policy: HostCatalogPolicy,
        bundled_skills: Option<PathBuf>,
    ) -> Self {
        let (raw_tx, raw_rx) = mpsc::unbounded_channel::<SkillsMsg>();

        // Start user-tier watchers (affect all workspaces)
        let mut user_watchers = Vec::new();
        let user_roots = get_user_skill_roots(policy);
        for root in user_roots {
            user_watchers.push(watch_directory(hub, root, None, raw_tx.clone()));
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
            raw_rx,
            Arc::clone(hub),
            raw_tx.clone(),
            user_catalog,
            policy,
            bundled_skills,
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
    /// path first so events from the new watches (including the promotion
    /// catch-up for tier roots created later) are attributable, then the
    /// project-tier roots are watched. Re-registering replaces the watches.
    pub(crate) fn add_workspace(&self, workspace_id: WorkspaceId, workspace_path: &Path) {
        let _ = self.raw_tx.send(SkillsMsg::Add(
            workspace_id.clone(),
            workspace_path.to_path_buf(),
        ));
        let watch = start_project_watch(&self.hub, &workspace_id, workspace_path, &self.raw_tx);
        if let Ok(mut map) = self.workspace_watchers.lock() {
            map.insert(workspace_id, watch);
        }
    }

    /// Await the user-tier root watches and every project-tier shared watch
    /// actually being live. Both registrations are deferred off the caller's
    /// thread (monorepo#1572) — subscribing to the shared stream is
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

    /// Deregister a workspace at runtime (#611): tear down its project-tier
    /// watches and drop any pending flush so it stops emitting.
    pub(crate) fn remove_workspace(&self, workspace_id: &WorkspaceId) {
        if let Ok(mut map) = self.workspace_watchers.lock() {
            map.remove(workspace_id);
        }
        let _ = self.raw_tx.send(SkillsMsg::Remove(workspace_id.clone()));
    }

    /// Suspend a workspace (archive): tear down its project-tier watches like
    /// [`Self::remove_workspace`], but first snapshot the skill set into a
    /// PRIVATE fingerprint. The shared `DISCOVERY_CACHE` cannot serve as the
    /// baseline here: every `load_skills_payload` caller refreshes it, and
    /// `unarchive_workspace` kicks agent queue drains (whose prompt build
    /// calls `discover_skills_for_prompt`) before publishing the delta,
    /// so the cache can absorb an archive-window edit before the resume flush
    /// runs and silently swallow the catch-up event.
    pub(crate) fn pause_workspace(&self, workspace_id: &WorkspaceId) {
        if let Ok(mut map) = self.workspace_watchers.lock() {
            map.remove(workspace_id);
        }
        let _ = self.raw_tx.send(SkillsMsg::Pause(workspace_id.clone()));
    }

    /// Test-only barrier: resolves once the debounce loop has fully processed
    /// every message sent before this call (the raw channel is FIFO). Lets
    /// tests wait deterministically for e.g. a `Pause` fingerprint snapshot
    /// instead of sleeping, which loses under full-suite load (monorepo#1841).
    #[cfg(test)]
    async fn barrier(&self) {
        let (ack_tx, mut ack_rx) = mpsc::unbounded_channel();
        let _ = self.raw_tx.send(SkillsMsg::Barrier(ack_tx));
        tokio::time::timeout(crate::events::LIVENESS, ack_rx.recv())
            .await
            .expect("skills debounce loop did not ack barrier within LIVENESS")
            .expect("skills debounce loop dropped before acking barrier");
    }

    /// Resume a suspended workspace (unarchive): re-watch the project tier and
    /// schedule one catch-up flush compared against the fingerprint retained
    /// by [`Self::pause_workspace`], so an unchanged tree emits nothing and an
    /// edit made while suspended emits exactly once.
    pub(crate) fn resume_workspace(&self, workspace_id: WorkspaceId, workspace_path: &Path) {
        let _ = self.raw_tx.send(SkillsMsg::Resume(
            workspace_id.clone(),
            workspace_path.to_path_buf(),
        ));
        let watch = start_project_watch(&self.hub, &workspace_id, workspace_path, &self.raw_tx);
        if let Ok(mut map) = self.workspace_watchers.lock() {
            map.insert(workspace_id, watch);
        }
    }
}

/// Watch all four project-tier skill roots of one workspace over the shared
/// workspace-root stream — one subscription, no streams of its own (previously
/// four [`RootWatch`]es, each its own stream even when the tier was missing).
fn start_project_watch(
    hub: &Arc<SharedWatchHub>,
    workspace_id: &WorkspaceId,
    workspace_path: &Path,
    raw_tx: &mpsc::UnboundedSender<SkillsMsg>,
) -> TierWatch {
    let ws_id = workspace_id.clone();
    let tx = raw_tx.clone();
    watch_tiers(
        hub,
        workspace_path,
        PROJECT_SKILL_TIERS,
        is_skill_md,
        move || {
            let _ = tx.send(SkillsMsg::Change(Some(ws_id.clone())));
        },
    )
}

/// Linked targets are scoped to workspace lifetime, like the ordinary tiers.
struct LinkedSkillWatches {
    watches: ScopedLinkedWatches,
}

impl LinkedSkillWatches {
    async fn refresh_user(&mut self, policy: HostCatalogPolicy, bundled_skills: Option<&Path>) {
        let directories =
            crate::skills::linked_skill_watch_directories("", policy, bundled_skills).await;
        self.watches.sync_user(directories);
    }

    async fn refresh(
        &mut self,
        id: &WorkspaceId,
        path: &Path,
        policy: HostCatalogPolicy,
        bundled_skills: Option<&Path>,
    ) {
        let directories = crate::skills::linked_skill_watch_directories(
            &path.to_string_lossy(),
            policy,
            bundled_skills,
        )
        .await;
        self.watches.sync_project(id.clone(), directories);
    }
}

/// Message into the debounce loop: a raw filesystem change, or a runtime
/// (de)registration of a workspace (#611).
#[derive(Debug, Clone)]
enum SkillsMsg {
    Stop,
    /// Raw change from a root watch; `None` = user tier (all workspaces).
    Change(Option<WorkspaceId>),
    /// Workspace registered after start.
    Add(WorkspaceId, PathBuf),
    /// Workspace deregistered; its pending flush is dropped.
    Remove(WorkspaceId),
    /// Workspace suspended (archive): stops emitting like `Remove`, but the
    /// skill set is fingerprinted first so the later `Resume` catch-up has a
    /// baseline that the shared discovery cache cannot invalidate.
    Pause(WorkspaceId),
    /// Workspace re-registered after a suspension (unarchive): like `Add`,
    /// plus a due-now flush so changes missed while suspended are picked up.
    Resume(WorkspaceId, PathBuf),
    /// Test-only sync point: acked once all earlier messages are processed.
    #[cfg(test)]
    Barrier(mpsc::UnboundedSender<()>),
}

/// Fingerprint the resolved skill set for a workspace: a hash of the
/// serialized [`crate::skills::SkillMetadata`] list, including descriptions
/// and locations. Body-only edits do not change the discovery catalog.
async fn skills_fingerprint(
    workspace_path: &Path,
    policy: HostCatalogPolicy,
    bundled_skills: Option<&Path>,
) -> u64 {
    let skills = crate::skills::discover_skills_for_catalog(
        &workspace_path.to_string_lossy(),
        policy,
        bundled_skills,
    )
    .await;
    fingerprint_of(&skills)
}

fn fingerprint_of(skills: &[crate::skills::SkillMetadata]) -> u64 {
    let rendered = serde_json::to_string(&skills).unwrap_or_default();
    let mut hasher = DefaultHasher::new();
    rendered.hash(&mut hasher);
    hasher.finish()
}

/// Watch a single root, forwarding `SKILL.md` and directory-level events.
/// Missing roots are handled by [`watch_root`]: a non-recursive watch on the
/// nearest existing ancestor is promoted to a recursive watch on the root
/// once it appears.
fn watch_directory(
    hub: &Arc<SharedWatchHub>,
    root: PathBuf,
    workspace_id: Option<WorkspaceId>,
    tx: mpsc::UnboundedSender<SkillsMsg>,
) -> RootWatch {
    watch_root(hub, root, is_skill_md, move || {
        let _ = tx.send(SkillsMsg::Change(workspace_id.clone()));
    })
}

fn is_skill_md(path: &Path) -> bool {
    path.file_name().and_then(|n| n.to_str()) == Some("SKILL.md")
        || path
            .symlink_metadata()
            .is_ok_and(|metadata| metadata.is_symlink())
}

fn get_user_skill_roots(policy: HostCatalogPolicy) -> Vec<PathBuf> {
    let mut roots = Vec::new();
    if policy.is_isolated() {
        return roots;
    }
    if let Some(home) = home_dir() {
        roots.push(home.join(".agents").join("skills"));
        roots.push(crate::skills::claude_config_dir(&home).join("skills"));
        roots.push(home.join(".intent").join("skills"));
        roots.push(home.join(".augment").join("skills"));
        roots.push(home.join(".intent").join("plugins"));
    } else if let Some(config) =
        std::env::var_os("CLAUDE_CONFIG_DIR").filter(|path| !path.is_empty())
    {
        roots.push(PathBuf::from(config).join("skills"));
    }
    roots
}

/// Project-tier skill roots, relative to the workspace root.
pub(super) const PROJECT_SKILL_TIERS: &[&str] = &[
    ".agents/skills",
    ".claude/skills",
    ".intent/skills",
    ".augment/skills",
];

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
}

/// Debounce loop that coalesces rapid skill file changes per workspace.
/// `Add`/`Remove` messages keep the workspace map in step with runtime
/// (de)registrations (#611).
#[expect(clippy::too_many_arguments)]
async fn debounce_loop(
    bus: EventBus,
    workspaces: Vec<(WorkspaceId, PathBuf)>,
    mut raw_rx: mpsc::UnboundedReceiver<SkillsMsg>,
    hub: Arc<SharedWatchHub>,
    tx: mpsc::UnboundedSender<SkillsMsg>,
    user_catalog: UserCatalog,
    policy: HostCatalogPolicy,
    bundled_skills: Option<PathBuf>,
) {
    let bundled = bundled_skills.as_deref();
    let mut pending: HashMap<WorkspaceId, tokio::time::Instant> = HashMap::new();
    let mut workspace_paths: HashMap<WorkspaceId, PathBuf> = workspaces.into_iter().collect();
    // Private metadata baselines survive ordinary RPC cache refreshes and
    // archive/resume. A reader must not swallow the next change notification.
    let mut suspend_baselines: HashMap<WorkspaceId, u64> = HashMap::new();
    let mut linked = LinkedSkillWatches {
        watches: ScopedLinkedWatches::new(hub, move |scope| {
            let _ = tx.send(SkillsMsg::Change(scope));
        }),
    };
    if !policy.is_isolated() {
        linked.refresh_user(policy, bundled).await;
    }
    let mut user_baseline = if policy.is_isolated() {
        0
    } else {
        user_catalog().await
    };
    let mut user_deadline: Option<tokio::time::Instant> = None;
    for (id, path) in &workspace_paths {
        linked.refresh(id, path, policy, bundled).await;
    }

    loop {
        let next_deadline = pending.values().copied().chain(user_deadline).min();

        tokio::select! {
            maybe = raw_rx.recv() => match maybe {
                Some(SkillsMsg::Stop) => raw_rx.close(),
                Some(SkillsMsg::Change(workspace_id)) => {
                    let deadline = tokio::time::Instant::now() + DEBOUNCE;
                    match workspace_id {
                        // User-tier change: every workspace cache goes stale, but
                        // the workspaces are rescanned only if the user-tier
                        // catalog changed (checked once when the window closes).
                        None => {
                            crate::skills::invalidate_skills_cache(Path::new(""));
                            user_deadline.get_or_insert(deadline);
                            for path in workspace_paths.values() {
                                crate::skills::invalidate_skills_cache(path);
                            }
                        }
                        // Project-tier change: affects specific workspace
                        Some(ws_id) => {
                            if let Some(path) = workspace_paths.get(&ws_id) {
                                crate::skills::invalidate_skills_cache(path);
                                pending.entry(ws_id).or_insert(deadline);
                            }
                        }
                    }
                }
                Some(SkillsMsg::Add(ws_id, path)) => {
                    suspend_baselines.remove(&ws_id);
                    linked.refresh(&ws_id, &path, policy, bundled).await;
                    workspace_paths.insert(ws_id, path);
                }
                Some(SkillsMsg::Remove(ws_id)) => {
                    linked.watches.remove(&ws_id);
                    workspace_paths.remove(&ws_id);
                    suspend_baselines.remove(&ws_id);
                    pending.remove(&ws_id);
                }
                Some(SkillsMsg::Pause(ws_id)) => {
                    linked.watches.remove(&ws_id);
                    if let Some(path) = workspace_paths.get(&ws_id) {
                        suspend_baselines.insert(ws_id.clone(), skills_fingerprint(path, policy, bundled).await);
                    }
                    workspace_paths.remove(&ws_id);
                    pending.remove(&ws_id);
                }
                Some(SkillsMsg::Resume(ws_id, path)) => {
                    linked.refresh(&ws_id, &path, policy, bundled).await;
                    workspace_paths.insert(ws_id.clone(), path);
                    // Catch-up: flush after the normal debounce so the
                    // re-registered watches' own events coalesce into it.
                    pending.insert(ws_id, tokio::time::Instant::now() + DEBOUNCE);
                }
                #[cfg(test)]
                Some(SkillsMsg::Barrier(ack)) => {
                    let _ = ack.send(());
                }
                None => {
                    // All senders dropped: flush and exit
                    flush_all(&bus, &workspace_paths, &mut suspend_baselines, &mut pending, &mut linked, policy, bundled).await;
                    return;
                }
            },
            () = sleep_until(next_deadline), if next_deadline.is_some() => {
                if user_deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) {
                    user_deadline = None;
                    if !policy.is_isolated() {
                        linked.refresh_user(policy, bundled).await;
                        // Past the scan bounds a workspace's merged scan can
                        // truncate differently from this user-only one, so a
                        // change hidden here may still shift its catalog. Its
                        // cache was invalidated on the change; only the event is skipped.
                        let fingerprint = user_catalog().await;
                        if fingerprint != user_baseline {
                            user_baseline = fingerprint;
                            let now = tokio::time::Instant::now();
                            for ws_id in workspace_paths.keys() {
                                pending.insert(ws_id.clone(), now);
                            }
                        }
                    }
                }
                flush_due(&bus, &workspace_paths, &mut suspend_baselines, &mut pending, &mut linked, policy, bundled).await;
            }
        }
    }
}

async fn flush_due(
    bus: &EventBus,
    workspace_paths: &HashMap<WorkspaceId, PathBuf>,
    suspend_baselines: &mut HashMap<WorkspaceId, u64>,
    pending: &mut HashMap<WorkspaceId, tokio::time::Instant>,
    linked: &mut LinkedSkillWatches,
    policy: HostCatalogPolicy,
    bundled_skills: Option<&Path>,
) {
    let now = tokio::time::Instant::now();
    let due: Vec<WorkspaceId> = pending
        .iter()
        .filter(|(_, &deadline)| deadline <= now)
        .map(|(ws_id, _)| ws_id.clone())
        .collect();

    for ws_id in due {
        pending.remove(&ws_id);
        if let Some(path) = workspace_paths.get(&ws_id) {
            linked.refresh(&ws_id, path, policy, bundled_skills).await;
            let baseline = suspend_baselines.get(&ws_id).copied();
            let fingerprint =
                emit_skills_changed(bus, &ws_id, path, baseline, policy, bundled_skills).await;
            suspend_baselines.insert(ws_id, fingerprint);
        }
    }
}

async fn flush_all(
    bus: &EventBus,
    workspace_paths: &HashMap<WorkspaceId, PathBuf>,
    suspend_baselines: &mut HashMap<WorkspaceId, u64>,
    pending: &mut HashMap<WorkspaceId, tokio::time::Instant>,
    linked: &mut LinkedSkillWatches,
    policy: HostCatalogPolicy,
    bundled_skills: Option<&Path>,
) {
    for (ws_id, _) in pending.drain() {
        if let Some(path) = workspace_paths.get(&ws_id) {
            linked.refresh(&ws_id, path, policy, bundled_skills).await;
            let baseline = suspend_baselines.get(&ws_id).copied();
            let fingerprint =
                emit_skills_changed(bus, &ws_id, path, baseline, policy, bundled_skills).await;
            suspend_baselines.insert(ws_id, fingerprint);
        }
    }
}

/// Compare against the watcher's private metadata baseline, including across
/// archive/resume, so an intervening skill.list cannot consume a notification.
async fn emit_skills_changed(
    bus: &EventBus,
    workspace_id: &WorkspaceId,
    workspace_path: &Path,
    suspend_baseline: Option<u64>,
    policy: HostCatalogPolicy,
    bundled_skills: Option<&Path>,
) -> u64 {
    // Re-run discovery to check if the skill set actually changed
    let (skills, _) = crate::skills::check_skills_changed(
        &workspace_path.to_string_lossy(),
        policy,
        bundled_skills,
    )
    .await;
    let fingerprint = fingerprint_of(&skills);
    let changed = match suspend_baseline {
        Some(baseline) => fingerprint != baseline,
        None => !skills.is_empty(),
    };

    if changed {
        let event = NewEvent {
            workspace_id: workspace_id.clone(),
            timestamp: now_iso(),
            event_type: SKILLS_CHANGED.to_string(),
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
    fingerprint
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

    /// Self-cleaning temp directory (workspace root).
    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "intentd-skills-watch-{tag}-{}",
                uuid::Uuid::new_v4()
            ));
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
                .join(format!("intentd-skills-watch-{}.db", uuid::Uuid::new_v4()));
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

    /// Drain `skills:changed` events from the subscription. Waits up to the
    /// full `deadline` for the FIRST matching event; once at least one has
    /// been collected, applies the `quiet` coalescing window (stop after
    /// `quiet` elapses with no new batch, or when `deadline` passes).
    async fn drain_skills_events(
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
                        if ev.event_type == SKILLS_CHANGED {
                            events.push(ev);
                        }
                    }
                }
                _ => break,
            }
        }
        events
    }

    fn skill_md(name: &str) -> String {
        format!("---\nname: {name}\ndescription: d\n---\n\nbody")
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn workspace_added_after_start_gains_watching_and_removal_stops_it() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let ws = TempDir::new("dyn-ws");
        let ws_id = WorkspaceId::from("ws-skills-dyn");

        // Start with NO workspaces; register at runtime (#611). Warm-ups widened
        // 250ms -> 500ms so the runtime registration + its OS watch establish
        // before the SKILL.md is created, which under nextest's oversubscribed
        // parallelism a 250ms warm-up can lose.
        let watcher = SkillsWatcher::start(
            &SharedWatchHub::new(),
            bus.clone(),
            vec![],
            HostCatalogPolicy::HostLocal,
            None,
        );
        watcher.wait_established(LIVENESS).await;
        tokio::time::sleep(Duration::from_millis(500)).await;

        watcher.add_workspace(ws_id.clone(), &ws.path.clone());
        watcher.wait_established(LIVENESS).await;
        tokio::time::sleep(Duration::from_millis(500)).await;

        // A project-tier SKILL.md created after registration emits for the
        // new workspace.
        let skill_dir = ws.path.join(".intent").join("skills").join("dyn-skill");
        std::fs::create_dir_all(&skill_dir).expect("mk skill dir");
        std::fs::write(skill_dir.join("SKILL.md"), skill_md("dyn-skill")).expect("write skill");

        // The drain waits up to `LIVENESS` for the first event (monorepo#1630),
        // with a generous quiet window to absorb fsevents detection +
        // forward-task latency under load. The negative-assertion drain below
        // stays tight — it asserts absence.
        let events = drain_skills_events(&mut sub, Duration::from_secs(8), LIVENESS).await;
        assert!(
            events.iter().any(|e| e.workspace_id == ws_id),
            "change after runtime registration must emit for the workspace, got {events:?}"
        );

        // Deregister: further project-tier changes no longer emit.
        watcher.remove_workspace(&ws_id);
        tokio::time::sleep(Duration::from_millis(250)).await;

        let late_dir = ws.path.join(".intent").join("skills").join("late-skill");
        std::fs::create_dir_all(&late_dir).expect("mk late skill dir");
        std::fs::write(late_dir.join("SKILL.md"), skill_md("late-skill"))
            .expect("write skill after removal");

        let events = drain_skills_events(
            &mut sub,
            Duration::from_millis(1500),
            Duration::from_secs(3),
        )
        .await;
        assert!(
            events.iter().all(|e| e.workspace_id != ws_id),
            "deregistered workspace must stop emitting, got {events:?}"
        );
    }

    /// `wait_established` covers the project tiers, not only the user tiers:
    /// when a workspace root's own `watch()` fails (the group's watcher live,
    /// so nothing will retry it), the wait fails naming that root. It used to
    /// await the user tiers alone and return, so a test went on to write
    /// project-tier files nothing watched (intent-hq/intent#4852).
    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn wait_established_fails_on_a_dead_project_tier_watch() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, _sub) = bus_and_sub().await;
        let base = TempDir::new("dead-tier");
        let ws_path = base.path.join("faulty-ws");
        std::fs::create_dir_all(&ws_path).expect("mk ws");
        let hub = SharedWatchHub::with_watch_fault(&super::super::shared_watch::WatchFault::nth(
            "faulty-ws",
            1,
        ));

        let watcher = Arc::new(SkillsWatcher::start(
            &hub,
            bus,
            vec![(WorkspaceId::from("ws-skills-dead"), ws_path)],
            HostCatalogPolicy::HostLocal,
            None,
        ));
        let waiter = Arc::clone(&watcher);
        let panic = tokio::spawn(async move { waiter.wait_established(LIVENESS).await })
            .await
            .expect_err("wait_established must not return with a dead project-tier watch");
        let message = panic
            .into_panic()
            .downcast::<String>()
            .map(|m| *m)
            .expect("assert! panics with a formatted String");
        assert!(
            message.starts_with("shared watch registration failed for ")
                && message.contains("faulty-ws")
                && message.contains("injected watch failure"),
            "the panic must name the dead project-tier root and its cause: {message}"
        );
    }

    /// A user-tier change rescans the workspaces only when the user-tier
    /// catalog changed. Every user-tier event (a body edit, a touch) used to
    /// rescan every workspace's full catalog, user tiers included, so one
    /// edit to the shared folder cost one scan per workspace.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn user_tier_change_rescans_workspaces_only_when_the_user_catalog_changes() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, _sub) = bus_and_sub().await;
        let ws1 = TempDir::new("user-fan-1");
        let ws2 = TempDir::new("user-fan-2");
        for (ws, name) in [(&ws1, "fan-one"), (&ws2, "fan-two")] {
            let dir = ws.path.join(".intent/skills").join(name);
            std::fs::create_dir_all(&dir).expect("mk skill dir");
            std::fs::write(dir.join("SKILL.md"), skill_md(name)).expect("seed skill");
        }

        let user_version = Arc::new(AtomicU64::new(0));
        let catalog_reads = Arc::new(AtomicU64::new(0));
        let (version, reads) = (Arc::clone(&user_version), Arc::clone(&catalog_reads));
        let catalog: UserCatalog = Arc::new(move || {
            reads.fetch_add(1, Ordering::SeqCst);
            let value = version.load(Ordering::SeqCst);
            Box::pin(async move { value })
        });
        let watcher = SkillsWatcher::start_with(
            &SharedWatchHub::new(),
            bus,
            vec![
                (WorkspaceId::from("ws-user-fan-1"), ws1.path.clone()),
                (WorkspaceId::from("ws-user-fan-2"), ws2.path.clone()),
            ],
            catalog,
            HostCatalogPolicy::HostLocal,
            None,
        );
        watcher.wait_established(LIVENESS).await;
        tokio::time::sleep(DEBOUNCE * 2).await;
        watcher.barrier().await;
        let scans = || [&ws1, &ws2].map(|ws| crate::skills::scan_count(&ws.path));
        let before = scans();
        let reads_before = catalog_reads.load(Ordering::SeqCst);

        for _ in 0..3 {
            let _ = watcher.raw_tx.send(SkillsMsg::Change(None));
        }
        // The catalog is read when the user window closes, and any fan-out
        // flush runs in that same loop turn, so the barrier after it sees it.
        let deadline = Instant::now() + LIVENESS;
        while catalog_reads.load(Ordering::SeqCst) == reads_before {
            assert!(Instant::now() < deadline, "the user window never closed");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        watcher.barrier().await;
        assert_eq!(
            scans(),
            before,
            "an unchanged user-tier catalog must not rescan any workspace"
        );

        user_version.store(1, Ordering::SeqCst);
        let _ = watcher.raw_tx.send(SkillsMsg::Change(None));
        let deadline = Instant::now() + LIVENESS;
        while scans().iter().zip(before).any(|(now, was)| *now <= was) {
            assert!(
                Instant::now() < deadline,
                "a changed user-tier catalog must rescan every workspace: {:?} -> {:?}",
                before,
                scans()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn resume_catch_up_survives_a_discovery_cache_refresh_while_suspended() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let ws = TempDir::new("pause-ws");
        let ws_id = WorkspaceId::from("ws-skills-pause");
        let skill_dir = ws.path.join(".intent").join("skills").join("seed-skill");
        std::fs::create_dir_all(&skill_dir).expect("mk skill dir");
        std::fs::write(skill_dir.join("SKILL.md"), skill_md("seed-skill")).expect("seed skill");

        let watcher = SkillsWatcher::start(
            &SharedWatchHub::new(),
            bus.clone(),
            vec![(ws_id.clone(), ws.path.clone())],
            HostCatalogPolicy::HostLocal,
            None,
        );
        tokio::time::sleep(Duration::from_millis(500)).await;

        // Suspend, then add a skill and let an unrelated reader refresh the
        // shared DISCOVERY_CACHE — exactly what `unarchive_workspace`'s queue
        // drain does before the delta is published. The retained fingerprint,
        // not the cache, must be what the resume flush compares against.
        // The barrier (not a sleep) guarantees the pause fingerprint has been
        // snapshotted BEFORE the edit below, so the baseline cannot absorb it
        // when the debounce loop lags under full-suite load (monorepo#1841).
        watcher.pause_workspace(&ws_id);
        watcher.barrier().await;

        let added = ws.path.join(".intent").join("skills").join("added-skill");
        std::fs::create_dir_all(&added).expect("mk added skill dir");
        std::fs::write(added.join("SKILL.md"), skill_md("added-skill")).expect("write skill");
        crate::skills::discover_skills(&ws.path.to_string_lossy()).await;

        watcher.resume_workspace(ws_id.clone(), &ws.path.clone());
        let events = drain_skills_events(&mut sub, Duration::from_secs(2), LIVENESS).await;
        assert!(
            events.iter().any(|e| e.workspace_id == ws_id),
            "resume must emit for an edit made while suspended even though the cache was refreshed, got {events:?}"
        );
    }

    #[tokio::test]
    async fn cloud_tenant_skips_user_catalog_and_linked_host_watches() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let (_db, bus, _sub) = bus_and_sub().await;
        let hub = SharedWatchHub::new();
        let health = crate::events::WatchHealth::default();
        health.attach(&hub);
        let catalog_reads = Arc::new(AtomicU64::new(0));
        let reads = Arc::clone(&catalog_reads);
        let catalog: UserCatalog = Arc::new(move || {
            let reads = Arc::clone(&reads);
            Box::pin(async move {
                reads.fetch_add(1, Ordering::SeqCst);
                1
            })
        });

        let watcher = SkillsWatcher::start_with(
            &hub,
            bus,
            Vec::new(),
            catalog,
            HostCatalogPolicy::TenantIsolated,
            None,
        );
        watcher.barrier().await;
        assert_eq!(
            catalog_reads.load(Ordering::SeqCst),
            0,
            "cloud tenant must not scan host user-tier skills catalog"
        );
        let snap = health.snapshot().expect("watch health attached");
        assert_eq!(
            snap.total_roots, 0,
            "cloud tenant must not register host user-tier or linked skill watches: {snap:?}"
        );
        assert_eq!(
            snap.active_streams, 0,
            "cloud tenant must not open OS inotify streams: {snap:?}"
        );
        watcher.shutdown().await;
    }
}
