//! Dynamic watcher registration on workspace lifecycle (#611).
//!
//! [`WatcherRegistry`] is the single registration path for all three watcher
//! families: per-workspace [`FileWatcher`]s, the [`SkillsWatcher`], and the
//! [`SpecialistsWatcher`]. At start it subscribes to the event bus first,
//! then seeds the watchers from the current workspace snapshot (boot-time
//! behavior unchanged) and follows the live set from the subscription:
//! `workspace:created`/`workspace:opened` register the
//! workspace's watch roots at runtime, `workspace:deleted`/`workspace:closed`
//! tear them down. Each watcher keeps its own debounce/fingerprint semantics;
//! the registry only routes lifecycle transitions.
//!
//! `workspace:created` registration is DEFERRED until the create flow's setup
//! stage finishes: the pending root is held until `workspace:setup:completed`
//! arrives for the workspace, and only then do the file watcher, git-metadata
//! watcher, and skills/specialists registrations start. No watcher exists
//! during the setup window, so setup-script churn is naturally dropped — never
//! published, never persisted (no buffering). Creates without a setup script
//! publish `completed { ranScript: false }` immediately, so their deferral is
//! just the event round-trip. A backstop starts the watchers anyway (with a
//! WARN) if no completion is observed within [`SETUP_COMPLETION_BACKSTOP`] —
//! a setup script running longer than that emits its remaining churn.
//! Boot-time seeding and `workspace:opened` start immediately as before.
//!
//! Archive/unarchive is a fifth transition. §6.5 has no `workspace:archived`,
//! so `archive_workspace`/`unarchive_workspace` publish `workspace:updated`
//! with an `archived` boolean in the delta; the registry subscribes to that
//! event and treats `archived: true` as a suspend (all watch roots torn down —
//! otherwise every archived workspace leaks its `FSEvents` streams until daemon
//! restart) and `archived: false` as a resume. Resume additionally runs a
//! catch-up so derived state changed while unwatched is not silently lost: a
//! `GitStatusRefresher::trigger` plus the skills/specialists rescan (both
//! fingerprint-checked, so an untouched tree emits nothing).
//!
//! Missing checkouts (intent-hq/intent#7183) are a sixth transition, detected
//! by polling rather than by an event: a workspace whose root folder was
//! deleted or unmounted outside Intent. Boot and runtime registration track
//! such a root as *missing* instead of silently skipping it, and a presence
//! probe every [`CHECKOUT_PROBE_INTERVAL`] stats each watched and missing
//! root. A watched root that has vanished has its watches stopped, which also
//! releases its shared common-dir watch so activity in the source repository
//! stops re-triggering refreshes. A missing root that reappears is re-armed
//! like an unarchive, catch-up included. Transitions are logged once through
//! the shared [`WorktreePresence`] map.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use intent_core::events::{
    WORKSPACE_CLOSED, WORKSPACE_CREATED, WORKSPACE_DELETED, WORKSPACE_OPENED,
    WORKSPACE_SETUP_COMPLETED, WORKSPACE_UPDATED,
};
use intent_core::{Event, WorkspaceApi, WorkspaceId};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::bus::EventBus;
use super::filter::SubscriptionFilter;
use super::git_metadata_watcher::{GitCommonDirWatches, GitMetadataWatcher};
use super::git_status_refresher::GitStatusRefresher;
use super::shared_watch::{SharedWatchHub, WatchHealth};
use super::skills_watcher::SkillsWatcher;
use super::specialists_watcher::SpecialistsWatcher;
use super::watcher::FileWatcher;
use crate::worktree_presence::WorktreePresence;

/// How long a created workspace's deferred watcher start waits for
/// `workspace:setup:completed` before starting anyway (with a WARN). Bounds
/// the deferral when the completion is never observed (missed event, daemon
/// race, hung script) so file events are never silenced indefinitely.
const SETUP_COMPLETION_BACKSTOP: Duration = Duration::from_secs(60);

/// How often the registry stats every watched and missing workspace root to
/// detect a checkout deleted, unmounted, or restored outside Intent
/// (intent-hq/intent#7183). One `stat` per root per tick.
const CHECKOUT_PROBE_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// A created workspace whose watcher start is deferred until its setup stage
/// completes: the root resolved from the `workspace:created` payload plus the
/// backstop deadline.
struct PendingSetup {
    path: PathBuf,
    deadline: Instant,
}

/// Coordinates the watcher families against the live workspace set.
/// Dropping the registry tears down the lifecycle task and every watcher it
/// owns (clean shutdown, matching the previous boot-time handles).
pub struct WatcherRegistry {
    task: JoinHandle<()>,
    stopping: tokio::sync::watch::Sender<bool>,
    /// Retained only so tests can await watch establishment; the lifecycle task
    /// owns the hub for production purposes.
    #[cfg(test)]
    hub: Arc<SharedWatchHub>,
    /// Retained only so tests can assert the shared common-dir refcount; the
    /// lifecycle task owns the registry for production purposes.
    #[cfg(test)]
    git_common: Arc<GitCommonDirWatches>,
}

impl Drop for WatcherRegistry {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl WatcherRegistry {
    /// Stop lifecycle admission and join all pending filesystem publishers.
    pub async fn shutdown(mut self) {
        self.stopping.send_replace(true);
        let _ = (&mut self.task).await;
    }

    /// Seed watchers for every current non-archived workspace with an existing
    /// on-disk root, then follow workspace lifecycle events on `bus`.
    /// `services` resolves paths for lifecycle events whose payload does not
    /// carry the workspace row (e.g. `workspace:opened`). `refresher` receives
    /// the `.git` metadata detections (external git operations, monorepo#1397).
    pub async fn start(
        bus: EventBus,
        services: Arc<dyn WorkspaceApi>,
        refresher: Arc<GitStatusRefresher>,
    ) -> Self {
        Self::start_with_health(
            &SharedWatchHub::new(),
            bus,
            services,
            refresher,
            &WatchHealth::default(),
            WorktreePresence::default(),
        )
        .await
    }

    /// [`Self::start`] over a caller-provided `hub` that additionally attaches
    /// `health` to it, so `system.status` can render live watch coverage
    /// (intent-hq/intent#3708). The composition root creates both before this
    /// backgrounded start runs — the hub so the `config.toml` watcher can share
    /// its stream (intent-hq/intent#4953), the health handle so `DaemonControl`
    /// can hold it; until attachment the handle snapshots `None` (rendered as
    /// an absent field). `presence` is the daemon's shared missing-checkout
    /// map (`Services::worktree_presence`), so the probe's transition logs
    /// and the auto-commit gate agree.
    pub async fn start_with_health(
        hub: &Arc<SharedWatchHub>,
        bus: EventBus,
        services: Arc<dyn WorkspaceApi>,
        refresher: Arc<GitStatusRefresher>,
        health: &WatchHealth,
        presence: WorktreePresence,
    ) -> Self {
        Self::start_with_timings(
            hub,
            bus,
            services,
            refresher,
            health,
            presence,
            SETUP_COMPLETION_BACKSTOP,
            CHECKOUT_PROBE_INTERVAL,
        )
        .await
    }

    /// [`Self::start`] with an explicit setup-completion backstop and
    /// checkout probe interval, so tests can exercise both without waiting
    /// out the production windows.
    #[expect(clippy::too_many_arguments)]
    async fn start_with_timings(
        hub: &Arc<SharedWatchHub>,
        bus: EventBus,
        services: Arc<dyn WorkspaceApi>,
        refresher: Arc<GitStatusRefresher>,
        health: &WatchHealth,
        presence: WorktreePresence,
        setup_backstop: Duration,
        probe_interval: Duration,
    ) -> Self {
        // Subscribe BEFORE taking the workspace snapshot: subscription
        // delivery is live-only, so a lifecycle event published between the
        // snapshot and the subscribe would never be observed. A workspace
        // seen by both the snapshot and a buffered `workspace:created` is
        // fine — insert/add_workspace are idempotent replacements.
        let sub = bus.subscribe(SubscriptionFilter {
            event_types: vec![
                WORKSPACE_CREATED.to_string(),
                WORKSPACE_OPENED.to_string(),
                WORKSPACE_DELETED.to_string(),
                WORKSPACE_CLOSED.to_string(),
                WORKSPACE_UPDATED.to_string(),
                WORKSPACE_SETUP_COMPLETED.to_string(),
            ],
            ..SubscriptionFilter::default()
        });

        // Roots missing at boot (deleted or unmounted outside Intent) are
        // tracked so the presence probe can arm them when they reappear
        // instead of being skipped until the next daemon restart.
        let mut initial: Vec<(WorkspaceId, PathBuf)> = Vec::new();
        let mut missing: HashMap<WorkspaceId, PathBuf> = HashMap::new();
        let mut plain: HashSet<WorkspaceId> = HashSet::new();
        match services
            .list_workspaces(intent_core::WorkspaceListFilter::ACTIVE)
            .await
        {
            Ok(list) => {
                for ws in list {
                    let Some(root) = ws.effective_path() else {
                        continue;
                    };
                    if ws.plain_folder {
                        plain.insert(ws.id.clone());
                    }
                    let path = PathBuf::from(root);
                    if ws.is_remote || ws.archived {
                        if path.is_dir() {
                            initial.push((ws.id, path));
                        }
                    } else if presence.observe_workspace(&ws, &path) {
                        initial.push((ws.id, path));
                    } else {
                        missing.insert(ws.id, path);
                    }
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "could not list workspaces for watching");
            }
        }
        let roots: HashMap<WorkspaceId, PathBuf> = initial.iter().cloned().collect();

        // All four families share the hub's streams, so the steady-state
        // FSEvents stream count follows the number of distinct parent
        // directories the workspace roots live under, not the workspace count
        // times the number of watch roots each one used to register.
        let hub = Arc::clone(hub);
        health.attach(&hub);
        tracing::info!(
            os_watch_limits = %super::shared_watch::os_watch_limits(),
            "watcher registry starting"
        );
        // Shared common-dir watches for linked-worktree workspaces: one watch
        // per repo, fanned out to every worktree workspace (monorepo#1663).
        let git_common = GitCommonDirWatches::new();

        let mut file_watchers: HashMap<WorkspaceId, FileWatcher> = HashMap::new();
        for (ws_id, path) in &initial {
            tracing::info!(workspace = %ws_id, path = %path.display(), "watching workspace files");
            file_watchers.insert(
                ws_id.clone(),
                FileWatcher::start(&hub, bus.clone(), ws_id.clone(), &path.clone()),
            );
        }
        tracing::info!(count = file_watchers.len(), "file watchers started");

        let mut git_watchers: HashMap<WorkspaceId, GitMetadataWatcher> = HashMap::new();
        for (ws_id, path) in initial.iter().filter(|(id, _)| !plain.contains(id)) {
            if let Some(w) = start_git_metadata_watch(
                &hub,
                &git_common,
                &refresher,
                &ws_id.clone(),
                &path.clone(),
                "",
            ) {
                git_watchers.insert(ws_id.clone(), w);
            }
        }
        tracing::info!(count = git_watchers.len(), "git metadata watchers started");

        let host_catalog = services.host_catalog_policy();
        let bundled_skills = services.bundled_skills_dir();
        let skills = SkillsWatcher::start(
            &hub,
            bus.clone(),
            initial.clone(),
            host_catalog,
            bundled_skills.clone(),
        );
        tracing::info!("skills watcher started");
        let specialists = SpecialistsWatcher::start(
            &hub,
            bus.clone(),
            initial,
            services.specialists_user_dir(),
            services.specialists_user_store(),
            host_catalog,
            bundled_skills,
        );
        tracing::info!("specialists watcher started");

        let (stopping, stopped) = tokio::sync::watch::channel(false);
        let task = intent_core::spawn_daemon(lifecycle_loop(
            Arc::clone(&hub),
            Arc::clone(&git_common),
            bus,
            services,
            refresher,
            sub,
            file_watchers,
            git_watchers,
            skills,
            specialists,
            setup_backstop,
            plain,
            Probe {
                presence,
                interval: probe_interval,
                roots,
                missing,
            },
            stopped,
        ));
        Self {
            task,
            stopping,
            #[cfg(test)]
            hub,
            #[cfg(test)]
            git_common,
        }
    }

    /// Await every requested shared watch being LIVE with the OS, riding out a
    /// creation retry and panicking on a dead watch or on `timeout` (see
    /// [`SharedWatchHub::wait_all_established`]). Registration is deferred off
    /// the caller's thread (monorepo#1572), so tests must wait for it before
    /// mutating a watched tree.
    /// `expect_roots` is the number of watched roots the caller expects to
    /// exist, so a wait issued before the registry has subscribed does not
    /// return immediately against an empty hub.
    #[cfg(test)]
    async fn wait_established(&self, expect_roots: usize, timeout: std::time::Duration) {
        self.hub.wait_all_established(expect_roots, timeout).await;
    }

    /// Registration state of one specific root — see
    /// [`SharedWatchHub::root_established`].
    #[cfg(test)]
    fn root_established(&self, root: &std::path::Path) -> Option<bool> {
        self.hub.root_established(root)
    }

    /// Human-readable registration state of one root, for wait diagnostics —
    /// see [`SharedWatchHub::root_registration_state`].
    #[cfg(test)]
    fn root_registration_state(&self, root: &std::path::Path) -> &'static str {
        self.hub.root_registration_state(root)
    }

    /// Which shared stream a root rides — the consolidation metric. See
    /// [`SharedWatchHub::stream_for_root`].
    #[cfg(test)]
    fn stream_for_root(&self, root: &std::path::Path) -> Option<std::path::PathBuf> {
        self.hub.stream_for_root(root)
    }

    /// Live shared common-dir watch count — the linked-worktree refcount
    /// metric.
    #[cfg(test)]
    fn common_dir_watch_count(&self) -> usize {
        self.git_common.watch_count()
    }
}

/// Start the `.git` metadata watch for one workspace, logging the outcome.
/// `None` covers the quiet non-git case.
fn start_git_metadata_watch(
    hub: &Arc<SharedWatchHub>,
    common_watches: &Arc<GitCommonDirWatches>,
    refresher: &Arc<GitStatusRefresher>,
    ws_id: &WorkspaceId,
    path: &Path,
    suffix: &str,
) -> Option<GitMetadataWatcher> {
    if let Some(w) = GitMetadataWatcher::start(
        hub,
        common_watches,
        Arc::clone(refresher),
        ws_id.clone(),
        &path.to_path_buf(),
    ) {
        tracing::info!(workspace = %ws_id, path = %path.display(), "watching workspace .git metadata{suffix}");
        refresher.trigger(ws_id.clone());
        Some(w)
    } else {
        tracing::debug!(workspace = %ws_id, path = %path.display(), "no .git directory; not watching git metadata");
        None
    }
}

/// Start (or replace) the file + `.git` metadata watches for one workspace.
/// `suffix` distinguishes the triggering transition in the logs. A
/// plain-folder workspace (in `plain`) gets the file watch only: it has no
/// git features, even if the folder holds a `.git` (§5.1).
#[expect(clippy::too_many_arguments)]
fn start_watches(
    hub: &Arc<SharedWatchHub>,
    common_watches: &Arc<GitCommonDirWatches>,
    bus: &EventBus,
    refresher: &Arc<GitStatusRefresher>,
    file_watchers: &mut HashMap<WorkspaceId, FileWatcher>,
    git_watchers: &mut HashMap<WorkspaceId, GitMetadataWatcher>,
    plain: &HashSet<WorkspaceId>,
    ws_id: &WorkspaceId,
    path: &std::path::Path,
    suffix: &str,
) {
    tracing::info!(workspace = %ws_id, path = %path.display(), "watching workspace files{suffix}");
    file_watchers.insert(
        ws_id.clone(),
        FileWatcher::start(hub, bus.clone(), ws_id.clone(), path),
    );
    if plain.contains(ws_id) {
        tracing::debug!(workspace = %ws_id, "plain-folder workspace; not watching git metadata");
        git_watchers.remove(ws_id);
        return;
    }
    if let Some(w) =
        start_git_metadata_watch(hub, common_watches, refresher, &ws_id.clone(), path, suffix)
    {
        git_watchers.insert(ws_id.clone(), w);
    }
}

/// Drop the file + `.git` metadata watches for one workspace (the OS
/// subscriptions end with the watcher handles). `reason` names the transition
/// in the logs.
fn stop_watches(
    file_watchers: &mut HashMap<WorkspaceId, FileWatcher>,
    git_watchers: &mut HashMap<WorkspaceId, GitMetadataWatcher>,
    ws_id: &WorkspaceId,
    reason: &str,
) {
    if file_watchers.remove(ws_id).is_some() {
        tracing::info!(workspace = %ws_id, "workspace file watcher stopped ({reason})");
    }
    if git_watchers.remove(ws_id).is_some() {
        tracing::info!(workspace = %ws_id, "workspace git metadata watcher stopped ({reason})");
    }
}

/// Read the `archived` boolean out of a `workspace:updated` delta
/// (`data.changes.archived`). `None` for every other update.
fn archived_delta(ev: &Event) -> Option<bool> {
    ev.data
        .get("changes")
        .and_then(|c| c.get("archived"))
        .and_then(serde_json::Value::as_bool)
}

/// Whether a `workspace:updated` delta changes the workspace's home
/// (`data.changes.home`).
fn home_delta(ev: &Event) -> bool {
    ev.data
        .get("changes")
        .is_some_and(|changes| changes.get("home").is_some())
}

/// Checkout presence state for the lifecycle loop (intent-hq/intent#7183):
/// the root of every watched workspace and of every workspace whose root is
/// currently missing, plus the shared transition log.
struct Probe {
    presence: WorktreePresence,
    interval: Duration,
    /// Roots with live watches.
    roots: HashMap<WorkspaceId, PathBuf>,
    /// Roots that should be watched but are missing on disk.
    missing: HashMap<WorkspaceId, PathBuf>,
}

impl Probe {
    /// Record that `ws_id` is now watched at `path`.
    fn watching(&mut self, ws_id: &WorkspaceId, path: &Path) {
        self.presence.learn(ws_id, path);
        self.missing.remove(ws_id);
        self.roots.insert(ws_id.clone(), path.to_path_buf());
    }

    /// Stop tracking `ws_id` (deleted, closed, or archived).
    fn forget(&mut self, ws_id: &WorkspaceId) {
        self.roots.remove(ws_id);
        self.missing.remove(ws_id);
        self.presence.forget(ws_id);
    }
}

/// Resolve the root for a runtime registration whose folder does not exist
/// and, when it belongs to an unarchived local workspace, track it as missing
/// so the probe arms it once it reappears. Returns whether it is tracked.
async fn track_missing_root(ev: &Event, services: &dyn WorkspaceApi, probe: &mut Probe) -> bool {
    let Some(path) = resolve_root(ev, services).await else {
        return false;
    };
    let Ok(ws) = services.get_workspace(ev.workspace_id.clone()).await else {
        return false;
    };
    if ws.is_remote || ws.archived {
        return false;
    }
    if ws.checkout_mode.is_some() {
        probe.presence.mark_git(&ws.id);
    }
    probe.roots.remove(&ev.workspace_id);
    probe.presence.record(&ev.workspace_id, &path, false);
    probe.missing.insert(ev.workspace_id.clone(), path);
    true
}

/// Whether a runtime registration's existing root is a usable checkout
/// (intent-hq/intent#7183). The row decides it: a provisioned checkout
/// (`checkoutMode`) needs its `.git` entry even if this process never saw
/// it, so an empty mountpoint left by an unmounted volume is not accepted.
/// Rows that cannot be read, and remote rows, keep the plain directory check.
async fn runtime_root_available(
    ev: &Event,
    services: &dyn WorkspaceApi,
    presence: &WorktreePresence,
    path: &Path,
) -> bool {
    match services.get_workspace(ev.workspace_id.clone()).await {
        Ok(ws) if !ws.is_remote => presence.observe_workspace(&ws, path),
        _ => true,
    }
}

/// Follow workspace lifecycle events, registering/deregistering watch roots.
#[expect(clippy::too_many_arguments)]
async fn lifecycle_loop(
    hub: Arc<SharedWatchHub>,
    common_watches: Arc<GitCommonDirWatches>,
    bus: EventBus,
    services: Arc<dyn WorkspaceApi>,
    refresher: Arc<GitStatusRefresher>,
    mut sub: super::bus::Subscription,
    mut file_watchers: HashMap<WorkspaceId, FileWatcher>,
    mut git_watchers: HashMap<WorkspaceId, GitMetadataWatcher>,
    skills: SkillsWatcher,
    specialists: SpecialistsWatcher,
    setup_backstop: Duration,
    mut plain: HashSet<WorkspaceId>,
    mut probe: Probe,
    mut stopped: tokio::sync::watch::Receiver<bool>,
) {
    let mut probe_tick = tokio::time::interval_at(Instant::now() + probe.interval, probe.interval);
    probe_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Created workspaces awaiting `workspace:setup:completed` before their
    // watchers start. The loop sleeps toward the earliest deadline; a
    // deadline reached without a completion starts the watchers anyway.
    let mut pending: HashMap<WorkspaceId, PendingSetup> = HashMap::new();
    'lifecycle: loop {
        if *stopped.borrow() {
            break;
        }
        let next_deadline = pending.values().map(|p| p.deadline).min();
        let batch = tokio::select! {
            biased;
            _ = stopped.changed() => break,
            batch = sub.recv() => match batch {
                Some(batch) => batch,
                None => break,
            },
            () = sleep_until_opt(next_deadline), if next_deadline.is_some() => {
                let now = Instant::now();
                let expired: Vec<WorkspaceId> = pending
                    .iter()
                    .filter(|(_, p)| p.deadline <= now)
                    .map(|(id, _)| id.clone())
                    .collect();
                for ws_id in expired {
                    let p = pending.remove(&ws_id).expect("expired entry present");
                    if !services.watches_checkout_here(ws_id.clone()).await {
                        continue;
                    }
                    tracing::warn!(
                        workspace = %ws_id,
                        "workspace setup completion not observed within {}s; starting watchers anyway",
                        setup_backstop.as_secs(),
                    );
                    start_watches(
                        &hub,
                        &common_watches,
                        &bus,
                        &refresher,
                        &mut file_watchers,
                        &mut git_watchers,
                        &plain,
                        &ws_id,
                        &p.path,
                        " (setup completion backstop)",
                    );
                    probe.watching(&ws_id, &p.path);
                    skills.add_workspace(ws_id.clone(), &p.path.clone());
                    specialists.add_workspace(ws_id, &p.path);
                }
                continue;
            }
            _ = probe_tick.tick() => {
                // Reappeared roots first, so a root that vanishes in this same
                // tick is not observed twice.
                let missing: Vec<(WorkspaceId, PathBuf)> = probe
                    .missing
                    .iter()
                    .map(|(id, p)| (id.clone(), p.clone()))
                    .collect();
                for (ws_id, path) in missing {
                    if !probe.presence.observe(&ws_id, &path) {
                        continue;
                    }
                    if !services.watches_checkout_here(ws_id.clone()).await {
                        probe.forget(&ws_id);
                        continue;
                    }
                    start_watches(
                        &hub,
                        &common_watches,
                        &bus,
                        &refresher,
                        &mut file_watchers,
                        &mut git_watchers,
                        &plain,
                        &ws_id,
                        &path,
                        " (checkout reappeared)",
                    );
                    probe.watching(&ws_id, &path);
                    // Same catch-up as unarchive: derived state may have
                    // changed while the folder was away.
                    refresher.trigger(ws_id.clone());
                    skills.resume_workspace(ws_id.clone(), &path);
                    specialists.resume_workspace(ws_id, &path);
                }
                let watched: Vec<(WorkspaceId, PathBuf)> = probe
                    .roots
                    .iter()
                    .filter(|(id, _)| !probe.missing.contains_key(*id))
                    .map(|(id, p)| (id.clone(), p.clone()))
                    .collect();
                for (ws_id, path) in watched {
                    if probe.presence.observe(&ws_id, &path) {
                        continue;
                    }
                    stop_watches(
                        &mut file_watchers,
                        &mut git_watchers,
                        &ws_id,
                        "checkout missing",
                    );
                    skills.pause_workspace(&ws_id);
                    specialists.pause_workspace(&ws_id);
                    probe.roots.remove(&ws_id);
                    probe.missing.insert(ws_id, path);
                }
                continue;
            }
        };
        for ev in batch {
            if *stopped.borrow() {
                break 'lifecycle;
            }
            let ws_id = ev.workspace_id.clone();
            match ev.event_type.as_str() {
                // Deferred start: hold the pending root until the create
                // flow's setup stage completes (see the module docs). No
                // watcher exists during the setup window, so setup churn is
                // naturally dropped.
                WORKSPACE_CREATED => {
                    note_plain_folder(&ev, services.as_ref(), &mut plain).await;
                    let Some(path) = resolve_path(&ev, services.as_ref()).await else {
                        tracing::debug!(workspace = %ws_id, "lifecycle event without resolvable path; not watching");
                        continue;
                    };
                    tracing::info!(workspace = %ws_id, path = %path.display(), "deferring watcher start until workspace setup completes");
                    pending.insert(
                        ws_id,
                        PendingSetup {
                            path,
                            deadline: Instant::now() + setup_backstop,
                        },
                    );
                }
                WORKSPACE_SETUP_COMPLETED => {
                    // Only meaningful for a deferred create; a completion for
                    // an already-watched (or unknown) workspace is ignored.
                    let Some(p) = pending.remove(&ws_id) else {
                        continue;
                    };
                    if !services.watches_checkout_here(ws_id.clone()).await {
                        tracing::debug!(workspace = %ws_id, "checkout watched on its home; not watching here");
                        continue;
                    }
                    start_watches(
                        &hub,
                        &common_watches,
                        &bus,
                        &refresher,
                        &mut file_watchers,
                        &mut git_watchers,
                        &plain,
                        &ws_id,
                        &p.path,
                        " (setup completed)",
                    );
                    probe.watching(&ws_id, &p.path);
                    skills.add_workspace(ws_id.clone(), &p.path.clone());
                    specialists.add_workspace(ws_id, &p.path);
                }
                WORKSPACE_OPENED => {
                    if !services.watches_checkout_here(ws_id.clone()).await {
                        // A boot list can predate the home move (head reads
                        // homes and workspaces apart): stop that watch too.
                        tracing::debug!(workspace = %ws_id, "checkout watched on its home; not watching here");
                        pending.remove(&ws_id);
                        stop_watches(
                            &mut file_watchers,
                            &mut git_watchers,
                            &ws_id,
                            "checkout watched on its home",
                        );
                        probe.forget(&ws_id);
                        skills.pause_workspace(&ws_id);
                        specialists.pause_workspace(&ws_id);
                        continue;
                    }
                    note_plain_folder(&ev, services.as_ref(), &mut plain).await;
                    let path = match resolve_path(&ev, services.as_ref()).await {
                        Some(p)
                            if runtime_root_available(
                                &ev,
                                services.as_ref(),
                                &probe.presence,
                                &p,
                            )
                            .await =>
                        {
                            Some(p)
                        }
                        _ => None,
                    };
                    let Some(path) = path else {
                        if track_missing_root(&ev, services.as_ref(), &mut probe).await {
                            pending.remove(&ws_id);
                            stop_watches(
                                &mut file_watchers,
                                &mut git_watchers,
                                &ws_id,
                                "checkout missing",
                            );
                            // Same teardown as the probe: a watched checkout
                            // that vanished before the next tick must not
                            // keep its skills/specialists subscriptions, and
                            // `track_missing_root` already dropped it from the
                            // probe's watched roots.
                            skills.pause_workspace(&ws_id);
                            specialists.pause_workspace(&ws_id);
                            continue;
                        }
                        tracing::debug!(workspace = %ws_id, "lifecycle event without resolvable path; not watching");
                        continue;
                    };
                    // An open during the setup window supersedes the deferral
                    // (the user is in the workspace; watch it now) — clear
                    // the pending entry so the backstop cannot restart the
                    // watches later and reopen a brief event-loss window.
                    pending.remove(&ws_id);
                    start_watches(
                        &hub,
                        &common_watches,
                        &bus,
                        &refresher,
                        &mut file_watchers,
                        &mut git_watchers,
                        &plain,
                        &ws_id,
                        &path,
                        " (runtime registration)",
                    );
                    probe.watching(&ws_id, &path);
                    skills.add_workspace(ws_id.clone(), &path.clone());
                    specialists.add_workspace(ws_id, &path);
                }
                WORKSPACE_DELETED | WORKSPACE_CLOSED => {
                    if pending.remove(&ws_id).is_some() {
                        tracing::info!(workspace = %ws_id, "discarding deferred watcher start (runtime deregistration)");
                    }
                    stop_watches(
                        &mut file_watchers,
                        &mut git_watchers,
                        &ws_id,
                        "runtime deregistration",
                    );
                    probe.forget(&ws_id);
                    plain.remove(&ws_id);
                    skills.remove_workspace(&ws_id);
                    specialists.remove_workspace(&ws_id);
                }
                // Archive/unarchive rides `workspace:updated` (§6.5 has no
                // `workspace:archived`). Deltas without an `archived` key —
                // the overwhelming majority — cost one JSON lookup and are
                // ignored before any path resolution.
                WORKSPACE_UPDATED => match archived_delta(&ev) {
                    Some(true) => {
                        if pending.remove(&ws_id).is_some() {
                            tracing::info!(workspace = %ws_id, "discarding deferred watcher start (workspace archived)");
                        }
                        stop_watches(
                            &mut file_watchers,
                            &mut git_watchers,
                            &ws_id,
                            "workspace archived",
                        );
                        probe.forget(&ws_id);
                        skills.pause_workspace(&ws_id);
                        specialists.pause_workspace(&ws_id);
                    }
                    Some(false)
                        if file_watchers.contains_key(&ws_id)
                            || probe.missing.contains_key(&ws_id) =>
                    {
                        // Redundant `archived: false` (a `workspace.update`
                        // restating the flag, or a double unarchive): the
                        // watches are live, so replacing them would open a
                        // brief event-loss window while the OS streams
                        // restart, for no gain.
                        tracing::debug!(workspace = %ws_id, "already watching; ignoring redundant unarchive delta");
                    }
                    Some(false) => {
                        if !services.watches_checkout_here(ws_id.clone()).await {
                            tracing::debug!(workspace = %ws_id, "checkout watched on its home; not watching here");
                            continue;
                        }
                        note_plain_folder(&ev, services.as_ref(), &mut plain).await;
                        let path = match resolve_path(&ev, services.as_ref()).await {
                            Some(p)
                                if runtime_root_available(
                                    &ev,
                                    services.as_ref(),
                                    &probe.presence,
                                    &p,
                                )
                                .await =>
                            {
                                Some(p)
                            }
                            _ => None,
                        };
                        let Some(path) = path else {
                            if !track_missing_root(&ev, services.as_ref(), &mut probe).await {
                                tracing::debug!(workspace = %ws_id, "unarchived workspace without resolvable path; not watching");
                            }
                            continue;
                        };
                        start_watches(
                            &hub,
                            &common_watches,
                            &bus,
                            &refresher,
                            &mut file_watchers,
                            &mut git_watchers,
                            &plain,
                            &ws_id,
                            &path,
                            " (workspace unarchived)",
                        );
                        probe.watching(&ws_id, &path);
                        // Catch-up for the unwatched window: recompute the
                        // derived state that missed `file:*`/`.git` events
                        // would have refreshed. Cost is bounded to one pass
                        // per workspace, but this is not a strict no-op for an
                        // untouched workspace. The skills and specialists
                        // flushes compare against the fingerprint each watcher
                        // retained at pause and stay silent when nothing
                        // moved; a workspace archived before daemon start has
                        // no such baseline (boot seeds only unarchived
                        // workspaces) and emits one benign extra event.
                        // `GitStatusRefresher::trigger` always republishes
                        // `changes:git-status` — it debounces and holds no
                        // baseline, exactly as it does for any single `file:*`
                        // event today.
                        refresher.trigger(ws_id.clone());
                        skills.resume_workspace(ws_id.clone(), &path.clone());
                        specialists.resume_workspace(ws_id, &path);
                    }
                    // A home that moved to a machine: the machine watches
                    // the checkout from now on.
                    None => {
                        if home_delta(&ev) && !services.watches_checkout_here(ws_id.clone()).await {
                            pending.remove(&ws_id);
                            stop_watches(
                                &mut file_watchers,
                                &mut git_watchers,
                                &ws_id,
                                "checkout watched on its home",
                            );
                            probe.forget(&ws_id);
                            skills.pause_workspace(&ws_id);
                            specialists.pause_workspace(&ws_id);
                        }
                    }
                },
                _ => {}
            }
        }
    }
    // No lifecycle event can create another publisher after this point.
    git_watchers.clear();
    for (_, watcher) in file_watchers {
        watcher.shutdown().await;
    }
    skills.shutdown().await;
    specialists.shutdown().await;
}

/// Record whether the event's workspace is a plain folder (§5.1), from the
/// self-sufficient `data.workspace` payload when present, else a
/// `get_workspace` lookup. The flag is fixed at create, so a failed lookup
/// keeps what was already known.
async fn note_plain_folder(
    ev: &Event,
    services: &dyn WorkspaceApi,
    plain: &mut HashSet<WorkspaceId>,
) {
    let from_payload = ev
        .data
        .get("workspace")
        .filter(|ws| ws.is_object())
        .map(|ws| ws.get("plainFolder").and_then(serde_json::Value::as_bool) == Some(true));
    let is_plain = match from_payload {
        Some(flag) => flag,
        None => match services.get_workspace(ev.workspace_id.clone()).await {
            Ok(ws) => ws.plain_folder,
            Err(_) => return,
        },
    };
    if is_plain {
        plain.insert(ev.workspace_id.clone());
    } else {
        plain.remove(&ev.workspace_id);
    }
}

/// Resolve the on-disk root for a lifecycle event: prefer the self-sufficient
/// `data.workspace` payload (`workspace:created`, §6.7), fall back to a
/// `get_workspace` lookup (`workspace:opened` carries only the id). Both arms
/// resolve `path`, else `worktreePath`, else `repositoryPath` — direct
/// checkouts may persist only `repositoryPath` (monorepo#3778). Returns
/// `None` when the workspace has no existing directory.
async fn resolve_path(ev: &Event, services: &dyn WorkspaceApi) -> Option<PathBuf> {
    resolve_root(ev, services)
        .await
        .filter(|path| path.is_dir())
}

/// [`resolve_path`] without the existence check: the recorded root, whether
/// or not the folder is currently on disk.
async fn resolve_root(ev: &Event, services: &dyn WorkspaceApi) -> Option<PathBuf> {
    let from_payload = ev
        .data
        .get("workspace")
        .and_then(|ws| {
            // Per-step empty-string filtering, matching `effective_path()`:
            // an empty candidate falls through to the next one rather than
            // masking it.
            let candidate = |key: &str| {
                ws.get(key)
                    .and_then(|v| v.as_str())
                    .filter(|p| !p.is_empty())
            };
            candidate("path")
                .or_else(|| candidate("worktreePath"))
                .or_else(|| candidate("repositoryPath"))
        })
        .map(PathBuf::from);

    let path = if let Some(p) = from_payload {
        Some(p)
    } else {
        let ws = services.get_workspace(ev.workspace_id.clone()).await.ok()?;
        ws.effective_path().map(PathBuf::from)
    }?;

    Some(path)
}

async fn sleep_until_opt(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use intent_core::{
        chief_workspace, now_iso, ActorType, BoxFuture, Error, EventActor, Result, Workspace,
    };
    use intent_store::{NewEvent, Store};
    use tokio::time::{timeout, Instant};

    use super::*;
    use crate::events::{TestBudget, LIVENESS};

    /// Self-cleaning temp directory (workspace roots).
    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir()
                .join(format!("intentd-registry-{tag}-{}", uuid::Uuid::new_v4()));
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
                std::env::temp_dir().join(format!("intentd-registry-{}.db", uuid::Uuid::new_v4()));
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

    /// Minimal [`WorkspaceApi`] over a fixed workspace list: `list_workspaces`
    /// seeds the registry, `get_workspace` resolves paths for `workspace:opened`.
    struct FakeApi {
        workspaces: Mutex<Vec<Workspace>>,
        watched_on_home: Mutex<HashSet<WorkspaceId>>,
        user_specialists: Option<PathBuf>,
    }

    impl FakeApi {
        fn new(workspaces: Vec<Workspace>) -> Self {
            Self {
                workspaces: Mutex::new(workspaces),
                watched_on_home: Mutex::new(HashSet::new()),
                user_specialists: None,
            }
        }

        /// These services' own user specialist tier, as each
        /// `intentd-server` tenant has.
        fn with_user_specialists(mut self, dir: PathBuf) -> Self {
            self.user_specialists = Some(dir);
            self
        }

        /// Move `id`'s checkout watch to its home, without any event.
        fn watch_on_home(&self, id: &WorkspaceId) {
            self.watched_on_home.lock().unwrap().insert(id.clone());
        }
    }

    impl WorkspaceApi for FakeApi {
        fn specialists_user_dir(&self) -> Option<PathBuf> {
            self.user_specialists.clone()
        }

        fn list_workspaces(
            &self,
            _filter: intent_core::WorkspaceListFilter,
        ) -> BoxFuture<'_, Result<Vec<Workspace>>> {
            let ws = self.workspaces.lock().unwrap().clone();
            Box::pin(async move { Ok(ws) })
        }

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

        fn watches_checkout_here(&self, id: WorkspaceId) -> BoxFuture<'_, bool> {
            let here = !self.watched_on_home.lock().unwrap().contains(&id);
            Box::pin(async move { here })
        }
    }

    fn test_workspace(id: &str, path: &std::path::Path) -> Workspace {
        let mut ws = chief_workspace();
        ws.id = WorkspaceId::from(id);
        ws.title = id.to_string();
        ws.path = Some(path.to_string_lossy().into_owned());
        ws
    }

    fn lifecycle_event(event_type: &str, ws: &Workspace, with_payload: bool) -> NewEvent {
        let data = if with_payload {
            serde_json::json!({ "workspaceId": ws.id.as_str(), "workspace": ws })
        } else {
            serde_json::json!({ "workspaceId": ws.id.as_str() })
        };
        NewEvent {
            workspace_id: ws.id.clone(),
            timestamp: now_iso(),
            event_type: event_type.to_string(),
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
            data,
        }
    }

    /// A `workspace:updated` event shaped exactly like the archive/unarchive
    /// emitters in `lib.rs`: id-only payload plus the applied delta, no
    /// workspace row (so the registry must resolve the path via the api).
    fn archive_event(ws: &Workspace, archived: bool) -> NewEvent {
        let mut ev = lifecycle_event(WORKSPACE_UPDATED, ws, false);
        ev.data = serde_json::json!({
            "workspaceId": ws.id.as_str(),
            "changes": { "archived": archived },
        });
        ev
    }

    /// A `workspace:setup:completed` event shaped like the create-flow
    /// publisher in `lib.rs`: id-only payload plus the `ranScript` flag (the
    /// registry keys off the workspace id alone).
    fn setup_completed_event(ws: &Workspace, ran_script: bool) -> NewEvent {
        let mut ev = lifecycle_event(WORKSPACE_SETUP_COMPLETED, ws, false);
        ev.data = serde_json::json!({
            "workspaceId": ws.id.as_str(),
            "ranScript": ran_script,
        });
        ev
    }

    /// Materialize a [`NewEvent`] as a stored [`Event`] so the private
    /// `resolve_path` helper can be exercised directly.
    fn stored_event(ev: NewEvent) -> Event {
        Event {
            id: uuid::Uuid::new_v4().to_string(),
            workspace_id: ev.workspace_id,
            timestamp: ev.timestamp,
            event_type: ev.event_type,
            actor: ev.actor,
            session_id: ev.session_id,
            correlation_id: ev.correlation_id,
            parent_event_id: ev.parent_event_id,
            metadata: ev.metadata,
            data: ev.data,
        }
    }

    /// `resolve_path` resolves `repositoryPath` as the final fallback in BOTH
    /// arms (monorepo#3778): the self-sufficient `data.workspace` payload arm
    /// and the `get_workspace` lookup arm — direct checkouts may persist only
    /// `repositoryPath`.
    #[tokio::test]
    async fn resolve_path_falls_back_to_repository_path() {
        let dir = TempDir::new("repo-fallback");
        let mut ws = chief_workspace();
        ws.id = WorkspaceId::from("ws-repo-only");
        ws.title = "ws-repo-only".to_string();
        ws.repository_path = Some(dir.path.to_string_lossy().into_owned());
        let api = FakeApi::new(vec![ws.clone()]);

        // Payload arm (`workspace:created` carries the row).
        let ev = stored_event(lifecycle_event(WORKSPACE_CREATED, &ws, true));
        assert_eq!(resolve_path(&ev, &api).await, Some(dir.path.clone()));

        // Lookup arm (`workspace:opened` carries only the id).
        let ev = stored_event(lifecycle_event(WORKSPACE_OPENED, &ws, false));
        assert_eq!(resolve_path(&ev, &api).await, Some(dir.path.clone()));

        // Payload arm with an empty `path`: each candidate is filtered
        // per-step, so an empty string falls through to `repositoryPath`
        // instead of resolving the whole chain to `None`. The API is left
        // empty so the lookup arm cannot compensate — the payload arm alone
        // must resolve.
        ws.path = Some(String::new());
        let api = FakeApi::new(vec![]);
        let ev = stored_event(lifecycle_event(WORKSPACE_CREATED, &ws, true));
        assert_eq!(resolve_path(&ev, &api).await, Some(dir.path.clone()));
    }

    async fn bus_and_sub() -> (TempDb, EventBus, super::super::bus::Subscription) {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.expect("open store");
        let bus = EventBus::new(store);
        let sub = bus.subscribe(SubscriptionFilter {
            event_types: vec!["file:*".to_string()],
            ..SubscriptionFilter::default()
        });
        (db, bus, sub)
    }

    /// Await the next `file:*` event for `ws_id` (any path) within `overall`.
    async fn next_file_event(
        sub: &mut super::super::bus::Subscription,
        ws_id: &WorkspaceId,
        overall: Duration,
    ) -> Option<intent_core::Event> {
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

    /// Start a registry with its own refresher (the production wiring shape).
    async fn start_registry(bus: &EventBus, api: Arc<dyn WorkspaceApi>) -> WatcherRegistry {
        start_registry_with_backstop(bus, api, SETUP_COMPLETION_BACKSTOP).await
    }

    /// [`start_registry`] with an explicit setup-completion backstop, for the
    /// tests that exercise the backstop path without the production window.
    async fn start_registry_with_backstop(
        bus: &EventBus,
        api: Arc<dyn WorkspaceApi>,
        backstop: Duration,
    ) -> WatcherRegistry {
        let refresher = Arc::new(GitStatusRefresher::start(
            bus.clone(),
            api.clone(),
            Arc::new(crate::git_status_cache::GitStatusCache::new()),
        ));
        WatcherRegistry::start_with_timings(
            &SharedWatchHub::new(),
            bus.clone(),
            api,
            refresher,
            &WatchHealth::default(),
            WorktreePresence::default(),
            backstop,
            CHECKOUT_PROBE_INTERVAL,
        )
        .await
    }

    /// [`start_registry`] with a short checkout probe interval and a caller-held
    /// presence map, for the missing-checkout tests (intent-hq/intent#7183).
    async fn start_registry_with_probe(
        bus: &EventBus,
        api: Arc<dyn WorkspaceApi>,
        presence: WorktreePresence,
        probe_interval: Duration,
    ) -> WatcherRegistry {
        let refresher = Arc::new(GitStatusRefresher::start(
            bus.clone(),
            api.clone(),
            Arc::new(crate::git_status_cache::GitStatusCache::new()),
        ));
        WatcherRegistry::start_with_timings(
            &SharedWatchHub::new(),
            bus.clone(),
            api,
            refresher,
            &WatchHealth::default(),
            presence,
            SETUP_COMPLETION_BACKSTOP,
            probe_interval,
        )
        .await
    }

    /// Wait until `root` is watched-and-established (`want = true`) or absent
    /// from the hub entirely (`want = false`), before mutating a watched tree.
    /// Registration is deliberately off the runtime (monorepo#1572), so waiting
    /// on the hub's own establishment signal — rather than guessing with a fixed
    /// sleep — is what makes these tests deterministic. The check is per-root
    /// rather than a total count because the skills/specialists tier roots share
    /// the hub, so a count can be satisfied by the wrong root and let a test
    /// race ahead of the registration it actually cares about. The short
    /// trailing sleep is the usual FSEvents/inotify settle margin: `watch()` has
    /// returned, but the backend needs a moment before it reports changes.
    ///
    /// `want = true` waits for the registration to be LIVE, not merely settled:
    /// under inotify-instance exhaustion the hub settles the root as failed at
    /// once and re-registers it when watcher creation later succeeds, so a
    /// test that mutates the tree on "settled" writes against a dead watch and
    /// then waits out its whole event budget. Expiry panics with the root's
    /// registration state rather than falling through into the next wait: a
    /// silent expiry left the stalled wait unidentifiable in the nextest kill
    /// (intent-hq/intent#4872).
    async fn wait_for_root(registry: &WatcherRegistry, root: &std::path::Path, want: bool) {
        wait_for_root_within(registry, root, want, &TestBudget::liveness()).await;
    }

    /// [`wait_for_root`] drawing its deadline from a budget shared with the
    /// test's other waits, so a multi-phase test cannot stack several full
    /// `LIVENESS` waits past the 180s nextest kill (intent-hq/intent#4872).
    async fn wait_for_root_within(
        registry: &WatcherRegistry,
        root: &std::path::Path,
        want: bool,
        budget: &TestBudget,
    ) {
        try_wait_for_root(registry, root, want, budget.remaining())
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    /// Poll the root's registration state until it matches `want` or
    /// `remaining` runs out; the error names what the hub still reports.
    async fn try_wait_for_root(
        registry: &WatcherRegistry,
        root: &std::path::Path,
        want: bool,
        remaining: Duration,
    ) -> std::result::Result<(), String> {
        let deadline = tokio::time::Instant::now() + remaining;
        let target = if want { "live" } else { "unwatched" };
        loop {
            let state = registry.root_registration_state(root);
            if state == target {
                return Ok(());
            }
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                return Err(format!(
                    "root {} did not become {target} within {remaining:?}: registration {state} ({})",
                    root.display(),
                    super::super::shared_watch::os_watch_limits(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(10).min(left)).await;
        }
    }

    /// Actively confirm `ws_id`'s watch is live: rewrite a throwaway probe file
    /// under `root` until an event for it comes back. Preferable to a fixed
    /// warm-up wherever a test then asserts the ABSENCE of an event, since a
    /// warm-up that lost the establishment race would make that absence
    /// vacuously true.
    async fn confirm_watch_live(
        sub: &mut super::super::bus::Subscription,
        ws_id: &WorkspaceId,
        root: &std::path::Path,
    ) {
        let probe = root.join(".watch-probe");
        // Attempt count sized so the total probe budget (attempts x 500ms)
        // reaches `LIVENESS` — a pure-liveness bound (monorepo#1630).
        let attempts = LIVENESS.as_millis() / 500;
        for attempt in 0..attempts {
            std::fs::write(&probe, format!("{attempt}")).expect("write probe");
            if next_file_event(sub, ws_id, Duration::from_millis(500))
                .await
                .is_some()
            {
                let _ = std::fs::remove_file(&probe);
                // Drain the removal's own event so it cannot be mistaken for a
                // later assertion's subject.
                while next_file_event(sub, ws_id, Duration::from_millis(500))
                    .await
                    .is_some()
                {}
                return;
            }
        }
        panic!("watch for {ws_id} never became live");
    }

    /// The specialists watcher follows the user tier the services were
    /// given (each `intentd-server` tenant has its own), not the process
    /// default: a change there reaches the tenant's workspaces.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn specialists_watcher_follows_the_services_user_tier() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let budget = TestBudget::liveness();
        let (_db, bus, _files) = bus_and_sub().await;
        let mut sub = bus.subscribe(SubscriptionFilter {
            event_types: vec![intent_core::events::SPECIALISTS_CHANGED.to_string()],
            ..SubscriptionFilter::default()
        });
        let root = TempDir::new("tier-ws");
        let user = TempDir::new("tier-user");
        let ws = test_workspace("ws-tier", &root.path);
        let api: Arc<dyn WorkspaceApi> =
            Arc::new(FakeApi::new(vec![ws.clone()]).with_user_specialists(user.path.clone()));

        let registry = start_registry(&bus, api).await;
        wait_for_root(&registry, &root.path, true).await;

        // Retried: the user-tier watch starts with the registry, and a write
        // before it is live is not seen.
        for attempt in 0.. {
            assert!(
                !budget.remaining().is_zero(),
                "no specialists:changed from the services' user tier"
            );
            std::fs::write(
                user.path.join("tenant.md"),
                format!("---\nname: \"Tenant {attempt}\"\ndescription: \"d\"\n---\n\nbody"),
            )
            .expect("write user specialist");
            let attempt_wait = intentd_test_support::test_timeout(Duration::from_secs(3));
            let end = Instant::now() + attempt_wait.min(budget.remaining());
            while let Ok(Some(batch)) =
                timeout(end.saturating_duration_since(Instant::now()), sub.recv()).await
            {
                if batch.iter().any(|ev| {
                    ev.event_type == intent_core::events::SPECIALISTS_CHANGED
                        && ev.workspace_id == ws.id
                }) {
                    return;
                }
            }
        }
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn boot_time_workspace_is_watched() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let root = TempDir::new("boot");
        let ws = test_workspace("ws-boot", &root.path);
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));

        let registry = start_registry(&bus, api).await;
        wait_for_root(&registry, &root.path, true).await;

        std::fs::write(root.path.join("hello.txt"), "hi").expect("write file");

        let ev = next_file_event(&mut sub, &ws.id, LIVENESS).await;
        assert!(ev.is_some(), "boot-time workspace must emit file events");
    }

    /// The startup snapshot resolves `repositoryPath` as the final fallback
    /// (monorepo#3778): a direct-checkout workspace persisting only
    /// `repositoryPath` that exists at daemon start must be watched, not
    /// silently skipped on every restart.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn boot_time_repository_only_workspace_is_watched() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let root = TempDir::new("boot-repo");
        let mut ws = chief_workspace();
        ws.id = WorkspaceId::from("ws-boot-repo");
        ws.title = "ws-boot-repo".to_string();
        ws.repository_path = Some(root.path.to_string_lossy().into_owned());
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));

        let registry = start_registry(&bus, api).await;
        wait_for_root(&registry, &root.path, true).await;

        std::fs::write(root.path.join("hello.txt"), "hi").expect("write file");

        let ev = next_file_event(&mut sub, &ws.id, LIVENESS).await;
        assert!(
            ev.is_some(),
            "boot-time repository-only workspace must emit file events"
        );
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn workspace_created_after_start_gains_watching_and_deletion_stops_it() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(Vec::new()));

        let registry = start_registry(&bus, api).await;
        // Nothing is watched yet: the boot seed is empty.

        // Register a workspace at runtime via `workspace:created` (payload
        // carries the workspace row per §6.7). Watcher start is deferred
        // until the setup stage completes, so publish the completion too.
        let root = TempDir::new("dynamic");
        let ws = test_workspace("ws-dynamic", &root.path);
        bus.publish(&lifecycle_event(WORKSPACE_CREATED, &ws, true))
            .await
            .expect("publish created");
        bus.publish(&setup_completed_event(&ws, true))
            .await
            .expect("publish setup completed");
        wait_for_root(&registry, &root.path, true).await;

        std::fs::write(root.path.join("after-create.txt"), "hi").expect("write file");
        let ev = next_file_event(&mut sub, &ws.id, LIVENESS).await;
        assert!(
            ev.is_some(),
            "workspace registered after start must emit file events"
        );

        // Deregister via `workspace:deleted`: watching stops.
        bus.publish(&lifecycle_event(WORKSPACE_DELETED, &ws, false))
            .await
            .expect("publish deleted");
        wait_for_root(&registry, &root.path, false).await;

        std::fs::write(root.path.join("after-delete.txt"), "hi").expect("write file");
        let ev = next_file_event(&mut sub, &ws.id, Duration::from_secs(2)).await;
        assert!(
            ev.is_none(),
            "deregistered workspace must stop emitting file events, got {ev:?}"
        );
    }

    /// The deferral core (setup gating): `workspace:created` must NOT start
    /// any watcher — setup-window file churn is dropped, never published —
    /// and `workspace:setup:completed` starts the watchers, after which
    /// events flow normally.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn created_workspace_defers_watching_until_setup_completes() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(Vec::new()));

        let registry = start_registry(&bus, api).await;

        let root = TempDir::new("setup-deferred");
        let ws = test_workspace("ws-setup-deferred", &root.path);
        bus.publish(&lifecycle_event(WORKSPACE_CREATED, &ws, true))
            .await
            .expect("publish created");

        // Setup window: the root must not even be registered with the hub,
        // and churn under it must publish nothing.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            registry.root_established(&root.path).is_none(),
            "created workspace must not be watched while setup is pending"
        );
        std::fs::write(root.path.join("during-setup.txt"), "hi").expect("write file");
        let ev = next_file_event(&mut sub, &ws.id, Duration::from_secs(2)).await;
        assert!(
            ev.is_none(),
            "setup-window file churn must be dropped, got {ev:?}"
        );

        // Completion starts the watchers; events flow from here on.
        bus.publish(&setup_completed_event(&ws, true))
            .await
            .expect("publish setup completed");
        wait_for_root(&registry, &root.path, true).await;

        std::fs::write(root.path.join("after-setup.txt"), "hi").expect("write file");
        let ev = next_file_event(&mut sub, &ws.id, LIVENESS).await;
        assert!(
            ev.is_some(),
            "workspace must emit file events after setup completes"
        );
    }

    /// No-script creates publish `completed { ranScript: false }` right after
    /// `workspace:created`, so the deferral is just the event round-trip:
    /// watchers start promptly and events flow.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn no_script_completion_starts_watching_promptly() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(Vec::new()));

        let registry = start_registry(&bus, api).await;

        let root = TempDir::new("no-script");
        let ws = test_workspace("ws-no-script", &root.path);
        bus.publish(&lifecycle_event(WORKSPACE_CREATED, &ws, true))
            .await
            .expect("publish created");
        bus.publish(&setup_completed_event(&ws, false))
            .await
            .expect("publish setup completed");
        wait_for_root(&registry, &root.path, true).await;

        std::fs::write(root.path.join("no-script.txt"), "hi").expect("write file");
        let ev = next_file_event(&mut sub, &ws.id, LIVENESS).await;
        assert!(
            ev.is_some(),
            "no-script create must start watching on the immediate completion"
        );
    }

    /// Backstop: when `workspace:setup:completed` is never observed (missed
    /// event, hung script), the watchers must start anyway once the backstop
    /// elapses.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn backstop_starts_watchers_when_setup_completion_never_arrives() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(Vec::new()));

        let registry = start_registry_with_backstop(&bus, api, Duration::from_millis(500)).await;

        let root = TempDir::new("backstop");
        let ws = test_workspace("ws-backstop", &root.path);
        bus.publish(&lifecycle_event(WORKSPACE_CREATED, &ws, true))
            .await
            .expect("publish created");
        // No completion published: the backstop alone must start the watch.
        wait_for_root(&registry, &root.path, true).await;

        std::fs::write(root.path.join("after-backstop.txt"), "hi").expect("write file");
        let ev = next_file_event(&mut sub, &ws.id, LIVENESS).await;
        assert!(
            ev.is_some(),
            "backstop must start watchers when setup completion never arrives"
        );
    }

    /// A delete during the setup window discards the pending entry: neither
    /// the (late) completion nor the backstop may start watchers for it.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn delete_while_pending_discards_the_deferred_start() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(Vec::new()));

        let registry = start_registry_with_backstop(&bus, api, Duration::from_millis(500)).await;

        let root = TempDir::new("delete-pending");
        let ws = test_workspace("ws-delete-pending", &root.path);
        bus.publish(&lifecycle_event(WORKSPACE_CREATED, &ws, true))
            .await
            .expect("publish created");
        bus.publish(&lifecycle_event(WORKSPACE_DELETED, &ws, false))
            .await
            .expect("publish deleted");
        // A straggler completion after the delete must be a no-op too.
        bus.publish(&setup_completed_event(&ws, true))
            .await
            .expect("publish setup completed");

        // Ride out the backstop window: nothing may have started.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert!(
            registry.root_established(&root.path).is_none(),
            "deleted-while-pending workspace must never be watched"
        );
        std::fs::write(root.path.join("never.txt"), "hi").expect("write file");
        let ev = next_file_event(&mut sub, &ws.id, Duration::from_secs(2)).await;
        assert!(
            ev.is_none(),
            "deleted-while-pending workspace must not emit file events, got {ev:?}"
        );
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn workspace_opened_resolves_path_via_services() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let root = TempDir::new("opened");
        let ws = test_workspace("ws-opened", &root.path);
        // Known to the service layer but NOT part of the boot seed (empty
        // list), like a workspace opened later: `workspace:opened` carries
        // only the id, so the registry must resolve the path via the api.
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));
        // One deadline for every wait below: three registration waits plus
        // the event wait must not stack four full `LIVENESS` windows
        // (intent-hq/intent#4872).
        let budget = TestBudget::liveness();

        let registry = start_registry(&bus, api).await;
        wait_for_root_within(&registry, &root.path, true, &budget).await;

        // Simulate close → open: after close the watchers are gone, and the
        // reopen path exercises the get_workspace lookup.
        bus.publish(&lifecycle_event(WORKSPACE_CLOSED, &ws, false))
            .await
            .expect("publish closed");
        wait_for_root_within(&registry, &root.path, false, &budget).await;

        bus.publish(&lifecycle_event(WORKSPACE_OPENED, &ws, false))
            .await
            .expect("publish opened");
        wait_for_root_within(&registry, &root.path, true, &budget).await;

        std::fs::write(root.path.join("after-open.txt"), "hi").expect("write file");
        let ev = next_file_event(&mut sub, &ws.id, budget.remaining()).await;
        assert!(
            ev.is_some(),
            "reopened workspace must emit file events (path resolved via services); \
             registration {}",
            registry.root_registration_state(&root.path)
        );
    }

    /// A boot list can still show a workspace as watched here after its home
    /// moved to a machine without a home event reaching the registry (head's
    /// list reads homes and workspaces apart). Its later `workspace:opened`,
    /// once the checkout is watched on its home, must stop that watch rather
    /// than leave head publishing file events for a stale copy.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn workspace_opened_for_a_checkout_watched_on_its_home_stops_a_boot_watch() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, _sub) = bus_and_sub().await;
        let root = TempDir::new("opened-homed");
        let ws = test_workspace("ws-opened-homed", &root.path);
        let fake = Arc::new(FakeApi::new(vec![ws.clone()]));
        let api: Arc<dyn WorkspaceApi> = fake.clone();
        let budget = TestBudget::liveness();

        let registry = start_registry(&bus, api).await;
        wait_for_root_within(&registry, &root.path, true, &budget).await;

        fake.watch_on_home(&ws.id);
        bus.publish(&lifecycle_event(WORKSPACE_OPENED, &ws, false))
            .await
            .expect("publish opened");
        wait_for_root_within(&registry, &root.path, false, &budget).await;
    }

    /// Regression for intent-hq/intent#4872: a root wait draws from the
    /// shared budget and fails with a diagnostic when it runs out, instead of
    /// silently expiring after a fresh `LIVENESS` and handing the next wait
    /// another full window. Paused clock, so the bound is a virtual-time fact.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn wait_for_root_is_bounded_by_the_shared_budget_and_names_the_stall() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, _sub) = bus_and_sub().await;
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![]));
        let registry = start_registry(&bus, api).await;
        tokio::time::pause();

        let total = Duration::from_millis(600);
        let setup = Duration::from_millis(400);
        let remainder = total.saturating_sub(setup);
        let tick = Duration::from_millis(2);
        let budget = TestBudget::new(total);
        tokio::time::sleep(setup).await;

        let never = std::path::Path::new("/nonexistent/never-registered");
        let started = Instant::now();
        let err = try_wait_for_root(&registry, never, true, budget.remaining())
            .await
            .expect_err("a root the registry never saw cannot become established");
        // elapsed-assert: allow — tokio::time::pause(): Instant is virtual
        assert!(
            started.elapsed().abs_diff(remainder) <= tick,
            "the wait must take only the budget's remainder, not a fresh {LIVENESS:?}: took {:?}",
            started.elapsed()
        );
        assert!(budget.remaining().is_zero(), "budget must be spent");
        assert!(
            err.contains("never-registered")
                && err.contains("become live")
                && err.contains("registration unwatched"),
            "diagnostic must name the root, the wanted state and the hub's state: {err}"
        );
    }

    /// Consolidation regression: two workspaces whose roots sit under the same
    /// parent share one `FSEvents` stream, so the in-process demux is the only
    /// thing keeping them apart. Each must publish `file:*` events for its own
    /// paths only — a leak here would attribute one workspace's edits to the
    /// other.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn workspaces_sharing_a_consolidated_root_receive_only_their_own_file_events() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        // Sibling roots under one parent: the hub groups them onto a single
        // shared stream.
        let parent = TempDir::new("shared");
        let root_a = parent.path.join("ws-a");
        let root_b = parent.path.join("ws-b");
        std::fs::create_dir_all(&root_a).expect("mk ws-a");
        std::fs::create_dir_all(&root_b).expect("mk ws-b");
        let ws_a = test_workspace("ws-shared-a", &root_a);
        let ws_b = test_workspace("ws-shared-b", &root_b);
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws_a.clone(), ws_b.clone()]));

        let _registry = start_registry(&bus, api).await;
        // Both watches must be confirmed live before the isolation assertions:
        // the negative one below would pass vacuously against an unestablished
        // watch.
        confirm_watch_live(&mut sub, &ws_a.id, &root_a).await;
        confirm_watch_live(&mut sub, &ws_b.id, &root_b).await;

        std::fs::write(root_a.join("in-a.txt"), "hi").expect("write in a");
        let ev = next_file_event(&mut sub, &ws_a.id, LIVENESS)
            .await
            .expect("workspace a must emit for its own file");
        assert_eq!(ev.data["relativePath"], "in-a.txt");

        // Nothing for b: it shares the stream but not the path prefix.
        let leaked = next_file_event(&mut sub, &ws_b.id, Duration::from_secs(2)).await;
        assert!(
            leaked.is_none(),
            "a sibling workspace must not receive events for another's paths, got {leaked:?}"
        );

        // The reverse direction too, so the assertion is not just about
        // ordering.
        std::fs::write(root_b.join("in-b.txt"), "hi").expect("write in b");
        let ev = next_file_event(&mut sub, &ws_b.id, LIVENESS)
            .await
            .expect("workspace b must emit for its own file");
        assert_eq!(ev.data["relativePath"], "in-b.txt");
    }

    /// The consolidation metric itself: many workspaces must not scale the
    /// stream count. Before this change each workspace registered its own file
    /// watcher, `.git` watcher (two roots) and four project-tier skills /
    /// specialists watches — roughly five or six OS streams each, so eight
    /// workspaces meant ~40+. Now roots join shared streams (per parent
    /// directory on macOS, one global group on Linux — see
    /// `shared_watch::group_key`), so sibling workspaces ride ONE stream.
    ///
    /// Asserted per group rather than as a global total: the hub also
    /// supervises roots this test did not create (the user-tier skill roots,
    /// via their nearest existing ancestor), and how many groups THOSE occupy
    /// is a grouping-policy detail — one on Linux, several on macOS
    /// (intent-hq/intent#4986).
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn many_workspaces_share_a_single_stream_per_parent_directory() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, _sub) = bus_and_sub().await;
        let parent = TempDir::new("count");
        let roots: Vec<_> = (0..8)
            .map(|i| {
                let root = parent.path.join(format!("ws-{i}"));
                std::fs::create_dir_all(&root).expect("mk ws");
                root
            })
            .collect();
        let workspaces: Vec<_> = roots
            .iter()
            .enumerate()
            .map(|(i, root)| test_workspace(&format!("ws-count-{i}"), root))
            .collect();
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(workspaces.clone()));

        let registry = start_registry(&bus, api).await;
        registry.wait_established(workspaces.len(), LIVENESS).await;

        let streams: Vec<_> = roots
            .iter()
            .map(|root| {
                registry
                    .stream_for_root(root)
                    .unwrap_or_else(|| panic!("{} must ride a shared stream", root.display()))
            })
            .collect();
        let distinct: std::collections::HashSet<_> = streams.iter().collect();
        assert_eq!(
            distinct.len(),
            1,
            "8 sibling workspaces must consolidate onto a single shared stream, got {streams:?}"
        );
    }

    /// Consolidation regression for the archive lifecycle: archiving one of two
    /// workspaces on a SHARED stream must drop only that workspace from the
    /// demux, leaving its co-tenant emitting throughout, and unarchiving must
    /// put it back. The single-workspace case is covered by
    /// `archived_workspace_stops_watching_and_unarchive_resumes_it`; what is
    /// specific here is that the stream itself stays up for the sibling, so
    /// exclusion can only come from the demux table.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn archiving_one_workspace_leaves_its_shared_stream_co_tenant_watched() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let parent = TempDir::new("shared-archive");
        let root_a = parent.path.join("ws-a");
        let root_b = parent.path.join("ws-b");
        std::fs::create_dir_all(&root_a).expect("mk ws-a");
        std::fs::create_dir_all(&root_b).expect("mk ws-b");
        let ws_a = test_workspace("ws-shared-arch-a", &root_a);
        let ws_b = test_workspace("ws-shared-arch-b", &root_b);
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws_a.clone(), ws_b.clone()]));

        let registry = start_registry(&bus, api).await;
        confirm_watch_live(&mut sub, &ws_a.id, &root_a).await;
        confirm_watch_live(&mut sub, &ws_b.id, &root_b).await;

        // Archive a only.
        bus.publish(&archive_event(&ws_a, true))
            .await
            .expect("publish archived");
        wait_for_root(&registry, &root_a, false).await;

        std::fs::write(root_a.join("while-archived.txt"), "hi").expect("write in a");
        let leaked = next_file_event(&mut sub, &ws_a.id, Duration::from_secs(2)).await;
        assert!(
            leaked.is_none(),
            "archived workspace must be excluded from the demux, got {leaked:?}"
        );

        // b never stopped: the shared stream is still up and still demuxing.
        // Probed rather than written once, because dropping a root rebuilds the
        // group's FSEvents stream — the co-tenant stays watched, but delivery
        // resumes a moment after `unwatch` returns.
        confirm_watch_live(&mut sub, &ws_b.id, &root_b).await;

        // Unarchive a: it rejoins the demux.
        bus.publish(&archive_event(&ws_a, false))
            .await
            .expect("publish unarchived");
        wait_for_root(&registry, &root_a, true).await;

        std::fs::write(root_a.join("after-unarchive.txt"), "hi").expect("write in a");
        let ev = next_file_event(&mut sub, &ws_a.id, LIVENESS).await;
        assert!(
            ev.is_some(),
            "unarchived workspace must rejoin the demux and resume emitting"
        );
    }

    /// Regression: archiving a workspace must tear its watch roots down.
    /// Before the fix only `workspace:deleted`/`workspace:closed` deregistered,
    /// so every archived workspace leaked its `FSEvents` streams until restart.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn archived_workspace_stops_watching_and_unarchive_resumes_it() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let root = TempDir::new("archived");
        let ws = test_workspace("ws-archived", &root.path);
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));

        let registry = start_registry(&bus, api).await;
        // Probed rather than written once: the negative assertion after the
        // archive would be vacuous if delivery had never started, and delivery
        // can lag establishment by more than a single write's budget.
        confirm_watch_live(&mut sub, &ws.id, &root.path).await;

        // Archive: `workspace:updated` with `changes.archived = true`.
        bus.publish(&archive_event(&ws, true))
            .await
            .expect("publish archived");
        wait_for_root(&registry, &root.path, false).await;

        std::fs::write(root.path.join("while-archived.txt"), "hi").expect("write file");
        let ev = next_file_event(&mut sub, &ws.id, Duration::from_secs(2)).await;
        assert!(
            ev.is_none(),
            "archived workspace must stop emitting file events, got {ev:?}"
        );

        // Unarchive: watching resumes (path resolved via the api, like
        // `workspace:opened` — the delta carries no workspace row).
        bus.publish(&archive_event(&ws, false))
            .await
            .expect("publish unarchived");
        wait_for_root(&registry, &root.path, true).await;

        std::fs::write(root.path.join("after-unarchive.txt"), "hi").expect("write file");
        let ev = next_file_event(&mut sub, &ws.id, LIVENESS).await;
        assert!(
            ev.is_some(),
            "unarchived workspace must resume emitting file events"
        );
    }

    /// Poll the registry's shared common-dir watch count until it reaches
    /// `want` (the guard drop runs inside the lifecycle task, so the count
    /// changes shortly after — not synchronously with — the archive event).
    async fn wait_for_common_dir_watch_count(registry: &WatcherRegistry, want: usize) {
        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(10));
        while registry.common_dir_watch_count() != want && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            registry.common_dir_watch_count(),
            want,
            "shared common-dir watch count must reach {want}"
        );
    }

    /// Deterministically settle every in-flight refresh for the workspace
    /// under test before a negative probe, by flushing the shared
    /// [`GitStatusRefresher`] pipeline with a marker workspace
    /// (monorepo#2012). A fixed quiet-gap drain is a race: a refresh from
    /// earlier churn traverses `FSEvents` delivery, the 1s debounce, and a
    /// blocking-pool recompute, and under load its `changes:git-status` can
    /// publish arbitrarily later than any fixed gap.
    ///
    /// One round = trigger the (unwatched, non-repo) marker workspace and
    /// await its status event, noting whether any non-marker event arrived
    /// before it. The refresh loop is sequential and the bus broadcasts a
    /// single publisher's events in order, so a marker event bounds every
    /// publish enqueued before its own — EXCEPT a workspace refresh due in
    /// the same debounce batch, which can be processed (and published) after
    /// the marker's (per-batch `HashMap` order), and a straggler trigger that
    /// raced in just after the marker's. Both stragglers surface during the
    /// NEXT round, so the pipeline is settled once two consecutive rounds
    /// observe nothing but their marker. Panics if settlement never happens
    /// within `LIVENESS` — a real leak, not slowness.
    async fn flush_refresher(
        refresher: &GitStatusRefresher,
        sub: &mut super::super::bus::Subscription,
        marker_id: &WorkspaceId,
    ) {
        let deadline = Instant::now() + LIVENESS;
        let mut clean_rounds = 0;
        while clean_rounds < 2 {
            refresher.trigger(marker_id.clone());
            let mut clean = true;
            'round: loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "refresher never settled within LIVENESS"
                );
                match timeout(remaining, sub.recv()).await {
                    Ok(Some(batch)) => {
                        for ev in batch {
                            if &ev.workspace_id == marker_id {
                                break 'round;
                            }
                            clean = false;
                        }
                    }
                    _ => panic!("marker status event never arrived"),
                }
            }
            clean_rounds = if clean { clean_rounds + 1 } else { 0 };
        }
    }

    /// Archive/unarchive lifecycle against the refcounted common-dir registry
    /// (monorepo#1663): archiving a linked-worktree workspace deregisters it
    /// from the shared common-dir watch (last one out tears the watch down)
    /// and common-dir ref changes stop triggering it; unarchiving re-registers
    /// it and triggers resume.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn archived_worktree_workspace_releases_common_dir_watch_and_unarchive_rearms_it() {
        use git2::{Repository, Signature};
        use intent_core::events::CHANGES_GIT_STATUS;

        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, _file_sub) = bus_and_sub().await;
        let mut status_sub = bus.subscribe(SubscriptionFilter {
            event_types: vec![CHANGES_GIT_STATUS.to_string()],
            ..SubscriptionFilter::default()
        });

        // Main repo with a seed commit, plus a linked worktree — the
        // workspace root is the worktree, so its `.git` is a gitdir pointer.
        let main_root = TempDir::new("wt-arch-main");
        let repo = Repository::init(&main_root.path).unwrap();
        {
            let mut cfg = repo.config().unwrap();
            cfg.set_str("user.name", "Test").unwrap();
            cfg.set_str("user.email", "test@example.com").unwrap();
        }
        repo.set_head("refs/heads/main").unwrap();
        std::fs::write(main_root.path.join("seed.txt"), "seed\n").unwrap();
        let mut index = repo.index().unwrap();
        index.add_path(std::path::Path::new("seed.txt")).unwrap();
        index.write().unwrap();
        let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
        let sig = Signature::now("Test", "test@example.com").unwrap();
        repo.commit(Some("HEAD"), &sig, &sig, "seed", &tree, &[])
            .unwrap();
        let wt_parent = TempDir::new("wt-arch-linked");
        let wt_path = wt_parent.path.join("wt");
        repo.worktree("wt", &wt_path, None).unwrap();

        let mut ws = test_workspace("ws-wt-archived", &wt_path);
        ws.worktree_path = ws.path.clone();
        let api = Arc::new(FakeApi::new(vec![ws.clone()]));

        // The refresher is built explicitly (rather than via `start_registry`)
        // so the flushes below can inject marker triggers into the same
        // debounced pipeline the common-dir watch feeds.
        let refresher = Arc::new(GitStatusRefresher::start(
            bus.clone(),
            Arc::clone(&api) as Arc<dyn WorkspaceApi>,
            Arc::new(crate::git_status_cache::GitStatusCache::new()),
        ));
        let registry = WatcherRegistry::start(
            bus.clone(),
            Arc::clone(&api) as Arc<dyn WorkspaceApi>,
            Arc::clone(&refresher),
        )
        .await;

        // Marker workspace for the refresher flushes: pushed AFTER the
        // registry snapshot so it is never watched, but resolvable via the
        // api so a marker trigger recomputes (non-repo worktree → minimal
        // status) and publishes a `changes:git-status` event for it.
        let marker_root = TempDir::new("wt-arch-flush");
        let mut marker = test_workspace("ws-wt-arch-flush", &marker_root.path);
        marker.worktree_path = marker.path.clone();
        let marker_id = marker.id.clone();
        api.workspaces.lock().unwrap().push(marker);

        wait_for_root(&registry, &wt_path, true).await;
        assert_eq!(
            registry.common_dir_watch_count(),
            1,
            "worktree workspace must register on the shared common-dir watch"
        );

        // Confirm the common-dir watch actually delivers BEFORE archiving —
        // the while-archived absence assertion below would otherwise pass
        // vacuously against a watch that never worked. Retried for the same
        // delivery-start race as the other real-watcher tests; attempt count
        // sized so the total confirmation budget (attempts x 1500ms) reaches
        // `LIVENESS` — a pure-liveness bound (monorepo#1630), where a fixed
        // 20-attempt budget gave up under full parallel test load
        // (monorepo#2012).
        let head_commit = repo.head().unwrap().peel_to_commit().unwrap();
        let attempts = LIVENESS.as_millis() / 1500;
        let mut ev = None;
        for i in 0..attempts {
            repo.branch(&format!("pre-archive-{i}"), &head_commit, true)
                .unwrap();
            ev = next_status_event(&mut status_sub, &ws.id, Duration::from_millis(1500)).await;
            if ev.is_some() {
                break;
            }
        }
        assert!(
            ev.is_some(),
            "common-dir ref change must refresh the worktree workspace before archiving"
        );

        // Archive: the watcher drop must deregister the workspace — it was
        // the only rider, so the shared watch tears down entirely.
        bus.publish(&archive_event(&ws, true))
            .await
            .expect("publish archived");
        wait_for_root(&registry, &wt_path, false).await;
        wait_for_common_dir_watch_count(&registry, 0).await;

        // A common-dir ref change while archived must not trigger anything.
        // The watch is gone (count 0), so no NEW triggers can arrive for the
        // workspace — but refreshes from the pre-archive branch churn can
        // still be in flight and publish arbitrarily late under load
        // (monorepo#2012). Settle them deterministically before asserting
        // absence; a fixed quiet-gap drain here is a race, not a guarantee.
        flush_refresher(&refresher, &mut status_sub, &marker_id).await;
        repo.branch("while-archived", &head_commit, true).unwrap();
        let ev = next_status_event(&mut status_sub, &ws.id, Duration::from_secs(2)).await;
        assert!(
            ev.is_none(),
            "archived worktree workspace must not refresh on common-dir ref changes, got {ev:?}"
        );

        // Unarchive: the watcher restart must re-register the workspace.
        bus.publish(&archive_event(&ws, false))
            .await
            .expect("publish unarchived");
        wait_for_root(&registry, &wt_path, true).await;
        wait_for_common_dir_watch_count(&registry, 1).await;
        // Settle the unarchive catch-up refresh deterministically so it
        // cannot masquerade as the watch-driven event asserted below.
        flush_refresher(&refresher, &mut status_sub, &marker_id).await;

        // Common-dir ref changes trigger again. Retried for the same
        // delivery-start race as the other real-watcher tests, with the same
        // liveness-sized attempt budget as the pre-archive confirmation — the
        // re-created shared watch's registration and delivery start both lag
        // under load, and the fixed 20-attempt budget is what flaked in
        // monorepo#2012.
        let mut ev = None;
        for i in 0..attempts {
            repo.branch(&format!("after-unarchive-{i}"), &head_commit, true)
                .unwrap();
            ev = next_status_event(&mut status_sub, &ws.id, Duration::from_millis(1500)).await;
            if ev.is_some() {
                break;
            }
        }
        assert!(
            ev.is_some(),
            "unarchived worktree workspace must resume refreshing on common-dir ref changes"
        );
    }

    /// Watcher replacement must not orphan the common-dir registration
    /// (PR #1048 review): a repeated `workspace:created` (e.g. a buffered
    /// event replaying the startup snapshot) makes `start_watches` register a
    /// NEW watcher and then drop the OLD one for the same workspace — whose
    /// guard drop must not remove the successor's registration (per-guard
    /// identity token). Ref changes must keep triggering after replacement.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn replacing_worktree_watcher_keeps_common_dir_registration_alive() {
        use git2::{Repository, Signature};
        use intent_core::events::CHANGES_GIT_STATUS;

        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, _file_sub) = bus_and_sub().await;
        let mut status_sub = bus.subscribe(SubscriptionFilter {
            event_types: vec![CHANGES_GIT_STATUS.to_string()],
            ..SubscriptionFilter::default()
        });

        // Main repo with a seed commit, plus a linked worktree.
        let main_root = TempDir::new("wt-replace-main");
        let repo = Repository::init(&main_root.path).unwrap();
        {
            let mut cfg = repo.config().unwrap();
            cfg.set_str("user.name", "Test").unwrap();
            cfg.set_str("user.email", "test@example.com").unwrap();
        }
        repo.set_head("refs/heads/main").unwrap();
        std::fs::write(main_root.path.join("seed.txt"), "seed\n").unwrap();
        let mut index = repo.index().unwrap();
        index.add_path(std::path::Path::new("seed.txt")).unwrap();
        index.write().unwrap();
        let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
        let sig = Signature::now("Test", "test@example.com").unwrap();
        repo.commit(Some("HEAD"), &sig, &sig, "seed", &tree, &[])
            .unwrap();
        let wt_parent = TempDir::new("wt-replace-linked");
        let wt_path = wt_parent.path.join("wt");
        repo.worktree("wt", &wt_path, None).unwrap();

        let mut ws = test_workspace("ws-wt-replaced", &wt_path);
        ws.worktree_path = ws.path.clone();
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));

        let registry = start_registry(&bus, api).await;
        wait_for_root(&registry, &wt_path, true).await;
        wait_for_common_dir_watch_count(&registry, 1).await;

        // Replace the watcher: a buffered `workspace:created` repeating the
        // startup snapshot (held pending until its setup completion arrives).
        // The new watcher registers on the shared entry first;
        // HashMap::insert then drops the old watcher, whose guard drop must
        // NOT deregister the fresh registration.
        bus.publish(&lifecycle_event(WORKSPACE_CREATED, &ws, true))
            .await
            .expect("publish repeated created");
        bus.publish(&setup_completed_event(&ws, true))
            .await
            .expect("publish setup completed");
        wait_for_root(&registry, &wt_path, true).await;
        wait_for_common_dir_watch_count(&registry, 1).await;
        // Drain any refresh in flight from the transition itself.
        while next_status_event(&mut status_sub, &ws.id, Duration::from_secs(2))
            .await
            .is_some()
        {}

        // Common-dir ref changes must still trigger for the workspace.
        // Retried for the same delivery-start race as the other real-watcher
        // tests; attempt count sized so the total confirmation budget
        // (attempts x 1500ms) reaches `LIVENESS` — a pure-liveness bound
        // (monorepo#1630, flaked as a fixed budget in monorepo#2012).
        let head_commit = repo.head().unwrap().peel_to_commit().unwrap();
        let attempts = LIVENESS.as_millis() / 1500;
        let mut ev = None;
        for i in 0..attempts {
            repo.branch(&format!("post-replace-{i}"), &head_commit, true)
                .unwrap();
            ev = next_status_event(&mut status_sub, &ws.id, Duration::from_millis(1500)).await;
            if ev.is_some() {
                break;
            }
        }
        assert!(
            ev.is_some(),
            "common-dir ref change must still refresh the workspace after watcher replacement"
        );
    }

    /// A `workspace:updated` with no `archived` key (title rename, status
    /// message, …) must not disturb the watch roots.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn unrelated_workspace_update_leaves_watching_intact() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let root = TempDir::new("updated");
        let ws = test_workspace("ws-updated", &root.path);
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));

        let registry = start_registry(&bus, api).await;
        wait_for_root(&registry, &root.path, true).await;

        let mut ev = lifecycle_event(WORKSPACE_UPDATED, &ws, false);
        ev.data = serde_json::json!({
            "workspaceId": ws.id.as_str(),
            "changes": { "title": "renamed" },
        });
        bus.publish(&ev).await.expect("publish updated");
        wait_for_root(&registry, &root.path, true).await;

        std::fs::write(root.path.join("after-update.txt"), "hi").expect("write file");
        let ev = next_file_event(&mut sub, &ws.id, LIVENESS).await;
        assert!(
            ev.is_some(),
            "a non-archive workspace:updated must not stop file watching"
        );
    }

    /// Unarchive catch-up: a git workspace whose `.git` changed while archived
    /// must get a `changes:git-status` refresh even though no `.git` event was
    /// observed during the unwatched window.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn unarchive_triggers_git_status_catch_up_refresh() {
        use git2::{Repository, Signature};
        use intent_core::events::CHANGES_GIT_STATUS;

        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, _file_sub) = bus_and_sub().await;
        let mut status_sub = bus.subscribe(SubscriptionFilter {
            event_types: vec![CHANGES_GIT_STATUS.to_string()],
            ..SubscriptionFilter::default()
        });

        let root = TempDir::new("git-archived");
        let repo = Repository::init(&root.path).unwrap();
        {
            let mut cfg = repo.config().unwrap();
            cfg.set_str("user.name", "Test").unwrap();
            cfg.set_str("user.email", "test@example.com").unwrap();
        }
        repo.set_head("refs/heads/main").unwrap();
        std::fs::write(root.path.join("seed.txt"), "seed\n").unwrap();
        let mut index = repo.index().unwrap();
        index.add_path(std::path::Path::new("seed.txt")).unwrap();
        index.write().unwrap();
        let tree_oid = index.write_tree().unwrap();
        let tree = repo.find_tree(tree_oid).unwrap();
        let sig = Signature::now("Test", "test@example.com").unwrap();
        repo.commit(Some("HEAD"), &sig, &sig, "seed", &tree, &[])
            .unwrap();

        let mut ws = test_workspace("ws-git-archived", &root.path);
        ws.worktree_path = ws.path.clone();
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));

        let registry = start_registry(&bus, api).await;
        wait_for_root(&registry, &root.path, true).await;

        bus.publish(&archive_event(&ws, true))
            .await
            .expect("publish archived");
        wait_for_root(&registry, &root.path, false).await;

        // Change git state while unwatched, then drain anything the archive
        // transition itself may still have had in flight.
        repo.set_head("refs/heads/other").unwrap();
        let _ = next_status_event(&mut status_sub, &ws.id, Duration::from_secs(3)).await;

        bus.publish(&archive_event(&ws, false))
            .await
            .expect("publish unarchived");

        let ev = next_status_event(&mut status_sub, &ws.id, LIVENESS).await;
        assert!(
            ev.is_some(),
            "unarchive must trigger a catch-up git-status refresh"
        );
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn git_workspace_created_after_start_gains_metadata_watch_and_deletion_stops_it() {
        use git2::{Repository, Signature};
        use intent_core::events::CHANGES_GIT_STATUS;

        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, _file_sub) = bus_and_sub().await;
        let mut status_sub = bus.subscribe(SubscriptionFilter {
            event_types: vec![CHANGES_GIT_STATUS.to_string()],
            ..SubscriptionFilter::default()
        });
        let fake = Arc::new(FakeApi::new(Vec::new()));
        let api: Arc<dyn WorkspaceApi> = fake.clone();

        let registry = start_registry(&bus, api).await;
        // Nothing is watched yet: the boot seed is empty.

        // Real repo with a seed commit, registered at runtime. The refresher
        // resolves the worktree via `get_workspace`, so the api must know the
        // workspace before the lifecycle event lands.
        let root = TempDir::new("git-dynamic");
        let repo = Repository::init(&root.path).unwrap();
        {
            let mut cfg = repo.config().unwrap();
            cfg.set_str("user.name", "Test").unwrap();
            cfg.set_str("user.email", "test@example.com").unwrap();
        }
        repo.set_head("refs/heads/main").unwrap();
        std::fs::write(root.path.join("seed.txt"), "seed\n").unwrap();
        let mut index = repo.index().unwrap();
        index.add_path(std::path::Path::new("seed.txt")).unwrap();
        index.write().unwrap();
        let tree_oid = index.write_tree().unwrap();
        let tree = repo.find_tree(tree_oid).unwrap();
        let sig = Signature::now("Test", "test@example.com").unwrap();
        repo.commit(Some("HEAD"), &sig, &sig, "seed", &tree, &[])
            .unwrap();

        let mut ws = test_workspace("ws-git-dynamic", &root.path);
        ws.worktree_path = ws.path.clone();
        fake.workspaces.lock().unwrap().push(ws.clone());
        bus.publish(&lifecycle_event(WORKSPACE_CREATED, &ws, true))
            .await
            .expect("publish created");
        bus.publish(&setup_completed_event(&ws, true))
            .await
            .expect("publish setup completed");
        wait_for_root(&registry, &root.path, true).await;

        // External `git checkout`-style HEAD rewrite → debounced refresh.
        repo.set_head("refs/heads/other").unwrap();
        let ev = next_status_event(&mut status_sub, &ws.id, LIVENESS).await;
        assert!(
            ev.is_some(),
            "git workspace registered after start must refresh git status on .git metadata changes"
        );

        // Deregister via `workspace:deleted`: the metadata watch stops.
        bus.publish(&lifecycle_event(WORKSPACE_DELETED, &ws, false))
            .await
            .expect("publish deleted");
        wait_for_root(&registry, &root.path, false).await;

        repo.set_head("refs/heads/main").unwrap();
        let ev = next_status_event(&mut status_sub, &ws.id, Duration::from_secs(3)).await;
        assert!(
            ev.is_none(),
            "deregistered workspace must stop refreshing git status, got {ev:?}"
        );
    }

    /// Await the next `changes:git-status` event for `ws_id` within `overall`.
    async fn next_status_event(
        sub: &mut super::super::bus::Subscription,
        ws_id: &WorkspaceId,
        overall: Duration,
    ) -> Option<intent_core::Event> {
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

    /// Poll `presence` until `ws_id`'s missing flag equals `want`.
    async fn wait_for_presence(
        presence: &WorktreePresence,
        ws_id: &WorkspaceId,
        want_missing: bool,
    ) {
        let deadline = Instant::now() + LIVENESS;
        while presence.is_missing(ws_id) != want_missing {
            assert!(
                Instant::now() < deadline,
                "presence for {ws_id} never became missing={want_missing}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// intent-hq/intent#7183: a workspace whose folder is missing at boot is
    /// tracked, not silently dropped. When the folder appears (a remounted
    /// volume), the presence probe arms its watchers. A present workspace is
    /// watched throughout.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn checkout_missing_at_boot_is_armed_when_it_appears() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let present = TempDir::new("present");
        let parent = TempDir::new("boot-missing");
        let missing_root = parent.path.join("checkout");
        let ws_present = test_workspace("ws-present", &present.path);
        let ws_missing = test_workspace("ws-boot-missing", &missing_root);
        let api: Arc<dyn WorkspaceApi> =
            Arc::new(FakeApi::new(vec![ws_present.clone(), ws_missing.clone()]));
        let presence = WorktreePresence::default();

        let registry =
            start_registry_with_probe(&bus, api, presence.clone(), Duration::from_millis(200))
                .await;
        assert!(
            presence.is_missing(&ws_missing.id),
            "boot must record the missing checkout"
        );
        assert!(!presence.is_missing(&ws_present.id));
        assert_eq!(registry.root_registration_state(&missing_root), "unwatched");
        confirm_watch_live(&mut sub, &ws_present.id, &present.path).await;

        std::fs::create_dir_all(&missing_root).expect("create checkout");
        wait_for_root(&registry, &missing_root, true).await;
        wait_for_presence(&presence, &ws_missing.id, false).await;
        confirm_watch_live(&mut sub, &ws_missing.id, &missing_root).await;
        // The present workspace kept its watch through the probe ticks.
        confirm_watch_live(&mut sub, &ws_present.id, &present.path).await;
    }

    /// intent-hq/intent#7183: a linked-worktree checkout moved away (deleted or
    /// unmounted) has its watches stopped by the presence probe, which also
    /// releases the shared common-dir watch so source-repo activity stops
    /// re-triggering git-status refreshes. Moving it back re-arms both.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn vanished_worktree_releases_watches_and_rearms_when_it_returns() {
        use git2::{Repository, Signature};

        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;

        let main_root = TempDir::new("wt-gone-main");
        let repo = Repository::init(&main_root.path).unwrap();
        {
            let mut cfg = repo.config().unwrap();
            cfg.set_str("user.name", "Test").unwrap();
            cfg.set_str("user.email", "test@example.com").unwrap();
        }
        std::fs::write(main_root.path.join("seed.txt"), "seed\n").unwrap();
        let mut index = repo.index().unwrap();
        index.add_path(std::path::Path::new("seed.txt")).unwrap();
        index.write().unwrap();
        let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
        let sig = Signature::now("Test", "test@example.com").unwrap();
        repo.commit(Some("HEAD"), &sig, &sig, "seed", &tree, &[])
            .unwrap();
        let wt_parent = TempDir::new("wt-gone-linked");
        let wt_path = wt_parent.path.join("wt");
        let away = wt_parent.path.join("wt-unmounted");
        repo.worktree("wt", &wt_path, None).unwrap();

        let mut ws = test_workspace("ws-wt-gone", &wt_path);
        ws.worktree_path = ws.path.clone();
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));
        let presence = WorktreePresence::default();
        let registry =
            start_registry_with_probe(&bus, api, presence.clone(), Duration::from_millis(200))
                .await;
        wait_for_root(&registry, &wt_path, true).await;
        assert_eq!(registry.common_dir_watch_count(), 1);

        std::fs::rename(&wt_path, &away).expect("move checkout away");
        wait_for_presence(&presence, &ws.id, true).await;
        wait_for_root(&registry, &wt_path, false).await;
        wait_for_common_dir_watch_count(&registry, 0).await;

        std::fs::rename(&away, &wt_path).expect("move checkout back");
        wait_for_presence(&presence, &ws.id, false).await;
        wait_for_root(&registry, &wt_path, true).await;
        wait_for_common_dir_watch_count(&registry, 1).await;
        confirm_watch_live(&mut sub, &ws.id, &wt_path).await;
    }

    /// A workspace deleted while its checkout is missing is forgotten: the
    /// probe never re-arms it when a folder later appears at that path.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn deleted_missing_workspace_is_not_rearmed() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, _sub) = bus_and_sub().await;
        let parent = TempDir::new("deleted-missing");
        let root = parent.path.join("checkout");
        let ws = test_workspace("ws-deleted-missing", &root);
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));
        let presence = WorktreePresence::default();
        let registry =
            start_registry_with_probe(&bus, api, presence.clone(), Duration::from_millis(100))
                .await;
        assert!(presence.is_missing(&ws.id));

        bus.publish(&lifecycle_event(WORKSPACE_DELETED, &ws, false))
            .await
            .expect("publish deleted");
        wait_for_presence(&presence, &ws.id, false).await;
        std::fs::create_dir_all(&root).expect("create folder");
        // Several probe ticks pass; the deleted workspace stays unwatched.
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(registry.root_registration_state(&root), "unwatched");
    }

    /// Review regression (intentd#2574): a watched checkout that vanishes and
    /// then receives `workspace:opened` before the next probe tick must drop
    /// its skills and specialists project-tier subscriptions too, not only
    /// the file and Git watchers. A `.intent/specialists` tier exists so the
    /// specialists watcher has a live project tier to hold.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn opened_after_checkout_vanished_releases_skills_and_specialists() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, _sub) = bus_and_sub().await;
        let parent = TempDir::new("opened-vanished");
        let root = parent.path.join("checkout");
        let specialists_dir = root.join(".intent").join("specialists");
        std::fs::create_dir_all(&specialists_dir).expect("create specialists dir");
        let ws = test_workspace("ws-opened-vanished", &root);
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));
        let presence = WorktreePresence::default();
        // A probe interval far beyond the test so only the event path acts.
        let registry =
            start_registry_with_probe(&bus, api, presence.clone(), Duration::from_secs(3600)).await;
        wait_for_root(&registry, &root, true).await;

        std::fs::rename(&root, parent.path.join("away")).expect("move checkout away");
        bus.publish(&lifecycle_event(WORKSPACE_OPENED, &ws, false))
            .await
            .expect("publish opened");
        wait_for_presence(&presence, &ws.id, true).await;
        // The skills and specialists tier watches subscribe to the workspace
        // root itself, so the root only becomes unwatched once they are
        // paused too, not just the file and Git watchers.
        wait_for_root(&registry, &root, false).await;
    }

    /// intent-hq/intent#7183: a Git checkout at a mountpoint leaves an empty
    /// directory behind when the volume unmounts. The probe must treat that
    /// empty directory as missing (no `.git` entry) and recover once the
    /// checkout is back.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn empty_mountpoint_for_git_checkout_counts_as_missing() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_db, bus, mut sub) = bus_and_sub().await;
        let parent = TempDir::new("mountpoint");
        let root = parent.path.join("checkout");
        let away = parent.path.join("unmounted");
        git2::Repository::init(&root).expect("init repo");
        let ws = test_workspace("ws-mountpoint", &root);
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![ws.clone()]));
        let presence = WorktreePresence::default();
        let registry =
            start_registry_with_probe(&bus, api, presence.clone(), Duration::from_millis(200))
                .await;
        wait_for_root(&registry, &root, true).await;

        std::fs::rename(&root, &away).expect("unmount");
        std::fs::create_dir_all(&root).expect("empty mountpoint");
        wait_for_presence(&presence, &ws.id, true).await;

        std::fs::remove_dir(&root).expect("remove mountpoint");
        std::fs::rename(&away, &root).expect("remount");
        wait_for_presence(&presence, &ws.id, false).await;
        wait_for_root(&registry, &root, true).await;
        confirm_watch_live(&mut sub, &ws.id, &root).await;
    }

    /// Verifier regression (intentd#2574): a provisioned Git checkout
    /// (`checkoutMode`) registered at runtime — `workspace:opened` or
    /// unarchive — whose folder is only an empty mountpoint must be tracked
    /// as missing even with no prior in-process observation, and armed once
    /// the checkout (its `.git` entry) is back.
    async fn empty_mountpoint_at_runtime_registration(unarchive: bool) {
        let (_db, bus, mut sub) = bus_and_sub().await;
        let parent = TempDir::new(if unarchive { "rt-unarchive" } else { "rt-open" });
        let root = parent.path.join("checkout");
        std::fs::create_dir_all(&root).expect("empty mountpoint");
        let mut ws = test_workspace(
            if unarchive {
                "ws-rt-unarchive"
            } else {
                "ws-rt-open"
            },
            &root,
        );
        ws.checkout_mode = Some(intent_core::CheckoutMode::Worktree);
        // Empty at boot: the registry has never observed this workspace.
        let api = Arc::new(FakeApi::new(vec![]));
        let presence = WorktreePresence::default();
        let registry = start_registry_with_probe(
            &bus,
            Arc::clone(&api) as Arc<dyn WorkspaceApi>,
            presence.clone(),
            Duration::from_millis(200),
        )
        .await;
        api.workspaces.lock().unwrap().push(ws.clone());
        let ev = if unarchive {
            archive_event(&ws, false)
        } else {
            lifecycle_event(WORKSPACE_OPENED, &ws, false)
        };
        bus.publish(&ev).await.expect("publish registration");
        wait_for_presence(&presence, &ws.id, true).await;
        // Several probe ticks: the empty directory stays missing.
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(presence.is_missing(&ws.id));
        assert_eq!(registry.root_registration_state(&root), "unwatched");

        // Remount: the checkout's `.git` entry is back.
        git2::Repository::init(&root).expect("init repo");
        wait_for_presence(&presence, &ws.id, false).await;
        wait_for_root(&registry, &root, true).await;
        confirm_watch_live(&mut sub, &ws.id, &root).await;
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn opened_empty_mountpoint_for_provisioned_checkout_is_missing() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        empty_mountpoint_at_runtime_registration(false).await;
    }

    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn unarchived_empty_mountpoint_for_provisioned_checkout_is_missing() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        empty_mountpoint_at_runtime_registration(true).await;
    }

    /// Event types a plain-folder workspace must never emit (PROTOCOL §5.1
    /// "Plain-folder workspaces").
    const PLAIN_FOLDER_SUPPRESSED: [&str; 5] =
        ["changes:*", "git:*", "gitRoot:*", "pr:*", "prMonitor:*"];

    fn suppressed_sub(bus: &EventBus) -> super::super::bus::Subscription {
        bus.subscribe(SubscriptionFilter {
            event_types: PLAIN_FOLDER_SUPPRESSED
                .iter()
                .map(ToString::to_string)
                .collect(),
            ..SubscriptionFilter::default()
        })
    }

    /// A plain-folder row as `workspace.create { plainFolder: true }`
    /// persists it: the folder as `repositoryPath` only, no branch.
    fn plain_workspace(id: &str, root: &std::path::Path) -> Workspace {
        let mut ws = test_workspace(id, root);
        ws.path = None;
        ws.branch = String::new();
        ws.repository_path = Some(root.to_string_lossy().into_owned());
        ws.plain_folder = true;
        ws
    }

    /// A git repository with one seed commit, so a `.git` metadata change
    /// would normally produce a `changes:git-status` refresh.
    fn seeded_repo(root: &std::path::Path) -> git2::Repository {
        use git2::{Repository, Signature};
        let repo = Repository::init(root).unwrap();
        {
            let mut cfg = repo.config().unwrap();
            cfg.set_str("user.name", "Test").unwrap();
            cfg.set_str("user.email", "test@example.com").unwrap();
        }
        repo.set_head("refs/heads/main").unwrap();
        std::fs::write(root.join("seed.txt"), "seed\n").unwrap();
        let mut index = repo.index().unwrap();
        index.add_path(std::path::Path::new("seed.txt")).unwrap();
        index.write().unwrap();
        let tree_oid = index.write_tree().unwrap();
        {
            let tree = repo.find_tree(tree_oid).unwrap();
            let sig = Signature::now("Test", "test@example.com").unwrap();
            repo.commit(Some("HEAD"), &sig, &sig, "seed", &tree, &[])
                .unwrap();
        }
        repo
    }

    /// Drain `sub` for `window` and return every event for `ws_id`.
    async fn collect_for(
        sub: &mut super::super::bus::Subscription,
        ws_id: &WorkspaceId,
        window: Duration,
    ) -> Vec<String> {
        let deadline = Instant::now() + window;
        let mut seen = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return seen;
            }
            match timeout(remaining, sub.recv()).await {
                Ok(Some(batch)) => seen.extend(
                    batch
                        .into_iter()
                        .filter(|ev| &ev.workspace_id == ws_id)
                        .map(|ev| ev.event_type),
                ),
                _ => return seen,
            }
        }
    }

    /// A plain-folder workspace keeps its `file:*` events but emits no git
    /// event while its files change — even when the folder holds a `.git`
    /// (the persisted flag decides). A git workspace watched alongside it
    /// still refreshes its status, which also proves the refresher ran.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn plain_folder_file_changes_emit_file_events_but_no_git_events() {
        use intent_core::events::CHANGES_GIT_STATUS;

        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let budget = TestBudget::liveness();
        let (_db, bus, mut file_sub) = bus_and_sub().await;
        let mut suppressed = suppressed_sub(&bus);

        let plain_root = TempDir::new("plain-boot");
        let plain_repo = seeded_repo(&plain_root.path);
        let plain = plain_workspace("ws-plain-boot", &plain_root.path);

        let git_root = TempDir::new("git-boot-control");
        let _git_repo = seeded_repo(&git_root.path);
        let mut git = test_workspace("ws-git-boot-control", &git_root.path);
        git.worktree_path = git.path.clone();

        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::new(vec![plain.clone(), git.clone()]));
        let registry = start_registry(&bus, api).await;
        wait_for_root_within(&registry, &plain_root.path, true, &budget).await;
        wait_for_root_within(&registry, &git_root.path, true, &budget).await;
        confirm_watch_live(&mut file_sub, &plain.id, &plain_root.path).await;

        std::fs::write(plain_root.path.join("notes.md"), "hello").expect("write plain");
        plain_repo.set_head("refs/heads/other").unwrap();
        assert!(
            next_file_event(&mut file_sub, &plain.id, budget.remaining())
                .await
                .is_some(),
            "plain folder must still emit file events"
        );

        std::fs::write(git_root.path.join("code.rs"), "fn main() {}").expect("write git");
        let mut git_status_seen = false;
        let mut plain_seen = Vec::new();
        let deadline = Instant::now() + budget.remaining();
        while !git_status_seen && Instant::now() < deadline {
            let left = deadline.saturating_duration_since(Instant::now());
            let Ok(Some(batch)) = timeout(left, suppressed.recv()).await else {
                break;
            };
            for ev in batch {
                if ev.workspace_id == git.id && ev.event_type == CHANGES_GIT_STATUS {
                    git_status_seen = true;
                } else if ev.workspace_id == plain.id {
                    plain_seen.push(ev.event_type);
                }
            }
        }
        assert!(
            git_status_seen,
            "git workspace must still refresh its status"
        );

        plain_seen.extend(
            collect_for(
                &mut suppressed,
                &plain.id,
                super::super::git_status_refresher::DEBOUNCE * 3,
            )
            .await,
        );
        assert!(
            plain_seen.is_empty(),
            "plain folder emitted git events: {plain_seen:?}"
        );
    }

    /// Runtime registration (create → setup completed) and the unarchive
    /// catch-up refresh both stay silent for a plain-folder workspace.
    #[tokio::test]
    #[expect(clippy::await_holding_lock)]
    async fn plain_folder_runtime_registration_and_unarchive_emit_no_git_events() {
        let _serial = crate::events::WATCHER_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let budget = TestBudget::liveness();
        let (_db, bus, mut file_sub) = bus_and_sub().await;
        let mut suppressed = suppressed_sub(&bus);
        let fake = Arc::new(FakeApi::new(Vec::new()));
        let api: Arc<dyn WorkspaceApi> = fake.clone();
        let registry = start_registry(&bus, api).await;

        let root = TempDir::new("plain-runtime");
        let repo = seeded_repo(&root.path);
        let ws = plain_workspace("ws-plain-runtime", &root.path);
        fake.workspaces.lock().unwrap().push(ws.clone());
        bus.publish(&lifecycle_event(WORKSPACE_CREATED, &ws, true))
            .await
            .expect("publish created");
        bus.publish(&setup_completed_event(&ws, false))
            .await
            .expect("publish setup completed");
        wait_for_root_within(&registry, &root.path, true, &budget).await;
        confirm_watch_live(&mut file_sub, &ws.id, &root.path).await;

        std::fs::write(root.path.join("draft.txt"), "draft").expect("write");
        repo.set_head("refs/heads/other").unwrap();
        assert!(
            next_file_event(&mut file_sub, &ws.id, budget.remaining())
                .await
                .is_some(),
            "plain folder must still emit file events"
        );

        bus.publish(&archive_event(&ws, true))
            .await
            .expect("publish archived");
        wait_for_root_within(&registry, &root.path, false, &budget).await;
        bus.publish(&archive_event(&ws, false))
            .await
            .expect("publish unarchived");
        wait_for_root_within(&registry, &root.path, true, &budget).await;

        let seen = collect_for(
            &mut suppressed,
            &ws.id,
            super::super::git_status_refresher::DEBOUNCE * 3,
        )
        .await;
        assert!(seen.is_empty(), "plain folder emitted git events: {seen:?}");
    }
}
