//! The startup restores, sweeps and background loops one backend runs over
//! its [`Services`]: the daemon runs them once for its one backend, and an
//! orchestrator once per tenant.
//!
//! Each step is gated by one of two [`Admission`]s, exactly as the daemon
//! gates them: `startup_work` (the backend's own upkeep, closed when a
//! startup prerequisite failed or a stop was requested) and `orchestration`
//! (agents, workspaces, hooks, scripts, schedulers, PR monitors; also closed
//! in node mode). A refused step starts nothing.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::tenant_fence::SelfFence;
use intent_services::attachment_idempotency_sweep::AttachmentIdempotencySweepJob;
use intent_services::auto_archive::AutoArchiveJob;
use intent_services::auto_retire::AutoRetireJob;
use intent_services::event_subscriptions::EventSubscriptionCatchUpJob;
use intent_services::git_root_maintenance::GitRootMaintenanceJob;
use intent_services::jobs::JobHandler;
use intent_services::pr_monitor_job::PrMonitorPollJob;
use intent_services::pr_refresh_job::PrRefreshJob;
use intent_services::primary_identity_refresh::PrimaryIdentityRefreshJob;
use intent_services::retention::{EventRetentionJob, IdempotencyReapJob, TenantSweepTiming};
use intent_services::token_usage_scan::TokenUsageScanJob;
use intent_services::tracked_changes_sweep::TrackedChangesSweepJob;
use intent_services::Services;
use tokio::task::{AbortHandle, JoinHandle};

use crate::StartupExt as _;

/// Whether a class of startup work may start, and the spawn it gates.
pub trait Admission {
    /// Whether the work may start now.
    fn allowed(&self) -> bool;

    /// Start `start`'s task when admitted; otherwise a finished no-op task,
    /// so the caller's join graph is the same either way.
    fn spawn(&self, start: impl FnOnce() -> JoinHandle<()>) -> JoinHandle<()> {
        if self.allowed() {
            start()
        } else {
            // Keep the normal cleanup join graph without constructing or
            // polling the rejected operational task.
            intent_core::spawn_daemon(async {})
        }
    }
}

/// Which admission gates a recurring background loop.
#[derive(Clone, Copy)]
enum LoopGate {
    /// The backend's own upkeep (`startup_work`), started in node mode too.
    Upkeep,
    /// Orchestration work (`orchestration`), skipped in node mode.
    Orchestration,
}

impl LoopGate {
    const fn is(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::Upkeep, Self::Upkeep) | (Self::Orchestration, Self::Orchestration)
        )
    }
}

/// One recurring background loop started by [`start_background`].
#[derive(Clone, Copy)]
struct BackgroundLoop {
    name: &'static str,
    gate: LoopGate,
    start: fn(&Services) -> JoinHandle<()>,
}

/// Every recurring background loop [`start_background`] keeps in
/// [`Background`], in start order. [`LOOPS`], [`UPKEEP_LOOPS`], and
/// [`TENANT_LOOPS`] are derived from this list so adding or removing a loop
/// updates the counts automatically.
const BACKGROUND_LOOPS: &[BackgroundLoop] = &[
    // Background PR refresh (§7.6) and PR monitors (`ws.pr.monitor`) run as
    // keyed jobs (`pr.refresh`, `pr.monitor`): see `shared_jobs`.
    // Completion-delivery worker (AS-3): wake parents holding a
    // completion watch when their delegated child finishes. No-op-safe without
    // an event bus. Held for the process lifetime and aborted on clean shutdown.
    BackgroundLoop {
        name: "completion_delivery",
        gate: LoopGate::Orchestration,
        start: Services::spawn_completion_delivery_loop,
    },
    // Auto-commit-on-idle worker (LNI-1, §5.6): subscribe to `agent:idle` and
    // commit each task-linked agent's changes with `Agent-Id:` and
    // `Linked-Note-Id:` trailers via `git_agent_commit`. No-op-safe without an
    // event bus. Aborted on clean shutdown.
    BackgroundLoop {
        name: "auto_commit",
        gate: LoopGate::Orchestration,
        start: Services::spawn_auto_commit_loop,
    },
    // Push relay publisher: idle until `push.relayEnabled` is on and a phone
    // is linked; holds the per-tenant `push-publisher` lease and releases it
    // on clean shutdown.
    BackgroundLoop {
        name: "push_publisher",
        gate: LoopGate::Orchestration,
        start: Services::spawn_push_publisher,
    },
    // Idle PR nudge worker: on `agent:idle`, make that workspace's
    // `pr.refresh` job due now (unless it ran within the idle gate) and poll
    // its stale PR monitors once, through the shared forge budget and pause.
    // No-op-safe without an event bus. Aborted on clean shutdown.
    BackgroundLoop {
        name: "idle_pr_refresh",
        gate: LoopGate::Orchestration,
        start: Services::spawn_idle_pr_refresh_loop,
    },
    // Agent-locks recompute worker (§5.19/§6.5): watch agent lifecycle, task
    // status, auto-commit policy, and tracked-change events and publish the
    // per-workspace `changes:agent-locks` snapshot when it changes. No-op-safe
    // without an event bus. Aborted on clean shutdown.
    BackgroundLoop {
        name: "agent_locks",
        gate: LoopGate::Orchestration,
        start: Services::spawn_agent_locks_loop,
    },
    // Stale tracked-change sweep (intent-hq/intent#7266) runs as the periodic
    // RuntimeHost job `git.tracked-changes-sweep`: see `shared_jobs`.
    // Script output cleanup: at startup delete the on-disk output of
    // workspaces that no longer exist, then hourly delete run logs older than
    // `scripts.outputRetentionHours` (read live; `0` disables), keeping the
    // current run of any running script. Aborted on clean shutdown.
    BackgroundLoop {
        name: "script_output_sweep",
        gate: LoopGate::Orchestration,
        start: crate::RuntimeServicesExt::spawn_script_output_sweep_loop,
    },
    // Automatic archive and automatic purge (PROTOCOL §5.1) run as jobs:
    // see `shared_jobs`.
    // Idle auto-compaction (PROTOCOL §5.5): every 30 s, compact a large idle
    // agent shortly before its prompt cache expires when
    // `agents.autoCompactEnabled` is on (read live). Started after the
    // context-usage hydration, so agents already in their window are
    // considered. Aborted on clean shutdown.
    BackgroundLoop {
        name: "auto_compact",
        gate: LoopGate::Orchestration,
        start: Services::spawn_auto_compact_loop,
    },
    BackgroundLoop {
        name: "execution_context",
        gate: LoopGate::Upkeep,
        start: crate::RuntimeServicesExt::spawn_execution_context_loop,
    },
];

const fn count_loops(loops: &[BackgroundLoop], gate: LoopGate) -> usize {
    let mut count = 0;
    let mut i = 0;
    while i < loops.len() {
        if loops[i].gate.is(gate) {
            count += 1;
        }
        i += 1;
    }
    count
}

fn start_loops(
    loops: &[BackgroundLoop],
    services: &Services,
    startup_work: &impl Admission,
    orchestration: &impl Admission,
) -> Vec<(&'static str, JoinHandle<()>)> {
    loops
        .iter()
        .map(|spec| {
            let start = spec.start;
            let handle = match spec.gate {
                LoopGate::Upkeep => startup_work.spawn(|| start(services)),
                LoopGate::Orchestration => orchestration.spawn(|| start(services)),
            };
            (spec.name, handle)
        })
        .collect()
}

/// Names of the recurring background loops started by [`start_background`], in
/// start order.
#[must_use]
pub fn background_loop_names() -> impl ExactSizeIterator<Item = &'static str> {
    BACKGROUND_LOOPS.iter().map(|spec| spec.name)
}

/// How many loops [`start_background`] keeps in [`Background`] when both
/// admissions allow them.
pub const LOOPS: usize = BACKGROUND_LOOPS.len();

/// How many of them are the backend's own upkeep (`startup_work`), started
/// in node mode too.
pub const UPKEEP_LOOPS: usize = count_loops(BACKGROUND_LOOPS, LoopGate::Upkeep);

/// The job runner a [`TenantRuntime`] adds to [`start_background`]'s loops
/// ([`start_job_runner`]). It runs the tenant's store sweeps (event
/// retention and the idempotency reaper) and the [`shared_jobs`] as jobs.
/// The desktop daemon runs the shared jobs on a runner of its own
/// ([`start_daemon_job_runner`]) and its own sweep loops from `intentd`
/// main.
pub const JOB_RUNNER_LOOPS: usize = 1;

/// How many loops a [`TenantRuntime`] keeps when both admissions allow them.
pub const TENANT_LOOPS: usize = LOOPS + JOB_RUNNER_LOOPS;

/// Restore the registries a restart left in the store, before any listener
/// serves: event subscriptions, scripts, background hooks and PR monitors
/// (orchestration). Each is best-effort: a failure is logged, never fatal.
pub async fn restore_registries(services: &Services, orchestration: &impl Admission) {
    // A replica restores nothing: the lease holder owns these registries.
    if services.refuse_owner_start("restore_registries") {
        return;
    }
    // Rehydrate persisted event subscriptions (monorepo#937) so `event.subscribe`
    // registrations survive daemon restarts; rows whose subscriber agent is
    // gone are pruned. Best-effort: a failure is logged but never aborts
    // startup (agents can re-subscribe).
    if orchestration.allowed() {
        match services.heal_event_subscriptions_on_startup().await {
            Ok(0) => {}
            Ok(loaded) => tracing::info!(
                loaded,
                "rehydrated persisted event subscriptions on startup"
            ),
            Err(e) => tracing::warn!(error = %e, "event subscription startup rehydration failed"),
        }
    }

    // Hydrate the script registry from the persisted definitions (§5.8) so
    // `script.*` survives daemon restarts. Best-effort: a failure is logged
    // but never aborts startup (scripts can still be re-created live).
    if orchestration.allowed() {
        match services.hydrate_scripts().await {
            Ok(0) => {}
            Ok(loaded) => tracing::info!(loaded, "hydrated persisted script definitions"),
            Err(e) => tracing::warn!(error = %e, "script registry hydration failed"),
        }
    }

    // Load persisted per-agent context usage (intent-hq/intent#10787) so
    // `contextUsage`, its cache expiry and `compactable` survive a restart.
    // Best-effort: the next provider report refills an agent's entry.
    if orchestration.allowed() {
        match services.hydrate_context_usages().await {
            Ok(0) => {}
            Ok(loaded) => tracing::info!(loaded, "hydrated persisted agent context usage"),
            Err(e) => tracing::warn!(error = %e, "agent context usage hydration failed"),
        }
    }

    // Background hooks and PR monitors need no restore: each active hook is a
    // `hook` job row and each monitored PR is a `pr.monitor` job row run by
    // the job runner (`jobs.reconcile-keyed` repairs drift).

    // The primary principal's GitHub identity refresh at boot
    // (intent-hq/intent#5534) runs as the one-shot job
    // `identity.primary-refresh`: see `shared_jobs`.
}

/// Seed the one-shot startup jobs (completion recovery, agent resumes,
/// event-subscription catch-up) after [`restore_registries`] and before the
/// job runner starts. Refused on a replica
/// ([`Services::refuse_owner_start`]).
pub async fn seed_startup_jobs(services: &Services, orchestration: &impl Admission) {
    if services.refuse_owner_start("seed_startup_jobs") {
        return;
    }
    if orchestration.allowed() {
        match services.seed_event_subscription_catch_up_jobs().await {
            Ok(0) => {}
            Ok(seeded) => tracing::info!(seeded, "seeded startup event-subscription catch-up jobs"),
            Err(e) => tracing::warn!(
                error = %e,
                "seeding event-subscription catch-up jobs failed"
            ),
        }
    }
}

/// The backend's startup sweeps and background loops, started under their
/// admissions.
#[must_use]
pub fn start_background(
    services: &Services,
    data_dir: &Path,
    startup_work: &impl Admission,
    orchestration: &impl Admission,
) -> Background {
    // A replica starts no sweep or loop: the lease holder runs them.
    if services.refuse_owner_start("start_background") {
        return Background {
            sweeps: Vec::new(),
            loops: Vec::new(),
            services: None,
        };
    }
    let mut sweeps = Vec::new();
    // Sweep orphaned `*.deleting-*` worktree trash dirs left behind when a
    // prior daemon crashed between the locked detach rename and the unlocked
    // recursive removal (monorepo#473). Spawned so the potentially multi-GB
    // removal never blocks startup; best-effort throughout — a failure never
    // aborts startup, and a missing workspaces root is a silent no-op.
    let services_trash_sweep = services.clone();
    sweeps.push(startup_work.spawn(|| {
        intent_core::spawn_daemon(async move {
            let removed = services_trash_sweep.sweep_orphaned_worktree_trash().await;
            if removed > 0 {
                tracing::info!(
                    removed,
                    "startup sweep removed orphaned worktree trash dirs"
                );
            }
        })
    }));
    // Sweep stale export staging dirs (workspace.export.*): export sessions
    // are in-memory only, so after a restart every leftover staging dir is an
    // orphan. Spawned + best-effort like the worktree trash sweep above.
    let services_export_sweep = services.clone();
    sweeps.push(startup_work.spawn(|| {
        intent_core::spawn_daemon(async move {
            services_export_sweep.sweep_stale_export_staging().await;
        })
    }));
    // Agent temp folders persist across an agent's relaunches, so a daemon
    // that runs for days must also reclaim the ones left idle while it runs
    // (deleted agents, agents nobody resumed). Folders a live launch holds
    // are skipped.
    let agent_tmp_sweep_root = intent_core::agent_tmp_root(data_dir);
    sweeps.push(startup_work.spawn(|| {
        intent_core::spawn_daemon(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(60 * 60));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // The first tick is immediate; startup already swept.
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let root = agent_tmp_sweep_root.clone();
                let swept = tokio::task::spawn_blocking(move || {
                    intent_core::sweep_agent_tmp_root(&root, intent_core::AGENT_TMP_MAX_IDLE)
                })
                .await;
                if let Ok(Err(e)) = swept {
                    tracing::warn!(error = %e, "agent temp sweep failed");
                }
            }
        })
    }));
    // Machines that may still run this backend's agents reconnect on their
    // own after a restart, in the background, so a machine that is down
    // never slows the start.
    let services_remote_resume = services.clone();
    sweeps.push(startup_work.spawn(|| {
        intent_core::spawn_daemon(async move {
            services_remote_resume.resume_exposed_machines().await;
        })
    }));
    Background {
        sweeps,
        loops: start_loops(BACKGROUND_LOOPS, services, startup_work, orchestration),
        services: Some(services.clone()),
    }
}

/// The jobs both daemons run, the desktop daemon on its own runner
/// ([`start_daemon_job_runner`]) and each orchestrator tenant on its tenant
/// runner ([`start_job_runner`]), on `timing`. Both runners start only
/// when `startup_work` admits.
/// - The attachment idempotency sweep ([`AttachmentIdempotencySweepJob`],
///   daily by default): backend upkeep, as the boot sweep it replaces was,
///   so node mode runs it too.
/// - The primary identity refresh ([`PrimaryIdentityRefreshJob`], one-shot,
///   seeded at each start when a forge credential (GitHub, or GitLab for the bound instance) resolves, revived when
///   dead): backend upkeep, as the startup call it replaces was, so node
///   mode runs it too.
/// - The token-usage scan ([`TokenUsageScanJob`], every 300 s by default;
///   there is no scan RPC), the auto-archive sweep ([`AutoArchiveJob`],
///   hourly by default, reading `workspace.autoArchiveIdleAfterDays` live)
///   and the auto-retire sweep ([`AutoRetireJob`], hourly by default,
///   reading `workspace.purgeArchivedAfterDays` live): orchestration work,
///   as their loops were, so none when `orchestration` refuses (node mode).
/// - The git-root maintenance ([`GitRootMaintenanceJob`], every three
///   minutes: submodule auto-detect, prune and commit-SHA backfill, active
///   workspaces each run and all of them every tenth) and the stale
///   tracked-changes sweep ([`TrackedChangesSweepJob`], every 30 minutes,
///   first after 120 s, two-pass confirmation in process memory):
///   orchestration work on the runtime host, so none in node mode.
/// - The background PR refresh ([`PrRefreshJob`]): the keyed `pr.refresh`
///   kind (class forge, one row per workspace the refresh serves, due at the
///   workspace's check interval): orchestration work, as the loop it
///   replaces was.
/// - The keyed-job reconcile
///   ([`ReconcileKeyedJobsJob`](intent_services::jobs::reconcile::ReconcileKeyedJobsJob),
///   hourly, first at once): repairs the rows of the keyed kinds, which are
///   all orchestration work, so none in node mode either.
/// - Background hooks ([`intent_svc_runtime::hook_jobs`]): the keyed `hook`
///   kind (class hook, one row per active hook) and the five-minute wake
///   outbox redelivery (`hook.wake-outbox`, upkeep, first at once):
///   orchestration work, as the rehydrate step they replace was.
#[must_use]
pub fn shared_jobs(
    orchestration: &impl Admission,
    timing: &TenantSweepTiming,
) -> Vec<Arc<dyn JobHandler>> {
    let mut jobs: Vec<Arc<dyn JobHandler>> = vec![
        Arc::new(AttachmentIdempotencySweepJob::new(
            timing.attachment_sweep_interval,
            timing.attachment_sweep_start_delay,
        )),
        Arc::new(PrimaryIdentityRefreshJob),
    ];
    if orchestration.allowed() {
        jobs.push(Arc::new(TokenUsageScanJob::new(
            timing.token_usage_scan_interval,
        )));
        jobs.push(Arc::new(AutoArchiveJob::new(
            timing.auto_archive_interval,
            timing.auto_archive_start_delay,
        )));
        jobs.push(Arc::new(AutoRetireJob::new(
            timing.auto_retire_interval,
            timing.auto_retire_start_delay,
        )));
        jobs.push(Arc::new(GitRootMaintenanceJob::new(
            timing.git_root_maintenance_interval,
            timing.git_root_maintenance_start_delay,
        )));
        jobs.push(Arc::new(TrackedChangesSweepJob::new(
            timing.tracked_changes_sweep_interval,
            timing.tracked_changes_sweep_start_delay,
        )));
        jobs.push(Arc::new(
            intent_services::jobs::reconcile::ReconcileKeyedJobsJob::new(
                intent_services::jobs::reconcile::RECONCILE_KEYED_PERIOD,
            ),
        ));
        jobs.push(Arc::new(PrRefreshJob));
        jobs.push(Arc::new(PrMonitorPollJob));
        jobs.push(Arc::new(EventSubscriptionCatchUpJob));
        jobs.extend(intent_svc_runtime::hook_job_handlers());
    }
    jobs
}

/// Start the tenant's job runner under `startup_work` (backend upkeep),
/// with the store sweeps as its jobs: event retention
/// ([`intent_services::retention::EventRetentionJob`]) and the idempotency
/// reaper ([`intent_services::retention::IdempotencyReapJob`]), plus the
/// [`shared_jobs`] that `orchestration` admits, on `timing`. Only a
/// [`TenantRuntime`] starts it; the desktop daemon runs the shared jobs on
/// [`start_daemon_job_runner`] and its own sweep loops from `intentd` main
/// (with `SQLite` pool maintenance). `None` when `startup_work` refuses
/// (nothing is counted), and on a replica, which runs no jobs
/// ([`Services::spawn_job_runner`] refuses there and counts the refusal).
///
/// Ten periodic jobs, all of the upkeep class, share its cap
/// ([`JobCaps::upkeep`](intent_services::jobs::JobCaps), 2): each job is
/// single-flight under its own lease, so no job can hold both places, and
/// the earliest due job takes the next free place: a long run delays the
/// others, it cannot starve them. The long ones are the scan,
/// the auto-archive sweep (a git check per idle workspace), the
/// auto-retire sweep (a work scan and a folder removal per due workspace),
/// the git-root maintenance (disk and git reads per due workspace)
/// and the tracked-changes sweep (git status per workspace with working rows);
/// while two of them run, the others wait for the first to end.
#[must_use]
pub fn start_job_runner(
    services: &Services,
    startup_work: &impl Admission,
    orchestration: &impl Admission,
    timing: TenantSweepTiming,
) -> Option<JoinHandle<()>> {
    if !startup_work.allowed() {
        return None;
    }
    let mut handlers: Vec<Arc<dyn JobHandler>> = vec![
        Arc::new(EventRetentionJob::new(timing)),
        Arc::new(IdempotencyReapJob::new(timing)),
    ];
    handlers.extend(shared_jobs(orchestration, &timing));
    // The two-process job tests' `test.block` kind; none in a production
    // build (intent-services without `test-hooks`).
    handlers.extend(intent_services::jobs::test_handlers_from_env());
    services.spawn_job_runner(handlers, timing.limits)
}

/// Start the desktop daemon's job runner with the [`shared_jobs`], on
/// `timing`'s job timings and limits, as an orchestrator tenant runs them
/// (one code path; the daemon reads no switch for it). The runner ends when
/// the daemon's drain closes the settings task group; hold it in a
/// [`JobRunnerSlot`] and stop it ([`JobRunnerSlot::stop`]) before the
/// loops. `None` when `startup_work` refuses. In node mode
/// (`orchestration` refused) it runs only the attachment sweep and the
/// identity refresh.
#[must_use]
pub fn start_daemon_job_runner(
    services: &Services,
    startup_work: &impl Admission,
    orchestration: &impl Admission,
    timing: TenantSweepTiming,
) -> Option<JoinHandle<()>> {
    if !startup_work.allowed() {
        return None;
    }
    services.spawn_job_runner(shared_jobs(orchestration, &timing), timing.limits)
}

type NamedLoop = (&'static str, JoinHandle<()>);

/// How long a graceful loop stop waits for a cooperative loop (one that
/// watches `settings_tasks.closed()` to release its store lease, such as
/// `push_publisher`) before aborting it.
const COOPERATIVE_LOOP_STOP_BUDGET: Duration = Duration::from_secs(2);

/// The handles of what [`start_background`] started.
pub struct Background {
    /// The other startup sweeps (finite, except the hourly agent temp
    /// sweep): the daemon lets them run until the process ends; a tenant's
    /// self-fence cancels them.
    sweeps: Vec<JoinHandle<()>>,
    /// The recurring loops, in start order, paired with their names.
    loops: Vec<NamedLoop>,
    /// The services whose `settings_tasks` signals cooperative shutdown.
    services: Option<Services>,
}

impl Background {
    /// How many loops are still running.
    #[must_use]
    pub fn loops_running(&self) -> usize {
        self.loops
            .iter()
            .filter(|(_, handle)| !handle.is_finished())
            .count()
    }

    /// Every handle: the sweeps and the loops.
    #[must_use]
    pub fn into_tasks(self) -> Vec<JoinHandle<()>> {
        let mut tasks = self.sweeps;
        tasks.extend(self.loops.into_iter().map(|(_, handle)| handle));
        tasks
    }

    /// Stop every loop's recurrence, in start order, and wait for each to
    /// end. Cooperative loops that release a store lease on settings shutdown
    /// (`push_publisher`) are given a bounded grace to exit before abort.
    /// Each admitted refresh, monitor publication, tally write, or Git
    /// commit retains its finite service writer owner.
    pub async fn stop_loops(&mut self) {
        let cooperative = self
            .services
            .as_ref()
            .is_some_and(Services::is_settings_shutting_down);
        for (name, mut handle) in self.loops.drain(..) {
            if cooperative
                && name == "push_publisher"
                && tokio::time::timeout(COOPERATIVE_LOOP_STOP_BUDGET, &mut handle)
                    .await
                    .is_ok()
            {
                continue;
            }
            handle.abort();
            let _ = handle.await;
        }
    }
}

/// One tenant's client connections: each registers its close, and the
/// tenant's self-fence closes them all. Picking the tenant a connection
/// belongs to is the listener's job.
#[derive(Clone, Default)]
pub struct ClientConnections(Arc<Mutex<Connections>>);

#[derive(Default)]
struct Connections {
    next: u64,
    open: HashMap<u64, Box<dyn FnOnce() + Send>>,
    closed: bool,
}

/// A registered connection, for [`ClientConnections::remove`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnectionId(u64);

impl ClientConnections {
    /// Register a connection's `close`. After [`Self::close_all`] the
    /// connection is closed at once and `None` is returned.
    pub fn register(&self, close: impl FnOnce() + Send + 'static) -> Option<ConnectionId> {
        let mut connections = lock(&self.0);
        if connections.closed {
            drop(connections);
            close();
            return None;
        }
        connections.next += 1;
        let id = connections.next;
        connections.open.insert(id, Box::new(close));
        Some(ConnectionId(id))
    }

    /// Forget a connection that ended on its own.
    pub fn remove(&self, id: ConnectionId) {
        lock(&self.0).open.remove(&id.0);
    }

    /// How many connections are open.
    #[must_use]
    pub fn len(&self) -> usize {
        lock(&self.0).open.len()
    }

    /// Whether none is open.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether [`Self::close_all`] ran.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        lock(&self.0).closed
    }

    /// Close every connection and refuse new ones. Returns how many were
    /// closed.
    #[must_use = "the count says how many connections the close reached"]
    pub fn close_all(&self) -> usize {
        let open: Vec<_> = {
            let mut connections = lock(&self.0);
            connections.closed = true;
            connections.open.drain().map(|(_, close)| close).collect()
        };
        let closed = open.len();
        for close in open {
            close();
        }
        closed
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// One tenant's running work, handed to its self-fence: what
/// [`restore_registries`] and [`start_background`] start, the tenant's
/// client connections and machine links, and its agents and PTYs.
pub struct TenantRuntime {
    connections: ClientConnections,
    tasks: Vec<AbortHandle>,
    loops: Vec<AbortHandle>,
    running: Loops,
    recovery: Recovery,
}

/// The tenant's loops, stopped by a graceful stop or the self-fence.
#[derive(Clone, Default)]
struct Loops {
    running: Arc<Mutex<Vec<NamedLoop>>>,
    /// Abort handles kept outside `joining` so the self-fence (`Self::stop`)
    /// cancels a cooperative loop immediately even while `stop_graceful` is
    /// waiting on it.
    aborts: Arc<Mutex<Vec<AbortHandle>>>,
    /// The job runner ([`start_job_runner`]), kept apart from the other
    /// loops so a graceful stop can let it end on its own
    /// ([`JobRunnerSlot::stop`]) before anything aborts it.
    job_runner: JobRunnerSlot,
    /// Held while a stop joins the loops: a stop that overlaps it waits
    /// for the same joins.
    joining: Arc<tokio::sync::Mutex<()>>,
    /// The services whose `settings_tasks` signals cooperative shutdown.
    services: Option<Services>,
}

impl Loops {
    async fn stop(&self) {
        self.job_runner.abort().await;
        for abort in std::mem::take(&mut *lock(&self.aborts)) {
            abort.abort();
        }
        let _joining = self.joining.lock().await;
        let loops = std::mem::take(&mut *lock(&self.running));
        for (_, handle) in loops {
            handle.abort();
            let _ = handle.await;
        }
    }

    async fn stop_graceful(&self) {
        let _joining = self.joining.lock().await;
        self.job_runner.abort().await;
        let cooperative = self
            .services
            .as_ref()
            .is_some_and(Services::is_settings_shutting_down);
        let loops = std::mem::take(&mut *lock(&self.running));
        for (name, mut handle) in loops {
            if cooperative
                && name == "push_publisher"
                && tokio::time::timeout(COOPERATIVE_LOOP_STOP_BUDGET, &mut handle)
                    .await
                    .is_ok()
            {
                continue;
            }
            handle.abort();
            let _ = handle.await;
        }
        lock(&self.aborts).clear();
    }
}

/// The margin [`JobRunnerSlot`] adds to the runner's worst-case stop, for
/// its own scheduling.
const JOB_RUNNER_STOP_MARGIN: Duration = Duration::from_secs(1);

/// How long [`JobRunnerSlot::stop`] waits for a runner on `limits`: its
/// worst-case stop (the release of a lease a cut-short pass held, then its
/// runs, each within [`JobLimits::stop_grace`]), plus a margin.
///
/// [`JobLimits::stop_grace`]: intent_services::jobs::JobLimits::stop_grace
#[must_use]
pub fn job_runner_stop_budget(limits: &intent_services::jobs::JobLimits) -> Duration {
    limits
        .stop_grace
        .saturating_mul(2)
        .saturating_add(JOB_RUNNER_STOP_MARGIN)
}

/// [`job_runner_stop_budget`] on the default limits, for budgets fixed at
/// compile time (the orchestrator's drain budget).
pub const DEFAULT_JOB_RUNNER_STOP_BUDGET: Duration = Duration::from_secs(
    2 * intent_services::jobs::DEFAULT_STOP_GRACE.as_secs() + JOB_RUNNER_STOP_MARGIN.as_secs(),
);

/// A tenant's job runner ([`Services::spawn_job_runner`]) and its two
/// stops: a graceful stop lets it end on its own ([`Self::stop`]), the
/// self-fence aborts it ([`Self::abort`]). Neither waits on the other: an
/// abort during a graceful stop's wait takes effect at once.
#[derive(Clone, Default)]
pub struct JobRunnerSlot {
    handle: Arc<Mutex<Option<JoinHandle<()>>>>,
    abort: Arc<Mutex<Option<AbortHandle>>>,
    budget: Duration,
}

impl JobRunnerSlot {
    /// Hold `runner`, started on `limits` (`None`: no runner, both stops
    /// do nothing).
    #[must_use]
    pub fn new(runner: Option<JoinHandle<()>>, limits: &intent_services::jobs::JobLimits) -> Self {
        Self {
            abort: Arc::new(Mutex::new(runner.as_ref().map(JoinHandle::abort_handle))),
            handle: Arc::new(Mutex::new(runner)),
            budget: job_runner_stop_budget(limits),
        }
    }

    /// The runner's abort handle, while it has not been stopped.
    #[must_use]
    pub fn abort_handle(&self) -> Option<AbortHandle> {
        lock(&self.abort).clone()
    }

    /// Stop the runner cooperatively: close `services`' settings task
    /// group (the drain), then wait for the runner to end. It takes no more
    /// jobs, tells its runs to stop and waits for them to release their job
    /// leases, so the next owner (a replica that claims the tenant, or the
    /// next start) takes those jobs at once. Past [`job_runner_stop_budget`]
    /// the runner is aborted and its leases lapse after their TTL. A no-op
    /// once it stopped.
    pub fn stop(
        &self,
        services: &Services,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let services = services.clone();
        let slot = self.clone();
        async move {
            services.begin_settings_shutdown();
            slot.join().await;
        }
    }

    /// Wait for the runner to end within the budget, then abort it.
    async fn join(&self) {
        // Taken out of the slot, so an abort meanwhile never waits on this
        // join: it uses the abort handle.
        let Some(mut handle) = lock(&self.handle).take() else {
            return;
        };
        if tokio::time::timeout(self.budget, &mut handle)
            .await
            .is_err()
        {
            tracing::warn!(
                budget_ms = self.budget.as_millis(),
                "the job runner did not stop in time; aborting it (its job leases lapse)"
            );
            handle.abort();
            let _ = handle.await;
        }
        lock(&self.abort).take();
    }

    /// Abort the runner (the self-fence: the fence refuses its releases
    /// anyway) and join it unless a graceful stop holds the join; a no-op
    /// once it stopped.
    pub async fn abort(&self) {
        if let Some(abort) = lock(&self.abort).take() {
            abort.abort();
        }
        let handle = lock(&self.handle).take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
    }
}

/// The tenant's startup recovery (the completion reconcile, then the
/// interrupted-agent resume): run one after the other, stopped between
/// operations and joined by the self-fence.
#[derive(Clone)]
struct Recovery {
    stop: Arc<tokio::sync::watch::Sender<bool>>,
    running: Arc<Mutex<Option<JoinHandle<()>>>>,
    /// Held while a drain joins the reconcile: a drain that overlaps it
    /// (a graceful stop and the fence) waits for the same join.
    joining: Arc<tokio::sync::Mutex<()>>,
    /// How many recovery steps have not finished yet.
    pending: Arc<tokio::sync::watch::Sender<usize>>,
}

impl Default for Recovery {
    fn default() -> Self {
        Self {
            stop: Arc::new(tokio::sync::watch::channel(false).0),
            running: Arc::default(),
            joining: Arc::default(),
            pending: Arc::new(tokio::sync::watch::channel(0).0),
        }
    }
}

/// Counts one recovery step as finished when dropped, even when it is
/// aborted or panics.
struct StepDone(Arc<tokio::sync::watch::Sender<usize>>);

impl Drop for StepDone {
    fn drop(&mut self) {
        self.0.send_modify(|pending| *pending -= 1);
    }
}

impl Recovery {
    fn stopping(&self) -> tokio::sync::watch::Receiver<bool> {
        self.stop.subscribe()
    }

    /// Run `step` once the steps held so far have finished. Each step
    /// watches [`Self::stopping`] itself, so a stop request ends it between
    /// operations.
    fn then(&self, step: impl std::future::Future<Output = ()> + Send + 'static) {
        let mut running = lock(&self.running);
        let previous = running.take();
        self.pending.send_modify(|pending| *pending += 1);
        let done = StepDone(self.pending.clone());
        *running = Some(intent_core::spawn_daemon(async move {
            let _done = done;
            if let Some(previous) = previous {
                let _ = previous.await;
            }
            step.await;
        }));
    }

    async fn finished(&self) {
        let _ = self
            .pending
            .subscribe()
            .wait_for(|pending| *pending == 0)
            .await;
    }

    async fn drain(&self) {
        self.stop.send_replace(true);
        let _joining = self.joining.lock().await;
        let running = lock(&self.running).take();
        if let Some(running) = running {
            let _ = running.await;
        }
    }
}

impl TenantRuntime {
    /// Restore and start the tenant's work over `services`, as the daemon
    /// does for its one backend, and register all of it on `runner`, the
    /// tenant's self-fence, which stops it in the fence's order: the
    /// client connections, the machine links (with the remote feature's
    /// cloud supervisor and home-move runners), then the tasks (every sweep
    /// and loop started here is cancelled, then the PTYs, the host
    /// commands and the agent manager are shut down).
    ///
    /// Beyond [`start_background`] it runs the tenant's job runner, with
    /// the store sweeps and the shared jobs ([`start_job_runner`]), on their
    /// default timing.
    pub async fn start(
        services: &Services,
        data_dir: &Path,
        startup_work: &impl Admission,
        orchestration: &impl Admission,
        runner: &mut SelfFence,
    ) -> Self {
        Self::start_with_sweeps(
            services,
            data_dir,
            startup_work,
            orchestration,
            runner,
            TenantSweepTiming::default(),
        )
        .await
    }

    /// [`Self::start`], with the store sweep jobs on `sweeps`' timing.
    pub async fn start_with_sweeps(
        services: &Services,
        data_dir: &Path,
        startup_work: &impl Admission,
        orchestration: &impl Admission,
        runner: &mut SelfFence,
        sweeps: TenantSweepTiming,
    ) -> Self {
        // A replica has no tenant runtime: it registers nothing on `runner`.
        if services.refuse_owner_start("TenantRuntime::start") {
            return Self {
                connections: ClientConnections::default(),
                tasks: Vec::new(),
                loops: Vec::new(),
                running: Loops::default(),
                recovery: Recovery::default(),
            };
        }
        let connections = ClientConnections::default();
        let closing = connections.clone();
        runner.on_client_connections(move || async move {
            let closed = closing.close_all();
            tracing::info!(closed, "self-fence: closed the tenant's client connections");
        });
        let links = services.clone();
        runner.on_machine_links(move || async move {
            if let Some(feature) = crate::remote::RemoteServicesExt::remote_feature(&links) {
                feature.close_links();
                // The cloud supervisor, home moves and detached cloud calls
                // end with the links: none may call a provider after this.
                feature.background_stopped().await;
            }
        });
        restore_registries(services, orchestration).await;
        seed_startup_jobs(services, orchestration).await;
        let mut background = start_background(services, data_dir, startup_work, orchestration);
        let job_runner = JobRunnerSlot::new(
            start_job_runner(services, startup_work, orchestration, sweeps),
            &sweeps.limits,
        );
        let loops = background
            .loops
            .iter()
            .map(|(_, handle)| handle.abort_handle())
            .chain(job_runner.abort_handle())
            .collect();
        // The loops stay with the runtime, so a graceful stop can end them
        // before it drains the store writers (`Self::stop_loops`).
        let aborts: Vec<AbortHandle> = background
            .loops
            .iter()
            .map(|(_, handle)| handle.abort_handle())
            .collect();
        let running = Loops {
            running: Arc::new(Mutex::new(std::mem::take(&mut background.loops))),
            aborts: Arc::new(Mutex::new(aborts)),
            job_runner,
            joining: Arc::default(),
            services: Some(services.clone()),
        };
        let mut tasks: Vec<AbortHandle> = lock(&running.running)
            .iter()
            .map(|(_, handle)| handle.abort_handle())
            .chain(running.job_runner.abort_handle())
            .collect();
        for task in background.into_tasks() {
            tasks.push(task.abort_handle());
            runner.adopt_task(task);
        }
        let stopping = services.clone();
        let recovery = Recovery::default();
        let draining = recovery.clone();
        let looping = running.clone();
        runner.on_tasks(move || async move {
            // Before the agent manager stops: a wake the reconcile admitted
            // finishes (its durable claim is never stranded); later ones are
            // skipped.
            draining.drain().await;
            looping.stop().await;
            stopping.shutdown_pty_sessions().await;
            stopping.host_exec_runtime().shutdown().await;
            if let Some(manager) = stopping.agent_manager() {
                manager.shutdown().await;
            }
        });
        Self {
            connections,
            tasks,
            loops,
            running,
            recovery,
        }
    }

    /// Stop every loop's recurrence and wait for each to end, as `intentd`
    /// stops its loops before it drains its store writers. Cooperative loops
    /// (`push_publisher`) get a bounded grace to release their store lease
    /// before abort. Admitted work keeps its finite writer owner. The
    /// self-fence does it again (a no-op by then).
    pub fn stop_loops(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let running = self.running.clone();
        async move { running.stop_graceful().await }
    }

    /// Stop the job runner cooperatively ([`JobRunnerSlot::stop`]), as a
    /// graceful stop does before [`Self::stop_loops`].
    pub fn stop_job_runner(
        &self,
        services: &Services,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        self.running.job_runner.stop(services)
    }

    /// Reconcile the completion bookkeeping restored at start
    /// (`Services::prepare_startup_completion_recovery`) on a task of its
    /// own: deliver what finished while no one served the backend. The
    /// tenant's self-fence drains it before the agent manager stops, as
    /// `intentd` joins it.
    pub fn reconcile_completions(
        &self,
        services: &Services,
        completions: intent_services::StartupCompletionRecovery,
    ) {
        let services = services.clone();
        let stopping = self.recovery.stopping();
        self.recovery.then(async move {
            services
                .reconcile_startup_completions(completions, &stopping)
                .await;
        });
    }

    /// Resume the agents a stop interrupted (`candidates`, from
    /// `Services::prepare_startup_resume`) on a task of its own, after the
    /// completion reconcile, as `intentd` does at start. The tenant's
    /// self-fence stops it between agents and joins it before the agent
    /// manager stops.
    pub fn resume_interrupted(
        &self,
        services: &Services,
        candidates: intent_services::StartupResumeCandidates,
    ) {
        let services = services.clone();
        let stopping = self.recovery.stopping();
        self.recovery.then(async move {
            crate::resume::run_startup_resume_sweep(&services, candidates, stopping).await;
        });
    }

    /// Wait until the tenant's startup recovery (completion reconcile and
    /// interrupted-agent resume) has finished or was stopped.
    pub async fn recovered(&self) {
        self.recovery.finished().await;
    }

    /// Stop the startup reconcile between operations and join it. A
    /// graceful stop runs it once admission is closed, before the agent
    /// checkpoint; the self-fence does it again (a no-op by then).
    pub fn drain_reconcile(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let recovery = self.recovery.clone();
        async move { recovery.drain().await }
    }

    /// The tenant's client connections.
    #[must_use]
    pub fn connections(&self) -> &ClientConnections {
        &self.connections
    }

    /// How many of the tenant's tasks are still running.
    #[must_use]
    pub fn tasks_running(&self) -> usize {
        self.tasks.iter().filter(|task| !task.is_finished()).count()
    }

    /// How many of the tenant's loops are still running.
    #[must_use]
    pub fn loops_running(&self) -> usize {
        self.loops.iter().filter(|task| !task.is_finished()).count()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    fn slot(runner: JoinHandle<()>, budget: Duration) -> JobRunnerSlot {
        JobRunnerSlot {
            abort: Arc::new(Mutex::new(Some(runner.abort_handle()))),
            handle: Arc::new(Mutex::new(Some(runner))),
            budget,
        }
    }

    /// The self-fence's abort never waits behind a graceful stop's join:
    /// while the stop waits on a runner that does not end, the loops' stop
    /// aborts it at once, and the graceful stop then returns too.
    #[tokio::test]
    async fn the_fences_abort_does_not_wait_for_a_graceful_stop() {
        let runner = tokio::spawn(std::future::pending::<()>());
        let probe = runner.abort_handle();
        let loops = Loops {
            job_runner: slot(runner, Duration::from_secs(3600)),
            ..Loops::default()
        };
        let graceful = tokio::spawn({
            let slot = loops.job_runner.clone();
            async move { slot.join().await }
        });
        // The graceful stop holds the join (taken out of the slot).
        while lock(&loops.job_runner.handle).is_some() {
            tokio::task::yield_now().await;
        }
        // Returns without waiting for the graceful stop's hour-long budget:
        // a regression fails here instead of hanging.
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            loops.stop(),
        )
        .await
        .expect("the fence's stop does not wait for the graceful join");
        graceful
            .await
            .expect("the graceful stop returns once aborted");
        assert!(probe.is_finished(), "the fence aborted the runner");
    }

    /// The self-fence's abort also cancels a cooperative `push_publisher` loop
    /// immediately while `stop_graceful` is waiting on its grace budget.
    #[tokio::test]
    async fn the_fences_abort_cancels_a_waiting_cooperative_loop_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("svc.db"))
            .await
            .unwrap();
        let services = Services::new_isolated(store);
        services.begin_settings_shutdown();

        let stuck = tokio::spawn(std::future::pending::<()>());
        let probe = stuck.abort_handle();
        let loops = Loops {
            running: Arc::new(Mutex::new(vec![("push_publisher", stuck)])),
            aborts: Arc::new(Mutex::new(vec![probe.clone()])),
            services: Some(services),
            ..Loops::default()
        };
        let graceful = tokio::spawn({
            let loops = loops.clone();
            async move { loops.stop_graceful().await }
        });
        while !lock(&loops.running).is_empty() {
            tokio::task::yield_now().await;
        }
        // Must complete far below the 2 s COOPERATIVE_LOOP_STOP_BUDGET.
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(500)),
            loops.stop(),
        )
        .await
        .expect("the fence aborts the cooperative loop without waiting for its grace budget");
        graceful.await.expect("graceful stop returns once aborted");
        assert!(
            probe.is_finished(),
            "the fence aborted the cooperative loop"
        );
    }

    /// Past its budget the runner is aborted (its job leases lapse), so a
    /// stuck runner cannot hold up the drain.
    #[tokio::test]
    async fn a_job_runner_past_its_budget_is_aborted() {
        let runner = tokio::spawn(std::future::pending::<()>());
        let probe = runner.abort_handle();
        slot(runner, Duration::from_millis(10)).join().await;
        assert!(probe.is_finished(), "the runner was aborted");
    }

    /// The budget covers the runner's worst case: a pending lease release
    /// and its runs, each within the stop grace.
    #[test]
    fn the_stop_budget_covers_two_stop_graces() {
        let limits = intent_services::jobs::JobLimits::default();
        assert_eq!(
            job_runner_stop_budget(&limits),
            limits.stop_grace * 2 + JOB_RUNNER_STOP_MARGIN
        );
        assert_eq!(
            job_runner_stop_budget(&limits),
            DEFAULT_JOB_RUNNER_STOP_BUDGET
        );
    }

    /// The fence's drain tells the reconcile to stop and waits until it
    /// has: an operation it already admitted finishes first.
    #[tokio::test]
    async fn the_drain_stops_the_reconcile_and_waits_for_it() {
        let recovery = Recovery::default();
        let mut stopping = recovery.stopping();
        let finished = Arc::new(AtomicBool::new(false));
        let done = finished.clone();
        recovery.then(async move {
            let _ = stopping.wait_for(|stop| *stop).await;
            // The admitted operation's last step, after the stop request.
            tokio::task::yield_now().await;
            done.store(true, Ordering::SeqCst);
        });
        recovery.drain().await;
        assert!(
            finished.load(Ordering::SeqCst),
            "the drain joined the reconcile"
        );
        // Draining again (nothing held) returns at once.
        recovery.drain().await;
    }

    /// A graceful drain and the fence's drain overlap: the fence's waits
    /// for the same reconcile, so its tasks step cannot report a clean stop
    /// while the reconcile still runs; past its budget it records an
    /// overrun.
    #[tokio::test(start_paused = true)]
    async fn overlapping_drains_wait_for_the_same_reconcile() {
        use intent_core::tenant_fence::{FenceStep, SelfFence, TenantFence};

        let recovery = Recovery::default();
        let (release, held) = tokio::sync::oneshot::channel::<()>();
        recovery.then(async move {
            let _ = held.await;
        });
        let graceful = tokio::spawn({
            let recovery = recovery.clone();
            async move { recovery.drain().await }
        });
        // The graceful drain has taken the reconcile and waits for it.
        tokio::task::yield_now().await;
        let second = recovery.clone();
        assert!(
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_millis(50)),
                second.drain()
            )
            .await
            .is_err(),
            "a second drain waits for the held reconcile"
        );

        let fence = TenantFence::new();
        let mut runner = SelfFence::new(fence.clone()).with_step_budget(Duration::from_millis(100));
        let draining = recovery.clone();
        runner.on_tasks(move || async move { draining.drain().await });
        fence.fire("lease lost");
        let report = runner.run().await;
        assert!(
            report.overran.contains(&FenceStep::Tasks),
            "the fence's tasks step overran while the reconcile ran: {report:?}"
        );

        let _ = release.send(());
        graceful.await.unwrap();
        recovery.drain().await;
    }

    struct FixedAdmission(bool);

    impl Admission for FixedAdmission {
        fn allowed(&self) -> bool {
            self.0
        }
    }

    fn dummy_loop(_services: &Services) -> JoinHandle<()> {
        tokio::spawn(std::future::pending::<()>())
    }

    /// Adding loops to a list updates both the derived counts and what
    /// `start_loops` spawns under every admission pair, with no separate
    /// count constant to keep in sync.
    #[tokio::test]
    async fn derived_counts_and_spawns_follow_the_loop_list() {
        assert_eq!(
            count_loops(BACKGROUND_LOOPS, LoopGate::Upkeep)
                + count_loops(BACKGROUND_LOOPS, LoopGate::Orchestration),
            LOOPS
        );

        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("svc.db"))
            .await
            .unwrap();
        let services = Services::new_isolated(store);

        let base = [
            BackgroundLoop {
                name: "base_orch",
                gate: LoopGate::Orchestration,
                start: dummy_loop,
            },
            BackgroundLoop {
                name: "base_upkeep",
                gate: LoopGate::Upkeep,
                start: dummy_loop,
            },
        ];
        let mut with_extra = base.to_vec();
        with_extra.push(BackgroundLoop {
            name: "extra_orch",
            gate: LoopGate::Orchestration,
            start: dummy_loop,
        });
        with_extra.push(BackgroundLoop {
            name: "extra_upkeep",
            gate: LoopGate::Upkeep,
            start: dummy_loop,
        });

        assert_eq!(with_extra.len(), base.len() + 2);
        assert_eq!(
            count_loops(&with_extra, LoopGate::Upkeep),
            count_loops(&base, LoopGate::Upkeep) + 1
        );
        assert_eq!(
            count_loops(&with_extra, LoopGate::Orchestration),
            count_loops(&base, LoopGate::Orchestration) + 1
        );

        for (upkeep, orch, expected) in [
            (false, false, 0),
            (true, false, count_loops(&with_extra, LoopGate::Upkeep)),
            (
                false,
                true,
                count_loops(&with_extra, LoopGate::Orchestration),
            ),
            (true, true, with_extra.len()),
        ] {
            let mut bg = Background {
                sweeps: Vec::new(),
                loops: start_loops(
                    &with_extra,
                    &services,
                    &FixedAdmission(upkeep),
                    &FixedAdmission(orch),
                ),
                services: None,
            };
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            assert_eq!(bg.loops_running(), expected);
            bg.stop_loops().await;
            assert_eq!(bg.loops_running(), 0);
        }
    }
}
