//! `script.*` reconciled onto the unified `intent-pty` host (§5.8, §12.2).
//!
//! Ports `script-process-manager.ts` so scripts run as real PTYs in the *same*
//! [`PtyHost`] that backs `terminal.*` — there is no separate process-spawning
//! path. Script PTYs are omitted from `terminal.list` because scripts have their
//! own runtime UI. Every output byte is also written, on the PTY reader thread,
//! to the run's on-disk log (`<data_dir>/script-output/...`), which is what
//! `script.output` reads; the PTY keeps only a small scrollback and its session
//! is released once the run exits. `service` scripts auto-restart per the ported backoff
//! policy; `command` scripts run once. Service output is scanned for a local
//! dev-server URL, surfaced on the `script:state` event for the `forward.*`
//! hook. Live output streams as `script:output` (base64 `chunk`).

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use base64::Engine as _;
use intent_core::ansi::strip_ansi;
use intent_core::events::{SCRIPT_CHANGED, SCRIPT_OUTPUT, SCRIPT_STATE};
use intent_core::{
    now_iso, Error, Result, Script, ScriptCreateParams, ScriptMode, ScriptRuntimeState,
    ScriptStartedBy, ScriptStatus, WorkspaceId,
};
use intent_pty::{
    ExitWait, OutputChunk, OutputSink, PtyExit, PtyHost, PtyId, SpawnSpec, TailOutput,
};
use intent_services::feature_api::pagination::{
    tail_within_json_bytes, OUTPUT_TAIL_MAX_JSON_BYTES,
};
use intent_store::{NewEvent, Store};
use serde_json::{json, Value};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::MissedTickBehavior;

mod home_runs;

/// The PTYs of home runs (nodeProtocol 19) until released, shared by every
/// manager view.
pub(crate) type HomePtys = Arc<std::sync::Mutex<HashSet<PtyId>>>;
mod lifecycle;
pub(crate) mod machine_runs;
mod monitors;
pub(crate) mod readiness;
mod retirement;
use lifecycle::RunLease;

use crate::script_output_store::ScriptOutputStore;
use intent_services::feature_api::events::EventBus;
use intent_services::feature_api::feature_ports::CommandScriptActivity;
use intent_services::feature_api::runtime_config::ScriptParks;
#[cfg(test)]
use intent_services::feature_api::runtime_config::SupervisePark;
use intent_services::feature_api::shell::{default_shell, scrubbed_env_vars_except, shell_args};
use intent_services::feature_api::{publish_event, publish_event_transient, system_actor};

/// Delay before an auto-restart attempt (mirrors `AUTO_RESTART_DELAY_MS`).
const AUTO_RESTART_DELAY: Duration = Duration::from_secs(1);
/// Max consecutive auto-restarts for a service (mirrors `AUTO_RESTART_MAX_RETRIES`).
const AUTO_RESTART_MAX_RETRIES: u32 = 5;

/// TTL of the monitor an agent's `ws.script.start` / `ws.script.restart`
/// arms by default (see `WorkspaceApi::script_start_monitor`). Long enough for
/// a slow gate on a loaded host; on expiry the agent is still woken.
pub(crate) const AUTO_START_MONITOR_TTL_MS: i64 = 6 * 60 * 60 * 1000;
/// How often the streamer polls for a natural process exit (mirrors `terminal_ops`).
const EXIT_POLL: Duration = Duration::from_millis(25);
/// How often a running service's `servedPorts` is re-read from the host's
/// listening sockets (`guestServicePreview: 1`).
const SERVED_PORTS_POLL: Duration = Duration::from_secs(2);
/// `exitCode` sentinel written whenever a run ends without an observable
/// status: the terminal state is total — `exited` always carries a code — and
/// `-1` (impossible for a real process) marks the code as unknown; `error`
/// names the cause.
pub(crate) const EXIT_CODE_UNOBSERVABLE: i64 = -1;
/// `error` written with [`EXIT_CODE_UNOBSERVABLE`] when the child is gone but
/// the host never yielded its status (reaped out of band, session torn down
/// under the supervisor, `waitpid` failure).
pub(crate) const EXIT_UNOBSERVABLE_ERROR: &str = "exit status unobservable";
/// `error` written with [`EXIT_CODE_UNOBSERVABLE`] on boot for a command-mode
/// script that was running when the previous daemon process stopped.
pub(crate) const LOST_AT_DAEMON_STOP_ERROR: &str =
    "lost: the daemon stopped while the script was running";

/// The `exitCode` a finished run reports — one rule for both surfaces, the
/// runtime state (`mark_exited`) and the `script.run` result envelope: the
/// real code when the host observed the status, else
/// [`EXIT_CODE_UNOBSERVABLE`] (no `PtyExit` at all, or one the host latched
/// as unobserved — its placeholder code is never surfaced as real).
fn terminal_exit_code(exit: Option<&PtyExit>) -> i64 {
    match exit {
        Some(e) if e.observed => i64::from(e.exit_code),
        _ => EXIT_CODE_UNOBSERVABLE,
    }
}
/// Backstop on awaiting supervisor settles during shutdown `stop_all`
/// (monorepo#1526): their PTYs are already dead, so they normally settle in
/// milliseconds — this bound only guards a wedged supervisor from stalling
/// daemon shutdown past the FE sidecar's kill grace.
const SHUTDOWN_SETTLE_GRACE: Duration = Duration::from_secs(2);
/// In-memory scrollback for a script PTY. The full output goes to the run's
/// on-disk log; this only backs a late live attach.
const SCRIPT_SCROLLBACK_BYTES: usize = 64 * 1024;
/// Trailing bytes of the run log returned as `script.run`'s `output` (the
/// former whole-scrollback bound).
const RUN_RESULT_OUTPUT_BYTES: u64 = 512 * 1024;
/// Row JSON a full-view `script.list` page may carry (always at least one
/// row), keeping the frame under the 500 KiB read payload budget.
const FULL_PAGE_MAX_BYTES: usize = 480_000;
/// Room left for the page envelope (`{"scripts":[…],"nextCursor":…}`)
/// when one oversized row is fitted on its own.
const LIST_ENVELOPE_RESERVE: usize = 1024;

/// Where one PTY's output sits in its run's log: PTY byte `n` is run stream
/// position `base + n` (the sink logs exactly the bytes the PTY fans out).
#[derive(Debug, Clone)]
struct OutputCursor {
    pty: PtyId,
    run: String,
    base: u64,
}

/// In-memory bookkeeping for one managed script (definition + runtime + the live
/// PTY + supervisor task). Held in the shared registry on [`Services`].
///
/// [`Services`]: intent_services::feature_api::Services
pub(crate) struct ManagedScript {
    def: Script,
    state: ScriptRuntimeState,
    pty_id: Option<PtyId>,
    monitor_attempt: Option<PtyId>,
    /// Stream position of the run log where `monitor_attempt`'s output starts.
    output_cursor: Option<OutputCursor>,
    stopped_by_user: bool,
    supervisor: Option<tokio::task::JoinHandle<()>>,
    /// Identity stamp assigned at every registry insertion and admitted run:
    /// a supervisor captures the generation of the entry it was started for,
    /// and every later status write validates it, so a supervisor spawned
    /// against a removed+recreated entry (same key, new generation) can never
    /// latch its PTY or state onto the recreated entry.
    generation: u64,
    /// Set by hydration for a command-mode script whose `was_running` marker
    /// was still persisted (the daemon stopped mid-run): the runtime state
    /// carries the `exited`/`-1`/[`LOST_AT_DAEMON_STOP_ERROR`] reading and
    /// the marker is still set. Cleared — with the marker — by the next
    /// start (whether its launch succeeds or fails), or by a `stop` (the
    /// dismiss).
    lost_at_daemon_stop: bool,
    /// Set by `stop_all` on entries that were running or still carried a
    /// previous boot's recovery marker when shutdown began. Exit and refused
    /// registration then preserve that marker for the next boot. This
    /// is what covers a `script.run` command — its completion task has no
    /// supervisor handle for the sweep to await, so its exit could otherwise
    /// land after the sweep's marker write and erase it.
    running_at_shutdown: bool,
    run_reserved: Option<Arc<tokio::sync::Notify>>,
    /// Durable command admission token; consumed only by CAS settlement or abandonment.
    run_id: Option<String>,
    /// Generation allowed to report this token; absent during restart teardown.
    run_generation: Option<u64>,
    cancellation: Option<&'static str>,
    /// Terminal result awaiting the owned finalizer; never cleared by a waiter.
    pending_result: Option<intent_core::ScriptLastRun>,
    /// Readiness check results of the current process attempt.
    check: readiness::AttemptCheck,
}

impl ManagedScript {
    /// The published runtime snapshot: the state plus its derived readiness.
    fn runtime(&self) -> ScriptRuntimeState {
        let mut state = self.state.clone();
        readiness::project(&self.def, self.pty_id, &self.check, &mut state);
        state
    }
}

/// A still-current process attempt, as seen by its health check.
struct LiveAttempt {
    detected_url: Option<String>,
}

/// Aborts a per-attempt task when the attempt's supervisor frame ends.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Process-wide monotonic counter behind [`ManagedScript::generation`]. Every
/// registry insertion and admitted start/run takes a fresh
/// value, so two entries under the same key over time are always
/// distinguishable.
static SCRIPT_GENERATION: AtomicU64 = AtomicU64::new(0);

/// Next unique generation stamp for a registry insertion.
fn next_generation() -> u64 {
    SCRIPT_GENERATION.fetch_add(1, Ordering::Relaxed)
}

/// The shared registry of scripts, keyed by `(workspace_id, script_id)` so a
/// workspace ownership cannot cross runtime keys. Persisted definition IDs are
/// globally unique; this registry does not permit duplicate public definitions.
pub(crate) type ScriptRegistry = Arc<Mutex<HashMap<(WorkspaceId, String), ManagedScript>>>;

/// [`CommandScriptActivity`] over `registry` (one registry lock) plus the
/// registry-wide settlement stamp in `locks`.
pub(crate) fn command_activity(
    registry: &ScriptRegistry,
    locks: &ScriptLocks,
) -> CommandScriptActivity {
    let in_flight = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .values()
        .filter(|m| command_in_flight(m))
        .count();
    CommandScriptActivity {
        in_flight,
        last_settled_at: locks.command_settled_at(),
    }
}

/// A command-mode run is admitted and not yet durably settled, or its
/// process is live. Service-mode scripts never count.
fn command_in_flight(m: &ManagedScript) -> bool {
    m.def.mode == ScriptMode::Command
        && (m.run_id.is_some()
            || matches!(
                m.state.status,
                ScriptStatus::Starting | ScriptStatus::Running | ScriptStatus::Restarting
            ))
}

/// Whether `workspace_id` has a command run in flight ([`command_in_flight`]),
/// the `Workspace.scriptsRunning` derivation (§5.1). One registry lock.
pub(crate) fn workspace_command_running(
    registry: &ScriptRegistry,
    workspace_id: &WorkspaceId,
) -> bool {
    registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .any(|((ws, _), m)| ws == workspace_id && command_in_flight(m))
}

/// Shared async locks for workspace bootstrap and script definition updates.
/// Bootstrap is workspace-scoped; updates use the durable script id across
/// all workspaces, matching the store's primary key and legacy owner moves.
#[derive(Clone, Default)]
pub(crate) struct ScriptLocks {
    pub(crate) monitor_maintenance: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) monitor_lane: Arc<AsyncMutex<()>>,
    pub(crate) monitor_workers: Arc<Mutex<HashMap<intent_core::AgentId, String>>>,
    pub(crate) monitor_completions: Arc<Mutex<HashSet<(intent_core::AgentId, String)>>>,
    monitor_windows: Arc<Mutex<HashMap<String, monitors::Window>>>,
    hydration: Arc<AsyncMutex<()>>,
    workspaces: Arc<Mutex<HashMap<WorkspaceId, Arc<AsyncMutex<()>>>>>,
    definitions: Arc<Mutex<HashMap<String, Weak<AsyncMutex<()>>>>>,
    publications: Arc<Mutex<HashMap<String, Weak<AsyncMutex<()>>>>>,
    /// Workspaces being deleted or cleaned: launch admission, service
    /// auto-restart and output logs are refused while any guard holds a count.
    closing: Arc<Mutex<HashMap<WorkspaceId, usize>>>,
    /// Per-workspace `script.create` admission: creates hold it shared from
    /// before their retired/closing check until their definition is
    /// committed; [`ScriptManager::close_workspace`] takes it exclusively
    /// right after setting the closing mark, so a create admitted earlier is
    /// committed (and in the registry snapshot) before the close proceeds,
    /// and a later one sees the mark.
    create_admission: Arc<Mutex<HashMap<WorkspaceId, Arc<tokio::sync::RwLock<()>>>>>,
    /// When the most recent command run settled, registry-wide: kept here
    /// rather than on the entry so removing or recreating a finished script
    /// cannot erase it (and so skip the idle update grace).
    command_settled_at: Arc<Mutex<Option<Instant>>>,
    /// Test seam: signalled each time the detached dispatch a committed
    /// monitor spawns (`commit_monitor` → `dispatch_script_monitor`) has
    /// finished, so a test can wait for that callback instead of assuming it
    /// ran before the caller returned.
    #[cfg(test)]
    pub(crate) monitor_dispatched: Arc<tokio::sync::Notify>,
}

/// Who asked for a start: a client, the boot restore of a was-running
/// script, or an `autoStart` trigger. Daemon starts launch only in an
/// active workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartKind {
    Client,
    Restore,
    AutoStart,
}

impl ScriptLocks {
    /// Whether `workspace_id` is currently closed to new script launches.
    pub(crate) fn is_closing(&self, workspace_id: &WorkspaceId) -> bool {
        self.closing
            .lock()
            .unwrap()
            .get(workspace_id)
            .copied()
            .unwrap_or(0)
            > 0
    }

    fn create_admission(&self, workspace_id: &WorkspaceId) -> Arc<tokio::sync::RwLock<()>> {
        self.create_admission
            .lock()
            .unwrap()
            .entry(workspace_id.clone())
            .or_default()
            .clone()
    }

    fn set_closing(&self, workspace_id: &WorkspaceId, closing: bool) {
        let mut counts = self.closing.lock().unwrap();
        if closing {
            *counts.entry(workspace_id.clone()).or_insert(0) += 1;
        } else if let Some(count) = counts.get_mut(workspace_id) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                counts.remove(workspace_id);
            }
        }
    }

    /// See [`CommandScriptActivity::last_settled_at`].
    pub(crate) fn command_settled_at(&self) -> Option<Instant> {
        *self
            .command_settled_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Record a command run settlement now; monotonic.
    pub(crate) fn mark_command_settled(&self) {
        let now = Instant::now();
        let mut at = self
            .command_settled_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *at = (*at).max(Some(now));
    }

    /// Resolve (or create) the lock for a workspace.
    fn lock_for(&self, workspace_id: &WorkspaceId) -> Arc<AsyncMutex<()>> {
        let mut map = self.workspaces.lock().expect("script lock map poisoned");
        map.entry(workspace_id.clone()).or_default().clone()
    }

    /// Keep a lock alive while any update holds or waits for it. Reclaim
    /// inactive ids so arbitrary script ids do not accumulate forever.
    fn definition_lock(&self, script_id: &str) -> Arc<AsyncMutex<()>> {
        let mut map = self.definitions.lock().expect("script lock map poisoned");
        map.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = map.get(script_id).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(AsyncMutex::new(()));
        map.insert(script_id.to_owned(), Arc::downgrade(&lock));
        lock
    }

    /// Serializes runtime persistence/publication with definition replacement.
    /// Never hold this lock while joining a supervisor or detached run owner.
    fn publication_lock(&self, script_id: &str) -> Arc<AsyncMutex<()>> {
        let mut map = self
            .publications
            .lock()
            .expect("script publication locks poisoned");
        map.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = map.get(script_id).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(AsyncMutex::new(()));
        map.insert(script_id.to_owned(), Arc::downgrade(&lock));
        lock
    }

    /// Run `f` while holding the per-workspace script lock.
    pub(crate) async fn with_lock<F, Fut, T>(&self, workspace_id: &WorkspaceId, f: F) -> T
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = T>,
    {
        let lock = self.lock_for(workspace_id);
        let _guard = lock.lock().await;
        f().await
    }
}

/// Thin service over the unified host: holds the shared PTY host, the event bus,
/// the store (for workspace-root resolution), the script registry, and bootstrap locks.
/// Cheap to clone (all handles); the supervisor task owns its own clone.
#[derive(Clone)]
pub struct ScriptManager {
    owner_services: Option<intent_services::feature_api::Services>,
    /// The owner's agent-wake port, kept apart from `owner_services` so the
    /// monitor-owner check works on a manager detached from its owner.
    agent_wake: Arc<dyn intent_services::feature_api::feature_ports::AgentWakePort>,
    pty: Arc<PtyHost>,
    bus: Option<EventBus>,
    store: Store,
    scripts: ScriptRegistry,
    locks: ScriptLocks,
    /// The too-fast-exit floor in milliseconds ([`TOO_FAST_MS`](intent_services::feature_api::runtime_config::TOO_FAST_MS) in production;
    /// tests inject a larger floor so the decision is load-independent).
    too_fast_ms: u128,
    /// Test park seams for the `script.*` race windows; all `None` in
    /// production wiring.
    parks: ScriptParks,
    settings: Option<Arc<intent_services::feature_api::SettingsRegistry>>,
    tasks: Arc<intent_services::feature_api::delivery_tasks::DeliveryTasks>,
    output_store: ScriptOutputStore,
    /// Remote agents' machine runs (`remoteScripts: 1`), set up once the
    /// owner's services are attached.
    machine_runs: Arc<std::sync::OnceLock<machine_runs::MachineRuns>>,
    /// The PTYs of home runs on a workspace home (nodeProtocol 19), until
    /// released: a stopped one ends with no status from the machine.
    home_ptys: HomePtys,
}

/// Holds a workspace's closing mark (see [`ScriptManager::close_workspace`]);
/// dropping it reopens the workspace for launches, e.g. a recreated
/// workspace with the same id or a deletion that failed.
pub(crate) struct WorkspaceClosing {
    locks: ScriptLocks,
    workspace_id: WorkspaceId,
    /// Scripts still live or holding an unsettled admitted run after the
    /// close's stop attempt (a failed stop, or a result that could not be
    /// persisted).
    unsettled: Vec<String>,
}

impl WorkspaceClosing {
    /// Script ids the close could not fully stop and settle.
    pub(crate) fn unsettled(&self) -> &[String] {
        &self.unsettled
    }
}

impl Drop for WorkspaceClosing {
    fn drop(&mut self) {
        self.locks.set_closing(&self.workspace_id, false);
    }
}

/// Cancellation guard for the `script.run` reservation window (reserve →
/// `resolve_cwd` → `pty.spawn`): if the caller drops the `run()` future while
/// armed — before a PTY exists and the detached completion task takes over —
/// restore the pre-reservation status so the script is not stuck `running`
/// forever. No `script:state` was emitted for the reservation, so the restore
/// is silent.
struct RunReservation {
    mgr: ScriptManager,
    key: (WorkspaceId, String),
    prev: ScriptRuntimeState,
    generation: u64,
    armed: bool,
}

impl Drop for RunReservation {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // Release in-memory ownership synchronously. An ordinary cancelled
        // waiter must not leave a token that a racing stop mistakes for a run.
        // A user stop already in progress owns cancellation settlement instead.
        let mut settle = false;
        if let Ok(mut guard) = self.mgr.scripts.lock() {
            if let Some(m) = guard
                .get_mut(&self.key)
                .filter(|m| m.generation == self.generation)
            {
                if m.state.status == ScriptStatus::Running {
                    let run_id = m.state.run_id.clone();
                    let started_by = m.state.started_by.take();
                    m.state = if m.stopped_by_user {
                        ScriptRuntimeState::default()
                    } else {
                        self.prev.clone()
                    };
                    m.state.run_id = run_id;
                    m.state.started_by = started_by;
                }
                if !m.running_at_shutdown
                    && !m.stopped_by_user
                    && m.pending_result.is_none()
                    && m.run_id.is_some()
                {
                    m.pending_result = Some(intent_core::ScriptLastRun {
                        run_id: m.run_id.clone(),
                        outcome: intent_core::ScriptRunOutcome::Interrupted,
                        exit_code: Some(EXIT_CODE_UNOBSERVABLE),
                        started_at: None,
                        stopped_at: now_iso(),
                        error: Some("script.run caller cancelled before launch".into()),
                        started_by: m.state.started_by.clone(),
                        exit_reason: None,
                    });
                    settle = true;
                }
                if let Some(done) = m.run_reserved.take() {
                    done.notify_waiters();
                }
            }
        }
        if settle {
            self.mgr
                .queue_settlement(&self.key.0, &self.key.1, self.generation);
        }
    }
}

/// Largest saved `name`, `cwd` or `category`, in UTF-8 bytes. `command` is
/// not capped: `script.get` serves an oversized command in parts.
pub(crate) const SCRIPT_TEXT_FIELD_MAX_BYTES: usize = 4 * 1024;
/// Largest saved `env`: all keys plus all values, in UTF-8 bytes.
pub(crate) const SCRIPT_ENV_MAX_BYTES: usize = 64 * 1024;

/// The readiness contract a `script.create` stores: `input` replaces or
/// clears the `previous` contract (`None` for a new script), and omission
/// keeps it. Only services carry one; switching a service with a contract
/// to command mode must clear it in the same upsert.
fn resolve_readiness_contract(
    input: Option<&intent_core::ScriptReadinessInput>,
    previous: Option<(Option<String>, Option<String>)>,
    mode: ScriptMode,
) -> Result<(Option<String>, Option<String>)> {
    use intent_core::ScriptReadinessInput;
    let contract = match input {
        None => previous.unwrap_or_default(),
        Some(ScriptReadinessInput::HealthUrl(url)) => {
            readiness::validate_health_url(url)?;
            (Some(url.clone()), None)
        }
        Some(ScriptReadinessInput::ReadyPattern(pattern)) => {
            readiness::validate_ready_pattern(pattern)?;
            (None, Some(pattern.clone()))
        }
        Some(ScriptReadinessInput::Clear) => {
            if previous.is_none() {
                return Err(Error::InvalidParams(
                    "script.create: clearReadiness requires the scriptId of an existing script"
                        .into(),
                ));
            }
            (None, None)
        }
    };
    let configured = contract.0.is_some() || contract.1.is_some();
    if configured && mode != ScriptMode::Service {
        return Err(Error::InvalidParams(if input.is_some() {
            "script.create: healthUrl and readyPattern are only valid for service scripts".into()
        } else {
            "script.create: switching to command mode requires clearReadiness: true".into()
        }));
    }
    Ok(contract)
}

/// Write-time size caps for a script definition. Rows saved before the caps
/// existed are not rewritten; reads keep serving them as stored.
fn check_script_field_sizes(params: &ScriptCreateParams) -> Result<()> {
    check_script_fields(
        &params.name,
        params.cwd.as_deref(),
        params.category.as_deref(),
        params.env.as_ref(),
    )
}

/// The caps behind [`check_script_field_sizes`], shared with repo-config
/// seeding (which builds rows directly instead of going through create).
fn check_script_fields(
    name: &str,
    cwd: Option<&str>,
    category: Option<&str>,
    env: Option<&std::collections::BTreeMap<String, String>>,
) -> Result<()> {
    let text_fields = [("name", Some(name)), ("cwd", cwd), ("category", category)];
    for (field, value) in text_fields {
        let bytes = value.map_or(0, str::len);
        if bytes > SCRIPT_TEXT_FIELD_MAX_BYTES {
            return Err(Error::InvalidParams(format!(
                "script.create: `{field}` is {bytes} bytes; the limit is \
                 {SCRIPT_TEXT_FIELD_MAX_BYTES} bytes (UTF-8)"
            )));
        }
    }
    let env_bytes: usize = env
        .into_iter()
        .flatten()
        .map(|(key, value)| key.len() + value.len())
        .sum();
    if env_bytes > SCRIPT_ENV_MAX_BYTES {
        return Err(Error::InvalidParams(format!(
            "script.create: `env` keys and values total {env_bytes} bytes; the limit is \
             {SCRIPT_ENV_MAX_BYTES} bytes (UTF-8)"
        )));
    }
    Ok(())
}

impl ScriptManager {
    /// Wire the manager over the shared host/bus/store/registry/bootstrap-locks.
    pub(crate) fn new(
        pty: Arc<PtyHost>,
        bus: Option<EventBus>,
        store: Store,
        scripts: ScriptRegistry,
        locks: ScriptLocks,
        too_fast_ms: u128,
        parks: ScriptParks,
    ) -> Self {
        Self {
            owner_services: None,
            agent_wake: Arc::new(intent_services::feature_api::feature_ports::UnavailableAgentWake),
            pty,
            bus,
            store,
            scripts,
            locks,
            too_fast_ms,
            parks,
            settings: None,
            tasks: Arc::new(intent_services::feature_api::delivery_tasks::DeliveryTasks::default()),
            output_store: ScriptOutputStore::new(
                &std::env::temp_dir().join(format!("intentd-{}", uuid::Uuid::new_v4())),
                intent_core::config::DEFAULT_SCRIPT_OUTPUT_MAX_BYTES_PER_RUN,
            ),
            machine_runs: Arc::default(),
            home_ptys: Arc::default(),
        }
    }

    pub(crate) fn with_output_store(mut self, store: ScriptOutputStore) -> Self {
        self.output_store = store;
        self
    }

    /// Open the run's on-disk log with the cap read live from settings, and
    /// wrap it as a PTY output sink (written on the PTY reader thread). Also
    /// returns the run's stream position where the sink starts.
    async fn open_output_sink(
        &self,
        ws: &WorkspaceId,
        id: &str,
        run: &str,
    ) -> Option<(OutputSink, u64)> {
        if self.locks.is_closing(ws) {
            return None;
        }
        let mut store = self.output_store.clone();
        store.set_max_bytes_per_run(self.settings.as_ref().map_or(
            intent_core::config::DEFAULT_SCRIPT_OUTPUT_MAX_BYTES_PER_RUN,
            |s| intent_core::config::script_output_max_bytes_per_run(&s.snapshot().effective),
        ));
        let (ws, id, run) = (ws.as_str().to_owned(), id.to_owned(), run.to_owned());
        let mut writer = tokio::task::spawn_blocking(move || store.open_writer(&ws, &id, &run))
            .await
            .inspect_err(|error| tracing::warn!(%error, "script output log open failed"))
            .ok()?;
        let base = writer.end();
        Some((OutputSink::new(move |bytes| writer.append(bytes)), base))
    }

    /// Release an exited script PTY session (its buffers and fds). The output
    /// lives on in the run's on-disk log.
    async fn release_pty(&self, pty_id: PtyId) {
        self.pty.kill(pty_id).await;
        self.home_ptys.lock().unwrap().remove(&pty_id);
    }

    pub(crate) fn with_owner_services(
        mut self,
        services: intent_services::feature_api::Services,
    ) -> Self {
        self.agent_wake = services.feature_agent_wake_port();
        self.owner_services = Some(services.clone());
        if self.machine_runs.get().is_none() {
            let _ = self.machine_runs.set(self.new_machine_runs(services));
        }
        self
    }

    /// Share `runs` (the runtime feature's) instead of a private registry.
    pub(crate) fn with_home_ptys(mut self, home_ptys: HomePtys) -> Self {
        self.home_ptys = home_ptys;
        self
    }

    pub(crate) fn with_machine_runs(
        mut self,
        runs: Arc<std::sync::OnceLock<machine_runs::MachineRuns>>,
    ) -> Self {
        self.machine_runs = runs;
        self
    }

    /// The machine-run registry over `services`: links through the
    /// remote-launch port, wakes through the agent-wake port, and publishes
    /// `script:changed` through this manager.
    fn new_machine_runs(
        &self,
        services: intent_services::feature_api::Services,
    ) -> machine_runs::MachineRuns {
        let link_svc = services.clone();
        let wake_svc = services.clone();
        let ended_svc = services;
        let wake_port = self.agent_wake.clone();
        let publisher = self.clone();
        let monitor_publisher = self.clone();
        machine_runs::MachineRuns::new(machine_runs::Hooks {
            link: Arc::new(move |agent| {
                let svc = link_svc.clone();
                Box::pin(async move {
                    svc.feature_remote_launch_port()
                        .machine_script_link(&svc, &agent)
                        .await
                })
            }),
            changed: Arc::new(move |ws, id| {
                let publisher = publisher.clone();
                Box::pin(async move { publisher.publish_machine_change(&ws, &id).await })
            }),
            wake: Arc::new(move |ws, agent, content, metadata| {
                let svc = wake_svc.clone();
                let port = wake_port.clone();
                Box::pin(async move {
                    if let Err(error) = port
                        .deliver_wake_message(&svc, &ws, &agent, &content, metadata.as_ref())
                        .await
                    {
                        tracing::warn!(%error, "machine run: could not wake the monitor's agent");
                    }
                })
            }),
            monitor: Arc::new(move |ws, kind, row| {
                let publisher = monitor_publisher.clone();
                Box::pin(async move { publisher.publish_machine_monitor(&ws, &kind, row).await })
            }),
            ended: Arc::new(move |agent| {
                let svc = ended_svc.clone();
                Box::pin(async move {
                    svc.redeliver_completion_after_queue_mutation(&agent).await;
                })
            }),
            restart_backoff: Duration::from_secs(1),
            stop_wait: Duration::from_secs(10),
        })
    }

    /// Publish a machine-run monitor's transition as a home-run monitor's:
    /// `scriptMonitor:<kind>`, then the workspace's `waiting` recompute.
    async fn publish_machine_monitor(&self, ws: &WorkspaceId, kind: &str, row: Value) {
        publish_event(
            self.bus.as_ref(),
            script_event(
                ws,
                &format!("scriptMonitor:{kind}"),
                json!({ "monitor": row }),
            ),
        )
        .await;
        if let Some(services) = &self.owner_services {
            services.maybe_emit_waiting_changed(ws).await;
        }
    }

    /// The machine runs, when the owner's services are attached.
    pub(crate) fn machine_runs(&self) -> Option<&machine_runs::MachineRuns> {
        self.machine_runs.get()
    }

    /// A full script row: the definition, its home run's `runtime`, and its
    /// `machineRuns` (omitted when it has none).
    fn row(&self, def: &Script, state: &ScriptRuntimeState) -> Value {
        let mut row = with_runtime(def, state);
        self.add_machine_runs(&WorkspaceId::from(def.workspace_id.as_str()), &mut row);
        row
    }

    fn add_machine_runs(&self, ws: &WorkspaceId, row: &mut Value) {
        let (Some(runs), Some(id)) = (self.machine_runs(), row["id"].as_str().map(str::to_owned))
        else {
            return;
        };
        let entries = runs.entries(ws, &id);
        if !entries.is_empty() {
            row["machineRuns"] = Value::Array(entries);
        }
    }

    /// Publish a machine run's transition: `script:changed` (`updated`)
    /// with the full row, never `script:state` or `script:output`.
    pub(crate) async fn publish_machine_change(&self, ws: &WorkspaceId, id: &str) {
        let script = self
            .scripts
            .lock()
            .unwrap()
            .get(&(ws.clone(), id.to_owned()))
            .map(|m| (m.def.clone(), m.runtime()));
        if let Some((def, state)) = script {
            publish_event(
                self.bus.as_ref(),
                script_event(
                    ws,
                    SCRIPT_CHANGED,
                    json!({"scriptId": id, "action": "updated", "script": self.row(&def, &state)}),
                ),
            )
            .await;
        }
    }

    pub(crate) fn with_tasks(
        mut self,
        tasks: Arc<intent_services::feature_api::delivery_tasks::DeliveryTasks>,
    ) -> Self {
        self.tasks = tasks;
        self
    }

    fn spawn_owned<T: Send + 'static>(
        &self,
        future: impl std::future::Future<Output = T> + Send + 'static,
    ) -> tokio::task::JoinHandle<T> {
        self.tasks
            .spawn_draining(future)
            .expect("script owner must settle before service writer admission closes")
    }

    fn spawn_admission<T: Send + 'static>(
        &self,
        future: impl std::future::Future<Output = T> + Send + 'static,
    ) -> tokio::task::JoinHandle<T> {
        self.tasks
            .spawn_draining_with_current_caller(future)
            .expect("script admission must settle before service writer admission closes")
    }

    /// The caller holds the definition lock, so a private replacement cannot
    /// slip between this fresh grant check and admission of its command.
    async fn require_admission(&self, ws: &WorkspaceId, id: &str) -> Result<()> {
        if let Some(services) = &self.owner_services {
            services
                .require_saved_script_operator(ws, id, "script operation")
                .await?;
        }
        Ok(())
    }

    /// Caller holds the definition lock, before any durable write: a
    /// mutation that passed the front-door retired gate while the workspace
    /// was still Archived can resume after `workspace.retire` returned and
    /// dropped its closing mark. Retire flips the row while holding that
    /// mark, so this re-read refuses it with `workspace-retired` and nothing
    /// is restored, settled, stopped or persisted (PROTOCOL §5.1 "Read-only
    /// while retired").
    pub(super) async fn refuse_if_retired_locked(&self, ws: &WorkspaceId) -> Result<()> {
        if self
            .store
            .get_workspace(ws)
            .await
            .is_ok_and(|row| row.is_retired())
        {
            return Err(intent_services::feature_api::retire::retired_error(ws));
        }
        Ok(())
    }

    /// [`Self::refuse_if_retired_locked`] for launches, which are also
    /// refused while the workspace is closing (deletion, or a retire still
    /// tearing down before its row flip).
    pub(super) async fn require_launch_open_locked(&self, ws: &WorkspaceId) -> Result<()> {
        if self.locks.is_closing(ws) {
            return Err(Error::NotFound(format!("workspace {ws}")));
        }
        self.refuse_if_retired_locked(ws).await
    }

    /// Full-authority runtime reads keep their existing nonblocking behavior.
    /// Restricted guest reads fence replacement while capturing their response.
    pub(crate) async fn scoped_read_guard(
        &self,
        ws: &WorkspaceId,
        id: &str,
    ) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>> {
        let Some(services) = &self.owner_services else {
            return Ok(None);
        };
        if !services
            .require_workspace_operator(ws, "script read")
            .await?
        {
            return Ok(None);
        }
        self.signal_admission_wait();
        let guard = self.locks.definition_lock(id).lock_owned().await;
        self.require_admission(ws, id).await?;
        Ok(Some(guard))
    }

    fn signal_admission_wait(&self) {
        if let Some(entered) = &self.parks.admission_wait {
            entered.notify_one();
        }
    }

    pub(crate) fn with_settings(
        mut self,
        settings: Option<Arc<intent_services::feature_api::SettingsRegistry>>,
    ) -> Self {
        self.settings = settings;
        self
    }

    /// `script.create`: register (or upsert) a definition, persist it, and
    /// return it.
    pub(crate) async fn create(
        &self,
        workspace_id: WorkspaceId,
        params: ScriptCreateParams,
    ) -> Result<Value> {
        self.create_with_scope(workspace_id, params, false, None)
            .await
    }

    /// Wire non-administrators may replace only definitions in this workspace.
    pub(crate) async fn create_in_workspace(
        &self,
        workspace_id: WorkspaceId,
        params: ScriptCreateParams,
    ) -> Result<Value> {
        self.create_with_scope(workspace_id, params, true, None)
            .await
    }

    /// `script.create` by a remote agent: a new script records `author` as
    /// its `remoteAuthor`; an upsert keeps the stored one.
    pub(crate) async fn create_by_remote_agent(
        &self,
        workspace_id: WorkspaceId,
        params: ScriptCreateParams,
        author: intent_core::ScriptRemoteAuthor,
    ) -> Result<Value> {
        self.create_with_scope(workspace_id, params, true, Some(author))
            .await
    }

    async fn create_with_scope(
        &self,
        workspace_id: WorkspaceId,
        params: ScriptCreateParams,
        scoped: bool,
        author: Option<intent_core::ScriptRemoteAuthor>,
    ) -> Result<Value> {
        // Refuse oversized fields before taking any lock or writing anything.
        check_script_field_sizes(&params)?;
        let id = params
            .script_id
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        // Persist, tear down, and register one replacement as a unit. This
        // lock is shared by scoped and owner/internal calls, so a later
        // successful update cannot be overwritten only in the live registry
        // while this call awaits its predecessor's supervisor.
        let admission = self.locks.create_admission(&workspace_id);
        let _admitted = admission.read().await;
        let lock = self.locks.definition_lock(&id);
        let _guard = lock.lock().await;
        self.require_launch_open_locked(&workspace_id).await?;
        if let Some(park) = &self.parks.create_admitted {
            park.pause().await;
        }
        if scoped
            && self
                .store
                .script_workspace(&id)
                .await?
                .is_some_and(|actual| actual != workspace_id)
        {
            return Err(Error::NotFound(format!("script {id}")));
        }

        // Reject invalid syntax before persisting or stopping a predecessor.
        // Keep resolve_cwd's launch-time check for legacy stored definitions.
        if params
            .cwd
            .as_deref()
            .is_some_and(|cwd| !is_safe_relative(cwd))
        {
            return Err(Error::InvalidParams(
                "cwd must be workspace-relative; absolute paths and '..' components are unsupported. Use '.' or omit cwd for the workspace root.".into(),
            ));
        }

        // Upsert of an existing id (`ws.script.create` with `scriptId`):
        // the definition is replaced with `source`/`createdAt` preserved and
        // `updatedAt` stamped (FE parity), and — unlike the FE, whose manager
        // re-reads definitions from disk — the daemon must tear down the old
        // supervisor/PTY here so a running replaced script is never orphaned.
        // An upsert keeps the stored `remoteAuthor`; only a new script
        // records the creating remote agent.
        let (source, created_at, updated_at, remote_author) = {
            let scripts = self.scripts.lock().unwrap();
            match scripts.get(&(workspace_id.clone(), id.clone())) {
                Some(old) => (
                    old.def.source.clone(),
                    old.def.created_at.clone(),
                    Some(now_iso()),
                    old.def.remote_author.clone(),
                ),
                None => ("user".to_string(), now_iso(), None, author),
            }
        };
        // Creation defaults do not reclassify stored definitions. Startup
        // hydration is best-effort, so a registry miss must consult SQLite.
        let registered = self
            .scripts
            .lock()
            .unwrap()
            .get(&(workspace_id.clone(), id.clone()))
            .map(|old| {
                (
                    old.def.purpose,
                    old.def.health_url.clone(),
                    old.def.ready_pattern.clone(),
                )
            });
        let previous = match registered {
            Some(previous) => Some(previous),
            None => self
                .store
                .get_script_in_workspace(&workspace_id, &id)
                .await?
                .map(|old| (old.purpose, old.health_url, old.ready_pattern)),
        };
        let previous_purpose = previous.as_ref().map(|(purpose, _, _)| *purpose);
        let (health_url, ready_pattern) = resolve_readiness_contract(
            params.readiness.as_ref(),
            previous
                .as_ref()
                .map(|(_, url, pattern)| (url.clone(), pattern.clone())),
            params.mode,
        )?;
        let purpose = params
            .purpose
            .or(previous_purpose)
            .unwrap_or(match params.mode {
                ScriptMode::Command => intent_core::ScriptPurpose::OneOff,
                ScriptMode::Service => intent_core::ScriptPurpose::Saved,
            });
        let retire_saved = previous_purpose == Some(intent_core::ScriptPurpose::Saved)
            && purpose == intent_core::ScriptPurpose::OneOff;
        if purpose == intent_core::ScriptPurpose::OneOff
            && (params.mode != ScriptMode::Command || params.auto_start == Some(true))
        {
            return Err(Error::InvalidParams(
                "oneOff requires command mode and autoStart disabled".into(),
            ));
        }
        let def = Script {
            purpose,
            archived_at: None,
            last_run: None,
            id: id.clone(),
            workspace_id: workspace_id.as_str().to_string(),
            name: params.name,
            command: params.command,
            cwd: params.cwd,
            env: params.env,
            mode: params.mode,
            category: params.category,
            source,
            auto_start: params.auto_start,
            created_at,
            updated_at,
            remote_author,
            health_url,
            ready_pattern,
        };
        if let Some(value) = self.update_auto_start_only(&workspace_id, &def).await? {
            return Ok(value);
        }
        if self
            .scripts
            .lock()
            .unwrap()
            .get(&(workspace_id.clone(), id.clone()))
            .is_some_and(|m| m.run_id.is_some())
        {
            self.stop_inner_reason(
                &workspace_id,
                &id,
                true,
                "cancelled by definition replacement",
            )
            .await?;
        }
        if let Some(runs) = self.machine_runs() {
            runs.cancel_script(&workspace_id, &id, "cancelled by definition replacement")
                .await;
        }
        let publication = self.locks.publication_lock(&id);
        let publishing = publication.lock().await;
        // Recheck scope atomically before runtime teardown: another request
        // may have claimed this id since the service's preflight lookup.
        if scoped {
            self.store.upsert_script_in_workspace(&def).await?;
        }
        let existing = self
            .scripts
            .lock()
            .unwrap()
            .remove(&(workspace_id.clone(), id.clone()));
        let change = if existing.is_some() {
            "updated"
        } else {
            "created"
        };
        drop(publishing);
        if let Some(mut old) = existing {
            // Cooperative teardown (monorepo#1180): kill the recorded PTY,
            // then *await* the supervisor instead of aborting it. An abort
            // could land in the pre-registration window (after `pty.spawn`,
            // before `mark_running` records the id) and orphan the fresh PTY;
            // awaited, the supervisor sees the entry gone and reaps it itself.
            let handle = old.supervisor.take();
            if let Some(pty_id) = old.pty_id {
                self.pty.kill(pty_id).await;
            }
            if let Some(handle) = handle {
                if let Err(e) = handle.await {
                    tracing::warn!(script = %id, error = %e, "script supervisor join failed during upsert teardown");
                }
            }
        }
        let _publishing = publication.lock().await;
        // Persist first (FE `upsertScript` parity — definitions survive a
        // daemon restart); the runtime registry only registers what is durable.
        if !scoped {
            self.store.upsert_script(&def).await?;
        }
        self.scripts.lock().unwrap().insert(
            (workspace_id.clone(), id),
            ManagedScript {
                def: def.clone(),
                state: ScriptRuntimeState::default(),
                pty_id: None,
                monitor_attempt: None,
                output_cursor: None,
                stopped_by_user: false,
                supervisor: None,
                generation: next_generation(),
                lost_at_daemon_stop: false,
                running_at_shutdown: false,
                run_reserved: None,
                run_id: None,
                run_generation: None,
                cancellation: None,
                pending_result: None,
                check: readiness::AttemptCheck::default(),
            },
        );
        if retire_saved {
            self.emit_saved_retirement_locked(&workspace_id, &def.id)
                .await;
        }
        self.emit_changed_locked(&workspace_id, &def.id, change)
            .await;
        Ok(serde_json::to_value(def).unwrap_or_else(|_| json!({})))
    }

    /// An upsert that changes only `autoStart` updates the definition in
    /// place, so a live run, its marker and its last run are kept. `None`
    /// when anything else changed (the caller replaces the definition).
    /// Caller holds the definition lock.
    async fn update_auto_start_only(
        &self,
        workspace_id: &WorkspaceId,
        def: &Script,
    ) -> Result<Option<Value>> {
        // Spellings of "unset" (empty env, empty or "." cwd) do not count as a change.
        fn launch_shape(def: &Script) -> Script {
            Script {
                auto_start: None,
                updated_at: None,
                last_run: None,
                env: def.env.clone().filter(|env| !env.is_empty()),
                cwd: def.cwd.clone().filter(|cwd| !cwd.is_empty() && cwd != "."),
                ..def.clone()
            }
        }
        let key = (workspace_id.clone(), def.id.clone());
        let only_auto_start = self.scripts.lock().unwrap().get(&key).is_some_and(|old| {
            old.def.auto_start != def.auto_start
                && old.def.archived_at.is_none()
                && launch_shape(def) == launch_shape(&old.def)
        });
        if !only_auto_start {
            return Ok(None);
        }
        let updated_at = def.updated_at.clone().unwrap_or_else(now_iso);
        if !self
            .store
            .set_script_auto_start(workspace_id.as_str(), &def.id, def.auto_start, &updated_at)
            .await?
        {
            return Ok(None);
        }
        let publication = self.locks.publication_lock(&def.id);
        let _publishing = publication.lock().await;
        let value = {
            let mut scripts = self.scripts.lock().unwrap();
            let Some(m) = scripts.get_mut(&key) else {
                return Ok(None);
            };
            m.def.auto_start = def.auto_start;
            m.def.updated_at = Some(updated_at);
            serde_json::to_value(&m.def).unwrap_or_else(|_| json!({}))
        };
        self.emit_changed_locked(workspace_id, &def.id, "updated")
            .await;
        Ok(Some(value))
    }

    /// Boot-time hydration: load every persisted definition into the runtime
    /// registry with a fresh idle state (runtime state is never persisted,
    /// except the stored-on-write `was_running` marker — the script was
    /// running when the previous daemon process stopped). In an unarchived
    /// workspace, a marked service starts again automatically, whatever its
    /// `auto_start`; a failed launch leaves it `idle` with
    /// `previouslyRunning: true` (the restore-tab affordance). A saved
    /// `auto_start` service starts too, even when it was not running.
    /// A marked command-mode script hydrates as a terminal
    /// `exited` with [`EXIT_CODE_UNOBSERVABLE`] and
    /// [`LOST_AT_DAEMON_STOP_ERROR`] — its run is gone and nothing can be
    /// restored, so a watcher waiting on `exited` settles instead of waiting
    /// forever (`previouslyRunning` stays service-only). Ids already
    /// registered are left untouched. Returns the number loaded.
    pub(crate) async fn hydrate(&self) -> Result<usize> {
        // Concurrent hydration must not install a recovered row before its
        // recovering caller gets the chance to publish the committed snapshot.
        let _hydrating = self.locks.hydration.lock().await;
        let recovered = self.recover_commands().await?;
        let mut defs = self.store.list_unarchived_scripts().await?;
        // Recovery knows these exact IDs from unfinished runs. Publish their
        // terminal snapshots even when one-off settlement just archived them;
        // do not enumerate unrelated archived definitions.
        for (ws, id) in &recovered {
            if !defs
                .iter()
                .any(|def| def.workspace_id == ws.as_str() && def.id == *id)
            {
                if let Some(def) = self.store.get_script_in_workspace(ws, id).await? {
                    defs.push(def);
                }
            }
        }
        let mut was_running: HashSet<(String, String)> = self
            .store
            .list_was_running_script_ids()
            .await?
            .into_iter()
            .collect();
        // A failed recovery write must still expose a lost runtime, including
        // attempts whose legacy marker was cleared before result persistence.
        was_running.extend(
            self.store
                .pending_script_runs()
                .await?
                .into_iter()
                .map(|(ws, id, _, _)| (ws.0, id)),
        );
        let mut loaded = 0;
        let mut restore = Vec::new();
        for def in defs {
            let ws = WorkspaceId::from(def.workspace_id.as_str());
            let id = def.id.clone();
            let lock = self.locks.definition_lock(&id);
            let _guard = lock.lock().await;
            let publication = self.locks.publication_lock(&id);
            let _publishing = publication.lock().await;
            let key = (ws.clone(), id.clone());
            if self.scripts.lock().unwrap().contains_key(&key) {
                continue;
            }
            // A concurrent create/remove may have won after list_all_scripts.
            let Some(def) = self.store.get_script_in_workspace(&ws, &id).await? else {
                continue;
            };
            let latest = self.store.latest_script_run(&ws, &id).await?;
            let managed = {
                loaded += 1;
                let marked = was_running.contains(&(def.workspace_id.clone(), def.id.clone()));
                let lost = marked && def.mode == ScriptMode::Command;
                if def.mode == ScriptMode::Service
                    && def.archived_at.is_none()
                    && (marked
                        || (def.auto_start == Some(true)
                            && def.purpose == intent_core::ScriptPurpose::Saved))
                {
                    restore.push((key.clone(), marked));
                }
                let mut state = if lost {
                    ScriptRuntimeState {
                        status: ScriptStatus::Exited,
                        exit_code: Some(EXIT_CODE_UNOBSERVABLE),
                        error: Some(LOST_AT_DAEMON_STOP_ERROR.to_string()),
                        ..Default::default()
                    }
                } else {
                    ScriptRuntimeState {
                        previously_running: marked.then_some(true),
                        ..Default::default()
                    }
                };
                if let Some((run, result)) = latest {
                    state.run_id = Some(run);
                    state.started_by = result.and_then(|r| r.started_by);
                }
                ManagedScript {
                    def,
                    state,
                    pty_id: None,
                    monitor_attempt: None,
                    output_cursor: None,
                    stopped_by_user: false,
                    supervisor: None,
                    generation: next_generation(),
                    lost_at_daemon_stop: lost,
                    running_at_shutdown: false,
                    run_reserved: None,
                    run_id: None,
                    run_generation: None,
                    cancellation: None,
                    pending_result: None,
                    check: readiness::AttemptCheck::default(),
                }
            };
            self.scripts.lock().unwrap().insert(key.clone(), managed);
            if recovered.contains(&key) {
                self.emit_changed_locked(&ws, &id, "updated").await;
            }
        }
        // Only newly hydrated entries are eligible. Launch through the normal
        // supervisor after releasing the registry lock; one failure must not
        // prevent other services (or the daemon itself) from starting.
        // (archived, runs on a home) per workspace. A home's autoStart scripts
        // start when its checkout is set up, never at orchestrator boot.
        let mut workspaces: HashMap<WorkspaceId, (bool, bool)> = HashMap::new();
        for ((ws, id), marked) in restore {
            let (archived, on_home) = if let Some(known) = workspaces.get(&ws) {
                *known
            } else {
                let archived = match self.store.get_workspace(&ws).await {
                    Ok(workspace) => workspace.archived,
                    Err(error) => {
                        tracing::warn!(workspace = %ws, %error, "boot start: workspace lookup failed; skipping its services");
                        true
                    }
                };
                let on_home = self.runs_on_home(&ws).await.unwrap_or(true);
                workspaces.insert(ws.clone(), (archived, on_home));
                (archived, on_home)
            };
            if archived || (on_home && !marked) {
                continue;
            }
            if let Err(error) = self.start_as(&ws, &id, StartKind::Restore, None).await {
                tracing::warn!(workspace = %ws, script = %id, %error, "boot start of service failed");
            }
        }
        Ok(loaded)
    }

    /// Selected known-ID access may lazily load an archived definition; lists never do.
    pub(crate) async fn ensure_known(&self, ws: &WorkspaceId, id: &str) -> Result<()> {
        // Runtime reads must remain available while a mutation joins its supervisor.
        if self
            .scripts
            .lock()
            .unwrap()
            .contains_key(&(ws.clone(), id.to_owned()))
        {
            return Ok(());
        }
        let lock = self.locks.definition_lock(id);
        let _guard = lock.lock().await;
        self.ensure_known_locked(ws, id).await
    }
    pub(super) async fn ensure_known_locked(&self, ws: &WorkspaceId, id: &str) -> Result<()> {
        let key = (ws.clone(), id.to_owned());
        if self.scripts.lock().unwrap().contains_key(&key) {
            return Ok(());
        }
        let def = self
            .store
            .get_script_in_workspace(ws, id)
            .await?
            .ok_or_else(|| Error::NotFound(format!("script {id}")))?;
        let latest = self.store.latest_script_run(ws, id).await?;
        let mut state = ScriptRuntimeState::default();
        if let Some((run, result)) = latest {
            state.run_id = Some(run);
            if let Some(result) = result {
                state.status = ScriptStatus::Exited;
                state.exit_code = result.exit_code;
                // Recovery times describe the durable outcome, not an observed
                // runtime. Keep known-ID reads consistent across later boots.
                if result.error.as_deref() != Some(LOST_AT_DAEMON_STOP_ERROR) {
                    state.started_at = result.started_at;
                    state.stopped_at = Some(result.stopped_at);
                }
                state.error = result.error;
                state.started_by = result.started_by;
            }
        }
        self.scripts.lock().unwrap().insert(
            key,
            ManagedScript {
                def,
                state,
                pty_id: None,
                monitor_attempt: None,
                output_cursor: None,
                stopped_by_user: false,
                supervisor: None,
                generation: next_generation(),
                lost_at_daemon_stop: false,
                running_at_shutdown: false,
                run_reserved: None,
                run_id: None,
                run_generation: None,
                cancellation: None,
                pending_result: None,
                check: readiness::AttemptCheck::default(),
            },
        );
        Ok(())
    }

    /// Reconcile one committed import without rewriting its persisted definition
    /// or touching scripts absent from the archive. Imported scripts stay idle.
    pub async fn refresh_imported(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
    ) -> Result<()> {
        let lock = self.locks.definition_lock(script_id);
        let _guard = lock.lock().await;
        let Some(mut def) = self
            .store
            .get_script_in_workspace(workspace_id, script_id)
            .await?
        else {
            return Ok(());
        };
        let latest = self
            .store
            .latest_script_run(workspace_id, script_id)
            .await?;
        if let Some((run_id, None)) = &latest {
            let started_at = self
                .store
                .pending_script_runs()
                .await?
                .into_iter()
                .find(|(ws, id, run, _)| ws == workspace_id && id == script_id && run == run_id)
                .and_then(|(_, _, _, started)| started);
            let result = intent_core::ScriptLastRun {
                run_id: Some(run_id.clone()),
                outcome: intent_core::ScriptRunOutcome::Interrupted,
                exit_code: Some(EXIT_CODE_UNOBSERVABLE),
                started_at,
                stopped_at: now_iso(),
                error: Some(LOST_AT_DAEMON_STOP_ERROR.into()),
                started_by: None,
                exit_reason: None,
            };
            self.store
                .settle_script_run(workspace_id, script_id, run_id, &result, false)
                .await?;
            if def.mode == ScriptMode::Command {
                def.last_run = Some(result);
            }
        }
        let key = (workspace_id.clone(), script_id.to_string());
        let publication = self.locks.publication_lock(script_id);
        let publishing = publication.lock().await;
        let old = self.scripts.lock().unwrap().remove(&key);
        let retire_saved = old
            .as_ref()
            .is_some_and(|old| old.def.purpose == intent_core::ScriptPurpose::Saved)
            && def.purpose == intent_core::ScriptPurpose::OneOff;
        let change = if old.is_some() { "updated" } else { "created" };
        drop(publishing);
        self.refresh_scripts_running(workspace_id).await;
        if let Some(mut old) = old {
            // As with upsert, removal fences the supervisor's generation.
            // Await it so a PTY still being registered is also reaped.
            let handle = old.supervisor.take();
            if let Some(pty_id) = old.pty_id {
                self.pty.kill(pty_id).await;
            }
            if let Some(handle) = handle {
                if let Err(error) = handle.await {
                    tracing::warn!(script = %script_id, %error, "script supervisor join failed during import teardown");
                }
            }
        }
        let _publishing = publication.lock().await;
        self.scripts.lock().unwrap().insert(
            key,
            ManagedScript {
                def,
                state: ScriptRuntimeState {
                    run_id: latest.map(|(run, _)| run),
                    ..Default::default()
                },
                pty_id: None,
                monitor_attempt: None,
                output_cursor: None,
                stopped_by_user: false,
                supervisor: None,
                generation: next_generation(),
                lost_at_daemon_stop: false,
                running_at_shutdown: false,
                run_reserved: None,
                run_id: None,
                run_generation: None,
                cancellation: None,
                pending_result: None,
                check: readiness::AttemptCheck::default(),
            },
        );
        if retire_saved {
            self.emit_saved_retirement_locked(workspace_id, script_id)
                .await;
        }
        self.emit_changed_locked(workspace_id, script_id, change)
            .await;
        Ok(())
    }

    /// `script.list`: the workspace's scripts with merged runtime state.
    /// Bootstrap repo config `scripts[]` only for a workspace that has never
    /// held script definitions. An intentionally emptied workspace stays empty.
    pub(crate) async fn list(&self, workspace_id: &WorkspaceId) -> Result<Value> {
        self.list_filtered(workspace_id, intent_core::ScriptArchiveFilter::Active)
            .await
    }

    async fn saved_only(&self, ws: &WorkspaceId) -> Result<bool> {
        match &self.owner_services {
            Some(services) => services.require_workspace_operator(ws, "script.list").await,
            None => Ok(false),
        }
    }

    pub(crate) async fn summary_page(
        &self,
        ws: &WorkspaceId,
        options: &intent_core::script_lists::ScriptListOptions,
    ) -> Result<Value> {
        options.boundary(&intent_core::script_lists::scope(
            "script.list",
            ws.as_str(),
            None,
        ))?;
        self.list_filtered_inner(ws, intent_core::ScriptArchiveFilter::Active, false)
            .await?;
        let mut page = if self.saved_only(ws).await? {
            self.store.saved_script_summary_page(ws, options).await?
        } else {
            self.store
                .script_summary_page(ws, None, false, options)
                .await?
        };
        let registry = self.scripts.lock().unwrap();
        if let Some(rows) = page["scripts"].as_array_mut() {
            for row in rows {
                let state = registry
                    .get(&(
                        ws.clone(),
                        row["id"].as_str().unwrap_or_default().to_owned(),
                    ))
                    .map(ManagedScript::runtime)
                    .unwrap_or_default();
                row["runtime"] =
                    serde_json::to_value(state).map_err(|e| Error::Internal(e.to_string()))?;
                intent_core::script_lists::bound_error(&mut row["runtime"]);
                self.add_machine_runs(ws, row);
                if let Some(entries) = row.get_mut("machineRuns").and_then(Value::as_array_mut) {
                    for entry in entries {
                        intent_core::script_lists::bound_error(&mut entry["runtime"]);
                    }
                }
            }
        }
        Ok(page)
    }

    /// One full-view `script.list` page: unarchived definitions plus runtime
    /// in ascending `(createdAt, id)` order, at most `options.limit` rows and
    /// [`FULL_PAGE_MAX_BYTES`] of row JSON (always at least one row; a row too
    /// big on its own drops its largest fields as `<field>Omitted` /
    /// `<field>Bytes`, read whole via `script.get`), with
    /// `nextCursor` while more rows follow.
    pub(crate) async fn full_page(
        &self,
        ws: &WorkspaceId,
        options: &intent_core::script_lists::ScriptListOptions,
    ) -> Result<Value> {
        let scope = intent_core::script_lists::full_scope(ws.as_str());
        let boundary = options.boundary(&scope)?;
        self.list_filtered_inner(ws, intent_core::ScriptArchiveFilter::Active, false)
            .await?;
        let saved_only = self.saved_only(ws).await?;
        let guard = self.scripts.lock().unwrap();
        let mut rows: Vec<&ManagedScript> = guard
            .iter()
            .filter(|((w, _), m)| {
                w == ws
                    && m.def.archived_at.is_none()
                    && (!saved_only || m.def.purpose == intent_core::ScriptPurpose::Saved)
            })
            .map(|(_, m)| m)
            .filter(|m| {
                boundary.as_ref().is_none_or(|(created, id)| {
                    (m.def.created_at.as_str(), m.def.id.as_str()) > (created.as_str(), id.as_str())
                })
            })
            .collect();
        rows.sort_by(|a, b| {
            (a.def.created_at.as_str(), a.def.id.as_str())
                .cmp(&(b.def.created_at.as_str(), b.def.id.as_str()))
        });
        let mut scripts = Vec::new();
        let mut bytes = 0usize;
        for m in &rows {
            let mut row = self.row(&m.def, &m.runtime());
            intent_services::feature_api::pagination::bound_row(
                &mut row,
                FULL_PAGE_MAX_BYTES - LIST_ENVELOPE_RESERVE,
                &["id", "workspaceId", "createdAt"],
            );
            let len = serde_json::to_vec(&row).map_or(0, |v| v.len()) + 1;
            if scripts.len() == options.limit
                || (!scripts.is_empty() && bytes + len > FULL_PAGE_MAX_BYTES)
            {
                break;
            }
            bytes += len;
            scripts.push(row);
        }
        let mut page = json!({ "scripts": [] });
        if scripts.len() < rows.len() {
            let last = rows[scripts.len() - 1];
            page["nextCursor"] = json!(intent_core::script_lists::cursor(
                &scope,
                &last.def.created_at,
                &last.def.id
            ));
        }
        page["scripts"] = Value::Array(scripts);
        Ok(page)
    }

    pub(crate) async fn get(&self, ws: &WorkspaceId, id: &str) -> Result<Value> {
        let def = self
            .store
            .get_active_script(ws, id)
            .await?
            .ok_or_else(|| Error::InvalidParams("unknown script ID".into()))?;
        let state = self
            .scripts
            .lock()
            .unwrap()
            .get(&(ws.clone(), id.to_owned()))
            .map(ManagedScript::runtime)
            .unwrap_or_default();
        Ok(self.row(&def, &state))
    }

    pub(crate) async fn list_filtered(
        &self,
        workspace_id: &WorkspaceId,
        archive: intent_core::ScriptArchiveFilter,
    ) -> Result<Value> {
        self.list_filtered_inner(workspace_id, archive, true).await
    }

    async fn list_filtered_inner(
        &self,
        workspace_id: &WorkspaceId,
        archive: intent_core::ScriptArchiveFilter,
        serialize: bool,
    ) -> Result<Value> {
        if archive != intent_core::ScriptArchiveFilter::Active {
            return Err(Error::InvalidParams(
                "only active script lists are supported".into(),
            ));
        }
        let saved_only = self.saved_only(workspace_id).await?;
        let selected = |m: &ManagedScript| {
            m.def.archived_at.is_none()
                && (!saved_only || m.def.purpose == intent_core::ScriptPurpose::Saved)
        };
        // Filter the existing registry before serializing full definitions.
        // Nonempty registries need no initialization read, even if filtered empty.
        {
            let guard = self.scripts.lock().unwrap();
            if !serialize && guard.keys().any(|(ws, _)| ws == workspace_id) {
                return Ok(Value::Null);
            }
            let mut scripts: Vec<(String, Value)> = guard
                .iter()
                .filter(|((ws, _), m)| ws == workspace_id && selected(m))
                .map(|(_, m)| (m.def.created_at.clone(), self.row(&m.def, &m.runtime())))
                .collect();
            if guard.iter().any(|((ws, _), _)| ws == workspace_id) {
                scripts.sort_by(|a, b| {
                    a.0.cmp(&b.0)
                        .then_with(|| a.1["id"].as_str().cmp(&b.1["id"].as_str()))
                });
                let scripts: Vec<Value> = scripts.into_iter().map(|(_, v)| v).collect();
                return Ok(json!({ "scripts": scripts }));
            }
        } // guard dropped here

        // Check durable initialization before bootstrapping an empty workspace.
        // Use a per-workspace async lock to prevent concurrent bootstrap attempts
        // from creating duplicate script rows (modeled after intent-git::WorktreeLocks).
        self.locks
            .with_lock(workspace_id, || async {
                // Re-check after acquiring the lock — another caller may have bootstrapped
                {
                    let guard = self.scripts.lock().unwrap();
                    let scripts_exist = guard.iter().any(|((ws, _), _)| ws == workspace_id);
                    if scripts_exist {
                        if !serialize {
                            return Ok(Value::Null);
                        }
                        // Already bootstrapped by a concurrent caller
                        let mut scripts: Vec<(String, Value)> = guard
                            .iter()
                            .filter(|((ws, _), m)| ws == workspace_id && selected(m))
                            .map(|(_, m)| {
                                (m.def.created_at.clone(), self.row(&m.def, &m.runtime()))
                            })
                            .collect();
                        scripts.sort_by(|a, b| {
                            a.0.cmp(&b.0)
                                .then_with(|| a.1["id"].as_str().cmp(&b.1["id"].as_str()))
                        });
                        let scripts: Vec<Value> = scripts.into_iter().map(|(_, v)| v).collect();
                        return Ok(json!({ "scripts": scripts }));
                    }
                } // guard dropped here

                // Membership alone cannot distinguish a new workspace from a purge.
                // The store marks initialization atomically with script insertion,
                // so this also fences reseeding while removal is tearing down runtime.
                if self
                    .store
                    .workspace_scripts_initialized(workspace_id)
                    .await?
                {
                    return Ok(json!({ "scripts": [] }));
                }

                // Importing repository commands creates executable definitions.
                // A scoped guest may operate saved definitions, never bootstrap
                // new commands through the ostensibly read-only list endpoint.
                if let Some(services) = &self.owner_services {
                    if services
                        .require_workspace_manager(workspace_id, "script bootstrap")
                        .await
                        .is_err()
                    {
                        return Ok(json!({ "scripts": [] }));
                    }
                }
                // Now safe to bootstrap
                if let Ok(ws) = self.store.get_workspace(workspace_id).await {
                    if let Some(repo_path) = ws
                        .repository_path
                        .as_deref()
                        .filter(|p| !p.is_empty())
                        .map(PathBuf::from)
                    {
                        let repo_config =
                            intent_services::feature_api::repo_config::read_repo_config(&repo_path)
                                .await;
                        if let Some(repo_scripts) = repo_config.scripts {
                            let now = now_iso();
                            let scripts: Vec<Script> = repo_scripts
                                .into_iter()
                                // Repo config is user-supplied: apply the same
                                // save-time caps, skipping (not failing on) an
                                // over-cap entry so the others still seed.
                                .filter(|repo_script| {
                                    match check_script_fields(
                                        &repo_script.name,
                                        repo_script.cwd.as_deref(),
                                        None,
                                        repo_script.env.as_ref(),
                                    ) {
                                        Ok(()) => true,
                                        Err(e) => {
                                            tracing::warn!(
                                                workspace = %workspace_id,
                                                error = %e,
                                                "skipping repo-config script over the field size limit"
                                            );
                                            false
                                        }
                                    }
                                })
                                .map(|repo_script| Script {
                                    purpose: intent_core::ScriptPurpose::Saved,
                                    archived_at: None,
                                    last_run: None,
                                    id: uuid::Uuid::new_v4().to_string(),
                                    workspace_id: workspace_id.to_string(),
                                    name: repo_script.name,
                                    command: repo_script.command,
                                    cwd: repo_script.cwd,
                                    env: repo_script.env,
                                    mode: match repo_script.mode {
                                        intent_core::RepoScriptMode::Service => ScriptMode::Service,
                                        intent_core::RepoScriptMode::Command => ScriptMode::Command,
                                    },
                                    category: repo_script.category.map(|c| {
                                        match c {
                                            intent_core::RepoScriptCategory::Dev => "dev",
                                            intent_core::RepoScriptCategory::Test => "test",
                                            intent_core::RepoScriptCategory::Build => "build",
                                            intent_core::RepoScriptCategory::Lint => "lint",
                                            intent_core::RepoScriptCategory::Typecheck => {
                                                "typecheck"
                                            }
                                            intent_core::RepoScriptCategory::Format => "format",
                                            intent_core::RepoScriptCategory::Storybook => {
                                                "storybook"
                                            }
                                            intent_core::RepoScriptCategory::Other => "other",
                                        }
                                        .to_string()
                                    }),
                                    source: "user".to_string(),
                                    auto_start: repo_script.auto_start,
                                    created_at: now.clone(),
                                    updated_at: None,
                                    remote_author: None,
                                    health_url: None,
                                    ready_pattern: None,
                                })
                                .collect();
                            // Register the whole set at once: a list that
                            // skips the bootstrap lock (the autoStart kick runs
                            // one alongside a client's first list) must never
                            // see a partial set. Each new id's locks are held
                            // from before the commit until its `created` event
                            // is out, so no hydrate or ensure_known registers
                            // one of them alone in between.
                            let ids: Vec<String> = scripts.iter().map(|s| s.id.clone()).collect();
                            let mut held = Vec::with_capacity(ids.len() * 2);
                            for id in &ids {
                                held.push(self.locks.definition_lock(id).lock_owned().await);
                                held.push(self.locks.publication_lock(id).lock_owned().await);
                            }
                            // Persist in one batched upsert — one INSERT per
                            // script here tripped the per-dispatch statement
                            // budget (intent-hq/monorepo#1778) — then register.
                            if let Some(park) = &self.parks.bootstrap_persist {
                                park.pause().await;
                            }
                            let scripts =
                                if self.store.bootstrap_scripts(workspace_id, &scripts).await? {
                                    scripts
                                } else {
                                    held.clear();
                                    Vec::new()
                                };
                            {
                                let mut registry = self.scripts.lock().unwrap();
                                for script in scripts {
                                    let key = (workspace_id.clone(), script.id.clone());
                                    debug_assert!(
                                        !registry.contains_key(&key),
                                        "a bootstrapped script was registered before its bootstrap"
                                    );
                                    registry
                                        .entry(key)
                                        .or_insert_with(|| ManagedScript {
                                            def: script,
                                            state: ScriptRuntimeState::default(),
                                            pty_id: None,
                                            monitor_attempt: None,
                                            output_cursor: None,
                                            stopped_by_user: false,
                                            supervisor: None,
                                            generation: next_generation(),
                                            lost_at_daemon_stop: false,
                                            running_at_shutdown: false,
                                            run_reserved: None,
                                            run_id: None,
                                            run_generation: None,
                                            cancellation: None,
                                            pending_result: None,
                                            check: readiness::AttemptCheck::default(),
                                        });
                                }
                            }
                            for (index, id) in ids.iter().enumerate() {
                                self.emit_changed_locked(workspace_id, id, "created").await;
                                if let Some(park) = self
                                    .parks
                                    .bootstrap_registered
                                    .as_ref()
                                    .filter(|_| index == 0)
                                {
                                    park.pause().await;
                                }
                            }
                            drop(held);
                            if !serialize {
                                return Ok(Value::Null);
                            }
                            // Re-read scripts after bootstrapping
                            let guard = self.scripts.lock().unwrap();
                            let mut scripts: Vec<(String, Value)> = guard
                                .iter()
                                .filter(|((ws, _), m)| ws == workspace_id && selected(m))
                                .map(|(_, m)| {
                                    (m.def.created_at.clone(), self.row(&m.def, &m.runtime()))
                                })
                                .collect();
                            scripts.sort_by(|a, b| {
                                a.0.cmp(&b.0)
                                    .then_with(|| a.1["id"].as_str().cmp(&b.1["id"].as_str()))
                            });
                            let scripts: Vec<Value> = scripts.into_iter().map(|(_, v)| v).collect();
                            return Ok(json!({ "scripts": scripts }));
                        }
                    }
                }

                // If we get here, workspace was empty and no repo config scripts found
                Ok(json!({ "scripts": [] }))
            })
            .await
    }

    /// `script.remove`: stop (if running), forget, and unpersist a script.
    /// Scoped to `workspace_id`: an id owned by a different workspace surfaces
    /// as `NotFound` (no cross-workspace takeover).
    pub(crate) async fn remove(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
    ) -> Result<Value> {
        self.remove_with_scope(workspace_id, script_id, false).await
    }

    /// Non-administrators may remove only the durable row in this workspace.
    pub(crate) async fn remove_in_workspace(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
    ) -> Result<Value> {
        self.remove_with_scope(workspace_id, script_id, true).await
    }

    async fn remove_with_scope(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        scoped: bool,
    ) -> Result<Value> {
        let lock = self.locks.definition_lock(script_id);
        let _guard = lock.lock().await;
        self.refuse_if_retired_locked(workspace_id).await?;
        if scoped && self.store.script_workspace(script_id).await?.as_ref() != Some(workspace_id) {
            return Err(Error::NotFound(format!("script {script_id}")));
        }

        self.ensure_known_locked(workspace_id, script_id).await?;

        if self
            .scripts
            .lock()
            .unwrap()
            .get(&(workspace_id.clone(), script_id.to_owned()))
            .is_some_and(|m| m.run_id.is_some())
        {
            self.stop_inner_reason(
                workspace_id,
                script_id,
                true,
                "cancelled by definition removal",
            )
            .await?;
        }
        if let Some(runs) = self.machine_runs() {
            runs.cancel_script(workspace_id, script_id, "cancelled by definition removal")
                .await;
        }
        let publication = self.locks.publication_lock(script_id);
        let publishing = publication.lock().await;
        if scoped {
            if !self
                .scripts
                .lock()
                .unwrap()
                .contains_key(&(workspace_id.clone(), script_id.to_string()))
            {
                return Err(Error::NotFound(format!("script {script_id}")));
            }
            // Atomically refuse a foreign durable id before taking the local
            // runtime entry, stopping its process, or publishing a change.
            self.store
                .remove_script_in_workspace(workspace_id, script_id)
                .await?;
        }
        let removed = self
            .scripts
            .lock()
            .unwrap()
            .remove(&(workspace_id.clone(), script_id.to_string()));
        let Some(mut managed) = removed else {
            return Err(Error::NotFound(format!("script {script_id}")));
        };
        drop(publishing);
        self.refresh_scripts_running(workspace_id).await;
        // Cooperative teardown (monorepo#1180): kill the recorded PTY, then
        // *await* the supervisor instead of aborting it. An abort could land
        // in the pre-registration window (after `pty.spawn`, before
        // `mark_running` records the id) and orphan the fresh PTY; awaited,
        // the supervisor sees the entry gone and reaps it itself. The registry
        // mutex is released, while the definition lock fences creates/removes.
        let handle = managed.supervisor.take();
        if let Some(pty_id) = managed.pty_id {
            self.pty.kill(pty_id).await;
        }
        if let Some(handle) = handle {
            if let Err(e) = handle.await {
                tracing::warn!(script = %script_id, error = %e, "script supervisor join failed during remove teardown");
            }
        }
        let _publishing = publication.lock().await;
        if !scoped {
            self.store.remove_script(script_id).await?;
        }
        self.delete_script_output(workspace_id, script_id).await;
        publish_event(
            self.bus.as_ref(),
            script_event(
                workspace_id,
                SCRIPT_CHANGED,
                json!({ "scriptId": script_id, "action": "removed", "purpose": managed.def.purpose }),
            ),
        )
        .await;
        Ok(json!({ "ok": true, "scriptId": script_id }))
    }

    /// Delete every on-disk log of one script. Best-effort: a failure is
    /// logged and never fails the caller.
    async fn delete_script_output(&self, workspace_id: &WorkspaceId, script_id: &str) {
        let store = self.output_store.clone();
        let (ws, id) = (workspace_id.as_str().to_owned(), script_id.to_owned());
        match tokio::task::spawn_blocking(move || store.delete_script(&ws, &id)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::warn!(workspace = %workspace_id, script = %script_id, error = %e, "script output delete failed");
            }
            Err(e) => {
                tracing::warn!(workspace = %workspace_id, script = %script_id, error = %e, "script output delete task failed");
            }
        }
    }

    /// Close one workspace's scripts for deletion: refuse new launches,
    /// service auto-restarts and output logs, then stop every running script
    /// with `script.stop` semantics. Each script's definition lock is taken,
    /// so a launch admitted before the mark finishes admission first and is
    /// then stopped. Best-effort: a failed stop is logged and the rest still
    /// stop. The mark lasts until the returned guard is dropped.
    pub(crate) async fn close_workspace(&self, workspace_id: &WorkspaceId) -> WorkspaceClosing {
        self.locks.set_closing(workspace_id, true);
        let mut closing = WorkspaceClosing {
            locks: self.locks.clone(),
            workspace_id: workspace_id.clone(),
            unsettled: Vec::new(),
        };
        // Wait out every `script.create` admitted before the mark: its new
        // id is committed and registered before the snapshot below.
        drop(self.locks.create_admission(workspace_id).write().await);
        closing.unsettled = self
            .stop_live_scripts(workspace_id, "cancelled by workspace deletion", false)
            .await;
        if let Some(park) = &self.parks.workspace_closed {
            park.pause().await;
        }
        closing
    }

    /// Whether `workspace_id` has any live or admitted script (command,
    /// service, or remote machine run).
    pub(crate) fn workspace_has_live_scripts(&self, workspace_id: &WorkspaceId) -> bool {
        let local_live = self
            .scripts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|((ws, _), m)| ws == workspace_id && self.entry_is_live_or_admitted(m));
        if local_live {
            return true;
        }
        self.machine_runs()
            .is_some_and(|runs| !runs.live_in(workspace_id).is_empty())
    }

    /// Coordinate with script-start admission before deleting artifacts inside
    /// `workspace_id`: sets the closing mark to block new launches, drains any
    /// in-flight `script.create` / `script.start` admission under per-script
    /// definition locks, and checks whether any script is live or admitted.
    /// Returns `None` (and releases the mark without stopping anything) if any
    /// script is live; returns `Some(guard)` otherwise so launches stay blocked
    /// until `guard` is dropped.
    pub(crate) async fn try_guard_no_running_scripts(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Option<WorkspaceClosing> {
        self.locks.set_closing(workspace_id, true);
        let closing = WorkspaceClosing {
            locks: self.locks.clone(),
            workspace_id: workspace_id.clone(),
            unsettled: Vec::new(),
        };
        drop(self.locks.create_admission(workspace_id).write().await);
        let ids: Vec<String> = self
            .scripts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .filter(|(ws, _)| ws == workspace_id)
            .map(|(_, id)| id.clone())
            .collect();
        for id in ids {
            let lock = self.locks.definition_lock(&id);
            let _guard = lock.lock().await;
            let live = self
                .scripts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&(workspace_id.clone(), id))
                .is_some_and(|m| self.entry_is_live_or_admitted(m));
            if live {
                drop(closing);
                return None;
            }
        }
        if self
            .machine_runs()
            .is_some_and(|runs| !runs.live_in(workspace_id).is_empty())
        {
            drop(closing);
            return None;
        }
        Some(closing)
    }

    /// The workspace was archived: stop every running script with
    /// `script.stop` semantics (scripts.md "autoStart"), so nothing keeps
    /// running and no was-running marker survives for boot to restore.
    /// Remote agents' machine runs are stopped too.
    pub(crate) async fn stop_for_archive(&self, workspace_id: &WorkspaceId) {
        let unsettled = self
            .stop_live_scripts(workspace_id, "cancelled by workspace archive", true)
            .await;
        if !unsettled.is_empty() {
            tracing::warn!(workspace = %workspace_id, ?unsettled, "scripts still live after workspace archive");
        }
        self.stop_machine_runs_while_archived(workspace_id).await;
    }

    /// Stop each live machine run of `workspace_id` as the app's
    /// `script.stop({ remoteAgentId })` does, while the row is still
    /// archived. The stops run at once, so an unreachable machine delays the
    /// archive by one bounded stop wait, not one per run.
    async fn stop_machine_runs_while_archived(&self, workspace_id: &WorkspaceId) {
        let Some(runs) = self.machine_runs() else {
            return;
        };
        let stops: Vec<_> = runs
            .live_in(workspace_id)
            .into_iter()
            .map(|place| {
                let (runs, store) = (runs.clone(), self.store.clone());
                intent_core::caller::spawn_with_current_caller(async move {
                    let archived = store
                        .get_workspace(&place.workspace_id)
                        .await
                        .is_ok_and(|row| row.archived);
                    if !archived {
                        return;
                    }
                    if let Err(e) = runs
                        .stop_live(&place, "cancelled by workspace archive")
                        .await
                    {
                        tracing::warn!(
                            workspace = %place.workspace_id,
                            script = %place.script_id,
                            agent = %place.agent_id,
                            error = %e,
                            "machine run stop failed on workspace archive"
                        );
                    }
                })
            })
            .collect();
        for stop in stops {
            if let Err(e) = stop.await {
                tracing::warn!(workspace = %workspace_id, error = %e, "machine run stop task failed on workspace archive");
            }
        }
    }

    /// Stop each live or admitted script of `workspace_id` under its
    /// definition lock; returns the ids still live or admitted after the
    /// stop. With `while_archived` the loop ends once the row is no longer
    /// archived, so an unarchive that wins the race keeps its scripts.
    /// Best-effort: a failed stop is logged and the rest still stop.
    async fn stop_live_scripts(
        &self,
        workspace_id: &WorkspaceId,
        reason: &'static str,
        while_archived: bool,
    ) -> Vec<String> {
        let ids: Vec<String> = self
            .scripts
            .lock()
            .unwrap()
            .keys()
            .filter(|(ws, _)| ws == workspace_id)
            .map(|(_, id)| id.clone())
            .collect();
        let mut unsettled = Vec::new();
        for id in ids {
            let lock = self.locks.definition_lock(&id);
            let _guard = lock.lock().await;
            let live = |mgr: &Self| {
                mgr.scripts
                    .lock()
                    .unwrap()
                    .get(&(workspace_id.clone(), id.clone()))
                    .is_some_and(|m| mgr.entry_is_live_or_admitted(m))
            };
            if !live(self) {
                continue;
            }
            if while_archived
                && !self
                    .store
                    .get_workspace(workspace_id)
                    .await
                    .is_ok_and(|row| row.archived)
            {
                break;
            }
            if let Err(e) = self
                .stop_inner_reason(workspace_id, &id, true, reason)
                .await
            {
                tracing::warn!(workspace = %workspace_id, script = %id, error = %e, reason, "workspace script stop failed");
            }
            // Still under this script's lock: a failed stop, or a result
            // that could not be persisted, leaves it live or admitted.
            if live(self) {
                unsettled.push(id);
            }
        }
        unsettled
    }

    /// `script.status`: the script's runtime state. Scoped to `workspace_id`.
    pub(crate) fn status(&self, workspace_id: &WorkspaceId, script_id: &str) -> Result<Value> {
        let guard = self.scripts.lock().unwrap();
        let m = guard
            .get(&(workspace_id.clone(), script_id.to_string()))
            .ok_or_else(|| Error::NotFound(format!("script {script_id}")))?;
        Ok(serde_json::to_value(m.runtime()).unwrap_or_else(|_| json!({})))
    }

    /// `script.output`: the latest run's on-disk output log rendered as
    /// plaintext output-buffer text — a bare JSON string, not an object
    /// (mirrors `ws.script.output`, PROTOCOL §5.8). The trailing `max_lines`
    /// (default 100) are returned under a `[... lines]` header; an empty log
    /// (or no run yet) yields `"No output yet."`. The log outlives the PTY,
    /// archive, and daemon restarts (the latest run id is durable state).
    ///
    /// TA-2 / §5.5 opt-in pagination: when `paginate` (or a `page_token`) is set,
    /// the historical output is returned as a `{ items, nextToken }` envelope
    /// of lines ordered newest→oldest with an opaque continuation token, instead
    /// of the legacy bare string.
    pub(crate) async fn output(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        max_lines: Option<i64>,
        paginate: bool,
        page_token: Option<&String>,
    ) -> Result<Value> {
        let run = {
            let guard = self.scripts.lock().unwrap();
            let m = guard
                .get(&(workspace_id.clone(), script_id.to_string()))
                .ok_or_else(|| Error::NotFound(format!("script {script_id}")))?;
            m.state.run_id.clone()
        };
        let paginate = paginate || page_token.is_some();
        let Some(run) = run else {
            return Ok(if paginate {
                intent_services::feature_api::pagination::paginate_text_lines(
                    "",
                    max_lines,
                    page_token.map(std::string::String::as_str),
                )
            } else {
                Value::String("No output yet.".to_string())
            });
        };
        let store = self.output_store.clone();
        let ws = workspace_id.as_str().to_owned();
        let id = script_id.to_owned();
        let token = page_token.cloned();
        tokio::task::spawn_blocking(move || {
            if paginate {
                return store.paginate(&ws, &id, &run, max_lines, token.as_deref());
            }
            let line_count = clamp_line_count(max_lines, 100);
            let Some(tail) = store.tail(&ws, &id, &run, line_count)? else {
                return Ok(Value::String("No output yet.".to_string()));
            };
            if !tail.has_output {
                return Ok(Value::String("No output yet.".to_string()));
            }
            Ok(Value::String(format_output_tail(
                &tail.text,
                tail.total_lines,
                line_count,
            )))
        })
        .await
        .map_err(|e| Error::Internal(format!("script output read failed: {e}")))?
    }

    /// `script.output` with `cursor: true` (§5.8 output cursors): the latest
    /// run's newest `max_lines` log lines (default 100) as base64 raw bytes,
    /// cut to the serve window, with their stream positions.
    pub(crate) async fn output_cursor(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        max_lines: Option<i64>,
    ) -> Result<Value> {
        let run = {
            let guard = self.scripts.lock().unwrap();
            let m = guard
                .get(&(workspace_id.clone(), script_id.to_string()))
                .ok_or_else(|| Error::NotFound(format!("script {script_id}")))?;
            m.state.run_id.clone()
        };
        let boot = self.pty.daemon_boot_id().to_owned();
        let Some(run) = run else {
            return Ok(json!({
                "runId": null, "daemonBootId": boot, "data": "",
                "startOffset": "0", "endOffset": "0", "logStartOffset": "0", "totalLines": 0,
            }));
        };
        let store = self.output_store.clone();
        let (ws, id, run_id) = (
            workspace_id.as_str().to_owned(),
            script_id.to_owned(),
            run.clone(),
        );
        let line_count = clamp_line_count(max_lines, 100);
        let tail = tokio::task::spawn_blocking(move || {
            store.cursor_tail(&ws, &id, &run_id, line_count, OUTPUT_CURSOR_MAX_BYTES)
        })
        .await
        .map_err(|e| Error::Internal(format!("script output read failed: {e}")))??;
        let (data, start, end, log_start, total_lines) = tail.map_or_else(
            || (String::new(), 0, 0, 0, 0),
            |t| {
                (
                    base64::engine::general_purpose::STANDARD.encode(&t.bytes),
                    t.start,
                    t.end,
                    t.log_start,
                    t.total_lines,
                )
            },
        );
        Ok(json!({
            "runId": run,
            "daemonBootId": boot,
            "data": data,
            "startOffset": start.to_string(),
            "endOffset": end.to_string(),
            "logStartOffset": log_start.to_string(),
            "totalLines": total_lines,
        }))
    }

    /// The trailing [`RUN_RESULT_OUTPUT_BYTES`] of one run's log as text.
    async fn run_log_text(&self, ws: &WorkspaceId, id: &str, run: Option<String>) -> String {
        let Some(run) = run else {
            return String::new();
        };
        let store = self.output_store.clone();
        let (ws, id) = (ws.as_str().to_owned(), id.to_owned());
        let bytes = tokio::task::spawn_blocking(move || {
            store.tail_bytes(&ws, &id, &run, RUN_RESULT_OUTPUT_BYTES)
        })
        .await;
        match bytes {
            Ok(Ok(bytes)) => String::from_utf8_lossy(&bytes.unwrap_or_default()).into_owned(),
            Ok(Err(error)) => {
                tracing::warn!(%error, "script run output read failed");
                String::new()
            }
            Err(error) => {
                tracing::warn!(%error, "script run output read failed");
                String::new()
            }
        }
    }

    /// `script.start`: spawn the script and run its supervisor loop. A script
    /// already running (or already launching) is a no-op (mirrors the TS
    /// warn-and-return). Scoped to `workspace_id`.
    ///
    /// Durable restoration and admission hold the definition lock shared by
    /// archive, replacement, stop and restart. An owned task carries admission
    /// across caller cancellation. Reservation and supervisor registration then
    /// happen synchronously, before replying, so status observes `starting`.
    /// The supervisor publishes `starting` before the first running/exit state.
    pub(crate) async fn start(&self, workspace_id: &WorkspaceId, script_id: &str) -> Result<Value> {
        self.start_as(workspace_id, script_id, StartKind::Client, None)
            .await
    }

    /// Start a command-mode script with per-run `secretEnv` values resolved
    /// from the calling agent's memory-only vault (PROTOCOL §5.56).
    ///
    /// Rejects service scripts and already-running scripts before admission.
    pub(crate) async fn start_with_secrets(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        secrets: intent_services::secret_requests::ScriptSecretRun,
    ) -> Result<Value> {
        self.start_as(workspace_id, script_id, StartKind::Client, Some(secrets))
            .await
    }

    /// A daemon-initiated `autoStart` start (scripts.md "autoStart"): as
    /// [`Self::start`], but nothing launches unless the workspace is still
    /// active when the script's definition lock is held. `None` when it
    /// did not launch for that reason.
    pub(crate) async fn start_auto(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
    ) -> Result<Option<Value>> {
        let reply = self
            .start_as(workspace_id, script_id, StartKind::AutoStart, None)
            .await?;
        Ok((!reply.is_null()).then_some(reply))
    }

    fn start_reply(&self, ws: &WorkspaceId, id: &str) -> Value {
        let mut reply = json!({"ok":true,"scriptId":id});
        if let Ok(state) = self.status(ws, id) {
            if let Some(run) = state.get("runId") {
                reply["runId"] = run.clone();
            }
        }
        reply
    }

    fn ensure_command_mode(&self, ws: &WorkspaceId, id: &str) -> Result<()> {
        let scripts = self.scripts.lock().unwrap();
        let m = scripts
            .get(&(ws.clone(), id.to_owned()))
            .ok_or_else(|| Error::NotFound(format!("script {id}")))?;
        if m.def.mode != ScriptMode::Command {
            return Err(Error::InvalidParams(
                "secretEnv is only supported on command-mode scripts, not service scripts".into(),
            ));
        }
        Ok(())
    }

    async fn reject_home_secrets(&self, ws: &WorkspaceId) -> Result<()> {
        if self.runs_on_home(ws).await? {
            return Err(Error::InvalidParams(
                "secretEnv is not supported for scripts running on a remote workspace home; secret values never cross the node link"
                    .into(),
            ));
        }
        Ok(())
    }

    async fn start_as(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        kind: StartKind,
        secrets: Option<intent_services::secret_requests::ScriptSecretRun>,
    ) -> Result<Value> {
        self.ensure_known(workspace_id, script_id).await?;
        if secrets.is_some() {
            self.ensure_command_mode(workspace_id, script_id)?;
            self.reject_home_secrets(workspace_id).await?;
            if self.is_live(workspace_id, script_id)? {
                return Err(Error::InvalidParams(
                    "script is already running; stop it before starting a run with secretEnv"
                        .into(),
                ));
            }
        }
        // A daemon start never trusts a lock-free "live" reading: an archive
        // stop may hold the lock and end that run, so it re-checks under it.
        if kind == StartKind::Client && self.is_live(workspace_id, script_id)? {
            return Ok(self.start_reply(workspace_id, script_id));
        }
        // A home run's machine is dialed first: an unreachable home fails
        // the start with `home-unavailable`, and no lock waits on a dial.
        self.connect_home(workspace_id).await?;
        let mgr = self.clone();
        let ws = workspace_id.clone();
        let id = script_id.to_owned();
        self.spawn_admission(async move { mgr.start_owned(&ws, &id, kind, secrets).await })
            .await
            .map_err(|e| Error::Internal(format!("script start admission failed: {e}")))?
    }

    async fn start_owned(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        kind: StartKind,
        secrets: Option<intent_services::secret_requests::ScriptSecretRun>,
    ) -> Result<Value> {
        self.signal_admission_wait();
        let lock = self.locks.definition_lock(script_id);
        let _guard = lock.lock().await;
        self.require_admission(workspace_id, script_id).await?;
        self.require_launch_open_locked(workspace_id).await?;
        // Under the definition lock an archive's stop also takes: a daemon
        // start either launches before the archive commits (and the archive
        // then stops it) or sees the archived row and launches nothing.
        if kind != StartKind::Client {
            if let Some(svc) = &self.owner_services {
                if !svc.workspace_accepts_auto_start(workspace_id).await? {
                    return Ok(Value::Null);
                }
            }
        }
        if secrets.is_some() {
            self.ensure_command_mode(workspace_id, script_id)?;
            self.reject_home_secrets(workspace_id).await?;
            if self.is_live(workspace_id, script_id)? {
                return Err(Error::InvalidParams(
                    "script is already running; stop it before starting a run with secretEnv"
                        .into(),
                ));
            }
        }
        if self.is_live(workspace_id, script_id)? {
            return Ok(self.start_reply(workspace_id, script_id));
        }
        // Decide before admission: a skipped boot start must leave no admitted run.
        if kind == StartKind::Restore
            && !self
                .scripts
                .lock()
                .unwrap()
                .get(&(workspace_id.clone(), script_id.to_owned()))
                .is_some_and(Self::boot_start_eligible)
        {
            return Ok(json!({ "ok": true, "scriptId": script_id }));
        }
        self.finish_previous_locked(workspace_id, script_id).await;
        // Boot restore and `autoStart` are the daemon's own starts.
        let started_by = (kind == StartKind::Client)
            .then(ScriptStartedBy::current)
            .flatten();
        self.prepare_launch(workspace_id, script_id, started_by)
            .await?;
        let publication = self.locks.publication_lock(script_id);
        let _publishing = publication.lock().await;
        self.start_inner(workspace_id, script_id, kind == StartKind::Restore, secrets)
    }

    /// A stop, upsert, autoStart toggle-off or archive racing boot hydration
    /// must not be undone by the boot start.
    fn boot_start_eligible(m: &ManagedScript) -> bool {
        !m.stopped_by_user
            && m.def.archived_at.is_none()
            && (m.state.previously_running == Some(true) || m.def.auto_start == Some(true))
    }

    fn start_inner(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        restoring: bool,
        secrets: Option<intent_services::secret_requests::ScriptSecretRun>,
    ) -> Result<Value> {
        let key = (workspace_id.clone(), script_id.to_string());
        let mut guard = self.scripts.lock().unwrap();
        let m = guard
            .get_mut(&key)
            .ok_or_else(|| Error::NotFound(format!("script {script_id}")))?;
        if restoring && !Self::boot_start_eligible(m) {
            return Ok(json!({ "ok": true, "scriptId": script_id }));
        }
        if matches!(
            m.state.status,
            ScriptStatus::Running | ScriptStatus::Starting
        ) {
            let mut reply = json!({ "ok": true, "scriptId": script_id });
            if let Some(run) = &m.state.run_id {
                reply["runId"] = json!(run);
            }
            return Ok(reply);
        }
        m.stopped_by_user = false;
        m.generation = next_generation();
        m.run_generation = Some(m.generation);
        m.pending_result = None;
        m.cancellation = None;
        let launching = if m.state.status == ScriptStatus::Restarting {
            None
        } else {
            m.state.status = ScriptStatus::Starting;
            m.state.pid = None;
            m.state.started_at = None;
            m.state.exit_code = None;
            m.state.exit_reason = None;
            m.state.stopped_at = None;
            m.state.error = None;
            m.state.detected_url = None;
            m.state.served_ports = None;
            Some(m.runtime())
        };
        let def = m.def.clone();
        let generation = m.generation;
        let mgr = self.clone();
        let ws = workspace_id.clone();
        let sid = script_id.to_string();
        m.supervisor = Some(self.spawn_owned(async move {
            if launching.is_some() {
                mgr.emit_state_for(&ws, &sid, generation).await;
            }
            mgr.supervise(ws, sid, def, generation, restoring, secrets)
                .await;
        }));
        let run_id = m.state.run_id.clone();
        drop(guard);
        Ok(json!({ "ok": true, "scriptId": script_id, "runId":run_id }))
    }

    /// `script.stop`: flag user-stop, kill the PTY (cancelling auto-restart), and
    /// await the supervisor's teardown. Scoped to `workspace_id`.
    ///
    /// A stop on a non-running script that still carries the hydrated
    /// `previouslyRunning` marker is the FE dismiss affordance: it durably
    /// clears the `was_running` marker, publishes the cleared state as
    /// `script:state` so subscribers drop the marker too, and returns ok (a
    /// stopped script is exactly the requested state, not an error). The
    /// hydrated command-mode `lost` reading dismisses the same way: the
    /// marker is cleared and a plain `idle` state is published.
    ///
    /// A stop inside the `starting` launch window (intent-hq/intent#4858) has
    /// no recorded PTY yet: the flag makes the supervisor's `mark_running`
    /// refuse and reap its fresh PTY, and once it has settled the status is
    /// returned to `idle` and published so subscribers never retain a stale
    /// `starting`.
    pub(crate) async fn stop(&self, workspace_id: &WorkspaceId, script_id: &str) -> Result<Value> {
        let mgr = self.clone();
        let ws = workspace_id.clone();
        let id = script_id.to_owned();
        self.spawn_admission(async move {
            mgr.signal_admission_wait();
            let lock = mgr.locks.definition_lock(&id);
            let _guard = lock.lock().await;
            mgr.require_admission(&ws, &id).await?;
            // A live or admitted script cannot belong to a retired
            // workspace: retirement stops every one under its closing mark
            // (and this lock) before the row flips, and launches are refused
            // from the mark on. Only an idle entry needs the row read, which
            // keeps a stop racing a launch window free of an extra store
            // round trip before it raises the stop flag.
            let live = mgr
                .scripts
                .lock()
                .unwrap()
                .get(&(ws.clone(), id.clone()))
                .is_some_and(|m| mgr.entry_is_live(m) && m.pending_result.is_none());
            if !live {
                mgr.refuse_if_retired_locked(&ws).await?;
            }
            mgr.ensure_known_locked(&ws, &id).await?;
            mgr.stop_inner(&ws, &id, true).await
        })
        .await
        .map_err(|e| Error::Internal(format!("script stop failed: {e}")))?
    }

    async fn stop_inner(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        retire: bool,
    ) -> Result<Value> {
        self.stop_inner_reason(workspace_id, script_id, retire, "cancelled by script.stop")
            .await
    }

    async fn stop_inner_reason(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        retire: bool,
        reason: &'static str,
    ) -> Result<Value> {
        let key = (workspace_id.clone(), script_id.to_string());
        // A home run (nodeProtocol 19) is stopped on its machine first, and
        // nothing here settles or replaces it until the machine confirms
        // its end. Flagged first, so an end that comes later is a stop, not
        // a crash to restart.
        let home_pty = {
            let mut guard = self.scripts.lock().unwrap();
            let m = guard
                .get_mut(&key)
                .ok_or_else(|| Error::NotFound(format!("script {script_id}")))?;
            let home = m
                .pty_id
                .filter(|id| self.home_ptys.lock().unwrap().contains(id));
            if home.is_some() {
                m.stopped_by_user = true;
            }
            home
        };
        if let Some(pty_id) = home_pty {
            self.stop_home_run(workspace_id, pty_id).await?;
        }
        let (handle, pty_id, was_running, run_done) = {
            let mut guard = self.scripts.lock().unwrap();
            let m = guard
                .get_mut(&key)
                .ok_or_else(|| Error::NotFound(format!("script {script_id}")))?;
            m.stopped_by_user = true;
            m.cancellation = (m.run_id.is_some() && m.pending_result.is_none()).then_some(reason);
            (
                m.supervisor.take(),
                m.pty_id,
                m.state.status == ScriptStatus::Running,
                m.run_reserved.clone(),
            )
        };
        if let Some(pty_id) = pty_id {
            self.pty.kill(pty_id).await;
        }
        if let Some(handle) = handle {
            let _ = handle.await;
        }
        if let Some(done) = run_done {
            loop {
                let notified = done.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self
                    .scripts
                    .lock()
                    .unwrap()
                    .get(&key)
                    .is_none_or(|m| m.run_reserved.is_none())
                {
                    break;
                }
                notified.await;
            }
            let mut scripts = self.scripts.lock().unwrap();
            if let Some(m) = scripts.get_mut(&key) {
                if m.state.status == ScriptStatus::Running && m.state.pid.is_none() {
                    m.state = ScriptRuntimeState {
                        run_id: m.state.run_id.clone(),
                        started_by: m.state.started_by.clone(),
                        ..Default::default()
                    };
                }
            }
        }
        if !was_running {
            let (settled_state, dismissed) = {
                let mut guard = self.scripts.lock().unwrap();
                match guard.get_mut(&key) {
                    Some(m) => {
                        let previous_status = m.state.status;
                        if m.state.status != ScriptStatus::Running {
                            m.state.status = ScriptStatus::Idle;
                            m.state.served_ports = None;
                        }
                        let mut dismissed = m.state.previously_running.take().is_some();
                        if std::mem::take(&mut m.lost_at_daemon_stop) {
                            m.state = ScriptRuntimeState {
                                run_id: m.state.run_id.clone(),
                                started_by: m.state.started_by.clone(),
                                ..Default::default()
                            };
                            dismissed = true;
                        }
                        (
                            (dismissed || previous_status != m.state.status).then(|| m.runtime()),
                            dismissed,
                        )
                    }
                    None => (None, false),
                }
            };
            if let Some(state) = settled_state {
                if dismissed {
                    self.persist_was_running(workspace_id, script_id, false)
                        .await;
                }
                self.emit_state(workspace_id, script_id, &state).await;
            }
        }
        if retire {
            let generation = {
                let scripts = self.scripts.lock().unwrap();
                scripts
                    .get(&key)
                    .filter(|m| m.run_id.is_some() && m.pending_result.is_none())
                    .map(|m| m.generation)
            };
            if let Some(generation) = generation {
                self.record_result(workspace_id, script_id, generation, false, false);
            }
            self.finish_previous_locked(workspace_id, script_id).await;
            let unsettled = self
                .scripts
                .lock()
                .unwrap()
                .get(&key)
                .filter(|m| !m.running_at_shutdown)
                .and_then(|m| m.run_id.clone());
            if let Some(token) = unsettled {
                if self
                    .store
                    .latest_script_run(workspace_id, script_id)
                    .await?
                    .is_some_and(|(latest, result)| latest == token && result.is_none())
                {
                    return Err(Error::Internal(
                        "stopped script run has not durably settled".into(),
                    ));
                }
            }
        }
        self.persist_was_running(workspace_id, script_id, false)
            .await;
        Ok(json!({ "ok": true, "scriptId": script_id }))
    }

    /// Clean daemon shutdown (monorepo#1526): stop every managed script across
    /// all workspaces with the same user-stop semantics as `script.stop` (so
    /// no auto-restart supervisor respawns a PTY while the daemon tears down),
    /// then kill every PTY the host still tracks — scripts and terminals alike
    /// — in one concurrent group-kill sweep. Returns
    /// `(scripts_stopped, ptys_killed)`.
    ///
    /// Three phases, bounded by a single SIGTERM grace overall:
    /// 1. Flag every entry `stopped_by_user` and take the supervisor handles
    ///    under one lock acquisition, before any PTY dies — no await points,
    ///    so no supervisor can observe a half-flagged registry.
    /// 2. `PtyHost::kill_all` reaps every tracked session concurrently (one
    ///    TERM grace wall-clock) and latches the host closed, so a spawn
    ///    racing the sweep is refused and reaped in place.
    /// 3. Await the taken supervisor handles — their PTYs are already dead
    ///    (or their respawn registration refuses on the stop flag), so they
    ///    settle promptly; the await is time-bounded as a backstop so a
    ///    wedged supervisor can never stall daemon shutdown.
    ///
    /// A *graceful* daemon shutdown should leave the same reading as a daemon
    /// death (monorepo#932): every script that was running when the sweep
    /// began keeps its `was_running` marker — a service so the FE can offer
    /// to resurrect it on next boot, a command so it hydrates as the terminal
    /// `lost` exit rather than a silent `idle`. The entry is flagged
    /// `running_at_shutdown` under the same lock that snapshots its status,
    /// so the `mark_exited` its exit reaches (a supervisor's, or a
    /// `script.run` completion task's — which has no handle to await) leaves
    /// the marker set; the sweep re-persists it afterwards as a backstop for
    /// a supervisor that never settles.
    /// A previous boot's recovery marker is also protected while restoration
    /// is still starting: refusing its registration must not erase the marker.
    pub(crate) async fn stop_all(&self) -> (usize, usize) {
        struct Stopped {
            ws: WorkspaceId,
            id: String,
            handle: Option<tokio::task::JoinHandle<()>>,
            running: bool,
            finalization: Option<u64>,
        }
        let victims: Vec<Stopped> = {
            let mut guard = self.scripts.lock().unwrap();
            guard
                .iter_mut()
                .map(|((ws, id), m)| {
                    m.stopped_by_user = true;
                    let running = m.state.status == ScriptStatus::Running;
                    m.running_at_shutdown = running
                        || (m.run_id.is_some() && m.pending_result.is_none())
                        || m.state.previously_running == Some(true);
                    Stopped {
                        ws: ws.clone(),
                        id: id.clone(),
                        handle: m.supervisor.take(),
                        running,
                        finalization: m.pending_result.as_ref().map(|_| m.generation),
                    }
                })
                .filter(|s| s.handle.is_some() || s.running || s.finalization.is_some())
                .collect()
        };
        let scripts = victims.len();
        let ptys = self.pty.kill_all().await;
        let mut settles = Vec::new();
        let mut markers = Vec::new();
        for v in victims {
            if v.running {
                markers.push((v.ws.clone(), v.id.clone()));
            }
            let mgr = self.clone();
            settles.push(self.spawn_owned(async move {
                // stop-all owns this handle, so a finalizer cannot join it.
                // Let terminal state publication finish before archiving.
                if let Some(handle) = v.handle {
                    if let Err(e) = handle.await {
                        tracing::warn!(script = %v.id, error = %e, "script supervisor join failed during shutdown stop-all");
                    }
                }
                if let Some(generation) = v.finalization {
                    let _ = mgr.queue_settlement(&v.ws, &v.id, generation).await;
                }
            }));
        }
        let drain = async {
            for settle in settles {
                if let Err(e) = settle.await {
                    tracing::warn!(error = %e, "shutdown stop-all settle task failed");
                }
            }
        };
        if tokio::time::timeout(SHUTDOWN_SETTLE_GRACE, drain)
            .await
            .is_err()
        {
            tracing::warn!(
                "shutdown stop-all: supervisors still settling after {SHUTDOWN_SETTLE_GRACE:?}; proceeding"
            );
        }
        for (ws, id) in markers {
            self.persist_was_running(&ws, &id, true).await;
        }
        let mut machine_stopped = 0usize;
        if let Some(runs) = self.machine_runs() {
            let (stopped, wakes) = runs.shutdown_all(LOST_AT_DAEMON_STOP_ERROR).await;
            machine_stopped = stopped;
            for wake in wakes {
                if let Err(error) = self
                    .store
                    .insert_script_notification_job(
                        &wake.workspace_id,
                        &wake.agent_id,
                        &wake.script_id,
                        &wake.run_id,
                        &wake.monitor_id,
                        &wake.metadata,
                        &wake.body,
                        &wake.settled_at,
                    )
                    .await
                {
                    tracing::warn!(
                        workspace = %wake.workspace_id,
                        agent = %wake.agent_id,
                        script = %wake.script_id,
                        monitor = %wake.monitor_id,
                        %error,
                        "shutdown stop-all: failed to persist machine-run monitor wake"
                    );
                }
            }
        }
        (scripts + machine_stopped, ptys)
    }

    /// `script.restart`: stop, reset the restart counter, then start. Scoped to
    /// `workspace_id`. The stop→start gap is surfaced as `restarting`
    /// (monorepo#1318) so a snapshot taken mid-restart never reports
    /// `exited`/`idle`; `mark_running` flips it to `running` once the respawn
    /// is up.
    pub(crate) async fn restart(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
    ) -> Result<Value> {
        self.connect_home(workspace_id).await?;
        let mgr = self.clone();
        let ws = workspace_id.clone();
        let id = script_id.to_owned();
        self.spawn_admission(async move { mgr.restart_owned(&ws, &id).await })
            .await
            .map_err(|e| Error::Internal(format!("script restart failed: {e}")))?
    }

    async fn restart_owned(&self, workspace_id: &WorkspaceId, script_id: &str) -> Result<Value> {
        self.signal_admission_wait();
        let lock = self.locks.definition_lock(script_id);
        let _guard = lock.lock().await;
        self.require_admission(workspace_id, script_id).await?;
        self.require_launch_open_locked(workspace_id).await?;
        self.ensure_known_locked(workspace_id, script_id).await?;
        // Admission survives teardown, but its predecessor cannot report an
        // outcome for the successor token while shutdown is draining it.
        self.stop_inner(workspace_id, script_id, true).await?;
        self.prepare_restart(workspace_id, script_id, ScriptStartedBy::current())
            .await?;
        let publication = self.locks.publication_lock(script_id);
        let _publishing = publication.lock().await;
        let state = {
            let mut guard = self.scripts.lock().unwrap();
            let m = guard
                .get_mut(&(workspace_id.clone(), script_id.to_string()))
                .ok_or_else(|| Error::NotFound(format!("script {script_id}")))?;
            m.state.restart_count = 0;
            m.stopped_by_user = false;
            m.state.status = ScriptStatus::Restarting;
            m.state.served_ports = None;
            m.runtime()
        };
        self.emit_state_locked(workspace_id, script_id, &state)
            .await;
        self.start_inner(workspace_id, script_id, false, None)
    }

    /// `script.run`: run a command-mode script to completion (optional timeout),
    /// returning its captured output + exit code; service scripts return a
    /// `warning` directing callers to `script.start`, and a script already
    /// running — or inside a `script.start` launch window (`starting`) —
    /// warn-and-returns (mirrors `start()`'s guard) so a second run can never
    /// overwrite `pty_id` and orphan the first run's PTY
    /// (monorepo#1155). The `running` status is reserved under the same lock
    /// acquisition as the guard check, so two concurrent entries cannot both
    /// pass the guard during the pre-`mark_running` window (`resolve_cwd`
    /// awaits in between). Scoped to `workspace_id`.
    pub(crate) async fn run(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        max_lines: Option<i64>,
        timeout_seconds: Option<i64>,
    ) -> Result<Value> {
        self.run_inner(workspace_id, script_id, max_lines, timeout_seconds, None)
            .await
    }

    pub(crate) async fn run_with_secrets(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        max_lines: Option<i64>,
        timeout_seconds: Option<i64>,
        secrets: intent_services::secret_requests::ScriptSecretRun,
    ) -> Result<Value> {
        self.run_inner(
            workspace_id,
            script_id,
            max_lines,
            timeout_seconds,
            Some(secrets),
        )
        .await
    }

    async fn run_inner(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
        max_lines: Option<i64>,
        timeout_seconds: Option<i64>,
        secrets: Option<intent_services::secret_requests::ScriptSecretRun>,
    ) -> Result<Value> {
        self.ensure_known(workspace_id, script_id).await?;
        if secrets.is_some() {
            self.ensure_command_mode(workspace_id, script_id)?;
            self.reject_home_secrets(workspace_id).await?;
            if self.is_live(workspace_id, script_id)? {
                return Err(Error::InvalidParams(
                    "script is already running; stop it before starting a run with secretEnv"
                        .into(),
                ));
            }
        }
        if self.is_live(workspace_id, script_id)? {
            return Ok(
                json!({"output": "", "warning": "Script is already running; wait for it to finish or use script.stop."}),
            );
        }
        self.connect_home(workspace_id).await?;
        self.signal_admission_wait();
        let lock = self.locks.definition_lock(script_id);
        let admission = lock.lock_owned().await;
        self.require_admission(workspace_id, script_id).await?;
        if secrets.is_some() {
            self.ensure_command_mode(workspace_id, script_id)?;
            if self.is_live(workspace_id, script_id)? {
                return Err(Error::InvalidParams(
                    "script is already running; stop it before starting a run with secretEnv"
                        .into(),
                ));
            }
        }
        if self.is_live(workspace_id, script_id)? {
            return Ok(
                json!({"output": "", "warning": "Script is already running; wait for it to finish or use script.stop."}),
            );
        }
        let mgr = self.clone();
        let ws = workspace_id.clone();
        let id = script_id.to_owned();
        let admission = self
            .spawn_admission(async move {
                // Retired / closing refusal before any write below (prior
                // settlement, archive restoration) and before the
                // service-mode warning: a delayed run writes nothing. The
                // row read is skipped when neither a write nor the warning
                // can follow (a settled, unarchived command): that run's only
                // durable write is the run row, which `prepare_launch`
                // already refuses for a retired workspace, and the skip keeps
                // the common admission free of an extra store round trip.
                let may_write_or_warn = mgr
                    .scripts
                    .lock()
                    .unwrap()
                    .get(&(ws.clone(), id.clone()))
                    .is_some_and(|m| {
                        m.def.mode == ScriptMode::Service
                            || m.def.archived_at.is_some()
                            || m.run_id.is_some()
                            || m.pending_result.is_some()
                    });
                if may_write_or_warn || mgr.locks.is_closing(&ws) {
                    mgr.require_launch_open_locked(&ws).await?;
                }
                mgr.finish_previous_locked(&ws, &id).await;
                // Publish restoration before reserving running in memory: a
                // cancelled pre-spawn reservation is intentionally silent.
                mgr.set_archive(&ws, &id, None).await?;
                Ok::<_, Error>(admission)
            })
            .await
            .map_err(|e| Error::Internal(format!("script prior settlement failed: {e}")))??;
        let publication = self.locks.publication_lock(script_id);
        let publishing = publication.lock().await;
        let (def, prev_status, generation) = {
            let mut guard = self.scripts.lock().unwrap();
            let m = guard
                .get_mut(&(workspace_id.clone(), script_id.to_string()))
                .ok_or_else(|| Error::NotFound(format!("script {script_id}")))?;
            if m.def.mode == ScriptMode::Service {
                return Ok(json!({
                    "output": "",
                    "warning": "Script is a service; use script.start instead of script.run.",
                }));
            }
            if matches!(
                m.state.status,
                ScriptStatus::Running | ScriptStatus::Starting
            ) {
                return Ok(json!({
                    "output": "",
                    "warning": "Script is already running; wait for it to finish or use script.stop.",
                }));
            }
            // Reserve the run before releasing the lock: a concurrent `run()`
            // entering during the awaits below must hit the guard above.
            // `mark_running` fills in pid/started_at once the PTY exists; a
            // resolve/spawn failure resets via `fail()`, and a caller-side
            // cancellation before the PTY exists restores the prior status
            // via `reservation` (nothing to clean up yet, no event emitted).
            // Clear the preceding runtime fields while retaining its durable
            // result. Stop flags this reservation and waits for its lease;
            // registration refuses and reaps a stopped pre-spawn run.
            let prev = m.state.clone();
            m.state.status = ScriptStatus::Running;
            m.state.pid = None;
            m.state.exit_code = None;
            m.state.exit_reason = None;
            m.state.error = None;
            m.state.started_at = None;
            m.state.stopped_at = None;
            m.stopped_by_user = false;
            m.generation = next_generation();
            m.pending_result = None;
            m.cancellation = None;
            m.run_reserved = Some(Arc::new(tokio::sync::Notify::new()));
            (m.def.clone(), prev, m.generation)
        };
        drop(publishing);
        let reservation = RunReservation {
            mgr: self.clone(),
            key: (workspace_id.clone(), script_id.to_string()),
            prev: prev_status,
            generation,
            armed: true,
        };
        // A cancelled caller must not interrupt restoration between its SQL
        // commit and registry/event publication. Move the lock and reservation
        // into an owned task; if its waiter disappears, the returned reservation
        // is dropped and releases the run without spawning a process.
        let mgr = self.clone();
        let ws = workspace_id.clone();
        let id = script_id.to_owned();
        let (ready, receive) = tokio::sync::oneshot::channel();
        self.spawn_admission(async move {
            let _admission = admission;
            let result = match mgr
                .prepare_launch(&ws, &id, ScriptStartedBy::current())
                .await
            {
                Ok(()) => Ok(reservation),
                Err(error) => Err(error),
            };
            // Drop an abandoned reservation inside its tracked owner. Returning
            // it as a JoinHandle output could run its persistence Drop after
            // the owner's completion signal had already released the drain.
            drop(ready.send(result));
        });
        let mut reservation = receive
            .await
            .map_err(|e| Error::Internal(format!("script run admission failed: {e}")))??;
        let run_id = self
            .scripts
            .lock()
            .unwrap()
            .get(&(workspace_id.clone(), script_id.to_string()))
            .and_then(|m| m.state.run_id.clone());
        let ws = workspace_id.clone();
        let target = match self.resolve_target(&ws, &def).await {
            Ok(target) => target,
            Err(e) => {
                let _ = self.fail_run(reservation, e.to_string()).await;
                return Err(e);
            }
        };
        let launch = match self.launch_for(&ws, &def, &target, secrets) {
            Ok(launch) => launch,
            Err(e) => {
                let _ = self.fail_run(reservation, e.to_string()).await;
                return Err(e);
            }
        };
        let pty_id = match self
            .spawn_monitored(&ws, script_id, generation, launch)
            .await
        {
            Ok(id) => id,
            Err(e) => {
                let _ = self.fail_run(reservation, e.to_string()).await;
                return Err(e);
            }
        };
        // The completion path (mark-running → stream → timeout kill →
        // `mark_exited`) runs on a detached task spawned with no await point
        // after `pty.spawn` (modeled on `host_exec_stream::run_wait_loop`), so
        // dropping this future — e.g. an eval-level timeout cancelling the
        // RPC — cannot orphan the PTY or skip the `script:state` teardown
        // (monorepo#1155).
        let mgr = self.clone();
        let ws_task = ws.clone();
        let sid = script_id.to_string();
        reservation.armed = false;
        let completion = self.spawn_owned(async move {
            let _lease = RunLease {
                mgr: mgr.clone(),
                key: (ws_task.clone(), sid.clone()),
                generation,
            };
            // Removed or recreated concurrently (script.remove /
            // create-upsert) between the reservation and here: the entry is
            // gone or carries a new generation, so reap the fresh PTY
            // ourselves — mirrors `supervise()`.
            if !mgr
                .mark_running(&ws_task, &sid, generation, pty_id, true)
                .await
            {
                mgr.pty.kill(pty_id).await;
                return (None, false);
            }
            let timed_out = if let Some(s) = timeout_seconds.filter(|s| *s > 0) {
                let fut = mgr.run_one(&ws_task, &sid, generation, pty_id, false);
                if tokio::time::timeout(Duration::from_secs(s.cast_unsigned()), fut)
                    .await
                    .is_ok()
                {
                    false
                } else {
                    mgr.pty.kill(pty_id).await;
                    true
                }
            } else {
                mgr.run_one(&ws_task, &sid, generation, pty_id, false).await;
                false
            };
            // Group-keyed liveness (monorepo#1300): `run_one`'s
            // `wait_exit` (or the timeout kill) has ended every group member
            // that outlived the shell, so `exited` means the whole group is gone.
            let exit = mgr.pty.try_exit(pty_id).ok().flatten();
            mgr.mark_exited(&ws_task, &sid, generation, exit.clone(), timed_out)
                .await;
            mgr.release_pty(pty_id).await;
            mgr.queue_settlement(&ws_task, &sid, generation);
            (exit, timed_out)
        });
        let (exit, timed_out) = completion
            .await
            .map_err(|e| Error::Internal(format!("script.run completion task failed: {e}")))?;
        let _ = self.queue_settlement(&ws, script_id, generation).await;
        let mut output = self.run_log_text(&ws, script_id, run_id).await;
        if let Some(n) = max_lines.filter(|n| *n > 0) {
            output = last_n_lines(&output, usize::try_from(n).expect("value fits in usize"));
        }
        Ok(run_result(
            terminal_exit_code(exit.as_ref()),
            &output,
            timed_out,
        ))
    }

    /// Once a launch error is observed, its publication and settlement must
    /// outlive the RPC waiter. Keep its reservation until the terminal event
    /// is published, then release it before joining the owned finalizer.
    fn fail_run(&self, reservation: RunReservation, error: String) -> tokio::task::JoinHandle<()> {
        let mgr = self.clone();
        self.spawn_owned(async move {
            let (ws, id) = reservation.key.clone();
            let generation = reservation.generation;
            mgr.fail(&ws, &id, generation, &error, false).await;
            drop(reservation);
            let _ = mgr.queue_settlement(&ws, &id, generation).await;
        })
    }

    /// The per-script supervisor: spawn → stream → (service) auto-restart per the
    /// ported backoff policy, until a user-stop, a command-mode exit, a too-fast
    /// crash, or the retry cap. Scoped to `workspace_id` so registry lookups use
    /// the composite `(workspace_id, script_id)` key. `generation` is the stamp
    /// of the entry this supervisor was started for; every status write
    /// validates it so a stale supervisor can never mutate a recreated entry
    /// (monorepo#1194).
    async fn supervise(
        self,
        ws: WorkspaceId,
        script_id: String,
        def: Script,
        generation: u64,
        mut restoring: bool,
        mut secrets: Option<intent_services::secret_requests::ScriptSecretRun>,
    ) {
        let detect = def.mode == ScriptMode::Service;
        let mut prev: Option<PtyId> = None;
        loop {
            if let Some(old) = prev.take() {
                self.pty.kill(old).await;
            }
            // Per attempt: the workspace's home may have come or gone since
            // the last process (nodeProtocol 19).
            let target = match self.resolve_target(&ws, &def).await {
                Ok(target) => target,
                Err(e) => {
                    self.fail(&ws, &script_id, generation, &e.to_string(), restoring)
                        .await;
                    return;
                }
            };
            let launch = match self.launch_for(&ws, &def, &target, secrets.take()) {
                Ok(launch) => launch,
                Err(e) => {
                    self.fail(&ws, &script_id, generation, &e.to_string(), restoring)
                        .await;
                    return;
                }
            };
            let pty_id = match self
                .spawn_monitored(&ws, &script_id, generation, launch)
                .await
            {
                Ok(id) => id,
                Err(e) => {
                    self.fail(&ws, &script_id, generation, &e.to_string(), restoring)
                        .await;
                    return;
                }
            };
            prev = Some(pty_id);
            // Test seam (monorepo#1180): park here so a test can drive a
            // concurrent teardown while the fresh PTY is not yet recorded.
            if let Some(park) = &self.parks.supervise {
                park.pause().await;
            }
            let started = Instant::now();
            // `refuse_if_stopped`: a stop/stop-all that flagged the script
            // between the loop's stopped check and this registration must not
            // have its flag outrun by the respawn (monorepo#1526) — the
            // refusal lands here and the fresh PTY is reaped below.
            if !self
                .mark_running(&ws, &script_id, generation, pty_id, true)
                .await
            {
                self.pty.kill(pty_id).await;
                return;
            }
            restoring = false;
            let (exit, ended_at) = self
                .run_one(&ws, &script_id, generation, pty_id, detect)
                .await;
            // The too-fast decision is based on the shell's actual runtime:
            // run_one captures leader exit before output/straggler teardown;
            // TERM grace must not inflate a quick exit past the floor.
            let ran_for = ended_at.saturating_duration_since(started);
            // Group-keyed liveness (monorepo#1300): `run_one`'s `wait_exit`
            // has ended every group member that outlived the shell (a
            // descendant trapping TERM+HUP), so `exited` means the whole
            // group is gone — the script can never sit `running` (or flip to
            // `exited`) while trapped survivors linger.
            let Some((stopped_by_user, restart_count)) = self
                .mark_exited(&ws, &script_id, generation, exit, false)
                .await
            else {
                self.release_pty(pty_id).await;
                return;
            };
            // A home run lost with its machine (or refused there) is not
            // restarted, as a machine run is not (nodeProtocol 19).
            let lost = self.pty.remote_lost_reason(pty_id).is_some();
            if stopped_by_user
                || lost
                || def.mode != ScriptMode::Service
                || self.locks.is_closing(&ws)
            {
                self.queue_settlement(&ws, &script_id, generation);
                break;
            }
            if ran_for.as_millis() < self.too_fast_ms {
                let ms = ran_for.as_millis();
                self.emit_separator(
                    &ws,
                    &script_id,
                    &format!(
                        "Exited too quickly ({ms}ms) — not restarting. Check your configuration."
                    ),
                );
                break;
            }
            if restart_count >= AUTO_RESTART_MAX_RETRIES {
                break;
            }
            let key = (ws.clone(), script_id.clone());
            // The restart is committed (service mode, not user-stopped, not
            // too-fast, retries left): surface the backoff window as
            // `restarting` (monorepo#1318) so clients can distinguish it from
            // a final exit. The generation filter keeps a retired supervisor
            // from overwriting a successor's status; `mark_running` flips the
            // status back to `running` after the respawn.
            let attempt = {
                let mut guard = self.scripts.lock().unwrap();
                let Some(m) = guard.get_mut(&key).filter(|m| m.generation == generation) else {
                    return;
                };
                m.state.restart_count += 1;
                m.state.status = ScriptStatus::Restarting;
                m.state.served_ports = None;
                m.state.restart_count
            };
            self.emit_state_for(&ws, &script_id, generation).await;
            tokio::time::sleep(AUTO_RESTART_DELAY).await;
            {
                let guard = self.scripts.lock().unwrap();
                match guard.get(&key).filter(|m| m.generation == generation) {
                    Some(m) if m.stopped_by_user || self.locks.is_closing(&ws) => break,
                    Some(_) => {}
                    None => return,
                }
            }
            self.emit_separator(
                &ws,
                &script_id,
                &format!("Restarting (attempt {attempt}/{AUTO_RESTART_MAX_RETRIES})"),
            );
        }
        if let Some(last) = prev {
            self.release_pty(last).await;
        }
        self.record_result(&ws, &script_id, generation, false, false);
        self.queue_settlement(&ws, &script_id, generation);
    }

    /// Attach to a freshly spawned PTY, fan its output onto the bus as
    /// `script:output`, scan for a dev-server URL (service mode), and return its
    /// exit status once the child ends (polling like `terminal_ops`).
    ///
    /// Liveness backstop: each `EXIT_POLL` tick also ends the run when the
    /// child is gone without an observable status — the host has dropped the
    /// session, or latched an unobservable exit for a pid that no longer
    /// exists. The caller then records the run with the
    /// [`EXIT_CODE_UNOBSERVABLE`] sentinel instead of sitting `running`
    /// until the daemon dies.
    ///
    /// The poll is a persistent interval, not a sleep re-armed per output
    /// chunk: a descendant that keeps the slave open and prints faster than
    /// `EXIT_POLL` must not postpone the exit check indefinitely. Once it
    /// ends, [`PtyHost::wait_exit`] ends the group's stragglers and hands
    /// back the output still to come, bounded.
    async fn run_one(
        &self,
        ws: &WorkspaceId,
        script_id: &str,
        generation: u64,
        pty_id: PtyId,
        detect_url: bool,
    ) -> (Option<PtyExit>, Instant) {
        let Ok(attachment) = self.pty.attach(pty_id) else {
            return (self.pty.try_exit(pty_id).ok().flatten(), Instant::now());
        };
        let mut live = attachment.live;
        let mut url_done = !detect_url;
        let (health_url, mut matcher) = self.attempt_contract(ws, script_id, generation);
        let _health_probe = health_url.map(|url| {
            AbortOnDrop(tokio::spawn(self.clone().health_loop(
                ws.clone(),
                script_id.to_owned(),
                generation,
                pty_id,
                url,
            )))
        });
        if !attachment.backlog.is_empty() {
            self.observe_monitor_chunk(ws, script_id, pty_id, &attachment.backlog)
                .await;
            self.emit_output_for(ws, script_id, generation, pty_id, &attachment.backlog);
            self.match_ready(
                ws,
                script_id,
                generation,
                pty_id,
                &mut matcher,
                &attachment.backlog,
            )
            .await;
            if !url_done {
                url_done = self
                    .try_detect_url(ws, script_id, generation, &attachment.backlog)
                    .await;
            }
        }
        let mut poll = tokio::time::interval_at(tokio::time::Instant::now() + EXIT_POLL, EXIT_POLL);
        poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // A service's served ports: the first read soon after launch, then
        // every `SERVED_PORTS_POLL`. A home run's process is on another
        // machine, so it never reports any.
        let track_ports = detect_url && !self.home_ptys.lock().unwrap().contains(&pty_id);
        let mut ports_poll = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_millis(250),
            SERVED_PORTS_POLL,
        );
        ports_poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let ended_at = loop {
            tokio::select! {
                biased;
                _ = poll.tick() => {
                    if !matches!(self.pty.try_exit(pty_id), Ok(None)) {
                        break Instant::now();
                    }
                }
                _ = ports_poll.tick(), if track_ports => {
                    self.refresh_served_ports(ws, script_id, generation, pty_id).await;
                }
                recv = live.recv() => match recv {
                    Ok(chunk) => {
                        self.observe_monitor_chunk(ws,script_id,pty_id,&chunk).await;
                        self.emit_output_for(ws, script_id, generation, pty_id, &chunk);
                        self.match_ready(ws, script_id, generation, pty_id, &mut matcher, &chunk).await;
                        if !url_done {
                            url_done = self.try_detect_url(ws, script_id, generation, &chunk).await;
                        }
                    }
                    Err(RecvError::Lagged(_)) => {
                        self.monitor_gap(ws,script_id,pty_id).await;
                        if let Some(m) = matcher.as_mut() {
                            m.reset();
                            self.record_readiness(ws, script_id, generation, pty_id, &readiness::CheckResult::OutputGap).await;
                        }
                    },
                    Err(RecvError::Closed) => break Instant::now(),
                },
            }
        };
        let tail = self
            .pty
            .wait_exit(pty_id, ExitWait::SCRIPT, Some(&mut live))
            .await;
        for item in tail.output {
            match item {
                TailOutput::Chunk(chunk) => {
                    self.observe_monitor_chunk(ws, script_id, pty_id, &chunk)
                        .await;
                    self.emit_output_for(ws, script_id, generation, pty_id, &chunk);
                    if !url_done {
                        url_done = self.try_detect_url(ws, script_id, generation, &chunk).await;
                    }
                }
                TailOutput::Lagged => self.monitor_gap(ws, script_id, pty_id).await,
            }
        }
        if !live.is_empty() {
            self.monitor_gap(ws, script_id, pty_id).await;
        }
        if let Err(error) = self
            .monitor_output(
                ws,
                script_id,
                pty_id,
                None,
                self.pty.output_eof(pty_id).unwrap_or(false),
            )
            .await
        {
            tracing::warn!(%error,"monitor EOF failed");
        }
        (tail.exit, ended_at)
    }

    /// The readiness contract of the attempt being started: the health URL,
    /// and a fresh matcher for a ready pattern.
    fn attempt_contract(
        &self,
        ws: &WorkspaceId,
        script_id: &str,
        generation: u64,
    ) -> (Option<String>, Option<readiness::ReadyMatcher>) {
        let guard = self.scripts.lock().unwrap();
        let Some(def) = guard
            .get(&(ws.clone(), script_id.to_owned()))
            .filter(|m| m.generation == generation && readiness::has_contract(&m.def))
            .map(|m| &m.def)
        else {
            return (None, None);
        };
        (
            def.health_url.clone(),
            def.ready_pattern
                .as_deref()
                .map(readiness::ReadyMatcher::new),
        )
    }

    /// Feed one output chunk of attempt `pty_id` to its ready matcher; a
    /// match latches readiness and retires the matcher.
    async fn match_ready(
        &self,
        ws: &WorkspaceId,
        script_id: &str,
        generation: u64,
        pty_id: PtyId,
        matcher: &mut Option<readiness::ReadyMatcher>,
        chunk: &[u8],
    ) {
        if matcher.as_mut().is_some_and(|m| m.feed(chunk)) {
            *matcher = None;
            self.record_readiness(
                ws,
                script_id,
                generation,
                pty_id,
                &readiness::CheckResult::Matched,
            )
            .await;
        }
    }

    /// The detected URL of attempt `pty_id`, or `None` once that attempt is
    /// no longer the running, unstopped attempt of this definition.
    fn live_attempt_url(
        &self,
        ws: &WorkspaceId,
        script_id: &str,
        generation: u64,
        pty_id: PtyId,
    ) -> Option<LiveAttempt> {
        self.scripts
            .lock()
            .unwrap()
            .get(&(ws.clone(), script_id.to_owned()))
            .filter(|m| {
                m.generation == generation
                    && m.pty_id == Some(pty_id)
                    && m.state.status == ScriptStatus::Running
                    && !m.stopped_by_user
            })
            .map(|m| LiveAttempt {
                detected_url: m.state.detected_url.clone(),
            })
    }

    /// Record a check result for attempt `pty_id` and publish `script:state`
    /// when it became ready. The attempt is validated under the publication
    /// lock, so a late result of an earlier attempt, a stopped run or a
    /// replaced definition changes nothing. Returns whether the attempt is
    /// still live.
    async fn record_readiness(
        &self,
        ws: &WorkspaceId,
        script_id: &str,
        generation: u64,
        pty_id: PtyId,
        result: &readiness::CheckResult,
    ) -> bool {
        let publication = self.locks.publication_lock(script_id);
        let _publishing = publication.lock().await;
        let state = {
            let mut guard = self.scripts.lock().unwrap();
            let Some(m) = guard
                .get_mut(&(ws.clone(), script_id.to_owned()))
                .filter(|m| {
                    m.generation == generation
                        && m.pty_id == Some(pty_id)
                        && m.state.status == ScriptStatus::Running
                        && !m.stopped_by_user
                        && readiness::has_contract(&m.def)
                })
            else {
                return false;
            };
            if m.check.attempt != Some(pty_id) {
                m.check = readiness::AttemptCheck {
                    attempt: Some(pty_id),
                    ..readiness::AttemptCheck::default()
                };
            }
            if !m.check.apply(result, now_iso()) {
                return true;
            }
            m.runtime()
        };
        self.emit_state_locked(ws, script_id, &state).await;
        true
    }

    /// Poll `health_url` for attempt `pty_id` until it answers 2xx or the
    /// attempt ends (the caller aborts this task with the attempt).
    async fn health_loop(
        self,
        ws: WorkspaceId,
        script_id: String,
        generation: u64,
        pty_id: PtyId,
        health_url: String,
    ) {
        loop {
            let Some(live) = self.live_attempt_url(&ws, &script_id, generation, pty_id) else {
                return;
            };
            let target = match readiness::resolve(&health_url, live.detected_url.as_deref()) {
                readiness::Resolved::Wait => {
                    tokio::time::sleep(readiness::URL_WAIT_POLL).await;
                    continue;
                }
                readiness::Resolved::Unsafe => {
                    if !self
                        .record_readiness(
                            &ws,
                            &script_id,
                            generation,
                            pty_id,
                            &readiness::CheckResult::Unsafe,
                        )
                        .await
                    {
                        return;
                    }
                    tokio::time::sleep(readiness::PROBE_GAP).await;
                    continue;
                }
                readiness::Resolved::Target(target) => target,
            };
            let slots = readiness::probe_slots();
            let Ok(slot) = slots.acquire().await else {
                return;
            };
            if self
                .live_attempt_url(&ws, &script_id, generation, pty_id)
                .is_none()
            {
                return;
            }
            let result = readiness::probe(&target).await;
            drop(slot);
            let ready = matches!(result, readiness::CheckResult::Http { error: None, .. });
            if !self
                .record_readiness(&ws, &script_id, generation, pty_id, &result)
                .await
                || ready
            {
                return;
            }
            tokio::time::sleep(readiness::PROBE_GAP).await;
        }
    }

    /// Re-read which ports this run's process tree serves and, when the set
    /// changed, store it and emit `script:state` (§5.8 "Served ports"). Only
    /// a still-`running` entry of the same generation and PTY is updated, so
    /// a late read can never resurrect the field after an exit.
    async fn refresh_served_ports(
        &self,
        ws: &WorkspaceId,
        script_id: &str,
        generation: u64,
        pty_id: PtyId,
    ) {
        let Some(pid) = self.pty.pid(pty_id) else {
            return;
        };
        let ports = tokio::task::spawn_blocking(move || {
            crate::served_ports::Snapshot::take().map(|snapshot| snapshot.served_by(pid))
        })
        .await
        .ok()
        .flatten()
        .filter(|ports| !ports.is_empty());
        let publication = self.locks.publication_lock(script_id);
        let _publishing = publication.lock().await;
        let state = {
            let mut guard = self.scripts.lock().unwrap();
            let Some(m) = guard
                .get_mut(&(ws.clone(), script_id.to_string()))
                .filter(|m| {
                    m.generation == generation
                        && m.pty_id == Some(pty_id)
                        && m.state.status == ScriptStatus::Running
                })
            else {
                return;
            };
            if m.state.served_ports == ports {
                return;
            }
            m.state.served_ports = ports;
            m.runtime()
        };
        self.emit_state_locked(ws, script_id, &state).await;
    }

    /// Whether a running local service script of `ws` owns the socket that
    /// accepts `127.0.0.1:<port>`, evaluated fresh against the host's
    /// listening sockets (the guest preview tunnel's per-`OPEN` check).
    pub(crate) async fn service_serves_port(&self, ws: &WorkspaceId, port: u16) -> bool {
        let roots: Vec<u32> = {
            let home = self.home_ptys.lock().unwrap().clone();
            self.scripts
                .lock()
                .unwrap()
                .iter()
                .filter(|((w, _), m)| {
                    w == ws
                        && m.def.mode == ScriptMode::Service
                        && m.state.status == ScriptStatus::Running
                        && m.pty_id.is_some_and(|id| !home.contains(&id))
                })
                .filter_map(|(_, m)| m.pty_id.and_then(|id| self.pty.pid(id)))
                .collect()
        };
        if roots.is_empty() {
            return false;
        }
        tokio::task::spawn_blocking(move || {
            crate::served_ports::Snapshot::take()
                .is_some_and(|snapshot| roots.iter().any(|&root| snapshot.serves(root, port)))
        })
        .await
        .unwrap_or(false)
    }

    /// Scan a chunk for the first local dev-server URL; on a first hit, latch it
    /// into the runtime state and emit `script:state`. Returns whether detection
    /// is now complete (found or the script vanished).
    async fn try_detect_url(
        &self,
        ws: &WorkspaceId,
        script_id: &str,
        generation: u64,
        bytes: &[u8],
    ) -> bool {
        let text = String::from_utf8_lossy(bytes);
        let clean = strip_ansi(&text);
        let Some(url) = find_local_url(&clean) else {
            return false;
        };
        let publication = self.locks.publication_lock(script_id);
        let _publishing = publication.lock().await;
        let state = {
            let mut guard = self.scripts.lock().unwrap();
            let Some(m) = guard
                .get_mut(&(ws.clone(), script_id.to_string()))
                .filter(|m| m.generation == generation)
            else {
                return true;
            };
            if m.state.detected_url.is_some() {
                return true;
            }
            m.state.detected_url = Some(url);
            m.runtime()
        };
        self.emit_state_locked(ws, script_id, &state).await;
        true
    }

    /// Flip a script to `running` and emit `script:state`. Returns `false` if
    /// the script was removed — or removed and recreated under a new
    /// generation (monorepo#1194) — concurrently (caller should reap the PTY).
    ///
    /// With `refuse_if_stopped` (the supervisor's respawn path), a
    /// `stopped_by_user` flag set concurrently — a `stop`/`stop_all` landing
    /// between the supervisor's post-backoff stopped check and this
    /// registration (monorepo#1526) — also refuses: the stop keyed its PTY
    /// kill on the *previous* `pty_id`, so letting this registration through
    /// would leave the fresh PTY running unstopped. `run()` also refuses a
    /// stopped reservation; stop waits for its detached completion lease.
    ///
    /// Stored-on-write: a start durably sets the `was_running` marker (and
    /// drops any hydrated `previouslyRunning` / `lost` reading), so a daemon
    /// that dies while the script runs hydrates it as previously running (a
    /// service) or as the terminal `lost` exit (a command).
    ///
    /// The marker write is awaited *before* the in-memory flip to `running`
    /// (monorepo#4952): `script.status` / `script.list` read the registry
    /// directly, so a `running` they report is never ahead of the store —
    /// on a successful write (the best-effort error policy of
    /// `persist_was_running` is unchanged) a daemon killed right after a
    /// client observed `running` hydrates the script as previously running.
    /// The eligibility check therefore runs twice: once to decide whether to
    /// write, once under the flip. A same-generation entry that a
    /// `stop`/`stop_all` flagged during the write is refused with the marker
    /// cleared again, unless shutdown is preserving an undismissed recovery
    /// marker (the fresh PTY is reaped by the caller, so nothing is running).
    /// A removed or recreated entry is left alone — `script.remove`
    /// and the create-upsert await this supervisor and then delete/reset the
    /// row themselves.
    async fn mark_running(
        &self,
        ws: &WorkspaceId,
        script_id: &str,
        generation: u64,
        pty_id: PtyId,
        refuse_if_stopped: bool,
    ) -> bool {
        let key = (ws.clone(), script_id.to_string());
        let eligible = |m: &ManagedScript| {
            m.generation == generation && !(refuse_if_stopped && m.stopped_by_user)
        };
        if !self
            .scripts
            .lock()
            .unwrap()
            .get(&key)
            .is_some_and(&eligible)
        {
            return false;
        }
        // Test seam (monorepo#4952): park here so a test can observe the
        // status while the marker write is still outstanding.
        if let Some(park) = &self.parks.mark_running_persist {
            park.pause().await;
        }
        let publication = self.locks.publication_lock(script_id);
        let _publishing = publication.lock().await;
        let started_at = now_iso();
        let admission = self
            .scripts
            .lock()
            .unwrap()
            .get(&key)
            .filter(|m| eligible(m))
            .map(|m| (m.def.mode, m.run_id.clone()));
        let Some((mode, token)) = admission else {
            return false;
        };
        if let Some(token) = token {
            if let Err(error) = self
                .store
                .start_script_run(ws, script_id, &token, &started_at)
                .await
            {
                tracing::warn!(script = %script_id, %error, "persist script start time failed");
            }
        } else if mode == ScriptMode::Service {
            self.persist_was_running(ws, script_id, true).await;
        }
        let pid = self.pty.pid(pty_id);
        let flipped = {
            let mut guard = self.scripts.lock().unwrap();
            match guard.get_mut(&key).filter(|m| eligible(m)) {
                Some(m) => {
                    m.pty_id = Some(pty_id);
                    m.lost_at_daemon_stop = false;
                    m.state.status = ScriptStatus::Running;
                    m.state.pid = pid;
                    m.state.started_at = Some(started_at);
                    m.state.exit_code = None;
                    m.state.exit_reason = None;
                    m.state.stopped_at = None;
                    m.state.error = None;
                    m.state.detected_url = None;
                    m.state.served_ports = None;
                    m.state.previously_running = None;
                    Ok(m.runtime())
                }
                None => Err(guard.get(&key).is_some_and(|m| {
                    m.generation == generation
                        && !(m.running_at_shutdown && m.state.previously_running == Some(true))
                })),
            }
        };
        match flipped {
            Ok(state) => {
                self.emit_state_locked(ws, script_id, &state).await;
                true
            }
            Err(clear_marker) => {
                if clear_marker {
                    self.persist_was_running(ws, script_id, false).await;
                }
                false
            }
        }
    }

    /// Flip a script to `exited`, record the exit code, and emit `script:state`.
    /// Returns `(stopped_by_user, restart_count)` for the restart decision;
    /// `None` when the entry is gone or recreated under a new generation
    /// (the stale writer must not touch it — monorepo#1194).
    ///
    /// The terminal state is total: without an observable status (`exit` is
    /// `None`, or the host latched an unobservable exit) the run is recorded
    /// as [`EXIT_CODE_UNOBSERVABLE`] with [`EXIT_UNOBSERVABLE_ERROR`], so
    /// `exited` always carries an `exitCode`.
    ///
    /// Stored-on-write: an exit (user stop or natural) durably clears the
    /// `was_running` marker — the process is gone, so a daemon death from
    /// here on must not resurrect the tab (or report the run as lost). An
    /// auto-restart's respawn re-sets it via `mark_running`. The one
    /// exception is an exit forced by the shutdown sweep (`running_at_shutdown`):
    /// the marker stays set so the next boot reads the run as lost.
    async fn mark_exited(
        &self,
        ws: &WorkspaceId,
        script_id: &str,
        generation: u64,
        exit: Option<PtyExit>,
        timed_out: bool,
    ) -> Option<(bool, u32)> {
        let (flags, keep_marker) = {
            let mut guard = self.scripts.lock().unwrap();
            let m = guard
                .get_mut(&(ws.clone(), script_id.to_string()))
                .filter(|m| m.generation == generation)?;
            m.state.status = ScriptStatus::Exited;
            m.state.served_ports = None;
            let code = terminal_exit_code(exit.as_ref());
            m.state.exit_code = Some(code);
            m.state.exit_reason = exit
                .as_ref()
                .filter(|e| e.memory_limit)
                .map(|_| intent_core::ExitReason::MemoryLimit);
            if let Some(reason) = m.state.exit_reason {
                m.state.error = Some(reason.message().to_owned());
            }
            if code == EXIT_CODE_UNOBSERVABLE {
                // A run stopped by the user (`script.stop`, restart, remove,
                // archive) tears down its PTY directly so no exit status is
                // observed; do not stamp an unobservable-exit error on it.
                let remote = m
                    .pty_id
                    .filter(|id| self.home_ptys.lock().unwrap().contains(id));
                let lost = remote.and_then(|id| self.pty.remote_lost_reason(id));
                m.state.error = match lost {
                    Some(lost) => Some(lost),
                    None if m.stopped_by_user => None,
                    None => Some(EXIT_UNOBSERVABLE_ERROR.to_string()),
                };
            }
            m.state.stopped_at = Some(now_iso());
            if m.def.mode == ScriptMode::Command || m.stopped_by_user {
                Self::record_result_locked(m, false, timed_out);
            }
            (
                (m.stopped_by_user, m.state.restart_count),
                m.running_at_shutdown,
            )
        };
        if let Some(park) = &self.parks.terminal_persist {
            park.pause().await;
        }
        let publication = self.locks.publication_lock(script_id);
        let _publishing = publication.lock().await;
        if !self.owns_generation(ws, script_id, generation) {
            return None;
        }
        if !keep_marker {
            self.persist_was_running(ws, script_id, false).await;
        }
        self.emit_current_state_locked(ws, script_id, generation)
            .await;
        Some(flags)
    }

    /// Best-effort stored-on-write update of the `was_running` marker: a
    /// store failure is logged, never propagated — the runtime transition
    /// (and its `script:state` event) must not fail over a bookkeeping write.
    async fn persist_was_running(&self, ws: &WorkspaceId, script_id: &str, was_running: bool) {
        if self
            .scripts
            .lock()
            .unwrap()
            .get(&(ws.clone(), script_id.to_owned()))
            .is_some_and(|m| {
                m.def.mode == ScriptMode::Command
                    && m.run_id.is_some()
                    && (was_running || m.running_at_shutdown)
            })
        {
            return;
        }
        if let Err(e) = self
            .store
            .set_script_was_running(ws.as_str(), script_id, was_running)
            .await
        {
            tracing::warn!(script = %script_id, error = %e, "persist script was_running marker failed");
        }
    }

    /// Record a spawn/cwd failure on the runtime state as a terminal `exited`
    /// with [`EXIT_CODE_UNOBSERVABLE`] (no process ever ran, so there is no
    /// code) and the failure as `error`, then emit `script:state`. A gone or
    /// recreated entry (generation mismatch) is left untouched.
    ///
    /// A command-mode entry still carrying the hydrated `lost` reading (this
    /// launch was its retry) has that reading superseded by the failure: the
    /// flag and the persisted `was_running` marker are cleared, so the next
    /// boot hydrates it as plain `idle` rather than resurrecting the daemon
    /// loss. A service's `previouslyRunning` marker is untouched — the
    /// restore affordance stays until `mark_running` or a dismiss. Boot-time
    /// restoration failures are logged and return to that marked idle state.
    async fn fail(
        &self,
        ws: &WorkspaceId,
        script_id: &str,
        generation: u64,
        err: &str,
        restoring: bool,
    ) {
        let lost_superseded = {
            let mut guard = self.scripts.lock().unwrap();
            let Some(m) = guard
                .get_mut(&(ws.clone(), script_id.to_string()))
                .filter(|m| m.generation == generation)
            else {
                return;
            };
            if restoring {
                tracing::warn!(workspace = %ws, script = %script_id, error = %err, "restore previously running service failed");
                m.state = ScriptRuntimeState {
                    previously_running: m.state.previously_running,
                    run_id: m.state.run_id.clone(),
                    started_by: m.state.started_by.clone(),
                    ..Default::default()
                };
            } else {
                m.state.status = ScriptStatus::Exited;
                m.state.served_ports = None;
                m.state.exit_code = Some(EXIT_CODE_UNOBSERVABLE);
                m.state.error = Some(err.to_string());
                m.state.stopped_at = Some(now_iso());
            }
            m.pty_id = None;
            Self::record_result_locked(m, true, false);
            if restoring {
                if let Some(result) = m
                    .pending_result
                    .as_mut()
                    .filter(|r| r.outcome == intent_core::ScriptRunOutcome::Failed)
                {
                    result.exit_code = Some(EXIT_CODE_UNOBSERVABLE);
                    result.error = Some(err.to_owned());
                }
            }
            std::mem::take(&mut m.lost_at_daemon_stop) || m.def.mode == ScriptMode::Command
        };
        if let Some(park) = &self.parks.terminal_persist {
            park.pause().await;
        }
        let publication = self.locks.publication_lock(script_id);
        let _publishing = publication.lock().await;
        if !self.owns_generation(ws, script_id, generation) {
            return;
        }
        if lost_superseded {
            self.persist_was_running(ws, script_id, false).await;
        }
        self.emit_current_state_locked(ws, script_id, generation)
            .await;
        self.queue_settlement(ws, script_id, generation);
    }

    /// Broadcast a `script:output` event carrying a base64 output `chunk`.
    ///
    /// Transient (broadcast-only, never persisted — same path as
    /// `chat:stream:delta` / `terminal:data`): script PTY output is
    /// high-volume and must not serialize behind a durable `SQLite` commit per
    /// chunk. Scrollback replay reads the PTY host ring buffer via
    /// `script.output`, so nothing consumes persisted `script:output` rows.
    /// All durable `script:state` transitions are emitted on the same
    /// supervisor task that broadcasts output, so state never overtakes
    /// previously-broadcast chunks; the `exited` transition in particular is
    /// emitted only after `run_one` has broadcast every chunk.
    ///
    /// Run-log output adds its `runId`, `daemonBootId` and half-open
    /// `startOffset`/`endOffset` stream positions (decimal strings); notices
    /// that are not in the log carry none of them (§5.8 output cursors).
    fn emit_output(&self, ws: &WorkspaceId, script_id: &str, bytes: &[u8]) {
        self.publish_output(ws, script_id, bytes, None);
    }

    fn publish_output(
        &self,
        ws: &WorkspaceId,
        script_id: &str,
        bytes: &[u8],
        position: Option<(&str, u64)>,
    ) {
        let chunk = base64::engine::general_purpose::STANDARD.encode(bytes);
        let mut data = json!({ "scriptId": script_id, "chunk": chunk });
        if let Some((run, start)) = position {
            data["runId"] = json!(run);
            data["daemonBootId"] = json!(self.pty.daemon_boot_id());
            data["startOffset"] = json!(start.to_string());
            data["endOffset"] = json!((start + bytes.len() as u64).to_string());
        }
        publish_event_transient(self.bus.as_ref(), &script_event(ws, SCRIPT_OUTPUT, data));
    }

    fn emit_output_for(
        &self,
        ws: &WorkspaceId,
        id: &str,
        generation: u64,
        pty: PtyId,
        chunk: &OutputChunk,
    ) {
        let scripts = self.scripts.lock().unwrap();
        let Some(m) = scripts
            .get(&(ws.clone(), id.to_owned()))
            .filter(|m| m.generation == generation)
        else {
            return;
        };
        let position = m
            .output_cursor
            .as_ref()
            .filter(|c| c.pty == pty)
            .map(|c| (c.run.as_str(), c.base + chunk.start_offset));
        self.publish_output(ws, id, chunk, position);
    }

    /// Publish a self-sufficient `script:state` event (the runtime state plus the
    /// `scriptId`).
    async fn emit_state(&self, ws: &WorkspaceId, script_id: &str, state: &ScriptRuntimeState) {
        let publication = self.locks.publication_lock(script_id);
        let _publishing = publication.lock().await;
        self.emit_state_locked(ws, script_id, state).await;
    }

    fn owns_generation(&self, ws: &WorkspaceId, id: &str, generation: u64) -> bool {
        self.scripts
            .lock()
            .unwrap()
            .get(&(ws.clone(), id.to_owned()))
            .is_some_and(|m| m.generation == generation)
    }

    async fn emit_state_for(&self, ws: &WorkspaceId, id: &str, generation: u64) {
        let publication = self.locks.publication_lock(id);
        let _publishing = publication.lock().await;
        self.emit_current_state_locked(ws, id, generation).await;
    }

    async fn emit_current_state_locked(&self, ws: &WorkspaceId, id: &str, generation: u64) {
        let state = self
            .scripts
            .lock()
            .unwrap()
            .get(&(ws.clone(), id.to_owned()))
            .filter(|m| m.generation == generation)
            .map(ManagedScript::runtime);
        if let Some(state) = state {
            self.emit_state_locked(ws, id, &state).await;
        }
    }

    /// Retire the prior saved projection before publishing a private replacement.
    /// Dedicated action lets guests clear caches without resetting owner buffers.
    async fn emit_saved_retirement_locked(&self, ws: &WorkspaceId, id: &str) {
        publish_event(
            self.bus.as_ref(),
            script_event(
                ws,
                SCRIPT_CHANGED,
                json!({"workspaceId":ws,"scriptId":id,"action":"guest-access-revoked"}),
            ),
        )
        .await;
    }

    /// Caller holds the publication lock, and definition writers also hold
    /// the definition lock. Capture exactly the same projection as script.list.
    async fn emit_changed_locked(&self, ws: &WorkspaceId, id: &str, action: &str) {
        let script = self
            .scripts
            .lock()
            .unwrap()
            .get(&(ws.clone(), id.to_owned()))
            .map(|m| self.row(&m.def, &m.runtime()));
        if let Some(script) = script {
            publish_event(
                self.bus.as_ref(),
                script_event(
                    ws,
                    SCRIPT_CHANGED,
                    json!({"scriptId": id, "action": action, "script": script}),
                ),
            )
            .await;
        }
        self.refresh_scripts_running(ws).await;
    }

    /// Recompute `Workspace.scriptsRunning` after a lifecycle publication
    /// (§5.1); a no-op without the owning services handle (unit harnesses).
    async fn refresh_scripts_running(&self, ws: &WorkspaceId) {
        if let Some(services) = &self.owner_services {
            services.maybe_emit_scripts_running_changed(ws).await;
        }
    }

    async fn emit_state_locked(
        &self,
        ws: &WorkspaceId,
        script_id: &str,
        state: &ScriptRuntimeState,
    ) {
        let mut data = serde_json::to_value(state).unwrap_or_else(|_| json!({}));
        if let Value::Object(ref mut map) = data {
            map.insert("scriptId".to_string(), json!(script_id));
        }
        publish_event(self.bus.as_ref(), script_event(ws, SCRIPT_STATE, data)).await;
        self.refresh_scripts_running(ws).await;
    }

    /// Stream a synthetic separator line (e.g. restart notices) as `script:output`.
    fn emit_separator(&self, ws: &WorkspaceId, script_id: &str, message: &str) {
        let line = format!("\r\n--- {message} ---\r\n");
        self.emit_output(ws, script_id, line.as_bytes());
    }

    /// Resolve the script's working directory: the workspace worktree root, or a
    /// `cwd` relative to it (rejecting absolute paths / `..` traversal).
    async fn resolve_cwd(&self, ws: &WorkspaceId, def: &Script) -> Result<Option<PathBuf>> {
        let workspace = self.store.get_workspace(ws).await?;
        let Some(root) = intent_services::feature_api::git_ops::worktree_path(&workspace) else {
            return Ok(None);
        };
        match def.cwd.as_deref().filter(|s| !s.is_empty()) {
            None => Ok(Some(root)),
            Some(rel) => {
                if !is_safe_relative(rel) {
                    return Err(Error::Internal(format!(
                        "Script \"{}\" cwd escapes workspace root: {rel}",
                        def.name
                    )));
                }
                Ok(Some(root.join(rel)))
            }
        }
    }

    /// Build the [`SpawnSpec`] for a run: login shell + `-c command`, workspace
    /// scope, and the `FORCE_COLOR/TERM` + `PAGER/GIT_PAGER=cat` +
    /// enhanced-PATH + commit-identity + script env overlay, with an inherited
    /// `npm_config_prefix` scrubbed so nvm's login-shell init succeeds. An
    /// explicit script env value is preserved.
    fn build_spec(&self, ws: &WorkspaceId, def: &Script, cwd: Option<&PathBuf>) -> SpawnSpec {
        let shell = default_shell();
        let mut spec = SpawnSpec::new(ws.as_str(), shell.clone());
        spec.args = shell_args(&shell, &def.command);
        spec.cwd = cwd.cloned();
        spec.env = crate::terminal_ops::git_credential_env(
            self.settings.as_deref(),
            cwd.map(PathBuf::as_path),
        );
        spec.env.extend(spawn_env_overlay(
            cwd.map(PathBuf::as_path),
            def.env.as_ref(),
        ));
        spec.env_remove = scrubbed_env_vars_except(&spec.env);
        spec.listed = false;
        spec.scrollback_bytes = SCRIPT_SCROLLBACK_BYTES;
        spec.workload = Some(intent_core::workload::Workload::new(
            intent_core::workload::WorkloadKind::Script,
            format!("script {} in {ws}", def.id),
        ));
        spec
    }
}

/// Build the env overlay for a spawned script shell: `FORCE_COLOR/TERM`,
/// `PAGER=cat` + `GIT_PAGER=cat` (the PTY has no keyboard, so a pager opened
/// by a `PAGER`-honouring tool would hold the run open forever; `GIT_PAGER`
/// also outranks a repo's `core.pager`), an enhanced PATH (essential system
/// dirs + homebrew + node/version-manager dirs), the commit-identity `GIT_*`
/// vars resolved from `cwd`'s repository (so a `git commit` in the script
/// uses the user's real identity — intent-hq/intent#4142; nothing is exported
/// when no identity resolves, and a var already in the daemon's own env is
/// inherited untouched), then the script's own `env` last so it can override.
/// The enhanced PATH keeps git/node resolvable even when the daemon inherited
/// a sparse Finder/launchd PATH or the login-shell init is degraded.
///
/// Like every var here, the pager defaults are daemon-side defaults, not a
/// hard guarantee: a tool-specific var the daemon inherited (e.g. `GH_PAGER`,
/// `MANPAGER`) still takes precedence for that tool, and the login shell's
/// startup files run after this overlay and may re-export any of it.
fn spawn_env_overlay(
    cwd: Option<&std::path::Path>,
    def_env: Option<&std::collections::BTreeMap<String, String>>,
) -> Vec<(String, String)> {
    intent_services::feature_api::shell::saved_script_env_overlay(
        cwd,
        def_env
            .into_iter()
            .flatten()
            .map(|(k, v)| (k.as_str(), v.as_str())),
    )
}

/// The enhanced PATH for a spawned shell (see
/// [`intent_services::feature_api::shell::enhanced_shell_path`]). Shared with
/// the workspace setup-script runner (`runtime.rs`).
pub(crate) fn enhanced_shell_path() -> Option<String> {
    intent_services::feature_api::shell::enhanced_shell_path()
}

/// Clamp a caller-supplied `maxLines` to a sane positive count (mirrors
/// `clampLineCount`): use `fallback` when absent, then bound to `1..=10_000`.
fn clamp_line_count(max_lines: Option<i64>, fallback: usize) -> usize {
    usize::try_from(
        max_lines
            .unwrap_or(i64::try_from(fallback).expect("value fits in i64"))
            .clamp(1, 10_000),
    )
    .expect("value fits in usize")
}

/// Header note for a text tail cut to [`OUTPUT_TAIL_MAX_JSON_BYTES`].
const OUTPUT_TAIL_TRUNCATED_NOTE: &str = "older output omitted to fit the reply size limit";

/// The newest part of `text` that fits [`OUTPUT_TAIL_MAX_JSON_BYTES`] once
/// JSON-escaped, and whether older output was dropped.
fn output_tail_within_budget(text: &str) -> (&str, bool) {
    tail_within_json_bytes(text, OUTPUT_TAIL_MAX_JSON_BYTES)
}

/// Raw bytes a `cursor: true` `script.output` reply carries at most: the
/// §5.13 serve window, whose base64 fits the 480,000-byte reply budget.
const OUTPUT_CURSOR_MAX_BYTES: u64 = 359_424;

/// `script.output`'s text: a line-count header, then the tail (already
/// clamped to `line_count` lines) cut to the newest bytes within the budget.
fn format_output_tail(tail: &str, total: usize, line_count: usize) -> String {
    let (text, cut) = output_tail_within_budget(tail);
    let header = if cut {
        let shown = text.split('\n').count();
        format!("[showing last {shown} of {total} lines; {OUTPUT_TAIL_TRUNCATED_NOTE}]")
    } else if total > line_count {
        format!("[showing last {line_count} of {total} lines]")
    } else {
        format!("[{total} lines]")
    };
    format!("{header}\n{text}")
}

/// `script.run`'s reply: `output` keeps the newest bytes within the reply
/// budget; `outputTruncated: true` (absent otherwise) marks a cut.
fn run_result(exit_code: i64, output: &str, timed_out: bool) -> Value {
    let (output, cut) = output_tail_within_budget(output);
    let mut reply = json!({
        "exitCode": exit_code,
        "output": output,
        "timedOut": timed_out,
    });
    if cut {
        reply["outputTruncated"] = json!(true);
    }
    reply
}

/// The trailing `n` newline-delimited lines of `text` (mirrors `getLastText`).
fn last_n_lines(text: &str, n: usize) -> String {
    let lines: Vec<&str> = text.split('\n').collect();
    if lines.len() <= n {
        return text.to_string();
    }
    lines[lines.len() - n..].join("\n")
}

/// Whether no process with `pid` exists any more: `kill(pid, 0)` → `ESRCH`.
/// A zombie (exited, not yet reaped) still answers the probe, so only a fully
/// gone pid counts; `EPERM` means the pid exists (possibly reused).
#[cfg(all(test, unix))]
fn pid_gone(pid: u32) -> bool {
    use nix::sys::signal::kill;
    use nix::unistd::Pid;
    matches!(
        kill(Pid::from_raw(pid.cast_signed()), None),
        Err(nix::errno::Errno::ESRCH)
    )
}

#[cfg(all(test, not(unix)))]
fn pid_gone(_pid: u32) -> bool {
    false
}

/// Whether `rel` is a safe workspace-relative path (no absolute root, no `..`).
fn is_safe_relative(rel: &str) -> bool {
    let p = std::path::Path::new(rel);
    !p.is_absolute()
        && !p
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
}

/// Merge a script definition with its runtime state into one `script.list` entry.
fn with_runtime(def: &Script, state: &ScriptRuntimeState) -> Value {
    let mut v = serde_json::to_value(def).unwrap_or_else(|_| json!({}));
    if let Value::Object(ref mut map) = v {
        map.insert(
            "runtime".to_string(),
            serde_json::to_value(state).unwrap_or(Value::Null),
        );
    }
    v
}

/// Find the first `http(s)://localhost|127.0.0.1:PORT[/path]` URL (ported from
/// the TS `URL_REGEX`; a port is required).
fn find_local_url(text: &str) -> Option<String> {
    let mut i = 0;
    while i < text.len() {
        if let Some(url) = match_local_url(&text[i..]) {
            return Some(url);
        }
        i += 1;
        while i < text.len() && !text.is_char_boundary(i) {
            i += 1;
        }
    }
    None
}

/// Match a local dev-server URL anchored at the start of `rest`, or `None`.
fn match_local_url(rest: &str) -> Option<String> {
    let scheme = if rest.starts_with("https://") {
        "https://"
    } else if rest.starts_with("http://") {
        "http://"
    } else {
        return None;
    };
    let after_scheme = &rest[scheme.len()..];
    let host = if after_scheme.starts_with("localhost") {
        "localhost"
    } else if after_scheme.starts_with("127.0.0.1") {
        "127.0.0.1"
    } else {
        return None;
    };
    let after_colon = after_scheme[host.len()..].strip_prefix(':')?;
    let digits: String = after_colon
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    if digits.is_empty() {
        return None;
    }
    let after_port = &after_colon[digits.len()..];
    let path: String = if after_port.starts_with('/') {
        after_port
            .chars()
            .take_while(|&c| !c.is_whitespace() && !matches!(c, ')' | '}' | ']' | '"' | '\''))
            .collect()
    } else {
        String::new()
    };
    Some(format!("{scheme}{host}:{digits}{path}"))
}

/// Build a `script:*` change event with the daemon system actor.
fn script_event(workspace_id: &WorkspaceId, event_type: &str, data: Value) -> NewEvent {
    NewEvent {
        workspace_id: workspace_id.clone(),
        timestamp: now_iso(),
        event_type: event_type.to_string(),
        actor: system_actor(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data,
    }
}

#[cfg(test)]
mod tests {
    include!("script_ops/cwd_tests.rs");
    include!("script_ops/bootstrap_tests.rs");
    include!("script_ops/lifecycle_tests.rs");
    include!("script_ops/retirement_tests.rs");
    include!("script_ops/monitor_tests.rs");
    include!("script_ops/start_monitor_tests.rs");
    include!("script_ops/snapshot_tests.rs");
    include!("script_ops/output_tests.rs");
    include!("script_ops/cleanup_tests.rs");
    include!("script_ops/workspace_flags_tests.rs");
    use std::path::PathBuf;
    use std::time::Duration;

    use intent_core::{
        now_iso, ScriptCreateParams, ScriptMode, ScriptStatus, Workspace, WorkspaceApi, WorkspaceId,
    };
    use intent_store::{EventQuery, Store};
    use serde_json::{json, Value};

    use super::*;
    use intent_services::feature_api::events::{EventBus, Subscription, SubscriptionFilter};
    use intent_services::feature_api::Services;

    /// Pure-liveness deadline for event-driven waits (monorepo#515): the waits
    /// below return as soon as the awaited event arrives, so this bound only
    /// has to outlast a worst-case multi-suite machine stall (login-shell
    /// spawn + exit-poll + bus delivery), never a passing run.
    ///
    /// Invariant (intent-hq/intentd#1822): every harness-bounded wait must
    /// fail THROUGH the harness — its own diagnostic naming the stalled step,
    /// then teardown — strictly before nextest's `slow-timeout` terminate
    /// budget (`period × terminate-after` in `.config/nextest.toml`, 180s)
    /// SIGKILLs the test. At 300s the bound could never fire: the kill landed
    /// first, the run reported a bare "test timed out", and leaked script
    /// children had to be reaped by hand. `LIVENESS + TEARDOWN_MARGIN` must
    /// stay under that budget; `liveness_deadline_fits_inside_nextest_terminate_budget`
    /// reads the real config and pins the ordering.
    // fixed-deadline: allow — stays under nextest's 180 s slow-timeout kill with TEARDOWN_MARGIN to spare; liveness_deadline_fits_inside_nextest_terminate_budget pins it
    const LIVENESS: Duration = Duration::from_secs(150);
    /// Headroom between a `LIVENESS` expiry and nextest's kill so the failing
    /// wait's diagnostic and process teardown complete before the SIGKILL.
    const TEARDOWN_MARGIN: Duration = Duration::from_secs(30);
    /// Reach and hold budget of [`script_park`], before the `test_timeout`
    /// stretch: the 3x `make` stretch gives `LIVENESS` (150 s), the wait the
    /// hand-rolled parks used, for a window a script process must reach first.
    const SCRIPT_PARK_BASE: Duration = Duration::from_secs(50);

    /// A script-manager park with `LIVENESS`-scale budgets.
    fn script_park(name: &str) -> Arc<SupervisePark> {
        Arc::new(
            SupervisePark::unshared(name)
                .with_reach_timeout(SCRIPT_PARK_BASE)
                .with_hold_timeout(SCRIPT_PARK_BASE),
        )
    }
    /// Service command lifetime long enough that a service under test cannot
    /// exit (and auto-restart, killing its PTY) mid-assertion under load
    /// (monorepo#515). Outlives `LIVENESS` so a negative check bounded by it
    /// (e.g. the upsert orphan `kill -0` poll) observes a genuinely leaked
    /// process rather than the command exiting on its own; the check itself
    /// hard-fails via the `LIVENESS` deadline. Every test that starts one
    /// stops or removes it.
    const SERVICE_CMD: &str = "sleep 3600";

    // ---- pure-helper tests (no PTY, no event bus) --------------------------

    /// Parse a nextest duration literal (`"90s"`, `"2m"`, `"1h"`, `"500ms"`).
    fn parse_nextest_duration(raw: &str) -> Duration {
        let raw = raw.trim();
        let split = raw
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or_else(|| panic!("duration {raw:?} has no unit suffix"));
        let (num, unit) = raw.split_at(split);
        let num: f64 = num
            .parse()
            .unwrap_or_else(|e| panic!("duration {raw:?} has a non-numeric magnitude: {e}"));
        let secs = match unit.trim() {
            "ms" => num / 1000.0,
            "s" => num,
            "m" => num * 60.0,
            "h" => num * 3600.0,
            other => panic!("duration {raw:?} has an unsupported unit {other:?}"),
        };
        Duration::from_secs_f64(secs)
    }

    /// The test names of a nextest override filter that selects only an exact
    /// list of tests: `test(=a) | test(=b)`, optionally scoped as
    /// `binary_id(=crate) & (…)` or, for one test, `binary_id(=crate) &
    /// test(=a)`. `None` for any other shape, which might select tests nobody
    /// named.
    fn exact_override_test_names(filter: &str) -> Option<Vec<&str>> {
        let mut rest = filter.trim();
        if let Some(scoped) = rest.strip_prefix("binary_id(=") {
            let (_, tail) = scoped.split_once(')')?;
            let inner = tail.trim_start().strip_prefix('&')?.trim();
            rest = match inner.strip_prefix('(') {
                Some(group) => group.strip_suffix(')')?.trim(),
                // `&` binds tighter than `|`, so later terms escape the scope.
                None if inner.contains('|') => return None,
                None => inner,
            };
        }
        rest.split('|')
            .map(|term| {
                let name = term.trim().strip_prefix("test(=")?.strip_suffix(')')?;
                (!name.is_empty() && !name.contains(['(', ')', '&', '|'])).then_some(name)
            })
            .collect()
    }

    /// The binary ids of a nextest override filter that selects only whole,
    /// exactly named binaries: `binary_id(=a) | binary_id(=b)`. `None` for any
    /// other shape.
    fn exact_override_binary_ids(filter: &str) -> Option<Vec<&str>> {
        filter
            .split('|')
            .map(|term| {
                let id = term.trim().strip_prefix("binary_id(=")?.strip_suffix(')')?;
                (!id.is_empty() && !id.contains(['(', ')', '&', '|', '/', ' '])).then_some(id)
            })
            .collect()
    }

    /// Whether a `slow-timeout` override filter may select `script_ops` tests:
    /// anything but an exact test-name list without `script_ops::` names or an
    /// exact list of binaries outside this crate.
    fn may_govern_script_ops(filter: &str) -> bool {
        if let Some(names) = exact_override_test_names(filter) {
            return names.iter().any(|name| name.starts_with("script_ops::"));
        }
        exact_override_binary_ids(filter).is_none_or(|ids| {
            ids.iter().any(|id| {
                *id == env!("CARGO_PKG_NAME")
                    || id
                        .strip_prefix(env!("CARGO_PKG_NAME"))
                        .is_some_and(|rest| rest.starts_with("::"))
            })
        })
    }

    #[test]
    fn only_exact_names_or_other_binaries_escape_the_script_ops_budget() {
        for outside in [
            "binary_id(=intent-store::postgres_backend)",
            "binary_id(=intent-store::postgres_backend) | binary_id(=intent-app)",
            "binary_id(=intent-services) & (test(=a::b) | test(=c))",
            "binary_id(=intent-services) & test(=a::b)",
            "binary_id(=intent-svc-runtime-extra)",
        ] {
            assert!(!may_govern_script_ops(outside), "{outside}");
        }
        for governing in [
            "binary_id(=intent-svc-runtime)",
            "binary_id(=intent-store::postgres_backend) | binary_id(=intent-svc-runtime)",
            "binary_id(=intent-svc-runtime::integration)",
            "binary_id(/intent-store/)",
            "binary_id(=intent-store) & test(/x/)",
            "binary_id(=intent-store) | test(=script_ops::x)",
            "binary_id(=intent-svc-runtime) & test(=script_ops::x)",
            "binary_id(=intent-svc-runtime) & (test(=script_ops::x))",
            "binary_id(=intent-services) & test(=a) | test(=script_ops::x)",
            "binary_id(=)",
            "test(=script_ops::liveness)",
            "package(intent-store)",
        ] {
            assert!(may_govern_script_ops(governing), "{governing}");
        }
    }

    #[test]
    fn exact_override_test_names_accepts_only_exact_name_lists() {
        assert_eq!(
            exact_override_test_names("binary_id(=intent-services) & (test(=a::b) | test(=c))"),
            Some(vec!["a::b", "c"])
        );
        assert_eq!(exact_override_test_names("test(=a)"), Some(vec!["a"]));
        for single in [
            "binary_id(=intentd-test-support::hanging_fixture) & (test(=hanging_fixture))",
            "binary_id(=intentd-test-support::hanging_fixture) & test(=hanging_fixture)",
        ] {
            assert_eq!(
                exact_override_test_names(single),
                Some(vec!["hanging_fixture"]),
                "{single}"
            );
        }
        for broad in [
            "binary_id(=intent-services)",
            "binary_id(=intent-services) | test(=a)",
            "binary_id(=intent-services) & test(=a) | test(=b)",
            "binary_id(=intent-services) & test(=a) & test(=b)",
            "binary_id(=intent-services) & test(/a/)",
            "binary_id(=intent-services) & not test(=a)",
            "binary_id(=intent-services) & test(=a))",
            "test(/script_ops::/)",
            "test(=a) | test(/b/)",
            "not test(=a)",
            "test(=a) & test(=b)",
            "test(=)",
        ] {
            assert_eq!(exact_override_test_names(broad), None, "{broad}");
        }
    }

    /// Pins the ordering `LIVENESS` relies on (intent-hq/intentd#1822): a
    /// stalled harness wait must expire, print its diagnostic, and tear down
    /// before nextest's `slow-timeout` kill (`period × terminate-after`) from
    /// the real `.config/nextest.toml`, so the two numbers cannot drift apart
    /// silently. A `[[profile.default.overrides]]` entry may set `slow-timeout`
    /// only for an exact list of named tests outside `script_ops` or of
    /// binaries outside this crate (see [`may_govern_script_ops`]), so the
    /// `[profile.default]` budget is the
    /// one that applies here; any broader override fails loudly so the test can
    /// be taught which override governs this module.
    #[test]
    fn liveness_deadline_fits_inside_nextest_terminate_budget() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../.config/nextest.toml");
        let raw = std::fs::read_to_string(path).unwrap_or_else(|e| {
            panic!(
                "cannot read nextest config {path}: {e} — LIVENESS is bounded by its slow-timeout"
            )
        });
        let doc: toml_edit::DocumentMut = raw
            .parse()
            .unwrap_or_else(|e| panic!("cannot parse nextest config {path}: {e}"));
        let profile = doc
            .get("profile")
            .and_then(|p| p.get("default"))
            .unwrap_or_else(|| panic!("{path}: no [profile.default] table"));

        let overrides_with_slow_timeout: Vec<String> = profile
            .get("overrides")
            .and_then(|o| o.as_array_of_tables())
            .map(|tables| {
                tables
                    .iter()
                    .filter(|t| t.contains_key("slow-timeout"))
                    .map(|t| {
                        t.get("filter")
                            .and_then(|f| f.as_str())
                            .unwrap_or("<no filter>")
                            .to_string()
                    })
                    .collect()
            })
            .unwrap_or_default();
        let governing: Vec<&String> = overrides_with_slow_timeout
            .iter()
            .filter(|filter| may_govern_script_ops(filter))
            .collect();
        assert!(
            governing.is_empty(),
            "{path}: [[profile.default.overrides]] entries with `slow-timeout` may \
             cover script_ops tests (filters: {governing:?}); extend this test to \
             determine which override applies to them before trusting the \
             [profile.default] budget"
        );

        let slow = profile
            .get("slow-timeout")
            .unwrap_or_else(|| panic!("{path}: [profile.default] has no slow-timeout"));
        let period = slow
            .get("period")
            .and_then(toml_edit::Item::as_str)
            .map_or_else(
                || panic!("{path}: slow-timeout.period is not a duration string"),
                parse_nextest_duration,
            );
        let terminate_after = slow
            .get("terminate-after")
            .and_then(toml_edit::Item::as_integer)
            .unwrap_or_else(|| panic!("{path}: slow-timeout.terminate-after is not an integer"));
        let terminate_after = u32::try_from(terminate_after).expect("terminate-after fits in u32");
        let budget = period * terminate_after;

        assert!(
            TEARDOWN_MARGIN >= Duration::from_secs(20),
            "TEARDOWN_MARGIN ({TEARDOWN_MARGIN:?}) must leave at least 20s for the \
             harness diagnostic and teardown"
        );
        assert!(
            LIVENESS + TEARDOWN_MARGIN <= budget,
            "LIVENESS ({LIVENESS:?}) + TEARDOWN_MARGIN ({TEARDOWN_MARGIN:?}) exceeds \
             nextest's terminate budget {budget:?} (slow-timeout period {period:?} × \
             terminate-after {terminate_after} in {path}); nextest would SIGKILL a \
             stalled test before the harness deadline fires"
        );
    }

    #[test]
    fn output_tail_keeps_newest_bytes_within_the_reply_budget() {
        let line = "y".repeat(195);
        let tail = (0..10_000)
            .map(|i| format!("{i:05}{line}"))
            .collect::<Vec<_>>()
            .join("\n");
        let out = format_output_tail(&tail, 20_000, 10_000);
        assert!(serde_json::to_string(&out).unwrap().len() <= OUTPUT_TAIL_MAX_JSON_BYTES + 256);
        let header = out.lines().next().unwrap();
        assert!(
            header.starts_with("[showing last ")
                && header.contains("of 20000 lines; older output omitted"),
            "{header}"
        );
        assert!(out.ends_with(&format!("09999{line}")));
        assert_eq!(out.lines().nth(1).unwrap().len(), 200);
        // Short tails are unchanged.
        assert_eq!(
            format_output_tail("a\nb", 5, 2),
            "[showing last 2 of 5 lines]\na\nb"
        );
        assert_eq!(format_output_tail("a\nb", 2, 100), "[2 lines]\na\nb");
    }

    #[test]
    fn run_result_caps_output_and_flags_the_cut() {
        // Escape-heavy output: ESC serializes as six bytes.
        let output = "\u{1b}[0m\n".repeat(200_000);
        let reply = run_result(0, &output, false);
        assert_eq!(reply["outputTruncated"], json!(true));
        assert!(serde_json::to_string(&reply).unwrap().len() < OUTPUT_TAIL_MAX_JSON_BYTES + 256);
        assert!(output.ends_with(reply["output"].as_str().unwrap()));
        let small = run_result(-1, "done\n", true);
        assert_eq!(
            small,
            json!({ "exitCode": -1, "output": "done\n", "timedOut": true })
        );
    }

    #[test]
    fn clamp_line_count_clamps_extremes_and_uses_fallback() {
        assert_eq!(clamp_line_count(None, 100), 100);
        assert_eq!(clamp_line_count(Some(0), 50), 1);
        assert_eq!(clamp_line_count(Some(-5), 50), 1);
        assert_eq!(clamp_line_count(Some(99_999), 50), 10_000);
        assert_eq!(clamp_line_count(Some(42), 50), 42);
    }

    #[test]
    fn last_n_lines_returns_verbatim_when_short_enough() {
        assert_eq!(last_n_lines("a\nb\nc", 5), "a\nb\nc");
        assert_eq!(last_n_lines("a\nb\nc", 3), "a\nb\nc");
    }

    #[test]
    fn last_n_lines_keeps_trailing_n_when_longer() {
        assert_eq!(last_n_lines("a\nb\nc\nd\ne", 2), "d\ne");
        assert_eq!(last_n_lines("a\nb\nc\nd\ne", 1), "e");
    }

    #[test]
    fn is_safe_relative_accepts_subpath_rejects_absolute_and_parent() {
        assert!(is_safe_relative("src/main.rs"));
        assert!(is_safe_relative("a/b/c"));
        assert!(!is_safe_relative("/etc/passwd"));
        assert!(!is_safe_relative("../escape"));
        assert!(!is_safe_relative("a/../b"));
    }

    #[test]
    fn strip_ansi_removes_csi_and_osc_sequences() {
        assert_eq!(strip_ansi("\u{1b}[31mred\u{1b}[0m text"), "red text");
        assert_eq!(strip_ansi("\u{1b}]0;title\u{07}body"), "body");
        assert_eq!(strip_ansi("plain"), "plain");
        // Lone ESC trailer (no follow-up) is dropped without panic.
        assert_eq!(strip_ansi("ok\u{1b}"), "ok");
    }

    #[test]
    fn find_local_url_matches_http_and_https_with_port_and_path() {
        assert_eq!(
            find_local_url("listening on http://localhost:3000/").as_deref(),
            Some("http://localhost:3000/")
        );
        assert_eq!(
            find_local_url("ready: https://127.0.0.1:8443/api?x=1").as_deref(),
            Some("https://127.0.0.1:8443/api?x=1")
        );
        assert_eq!(
            find_local_url("dev http://localhost:5173 done").as_deref(),
            Some("http://localhost:5173")
        );
    }

    #[test]
    fn find_local_url_ignores_non_local_or_portless() {
        assert!(find_local_url("https://example.com:443/").is_none());
        assert!(find_local_url("http://localhost/no-port").is_none());
        assert!(find_local_url("nothing here").is_none());
    }

    #[test]
    fn find_local_url_terminates_path_on_whitespace_and_punctuation() {
        assert_eq!(
            find_local_url("see (http://localhost:3000/x) for").as_deref(),
            Some("http://localhost:3000/x")
        );
        assert_eq!(
            find_local_url("\"http://localhost:3000/y\" said it").as_deref(),
            Some("http://localhost:3000/y")
        );
    }

    #[test]
    fn match_local_url_rejects_unsupported_schemes_and_hosts() {
        assert!(match_local_url("ftp://localhost:3000/").is_none());
        assert!(match_local_url("http://example.com:3000/").is_none());
        assert!(match_local_url("http://localhost").is_none());
    }

    #[test]
    fn with_runtime_attaches_runtime_field() {
        let def = Script {
            purpose: intent_core::ScriptPurpose::Saved,
            archived_at: None,
            last_run: None,
            id: "s1".into(),
            workspace_id: "ws".into(),
            name: "n".into(),
            command: "echo".into(),
            cwd: None,
            env: None,
            mode: ScriptMode::Command,
            category: None,
            source: "user".into(),
            auto_start: None,
            created_at: "t".into(),
            updated_at: None,
            remote_author: None,
            health_url: None,
            ready_pattern: None,
        };
        let state = ScriptRuntimeState {
            status: ScriptStatus::Running,
            restart_count: 2,
            ..Default::default()
        };
        let merged = with_runtime(&def, &state);
        assert_eq!(merged["id"], "s1");
        assert_eq!(merged["runtime"]["status"], "running");
        assert_eq!(merged["runtime"]["restartCount"], 2);
    }

    #[test]
    fn spawn_overlay_scrubs_only_inherited_npm_config_prefix_and_enhances_path() {
        let env = spawn_env_overlay(None, None);
        assert!(scrubbed_env_vars_except(&env)
            .iter()
            .any(|name| name == "npm_config_prefix"));
        assert!(!env.iter().any(|(k, _)| k == "npm_config_prefix"));

        let mut def_env = std::collections::BTreeMap::new();
        def_env.insert("npm_config_prefix".to_string(), "/custom".to_string());
        let explicit_env = spawn_env_overlay(None, Some(&def_env));
        assert_eq!(scrubbed_env_vars_except(&explicit_env), ["XPC_FLAGS"]);

        // The enhanced PATH overlay includes the essential system dirs + homebrew.
        let path = env
            .iter()
            .find(|(k, _)| k == "PATH")
            .map(|(_, v)| v.clone())
            .expect("PATH overlay present");
        let dirs: Vec<&str> = path.split(if cfg!(windows) { ';' } else { ':' }).collect();
        assert!(dirs.contains(&"/usr/bin"), "PATH missing /usr/bin: {path}");
        assert!(
            dirs.contains(&"/opt/homebrew/bin"),
            "PATH missing /opt/homebrew/bin: {path}"
        );
    }

    #[test]
    fn spawn_overlay_appends_script_env_last() {
        let mut def_env = std::collections::BTreeMap::new();
        def_env.insert("MY_VAR".to_string(), "1".to_string());
        let env = spawn_env_overlay(None, Some(&def_env));
        assert_eq!(env.last(), Some(&("MY_VAR".to_string(), "1".to_string())));
    }

    /// The base overlay disables pagers (`PAGER`/`GIT_PAGER=cat`) for the
    /// keyboard-less script PTY; an explicit script env value still wins
    /// (applied last).
    #[test]
    fn spawn_overlay_disables_pagers_script_env_wins() {
        let env = spawn_env_overlay(None, None);
        for key in ["PAGER", "GIT_PAGER"] {
            assert!(
                env.iter().any(|(k, v)| k == key && v == "cat"),
                "missing {key}=cat in {env:?}"
            );
        }

        let mut def_env = std::collections::BTreeMap::new();
        def_env.insert("PAGER".to_string(), "less".to_string());
        def_env.insert("GIT_PAGER".to_string(), "delta".to_string());
        let env = spawn_env_overlay(None, Some(&def_env));
        let last = |key: &str| {
            env.iter()
                .rev()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.as_str())
        };
        assert_eq!(
            last("PAGER"),
            Some("less"),
            "script env wins (applied last)"
        );
        assert_eq!(
            last("GIT_PAGER"),
            Some("delta"),
            "script env wins (applied last)"
        );
    }

    /// #4142: a script spawned inside a repo with a configured identity
    /// carries the four `GIT_*` identity vars; the script's own env still
    /// wins (applied after) and an absent cwd exports none. The four vars are
    /// unset for the test's lifetime: the harness itself may inherit them
    /// (agent-spawned shells do, post-#4142), and `commit_identity_env`
    /// correctly gap-fills nothing then (intent-hq/monorepo#4191).
    #[test]
    fn spawn_overlay_injects_commit_identity_script_env_wins() {
        let _env = intent_services::feature_api::agent_manager::tests::EnvGuard::apply(&[
            ("GIT_AUTHOR_NAME", None),
            ("GIT_AUTHOR_EMAIL", None),
            ("GIT_COMMITTER_NAME", None),
            ("GIT_COMMITTER_EMAIL", None),
        ]);
        let dir =
            std::env::temp_dir().join(format!("intentd-script-identity-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let repo = git2::Repository::init(&dir).unwrap();
        let mut cfg = repo.config().unwrap();
        cfg.set_str("user.name", "Script Test").unwrap();
        cfg.set_str("user.email", "script@example.com").unwrap();
        drop(cfg);

        let env = spawn_env_overlay(Some(&dir), None);
        for key in intent_git::identity::GIT_IDENTITY_ENV_VARS {
            assert!(env.iter().any(|(k, _)| k == key), "missing {key}");
        }
        assert!(env
            .iter()
            .any(|(k, v)| k == "GIT_AUTHOR_EMAIL" && v == "script@example.com"));

        let mut def_env = std::collections::BTreeMap::new();
        def_env.insert("GIT_AUTHOR_NAME".to_string(), "Script".to_string());
        let env = spawn_env_overlay(Some(&dir), Some(&def_env));
        let last_author = env
            .iter()
            .rev()
            .find(|(k, _)| k == "GIT_AUTHOR_NAME")
            .map(|(_, v)| v.as_str());
        assert_eq!(
            last_author,
            Some("Script"),
            "script env wins (applied last)"
        );

        assert!(!spawn_env_overlay(None, None)
            .iter()
            .any(|(k, _)| k.starts_with("GIT_AUTHOR") || k.starts_with("GIT_COMMITTER")));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn script_event_carries_workspace_actor_and_type() {
        let ws = WorkspaceId::from("ws-evt");
        let ev = script_event(&ws, "script:state", json!({ "scriptId": "s" }));
        assert_eq!(ev.workspace_id.as_str(), "ws-evt");
        assert_eq!(ev.event_type, "script:state");
        assert_eq!(ev.data["scriptId"], "s");
        assert_eq!(ev.actor.id.as_deref(), Some("system"));
    }

    #[test]
    fn default_shell_falls_back_when_env_unset() {
        // SAFETY: tests run with cargo-set $SHELL; we just check the function
        // returns *something* non-empty (env or "/bin/sh" fallback).
        let s = default_shell();
        assert!(!s.is_empty());
    }

    // ---- ScriptManager lifecycle / error-path tests ------------------------

    struct TempDb {
        path: PathBuf,
    }

    impl TempDb {
        fn new() -> Self {
            let path =
                std::env::temp_dir().join(format!("intentd-scriptops-{}.db", uuid::Uuid::new_v4()));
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

    struct WorktreeDir(PathBuf);
    impl WorktreeDir {
        fn new() -> Self {
            let p =
                std::env::temp_dir().join(format!("intentd-scriptops-wt-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&p).expect("mkdir worktree");
            Self(p)
        }
    }
    impl Drop for WorktreeDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn workspace(id: &WorkspaceId, worktree: Option<&PathBuf>) -> Workspace {
        let ts = now_iso();
        Workspace {
            id: id.clone(),
            title: "WS".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts,
            worktree_path: worktree.map(|p| p.display().to_string()),
            ..Default::default()
        }
    }

    struct Harness {
        tmp: TempDb,
        services: Services,
        bus: EventBus,
        ws: WorkspaceId,
        worktree: Option<WorktreeDir>,
    }

    /// Reap every PTY the test started, on normal and panicking unwinds
    /// alike, so a stalled wait that fails through the `LIVENESS` deadline
    /// cannot leak the script's process group past the test
    /// (intent-hq/intentd#1822 left `git`/`sh`/`sleep 3600` behind). Drop is
    /// synchronous and runs while the test runtime is unwinding, so this uses
    /// the no-await SIGKILL sweep; it also latches the host closed, which
    /// refuses a supervisor respawn racing the sweep.
    impl Drop for Harness {
        fn drop(&mut self) {
            self.services.pty().kill_all_sync();
        }
    }

    async fn harness() -> Harness {
        harness_with_worktree(false).await
    }

    async fn harness_with_worktree(with_worktree: bool) -> Harness {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws = WorkspaceId::new();
        let worktree = if with_worktree {
            Some(WorktreeDir::new())
        } else {
            None
        };
        store
            .insert_workspace(&workspace(&ws, worktree.as_ref().map(|w| &w.0)))
            .await
            .expect("ws");
        let bus = EventBus::new(store.clone());
        let services = crate::test_runtime::with_runtime(Services::new_isolated(store))
            .with_event_bus(bus.clone());
        Harness {
            tmp,
            services,
            bus,
            ws,
            worktree,
        }
    }

    fn subscribe(h: &Harness) -> Subscription {
        h.bus.subscribe(SubscriptionFilter {
            event_types: vec!["script:*".to_string()],
            workspace_id: Some(h.ws.0.clone()),
            ..Default::default()
        })
    }

    async fn create(h: &Harness, params: ScriptCreateParams) -> String {
        let v = h
            .services
            .script_create(h.ws.clone(), params)
            .await
            .expect("create");
        v["id"].as_str().expect("script id").to_string()
    }

    // Existing runtime/lifecycle fixtures represent reusable definitions.
    // Creation-default regressions call script_create with omission explicitly.
    async fn create_simple(h: &Harness, name: &str, command: &str, mode: ScriptMode) -> String {
        create(
            h,
            ScriptCreateParams {
                name: name.to_string(),
                command: command.to_string(),
                mode,
                purpose: Some(intent_core::ScriptPurpose::Saved),
                ..Default::default()
            },
        )
        .await
    }

    /// Wait for the next `script:state` event satisfying `pred`. On timeout
    /// the panic names the deadline and the last `script:state` event seen
    /// (the status the run stalled at), so a harness failure is diagnosable
    /// from the test output rather than only from nextest's slow-timeout kill.
    async fn await_state<F>(sub: &mut Subscription, timeout: Duration, mut pred: F) -> Value
    where
        F: FnMut(&Value) -> bool,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut seen = 0usize;
        let mut last_state: Option<Value> = None;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let Ok(batch) = tokio::time::timeout(remaining, sub.recv()).await else {
                panic!(
                    "await_state timed out after {timeout:?}: {seen} script:* event(s) seen, \
                     none matched the predicate; last script:state event: {}",
                    last_state
                        .as_ref()
                        .map_or_else(|| "<none>".to_string(), Value::to_string)
                );
            };
            for ev in &batch.expect("subscription open") {
                let v = serde_json::to_value(ev).expect("serialize");
                seen += 1;
                if v["type"] == "script:state" {
                    if pred(&v) {
                        return v;
                    }
                    last_state = Some(v);
                }
            }
        }
    }

    /// Wait for the `script:changed` event carrying `action`; the timeout
    /// panic names the action and the last `script:*` event seen.
    async fn await_script_change(sub: &mut Subscription, action: &str) -> Value {
        let deadline = tokio::time::Instant::now() + LIVENESS;
        let mut last: Option<Value> = None;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let Ok(batch) = tokio::time::timeout(remaining, sub.recv()).await else {
                panic!(
                    "await_script_change timed out after {LIVENESS:?} waiting for \
                     script:changed action={action:?}; last script:* event: {}",
                    last.as_ref()
                        .map_or_else(|| "<none>".to_string(), Value::to_string)
                );
            };
            for ev in &batch.expect("subscription open") {
                let value = serde_json::to_value(ev).expect("serialize");
                if value["type"] == "script:changed" && value["data"]["action"] == action {
                    return value;
                }
                last = Some(value);
            }
        }
    }

    #[intent_test_macros::daemon_test]
    async fn script_status_returns_not_found_for_missing_id() {
        let h = harness().await;
        let err = h
            .services
            .script_status(h.ws.clone(), "nope".into())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)), "got: {err:?}");
    }

    #[intent_test_macros::daemon_test]
    async fn script_remove_returns_not_found_for_missing_id() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let err = h
            .services
            .script_remove(h.ws.clone(), "nope".into())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)), "got: {err:?}");
        let live = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(100)),
            sub.recv(),
        )
        .await;
        assert!(
            live.is_err(),
            "failed remove must not emit an event: {live:?}"
        );
        let durable = h
            .services
            .store()
            .query_events(&EventQuery {
                workspace_id: Some(h.ws.clone()),
                event_types: vec![SCRIPT_CHANGED.to_string()],
                ..Default::default()
            })
            .await
            .expect("query script changes");
        assert!(
            durable.is_empty(),
            "failed remove must not persist an event"
        );
    }

    #[intent_test_macros::daemon_test]
    async fn script_start_returns_not_found_for_missing_id() {
        let h = harness().await;
        let err = h
            .services
            .script_start(h.ws.clone(), "nope".into())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)), "got: {err:?}");
    }

    #[intent_test_macros::daemon_test]
    async fn script_stop_returns_not_found_for_missing_id() {
        let h = harness().await;
        let err = h
            .services
            .script_stop(h.ws.clone(), "nope".into())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)), "got: {err:?}");
    }

    #[intent_test_macros::daemon_test]
    async fn script_output_returns_not_found_for_missing_id() {
        let h = harness().await;
        let err = h
            .services
            .script_output(h.ws.clone(), "nope".into(), None, None, None)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)), "got: {err:?}");
    }

    #[intent_test_macros::daemon_test]
    async fn script_run_returns_not_found_for_missing_id() {
        let h = harness().await;
        let err = h
            .services
            .script_run(h.ws.clone(), "nope".into(), None, None)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)), "got: {err:?}");
    }

    fn sized_params(
        name: String,
        cwd: Option<String>,
        category: Option<String>,
        env: Option<std::collections::BTreeMap<String, String>>,
    ) -> ScriptCreateParams {
        ScriptCreateParams {
            name,
            command: "echo sized".into(),
            mode: ScriptMode::Command,
            cwd,
            category,
            env,
            ..Default::default()
        }
    }

    fn env_of_bytes(total: usize) -> std::collections::BTreeMap<String, String> {
        // One key `K` plus a value filling the rest, counted in UTF-8 bytes.
        std::collections::BTreeMap::from([("K".to_string(), "v".repeat(total - 1))])
    }

    /// Each capped field one byte over its limit is refused with -32602
    /// naming the field and limit, and nothing is written.
    #[intent_test_macros::daemon_test]
    async fn script_create_refuses_each_oversized_field_and_writes_nothing() {
        let h = harness().await;
        let over = "a".repeat(SCRIPT_TEXT_FIELD_MAX_BYTES + 1);
        let cases = [
            ("name", sized_params(over.clone(), None, None, None)),
            (
                "cwd",
                sized_params("n".into(), Some(over.clone()), None, None),
            ),
            (
                "category",
                sized_params("n".into(), None, Some(over.clone()), None),
            ),
            (
                "env",
                sized_params(
                    "n".into(),
                    None,
                    None,
                    Some(env_of_bytes(SCRIPT_ENV_MAX_BYTES + 1)),
                ),
            ),
        ];
        for (field, params) in cases {
            let err = h
                .services
                .script_create(h.ws.clone(), params)
                .await
                .expect_err(field);
            let limit = if field == "env" {
                SCRIPT_ENV_MAX_BYTES
            } else {
                SCRIPT_TEXT_FIELD_MAX_BYTES
            };
            match &err {
                Error::InvalidParams(m) => {
                    assert!(m.contains(&format!("`{field}`")), "{field}: {m}");
                    assert!(m.contains(&format!("{limit} bytes")), "{field}: {m}");
                }
                other => panic!("{field}: expected InvalidParams, got {other:?}"),
            }
        }
        assert!(h
            .services
            .store()
            .list_all_scripts()
            .await
            .unwrap()
            .is_empty());
    }

    /// Exactly at each limit is accepted, and multi-byte text is counted in
    /// UTF-8 bytes rather than characters.
    #[intent_test_macros::daemon_test]
    async fn script_create_accepts_fields_at_the_limit_and_counts_utf8_bytes() {
        let h = harness().await;
        let at = "a".repeat(SCRIPT_TEXT_FIELD_MAX_BYTES);
        let id = create(
            &h,
            sized_params(
                at.clone(),
                Some(at.clone()),
                Some(at.clone()),
                Some(env_of_bytes(SCRIPT_ENV_MAX_BYTES)),
            ),
        )
        .await;
        let got = h.services.script_get(h.ws.clone(), id).await.expect("get");
        assert_eq!(
            got["name"].as_str().map(str::len),
            Some(SCRIPT_TEXT_FIELD_MAX_BYTES)
        );
        assert_eq!(
            got["cwd"].as_str().map(str::len),
            Some(SCRIPT_TEXT_FIELD_MAX_BYTES)
        );

        // `é` is two bytes: 2048 of them fit exactly, 2049 do not, even
        // though 2049 characters is far under 4096.
        let fits = "é".repeat(SCRIPT_TEXT_FIELD_MAX_BYTES / 2);
        create(&h, sized_params(fits, None, None, None)).await;
        let over = "é".repeat(SCRIPT_TEXT_FIELD_MAX_BYTES / 2 + 1);
        let err = h
            .services
            .script_create(h.ws.clone(), sized_params(over, None, None, None))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidParams(m) if m.contains("`name`")),
            "{err:?}"
        );
        let mut env = std::collections::BTreeMap::new();
        env.insert("K".to_string(), "é".repeat(SCRIPT_ENV_MAX_BYTES / 2));
        let err = h
            .services
            .script_create(
                h.ws.clone(),
                sized_params("n".into(), None, None, Some(env)),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::InvalidParams(m) if m.contains("`env`")),
            "{err:?}"
        );
    }

    /// A row saved before the caps existed is not rewritten: `script.get`
    /// and `script.list` still serve it as stored.
    #[intent_test_macros::daemon_test]
    async fn script_rows_over_the_new_caps_stay_readable() {
        let h = harness().await;
        let name = "n".repeat(SCRIPT_TEXT_FIELD_MAX_BYTES * 2);
        let env = env_of_bytes(SCRIPT_ENV_MAX_BYTES * 2);
        h.services
            .store()
            .upsert_script(&Script {
                purpose: intent_core::ScriptPurpose::Saved,
                archived_at: None,
                last_run: None,
                id: "legacy-over-cap".into(),
                workspace_id: h.ws.0.clone(),
                name: name.clone(),
                command: "echo legacy".into(),
                cwd: None,
                env: Some(env.clone()),
                mode: ScriptMode::Command,
                category: None,
                source: "user".into(),
                auto_start: Some(false),
                created_at: now_iso(),
                updated_at: None,
                remote_author: None,
                health_url: None,
                ready_pattern: None,
            })
            .await
            .unwrap();
        // A restart reloads stored rows into the registry `script.list` reads.
        h.services.hydrate_scripts().await.expect("hydrate");
        let got = h
            .services
            .script_get(h.ws.clone(), "legacy-over-cap".into())
            .await
            .expect("legacy row readable");
        assert_eq!(got["name"], name);
        assert_eq!(got["env"]["K"].as_str().map(str::len), Some(env["K"].len()));
        let listed = h.services.script_list(h.ws.clone()).await.expect("list");
        assert!(listed["scripts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["id"] == "legacy-over-cap"));
    }

    #[intent_test_macros::daemon_test]
    async fn script_create_preserves_explicit_script_id() {
        let h = harness().await;
        let id = create(
            &h,
            ScriptCreateParams {
                name: "named".into(),
                purpose: Some(intent_core::ScriptPurpose::Saved),
                command: "echo".into(),
                mode: ScriptMode::Command,
                script_id: Some("custom-id".into()),
                auto_start: Some(true),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(id, "custom-id");
        let listed = h.services.script_list(h.ws.clone()).await.expect("list");
        let entry = listed["scripts"]
            .as_array()
            .expect("scripts array")
            .iter()
            .find(|s| s["id"] == "custom-id")
            .expect("custom-id in list");
        assert_eq!(entry["autoStart"], true);
        assert_eq!(entry["source"], "user");
        assert_eq!(entry["runtime"]["status"], "idle");
    }

    #[intent_test_macros::daemon_test]
    async fn script_definition_mutations_emit_changed_events() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "dev", "pnpm dev", ScriptMode::Service).await;
        let created = await_script_change(&mut sub, "created").await;
        assert_eq!(created["workspaceId"], h.ws.as_str());
        assert_eq!(created["data"]["scriptId"], id);
        assert_eq!(
            created["data"]["script"],
            h.services.script_manager().list(&h.ws).await.unwrap()["scripts"][0]
        );
        assert_eq!(created["actor"]["id"], "system");
        assert!(created["timestamp"]
            .as_str()
            .is_some_and(|ts| !ts.is_empty()));

        create(
            &h,
            ScriptCreateParams {
                name: "dev".into(),
                command: "pnpm dev --host".into(),
                mode: ScriptMode::Service,
                script_id: Some(id.clone()),
                ..Default::default()
            },
        )
        .await;
        let updated = await_script_change(&mut sub, "updated").await;
        assert_eq!(updated["data"]["scriptId"], id);
        assert_eq!(
            updated["data"]["script"],
            h.services.script_manager().list(&h.ws).await.unwrap()["scripts"][0]
        );

        h.services
            .script_remove(h.ws.clone(), id.clone())
            .await
            .expect("remove");
        let removed = await_script_change(&mut sub, "removed").await;
        assert_eq!(removed["data"]["scriptId"], id);

        let durable = h
            .services
            .store()
            .query_events(&EventQuery {
                workspace_id: Some(h.ws.clone()),
                event_types: vec![SCRIPT_CHANGED.to_string()],
                ..Default::default()
            })
            .await
            .expect("query script changes");
        assert_eq!(durable.len(), 3, "one event per successful mutation");
        let mut actions: Vec<&str> = durable
            .iter()
            .filter_map(|event| event.data["action"].as_str())
            .collect();
        actions.sort_unstable();
        assert_eq!(actions, vec!["created", "removed", "updated"]);
    }

    #[intent_test_macros::daemon_test]
    async fn guest_roles_queued_script_operations_recheck_role_and_purpose_under_lock() {
        use intent_core::{Caller, HostRole, Principal, PrincipalId, WorkspaceRole};
        let h = harness().await;
        let guest = Principal {
            id: PrincipalId::new(),
            identity: None,
            github_user_id: None,
            login: Some("manager".into()),
            display_name: None,
            avatar_url: None,
            is_primary: false,
            created_at: now_iso(),
            updated_at: now_iso(),
        };
        h.services.store().upsert_principal(&guest).await.unwrap();
        h.services
            .store()
            .add_workspace_member(&h.ws, &guest.id, WorkspaceRole::Manager)
            .await
            .unwrap();
        for downgrade in [false, true] {
            for operation in ["start", "stop", "restart", "run", "get", "output", "status"] {
                h.services
                    .store()
                    .set_workspace_member_role(&h.ws, &guest.id, WorkspaceRole::Manager)
                    .await
                    .unwrap();
                let id = create_simple(&h, "saved", "true", ScriptMode::Command).await;
                let entered = Arc::new(tokio::sync::Notify::new());
                let mut services = h.services.clone();
                services.script_parks_mut_for_test().admission_wait = Some(entered.clone());
                let manager = services.script_manager();
                let lock = manager.locks.definition_lock(&id);
                let guard = lock.lock().await;
                let ws = h.ws.clone();
                let target = id.clone();
                let caller = Caller::Wire {
                    principal_id: guest.id.clone(),
                    host_role: HostRole::Guest,
                };
                let pending = tokio::spawn(intent_core::with_caller(caller, async move {
                    match operation {
                        "start" => services.script_start(ws, target).await,
                        "stop" => services.script_stop(ws, target).await,
                        "restart" => services.script_restart(ws, target).await,
                        "run" => services.script_run(ws, target, None, Some(1)).await,
                        "get" => services.script_get(ws, target).await,
                        "output" => services.script_output(ws, target, None, None, None).await,
                        "status" => services.script_status(ws, target).await,
                        _ => unreachable!(),
                    }
                }));
                tokio::time::timeout(LIVENESS, entered.notified())
                    .await
                    .expect("request reached admission lock");
                assert!(!pending.is_finished());
                if downgrade {
                    h.services
                        .store()
                        .set_workspace_member_role(&h.ws, &guest.id, WorkspaceRole::Collaborator)
                        .await
                        .unwrap();
                } else {
                    // Commit the replacement while holding the same writer lock
                    // as create_with_scope, after the request's public gate passed.
                    let mut replacement = h
                        .services
                        .store()
                        .get_script_in_workspace(&h.ws, &id)
                        .await
                        .unwrap()
                        .unwrap();
                    replacement.purpose = intent_core::ScriptPurpose::OneOff;
                    replacement.command = "private-command-must-not-execute".into();
                    h.services
                        .store()
                        .upsert_script(&replacement)
                        .await
                        .unwrap();
                    manager
                        .scripts
                        .lock()
                        .unwrap()
                        .get_mut(&(h.ws.clone(), id.clone()))
                        .unwrap()
                        .def = replacement;
                }
                drop(guard);
                let result = tokio::time::timeout(LIVENESS, pending)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(
                    matches!(result, Err(Error::Forbidden(_))),
                    "{operation}, downgrade={downgrade}: {result:?}"
                );
                assert!(h
                    .services
                    .store()
                    .latest_script_run(&h.ws, &id)
                    .await
                    .unwrap()
                    .is_none());
                let registry = manager.scripts.lock().unwrap();
                let entry = registry.get(&(h.ws.clone(), id)).unwrap();
                assert_eq!(entry.state.status, ScriptStatus::Idle);
                assert!(!entry.stopped_by_user);
                assert!(
                    entry.pty_id.is_none() && entry.run_id.is_none() && entry.supervisor.is_none()
                );
            }
        }
    }

    #[intent_test_macros::daemon_test]
    async fn guest_roles_saved_to_one_off_retires_only_the_old_projection() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "saved", "true", ScriptMode::Command).await;
        await_script_change(&mut sub, "created").await;
        create(
            &h,
            ScriptCreateParams {
                script_id: Some(id.clone()),
                name: "private".into(),
                command: "private-command".into(),
                mode: ScriptMode::Command,
                purpose: Some(intent_core::ScriptPurpose::OneOff),
                ..Default::default()
            },
        )
        .await;
        let removed = await_script_change(&mut sub, "guest-access-revoked").await;
        assert_eq!(
            removed["data"],
            json!({"workspaceId":h.ws,"scriptId":id,"action":"guest-access-revoked"})
        );
        let updated = await_script_change(&mut sub, "updated").await;
        assert_eq!(updated["data"]["script"]["purpose"], "oneOff");
        assert_eq!(updated["data"]["script"]["command"], "private-command");
        assert!(h
            .services
            .store()
            .get_script_in_workspace(&h.ws, &id)
            .await
            .unwrap()
            .is_some());
    }

    #[intent_test_macros::daemon_test]
    async fn script_create_empty_script_id_falls_back_to_uuid() {
        let h = harness().await;
        let id = create(
            &h,
            ScriptCreateParams {
                name: "n".into(),
                command: "echo".into(),
                mode: ScriptMode::Command,
                script_id: Some(String::new()),
                ..Default::default()
            },
        )
        .await;
        assert!(!id.is_empty());
        assert_eq!(id.split('-').count(), 5, "id should be a uuid: {id}");
    }

    #[intent_test_macros::daemon_test]
    async fn script_list_is_workspace_scoped() {
        let h = harness().await;
        let _a = create_simple(&h, "a", "echo a", ScriptMode::Command).await;
        let _b = create_simple(&h, "b", "echo b", ScriptMode::Command).await;
        let other_ws = WorkspaceId::new();
        h.services
            .store()
            .insert_workspace(&workspace(&other_ws, None))
            .await
            .expect("foreign ws");
        let _foreign = h
            .services
            .script_create(
                other_ws.clone(),
                ScriptCreateParams {
                    name: "foreign".into(),
                    command: "echo".into(),
                    mode: ScriptMode::Command,
                    ..Default::default()
                },
            )
            .await
            .expect("foreign create");
        let listed = h.services.script_list(h.ws.clone()).await.expect("list");
        let scripts = listed["scripts"].as_array().expect("scripts array");
        let mut names: Vec<&str> = scripts.iter().filter_map(|s| s["name"].as_str()).collect();
        names.sort_unstable();
        assert_eq!(names, vec!["a", "b"], "workspace-scoped");
    }

    #[intent_test_macros::daemon_test]
    async fn scripts_persist_across_service_restart() {
        let h = harness().await;
        let mut env = std::collections::BTreeMap::new();
        env.insert("PORT".to_string(), "3000".to_string());
        let id = create(
            &h,
            ScriptCreateParams {
                name: "dev".into(),
                command: "npm run dev".into(),
                mode: ScriptMode::Service,
                cwd: Some("web".into()),
                env: Some(env),
                category: Some("dev".into()),
                auto_start: Some(false),
                ..Default::default()
            },
        )
        .await;

        // Simulate a daemon restart: a fresh Services over the same store has
        // an empty registry until the boot-time hydration runs.
        let svc2 =
            crate::test_runtime::with_runtime(Services::new_isolated(h.services.store().clone()));
        let listed = svc2.script_list(h.ws.clone()).await.expect("list");
        assert!(
            listed["scripts"].as_array().expect("array").is_empty(),
            "registry starts empty pre-hydration"
        );
        assert_eq!(svc2.hydrate_scripts().await.expect("hydrate"), 1);
        let listed = svc2.script_list(h.ws.clone()).await.expect("list");
        let entry = &listed["scripts"].as_array().expect("array")[0];
        assert_eq!(entry["id"].as_str(), Some(id.as_str()));
        assert_eq!(entry["name"], "dev");
        assert_eq!(entry["command"], "npm run dev");
        assert_eq!(entry["cwd"], "web");
        assert_eq!(entry["env"]["PORT"], "3000");
        assert_eq!(entry["category"], "dev");
        assert_eq!(entry["autoStart"], false);
        assert_eq!(
            entry["runtime"]["status"], "idle",
            "runtime state starts fresh, never persisted"
        );
        assert!(
            entry["runtime"].get("previouslyRunning").is_none(),
            "never-started script hydrates without the marker: {entry}"
        );

        // Hydration is idempotent — already-registered ids are untouched.
        assert_eq!(svc2.hydrate_scripts().await.expect("re-hydrate"), 0);
    }

    /// An upsert that changes only `autoStart` keeps the live run: same
    /// process, marker kept, definition updated. Any other change still
    /// replaces the run.
    #[intent_test_macros::daemon_test]
    async fn autostart_only_upsert_keeps_running_service() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let params = ScriptCreateParams {
            name: "svc".into(),
            command: SERVICE_CMD.into(),
            mode: ScriptMode::Service,
            ..Default::default()
        };
        let id = create(&h, params.clone()).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let before = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .unwrap();

        let toggled = h
            .services
            .script_create(
                h.ws.clone(),
                ScriptCreateParams {
                    auto_start: Some(true),
                    script_id: Some(id.clone()),
                    ..params.clone()
                },
            )
            .await
            .expect("toggle");
        assert_eq!(toggled["autoStart"], true);
        let after = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .unwrap();
        assert_eq!(after["status"], "running", "run kept: {after}");
        assert_eq!(after["pid"], before["pid"], "same process: {after}");
        let listed = h.services.script_list(h.ws.clone()).await.unwrap();
        assert_eq!(listed["scripts"][0]["autoStart"], true, "{listed}");
        let store = h.services.store().clone();
        assert_eq!(
            store.list_was_running_script_ids().await.unwrap(),
            vec![(h.ws.to_string(), id.clone())],
            "boot restore marker kept"
        );
        assert_eq!(
            store
                .get_script_in_workspace(&h.ws, &id)
                .await
                .unwrap()
                .unwrap()
                .auto_start,
            Some(true),
            "persisted"
        );

        h.services
            .script_create(
                h.ws.clone(),
                ScriptCreateParams {
                    command: format!("{SERVICE_CMD} # edited"),
                    auto_start: Some(true),
                    script_id: Some(id.clone()),
                    ..params
                },
            )
            .await
            .expect("edit");
        let edited = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .unwrap();
        assert_eq!(
            edited["status"], "idle",
            "command edit replaces the run: {edited}"
        );
    }

    /// A boot start cancelled by a stop, toggle-off or archive that won the
    /// race must not admit a run: a later manual start still launches.
    #[intent_test_macros::daemon_test]
    async fn cancelled_boot_start_does_not_block_a_manual_start() {
        for cancel in ["stop", "toggle-off"] {
            let h = harness().await;
            let mut sub = subscribe(&h);
            let id = create(
                &h,
                ScriptCreateParams {
                    name: "svc".into(),
                    command: SERVICE_CMD.into(),
                    mode: ScriptMode::Service,
                    auto_start: Some(true),
                    ..Default::default()
                },
            )
            .await;
            let mgr = h.services.script_manager();
            {
                let mut scripts = mgr.scripts.lock().unwrap();
                let m = scripts.get_mut(&(h.ws.clone(), id.clone())).unwrap();
                if cancel == "stop" {
                    m.stopped_by_user = true;
                } else {
                    m.def.auto_start = Some(false);
                }
            }
            mgr.start_as(&h.ws, &id, StartKind::Restore, None)
                .await
                .unwrap();
            let idle = mgr.status(&h.ws, &id).unwrap();
            assert_eq!(
                idle["status"], "idle",
                "{cancel}: boot start skipped: {idle}"
            );
            h.services
                .script_start(h.ws.clone(), id.clone())
                .await
                .unwrap_or_else(|e| panic!("{cancel}: manual start refused: {e}"));
            await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
            h.services
                .script_stop(h.ws.clone(), id)
                .await
                .expect("cleanup");
        }
    }

    /// Boot restores services that were actually running;
    /// repeated hydration must not launch another supervisor or process.
    #[intent_test_macros::daemon_test]
    async fn hydrate_restores_running_autostart_service_once() {
        let mut h = harness().await;
        let mut sub = subscribe(&h);
        let id = create(
            &h,
            ScriptCreateParams {
                name: "auto-start".into(),
                command: SERVICE_CMD.into(),
                mode: ScriptMode::Service,
                auto_start: Some(true),
                ..Default::default()
            },
        )
        .await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        h.services.shutdown_pty_sessions().await;

        let park = script_park("script supervise");
        h.services =
            crate::test_runtime::with_runtime(Services::new_isolated(h.services.store().clone()))
                .with_event_bus(h.bus.clone())
                .with_script_supervise_park(park.clone());
        let mut sub = subscribe(&h);
        assert_eq!(h.services.hydrate_scripts().await.expect("hydrate"), 1);
        let starting = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .unwrap();
        assert_eq!(
            starting["status"], "starting",
            "restore accepted: {starting}"
        );
        park.wait_reached().await;
        assert_eq!(
            h.services
                .hydrate_scripts()
                .await
                .expect("rehydrate launching"),
            0
        );
        park.release();
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let running = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .unwrap();
        assert!(running["pid"].as_u64().is_some(), "real process: {running}");
        assert!(
            running.get("previouslyRunning").is_none(),
            "restored: {running}"
        );
        assert_eq!(
            h.services
                .hydrate_scripts()
                .await
                .expect("rehydrate running"),
            0
        );
        assert_eq!(
            h.services
                .script_status(h.ws.clone(), id.clone())
                .await
                .unwrap(),
            running
        );
        h.services
            .script_stop(h.ws.clone(), id)
            .await
            .expect("cleanup");
    }

    /// A shutdown after the launch eligibility check, but before its marker
    /// write completes, must preserve an interrupted restoration for next boot.
    /// An explicit stop still dismisses it, and a first launch that never became
    /// running must not acquire a recovery marker from the in-flight write.
    #[intent_test_macros::daemon_test]
    async fn hydrate_shutdown_during_marker_write_preserves_only_recovery() {
        use std::future::Future;

        for (restoring, user_stop, shutdown_first) in [
            (true, false, false),
            (true, true, false),
            (true, true, true),
            (false, false, false),
        ] {
            let mut h = harness().await;
            let id = create(
                &h,
                ScriptCreateParams {
                    name: "auto-start".into(),
                    command: SERVICE_CMD.into(),
                    mode: ScriptMode::Service,
                    ..Default::default()
                },
            )
            .await;
            let store = h.services.store().clone();
            store
                .set_script_was_running(h.ws.as_str(), &id, restoring)
                .await
                .unwrap();
            let park = script_park("script mark running");
            h.services = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()))
                .with_event_bus(h.bus.clone())
                .with_script_mark_running_park(park.clone());
            assert_eq!(h.services.hydrate_scripts().await.expect("hydrate"), 1);
            if !restoring {
                h.services
                    .script_start(h.ws.clone(), id.clone())
                    .await
                    .expect("first start");
            }
            park.wait_reached().await;
            let state = h
                .services
                .script_status(h.ws.clone(), id.clone())
                .await
                .unwrap();
            assert_eq!(state["status"], "starting", "{state}");

            let mut stop = Box::pin(async {
                if user_stop && !shutdown_first {
                    h.services
                        .script_stop(h.ws.clone(), id.clone())
                        .await
                        .expect("explicit stop");
                } else {
                    h.services.shutdown_pty_sessions().await;
                }
            });
            // Admit stop, then observe its flag before releasing the parked
            // supervisor. An owned admission task may set it after this poll.
            let first_poll =
                std::future::poll_fn(|cx| std::task::Poll::Ready(stop.as_mut().poll(cx))).await;
            assert!(first_poll.is_pending(), "stop waits for the supervisor");
            tokio::time::timeout(LIVENESS, async {
                loop {
                    if h.services
                        .script_manager()
                        .scripts
                        .lock()
                        .unwrap()
                        .get(&(h.ws.clone(), id.clone()))
                        .unwrap()
                        .stopped_by_user
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("stop admitted before supervisor release");
            if shutdown_first {
                // Shutdown already owns the supervisor handle. A later user
                // stop can dismiss the marker before its write resumes.
                h.services
                    .script_stop(h.ws.clone(), id.clone())
                    .await
                    .expect("explicit stop after shutdown started");
                assert!(store
                    .list_was_running_script_ids()
                    .await
                    .unwrap()
                    .is_empty());
            }
            park.release();
            tokio::time::timeout(LIVENESS, stop)
                .await
                .expect("stop settled");
            assert_eq!(h.services.pty().count(), 0, "racing PTY reaped");

            let should_restore = restoring && !user_stop;
            let expected_markers = if should_restore {
                vec![(h.ws.to_string(), id.clone())]
            } else {
                Vec::new()
            };
            assert_eq!(
                store.list_was_running_script_ids().await.unwrap(),
                expected_markers,
                "restoring={restoring}, user_stop={user_stop}, shutdown_first={shutdown_first}"
            );

            h.services = crate::test_runtime::with_runtime(Services::new_isolated(store))
                .with_event_bus(h.bus.clone());
            let mut sub = subscribe(&h);
            assert_eq!(h.services.hydrate_scripts().await.expect("next boot"), 1);
            if should_restore {
                await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
                h.services
                    .script_stop(h.ws.clone(), id.clone())
                    .await
                    .expect("cleanup restored service");
            } else {
                let state = h.services.script_status(h.ws.clone(), id).await.unwrap();
                assert_eq!(state["status"], "idle", "{state}");
                assert!(state.get("previouslyRunning").is_none(), "{state}");
                assert_eq!(h.services.pty().count(), 0, "next boot launched nothing");
            }
        }
    }

    /// `autoStart` means "run while the workspace is active": boot starts it
    /// even after a user stop. A plain service the user stopped stays idle,
    /// and an archived workspace starts nothing.
    #[intent_test_macros::daemon_test]
    async fn hydrate_starts_autostart_services_in_active_workspaces() {
        let mut h = harness().await;
        let mut sub = subscribe(&h);
        let mut ids = Vec::new();
        for (name, auto_start) in [("auto-start", Some(true)), ("plain", None)] {
            let id = create(
                &h,
                ScriptCreateParams {
                    name: name.into(),
                    command: SERVICE_CMD.into(),
                    mode: ScriptMode::Service,
                    auto_start,
                    ..Default::default()
                },
            )
            .await;
            h.services
                .script_start(h.ws.clone(), id.clone())
                .await
                .expect("start");
            await_state(&mut sub, LIVENESS, |v| {
                v["data"]["scriptId"] == id.as_str() && v["data"]["status"] == "running"
            })
            .await;
            h.services
                .script_stop(h.ws.clone(), id.clone())
                .await
                .expect("user stop");
            ids.push(id);
        }
        let (auto_id, plain_id) = (ids[0].clone(), ids[1].clone());
        h.services.shutdown_pty_sessions().await;
        let store = h.services.store().clone();
        assert!(store
            .list_was_running_script_ids()
            .await
            .unwrap()
            .is_empty());

        h.services = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()));
        assert_eq!(h.services.hydrate_scripts().await.expect("hydrate"), 2);
        let auto = h
            .services
            .script_status(h.ws.clone(), auto_id.clone())
            .await
            .unwrap();
        assert!(
            auto["status"] == "starting" || auto["status"] == "running",
            "autoStart starts at boot: {auto}"
        );
        let plain = h
            .services
            .script_status(h.ws.clone(), plain_id.clone())
            .await
            .unwrap();
        assert_eq!(plain["status"], "idle", "user stop respected: {plain}");
        assert!(plain.get("previouslyRunning").is_none(), "{plain}");
        h.services
            .script_stop(h.ws.clone(), auto_id.clone())
            .await
            .expect("stop autoStart");
        h.services.shutdown_pty_sessions().await;

        store
            .archive_workspace_detaching_guests(&h.ws, &now_iso())
            .await
            .expect("archive");
        h.services = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()));
        assert_eq!(h.services.hydrate_scripts().await.expect("hydrate"), 2);
        let auto = h
            .services
            .script_status(h.ws.clone(), auto_id)
            .await
            .unwrap();
        assert_eq!(auto["status"], "idle", "archived workspace: {auto}");
        assert!(
            h.services.pty().list_scope(h.ws.as_str()).is_empty(),
            "no process launched in an archived workspace"
        );
    }

    /// The restore does not need `autoStart`; a failed one keeps the marker.
    #[intent_test_macros::daemon_test]
    async fn hydrate_restore_failure_preserves_idle_marker() {
        // Exercise both cwd validation and PTY spawn failure, before a process runs.
        for spawn_failure in [false, true] {
            let mut h = harness_with_worktree(true).await;
            let id = seed_legacy_script(
                &h,
                ScriptCreateParams {
                    name: "svc".into(),
                    command: SERVICE_CMD.into(),
                    mode: ScriptMode::Service,
                    cwd: (!spawn_failure).then(|| "../escape".into()),
                    ..Default::default()
                },
            )
            .await;
            let store = h.services.store().clone();
            store
                .set_script_was_running(h.ws.as_str(), &id, true)
                .await
                .unwrap();
            h.services = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()))
                .with_event_bus(h.bus.clone());
            if spawn_failure {
                h.services.pty().kill_all_sync();
            }
            let mut sub = subscribe(&h);
            assert_eq!(h.services.hydrate_scripts().await.expect("hydrate"), 1);
            await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "idle").await;
            let state = h
                .services
                .script_status(h.ws.clone(), id.clone())
                .await
                .unwrap();
            assert_eq!(state["status"], "idle", "failed restore: {state}");
            assert_eq!(state["previouslyRunning"], true, "retry available: {state}");
            assert!(
                state.get("pid").is_none() && state.get("exitCode").is_none(),
                "no process ran: {state}"
            );
            assert_eq!(
                store.list_was_running_script_ids().await.unwrap(),
                vec![(h.ws.to_string(), id)]
            );
            assert_eq!(
                h.services
                    .hydrate_scripts()
                    .await
                    .expect("rehydrate failed"),
                0
            );
        }
    }

    /// Regression (monorepo#4952): the `was_running` marker must be durable
    /// before `script.status` can report `running`. Park `mark_running` in
    /// front of the marker write: while parked the status is not `running`
    /// and the marker is unset; once released both flip, and a fresh
    /// `Services` over the same store (a simulated daemon death right after a
    /// client observed `running`) restores the service.
    #[intent_test_macros::daemon_test]
    async fn was_running_marker_is_durable_before_status_reports_running() {
        let h = harness().await;
        let park = script_park("script mark running");
        let services = h
            .services
            .clone()
            .with_script_mark_running_park(park.clone());
        let store = services.store().clone();
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        park.wait_reached().await;

        let st = services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_ne!(
            st["status"], "running",
            "status flips only after the marker is durable: {st}"
        );
        assert!(
            store
                .list_was_running_script_ids()
                .await
                .expect("list")
                .is_empty(),
            "marker not written yet"
        );

        park.release();
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let st = services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "running");
        assert_eq!(
            store.list_was_running_script_ids().await.expect("list"),
            vec![(h.ws.as_str().to_string(), id.clone())],
            "marker durable once running is observable"
        );

        let svc2 = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()));
        assert_eq!(svc2.hydrate_scripts().await.expect("hydrate"), 1);
        let st = svc2
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert!(
            st["status"] == "starting" || st["status"] == "running",
            "marker restored the service: {st}"
        );

        svc2.script_stop(h.ws.clone(), id.clone())
            .await
            .expect("stop restored");
        services.script_stop(h.ws.clone(), id).await.expect("stop");
    }

    /// `script.stop` on a hydrated non-running script that carries the marker
    /// is the FE dismiss affordance: it returns ok, drops `previouslyRunning`
    /// from the runtime state, publishes the cleared state as `script:state`,
    /// and durably clears the persisted marker.
    #[intent_test_macros::daemon_test]
    async fn script_stop_dismisses_previously_running_marker() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;

        let store = h.services.store().clone();
        let bus2 = EventBus::new(store.clone());
        let svc2 = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()))
            .with_event_bus(bus2.clone());
        let mut sub2 = bus2.subscribe(SubscriptionFilter {
            event_types: vec!["script:*".to_string()],
            workspace_id: Some(h.ws.0.clone()),
            ..Default::default()
        });
        // Refuse the boot restore so the script stays idle with its marker.
        svc2.pty().kill_all_sync();
        assert_eq!(svc2.hydrate_scripts().await.expect("hydrate"), 1);
        await_state(&mut sub2, LIVENESS, |v| {
            v["data"]["status"] == "idle" && v["data"]["previouslyRunning"] == true
        })
        .await;

        // Dismiss: stop the hydrated (idle, not running) script.
        let v = svc2
            .script_stop(h.ws.clone(), id.clone())
            .await
            .expect("stop is ok, not an error");
        assert_eq!(v["ok"], true);

        // Dismiss broadcasts the cleared state so other subscribers don't
        // retain a stale `previouslyRunning: true`.
        let ev = await_state(&mut sub2, LIVENESS, |v| {
            v["data"]["scriptId"] == id.as_str()
        })
        .await;
        assert_eq!(ev["data"]["status"], "idle");
        assert!(
            ev["data"].get("previouslyRunning").is_none(),
            "dismiss event carries no marker: {ev}"
        );
        let st = svc2
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "idle");
        assert!(
            st.get("previouslyRunning").is_none(),
            "dismiss drops the runtime marker: {st}"
        );
        assert!(
            store
                .list_was_running_script_ids()
                .await
                .expect("list")
                .is_empty(),
            "dismiss durably clears the persisted marker"
        );

        // Teardown: reap the still-running PTY owned by the first instance.
        h.services
            .script_stop(h.ws.clone(), id)
            .await
            .expect("teardown stop");
    }

    /// Command-mode scripts set the was-running marker while running (so a
    /// daemon death mid-run is detectable on the next boot) and clear it on
    /// exit, exactly like services.
    #[intent_test_macros::daemon_test]
    async fn command_mode_marker_set_while_running_cleared_on_exit() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "cmd", "echo done", ScriptMode::Command).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let store = h.services.store().clone();
        // `mark_running` persists strictly before emitting `running`, so
        // observing the event proves the write happened.
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        assert_eq!(
            store.list_was_running_script_ids().await.expect("list"),
            vec![(h.ws.as_str().to_string(), id.clone())],
            "marker set while a command runs"
        );
        // `mark_exited` clears the marker strictly before emitting `exited`.
        let ev = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
        assert_eq!(ev["data"]["exitCode"], 0, "real code recorded: {ev}");
        assert!(
            store
                .list_was_running_script_ids()
                .await
                .expect("list")
                .is_empty(),
            "no marker after a command exits"
        );
    }

    /// A command-mode script running when the daemon dies hydrates as a
    /// terminal `exited` with the `-1` sentinel and a `lost` error — never as
    /// a stale `idle`/`running` that a `status === "exited"` watcher would
    /// wait on forever (intent-hq/intent#4858 hook template). The
    /// `previouslyRunning` restore affordance stays service-only; the reading
    /// is stable across repeated restarts and cleared by the next
    /// start/stop.
    #[intent_test_macros::daemon_test]
    async fn command_running_at_daemon_death_hydrates_exited_lost() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create(
            &h,
            ScriptCreateParams {
                name: "cmd".into(),
                purpose: Some(intent_core::ScriptPurpose::Saved),
                command: SERVICE_CMD.into(),
                mode: ScriptMode::Command,
                auto_start: Some(true),
                ..Default::default()
            },
        )
        .await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let store = h.services.store().clone();

        let lost = |st: &Value| {
            assert_eq!(st["status"], "exited", "lost run is terminal: {st}");
            assert_eq!(st["exitCode"], EXIT_CODE_UNOBSERVABLE, "sentinel: {st}");
            assert_eq!(st["error"], LOST_AT_DAEMON_STOP_ERROR, "cause named: {st}");
            assert!(
                st.get("previouslyRunning").is_none(),
                "restore affordance is service-only: {st}"
            );
        };

        // Simulate a daemon death (no stop ran).
        let svc2 = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()));
        assert_eq!(svc2.hydrate_scripts().await.expect("hydrate"), 1);
        lost(
            &svc2
                .script_status(h.ws.clone(), id.clone())
                .await
                .expect("status"),
        );
        let listed = svc2.script_list(h.ws.clone()).await.expect("list");
        lost(&listed["scripts"][0]["runtime"]);

        // Stable across another restart: the marker is untouched until the
        // script is started or stopped.
        let svc3 = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()));
        assert_eq!(svc3.hydrate_scripts().await.expect("hydrate"), 1);
        lost(
            &svc3
                .script_status(h.ws.clone(), id.clone())
                .await
                .expect("status"),
        );

        // `script.stop` on the lost row is the dismiss: ok, the sentinel
        // reading is dropped, and the marker is durably cleared.
        let bus3 = EventBus::new(store.clone());
        let svc3 = svc3.with_event_bus(bus3.clone());
        let mut sub3 = bus3.subscribe(SubscriptionFilter {
            event_types: vec!["script:*".to_string()],
            workspace_id: Some(h.ws.0.clone()),
            ..Default::default()
        });
        let v = svc3
            .script_stop(h.ws.clone(), id.clone())
            .await
            .expect("stop is ok, not an error");
        assert_eq!(v["ok"], true);
        let ev = await_state(&mut sub3, LIVENESS, |v| {
            v["data"]["scriptId"] == id.as_str()
        })
        .await;
        assert_eq!(ev["data"]["status"], "idle", "dismiss publishes idle: {ev}");
        assert!(
            ev["data"].get("exitCode").is_none() && ev["data"].get("error").is_none(),
            "dismiss drops the sentinel reading: {ev}"
        );
        assert!(
            store
                .list_was_running_script_ids()
                .await
                .expect("list")
                .is_empty(),
            "dismiss durably clears the marker"
        );
        let svc4 = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()));
        assert_eq!(svc4.hydrate_scripts().await.expect("hydrate"), 1);
        let st = svc4
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(
            st["status"], "idle",
            "post-dismiss hydration is plain idle: {st}"
        );
        assert!(
            st.get("exitCode").is_none() && st.get("error").is_none(),
            "no sentinel after dismiss: {st}"
        );

        // A start from the lost reading clears it too (the new run owns the
        // state) and re-sets the marker for its own lifetime.
        h.services
            .script_stop(h.ws.clone(), id.clone())
            .await
            .expect("teardown stop of the original run");
        let store2 = h.services.store().clone();
        let svc5 = crate::test_runtime::with_runtime(Services::new_isolated(store2.clone()));
        store2
            .set_script_was_running(h.ws.as_str(), &id, true)
            .await
            .expect("re-arm marker");
        assert_eq!(svc5.hydrate_scripts().await.expect("hydrate"), 1);
        lost(
            &svc5
                .script_status(h.ws.clone(), id.clone())
                .await
                .expect("status"),
        );
        let bus5 = EventBus::new(store2.clone());
        let svc5 = svc5.with_event_bus(bus5.clone());
        let mut sub5 = bus5.subscribe(SubscriptionFilter {
            event_types: vec!["script:*".to_string()],
            workspace_id: Some(h.ws.0.clone()),
            ..Default::default()
        });
        svc5.script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let ev = await_state(&mut sub5, LIVENESS, |v| v["data"]["status"] == "running").await;
        assert!(
            ev["data"].get("exitCode").is_none() && ev["data"].get("error").is_none(),
            "start clears the lost reading: {ev}"
        );
        assert_eq!(
            store2.list_was_running_script_ids().await.expect("list"),
            vec![(h.ws.as_str().to_string(), id.clone())],
            "the new run re-sets the marker"
        );
        svc5.script_stop(h.ws.clone(), id).await.expect("stop");
        assert!(
            store2
                .list_was_running_script_ids()
                .await
                .expect("list")
                .is_empty(),
            "stop of the new run clears the marker"
        );
    }

    /// A hydrated lost command whose retry fails to launch (its cwd is
    /// unavailable at the retry — here rejected by `resolve_cwd`, the
    /// synchronous launch failure that lands in `fail()`; a merely vanished
    /// directory is not a spawn failure, the PTY layer falls back to `$HOME`)
    /// must not keep the stale `was_running` marker: the failure supersedes
    /// the lost reading and the next boot hydrates a plain `idle`, not
    /// another daemon-loss report for a run that already settled.
    #[intent_test_macros::daemon_test]
    async fn failed_relaunch_of_lost_command_clears_marker() {
        let h = harness_with_worktree(true).await;
        let id = hydrate_legacy_script(
            &h,
            ScriptCreateParams {
                name: "cmd".into(),
                command: "echo never".into(),
                mode: ScriptMode::Command,
                cwd: Some("../escape".into()),
                ..Default::default()
            },
        )
        .await;
        let store = h.services.store().clone();

        // The daemon died mid-run: the marker is still set on the next boot.
        store
            .set_script_was_running(h.ws.as_str(), &id, true)
            .await
            .expect("arm marker");
        let bus2 = EventBus::new(store.clone());
        let svc2 = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()))
            .with_event_bus(bus2.clone());
        let mut sub2 = bus2.subscribe(SubscriptionFilter {
            event_types: vec!["script:*".to_string()],
            workspace_id: Some(h.ws.0.clone()),
            ..Default::default()
        });
        assert_eq!(svc2.hydrate_scripts().await.expect("hydrate"), 1);
        let st = svc2
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(
            st["error"], LOST_AT_DAEMON_STOP_ERROR,
            "hydrated lost: {st}"
        );

        // The retry fails in the launch path before any process runs.
        svc2.script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let ev = await_state(&mut sub2, LIVENESS, |v| v["data"]["status"] == "exited").await;
        assert_eq!(ev["data"]["exitCode"], EXIT_CODE_UNOBSERVABLE, "{ev}");
        assert_ne!(
            ev["data"]["error"], LOST_AT_DAEMON_STOP_ERROR,
            "the launch failure, not the lost reading, is the error: {ev}"
        );
        assert!(
            store
                .list_was_running_script_ids()
                .await
                .expect("list")
                .is_empty(),
            "a failed relaunch durably clears the lost marker"
        );

        // Archived commands are loaded only on known-ID access after boot.
        let svc3 = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()));
        assert_eq!(svc3.hydrate_scripts().await.expect("hydrate"), 0);
        assert!(svc3.script_list(h.ws.clone()).await.unwrap()["scripts"]
            .as_array()
            .unwrap()
            .is_empty());
        let st = svc3.script_status(h.ws.clone(), id).await.expect("status");
        assert_eq!(st["status"], "exited", "post-failure selected status: {st}");
        assert_ne!(st["error"], LOST_AT_DAEMON_STOP_ERROR);
        assert!(
            st.get("previouslyRunning").is_none(),
            "no recovery marker survives: {st}"
        );
    }

    /// A service whose relaunch fails keeps its hydrated `previouslyRunning`
    /// marker exactly as before: the restore affordance is only consumed by
    /// a successful `mark_running` or a dismiss, never by a launch failure.
    #[intent_test_macros::daemon_test]
    async fn failed_relaunch_of_marked_service_keeps_marker() {
        let h = harness_with_worktree(true).await;
        let id = hydrate_legacy_script(
            &h,
            ScriptCreateParams {
                name: "svc".into(),
                command: SERVICE_CMD.into(),
                mode: ScriptMode::Service,
                cwd: Some("../escape".into()),
                ..Default::default()
            },
        )
        .await;
        let store = h.services.store().clone();
        store
            .set_script_was_running(h.ws.as_str(), &id, true)
            .await
            .expect("arm marker");
        let bus2 = EventBus::new(store.clone());
        let svc2 = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()))
            .with_event_bus(bus2.clone());
        let mut sub2 = bus2.subscribe(SubscriptionFilter {
            event_types: vec!["script:*".to_string()],
            workspace_id: Some(h.ws.0.clone()),
            ..Default::default()
        });
        assert_eq!(svc2.hydrate_scripts().await.expect("hydrate"), 1);
        await_state(&mut sub2, LIVENESS, |v| {
            v["data"]["status"] == "idle" && v["data"]["previouslyRunning"] == true
        })
        .await;
        svc2.script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        await_state(&mut sub2, LIVENESS, |v| v["data"]["status"] == "exited").await;
        assert_eq!(
            store.list_was_running_script_ids().await.expect("list"),
            vec![(h.ws.as_str().to_string(), id.clone())],
            "service semantics unchanged: the marker survives a launch failure"
        );
        let bus3 = EventBus::new(store.clone());
        let svc3 = crate::test_runtime::with_runtime(Services::new_isolated(store.clone()))
            .with_event_bus(bus3.clone());
        let mut sub3 = bus3.subscribe(SubscriptionFilter {
            event_types: vec!["script:*".to_string()],
            workspace_id: Some(h.ws.0.clone()),
            ..Default::default()
        });
        assert_eq!(svc3.hydrate_scripts().await.expect("hydrate"), 1);
        await_state(&mut sub3, LIVENESS, |v| v["data"]["status"] == "idle").await;
        let st = svc3.script_status(h.ws.clone(), id).await.expect("status");
        assert_eq!(st["status"], "idle", "{st}");
        assert_eq!(st["previouslyRunning"], true, "{st}");
    }

    /// One exit-code contract for both surfaces: the mapping behind the
    /// runtime state and the `script.run` result reports the real code only
    /// when the host observed it, and the `-1` sentinel otherwise — an
    /// unobserved `PtyExit` never leaks its placeholder code.
    #[test]
    fn terminal_exit_code_maps_unobserved_to_sentinel() {
        let observed = PtyExit {
            exit_code: 3,
            success: false,
            observed: true,
            memory_limit: false,
        };
        assert_eq!(terminal_exit_code(Some(&observed)), 3);
        let unobserved = PtyExit::unobservable();
        assert_ne!(
            i64::from(unobserved.exit_code),
            EXIT_CODE_UNOBSERVABLE,
            "the placeholder is distinct, so the mapping is observable"
        );
        assert_eq!(
            terminal_exit_code(Some(&unobserved)),
            EXIT_CODE_UNOBSERVABLE
        );
        assert_eq!(terminal_exit_code(None), EXIT_CODE_UNOBSERVABLE);
    }

    /// `script.run`'s result `exitCode` follows the same rule as the runtime
    /// state: when the child is reaped out of band so the host cannot read
    /// its status, both surfaces report `-1` — never the host's placeholder
    /// code — and they always agree.
    #[cfg(unix)]
    #[intent_test_macros::daemon_test]
    async fn script_run_result_exit_code_matches_runtime_state_when_unobserved() {
        use nix::sys::signal::{kill, Signal};
        use nix::sys::wait::waitpid;
        use nix::unistd::Pid;

        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "cmd", SERVICE_CMD, ScriptMode::Command).await;
        let services = h.services.clone();
        let ws = h.ws.clone();
        let sid = id.clone();
        let run =
            intent_core::spawn_daemon(
                async move { services.script_run(ws, sid, None, None).await },
            );
        let ev = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let pid = Pid::from_raw(
            i32::try_from(
                ev["data"]["pid"]
                    .as_u64()
                    .expect("running state carries the pid"),
            )
            .expect("pid fits"),
        );

        let reaper = std::thread::spawn(move || waitpid(pid, None));
        tokio::time::sleep(Duration::from_millis(100)).await;
        kill(pid, Signal::SIGKILL).expect("kill script child");
        let reaped_by_test = reaper.join().expect("reaper thread").is_ok();

        let out = run.await.expect("run task").expect("run");
        let st = h
            .services
            .script_status(h.ws.clone(), id)
            .await
            .expect("status");
        assert_eq!(st["status"], "exited", "{st}");
        assert!(
            out["exitCode"].is_i64(),
            "run result always carries a code: {out}"
        );
        assert_eq!(
            out["exitCode"], st["exitCode"],
            "one contract, both surfaces: run={out} status={st}"
        );
        if reaped_by_test {
            assert_eq!(out["exitCode"], EXIT_CODE_UNOBSERVABLE, "{out}");
        } else {
            assert_ne!(
                out["exitCode"], EXIT_CODE_UNOBSERVABLE,
                "host read it: {out}"
            );
        }
    }

    /// `mark_exited` without an observable status (the host never yielded a
    /// `PtyExit`) still writes a terminal reading: `exited`, `exitCode: -1`,
    /// and an `error` naming the cause — never `exited` with no code.
    #[intent_test_macros::daemon_test]
    async fn mark_exited_without_exit_writes_unobservable_sentinel() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "cmd", "echo never", ScriptMode::Command).await;
        let mgr = h.services.script_manager();
        let generation = mgr
            .scripts
            .lock()
            .unwrap()
            .get(&(h.ws.clone(), id.clone()))
            .expect("registered")
            .generation;
        assert!(
            mgr.mark_exited(&h.ws, &id, generation, None, false)
                .await
                .is_some(),
            "same-generation entry is written"
        );
        let ev = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
        assert_eq!(ev["data"]["exitCode"], EXIT_CODE_UNOBSERVABLE, "{ev}");
        assert_eq!(ev["data"]["error"], EXIT_UNOBSERVABLE_ERROR, "{ev}");
        let st = h
            .services
            .script_status(h.ws.clone(), id)
            .await
            .expect("status");
        assert_eq!(st["status"], "exited");
        assert_eq!(st["exitCode"], EXIT_CODE_UNOBSERVABLE, "{st}");
        assert_eq!(st["error"], EXIT_UNOBSERVABLE_ERROR, "{st}");
    }

    /// A script child that dies and is reaped out of band (its `waitpid`
    /// status consumed by someone other than the PTY host) must still settle
    /// as `exited` within the poll interval — with the `-1` sentinel when the
    /// host could not read the status — instead of sitting `running` until
    /// the daemon dies. The out-of-band reap races the host's own exit
    /// polls; whichever wins, the run terminates and the reading matches what
    /// was observable.
    #[cfg(unix)]
    #[intent_test_macros::daemon_test]
    async fn child_reaped_out_of_band_settles_exited_with_sentinel() {
        use nix::sys::signal::{kill, Signal};
        use nix::sys::wait::waitpid;
        use nix::unistd::Pid;

        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "cmd", SERVICE_CMD, ScriptMode::Command).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let ev = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let pid = Pid::from_raw(
            i32::try_from(
                ev["data"]["pid"]
                    .as_u64()
                    .expect("running state carries the pid"),
            )
            .expect("pid fits"),
        );

        // Block in `waitpid` before the kill so the reap is ours when the
        // child dies; the host's pollers then see ECHILD.
        let reaper = std::thread::spawn(move || waitpid(pid, None));
        tokio::time::sleep(Duration::from_millis(100)).await;
        kill(pid, Signal::SIGKILL).expect("kill script child");
        let reaped_by_test = reaper.join().expect("reaper thread").is_ok();

        let ev = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
        let st = h
            .services
            .script_status(h.ws.clone(), id)
            .await
            .expect("status");
        assert_eq!(st["status"], "exited", "{st}");
        for v in [&ev["data"], &st] {
            assert!(v["exitCode"].is_i64(), "exited always carries a code: {v}");
            if reaped_by_test {
                assert_eq!(v["exitCode"], EXIT_CODE_UNOBSERVABLE, "{v}");
                assert_eq!(v["error"], EXIT_UNOBSERVABLE_ERROR, "{v}");
            } else {
                assert_ne!(v["exitCode"], EXIT_CODE_UNOBSERVABLE, "host read it: {v}");
                assert!(v.get("error").is_none(), "no sentinel error: {v}");
            }
        }
    }

    /// A service's natural exit durably clears the marker (the process is
    /// gone; a daemon death from here on must not resurrect the tab).
    #[intent_test_macros::daemon_test]
    async fn service_natural_exit_clears_was_running_marker() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        // Exits immediately: under the production too-fast floor the exit is
        // final (no auto-restart re-setting the marker).
        let id = create_simple(&h, "svc", "true", ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let store = h.services.store().clone();
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        assert_eq!(
            store.list_was_running_script_ids().await.expect("list"),
            vec![(h.ws.as_str().to_string(), id.clone())],
            "service start sets the marker"
        );
        // `mark_exited` clears the marker strictly before emitting `exited`.
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
        assert!(
            store
                .list_was_running_script_ids()
                .await
                .expect("list")
                .is_empty(),
            "natural exit clears the marker"
        );
    }

    #[intent_test_macros::daemon_test]
    async fn script_remove_unpersists_definition() {
        let h = harness().await;
        let id = create_simple(&h, "gone", "echo bye", ScriptMode::Command).await;
        h.services
            .script_remove(h.ws.clone(), id)
            .await
            .expect("remove");

        let svc2 =
            crate::test_runtime::with_runtime(Services::new_isolated(h.services.store().clone()));
        assert_eq!(
            svc2.hydrate_scripts().await.expect("hydrate"),
            0,
            "removed script is unpersisted"
        );
    }

    #[intent_test_macros::daemon_test]
    async fn scoped_script_upsert_refuses_scope_race_without_stopping_running_predecessor() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "Original", SERVICE_CMD, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .unwrap();
        let running = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let pid = running["data"]["pid"].clone();

        // Model another request claiming the durable id after the service's
        // preflight. Invoke the scoped manager directly to test its final fence.
        let mut claimed = h
            .services
            .store()
            .list_all_scripts()
            .await
            .unwrap()
            .remove(0);
        claimed.workspace_id = WorkspaceId::chief().to_string();
        h.services.store().upsert_script(&claimed).await.unwrap();
        let result = h
            .services
            .script_manager()
            .create_in_workspace(
                h.ws.clone(),
                ScriptCreateParams {
                    name: "Replacement".into(),
                    command: "echo replacement".into(),
                    script_id: Some(id.clone()),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, Err(Error::NotFound(_))), "{result:?}");
        let removed = h
            .services
            .script_manager()
            .remove_in_workspace(&h.ws, &id)
            .await;
        assert!(matches!(removed, Err(Error::NotFound(_))), "{removed:?}");
        let state = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .unwrap();
        assert_eq!(state["status"], "running");
        assert_eq!(state["pid"], pid);
        assert_eq!(
            h.services.store().script_workspace(&id).await.unwrap(),
            Some(WorkspaceId::chief())
        );
        h.services.script_stop(h.ws.clone(), id).await.unwrap();
    }

    /// Regression: `script.create` upserting an id whose script is running
    /// must stop the old supervisor/PTY (no orphaned process), preserve the
    /// original `createdAt`/`source`, stamp `updatedAt`, and reset the
    /// runtime state to idle.
    #[intent_test_macros::daemon_test]
    async fn script_create_upsert_stops_running_predecessor() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create(
            &h,
            ScriptCreateParams {
                name: "svc".into(),
                command: SERVICE_CMD.into(),
                mode: ScriptMode::Service,
                script_id: Some("upsert-1".into()),
                ..Default::default()
            },
        )
        .await;
        let listed = h.services.script_list(h.ws.clone()).await.expect("list");
        let created_at = listed["scripts"][0]["createdAt"]
            .as_str()
            .expect("createdAt")
            .to_string();

        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let running = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let pid = running["data"]["pid"].as_i64().expect("pid");

        // Upsert the same id with a new command while the old one runs.
        let v = create(
            &h,
            ScriptCreateParams {
                name: "svc renamed".into(),
                command: "echo hi".into(),
                mode: ScriptMode::Command,
                script_id: Some(id.clone()),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(v, id, "upsert keeps the id");

        let listed = h.services.script_list(h.ws.clone()).await.expect("list");
        let scripts = listed["scripts"].as_array().expect("array");
        assert_eq!(scripts.len(), 1, "no duplicate entry");
        let entry = &scripts[0];
        assert_eq!(entry["name"], "svc renamed");
        assert_eq!(entry["command"], "echo hi");
        assert_eq!(entry["createdAt"].as_str(), Some(created_at.as_str()));
        assert!(entry["updatedAt"].is_string(), "updatedAt stamped");
        assert_eq!(entry["source"], "user", "source preserved");
        assert_eq!(entry["runtime"]["status"], "idle", "runtime reset");

        // The replaced PTY process must die — no orphan (kill -0 fails).
        let deadline = tokio::time::Instant::now() + LIVENESS;
        loop {
            let alive = std::process::Command::new("kill")
                .args(["-0", &pid.to_string()])
                .stderr(std::process::Stdio::null())
                .status()
                .expect("run kill -0")
                .success();
            if !alive {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "old script process {pid} is still alive after upsert"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[intent_test_macros::daemon_test]
    async fn script_start_is_noop_when_already_running() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        // Second start while already running is a no-op (returns Ok, no extra `running` event).
        let v = h
            .services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("noop start");
        assert_eq!(v["ok"], true);
        assert_eq!(v["scriptId"], id);
        // Drain a short window — there must be no SECOND `running` state transition.
        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_millis(300));
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, sub.recv()).await {
                Err(_) | Ok(None) => break,
                Ok(Some(batch)) => {
                    for ev in &batch {
                        let v = serde_json::to_value(ev).expect("serialize");
                        assert!(
                            !(v["type"] == "script:state" && v["data"]["status"] == "running"),
                            "redundant start re-emitted `running`: {v}"
                        );
                    }
                }
            }
        }
        h.services
            .script_stop(h.ws.clone(), id)
            .await
            .expect("stop");
    }

    /// Regression for intent-hq/intent#4858: a `script.status` read issued
    /// right after `script.start` replies — with no intervening yield, so the
    /// supervisor task has not run yet on the current-thread runtime — must
    /// never report the pre-launch `idle` (pre-fix, the status only left
    /// `idle` at the supervisor's `mark_running`).
    #[intent_test_macros::daemon_test]
    async fn script_start_replies_only_after_status_leaves_idle() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let st = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_ne!(st["status"], "idle", "status after start: {st}");
        assert!(
            st["status"] == "starting" || st["status"] == "running",
            "status after start: {st}"
        );
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        h.services
            .script_stop(h.ws.clone(), id)
            .await
            .expect("stop");
    }

    /// The launch window reports `starting` (intent-hq/intent#4858): the
    /// status flips synchronously in `start()` and holds until the spawn's
    /// `mark_running`. The supervise park holds the respawn pre-`mark_running`
    /// so the window is open deterministically; `starting` precedes `running`
    /// on the bus, and a second `start` inside the window is a no-op (no
    /// second `starting`, no second supervisor).
    #[intent_test_macros::daemon_test]
    async fn script_start_launch_window_reports_starting() {
        let h = harness().await;
        let park = script_park("script supervise");
        let services = h.services.clone().with_script_supervise_park(park.clone());
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let st = services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "starting", "status after start: {st}");
        assert!(st["pid"].is_null(), "no pid before the spawn: {st}");
        let ev = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] != "idle").await;
        assert_eq!(ev["data"]["status"], "starting", "first transition: {ev}");
        park.wait_reached().await;
        let st = services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "starting", "parked pre-mark_running: {st}");
        let v = services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("second start");
        assert_eq!(v["ok"], true);
        park.release();
        let ev = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] != "starting").await;
        assert_eq!(
            ev["data"]["status"], "running",
            "no second `starting` from the redundant start: {ev}"
        );
        services.script_stop(h.ws.clone(), id).await.expect("stop");
    }

    /// A synchronous launch failure (here a cwd escaping the workspace root,
    /// rejected by `resolve_cwd` before any spawn) surfaces through the
    /// status as `exited` + `error` — never as a stale `idle`
    /// (intent-hq/intent#4858).
    #[intent_test_macros::daemon_test]
    async fn script_start_spawn_failure_surfaces_exited_not_idle() {
        let h = harness_with_worktree(true).await;
        let mut sub = subscribe(&h);
        let id = hydrate_legacy_script(
            &h,
            ScriptCreateParams {
                name: "bad-cwd".into(),
                command: "echo never".into(),
                mode: ScriptMode::Command,
                cwd: Some("../escape".into()),
                ..Default::default()
            },
        )
        .await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let st = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_ne!(st["status"], "idle", "status after start: {st}");
        let ev = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
        assert!(
            ev["data"]["error"]
                .as_str()
                .unwrap_or("")
                .contains("escapes workspace root"),
            "spawn failure recorded on state: {ev}"
        );
        assert_eq!(
            ev["data"]["exitCode"], EXIT_CODE_UNOBSERVABLE,
            "no process ran, so the terminal state carries the sentinel: {ev}"
        );
        let st = h
            .services
            .script_status(h.ws.clone(), id)
            .await
            .expect("status");
        assert_eq!(st["status"], "exited", "settled: {st}");
        assert!(st["error"].is_string(), "error retained: {st}");
        assert_eq!(
            st["exitCode"], EXIT_CODE_UNOBSERVABLE,
            "sentinel retained: {st}"
        );
    }

    /// The completion contract a `script.start` watcher relies on
    /// (intent-hq/intent#5577): `status === "exited"` is the one settled
    /// condition across every outcome, and it is never reached without an
    /// `exitCode`. A run that finished carries its real code (0 or non-zero,
    /// `error` absent); a startup failure — no process ever ran — carries
    /// [`EXIT_CODE_UNOBSERVABLE`] with the spawn error as `error` and a
    /// `stoppedAt`, so a watcher keyed on `exitCode !== undefined` also
    /// settles instead of polling until its TTL. `starting` is live: a
    /// parked launch window never reads as settled.
    #[intent_test_macros::daemon_test]
    async fn script_start_completion_contract_covers_every_outcome() {
        fn settled(st: &Value) -> bool {
            st["status"] == "exited"
        }
        let h = harness_with_worktree(true).await;
        let mut sub = subscribe(&h);

        let ok = create_simple(&h, "ok", "exit 0", ScriptMode::Command).await;
        h.services
            .script_start(h.ws.clone(), ok.clone())
            .await
            .expect("start ok");
        let ev = await_state(&mut sub, LIVENESS, |v| {
            v["data"]["scriptId"] == ok.as_str() && settled(&v["data"])
        })
        .await;
        assert_eq!(ev["data"]["exitCode"], 0, "successful exit: {ev}");
        assert!(ev["data"]["error"].is_null(), "no error on success: {ev}");
        let st = h
            .services
            .script_status(h.ws.clone(), ok.clone())
            .await
            .expect("status");
        assert!(settled(&st) && st["exitCode"] == 0, "settled ok: {st}");

        let bad = create_simple(&h, "bad", "exit 7", ScriptMode::Command).await;
        h.services
            .script_start(h.ws.clone(), bad.clone())
            .await
            .expect("start bad");
        let ev = await_state(&mut sub, LIVENESS, |v| {
            v["data"]["scriptId"] == bad.as_str() && settled(&v["data"])
        })
        .await;
        assert_eq!(ev["data"]["exitCode"], 7, "non-zero exit: {ev}");
        assert!(
            ev["data"]["error"].is_null(),
            "no error on a real code: {ev}"
        );

        let failed = hydrate_legacy_script(
            &h,
            ScriptCreateParams {
                name: "spawn-failure".into(),
                command: "echo never".into(),
                mode: ScriptMode::Command,
                cwd: Some("../escape".into()),
                ..Default::default()
            },
        )
        .await;
        h.services
            .script_start(h.ws.clone(), failed.clone())
            .await
            .expect("start failed");
        let ev = await_state(&mut sub, LIVENESS, |v| {
            v["data"]["scriptId"] == failed.as_str() && settled(&v["data"])
        })
        .await;
        let d = &ev["data"];
        assert_eq!(
            d["exitCode"], EXIT_CODE_UNOBSERVABLE,
            "no invented success code on a startup failure: {ev}"
        );
        assert!(
            d["error"]
                .as_str()
                .unwrap_or("")
                .contains("escapes workspace root"),
            "spawn error text kept visible: {ev}"
        );
        assert!(d["stoppedAt"].is_string(), "stoppedAt set: {ev}");
        assert!(d["pid"].is_null(), "no pid, no process ran: {ev}");
        let st = h
            .services
            .script_status(h.ws.clone(), failed)
            .await
            .expect("status");
        assert!(settled(&st), "status settles on the failure: {st}");
        assert_eq!(st["exitCode"], EXIT_CODE_UNOBSERVABLE, "{st}");
        assert!(st["error"].is_string(), "{st}");

        let park = script_park("script supervise");
        let services = h.services.clone().with_script_supervise_park(park.clone());
        let live = create_simple(&h, "live", SERVICE_CMD, ScriptMode::Service).await;
        services
            .script_start(h.ws.clone(), live.clone())
            .await
            .expect("start live");
        park.wait_reached().await;
        let st = services
            .script_status(h.ws.clone(), live.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "starting", "{st}");
        assert!(!settled(&st), "starting is live, never settled: {st}");
        assert!(st["exitCode"].is_null(), "{st}");
        park.release();
        await_state(&mut sub, LIVENESS, |v| {
            v["data"]["scriptId"] == live.as_str() && v["data"]["status"] == "running"
        })
        .await;
        services
            .script_stop(h.ws.clone(), live)
            .await
            .expect("stop");
    }

    /// A `script.stop` inside the launch window (intent-hq/intent#4858) has no
    /// recorded PTY yet: the supervisor's `mark_running` refuses on the stop
    /// flag and reaps its PTY, and the status settles back to `idle` with a
    /// `script:state` so subscribers never retain `starting`.
    #[intent_test_macros::daemon_test]
    async fn script_stop_during_launch_window_settles_idle() {
        let h = harness().await;
        let park = script_park("script supervise");
        let services = h.services.clone().with_script_supervise_park(park.clone());
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "starting").await;
        park.wait_reached().await;
        // `stop` awaits the (parked) supervisor, so it runs alongside the
        // release.
        let svc = services.clone();
        let ws = h.ws.clone();
        let sid = id.clone();
        let stop_task = intent_core::spawn_daemon(async move { svc.script_stop(ws, sid).await });
        tokio::task::yield_now().await;
        park.release();
        tokio::time::timeout(LIVENESS, stop_task)
            .await
            .expect("stop settled")
            .expect("join")
            .expect("stop");
        let ev = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] != "starting").await;
        assert_eq!(ev["data"]["status"], "idle", "aborted launch: {ev}");
        let st = services
            .script_status(h.ws.clone(), id)
            .await
            .expect("status");
        assert_eq!(st["status"], "idle", "settled: {st}");
        assert!(st["pid"].is_null(), "refused spawn never recorded: {st}");
    }

    /// `script.run` inside a `script.start` launch window hits the
    /// already-running guard (intent-hq/intent#4858): the reserved `starting`
    /// status is as exclusive as `running`, so a run can never spawn a second
    /// PTY that the supervisor's `mark_running` would then overwrite.
    #[intent_test_macros::daemon_test]
    async fn script_run_during_launch_window_hits_running_guard() {
        let h = harness().await;
        let park = script_park("script supervise");
        let services = h.services.clone().with_script_supervise_park(park.clone());
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "cmd", SERVICE_CMD, ScriptMode::Command).await;
        services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let v = services
            .script_run(h.ws.clone(), id.clone(), None, Some(5))
            .await
            .expect("run");
        assert!(
            v["warning"]
                .as_str()
                .unwrap_or("")
                .contains("already running"),
            "run inside the launch window: {v}"
        );
        park.wait_reached().await;
        park.release();
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        services.script_stop(h.ws.clone(), id).await.expect("stop");
    }

    /// The `starting` reservation and the supervisor registration are one
    /// atomic step (intent-hq/intent#4858 review). Durable launch admission is
    /// owned independently of the caller, so dropping its pending future cannot
    /// strand the registry at `starting` with no supervisor to move it on.
    #[intent_test_macros::daemon_test]
    async fn script_start_cancellation_cannot_strand_starting() {
        let h = harness().await;
        let park = script_park("script supervise");
        let services = h.services.clone().with_script_supervise_park(park.clone());
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        let mut fut = services.script_start(h.ws.clone(), id.clone());
        let first_poll =
            std::future::poll_fn(|cx| std::task::Poll::Ready(fut.as_mut().poll(cx))).await;
        assert!(
            first_poll.is_pending(),
            "start awaits owned admission: {first_poll:?}"
        );
        drop(fut);
        // The owned admission and supervisor tasks finish without the caller.
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "starting").await;
        let st = services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "starting", "reserved: {st}");
        park.wait_reached().await;
        park.release();
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        services.script_stop(h.ws.clone(), id).await.expect("stop");
    }

    /// A `stop` that lands while a `start` is still launching finds the owned
    /// supervisor handle and awaits it (intent-hq/intent#4858 review): it can
    /// never clear the `starting` reservation while that launch is pending,
    /// so a follow-up `start` admits exactly one launch — the bus carries one
    /// `running`, never a second supervisor's `mark_running` overwriting the
    /// first one's pid. Pre-fix the reservation and the registration were
    /// separated by an await, and this sequence spawned two supervisors under
    /// the same generation.
    #[intent_test_macros::daemon_test]
    async fn script_stop_racing_a_pending_start_never_admits_a_second_launch() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        let svc = h.services.clone();
        let ws = h.ws.clone();
        let sid = id.clone();
        let first = intent_core::spawn_daemon(async move { svc.script_start(ws, sid).await });
        tokio::task::yield_now().await;
        h.services
            .script_stop(h.ws.clone(), id.clone())
            .await
            .expect("stop");
        tokio::time::timeout(LIVENESS, first)
            .await
            .expect("first start settled")
            .expect("join")
            .expect("first start ok");
        let st = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "idle", "aborted launch settled: {st}");
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("second start");
        let running = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let pid = running["data"]["pid"].as_i64().expect("running pid");
        // Nothing but the second launch's `running` may follow: a stale first
        // supervisor would publish a second `running` with a different pid.
        let next = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(300)),
            sub.recv(),
        )
        .await;
        assert!(
            next.is_err(),
            "no further transition after the single running: {next:?}"
        );
        let st = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "running", "{st}");
        assert_eq!(st["pid"].as_i64(), Some(pid), "single owned pid: {st}");
        h.services
            .script_stop(h.ws.clone(), id)
            .await
            .expect("stop");
        assert_reaped(pid, "after stopping the single launch").await;
    }

    /// Relaunching a script that previously exited publishes `starting` with
    /// the previous run's terminal fields already cleared (intent-hq/intent#4858
    /// review): the launch-window snapshot never pairs `status: "starting"`
    /// with a stale `exitCode` / `stoppedAt` / `error` / `startedAt`.
    #[intent_test_macros::daemon_test]
    async fn script_start_clears_stale_terminal_fields_with_starting() {
        let h = harness().await;
        let park = script_park("script supervise");
        let services = h.services.clone().with_script_supervise_park(park.clone());
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "cmd", "exit 3", ScriptMode::Command).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("first start");
        let exited = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
        assert_eq!(exited["data"]["exitCode"], 3, "{exited}");
        let st = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["exitCode"], 3, "terminal fields recorded: {st}");
        assert!(st["stoppedAt"].is_string(), "{st}");
        assert!(st["startedAt"].is_string(), "{st}");

        services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("relaunch");
        let st = services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "starting", "{st}");
        for field in [
            "pid",
            "exitCode",
            "stoppedAt",
            "startedAt",
            "error",
            "detectedUrl",
        ] {
            assert!(
                st[field].is_null(),
                "stale `{field}` in the launch window: {st}"
            );
        }
        let ev = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "starting").await;
        for field in ["pid", "exitCode", "stoppedAt", "startedAt", "error"] {
            assert!(
                ev["data"][field].is_null(),
                "stale `{field}` on the starting event: {ev}"
            );
        }
        park.wait_reached().await;
        park.release();
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
    }

    #[intent_test_macros::daemon_test]
    async fn running_script_is_hidden_from_terminal_list_but_output_remains_available() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;

        let terminals = h
            .services
            .terminal_list(h.ws.clone())
            .await
            .expect("terminal list");
        assert_eq!(
            terminals["terminals"],
            json!([]),
            "script PTY must not become a terminal tab"
        );
        assert!(
            h.services
                .script_output(h.ws.clone(), id.clone(), None, None, None)
                .await
                .expect("script output")
                .is_string(),
            "hidden PTY output remains available through script.output"
        );

        h.services
            .script_stop(h.ws.clone(), id)
            .await
            .expect("stop");
    }

    #[intent_test_macros::daemon_test]
    async fn script_stop_on_idle_keeps_idle_state() {
        let h = harness().await;
        let id = create_simple(&h, "idle", "echo nope", ScriptMode::Command).await;
        let v = h
            .services
            .script_stop(h.ws.clone(), id.clone())
            .await
            .expect("stop");
        assert_eq!(v["ok"], true);
        let st = h
            .services
            .script_status(h.ws.clone(), id)
            .await
            .expect("status");
        assert_eq!(st["status"], "idle");
    }

    #[intent_test_macros::daemon_test]
    async fn script_restart_returns_ok_and_emits_running() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let v = h
            .services
            .script_restart(h.ws.clone(), id.clone())
            .await
            .expect("restart");
        assert_eq!(v["ok"], true);
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let st = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["restartCount"], 0);
        assert_eq!(st["status"], "running");
        h.services
            .script_stop(h.ws.clone(), id)
            .await
            .expect("stop");
    }

    /// The `script.restart` stop→start gap reports `restarting` (monorepo#1318):
    /// the status flips before `start()` is invoked and holds until the respawn's
    /// `mark_running`, so a snapshot taken mid-restart never reads `exited`/`idle`.
    /// The supervise park holds the respawn pre-`mark_running` so the window is
    /// open deterministically.
    #[intent_test_macros::daemon_test]
    async fn script_restart_gap_reports_restarting() {
        let h = harness().await;
        let park = script_park("script supervise");
        let services = h.services.clone().with_script_supervise_park(park.clone());
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        park.wait_reached().await;
        park.release();
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;

        let v = services
            .script_restart(h.ws.clone(), id.clone())
            .await
            .expect("restart");
        assert_eq!(v["ok"], true);
        // The old run's `exited` precedes the gap's `restarting` on the bus.
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "restarting").await;
        // With the respawn parked pre-`mark_running`, a snapshot inside the
        // gap reads `restarting`.
        park.wait_reached().await;
        let st = services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "restarting");
        assert_eq!(st["restartCount"], 0, "restart() resets the counter");
        park.release();
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        services.script_stop(h.ws.clone(), id).await.expect("stop");
    }

    /// The auto-restart backoff window reports `restarting` (monorepo#1318):
    /// once the supervise loop commits to a restart (service mode, not
    /// user-stopped, not too-fast, retries left) the status flips before the
    /// backoff sleep and holds until the respawn's `mark_running`. The
    /// too-fast floor is injected as 0 so the immediate exit always restarts,
    /// and the supervise park holds the respawn pre-`mark_running` so the
    /// window is open deterministically. The flag file makes the second run
    /// long-lived so teardown is a clean `script.stop`.
    #[intent_test_macros::daemon_test]
    async fn auto_restart_backoff_window_reports_restarting() {
        let mut h = harness().await;
        h.services = h.services.clone().with_script_too_fast_ms(0);
        let park = script_park("script supervise");
        let services = h.services.clone().with_script_supervise_park(park.clone());
        let mut sub = subscribe(&h);
        let flag = std::env::temp_dir().join(format!(
            "intentd-scriptops-flag-{}.txt",
            uuid::Uuid::new_v4()
        ));
        let _flag = PidFile(flag.clone());
        let cmd = format!(
            "if [ -e \"{p}\" ]; then exec sleep 3600; else : > \"{p}\"; fi",
            p = flag.display()
        );
        let id = create_simple(&h, "crashy", &cmd, ScriptMode::Service).await;
        services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        park.wait_reached().await;
        park.release();
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;

        // The immediate exit commits an auto-restart: `exited` then
        // `restarting` (with the bumped counter) are emitted before the
        // backoff sleep.
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
        let ev = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "restarting").await;
        assert_eq!(ev["data"]["restartCount"], 1);
        // With the respawn parked pre-`mark_running`, a snapshot inside the
        // backoff window reads `restarting`.
        park.wait_reached().await;
        let st = services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "restarting");
        assert_eq!(st["restartCount"], 1);
        park.release();
        let ev = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        assert_eq!(ev["data"]["restartCount"], 1);
        services.script_stop(h.ws.clone(), id).await.expect("stop");
    }

    #[intent_test_macros::daemon_test]
    async fn script_run_service_mode_returns_warning_envelope() {
        let h = harness().await;
        let id = create_simple(&h, "svc", "sleep 5", ScriptMode::Service).await;
        let out = h
            .services
            .script_run(h.ws.clone(), id, None, None)
            .await
            .expect("run service");
        assert_eq!(out["output"], "");
        assert!(
            out["warning"]
                .as_str()
                .unwrap_or("")
                .contains("script.start"),
            "warning directs caller to script.start: {out:?}"
        );
    }

    #[intent_test_macros::daemon_test]
    async fn script_run_with_timeout_marks_timed_out() {
        let h = harness().await;
        // Command lifetime must outlast any load-induced timer lag so the 1s
        // run timeout always fires first (monorepo#1630); the timeout kill
        // reaps the PTY.
        let id = create_simple(&h, "long", "sleep 3600", ScriptMode::Command).await;
        let out = h
            .services
            .script_run(h.ws.clone(), id, None, Some(1))
            .await
            .expect("run");
        assert_eq!(out["timedOut"], true);
    }

    /// The idle update handshake's busy probe: only an in-flight command-mode
    /// run counts — a running service and a finished command run do not.
    #[intent_test_macros::daemon_test]
    async fn command_script_activity_counts_only_in_flight_command_runs() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        assert_eq!(h.services.command_script_activity().in_flight, 0);

        let svc = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), svc.clone())
            .await
            .expect("start service");
        await_state(&mut sub, LIVENESS, |v| {
            v["data"]["scriptId"] == svc.as_str() && v["data"]["status"] == "running"
        })
        .await;
        assert_eq!(
            h.services.command_script_activity().in_flight,
            0,
            "a running service never holds off an update"
        );

        let cmd = create_simple(&h, "check", "sleep 3600", ScriptMode::Command).await;
        h.services
            .script_start(h.ws.clone(), cmd.clone())
            .await
            .expect("start command");
        await_state(&mut sub, LIVENESS, |v| {
            v["data"]["scriptId"] == cmd.as_str() && v["data"]["status"] == "running"
        })
        .await;
        assert_eq!(h.services.command_script_activity().in_flight, 1);

        assert_eq!(h.services.command_script_activity().last_settled_at, None);
        h.services
            .script_stop(h.ws.clone(), cmd.clone())
            .await
            .expect("stop command");
        await_state(&mut sub, LIVENESS, |v| {
            v["data"]["scriptId"] == cmd.as_str() && v["data"]["status"] == "exited"
        })
        .await;
        // The run stays in flight until its result durably settles; then it
        // no longer counts and the settlement is stamped.
        let deadline = Instant::now() + LIVENESS;
        let settled = loop {
            let activity = h.services.command_script_activity();
            if activity.in_flight == 0 {
                break activity;
            }
            assert!(Instant::now() < deadline, "command run never settled");
            // timing-guard: poll interval for the observable settlement, deadline-bounded.
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let settled_at = settled
            .last_settled_at
            .expect("settlement stamps the end of the run");
        // Removing the finished script must not erase the stamp, or the
        // idle update grace after it would be skipped.
        h.services
            .script_remove(h.ws.clone(), cmd.clone())
            .await
            .expect("remove finished command");
        assert_eq!(
            h.services.command_script_activity(),
            CommandScriptActivity {
                in_flight: 0,
                last_settled_at: Some(settled_at),
            },
            "the settlement stamp outlives the registry entry"
        );
        h.services
            .script_stop(h.ws.clone(), svc)
            .await
            .expect("stop service");
    }

    /// Regression (monorepo#1155): a second `script.run` while the script is
    /// already running must not spawn a second PTY or overwrite `pty_id`
    /// (which would orphan the first run's process on stop/remove); it
    /// warn-and-returns with the service-mode warning shape.
    #[intent_test_macros::daemon_test]
    async fn script_run_while_running_warns_without_second_pty() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "long", "sleep 3600", ScriptMode::Command).await;
        let services = h.services.clone();
        let ws = h.ws.clone();
        let sid = id.clone();
        let first =
            intent_core::spawn_daemon(
                async move { services.script_run(ws, sid, None, None).await },
            );
        let running = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let pid = running["data"]["pid"].as_i64().expect("pid");

        // Second run while the first is still running: warn-and-return, no
        // second PTY spawn (bounded timeout so an unguarded second PTY fails
        // the shape assertions instead of hanging the test).
        let out = h
            .services
            .script_run(h.ws.clone(), id.clone(), None, Some(5))
            .await
            .expect("second run");
        assert_eq!(out["output"], "", "warn-and-return shape: {out:?}");
        assert!(
            out["warning"]
                .as_str()
                .unwrap_or("")
                .contains("already running"),
            "warning says already running: {out:?}"
        );

        // `pty_id` was not overwritten: status still reports the first run's pid.
        let st = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "running");
        assert_eq!(st["pid"], json!(pid), "pid unchanged: {st:?}");

        // Stop kills the tracked (first) PTY and the first run completes.
        h.services
            .script_stop(h.ws.clone(), id)
            .await
            .expect("stop");
        let res = first.await.expect("join").expect("first run");
        assert_eq!(res["timedOut"], false);
    }

    /// Regression (monorepo#1155): dropping the `script.run` future mid-flight
    /// (as an eval-level timeout cancelling the RPC does) must not skip
    /// cleanup — the detached completion task still enforces the script-level
    /// timeout, kills the PTY (child reaped, no orphan), and emits the
    /// `exited` `script:state` transition.
    #[intent_test_macros::daemon_test]
    async fn script_run_dropped_future_still_reaps_and_marks_exited() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "long", "sleep 3600", ScriptMode::Command).await;
        // Drive `run` until the script is `running`, then drop the future
        // mid-flight (caller-side cancellation).
        let pid = {
            let mut fut = Box::pin(
                h.services
                    .script_run(h.ws.clone(), id.clone(), None, Some(1)),
            );
            'running: loop {
                tokio::select! {
                    res = &mut fut => panic!("script.run finished before cancellation: {res:?}"),
                    batch = tokio::time::timeout(LIVENESS, sub.recv()) => {
                        let batch = batch
                            .expect("event delivered before deadline")
                            .expect("subscription open");
                        for ev in &batch {
                            let v = serde_json::to_value(ev).expect("serialize");
                            if v["type"] == "script:state" && v["data"]["status"] == "running" {
                                break 'running v["data"]["pid"].as_i64().expect("pid");
                            }
                        }
                    }
                }
            }
        };
        // The detached completion task must still time the script out, kill
        // the PTY, and flip the state to `exited`.
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
        let st = h
            .services
            .script_status(h.ws.clone(), id)
            .await
            .expect("status");
        assert_eq!(st["status"], "exited");
        // The child process must be reaped — no orphan (kill -0 fails).
        let deadline = tokio::time::Instant::now() + LIVENESS;
        loop {
            let alive = std::process::Command::new("kill")
                .args(["-0", &pid.to_string()])
                .stderr(std::process::Stdio::null())
                .status()
                .expect("run kill -0")
                .success();
            if !alive {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "script process {pid} still alive after dropped script.run"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Poll until `pid` is gone, failing after the `LIVENESS` deadline.
    async fn await_pid_dead(pid: i64, what: &str) {
        let deadline = tokio::time::Instant::now() + LIVENESS;
        while pid_alive(pid) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{what} {pid} still alive after deadline"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// SIGKILL a helper process on drop so a failed test cannot leak a
    /// TERM/HUP-trapping `sleep 300` into the suite.
    struct KillOnDrop(i64);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = std::process::Command::new("kill")
                .args(["-9", &self.0.to_string()])
                .stderr(std::process::Stdio::null())
                .status();
        }
    }

    /// Build a command whose shell backgrounds a TERM+HUP-trapping straggler:
    /// the straggler touches `flag` only after its traps are installed, and
    /// its pid is written to `pidfile`. `tail` runs in the direct shell after
    /// the traps are confirmed active.
    fn straggler_command(flag: &std::path::Path, pidfile: &std::path::Path, tail: &str) -> String {
        format!(
            r#"sh -c 'trap "" TERM HUP; : > "{f}"; sleep 300' & echo $! > "{p}"; while [ ! -e "{f}" ]; do sleep 0.05; done; {tail}"#,
            f = flag.display(),
            p = pidfile.display()
        )
    }

    /// Poll `pidfile` (and the trap flag via the command's handshake) until it
    /// yields the straggler's pid.
    async fn await_straggler_pid(pidfile: &std::path::Path) -> i64 {
        let deadline = tokio::time::Instant::now() + LIVENESS;
        loop {
            if let Ok(s) = std::fs::read_to_string(pidfile) {
                if let Ok(pid) = s.trim().parse::<i64>() {
                    return pid;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "straggler pid never written to {pidfile:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Unique temp paths for the straggler handshake files.
    fn straggler_paths(tag: &str) -> (TempPath, TempPath) {
        let unique = format!(
            "{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        (
            TempPath(std::env::temp_dir().join(format!("intent-script-flag-{unique}"))),
            TempPath(std::env::temp_dir().join(format!("intent-script-pid-{unique}"))),
        )
    }

    /// Removes the file on drop.
    struct TempPath(std::path::PathBuf);
    impl Drop for TempPath {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    /// Regression (monorepo#1300): `script.stop` must reap a descendant that
    /// traps both SIGTERM and SIGHUP — the old escalation keyed SIGKILL on the
    /// direct child still running, so a shell that exited within the grace
    /// window left the trapped descendant alive forever.
    #[intent_test_macros::daemon_test]
    async fn script_stop_reaps_term_and_hup_trapping_descendant() {
        let h = harness().await;
        let (flag, pidfile) = straggler_paths("stop");
        let cmd = straggler_command(&flag.0, &pidfile.0, "wait");
        let id = create_simple(&h, "trapper", &cmd, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let straggler = await_straggler_pid(&pidfile.0).await;
        let _guard = KillOnDrop(straggler);
        assert!(pid_alive(straggler), "straggler alive before stop");

        h.services
            .script_stop(h.ws.clone(), id.clone())
            .await
            .expect("stop");
        await_pid_dead(straggler, "TERM+HUP-trapping descendant").await;
        let st = h
            .services
            .script_status(h.ws.clone(), id)
            .await
            .expect("status");
        assert_ne!(st["status"], "running", "status reflects the dead group");
    }

    /// Regression (PR #1942 review): the exit poll must not be re-armed by
    /// output. A leader killed with SIGKILL out of band while a TERM+HUP-trapping
    /// descendant keeps the slave open and prints every ~1ms — faster than
    /// `EXIT_POLL` — used to leave the command `running` for as long as the
    /// noise lasted, because each chunk reconstructed the poll sleep. The run
    /// must reach `exited` with a code within a bounded time (the poll plus
    /// the straggler reap's TERM grace) and the noisy descendant must be gone.
    #[cfg(unix)]
    #[intent_test_macros::daemon_test]
    async fn noisy_descendant_cannot_starve_exit_poll_after_leader_is_killed() {
        use nix::sys::signal::{kill, Signal};
        use nix::unistd::Pid;

        let h = harness().await;
        let (flag, pidfile) = straggler_paths("noisy");
        let cmd = format!(
            r#"sh -c 'trap "" TERM HUP; : > "{f}"; while :; do echo noise; sleep 0.001; done' & echo $! > "{p}"; while [ ! -e "{f}" ]; do sleep 0.05; done; wait"#,
            f = flag.0.display(),
            p = pidfile.0.display()
        );
        let id = create_simple(&h, "noisy", &cmd, ScriptMode::Command).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let straggler = await_straggler_pid(&pidfile.0).await;
        let _guard = KillOnDrop(straggler);
        assert!(
            pid_alive(straggler),
            "noisy descendant alive before the kill"
        );

        let deadline = tokio::time::Instant::now() + LIVENESS;
        let leader = loop {
            let st = h
                .services
                .script_status(h.ws.clone(), id.clone())
                .await
                .expect("status");
            if st["status"] == "running" {
                if let Some(pid) = st["pid"].as_i64() {
                    break pid;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "script never reported running with a pid: {st}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        kill(
            Pid::from_raw(i32::try_from(leader).expect("pid fits")),
            Signal::SIGKILL,
        )
        .expect("kill script leader");

        // Bounded: one poll to notice the dead leader, the straggler reap's
        // SIGTERM→grace→SIGKILL escalation, then the `exited` write — well
        // under this deadline even on a loaded host, while the old per-chunk
        // sleep never fired at all under the ~1ms noise.
        let bound = intentd_test_support::test_timeout(Duration::from_secs(20));
        let deadline = tokio::time::Instant::now() + bound;
        let st = loop {
            let st = h
                .services
                .script_status(h.ws.clone(), id.clone())
                .await
                .expect("status");
            if st["status"] == "exited" {
                break st;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "noisy descendant starved the exit poll: still {st} after {bound:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert!(
            st["exitCode"].is_i64(),
            "exited always carries a code: {st}"
        );
        await_pid_dead(straggler, "noisy TERM+HUP-trapping descendant").await;
    }

    /// Clean daemon shutdown (monorepo#1526): `shutdown_pty_sessions` flags a
    /// running service with user-stop semantics — the TERM+HUP-trapping
    /// straggler dies, the supervisor does not auto-restart it — and kills
    /// every PTY the host tracks (the script's and a plain terminal-style
    /// session) in one sweep, leaving the host empty and closed. The durable
    /// `was_running` marker survives the graceful shutdown so the next boot
    /// still offers the relaunch affordance (monorepo#932 parity with daemon
    /// death).
    #[intent_test_macros::daemon_test]
    async fn shutdown_pty_sessions_stops_scripts_and_kills_all_ptys() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let (flag, pidfile) = straggler_paths("shutdown");
        let cmd = straggler_command(&flag.0, &pidfile.0, "wait");
        let id = create_simple(&h, "svc", &cmd, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let straggler = await_straggler_pid(&pidfile.0).await;
        let _guard = KillOnDrop(straggler);
        assert!(pid_alive(straggler), "straggler alive before shutdown");
        // The pidfile is written by the PTY's shell, which runs before
        // `mark_running` persists the marker and flips the status; a loaded
        // host can reach the sweep inside that window, where the service is
        // not yet `running` and its marker is (correctly) not kept
        // (intent-hq/intent#8187). Wait until it is observably running.
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;

        // A terminal-style PTY outside any script registry entry.
        let terminal = h
            .services
            .pty()
            .spawn(SpawnSpec::new("ws-term", "cat"))
            .expect("spawn terminal");
        assert!(h.services.pty().is_alive(terminal));

        let (scripts, ptys) = h.services.shutdown_pty_sessions().await;
        assert_eq!(scripts, 1, "one running script stopped");
        assert_eq!(ptys, 2, "the script and terminal PTYs killed in one sweep");

        await_pid_dead(straggler, "TERM+HUP-trapping straggler").await;
        assert_eq!(h.services.pty().count(), 0, "host empty after shutdown");

        // User-stop semantics: the awaited supervisor exited without
        // respawning, so the script settles non-running with no new PTY.
        let st = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_ne!(st["status"], "running", "no auto-restart after stop-all");
        assert_eq!(h.services.pty().count(), 0, "no respawned PTY");

        // Graceful shutdown preserves the relaunch affordance: the service
        // was running when the sweep began, so `was_running` stays set.
        let markers = h
            .services
            .store()
            .list_was_running_script_ids()
            .await
            .expect("list markers");
        assert!(
            markers.contains(&(h.ws.as_str().to_string(), id.clone())),
            "was_running marker survives graceful shutdown: {markers:?}"
        );
    }

    /// Pins the window `shutdown_pty_sessions_stops_scripts_and_kills_all_ptys`
    /// waits out (intent-hq/intent#8187): with `mark_running` parked before
    /// its marker write, the service's shell has already written the
    /// straggler pidfile while the status is not `running`. A shutdown sweep
    /// that lands there stops the service but keeps no `was_running` marker —
    /// it was never running by the sweep's status snapshot, and the refused
    /// `mark_running` clears the marker it was about to write.
    #[intent_test_macros::daemon_test]
    async fn shutdown_pty_sessions_in_mark_running_window_keeps_no_marker() {
        let mut h = harness().await;
        let park = script_park("script mark running");
        h.services = h
            .services
            .clone()
            .with_script_mark_running_park(park.clone());
        let (flag, pidfile) = straggler_paths("shutdown-window");
        let cmd = straggler_command(&flag.0, &pidfile.0, "wait");
        let id = create_simple(&h, "svc", &cmd, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        park.wait_reached().await;
        let straggler = await_straggler_pid(&pidfile.0).await;
        let _guard = KillOnDrop(straggler);
        let st = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_ne!(
            st["status"], "running",
            "the pidfile precedes the running flip: {st}"
        );

        let services = h.services.clone();
        let sweep =
            intent_core::spawn_daemon(async move { services.shutdown_pty_sessions().await });
        // Release only once the sweep has snapshotted the entry (it flags
        // `stopped_by_user` under that same lock), so the flip cannot win.
        let deadline = tokio::time::Instant::now() + LIVENESS;
        while !h
            .services
            .script_manager()
            .scripts
            .lock()
            .unwrap()
            .get(&(h.ws.clone(), id.clone()))
            .is_some_and(|m| m.stopped_by_user)
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the sweep never flagged the starting service"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        park.release();
        let (scripts, _ptys) = sweep.await.expect("sweep task");
        assert_eq!(scripts, 1, "the starting service is stopped by the sweep");
        await_pid_dead(straggler, "TERM+HUP-trapping straggler").await;

        let st = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_ne!(st["status"], "running", "refused flip after stop-all: {st}");
        assert!(
            h.services
                .store()
                .list_was_running_script_ids()
                .await
                .expect("list markers")
                .is_empty(),
            "no marker for a service the sweep caught before it was running"
        );
    }

    /// Regression (PR #1942 review): a command started with `script.run` has
    /// no supervisor — its completion task is detached — so the shutdown
    /// sweep used to skip it: `stop_all` only kept markers for entries with a
    /// supervisor handle, and the completion task's `mark_exited` cleared the
    /// `was_running` marker, so the run hydrated on the next boot as a silent
    /// `idle` instead of the lost `exited`/`-1` reading a `script.start` run
    /// gets. The sweep must count the running `script.run`, `script.run` must
    /// still settle with a result, and the marker must survive so a fresh
    /// `Services` over the same store hydrates the lost terminal state.
    #[intent_test_macros::daemon_test]
    async fn shutdown_pty_sessions_keeps_lost_marker_for_running_script_run() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "cmd", SERVICE_CMD, ScriptMode::Command).await;
        let services = h.services.clone();
        let (ws, sid) = (h.ws.clone(), id.clone());
        let run =
            intent_core::spawn_daemon(
                async move { services.script_run(ws, sid, None, None).await },
            );
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;

        let (scripts, ptys) = h.services.shutdown_pty_sessions().await;
        assert_eq!(
            scripts, 1,
            "the running script.run counts as a stopped script"
        );
        assert_eq!(ptys, 1, "its PTY was killed in the sweep");

        let result = tokio::time::timeout(LIVENESS, run)
            .await
            .expect("script.run settles after the sweep")
            .expect("join")
            .expect("run");
        assert!(
            result["exitCode"].is_i64(),
            "run result carries a code: {result}"
        );
        let exited = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
        assert!(
            exited["data"]["exitCode"].is_i64(),
            "exited carries a code: {exited}"
        );

        let store = h.services.store().clone();
        let markers = store
            .list_was_running_script_ids()
            .await
            .expect("list markers");
        assert!(
            markers.contains(&(h.ws.as_str().to_string(), id.clone())),
            "was_running marker survives graceful shutdown for script.run: {markers:?}"
        );

        let svc2 = crate::test_runtime::with_runtime(Services::new_isolated(store));
        assert_eq!(svc2.hydrate_scripts().await.expect("hydrate"), 1);
        let st = svc2
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "exited", "lost run is terminal: {st}");
        assert_eq!(st["exitCode"], EXIT_CODE_UNOBSERVABLE, "sentinel: {st}");
        assert_eq!(st["error"], LOST_AT_DAEMON_STOP_ERROR, "cause named: {st}");
    }

    /// A stop-all racing an auto-restart respawn (monorepo#1526): the
    /// supervisor passed its post-backoff stopped check and spawned a fresh
    /// PTY, but has not yet registered it when `stop_all` flags the script
    /// and awaits the handle. The respawn's `mark_running` must refuse on the
    /// concurrent `stopped_by_user` — the supervisor reaps the fresh PTY and
    /// returns — so the shutdown sweep neither hangs on the supervisor nor
    /// lets the replacement group survive. Pre-fix, `mark_running` ignored
    /// the flag: the fresh PTY was adopted after `stop_all`'s snapshot and
    /// its group outlived the daemon.
    #[intent_test_macros::daemon_test]
    async fn stop_all_during_respawn_window_refuses_registration_and_reaps() {
        let mut h = harness().await;
        h.services = h.services.clone().with_script_too_fast_ms(0);
        let park = script_park("script supervise");
        let services = h.services.clone().with_script_supervise_park(park.clone());
        let mut sub = subscribe(&h);
        let flag = std::env::temp_dir().join(format!(
            "intentd-scriptops-flag-{}.txt",
            uuid::Uuid::new_v4()
        ));
        let _flag = PidFile(flag.clone());
        let pidfile = std::env::temp_dir().join(format!(
            "intentd-scriptops-pid-{}.txt",
            uuid::Uuid::new_v4()
        ));
        let _pidfile = PidFile(pidfile.clone());
        // First run: create the flag and exit (commits an auto-restart with
        // the too-fast floor at 0). Second run: record the pid, sleep.
        let cmd = format!(
            "if [ -e \"{f}\" ]; then echo $$ > \"{p}\"; exec sleep 3600; else : > \"{f}\"; fi",
            f = flag.display(),
            p = pidfile.display()
        );
        let id = create_simple(&h, "race", &cmd, ScriptMode::Service).await;
        services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        park.wait_reached().await;
        park.release();
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "restarting").await;
        // The respawn parks pre-`mark_running`: the replacement PTY exists
        // (its shell has written the pidfile) but is not yet registered.
        park.wait_reached().await;
        let fresh = read_pid(&pidfile).await;
        let _guard = KillOnDrop(fresh);
        assert!(
            pid_alive(fresh),
            "replacement shell alive inside the window"
        );

        // stop_all flags the script and awaits the parked supervisor. Let the
        // sweep task run its synchronous flag phase (everything up to the
        // teardown awaits) before releasing the park, so the respawn's
        // registration deterministically observes the concurrent stop.
        let sweep_services = h.services.clone();
        let sweep = tokio::spawn(async move { sweep_services.shutdown_pty_sessions().await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        park.release();
        let (scripts, _ptys) = tokio::time::timeout(LIVENESS, sweep)
            .await
            .expect("shutdown sweep returned before deadline")
            .expect("join");
        assert_eq!(scripts, 1, "the racing script was in the stop-all sweep");

        await_pid_dead(fresh, "replacement spawned inside the window").await;
        assert_eq!(h.services.pty().count(), 0, "host empty after the sweep");
        let st = h
            .services
            .script_status(h.ws.clone(), id)
            .await
            .expect("status");
        assert_ne!(st["status"], "running", "refused registration never ran");
    }

    /// Regression (monorepo#1300): when the shell exits on its own but a
    /// TERM+HUP-trapping group member lingers, the supervisor reaps the
    /// group before recording the exit — the script cannot present as a
    /// healthy `running` (or `exited`-with-survivors) while trapped
    /// stragglers hold the group.
    #[intent_test_macros::daemon_test]
    async fn script_exit_with_trapped_straggler_reaps_group_before_exited() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let (flag, pidfile) = straggler_paths("exit");
        let cmd = straggler_command(&flag.0, &pidfile.0, "exit 0");
        let id = create_simple(&h, "straggler", &cmd, ScriptMode::Command).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let straggler = await_straggler_pid(&pidfile.0).await;
        let _guard = KillOnDrop(straggler);

        // The shell exits immediately after the handshake; `exited` must not
        // be recorded until the group has been reaped.
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
        await_pid_dead(straggler, "trapped straggler").await;
        let st = h
            .services
            .script_status(h.ws.clone(), id)
            .await
            .expect("status");
        assert_eq!(st["status"], "exited");
    }

    #[cfg(unix)]
    #[intent_test_macros::daemon_test]
    async fn fast_service_straggler_cleanup_does_not_enable_restart() {
        let h = harness().await;
        let (flag, pidfile) = straggler_paths("fast-service");
        let cmd = straggler_command(&flag.0, &pidfile.0, "exit 1");
        let id = create_simple(&h, "fast service", &cmd, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .unwrap();
        let straggler = await_straggler_pid(&pidfile.0).await;
        let _guard = KillOnDrop(straggler);
        let mgr = h.services.script_manager();
        let restart_count = tokio::time::timeout(LIVENESS, async {
            loop {
                let result = {
                    let scripts = mgr.scripts.lock().unwrap();
                    let running = scripts.get(&(h.ws.clone(), id.clone())).unwrap();
                    (running.state.restart_count > 0
                        || running.run_id.is_none()
                        || running
                            .supervisor
                            .as_ref()
                            .is_some_and(tokio::task::JoinHandle::is_finished))
                    .then_some(running.state.restart_count)
                };
                if let Some(count) = result {
                    break count;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("service decides whether to restart after teardown");
        assert_eq!(
            restart_count, 0,
            "TERM grace is cleanup time, not service runtime"
        );
        await_pid_dead(straggler, "fast service descendant").await;
    }

    /// A saved script runs in a PTY with no keyboard, so a pager launched by
    /// `git` (or any `PAGER`-honouring tool) would hold the run open forever.
    /// The spawn env exports `GIT_PAGER=cat`/`PAGER=cat`, which outrank
    /// `core.pager`, so a `git log` with a stdin-blocking pager forced through
    /// config still exits 0. The two vars are unset for the test's lifetime so
    /// an inheriting harness cannot mask a missing overlay.
    #[cfg(unix)]
    #[intent_test_macros::daemon_test]
    async fn script_git_log_with_blocking_config_pager_exits_cleanly() {
        let _env = intent_services::feature_api::agent_manager::tests::EnvGuard::apply(&[
            ("GIT_PAGER", None),
            ("PAGER", None),
        ]);
        let h = harness_with_worktree(true).await;
        let workspace = h
            .services
            .store()
            .get_workspace(&h.ws)
            .await
            .expect("workspace");
        let root =
            intent_services::feature_api::git_ops::worktree_path(&workspace).expect("worktree");
        let repo = git2::Repository::init(&root).expect("init repo");
        {
            let sig = git2::Signature::now("Script Test", "script@example.com").expect("sig");
            let tree_id = repo.index().expect("index").write_tree().expect("tree");
            let tree = repo.find_tree(tree_id).expect("find tree");
            repo.commit(Some("HEAD"), &sig, &sig, "init", &tree, &[])
                .expect("commit");
        }
        let mut sub = subscribe(&h);
        // The forced pager drains git's output, then blocks: with no
        // `GIT_PAGER` override the run would never reach `exited`.
        let cmd = "git -c core.pager='sh -c \"cat >/dev/null; sleep 3600\"' log -1";
        let id = create_simple(&h, "pager", cmd, ScriptMode::Command).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let exited = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "exited").await;
        assert_eq!(exited["data"]["exitCode"], 0, "got: {exited}");
    }

    /// Whether the process group led by `pgid` still has any member (a zombie
    /// leader counts until reaped), via `kill -0 -- -<pgid>`.
    #[cfg(unix)]
    fn pgroup_alive(pgid: i64) -> bool {
        std::process::Command::new("kill")
            .args(["-0", "--", &format!("-{pgid}")])
            .stderr(std::process::Stdio::null())
            .status()
            .expect("run kill -0")
            .success()
    }

    /// Dropping the `Harness` reaps every script PTY it started
    /// (intent-hq/intentd#1822): a running service's whole process group is
    /// gone shortly after the drop, and the supervisor's respawn is refused,
    /// so a test that panics mid-wait cannot leak `sleep 3600` past nextest.
    #[cfg(unix)]
    #[intent_test_macros::daemon_test]
    async fn harness_drop_kills_tracked_script_process_groups() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id)
            .await
            .expect("start");
        let running = await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let pid = running["data"]["pid"].as_i64().expect("pid");
        assert!(pgroup_alive(pid), "service group {pid} alive before drop");

        drop(h);

        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(10));
        while pgroup_alive(pid) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "service process group {pid} survived harness drop"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Regression (monorepo#1155): a `resolve_cwd` failure after the running
    /// reservation must reset the status via `fail()` — the script ends up
    /// `exited` with the error recorded, and a follow-up run hits the same
    /// error instead of the already-running guard.
    #[intent_test_macros::daemon_test]
    async fn script_run_cwd_failure_resets_reservation_via_fail() {
        let h = harness_with_worktree(true).await;
        let id = hydrate_legacy_script(
            &h,
            ScriptCreateParams {
                name: "bad-cwd".into(),
                command: "echo never".into(),
                mode: ScriptMode::Command,
                cwd: Some("../escape".into()),
                ..Default::default()
            },
        )
        .await;
        let err = h
            .services
            .script_run(h.ws.clone(), id.clone(), None, Some(5))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("escapes workspace root"),
            "got: {err:?}"
        );
        let st = h
            .services
            .script_status(h.ws.clone(), id.clone())
            .await
            .expect("status");
        assert_eq!(
            st["status"], "exited",
            "fail() reset the reservation: {st:?}"
        );
        assert!(
            st["error"]
                .as_str()
                .unwrap_or("")
                .contains("escapes workspace root"),
            "error recorded on state: {st:?}"
        );
        let err2 = h
            .services
            .script_run(h.ws.clone(), id, None, Some(5))
            .await
            .unwrap_err();
        assert!(
            err2.to_string().contains("escapes workspace root"),
            "follow-up run hits the cwd error, not the running guard: {err2:?}"
        );
    }

    /// Regression (monorepo#1155): the running reservation is taken under the
    /// same lock acquisition as the guard check, so a concurrent `script.run`
    /// entering during the pre-`mark_running` window (the `resolve_cwd`
    /// await) hits the already-running guard instead of spawning a second
    /// PTY — and a caller-side cancellation inside that window releases the
    /// reservation instead of leaving the script stuck `running`.
    #[intent_test_macros::daemon_test]
    async fn script_run_reservation_blocks_concurrent_entry_and_cancel_releases_it() {
        let h = harness().await;
        let id = create_simple(&h, "long", "sleep 3600", ScriptMode::Command).await;
        {
            let mut fut = Box::pin(
                h.services
                    .script_run(h.ws.clone(), id.clone(), None, Some(1)),
            );
            // One poll reserves the run (synchronously, before the first
            // await) and parks the future inside the reservation window.
            let pending = tokio::time::timeout(Duration::ZERO, &mut fut).await;
            assert!(pending.is_err(), "run should still be in flight");
            // A concurrent entry inside the window warn-and-returns.
            let out = h
                .services
                .script_run(h.ws.clone(), id.clone(), None, Some(5))
                .await
                .expect("concurrent run");
            assert_eq!(out["output"], "", "warn-and-return shape: {out:?}");
            assert!(
                out["warning"]
                    .as_str()
                    .unwrap_or("")
                    .contains("already running"),
                "warning says already running: {out:?}"
            );
            // Dropping `fut` cancels the first run mid-window.
        }
        // Whether the drop landed pre-spawn (silent reservation restore) or
        // post-spawn (the detached task kills at the 1s timeout), the script
        // must not stay `running`…
        let deadline = tokio::time::Instant::now() + LIVENESS;
        loop {
            let st = h
                .services
                .script_status(h.ws.clone(), id.clone())
                .await
                .expect("status");
            if st["status"] != "running" {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "script stuck running after cancelled reservation: {st:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // …and a fresh run passes the guard again (real envelope, no warning).
        let out = h
            .services
            .script_run(h.ws.clone(), id, None, Some(1))
            .await
            .expect("fresh run");
        assert_eq!(out["timedOut"], true, "fresh run executed: {out:?}");
        assert!(out.get("warning").is_none(), "no warning: {out:?}");
    }

    /// Review regression (intentd#2605): a delayed `script.run` resuming
    /// after its workspace was retired, on a command whose previous run still
    /// holds an unsettled result, is refused with `workspace-retired` before
    /// `finish_previous_locked` settles it: the pending result stays
    /// unsettled, no run row is written and no `script:*` event is published.
    #[intent_test_macros::daemon_test]
    async fn script_run_on_retired_workspace_does_not_settle_a_pending_result() {
        let h = harness().await;
        let id = create_simple(&h, "pending", "echo hi", ScriptMode::Command).await;
        let mgr = h.services.script_manager();
        let pending = intent_core::ScriptLastRun {
            run_id: Some("prior-run".to_string()),
            outcome: intent_core::ScriptRunOutcome::Succeeded,
            exit_code: Some(0),
            started_at: Some(now_iso()),
            stopped_at: now_iso(),
            error: None,
            started_by: None,
            exit_reason: None,
        };
        {
            let mut scripts = mgr.scripts.lock().unwrap();
            let m = scripts.get_mut(&(h.ws.clone(), id.clone())).expect("entry");
            m.pending_result = Some(pending.clone());
        }
        let store = h.services.store();
        store
            .archive_workspace_detaching_guests(&h.ws, &now_iso())
            .await
            .unwrap();
        assert!(store
            .retire_workspace_if_archived(&h.ws, &now_iso())
            .await
            .unwrap());
        let mut sub = subscribe(&h);

        let out = mgr.run(&h.ws, &id, None, Some(5)).await;
        assert!(
            matches!(out, Err(Error::WorkspaceRetired { .. })),
            "{out:?}"
        );
        assert_eq!(
            mgr.scripts
                .lock()
                .unwrap()
                .get(&(h.ws.clone(), id.clone()))
                .and_then(|m| m.pending_result.clone()),
            Some(pending),
            "pending result left unsettled"
        );
        assert!(store.latest_script_run(&h.ws, &id).await.unwrap().is_none());
        assert!(
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_millis(300)),
                sub.recv(),
            )
            .await
            .is_err(),
            "no script:* event"
        );
    }

    #[intent_test_macros::daemon_test]
    async fn script_run_max_lines_truncates_captured_output() {
        let h = harness().await;
        let id = create_simple(
            &h,
            "many",
            "for i in 1 2 3 4 5 ; do echo line-$i ; done",
            ScriptMode::Command,
        )
        .await;
        // Positive run: the timeout is a pure-liveness bound (monorepo#1630)
        // — the run returns as soon as the echo loop exits, so the long bound
        // only has to outlast a login-shell spawn stall under parallel load.
        let out = h
            .services
            .script_run(
                h.ws.clone(),
                id,
                Some(2),
                Some(LIVENESS.as_secs().cast_signed()),
            )
            .await
            .expect("run");
        let text = out["output"].as_str().unwrap_or("");
        assert!(text.contains("line-5"), "output: {text:?}");
        assert!(!text.contains("line-1"), "output: {text:?}");
    }

    #[intent_test_macros::daemon_test]
    async fn script_output_paginated_returns_items_envelope() {
        let h = harness().await;
        let id = create_simple(&h, "echo", "echo hello-pag", ScriptMode::Command).await;
        // Pure-liveness run timeout (monorepo#1630): returns on exit.
        h.services
            .script_run(
                h.ws.clone(),
                id.clone(),
                None,
                Some(LIVENESS.as_secs().cast_signed()),
            )
            .await
            .expect("run");
        let out = h
            .services
            .script_output(h.ws.clone(), id, Some(50), Some(true), None)
            .await
            .expect("output");
        assert!(out.get("items").is_some(), "envelope shape: {out:?}");
    }

    #[intent_test_macros::daemon_test]
    async fn script_output_truncated_header_shows_last_n_of_m() {
        let h = harness().await;
        let id = create_simple(
            &h,
            "many",
            "for i in 1 2 3 4 5 6 7 ; do echo line-$i ; done",
            ScriptMode::Command,
        )
        .await;
        // Pure-liveness run timeout (monorepo#1630): returns on exit.
        h.services
            .script_run(
                h.ws.clone(),
                id.clone(),
                None,
                Some(LIVENESS.as_secs().cast_signed()),
            )
            .await
            .expect("run");
        let out = h
            .services
            .script_output(h.ws.clone(), id, Some(2), None, None)
            .await
            .expect("output");
        let text = out.as_str().expect("string");
        assert!(
            text.starts_with("[showing last 2 of "),
            "truncation header: {text:?}"
        );
    }

    /// The app replays `script.output` into a terminal view, so the service
    /// keeps escape codes; only the agent-facing binding cleans them.
    #[intent_test_macros::daemon_test]
    async fn script_output_keeps_raw_escapes_for_app_replay() {
        let h = harness().await;
        let id = create_simple(
            &h,
            "colored",
            "printf '\\033[32mok\\033[0m\\n'",
            ScriptMode::Command,
        )
        .await;
        h.services
            .script_run(
                h.ws.clone(),
                id.clone(),
                None,
                Some(LIVENESS.as_secs().cast_signed()),
            )
            .await
            .expect("run");
        let out = h
            .services
            .script_output(h.ws.clone(), id, None, None, None)
            .await
            .expect("output");
        let text = out.as_str().expect("string");
        assert!(
            text.contains("\u{1b}[32mok\u{1b}[0m"),
            "raw output: {text:?}"
        );
    }

    #[intent_test_macros::daemon_test]
    async fn script_remove_kills_running_pty_and_drops_definition() {
        let h = harness().await;
        let mut sub = subscribe(&h);
        let id = create_simple(&h, "svc", SERVICE_CMD, ScriptMode::Service).await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        await_state(&mut sub, LIVENESS, |v| v["data"]["status"] == "running").await;
        let res = h
            .services
            .script_remove(h.ws.clone(), id.clone())
            .await
            .expect("remove");
        assert_eq!(res["ok"], true);
        let err = h
            .services
            .script_status(h.ws.clone(), id)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)));
    }

    // ---- teardown vs. pre-registration window (monorepo#1180) --------------

    /// Removes the pidfile a parked script wrote once the test drops it.
    struct PidFile(PathBuf);
    impl Drop for PidFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    /// A service script parked in `supervise()`'s pre-registration window:
    /// its PTY is spawned (pid captured via the pidfile) but the registry does
    /// not yet record the `PtyId`.
    struct ParkedScript {
        services: Services,
        park: Arc<SupervisePark>,
        id: String,
        pid: i64,
        _pidfile: PidFile,
    }

    /// Best-effort kill on drop so a test that fails/panics before teardown
    /// completes cannot leak the long-lived child process into CI.
    impl Drop for ParkedScript {
        fn drop(&mut self) {
            let _ = std::process::Command::new("kill")
                .args(["-9", &self.pid.to_string()])
                .stderr(std::process::Stdio::null())
                .status();
        }
    }

    /// Start a service through park-enabled services and hold `supervise()`
    /// inside the window after `pty.spawn`, before `mark_running`.
    async fn start_parked_service(h: &Harness) -> ParkedScript {
        let park = script_park("script supervise");
        let services = h.services.clone().with_script_supervise_park(park.clone());
        let pidfile = std::env::temp_dir().join(format!(
            "intentd-scriptops-pid-{}.txt",
            uuid::Uuid::new_v4()
        ));
        let cmd = format!("echo $$ > \"{}\" && exec sleep 3600", pidfile.display());
        let id = create_simple(h, "parked", &cmd, ScriptMode::Service).await;
        services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        park.wait_reached().await;
        let pid = read_pid(&pidfile).await;
        ParkedScript {
            services,
            park,
            id,
            pid,
            _pidfile: PidFile(pidfile),
        }
    }

    /// Poll the pidfile until the spawned shell has written its pid.
    async fn read_pid(path: &std::path::Path) -> i64 {
        let deadline = tokio::time::Instant::now() + LIVENESS;
        loop {
            if let Ok(s) = std::fs::read_to_string(path) {
                if let Ok(pid) = s.trim().parse::<i64>() {
                    return pid;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "pidfile never written"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn pid_alive(pid: i64) -> bool {
        std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stderr(std::process::Stdio::null())
            .status()
            .expect("run kill -0")
            .success()
    }

    /// The process spawned inside the window must die — no orphan (kill -0
    /// eventually fails; hard-fails at the liveness bound on a leak).
    async fn assert_reaped(pid: i64, context: &str) {
        let deadline = tokio::time::Instant::now() + LIVENESS;
        while pid_alive(pid) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "script process {pid} still alive {context}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Wait for teardown to reserve the predecessor (or finish) before releasing
    /// its process barrier. The entry now remains until durable settlement.
    async fn await_entry_taken<T>(
        h: &Harness,
        p: &ParkedScript,
        task: &tokio::task::JoinHandle<T>,
    ) {
        let deadline = tokio::time::Instant::now() + LIVENESS;
        loop {
            let gone = matches!(
                p.services.script_status(h.ws.clone(), p.id.clone()).await,
                Err(Error::NotFound(_))
            );
            let stopping = p
                .services
                .script_manager()
                .scripts
                .lock()
                .unwrap()
                .get(&(h.ws.clone(), p.id.clone()))
                .is_some_and(|m| m.stopped_by_user);
            if gone || stopping || task.is_finished() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "teardown never reserved the predecessor"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Regression (monorepo#1180): `script.remove` racing `supervise()`'s
    /// pre-registration window (PTY spawned, id not yet recorded) must still
    /// reap the fresh PTY. Pre-fix, `remove()` aborted the supervisor at that
    /// await point and the process leaked forever.
    #[intent_test_macros::daemon_test]
    async fn script_remove_in_pre_registration_window_reaps_fresh_pty() {
        let h = harness().await;
        let p = start_parked_service(&h).await;
        let services = p.services.clone();
        let ws = h.ws.clone();
        let sid = p.id.clone();
        let rm = intent_core::spawn_daemon(async move { services.script_remove(ws, sid).await });
        await_entry_taken(&h, &p, &rm).await;
        p.park.release();
        let res = tokio::time::timeout(LIVENESS, rm)
            .await
            .expect("remove returned before deadline")
            .expect("join")
            .expect("remove ok");
        assert_eq!(res["ok"], true);
        assert_reaped(p.pid, "after script.remove in the pre-registration window").await;
        assert!(
            h.services.pty().list_scope(h.ws.as_str()).is_empty(),
            "no PTY session left registered for the workspace"
        );
    }

    /// Regression (monorepo#1180): a `script.create` upsert racing the same
    /// window must also reap the old supervisor's fresh PTY before installing
    /// the new definition.
    #[intent_test_macros::daemon_test]
    async fn script_create_upsert_in_pre_registration_window_reaps_fresh_pty() {
        let h = harness().await;
        let p = start_parked_service(&h).await;
        let services = p.services.clone();
        let ws = h.ws.clone();
        let sid = p.id.clone();
        let up = intent_core::spawn_daemon(async move {
            services
                .script_create(
                    ws,
                    ScriptCreateParams {
                        name: "replaced".into(),
                        command: "echo hi".into(),
                        mode: ScriptMode::Command,
                        script_id: Some(sid),
                        ..Default::default()
                    },
                )
                .await
        });
        await_entry_taken(&h, &p, &up).await;
        p.park.release();
        let v = tokio::time::timeout(LIVENESS, up)
            .await
            .expect("upsert returned before deadline")
            .expect("join")
            .expect("upsert ok");
        assert_eq!(v["id"].as_str(), Some(p.id.as_str()), "upsert keeps the id");
        assert_reaped(p.pid, "after create-upsert in the pre-registration window").await;
        let st = h
            .services
            .script_status(h.ws.clone(), p.id.clone())
            .await
            .expect("status");
        assert_eq!(st["status"], "idle", "fresh entry starts idle");
    }

    async fn assert_concurrent_script_upserts_stay_consistent(
        first_scoped: bool,
        second_scoped: bool,
    ) {
        let h = harness().await;
        let p = start_parked_service(&h).await;
        let services = p.services.clone();
        let ws = h.ws.clone();
        let sid = p.id.clone();
        let first = intent_core::spawn_daemon(async move {
            services
                .script_manager()
                .create_with_scope(
                    ws,
                    ScriptCreateParams {
                        name: "first replacement".into(),
                        command: "echo first".into(),
                        script_id: Some(sid),
                        ..Default::default()
                    },
                    first_scoped,
                    None,
                )
                .await
        });
        await_entry_taken(&h, &p, &first).await;

        let services = p.services.clone();
        let ws = h.ws.clone();
        let sid = p.id.clone();
        let mut second = intent_core::spawn_daemon(async move {
            services
                .script_manager()
                .create_with_scope(
                    ws,
                    ScriptCreateParams {
                        name: "second replacement".into(),
                        command: "echo second".into(),
                        script_id: Some(sid),
                        ..Default::default()
                    },
                    second_scoped,
                    None,
                )
                .await
        });
        // Before serialization the second update completes while the first
        // awaits its predecessor; the first then overwrites only live state.
        // A serialized second update remains pending until we release the park.
        let early_second = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(1)),
            &mut second,
        )
        .await;

        // A different script in the same workspace must remain writable while
        // replacement waits for a supervisor, rather than taking a global lock.
        tokio::time::timeout(
            LIVENESS,
            h.services.script_create(
                h.ws.clone(),
                ScriptCreateParams {
                    name: "independent".into(),
                    command: "echo independent".into(),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("another script stays writable")
        .unwrap();
        p.park.release();
        tokio::time::timeout(LIVENESS, first)
            .await
            .expect("first update finishes")
            .unwrap()
            .unwrap();
        match early_second {
            Ok(result) => result.unwrap().unwrap(),
            Err(_) => tokio::time::timeout(LIVENESS, second)
                .await
                .expect("second update finishes")
                .unwrap()
                .unwrap(),
        };
        assert_reaped(p.pid, "after overlapping script replacements").await;
        let listed = h.services.script_list(h.ws.clone()).await.unwrap();
        let live = listed["scripts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|script| script["id"] == p.id)
            .unwrap();
        let persisted = h
            .services
            .store()
            .list_all_scripts()
            .await
            .unwrap()
            .into_iter()
            .find(|script| script.id == p.id)
            .unwrap();
        assert_eq!(live["command"], persisted.command);
        assert_eq!(live["command"], "echo second");
        assert_eq!(live["name"], persisted.name);
        assert_eq!(live["createdAt"], persisted.created_at);
        assert_eq!(live["updatedAt"], json!(persisted.updated_at));

        let restarted =
            crate::test_runtime::with_runtime(Services::new_isolated(h.services.store().clone()));
        assert_eq!(restarted.hydrate_scripts().await.unwrap(), 2);
        let hydrated = restarted.script_list(h.ws.clone()).await.unwrap();
        let restored = hydrated["scripts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|script| script["id"] == p.id)
            .unwrap();
        for field in ["command", "name", "createdAt", "updatedAt"] {
            assert_eq!(restored[field], live[field], "hydrated {field}");
        }
    }

    #[intent_test_macros::daemon_test]
    async fn concurrent_member_script_upserts_keep_saved_and_live_definitions_consistent() {
        assert_concurrent_script_upserts_stay_consistent(true, true).await;
    }

    #[intent_test_macros::daemon_test]
    async fn concurrent_owner_and_member_script_upserts_keep_saved_and_live_definitions_consistent()
    {
        assert_concurrent_script_upserts_stay_consistent(true, false).await;
        assert_concurrent_script_upserts_stay_consistent(false, true).await;
    }

    async fn create_or_remove_script(
        services: Services,
        workspace: WorkspaceId,
        id: String,
        caller: intent_core::Caller,
        remove: bool,
    ) -> Result<Value> {
        intent_core::with_caller(caller, async {
            if remove {
                services.script_remove(workspace, id).await
            } else {
                services
                    .script_create(
                        workspace,
                        ScriptCreateParams {
                            name: "replacement".into(),
                            command: "echo replacement".into(),
                            script_id: Some(id),
                            ..Default::default()
                        },
                    )
                    .await
            }
        })
        .await
    }

    async fn assert_create_remove_ordering(first_remove: bool, first_member: bool) {
        use intent_core::{Caller, HostRole, PrincipalId};
        let h = harness().await;
        let p = start_parked_service(&h).await;
        let mut member = h.services.store().get_primary_principal().await.unwrap();
        member.id = PrincipalId::new();
        member.is_primary = false;
        h.services.store().upsert_principal(&member).await.unwrap();
        sqlx::query("INSERT INTO host_member(principal_id,added_at) VALUES (?,?)")
            .bind(member.id.as_str())
            .bind(now_iso())
            .execute(h.services.store().write_pool())
            .await
            .unwrap();
        let caller = |is_member| {
            if is_member {
                Caller::Wire {
                    principal_id: member.id.clone(),
                    host_role: HostRole::Member,
                }
            } else {
                Caller::Daemon
            }
        };
        let first = intent_core::spawn_daemon(create_or_remove_script(
            p.services.clone(),
            h.ws.clone(),
            p.id.clone(),
            caller(first_member),
            first_remove,
        ));
        await_entry_taken(&h, &p, &first).await;
        let mut second = intent_core::spawn_daemon(create_or_remove_script(
            p.services.clone(),
            h.ws.clone(),
            p.id.clone(),
            caller(!first_member),
            !first_remove,
        ));
        let early_second = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(1)),
            &mut second,
        )
        .await;
        tokio::time::timeout(LIVENESS, async {
            let independent =
                create_simple(&h, "independent", "echo independent", ScriptMode::Command).await;
            h.services
                .script_remove(h.ws.clone(), independent)
                .await
                .unwrap();
        })
        .await
        .expect("unrelated script mutations remain responsive");
        p.park.release();
        tokio::time::timeout(LIVENESS, first)
            .await
            .expect("first mutation finishes")
            .unwrap()
            .unwrap();
        let second = match early_second {
            Ok(result) => result,
            Err(_) => tokio::time::timeout(LIVENESS, second)
                .await
                .expect("second mutation finishes"),
        };
        assert_reaped(p.pid, "after overlapping create and remove").await;
        second.unwrap().unwrap();
        let live = h.services.script_list(h.ws.clone()).await.unwrap();
        let persisted = h.services.store().list_all_scripts().await.unwrap();
        let restarted =
            crate::test_runtime::with_runtime(Services::new_isolated(h.services.store().clone()));
        restarted.hydrate_scripts().await.unwrap();
        let restored = restarted.script_list(h.ws.clone()).await.unwrap();
        if first_remove {
            assert_eq!(persisted.len(), 1, "a later create must remain durable");
            assert_eq!(persisted[0].command, "echo replacement");
            assert_eq!(live["scripts"][0]["command"], "echo replacement");
            assert_eq!(restored["scripts"][0]["command"], "echo replacement");
        } else {
            assert!(persisted.is_empty(), "a later remove must remain durable");
            assert!(live["scripts"].as_array().unwrap().is_empty());
            assert!(restored["scripts"].as_array().unwrap().is_empty());
        }
    }

    #[intent_test_macros::daemon_test]
    async fn member_remove_and_owner_create_preserve_mutation_order() {
        assert_create_remove_ordering(true, true).await;
        assert_create_remove_ordering(false, false).await;
    }

    #[intent_test_macros::daemon_test]
    async fn owner_remove_and_member_create_preserve_mutation_order() {
        assert_create_remove_ordering(true, false).await;
        assert_create_remove_ordering(false, true).await;
    }

    /// Two workspaces mint the same client-supplied `scriptId` concurrently
    /// (`"dev"`) — the registry is composite-keyed by `(workspace_id, script_id)`,
    /// so both survive, `script.list` is workspace-partitioned, and
    /// `script.status` / `script.remove` from workspace A never touches workspace
    /// B's script (no cross-workspace takeover).
    #[intent_test_macros::daemon_test]
    async fn same_script_id_across_workspaces_does_not_collide() {
        let h = harness().await;
        let ws_b = WorkspaceId::new();
        h.services
            .store()
            .insert_workspace(&workspace(&ws_b, None))
            .await
            .expect("ws-b");
        let params = |name: &str| ScriptCreateParams {
            name: name.to_string(),
            command: "echo hi".into(),
            mode: ScriptMode::Command,
            script_id: Some("dev".to_string()),
            ..Default::default()
        };
        h.services
            .script_create(h.ws.clone(), params("dev-a"))
            .await
            .expect("create a");
        h.services
            .script_create(ws_b.clone(), params("dev-b"))
            .await
            .expect("create b");
        // Each list is workspace-partitioned and sees exactly its own `dev`.
        let list_a = h.services.script_list(h.ws.clone()).await.expect("list a");
        let list_b = h.services.script_list(ws_b.clone()).await.expect("list b");
        let names_a: Vec<&str> = list_a["scripts"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|s| s["name"].as_str())
            .collect();
        let names_b: Vec<&str> = list_b["scripts"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|s| s["name"].as_str())
            .collect();
        assert_eq!(names_a, vec!["dev-a"]);
        assert_eq!(names_b, vec!["dev-b"]);
        // Removing from workspace A leaves workspace B's `dev` intact.
        h.services
            .script_remove(h.ws.clone(), "dev".into())
            .await
            .expect("remove a");
        let list_a = h.services.script_list(h.ws.clone()).await.expect("list a");
        assert!(list_a["scripts"].as_array().unwrap().is_empty());
        let st_b = h
            .services
            .script_status(ws_b.clone(), "dev".into())
            .await
            .expect("status b survives");
        assert_eq!(st_b["status"], "idle");
        // Workspace A can no longer see or mutate workspace B's `dev`.
        let err = h
            .services
            .script_status(h.ws.clone(), "dev".into())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)));
        let err = h
            .services
            .script_remove(h.ws.clone(), "dev".into())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)));
    }

    #[intent_test_macros::daemon_test]
    async fn supervise_records_cwd_escape_error_via_fail_path() {
        let h = harness_with_worktree(true).await;
        let mut sub = subscribe(&h);
        let id = hydrate_legacy_script(
            &h,
            ScriptCreateParams {
                name: "bad-cwd".into(),
                command: "echo never".into(),
                mode: ScriptMode::Service,
                cwd: Some("../escape".into()),
                ..Default::default()
            },
        )
        .await;
        h.services
            .script_start(h.ws.clone(), id.clone())
            .await
            .expect("start");
        let ev = await_state(&mut sub, LIVENESS, |v| {
            v["data"]["status"] == "exited" && v["data"].get("error").is_some()
        })
        .await;
        let err = ev["data"]["error"].as_str().unwrap_or("");
        assert!(
            err.contains("escapes workspace root"),
            "fail() error surfaces cwd escape: {err:?}"
        );
        let st = h
            .services
            .script_status(h.ws.clone(), id)
            .await
            .expect("status");
        assert_eq!(st["status"], "exited");
        assert_eq!(st["error"], err);
    }
}

#[cfg(test)]
/// `script.*` reconciled onto the same PTY host (§5.8, §12.2): command one-shot
/// `script.run`, service auto-restart/backoff, dev-server URL detection on
/// `script:state`, and a terminal attaching to a running script's PTY.
#[cfg(unix)]
mod script_tests;

#[cfg(test)]
#[cfg(unix)]
mod readiness_service_tests;
