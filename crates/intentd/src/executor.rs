//! The executor service: runs other daemons' (backends') remote agents
//! inside this regular daemon, over the executor link the daemon's own WSS
//! listener serves at `/node/link` and `/node/git`.
//!
//! Each executor credential (one per backend) gets its own storage under
//! `<data_dir>/executor/<credentialId>/` (journal, checkout caches, agent
//! records; the worktrees go in a short work dir, see [`storage`]), runner
//! and git sessions, opened when its backend first
//! binds. Every remote agent counts against the machine's shared agent
//! limits (the process registry's cap and memory budget, shared with local
//! agents); a launch they deny is refused with `node-capacity`, never
//! queued. Providers resolve exactly as a local agent's do. Remote agents
//! never get workspace or agent rows in this daemon's store.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use anyhow::bail;
use tokio::sync::mpsc;

use intent_core::link_traffic::LinkTraffic;
use intent_core::machines::{ExecutorCredential, ExecutorLiveStatus, ExecutorLiveness};
use intent_core::node_link::{
    LinkFrame, LinkHello, LinkWelcome, MachineCapabilities, ProviderCapability,
};
use intent_core::nodes::{NodeArch, NodeOs};
use intent_core::placement::AgentPlatform;
use intent_core::ExecutorCredentialId;
use intent_git::node_git::{CheckoutCache, NodeGit};
use intent_nodes::journal::Journal;
use intent_transport::node_link::{
    serve_helpers_with, ExecutorHost, HelperCredential, NodeConnection, NodeGitSessions, NodeLink,
};

mod checkout;
mod forge;
mod mcp_proxy;
mod runner;
mod scripts;
mod session;
mod setup;
mod skills;
mod storage;
mod terminals;
#[cfg(test)]
mod test_link;
mod workspace_api;

use runner::{Admission, MachineLaunch, ProviderLaunch};

use checkout::GitCheckouts;
use runner::{Runner, RunnerConfig};
use storage::Storage;

/// Where the executor service keeps its per-credential storage.
const EXECUTOR_DIR: &str = "executor";

/// What the machine reports about itself besides its agents. Reads are
/// cached and never block (the link server calls them under its lock).
pub(crate) trait MachineReport: Send + Sync {
    /// Each provider's status and models, as last observed.
    fn providers(&self) -> Vec<ProviderCapability>;
    /// The listener's direct hosts and tailcat address, as last observed.
    fn routes(&self) -> (Vec<String>, Option<String>);
    /// Observe the providers and routes again.
    fn refresh(&self) -> intent_core::BoxFuture<'_, ()>;
    /// Before the first full report: fill the provider list with what is
    /// cheap to know (launch resolution only). Never blocks for long.
    fn prime(&self) {}
    /// A launch without a profile failed because `provider`'s default
    /// account is not signed in.
    fn launch_auth_failed(&self, provider: &str);
    /// The machine's enabled providers may have changed: drop the ones now
    /// disabled from the cached list and add the ones now enabled with what
    /// is cheap to know, keeping what was observed of the others. Never
    /// blocks for long.
    fn reconcile(&self);
    /// The providers the machine's own settings turn off, read from the
    /// current settings. Never blocks for long.
    fn disabled_providers(&self) -> Vec<String>;
}

/// The providers the machine's settings turn off, as the capabilities report
/// last followed them. The loop compares the effective set rather than
/// reading a settings change's paths: the settings watch keeps only the
/// newest change, a change seen while the loop could not act must still be
/// reported, and a `model.defaultProvider` change can turn an unset provider
/// on or off.
pub(crate) struct EnabledWatch(Vec<String>);

impl EnabledWatch {
    pub(crate) fn new(current: Vec<String>) -> Self {
        Self(current)
    }

    /// Whether `current` differs from what the report last followed; if so,
    /// it is what the report follows from now on.
    pub(crate) fn take_change(&mut self, current: Vec<String>) -> bool {
        if current == self.0 {
            return false;
        }
        self.0 = current;
        true
    }
}

/// The cached provider list against `enabled_now` (every enabled provider
/// with its launch status only): in `enabled_now`'s order, each provider's
/// cached entry when there is one, else its launch-status entry.
pub(crate) fn reconcile_providers(
    cached: &[ProviderCapability],
    enabled_now: Vec<ProviderCapability>,
) -> Vec<ProviderCapability> {
    enabled_now
        .into_iter()
        .map(|fresh| {
            cached
                .iter()
                .find(|old| old.id == fresh.id)
                .cloned()
                .unwrap_or(fresh)
        })
        .collect()
}

/// What the executor service is built from.
pub(crate) struct ExecutorDeps {
    pub data_dir: PathBuf,
    /// Resolves the base of the agents' and workspace homes' work dirs
    /// (`remoteAgents.workDir` / `INTENTD_EXECUTOR_WORK_DIR` /
    /// `<workspace.worktreesLocation>/w` / `~/.intentd/w`); returning
    /// `Ok(None)` keeps checkouts in the data dir.
    pub work_base: storage::WorkBaseResolver,
    /// This daemon's id: a bind must name it as `nodeId`.
    pub node_id: String,
    pub admission: Arc<dyn Admission>,
    pub launch: Arc<dyn MachineLaunch>,
    /// Runs the quick actions backends send (nodeProtocol 18).
    pub one_shot: Option<Arc<dyn runner::MachineOneShot>>,
    pub node_invite: Option<Arc<dyn runner::MachineNodeInvite>>,
    /// Answers the home calls backends send (nodeProtocol 19).
    pub home_records: Option<Arc<dyn runner::HomeRecords>>,
    pub report: Arc<dyn MachineReport>,
    /// The intentd executable: the `git-remote-intent` helper and the
    /// agents' `mcp-bridge`.
    pub executable: PathBuf,
    /// The credentials still active in the store, read when the
    /// revocation feed lagged and may have dropped a revocation.
    pub active_credentials: ActiveCredentials,
    /// The daemon's link traffic capture: every backend's link is recorded
    /// in it while the owner captures.
    pub link_traffic: Option<Arc<LinkTraffic>>,
    /// Samples the host's CPU and memory for the report's `resources`.
    pub resources: HostSample,
    /// Reads the effective `remoteAgents.purgeIdleAfterDays` setting live
    /// (`None` = off).
    pub purge_idle_after_days: PurgeIdleDays,
}

/// Reads the effective idle cleanup window in days (`None` = disabled).
pub(crate) type PurgeIdleDays = Arc<dyn Fn() -> Option<u32> + Send + Sync>;

/// Samples the whole host's CPU and memory use; `None` where the platform
/// reports none.
pub(crate) type HostSample =
    Arc<dyn Fn() -> Option<intent_core::node_link::HostResources> + Send + Sync>;

/// What the load watch last saw and reported.
#[derive(Debug, Default)]
pub(crate) struct LoadState {
    /// The running-agent count the previous check saw.
    pub count: Option<u32>,
    /// Whether the previous check's report would refuse a launch.
    pub refuses: bool,
    /// The resources the last push carried.
    pub reported: Option<intent_core::node_link::HostResources>,
    /// When the last push went out.
    pub pushed_at: Option<std::time::Instant>,
}

/// Points CPU or memory use must move by before a resources-only push.
const RESOURCES_THRESHOLD: u8 = 5;

/// The shortest gap between two pushes made for resources alone.
const RESOURCES_PUSH_GAP: std::time::Duration = std::time::Duration::from_secs(10);

/// Reads the active executor credentials.
pub(crate) type ActiveCredentials = Arc<
    dyn Fn() -> intent_core::BoxFuture<
            'static,
            intent_core::Result<std::collections::HashSet<ExecutorCredentialId>>,
        > + Send
        + Sync,
>;

/// Builds a backend's checkouts from its storage and git cache.
type MakeCheckouts = fn(Arc<Storage>, CheckoutCache) -> Arc<dyn checkout::Checkouts>;

/// One backend's agents on this machine.
struct Backend {
    runner: Runner,
    /// The backend these agents run for, from its credential.
    owner: intent_services::RemoteOwner,
    git_sessions: NodeGitSessions,
    links: Vec<NodeLink>,
    sessions: Vec<tokio::task::JoinHandle<()>>,
    helpers: tokio::task::JoinHandle<()>,
    _storage: Arc<Storage>,
}

impl ExecutorService {
    /// The runners of the backends linked now (test seam).
    #[cfg(test)]
    fn runners_for_test(&self) -> Vec<Runner> {
        lock(&self.backends)
            .values()
            .map(|backend| backend.runner.clone())
            .collect()
    }
}

/// The running executor service. Cloning the `Arc` shares it.
pub(crate) struct ExecutorService {
    deps: ExecutorDeps,
    platform: AgentPlatform,
    make_checkouts: MakeCheckouts,
    backends: Mutex<HashMap<ExecutorCredentialId, Backend>>,
    /// Legacy work bases that startup migration could not durably persist into
    /// `<root>/legacy-work-bases` (e.g. temporarily read-only/full metadata dir),
    /// keyed by credential id so `open_backend` and `remove_storage` retain them.
    retained_legacy_bases: Mutex<HashMap<ExecutorCredentialId, Vec<PathBuf>>>,
    accepted: mpsc::UnboundedSender<(ExecutorCredential, NodeConnection)>,
    worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
    refresher: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Pushes the report when the running-agent count changes.
    load_watch: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Periodically purges idle remote agent checkouts and workspace homes.
    idle_cleaner: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Serializes opening an unopened credential's storage with offline idle
    /// sweeps so the exclusive storage lock never races an incoming bind.
    credential_open: tokio::sync::Mutex<()>,
    /// The host's latest CPU and memory sample, for the report.
    resources: Mutex<Option<intent_core::node_link::HostResources>>,
    /// What the load watch last saw and pushed.
    load: Mutex<LoadState>,
    /// Revoked backends being stopped; shutdown waits for them, so a
    /// backend taken out of `backends` is never abandoned half-stopped.
    stopping: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// Latched at the start of [`Self::shutdown`] so `/node/*` refuses new
    /// binds while existing links drain and close before `wss_stop`.
    shutting_down: std::sync::atomic::AtomicBool,
    /// Test seam: `revoked()` signals the first sender once it has taken
    /// the backend out, then waits on the receiver before registering its
    /// stop.
    #[cfg(test)]
    revoke_pause: Mutex<Option<RevokePause>>,
}

#[cfg(test)]
type RevokePause = (
    std::sync::mpsc::SyncSender<()>,
    std::sync::mpsc::Receiver<()>,
);

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl ExecutorService {
    /// Start the service. `revocations` (the store's revocation feed) stops
    /// a revoked backend's agents.
    pub(crate) fn start(
        deps: ExecutorDeps,
        revocations: Option<tokio::sync::broadcast::Receiver<ExecutorCredentialId>>,
    ) -> anyhow::Result<Arc<Self>> {
        Self::start_with_checkouts(deps, revocations, |storage, cache| {
            Arc::new(GitCheckouts::new(cache, storage))
        })
    }

    fn start_with_checkouts(
        deps: ExecutorDeps,
        revocations: Option<tokio::sync::broadcast::Receiver<ExecutorCredentialId>>,
        make_checkouts: MakeCheckouts,
    ) -> anyhow::Result<Arc<Self>> {
        let platform = host_platform()?;
        let (tx, rx) = mpsc::unbounded_channel();
        let service = Arc::new(Self {
            deps,
            platform,
            make_checkouts,
            backends: Mutex::new(HashMap::new()),
            retained_legacy_bases: Mutex::new(HashMap::new()),
            accepted: tx,
            worker: Mutex::new(None),
            refresher: Mutex::new(None),
            load_watch: Mutex::new(None),
            idle_cleaner: Mutex::new(None),
            credential_open: tokio::sync::Mutex::new(()),
            resources: Mutex::new(None),
            load: Mutex::new(LoadState::default()),
            stopping: Mutex::new(Vec::new()),
            shutting_down: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            revoke_pause: Mutex::new(None),
        });
        // caller-binding: allow — the executor service's own connection worker
        let worker = tokio::spawn(serve_connections(Arc::downgrade(&service), rx, revocations));
        *lock(&service.worker) = Some(worker);
        // caller-binding: allow — the executor service's own load watch
        let load_watch = tokio::spawn(watch_load(Arc::downgrade(&service)));
        *lock(&service.load_watch) = Some(load_watch);
        // caller-binding: allow — the executor service's periodic idle workspace cleanup
        let idle_cleaner = tokio::spawn(watch_idle_workspaces(Arc::downgrade(&service)));
        *lock(&service.idle_cleaner) = Some(idle_cleaner);
        // caller-binding: allow — one-time startup cleanup of revoked credentials' storage
        tokio::spawn({
            let service = Arc::downgrade(&service);
            async move {
                if let Some(service) = service.upgrade() {
                    service.remove_inactive_storage().await;
                }
            }
        });
        Ok(service)
    }

    /// Stop every backend's agents (the daemon is stopping), each one's last
    /// work pushed before its backend's links close. Run it before the WSS
    /// listener stops, which closes those links.
    pub(crate) async fn shutdown(&self) {
        self.shutting_down
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let tasks: Vec<_> = [
            lock(&self.worker).take(),
            lock(&self.refresher).take(),
            lock(&self.load_watch).take(),
            lock(&self.idle_cleaner).take(),
        ]
        .into_iter()
        .flatten()
        .collect();
        // Abort, then wait until each task has actually stopped: a poll
        // already running on another thread finishes first, so a worker
        // midway through `revoked()` has registered its stop before the
        // collections below are drained.
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
        // Together, so the whole stop takes one drain, not one per backend.
        let backends: Vec<_> = lock(&self.backends)
            .drain()
            .map(|(_, backend)| {
                // caller-binding: allow — stops one backend's agents; shutdown joins it
                tokio::spawn(stop_backend_for_shutdown(backend))
            })
            .collect();
        for backend in backends {
            let _ = backend.await;
        }
        let stopping = std::mem::take(&mut *lock(&self.stopping));
        for task in stopping {
            let _ = task.await;
        }
    }

    /// The capabilities report: platform, version, the shared limits and
    /// their use, the cached provider list and the providers switched off
    /// in this machine's settings. Until the first full report
    /// lands, the list is primed with what is cheap to know, so a backend
    /// binding right after its first mint sees the providers.
    fn capabilities(&self) -> MachineCapabilities {
        self.deps.report.prime();
        let mut capabilities = MachineCapabilities::new(
            self.platform,
            env!("CARGO_PKG_VERSION"),
            0,
            intent_core::now_iso(),
        );
        capabilities.capacity = self.deps.admission.capacity();
        capabilities.resources = {
            let mut latest = lock(&self.resources);
            if latest.is_none() {
                *latest = (self.deps.resources)();
            }
            *latest
        };
        capabilities.providers = self.deps.report.providers();
        // An id is never in both lists, even while the cached list has not
        // caught up with a settings change yet.
        capabilities.disabled_providers = self
            .deps
            .report
            .disabled_providers()
            .into_iter()
            .filter(|id| !capabilities.providers.iter().any(|p| p.id == *id))
            .collect();
        capabilities.homes = (!self.deps.launch.allows_homes()).then_some(false);
        capabilities
    }

    /// The machine's enabled providers changed: send every live backend
    /// link the reconciled report at once, then the fully refreshed one, so
    /// a backend stops offering a provider disabled here (or offers one
    /// enabled again) without waiting for its next capabilities request.
    pub(crate) async fn enabled_providers_changed(&self) {
        self.deps.report.reconcile();
        self.push_capabilities().await;
        self.deps.report.refresh().await;
        self.push_capabilities().await;
    }

    /// Rebuild the full report (in the background or for a backend's
    /// capabilities request) and, when its providers changed, send it
    /// unasked on every live backend link. The first full report after a
    /// bind replaces the primed one (no models yet), which every other
    /// backend would otherwise keep until its own next request.
    pub(crate) async fn refresh_report(&self) {
        let before = self.deps.report.providers();
        self.deps.report.refresh().await;
        if self.deps.report.providers() != before {
            self.push_capabilities().await;
        }
    }

    /// Sample the host, then push the report on every live backend link
    /// when the running-agent count differs from the one the previous check
    /// saw, when whether the report would refuse a launch flipped, or when CPU or memory moved [`RESOURCES_THRESHOLD`] points from
    /// the last pushed sample and the last push is [`RESOURCES_PUSH_GAP`]
    /// old, against what the links last got (the first bind's `welcome`
    /// sets the baseline). Nothing is sampled or pushed while no link is
    /// live; a change meanwhile is pushed at the next check with one.
    pub(crate) async fn push_load_change(&self) {
        let capacity = self.deps.admission.capacity();
        let count = capacity.running_agents;
        let refuses = capacity.refusal().is_some();
        if !self.has_live_link() {
            // Nothing to push to, and nothing to sample for: the next bind's
            // `welcome` samples afresh and sets the baseline.
            *lock(&self.resources) = None;
            return;
        }
        let sample = (self.deps.resources)();
        *lock(&self.resources) = sample;
        let now = std::time::Instant::now();
        let push = {
            let mut state = lock(&self.load);
            let flipped = std::mem::replace(&mut state.refuses, refuses) != refuses;
            let Some(before) = state.count.replace(count) else {
                state.reported = sample;
                return;
            };
            let resources_moved = sample.is_some_and(|sample| {
                sample.moved_from(state.reported.as_ref(), RESOURCES_THRESHOLD)
            }) && state
                .pushed_at
                .is_none_or(|at| now.saturating_duration_since(at) >= RESOURCES_PUSH_GAP);
            let push = before != count || flipped || resources_moved;
            if push {
                state.reported = sample;
                state.pushed_at = Some(now);
            }
            push
        };
        if push {
            self.push_capabilities().await;
        }
    }

    /// The load watch's state, for tests.
    #[cfg(test)]
    pub(crate) fn load_state(&self) -> std::sync::MutexGuard<'_, LoadState> {
        lock(&self.load)
    }

    /// Whether any backend holds a live link to this machine.
    fn has_live_link(&self) -> bool {
        lock(&self.backends)
            .values()
            .flat_map(|backend| backend.links.iter())
            .any(|link| !link.is_closed())
    }

    /// Send the current report, unasked, on every live backend link.
    async fn push_capabilities(&self) {
        let links: Vec<NodeLink> = lock(&self.backends)
            .values()
            .flat_map(|backend| backend.links.iter())
            .filter(|link| !link.is_closed())
            .cloned()
            .collect();
        if links.is_empty() {
            return;
        }
        let capabilities = self.capabilities();
        for link in links {
            let _ = link
                .send(&LinkFrame::CapabilitiesReply {
                    capabilities: capabilities.clone(),
                })
                .await;
        }
    }

    /// Open `credential`'s storage, journal and runner.
    async fn open_backend(&self, credential: &ExecutorCredential) -> anyhow::Result<Backend> {
        let owner = intent_services::RemoteOwner {
            backend_id: credential.backend_id.clone(),
            backend_name: credential.backend_name.clone(),
        };
        let credential = &credential.id;
        if !storage::valid_id(&credential.0) {
            bail!("executor credential id is not a safe path component");
        }
        let base = self.deps.data_dir.join(EXECUTOR_DIR);
        let root = base.join(&credential.0);
        let id = credential.0.clone();
        let work_base = self.deps.work_base.clone();
        let data_dir = self.deps.data_dir.clone();
        let retained_legacy = self.retained_legacy_bases_for(credential)?;
        let storage = Arc::new(
            tokio::task::spawn_blocking(move || {
                let socket = storage::git_socket_path(&base, &id, &storage::runtime_base())?;
                Ok::<_, anyhow::Error>(
                    Storage::open(&root, Some(socket))?
                        .with_work_base_resolver(work_base)
                        .with_known_work_bases_dir(data_dir)
                        .with_retained_legacy_bases(&retained_legacy),
                )
            })
            .await??,
        );
        let socket = storage.git_socket();
        let journal_dir = storage.journal_dir();
        let journal = tokio::task::spawn_blocking(move || Journal::open(&journal_dir)).await??;
        let helper_dir = storage.helper_dir();
        NodeGit::install_helper(&helper_dir, &self.deps.executable)
            .map_err(|e| anyhow::anyhow!("install the git-remote-intent helper: {e}"))?;
        match std::fs::remove_file(&socket) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => bail!("remove the stale git socket {}: {e}", socket.display()),
        }
        let git_listener = tokio::net::UnixListener::bind(&socket)
            .map_err(|e| anyhow::anyhow!("bind the git socket {}: {e}", socket.display()))?;
        let git_sessions = NodeGitSessions::new();
        let checkouts = (self.make_checkouts)(
            storage.clone(),
            CheckoutCache::new(
                storage.cache_dir(),
                NodeGit::new(helper_dir.clone(), socket.clone()),
            ),
        );
        let runner = Runner::new(RunnerConfig {
            one_shot: self.deps.one_shot.clone(),
            node_invite: self.deps.node_invite.clone(),
            home_records: self.deps.home_records.clone(),
            admission: Arc::new(Scoped {
                credential: credential.clone(),
                admission: self.deps.admission.clone(),
            }),
            launch: self.deps.launch.clone(),
            checkouts,
            journal,
            home: machine_home(),
            mcp_bridge_exe: self.deps.executable.clone(),
            git_socket: Some(socket),
            pull_staging: storage.pull_staging_dir(),
            forge_git: Some(runner::ForgeGit {
                helper_dir,
                sessions: git_sessions.clone(),
            }),
            auth_failed: {
                let report = self.deps.report.clone();
                Arc::new(move |provider: &str| report.launch_auth_failed(provider))
            },
        });
        // The live forge token for `intentd git-credential --node`
        // (nodeProtocol 15); the socket is the user's own.
        let forge = runner.forge_token();
        // GitLab's (nodeProtocol 24) only for the held instance's host.
        let credential: HelperCredential = Arc::new(move |host: &str| {
            forge
                .credential(host)
                .map(|(_, token)| intent_core::node_link::SecretValue::from(token))
        });
        // caller-binding: allow — machine-local git helper socket for one backend's agents
        let helpers = tokio::spawn(serve_helpers_with(
            git_listener,
            git_sessions.clone(),
            Some(credential),
        ));
        Ok(Backend {
            runner,
            owner,
            git_sessions,
            links: Vec::new(),
            sessions: Vec::new(),
            helpers,
            _storage: storage,
        })
    }

    /// Hand an admitted connection to its backend, opening it first.
    async fn take(self: &Arc<Self>, credential: ExecutorCredential, connection: NodeConnection) {
        if !lock(&self.backends).contains_key(&credential.id) {
            let _opening = self.credential_open.lock().await;
            if !lock(&self.backends).contains_key(&credential.id) {
                match self.open_backend(&credential).await {
                    Ok(backend) => {
                        lock(&self.backends).insert(credential.id.clone(), backend);
                    }
                    Err(error) => {
                        tracing::warn!(%error, "executor: backend storage could not be opened");
                        close(connection);
                        return;
                    }
                }
            }
        }
        let mut backends = lock(&self.backends);
        let Some(backend) = backends.get_mut(&credential.id) else {
            close(connection);
            return;
        };
        match connection {
            NodeConnection::Link {
                link,
                events,
                hello,
            } => {
                tracing::info!(
                    generation = hello.binding.generation.0,
                    "executor: backend bound"
                );
                backend.links.retain(|old| !old.is_closed());
                backend.links.push(link.clone());
                backend.sessions.retain(|s| !s.is_finished());
                let report: session::Report = {
                    let service = Arc::downgrade(self);
                    let platform = self.platform;
                    Arc::new(move || {
                        let service = service.clone();
                        Box::pin(async move {
                            match service.upgrade() {
                                Some(service) => {
                                    // A changed report reaches the other
                                    // links too, not only this reply.
                                    service.refresh_report().await;
                                    service.capabilities()
                                }
                                // The daemon is stopping.
                                None => MachineCapabilities::new(
                                    platform,
                                    env!("CARGO_PKG_VERSION"),
                                    0,
                                    intent_core::now_iso(),
                                ),
                            }
                        })
                    })
                };
                // caller-binding: allow — one bound executor link's session
                backend.sessions.push(tokio::spawn(session::serve_link(
                    backend.runner.clone(),
                    link,
                    events,
                    hello,
                    report,
                )));
                // At every bind, the storage of credentials no longer active
                // (revoked, or unknown to this machine) goes; another
                // backend's active credential is never touched.
                let service = Arc::downgrade(self);
                // caller-binding: allow — node-local cleanup of revoked credentials' storage
                tokio::spawn(async move {
                    if let Some(service) = service.upgrade() {
                        service.remove_inactive_storage().await;
                    }
                });
            }
            NodeConnection::Git(git) => {
                tracing::info!("executor: backend's git connection bound");
                backend.git_sessions.attach(git);
            }
        }
    }

    /// Every running agent's provider process pid, tagged with the backend
    /// it runs for, for the memory sampler.
    pub(crate) fn agent_roots(&self) -> Vec<intent_services::RemoteAgentRoot> {
        lock(&self.backends)
            .values()
            .flat_map(|backend| backend.runner.agent_roots(&backend.owner))
            .collect()
    }

    /// Every linked backend's work here now (see [`RemoteWork`]).
    pub(crate) fn work(&self) -> RemoteWork {
        lock(&self.backends)
            .values()
            .map(|backend| backend.runner.work())
            .fold(RemoteWork::default(), |sum, work| RemoteWork {
                turns: sum.turns + work.turns,
                scripts: sum.scripts + work.scripts,
                workers: sum.workers + work.workers,
                starting: sum.starting + work.starting,
                homes: sum.homes + work.homes,
                one_shots: sum.one_shots + work.one_shots,
            })
    }

    /// What each backend's runner waits on now (`system.status.runnerWaits`).
    pub(crate) fn runner_waits(&self) -> Vec<intent_transport::RunnerWaits> {
        let runners: Vec<(String, Runner)> = lock(&self.backends)
            .values()
            .map(|backend| (backend.owner.backend_name.clone(), backend.runner.clone()))
            .collect();
        let mut waits: Vec<_> = runners
            .iter()
            .map(|(name, runner)| runner.waits(name))
            .collect();
        waits.sort_by(|a, b| a.backend.cmp(&b.backend));
        waits
    }

    /// How many backends hold an open inbound link to this machine now.
    pub(crate) fn linked_backends(&self) -> usize {
        lock(&self.backends)
            .values()
            .filter(|backend| backend.links.iter().any(|link| !link.is_closed()))
            .count()
    }

    /// Legacy work bases retained for `credential`: in-memory unpersisted
    /// bases for this credential plus any durable last-known runner work bases
    /// recorded in `<data_dir>/executor-work-bases`. Propagates non-`NotFound`
    /// read errors so callers fail closed instead of proceeding with an
    /// incomplete base set.
    fn retained_legacy_bases_for(
        &self,
        credential: &ExecutorCredentialId,
    ) -> anyhow::Result<Vec<PathBuf>> {
        let mut bases = lock(&self.retained_legacy_bases)
            .get(credential)
            .cloned()
            .unwrap_or_default();
        for base in storage::read_known_work_bases(&self.deps.data_dir)? {
            if !bases.contains(&base) {
                bases.push(base);
            }
        }
        Ok(bases)
    }

    /// Stop a revoked backend's agents and close its links, then (when
    /// `forget`: the credential is known to be revoked, not merely
    /// unreadable) remove its storage, checkouts included. The stop runs as
    /// a tracked task, so a shutdown racing it still waits for it.
    fn revoked(&self, credential: &ExecutorCredentialId, forget: bool) {
        let backend = lock(&self.backends).remove(credential);
        let root = (forget && storage::valid_id(&credential.0))
            .then(|| self.deps.data_dir.join(EXECUTOR_DIR).join(&credential.0));
        let work_base = (self.deps.work_base)().ok().flatten();
        let data_dir = self.deps.data_dir.clone();
        let in_memory_retained = lock(&self.retained_legacy_bases)
            .get(credential)
            .cloned()
            .unwrap_or_default();
        #[cfg(test)]
        if backend.is_some() {
            let pause = lock(&self.revoke_pause).take();
            if let Some((removed, resume)) = pause {
                let _ = removed.send(());
                let _ = resume.recv();
            }
        }
        if backend.is_none() && root.is_none() {
            return;
        }
        tracing::info!("executor: credential revoked; stopping its agents");
        let mut stopping = lock(&self.stopping);
        stopping.retain(|task| !task.is_finished());
        // caller-binding: allow — stops one revoked backend's agents; shutdown joins it
        stopping.push(tokio::spawn(async move {
            if let Some(backend) = backend {
                stop_backend(backend).await;
            }
            if let Some(root) = root {
                remove_storage(root, work_base, data_dir, in_memory_retained).await;
            }
        }));
    }

    /// At start: remove the storage of every credential that is no longer
    /// active (revoked, or unknown to the store), unless its backend is
    /// open. The directories are listed before the active credentials are
    /// read, so a credential minted and bound meanwhile is never touched.
    pub(crate) async fn remove_inactive_storage(&self) {
        let base = self.deps.data_dir.join(EXECUTOR_DIR);
        let listed: Vec<String> = match std::fs::read_dir(&base) {
            Ok(entries) => entries
                .filter_map(std::result::Result::ok)
                .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
                .filter_map(|entry| entry.file_name().into_string().ok())
                .filter(|name| storage::valid_id(name))
                .collect(),
            Err(_) => return,
        };
        let active = match (self.deps.active_credentials)().await {
            Ok(active) => active,
            Err(error) => {
                tracing::warn!(%error, "executor: cannot read executor credentials; keeping their storage");
                return;
            }
        };
        for name in listed {
            let id = ExecutorCredentialId::from(name.clone());
            if active.contains(&id) || lock(&self.backends).contains_key(&id) {
                continue;
            }
            let retained_legacy = match self.retained_legacy_bases_for(&id) {
                Ok(bases) => bases,
                Err(error) => {
                    tracing::warn!(
                        %error,
                        "executor: cannot read known runner work bases; deferring inactive storage cleanup"
                    );
                    return;
                }
            };
            tracing::info!("executor: removing a revoked credential's storage");
            remove_storage(
                base.join(name),
                (self.deps.work_base)().ok().flatten(),
                self.deps.data_dir.clone(),
                retained_legacy,
            )
            .await;
        }
    }

    /// Run one idle cleanup pass at `now` across both opened backends (active
    /// or recently connected) and unopened active credentials on disk (offline
    /// peers that have not connected since daemon start). Reads
    /// `remoteAgents.purgeIdleAfterDays` live; `None` (`0`) is a no-op.
    pub(crate) async fn sweep_idle_workspaces(
        &self,
        now: std::time::SystemTime,
    ) -> runner::IdlePurgeReport {
        let mut report = runner::IdlePurgeReport::default();
        let Some(days) = (self.deps.purge_idle_after_days)() else {
            return report;
        };
        let window = std::time::Duration::from_secs(u64::from(days) * 86_400);
        let Some(cutoff) = now.checked_sub(window) else {
            return report;
        };
        let purged_at = intent_core::now_iso();

        // 1. Opened backends (may be currently online or temporarily disconnected).
        let opened_runners: Vec<(ExecutorCredentialId, Runner)> = lock(&self.backends)
            .iter()
            .map(|(id, backend)| (id.clone(), backend.runner.clone()))
            .collect();
        for (_cred_id, runner) in opened_runners {
            report.merge(runner.purge_idle_agents(cutoff, &purged_at).await);
            report.merge(runner.purge_idle_homes(cutoff, &purged_at).await);
        }

        // 2. Unopened active credentials on disk (offline peers).
        let base = self.deps.data_dir.join(EXECUTOR_DIR);
        let listed: Vec<String> = match std::fs::read_dir(&base) {
            Ok(entries) => entries
                .filter_map(std::result::Result::ok)
                .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
                .filter_map(|entry| entry.file_name().into_string().ok())
                .filter(|name| storage::valid_id(name))
                .collect(),
            Err(_) => Vec::new(),
        };
        if !listed.is_empty() {
            match (self.deps.active_credentials)().await {
                Ok(active) => {
                    for name in listed {
                        let cred_id = ExecutorCredentialId::from(name.clone());
                        if !active.contains(&cred_id) || lock(&self.backends).contains_key(&cred_id)
                        {
                            continue;
                        }
                        let cred_report = self
                            .sweep_unopened_credential(
                                &cred_id,
                                &base.join(name),
                                cutoff,
                                &purged_at,
                            )
                            .await;
                        report.merge(cred_report);
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "executor: cannot read active credentials for idle sweep");
                }
            }
        }

        if !report.is_empty() {
            tracing::info!(
                purged_agents = report.purged_agents,
                purged_homes = report.purged_homes,
                skipped_push_failed = report.skipped_push_failed,
                failed = report.failed,
                days,
                "executor: idle workspace cleanup complete"
            );
        }
        report
    }

    async fn sweep_unopened_credential(
        &self,
        cred_id: &ExecutorCredentialId,
        root: &std::path::Path,
        cutoff: std::time::SystemTime,
        purged_at: &str,
    ) -> runner::IdlePurgeReport {
        let mut report = runner::IdlePurgeReport::default();
        let _opening = self.credential_open.lock().await;
        if lock(&self.backends).contains_key(cred_id) {
            return report;
        }
        let retained_legacy = match self.retained_legacy_bases_for(cred_id) {
            Ok(bases) => bases,
            Err(error) => {
                tracing::warn!(%error, "executor: cannot read known runner work bases; skipping offline idle sweep");
                return report;
            }
        };
        let root_owned = root.to_path_buf();
        let work_base = self.deps.work_base.clone();
        let data_dir = self.deps.data_dir.clone();
        let storage = match tokio::task::spawn_blocking(move || {
            Ok::<_, anyhow::Error>(
                Storage::open(&root_owned, None)?
                    .with_work_base_resolver(work_base)
                    .with_known_work_bases_dir(data_dir)
                    .with_retained_legacy_bases(&retained_legacy),
            )
        })
        .await
        {
            Ok(Ok(storage)) => storage,
            Ok(Err(error)) => {
                tracing::debug!(%error, "executor: skipping unopened credential during idle sweep");
                return report;
            }
            Err(error) => {
                tracing::warn!(%error, "executor: offline idle sweep task failed");
                return report;
            }
        };

        let cache = CheckoutCache::new(
            storage.cache_dir(),
            NodeGit::new(storage.helper_dir(), storage.git_socket()),
        );
        let mut purged_any = false;
        let mut purged_branches: Vec<String> = Vec::new();
        let mut purged_home_worktrees: Vec<PathBuf> = Vec::new();

        for agent_id in storage.agent_ids() {
            if storage
                .agent_last_used(&agent_id)
                .is_none_or(|ts| ts > cutoff)
            {
                continue;
            }
            match storage.purge_idle_agent(&agent_id, purged_at) {
                Ok(true) => {
                    tracing::info!(agent = %agent_id, "executor: purged idle offline agent checkout");
                    purged_any = true;
                    purged_branches.push(intent_core::node_link::forge_agent_branch(&agent_id));
                    report.purged_agents += 1;
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(agent = %agent_id, %error, "executor: could not purge idle offline agent checkout");
                    report.failed += 1;
                }
            }
        }

        for (home_id, _) in storage.home_ids() {
            if storage
                .home_last_used(&home_id)
                .is_none_or(|ts| ts > cutoff)
            {
                continue;
            }
            let worktree = storage.existing_home_worktree(&home_id);
            match storage.purge_idle_home(&home_id, purged_at) {
                Ok(true) => {
                    tracing::info!(home = %home_id, "executor: purged idle offline workspace home checkout");
                    purged_any = true;
                    purged_branches.push(intent_core::node_link::forge_home_branch(&home_id));
                    if let Some(worktree) = worktree {
                        purged_home_worktrees.push(worktree);
                    }
                    report.purged_homes += 1;
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(home = %home_id, %error, "executor: could not purge idle offline workspace home");
                    report.failed += 1;
                }
            }
        }

        if purged_any {
            if let Err(error) = cache.prune().await {
                tracing::warn!(%error, "executor: could not prune checkout caches after offline idle purge");
            }
            for branch in &purged_branches {
                cache.delete_branch(branch).await;
            }
        }
        drop(storage);
        if let Some(records) = self.deps.home_records.as_ref() {
            for worktree in purged_home_worktrees {
                records.forget(&worktree).await;
            }
        }
        report
    }
}

/// Remove a revoked credential's storage root. Its agents' homes go
/// first; when one stays — or when the durable known-work-bases recovery file
/// cannot be read — the root (with the records naming them) stays too, for the
/// next purge.
async fn remove_storage(
    root: PathBuf,
    work_base: Option<PathBuf>,
    data_dir: PathBuf,
    mut retained_legacy_bases: Vec<PathBuf>,
) {
    let removed = tokio::task::spawn_blocking(move || {
        let known_bases = storage::read_known_work_bases(&data_dir)
            .map_err(|e| std::io::Error::other(format!("read known runner work bases: {e}")))?;
        for base in known_bases {
            if !retained_legacy_bases.contains(&base) {
                retained_legacy_bases.push(base);
            }
        }
        if !storage::remove_agent_homes_with_retained(
            &root,
            work_base.as_deref(),
            &retained_legacy_bases,
        ) {
            return Err(std::io::Error::other(
                "an agent's home could not be removed",
            ));
        }
        match std::fs::remove_dir_all(&root) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    })
    .await;
    if !matches!(removed, Ok(Ok(()))) {
        tracing::warn!("executor: could not remove a revoked credential's storage");
    }
}

impl ExecutorService {
    /// The revocation feed lagged: stop every backend whose credential is
    /// no longer active. If the store cannot say, stop them all (a
    /// still-valid backend simply binds again).
    async fn reconcile(&self) {
        let active = (self.deps.active_credentials)().await;
        let open: Vec<ExecutorCredentialId> = lock(&self.backends).keys().cloned().collect();
        for id in open {
            match &active {
                Ok(active) if active.contains(&id) => {}
                Ok(_) => self.revoked(&id, true),
                // Unknown, not revoked: stop, but keep its storage.
                Err(_) => self.revoked(&id, false),
            }
        }
    }
}

/// A revoked backend: close its links, settle its sessions, then stop its
/// agents, so none can be launched behind the stop.
async fn stop_backend(backend: Backend) {
    // The credential is no longer active: its agents' secrets go at once.
    backend.runner.head_link().secrets().clear();
    backend.runner.head_link().forge().clear();
    for link in &backend.links {
        link.close();
    }
    for session in backend.sessions {
        let _ = session.await;
    }
    backend.runner.shutdown().await;
    backend.helpers.abort();
}

/// Longest shutdown waits for the bound backend to acknowledge the final
/// `node-shutting-down` exit records before closing the links.
const SHUTDOWN_JOURNAL_ACK_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// The daemon is stopping: stop a backend's agents while its links are still
/// up, so each one's last work is pushed to the backend and its exit records
/// reach head, then close the links and settle their sessions. The runner
/// closes its own admission first, so nothing is launched behind the stop
/// (intent-hq/intent#8437).
async fn stop_backend_for_shutdown(backend: Backend) {
    backend.runner.shutdown().await;
    if !backend.links.is_empty() {
        let all_closed = async {
            for link in &backend.links {
                link.closed().await;
            }
        };
        tokio::select! {
            () = backend.runner.wait_acked(SHUTDOWN_JOURNAL_ACK_WAIT) => {}
            () = all_closed => {}
        }
    }
    for link in &backend.links {
        link.close();
    }
    for session in backend.sessions {
        let _ = session.await;
    }
    backend.helpers.abort();
}

fn close(connection: NodeConnection) {
    match connection {
        NodeConnection::Link { link, .. } => link.close(),
        NodeConnection::Git(git) => git.close(),
    }
}

/// Take admitted connections in order, and stop revoked backends.
async fn serve_connections(
    service: std::sync::Weak<ExecutorService>,
    mut accepted: mpsc::UnboundedReceiver<(ExecutorCredential, NodeConnection)>,
    mut revocations: Option<tokio::sync::broadcast::Receiver<ExecutorCredentialId>>,
) {
    loop {
        tokio::select! {
            next = accepted.recv() => {
                let Some((credential, connection)) = next else { return };
                let Some(service) = service.upgrade() else { return };
                service.take(credential, connection).await;
            }
            revoked = async {
                match revocations.as_mut() {
                    Some(feed) => feed.recv().await,
                    None => std::future::pending().await,
                }
            } => match revoked {
                Ok(id) => {
                    let Some(service) = service.upgrade() else { return };
                    service.revoked(&id, true);
                }
                // Revocations were dropped; re-read which credentials are
                // still active.
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    let Some(service) = service.upgrade() else { return };
                    service.reconcile().await;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => revocations = None,
            },
        }
    }
}

impl ExecutorHost for ExecutorService {
    fn ready(&self) -> bool {
        !self.shutting_down.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn node_id(&self) -> String {
        self.deps.node_id.clone()
    }

    fn welcome(&self, credential: &ExecutorCredential, _hello: &LinkHello) -> LinkWelcome {
        let running_agents = lock(&self.backends)
            .get(&credential.id)
            .map(|backend| backend.runner.running())
            .unwrap_or_default();
        let (hosts, tc_address) = self.deps.report.routes();
        let capabilities = self.capabilities();
        // The first welcome sets the baseline. A later one leaves it alone:
        // the backends already bound may not have seen these values, so the
        // next check pushes any change to every link.
        {
            let mut state = lock(&self.load);
            if state.count.is_none() {
                state.count = Some(capabilities.capacity.running_agents);
                state.refuses = capabilities.capacity.refusal().is_some();
                state.reported = capabilities.resources;
            }
        }
        LinkWelcome {
            protocol: 0,
            node_id: String::new(),
            running_agents,
            capabilities,
            hosts,
            tc_address,
        }
    }

    fn accept(&self, credential: ExecutorCredential, connection: NodeConnection) {
        if let Err(mpsc::error::SendError((_, connection))) =
            self.accepted.send((credential, connection))
        {
            close(connection);
        }
    }

    fn link_traffic(&self) -> Option<Arc<LinkTraffic>> {
        self.deps.link_traffic.clone()
    }

    fn resolve_home_media_root(
        &self,
        credential: &ExecutorCredential,
        home_id: &str,
        git_root_rel: Option<&str>,
    ) -> intent_core::BoxFuture<'_, Option<PathBuf>> {
        let runner = lock(&self.backends)
            .get(&credential.id)
            .map(|backend| backend.runner.clone());
        let home_id = home_id.to_owned();
        let git_root_rel = git_root_rel.map(str::to_owned);
        Box::pin(async move {
            let runner = runner?;
            runner.resolve_home_media_root(&home_id, git_root_rel.as_deref())
        })
    }
}

impl ExecutorLiveness for ExecutorService {
    fn status(&self, credential_id: &ExecutorCredentialId) -> ExecutorLiveStatus {
        lock(&self.backends)
            .get(credential_id)
            .map(|backend| ExecutorLiveStatus {
                connected: backend.links.iter().any(|link| !link.is_closed()),
                running_agents: u32::try_from(backend.runner.running().len()).unwrap_or(u32::MAX),
            })
            .unwrap_or_default()
    }
}

/// Other backends' work on this machine now. The idle update counts it as
/// busy like local work: turns hold a staged restart, while script runs,
/// provider background workers, starting agents, home operations, and remote
/// quick actions hold it up to the script cap
/// (intent-hq/intent#10372, intent-hq/intent#10942).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RemoteWork {
    /// Remote agents' turns running (including turn-end WIP pushes).
    pub(crate) turns: usize,
    /// Machine command runs (never services): remote agents' and their
    /// workspace homes'.
    pub(crate) scripts: usize,
    /// Remote agents with at least one running provider background worker.
    pub(crate) workers: usize,
    /// Remote agents starting up (checkout, setup, provider launch) or running
    /// a setup retry.
    pub(crate) starting: usize,
    /// Workspace home opens, post-open setups, pushes, stops, and home calls
    /// in flight.
    pub(crate) homes: usize,
    /// Remote quick actions (`oneShot`) in flight.
    pub(crate) one_shots: usize,
}

impl RemoteWork {
    pub(crate) fn is_busy(self) -> bool {
        self.turns > 0
            || self.scripts > 0
            || self.workers > 0
            || self.starting > 0
            || self.homes > 0
            || self.one_shots > 0
    }

    pub(crate) fn operations(self) -> usize {
        self.starting + self.homes + self.one_shots
    }
}

/// The executor host the daemon's listeners are built with before the
/// service exists (the listener starts before the store is ready). Until
/// the service is installed, `/node/*` is refused as disabled.
#[derive(Default)]
pub(crate) struct ExecutorSlot(OnceLock<Arc<ExecutorService>>);

impl ExecutorSlot {
    /// Install the service; later calls are ignored.
    pub(crate) fn install(&self, service: Arc<ExecutorService>) {
        let _ = self.0.set(service);
    }

    /// [`ExecutorService::agent_roots`]; none before the service is
    /// installed.
    pub(crate) fn agent_roots(&self) -> Vec<intent_services::RemoteAgentRoot> {
        self.0
            .get()
            .map(|service| service.agent_roots())
            .unwrap_or_default()
    }

    /// [`ExecutorService::work`]; none before the service is installed.
    pub(crate) fn work(&self) -> RemoteWork {
        self.0
            .get()
            .map(|service| service.work())
            .unwrap_or_default()
    }

    /// [`ExecutorService::runner_waits`]; `None` before the service is
    /// installed.
    pub(crate) fn runner_waits(&self) -> Option<Vec<intent_transport::RunnerWaits>> {
        self.0.get().map(|service| service.runner_waits())
    }

    /// [`ExecutorService::linked_backends`]; none before the service is
    /// installed.
    pub(crate) fn linked_backends(&self) -> usize {
        self.0.get().map_or(0, |service| service.linked_backends())
    }

    #[cfg(test)]
    pub(crate) fn service(&self) -> Option<&Arc<ExecutorService>> {
        self.0.get()
    }
}

impl ExecutorHost for ExecutorSlot {
    /// No executor host until the service is installed and not shutting down.
    fn ready(&self) -> bool {
        self.0
            .get()
            .is_some_and(|service| ExecutorHost::ready(service.as_ref()))
    }

    fn node_id(&self) -> String {
        self.0
            .get()
            .map(|service| ExecutorHost::node_id(service.as_ref()))
            .unwrap_or_default()
    }

    fn welcome(&self, credential: &ExecutorCredential, hello: &LinkHello) -> LinkWelcome {
        match self.0.get() {
            Some(service) => service.welcome(credential, hello),
            // Unreachable: a disabled host admits no bind.
            None => LinkWelcome {
                protocol: 0,
                node_id: String::new(),
                running_agents: Vec::new(),
                capabilities: MachineCapabilities::new(
                    host_platform().unwrap_or(AgentPlatform {
                        os: NodeOs::Linux,
                        arch: NodeArch::X86_64,
                    }),
                    env!("CARGO_PKG_VERSION"),
                    0,
                    intent_core::now_iso(),
                ),
                hosts: Vec::new(),
                tc_address: None,
            },
        }
    }

    fn accept(&self, credential: ExecutorCredential, connection: NodeConnection) {
        match self.0.get() {
            Some(service) => service.accept(credential, connection),
            None => close(connection),
        }
    }

    fn link_traffic(&self) -> Option<Arc<LinkTraffic>> {
        self.0.get()?.link_traffic()
    }

    fn resolve_home_media_root(
        &self,
        credential: &ExecutorCredential,
        home_id: &str,
        git_root_rel: Option<&str>,
    ) -> intent_core::BoxFuture<'_, Option<PathBuf>> {
        let service = self.0.get().cloned();
        let credential = credential.clone();
        let home_id = home_id.to_owned();
        let git_root_rel = git_root_rel.map(str::to_owned);
        Box::pin(async move {
            let service = service?;
            service
                .resolve_home_media_root(&credential, &home_id, git_root_rel.as_deref())
                .await
        })
    }
}

impl ExecutorLiveness for ExecutorSlot {
    fn status(&self, credential_id: &ExecutorCredentialId) -> ExecutorLiveStatus {
        self.0
            .get()
            .map(|service| service.status(credential_id))
            .unwrap_or_default()
    }
}

/// A backend's view of the shared limits: its agents' slots are keyed by
/// credential, so no backend can release a local agent's slot or another
/// backend's by naming its agent id.
struct Scoped {
    credential: ExecutorCredentialId,
    admission: Arc<dyn Admission>,
}

impl Scoped {
    fn key(&self, agent_id: &intent_core::AgentId) -> intent_core::AgentId {
        intent_core::AgentId::from_string(format!("executor:{}:{}", self.credential.0, agent_id.0))
    }
}

impl Admission for Scoped {
    fn reclaim_idle(&self) -> intent_core::BoxFuture<'static, ()> {
        self.admission.reclaim_idle()
    }
    fn try_admit(
        &self,
        agent_id: &intent_core::AgentId,
    ) -> Result<(), intent_core::placement::CapacityRefusal> {
        self.admission.try_admit(&self.key(agent_id))
    }
    fn release(&self, agent_id: &intent_core::AgentId) {
        self.admission.release(&self.key(agent_id));
    }
    fn capacity(&self) -> intent_core::node_link::MachineCapacity {
        self.admission.capacity()
    }
}

/// The daemon's own limits: its process registry (cap and memory budget),
/// shared with local agents.
pub(crate) struct RegistryAdmission(pub Arc<intent_services::AgentManager>);

impl Admission for RegistryAdmission {
    fn reclaim_idle(&self) -> intent_core::BoxFuture<'static, ()> {
        let manager = self.0.clone();
        Box::pin(async move { manager.reclaim_for_remote().await })
    }
    fn try_admit(
        &self,
        agent_id: &intent_core::AgentId,
    ) -> Result<(), intent_core::placement::CapacityRefusal> {
        self.0.registry().try_admit(agent_id)
    }
    fn release(&self, agent_id: &intent_core::AgentId) {
        self.0.registry().deregister(agent_id);
    }
    fn capacity(&self) -> intent_core::node_link::MachineCapacity {
        let registry = self.0.registry();
        let budget = registry.budget_status();
        let (reclaimable_agents, host_memory_short) = registry.remote_capacity_facts();
        intent_core::node_link::MachineCapacity {
            running_agents: u32::try_from(registry.size()).unwrap_or(u32::MAX),
            agent_cap: u32::try_from(registry.cap()).unwrap_or(u32::MAX),
            charged_memory_bytes: budget.and_then(|(_, charged, _)| charged).unwrap_or(0),
            memory_budget_bytes: budget.map(|(bytes, _, _)| bytes),
            reclaimable_agents,
            host_memory_short,
        }
    }
}

/// Quick actions run with the daemon's own one-shot route.
pub(crate) struct ServicesOneShot(pub intent_services::Services);

impl runner::MachineOneShot for ServicesOneShot {
    fn run(
        &self,
        frame: intent_core::node_link::OneShot,
        profile: Option<intent_acp::ProfileEnv>,
    ) -> intent_core::BoxFuture<'static, intent_core::node_link::OneShotReply> {
        let services = self.0.clone();
        Box::pin(async move { services.machine_one_shot(frame, profile).await })
    }
}

pub(crate) struct ServicesNodeInvite(pub intent_services::Services);

impl runner::MachineNodeInvite for ServicesNodeInvite {
    fn mint(
        &self,
        request: intent_core::node_link::NodeInviteRequest,
    ) -> intent_core::BoxFuture<'static, intent_core::node_link::NodeInviteReply> {
        let services = self.0.clone();
        Box::pin(async move {
            match services.mint_delegated_node_invite(request.label).await {
                Ok(uri) => intent_core::node_link::NodeInviteReply {
                    request_id: request.request_id,
                    outcome: intent_core::node_link::NodeInviteOutcome::Created,
                    uri: Some(intent_core::node_link::SecretValue::from(uri.as_str())),
                    error: None,
                },
                Err((code, message)) => intent_core::node_link::NodeInviteReply {
                    request_id: request.request_id,
                    outcome: intent_core::node_link::NodeInviteOutcome::Refused,
                    uri: None,
                    error: Some(format!("{code}: {message}")),
                },
            }
        })
    }
}

/// Home calls run through the daemon's own JSON-RPC router, against hidden
/// workspace records of the home checkouts (node-link.md "Files and git on
/// the home").
pub(crate) struct ServicesHomeRecords(
    pub intent_services::Services,
    /// The home checkouts' watches (node-link.md "File and git events of a
    /// home"); `None` without an event bus.
    Option<intent_services::HomeWatches>,
);

impl ServicesHomeRecords {
    pub(crate) fn new(services: intent_services::Services) -> Self {
        let watches = services.home_watches();
        Self(services, watches)
    }

    /// Remove the hidden records whose home is gone: a record lives as
    /// long as its home checkout (whose directory names it in
    /// [`home_record_file`]), across reopens and restarts.
    pub(crate) async fn purge(&self) {
        let store = self.0.store();
        let Ok(records) = store.home_record_ids().await else {
            return;
        };
        for record in records {
            let kept = store.get_workspace(&record).await.is_ok_and(|workspace| {
                workspace.worktree_path.is_some_and(|worktree| {
                    read_home_record(std::path::Path::new(&worktree)).as_ref() == Some(&record)
                })
            });
            if kept {
                continue;
            }
            if let Err(error) = store.delete_home_record(&record).await {
                tracing::warn!(%error, "executor: could not remove a stale home record");
            }
        }
    }
}

/// Where a home checkout's hidden record id is kept: beside the checkout,
/// in the home's own directory, so it goes when the home is removed and no
/// call into the checkout reads it.
fn home_record_file(worktree: &std::path::Path) -> std::path::PathBuf {
    worktree.with_file_name("record")
}

/// The hidden record [`home_record_file`] names for `worktree`, if any.
fn read_home_record(worktree: &std::path::Path) -> Option<intent_core::WorkspaceId> {
    let text = std::fs::read_to_string(home_record_file(worktree)).ok()?;
    let id = intent_core::WorkspaceId(text.trim().to_owned());
    id.is_home_record().then_some(id)
}

/// Keep `record` as `worktree`'s hidden record (written whole, owner-only).
fn write_home_record(
    worktree: &std::path::Path,
    record: &intent_core::WorkspaceId,
) -> anyhow::Result<()> {
    use anyhow::Context as _;
    use std::io::Write as _;
    let file = home_record_file(worktree);
    let tmp = file.with_extension("tmp");
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut out = options.open(&tmp).context("write the home's record id")?;
    out.write_all(record.as_str().as_bytes())
        .and_then(|()| out.sync_all())
        .context("write the home's record id")?;
    std::fs::rename(&tmp, &file).context("keep the home's record id")?;
    Ok(())
}

impl runner::HomeRecords for ServicesHomeRecords {
    fn register(
        &self,
        home: &intent_core::node_link::HomeRef,
        worktree: &std::path::Path,
    ) -> intent_core::BoxFuture<'static, anyhow::Result<intent_core::WorkspaceId>> {
        let store = self.0.store().clone();
        let home = home.clone();
        let checkout = worktree.to_owned();
        let worktree = worktree.to_string_lossy().into_owned();
        Box::pin(async move {
            // The home's record from an earlier open (or run) is kept, so
            // what calls stored under it (attachments, idempotency keys)
            // stays as it was.
            if let Some(kept) = read_home_record(&checkout) {
                match store.get_workspace(&kept).await {
                    Ok(record) if record.worktree_path.as_deref() == Some(worktree.as_str()) => {
                        return Ok(kept);
                    }
                    Ok(_) => {
                        // The checkout moved (another data directory): a
                        // new record names it.
                        store.delete_home_record(&kept).await?;
                    }
                    Err(_) => {}
                }
            }
            let id = intent_core::WorkspaceId::new_home_record();
            let now = intent_core::now_iso();
            let record = intent_core::Workspace {
                id: id.clone(),
                title: format!("home {}", home.home_id),
                branch: home_branch(&worktree).await,
                status: intent_core::WorkspaceStatus::Active,
                created_at: now.clone(),
                updated_at: now,
                repository_path: Some(worktree.clone()),
                worktree_path: Some(worktree),
                ..Default::default()
            };
            store.insert_workspace(&record).await?;
            if let Err(error) = write_home_record(&checkout, &id) {
                let _ = store.delete_home_record(&id).await;
                return Err(error);
            }
            Ok(id)
        })
    }

    fn root(
        &self,
        record: &intent_core::WorkspaceId,
        path: &std::path::Path,
    ) -> intent_core::BoxFuture<'static, anyhow::Result<String>> {
        let store = self.0.store().clone();
        let record = record.clone();
        let path = path.to_owned();
        Box::pin(async move {
            let path = intent_core::canonicalize_async(&path)
                .await?
                .to_string_lossy()
                .into_owned();
            if let Some(known) = store
                .find_workspace_git_root_by_path(&record, &path)
                .await?
            {
                return Ok(known.id.as_str().to_owned());
            }
            let now = intent_core::now_iso();
            let (stored, _) = store
                .upsert_workspace_git_root(&intent_core::WorkspaceGitRoot {
                    id: intent_core::WorkspaceGitRootId::new(),
                    workspace_id: record,
                    path,
                    source: intent_core::WorkspaceGitRootSource::Auto,
                    repo_owner: None,
                    repo_name: None,
                    registered_by_agent_ids: vec![],
                    registered_commit_sha: None,
                    pr_number: None,
                    pr_url: None,
                    pr_status: None,
                    pull_requests: None,
                    created_at: now.clone(),
                    updated_at: now,
                })
                .await?;
            Ok(stored.id.as_str().to_owned())
        })
    }

    fn forget(&self, worktree: &std::path::Path) -> intent_core::BoxFuture<'static, ()> {
        let store = self.0.store().clone();
        let record = read_home_record(worktree);
        Box::pin(async move {
            let Some(record) = record else {
                return;
            };
            if let Err(error) = store.delete_home_record(&record).await {
                tracing::warn!(%error, "executor: could not remove a home record");
            }
        })
    }

    fn dispatch(
        &self,
        method: String,
        params: serde_json::Map<String, serde_json::Value>,
        stop: tokio::sync::watch::Receiver<bool>,
    ) -> intent_core::BoxFuture<
        'static,
        Result<serde_json::Value, intent_core::node_link::HomeCallError>,
    > {
        let services = self.0.clone();
        Box::pin(intent_core::with_caller(
            intent_core::Caller::Daemon,
            async move { dispatch_home_call(&services, &method, params, stop).await },
        ))
    }

    fn watch(
        &self,
        record: &intent_core::WorkspaceId,
        worktree: &std::path::Path,
    ) -> Option<runner::HomeWatchGuard> {
        let watches = self.1.as_ref()?;
        Some(Box::new(watches.watch(record, worktree)))
    }

    fn events(&self) -> Option<tokio::sync::broadcast::Receiver<Arc<intent_core::Event>>> {
        Some(self.1.as_ref()?.events())
    }

    fn refresh(&self, record: &intent_core::WorkspaceId) {
        if let Some(watches) = &self.1 {
            watches.refresh(record);
        }
    }
}

/// Attachments are keyed across the whole daemon: a home call may read only
/// one stored for its own record, and any other reads as unknown.
async fn refuse_foreign_attachment(
    services: &intent_services::Services,
    params: &serde_json::Map<String, serde_json::Value>,
) -> Result<(), intent_core::node_link::HomeCallError> {
    let Some(id) = params
        .get("attachmentId")
        .and_then(serde_json::Value::as_str)
    else {
        return Ok(());
    };
    let record = params
        .get("workspaceId")
        .and_then(serde_json::Value::as_str);
    let own = services
        .store()
        .get_attachment(id)
        .await
        .is_ok_and(|attachment| Some(attachment.workspace_id.as_str()) == record);
    if own {
        return Ok(());
    }
    Err(intent_core::node_link::HomeCallError {
        code: -32602,
        message: format!("unknown attachment id: {id}"),
        data: Some(serde_json::json!({ "code": "not-found" })),
    })
}

/// Upload sessions are keyed across the whole daemon: a home call may
/// touch only one its own record began, and any other reads as unknown.
fn refuse_foreign_upload(
    services: &intent_services::Services,
    params: &serde_json::Map<String, serde_json::Value>,
) -> Result<(), intent_core::node_link::HomeCallError> {
    let Some(id) = params.get("uploadId").and_then(serde_json::Value::as_str) else {
        return Ok(());
    };
    let record = params
        .get("workspaceId")
        .and_then(serde_json::Value::as_str);
    let own = services
        .attachment_upload_workspace(id)
        .is_some_and(|workspace| Some(workspace.as_str()) == record);
    if own {
        return Ok(());
    }
    Err(intent_core::node_link::HomeCallError {
        code: -32602,
        message: format!("no attachment upload in progress: {id}"),
        data: Some(serde_json::json!({ "code": "not-found" })),
    })
}

/// The branch `worktree` has checked out, or `""` when detached.
async fn home_branch(worktree: &str) -> String {
    let mut cmd = intent_git::git_command_tokio();
    let output = cmd
        .args(["-C", worktree, "symbolic-ref", "--quiet", "--short", "HEAD"])
        .env("GIT_TERMINAL_PROMPT", "0")
        .kill_on_drop(true)
        .output()
        .await;
    output
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_owned())
        .unwrap_or_default()
}

/// Run one home method in-process: `host.exec` with the daemon's exec
/// runtime, every other one through the JSON-RPC router, past the
/// connection's node-mode gate, exactly as a client's request runs.
async fn dispatch_home_call(
    services: &intent_services::Services,
    method: &str,
    params: serde_json::Map<String, serde_json::Value>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> Result<serde_json::Value, intent_core::node_link::HomeCallError> {
    use intent_core::node_link::HomeCallError;
    if method == "host.exec" {
        let parsed =
            intent_services::host_exec::parse_args(&params).map_err(|error| HomeCallError {
                code: i64::from(error.code),
                message: error.message,
                data: None,
            })?;
        // The command is reaped when the call ends early; the runtime
        // keeps it otherwise until it exits.
        let stopped = async move {
            let _ = stop.wait_for(|stop| *stop).await;
        };
        return services
            .host_exec_runtime()
            .run_until(services, parsed, stopped)
            .await
            .map_err(|error| HomeCallError {
                code: i64::from(error.code),
                message: error.message,
                data: None,
            });
    }
    if method == "file.getAttachmentInfo" {
        refuse_foreign_attachment(services, &params).await?;
    }
    if matches!(
        method,
        "file.attachmentUpload.chunk"
            | "file.attachmentUpload.commit"
            | "file.attachmentUpload.abort"
    ) {
        refuse_foreign_upload(services, &params)?;
    }
    let request = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": params,
    })
    .to_string();
    let internal = |message: &str| HomeCallError {
        code: -32603,
        message: message.to_owned(),
        data: None,
    };
    // A search the call runs ends when the call does: it stops at its
    // next file and answers with what it found.
    let reply = intent_services::Services::run_home_call(
        stop,
        intent_transport::router::handle_message(services, &request),
    )
    .await
    .ok_or_else(|| internal("the method gave no reply"))?;
    let mut reply: serde_json::Value =
        serde_json::from_str(&reply).map_err(|_| internal("the method's reply is not JSON"))?;
    if let Some(error) = reply.get_mut("error").map(serde_json::Value::take) {
        return Err(serde_json::from_value(error)
            .unwrap_or_else(|_| internal("the method's error is malformed")));
    }
    Ok(reply
        .get_mut("result")
        .map(serde_json::Value::take)
        .unwrap_or_default())
}

/// Providers resolve from the daemon's live settings, as a local spawn's.
/// The flag is whether this daemon may start a provider at all (`false` on
/// an orchestrator, which refuses every launch).
pub(crate) struct SettingsLaunch(pub Arc<intent_services::SettingsRegistry>, pub bool);

impl MachineLaunch for SettingsLaunch {
    fn resolve(&self, provider: &str) -> Result<ProviderLaunch, String> {
        if !self.1 {
            return Err("orchestrator-mode: this daemon runs no agents".into());
        }
        let snapshot = self.0.snapshot();
        match intent_services::resolve_provider_launch(provider, &snapshot.effective) {
            Ok(spec) => Ok(ProviderLaunch {
                config: spec.provider,
                binary: spec.provider_binary,
                npx_fallback_binary: spec.npx_fallback_binary,
                npx_fallback_package: spec.npx_fallback_package,
                extra_env: spec.extra_env,
            }),
            Err(intent_core::Error::NotFound(_)) => Err("unknown or disabled".into()),
            Err(_) => Err("its runtime is not installed".into()),
        }
    }

    fn allows_homes(&self) -> bool {
        self.1 && self.0.snapshot().effective.remote_agents.allows_homes()
    }

    fn policy(&self) -> intent_acp::PermissionPolicy {
        use intent_core::settings_file::RemoteAgentPermission;
        match self.0.snapshot().effective.remote_agents.permission {
            RemoteAgentPermission::AllowAll => intent_acp::PermissionPolicy::AllowAll,
            RemoteAgentPermission::AutoByRisk => intent_acp::PermissionPolicy::AutoByRisk,
            RemoteAgentPermission::DenyAll => intent_acp::PermissionPolicy::DenyAll,
        }
    }
}

/// How often the machine checks its running-agent count and samples its
/// CPU and memory for a change to push: a burst of starts and stops costs
/// at most one push per check.
const LOAD_POLL: std::time::Duration = std::time::Duration::from_secs(2);

/// Check the running-agent count every [`LOAD_POLL`] and push the report
/// on every live backend link when it changed (node-link.md "Load pushed on
/// change"), until the service is gone.
async fn watch_load(service: std::sync::Weak<ExecutorService>) {
    let mut tick = tokio::time::interval(LOAD_POLL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let Some(service) = service.upgrade() else {
            return;
        };
        service.push_load_change().await;
    }
}

/// Delay before the first idle runner workspace sweep after daemon start, so
/// it stays clear of the startup burst.
const IDLE_CLEANUP_START_DELAY: std::time::Duration = std::time::Duration::from_secs(120);

/// Spacing between idle runner workspace cleanup sweeps (the window is
/// configured in days).
const IDLE_CLEANUP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(3600);

/// Periodically purge idle remote agent checkouts and workspace homes until
/// the executor service is dropped.
async fn watch_idle_workspaces(service: std::sync::Weak<ExecutorService>) {
    let start = tokio::time::Instant::now() + IDLE_CLEANUP_START_DELAY;
    let mut tick = tokio::time::interval_at(start, IDLE_CLEANUP_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let Some(service) = service.upgrade() else {
            return;
        };
        service
            .sweep_idle_workspaces(std::time::SystemTime::now())
            .await;
    }
}

/// How often the cached provider report is refreshed while a backend holds
/// an active executor credential.
const REPORT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// How often the report refresher checks whether any executor credential
/// is active, so a first mint gets a report without waiting a full
/// [`REPORT_INTERVAL`].
const REPORT_POLL: std::time::Duration = std::time::Duration::from_secs(30);

/// Whether the provider report is due: only while some executor credential
/// is active, right away on the first poll that sees one (`last` is reset
/// while none is), then every [`REPORT_INTERVAL`].
fn report_due(active: bool, last: Option<std::time::Instant>, now: std::time::Instant) -> bool {
    active && last.is_none_or(|at| now.saturating_duration_since(at) >= REPORT_INTERVAL)
}

struct RefreshFlight {
    epoch: u64,
    done: tokio::sync::watch::Receiver<Option<bool>>,
}

#[derive(Default)]
struct RefreshState {
    epoch: u64,
    in_flight: Option<RefreshFlight>,
}

/// Coalesces concurrent report refreshes onto one in-flight probe while
/// running a follow-up refresh when inputs were invalidated mid-flight or the
/// leader was cancelled before completing.
#[derive(Default)]
struct RefreshCoalescer {
    state: Mutex<RefreshState>,
}

impl RefreshCoalescer {
    fn invalidate(&self) {
        let mut state = lock(&self.state);
        state.epoch = state.epoch.wrapping_add(1);
    }

    async fn run<F, Fut>(&self, work: F)
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        loop {
            let role = {
                let mut state = lock(&self.state);
                let wanted_epoch = state.epoch;
                if let Some(flight) = &state.in_flight {
                    Err((flight.done.clone(), flight.epoch == wanted_epoch))
                } else {
                    let (tx, rx) = tokio::sync::watch::channel(None);
                    state.in_flight = Some(RefreshFlight {
                        epoch: wanted_epoch,
                        done: rx,
                    });
                    Ok(tx)
                }
            };
            match role {
                Ok(tx) => {
                    struct Guard<'a> {
                        state: &'a Mutex<RefreshState>,
                        tx: tokio::sync::watch::Sender<Option<bool>>,
                        completed: bool,
                    }
                    impl Drop for Guard<'_> {
                        fn drop(&mut self) {
                            lock(self.state).in_flight = None;
                            let _ = self.tx.send(Some(self.completed));
                        }
                    }
                    let mut guard = Guard {
                        state: &self.state,
                        tx,
                        completed: false,
                    };
                    work().await;
                    guard.completed = true;
                    return;
                }
                Err((mut done, satisfies)) => {
                    let finished = done
                        .wait_for(Option::is_some)
                        .await
                        .ok()
                        .and_then(|v| *v)
                        .unwrap_or(false);
                    if finished && satisfies {
                        return;
                    }
                }
            }
        }
    }
}

/// The daemon's [`MachineReport`]: its provider capabilities (launch
/// resolution, `models.list` and sign-in probes) and its listener's routes,
/// cached.
pub(crate) struct DaemonReport {
    services: intent_services::Services,
    routes: Option<Arc<dyn intent_core::machines::MachineRoutesSource>>,
    cache: Mutex<(Vec<ProviderCapability>, Vec<String>, Option<String>)>,
    /// When each provider's default account last failed a launch, until a
    /// refresh's newer conclusive sign-in probe clears it.
    auth_failures: Mutex<HashMap<String, std::time::Instant>>,
    /// Coalesces concurrent refreshes into one in-flight probe.
    refreshing: RefreshCoalescer,
}

/// Report `id` as `auth-failed`, unless it cannot launch at all.
fn mark_auth_failed(providers: &mut [ProviderCapability], id: &str) {
    use intent_core::node_link::ProviderStatus;
    for provider in providers.iter_mut().filter(|p| p.id == id) {
        if !matches!(
            provider.status,
            ProviderStatus::CliMissing | ProviderStatus::PrerequisiteMissing
        ) {
            provider.status = ProviderStatus::AuthFailed;
        }
    }
}

/// After a refresh built `providers` from the failures in `seen`: forget
/// each failure the refresh cleared, and report as failed every one that
/// arrived while it ran.
fn settle_auth_failures(
    providers: &mut [ProviderCapability],
    failures: &mut HashMap<String, std::time::Instant>,
    seen: &HashMap<String, std::time::Instant>,
) {
    use intent_core::node_link::ProviderStatus;
    failures.retain(|id, at| {
        if seen.get(id) != Some(at) {
            mark_auth_failed(providers, id);
            return true;
        }
        providers
            .iter()
            .any(|p| p.id == *id && p.status == ProviderStatus::AuthFailed)
    });
}

impl MachineReport for DaemonReport {
    fn providers(&self) -> Vec<ProviderCapability> {
        lock(&self.cache).0.clone()
    }

    fn routes(&self) -> (Vec<String>, Option<String>) {
        let cache = lock(&self.cache);
        (cache.1.clone(), cache.2.clone())
    }

    fn refresh(&self) -> intent_core::BoxFuture<'_, ()> {
        Box::pin(async move {
            self.prime();
            self.refreshing
                .run(|| async move {
                    // Test seam, compiled out of release builds: a full report as
                    // slow as a real provider's sign-in probe and model listing.
                    if let Some(secs) = cfg!(debug_assertions)
                        .then(|| std::env::var("INTENTD_TEST_REPORT_DELAY_SECS").ok())
                        .flatten()
                        .and_then(|secs| secs.parse::<u64>().ok())
                    {
                        // timing-guard: test-only stand-in for slow provider probes.
                        tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
                    }
                    let seen = lock(&self.auth_failures).clone();
                    let mut providers = self.services.executor_provider_capabilities(&seen).await;
                    // Test seam, compiled out of release builds: `provider=model`
                    // pairs the full report lists, as a real provider's listing would.
                    if let Some(pairs) = cfg!(debug_assertions)
                        .then(|| std::env::var("INTENTD_TEST_REPORT_MODELS").ok())
                        .flatten()
                    {
                        for (id, model) in pairs.split(',').filter_map(|pair| pair.split_once('='))
                        {
                            for provider in providers.iter_mut().filter(|p| p.id == id) {
                                provider.models.push(model.to_owned());
                                provider.models_stale = false;
                            }
                        }
                    }
                    let routes = match &self.routes {
                        Some(source) => source.machine_routes().await.ok(),
                        None => None,
                    };
                    // Failures before cache: the order `launch_auth_failed` takes.
                    let mut failures = lock(&self.auth_failures);
                    settle_auth_failures(&mut providers, &mut failures, &seen);
                    let mut cache = lock(&self.cache);
                    drop(failures);
                    cache.0 = providers;
                    if let Some(routes) = routes {
                        cache.1 = routes.hosts;
                        cache.2 = routes.tc_address;
                    }
                })
                .await;
        })
    }

    /// The full report can take minutes (sign-in probes, model listing
    /// through provider adapters); until the first one lands, report what
    /// each provider's launch resolution says.
    fn prime(&self) {
        let mut cache = lock(&self.cache);
        if cache.0.is_empty() {
            cache.0 = self.services.executor_provider_launch_statuses();
        }
    }

    fn launch_auth_failed(&self, provider: &str) {
        let mut failures = lock(&self.auth_failures);
        failures.insert(provider.to_owned(), std::time::Instant::now());
        let mut cache = lock(&self.cache);
        drop(failures);
        mark_auth_failed(&mut cache.0, provider);
        drop(cache);
        self.refreshing.invalidate();
    }

    fn reconcile(&self) {
        let enabled_now = self.services.executor_provider_launch_statuses();
        let mut cache = lock(&self.cache);
        cache.0 = reconcile_providers(&cache.0, enabled_now);
        drop(cache);
        self.refreshing.invalidate();
    }

    fn disabled_providers(&self) -> Vec<String> {
        self.services.executor_disabled_providers()
    }
}

/// What [`start_in_daemon`] wires the executor service from.
pub(crate) struct DaemonParts<'a> {
    pub slot: &'a Arc<ExecutorSlot>,
    pub services: &'a intent_services::Services,
    pub manager: &'a Arc<intent_services::AgentManager>,
    pub settings: &'a Arc<intent_services::SettingsRegistry>,
    pub data_dir: &'a std::path::Path,
    pub routes: Option<Arc<dyn intent_core::machines::MachineRoutesSource>>,
}

struct LegacyMigrationScan {
    unpersisted: HashMap<ExecutorCredentialId, Vec<PathBuf>>,
    scan_error: Option<String>,
}

/// Ensure legacy workspace homes under `bases` for every credential under
/// `executor_dir` are migrated to pointer records or durably retained in
/// `<root>/legacy-work-bases`.
///
/// Distinguishes an absent `executor_dir` (`NotFound`, empty result) from I/O
/// or permission errors during enumeration: any `read_dir`, entry, or
/// `file_type` error sets `scan_error` and preserves all unseen entries from
/// `extra_by_cred` so callers fail closed instead of dropping unresolved
/// credentials.
fn migrate_executor_legacy_homes(
    executor_dir: &std::path::Path,
    bases: &[PathBuf],
    extra_by_cred: &HashMap<ExecutorCredentialId, Vec<PathBuf>>,
) -> LegacyMigrationScan {
    let entries = match std::fs::read_dir(executor_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return LegacyMigrationScan {
                unpersisted: HashMap::new(),
                scan_error: None,
            };
        }
        Err(error) => {
            return LegacyMigrationScan {
                unpersisted: extra_by_cred.clone(),
                scan_error: Some(format!(
                    "could not read executor metadata directory {}: {error}",
                    executor_dir.display()
                )),
            };
        }
    };
    let mut unpersisted: HashMap<ExecutorCredentialId, Vec<PathBuf>> = HashMap::new();
    let mut seen_creds: HashSet<ExecutorCredentialId> = HashSet::new();
    let mut scan_error: Option<String> = None;
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                scan_error.get_or_insert_with(|| {
                    format!(
                        "could not read entry in executor metadata directory {}: {error}",
                        executor_dir.display()
                    )
                });
                continue;
            }
        };
        let file_type = match entry.file_type() {
            Ok(kind) => kind,
            Err(error) => {
                scan_error.get_or_insert_with(|| {
                    format!(
                        "could not inspect executor metadata entry {}: {error}",
                        entry.path().display()
                    )
                });
                continue;
            }
        };
        if !file_type.is_dir() {
            continue;
        }
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if !storage::valid_id(&name) {
            continue;
        }
        let root = entry.path();
        let cred_id = ExecutorCredentialId::from(name);
        seen_creds.insert(cred_id.clone());
        let mut cred_bases = bases.to_vec();
        if let Some(extras) = extra_by_cred.get(&cred_id) {
            for base in extras {
                if !cred_bases.contains(base) {
                    cred_bases.push(base.clone());
                }
            }
        }
        for base in &cred_bases {
            if storage::migrate_legacy_homes_in_base(&root, base)
                == storage::LegacyMigration::RetentionFailed
            {
                unpersisted
                    .entry(cred_id.clone())
                    .or_default()
                    .push(base.clone());
            }
        }
    }
    if scan_error.is_some() {
        for (cred_id, extra_bases) in extra_by_cred {
            if !seen_creds.contains(cred_id) {
                unpersisted
                    .entry(cred_id.clone())
                    .or_default()
                    .extend(extra_bases.iter().cloned());
            }
        }
    }
    LegacyMigrationScan {
        unpersisted,
        scan_error,
    }
}

fn persist_known_work_bases(
    data_dir: &std::path::Path,
    active_base: Option<&PathBuf>,
    preserve_on_scan_error: &[PathBuf],
    scan: &LegacyMigrationScan,
) {
    let mut to_keep: Vec<PathBuf> = Vec::new();
    let mut push_unique = |base: &PathBuf| {
        if !to_keep.contains(base) {
            to_keep.push(base.clone());
        }
    };
    if let Some(active) = active_base {
        push_unique(active);
    }
    if scan.scan_error.is_some() {
        for base in preserve_on_scan_error {
            push_unique(base);
        }
    }
    for bases in scan.unpersisted.values() {
        for base in bases {
            push_unique(base);
        }
    }
    if let Err(error) = storage::write_known_work_bases(data_dir, &to_keep) {
        tracing::warn!(%error, "executor: could not persist known runner work bases");
    }
}

/// Startup legacy-home migration across the default `~/.intentd/w`, the boot
/// `remoteAgents.workDir`, and any durable last-known work bases recorded in
/// `<data_dir>/executor-work-bases`. Updates `<data_dir>/executor-work-bases`
/// so external on-disk edits to `config.toml` (including rejected reloads
/// followed by a restart) still recover legacy homes from the prior base.
fn startup_migrate_executor_legacy_homes(
    data_dir: &std::path::Path,
    default_base: Option<PathBuf>,
    boot_base: Option<&std::path::Path>,
) -> HashMap<ExecutorCredentialId, Vec<PathBuf>> {
    let executor_dir = data_dir.join(EXECUTOR_DIR);
    let known_bases = match storage::read_known_work_bases(data_dir) {
        Ok(bases) => Some(bases),
        Err(error) => {
            tracing::warn!(
                %error,
                "executor: could not read known runner work bases at startup; \
                 preserving existing recovery file untouched"
            );
            None
        }
    };
    let boot_owned = boot_base.map(std::path::Path::to_path_buf);
    let mut bases: Vec<PathBuf> = Vec::new();
    for candidate in default_base
        .into_iter()
        .chain(boot_owned.iter().cloned())
        .chain(known_bases.iter().flatten().cloned())
    {
        if !bases.contains(&candidate) {
            bases.push(candidate);
        }
    }
    let scan = migrate_executor_legacy_homes(&executor_dir, &bases, &HashMap::new());
    if let Some(error) = &scan.scan_error {
        tracing::warn!(
            %error,
            "executor: incomplete legacy workspace home scan at startup; retaining known work bases"
        );
    }
    if let Some(known_bases) = &known_bases {
        persist_known_work_bases(data_dir, boot_owned.as_ref(), known_bases, &scan);
    }
    scan.unpersisted
}

/// Guard a `remoteAgents.workDir` change: before persisting or adopting a new
/// work directory, ensure every credential's legacy workspace homes under the
/// old work directory (and any previously known/unpersisted bases) are durably
/// tracked on disk. Fails closed on incomplete credential enumeration or if
/// any credential still hits `RetentionFailed`, preserving durable
/// last-known-base recovery in `<data_dir>/executor-work-bases` for external
/// on-disk `config.toml` edits followed by a restart.
fn guard_runner_work_dir_change(
    data_dir: &std::path::Path,
    retained_legacy_bases: &Mutex<HashMap<ExecutorCredentialId, Vec<PathBuf>>>,
    home: Option<&std::path::Path>,
    old: &intent_services::SettingsSnapshot,
    new: &intent_services::SettingsSnapshot,
) -> intent_core::Result<()> {
    let old_base = intent_services::try_runner_work_dir(old, home);
    let new_base = intent_services::resolve_runner_work_dir(new, home)?;
    if old_base == new_base {
        return Ok(());
    }
    let executor_dir = data_dir.join(EXECUTOR_DIR);
    let known_bases = storage::read_known_work_bases(data_dir).map_err(|error| {
        intent_core::Error::Internal(format!(
            "cannot change remoteAgents.workDir while reading known runner work bases fails \
             ({error}); ensure executor recovery metadata is readable and retry"
        ))
    })?;
    let mut bases = Vec::new();
    if let Some(base) = home
        .filter(|h| h.is_absolute())
        .map(|h| h.join(".intentd").join("w"))
    {
        bases.push(base);
    }
    if let Some(base) = &old_base {
        if !bases.contains(base) {
            bases.push(base.clone());
        }
    }
    for base in &known_bases {
        if !bases.contains(base) {
            bases.push(base.clone());
        }
    }
    let existing = lock(retained_legacy_bases).clone();
    let scan = migrate_executor_legacy_homes(&executor_dir, &bases, &existing);
    (*lock(retained_legacy_bases)).clone_from(&scan.unpersisted);
    if let Some(error) = &scan.scan_error {
        persist_known_work_bases(data_dir, old_base.as_ref(), &bases, &scan);
        return Err(intent_core::Error::Internal(format!(
            "cannot change remoteAgents.workDir while scanning executor metadata fails \
             ({error}); ensure executor metadata storage is readable and retry"
        )));
    }
    if let Some((cred, failed_bases)) = scan.unpersisted.iter().next() {
        persist_known_work_bases(data_dir, old_base.as_ref(), &known_bases, &scan);
        let base_list = failed_bases
            .iter()
            .map(|b| b.display().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        return Err(intent_core::Error::Internal(format!(
            "cannot change remoteAgents.workDir while legacy workspace homes for credential {} \
             under {base_list} cannot be durably tracked; ensure executor metadata storage is \
             writable and retry",
            cred.0
        )));
    }
    persist_known_work_bases(data_dir, new_base.as_ref(), &known_bases, &scan);
    Ok(())
}

/// Start the executor service, install it behind the listeners' slot and
/// report its live state to `executor.list`. A failure leaves the link
/// refused as disabled and is logged; the daemon keeps running.
pub(crate) async fn start_in_daemon(parts: DaemonParts<'_>) -> Option<Arc<ExecutorService>> {
    use intent_core::WorkspaceApi as _;
    let node_id = match parts.services.store().daemon_id().await {
        Ok(id) => id,
        Err(error) => {
            tracing::warn!(%error, "executor: no daemon id; remote agents are unavailable");
            return None;
        }
    };
    let executable = match std::env::current_exe() {
        Ok(path) => path,
        Err(error) => {
            tracing::warn!(%error, "executor: cannot locate intentd; remote agents are unavailable");
            return None;
        }
    };
    let home_records = Arc::new(ServicesHomeRecords::new(parts.services.clone()));
    home_records.purge().await;
    let report = Arc::new(DaemonReport {
        services: parts.services.clone(),
        routes: parts.routes,
        cache: Mutex::new((Vec::new(), Vec::new(), None)),
        auth_failures: Mutex::new(HashMap::new()),
        refreshing: RefreshCoalescer::default(),
    });
    let deps = ExecutorDeps {
        data_dir: parts.data_dir.to_owned(),
        work_base: {
            let settings = parts.settings.clone();
            Arc::new(move || {
                let snapshot = settings.snapshot();
                intent_services::resolve_runner_work_dir(&snapshot, machine_home().as_deref())
                    .map_err(|e| anyhow::anyhow!("{e}"))
            })
        },
        node_id,
        admission: Arc::new(RegistryAdmission(parts.manager.clone())),
        launch: Arc::new(SettingsLaunch(
            parts.settings.clone(),
            parts.services.may_spawn_provider_locally(),
        )),
        one_shot: Some(Arc::new(ServicesOneShot(parts.services.clone()))),
        node_invite: Some(Arc::new(ServicesNodeInvite(parts.services.clone()))),
        home_records: Some(home_records),
        report: report.clone(),
        executable,
        link_traffic: Some(parts.services.link_traffic().clone()),
        resources: Arc::new(intent_services::host_resources::sample_host),
        purge_idle_after_days: {
            let settings = parts.settings.clone();
            Arc::new(move || {
                intent_services::remote_agents_purge_idle_after_days(&settings.snapshot().effective)
            })
        },
        active_credentials: {
            let store = parts.services.store().clone();
            Arc::new(move || {
                let store = store.clone();
                Box::pin(async move {
                    Ok(store
                        .list_active_executor_credentials()
                        .await?
                        .into_iter()
                        .map(|credential| credential.id)
                        .collect())
                })
            })
        },
    };
    let service =
        match ExecutorService::start(deps, parts.services.subscribe_executor_revocations()) {
            Ok(service) => service,
            Err(error) => {
                tracing::warn!(%error, "executor: remote agents are unavailable on this machine");
                return None;
            }
        };
    // Keep the provider report warm while any executor credential is
    // active; model discovery may run provider CLIs, so it never runs on a
    // bind, and never on a machine no backend was given access to. A change
    // of the enabled providers is reported to the bound backends at once, and
    // so is a refresh that changes the report (the first full one included).
    // caller-binding: allow — the executor service's background report refresh
    let refresher = tokio::spawn({
        let report = Arc::downgrade(&report);
        let active_credentials = service.deps.active_credentials.clone();
        let service = Arc::downgrade(&service);
        let registry = parts.settings.clone();
        let mut settings = registry.subscribe();
        let enabled_now = move || {
            intent_services::feature_api::provider_enablement::ProviderEnablement::of(
                &registry.snapshot().effective,
            )
            .disabled_provider_ids()
        };
        let mut enabled = EnabledWatch::new(enabled_now());
        async move {
            let mut tick = tokio::time::interval(REPORT_POLL);
            let mut last = None;
            let mut watching = true;
            loop {
                tokio::select! {
                    _ = tick.tick() => {}
                    changed = settings.changed(), if watching => {
                        if changed.is_err() {
                            watching = false;
                        }
                    }
                }
                let Some(report) = report.upgrade() else {
                    return;
                };
                let active = match active_credentials().await {
                    Ok(active) => !active.is_empty(),
                    Err(error) => {
                        tracing::warn!(%error, "executor: cannot read executor credentials");
                        continue;
                    }
                };
                let enabled_changed = enabled.take_change(enabled_now());
                let now = std::time::Instant::now();
                if enabled_changed {
                    match service.upgrade() {
                        Some(service) if active => {
                            service.enabled_providers_changed().await;
                            last = Some(now);
                        }
                        Some(_) => report.reconcile(),
                        None => return,
                    }
                } else if !active {
                    last = None;
                } else if report_due(active, last, now) {
                    match service.upgrade() {
                        Some(service) => service.refresh_report().await,
                        None => return,
                    }
                    last = Some(now);
                }
            }
        }
    });
    *lock(&service.refresher) = Some(refresher);
    // Migrate any pre-pointer workspace homes under the default `~/.intentd/w`,
    // the boot work dir, and any previously recorded work bases into
    // `<root>/homes/<homeId>/home` pointers before any live or external
    // `remoteAgents.workDir` change can strand them, and guard future
    // `remoteAgents.workDir` changes so `config.toml` is never updated while
    // any legacy base exists only in memory or credential enumeration fails.
    {
        let data_dir = parts.data_dir.to_path_buf();
        let default_base = machine_home()
            .filter(|h| h.is_absolute())
            .map(|h| h.join(".intentd").join("w"));
        let boot_base = (service.deps.work_base)().ok().flatten();
        if let Ok(unpersisted) = tokio::task::spawn_blocking(move || {
            startup_migrate_executor_legacy_homes(&data_dir, default_base, boot_base.as_deref())
        })
        .await
        {
            if !unpersisted.is_empty() {
                *lock(&service.retained_legacy_bases) = unpersisted;
            }
        }
    }
    {
        let data_dir = parts.data_dir.to_path_buf();
        let guard_service = Arc::downgrade(&service);
        let _ = parts
            .settings
            .install_runner_work_dir_guard(Arc::new(move |old, new| {
                let Some(service) = guard_service.upgrade() else {
                    return Ok(());
                };
                guard_runner_work_dir_change(
                    &data_dir,
                    &service.retained_legacy_bases,
                    machine_home().as_deref(),
                    old,
                    new,
                )
            }));
    }
    parts.slot.install(service.clone());
    parts.services.attach_executor_liveness(parts.slot.clone());
    Some(service)
}

/// The machine user's home directory, which a leading `~` in a provider
/// profile's account directory refers to.
fn machine_home() -> Option<std::path::PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .filter(|home| !home.is_empty())
        .map(std::path::PathBuf::from)
}

/// The platform this machine runs on, as a backend's placement sees it.
fn host_platform() -> anyhow::Result<AgentPlatform> {
    platform_of(std::env::consts::OS, std::env::consts::ARCH)
}

fn platform_of(os: &str, arch: &str) -> anyhow::Result<AgentPlatform> {
    let os = match os {
        "linux" => NodeOs::Linux,
        "macos" => NodeOs::Macos,
        other => bail!("remote agents run on Linux and macOS, not {other}"),
    };
    let arch = match arch {
        "x86_64" => NodeArch::X86_64,
        "aarch64" => NodeArch::Aarch64,
        other => bail!("remote agents run on x86_64 and aarch64, not {other}"),
    };
    Ok(AgentPlatform { os, arch })
}

#[cfg(test)]
mod tests;
