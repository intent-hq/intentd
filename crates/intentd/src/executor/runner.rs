//! Runs one backend's remote agents on this machine: admission against the
//! machine's shared agent limits, provider processes started with
//! `intent_acp::spawn_provider` (resolved like a local agent's) and driven
//! over the local ACP client, and a journal record for everything the
//! backend must see.
//!
//! Head learns about an agent only through the journal: provider
//! `session/update` notifications, turn ends and process exits (including a
//! launch that failed or was refused for capacity). Records of one agent are
//! journaled in order by a single per-agent pump.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use serde_json::Value;
use tokio::process::Child;
use tokio::sync::{mpsc, oneshot, watch};
use zeroize::Zeroizing;

use intent_acp::session::ActivityTracker;
use intent_acp::NpxLaunchDir;
use intent_acp::{
    ClientRequestHandler, Connection, ConnectionHooks, EventSink, FileService,
    IncomingNotification, IncomingRequest, PermissionPolicy, PermissionRegistry, ProfileEnv,
    SinkEvent, SpawnOptions,
};
use intent_core::node_link::{
    CheckoutOf, CheckoutRead, CheckoutReadOutcome, CheckoutReadReply, ExitFailure, FinalPush,
    ForgeFetchLaunch, ForgeLaunch, GitIdentity, JournalBody, JournalRecord, LaunchCommand,
    LeaseBinding, MachineCapacity, SetupRetry, SetupRetryOutcome, SetupRetryReply, SteerReply,
    SteerRequest, StopOutcome, WorkerStop, WorkerStopReply, AGENT_WORKERS_PROTOCOL,
    SETUP_RETRY_PROTOCOL, SKILLS_PROTOCOL, STEERING_PROTOCOL,
};
use intent_core::nodes::NodeCounter;
use intent_core::placement::CapacityRefusal;
use intent_core::remote_launch::workspace_api::MAX_LINK_ATTACHMENT_CHUNK_BYTES;
use intent_core::{AgentId, BoxFuture, WorkspaceId};
use intent_nodes::journal::{Journal, JournalEntry};
use intent_providers::ProviderConfig;

use super::checkout::{
    Checkouts, FreshCheckout, Prepared, FINAL_PUSH_TIMEOUT, PLAIN_EXIT_PUSH_TIMEOUT,
    WIP_PUSH_TIMEOUT,
};
use super::scripts::ScriptProcesses;
use super::setup::{self, SetupOutput, SetupStatus, SetupView};
use super::skills;
use super::storage::ProviderSession;
use super::terminals::TermOwner;
use super::workspace_api::{self, HeadLink};

/// Error codes at the start of a journaled launch or turn error.
mod home_calls;
mod home_events;
mod homes;
mod waits;

pub(super) mod codes {
    /// The machine's shared agent limits (count or memory) deny the launch.
    pub const CAPACITY: &str = "node-capacity";
    /// The provider is not available on this machine.
    pub const PROVIDER: &str = "node-provider-unavailable";
    /// The provider process could not be started or set up.
    pub const START: &str = "node-agent-start-failed";
    /// A launch without a profile failed because the provider is not signed
    /// in on this machine.
    pub const SIGNED_OUT: &str = "node-provider-signed-out";
    /// The selected provider profile cannot be used on this node (a missing
    /// account folder, or an overlay the node cannot read). Nothing falls
    /// back to the node's own login.
    pub const PROFILE: &str = "node-profile-unavailable";
    /// The agent's checkout of its base commit could not be prepared.
    pub const CHECKOUT: &str = "node-checkout-failed";
    /// The agent is not running on this node.
    pub const NOT_RUNNING: &str = "node-agent-not-running";
    /// The agent already has a turn running.
    pub const BUSY: &str = "node-agent-busy";
    /// The turn failed.
    pub const TURN: &str = "node-turn-failed";
    /// The node is shutting down and starts no more agents.
    pub const SHUTTING_DOWN: &str = intent_core::node_link::NODE_SHUTTING_DOWN_CODE;
}

/// How long a prompt that arrives while a cancelled turn is ending waits
/// for that turn to end before it is refused as busy.
const CANCEL_SETTLE: Duration = Duration::from_secs(30);

/// How long a stopped provider gets to exit after SIGTERM before SIGKILL.
const TERM_GRACE: Duration = Duration::from_secs(2);
/// How long `kill_tree` waits for a direct child to be reaped after SIGKILL
/// (guards against D-state / unreapable processes wedging `StopAck`).
const KILL_WAIT: Duration = Duration::from_secs(5);
/// How long the Linux `/proc/*/environ` scan in `marked_processes` may run
/// before yielding to teardown (matches `PS_SNAPSHOT_TIMEOUT`).
const MARKED_SCAN_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a detached `session/cancel` delivery waits when a wedged provider's
/// stdin writer queue is full.
const CANCEL_NOTIFY_TIMEOUT: Duration = Duration::from_secs(2);
/// How long `run_agent` waits for an active setup retry to finish after
/// signalling it to stop.
const SETUP_CLOSE_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum time `pump()` spends draining buffered `notes` ahead of a queued
/// `Mark::Exited` before prioritizing `Mark::Exited` so `StopAck` cannot stall.
const EXIT_JOURNAL_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
/// Threshold above which a plain stop emits structured per-phase timing logs.
const SLOW_STOP_WARN_THRESHOLD: Duration = Duration::from_secs(5);
/// The longest a launch waits for a removal of its agent's checkout (by the
/// bind sweep or a final stop) before it exits with a checkout failure.
const CHECKOUT_REMOVAL_WAIT: Duration = Duration::from_secs(5 * 60);
/// The longest a launch over the shared limits waits for idle local agents
/// to be taken back before it is refused for capacity.
const RECLAIM_WAIT: Duration = Duration::from_secs(30);
/// How often a running provider's descendants are snapshotted, so helpers
/// that left its process group can still be found after it exits (its
/// children are reparented the moment it exits).
const TRACK_INTERVAL: Duration = Duration::from_secs(1);

/// Set in every provider's environment to a value unique to that run, so
/// its helpers (which inherit it) can be found after the provider exits,
/// wherever they were reparented to.
const RUN_MARKER_ENV: &str = "INTENT_NODE_RUN";

/// Where every agent of a backend that handed over its GitHub token finds
/// it (nodeProtocol 15).
pub(super) const GH_TOKEN_ENV: &str = "GH_TOKEN";

/// The variable a remote agent gets the backend's GitLab token in
/// (nodeProtocol 24).
pub(super) const GITLAB_TOKEN_ENV: &str = "GITLAB_TOKEN";

/// The GitLab instance `glab` talks to, set with the GitLab token
/// (nodeProtocol 24).
pub(super) const GITLAB_HOST_ENV: &str = "GITLAB_HOST";
/// The whole of a runner's shutdown: its script runs end (bounded by
/// [`super::scripts::REAP_WAIT`]), then its agents are stopped, push their
/// last work (each push bounded by [`FINAL_PUSH_TIMEOUT`]), are cleaned up
/// and have their queued records (each one fsync'd) journaled, and every
/// final stop's cleanup under way finishes.
pub(super) const SHUTDOWN_WAIT: Duration = Duration::from_secs(75);

// A shutdown push gets its whole bound after the scripts are reaped and the
// agent is killed, all within the shutdown, and the shutdown ends well
// before the sitter force-kills a stopping daemon, leaving the rest of the
// daemon's stop room too, so a push is never killed midway
// (intent-hq/intent#8437).
const _: () = assert!(
    super::scripts::REAP_WAIT.as_secs() + TERM_GRACE.as_secs() + FINAL_PUSH_TIMEOUT.as_secs()
        < SHUTDOWN_WAIT.as_secs()
);
const _: () = assert!(
    SHUTDOWN_WAIT.as_secs() + 10 <= intentd_sitter::supervisor::DEFAULT_KILL_TIMEOUT.as_secs()
);
// Worst-case sequential phases of a plain `Stop -> StopAck` stay well below
// head's 90s `Tuning::stop_wait` budget (intent-hq/intent#11649): both when
// stopping a running provider and when stopping during initial setup.
const _: () = assert!(
    MARKED_SCAN_TIMEOUT.as_secs()
        + 2 // intent_acp::descendant_sweep PS_SNAPSHOT_TIMEOUT
        + TERM_GRACE.as_secs()
        + KILL_WAIT.as_secs()
        + 1 // intent_acp::descendant_sweep SWEEP_TERM_GRACE (500ms rounded up)
        + SETUP_CLOSE_TIMEOUT.as_secs()
        + PLAIN_EXIT_PUSH_TIMEOUT.as_secs()
        + EXIT_JOURNAL_DRAIN_TIMEOUT.as_secs()
        < 60
);
const _: () = assert!(
    super::scripts::REAP_WAIT.as_secs()
        + super::setup::STOP_UNTRACKED_TIMEOUT.as_secs()
        + PLAIN_EXIT_PUSH_TIMEOUT.as_secs()
        + EXIT_JOURNAL_DRAIN_TIMEOUT.as_secs()
        < 60
);

/// How this machine launches a provider: its registry entry, the executable
/// a local agent of it would spawn (or the npx package), and extra
/// environment.
#[derive(Debug, Clone)]
pub(crate) struct ProviderLaunch {
    pub config: ProviderConfig,
    pub binary: Option<PathBuf>,
    pub npx_fallback_binary: Option<PathBuf>,
    pub npx_fallback_package: Option<&'static str>,
    pub extra_env: BTreeMap<String, String>,
}

impl ProviderLaunch {
    /// True when this launch spawns via `npx` rather than a resolved binary
    /// (matches [`SpawnOptions::via_npx`]).
    pub(super) fn via_npx(&self) -> bool {
        self.binary.is_none()
            && self.npx_fallback_binary.is_some()
            && self.npx_fallback_package.is_some()
    }
}

/// The machine's shared agent limits, which local agents count against
/// too. A launch they deny is refused, never queued.
pub(crate) trait Admission: Send + Sync {
    /// Take back idle local agents' processes while the limits would deny a
    /// launch, as a local spawn does. Never waits for a busy one.
    fn reclaim_idle(&self) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
    /// Take a slot for `agent_id`, or say which limit denies it.
    fn try_admit(&self, agent_id: &AgentId) -> Result<(), CapacityRefusal>;
    /// Give `agent_id`'s slot back.
    fn release(&self, agent_id: &AgentId);
    /// The limits and their use, for the capabilities report.
    fn capacity(&self) -> MachineCapacity;
}

/// What a launch reads from the machine's settings when it starts.
pub(crate) trait MachineLaunch: Send + Sync {
    /// Resolve `provider` as a local spawn would. The error is a short
    /// reason, never a path or setting value.
    fn resolve(&self, provider: &str) -> Result<ProviderLaunch, String>;
    /// `remoteAgents.permission`: how provider permission prompts are
    /// answered.
    fn policy(&self) -> PermissionPolicy;
    /// Whether this machine may hold workspace homes now: its
    /// `remoteAgents.allowHomes`. A launch that does not say holds none.
    fn allows_homes(&self) -> bool {
        false
    }
}

/// Runs a quick action a backend sent (`oneShot`, nodeProtocol 18) with
/// this machine's own one-shot route.
pub(crate) trait MachineOneShot: Send + Sync {
    fn run(
        &self,
        frame: intent_core::node_link::OneShot,
        profile: Option<ProfileEnv>,
    ) -> intent_core::BoxFuture<'static, intent_core::node_link::OneShotReply>;
}

/// Mints a short-lived single-use `intent://node` invite for an authenticated
/// backend transferring this runner to another backend (`nodeInvite`, nodeProtocol 25).
pub(crate) trait MachineNodeInvite: Send + Sync {
    fn mint(
        &self,
        request: intent_core::node_link::NodeInviteRequest,
    ) -> intent_core::BoxFuture<'static, intent_core::node_link::NodeInviteReply>;
}

/// A running home call: the binding generation of the link that asked for
/// it, the target home id, and the sender that ends it (taken once sent: an
/// ended call stays listed until what it started is cleaned up).
type RunningHomeCall = (
    NodeCounter,
    intent_core::HomeId,
    Option<tokio::sync::oneshot::Sender<()>>,
);

/// Summary of one idle workspace cleanup pass across agents and homes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct IdlePurgeReport {
    pub(crate) purged_agents: usize,
    pub(crate) purged_homes: usize,
    pub(crate) skipped_push_failed: usize,
    pub(crate) failed: usize,
}

impl IdlePurgeReport {
    pub(crate) fn merge(&mut self, other: Self) {
        self.purged_agents += other.purged_agents;
        self.purged_homes += other.purged_homes;
        self.skipped_push_failed += other.skipped_push_failed;
        self.failed += other.failed;
    }

    pub(crate) fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// Minimum spacing between throttled disk writes of `last-used` for the same
/// checkout on hot paths (prompts, home calls, file pulls).
const TOUCH_THROTTLE: Duration = Duration::from_secs(60);

/// The machine's hidden workspace records of open home checkouts and the
/// in-process dispatch of a backend's home calls against them
/// (nodeProtocol 19, node-link.md "Files and git on the home").
pub(crate) trait HomeRecords: Send + Sync {
    /// The hidden record ([`intent_core::WorkspaceId::new_home_record`])
    /// whose checkout is `worktree`: the one an earlier open of the same
    /// checkout made (kept across reopens and restarts, so what calls
    /// stored under it stays), or a new one.
    fn register(
        &self,
        home: &intent_core::node_link::HomeRef,
        worktree: &std::path::Path,
    ) -> intent_core::BoxFuture<'static, anyhow::Result<intent_core::WorkspaceId>>;
    /// Remove the record [`Self::register`] made for `worktree`: its home
    /// is being removed.
    fn forget(&self, worktree: &std::path::Path) -> intent_core::BoxFuture<'static, ()>;
    /// Run `method` with `params` (whose `workspaceId` names the record) as
    /// the daemon does for a client, as the daemon caller. When `stop`
    /// turns `true` the call ends early, a command it started reaped first.
    fn dispatch(
        &self,
        method: String,
        params: serde_json::Map<String, serde_json::Value>,
        stop: tokio::sync::watch::Receiver<bool>,
    ) -> intent_core::BoxFuture<
        'static,
        Result<serde_json::Value, intent_core::node_link::HomeCallError>,
    >;
    /// The id of `record`'s git root at `path` (a repository root in its
    /// checkout), registered now when it has none.
    fn root(
        &self,
        _record: &intent_core::WorkspaceId,
        _path: &std::path::Path,
    ) -> intent_core::BoxFuture<'static, anyhow::Result<String>> {
        Box::pin(async { Err(anyhow::anyhow!("this machine records no git roots")) })
    }
    /// Watch the home checkout `worktree` under its `record` (node-link.md
    /// "File and git events of a home") until the returned guard is
    /// dropped; `None` when this machine relays no home events.
    fn watch(
        &self,
        _record: &intent_core::WorkspaceId,
        _worktree: &std::path::Path,
    ) -> Option<HomeWatchGuard> {
        None
    }
    /// The events published for every hidden record, which the relay
    /// sends on to the backend; `None` when there are none to relay.
    fn events(&self) -> Option<tokio::sync::broadcast::Receiver<Arc<intent_core::Event>>> {
        None
    }
    /// Publish `record`'s git status again soon.
    fn refresh(&self, _record: &intent_core::WorkspaceId) {}
}

/// What keeps a home checkout's watches running ([`HomeRecords::watch`]).
pub(crate) type HomeWatchGuard = Box<dyn std::any::Any + Send>;

/// What the runner needs.
pub(super) struct RunnerConfig {
    /// Runs quick actions; `None` answers every `oneShot` as unavailable.
    pub one_shot: Option<Arc<dyn MachineOneShot>>,
    /// Mints delegated node invites (`nodeInvite`, nodeProtocol 25).
    pub node_invite: Option<Arc<dyn MachineNodeInvite>>,
    /// Answers home calls; `None` refuses every `homeCall`.
    pub home_records: Option<Arc<dyn HomeRecords>>,
    pub admission: Arc<dyn Admission>,
    pub launch: Arc<dyn MachineLaunch>,
    pub checkouts: Arc<dyn Checkouts>,
    pub journal: Journal,
    /// The node user's home: a leading `~` in a profile's account directory
    /// expands against it.
    pub home: Option<PathBuf>,
    /// The executable providers run as `mcp-bridge` to reach an agent's
    /// workspace MCP server.
    pub mcp_bridge_exe: PathBuf,
    /// The backend's helper socket, which `intentd git-credential --node`
    /// asks for the live forge token (nodeProtocol 15); `None` gives no
    /// agent the credential helper.
    pub git_socket: Option<PathBuf>,
    /// What a sub-agent's own forge helper socket needs (nodeProtocol 17);
    /// `None` gives no sub-agent a fetch path.
    pub forge_git: Option<ForgeGit>,
    /// Told the provider when a launch without a profile fails to
    /// authenticate.
    pub auth_failed: AuthFailed,
    /// Where folders other agents pull are packed (nodeProtocol 16).
    pub pull_staging: PathBuf,
}

/// The machine's git sessions and `git-remote-intent` directory, for the
/// forge helper socket of a sub-agent (nodeProtocol 17).
#[derive(Clone)]
pub(super) struct ForgeGit {
    pub helper_dir: PathBuf,
    pub sessions: intent_transport::node_link::NodeGitSessions,
}

/// A sub-agent's own forge helper socket, served until dropped.
struct ForgeSocket {
    path: PathBuf,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for ForgeSocket {
    fn drop(&mut self) {
        self.task.abort();
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Told a provider id when that provider's default account (a launch
/// without a profile) failed to authenticate.
pub(crate) type AuthFailed = Arc<dyn Fn(&str) + Send + Sync>;

/// The node's agents. Cloning shares them.
#[derive(Clone)]
pub(super) struct Runner {
    inner: Arc<Inner>,
}

/// How many recent steers the machine remembers, so a backend that resends
/// one after a link drop gets its answer instead of a second injection.
const REMEMBERED_STEERS: usize = 128;

/// Recent steers by request id: the answer, or `None` while it runs.
#[derive(Default)]
struct SteerLedger {
    answers: HashMap<intent_core::node_link::LinkId, watch::Receiver<Option<SteerReply>>>,
    order: std::collections::VecDeque<intent_core::node_link::LinkId>,
}

/// A steer request id's place in the [`SteerLedger`].
enum SteerClaim {
    /// First sighting: run the steer and send its answer here.
    First(watch::Sender<Option<SteerReply>>),
    /// Seen before: wait here for the first answer.
    Seen(watch::Receiver<Option<SteerReply>>),
}

impl SteerLedger {
    fn claim(&mut self, request_id: intent_core::node_link::LinkId) -> SteerClaim {
        if let Some(answer) = self.answers.get(&request_id) {
            return SteerClaim::Seen(answer.clone());
        }
        let (tx, rx) = watch::channel(None);
        self.answers.insert(request_id, rx);
        self.order.push_back(request_id);
        while self.order.len() > REMEMBERED_STEERS {
            if let Some(oldest) = self.order.pop_front() {
                self.answers.remove(&oldest);
            }
        }
        SteerClaim::First(tx)
    }
}

type SteerHandoffResult = intent_acp::AcpResult<intent_acp::session::PromptOutcome>;

struct ActivePromptTurn {
    token: u64,
    /// Flipped by [`Runner::cancel`] before sending `session/cancel`, so any
    /// concurrent steering prompt not yet written to stdin is withheld.
    cancel_fence: Arc<std::sync::atomic::AtomicBool>,
}

/// Open prompt-turn state for concurrent-prompt steering (Antigravity).
#[derive(Default)]
struct SteerHandoffs {
    active: Option<ActivePromptTurn>,
    next_token: u64,
    queue: std::collections::VecDeque<oneshot::Receiver<SteerHandoffResult>>,
}

impl SteerHandoffs {
    fn arm(
        &mut self,
    ) -> Option<(
        oneshot::Sender<SteerHandoffResult>,
        Arc<std::sync::atomic::AtomicBool>,
    )> {
        let active = self.active.as_ref()?;
        if active
            .cancel_fence
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return None;
        }
        let (tx, rx) = oneshot::channel();
        self.queue.push_back(rx);
        Some((tx, Arc::clone(&active.cancel_fence)))
    }

    fn revoke_cancel_fence(&self) {
        if let Some(active) = &self.active {
            active
                .cancel_fence
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct TurnState {
    /// Whether a turn owns the agent's provider slot.
    busy: bool,
    /// The running turn was cancelled: an interrupting prompt arriving before
    /// it ends waits for `!busy` (up to [`CANCEL_SETTLE`]) instead of being
    /// refused with `node-agent-busy`. Always `false` when `!busy`.
    cancelled: bool,
    /// Counts cancels. Any prompt whose `accepted` snapshot differs from this
    /// counter has been cancelled before reaching the provider.
    cancels: u64,
}

enum TurnClaim {
    Claimed { accepted: u64 },
    WaitForCancel { accepted: u64 },
    Cancelled,
    Busy,
}

struct SteerHandoffGuard<'a> {
    handoffs: &'a Mutex<SteerHandoffs>,
    token: u64,
}

impl<'a> SteerHandoffGuard<'a> {
    /// Open a prompt turn for concurrent-prompt handoffs unless a cancel
    /// already arrived since `accepted`.
    fn enter(
        handoffs: &'a Mutex<SteerHandoffs>,
        turn: &watch::Sender<TurnState>,
        accepted: u64,
    ) -> Option<Self> {
        let mut state = lock(handoffs);
        state.next_token = state.next_token.wrapping_add(1).max(1);
        let token = state.next_token;
        let cancel_fence = Arc::new(std::sync::atomic::AtomicBool::new(false));
        state.active = Some(ActivePromptTurn {
            token,
            cancel_fence,
        });
        state.queue.clear();
        if turn.borrow().cancels != accepted {
            state.active = None;
            return None;
        }
        Some(Self { handoffs, token })
    }

    fn take_or_close(&mut self) -> Option<oneshot::Receiver<SteerHandoffResult>> {
        let mut state = lock(self.handoffs);
        if state.active.as_ref().map(|a| a.token) != Some(self.token) {
            return None;
        }
        if let Some(next) = state.queue.pop_front() {
            return Some(next);
        }
        state.active = None;
        None
    }
}

impl Drop for SteerHandoffGuard<'_> {
    fn drop(&mut self) {
        let mut state = lock(self.handoffs);
        if state.active.as_ref().map(|a| a.token) == Some(self.token) {
            state.active = None;
            state.queue.clear();
        }
    }
}

struct Inner {
    one_shot: Option<Arc<dyn MachineOneShot>>,
    /// Recent steers (nodeProtocol 27), so a resent steer is answered once.
    steers: Mutex<SteerLedger>,
    node_invite: Option<Arc<dyn MachineNodeInvite>>,
    home_records: Option<Arc<dyn HomeRecords>>,
    /// Running home calls, by request id, with the binding generation of
    /// the link that asked for them and the sender that ends one (taken
    /// once sent: an ended call stays listed until what it started is
    /// cleaned up).
    home_calls: Mutex<HashMap<intent_core::node_link::LinkId, RunningHomeCall>>,
    /// Running quick actions, by request id, with the binding generation of
    /// the link that asked for them: dropping the sender ends one.
    one_shots: Mutex<
        HashMap<intent_core::node_link::LinkId, (NodeCounter, tokio::sync::oneshot::Sender<()>)>,
    >,
    admission: Arc<dyn Admission>,
    launch: Arc<dyn MachineLaunch>,
    checkouts: Arc<dyn Checkouts>,
    home: Option<PathBuf>,
    mcp_bridge_exe: PathBuf,
    git_socket: Option<PathBuf>,
    forge_git: Option<ForgeGit>,
    auth_failed: AuthFailed,
    /// The newest bound link; agents forward control-plane calls on it.
    head: HeadLink,
    journal: Arc<Mutex<Journal>>,
    appended: watch::Sender<NodeCounter>,
    state: Mutex<State>,
    /// Each agent's journal pump; shutdown waits for them so an agent's
    /// queued output and exit are durable before the node exits.
    pumps: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// The binding of the newest link session. Link sessions take it around
    /// adoption and every side effect, so a replaced session can act on
    /// nothing (see `session.rs`).
    link_gate: tokio::sync::Mutex<Option<LeaseBinding>>,
    /// Machine runs of the agents' saved scripts (nodeProtocol 8).
    scripts: ScriptProcesses,
    /// Runs the agents' setup scripts (nodeProtocol 10).
    pty: Arc<intent_pty::PtyHost>,
    /// Notified each time the bind sweep finishes removing one checkout.
    swept: tokio::sync::Notify,
    /// One push at a time per checkout, keyed by its owner: the owner and
    /// every agent sharing its checkout (nodeProtocol 13) push through it.
    push_locks: Mutex<HashMap<AgentId, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    /// Set when shutdown begins: an ordinary push still under way is
    /// cancelled, so the agent's last push starts within the budget.
    closing_signal: watch::Sender<bool>,
    /// The backend's `headSession` and lease agents from the newest bound
    /// hello (nodeProtocol 14): a secret is held only for an agent on the
    /// lease, and a new session drops every secret.
    head_session: Mutex<HeadSession>,
    /// Serves pieces of the agents' checkout files to other agents'
    /// `ws.file.pull` (nodeProtocol 16).
    pulls: Arc<intent_services::checkout_transfer::PieceSource>,
    /// How long a provider may take to answer `initialize`.
    start_timeouts: Mutex<StartTimeouts>,
    /// Phase bounds for the plain `Stop -> StopAck` critical path (overridable
    /// in tests).
    stop_bounds: Mutex<StopBounds>,
    /// The bound backend's workspace homes (nodeProtocol 19).
    homes: Mutex<homes::Homes>,
    /// One lock per home, held by its open, reopen, push, stop or purge.
    home_opens: homes::HomeLocks,
    /// The longest an agent start waits on its home (overridable in tests).
    home_wait: Mutex<Duration>,
    /// The longest a launch waits for its checkout's removal (overridable in
    /// tests).
    checkout_removal_wait: Mutex<Duration>,
    /// Held while a launch takes idle local agents back and then starts:
    /// one at a time, so a launch keeps the slot its reclaim freed.
    reclaims: Arc<tokio::sync::Mutex<()>>,
    /// In-flight home lifecycle operations (`home_open` including partial
    /// cleanup, `home_push`, `home_stop`).
    home_ops_in_flight: Arc<std::sync::atomic::AtomicUsize>,
    /// Set once the relay of the homes' file and git events runs.
    home_relay: std::sync::atomic::AtomicBool,
    /// One lock per home, held for the whole of its stop (node-link.md
    /// "Home final stop"): a resend waits for the stop under way, and a stop
    /// of one home never waits on another's.
    home_stops: homes::HomeLocks,
    /// Launches waiting before their agent exists, for the runner's waits.
    pending_launches: waits::PendingLaunches,
    /// Terminals on the bound backend's homes (nodeProtocol 19).
    terminals: crate::executor::terminals::HomeTerminals,
    /// The repositories whose warm template is being built: one build per
    /// repository at a time.
    warm_builds: Mutex<std::collections::HashSet<String>>,
    /// Highest journal sequence acknowledged by the bound backend, so shutdown
    /// can wait briefly for `Exited` records to be delivered before closing
    /// the link.
    acked: watch::Sender<NodeCounter>,
    /// Throttles repeated `last-used` disk writes on hot paths (`a:<id>` or `h:<id>`).
    last_touched: Mutex<HashMap<String, std::time::Instant>>,
}

/// The longest a provider's first start after a link binds may take to
/// answer `initialize`: the machine has often just woken, and its first
/// provider start loads it cold.
const COLD_INITIALIZE_TIMEOUT: Duration = Duration::from_secs(90);

/// See [`Inner::start_timeouts`].
struct StartTimeouts {
    warm: Duration,
    warm_npx: Duration,
    cold: Duration,
    /// A link bound and no provider has started since.
    cold_pending: bool,
}

impl Default for StartTimeouts {
    fn default() -> Self {
        let warm = intent_acp::initialize_timeout();
        let warm_npx = warm.max(intent_acp::NPX_INITIALIZE_TIMEOUT);
        Self {
            warm,
            warm_npx,
            cold: warm_npx.max(COLD_INITIALIZE_TIMEOUT),
            cold_pending: false,
        }
    }
}

/// See [`Inner::stop_bounds`].
#[derive(Clone, Copy)]
struct StopBounds {
    marked_scan: Duration,
    term_grace: Duration,
    kill_wait: Duration,
    setup_close: Duration,
    plain_exit_push: Duration,
    exit_journal_drain: Duration,
    slow_stop_warn: Duration,
    /// How long a home stop waits for the agents sharing the home to stop.
    home_sharers: Duration,
}

impl Default for StopBounds {
    fn default() -> Self {
        Self {
            marked_scan: MARKED_SCAN_TIMEOUT,
            term_grace: TERM_GRACE,
            kill_wait: KILL_WAIT,
            setup_close: SETUP_CLOSE_TIMEOUT,
            plain_exit_push: PLAIN_EXIT_PUSH_TIMEOUT,
            exit_journal_drain: EXIT_JOURNAL_DRAIN_TIMEOUT,
            slow_stop_warn: SLOW_STOP_WARN_THRESHOLD,
            home_sharers: homes::STOP_SHARERS_WAIT,
        }
    }
}

/// Per-phase durations recorded during an agent's teardown for slow-stop
/// diagnostics.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct StopPhases {
    kill_tree_ms: u64,
    setup_close_ms: u64,
    push_wip_ms: u64,
    exit_queued_at: Option<tokio::time::Instant>,
    exit_journal_ms: u64,
}

/// See [`Inner::head_session`].
#[derive(Default)]
struct HeadSession {
    session: Option<String>,
    lease_agents: HashSet<AgentId>,
    /// Agents that ended here for good (a final stop or the bind sweep): a
    /// `secretPut` still in flight for one is refused.
    ended: HashSet<AgentId>,
}

#[derive(Default)]
struct State {
    /// Shutdown began: no more agents start.
    closing: bool,
    /// Running (or starting) agents; their count is the capacity in use.
    agents: HashMap<AgentId, Arc<Agent>>,
    /// The workspace of every agent launched since start, so a prompt for an
    /// agent that has exited can still be answered with a journal record.
    workspaces: HashMap<AgentId, WorkspaceId>,
    /// Agents that left `agents` (their process tree is gone and their slot
    /// free) whose exit record is not journaled yet, so a stop arriving in
    /// that window still waits for the record.
    exiting: HashMap<AgentId, (watch::Receiver<ExitRecord>, Arc<Mutex<StopPhases>>)>,
    /// Why each agent that left `agents` exited ([`exit_detail`]), for a
    /// prompt that arrives after it; cleared by its next launch or when it
    /// ends here for good.
    exit_details: HashMap<AgentId, String>,
    /// Agents a final stop is pushing and removing, each with the one
    /// cleanup every repeat of that stop joins (`None` until it finishes).
    /// The bind sweep leaves their checkouts to it, and a launch waits for
    /// it.
    finalizing: HashMap<AgentId, watch::Receiver<Option<FinalStopDone>>>,
    /// Agents launched since the newest bind sweep took its list: the sweep
    /// never removes their checkouts.
    launched: HashSet<AgentId>,
    /// Agents whose checkout the bind sweep is removing now; their launch
    /// waits for it.
    sweeping: HashSet<AgentId>,
    /// Per agent, held while a `pending` checkout's removal runs (it
    /// outlives a stopped launch): the next launch waits for it.
    pending_removals: HashMap<AgentId, Arc<tokio::sync::Mutex<()>>>,
    /// Every agent launched since start into another agent's checkout
    /// (nodeProtocol 13), with that checkout's owner.
    shares: HashMap<AgentId, AgentId>,
    /// Every agent launched since start into a workspace home (nodeProtocol 19),
    /// kept across plain stops so script runs, home stops and idle home cleanup
    /// see stopped and exiting home agents too.
    agent_homes: HashMap<AgentId, intent_core::node_link::HomeRef>,
}

impl State {
    /// The owner of the checkout `agent_id` works in: its own, unless it
    /// shares one.
    fn checkout_owner(&self, agent_id: &AgentId) -> AgentId {
        self.shares
            .get(agent_id)
            .cloned()
            .unwrap_or_else(|| agent_id.clone())
    }

    /// Every agent that has worked in `owner`'s checkout, running or not:
    /// a stopped one's script runs may still run there.
    fn sharers(&self, owner: &AgentId) -> Vec<AgentId> {
        self.shares
            .iter()
            .filter(|(_, of)| *of == owner)
            .map(|(agent_id, _)| agent_id.clone())
            .collect()
    }

    /// The agents that work in `owner`'s checkout and are running or
    /// exiting.
    fn live_sharers(&self, owner: &AgentId) -> Vec<AgentId> {
        self.shares
            .iter()
            .filter(|(agent_id, of)| {
                *of == owner
                    && (self.agents.contains_key(*agent_id) || self.exiting.contains_key(*agent_id))
            })
            .map(|(agent_id, _)| agent_id.clone())
            .collect()
    }

    /// Every agent that has worked in `home_id`'s checkout, running or not:
    /// a plain-stopped one's script runs may still run there.
    pub(super) fn home_sharers(&self, home_id: &intent_core::HomeId) -> Vec<AgentId> {
        self.agent_homes
            .iter()
            .filter(|(_, of)| &of.home_id == home_id)
            .map(|(agent_id, _)| agent_id.clone())
            .collect()
    }

    /// The agents that work in `home_id`'s checkout and are running or
    /// exiting.
    pub(super) fn live_home_sharers(&self, home_id: &intent_core::HomeId) -> Vec<AgentId> {
        self.agent_homes
            .iter()
            .filter(|(agent_id, of)| {
                &of.home_id == home_id
                    && (self.agents.contains_key(*agent_id) || self.exiting.contains_key(*agent_id))
            })
            .map(|(agent_id, _)| agent_id.clone())
            .collect()
    }
}

/// A final stop's answer: the acknowledgement's outcome and push report, or
/// `None` when it may not be acknowledged.
type FinalStopDone = Option<(StopOutcome, FinalPush)>;

/// Finishes a final stop's cleanup when its task ends, normally or not:
/// drops its `finalizing` entry, publishes its answer (`None`, so the stop
/// is not acknowledged and the backend resends it, unless the cleanup set
/// one) and wakes launches waiting on it.
struct FinalizingGuard {
    runner: Runner,
    agent_id: AgentId,
    finished: watch::Sender<Option<FinalStopDone>>,
    result: FinalStopDone,
}

impl Drop for FinalizingGuard {
    fn drop(&mut self) {
        {
            let mut state = lock(&self.runner.inner.state);
            if state
                .finalizing
                .get(&self.agent_id)
                .is_some_and(|done| done.same_channel(&self.finished.subscribe()))
            {
                state.finalizing.remove(&self.agent_id);
            }
        }
        self.finished.send_replace(Some(self.result));
        // A launch waiting for this cleanup goes ahead.
        self.runner.inner.swept.notify_waiters();
    }
}

/// Whether an agent's exit record reached the journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ExitRecord {
    /// Not appended yet.
    Pending,
    Journaled,
    /// The append failed, or the pump ended without one: it never will be.
    Lost,
}

/// Where a launch is after [`Runner::launch_step`] or
/// [`Runner::launch_resume`].
pub(super) enum LaunchStep {
    /// Started, or its refusal journaled.
    Done,
    /// It must first wait; see [`Runner::launch_wait`].
    Wait(Box<PendingLaunch>),
}

/// A launch waiting, off the link's gate, before it can start.
pub(super) struct PendingLaunch {
    command: LaunchCommand,
    wait: LaunchWait,
    /// The exit to journal instead of starting: the wait gave up.
    failed: Option<JournalEntry>,
    /// This launch's turn to take idle agents back, held until it starts.
    reclaim_turn: Option<tokio::sync::OwnedMutexGuard<()>>,
    /// Lists the launch in the runner's waits until it starts.
    listed: waits::PendingEntry,
}

impl PendingLaunch {
    pub(super) fn agent_id(&self) -> &AgentId {
        &self.command.agent_id
    }
}

enum LaunchWait {
    /// A removal of the agent's checkout (the bind sweep, a final stop).
    CheckoutRemoval,
    /// Idle local agents being taken back for the shared limits.
    Reclaim(Box<Result<ProviderLaunch, String>>),
}

/// What [`Runner::stop`] leaves to wait for before the stop may be
/// acknowledged.
pub(super) enum StopWait {
    /// No agent with that id runs or is exiting.
    NotRunning,
    /// Resolves with `outcome` once the agent's exit record is journaled.
    Pending {
        agent_id: AgentId,
        outcome: StopOutcome,
        journaled: watch::Receiver<ExitRecord>,
        stop_phases: Arc<Mutex<StopPhases>>,
        started_at: tokio::time::Instant,
        slow_warn: Duration,
        final_stop: Option<Arc<std::sync::atomic::AtomicBool>>,
    },
}

impl StopWait {
    /// Wait until the stop is applied: the agent's process tree is gone, its
    /// shared slot is free and its exit record is journaled. `None` when the
    /// exit record could not be journaled: the stop must not be
    /// acknowledged (the backend resends it, and the resend finds the agent
    /// not running).
    pub(super) async fn wait(self) -> Option<StopOutcome> {
        match self {
            Self::NotRunning => Some(StopOutcome::NotRunning),
            Self::Pending {
                agent_id,
                outcome,
                mut journaled,
                stop_phases,
                started_at,
                slow_warn,
                final_stop,
            } => {
                let settled = journaled
                    .wait_for(|state| *state != ExitRecord::Pending)
                    .await
                    .map(|state| *state);
                let is_final = final_stop
                    .as_ref()
                    .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::SeqCst));
                let elapsed = started_at.elapsed();
                if !is_final && elapsed >= slow_warn {
                    let phases = *lock(&stop_phases);
                    tracing::warn!(
                        agent = %agent_id,
                        outcome = ?outcome,
                        total_ms = duration_ms(elapsed),
                        kill_tree_ms = phases.kill_tree_ms,
                        setup_close_ms = phases.setup_close_ms,
                        push_wip_ms = phases.push_wip_ms,
                        exit_journal_ms = phases.exit_journal_ms,
                        "node: slow plain stop before StopAck"
                    );
                }
                match settled {
                    Ok(ExitRecord::Journaled) => Some(outcome),
                    // A closed channel without a settled state: the pump is
                    // gone and never journaled the exit.
                    Ok(ExitRecord::Pending | ExitRecord::Lost) | Err(_) => None,
                }
            }
        }
    }
}

/// Whether a launch refusal came from the shared limits alone.
fn is_capacity_refusal(entry: &JournalEntry) -> bool {
    matches!(
        &entry.body,
        JournalBody::Exited { failure: Some(failure), .. } if failure.code == codes::CAPACITY
    )
}

/// A journal entry of `agent` with `body`, outside any turn.
fn agent_entry(agent: &Agent, body: JournalBody) -> JournalEntry {
    JournalEntry {
        owner: agent.id.clone().into(),
        workspace_id: agent.workspace_id.clone(),
        turn_id: None,
        recorded_at: intent_core::now_iso(),
        body,
    }
}

/// What the checkout's setup left for the agent's start.
#[derive(Default)]
struct Settled {
    /// Prepended to the first turn: setup did not complete.
    notice: Option<String>,
    /// The `setupStatus` its `workspace.details` shows.
    overlay: Option<Value>,
    /// The agent was stopped during setup: it does not start.
    stopped: bool,
}

/// Add to `settled` the submodules populated in the checkout at `cwd` that
/// are not among its recorded pins (the setup script or an earlier session
/// initialized them): the first turn's notice names them and the agent's
/// `setupStatus` lists them as `unsentSubmodules`.
async fn unsent_submodules(settled: &mut Settled, cwd: &Path) {
    let cwd = cwd.to_path_buf();
    let found = tokio::task::spawn_blocking(move || {
        let pins = super::checkout::recorded_pins(&cwd);
        intent_git::node_git::unpinned_submodules(&cwd, &pins)
    })
    .await;
    let paths = match found {
        Ok(Ok(paths)) => paths,
        Ok(Err(error)) => {
            tracing::warn!(%error, "node: could not list the checkout's unpinned submodules");
            return;
        }
        Err(error) => {
            tracing::warn!(%error, "node: the unpinned-submodule check did not finish");
            return;
        }
    };
    let Some(notice) = setup::unsent_notice(&paths) else {
        return;
    };
    settled.notice = Some(match settled.notice.take() {
        Some(setup) => format!("{setup}\n\n{notice}"),
        None => notice,
    });
    if let Some(Value::Object(overlay)) = settled.overlay.as_mut() {
        overlay.insert("unsentSubmodules".to_owned(), serde_json::json!(paths));
    }
}

/// What a launch set up of an agent's `forge`.
#[derive(Debug, Default)]
struct ForgeSetup {
    /// In a home checkout: whether its branch was set up, and if so
    /// whether the checkout is on it; `None` when it could not be.
    home_branch: Option<bool>,
    /// The submodules with an `origin` (set now, or kept).
    modules: Vec<String>,
}

struct Agent {
    id: AgentId,
    workspace_id: WorkspaceId,
    /// The launch's provider id and model, for the memory report.
    provider: String,
    model: Option<String>,
    /// The launch's reasoning effort, applied after the model.
    reasoning_effort: Option<String>,
    /// The launch's display labels, for the memory report only.
    labels: intent_core::node_link::LaunchLabels,
    /// The provider process's pid while it runs, for the memory sampler.
    root_pid: Mutex<Option<u32>>,
    /// The commit head launched the agent at, and the checkout cache key.
    base_commit: String,
    repo_key: String,
    /// The submodules its checkout has at their pins (nodeProtocol 10).
    submodules: Vec<intent_core::node_link::SubmodulePin>,
    /// Whether the launch carried a prepared checkout (nodeProtocol 10).
    prepared: bool,
    /// Its setup script, if any.
    setup: Option<intent_core::node_link::SetupCommand>,
    /// The repository's warm script, if any (node-link "Warm checkouts").
    warm: Option<intent_core::node_link::WarmCommand>,
    /// The checkout's progress and setup output while they run, resent
    /// after a reconnect.
    setup_output: Mutex<Option<Arc<SetupOutput>>>,
    /// Its checkout's setup as its workspace API shows it, and a setup
    /// retry under way (nodeProtocol 22).
    setup_view: Arc<SetupView>,
    /// The session's `agentFeatures` snapshot and sub-agent flag, which gate
    /// its workspace API.
    gates: workspace_api::Gates,
    /// The agent's working directory, once prepared.
    worktree: Mutex<Option<PathBuf>>,
    /// Its private temp folder, once prepared: a setup retry's `TMPDIR`.
    tmp: Mutex<Option<PathBuf>>,
    /// Prepended to the agent's first turn (see [`Prepared::notice`]).
    notice: Mutex<Option<String>>,
    /// Invoked once the first turn actually takes [`Self::notice`] so an
    /// `idle-purged` marker or home purge acknowledgement survives a crash
    /// before the first prompt.
    pending_purge_ack: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The machine's name, when head says the agent's last run was on
    /// another machine: its first turn's notice says so.
    new_machine: Option<String>,
    /// Head says the machine resumed from its disk since this agent last
    /// ran here: its first turn's notice says what was kept and lost.
    resumed_from_disk: bool,
    /// Whether this launch is resuming an agent with prior history here
    /// (`load_recorded_session` or an existing record on disk), used to gate
    /// workspace-home purge-recreation notices so brand-new agents do not get them.
    resuming: bool,
    /// Whether this launch still tries to load the recorded provider
    /// session: once only, so the start retried after a provider that died
    /// loading it opens a new session.
    load_recorded: std::sync::atomic::AtomicBool,
    /// The provider session `_meta` head sent (nodeProtocol 21), passed on
    /// `session/new` and `session/load`.
    session_meta: intent_core::node_link::LaunchSessionMeta,
    /// The machine's skills catalog block, added to the agent's first turn.
    skills_catalog: Mutex<Option<String>>,
    /// The owner of the checkout the agent works in, when it is not its own
    /// (nodeProtocol 13): its pushes go to the owner's refs.
    checkout_of: Option<AgentId>,
    /// The workspace home whose checkout the agent works in (nodeProtocol
    /// 19): its pushes go to `home/*`, one at a time with the home's own.
    home: Option<intent_core::node_link::HomeRef>,
    /// Its workspace branch and GitHub remote (nodeProtocol 15): top-level
    /// agents only.
    forge: Option<ForgeLaunch>,
    /// Its GitHub repository, fetched through the backend (nodeProtocol
    /// 17): sub-agents only.
    forge_fetch: Option<ForgeFetchLaunch>,
    /// The submodules it also fetches through the backend, with
    /// [`Self::forge_fetch`] only.
    forge_fetch_modules: Vec<intent_core::node_link::ForgeFetchModule>,
    /// The submodules whose GitHub `origin` it gets, with [`Self::forge`]
    /// only.
    forge_modules: Vec<intent_core::node_link::ForgeFetchModule>,
    /// What its launch set up of [`Self::forge`], for its first turn's
    /// notice.
    forge_setup: Mutex<ForgeSetup>,
    /// The backend's commit identity for the workspace, set as the
    /// provider's `GIT_AUTHOR_*` / `GIT_COMMITTER_*`.
    git_identity: Option<intent_core::node_link::GitIdentity>,
    /// Serializes the pushes of the agent's checkout, shared with its owner
    /// and every agent sharing it.
    wip: Arc<tokio::sync::Mutex<()>>,
    /// Tracks turn-end pushes so a plain stop right after a turn does not
    /// block `StopAck` behind a redundant exit push.
    turn_push: Mutex<TurnPushState>,
    /// A final stop ends the agent: its exit push is bounded by
    /// [`FINAL_PUSH_TIMEOUT`] and reported in `final_push`.
    final_stop: Arc<std::sync::atomic::AtomicBool>,
    final_push: Mutex<Option<FinalPush>>,
    /// Per-phase teardown timings for slow plain-stop diagnostics.
    stop_phases: Arc<Mutex<StopPhases>>,
    /// Stopped by node daemon shutdown (not a head-requested stop): journals
    /// `node-shutting-down` so the head can resume the agent on reconnect.
    shutdown_stop: std::sync::atomic::AtomicBool,
    stop: Mutex<Option<oneshot::Sender<()>>>,
    /// Whether the agent's exit record reached the journal.
    journaled: watch::Receiver<ExitRecord>,
    ready: watch::Receiver<Option<Arc<Ready>>>,
    /// Where its launch is until `ready`, for the runner's waits.
    launch: waits::LaunchProgress,
    /// Why the agent exited ([`exit_detail`]), set before `ready` closes so
    /// a turn waiting for the session can say why it never came.
    exit_detail: Mutex<Option<String>>,
    /// Atomic turn lifecycle state (`busy`, `cancelled`, `cancels`) shared by
    /// `begin_prompt`, `cancel`, `steer`, and `run_turn`.
    turn: watch::Sender<TurnState>,
    marks: mpsc::UnboundedSender<Mark>,
    activity: ActivityTracker,
    /// The provider's descendants at the latest snapshot.
    descendants: Arc<Descendants>,
    /// This run's [`RUN_MARKER_ENV`] value.
    run_marker: String,
    /// Scrubs the profile's secret values from what the agent journals.
    redactor: Arc<Redactor>,
    /// An npx launch's working directory, kept while the agent runs.
    npx_launch_dir: Mutex<Option<NpxLaunchDir>>,
    /// For a launch without a profile: its provider and whom to tell when
    /// the provider's default account fails to authenticate. A profile's
    /// account says nothing about the default one.
    default_account: Option<(String, AuthFailed)>,
    /// The forge token value its current process was spawned with
    /// (nodeProtocol 15), masked machine-wide while held.
    forge_lease: Mutex<Option<super::forge::SpawnLease>>,
    /// Live §5.5b worker connection state on this node (nodeProtocol 26):
    /// answers `workerStop` and counts running background workers for
    /// `Runner::work()`.
    workers: Arc<Mutex<AgentWorkerState>>,
    /// Pending concurrent-prompt handoffs of Antigravity steers on this node.
    steer_handoffs: Mutex<SteerHandoffs>,
    #[cfg(test)]
    steer_write_pause: Mutex<Option<Arc<intentd_test_support::PausePoint>>>,
    #[cfg(test)]
    cancel_ready_override: Mutex<Option<Arc<Ready>>>,
}

#[derive(Clone)]
struct WorkerSessionInfo {
    connection_generation: String,
    acp_session_id: String,
    adapter_name: Option<String>,
    adapter_version: Option<String>,
    negotiated: bool,
}

#[derive(Clone)]
struct StoredWorkerSpawn {
    async_task_id: String,
    session_id: Option<String>,
    update: Value,
    received_at_ms: u64,
}

#[derive(Default)]
struct AgentWorkerState {
    provider: String,
    session: Option<WorkerSessionInfo>,
    connection: Weak<Connection>,
    fence: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Running tasks in spawn order, storing their original spawn frame so a
    /// restarted backend can restore its live projection on reconnect.
    running: Vec<StoredWorkerSpawn>,
    /// Bounded seen-ID tombstones (matching `Projection::ingest` `MAX_SEEN`).
    seen: HashSet<String>,
}

const WORKER_MAX_ROWS: usize = 256;
const WORKER_MAX_SEEN: usize = 1024;
const WORKER_MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

fn worker_accepted_task_type(provider: &str, task_type: Option<&Value>) -> Option<String> {
    let raw = task_type?.as_str()?;
    let trimmed: String = raw
        .chars()
        .filter(|c| !c.is_control())
        .take(64)
        .collect::<String>()
        .trim()
        .to_owned();
    if trimmed.is_empty() || matches!(trimmed.as_str(), "agent" | "local_agent") {
        return None;
    }
    if intent_providers::base_provider_id(provider) == "codex" && trimmed != "shell" {
        return None;
    }
    Some(trimmed)
}

impl AgentWorkerState {
    fn clear(&mut self) {
        if let Some(fence) = self.fence.take() {
            fence.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        self.provider.clear();
        self.session = None;
        self.connection = Weak::new();
        self.running.clear();
        self.seen.clear();
    }

    fn begin(
        &mut self,
        provider: String,
        info: WorkerSessionInfo,
        connection: Weak<Connection>,
        fence: Arc<std::sync::atomic::AtomicBool>,
    ) {
        self.clear();
        self.provider = provider;
        self.session = Some(info);
        self.connection = connection;
        self.fence = Some(fence);
    }

    fn generation(&self) -> Option<&str> {
        self.session
            .as_ref()
            .map(|info| info.connection_generation.as_str())
    }

    fn note_frame(&mut self, frame: &intent_acp::workers::WorkerFrame) {
        let Some(info) = &self.session else {
            return;
        };
        if frame.session_id.as_deref() != Some(info.acp_session_id.as_str()) {
            return;
        }
        if frame.received_at_ms > WORKER_MAX_SAFE_INTEGER {
            return;
        }
        let update = &frame.update;
        let Some(task_id) = update
            .get("asyncTaskId")
            .and_then(Value::as_str)
            .filter(|id| intent_acp::workers::is_wire_id(id))
        else {
            return;
        };
        match update.get("toolCallId") {
            None => {}
            Some(Value::String(id)) if intent_acp::workers::is_wire_id(id) => {}
            Some(_) => return,
        }
        match update.get("sessionUpdate").and_then(Value::as_str) {
            Some("async_task_spawned") => {
                if worker_accepted_task_type(&self.provider, update.get("taskType")).is_none() {
                    if self.seen.len() < WORKER_MAX_SEEN {
                        self.seen.insert(task_id.to_owned());
                    }
                    return;
                }
                if self.seen.contains(task_id) || self.seen.len() >= WORKER_MAX_SEEN {
                    return;
                }
                self.seen.insert(task_id.to_owned());
                if self.running.len() >= WORKER_MAX_ROWS {
                    self.running.remove(0);
                }
                self.running.push(StoredWorkerSpawn {
                    async_task_id: task_id.to_owned(),
                    session_id: frame.session_id.clone(),
                    update: update.clone(),
                    received_at_ms: frame.received_at_ms,
                });
            }
            Some("async_task_state_update") => {
                if matches!(
                    update.get("state").and_then(Value::as_str),
                    Some("completed" | "failed" | "stopped")
                ) {
                    self.running.retain(|row| row.async_task_id != task_id);
                    if self.seen.len() < WORKER_MAX_SEEN {
                        self.seen.insert(task_id.to_owned());
                    }
                }
            }
            _ => {}
        }
    }
}

struct WorkerSessionGuard {
    workers: Arc<Mutex<AgentWorkerState>>,
    pump: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for WorkerSessionGuard {
    fn drop(&mut self) {
        if let Some(pump) = self.pump.take() {
            pump.abort();
        }
        lock(&self.workers).clear();
    }
}

impl Agent {
    fn has_running_workers(&self) -> bool {
        !lock(&self.workers).running.is_empty()
    }
    /// The agent whose refs this agent's pushes update.
    fn checkout_owner(&self) -> &AgentId {
        self.checkout_of.as_ref().unwrap_or(&self.id)
    }

    /// Report a setup or turn failure that is the provider refusing the
    /// default account as not signed in.
    fn note_auth_failure(&self, error: &intent_acp::AcpError) {
        if let Some((provider, auth_failed)) = &self.default_account {
            if intent_services::provider_auth::is_auth_required(error) {
                auth_failed(provider);
            }
        }
    }
}

/// Replaces a launch profile's secret values with [`Masks::MASK`] in the
/// provider-originated text the node journals or logs (session updates and
/// provider error messages, which can echo a rejected credential). Every
/// value of a credential-named variable (`*_API_KEY`, `*_TOKEN`, `*SECRET*`,
/// `*PASSWORD*`, ...; [`intent_acp::is_likely_secret_env_key`]) is masked
/// whatever its length; another variable's value is masked from
/// [`Masks::MIN_LEN`] bytes, so a short setting such as `1` does not
/// scrub ordinary text. Account-folder paths are not secrets.
///
/// It also masks every GitHub token the agent was spawned with or the
/// machine held while it ran (nodeProtocol 15), whatever its length.
#[derive(Default)]
struct Redactor {
    profile: Vec<Zeroizing<String>>,
    /// The machine's forge token values (nodeProtocol 15): the held one and
    /// every live agent's, whatever this agent was spawned with.
    forge: Option<Arc<super::forge::ForgeToken>>,
    /// The masks, with the forge version they were built at.
    masks: Mutex<(u64, Arc<Masks>)>,
}

impl Redactor {
    #[cfg(test)]
    fn new(profile: Option<&ProfileEnv>) -> Self {
        Self::with_forge(profile, None)
    }

    fn with_forge(
        profile: Option<&ProfileEnv>,
        forge: Option<Arc<super::forge::ForgeToken>>,
    ) -> Self {
        let masks = Masks::new(profile);
        Self {
            profile: masks.secrets.clone(),
            forge,
            masks: Mutex::new((u64::MAX, Arc::new(masks))),
        }
    }

    fn masks(&self) -> Arc<Masks> {
        let mut cached = lock(&self.masks);
        let Some(forge) = &self.forge else {
            return cached.1.clone();
        };
        let version = forge.version();
        if cached.0 != version {
            let mut secrets = self.profile.clone();
            secrets.extend(forge.masked());
            secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
            secrets.dedup();
            *cached = (version, Arc::new(Masks { secrets }));
        }
        cached.1.clone()
    }

    fn text(&self, text: String) -> String {
        self.masks().text(text)
    }

    #[cfg(test)]
    fn value(&self, value: &mut Value) {
        self.masks().value(value);
    }

    fn notification(&self, params: &mut Value) {
        self.masks().notification(params);
    }
}

/// One snapshot of the values a [`Redactor`] masks.
#[derive(Default)]
struct Masks {
    /// Longest first, so a secret containing another is masked whole.
    secrets: Vec<Zeroizing<String>>,
}

impl Masks {
    const MASK: &'static str = "[redacted]";
    const MIN_LEN: usize = 8;

    fn new(profile: Option<&ProfileEnv>) -> Self {
        let mut secrets: Vec<Zeroizing<String>> = profile
            .into_iter()
            .flat_map(ProfileEnv::entries)
            .filter(|(key, _)| {
                !intent_acp::profile_env::ACCOUNT_DIR_KEYS
                    .iter()
                    .any(|dir| dir.eq_ignore_ascii_case(key))
            })
            .filter_map(|(key, value)| {
                let value = value.filter(|value| !value.is_empty())?;
                (intent_acp::is_likely_secret_env_key(key) || value.len() >= Self::MIN_LEN)
                    .then(|| Zeroizing::new(value.to_owned()))
            })
            .collect();
        secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
        secrets.dedup();
        Self { secrets }
    }

    fn text(&self, text: String) -> String {
        if !self
            .secrets
            .iter()
            .any(|secret| text.contains(secret.as_str()))
        {
            return text;
        }
        self.secrets.iter().fold(text, |text, secret| {
            text.replace(secret.as_str(), Self::MASK)
        })
    }

    /// Fields whose content is free-form provider data, not ACP schema:
    /// their object keys are data too and are masked.
    const FREE_FORM: [&'static str; 3] = ["rawInput", "rawOutput", "_meta"];

    /// Mask secrets in provider data: every string value. Object keys are
    /// kept, since outside [`Self::FREE_FORM`] they are ACP field names
    /// (an embedded resource's `text`, a location's `path`) that head needs
    /// to parse the update; inside a free-form field the keys are masked too.
    fn value(&self, value: &mut Value) {
        if self.secrets.is_empty() {
            return;
        }
        match value {
            Value::String(text) => *text = self.text(std::mem::take(text)),
            Value::Array(items) => items.iter_mut().for_each(|item| self.value(item)),
            Value::Object(map) => {
                for (key, item) in map.iter_mut() {
                    if Self::FREE_FORM.contains(&key.as_str()) {
                        self.data(item);
                    } else {
                        self.value(item);
                    }
                }
            }
            _ => {}
        }
    }

    /// Mask secrets in free-form data (a tool's raw input or output, `_meta`):
    /// every string and every object key.
    fn data(&self, value: &mut Value) {
        if self.secrets.is_empty() {
            return;
        }
        match value {
            Value::String(text) => *text = self.text(std::mem::take(text)),
            Value::Array(items) => items.iter_mut().for_each(|item| self.data(item)),
            Value::Object(map) => {
                let entries = std::mem::take(map);
                *map = entries
                    .into_iter()
                    .map(|(key, mut item)| {
                        self.data(&mut item);
                        (self.text(key), item)
                    })
                    .collect();
            }
            _ => {}
        }
    }

    /// Mask a `session/update` notification's params. Field names and the
    /// string identifiers at their ACP schema positions (the session id,
    /// the update's variant tag, tool kind/status/id, content block and
    /// tool-content tags, an annotation's `audience` roles, a config option's
    /// `type`, plan entry status/priority) are kept as sent, so head can
    /// still parse the update even when a short secret equals a protocol
    /// word; every other string is masked with [`Self::value`], and tool
    /// `rawInput` / `rawOutput` / `_meta` with [`Self::data`] (keys too).
    ///
    /// These are every closed enum the typed `SessionUpdate` parse reaches;
    /// the remaining enums there (a notice's severity, a config option's
    /// category) accept any string, so masking them never breaks the parse.
    fn notification(&self, params: &mut Value) {
        if self.secrets.is_empty() {
            return;
        }
        self.schema(params, &|key, _| match key {
            "sessionId" => Keep::Id,
            "update" => Keep::Walk(Self::update),
            _ => Keep::Mask,
        });
    }

    fn update(&self, update: &mut Value) {
        self.schema(update, &|key, _| match key {
            "sessionUpdate" | "kind" | "status" | "toolCallId" => Keep::Id,
            "content" => Keep::Walk(Self::content),
            "entries" => Keep::Walk(Self::plan_entries),
            "configOptions" => Keep::Walk(Self::config_options),
            _ => Keep::Mask,
        });
    }

    /// A content block's annotations: the `audience` roles are an enum.
    fn annotations(&self, annotations: &mut Value) {
        self.schema(annotations, &|key, _| match key {
            "audience" => Keep::Walk(Self::roles),
            _ => Keep::Mask,
        });
    }

    /// An annotation's audience: each role is kept only when it is one of
    /// ACP's role words; anything else is masked as data.
    fn roles(&self, roles: &mut Value) {
        let Value::Array(items) = roles else {
            return self.value(roles);
        };
        for item in items {
            self.enum_word(item, &["assistant", "user"]);
        }
    }

    /// A config option update's options: each option's `type` tags its kind.
    fn config_options(&self, options: &mut Value) {
        let Value::Array(items) = options else {
            return self.value(options);
        };
        for item in items {
            self.schema(item, &|key, _| match key {
                "type" => Keep::Walk(Self::config_kind),
                _ => Keep::Mask,
            });
        }
    }

    fn config_kind(&self, kind: &mut Value) {
        self.enum_word(kind, &["boolean", "select"]);
    }

    /// Keep `value` as sent when it is exactly one of the enum's `words`, so
    /// the update still parses; mask it as data otherwise, so nothing but a
    /// protocol word ever passes unmasked.
    fn enum_word(&self, value: &mut Value, words: &[&str]) {
        if !value.as_str().is_some_and(|word| words.contains(&word)) {
            self.value(value);
        }
    }

    /// A content block, a tool call's content list, or a tool content item
    /// (`{ type, content: <block> }`).
    fn content(&self, content: &mut Value) {
        if let Value::Array(items) = content {
            for item in items {
                self.content(item);
            }
            return;
        }
        self.schema(content, &|key, _| match key {
            "type" | "mimeType" => Keep::Id,
            "content" => Keep::Walk(Self::content),
            "annotations" => Keep::Walk(Self::annotations),
            _ => Keep::Mask,
        });
    }

    fn plan_entries(&self, entries: &mut Value) {
        let Value::Array(items) = entries else {
            return self.value(entries);
        };
        for item in items {
            self.schema(item, &|key, _| match key {
                "status" | "priority" => Keep::Id,
                _ => Keep::Mask,
            });
        }
    }

    /// Walk one schema object: keys stay, and each field is kept (a string
    /// identifier only), walked with its own schema, or masked as data. A
    /// value that is not an object is masked as data.
    fn schema(&self, value: &mut Value, field: &dyn Fn(&str, &Value) -> Keep) {
        let Value::Object(map) = value else {
            return self.value(value);
        };
        for (key, item) in map.iter_mut() {
            match field(key, item) {
                Keep::Id if item.is_string() => {}
                Keep::Walk(walk) => walk(self, item),
                Keep::Id | Keep::Mask if Self::FREE_FORM.contains(&key.as_str()) => {
                    self.data(item);
                }
                Keep::Id | Keep::Mask => self.value(item),
            }
        }
    }
}

/// The provider's descendants at the latest snapshot. Snapshots are taken
/// by the periodic tracker and once after setup, concurrently.
#[derive(Default)]
struct Descendants {
    started: std::sync::atomic::AtomicU64,
    latest: Mutex<(u64, Vec<i32>)>,
}

impl Descendants {
    /// Start a snapshot: its order among the snapshots.
    fn begin(&self) -> u64 {
        self.started
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1
    }

    /// Publish snapshot `scan`'s descendants, unless a snapshot that
    /// started later is already published: an older periodic scan finishing
    /// after the setup scan must not erase a helper the setup scan captured.
    /// Snapshots are never accumulated (a remembered pid can be reused).
    fn publish(&self, scan: u64, pids: Vec<i32>) {
        let mut latest = lock(&self.latest);
        if scan > latest.0 {
            *latest = (scan, pids);
        }
    }

    /// The descendants of the latest published snapshot.
    fn pids(&self) -> Vec<i32> {
        lock(&self.latest).1.clone()
    }
}

/// What [`Masks::schema`] does with one field.
enum Keep {
    /// A protocol identifier: kept as sent when it is a string.
    Id,
    /// A nested schema object.
    Walk(fn(&Masks, &mut Value)),
    /// Arbitrary data: masked.
    Mask,
}

/// A provider session that finished its ACP setup.
struct Ready {
    connection: Arc<Connection>,
    session_id: String,
    /// How this provider session takes a steer (nodeProtocol 27).
    steer_method: Option<intent_acp::steering::SteerMethod>,
}

/// What the agent's pump handles after every notification already
/// received.
enum Mark {
    /// The checkout and provider session are ready.
    Started { base_commit: String },
    /// Tag notifications with `turn_id` from now on; acknowledged once every
    /// earlier notification is journaled, before the prompt is sent.
    TurnStarted {
        turn_id: String,
        ack: oneshot::Sender<()>,
    },
    TurnEnded {
        turn_id: String,
        stop_reason: String,
        error: Option<String>,
        usage: Option<Value>,
        meta: Option<Value>,
    },
    /// A `session/load` begins: drop the history it replays from now on.
    /// Acknowledged before the load is sent.
    Replaying { ack: oneshot::Sender<()> },
    /// The load answered: drop what it still replays until the provider
    /// is quiet, then acknowledge.
    Replayed { ack: Option<oneshot::Sender<()>> },
    /// nodeProtocol 26: provider session initialized for §5.5b workers.
    WorkerSession {
        connection_generation: String,
        acp_session_id: String,
        adapter_name: Option<String>,
        adapter_version: Option<String>,
        negotiated: bool,
    },
    /// nodeProtocol 26: one diverted §5.5b worker frame.
    WorkerEvent {
        connection_generation: String,
        session_id: Option<String>,
        update: Value,
        received_at_ms: u64,
    },
    /// nodeProtocol 27: whether the provider session takes a steer.
    Steering { supported: bool },
    /// Fence: acknowledged once every earlier `WorkerSession` / `WorkerEvent`
    /// mark has been appended to the journal.
    WorkerFlush { ack: oneshot::Sender<()> },
    Exited {
        exit_code: Option<i32>,
        error: Option<String>,
    },
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn elapsed_ms(since: tokio::time::Instant) -> u64 {
    duration_ms(since.elapsed())
}

/// Provider callbacks have no client on the node; events are only logged.
struct NodeSink;

impl EventSink for NodeSink {
    fn publish(&self, event: SinkEvent) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            tracing::debug!(event_type = %event.event_type, "node: provider event");
        })
    }
}

impl Runner {
    pub(super) fn new(config: RunnerConfig) -> Self {
        let last = config.journal.last_seq();
        let pty = Arc::new(intent_pty::PtyHost::new());
        let pulls = Arc::new(intent_services::checkout_transfer::PieceSource::new(
            config.pull_staging,
        ));
        intent_services::checkout_transfer::PieceSource::spawn_sweeper(&pulls);
        Self {
            inner: Arc::new(Inner {
                steers: Mutex::new(SteerLedger::default()),
                one_shot: config.one_shot,
                node_invite: config.node_invite,
                one_shots: Mutex::new(HashMap::new()),
                home_records: config.home_records,
                home_calls: Mutex::new(HashMap::new()),
                admission: config.admission,
                launch: config.launch,
                checkouts: config.checkouts,
                home: config.home,
                mcp_bridge_exe: config.mcp_bridge_exe,
                git_socket: config.git_socket,
                forge_git: config.forge_git,
                auth_failed: config.auth_failed,
                head: HeadLink::default(),
                journal: Arc::new(Mutex::new(config.journal)),
                appended: watch::channel(last).0,
                state: Mutex::new(State::default()),
                pumps: Mutex::new(Vec::new()),
                link_gate: tokio::sync::Mutex::new(None),
                scripts: ScriptProcesses::new(pty.clone()),
                terminals: crate::executor::terminals::HomeTerminals::new(pty.clone()),
                pty,
                swept: tokio::sync::Notify::new(),
                push_locks: Mutex::new(HashMap::new()),
                closing_signal: watch::channel(false).0,
                head_session: Mutex::new(HeadSession::default()),
                pulls,
                start_timeouts: Mutex::new(StartTimeouts::default()),
                stop_bounds: Mutex::new(StopBounds::default()),
                homes: Mutex::new(homes::Homes::default()),
                home_opens: homes::HomeLocks::default(),
                home_wait: Mutex::new(homes::HOME_WAIT),
                checkout_removal_wait: Mutex::new(CHECKOUT_REMOVAL_WAIT),
                reclaims: Arc::default(),
                home_ops_in_flight: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                home_relay: std::sync::atomic::AtomicBool::new(false),
                home_stops: homes::HomeLocks::default(),
                pending_launches: waits::PendingLaunches::default(),
                warm_builds: Mutex::new(std::collections::HashSet::new()),
                acked: watch::channel(NodeCounter(0)).0,
                last_touched: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Record recent activity on `agent_id`'s checkout. Hot paths pass
    /// `force: false` to throttle disk writes to once per [`TOUCH_THROTTLE`];
    /// launch and exit pass `force: true` so the idle clock is always exact.
    pub(super) fn touch_agent_activity(&self, agent_id: &AgentId, force: bool) {
        let key = format!("a:{}", agent_id.0);
        if !self.should_touch(&key, force) {
            return;
        }
        self.inner
            .checkouts
            .touch_agent(agent_id, std::time::SystemTime::now());
    }

    /// Record recent activity on workspace home `home_id`.
    pub(super) fn touch_home_activity(&self, home_id: &intent_core::HomeId, force: bool) {
        let key = format!("h:{}", home_id.0);
        if !self.should_touch(&key, force) {
            return;
        }
        self.inner
            .checkouts
            .touch_home(home_id, std::time::SystemTime::now());
    }

    fn should_touch(&self, key: &str, force: bool) -> bool {
        let now = std::time::Instant::now();
        let mut map = lock(&self.inner.last_touched);
        if !force
            && map
                .get(key)
                .is_some_and(|prev| now.saturating_duration_since(*prev) < TOUCH_THROTTLE)
        {
            return false;
        }
        map.insert(key.to_owned(), now);
        true
    }

    /// Run a backend's quick action (`oneShot`, nodeProtocol 18) and return
    /// its reply; `oneShotCancel` with the same id ends it as `cancelled`.
    /// Register a quick action before its task runs, so a cancel or the
    /// end of its link always finds it; pass the receiver to
    /// [`Self::one_shot`].
    pub(super) fn begin_one_shot(
        &self,
        id: intent_core::node_link::LinkId,
        generation: NodeCounter,
    ) -> tokio::sync::oneshot::Receiver<()> {
        let (cancel, cancelled) = tokio::sync::oneshot::channel();
        lock(&self.inner.one_shots).insert(id, (generation, cancel));
        cancelled
    }

    pub(super) async fn one_shot(
        &self,
        frame: intent_core::node_link::OneShot,
        cancelled: tokio::sync::oneshot::Receiver<()>,
    ) -> intent_core::node_link::OneShotReply {
        use intent_core::node_link::{OneShotOutcome, OneShotReply};
        let id = frame.request_id;
        let Some(runs) = self.inner.one_shot.clone() else {
            lock(&self.inner.one_shots).remove(&id);
            return OneShotReply::refused(
                id,
                OneShotOutcome::Unavailable,
                "gate-closed",
                "quick actions do not run on this machine",
            );
        };
        let profile = match frame
            .profile_env
            .as_ref()
            .map(|wire| self.node_profile(&wire.0))
        {
            None => None,
            Some(Ok(profile)) => Some(profile),
            Some(Err(error)) => {
                lock(&self.inner.one_shots).remove(&id);
                return OneShotReply::refused(id, OneShotOutcome::Failed, "adapter-failed", error);
            }
        };
        let reply = tokio::select! {
            reply = runs.run(frame, profile) => reply,
            _ = cancelled => OneShotReply {
                request_id: id,
                outcome: OneShotOutcome::Cancelled,
                text: None,
                error: None,
            },
        };
        lock(&self.inner.one_shots).remove(&id);
        reply
    }

    /// End every running quick action that link generation `generation`
    /// asked for: that link is gone, so no one waits for the replies
    /// (node-link.md "Quick actions on the machine", rule 2). Quick actions
    /// of a newer link of the same backend keep running.
    pub(super) fn cancel_binding_one_shots(&self, generation: NodeCounter) {
        let mut runs = lock(&self.inner.one_shots);
        let ended: Vec<_> = runs
            .iter()
            .filter(|(_, (owner, _))| *owner == generation)
            .map(|(id, _)| *id)
            .collect();
        for id in ended {
            if let Some((_, cancel)) = runs.remove(&id) {
                let _ = cancel.send(());
            }
        }
    }

    /// End a running quick action (`oneShotCancel`); an unknown or finished
    /// id is ignored.
    pub(super) fn cancel_one_shot(&self, id: intent_core::node_link::LinkId) {
        let one_shot = lock(&self.inner.one_shots).remove(&id);
        if let Some((_, cancel)) = one_shot {
            let _ = cancel.send(());
        }
    }

    /// Adopt a bound hello's `headSession` and lease agents (nodeProtocol
    /// 14). A different session, or none, means another backend process:
    /// every secret this backend's agents held here is dropped, and `true` is
    /// returned so the session can re-emit in-memory state (such as live
    /// §5.5b workers) for surviving agents.
    pub(super) fn adopt_head(&self, session: Option<&str>, lease_agents: &[AgentId]) -> bool {
        let mut head = lock(&self.inner.head_session);
        let restarted = session.is_none() || head.session.as_deref() != session;
        if restarted {
            self.inner.head.secrets().clear();
            self.inner.head.forge().clear();
        }
        head.session = session.map(str::to_owned);
        head.lease_agents = lease_agents.iter().cloned().collect();
        drop(head);
        lock(&self.inner.start_timeouts).cold_pending = true;
        restarted
    }

    /// Re-emit every surviving agent's live `WorkerSession` and still-running
    /// `async_task_spawned` `WorkerEvent`s into its journal and wait until
    /// they are appended, so a restarted backend restores its in-memory
    /// `AgentWorkers` projection before `ReplayComplete`.
    pub(super) async fn reemit_agent_workers(&self) {
        let agents: Vec<Arc<Agent>> = lock(&self.inner.state).agents.values().cloned().collect();
        let mut acks = Vec::new();
        for agent in agents {
            let state = lock(&agent.workers);
            let Some(info) = &state.session else {
                continue;
            };
            let _ = agent.marks.send(Mark::WorkerSession {
                connection_generation: info.connection_generation.clone(),
                acp_session_id: info.acp_session_id.clone(),
                adapter_name: info.adapter_name.clone(),
                adapter_version: info.adapter_version.clone(),
                negotiated: info.negotiated,
            });
            for spawn in &state.running {
                let _ = agent.marks.send(Mark::WorkerEvent {
                    connection_generation: info.connection_generation.clone(),
                    session_id: spawn.session_id.clone(),
                    update: spawn.update.clone(),
                    received_at_ms: spawn.received_at_ms,
                });
            }
            let (tx, rx) = oneshot::channel();
            if agent.marks.send(Mark::WorkerFlush { ack: tx }).is_ok() {
                acks.push(rx);
            }
        }
        for ack in acks {
            let _ = ack.await;
        }
    }

    /// Re-emit every ready agent's `steering` report (nodeProtocol 27) into
    /// its journal and wait until each is appended, so a restarted backend
    /// knows which agents take a steer even when the original records were
    /// already acknowledged.
    pub(super) async fn reemit_agent_steering(&self) {
        let agents: Vec<Arc<Agent>> = lock(&self.inner.state).agents.values().cloned().collect();
        let mut acks = Vec::new();
        for agent in agents {
            let Some(ready) = agent.ready.borrow().clone() else {
                continue;
            };
            let _ = agent.marks.send(Mark::Steering {
                supported: ready.steer_method.is_some(),
            });
            let (tx, rx) = oneshot::channel();
            if agent.marks.send(Mark::WorkerFlush { ack: tx }).is_ok() {
                acks.push(rx);
            }
        }
        for ack in acks {
            let _ = ack.await;
        }
    }

    /// Answer a backend's `steer` frame (nodeProtocol 27). A request id seen
    /// before is answered with its first answer, waiting for it while it
    /// runs: a backend resends a steer whose answer a link drop lost, and
    /// the content must reach the turn once.
    pub(super) async fn steer(&self, steer: SteerRequest) -> SteerReply {
        let request_id = steer.request_id;
        let claim = lock(&self.inner.steers).claim(request_id);
        let mut answer = match claim {
            SteerClaim::First(tx) => {
                let reply = self.steer_once(steer).await;
                tx.send_replace(Some(reply.clone()));
                return reply;
            }
            SteerClaim::Seen(answer) => answer,
        };
        let answered = answer
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|reply| reply.clone());
        answered.unwrap_or_else(|| SteerReply {
            request_id,
            injected: false,
            error: Some(format!("{}: the steer did not finish", codes::TURN)),
        })
    }

    /// Deliver a steer to the agent's live provider session (`_session/steering`
    /// or a concurrent `session/prompt` for Antigravity). Nothing is injected
    /// when the agent is not running, its adapter does not take a steer, or no
    /// turn is running; the backend then queues the content.
    async fn steer_once(&self, steer: SteerRequest) -> SteerReply {
        let request_id = steer.request_id;
        let refuse = |error: String| SteerReply {
            request_id,
            injected: false,
            error: Some(error),
        };
        let agent = lock(&self.inner.state).agents.get(&steer.agent_id).cloned();
        let Some(agent) = agent else {
            return refuse(format!("{}: the agent is not running", codes::NOT_RUNNING));
        };
        let Some(ready) = agent.ready.borrow().clone() else {
            return refuse(format!(
                "{}: the agent is still starting",
                codes::NOT_RUNNING
            ));
        };
        let Some(method) = ready.steer_method else {
            return refuse("the agent's provider does not take a steer".into());
        };
        let turn = *agent.turn.borrow();
        if !turn.busy {
            return refuse("no turn is running".into());
        }
        if turn.cancelled {
            return refuse("the running turn was cancelled".into());
        }
        let Ok(prompt) = steer
            .prompt
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<Vec<_>, _>>()
        else {
            return refuse(format!("{}: invalid steer content", codes::TURN));
        };
        match method {
            intent_acp::steering::SteerMethod::Steering => {
                agent.activity.touch();
                match intent_acp::steering::steer(&ready.connection, &ready.session_id, &prompt)
                    .await
                {
                    Ok(intent_acp::steering::SteerOutcome::Injected) => SteerReply {
                        request_id,
                        injected: true,
                        error: None,
                    },
                    Ok(intent_acp::steering::SteerOutcome::PromptRequired(reason)) => {
                        refuse(reason)
                    }
                    Err(error) => refuse(agent.redactor.text(error.to_string())),
                }
            }
            intent_acp::steering::SteerMethod::ConcurrentPrompt => {
                if !ready.connection.is_alive() {
                    return refuse(format!(
                        "{}: the provider session closed",
                        codes::NOT_RUNNING
                    ));
                }
                // Arm the handoff and obtain the turn's cancel fence before
                // writing `session/prompt`: Antigravity resolves the running
                // prompt within milliseconds of receiving it, and a concurrent
                // `Runner::cancel` flips the fence before sending
                // `session/cancel` so an unsent steer is withheld instead of
                // landing behind the cancel.
                let armed = {
                    let mut handoffs = lock(&agent.steer_handoffs);
                    if agent.turn.borrow().cancelled {
                        None
                    } else {
                        handoffs.arm()
                    }
                };
                let Some((handoff, cancel_fence)) = armed else {
                    return refuse("no turn is running".into());
                };
                agent.activity.touch();
                let connection = ready.connection.clone();
                let session_id = ready.session_id.clone();
                let activity = agent.activity.clone();
                #[cfg(test)]
                let write_pause = lock(&agent.steer_write_pause).clone();
                // caller-binding: allow — node-local concurrent ACP prompt for Antigravity steering
                tokio::spawn(async move {
                    #[cfg(test)]
                    if let Some(pause) = write_pause {
                        pause.pause().await;
                    }
                    let result = intent_acp::session::prompt_fenced(
                        &connection,
                        &session_id,
                        prompt,
                        &activity,
                        cancel_fence,
                    )
                    .await;
                    let _ = handoff.send(result);
                });
                SteerReply {
                    request_id,
                    injected: true,
                    error: None,
                }
            }
        }
    }

    /// The `initialize` timeout for a provider starting now: the cold one
    /// for the first start since a link bound, never for a second start;
    /// warm npx launches get at least [`intent_acp::NPX_INITIALIZE_TIMEOUT`].
    fn initialize_timeout(&self, second: bool, via_npx: bool) -> Duration {
        let mut timeouts = lock(&self.inner.start_timeouts);
        if !second && std::mem::take(&mut timeouts.cold_pending) {
            timeouts.cold
        } else if via_npx {
            timeouts.warm_npx
        } else {
            timeouts.warm
        }
    }

    /// Replace the `initialize` timeouts. Warm npx launches keep at least
    /// [`intent_acp::NPX_INITIALIZE_TIMEOUT`].
    #[cfg(test)]
    pub(super) fn set_initialize_timeouts(&self, warm: Duration, cold: Duration) {
        let mut timeouts = lock(&self.inner.start_timeouts);
        timeouts.warm = warm;
        timeouts.warm_npx = warm.max(intent_acp::NPX_INITIALIZE_TIMEOUT);
        timeouts.cold = cold;
    }

    /// `agent_id` ended here for good: drop its secrets and refuse any
    /// later `secretPut` for it.
    fn end_secrets(&self, agent_id: &AgentId) {
        let mut head = lock(&self.inner.head_session);
        head.ended.insert(agent_id.clone());
        head.lease_agents.remove(agent_id);
        drop(head);
        lock(&self.inner.state).exit_details.remove(agent_id);
        self.inner.head.secrets().forget(agent_id, None);
        self.inner.pulls.forget(agent_id.as_str());
    }

    /// Apply a `forgeToken` frame (nodeProtocol 15): hold its token, or drop
    /// the held one. Running agents' journals mask it from now on; they get
    /// it in `GH_TOKEN` only at their next spawn. Never logs or returns the
    /// value.
    pub(super) fn forge_frame(
        &self,
        frame: intent_core::node_link::ForgeToken,
    ) -> intent_core::node_link::ForgeTokenReply {
        use intent_core::node_link::{
            gitlab_root_valid, ForgeTokenReply, SecretOutcome, FORGE_HOST_GITHUB,
            FORGE_TOKEN_INVALID,
        };
        let request_id = frame.request_id;
        let github = frame.host == FORGE_HOST_GITHUB;
        let usable = (github || gitlab_root_valid(&frame.host))
            && frame
                .token
                .as_ref()
                .is_none_or(|token| super::forge::ForgeToken::usable(token.expose()));
        if !usable {
            return ForgeTokenReply {
                request_id,
                outcome: SecretOutcome::Failed,
                error: Some(FORGE_TOKEN_INVALID.to_owned()),
            };
        }
        let token = frame
            .token
            .map(intent_core::node_link::SecretValue::into_inner);
        if github {
            self.inner.head.forge().set(token);
        } else {
            // One GitLab value per binding (nodeProtocol 24): a token
            // replaces any held one, `null` drops it whatever its root.
            self.inner
                .head
                .forge()
                .set_gitlab(token.map(|token| (frame.host, token)));
        }
        ForgeTokenReply {
            request_id,
            outcome: SecretOutcome::Ok,
            error: None,
        }
    }

    /// Drop the backend's GitHub token: a link that negotiated less than
    /// nodeProtocol 15 never hands one over.
    pub(super) fn drop_forge(&self) {
        self.inner.head.forge().clear();
    }

    /// Drop the backend's GitLab token: a link that negotiated less than
    /// nodeProtocol 24 never hands one over.
    pub(super) fn drop_gitlab(&self) {
        self.inner.head.forge().set_gitlab(None);
    }

    /// The backend's held GitHub token, which the credential helper socket
    /// serves (nodeProtocol 15).
    pub(super) fn forge_token(&self) -> Arc<super::forge::ForgeToken> {
        self.inner.head.forge().clone()
    }

    /// Apply one secret frame and build its reply; `None` for any other
    /// frame. Never logs or returns a value.
    pub(super) fn secret_frame(
        &self,
        frame: intent_core::node_link::LinkFrame,
    ) -> Option<intent_core::node_link::SecretReply> {
        use intent_core::node_link::{
            LinkFrame, SecretOutcome, SecretReply, SECRET_AGENT_NOT_ON_LEASE, SECRET_INVALID_PARAMS,
        };
        use intent_services::secret_requests::HeldSecrets;
        let (request_id, agent_id) = match &frame {
            LinkFrame::SecretPut(put) => (put.request_id, put.agent_id.clone()),
            LinkFrame::SecretForget(forget) => (forget.request_id, forget.agent_id.clone()),
            LinkFrame::SecretList(list) => (list.request_id, list.agent_id.clone()),
            _ => return None,
        };
        let failed = |error: &str| SecretReply {
            request_id,
            agent_id: agent_id.clone(),
            outcome: SecretOutcome::Failed,
            names: None,
            forgotten: None,
            error: Some(error.to_owned()),
        };
        let mut ok = SecretReply {
            outcome: SecretOutcome::Ok,
            error: None,
            ..failed("")
        };
        let on_lease = {
            let head = lock(&self.inner.head_session);
            !head.ended.contains(&agent_id)
                && (head.lease_agents.contains(&agent_id)
                    || lock(&self.inner.state).workspaces.contains_key(&agent_id))
        };
        let secrets = self.inner.head.secrets();
        Some(match frame {
            LinkFrame::SecretPut(_) if !on_lease => failed(SECRET_AGENT_NOT_ON_LEASE),
            LinkFrame::SecretPut(put) => {
                if HeldSecrets::validate(&put.name, put.value.expose()).is_err() {
                    failed(SECRET_INVALID_PARAMS)
                } else {
                    secrets.put(&agent_id, put.name, put.value.into_inner());
                    ok
                }
            }
            LinkFrame::SecretForget(forget) => {
                ok.forgotten = Some(secrets.forget(&agent_id, forget.name.as_deref()));
                ok
            }
            LinkFrame::SecretList(_) => {
                ok.names = Some(secrets.names(&agent_id));
                ok
            }
            _ => return None,
        })
    }

    /// Resolve the checkout target for an agent's `scriptStart`: its workspace
    /// home when it shares one, its checkout owner for a per-agent checkout,
    /// or `(None, None)` when the agent or checkout owner has ended or is
    /// finalizing.
    fn agent_script_target(
        &self,
        agent_id: &AgentId,
    ) -> (Option<intent_core::node_link::HomeRef>, Option<AgentId>) {
        if lock(&self.inner.head_session).ended.contains(agent_id) {
            return (None, None);
        }
        let state = lock(&self.inner.state);
        if state.finalizing.contains_key(agent_id) {
            return (None, None);
        }
        let owner = state.checkout_owner(agent_id);
        if state.finalizing.contains_key(&owner) {
            return (None, None);
        }
        match state.agent_homes.get(&owner).cloned() {
            Some(home) => (Some(home), None),
            None => (None, Some(owner)),
        }
    }

    /// Start one process of a machine run for the link binding
    /// `generation`, in the agent's checkout (or the workspace home checkout
    /// it shares) when it has one here, or of a home run (nodeProtocol 19),
    /// in the home checkout when this machine holds that home.
    pub(super) async fn script_start(
        &self,
        link: &intent_transport::node_link::NodeLink,
        generation: NodeCounter,
        command: intent_core::node_link::ScriptStartCommand,
    ) {
        let (home, agent_owner) = match &command.owner {
            intent_core::node_link::CheckoutOwner::Home(home) => (Some(home.clone()), None),
            intent_core::node_link::CheckoutOwner::Agent(agent_id) => {
                self.agent_script_target(agent_id)
            }
        };
        let checkout = if let Some(home) = home {
            if !self.home_run_checkout_now(&home) {
                // A home not reopened since a restart is reopened on
                // its own task, so no other frame waits on the link's
                // gate meanwhile.
                self.inner.scripts.reserve(&command, generation);
                let runner = self.clone();
                let link = link.clone();
                // caller-binding: allow — node-local start of one script after its home is reopened
                tokio::spawn(async move {
                    let mut checkout = runner.home_run_checkout(&home).await;
                    if let intent_core::node_link::CheckoutOwner::Agent(agent_id) = &command.owner {
                        if runner.agent_script_target(agent_id).0.as_ref() != Some(&home) {
                            checkout = None;
                        }
                    }
                    runner
                        .inner
                        .scripts
                        .start_with_secrets(
                            &link,
                            generation,
                            checkout.as_deref(),
                            command,
                            Some(runner.inner.head.secrets()),
                        )
                        .await;
                });
                return;
            }
            self.home_run_checkout(&home).await
        } else if let Some(owner) = agent_owner {
            let existing = self.inner.checkouts.existing(&owner);
            if existing.is_some() {
                self.touch_agent_activity(&owner, false);
            }
            existing
        } else {
            None
        };
        self.inner
            .scripts
            .start_with_secrets(
                link,
                generation,
                checkout.as_deref(),
                command,
                Some(self.inner.head.secrets()),
            )
            .await;
    }

    /// Stop one script process; its `scriptExited` acknowledges the stop.
    pub(super) fn script_stop(
        &self,
        link: &intent_transport::node_link::NodeLink,
        process: &intent_core::node_link::ScriptProcessRef,
    ) {
        self.inner.scripts.stop(link, process);
    }

    /// The terminals on the bound backend's homes.
    pub(super) fn terminals(&self) -> &crate::executor::terminals::HomeTerminals {
        &self.inner.terminals
    }

    /// Kill every script process the link binding `generation` started:
    /// its link ended, so no script outlives it.
    pub(super) async fn end_binding_scripts(&self, generation: NodeCounter) {
        self.inner.scripts.stop_binding(generation).await;
    }

    /// The machine's shared limits and their use.
    #[cfg(test)]
    pub(super) fn capacity(&self) -> MachineCapacity {
        self.inner.admission.capacity()
    }

    /// The agents running or starting, for the welcome.
    pub(super) fn running(&self) -> Vec<AgentId> {
        let mut ids: Vec<AgentId> = lock(&self.inner.state).agents.keys().cloned().collect();
        ids.sort_by(|a, b| a.0.cmp(&b.0));
        ids
    }

    /// This backend's work here now: turns (including turn-end WIP pushes),
    /// machine command runs, provider background workers, starting agents (and
    /// setup retries), home operations/setups/calls, and remote quick actions.
    pub(super) fn work(&self) -> super::RemoteWork {
        let agents: Vec<Arc<Agent>> = lock(&self.inner.state).agents.values().cloned().collect();
        let mut turns = 0;
        let mut workers = 0;
        let mut starting = 0;
        for agent in &agents {
            if agent.turn.borrow().busy || !lock(&agent.turn_push).in_flight.is_empty() {
                turns += 1;
            }
            if agent.has_running_workers() {
                workers += 1;
            }
            if agent.ready.borrow().is_none() || agent.setup_view.running_retry().is_some() {
                starting += 1;
            }
        }
        let home_ops = self
            .inner
            .home_ops_in_flight
            .load(std::sync::atomic::Ordering::Acquire);
        let home_setups = lock(&self.inner.homes)
            .open
            .values()
            .filter(|home| !*home.setup_done.borrow())
            .count();
        let home_calls = lock(&self.inner.home_calls).len();
        let one_shots = lock(&self.inner.one_shots).len();
        super::RemoteWork {
            turns,
            scripts: self.inner.scripts.commands_running(),
            workers,
            starting,
            homes: home_ops + home_setups + home_calls,
            one_shots,
        }
    }

    /// Answer a backend's `workerStop` frame (nodeProtocol 26,
    /// intent-hq/intent#10944) by forwarding `_session/async_task/stop` to
    /// the agent's live provider connection when the generation still matches.
    pub(super) async fn stop_worker(&self, stop: WorkerStop) -> WorkerStopReply {
        let request_id = stop.request_id;
        let err = |msg: String| WorkerStopReply {
            request_id,
            stopped: false,
            error: Some(msg),
        };
        let target = {
            let state = lock(&self.inner.state);
            state.agents.get(&stop.agent_id).and_then(|agent| {
                let workers = lock(&agent.workers);
                if workers.generation() != Some(stop.connection_generation.as_str()) {
                    return None;
                }
                let connection = workers.connection.upgrade()?;
                let fence = workers.fence.clone()?;
                Some((connection, fence))
            })
        };
        let Some((connection, fence)) = target else {
            return err("the worker's provider connection ended or was replaced".into());
        };
        match intent_acp::workers::request_stop(
            &connection,
            &stop.session_id,
            &stop.async_task_id,
            fence,
        )
        .await
        {
            Ok(answer) => WorkerStopReply {
                request_id,
                stopped: answer.get("stopped") == Some(&Value::Bool(true)),
                error: None,
            },
            Err(error) => err(error.to_string()),
        }
    }

    /// Every running agent's provider process pid with what its launch
    /// said, tagged with `owner`, for the memory sampler. Agents still
    /// starting (no process yet) or already stopped are left out.
    pub(super) fn agent_roots(
        &self,
        owner: &intent_services::RemoteOwner,
    ) -> Vec<intent_services::RemoteAgentRoot> {
        lock(&self.inner.state)
            .agents
            .values()
            .filter_map(|agent| {
                let root_pid = (*lock(&agent.root_pid))?;
                Some(intent_services::RemoteAgentRoot {
                    agent_id: agent.id.clone(),
                    workspace_id: agent.workspace_id.clone(),
                    provider: agent.provider.clone(),
                    model: agent.model.clone(),
                    agent_name: agent.labels.agent_name.as_deref().map(str::to_owned),
                    workspace_title: agent.labels.workspace_title.as_deref().map(str::to_owned),
                    owner: owner.clone(),
                    root_pid,
                })
            })
            .collect()
    }

    /// The link agents forward control-plane calls on; the newest session
    /// sets it when it adopts its lease.
    /// This machine's home, for skill discovery.
    pub(super) fn home(&self) -> Option<PathBuf> {
        self.inner.home.clone()
    }

    pub(super) fn head_link(&self) -> &HeadLink {
        &self.inner.head
    }

    /// The binding of the newest link session; see `session.rs`.
    pub(super) fn link_gate(&self) -> &tokio::sync::Mutex<Option<LeaseBinding>> {
        &self.inner.link_gate
    }

    /// Changes whenever a record is appended.
    pub(super) fn appended(&self) -> watch::Receiver<NodeCounter> {
        self.inner.appended.subscribe()
    }

    /// Run `f` on the journal on a blocking thread.
    pub(super) async fn with_journal<T, F>(&self, f: F) -> intent_core::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Journal) -> intent_core::Result<T> + Send + 'static,
    {
        let journal = self.inner.journal.clone();
        tokio::task::spawn_blocking(move || f(&mut lock(&journal)))
            .await
            .map_err(|e| intent_core::Error::Internal(format!("node-journal: {e}")))?
    }

    async fn append(&self, entry: JournalEntry) -> Option<JournalRecord> {
        match self
            .with_journal(move |journal| journal.append(entry))
            .await
        {
            Ok(record) => {
                let seq = record.seq;
                self.inner
                    .appended
                    .send_modify(|last| *last = (*last).max(seq));
                Some(record)
            }
            Err(error) => {
                // Head cannot be told without the journal; the agent's
                // later records keep their order, this one is lost.
                tracing::error!(%error, "node: journal append failed");
                None
            }
        }
    }

    /// Start `command`'s agent. A refusal (capacity, unknown provider) is
    /// journaled before this returns, so refusals keep the order of the
    /// frames that caused them; a failed start is journaled as the agent's
    /// exit with an error code. The link runs the same steps, but waits
    /// off the link (see [`Self::launch_step`]).
    #[cfg(test)]
    pub(super) async fn launch(&self, command: LaunchCommand) {
        let mut step = self.launch_step(command).await;
        while let LaunchStep::Wait(mut pending) = step {
            self.launch_wait(&mut pending).await;
            step = self.launch_resume(pending).await;
        }
    }

    /// The first step of a launch, under the link's gate: start the agent
    /// (or journal its refusal) now, or hand back what it must first wait
    /// for. The wait ([`Self::launch_wait`]) runs off the gate, so it holds
    /// up no frame for another agent; [`Self::launch_resume`] then finishes
    /// the launch, under the gate again.
    pub(super) async fn launch_step(&self, command: LaunchCommand) -> LaunchStep {
        let since = std::time::Instant::now();
        if !self.try_claim_checkout(&command.agent_id) {
            tracing::info!(agent = %command.agent_id, "node: launch waits for the removal of its agent's checkout");
            return self.pending(command, LaunchWait::CheckoutRemoval, since);
        }
        self.launch_claimed(command, since).await
    }

    /// `command` waiting for `wait`, listed in the runner's waits.
    fn pending(
        &self,
        command: LaunchCommand,
        wait: LaunchWait,
        since: std::time::Instant,
    ) -> LaunchStep {
        let stage = match wait {
            LaunchWait::CheckoutRemoval => waits::LaunchStage::CheckoutRemoval,
            LaunchWait::Reclaim(_) => waits::LaunchStage::Reclaim,
        };
        let listed = self.inner.pending_launches.enter(
            &command.agent_id,
            &command.workspace_id,
            stage,
            since,
        );
        LaunchStep::Wait(Box::new(PendingLaunch {
            command,
            wait,
            failed: None,
            reclaim_turn: None,
            listed,
        }))
    }

    /// A launch whose checkout is claimed: start it, unless its one
    /// remaining obstacle is the shared limits, which idle local agents may
    /// free (then wait for that first).
    async fn launch_claimed(
        &self,
        command: LaunchCommand,
        since: std::time::Instant,
    ) -> LaunchStep {
        // A launch brings an ended agent back (a restored agent keeps its
        // id): it may hold secrets again. After the claim, as a sweep that
        // removed its checkout ends its secrets.
        lock(&self.inner.head_session)
            .ended
            .remove(&command.agent_id);
        // Provider discovery reads the filesystem; keep it off the runtime.
        let launch = self.inner.launch.clone();
        let provider = command.provider.clone();
        let resolved = tokio::task::spawn_blocking(move || launch.resolve(&provider))
            .await
            .unwrap_or_else(|_| Err("provider resolution failed".to_owned()));
        let refusal = self.begin_launch(command.clone(), resolved.clone(), since);
        if refusal.as_ref().is_some_and(is_capacity_refusal) {
            return self.pending(command, LaunchWait::Reclaim(Box::new(resolved)), since);
        }
        if let Some(refusal) = refusal {
            self.append(refusal).await;
        }
        LaunchStep::Done
    }

    /// Wait, bounded, for what `pending` waits for. Holds no lock of the
    /// link: a launch that gives up records its refusal in `pending`, for
    /// [`Self::launch_resume`] to journal under the gate.
    pub(super) async fn launch_wait(&self, pending: &mut PendingLaunch) {
        let agent_id = pending.command.agent_id.clone();
        match &pending.wait {
            LaunchWait::CheckoutRemoval => {
                let bound = *lock(&self.inner.checkout_removal_wait);
                let started = tokio::time::Instant::now();
                if tokio::time::timeout(bound, self.claim_checkout(&agent_id))
                    .await
                    .is_err()
                {
                    tracing::warn!(agent = %agent_id, waited_s = bound.as_secs(), "node: launch gave up waiting for the removal of its agent's checkout");
                    pending.failed = Some(Self::launch_exit(
                        &pending.command,
                        format!(
                            "{}: the checkout of agent {agent_id} was still being removed after {} s",
                            codes::CHECKOUT,
                            bound.as_secs()
                        ),
                    ));
                } else {
                    tracing::info!(agent = %agent_id, waited_ms = started.elapsed().as_millis(), "node: launch's checkout removal ended");
                }
            }
            LaunchWait::Reclaim(_) => {
                // One reclaim at a time, kept until this launch has taken
                // the slot it freed (released when `pending` is dropped).
                pending.reclaim_turn = Some(self.inner.reclaims.clone().lock_owned().await);
                // On its own task: a kill cut off at the bound would leave
                // its slot charged.
                // caller-binding: allow — node-local reclaim of idle local agents for one launch
                let reclaim = tokio::spawn(self.inner.admission.reclaim_idle());
                if tokio::time::timeout(RECLAIM_WAIT, reclaim).await.is_err() {
                    tracing::warn!(agent = %agent_id, waited_s = RECLAIM_WAIT.as_secs(), "node: taking back idle local agents for a launch did not end in time");
                }
            }
        }
    }

    /// Finish a launch after [`Self::launch_wait`], under the gate.
    pub(super) async fn launch_resume(&self, pending: Box<PendingLaunch>) -> LaunchStep {
        let PendingLaunch {
            command,
            wait,
            failed,
            reclaim_turn: _reclaim_turn,
            listed,
        } = *pending;
        let since = listed.since();
        drop(listed);
        if let Some(failed) = failed {
            self.append(failed).await;
            return LaunchStep::Done;
        }
        match wait {
            LaunchWait::CheckoutRemoval => {
                if !self.try_claim_checkout(&command.agent_id) {
                    // Another removal began meanwhile: wait for that too.
                    return self.pending(command, LaunchWait::CheckoutRemoval, since);
                }
                self.launch_claimed(command, since).await
            }
            LaunchWait::Reclaim(resolved) => {
                if let Some(refusal) = self.begin_launch(command, *resolved, since) {
                    self.append(refusal).await;
                }
                LaunchStep::Done
            }
        }
    }

    /// The journaled exit of a launch that did not start.
    fn launch_exit(command: &LaunchCommand, error: String) -> JournalEntry {
        JournalEntry {
            owner: command.agent_id.clone().into(),
            workspace_id: command.workspace_id.clone(),
            turn_id: None,
            recorded_at: intent_core::now_iso(),
            body: JournalBody::Exited {
                exit_code: None,
                error: Some(error),
                failure: None,
            },
        }
    }

    #[cfg(test)]
    pub(super) fn set_checkout_removal_wait(&self, wait: Duration) {
        *lock(&self.inner.checkout_removal_wait) = wait;
    }

    /// Admit and start a launch, or return the refusal to journal.
    fn begin_launch(
        &self,
        command: LaunchCommand,
        resolved: Result<ProviderLaunch, String>,
        since: std::time::Instant,
    ) -> Option<JournalEntry> {
        let forge_fetch_modules_valid = command.forge_fetch_modules_valid();
        let forge_modules_valid = command.forge_modules_valid();
        let should_load_recorded = command.should_load_recorded_session();
        let LaunchCommand {
            agent_id,
            workspace_id,
            provider,
            model,
            reasoning_effort,
            base_commit,
            repo_key,
            profile_env,
            agent_features,
            is_sub_agent,
            checkout,
            mcp_proxies,
            compact_tool_descriptions,
            checkout_of,
            forge,
            forge_modules,
            forge_fetch,
            forge_fetch_modules,
            git_identity,
            new_machine,
            resumed_from_disk,
            load_recorded_session: _,
            harness_version,
            session_meta,
            warm,
            labels,
        } = command;
        let prepared = checkout.is_some();
        let both = prepared && checkout_of.is_some();
        let setup = checkout
            .as_ref()
            .and_then(|checkout| checkout.setup.clone());
        let submodules = checkout
            .map(|checkout| checkout.submodules)
            .unwrap_or_default();
        let refused = |error: String, failure: Option<ExitFailure>| JournalEntry {
            owner: agent_id.clone().into(),
            workspace_id: workspace_id.clone(),
            turn_id: None,
            recorded_at: intent_core::now_iso(),
            body: JournalBody::Exited {
                exit_code: None,
                error: Some(error),
                failure,
            },
        };
        let exited = |error: String| refused(error, None);
        let mut state = lock(&self.inner.state);
        if state.closing {
            drop(state);
            return Some(exited(format!(
                "{}: the node is shutting down",
                codes::SHUTTING_DOWN
            )));
        }
        if both {
            drop(state);
            return Some(exited(format!(
                "{}: a launch into another agent's checkout carries no checkout of its own",
                codes::CHECKOUT
            )));
        }
        // An agent sharing the workspace's home checkout (nodeProtocol 19)
        // has no checkout owner agent: it works in the home's.
        let (checkout_of, home) = match checkout_of {
            None => (None, None),
            Some(CheckoutOf::Agent(owner)) => (Some(owner), None),
            Some(CheckoutOf::Home(home)) if home.workspace_id == workspace_id => (None, Some(home)),
            Some(CheckoutOf::Home(_)) => {
                drop(state);
                return Some(exited(format!(
                    "{}: the home belongs to another workspace",
                    codes::CHECKOUT
                )));
            }
        };
        let shares = checkout_of.is_some() || home.is_some();
        // A top-level agent in the home checkout pushes too (nodeProtocol
        // 23); an agent in another agent's checkout never does.
        if let Some(forge) = &forge {
            if checkout_of.is_some() || is_sub_agent || !forge.is_valid() {
                drop(state);
                return Some(exited(format!(
                    "{}: the launch's forge branch or remote is not usable",
                    codes::CHECKOUT
                )));
            }
        }
        if let Some(fetch) = &forge_fetch {
            let sub_agent = is_sub_agent || shares;
            if forge.is_some() || !sub_agent || fetch.owner_repo().is_none() {
                drop(state);
                return Some(exited(format!(
                    "{}: the launch's forge fetch remote is not usable",
                    codes::CHECKOUT
                )));
            }
        }
        // Submodule origins are a convenience: entries that are not usable,
        // or that come without `forge`, are dropped, never fail the launch.
        let forge_modules = if forge.is_some() && forge_modules_valid {
            forge_modules
        } else {
            if !forge_modules.is_empty() {
                tracing::warn!(agent = %agent_id, "node: the launch's submodule origins are not usable; ignored");
            }
            Vec::new()
        };
        if !forge_fetch_modules_valid {
            drop(state);
            return Some(exited(format!(
                "{}: the launch's submodule forge fetch remotes are not usable",
                codes::CHECKOUT
            )));
        }
        if state.agents.contains_key(&agent_id) {
            // The running agent's own records are what head should see; a
            // duplicate launch is not journaled as its exit.
            tracing::warn!(agent = %agent_id, "node: launch for an agent that is already running");
            return None;
        }
        let launch = match resolved {
            Ok(launch) => launch,
            Err(reason) => {
                drop(state);
                return Some(exited(format!(
                    "{}: provider {provider:?} is not available on this machine ({reason})",
                    codes::PROVIDER
                )));
            }
        };
        let profile = match profile_env
            .map(|wire| self.node_profile(&wire.0))
            .transpose()
        {
            Ok(profile) => profile,
            Err(error) => {
                drop(state);
                return Some(exited(format!("{}: {error}", codes::PROFILE)));
            }
        };
        // Last, so nothing above holds a slot it then gives back.
        if let Err(limit) = self.inner.admission.try_admit(&agent_id) {
            drop(state);
            return Some(refused(
                format!("{}: {limit}", codes::CAPACITY),
                Some(ExitFailure {
                    code: codes::CAPACITY.to_owned(),
                    data: Some(limit),
                }),
            ));
        }
        let (stop_tx, stop_rx) = oneshot::channel();
        let (ready_tx, ready_rx) = watch::channel(None);
        let (journaled_tx, journaled_rx) = watch::channel(ExitRecord::Pending);
        let (exit_queued_tx, exit_queued_rx) = watch::channel(None);
        let (marks_tx, marks_rx) = mpsc::unbounded_channel();
        let (notes_tx, notes_rx) = mpsc::unbounded_channel();
        let stop_phases = Arc::new(Mutex::new(StopPhases::default()));
        let had_record = self.inner.checkouts.has_agent_record(&agent_id);
        let resuming = should_load_recorded || had_record;
        if checkout_of.is_none() && home.is_none() {
            self.inner
                .checkouts
                .record_agent_workspace(&agent_id, &workspace_id);
        }
        self.touch_agent_activity(checkout_of.as_ref().unwrap_or(&agent_id), true);
        if let Some(home_ref) = &home {
            self.touch_home_activity(&home_ref.home_id, true);
        }
        let first_stage = if home.is_some() {
            waits::LaunchStage::HomeSetup
        } else {
            waits::LaunchStage::Checkout
        };
        let agent = Arc::new(Agent {
            id: agent_id.clone(),
            workspace_id: workspace_id.clone(),
            provider: provider.clone(),
            model: model.clone(),
            reasoning_effort,
            labels,
            root_pid: Mutex::new(None),
            base_commit,
            repo_key,
            submodules,
            prepared,
            setup,
            warm,
            setup_output: Mutex::new(None),
            setup_view: Arc::default(),
            gates: workspace_api::Gates {
                agent_features,
                is_sub_agent,
                // Head's call, as it decides whether the instructions carry
                // the condensed reference the compact description points at.
                compact_tool_descriptions,
                mcp_proxies,
                harness_version,
                git_identity: git_identity.clone(),
            },
            worktree: Mutex::new(None),
            tmp: Mutex::new(None),
            notice: Mutex::new(None),
            pending_purge_ack: Mutex::new(None),
            new_machine: new_machine.map(|machine| machine.0),
            resumed_from_disk,
            resuming,
            load_recorded: std::sync::atomic::AtomicBool::new(should_load_recorded),
            session_meta: session_meta.unwrap_or_default(),
            skills_catalog: Mutex::new(None),
            wip: self.push_lock(checkout_of.as_ref().unwrap_or(&agent_id)),
            turn_push: Mutex::new(TurnPushState::default()),
            checkout_of: checkout_of.clone(),
            home,
            final_stop: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            final_push: Mutex::new(None),
            stop_phases: stop_phases.clone(),
            shutdown_stop: std::sync::atomic::AtomicBool::new(false),
            stop: Mutex::new(Some(stop_tx)),
            journaled: journaled_rx,
            ready: ready_rx,
            launch: waits::LaunchProgress::new(since, first_stage),
            exit_detail: Mutex::new(None),
            turn: watch::Sender::new(TurnState::default()),
            descendants: Arc::new(Descendants::default()),
            run_marker: intent_core::node_link::LinkId::new_v4().to_string(),
            marks: marks_tx,
            activity: ActivityTracker::new(),
            redactor: Arc::new(Redactor::with_forge(
                profile.as_ref(),
                Some(self.inner.head.forge().clone()),
            )),
            forge_lease: Mutex::new(None),
            workers: Arc::new(Mutex::new(AgentWorkerState::default())),
            steer_handoffs: Mutex::new(SteerHandoffs::default()),
            #[cfg(test)]
            steer_write_pause: Mutex::new(None),
            #[cfg(test)]
            cancel_ready_override: Mutex::new(None),
            forge_setup: Mutex::new(ForgeSetup::default()),
            forge,
            forge_fetch,
            forge_fetch_modules,
            forge_modules,
            git_identity,
            npx_launch_dir: Mutex::new(None),
            default_account: profile.is_none().then(|| {
                (
                    intent_providers::base_provider_id(&provider).to_owned(),
                    self.inner.auth_failed.clone(),
                )
            }),
        });
        state.agents.insert(agent_id.clone(), agent.clone());
        state.exit_details.remove(&agent_id);
        match checkout_of {
            Some(owner) => state.shares.insert(agent_id.clone(), owner),
            None => state.shares.remove(&agent_id),
        };
        match &agent.home {
            Some(home_ref) => state.agent_homes.insert(agent_id.clone(), home_ref.clone()),
            None => state.agent_homes.remove(&agent_id),
        };
        state.workspaces.insert(agent_id, workspace_id);
        drop(state);
        tracing::info!(
            agent = %agent.id,
            workspace = %agent.workspace_id,
            provider = %agent.provider,
            home = ?agent.home.as_ref().map(|home| &home.home_id),
            shares = ?agent.checkout_of,
            "node: launch accepted"
        );
        // caller-binding: allow — node-local journal pump; the node has no service layer
        let pump = tokio::spawn(self.clone().pump(
            (agent.id.clone(), agent.workspace_id.clone()),
            (agent.activity.clone(), agent.redactor.clone()),
            (notes_rx, marks_rx),
            (journaled_tx, exit_queued_rx, stop_phases),
        ));
        {
            let mut pumps = lock(&self.inner.pumps);
            pumps.retain(|pump| !pump.is_finished());
            pumps.push(pump);
        }
        // caller-binding: allow — node-local provider process; the node has no service layer
        tokio::spawn(self.clone().run_agent(
            agent,
            (launch, profile),
            model,
            notes_tx,
            ready_tx,
            (stop_rx, exit_queued_tx),
        ));
        None
    }

    /// Journal the agent's notifications and marks in arrival order. A mark
    /// is taken only once every notification already queued is journaled,
    /// so a turn end never precedes that turn's output, and the pump alone
    /// decides which turn a notification belongs to: the turn it was
    /// received during, not whichever turn is current when it is written.
    /// The pump ends once the provider connection and every holder of the
    /// agent are gone, so a turn that ends after the process exited is
    /// still journaled.
    async fn pump(
        self,
        (agent_id, workspace_id): (AgentId, WorkspaceId),
        (activity, redactor): (ActivityTracker, Arc<Redactor>),
        (mut notes, mut marks): (
            mpsc::UnboundedReceiver<IncomingNotification>,
            mpsc::UnboundedReceiver<Mark>,
        ),
        (journaled, exit_queued, stop_phases): (
            watch::Sender<ExitRecord>,
            watch::Receiver<Option<tokio::time::Instant>>,
            Arc<Mutex<StopPhases>>,
        ),
    ) {
        enum PumpInput {
            Note(IncomingNotification),
            Mark(Mark),
            Deadline,
            Done,
        }
        let mut turn: Option<String> = None;
        let mut replaying = false;
        let mut exited = false;
        let mut dropped_notes: u64 = 0;
        loop {
            let exit_deadline = *exit_queued.borrow();
            let drain_expired =
                exit_deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline);
            let input = if exited {
                // Once `Exited` is journaled, ignore any leftover notifications
                // (for example, from a leaked child holding stdout open) while
                // still draining any late `Mark::TurnEnded`.
                marks.recv().await.map_or(PumpInput::Done, PumpInput::Mark)
            } else if drain_expired {
                // Exit drain budget elapsed: close `notes` so no further items
                // can be queued, free what is already buffered, and move
                // straight to `marks` so `Mark::Exited` cannot starve.
                notes.close();
                while notes.try_recv().is_ok() {
                    dropped_notes += 1;
                }
                marks.recv().await.map_or(PumpInput::Done, PumpInput::Mark)
            } else if let Some(deadline) = exit_deadline {
                tokio::select! {
                    biased;
                    Some(note) = notes.recv() => PumpInput::Note(note),
                    Some(mark) = marks.recv() => PumpInput::Mark(mark),
                    () = tokio::time::sleep_until(deadline) => PumpInput::Deadline,
                    else => PumpInput::Done,
                }
            } else {
                tokio::select! {
                    biased;
                    Some(note) = notes.recv() => PumpInput::Note(note),
                    Some(mark) = marks.recv() => PumpInput::Mark(mark),
                    else => PumpInput::Done,
                }
            };
            let (turn_id, body) = match input {
                PumpInput::Done => break,
                PumpInput::Deadline => continue,
                PumpInput::Note(note) => {
                    activity.touch();
                    if replaying || note.method != "session/update" {
                        continue;
                    }
                    let mut notification = note.params;
                    redactor.notification(&mut notification);
                    (turn.clone(), JournalBody::Notification { notification })
                }
                PumpInput::Mark(mark) => match mark {
                    Mark::Started { base_commit } => (None, JournalBody::Started { base_commit }),
                    Mark::TurnStarted { turn_id, ack } => {
                        turn = Some(turn_id);
                        let _ = ack.send(());
                        continue;
                    }
                    Mark::Replaying { ack } => {
                        replaying = true;
                        let _ = ack.send(());
                        continue;
                    }
                    Mark::Replayed { ack } => {
                        settle_replay(&mut notes).await;
                        replaying = false;
                        if let Some(ack) = ack {
                            let _ = ack.send(());
                        }
                        continue;
                    }
                    Mark::TurnEnded {
                        turn_id,
                        stop_reason,
                        error,
                        usage,
                        meta,
                    } => {
                        turn = None;
                        let error = error.map(|error| redactor.text(error));
                        (
                            Some(turn_id),
                            JournalBody::TurnEnded {
                                stop_reason,
                                error,
                                usage,
                                meta,
                            },
                        )
                    }
                    Mark::WorkerSession {
                        connection_generation,
                        acp_session_id,
                        adapter_name,
                        adapter_version,
                        negotiated,
                    } => (
                        None,
                        JournalBody::WorkerSession {
                            connection_generation,
                            acp_session_id,
                            adapter_name,
                            adapter_version,
                            negotiated,
                        },
                    ),
                    Mark::WorkerEvent {
                        connection_generation,
                        session_id,
                        mut update,
                        received_at_ms,
                    } => {
                        redactor.notification(&mut update);
                        (
                            None,
                            JournalBody::WorkerEvent {
                                connection_generation,
                                session_id,
                                update,
                                received_at_ms,
                            },
                        )
                    }
                    Mark::Steering { supported } => (None, JournalBody::Steering { supported }),
                    Mark::WorkerFlush { ack } => {
                        let _ = ack.send(());
                        continue;
                    }
                    Mark::Exited { exit_code, error } => {
                        let error = error.map(|error| redactor.text(error));
                        (
                            None,
                            JournalBody::Exited {
                                exit_code,
                                error,
                                failure: None,
                            },
                        )
                    }
                },
            };
            let exit = matches!(body, JournalBody::Exited { .. });
            let appended = self
                .append(JournalEntry {
                    owner: agent_id.clone().into(),
                    workspace_id: workspace_id.clone(),
                    turn_id,
                    recorded_at: intent_core::now_iso(),
                    body,
                })
                .await
                .is_some();
            if exit {
                exited = true;
                notes.close();
                let exit_journal_ms = {
                    let mut phases = lock(&stop_phases);
                    let ms = phases.exit_queued_at.map_or(0, elapsed_ms);
                    phases.exit_journal_ms = ms;
                    ms
                };
                if dropped_notes > 0 {
                    tracing::warn!(
                        agent = %agent_id,
                        dropped_notes,
                        exit_journal_ms,
                        "node: dropped buffered notifications after exit drain bound so Exited could settle"
                    );
                }
                let state = if appended {
                    ExitRecord::Journaled
                } else {
                    ExitRecord::Lost
                };
                self.exit_settled(&agent_id, &journaled, state);
            }
        }
        // The pump ended without settling the exit: it never will be.
        if *journaled.borrow() == ExitRecord::Pending {
            self.exit_settled(&agent_id, &journaled, ExitRecord::Lost);
        }
    }

    /// The agent's exit record is journaled, or never will be: release its
    /// stop waits with `state` and forget it as exiting, so a later stop
    /// finds it not running.
    fn exit_settled(
        &self,
        agent_id: &AgentId,
        journaled: &watch::Sender<ExitRecord>,
        state: ExitRecord,
    ) {
        journaled.send_replace(state);
        let mut state = lock(&self.inner.state);
        if state
            .exiting
            .get(agent_id)
            .is_some_and(|(waiting, _)| waiting.same_channel(&journaled.subscribe()))
        {
            state.exiting.remove(agent_id);
        }
    }

    /// After a new checkout of `agent`'s own with a warm script: build the
    /// repository's warm template in the background when one is due, at
    /// the agent's base and pins, so later checkouts start warm. One build
    /// per repository at a time; the agent never waits for it.
    fn build_warm(&self, agent: &Arc<Agent>) {
        let Some(warm) = agent.warm.clone() else {
            return;
        };
        if agent.checkout_of.is_some() || agent.home.is_some() {
            return;
        }
        if !lock(&self.inner.warm_builds).insert(agent.repo_key.clone()) {
            return;
        }
        let inner = self.inner.clone();
        let agent = agent.clone();
        drop(intent_core::spawn_daemon(async move {
            inner
                .checkouts
                .warm_build(
                    &agent.id,
                    (&agent.base_commit, &agent.repo_key),
                    &agent.submodules,
                    &warm,
                    inner.pty.clone(),
                )
                .await;
            lock(&inner.warm_builds).remove(&agent.repo_key);
        }));
    }

    /// The GitHub repositories `agent`'s new checkout may be seeded from:
    /// its workspace's (top-level `forge` or sub-agent `forgeFetch`) and
    /// each submodule's the launch named.
    fn forge_seed(agent: &Agent) -> Option<intent_git::node_git::ForgeSeed> {
        let url = agent
            .forge
            .as_ref()
            .map(|forge| forge.remote_url.clone())
            .or_else(|| {
                agent
                    .forge_fetch
                    .as_ref()
                    .map(|fetch| fetch.remote_url.clone())
            })?;
        let modules = agent
            .forge_modules
            .iter()
            .chain(&agent.forge_fetch_modules)
            .map(|module| (module.module_key.clone(), module.remote_url.clone()))
            .collect();
        let gitlab = agent.forge.as_ref().and_then(|forge| forge.gitlab.clone());
        Some(intent_git::node_git::ForgeSeed {
            url,
            modules,
            gitlab,
        })
    }

    /// Spawn the provider, set up its ACP session, then wait for it to exit
    /// or be stopped. Always ends with exactly one exit mark and frees the
    /// agent's capacity slot.
    async fn run_agent(
        self,
        agent: Arc<Agent>,
        (launch, profile): (ProviderLaunch, Option<ProfileEnv>),
        model: Option<String>,
        notes: mpsc::UnboundedSender<IncomingNotification>,
        ready: watch::Sender<Option<Arc<Ready>>>,
        (mut stop, exit_queued): (
            oneshot::Receiver<()>,
            watch::Sender<Option<tokio::time::Instant>>,
        ),
    ) {
        let launch_started = tokio::time::Instant::now();
        let output = agent.prepared.then(|| {
            let output = SetupOutput::new(agent.id.clone(), self.inner.head.clone());
            *lock(&agent.setup_output) = Some(output.clone());
            output
        });
        let progress = |line: &str| {
            if let Some(output) = &output {
                output.line(line);
            }
        };
        let mut home_purge_notice: Option<(String, bool)> = None;
        let prepared = if let Some(owner) = &agent.checkout_of {
            Some(self.shared_checkout(&agent.id, owner))
        } else if let Some(home) = &agent.home {
            let home_prepared = tokio::select! {
                prepared = self.home_checkout_for(&agent, home) => Some(prepared),
                _ = &mut stop => None,
            };
            home_prepared.map(|res| {
                res.map(|(prepared, purge_info)| {
                    home_purge_notice = purge_info;
                    prepared
                })
            })
        } else {
            let prepare = async {
                if output.is_some() {
                    self.pend_setup(&agent).await;
                } else {
                    self.await_pending_removal(&agent.id).await;
                }
                let seed = Self::forge_seed(&agent);
                // The token of the seed's forge: GitLab's only for the root
                // it is held for (nodeProtocol 24).
                let token = match seed.as_ref().and_then(|seed| seed.gitlab.as_deref()) {
                    Some(root) => self
                        .inner
                        .head
                        .forge()
                        .gitlab()
                        .filter(|(held, _)| held == root)
                        .map(|(_, token)| token),
                    None => self.inner.head.forge().get(),
                };
                self.inner
                    .checkouts
                    .prepare(
                        &agent.id,
                        &agent.workspace_id,
                        (&agent.base_commit, &agent.repo_key),
                        &agent.submodules,
                        FreshCheckout {
                            seed: seed
                                .as_ref()
                                .map(|seed| (seed, token.as_deref().map(String::as_str))),
                            warm: agent.warm.is_some(),
                        },
                        &progress,
                    )
                    .await
            };
            tokio::select! {
                prepared = prepare => Some(prepared),
                _ = &mut stop => None,
            }
        };
        // A top-level agent's own checkout gets its forge branch and
        // `origin`, or loses them on a launch without (nodeProtocol 15); a
        // home checkout gets the home's branch and `origin` for a top-level
        // agent with `forge` and keeps them otherwise (nodeProtocol 23).
        // A sub-agent that fetches through the backend gets an `origin`
        // when its checkout has none (nodeProtocol 17).
        if let Some(Ok(ready)) = &prepared {
            if ready.fresh {
                self.build_warm(&agent);
            }
        }
        let prepared = match prepared {
            Some(Ok(ready)) => {
                let configured = async {
                    let mut setup = ForgeSetup::default();
                    match (&agent.home, &agent.forge) {
                        // The home checkout is shared: another agent's git
                        // may hold it busy, which must not fail this launch.
                        (Some(home), Some(forge)) => {
                            match self
                                .inner
                                .checkouts
                                .forge_home(home, &ready.worktree, forge)
                                .await
                            {
                                Ok(on_branch) => setup.home_branch = Some(on_branch),
                                Err(error) => {
                                    tracing::warn!(agent = %agent.id, %error, "node: no branch or origin for the home checkout");
                                }
                            }
                        }
                        (Some(_), None) => {}
                        (None, forge) => {
                            if agent.checkout_of.is_none() {
                                self.inner
                                    .checkouts
                                    .forge(&agent.id, &ready.worktree, forge.as_ref())
                                    .await?;
                            }
                        }
                    }
                    if let Some(fetch) = &agent.forge_fetch {
                        self.inner
                            .checkouts
                            .forge_origin(&ready.worktree, &fetch.remote_url)
                            .await?;
                    }
                    // A submodule's `origin` is a convenience: a failure
                    // there leaves only that submodule without one.
                    for module in agent.forge_fetch_modules.iter().chain(&agent.forge_modules) {
                        match self
                            .inner
                            .checkouts
                            .forge_module_origin(&ready.worktree, &agent.repo_key, module)
                            .await
                        {
                            Ok(true) => setup.modules.push(module.path.clone()),
                            Ok(false) => {}
                            Err(error) => {
                                tracing::warn!(agent = %agent.id, path = %module.path, %error, "node: no origin for the submodule");
                            }
                        }
                    }
                    *lock(&agent.forge_setup) = setup;
                    Ok::<(), anyhow::Error>(())
                };
                tokio::select! {
                    result = configured => Some(result.map(|()| ready)),
                    _ = &mut stop => None,
                }
            }
            other => other,
        };
        let forge_socket = self.forge_socket(&agent).unwrap_or_else(|error| {
            tracing::warn!(agent = %agent.id, %error, "node: no forge fetch path for the sub-agent");
            None
        });
        let started = match prepared {
            None => Err(None),
            Some(Err(error)) => Err(Some(format!("{}: {error:#}", codes::CHECKOUT))),
            Some(Ok(Prepared {
                worktree: cwd,
                tmp,
                unrestored,
                fresh,
                idle_purged,
            })) => {
                tracing::info!(
                    agent = %agent.id,
                    provider = %agent.provider,
                    fresh,
                    elapsed_ms = elapsed_ms(launch_started),
                    "node: agent start step prepared"
                );
                let setup_started = tokio::time::Instant::now();
                *lock(&agent.worktree) = Some(cwd.clone());
                *lock(&agent.tmp) = Some(tmp.clone());
                let mut settled = match &output {
                    Some(output) => {
                        self.settle_setup(
                            &agent,
                            (&cwd, &tmp),
                            fresh,
                            agent.setup.as_ref(),
                            output,
                            &mut stop,
                        )
                        .await
                    }
                    None => Settled::default(),
                };
                if output.is_some() && !settled.stopped {
                    tokio::select! {
                        () = unsent_submodules(&mut settled, &cwd) => {}
                        _ = &mut stop => {
                            settled.stopped = true;
                        }
                    }
                }
                tracing::info!(
                    agent = %agent.id,
                    provider = %agent.provider,
                    stopped = settled.stopped,
                    elapsed_ms = elapsed_ms(launch_started),
                    step_ms = elapsed_ms(setup_started),
                    "node: agent start step setup done"
                );
                // Shown before a retry can start (it needs `setup_output`
                // cleared), so the retry's state is never overwritten.
                agent.setup_view.set_overlay(settled.overlay.take());
                *lock(&agent.setup_output) = None;
                if settled.stopped {
                    Err(None)
                } else {
                    if agent.checkout_of.is_none() && agent.home.is_none() {
                        setup::clear_pending(&cwd);
                    }
                    let forge_notice = self.forge_notice(&agent);
                    let setup_ran = match &home_purge_notice {
                        Some((_, home_setup_ran)) => *home_setup_ran,
                        None => agent.setup.is_some(),
                    };
                    let notice = super::checkout::first_turn_notice(
                        agent.new_machine.as_deref(),
                        agent.resumed_from_disk,
                        idle_purged,
                        &unrestored,
                        setup_ran,
                    );
                    let notices = [notice, settled.notice, forge_notice]
                        .into_iter()
                        .flatten()
                        .reduce(|all, next| format!("{all}\n\n{next}"));
                    *lock(&agent.notice) = Some(first_turn_preamble(notices.as_deref()));
                    if idle_purged {
                        let checkouts = self.inner.checkouts.clone();
                        let agent_id = agent.id.clone();
                        let ack: Option<Box<dyn FnOnce() + Send>> =
                            if let Some((purge_id, _)) = home_purge_notice {
                                Some(Box::new(move || {
                                    checkouts.mark_agent_seen_home_purge(&agent_id, &purge_id);
                                }))
                            } else if agent.checkout_of.is_none() && agent.home.is_none() {
                                Some(Box::new(move || {
                                    checkouts.clear_agent_idle_purge(&agent_id);
                                }))
                            } else {
                                None
                            };
                        *lock(&agent.pending_purge_ack) = ack;
                    }
                    let mut helper_env = self.forge_helper_env(&agent);
                    if let Some(socket) = &forge_socket {
                        helper_env.extend(Self::forge_fetch_env(&agent, socket));
                    }
                    let ws_api_started = tokio::time::Instant::now();
                    let serve_api = async {
                        self.find_skills(&agent, &cwd).await;
                        workspace_api::serve(
                            &agent.id,
                            &agent.workspace_id,
                            &cwd,
                            (&agent.gates, agent.setup_view.clone()),
                            (self.inner.head.clone(), self.push_now_for(&agent.id)),
                            &self.inner.mcp_bridge_exe,
                        )
                        .await
                    };
                    let served = tokio::select! {
                        res = serve_api => Some(res),
                        _ = &mut stop => None,
                    };
                    match served {
                        None => Err(None),
                        Some(Err(error)) => Err(Some(format!(
                            "{}: the workspace API server did not start: {error}",
                            codes::START
                        ))),
                        Some(Ok((bridge, mcp))) => {
                            tracing::info!(
                                agent = %agent.id,
                                provider = %agent.provider,
                                mcp_servers = mcp.len(),
                                elapsed_ms = elapsed_ms(launch_started),
                                step_ms = elapsed_ms(ws_api_started),
                                "node: agent start step workspace API served"
                            );
                            Ok((bridge, mcp, cwd, tmp, helper_env))
                        }
                    }
                }
            }
        };
        let (exit_code, error) = match started {
            Err(error) => (None, error),
            Ok((bridge, mcp, cwd, tmp, helper_env)) => {
                agent.launch.enter(waits::LaunchStage::Provider);
                let mut retried = false;
                let via_npx = launch.via_npx();
                let result = loop {
                    let attempt_num: u8 = if retried { 2 } else { 1 };
                    let spawn_started = tokio::time::Instant::now();
                    let forward_workers = self.inner.head.last_protocol() >= AGENT_WORKERS_PROTOCOL
                        && launch.config.requests_agent_workers;
                    let (workers_tx, workers_rx) = if forward_workers {
                        let (tx, rx) = mpsc::unbounded_channel();
                        (Some(tx), Some(rx))
                    } else {
                        (None, None)
                    };
                    let spawned = self.start(
                        &agent,
                        (&launch, profile.as_ref()),
                        model.as_deref(),
                        notes.clone(),
                        workers_tx,
                        (cwd.clone(), &tmp, helper_env.clone()),
                    );
                    let (child, connection, serve, cwd) = match spawned {
                        Ok(spawned) => spawned,
                        Err(error) => break (None, Some(format!("{}: {error}", codes::START))),
                    };
                    let timeout = self.initialize_timeout(retried, via_npx);
                    tracing::info!(
                        agent = %agent.id,
                        provider = %agent.provider,
                        attempt = attempt_num,
                        pid = child.id(),
                        via_npx,
                        timeout_ms = duration_ms(timeout),
                        elapsed_ms = elapsed_ms(launch_started),
                        step_ms = elapsed_ms(spawn_started),
                        "node: agent start step provider spawned"
                    );
                    let outcome = self
                        .attempt(
                            &agent,
                            (&launch, timeout),
                            (&connection, child),
                            &mut stop,
                            &ready,
                            (&cwd, mcp.clone()),
                            (launch_started, attempt_num),
                            workers_rx,
                        )
                        .await;
                    serve.abort();
                    // One more start for a provider that did not come up in
                    // time or exited before it was ready: a machine that has
                    // just woken is often still slow to start one.
                    if !retried && outcome.start_may_recover() && stop.try_recv().is_err() {
                        retried = true;
                        // Not the outcome itself: its error can echo a credential.
                        let timed_out = matches!(outcome, Outcome::StartFailed(..));
                        tracing::info!(agent = %agent.id, timed_out, "node: provider did not start; starting it once more");
                        // The first start's processes are gone.
                        agent
                            .descendants
                            .publish(agent.descendants.begin(), Vec::new());
                        continue;
                    }
                    break match outcome {
                        Outcome::Exited(code) | Outcome::ExitedAtStart(code, None) => (code, None),
                        Outcome::ExitedAtStart(code, Some(error)) => {
                            (code, Some(format!("{}: {error}", codes::START)))
                        }
                        Outcome::Stopped => (None, None),
                        Outcome::StartFailed(error, _) => {
                            (None, Some(format!("{}: {error}", codes::START)))
                        }
                        Outcome::SignedOut(provider) => (None, Some(signed_out_error(&provider))),
                    };
                };
                // The agent's workspace API stops with its provider.
                drop(bridge);
                result
            }
        };
        let error = if error.is_none()
            && agent
                .shutdown_stop
                .load(std::sync::atomic::Ordering::SeqCst)
        {
            Some(format!(
                "{}: the node is shutting down",
                codes::SHUTTING_DOWN
            ))
        } else {
            error
        };
        let detail = exit_detail(exit_code, error.as_deref());
        *lock(&agent.exit_detail) = Some(detail.clone());
        // Turns still waiting for the session see it is gone.
        drop(ready);
        let bounds = *lock(&self.inner.stop_bounds);
        // A setup retry ends with its agent: its result is journaled before
        // the exit record, bounded so a hung setup retry teardown cannot stall
        // `StopAck` past head's `stop_wait`.
        let setup_close_started = tokio::time::Instant::now();
        if let Some(mut run) = agent.setup_view.close() {
            if let Some(stop) = run.stop.take() {
                let _ = stop.send(());
            }
            if tokio::time::timeout(bounds.setup_close, run.done.wait_for(|done| *done))
                .await
                .is_err()
            {
                tracing::warn!(
                    agent = %agent.id,
                    timeout_ms = duration_ms(bounds.setup_close),
                    "node: setup retry did not finish within stop bound; continuing exit"
                );
            }
        }
        lock(&agent.stop_phases).setup_close_ms = elapsed_ms(setup_close_started);
        // Whatever the agent did is sent back before head hears it exited.
        let push_wip_started = tokio::time::Instant::now();
        self.push_wip(&agent, Push::Exit).await;
        lock(&agent.stop_phases).push_wip_ms = elapsed_ms(push_wip_started);
        // Start the idle clock from when the agent finishes.
        self.touch_agent_activity(agent.checkout_owner(), true);
        if let Some(home) = &agent.home {
            self.touch_home_activity(&home.home_id, true);
        }
        {
            let mut state = lock(&self.inner.state);
            if state
                .agents
                .get(&agent.id)
                .is_some_and(|current| Arc::ptr_eq(current, &agent))
            {
                state.agents.remove(&agent.id);
                state.exit_details.insert(agent.id.clone(), detail);
                self.inner.admission.release(&agent.id);
                // Its process is gone: its token no longer needs masking.
                *lock(&agent.forge_lease) = None;
                state.exiting.insert(
                    agent.id.clone(),
                    (agent.journaled.clone(), agent.stop_phases.clone()),
                );
            }
        }
        let exit_queued_at = tokio::time::Instant::now();
        lock(&agent.stop_phases).exit_queued_at = Some(exit_queued_at);
        exit_queued.send_replace(Some(exit_queued_at + bounds.exit_journal_drain));
        let _ = agent.marks.send(Mark::Exited { exit_code, error });
    }

    /// What a remote agent's first turn says about GitHub (nodeProtocol
    /// 15): a top-level agent with `forge` learns its branch and how to
    /// push (in a home checkout, the home's branch: nodeProtocol 23); a
    /// sub-agent with the backend's token is told to read only.
    fn forge_notice(&self, agent: &Agent) -> Option<String> {
        if let Some(forge) = &agent.forge {
            let branch = &forge.branch;
            let url = &forge.remote_url;
            let name = forge.forge_name();
            let setup = lock(&agent.forge_setup);
            let checkout = if let Some(home) = &agent.home {
                let local = intent_core::node_link::forge_home_branch(&home.home_id);
                let intro =
                    "Your checkout is the workspace's home checkout, which its other agents share.";
                match setup.home_branch {
                    Some(on_branch) => {
                        let elsewhere = if on_branch {
                            String::new()
                        } else {
                            format!(" The checkout is not on that branch now: `git switch {local}` moves to it.")
                        };
                        format!("{intro} Its local branch `{local}` tracks `{branch}` on `origin` ({url}): from that branch, a plain `git push` updates `{branch}` on {name}, and `git pull` and `git rebase` follow it.{elsewhere} On a branch of your own, push it with `git push -u origin <branch>`.")
                    }
                    None => format!("{intro} Intent could not set up its branch and `origin` this time: `git push {url} HEAD:{branch}` updates `{branch}` on {name} with your credentials."),
                }
            } else {
                let local = intent_core::node_link::forge_agent_branch(&agent.id);
                format!("Your checkout is on the local branch `{local}`, which tracks `{branch}` on `origin` ({url}). A plain `git push` updates `{branch}` on {name}, and `git pull` and `git rebase` follow it.")
            };
            let review = if forge.gitlab.is_some() {
                format!("To open a merge request, run `glab mr create --source-branch {branch}`.")
            } else {
                format!("To open a pull request, run `gh pr create --head {branch}`.")
            };
            let modules = if setup.modules.is_empty() {
                String::new()
            } else {
                let paths = setup
                    .modules
                    .iter()
                    .map(|path| format!("`{path}`"))
                    .collect::<Vec<_>>();
                format!(
                    " The submodules {} have an `origin` too, and pushes there use the same credentials.",
                    paths.join(", ")
                )
            };
            return Some(format!(
                "{checkout}{modules} Other agents of this workspace can push to `{branch}` too: when a push is rejected, pull or rebase, then push again. {review}"
            ));
        }
        let sub_agent = agent.gates.is_sub_agent || agent.checkout_of.is_some();
        // A top-level agent in a home without `forge` (no token, or an
        // older backend) has no parent to hand its work to.
        let (hand_back, sentence) = if sub_agent || agent.home.is_none() {
            (
                "your work goes back to your parent agent through Intent.",
                "Your work goes back to your parent agent through Intent.",
            )
        } else {
            (
                "the workspace's commits reach GitHub when someone pushes them from Intent.",
                "The workspace's commits reach GitHub when someone pushes them from Intent.",
            )
        };
        let reads_only = sub_agent || agent.home.is_some();
        let token = (reads_only && self.inner.head.forge().get().is_some()).then(|| {
            format!("`GH_TOKEN` is set so that `gh` can read from GitHub. Use it only to read: do not push, and do not create or change anything on GitHub. {sentence}")
        });
        let fetch = (agent.forge_fetch.is_some() && self.inner.forge_git.is_some()).then(|| {
            let modules = agent
                .forge_fetch_modules
                .iter()
                .map(|module| format!("`{}`", module.path))
                .collect::<Vec<_>>();
            let inside = if modules.is_empty() {
                String::new()
            } else {
                format!(", also inside the submodules {}", modules.join(", "))
            };
            format!("`git fetch origin` gets the current branches from GitHub through Intent{inside}. `git push` to GitHub is refused: {hand_back}")
        });
        [token, fetch]
            .into_iter()
            .flatten()
            .reduce(|all, next| format!("{all} {next}"))
    }

    /// A sub-agent's own forge helper socket (nodeProtocol 17), when it
    /// fetches GitHub through the backend.
    fn forge_socket(&self, agent: &Agent) -> anyhow::Result<Option<ForgeSocket>> {
        let (Some(_), Some(git), Some(main)) = (
            &agent.forge_fetch,
            &self.inner.forge_git,
            &self.inner.git_socket,
        ) else {
            return Ok(None);
        };
        // Named by this run too: a quick relaunch binds its own socket while
        // the previous run's is still being removed.
        let path = super::storage::forge_socket_path(
            main,
            &format!("{}/{}", agent.id.0, agent.run_marker),
            &super::storage::runtime_base(),
        )?;
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        let listener = tokio::net::UnixListener::bind(&path)?;
        let remotes = Self::forge_remotes(agent)
            .map_err(|e| anyhow::anyhow!("{e}"))?
            .into_iter()
            .map(|(remote, _)| remote)
            .collect();
        // caller-binding: allow — machine-local git helper socket for one sub-agent
        let task = tokio::spawn(intent_transport::node_link::serve_forge_helpers(
            listener,
            git.sessions.clone(),
            remotes,
        ));
        Ok(Some(ForgeSocket { path, task }))
    }

    /// A sub-agent's forge remotes and the GitHub URLs they stand for: the
    /// workspace repository's, then each of its submodules'. Empty without
    /// `forgeFetch`.
    fn forge_remotes(
        agent: &Agent,
    ) -> intent_core::Result<Vec<(intent_git::node_git::AgentRemote, &str)>> {
        let Some(fetch) = &agent.forge_fetch else {
            return Ok(Vec::new());
        };
        let remote =
            intent_git::node_git::AgentRemote::new(agent.workspace_id.as_str(), &agent.id.0)?;
        let mut remotes = vec![(remote.forge(), fetch.remote_url.as_str())];
        for module in &agent.forge_fetch_modules {
            remotes.push((
                remote.forge_module(&module.module_key)?,
                module.remote_url.as_str(),
            ));
        }
        Ok(remotes)
    }

    /// The git environment of a sub-agent that fetches GitHub through the
    /// backend (nodeProtocol 17): its GitHub URLs rewritten to its forge
    /// remote, reached through its own socket.
    fn forge_fetch_env(agent: &Agent, socket: &ForgeSocket) -> Vec<(String, String)> {
        let Ok(remotes) = Self::forge_remotes(agent) else {
            return Vec::new();
        };
        if remotes.is_empty() {
            return Vec::new();
        }
        let rewrites: Vec<(String, &str)> = remotes
            .iter()
            .map(|(remote, url)| (remote.url(), *url))
            .collect();
        let inherited = std::env::var(intent_git::auth::GIT_CONFIG_PARAMETERS_ENV).ok();
        let mut env = intent_git::auth::forge_fetch_env(&rewrites, inherited.as_deref());
        env.push((
            intent_git::node_git::SOCKET_ENV.to_owned(),
            socket.path.to_string_lossy().into_owned(),
        ));
        env
    }

    /// The git credential helper environment of an agent with `forge`
    /// (nodeProtocol 15): none for any other agent, so a sub-agent sharing
    /// its checkout never gets it.
    fn forge_helper_env(&self, agent: &Agent) -> Vec<(String, String)> {
        let (Some(forge), Some(socket)) = (&agent.forge, &self.inner.git_socket) else {
            return Vec::new();
        };
        let exe = self.inner.mcp_bridge_exe.to_string_lossy().into_owned();
        let inherited = std::env::var(intent_git::auth::GIT_CONFIG_PARAMETERS_ENV).ok();
        match &forge.gitlab {
            Some(root) => {
                intent_git::auth::node_gitlab_helper_env(&exe, socket, root, inherited.as_deref())
            }
            None => intent_git::auth::node_helper_env(&exe, socket, inherited.as_deref()),
        }
    }

    /// Before a prepared launch makes the agent's own checkout, record its
    /// setup `pending`, so a stop or restart before the script starts does
    /// not leave a kept checkout whose setup never runs. A kept checkout
    /// still `pending` is such a launch's partial checkout, where no agent
    /// ran (every own launch drops `pending` before its agent starts, and
    /// no sharer takes a `pending` checkout): it is removed, to be made
    /// fresh.
    async fn pend_setup(&self, agent: &Agent) {
        let worktree = match self.inner.checkouts.worktree(&agent.id) {
            Ok(worktree) => worktree,
            Err(error) => {
                tracing::warn!(agent = %agent.id, %error, "node: could not record the setup pending");
                return;
            }
        };
        // An earlier launch's removal may still run after its stop: wait
        // for it, so it never deletes this launch's checkout.
        let removal = lock(&self.inner.state)
            .pending_removals
            .entry(agent.id.clone())
            .or_default()
            .clone();
        let held = removal.lock_owned().await;
        let mut ready = true;
        if self.inner.checkouts.existing(&agent.id).is_some() {
            if setup::is_pending(&worktree) {
                // Its own task, holding the removal lock: a stop ends the
                // launch without waiting on the cache lock, and the
                // removal still finishes before the next launch goes on.
                let checkouts = self.inner.checkouts.clone();
                let agent_id = agent.id.clone();
                let _ = intent_core::spawn_daemon(async move {
                    let _held = held;
                    checkouts.discard_checkout(&agent_id).await;
                })
                .await;
                ready = self.inner.checkouts.existing(&agent.id).is_none();
            } else {
                drop(held);
                ready = false;
            }
        } else {
            drop(held);
        }
        self.forget_pending_removal(&agent.id);
        if ready {
            setup::write_status(&worktree, &SetupStatus::pending());
        }
    }

    /// A launch without `checkout` waits for a stopped launch's removal of
    /// the agent's `pending` checkout, as [`Self::pend_setup`] does.
    async fn await_pending_removal(&self, agent_id: &AgentId) {
        let removal = lock(&self.inner.state)
            .pending_removals
            .get(agent_id)
            .cloned();
        if let Some(removal) = removal {
            drop(removal.lock().await);
            drop(removal);
            self.forget_pending_removal(agent_id);
        }
    }

    /// Drop the agent's removal lock once nothing holds or waits on it.
    fn forget_pending_removal(&self, agent_id: &AgentId) {
        let mut state = lock(&self.inner.state);
        if state
            .pending_removals
            .get(agent_id)
            .is_some_and(|removal| Arc::strong_count(removal) == 1)
        {
            state.pending_removals.remove(agent_id);
        }
    }

    /// Run or account for the setup of a prepared checkout: a fresh one (or
    /// a kept own checkout still `pending`) runs `command` (or records
    /// `skipped` without one) and journals `setupFinished`; any other kept
    /// one journals only a setup a stop or restart interrupted (`failed`,
    /// no re-run).
    async fn settle_setup(
        &self,
        agent: &Agent,
        (cwd, tmp): (&Path, &Path),
        fresh: bool,
        command: Option<&intent_core::node_link::SetupCommand>,
        output: &Arc<SetupOutput>,
        stop: &mut oneshot::Receiver<()>,
    ) -> Settled {
        let own = agent.checkout_of.is_none() && agent.home.is_none();
        let fresh = fresh || (own && setup::is_pending(cwd));
        let status = match (fresh, command) {
            (false, _) => match setup::read_status(cwd) {
                Some(status) if status.state == setup::Recorded::Running => {
                    // A retry adds no excludes; the agent's files are its own.
                    if !status.retry {
                        tokio::select! {
                            () = setup::exclude_interrupted(cwd, &agent.submodules) => {}
                            _ = &mut *stop => {
                                return Settled {
                                    stopped: true,
                                    ..Settled::default()
                                };
                            }
                        }
                    }
                    status.interrupted()
                }
                Some(kept) => {
                    return Settled {
                        overlay: Some(kept.overlay()),
                        ..Settled::default()
                    }
                }
                // Kept from a launch that never got as far as setup (or
                // from a machine without it): record a result once, so the
                // backend does not wait for one.
                None if command.is_some() => SetupStatus::never_ran(),
                None => SetupStatus::skipped(),
            },
            (true, None) => SetupStatus::skipped(),
            (true, Some(command)) => {
                match self
                    .run_setup(agent, (cwd, tmp), command, output, stop)
                    .await
                {
                    setup::Ran::Finished(status) => status,
                    setup::Ran::Stopped => {
                        return Settled {
                            stopped: true,
                            ..Settled::default()
                        }
                    }
                }
            }
        };
        self.record_setup(agent, cwd, &status).await;
        let (tail, _) = output.tail();
        let can_retry = own && self.inner.head.last_protocol() >= SETUP_RETRY_PROTOCOL;
        Settled {
            notice: setup::failed_notice(&status, cwd, &tail, can_retry),
            overlay: Some(status.overlay()),
            stopped: false,
        }
    }

    /// Journal `setupStarted`, then run the script. Until it finishes the
    /// checkout records it running, so a stop or restart reads as
    /// interrupted at the next launch.
    async fn run_setup(
        &self,
        agent: &Agent,
        (cwd, tmp): (&Path, &Path),
        command: &intent_core::node_link::SetupCommand,
        output: &Arc<SetupOutput>,
        stop: &mut oneshot::Receiver<()>,
    ) -> setup::Ran {
        let main_checkout = match self.inner.checkouts.main_checkout(&agent.repo_key) {
            Ok(dir) => dir,
            Err(error) => {
                return setup::Ran::Finished(SetupStatus::could_not_start(&format!(
                    "could not create MAIN_CHECKOUT: {error:#}"
                )));
            }
        };
        let started_at = intent_core::now_iso();
        setup::write_status(cwd, &SetupStatus::running(started_at.clone(), false));
        self.append(agent_entry(
            agent,
            JournalBody::SetupStarted {
                started_at: started_at.clone(),
            },
        ))
        .await;
        setup::run(
            &self.inner.pty,
            setup::SetupRun {
                command,
                worktree: cwd,
                tmp,
                main_checkout: &main_checkout,
                pins: &agent.submodules,
                retry: false,
            },
            output,
            started_at,
            stop,
        )
        .await
    }

    /// Run `retry.agent_id`'s setup script again in its own kept checkout
    /// (`setupRetry`, nodeProtocol 22): answered `started` once the run is
    /// recorded running and `setupStarted` is journaled; the script runs on
    /// and journals `setupFinished`. A retry under way is joined.
    pub(super) async fn node_invite(
        &self,
        request: intent_core::node_link::NodeInviteRequest,
    ) -> intent_core::node_link::NodeInviteReply {
        if let Some(minter) = self.inner.node_invite.clone() {
            minter.mint(request).await
        } else {
            intent_core::node_link::NodeInviteReply {
                request_id: request.request_id,
                outcome: intent_core::node_link::NodeInviteOutcome::Refused,
                uri: None,
                error: Some(format!(
                    "{}: delegated node invites are unavailable on this machine",
                    intent_core::node_link::node_invite_link_codes::FAILED
                )),
            }
        }
    }

    pub(super) async fn setup_retry(&self, retry: SetupRetry) -> SetupRetryReply {
        use intent_core::node_link::setup_retry_codes as refused;
        let SetupRetry {
            request_id,
            agent_id,
            setup: command,
        } = retry;
        let reply = |outcome, started_at, error| SetupRetryReply {
            request_id,
            agent_id: agent_id.clone(),
            outcome,
            started_at,
            error,
        };
        let refuse = |code: &str, detail: &str| {
            reply(
                SetupRetryOutcome::Refused,
                None,
                Some(format!("{code}: {detail}")),
            )
        };
        let agent = lock(&self.inner.state).agents.get(&agent_id).cloned();
        let Some(agent) = agent else {
            return refuse(
                refused::NOT_RUNNING,
                "the agent does not run on this machine",
            );
        };
        if agent.checkout_of.is_some() || agent.home.is_some() {
            return refuse(
                refused::SHARED,
                "the agent works in another agent's checkout or in a home",
            );
        }
        if !agent.prepared {
            return refuse(refused::NOT_FAILED, "the agent's launch has no setup");
        }
        let (cwd, tmp) = (lock(&agent.worktree).clone(), lock(&agent.tmp).clone());
        let (Some(cwd), Some(tmp)) = (cwd, tmp) else {
            return refuse(refused::NOT_RUNNING, "the agent is still starting");
        };
        if lock(&agent.setup_output).is_some() || agent.setup_view.overlay().is_none() {
            return refuse(refused::NOT_RUNNING, "the agent is still starting");
        }
        if let Some(started_at) = agent.setup_view.running_retry() {
            return reply(SetupRetryOutcome::Started, Some(started_at), None);
        }
        let recorded = setup::read_status(&cwd);
        if !recorded
            .as_ref()
            .is_some_and(|status| status.state == setup::Recorded::Failed)
        {
            return refuse(refused::NOT_FAILED, "the checkout's setup has not failed");
        }
        let started_at = intent_core::now_iso();
        let running = SetupStatus::running(started_at.clone(), true);
        let output = SetupOutput::new(agent.id.clone(), self.inner.head.clone());
        let (stop, mut stopped) = oneshot::channel();
        let (finished, done) = watch::channel(false);
        match agent.setup_view.begin_retry(setup::RetryRun {
            started_at: started_at.clone(),
            output: output.clone(),
            stop: Some(stop),
            done,
        }) {
            Err(setup::Closed) => return refuse(refused::NOT_RUNNING, "the agent is stopping"),
            // Another call started one meanwhile: join it.
            Ok(Some(joined)) => return reply(SetupRetryOutcome::Started, Some(joined), None),
            Ok(None) => {}
        }
        // Sent as `seq` 0 ahead of `setupStarted`, so head drops the last
        // run's output even if this run fails before the script spawns.
        output.line("Running the setup script again.");
        setup::write_status(&cwd, &running);
        agent.setup_view.show(&running);
        self.append(agent_entry(
            &agent,
            JournalBody::SetupStarted {
                started_at: started_at.clone(),
            },
        ))
        .await;
        let runner = self.clone();
        let run_agent = agent.clone();
        let run_started = started_at.clone();
        drop(intent_core::spawn_daemon(async move {
            let agent = run_agent;
            let status = match runner.inner.checkouts.main_checkout(&agent.repo_key) {
                Err(error) => SetupStatus::could_not_start(&format!(
                    "could not create MAIN_CHECKOUT: {error:#}"
                )),
                Ok(main_checkout) => {
                    let ran = setup::run(
                        &runner.inner.pty,
                        setup::SetupRun {
                            command: &command,
                            worktree: &cwd,
                            tmp: &tmp,
                            main_checkout: &main_checkout,
                            pins: &agent.submodules,
                            retry: true,
                        },
                        &output,
                        run_started.clone(),
                        &mut stopped,
                    )
                    .await;
                    match ran {
                        setup::Ran::Finished(status) => status,
                        setup::Ran::Stopped => {
                            SetupStatus::running(run_started, true).interrupted()
                        }
                    }
                }
            };
            runner.record_setup(&agent, &cwd, &status).await;
            finished.send_replace(true);
        }));
        reply(SetupRetryOutcome::Started, Some(started_at), None)
    }

    /// Record a finished setup with the checkout, show it to the agent and
    /// journal `setupFinished`.
    async fn record_setup(&self, agent: &Agent, cwd: &Path, status: &SetupStatus) {
        setup::write_status(cwd, status);
        agent.setup_view.show(status);
        if let Some(state) = status.finished_state() {
            self.append(agent_entry(
                agent,
                JournalBody::SetupFinished {
                    state,
                    exit_code: status.exit_code,
                    error: status.error.clone(),
                    finished_at: status
                        .finished_at
                        .clone()
                        .unwrap_or_else(intent_core::now_iso),
                },
            ))
            .await;
        }
    }

    /// A new link to head is up: resend the kept output of every setup
    /// still under way, from `seq` 0.
    pub(super) fn resend_setup_output(&self, link: &intent_transport::node_link::NodeLink) {
        let outputs: Vec<Arc<SetupOutput>> = lock(&self.inner.state)
            .agents
            .values()
            .filter_map(|agent| {
                lock(&agent.setup_output)
                    .clone()
                    .or_else(|| agent.setup_view.retry_output())
            })
            .collect();
        for output in outputs {
            output.resend(link);
        }
    }

    fn start(
        &self,
        agent: &Agent,
        (launch, profile): (&ProviderLaunch, Option<&ProfileEnv>),
        model: Option<&str>,
        notes: mpsc::UnboundedSender<IncomingNotification>,
        workers: Option<mpsc::UnboundedSender<intent_acp::workers::WorkerFrame>>,
        (cwd, tmp, helper_env): (PathBuf, &Path, Vec<(String, String)>),
    ) -> anyhow::Result<(Child, Arc<Connection>, tokio::task::JoinHandle<()>, PathBuf)> {
        let (requests_tx, mut requests) = mpsc::unbounded_channel::<IncomingRequest>();
        let hooks = ConnectionHooks {
            requests: Some(requests_tx),
            notifications: Some(notes),
            workers,
            agent_id: Some(agent.id.0.clone()),
            ..ConnectionHooks::default()
        };
        let mut options = SpawnOptions::new(&launch.config);
        options.cwd = Some(&cwd);
        options.provider_binary = launch.binary.as_deref();
        options.npx_fallback_binary = launch.npx_fallback_binary.as_deref();
        options.npx_fallback_package = launch.npx_fallback_package;
        options.model = model;
        options.profile_env = profile;
        if agent.forge_fetch.is_some() {
            options.path_prefix = self
                .inner
                .forge_git
                .as_ref()
                .map(|git| git.helper_dir.as_path());
        }
        options.extra_env.clone_from(&launch.extra_env);
        options.extra_env.extend(remote_launch_env(&launch.config));
        options
            .extra_env
            .insert(RUN_MARKER_ENV.to_owned(), agent.run_marker.clone());
        // The agent's private temp folder lives with its checkout, so it
        // survives relaunches, and beats inherited and profile values like a
        // local launch's.
        for key in intent_core::AGENT_TMP_ENV_KEYS {
            options
                .extra_env
                .insert(key.to_owned(), tmp.to_string_lossy().into_owned());
        }
        // The backend's commit identity, as Intent wiring over inherited
        // values (a profile cannot set these keys); only in this process's
        // environment, never in git config.
        if let Some((name, email)) = agent.git_identity.as_ref().and_then(GitIdentity::usable) {
            for key in intent_git::identity::GIT_IDENTITY_ENV_VARS {
                let value = if key.ends_with("EMAIL") { email } else { name };
                options.extra_env.insert(key.to_owned(), value.to_owned());
            }
        }
        // The backend's GitHub token (nodeProtocol 15) for every agent:
        // Intent wiring, so it beats a profile's value. The lease keeps it
        // masked in every journal while this process may hold it.
        // Its GitLab token (nodeProtocol 24) the same way, with the
        // instance for `glab`.
        let spawned_with = self.inner.head.forge().spawn();
        if let Some(spawned) = &spawned_with {
            if let Some(token) = &spawned.github {
                options
                    .extra_env
                    .insert(GH_TOKEN_ENV.to_owned(), token.as_str().to_owned());
            }
            // Always with its instance, gitlab.com too: an inherited
            // `GITLAB_HOST` for another instance must not get this token.
            if let Some((root, token)) = &spawned.gitlab {
                options
                    .extra_env
                    .insert(GITLAB_TOKEN_ENV.to_owned(), token.as_str().to_owned());
                options
                    .extra_env
                    .insert(GITLAB_HOST_ENV.to_owned(), format!("https://{root}"));
            }
        }
        *lock(&agent.forge_lease) = spawned_with.map(|spawned| spawned.lease);
        // A top-level agent's git asks the machine for the live token
        // (nodeProtocol 15); only its own process gets the helper.
        options.extra_env.extend(helper_env);
        let spawned = intent_acp::spawn_provider(&options, hooks)?;
        let (child, connection, npx_launch_dir, agent_tmp_dir) = spawned.into_parts();
        // An npx launch runs from its launch directory; keep it until the
        // agent is gone.
        *lock(&agent.npx_launch_dir) = npx_launch_dir;
        // Remote agents set no `agent_tmp_root`: their folder is the
        // checkout's, so no launch folder was created.
        debug_assert!(agent_tmp_dir.is_none());
        drop(agent_tmp_dir);
        let connection = Arc::new(connection);
        let handler = ClientRequestHandler::new(
            agent.workspace_id.clone(),
            agent.id.clone(),
            agent.id.0.clone(),
            FileService::new(&cwd),
            Arc::new(PermissionRegistry::new()),
            self.inner.launch.policy(),
            Arc::new(NodeSink),
        )
        .with_auto_allow_once(launch.config.auto_allow_once)
        .with_allow_always_scopes(launch.config.allow_always_scopes);
        let serving = connection.clone();
        // caller-binding: allow — serves the provider's file and permission callbacks locally; the node has no service layer
        let serve = tokio::spawn(async move {
            while let Some(request) = requests.recv().await {
                if handler.serve(&serving, request).await.is_err() {
                    break;
                }
            }
        });
        Ok((child, connection, serve, cwd))
    }

    /// Supervise one start of the provider, then clean up after it: its
    /// process tree, and whatever it left behind.
    #[expect(
        clippy::too_many_arguments,
        reason = "private step of run_agent over its locals"
    )]
    async fn attempt(
        &self,
        agent: &Agent,
        launch: (&ProviderLaunch, Duration),
        (connection, mut child): (&Arc<Connection>, Child),
        stop: &mut oneshot::Receiver<()>,
        ready: &watch::Sender<Option<Arc<Ready>>>,
        (cwd, mcp): (&std::path::Path, Vec<intent_acp::session::McpServer>),
        timing: (tokio::time::Instant, u8),
        workers_rx: Option<mpsc::UnboundedReceiver<intent_acp::workers::WorkerFrame>>,
    ) -> Outcome {
        // Read before waiting: a reaped child no longer reports it, and its
        // process group can outlive it.
        let pid = child.id();
        *lock(&agent.root_pid) = pid;
        let tracker = pid.map(|pid| {
            let descendants = agent.descendants.clone();
            // caller-binding: allow — node-local process snapshot; the node has no service layer
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(TRACK_INTERVAL);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tick.tick().await;
                    let scan = descendants.begin();
                    let found = intent_acp::descendant_pids(pid).await;
                    descendants.publish(scan, found);
                }
            })
        });
        let outcome = self
            .supervise(
                agent,
                launch,
                connection,
                &mut child,
                stop,
                ready,
                (cwd, mcp),
                (pid, &agent.descendants),
                timing,
                workers_rx,
            )
            .await;
        if let Some(tracker) = tracker {
            tracker.abort();
        }
        // Whatever the provider left behind goes too, also when it exited by
        // itself: its process group, the helpers last seen as its
        // descendants (and theirs), and on Linux every process still
        // carrying this run's marker.
        let kill_started = tokio::time::Instant::now();
        let bounds = *lock(&self.inner.stop_bounds);
        let mut known = agent.descendants.pids();
        known.extend(marked_processes_within(&agent.run_marker, bounds.marked_scan).await);
        kill_tree_with(child, pid, &known, bounds.term_grace, bounds.kill_wait).await;
        lock(&agent.stop_phases).kill_tree_ms = elapsed_ms(kill_started);
        *lock(&agent.root_pid) = None;
        outcome
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "private step of run_agent over its locals"
    )]
    async fn supervise(
        &self,
        agent: &Agent,
        (launch, initialize_timeout): (&ProviderLaunch, Duration),
        connection: &Arc<Connection>,
        child: &mut Child,
        stop: &mut oneshot::Receiver<()>,
        ready: &watch::Sender<Option<Arc<Ready>>>,
        (cwd, mcp): (&std::path::Path, Vec<intent_acp::session::McpServer>),
        (pid, descendants): (Option<u32>, &Descendants),
        (launch_started, attempt_num): (tokio::time::Instant, u8),
        workers_rx: Option<mpsc::UnboundedReceiver<intent_acp::workers::WorkerFrame>>,
    ) -> Outcome {
        let forward_workers = workers_rx.is_some();
        let request_workers = forward_workers && launch.config.requests_agent_workers;
        // The agent's workspace MCP server and its proxied user servers ride
        // `session/new`, which every ACP agent accepts stdio servers on.
        // After a disk resume the provider's transcript is still on the
        // disk: load the session the agent last ran with, so the
        // conversation carries over (intent-hq/intent#9236).
        let recorded = agent
            .load_recorded
            .swap(false, std::sync::atomic::Ordering::SeqCst)
            .then(|| self.inner.checkouts.provider_session(&agent.id))
            .flatten()
            .filter(|recorded| {
                recorded.provider == agent.provider && recorded.model == agent.model
            });
        let setup = async {
            let init_started = tokio::time::Instant::now();
            tracing::info!(
                agent = %agent.id,
                provider = %agent.provider,
                attempt = attempt_num,
                pid,
                timeout_ms = duration_ms(initialize_timeout),
                elapsed_ms = elapsed_ms(launch_started),
                "node: agent start step initialize sent"
            );
            let handshake = match intent_acp::handshake_within_with_workers(
                connection,
                &launch.config,
                request_workers,
                initialize_timeout,
            )
            .await
            {
                Ok(handshake) => {
                    tracing::info!(
                        agent = %agent.id,
                        provider = %agent.provider,
                        attempt = attempt_num,
                        pid,
                        elapsed_ms = elapsed_ms(launch_started),
                        step_ms = elapsed_ms(init_started),
                        "node: agent start step initialize answered"
                    );
                    handshake
                }
                Err(error) => {
                    let stderr = redacted_recent_stderr(connection, &agent.redactor);
                    let timed_out = matches!(&error, intent_acp::AcpError::Timeout(_));
                    let error_summary = intent_git::redact::redact_credentials(
                        &agent.redactor.text(error.to_string()),
                    );
                    tracing::warn!(
                        agent = %agent.id,
                        provider = %agent.provider,
                        attempt = attempt_num,
                        pid,
                        timed_out,
                        error = %error_summary,
                        elapsed_ms = elapsed_ms(launch_started),
                        step_ms = elapsed_ms(init_started),
                        stderr_lines = stderr.len(),
                        stderr = ?stderr,
                        "node: agent start step handshake failed"
                    );
                    return Err(error);
                }
            };
            let steer_method = intent_acp::steering::method_for(
                intent_providers::base_provider_id(launch.config.id),
                handshake.initialize.meta.as_ref(),
            );
            let adapter_info = serde_json::to_value(&handshake.initialize.agent_info).ok();
            let adapter_name = adapter_info
                .as_ref()
                .and_then(|v| v.get("name"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            let adapter_version = adapter_info
                .as_ref()
                .and_then(|v| v.get("version"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            let session_started = tokio::time::Instant::now();
            if let Some(recorded) = recorded
                .filter(|_| intent_acp::session::supports_load_session(&handshake.initialize))
            {
                match load_recorded(agent, connection, cwd, mcp.clone(), &recorded.session_id).await
                {
                    Ok(options) => {
                        tracing::info!(
                            agent = %agent.id,
                            provider = %agent.provider,
                            attempt = attempt_num,
                            pid,
                            elapsed_ms = elapsed_ms(launch_started),
                            step_ms = elapsed_ms(session_started),
                            "node: agent start step session/load done"
                        );
                        return Ok((
                            recorded.session_id,
                            options,
                            Some(recorded.effort_default),
                            (adapter_name, adapter_version),
                            steer_method,
                        ));
                    }
                    Err(error) => {
                        tracing::warn!(agent = %agent.id, %error, "node: could not load the agent's provider session; starting a new one");
                    }
                }
            }
            let session_new_started = tokio::time::Instant::now();
            let session = intent_acp::session::new_session(
                connection,
                cwd,
                mcp,
                agent.session_meta.new.clone(),
            )
            .await?;
            tracing::info!(
                agent = %agent.id,
                provider = %agent.provider,
                attempt = attempt_num,
                pid,
                elapsed_ms = elapsed_ms(launch_started),
                step_ms = elapsed_ms(session_new_started),
                "node: agent start step session/new done"
            );
            let options = session
                .config_options
                .map(|options| serde_json::json!(options));
            Ok::<_, intent_acp::AcpError>((
                session.session_id.to_string(),
                options,
                None,
                (adapter_name, adapter_version),
                steer_method,
            ))
        };
        // `loaded` holds a loaded session's recorded default effort.
        let (session, options, loaded, (adapter_name, adapter_version), steer_method) = tokio::select! {
            result = setup => match result {
                Ok(opened) => opened,
                Err(error) => {
                    agent.note_auth_failure(&error);
                    if intent_services::provider_auth::is_auth_required(&error) {
                        // Only a Default can run on the machine's own sign-in
                        // instead; other providers keep the plain start code.
                        if let Some((provider, _)) = agent
                            .default_account
                            .as_ref()
                            .filter(|(p, _)| signs_in_on_the_machine(p))
                        {
                            return Outcome::SignedOut(provider.clone());
                        }
                        return Outcome::StartFailed(error.to_string(), false);
                    }
                    // A provider that exits at start often closes its output
                    // before its exit is seen: it exited, not failed setup.
                    if let Ok(status) = tokio::time::timeout(EXIT_SETTLE, child.wait()).await {
                        let code = status.ok().and_then(|s| s.code());
                        return Outcome::ExitedAtStart(code, Some(error.to_string()));
                    }
                    let timed_out = matches!(&error, intent_acp::AcpError::Timeout(method) if method == "initialize");
                    return Outcome::StartFailed(error.to_string(), timed_out);
                }
            },
            status = child.wait() => {
                let code = status.ok().and_then(|s| s.code());
                let stderr = redacted_recent_stderr(connection, &agent.redactor);
                tracing::warn!(
                    agent = %agent.id,
                    provider = %agent.provider,
                    attempt = attempt_num,
                    pid,
                    exit_code = ?code,
                    elapsed_ms = elapsed_ms(launch_started),
                    stderr_lines = stderr.len(),
                    stderr = ?stderr,
                    "node: provider exited during agent start"
                );
                return Outcome::ExitedAtStart(code, None);
            }
            _ = &mut *stop => return Outcome::Stopped,
        };
        // A provider without a CLI model flag takes the model on its session,
        // then the effort, as a local spawn's does (intent-hq/intent#10197).
        let applied = async {
            let response = intent_services::apply_session_model(
                connection,
                &launch.config,
                &session,
                agent.model.as_deref(),
                options.as_ref(),
            )
            .await?;
            let effort = intent_services::AgentManager::session_model_effort(
                &launch.config,
                agent.model.as_deref(),
                agent.reasoning_effort.as_deref(),
            );
            let baseline = match &loaded {
                None => intent_services::EffortBaseline::Opening,
                Some(recorded) => intent_services::EffortBaseline::Recorded(recorded.as_deref()),
            };
            Ok::<_, intent_core::Error>(
                intent_services::apply_session_effort(
                    connection,
                    &session,
                    options.as_ref(),
                    response.as_ref(),
                    effort.as_deref(),
                    baseline,
                )
                .await,
            )
        };
        let effort_default = tokio::select! {
            result = applied => match result {
                Ok(default) => default,
                Err(error) => return Outcome::StartFailed(error.to_string(), false),
            },
            status = child.wait() => {
                let code = status.ok().and_then(|s| s.code());
                let stderr = redacted_recent_stderr(connection, &agent.redactor);
                tracing::warn!(
                    agent = %agent.id,
                    provider = %agent.provider,
                    attempt = attempt_num,
                    pid,
                    exit_code = ?code,
                    elapsed_ms = elapsed_ms(launch_started),
                    stderr_lines = stderr.len(),
                    stderr = ?stderr,
                    "node: provider exited during agent start"
                );
                return Outcome::ExitedAtStart(code, None);
            }
            _ = &mut *stop => return Outcome::Stopped,
        };
        // Record what the provider started during setup before any prompt
        // can make it exit: once it has exited, helpers in their own process
        // groups are no longer its descendants.
        if let Some(pid) = pid {
            let scan = descendants.begin();
            let found = intent_acp::descendant_pids(pid).await;
            descendants.publish(scan, found);
        }
        let _ = agent.marks.send(Mark::Started {
            base_commit: agent.base_commit.clone(),
        });
        let _worker_guard = workers_rx.map(|mut rx| {
            let generation = intent_core::node_link::LinkId::new_v4().to_string();
            let fence = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let info = WorkerSessionInfo {
                connection_generation: generation.clone(),
                acp_session_id: session.clone(),
                adapter_name,
                adapter_version,
                negotiated: request_workers,
            };
            {
                let mut state = lock(&agent.workers);
                state.begin(
                    agent.provider.clone(),
                    info.clone(),
                    Arc::downgrade(connection),
                    fence,
                );
                let _ = agent.marks.send(Mark::WorkerSession {
                    connection_generation: info.connection_generation,
                    acp_session_id: info.acp_session_id,
                    adapter_name: info.adapter_name,
                    adapter_version: info.adapter_version,
                    negotiated: info.negotiated,
                });
            }
            let workers = agent.workers.clone();
            let marks = agent.marks.clone();
            // caller-binding: allow — forwards diverted ACP worker frames to this agent's journal
            let pump = tokio::spawn(async move {
                while let Some(frame) = rx.recv().await {
                    let mut state = lock(&workers);
                    state.note_frame(&frame);
                    let _ = marks.send(Mark::WorkerEvent {
                        connection_generation: generation.clone(),
                        session_id: frame.session_id,
                        update: frame.update,
                        received_at_ms: frame.received_at_ms,
                    });
                }
                lock(&workers).clear();
            });
            WorkerSessionGuard {
                workers: agent.workers.clone(),
                pump: Some(pump),
            }
        });
        let recorded = ProviderSession {
            session_id: session.clone(),
            provider: agent.provider.clone(),
            model: agent.model.clone(),
            effort_default,
        };
        if let Err(error) = self
            .inner
            .checkouts
            .record_provider_session(&agent.id, &recorded)
        {
            tracing::warn!(agent = %agent.id, error = %format!("{error:#}"), "node: could not record the agent's provider session");
        }
        ready.send_replace(Some(Arc::new(Ready {
            connection: connection.clone(),
            session_id: session,
            steer_method,
        })));
        // After `ready`, so a steer the backend sends on this report finds
        // the session.
        if self.inner.head.last_protocol() >= STEERING_PROTOCOL {
            let _ = agent.marks.send(Mark::Steering {
                supported: steer_method.is_some(),
            });
        }
        tokio::select! {
            status = child.wait() => Outcome::Exited(status.ok().and_then(|s| s.code())),
            _ = &mut *stop => Outcome::Stopped,
        }
    }

    /// The overlay a launch's profile runs with on this node: parsed
    /// strictly, then each account directory's leading `~` expanded against
    /// the node's home and required to exist. The error never renders a
    /// value.
    fn node_profile(&self, wire: &Value) -> Result<ProfileEnv, String> {
        let profile = ProfileEnv::from_node_wire(wire).ok_or_else(|| {
            "the selected provider profile's environment could not be read; no other account was used"
                .to_owned()
        })?;
        profile
            .for_node(self.inner.home.as_deref())
            .map(|profile| profile.with_api_key_home(self.inner.home.as_deref()))
            .map_err(|missing| missing.to_string())
    }

    /// Run a turn. Its output streams as notifications; its end (or why it
    /// could not run) is journaled as a turn end, a refusal before this
    /// returns.
    pub(super) async fn prompt(&self, agent_id: &AgentId, turn_id: String, prompt: Vec<Value>) {
        if let Some(entry) = self.begin_prompt(agent_id, turn_id, prompt, None, true) {
            self.append(entry).await;
        }
    }

    /// Start a turn, or return a terminal `TurnEnded` entry (refusal or
    /// cancellation) to journal.
    ///
    /// When `waiter` is `Some((expected_agent, accepted))`, this is a retry
    /// after waiting for a cancelled turn to settle: if the agent was
    /// replaced or another cancel arrived (`cancels != accepted`), it never
    /// steals `busy`.
    fn begin_prompt(
        &self,
        agent_id: &AgentId,
        turn_id: String,
        prompt: Vec<Value>,
        waiter: Option<(&Arc<Agent>, u64)>,
        wait_for_cancel: bool,
    ) -> Option<JournalEntry> {
        let (agent, workspace) = {
            let state = lock(&self.inner.state);
            (
                state.agents.get(agent_id).cloned(),
                state.workspaces.get(agent_id).cloned(),
            )
        };
        let refuse = |workspace_id: WorkspaceId, code: &str, detail: &str| JournalEntry {
            owner: agent_id.clone().into(),
            workspace_id,
            turn_id: Some(turn_id.clone()),
            recorded_at: intent_core::now_iso(),
            body: JournalBody::TurnEnded {
                stop_reason: "refusal".into(),
                error: Some(format!("{code}: {detail}")),
                usage: None,
                meta: None,
            },
        };
        let cancelled_entry = |workspace_id: WorkspaceId| JournalEntry {
            owner: agent_id.clone().into(),
            workspace_id,
            turn_id: Some(turn_id.clone()),
            recorded_at: intent_core::now_iso(),
            body: JournalBody::TurnEnded {
                stop_reason: "cancelled".into(),
                error: None,
                usage: None,
                meta: None,
            },
        };
        let Some(agent) = agent.filter(|current| {
            waiter.is_none_or(|(expected_agent, _)| Arc::ptr_eq(current, expected_agent))
        }) else {
            if let Some((expected_agent, expected_cancels)) = waiter {
                if expected_agent.turn.borrow().cancels != expected_cancels {
                    return Some(cancelled_entry(expected_agent.workspace_id.clone()));
                }
            }
            if workspace.is_none() {
                tracing::warn!(agent = %agent_id, "node: prompt for an unknown agent");
            }
            let detail = waiter
                .and_then(|(expected, _)| lock(&expected.exit_detail).clone())
                .or_else(|| lock(&self.inner.state).exit_details.get(agent_id).cloned())
                .unwrap_or_else(|| exit_detail(None, None));
            return workspace.map(|workspace| refuse(workspace, codes::NOT_RUNNING, &detail));
        };
        self.touch_agent_activity(agent.checkout_owner(), false);
        if let Some(home) = &agent.home {
            self.touch_home_activity(&home.home_id, false);
        }
        let expected_cancels = waiter.map(|(_, accepted)| accepted);
        let mut outcome = TurnClaim::Busy;
        agent.turn.send_if_modified(|state| {
            if let Some(expected) = expected_cancels {
                if state.cancels != expected {
                    outcome = TurnClaim::Cancelled;
                    return false;
                }
            }
            if !state.busy {
                state.busy = true;
                state.cancelled = false;
                outcome = TurnClaim::Claimed {
                    accepted: state.cancels,
                };
                true
            } else if wait_for_cancel && state.cancelled {
                outcome = TurnClaim::WaitForCancel {
                    accepted: state.cancels,
                };
                false
            } else {
                outcome = TurnClaim::Busy;
                false
            }
        });
        let accepted = match outcome {
            TurnClaim::Claimed { accepted } => accepted,
            TurnClaim::Cancelled => return Some(cancelled_entry(agent.workspace_id.clone())),
            TurnClaim::Busy => {
                return Some(refuse(
                    agent.workspace_id.clone(),
                    codes::BUSY,
                    "a turn is already running",
                ));
            }
            TurnClaim::WaitForCancel { accepted } => {
                // An interrupt: the cancelled turn is still ending.
                let runner = self.clone();
                let agent_id = agent_id.clone();
                let mut turn = agent.turn.subscribe();
                // caller-binding: allow — node-local wait for a cancelled ACP turn to end
                tokio::spawn(async move {
                    let _ = tokio::time::timeout(
                        CANCEL_SETTLE,
                        turn.wait_for(|state| !state.busy || state.cancels != accepted),
                    )
                    .await;
                    if let Some(entry) = runner.begin_prompt(
                        &agent_id,
                        turn_id,
                        prompt,
                        Some((&agent, accepted)),
                        false,
                    ) {
                        runner.append(entry).await;
                    }
                });
                return None;
            }
        };
        let turn_seq = {
            let mut state = lock(&agent.turn_push);
            state.turn_seq += 1;
            state.turn_seq
        };
        let runner = self.clone();
        // caller-binding: allow — node-local ACP turn; the node has no service layer
        tokio::spawn(async move {
            let TurnFinish {
                stop_reason,
                error,
                usage,
                meta,
            } = run_turn(&agent, &turn_id, prompt, accepted).await;
            let _guard = TurnPushGuard::enter(&agent, turn_seq);
            // When node daemon shutdown interrupted this turn, suppress the
            // error TurnEnded so run_agent's final WIP push and Exited
            // (`node-shutting-down`) record end the turn on head instead.
            if !(error.is_some()
                && agent
                    .shutdown_stop
                    .load(std::sync::atomic::Ordering::SeqCst))
            {
                let _ = agent.marks.send(Mark::TurnEnded {
                    turn_id,
                    stop_reason,
                    error,
                    usage,
                    meta,
                });
            }
            agent.turn.send_modify(|state| {
                state.busy = false;
                state.cancelled = false;
            });
            // The agent is idle: send its work back.
            runner.push_wip(&agent, Push::TurnEnd(turn_seq)).await;
        });
        None
    }

    /// Discover the agent's skills on this machine for its first prompt and,
    /// when the backend's last link negotiated protocol 12, journal them
    /// before it starts.
    async fn find_skills(&self, agent: &Agent, cwd: &std::path::Path) {
        let found = skills::discover(Some(cwd.to_path_buf()), self.inner.home.clone()).await;
        *lock(&agent.skills_catalog) = skills::catalog_block(&found);
        let reports = self.inner.head.last_protocol() >= SKILLS_PROTOCOL;
        if reports {
            self.append(agent_entry(agent, JournalBody::Skills { skills: found }))
                .await;
        }
    }

    /// Whether a plain-stop or natural-exit push can be skipped without
    /// blocking `Exited` / `StopAck` (home-sharing agents rely on `watch_home`;
    /// non-home agents skip when `Push::TurnEnd` already covers the latest
    /// turn). When skipping for an in-flight `Push::TurnEnd`, transfers
    /// shutdown ownership to that task so daemon shutdown still drains a
    /// bounded final backup.
    fn skip_plain_exit_push(&self, agent: &Agent, final_stop: bool, closing: bool) -> bool {
        if final_stop || closing {
            return false;
        }
        if let Some(home) = &agent.home {
            if self.request_home_backup(home) {
                return true;
            }
            // If the home was already closed by `home_stop` (not daemon
            // shutdown), `home_stop` owns its final push.
            return !lock(&self.inner.state).closing;
        }
        let mut state = lock(&agent.turn_push);
        if state.turn_seq == 0 {
            return false;
        }
        if state.pushed_seq >= state.turn_seq {
            return true;
        }
        let Some(mut done) = state
            .in_flight
            .iter()
            .find(|(seq, _)| *seq >= state.turn_seq)
            .map(|(_, rx)| rx.clone())
        else {
            return false;
        };
        state.exit_deferred_seq = Some(state.turn_seq);
        drop(state);
        // caller-binding: allow — shutdown drain waiter for a deferred plain-stop exit push
        let waiter = tokio::spawn(async move {
            let _ = done.wait_for(|finished| *finished).await;
        });
        let mut pumps = lock(&self.inner.pumps);
        pumps.retain(|pump| !pump.is_finished());
        pumps.push(waiter);
        true
    }

    /// Acquire `agent.wip`, bounding a plain exit push to `plain_deadline` and
    /// yielding to daemon shutdown. Returns `None` when the push is skipped.
    async fn acquire_wip_lock<'a>(
        &self,
        agent: &'a Agent,
        kind: Push,
        plain_deadline: Option<tokio::time::Instant>,
        shutting_down: &mut watch::Receiver<bool>,
    ) -> Option<(tokio::sync::MutexGuard<'a, ()>, bool)> {
        match kind {
            Push::Exit if plain_deadline.is_none() => Some((agent.wip.lock().await, false)),
            Push::Exit => {
                if let Ok(guard) = agent.wip.try_lock() {
                    return Some((guard, false));
                }
                let deadline = plain_deadline?;
                let raced = tokio::select! {
                    acquired = tokio::time::timeout_at(deadline, agent.wip.lock()) => Some(acquired),
                    Ok(_) = shutting_down.wait_for(|closing| *closing) => None,
                };
                match raced {
                    Some(Ok(guard)) => Some((guard, true)),
                    Some(Err(_)) => {
                        tracing::warn!(agent = %agent.id, "node: plain exit WIP push skipped: an earlier push is still in flight");
                        None
                    }
                    None => Some((agent.wip.lock().await, false)),
                }
            }
            Push::TurnEnd(seq) => {
                let raced = tokio::select! {
                    serial = agent.wip.lock() => Some(serial),
                    Ok(_) = shutting_down.wait_for(|closing| *closing) => None,
                };
                match raced {
                    Some(serial) => Some((serial, false)),
                    None if lock(&agent.turn_push).claim_deferred_exit(seq) => {
                        Some((agent.wip.lock().await, false))
                    }
                    None => None,
                }
            }
        }
    }

    /// Push the agent's work to head, if its checkout was prepared. Failures
    /// are logged: the next push sends the same refs again.
    async fn push_wip(&self, agent: &Agent, kind: Push) {
        let Some(worktree) = lock(&agent.worktree).clone() else {
            return;
        };
        let final_stop = agent.final_stop.load(std::sync::atomic::Ordering::SeqCst);
        let closing = lock(&self.inner.state).closing;
        if closing && agent.home.is_some() && !final_stop {
            // Machine shutdown drains open home backups after agents exit.
            return;
        }
        if let Push::TurnEnd(seq) = kind {
            if closing && !lock(&agent.turn_push).claim_deferred_exit(seq) {
                return;
            }
        }
        if kind == Push::Exit && self.skip_plain_exit_push(agent, final_stop, closing) {
            return;
        }
        let plain_exit_push = lock(&self.inner.stop_bounds).plain_exit_push;
        // Once the daemon is stopping, only the agent's exit push runs: a
        // turn-end push, queued or under way, gives way to it, and the exit
        // push sends everything it would have within the shutdown budget.
        let mut shutting_down = self.inner.closing_signal.subscribe();
        let plain_deadline = (kind == Push::Exit && !final_stop && !closing)
            .then(|| tokio::time::Instant::now() + plain_exit_push);
        let Some((_serial, waited_for_lock)) = self
            .acquire_wip_lock(agent, kind, plain_deadline, &mut shutting_down)
            .await
        else {
            return;
        };
        let final_stop = agent.final_stop.load(std::sync::atomic::Ordering::SeqCst);
        let closing = lock(&self.inner.state).closing;
        let deferred_exit = match kind {
            Push::TurnEnd(seq) if closing => lock(&agent.turn_push).claim_deferred_exit(seq),
            _ => false,
        };
        if closing && matches!(kind, Push::TurnEnd(_)) && !deferred_exit {
            return;
        }
        if let Push::TurnEnd(seq) = kind {
            if lock(&agent.turn_push).pushed_seq >= seq {
                return;
            }
        }
        if kind == Push::Exit && self.skip_plain_exit_push(agent, final_stop, closing) {
            return;
        }
        let owner = agent.checkout_owner();
        let worktree = &worktree;
        let push = |timeout: Duration| async move {
            if let Some(home) = &agent.home {
                return self.push_home_for(home, timeout).await;
            }
            self.inner
                .checkouts
                .push_wip(owner, &agent.workspace_id, worktree, timeout)
                .await
        };
        let pushed = if (kind == Push::Exit && (final_stop || closing)) || deferred_exit {
            // The agent's last push here, bounded like a final stop's.
            push(FINAL_PUSH_TIMEOUT).await
        } else {
            // Any other push gives way to shutdown: a turn-end push (up to
            // `WIP_PUSH_TIMEOUT`), a plain exit push (up to
            // `PLAIN_EXIT_PUSH_TIMEOUT`), or a turn's end during a final stop's
            // script stop, would hold the lock past the shutdown budget.
            // Head's ref update is atomic: its refs are left old or whole.
            let timeout = match kind {
                Push::Exit if waited_for_lock => {
                    let left = plain_deadline.map_or(plain_exit_push, |deadline| {
                        deadline.saturating_duration_since(tokio::time::Instant::now())
                    });
                    if left.is_zero() {
                        tracing::warn!(agent = %agent.id, "node: plain exit WIP push skipped: budget exhausted waiting for an earlier push");
                        return;
                    }
                    left
                }
                Push::Exit => plain_exit_push,
                Push::TurnEnd(_) if final_stop => FINAL_PUSH_TIMEOUT,
                Push::TurnEnd(_) => WIP_PUSH_TIMEOUT,
            };
            let bounded_push = async {
                if let Some(deadline) = plain_deadline {
                    match tokio::time::timeout_at(deadline, push(timeout)).await {
                        Ok(result) => result,
                        Err(_) => Err(anyhow::anyhow!(
                            "plain exit WIP push exceeded {}ms bound",
                            duration_ms(plain_exit_push)
                        )),
                    }
                } else {
                    push(timeout).await
                }
            };
            let raced = tokio::select! {
                pushed = bounded_push => Some(pushed),
                Ok(_) = shutting_down.wait_for(|closing| *closing) => None,
            };
            match (raced, kind) {
                (Some(Ok(())), _) => Ok(()),
                (Some(Err(error)), Push::TurnEnd(seq))
                    if lock(&agent.turn_push).claim_deferred_exit(seq) =>
                {
                    // A plain stop delegated this agent's exit backup to this
                    // turn-end push. Retry once with the plain-exit bound (or
                    // final bound if daemon shutdown starts) without delaying
                    // `StopAck`, which has already gone out.
                    tracing::warn!(
                        agent = %agent.id,
                        error = %format!("{error:#}"),
                        "node: WIP push failed; retrying deferred exit backup"
                    );
                    if lock(&self.inner.state).closing {
                        push(FINAL_PUSH_TIMEOUT).await
                    } else {
                        let retry = tokio::select! {
                            pushed = push(PLAIN_EXIT_PUSH_TIMEOUT) => Some(pushed),
                            Ok(_) = shutting_down.wait_for(|closing| *closing) => None,
                        };
                        match retry {
                            Some(pushed) => pushed,
                            None => push(FINAL_PUSH_TIMEOUT).await,
                        }
                    }
                }
                (Some(pushed), _) => pushed,
                // An exit push is the last one: send it again, bounded.
                (None, Push::Exit) => push(FINAL_PUSH_TIMEOUT).await,
                (None, Push::TurnEnd(seq)) => {
                    if lock(&agent.turn_push).claim_deferred_exit(seq) {
                        push(FINAL_PUSH_TIMEOUT).await
                    } else {
                        return;
                    }
                }
            }
        };
        if let Err(error) = &pushed {
            tracing::warn!(agent = %agent.id, error = %format!("{error:#}"), "node: WIP push failed");
        } else {
            let mut state = lock(&agent.turn_push);
            match kind {
                Push::TurnEnd(seq) => state.pushed_seq = state.pushed_seq.max(seq),
                Push::Exit => state.pushed_seq = state.pushed_seq.max(state.turn_seq),
            }
        }
        if final_stop {
            *lock(&agent.final_push) = Some(if pushed.is_ok() {
                FinalPush::Pushed
            } else {
                FinalPush::Failed
            });
        }
    }

    /// End `agent_id` for good (a final stop, nodeProtocol 9): end its
    /// script runs, then stop it as [`Self::stop`] does, its exit push
    /// bounded by [`FINAL_PUSH_TIMEOUT`] (an agent that is not running is
    /// pushed then, when this machine knows its workspace), then remove its
    /// checkout. Resolves with the acknowledgement's outcome and push report,
    /// or `None` when the stop may not be acknowledged (its exit record was
    /// not journaled, or the checkout could not be removed): the backend
    /// resends it.
    ///
    /// The cleanup runs once per agent at a time: a repeat delivered while
    /// it runs (the backend resends until acknowledged) joins it and gets
    /// the same answer, and it runs to the end even if no caller waits.
    pub(super) fn final_stop(
        &self,
        agent_id: &AgentId,
    ) -> BoxFuture<'static, Option<(StopOutcome, FinalPush)>> {
        let mut done = {
            let mut state = lock(&self.inner.state);
            if let Some(running) = state.finalizing.get(agent_id) {
                running.clone()
            } else {
                let (finished, done) = watch::channel(None);
                state.finalizing.insert(agent_id.clone(), done.clone());
                let agent = state.agents.get(agent_id).cloned();
                drop(state);
                if let Some(agent) = &agent {
                    agent
                        .final_stop
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                }
                // The agent ends for good: its secrets go first, and any put or
                // scriptStart still on its way is refused immediately.
                self.end_secrets(agent_id);
                let runner = self.clone();
                let agent_id = agent_id.clone();
                // caller-binding: allow — node-local final-stop cleanup that every repeat joins
                tokio::spawn(async move {
                    // Ends the cleanup however the task ends (a panic or a
                    // cancel included): no entry is left for launches to
                    // wait on or later stops to join.
                    let mut guard = FinalizingGuard {
                        runner: runner.clone(),
                        agent_id: agent_id.clone(),
                        finished,
                        result: None,
                    };
                    // The agent's script runs end first, so nothing still
                    // writes to its checkout while it is pushed and removed.
                    if !runner.inner.scripts.stop_agent(&agent_id).await {
                        // A script that is still not reaped may still write
                        // to the checkout: stop the provider, but neither
                        // push nor remove, and do not acknowledge, so the
                        // backend resends the stop.
                        tracing::warn!(agent = %agent_id, "node: final stop not acknowledged: a script of the agent was not reaped");
                        drop(runner.stop(&agent_id));
                        return;
                    }
                    // The agents working in this checkout stop before it
                    // is pushed and removed (nodeProtocol 13).
                    if !runner.stop_sharers(&agent_id).await {
                        tracing::warn!(agent = %agent_id, "node: final stop not acknowledged: an agent sharing the checkout did not stop");
                        drop(runner.stop(&agent_id));
                        return;
                    }
                    let wait = runner.stop(&agent_id);
                    guard.result = runner.finish_final_stop(agent, &agent_id, wait).await;
                });
                done
            }
        };
        Box::pin(async move {
            match done.wait_for(Option::is_some).await {
                Ok(result) => (*result).flatten(),
                Err(_) => None,
            }
        })
    }

    async fn finish_final_stop(
        &self,
        agent: Option<Arc<Agent>>,
        agent_id: &AgentId,
        wait: StopWait,
    ) -> Option<(StopOutcome, FinalPush)> {
        let outcome = wait.wait().await?;
        let exit_push = agent.and_then(|agent| *lock(&agent.final_push));
        let push = match exit_push {
            Some(push) => push,
            None => self.push_final(agent_id).await,
        };
        // No requested push (`pushWip`) reads the checkout while it goes.
        self.inner
            .terminals
            .kill_owner(
                &TermOwner::Agent(agent_id.clone()),
                homes::STOP_TERMINALS_WAIT,
            )
            .await;
        let serial = self.push_lock(agent_id);
        let _serial = serial.lock().await;
        if let Err(error) = self.inner.checkouts.remove(agent_id).await {
            tracing::warn!(agent = %agent_id, error = %format!("{error:#}"), "node: could not remove a stopped agent's checkout; not acknowledging");
            return None;
        }
        lock(&self.inner.state).agent_homes.remove(agent_id);
        Some((outcome, push))
    }

    /// The final push of an agent that is not running: `skipped` without a
    /// checkout here, or when this machine does not know its workspace
    /// (it already pushed when it exited).
    async fn push_final(&self, agent_id: &AgentId) -> FinalPush {
        // An agent sharing a checkout pushes it to its owner's refs.
        let owner = lock(&self.inner.state).checkout_owner(agent_id);
        let Some(worktree) = self.inner.checkouts.existing(&owner) else {
            return FinalPush::Skipped;
        };
        let Some(workspace_id) = lock(&self.inner.state).workspaces.get(&owner).cloned() else {
            return FinalPush::Skipped;
        };
        let serial = self.push_lock(&owner);
        let _serial = serial.lock().await;
        match self
            .inner
            .checkouts
            .push_wip(&owner, &workspace_id, &worktree, FINAL_PUSH_TIMEOUT)
            .await
        {
            Ok(()) => FinalPush::Pushed,
            Err(error) => {
                tracing::warn!(agent = %agent_id, error = %format!("{error:#}"), "node: final WIP push failed");
                FinalPush::Failed
            }
        }
    }

    /// The one push lock of `owner`'s checkout.
    fn push_lock(&self, owner: &AgentId) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = lock(&self.inner.push_locks);
        locks.retain(|_, held| held.strong_count() > 0);
        if let Some(held) = locks.get(owner).and_then(std::sync::Weak::upgrade) {
            return held;
        }
        let held = Arc::new(tokio::sync::Mutex::new(()));
        locks.insert(owner.clone(), Arc::downgrade(&held));
        held
    }

    /// The checkout of `owner` a launch with `checkoutOf` works in
    /// (nodeProtocol 13); nothing is fetched or set up.
    fn shared_checkout(&self, agent_id: &AgentId, owner: &AgentId) -> anyhow::Result<Prepared> {
        let removing = {
            let state = lock(&self.inner.state);
            state.sweeping.contains(owner) || state.finalizing.contains_key(owner)
        };
        match self.inner.checkouts.existing(owner) {
            // A checkout still `pending` is a partial one its owner's next
            // launch replaces.
            Some(worktree) if !removing && !setup::is_pending(&worktree) => Ok(Prepared {
                worktree,
                tmp: self.inner.checkouts.agent_tmp(agent_id)?,
                unrestored: Vec::new(),
                fresh: false,
                idle_purged: false,
            }),
            _ => Err(anyhow::anyhow!(
                "the checkout of agent {owner} is not on this machine"
            )),
        }
    }

    /// Stop every agent working in `owner`'s checkout, their script runs
    /// first (a stopped sharer's too), and wait until each one's exit is
    /// journaled. `false` when one could not be confirmed stopped.
    async fn stop_sharers(&self, owner: &AgentId) -> bool {
        let (sharers, live) = {
            let state = lock(&self.inner.state);
            (state.sharers(owner), state.live_sharers(owner))
        };
        let mut stopped = true;
        for sharer in &sharers {
            if !self.inner.scripts.stop_agent(sharer).await {
                stopped = false;
            }
        }
        for sharer in live {
            stopped &= self.stop(&sharer).wait().await.is_some();
        }
        stopped
    }

    /// [`Self::push_now`] for `agent_id`'s `ws.git.commit` and
    /// `ws.agent.reportToParent`: `true` once head has the checkout. The
    /// lock wait and push together fit in the caller's budget. It holds the
    /// runner weakly, so the agent's MCP server does not keep it.
    fn push_now_for(&self, agent_id: &AgentId) -> workspace_api::PushNow {
        let runner = Arc::downgrade(&self.inner);
        let agent_id = agent_id.clone();
        Arc::new(move |budget| {
            let runner = runner.upgrade().map(|inner| Self { inner });
            let agent_id = agent_id.clone();
            Box::pin(async move {
                let Some(runner) = runner else { return false };
                // Like a turn-end push, it gives way to shutdown, so the
                // agent's exit push starts within the budget.
                let mut closing = runner.inner.closing_signal.subscribe();
                let push = async {
                    tokio::select! {
                        (pushed, _) = runner.push_now(&agent_id) => pushed == FinalPush::Pushed,
                        Ok(_) = closing.wait_for(|closing| *closing) => false,
                    }
                };
                tokio::time::timeout(budget, push)
                    .await
                    .unwrap_or_else(|_| {
                        tracing::warn!(agent = %agent_id, "node: in-call push ran out of time");
                        false
                    })
            })
        })
    }

    /// Push `agent_id`'s checkout now (`pushWip`, nodeProtocol 13), to its
    /// owner's refs, one push of that checkout at a time: `skipped` when
    /// it has no checkout here or the machine does not know its workspace.
    pub(super) async fn push_now(&self, agent_id: &AgentId) -> (FinalPush, Option<String>) {
        let (owner, workspace_id) = {
            let state = lock(&self.inner.state);
            let owner = state.checkout_owner(agent_id);
            let workspace_id = state.workspaces.get(&owner).cloned();
            (owner, workspace_id)
        };
        let (Some(worktree), Some(workspace_id)) =
            (self.inner.checkouts.existing(&owner), workspace_id)
        else {
            return (FinalPush::Skipped, None);
        };
        let serial = self.push_lock(&owner);
        let _serial = serial.lock().await;
        // A final stop or the sweep is removing the checkout: its final
        // push, not this one, is the last word.
        let removing = {
            let state = lock(&self.inner.state);
            state.finalizing.contains_key(&owner) || state.sweeping.contains(&owner)
        };
        if removing || self.inner.checkouts.existing(&owner).is_none() {
            return (FinalPush::Skipped, None);
        }
        match self
            .inner
            .checkouts
            .push_wip(&owner, &workspace_id, &worktree, FINAL_PUSH_TIMEOUT)
            .await
        {
            Ok(()) => (FinalPush::Pushed, None),
            Err(error) => {
                let error = format!("{error:#}");
                tracing::warn!(agent = %owner, %error, "node: requested WIP push failed");
                (FinalPush::Failed, Some(error))
            }
        }
    }

    /// Answer a `checkoutRead` (nodeProtocol 16): one piece of a snapshot
    /// of a file or folder in `read.agent_id`'s checkout, confined to it.
    /// Only an agent on the binding's lease whose checkout exists serves.
    pub(super) async fn checkout_read(&self, read: CheckoutRead) -> CheckoutReadReply {
        let worktree = {
            let head = lock(&self.inner.head_session);
            let state = lock(&self.inner.state);
            let on_lease = !head.ended.contains(&read.agent_id)
                && (head.lease_agents.contains(&read.agent_id)
                    || state.workspaces.contains_key(&read.agent_id));
            let owner = state.checkout_owner(&read.agent_id);
            drop((head, state));
            let found = on_lease
                .then(|| self.inner.checkouts.existing(&owner))
                .flatten();
            if found.is_some() {
                self.touch_agent_activity(&owner, false);
            }
            found
        };
        let answer = match worktree {
            None => Err(format!(
                "file-pull-source-unavailable: agent {} has no checkout on this machine",
                read.agent_id
            )),
            Some(_) if !(1..=MAX_LINK_ATTACHMENT_CHUNK_BYTES).contains(&read.length) => {
                Err("file-pull-mismatch: length must be 1 to 4194304".to_owned())
            }
            Some(worktree) => {
                let pulls = self.inner.pulls.clone();
                let source = read.agent_id.to_string();
                let request = intent_services::checkout_transfer::PieceRequest {
                    path: read.path.clone(),
                    offset: read.offset,
                    length: read.length,
                    transfer_id: read.transfer_id.clone(),
                };
                tokio::task::spawn_blocking(move || pulls.read(&source, &worktree, &request))
                    .await
                    .map_err(|error| format!("file-pull-source-unavailable: {error}"))
                    .and_then(|read| {
                        read.map_err(|error| match error {
                            intent_core::Error::InvalidParams(message) => message,
                            // Fixed text: an I/O error may name a path.
                            _ => "file-pull-source-unavailable: the machine could not read the checkout".to_owned(),
                        })
                    })
            }
        };
        let (outcome, piece, error) = match answer {
            Ok(piece) => (CheckoutReadOutcome::Ok, Some(piece), None),
            Err(error) => (CheckoutReadOutcome::Failed, None, Some(error)),
        };
        CheckoutReadReply {
            request_id: read.request_id,
            agent_id: read.agent_id,
            outcome,
            piece,
            error,
        }
    }

    /// Mark `agent_id` launched, so the bind sweep leaves its checkout;
    /// whether no removal of that checkout is under way (by the sweep or a
    /// final stop).
    fn try_claim_checkout(&self, agent_id: &AgentId) -> bool {
        let mut state = lock(&self.inner.state);
        state.launched.insert(agent_id.clone());
        !state.sweeping.contains(agent_id) && !state.finalizing.contains_key(agent_id)
    }

    /// [`Self::try_claim_checkout`], waiting out a removal under way.
    async fn claim_checkout(&self, agent_id: &AgentId) {
        loop {
            let swept = self.inner.swept.notified();
            tokio::pin!(swept);
            swept.as_mut().enable();
            {
                let mut state = lock(&self.inner.state);
                state.launched.insert(agent_id.clone());
                if !state.sweeping.contains(agent_id) && !state.finalizing.contains_key(agent_id) {
                    return;
                }
            }
            swept.await;
        }
    }

    /// At a nodeProtocol 9 bind, before any frame of the new link is
    /// handled: the checkouts of this backend's agents that are neither in
    /// `lease_agents` nor running, exiting or being removed by a final stop.
    /// Launches from here on are marked, and the sweep leaves them.
    pub(super) fn sweep_candidates(&self, lease_agents: &[AgentId]) -> Vec<AgentId> {
        let on_disk = self.inner.checkouts.agents();
        let mut state = lock(&self.inner.state);
        state.launched.clear();
        // A checkout stays while an agent sharing it runs or is on the
        // lease (nodeProtocol 13).
        let in_use: HashSet<AgentId> = state
            .shares
            .iter()
            .filter(|(agent_id, _)| {
                lease_agents.contains(agent_id)
                    || state.agents.contains_key(*agent_id)
                    || state.exiting.contains_key(*agent_id)
            })
            .map(|(_, owner)| owner.clone())
            .collect();
        on_disk
            .into_iter()
            .filter(|agent_id| {
                !lease_agents.contains(agent_id)
                    && !in_use.contains(agent_id)
                    && !state.agents.contains_key(agent_id)
                    && !state.exiting.contains_key(agent_id)
                    && !state.finalizing.contains_key(agent_id)
            })
            .collect()
    }

    /// Remove the checkouts of `candidates` (from [`Self::sweep_candidates`])
    /// except those launched, exiting or finalizing since. Returns the agents
    /// swept.
    pub(super) async fn sweep_checkouts(&self, candidates: Vec<AgentId>) -> Vec<AgentId> {
        let mut swept = Vec::new();
        for agent_id in candidates {
            let claimed = loop {
                let notified = self.inner.swept.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let mut state = lock(&self.inner.state);
                    if state.launched.contains(&agent_id)
                        || state.agents.contains_key(&agent_id)
                        || state.exiting.contains_key(&agent_id)
                        || state.finalizing.contains_key(&agent_id)
                        || !state.live_sharers(&agent_id).is_empty()
                    {
                        break false;
                    }
                    if !state.sweeping.contains(&agent_id) {
                        state.sweeping.insert(agent_id.clone());
                        break true;
                    }
                }
                notified.await;
            };
            if !claimed {
                continue;
            }
            #[cfg(test)]
            self.inner.checkouts.before_sweep_removal(&agent_id).await;
            self.inner
                .terminals
                .kill_owner(
                    &TermOwner::Agent(agent_id.clone()),
                    homes::STOP_TERMINALS_WAIT,
                )
                .await;
            let serial = self.push_lock(&agent_id);
            let removed = {
                let _serial = serial.lock().await;
                self.inner.checkouts.remove(&agent_id).await
            };
            lock(&self.inner.state).sweeping.remove(&agent_id);
            self.inner.swept.notify_waiters();
            // The backend no longer records the agent: nothing may use its
            // secrets.
            self.end_secrets(&agent_id);
            match removed {
                Ok(()) => {
                    tracing::info!(agent = %agent_id, "node: removed the checkout of an agent its backend no longer records");
                    swept.push(agent_id);
                }
                Err(error) => {
                    tracing::warn!(agent = %agent_id, error = %format!("{error:#}"), "node: could not remove an orphaned checkout");
                }
            }
        }
        swept
    }

    /// [`Self::sweep_candidates`] then [`Self::sweep_checkouts`].
    #[cfg(test)]
    pub(super) async fn sweep(&self, lease_agents: &[AgentId]) -> Vec<AgentId> {
        let candidates = self.sweep_candidates(lease_agents);
        self.sweep_checkouts(candidates).await
    }

    /// Purge per-agent checkouts whose last activity is at or before `cutoff`.
    /// Skips running/exiting/finalizing/sweeping agents, checkouts with live
    /// sharers, and checkouts with running scripts. When the backend link is
    /// up, pushes a safety backup first and skips the checkout if that push
    /// fails; when offline, purges directly. Preserves `provider-session.json`
    /// and writes an `idle-purged` marker so a resuming agent gets a notice.
    pub(in crate::executor) async fn purge_idle_agents(
        &self,
        cutoff: std::time::SystemTime,
        purged_at: &str,
    ) -> IdlePurgeReport {
        struct SweepGuard {
            runner: Runner,
            agent_id: AgentId,
        }
        impl Drop for SweepGuard {
            fn drop(&mut self) {
                lock(&self.runner.inner.state)
                    .sweeping
                    .remove(&self.agent_id);
                self.runner.inner.swept.notify_waiters();
            }
        }

        let mut report = IdlePurgeReport::default();
        for agent_id in self.inner.checkouts.agents() {
            if self
                .inner
                .checkouts
                .agent_last_used(&agent_id)
                .is_none_or(|ts| ts > cutoff)
            {
                continue;
            }
            if self.inner.checkouts.existing(&agent_id).is_none() {
                continue;
            }
            let workspace_id = {
                let mut state = lock(&self.inner.state);
                if state.agents.contains_key(&agent_id)
                    || state.exiting.contains_key(&agent_id)
                    || state.finalizing.contains_key(&agent_id)
                    || state.sweeping.contains(&agent_id)
                    || state.pending_removals.contains_key(&agent_id)
                    || !state.live_sharers(&agent_id).is_empty()
                {
                    continue;
                }
                let sharers = state.sharers(&agent_id);
                if self.inner.scripts.has_agent(&agent_id)
                    || sharers.iter().any(|s| self.inner.scripts.has_agent(s))
                    || self
                        .inner
                        .terminals
                        .has_owner(&TermOwner::Agent(agent_id.clone()))
                {
                    continue;
                }
                state.sweeping.insert(agent_id.clone());
                state.workspaces.get(&agent_id).cloned()
            };
            let _guard = SweepGuard {
                runner: self.clone(),
                agent_id: agent_id.clone(),
            };
            #[cfg(test)]
            self.inner
                .checkouts
                .before_agent_idle_purge(&agent_id)
                .await;
            let serial = self.push_lock(&agent_id);
            let _serial = serial.lock().await;
            if self
                .inner
                .checkouts
                .agent_last_used(&agent_id)
                .is_none_or(|ts| ts > cutoff)
            {
                continue;
            }
            let Some(worktree) = self.inner.checkouts.existing(&agent_id) else {
                continue;
            };
            if self.inner.head.get().is_some() {
                let ws = workspace_id.or_else(|| self.inner.checkouts.agent_workspace(&agent_id));
                if let Some(workspace_id) = ws {
                    if let Err(error) = self
                        .inner
                        .checkouts
                        .push_wip(&agent_id, &workspace_id, &worktree, FINAL_PUSH_TIMEOUT)
                        .await
                    {
                        tracing::warn!(
                            agent = %agent_id,
                            error = %format!("{error:#}"),
                            "node: skipping idle agent checkout purge because safety push failed"
                        );
                        report.skipped_push_failed += 1;
                        continue;
                    }
                }
            }
            match self
                .inner
                .checkouts
                .purge_idle_agent(&agent_id, purged_at)
                .await
            {
                Ok(true) => {
                    tracing::info!(agent = %agent_id, "node: purged idle agent checkout");
                    report.purged_agents += 1;
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(
                        agent = %agent_id,
                        error = %format!("{error:#}"),
                        "node: could not purge idle agent checkout"
                    );
                    report.failed += 1;
                }
            }
        }
        report
    }

    /// Ask the agent's provider to cancel its running turn without blocking
    /// the link session loop if the provider's stdin pipe is wedged.
    pub(super) fn cancel(&self, agent_id: &AgentId) {
        let agent = lock(&self.inner.state).agents.get(agent_id).cloned();
        let Some(agent) = agent else { return };
        let mut was_busy = false;
        let mut cancel_seq = 0;
        agent.turn.send_modify(|state| {
            state.cancels += 1;
            cancel_seq = state.cancels;
            was_busy = state.busy;
            if state.busy {
                state.cancelled = true;
            }
        });
        let mut turn = agent.turn.subscribe();
        let current = *turn.borrow_and_update();
        let still_this_turn =
            was_busy && current.busy && current.cancelled && current.cancels == cancel_seq;
        // Revoke the open turn's write fence before queuing `session/cancel`,
        // so any armed concurrent-prompt steer that has not reached stdin yet
        // is withheld instead of starting work after Stop.
        lock(&agent.steer_handoffs).revoke_cancel_fence();
        #[cfg(test)]
        let ready = lock(&agent.cancel_ready_override)
            .clone()
            .or_else(|| agent.ready.borrow().clone());
        #[cfg(not(test))]
        let ready = agent.ready.borrow().clone();
        if let Some(ready) = ready {
            match intent_acp::session::try_cancel(&ready.connection, &ready.session_id) {
                Ok(true) => {}
                Ok(false) => {
                    if !still_this_turn {
                        tracing::debug!(
                            agent = %agent_id,
                            "node: provider stdin queue full during idle cancel; skipping async cancel"
                        );
                        return;
                    }
                    // The provider's bounded stdin writer queue is full (for
                    // example, a wedged provider stopped reading stdin). Never
                    // hold `link_gate` or stall `serve_link` waiting for room,
                    // or a subsequent `LinkFrame::Stop` cannot be admitted to
                    // kill the wedged process. Bound the fallback to this turn:
                    // any `turn` transition (turn end, a new turn starting, or
                    // a newer cancel) aborts delivery so a stale session-scoped
                    // cancel cannot hit a subsequent turn.
                    let agent_id = agent_id.clone();
                    let redactor = agent.redactor.clone();
                    tracing::warn!(
                        agent = %agent_id,
                        "node: provider stdin queue full during cancel; delivering asynchronously"
                    );
                    // caller-binding: allow — bounded async cancel delivery when provider stdin queue is full
                    tokio::spawn(async move {
                        tokio::select! {
                            biased;
                            _ = turn.changed() => {
                                tracing::debug!(
                                    agent = %agent_id,
                                    "node: turn state changed before async cancel could be queued; dropping stale cancel"
                                );
                            }
                            result = tokio::time::timeout(
                                CANCEL_NOTIFY_TIMEOUT,
                                intent_acp::session::cancel(&ready.connection, &ready.session_id),
                            ) => match result {
                                Ok(Ok(())) => {}
                                Ok(Err(error)) => {
                                    let error = redactor.text(error.to_string());
                                    tracing::info!(agent = %agent_id, %error, "node: async cancel was not delivered");
                                }
                                Err(_) => {
                                    tracing::warn!(
                                        agent = %agent_id,
                                        timeout_ms = duration_ms(CANCEL_NOTIFY_TIMEOUT),
                                        "node: timed out delivering cancel to wedged provider stdin"
                                    );
                                }
                            }
                        }
                    });
                }
                Err(error) => {
                    let error = agent.redactor.text(error.to_string());
                    tracing::info!(agent = %agent_id, %error, "node: cancel was not delivered");
                }
            }
        }
    }

    /// The provider descendants the agent's tracker last saw.
    #[cfg(test)]
    pub(super) fn tracked_descendants(&self, agent_id: &AgentId) -> Vec<i32> {
        lock(&self.inner.state)
            .agents
            .get(agent_id)
            .map(|agent| agent.descendants.pids())
            .unwrap_or_default()
    }

    /// Stop the agent's provider process tree. Its exit is journaled.
    ///
    /// The returned wait resolves once the stop is applied: `stopped` when
    /// the agent was running (or being set up), after its process tree is
    /// killed, its shared slot freed and its exit record journaled;
    /// `not-running` when no such agent runs, once any exit record still
    /// being written for it is journaled. Repeating a stop is harmless.
    ///
    /// The agent's script runs keep going, as a local agent's do when its
    /// process is reaped (intent-hq/intent#10384): a plain stop is the
    /// backend's idle reap or an eviction, and a run's exit wakes the agent
    /// again. A final stop, a sharer stop and shutdown end them first.
    pub(super) fn stop(&self, agent_id: &AgentId) -> StopWait {
        let started_at = tokio::time::Instant::now();
        let slow_warn = lock(&self.inner.stop_bounds).slow_stop_warn;
        let state = lock(&self.inner.state);
        if let Some(agent) = state.agents.get(agent_id).cloned() {
            drop(state);
            let stop = lock(&agent.stop).take();
            if let Some(stop) = stop {
                let _ = stop.send(());
            }
            return StopWait::Pending {
                agent_id: agent_id.clone(),
                outcome: StopOutcome::Stopped,
                journaled: agent.journaled.clone(),
                stop_phases: agent.stop_phases.clone(),
                started_at,
                slow_warn,
                final_stop: Some(agent.final_stop.clone()),
            };
        }
        match state.exiting.get(agent_id) {
            Some((journaled, stop_phases)) => StopWait::Pending {
                agent_id: agent_id.clone(),
                outcome: StopOutcome::NotRunning,
                journaled: journaled.clone(),
                stop_phases: stop_phases.clone(),
                started_at,
                slow_warn,
                final_stop: None,
            },
            None => StopWait::NotRunning,
        }
    }

    /// Stop a running agent because the node daemon is shutting down, leaving
    /// any prior head-requested stop untouched.
    fn stop_for_shutdown(&self, agent_id: &AgentId) {
        let agent = lock(&self.inner.state).agents.get(agent_id).cloned();
        if let Some(agent) = agent {
            let stop = lock(&agent.stop).take();
            if let Some(stop) = stop {
                agent
                    .shutdown_stop
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = stop.send(());
            }
        }
    }

    /// Synchronize the in-memory acknowledged sequence from the journal
    /// (handles both monotonic ACKs and `use_lease` sequence resets).
    pub(super) fn sync_acked(&self, seq: NodeCounter) {
        self.inner.acked.send_if_modified(|current| {
            if seq == *current {
                false
            } else {
                *current = seq;
                true
            }
        });
    }

    /// Wait up to `bound` for the bound backend to acknowledge every journal
    /// record appended so far (used during shutdown so `node-shutting-down`
    /// exits reach head before the link closes).
    pub(super) async fn wait_acked(&self, bound: Duration) {
        let Ok((target, current)) = self
            .with_journal(|journal| Ok((journal.last_seq(), journal.acked_seq())))
            .await
        else {
            return;
        };
        self.sync_acked(current);
        if target.0 == 0 || current >= target {
            return;
        }
        let mut acked = self.inner.acked.subscribe();
        let _ = tokio::time::timeout(bound, acked.wait_for(|seq| *seq >= target)).await;
    }

    /// End every script run, then stop every agent and wait until each
    /// one's last push is done and its queued output and exit are
    /// journaled, and until every final stop's cleanup already under way
    /// has pushed and removed its checkout. All of it is bounded by
    /// [`SHUTDOWN_WAIT`].
    pub(super) async fn shutdown(&self) {
        let started = tokio::time::Instant::now();
        // Close admission first, under the same lock launches are admitted
        // under, so no agent can start after the stop below.
        let (running, running_homes): (Vec<AgentId>, HashSet<intent_core::HomeId>) = {
            let mut state = lock(&self.inner.state);
            state.closing = true;
            let running = state.agents.keys().cloned().collect();
            let running_homes = state
                .agents
                .values()
                .filter_map(|agent| agent.home.as_ref().map(|home| home.home_id.clone()))
                .collect();
            (running, running_homes)
        };
        // An ordinary push under way gives way to each agent's last one.
        self.inner.closing_signal.send_replace(true);
        // Home checkouts stay on disk; their setup, watcher and terminals end.
        // Any home with a pending backup or running agent is drained below
        // after agents stop, within the shutdown budget.
        let pending_home_backups = self.close_homes_for_shutdown(&running_homes);
        self.inner.terminals.close();
        // Script runs end first (bounded by their reap wait), so nothing
        // still writes to a checkout while its agent's last work is pushed.
        self.inner.scripts.stop_all().await;
        for id in running {
            self.stop_for_shutdown(&id);
        }
        let left = SHUTDOWN_WAIT.saturating_sub(started.elapsed());
        let drained = tokio::time::timeout(left, async {
            // A launch admitted just before closing may register its pump
            // after a take, so keep draining until nothing is left.
            loop {
                let pumps = std::mem::take(&mut *lock(&self.inner.pumps));
                let idle = {
                    let state = lock(&self.inner.state);
                    state.agents.is_empty() && state.finalizing.is_empty()
                };
                if pumps.is_empty() {
                    if idle {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                }
                for pump in pumps {
                    let _ = pump.await;
                }
            }
            // Drain pending home backups once sharing agents and scripts have
            // stopped so nothing still writes to those home checkouts.
            let mut home_pushes = Vec::with_capacity(pending_home_backups.len());
            for home in pending_home_backups {
                let runner = self.clone();
                // caller-binding: allow — shutdown drain of a pending home backup
                home_pushes.push(tokio::spawn(async move {
                    let deadline = tokio::time::Instant::now() + FINAL_PUSH_TIMEOUT;
                    if let Err(error) = runner.push_home_now(&home, deadline).await {
                        tracing::warn!(
                            home = %home.of.home_id,
                            error = %format!("{error:#}"),
                            "node: shutdown home backup push failed"
                        );
                    }
                }));
            }
            for push in home_pushes {
                let _ = push.await;
            }
        })
        .await;
        if drained.is_err() {
            tracing::warn!("node: shutdown gave up waiting for agent records to be journaled");
        }
    }
}

/// Which of an agent's pushes runs: a turn's end, or its exit (its last
/// push on this machine).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Push {
    TurnEnd(u64),
    Exit,
}

#[derive(Default)]
struct TurnPushState {
    turn_seq: u64,
    in_flight: Vec<(u64, watch::Receiver<bool>)>,
    pushed_seq: u64,
    exit_deferred_seq: Option<u64>,
}

impl TurnPushState {
    /// Called by `Push::TurnEnd(seq)` when daemon shutdown fires: if a plain
    /// stop delegated the agent's exit backup to `seq`, keep ownership so it
    /// runs a bounded `FINAL_PUSH_TIMEOUT` push; otherwise remove `seq` from
    /// `in_flight` under the same lock so a racing `Push::Exit` cannot still
    /// defer to it.
    fn claim_deferred_exit(&mut self, seq: u64) -> bool {
        if self
            .exit_deferred_seq
            .is_some_and(|deferred| seq >= deferred)
            && self.pushed_seq < seq
        {
            return true;
        }
        if let Some(pos) = self.in_flight.iter().position(|(s, _)| *s == seq) {
            self.in_flight.remove(pos);
        }
        false
    }
}

struct TurnPushGuard {
    agent: Arc<Agent>,
    seq: u64,
    done: watch::Sender<bool>,
}

impl TurnPushGuard {
    fn enter(agent: &Arc<Agent>, seq: u64) -> Self {
        let (done, done_rx) = watch::channel(false);
        lock(&agent.turn_push).in_flight.push((seq, done_rx));
        Self {
            agent: agent.clone(),
            seq,
            done,
        }
    }
}

impl Drop for TurnPushGuard {
    fn drop(&mut self) {
        let mut state = lock(&self.agent.turn_push);
        if let Some(pos) = state.in_flight.iter().position(|(seq, _)| *seq == self.seq) {
            state.in_flight.remove(pos);
        }
        drop(state);
        self.done.send_replace(true);
    }
}

struct InFlightGuard(Arc<std::sync::atomic::AtomicUsize>);

impl InFlightGuard {
    fn enter(counter: &Arc<std::sync::atomic::AtomicUsize>) -> Self {
        counter.fetch_add(1, std::sync::atomic::Ordering::Acquire);
        Self(counter.clone())
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::Release);
    }
}

/// How long a provider whose setup failed is given to exit, so an exit at
/// start is told apart from a setup error.
const EXIT_SETTLE: Duration = Duration::from_millis(500);

enum Outcome {
    Exited(Option<i32>),
    /// The provider exited before its session was ready, with the setup
    /// error it caused, if any.
    ExitedAtStart(Option<i32>, Option<String>),
    Stopped,
    /// Its setup failed; `true` when `initialize` timed out.
    StartFailed(String, bool),
    /// A launch without a profile was refused as not signed in: the
    /// provider id.
    SignedOut(String),
}

impl Outcome {
    /// Whether a second start may succeed: the provider exited before it
    /// was ready, or did not answer `initialize` in time.
    fn start_may_recover(&self) -> bool {
        matches!(self, Self::ExitedAtStart(..) | Self::StartFailed(_, true))
    }
}

/// What every remote agent's first turn on this machine starts with: the
/// long-commands hint as a `<system>` block, then the checkout notices.
pub(super) fn first_turn_preamble(notices: Option<&str>) -> String {
    format!(
        "<system>{}</system>{}",
        intent_core::machine_selection::REMOTE_LONG_COMMANDS_HINT,
        notices.map(|n| format!("\n\n{n}")).unwrap_or_default()
    )
}

/// The provider's [`remote_launch_env`](ProviderConfig::remote_launch_env),
/// applied as Intent wiring on every launch on this machine.
pub(super) fn remote_launch_env(
    config: &ProviderConfig,
) -> impl Iterator<Item = (String, String)> + '_ {
    config
        .remote_launch_env
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
}

/// The most of an exit error [`exit_detail`] keeps.
const EXIT_DETAIL_MAX: usize = 512;

/// Whether a launch without a profile of `provider` is a Default running on
/// this machine's own sign-in, which the user can fix by signing in here or
/// marking a configuration for remote machines.
pub(super) fn signs_in_on_the_machine(provider: &str) -> bool {
    intent_providers::PROFILE_BASE_PROVIDERS.contains(&provider)
}

/// The `node-provider-signed-out` start failure: names the provider and the
/// fix, never the provider's own error text (it can echo a credential).
fn signed_out_error(provider: &str) -> String {
    let name = intent_providers::find_provider(provider).map_or(provider, |p| p.short_name);
    format!(
        "{}: {name} isn't signed in on this machine, and Default sends no sign-in of its own. Sign in to {name} on this machine, or pick a profile with an API key or token that is marked for remote machines.",
        codes::SIGNED_OUT
    )
}

/// Redact and cap recent provider stderr lines for start-failure diagnostics.
fn redacted_recent_stderr(connection: &Connection, redactor: &Redactor) -> Vec<String> {
    connection
        .recent_stderr()
        .into_iter()
        .map(|line| {
            let line = intent_git::redact::redact_credentials(&redactor.text(line));
            let mut end = line.len().min(EXIT_DETAIL_MAX);
            while !line.is_char_boundary(end) {
                end -= 1;
            }
            line[..end].to_owned()
        })
        .collect()
}

/// Why an agent exited, as a turn refused after it says: the start failure
/// or exit error the exit record carries, else the provider's status.
fn exit_detail(exit_code: Option<i32>, error: Option<&str>) -> String {
    let error = error.map(|error| {
        let mut end = error.len().min(EXIT_DETAIL_MAX);
        while !error.is_char_boundary(end) {
            end -= 1;
        }
        &error[..end]
    });
    match (error, exit_code) {
        (Some(error), _)
            if error.starts_with(codes::START) || error.starts_with(codes::SIGNED_OUT) =>
        {
            format!("the provider did not start ({error})")
        }
        (Some(error), _) => format!("the agent has exited ({error})"),
        (None, Some(code)) => format!("the provider exited with status {code}"),
        (None, None) => "the agent has exited".to_owned(),
    }
}

/// Load the agent's recorded provider session `session_id`; the history
/// the provider replays is never journaled.
async fn load_recorded(
    agent: &Agent,
    connection: &Connection,
    cwd: &std::path::Path,
    mcp: Vec<intent_acp::session::McpServer>,
    session_id: &str,
) -> Result<Option<Value>, intent_acp::AcpError> {
    let (ack, acked) = oneshot::channel();
    if agent.marks.send(Mark::Replaying { ack }).is_err() {
        return Err(intent_acp::AcpError::Protocol(
            "the agent's journal is closed".into(),
        ));
    }
    // Cancelled with the load (the provider exited first), the guard still
    // ends the replay, so a retried start's output is journaled.
    let mut replay = ReplayGuard(Some(&agent.marks));
    let _ = acked.await;
    let loaded = intent_acp::session::load_session(
        connection,
        session_id,
        cwd,
        mcp,
        agent.session_meta.load.clone(),
    )
    .await
    .map(|loaded| {
        loaded
            .config_options
            .map(|options| serde_json::json!(options))
    });
    let (ack, acked) = oneshot::channel();
    if replay.end(Some(ack)) {
        let _ = acked.await;
    }
    loaded
}

/// Ends a load's replay on the pump once, when the load finishes or is
/// dropped.
struct ReplayGuard<'a>(Option<&'a mpsc::UnboundedSender<Mark>>);

impl ReplayGuard<'_> {
    fn end(&mut self, ack: Option<oneshot::Sender<()>>) -> bool {
        self.0
            .take()
            .is_some_and(|marks| marks.send(Mark::Replayed { ack }).is_ok())
    }
}

impl Drop for ReplayGuard<'_> {
    fn drop(&mut self) {
        self.end(None);
    }
}

/// How long the provider stays quiet before a load's replay counts as
/// over, and the longest a replay is waited out after the load answered.
const REPLAY_SETTLE: Duration = Duration::from_millis(50);
const REPLAY_SETTLE_CAP: Duration = Duration::from_millis(500);

/// Drop what a load still replays after its answer, until the provider is
/// quiet for [`REPLAY_SETTLE`] or [`REPLAY_SETTLE_CAP`] passed.
async fn settle_replay(notes: &mut mpsc::UnboundedReceiver<IncomingNotification>) {
    let cap = tokio::time::Instant::now() + REPLAY_SETTLE_CAP;
    loop {
        let quiet = (tokio::time::Instant::now() + REPLAY_SETTLE).min(cap);
        match tokio::time::timeout_at(quiet, notes.recv()).await {
            Ok(Some(_)) if tokio::time::Instant::now() < cap => {}
            _ => return,
        }
    }
}

/// Wait for the session, then run one ACP prompt and report its stop reason
/// and any error.
/// `accepted`: [`TurnState::cancels`] when the turn was accepted; a cancel
/// since then ends it immediately before the provider sees it.
/// How a node turn ended, as its `TurnEnded` record reports it.
struct TurnFinish {
    stop_reason: String,
    error: Option<String>,
    /// The provider's end-of-turn `usage` and `_meta`, verbatim.
    usage: Option<Value>,
    meta: Option<Value>,
}

impl TurnFinish {
    fn new(stop_reason: &str, error: Option<String>) -> Self {
        Self {
            stop_reason: stop_reason.to_owned(),
            error,
            usage: None,
            meta: None,
        }
    }
}

async fn run_turn(agent: &Agent, turn_id: &str, prompt: Vec<Value>, accepted: u64) -> TurnFinish {
    let failed = |detail: String| TurnFinish::new("refusal", Some(detail));
    let Ok(mut blocks) = prompt
        .into_iter()
        .map(serde_json::from_value)
        .collect::<Result<Vec<_>, _>>()
    else {
        return failed(format!("{}: invalid prompt content", codes::TURN));
    };
    let not_running = || {
        let detail = lock(&agent.exit_detail)
            .clone()
            .unwrap_or_else(|| exit_detail(None, None));
        failed(format!("{}: {detail}", codes::NOT_RUNNING))
    };
    let mut ready = agent.ready.clone();
    let mut turn = agent.turn.subscribe();
    let session = tokio::select! {
        biased;
        res = turn.wait_for(|state| state.cancels != accepted) => {
            return if res.is_ok() {
                TurnFinish::new("cancelled", None)
            } else {
                not_running()
            };
        }
        res = ready.wait_for(Option::is_some) => match res {
            Ok(session) => session.clone(),
            Err(_) => None,
        }
    };
    let Some(session) = session else {
        return not_running();
    };
    // Switch the pump to this turn before anything the prompt causes can
    // arrive.
    let (ack, switched) = oneshot::channel();
    let started = Mark::TurnStarted {
        turn_id: turn_id.to_owned(),
        ack,
    };
    if agent.marks.send(started).is_err() {
        return not_running();
    }
    tokio::select! {
        biased;
        res = turn.wait_for(|state| state.cancels != accepted) => {
            return if res.is_ok() {
                TurnFinish::new("cancelled", None)
            } else {
                not_running()
            };
        }
        res = switched => {
            if res.is_err() {
                return not_running();
            }
        }
    }
    // A cancel since the turn was accepted (while it waited for the
    // provider or for the pump) ends it before the provider sees it.
    if agent.turn.borrow().cancels != accepted {
        return TurnFinish::new("cancelled", None);
    }
    // Set before the agent is ready, so the first turn takes it.
    let catalog = lock(&agent.skills_catalog).take();
    if let Some(catalog) = &catalog {
        match serde_json::from_value(serde_json::json!({ "type": "text", "text": catalog })) {
            Ok(block) => blocks.insert(0, block),
            Err(error) => {
                tracing::warn!(error = %error, "node: the skills catalog is not a prompt block");
            }
        }
    }
    let mut notice = lock(&agent.notice).take();
    let mut pending_purge_ack = None;
    if let Some(notice_text) = &notice {
        match serde_json::from_value(serde_json::json!({ "type": "text", "text": notice_text })) {
            Ok(block) => {
                blocks.insert(0, block);
                pending_purge_ack = lock(&agent.pending_purge_ack).take();
            }
            Err(error) => {
                tracing::warn!(error = %error, "node: the checkout notice is not a prompt block");
            }
        }
    }
    agent.activity.touch();
    let Some(mut steer_guard) =
        SteerHandoffGuard::enter(&agent.steer_handoffs, &agent.turn, accepted)
    else {
        if let Some(catalog) = catalog {
            let mut slot = lock(&agent.skills_catalog);
            if slot.is_none() {
                *slot = Some(catalog);
            }
        }
        if let Some(notice_text) = notice {
            let mut slot = lock(&agent.notice);
            if slot.is_none() {
                *slot = Some(notice_text);
            }
        }
        if let Some(ack) = pending_purge_ack {
            let mut slot = lock(&agent.pending_purge_ack);
            if slot.is_none() {
                *slot = Some(ack);
            }
        }
        return TurnFinish::new("cancelled", None);
    };
    let first = intent_acp::session::prompt(
        &session.connection,
        &session.session_id,
        blocks,
        &agent.activity,
    )
    .await;
    if first.is_ok() {
        if let Some(ack) = pending_purge_ack.take() {
            ack();
        }
        notice = None;
    }
    let mut result = first;
    while result.is_ok() {
        let Some(next) = steer_guard.take_or_close() else {
            break;
        };
        tracing::debug!(agent = %agent.id, "node: steer handoff: the turn continues on the steering prompt");
        result = next.await.unwrap_or_else(|_| {
            Err(intent_acp::AcpError::Transport(
                "steering prompt ended without a result".into(),
            ))
        });
    }
    drop(steer_guard);
    match result {
        Ok(outcome) => TurnFinish {
            stop_reason: serde_json::to_value(outcome.stop_reason)
                .ok()
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_else(|| "end_turn".to_owned()),
            error: None,
            usage: outcome
                .usage
                .and_then(|usage| serde_json::to_value(usage).ok()),
            meta: outcome
                .meta
                .and_then(|meta| serde_json::to_value(meta).ok()),
        },
        Err(error) => {
            if let Some(notice_text) = notice {
                let mut slot = lock(&agent.notice);
                if slot.is_none() {
                    *slot = Some(notice_text);
                }
            }
            if let Some(ack) = pending_purge_ack {
                let mut slot = lock(&agent.pending_purge_ack);
                if slot.is_none() {
                    *slot = Some(ack);
                }
            }
            if agent
                .shutdown_stop
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return failed(format!(
                    "{}: {}: the node is shutting down",
                    codes::NOT_RUNNING,
                    codes::SHUTTING_DOWN
                ));
            }
            agent.note_auth_failure(&error);
            failed(format!("{}: {error}", codes::TURN))
        }
    }
}

/// The pids of processes whose environment carries `RUN_MARKER_ENV=marker`,
/// bounded by `timeout` so a stalled `/proc/<pid>/environ` read on another
/// process cannot wedge teardown. Linux only (`/proc/<pid>/environ`, readable
/// for the node's own user's processes); elsewhere, and for a helper that
/// clears its environment, only the descendant snapshots find escaped helpers.
/// A recycled pid cannot carry the marker of an earlier run.
#[cfg_attr(not(target_os = "linux"), expect(clippy::unused_async))] // only the linux arm awaits
async fn marked_processes_within(marker: &str, timeout: Duration) -> Vec<i32> {
    #[cfg(target_os = "linux")]
    {
        let needle = format!("{RUN_MARKER_ENV}={marker}").into_bytes();
        let deadline = std::time::Instant::now() + timeout;
        let scan = tokio::task::spawn_blocking(move || {
            let Ok(entries) = std::fs::read_dir("/proc") else {
                return Vec::new();
            };
            let mut found = Vec::new();
            for entry in entries.filter_map(Result::ok) {
                if std::time::Instant::now() >= deadline {
                    break;
                }
                let Some(pid) = entry
                    .file_name()
                    .to_str()
                    .and_then(|name| name.parse::<i32>().ok())
                else {
                    continue;
                };
                if std::fs::read(format!("/proc/{pid}/environ"))
                    .is_ok_and(|env| env.split(|b| *b == 0).any(|var| var == needle))
                {
                    found.push(pid);
                }
            }
            found
        });
        match tokio::time::timeout(timeout, scan).await {
            Ok(Ok(found)) => found,
            Ok(Err(_)) => Vec::new(),
            Err(_) => {
                tracing::warn!(
                    timeout_ms = duration_ms(timeout),
                    "node: /proc run-marker scan timed out during teardown; continuing"
                );
                Vec::new()
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (marker, timeout);
        Vec::new()
    }
}

/// Stop a provider process tree the way the local agent manager does:
/// SIGTERM its process group, SIGKILL whatever is left after a grace period,
/// then sweep descendants that moved to their own process groups.
/// `spawn_pid` is the pid read at spawn: once the child has been reaped it
/// no longer reports one, but members of its process group may remain (the
/// group id cannot be reused while any member is alive). `known` are
/// descendants seen while it ran: after it exits, helpers in their own
/// process groups are no longer its descendants, so they and their own
/// descendants are swept from that snapshot (and, on Linux, from the run
/// marker).
///
/// Accepted residuals (outside Linux, or for a helper that clears its
/// environment and so carries no run marker), all for a provider that exits
/// by itself:
/// - a helper that leaves the provider's process group after the last
///   snapshot is missed;
/// - a helper started after one snapshot that stops being the provider's
///   descendant (it is reparented, for example when its parent exits)
///   before the next one is in no snapshot, and is missed. Snapshots are
///   published in the order they started ([`Descendants`]), so an older
///   periodic scan can no longer replace the setup snapshot that captured
///   a startup helper.
///
/// Snapshots are deliberately not accumulated: a remembered pid can be
/// reused by an unrelated process, and the pid lists carry no birth
/// identity, so accumulating them risks killing unrelated work, which is
/// worse than leaving a helper behind. Like every pid-based sweep, a pid
/// reused in the instant between a snapshot and the signal could also be
/// signalled; the sweep skips the node's own process group.
async fn kill_tree_with(
    mut child: Child,
    spawn_pid: Option<u32>,
    known: &[i32],
    term_grace: Duration,
    kill_wait: Duration,
) {
    use nix::sys::signal::{killpg, Signal};
    use nix::unistd::Pid;
    let Some(pid) = child.id().or(spawn_pid) else {
        let _ = child.start_kill();
        if tokio::time::timeout(kill_wait, child.wait()).await.is_err() {
            tracing::warn!(
                kill_wait_ms = duration_ms(kill_wait),
                "node: provider child did not exit after SIGKILL; continuing teardown"
            );
        }
        intent_acp::sweep_escaped_descendants(known).await;
        return;
    };
    let mut roots: Vec<u32> = vec![pid];
    roots.extend(known.iter().filter_map(|&p| u32::try_from(p).ok()));
    let mut descendants = intent_acp::descendant_pids_many(&roots).await;
    descendants.extend_from_slice(known);
    descendants.sort_unstable();
    descendants.dedup();
    let group = Pid::from_raw(pid.cast_signed());
    let _ = killpg(group, Signal::SIGTERM);
    if tokio::time::timeout(term_grace, child.wait())
        .await
        .is_err()
    {
        let _ = killpg(group, Signal::SIGKILL);
        // Also signal the direct child pid in case it left its initial process
        // group (e.g. via setsid/setpgid), where killpg(group) returns ESRCH.
        let _ = child.start_kill();
        if tokio::time::timeout(kill_wait, child.wait()).await.is_err() {
            tracing::warn!(
                pid,
                kill_wait_ms = duration_ms(kill_wait),
                "node: provider child did not exit after SIGKILL; continuing teardown"
            );
        }
    } else {
        // Child exited during SIGTERM grace; still SIGKILL any stragglers in its group.
        let _ = killpg(group, Signal::SIGKILL);
    }
    intent_acp::sweep_escaped_descendants(&descendants).await;
}

#[cfg(test)]
mod tests;
