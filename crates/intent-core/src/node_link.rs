//! Private head-to-node link vocabulary for launching agents on one
//! configured execution node: the lease binding and its generation, the
//! frames exchanged on the control/journal/RPC connection, and the journal
//! records the node streams back.
//!
//! This is a private protocol between two intentd processes, not the public
//! client protocol. Wire claims grant nothing: head re-checks the binding's
//! generation when it dispatches a node request, and the node accepts a
//! bind only from its owning head with a newer generation.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::nodes::NodeCounter;
use crate::placement::{AgentPlatform, CapacityRefusal};
use crate::{AgentId, Error, HomeId, Result, WorkspaceId};

/// Identifies one RPC request on the link.
pub type LinkId = uuid::Uuid;

/// Identifies one stop the backend asked for. The backend chooses it and
/// reuses it when it resends the same stop, on the same link or after a
/// reconnect; only a [`LinkFrame::StopAck`] carrying it confirms that stop.
pub type StopId = uuid::Uuid;

/// What a machine reports when it has applied a stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum StopOutcome {
    /// The agent was running for this backend; its process tree is gone and
    /// its shared slot is free. Its `exited` journal record follows on the
    /// journal lane, before or after the acknowledgement.
    Stopped,
    /// The machine runs no agent with that id for this backend: it already
    /// exited, was never launched, or is unknown.
    NotRunning,
}

/// How a final stop's WIP push went, reported on its acknowledgement
/// (nodeProtocol 9).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FinalPush {
    /// The agent's `head` and `wip` refs reached the backend.
    Pushed,
    /// The push failed or timed out; the checkout was removed anyway.
    Failed,
    /// Nothing to push: the agent has no checkout here, or it is not running
    /// and its workspace is unknown to the machine.
    Skipped,
}

/// The first protocol with final stops ([`LinkFrame::Stop`]'s `final`,
/// [`LinkFrame::StopAck`]'s `finalPush`) and the bind-time checkout sweep
/// (`leaseAgents` on [`LinkHello`]).
pub const FINAL_STOP_PROTOCOL: u32 = 9;

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes a reference"
)]
fn is_false(value: &bool) -> bool {
    !*value
}

/// The private node-link protocol versions this build speaks. The
/// daemon-to-daemon executor link started at 6; 7 adds the correlated stop
/// acknowledgement (`stopId` on [`LinkFrame::Stop`], [`LinkFrame::StopAck`]);
/// 8 adds the saved-script frames ([`SCRIPT_PROTOCOL`]); 9 adds final
/// stops and the bind-time checkout sweep ([`FINAL_STOP_PROTOCOL`]); 10 adds
/// the prepared checkout ([`PREPARED_CHECKOUT_PROTOCOL`]); 11 adds the
/// user MCP server proxies ([`MCP_PROXY_PROTOCOL`]); 12 adds the machine's
/// skills ([`SKILLS_PROTOCOL`]); 13 adds sub-agent checkouts
/// ([`SHARED_CHECKOUT_PROTOCOL`]); 14 adds agent secrets held on the
/// machine ([`SECRETS_PROTOCOL`]); 15 adds the backend's forge token
/// ([`FORGE_TOKEN_PROTOCOL`]); 16 adds reads of an agent's checkout files
/// ([`CHECKOUT_FILES_PROTOCOL`]); 17 lets sub-agents fetch GitHub through the
/// backend ([`FORGE_FETCH_PROTOCOL`]); 18 adds quick actions
/// ([`ONE_SHOT_PROTOCOL`]); 19 adds workspace homes ([`HOMES_PROTOCOL`]);
/// 20 adds the exit reason of a script or terminal ([`EXIT_REASON_PROTOCOL`]);
/// 21 adds the provider session `_meta` of a launch ([`SESSION_META_PROTOCOL`]);
/// 22 adds the setup retry ([`SETUP_RETRY_PROTOCOL`]); 23 adds `forge` for
/// a top-level agent in a home checkout ([`HOME_FORGE_PROTOCOL`]); 24
/// adds the backend's GitLab token and a GitLab `forge`
/// ([`GITLAB_FORGE_PROTOCOL`]); 25 adds delegated node invites
/// ([`NODE_INVITE_PROTOCOL`]); 26 adds provider background worker forwarding
/// adds provider background worker forwarding ([`AGENT_WORKERS_PROTOCOL`]);
/// 27 adds steering a remote agent's running turn ([`STEERING_PROTOCOL`]);
/// 28 adds resending a steer whose answer was lost ([`STEER_RESEND_PROTOCOL`]);
/// 29 adds terminals on other targets ([`PTY_TARGETS_PROTOCOL`]); 30 adds
/// per-run `secretEnv` names on `scriptStart` ([`SCRIPT_SECRETS_PROTOCOL`]);
/// each keeps everything the one before has. Neither 6 nor the single-node
/// 5 ever shipped, and a protocol-6 peer cannot confirm a stop, so this
/// build speaks 7 to 30: a backend never takes a stop as confirmed by a machine
/// that cannot acknowledge it. The
/// prepared enrollment-based versions 2-4 in monorepo
/// `docs/protocol/node-link.md` are a different protocol. Within a version,
/// later additions are optional with defaults, so peers on different builds
/// interoperate inside their common range.
pub const NODE_LINK_PROTOCOLS: ProtocolRange = ProtocolRange { min: 7, max: 30 };

/// The first protocol with reads of an agent's checkout files for
/// `ws.file.pull`: the [`LinkFrame::CheckoutRead`] /
/// [`LinkFrame::CheckoutReadReply`] frames. The backend sends neither on a
/// link that negotiated less, and a pull from an agent there fails at once.
pub const CHECKOUT_FILES_PROTOCOL: u32 = 16;

/// The first protocol where a sub-agent fetches the workspace's GitHub
/// repository through the backend: [`LaunchCommand::forge_fetch`], the
/// forge git remote (`intent://ws/<ws>/agents/<agent>/forge`), its ACCEPT
/// warning and the `node-git-push-refused` close code. The backend sends
/// none of them on a link that negotiated less.
pub const FORGE_FETCH_PROTOCOL: u32 = 17;

/// The first protocol with quick actions on the machine: the
/// [`LinkFrame::OneShot`], [`LinkFrame::OneShotCancel`] and
/// [`LinkFrame::OneShotReply`] frames an orchestrator uses to run
/// `agent.completeOnce` / `agent.enhancePrompt` on a machine. The backend
/// sends none of them on a link that negotiated less.
pub const ONE_SHOT_PROTOCOL: u32 = 18;

/// The first protocol with workspace homes: the workspace checkout owner
/// ([`LinkFrame::HomeOpen`], [`LinkFrame::HomePush`], [`LinkFrame::HomeStop`]
/// and their replies),
/// [`LinkHello::lease_homes`], journal records owned by a home
/// ([`RecordOwner::Home`], [`JournalBody::HomePushed`]),
/// [`CheckoutOf::Home`] and [`MachineCapabilities::homes`]. The backend
/// sends none of them on a link that negotiated less, and a machine there
/// cannot be a home.
pub const HOMES_PROTOCOL: u32 = 19;

/// The first protocol where a machine reports why a script or terminal
/// ended: `exitReason` on [`ScriptExited`] and [`PtyExited`]
/// (`memoryLimit` when the workload memory limit killed it,
/// intent-hq/intent#9809). A machine sends the field only on a link that
/// negotiated this protocol ([`LinkFrame::for_protocol`]).
pub const EXIT_REASON_PROTOCOL: u32 = 20;

/// The first protocol where a launch carries the provider session `_meta`
/// ([`LaunchCommand::session_meta`]) the machine sends on `session/new` and
/// `session/load`, as a local agent's session gets it: for Claude Code, the
/// agent's instructions as its system prompt and the native-tool denylist.
/// The backend sends it only on a link that negotiated this protocol;
/// below, the instructions ride the first prompt and the provider keeps its
/// own system prompt and tools.
pub const SESSION_META_PROTOCOL: u32 = 21;

/// The first protocol with the setup retry: the [`LinkFrame::SetupRetry`] /
/// [`LinkFrame::SetupRetryReply`] frames, which run a running agent's setup
/// script again in its kept checkout. The backend sends no `setupRetry` on a
/// link that negotiated less.
pub const SETUP_RETRY_PROTOCOL: u32 = 22;

/// The first protocol where a top-level agent that works in a workspace
/// home's checkout ([`CheckoutOf::Home`]) carries [`LaunchCommand::forge`]:
/// the machine puts the home checkout on [`forge_home_branch`] and gives
/// the agent the credential helper. The backend sends `forge` with a home
/// only on a link that negotiated this protocol; below, the agent fetches
/// through the backend as before ([`LaunchCommand::forge_fetch`]).
pub const HOME_FORGE_PROTOCOL: u32 = 23;

/// The first protocol where the backend hands the machine its GitLab token:
/// a [`LinkFrame::ForgeToken`] whose `host` is the bound GitLab instance
/// root ([`gitlab_root_valid`]) and [`ForgeLaunch::gitlab`]. The backend
/// sends neither on a link that negotiated less.
pub const GITLAB_FORGE_PROTOCOL: u32 = 24;

/// The first protocol with delegated node invites: the [`LinkFrame::NodeInvite`]
/// / [`LinkFrame::NodeInviteReply`] frames, which let an authorized backend ask
/// a runner for a short-lived single-use `intent://node` invite during machine
/// transfer. The backend sends no `nodeInvite` on a link that negotiated less.
pub const NODE_INVITE_PROTOCOL: u32 = 25;

/// The first protocol where the machine forwards provider background-worker
/// observations (§5.5b): [`JournalBody::WorkerSession`],
/// [`JournalBody::WorkerEvent`], [`LinkFrame::WorkerStop`], and
/// [`LinkFrame::WorkerStopReply`]. Below this version the machine requests no
/// `asyncTasks` extension and sends neither journal body, and the backend
/// sends no `workerStop`.
pub const AGENT_WORKERS_PROTOCOL: u32 = 26;

/// The first protocol where the backend can steer a remote agent's running
/// turn: [`JournalBody::Steering`], [`LinkFrame::Steer`] and
/// [`LinkFrame::SteerReply`]. Below this version the machine does not report
/// whether its adapter takes a steer, so the backend never marks the agent
/// steerable and sends no `steer`.
pub const STEERING_PROTOCOL: u32 = 27;

/// The first protocol where the machine answers a `steer` whose `requestId`
/// it has seen with that steer's first answer, never injecting it again, so
/// the backend may resend a steer whose answer a link drop or timeout lost.
/// Below this version the backend sends each steer once and queues the
/// content when no answer arrives.
pub const STEER_RESEND_PROTOCOL: u32 = 28;

/// The first protocol where `ptyOpen` may name a remote agent's checkout
/// (`agentId`) or the machine user's home directory (`machine: true`)
/// instead of a home. Below it the backend opens terminals only on a home.
pub const PTY_TARGETS_PROTOCOL: u32 = 29;

/// The first protocol where `scriptStart` may carry `secretEnv` (variable name
/// to agent secret name mappings) for a remote agent's command-mode run: only
/// the names travel on the link; the machine resolves values from its own
/// memory-only `HeldSecrets` and redacts output before emitting `scriptOutput`.
/// Below it the backend never sends `secretEnv` on `scriptStart`.
pub const SCRIPT_SECRETS_PROTOCOL: u32 = 30;

/// `ptyExited.error` for a `ptyOpen` whose `agentId` has no live checkout.
pub const NODE_AGENT_UNKNOWN: &str = "node-agent-unknown";

/// `ptyExited.error` for a `ptyOpen` that names not exactly one target, or
/// asks an exec stream of a target other than a home.
pub const NODE_PTY_TARGET_INVALID: &str = "node-pty-target-invalid";

/// A home frame for a `homeId` the machine does not hold, or that is not in
/// the bound hello's `leaseHomes`.
pub const NODE_HOME_UNKNOWN: &str = "node-home-unknown";

/// The reason a runtime ends with when its machine started again from its
/// disk. The backend relaunches the agent and reloads its session, so a
/// prompt redriven for this reason is expected.
pub const DISK_RESUME_TRANSPORT_CLOSED: &str = "the machine started again from its disk";

/// Machine exit code when the node daemon is shutting down (or restarted
/// before an exit record was journaled).
pub const NODE_SHUTTING_DOWN_CODE: &str = "node-shutting-down";

/// Error code when the machine is connected but did not acknowledge an
/// agent's earlier stop before the stop-wait budget expired.
pub const NODE_STOP_TIMEOUT_CODE: &str = "node-stop-timeout";

/// `homeOpen` on a machine that may not hold homes
/// (`remoteAgents.allowHomes` off).
pub const NODE_HOME_UNSUPPORTED: &str = "node-home-unsupported";

/// One generation of a workspace's home on a machine. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeRef {
    pub workspace_id: WorkspaceId,
    pub home_id: HomeId,
}

/// The home refs a [`HomeOpen`] restores: a move, or a rebuilt cloud home.
/// The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeRestore {
    pub head: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wip: Option<String>,
}

/// Backend to machine (nodeProtocol 19): make the workspace checkout of
/// `home_id` and run its setup. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeOpen {
    pub request_id: LinkId,
    pub workspace_id: WorkspaceId,
    pub home_id: HomeId,
    /// As [`LaunchCommand::base_commit`].
    pub base_commit: String,
    /// As [`LaunchCommand::repo_key`].
    pub repo_key: String,
    pub checkout: PreparedCheckout,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore: Option<HomeRestore>,
}

impl HomeOpen {
    #[must_use]
    pub fn home(&self) -> HomeRef {
        HomeRef {
            workspace_id: self.workspace_id.clone(),
            home_id: self.home_id.clone(),
        }
    }
}

/// How a [`HomeOpen`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HomeOpenOutcome {
    /// The checkout exists; its setup runs after this reply.
    Ready,
    Failed,
}

/// Machine to backend (nodeProtocol 19): the answer to a [`HomeOpen`].
/// `error` is `"<code>: <detail>"` on `failed`. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeOpenReply {
    pub request_id: LinkId,
    pub workspace_id: WorkspaceId,
    pub home_id: HomeId,
    pub outcome: HomeOpenOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Backend to machine (nodeProtocol 19): push the home checkout's
/// `home/head` and `home/wip` now. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomePush {
    pub request_id: LinkId,
    pub workspace_id: WorkspaceId,
    pub home_id: HomeId,
}

/// Why a home ends on its machine (nodeProtocol 19).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HomeStopReason {
    /// The workspace was archived or deleted.
    Retired,
    /// The workspace's home moved to a new `homeId`.
    Moved,
}

impl HomeStopReason {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Retired => "retired",
            Self::Moved => "moved",
        }
    }

    /// The reason a stored row names.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "retired" => Some(Self::Retired),
            "moved" => Some(Self::Moved),
            _ => None,
        }
    }
}

/// Backend to machine (nodeProtocol 19): the home's final stop, durable
/// like an agent's: sent after every bind until its [`HomeStopAck`]. A
/// `moved` stop names the `orphanedAt` of the refs its leftover checkout is
/// pushed to once. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeStop {
    pub stop_id: String,
    pub workspace_id: WorkspaceId,
    pub home_id: HomeId,
    pub reason: HomeStopReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orphaned_at: Option<String>,
}

impl HomeStop {
    #[must_use]
    pub fn home(&self) -> HomeRef {
        HomeRef {
            workspace_id: self.workspace_id.clone(),
            home_id: self.home_id.clone(),
        }
    }

    /// The `orphanedAt` a `moved` stop must carry: a safe ref component.
    /// `None` for a `retired` stop, or a `moved` one without a valid one.
    #[must_use]
    pub fn orphaned(&self) -> Option<&str> {
        match self.reason {
            HomeStopReason::Moved => self
                .orphaned_at
                .as_deref()
                .filter(|at| valid_orphaned_at(at)),
            HomeStopReason::Retired => None,
        }
    }
}

/// Whether `at` may name a `home/orphaned/<at>/` ref directory: 1 to 64
/// ASCII letters, digits, `-` or `_` (always a valid ref component).
#[must_use]
pub fn valid_orphaned_at(at: &str) -> bool {
    !at.is_empty()
        && at.len() <= 64
        && at
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

/// The backend's durable record of a pending [`HomeStop`] (node-link.md
/// "Home final stop"): written in the same transaction that archives or
/// deletes the workspace or switches its home, resent after every bind of
/// `node_id` until acknowledged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HomeStopRecord {
    pub workspace_id: WorkspaceId,
    pub home_id: HomeId,
    pub node_id: String,
    pub stop_id: String,
    pub reason: HomeStopReason,
    /// `moved`: the `home/orphaned/<orphanedAt>/` directory.
    pub orphaned_at: Option<String>,
    pub recorded_at: String,
}

impl HomeStopRecord {
    /// A new stop of `home_id` on `node_id` recorded at `now` (RFC 3339):
    /// a `moved` one gets its `orphanedAt` from `now`.
    #[must_use]
    pub fn new(
        workspace_id: WorkspaceId,
        home_id: HomeId,
        node_id: String,
        reason: HomeStopReason,
        now: &str,
    ) -> Self {
        Self {
            workspace_id,
            home_id,
            node_id,
            stop_id: uuid::Uuid::new_v4().to_string(),
            reason,
            orphaned_at: (reason == HomeStopReason::Moved).then(|| orphaned_at_of(now)),
            recorded_at: now.to_owned(),
        }
    }

    /// The frame that sends this stop.
    #[must_use]
    pub fn frame(&self) -> HomeStop {
        HomeStop {
            stop_id: self.stop_id.clone(),
            workspace_id: self.workspace_id.clone(),
            home_id: self.home_id.clone(),
            reason: self.reason,
            orphaned_at: self.orphaned_at.clone(),
        }
    }
}

/// The `orphanedAt` of a move recorded at `now` (RFC 3339): its UTC time
/// to the second in the ISO 8601 basic form `YYYYMMDDTHHMMSSZ`, a valid
/// ref component. An unreadable `now` falls back to the current time.
#[must_use]
pub fn orphaned_at_of(now: &str) -> String {
    let at = crate::clock::parse_iso(now).unwrap_or_else(time::OffsetDateTime::now_utc);
    let at = at.to_offset(time::UtcOffset::UTC);
    format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        at.year(),
        u8::from(at.month()),
        at.day(),
        at.hour(),
        at.minute(),
        at.second()
    )
}

/// How a [`HomeStop`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HomeStopOutcome {
    /// The checkout is gone (or was never here).
    Removed,
    /// The checkout stays: its push or removal failed; the next resend
    /// tries again.
    Failed,
}

/// What a `moved` home's last push sent to `home/orphaned/<orphanedAt>/`.
/// The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeOrphaned {
    pub head: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wip: Option<String>,
}

/// Machine to backend (nodeProtocol 19): the answer to a [`HomeStop`].
/// The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeStopAck {
    pub stop_id: String,
    pub workspace_id: WorkspaceId,
    pub home_id: HomeId,
    pub outcome: HomeStopOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orphaned: Option<HomeOrphaned>,
}

/// How a [`HomePush`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HomePushOutcome {
    Pushed,
    Failed,
}

/// Machine to backend (nodeProtocol 19): the answer to a [`HomePush`]:
/// the pushed commits, or `error` on `failed`. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomePushReply {
    pub request_id: LinkId,
    pub workspace_id: WorkspaceId,
    pub home_id: HomeId,
    pub outcome: HomePushOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wip: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// How a [`PtyOpen`] runs its process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PtyMode {
    /// An interactive terminal on a PTY.
    Terminal,
    /// `host.execStream`: the command on pipes, stdout and stderr apart.
    Exec,
}

/// One environment variable a [`PtyOpen`] adds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PtyEnvVar {
    pub key: String,
    pub value: String,
}

/// Backend to machine (nodeProtocol 19): start a terminal (or an exec
/// process) in a home checkout; from nodeProtocol 29 also in a remote
/// agent's checkout or the machine user's home directory. Exactly one of
/// `home_id`, `agent_id` and `machine` is set. The body is closed. `Debug` leaves out the
/// command and the environment values, which can hold tokens.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PtyOpen {
    pub terminal_id: String,
    pub workspace_id: WorkspaceId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home_id: Option<HomeId>,
    /// nodeProtocol 29: the remote agent whose checkout the terminal runs in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// nodeProtocol 29: the machine user's home directory.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub machine: bool,
    pub mode: PtyMode,
    /// Relative to the target's directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<PtyEnvVar>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cols: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u16>,
}

impl std::fmt::Debug for PtyOpen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PtyOpen")
            .field("terminal_id", &self.terminal_id)
            .field("workspace_id", &self.workspace_id)
            .field("home_id", &self.home_id)
            .field("agent_id", &self.agent_id)
            .field("machine", &self.machine)
            .field("mode", &self.mode)
            .field("cwd", &self.cwd)
            .field("command", &self.command.as_ref().map(|_| "…"))
            .field(
                "env",
                &self
                    .env
                    .iter()
                    .map(|var| var.key.as_str())
                    .collect::<Vec<_>>(),
            )
            .field("cols", &self.cols)
            .field("rows", &self.rows)
            .finish()
    }
}

/// Where a [`PtyOpen`] runs its process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PtyTarget {
    Home(HomeRef),
    Agent(AgentId),
    Machine,
}

impl PtyOpen {
    /// The target the frame names, when it names exactly one.
    #[must_use]
    pub fn target(&self) -> Option<PtyTarget> {
        match (&self.home_id, &self.agent_id, self.machine) {
            (Some(home_id), None, false) => Some(PtyTarget::Home(HomeRef {
                workspace_id: self.workspace_id.clone(),
                home_id: home_id.clone(),
            })),
            (None, Some(agent_id), false) => Some(PtyTarget::Agent(agent_id.clone())),
            (None, None, true) => Some(PtyTarget::Machine),
            _ => None,
        }
    }

    /// The home this terminal runs in, when it runs in one.
    #[must_use]
    pub fn home(&self) -> Option<HomeRef> {
        match self.target() {
            Some(PtyTarget::Home(home)) => Some(home),
            _ => None,
        }
    }
}

/// Backend to machine (nodeProtocol 19): input for a terminal, base64.
/// `Debug` leaves out the input, which can hold a password.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PtyInput {
    pub terminal_id: String,
    pub data: String,
}

/// Backend to machine (nodeProtocol 19): a terminal's new size.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PtyResize {
    pub terminal_id: String,
    pub cols: u16,
    pub rows: u16,
}

/// Backend to machine (nodeProtocol 19): end a terminal's process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PtyKill {
    pub terminal_id: String,
}

/// Backend to machine (nodeProtocol 19): every `ptyOutput` of the
/// terminal through `seq` has arrived.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PtyAck {
    pub terminal_id: String,
    pub seq: u64,
}

impl std::fmt::Debug for PtyInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PtyInput")
            .field("terminal_id", &self.terminal_id)
            .field("len", &self.data.len())
            .finish_non_exhaustive()
    }
}

/// Which pipe an exec-mode [`PtyOutput`] came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PtyStream {
    Stdout,
    Stderr,
}

/// Machine to backend (nodeProtocol 19): the next piece of a terminal's
/// output, base64, `seq` counting from 0 per terminal. `Debug` leaves out
/// the output.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PtyOutput {
    pub terminal_id: String,
    pub seq: u64,
    pub data: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<PtyStream>,
}

impl std::fmt::Debug for PtyOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PtyOutput")
            .field("terminal_id", &self.terminal_id)
            .field("seq", &self.seq)
            .field("len", &self.data.len())
            .field("stream", &self.stream)
            .finish_non_exhaustive()
    }
}

/// Machine to backend (nodeProtocol 19): a terminal's process ended, or
/// (`error`, no `exitCode`) never started.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PtyExited {
    pub terminal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Why the process ended, when known ([`EXIT_REASON_PROTOCOL`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_reason: Option<crate::ExitReason>,
}

/// The largest raw chunk one [`PtyOutput`] carries, before base64.
pub const MAX_PTY_OUTPUT_BYTES: usize = 32 * 1024;

/// The most unacknowledged terminal output a machine keeps per terminal;
/// past it the terminal's reader waits for acknowledgements.
pub const PTY_UNACKED_BYTES: usize = 4 * 1024 * 1024;

/// The wire methods a [`HomeCall`] may name (nodeProtocol 19): the machine
/// answers each as the method of that name does on a regular daemon,
/// against the home checkout. The `file.attachmentUpload.*` methods carry
/// an attachment too large for one `file.placeAttachment` in pieces. Sorted.
pub const HOME_METHODS: &[&str] = &[
    "accept-changes.execute",
    "accept-changes.getStatus",
    "accept-changes.prepare",
    "file-tracking.getAgentLocks",
    "file-tracking.getChanges",
    "file-tracking.loadCommits",
    "file-tracking.stage",
    "file-tracking.unstage",
    "file.attachmentUpload.abort",
    "file.attachmentUpload.begin",
    "file.attachmentUpload.chunk",
    "file.attachmentUpload.commit",
    "file.delete",
    "file.exists",
    "file.getAttachmentInfo",
    "file.list",
    "file.mkdir",
    "file.placeAttachment",
    "file.read",
    "file.readChunk",
    "file.rename",
    "file.stat",
    "file.tree",
    "file.write",
    "git.agentCommit",
    "git.branchDiff",
    "git.branchStatus",
    "git.changes",
    "git.checkMergeConflicts",
    "git.checkoutBranch",
    "git.commitDetails",
    "git.commits",
    "git.createBranch",
    "git.diffs",
    "git.discard",
    "git.fetch",
    "git.getBranches",
    "git.numstat",
    "git.pull",
    "git.renameBranch",
    "git.showFile",
    "git.showFileChunk",
    "git.stage",
    "git.stageHunk",
    "git.status",
    "git.unstage",
    "git.unstageHunk",
    "host.exec",
    "search.codebase",
    "search.fileNames",
    "search.inFiles",
];

/// The error a [`HomeCallReply`] carries when the result does not fit one
/// frame (`-32603`).
pub const HOME_REPLY_TOO_LARGE: &str = "home-reply-too-large";

/// The [`HomeCall`] param the backend adds to a call with a `gitRootId`:
/// the registered root's path in the home checkout.
pub const GIT_ROOT_PATH_PARAM: &str = "gitRootPath";

/// A call's git root is outside the workspace checkout (`-32602`).
pub const HOME_ROOT_OUTSIDE_CHECKOUT: &str = "home-root-outside-checkout";

/// The home checkout has no git repository at `gitRootPath` (`-32602`).
pub const HOME_ROOT_MISSING: &str = "home-root-missing";

/// The home's machine does not read `gitRootPath` (`-32602`).
pub const HOME_ROOT_UNSUPPORTED: &str = "home-root-unsupported";

/// Backend to machine (nodeProtocol 19, rpc lane): run one wire method of
/// [`HOME_METHODS`] against a home checkout. The body is closed. `Debug`
/// leaves out `params`, which can hold file contents and commands.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeCall {
    pub request_id: LinkId,
    pub workspace_id: WorkspaceId,
    pub home_id: HomeId,
    pub method: String,
    /// The wire method's own params; `workspaceId` names nothing on the
    /// machine and is replaced there.
    pub params: serde_json::Map<String, Value>,
    pub timeout_ms: u64,
}

impl std::fmt::Debug for HomeCall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HomeCall")
            .field("request_id", &self.request_id)
            .field("workspace_id", &self.workspace_id)
            .field("home_id", &self.home_id)
            .field("method", &self.method)
            .field("timeout_ms", &self.timeout_ms)
            .finish_non_exhaustive()
    }
}

impl HomeCall {
    /// The home this call runs in.
    #[must_use]
    pub fn home(&self) -> HomeRef {
        HomeRef {
            workspace_id: self.workspace_id.clone(),
            home_id: self.home_id.clone(),
        }
    }
}

/// Backend to machine (nodeProtocol 19, rpc lane): end the [`HomeCall`]
/// `request_id`; it is not answered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeCallCancel {
    pub request_id: LinkId,
}

/// How a [`HomeCall`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum HomeCallOutcome {
    Ok,
    Err,
}

/// A [`HomeCall`]'s JSON-RPC error, as the wire method answers it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeCallError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// Why a call routed to the home did not succeed: refused or failed here
/// (the home unreachable, a path outside the checkout), or the wire
/// method's own error from the machine, passed on unchanged.
#[derive(Debug)]
pub enum HomeCallFailure {
    Local(crate::Error),
    Home(HomeCallError),
}

impl From<crate::Error> for HomeCallFailure {
    fn from(error: crate::Error) -> Self {
        Self::Local(error)
    }
}

/// Machine to backend (nodeProtocol 19, rpc lane): the answer to a
/// [`HomeCall`]: the wire method's `result`, or its `error`. `Debug`
/// leaves out the result.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeCallReply {
    pub request_id: LinkId,
    pub outcome: HomeCallOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<HomeCallError>,
}

impl std::fmt::Debug for HomeCallReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HomeCallReply")
            .field("request_id", &self.request_id)
            .field("outcome", &self.outcome)
            .field("error", &self.error.as_ref().map(|e| e.code))
            .finish_non_exhaustive()
    }
}

impl HomeCallReply {
    /// An `ok` reply carrying `result`.
    #[must_use]
    pub fn ok(request_id: LinkId, result: Value) -> Self {
        Self {
            request_id,
            outcome: HomeCallOutcome::Ok,
            result: Some(result),
            error: None,
        }
    }

    /// An `err` reply with `code`, `message` and `data`.
    #[must_use]
    pub fn err(request_id: LinkId, code: i64, message: String, data: Option<Value>) -> Self {
        Self {
            request_id,
            outcome: HomeCallOutcome::Err,
            result: None,
            error: Some(HomeCallError {
                code,
                message,
                data,
            }),
        }
    }
}

/// The client event types a home relays in [`HomeEvents`] (monorepo
/// `docs/protocol/node-link.md`, "File and git events of a home").
pub const HOME_EVENT_TYPES: &[&str] = &[
    "file:changed",
    "file:created",
    "file:deleted",
    "git:commit",
    "git:pull",
    "changes:git-status",
];

/// The most events one [`HomeEvents`] carries.
pub const MAX_HOME_EVENTS: usize = 256;

/// Machine to backend (nodeProtocol 19, script lane): file and git events
/// of a home checkout, oldest first, for the backend to publish to its
/// clients. Best effort: no `seq`, no ack. The body is closed. `Debug`
/// leaves out the events' data.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HomeEvents {
    pub workspace_id: WorkspaceId,
    pub home_id: HomeId,
    pub events: Vec<HomeEvent>,
}

impl std::fmt::Debug for HomeEvents {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HomeEvents")
            .field("workspace_id", &self.workspace_id)
            .field("home_id", &self.home_id)
            .field(
                "events",
                &self
                    .events
                    .iter()
                    .map(|event| event.event_type.as_str())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl HomeEvents {
    /// The home these events are of.
    #[must_use]
    pub fn home(&self) -> HomeRef {
        HomeRef {
            workspace_id: self.workspace_id.clone(),
            home_id: self.home_id.clone(),
        }
    }
}

/// One event of a [`HomeEvents`]: a client event's `type` and `data`.
/// `type` is kept as sent, so a backend drops a type it does not relay
/// instead of the whole frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HomeEvent {
    #[serde(rename = "type")]
    pub event_type: String,
    pub data: Value,
}

/// [`LaunchCommand::checkout_of`]: the agent whose checkout a sub-agent
/// works in (nodeProtocol 13, a string on the wire), or the workspace's
/// home checkout (nodeProtocol 19, an object).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CheckoutOf {
    Agent(AgentId),
    Home(HomeRef),
}

impl CheckoutOf {
    /// The owning agent, for an agent's checkout.
    #[must_use]
    pub fn agent(&self) -> Option<&AgentId> {
        match self {
            Self::Agent(agent) => Some(agent),
            Self::Home(_) => None,
        }
    }

    /// The home, for the home checkout.
    #[must_use]
    pub fn home(&self) -> Option<&HomeRef> {
        match self {
            Self::Agent(_) => None,
            Self::Home(home) => Some(home),
        }
    }
}

impl From<AgentId> for CheckoutOf {
    fn from(agent: AgentId) -> Self {
        Self::Agent(agent)
    }
}

/// Which quick action a [`OneShot`] runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OneShotOperation {
    /// `agent.completeOnce`.
    Complete,
    /// `agent.enhancePrompt` (auggie only).
    Enhance,
}

/// The effort candidates of a completion, resolved on the machine against
/// its own live model with the §5.32 rules. The body is closed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EffortCandidates {
    /// The request's own `reasoningEffort`: refused when unsupported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested: Option<String>,
    /// The saved quick-action values, tried in order; unsupported ones are
    /// skipped.
    #[serde(default)]
    pub saved: Vec<String>,
}

/// The inputs of a `complete` one-shot. The body is closed.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OneShotCompleteInput {
    /// The base provider id, for example `claude-code`.
    pub provider_id: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<EffortCandidates>,
}

/// `agent.enhancePrompt`'s mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EnhanceMode {
    Enhance,
    Layout,
}

impl EnhanceMode {
    /// The wire spelling.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Enhance => "enhance",
            Self::Layout => "layout",
        }
    }
}

/// The inputs of an `enhance` one-shot. The body is closed.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OneShotEnhanceInput {
    pub prompt: String,
    pub mode: EnhanceMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
}

/// A one-shot's inputs, by operation.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum OneShotInput {
    Complete(OneShotCompleteInput),
    Enhance(OneShotEnhanceInput),
}

impl std::fmt::Debug for OneShotCompleteInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OneShotCompleteInput")
            .field("provider_id", &self.provider_id)
            .field("model", &self.model)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for OneShotEnhanceInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OneShotEnhanceInput")
            .field("mode", &self.mode)
            .field("model", &self.model)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for OneShotInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Complete(input) => input.fmt(f),
            Self::Enhance(input) => input.fmt(f),
        }
    }
}

/// Backend to machine (nodeProtocol 18): run one quick action with the
/// machine's own one-shot route. No agent, lease or journal record is
/// made. The prompt and the overlay never reach a log. The body is closed,
/// and `input` must be the inputs of `operation`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", try_from = "RawOneShot")]
pub struct OneShot {
    pub request_id: LinkId,
    pub operation: OneShotOperation,
    pub input: OneShotInput,
    /// The selected profile's environment, resolved on the backend, as for
    /// a launch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_env: Option<LaunchProfileEnv>,
    /// What is left of the method's timeout, at most 120000.
    pub timeout_ms: u64,
}

/// [`OneShot`] as decoded, before `input` is checked against `operation`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawOneShot {
    request_id: LinkId,
    operation: OneShotOperation,
    input: Value,
    #[serde(default)]
    profile_env: Option<LaunchProfileEnv>,
    timeout_ms: u64,
}

impl TryFrom<RawOneShot> for OneShot {
    type Error = String;

    fn try_from(raw: RawOneShot) -> std::result::Result<Self, Self::Error> {
        let input = match raw.operation {
            OneShotOperation::Complete => {
                serde_json::from_value(raw.input).map(OneShotInput::Complete)
            }
            OneShotOperation::Enhance => {
                serde_json::from_value(raw.input).map(OneShotInput::Enhance)
            }
        }
        .map_err(|error| format!("oneShot input does not match its operation: {error}"))?;
        Ok(Self {
            request_id: raw.request_id,
            operation: raw.operation,
            input,
            profile_env: raw.profile_env,
            timeout_ms: raw.timeout_ms,
        })
    }
}

/// Backend to machine (nodeProtocol 18): end a running one-shot. The body
/// is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OneShotCancel {
    pub request_id: LinkId,
}

/// How a [`OneShot`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OneShotOutcome {
    Ok,
    /// The machine cannot run it (`provider-disabled`, `cli-missing`,
    /// `no-capacity`, `gate-closed`).
    Unavailable,
    /// It started and failed (`timeout`, `adapter-failed`, `auth-required`,
    /// `quota`, `effort-unsupported`).
    Failed,
    Cancelled,
}

/// A one-shot's failure: a fixed `code` and a message for the user.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OneShotFailure {
    pub code: String,
    pub message: String,
}

/// Machine to backend (nodeProtocol 18): the one answer to a [`OneShot`].
/// The body is closed.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OneShotReply {
    pub request_id: LinkId,
    pub outcome: OneShotOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<OneShotFailure>,
}

impl std::fmt::Debug for OneShotReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OneShotReply")
            .field("request_id", &self.request_id)
            .field("outcome", &self.outcome)
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl OneShotReply {
    /// An `unavailable` or `failed` reply with `code` and `message`.
    #[must_use]
    pub fn refused(
        request_id: LinkId,
        outcome: OneShotOutcome,
        code: &str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            request_id,
            outcome,
            text: None,
            error: Some(OneShotFailure {
                code: code.to_owned(),
                message: message.into(),
            }),
        }
    }
}

/// The first protocol with the backend's forge token on the machine: the
/// [`LinkFrame::ForgeToken`] / [`LinkFrame::ForgeTokenReply`] frames and
/// [`LaunchCommand::forge`]. The backend sends neither on a link that
/// negotiated less, and its agents there start without `GH_TOKEN`.
pub const FORGE_TOKEN_PROTOCOL: u32 = 15;

/// The first protocol with agent secrets held on the machine:
/// [`LinkHello::head_session`] and the [`LinkFrame::SecretPut`] /
/// [`LinkFrame::SecretForget`] / [`LinkFrame::SecretList`] /
/// [`LinkFrame::SecretReply`] frames. Neither side sends them on a link that
/// negotiated less, and a remote agent there has no `ws.secret`.
pub const SECRETS_PROTOCOL: u32 = 14;

/// The first protocol with the user MCP server proxies:
/// [`LaunchCommand::mcp_proxies`] and the internal `mcp.proxy.*` frames.
/// Head sends neither on a link that negotiated less (an older machine
/// would ignore the proxies and start the agent without them).
pub const MCP_PROXY_PROTOCOL: u32 = 11;

/// The first protocol with the machine's skills: the [`JournalBody::Skills`]
/// record and the [`LinkFrame::Skills`] / [`LinkFrame::SkillsReply`] query.
/// Neither side sends them on a link that negotiated less.
pub const SKILLS_PROTOCOL: u32 = 12;

/// The first protocol with the prepared checkout: [`LaunchCommand::checkout`]
/// and module git remotes (`intent://ws/<ws>/agents/<agent>/modules/<key>`).
/// Head sends neither on a link that negotiated less, and refuses a module
/// session there. The machine runs [`PreparedCheckout::setup`] in a fresh
/// checkout before the agent starts.
pub const PREPARED_CHECKOUT_PROTOCOL: u32 = 10;

/// The first protocol with sub-agent checkouts: [`LaunchCommand::checkout_of`]
/// (a sub-agent works in its parent's checkout on the same machine) and the
/// [`LinkFrame::PushWip`] / [`LinkFrame::PushWipReply`] frames (the parent's
/// machine pushes its work now, for a sub-agent on another machine).
pub const SHARED_CHECKOUT_PROTOCOL: u32 = 13;

/// Whether this build offers the prepared checkout: only then does a
/// workspace that needs one refuse older machines, and do placed agents
/// show their submodule pins.
#[must_use]
pub const fn offers_prepared_checkout() -> bool {
    NODE_LINK_PROTOCOLS.max >= PREPARED_CHECKOUT_PROTOCOL
}

/// The first protocol with the saved-script frames (`scriptStart`,
/// `scriptStop`, `scriptStarted`, `scriptOutput`, `scriptExited`). Neither
/// side sends one on a link that negotiated less; every later protocol has
/// them too, so gates compare with `>=`.
pub const SCRIPT_PROTOCOL: u32 = 8;

/// An inclusive range of node-link protocol versions a peer speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProtocolRange {
    pub min: u32,
    pub max: u32,
}

impl ProtocolRange {
    /// Whether `version` is in the range.
    #[must_use]
    pub fn contains(self, version: u32) -> bool {
        self.min <= version && version <= self.max
    }

    /// The highest version both ranges contain, or `None` when they do not
    /// overlap (or either is empty).
    #[must_use]
    pub fn highest_common(self, peer: Self) -> Option<u32> {
        let version = self.max.min(peer.max);
        (self.contains(version) && peer.contains(version)).then_some(version)
    }
}

impl std::fmt::Display for ProtocolRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.min == self.max {
            write!(f, "{}", self.min)
        } else {
            write!(f, "{}-{}", self.min, self.max)
        }
    }
}

/// The link frame types a backend holding an executor credential may send
/// to the machine on `/node/link`, by their wire `type` tag: binding,
/// liveness, agent control, journal acks, the capabilities request,
/// responses to the machine's forwarded `workspace.call` requests, starting
/// and stopping script runs (protocol 8), the skills query (protocol 12),
/// the push request (protocol 13), the agent secret frames (protocol 14),
/// the forge token (protocol 15), checkout reads (protocol 16), quick
/// actions (protocol 18), the home and terminal frames (protocol 19),
/// setup retry (protocol 22), delegated node invites (protocol 25), and
/// stopping provider background workers (protocol 26). Nothing else is
/// admitted from an executor credential; machine-to-backend frames and
/// `cancelRequest` are refused. Git sessions use the separate `/node/git`
/// connection, admitted per binding. Sorted;
/// [`LinkFrame::admitted_from_executor`] is the typed form.
pub const EXECUTOR_LINK_REQUESTS: &[&str] = &[
    "ack",
    "cancel",
    "capabilities",
    "checkoutRead",
    "forgeToken",
    "heartbeat",
    "heartbeatReply",
    "hello",
    "homeCall",
    "homeCallCancel",
    "homeOpen",
    "homePush",
    "homeStop",
    "launch",
    "nodeInvite",
    "oneShot",
    "oneShotCancel",
    "prompt",
    "ptyAck",
    "ptyInput",
    "ptyKill",
    "ptyOpen",
    "ptyResize",
    "pushWip",
    "response",
    "scriptStart",
    "scriptStop",
    "secretForget",
    "secretList",
    "secretPut",
    "setupRetry",
    "skills",
    "steer",
    "stop",
    "workerStop",
];

/// Largest encoded frame either side sends or accepts.
pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;

/// Who owns a node, and which link generation is current. The node persists
/// its current binding; head increments `generation` for every new link.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LeaseBinding {
    pub head_id: String,
    pub node_id: String,
    pub lease_id: String,
    pub generation: NodeCounter,
}

/// The node's answer to a bind offer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BindDecision {
    /// Accept: persist `offered` and close any older connection.
    Accept,
    /// The offer is addressed to a different node.
    WrongNode,
    /// Another head owns this node. Moving a node to a new head is a manual
    /// reset of the node's binding file.
    OtherHead,
    /// The offer's generation is not newer than the current one.
    Stale { current: NodeCounter },
}

impl LeaseBinding {
    /// Decide whether `offered` replaces `current`, the node's persisted
    /// binding (`None` before its first bind). Only the owning head may bind,
    /// and only with a strictly higher generation, so a replayed or delayed
    /// bind can never take the node back from a newer link.
    #[must_use]
    pub fn decide(node_id: &str, current: Option<&Self>, offered: &Self) -> BindDecision {
        if offered.node_id != node_id {
            return BindDecision::WrongNode;
        }
        match current {
            Some(current) if current.head_id != offered.head_id => BindDecision::OtherHead,
            Some(current) if offered.generation <= current.generation => BindDecision::Stale {
                current: current.generation,
            },
            None | Some(_) => BindDecision::Accept,
        }
    }

    /// Head's dispatch check: a frame from `self` may act only while it is
    /// still the current binding.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidParams`] `node-link-stale` when the binding was
    /// replaced (a newer generation or a different lease).
    pub fn ensure_current(&self, current: &Self) -> Result<()> {
        if self == current {
            Ok(())
        } else {
            Err(Error::InvalidParams("node-link-stale".into()))
        }
    }
}

/// First frame, head to node. Within a protocol version unknown members are
/// ignored, so a later optional addition does not break an older peer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkHello {
    /// The versions head speaks; the node picks the highest common one.
    pub protocol: ProtocolRange,
    pub intentd_version: String,
    pub binding: LeaseBinding,
    /// Highest journal sequence head has ingested; the node replays
    /// everything after it.
    pub acked_seq: NodeCounter,
    /// nodeProtocol 9: the agents recorded on this lease, those with a
    /// pending final stop included. The machine removes every checkout of
    /// this backend's agents that is neither listed nor running.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lease_agents: Vec<AgentId>,
    /// nodeProtocol 14: picked once per backend process start. The machine
    /// drops every agent secret it holds for this credential when a hello
    /// brings a different (or no) session: a backend restart ends them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_session: Option<String>,
    /// nodeProtocol 19: the homes the backend expects on this machine. The
    /// bind-time sweep keeps exactly these home checkouts; absent (an older
    /// backend), it removes none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_homes: Option<Vec<HomeRef>>,
}

/// The node's reply to an accepted [`LinkHello`]: the negotiated protocol
/// version, the agents it is running for this binding (so head can stop
/// agents it does not claim), its capabilities report and its current
/// routes, which the backend stores so a changed address repairs itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkWelcome {
    /// The version the node chose: the highest both peers speak.
    pub protocol: u32,
    pub node_id: String,
    pub running_agents: Vec<AgentId>,
    pub capabilities: MachineCapabilities,
    /// Direct hosts the machine can be dialed on.
    pub hosts: Vec<String>,
    /// The machine's tailcat address, when tailcat is on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tc_address: Option<String>,
}

/// What a machine can run, reported in the welcome and on request: its
/// platform and intentd version, its shared agent limits, and each
/// provider's sign-in status and models. A snapshot taken at `observed_at`.
/// The report is advisory, never a reservation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineCapabilities {
    pub platform: AgentPlatform,
    pub intentd_version: String,
    /// nodeProtocol 19: `false` when the machine may not hold workspace
    /// homes (`remoteAgents.allowHomes` off); absent means it may.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub homes: Option<bool>,
    pub capacity: MachineCapacity,
    /// The whole host's CPU and memory use (node-link.md "Resources").
    /// Optional: an older machine omits it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<HostResources>,
    pub providers: Vec<ProviderCapability>,
    /// The providers left out of `providers` because the machine's own
    /// `providers.enabled` switches them off, so a backend can tell one
    /// switched off there from one not installed. An id is never in both
    /// lists. Optional: an older machine omits it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_providers: Vec<String>,
    pub observed_at: String,
}

/// The whole host's CPU and memory use: every process, not only agents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostResources {
    /// CPU use across all cores, 0-100, smoothed over the last few
    /// seconds; absent until a second sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_percent: Option<u8>,
    /// Physical memory in use.
    pub memory_used_bytes: u64,
    /// Physical memory installed.
    pub memory_total_bytes: u64,
    /// The 1-minute load average per logical CPU, × 100 (100 = one
    /// runnable task per CPU; can pass 100). Absent where the platform has
    /// none (Windows) and from older machines.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub load_average_percent: Option<u16>,
}

impl HostResources {
    /// Memory in use as a whole percentage of the total (0 when unknown).
    #[must_use]
    pub fn memory_percent(&self) -> u8 {
        if self.memory_total_bytes == 0 {
            return 0;
        }
        let percent = u128::from(self.memory_used_bytes.min(self.memory_total_bytes)) * 100
            / u128::from(self.memory_total_bytes);
        u8::try_from(percent).unwrap_or(100)
    }

    /// Whether `self` moved far enough from `reported` to push: CPU, load
    /// average or memory by `threshold` points or more, or CPU or load
    /// average newly known.
    #[must_use]
    pub fn moved_from(&self, reported: Option<&Self>, threshold: u8) -> bool {
        let Some(reported) = reported else {
            return true;
        };
        let cpu = match (self.cpu_percent, reported.cpu_percent) {
            (Some(now), Some(then)) => now.abs_diff(then) >= threshold,
            (Some(_), None) => true,
            _ => false,
        };
        let load = match (self.load_average_percent, reported.load_average_percent) {
            (Some(now), Some(then)) => now.abs_diff(then) >= u16::from(threshold),
            (Some(_), None) => true,
            _ => false,
        };
        cpu || load || self.memory_percent().abs_diff(reported.memory_percent()) >= threshold
    }
}

/// A machine's shared agent limits and their use, counting local and
/// remote agents together.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineCapacity {
    /// Agents counted against the cap, local and remote.
    pub running_agents: u32,
    /// The effective `agents.maxConcurrent`.
    pub agent_cap: u32,
    /// Aggregate memory charged to running agents.
    pub charged_memory_bytes: u64,
    /// The effective `agents.memoryBudgetMb` in bytes; absent when
    /// unlimited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_budget_bytes: Option<u64>,
    /// Idle local agents whose processes the machine takes back before it
    /// refuses a launch. An older machine omits it (0).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub reclaimable_agents: u32,
    /// Whether the host's available memory is below the machine's reserve:
    /// the memory budget denies only then. An older machine omits it, and
    /// the budget is then read as binding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_memory_short: Option<bool>,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes a reference"
)]
fn is_zero(count: &u32) -> bool {
    *count == 0
}

impl MachineCapacity {
    /// The limit this report says would refuse a launch, after the machine
    /// takes back its idle local agents: none while any is idle, and the
    /// memory budget only while the host is short and an agent is running
    /// (the machine's budget always admits with nothing running).
    #[must_use]
    pub fn refusal(&self) -> Option<CapacityRefusal> {
        if self.reclaimable_agents > 0 {
            return None;
        }
        if self.running_agents >= self.agent_cap {
            return Some(CapacityRefusal::Count {
                running_agents: self.running_agents,
                agent_cap: self.agent_cap,
            });
        }
        self.memory_budget_bytes
            .filter(|budget| {
                self.running_agents > 0
                    && self.charged_memory_bytes >= *budget
                    && self.host_memory_short != Some(false)
            })
            .map(|budget| CapacityRefusal::Memory {
                charged_memory_bytes: self.charged_memory_bytes,
                memory_budget_bytes: budget,
            })
    }
}

impl MachineCapabilities {
    /// A report with no agents running, no memory charged or budgeted and
    /// no providers.
    #[must_use]
    pub fn new(
        platform: AgentPlatform,
        intentd_version: impl Into<String>,
        agent_cap: u32,
        observed_at: impl Into<String>,
    ) -> Self {
        Self {
            platform,
            intentd_version: intentd_version.into(),
            homes: None,
            capacity: MachineCapacity {
                running_agents: 0,
                agent_cap,
                charged_memory_bytes: 0,
                memory_budget_bytes: None,
                reclaimable_agents: 0,
                host_memory_short: None,
            },
            resources: None,
            providers: Vec::new(),
            disabled_providers: Vec::new(),
            observed_at: observed_at.into(),
        }
    }
}

/// One provider on a machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderCapability {
    pub id: String,
    /// Whether the provider is shown in the machine's own provider list.
    pub visible: bool,
    pub status: ProviderStatus,
    pub models: Vec<String>,
    /// Display names by model id, for the models the machine named. Absent
    /// from an older machine and for a model it gave no name.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub model_labels: std::collections::BTreeMap<String, String>,
    /// Supported reasoning effort levels by model id, for models that
    /// advertise them. Absent from an older machine and when no model has
    /// effort levels.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub model_effort_levels: std::collections::BTreeMap<String, Vec<String>>,
    /// The model list is a cached one the machine could not refresh.
    pub models_stale: bool,
}

impl ProviderCapability {
    /// A visible, non-stale provider entry with no model labels or effort
    /// levels.
    #[must_use]
    pub fn new(
        id: impl Into<String>,
        status: ProviderStatus,
        models: impl IntoIterator<Item: AsRef<str>>,
    ) -> Self {
        Self {
            id: id.into(),
            visible: true,
            status,
            models: models.into_iter().map(|m| m.as_ref().to_owned()).collect(),
            model_labels: std::collections::BTreeMap::new(),
            model_effort_levels: std::collections::BTreeMap::new(),
            models_stale: false,
        }
    }

    /// Set whether the provider is shown in the machine's own provider list.
    #[must_use]
    pub fn with_visible(mut self, visible: bool) -> Self {
        self.visible = visible;
        self
    }

    /// Set whether `models` is a cached list the machine could not refresh.
    #[must_use]
    pub fn with_models_stale(mut self, stale: bool) -> Self {
        self.models_stale = stale;
        self
    }
}

/// A provider's readiness on a machine, for its default account only.
/// `signed-in` / `signed-out` come from the provider's sign-in probe,
/// `auth-failed` from a launch without a profile that failed to
/// authenticate, `cli-missing` / `prerequisite-missing` from the machine's
/// model listing. `unknown` when the provider has no probe or it failed,
/// and for any status this build does not know. `disabled` is never in a
/// report's `providers`: the backend derives it, in `model-unavailable`, for
/// a provider the report names in `disabledProviders`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProviderStatus {
    SignedIn,
    SignedOut,
    AuthFailed,
    CliMissing,
    PrerequisiteMissing,
    Disabled,
    #[serde(other)]
    Unknown,
}

/// Check the protocol version a peer chose.
///
/// # Errors
///
/// [`Error::InvalidParams`] `node-link-version-mismatch` naming both sides.
pub fn ensure_protocol(peer: u32) -> Result<()> {
    if NODE_LINK_PROTOCOLS.contains(peer) {
        Ok(())
    } else {
        Err(Error::InvalidParams(format!(
            "node-link-version-mismatch: peer speaks {peer}, this daemon {NODE_LINK_PROTOCOLS}"
        )))
    }
}

/// Head asks the node to start an agent. Every member below is part of
/// protocol 6; later additions must be optional with defaults.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchCommand {
    pub agent_id: AgentId,
    pub workspace_id: WorkspaceId,
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// The session's reasoning effort, applied after the model as a local
    /// session's is. Any protocol: an older machine ignores it and runs the
    /// provider's default effort.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// The commit head recorded as the agent's `base` ref; the node fetches
    /// it over the git connection and checks it out for the agent.
    pub base_commit: String,
    /// Names the node's checkout cache for the workspace's repository, so
    /// agents of one repository share fetched history. Opaque to the node.
    pub repo_key: String,
    /// The session's captured `agentFeatures` snapshot
    /// (`AgentFeaturesSettings`): the node gates the agent's `workspace_api`
    /// with it, as a local agent's bridge is gated.
    pub agent_features: Value,
    /// Whether the agent is a sub-agent (delegated or background), for the
    /// same top-level-only gates a local bridge applies.
    pub is_sub_agent: bool,
    /// The selected provider profile's environment overlay, or absent when
    /// no profile is selected and the node uses its own provider login.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_env: Option<LaunchProfileEnv>,
    /// What the node prepares in the checkout before the agent starts; sent
    /// only on a link of [`PREPARED_CHECKOUT_PROTOCOL`] or later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout: Option<PreparedCheckout>,
    /// The user MCP servers the provider sees, each proxied to head's MCP
    /// hub; sent only on a link of [`MCP_PROXY_PROTOCOL`] or later.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_proxies: Vec<McpProxy>,
    /// Head put the condensed `workspace_api` reference in the agent's
    /// instructions, so the node serves the compact description that points
    /// at it. Absent (an older head): the full description.
    #[serde(default, skip_serializing_if = "is_false")]
    pub compact_tool_descriptions: bool,
    /// The agent whose checkout on the machine this agent works in (its
    /// owner), or the workspace's home checkout; the launch then carries no
    /// `checkout`. Sent only on a link of [`SHARED_CHECKOUT_PROTOCOL`] or
    /// later, and naming a home only on [`HOMES_PROTOCOL`] or later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout_of: Option<CheckoutOf>,
    /// A top-level agent's GitHub branch and remote. Sent only on a link of
    /// [`FORGE_TOKEN_PROTOCOL`] or later, never for a sub-agent or an agent
    /// sharing another agent's checkout; with a home checkout only on
    /// [`HOME_FORGE_PROTOCOL`] or later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forge: Option<ForgeLaunch>,
    /// The populated submodules of the agent's checkout whose own `origin`
    /// is on GitHub: the machine gives each that `origin`. Sent only with
    /// [`Self::forge`]; needs no protocol of its own: a machine from before
    /// ignores it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub forge_modules: Vec<ForgeFetchModule>,
    /// A sub-agent's route to the workspace's GitHub repository through the
    /// backend. Sent only on a link of [`FORGE_FETCH_PROTOCOL`] or later,
    /// only for a sub-agent, never with [`Self::forge`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forge_fetch: Option<ForgeFetchLaunch>,
    /// The workspace checkout's submodules a sub-agent also fetches
    /// through the backend, each on GitHub. Sent only with
    /// [`Self::forge_fetch`]; needs no protocol of its own: a machine from
    /// before ignores it and the sub-agent's submodules work as before.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub forge_fetch_modules: Vec<ForgeFetchModule>,
    /// The commit identity the backend resolves for the workspace's
    /// checkout at this start, for every agent; absent when none resolves.
    /// Needs no protocol: a machine from before ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_identity: Option<GitIdentity>,
    /// The name of this machine, sent when the agent's previous launch was
    /// on another machine (today, a new E2B sandbox): its first turn is
    /// told what came with it. Needs no protocol: a machine
    /// from before ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_machine: Option<MachineName>,
    /// The machine was stopped and started again from its disk (a
    /// Northflank resume or container restart) since this agent last ran
    /// there: its first turn is told what was kept and lost. Needs no
    /// protocol: a machine from before ignores it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub resumed_from_disk: bool,
    /// Whether the machine should try `session/load` on its recorded provider
    /// session before opening a new one: `Some(true)` on a disk resume or
    /// same-machine relaunch, `Some(false)` on a first launch or new-machine
    /// launch, and `None` from an older backend that predates the field (see
    /// [`Self::should_load_recorded_session`]). Needs no protocol: a machine
    /// from before ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub load_recorded_session: Option<bool>,
    /// The session's stamped harness version (`MAJOR.MINOR`): the machine
    /// builds the agent's `workspace_api` description for it. Absent (an
    /// older backend): the legacy description. Needs no protocol: a
    /// machine from before ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness_version: Option<String>,
    /// The provider session `_meta` the machine passes unchanged on
    /// `session/new` and `session/load`. Sent only on a link of
    /// [`SESSION_META_PROTOCOL`] or later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_meta: Option<LaunchSessionMeta>,
    /// The repository's warm script: a new checkout of the agent gets the
    /// ignored build output of the machine's warm template for the
    /// repository, which the machine builds with this script. Sent with
    /// [`Self::checkout`] when the repository has one. Needs no protocol:
    /// a machine from before ignores it and runs setup cold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm: Option<WarmCommand>,
    /// Display labels for the hosted agent, top-level `agentName` and
    /// `workspaceTitle` on the wire. Needs no protocol: a machine from
    /// before ignores them.
    #[serde(flatten)]
    pub labels: LaunchLabels,
}

/// [`LaunchCommand::warm`]: how the machine builds the repository's warm
/// template. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WarmCommand {
    /// The `cacheWarmScript` text of the workspace checkout.
    pub script: String,
    /// Hours after which the machine builds its template again
    /// (`workspace.repoCacheRefreshHours`, at least 1).
    pub refresh_hours: u32,
}

/// [`LaunchCommand::session_meta`]: the `_meta` of each way the machine
/// opens the provider session, each as the backend would send it for a
/// local session; absent for none.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchSessionMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new: Option<serde_json::Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub load: Option<serde_json::Map<String, Value>>,
}

/// [`LaunchCommand::labels`]: the agent's name and its workspace's title on
/// the backend, sent on every launch so the machine can name the agents it
/// hosts. Display only: never identity, routing or authorization.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchLabels {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "accept_label"
    )]
    pub agent_name: Option<Box<str>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "accept_label"
    )]
    pub workspace_title: Option<Box<str>>,
}

impl LaunchLabels {
    /// Longest label, in UTF-8 bytes.
    pub const MAX_BYTES: usize = 256;

    /// The backend's labels: each trimmed, dropped when blank and cut at a
    /// character boundary at or below [`Self::MAX_BYTES`].
    #[must_use]
    pub fn new(agent_name: Option<&str>, workspace_title: Option<&str>) -> Self {
        Self {
            agent_name: agent_name.and_then(Self::outgoing),
            workspace_title: workspace_title.and_then(Self::outgoing),
        }
    }

    fn outgoing(value: &str) -> Option<Box<str>> {
        let value = value.trim();
        let mut end = value.len().min(Self::MAX_BYTES);
        while !value.is_char_boundary(end) {
            end -= 1;
        }
        let value = value[..end].trim_end();
        (!value.is_empty()).then(|| value.into())
    }
}

/// A label the machine accepts: a string, not blank, within the cap. Any
/// other value counts as absent and never refuses the launch.
fn accept_label<'de, D>(deserializer: D) -> std::result::Result<Option<Box<str>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    Ok(value.as_ref().and_then(Value::as_str).and_then(|label| {
        let label = label.trim();
        (!label.is_empty() && label.len() <= LaunchLabels::MAX_BYTES).then(|| label.into())
    }))
}

/// [`LaunchCommand::new_machine`]: a machine's name, a plain string on the
/// wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MachineName(pub String);

/// [`LaunchCommand::git_identity`]: the `user.name` and `user.email` the
/// machine sets as the agent's `GIT_AUTHOR_*` / `GIT_COMMITTER_*`
/// environment. The body is closed: a new member needs a nodeProtocol gate,
/// as a machine without it would refuse the whole launch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GitIdentity {
    pub name: String,
    pub email: String,
}

impl GitIdentity {
    /// The identity, or `None` when either value is empty: the machine then
    /// sets nothing.
    #[must_use]
    pub fn usable(&self) -> Option<(&str, &str)> {
        (!self.name.is_empty() && !self.email.is_empty())
            .then_some((self.name.as_str(), self.email.as_str()))
    }
}

/// [`LaunchCommand::forge`] (nodeProtocol 15): the workspace branch a
/// top-level agent works on and the forge remote it pushes to. The body is
/// closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeLaunch {
    /// `https://github.com/<owner>/<repo>.git`, or with [`Self::gitlab`]
    /// `https://<root>/<project path>.git`.
    pub remote_url: String,
    pub branch: String,
    /// nodeProtocol 24: the GitLab instance root (as [`ForgeToken::host`])
    /// `remote_url` is on; `None` for GitHub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gitlab: Option<String>,
}

impl ForgeLaunch {
    /// The forge member for a workspace whose checkout's `origin` is
    /// `origin` and whose branch is `branch`: `None` unless `origin` names a
    /// GitHub repository (normalized to its HTTPS URL) and `branch` is a
    /// valid branch name.
    #[must_use]
    pub fn for_github(origin: &str, branch: &str) -> Option<Self> {
        let repo = crate::git_remote_url::GitRemoteUrl::parse(origin)?.github_repo()?;
        let launch = Self {
            remote_url: format!("https://github.com/{}/{}.git", repo.owner, repo.name),
            branch: branch.to_owned(),
            gitlab: None,
        };
        launch.is_valid().then_some(launch)
    }

    /// The forge member for a workspace whose checkout's `origin` is a
    /// project under the GitLab instance `root` ([`gitlab_root_valid`]):
    /// `None` unless it is, normalized to its HTTPS URL, and `branch` is a
    /// valid branch name.
    #[must_use]
    pub fn for_gitlab(origin: &str, root: &str, branch: &str) -> Option<Self> {
        let launch = Self {
            remote_url: gitlab_remote_url(origin, root)?,
            branch: branch.to_owned(),
            gitlab: Some(root.to_owned()),
        };
        launch.is_valid().then_some(launch)
    }

    /// Whether `remote_url` has the form `https://github.com/<owner>/<repo>.git`
    /// (or, with [`Self::gitlab`], is a project under that root) and
    /// `branch` is a valid branch name; a launch with any other fails with
    /// `node-checkout-failed`.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        let url = match &self.gitlab {
            None => github_owner_repo(&self.remote_url).is_some(),
            Some(root) => gitlab_project(&self.remote_url, root).is_some(),
        };
        url && valid_branch_name(&self.branch)
    }

    /// The `https://<host>` (GitHub) or `https://<root>` (GitLab) prefix
    /// the agent's credential helper is for.
    #[must_use]
    pub fn credential_root(&self) -> String {
        match &self.gitlab {
            None => format!("https://{FORGE_HOST_GITHUB}"),
            Some(root) => format!("https://{root}"),
        }
    }

    /// The forge's name for the agent's notices and setup output.
    #[must_use]
    pub fn forge_name(&self) -> &'static str {
        if self.gitlab.is_some() {
            "GitLab"
        } else {
            "GitHub"
        }
    }
}

/// Whether `root` names a GitLab instance root as [`ForgeToken::host`]
/// carries it (node-link.md § GitLab on the machine, item 1): a lowercase
/// host, an optional port and an optional installation path, with no
/// scheme, userinfo, query, fragment, `%`, backslash, whitespace, control
/// characters or empty, `.` or `..` segments, at most 2048 bytes, and not
/// `github.com`.
#[must_use]
pub fn gitlab_root_valid(root: &str) -> bool {
    if root.is_empty()
        || root.len() > 2048
        || root.eq_ignore_ascii_case(FORGE_HOST_GITHUB)
        || root
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || "@?#%\\".contains(c))
    {
        return false;
    }
    let mut parts = root.split('/');
    let authority = parts.next().unwrap_or_default();
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (authority, None),
    };
    let host_ok = !host.is_empty()
        && host != FORGE_HOST_GITHUB
        && !host.starts_with(['.', '-'])
        && !host.ends_with(['.', '-'])
        && host
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'));
    let port_ok = port.is_none_or(|port| {
        port.bytes().all(|b| b.is_ascii_digit()) && port.parse::<u16>().is_ok_and(|p| p != 0)
    });
    host_ok && port_ok && parts.all(|part| !part.is_empty() && part != "." && part != "..")
}

/// The `host[:port]` of a GitLab instance `root`.
#[must_use]
pub fn gitlab_root_authority(root: &str) -> &str {
    root.split('/').next().unwrap_or_default()
}

/// The project path of `url` when it is `https://<root>/<path>.git` with a
/// path of at least two segments of `[A-Za-z0-9._-]`, none starting with
/// `.`, under a valid GitLab `root`.
fn gitlab_project<'a>(url: &'a str, root: &str) -> Option<&'a str> {
    if !gitlab_root_valid(root) {
        return None;
    }
    let path = url
        .strip_prefix("https://")?
        .strip_prefix(root)?
        .strip_prefix('/')?
        .strip_suffix(".git")?;
    let segment = |s: &str| {
        !s.is_empty()
            && !s.starts_with('.')
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    (path.split('/').count() >= 2 && path.split('/').all(segment)).then_some(path)
}

/// `origin` (an HTTPS, SSH or scp-style git URL) normalized to
/// `https://<root>/<project path>.git` when it names a project under the
/// GitLab instance `root`; `None` otherwise. An HTTPS origin must be under
/// the root (its host compared case-insensitively, any userinfo dropped);
/// an SSH or scp-style origin matches on the host alone, and its path is
/// the project path as is (GitLab SSH paths never hold the installation
/// path).
#[must_use]
pub fn gitlab_remote_url(origin: &str, root: &str) -> Option<String> {
    if !gitlab_root_valid(root) {
        return None;
    }
    let authority = gitlab_root_authority(root);
    let host = authority.split(':').next().unwrap_or_default();
    let origin = origin.trim();
    let path = if let Some(rest) = origin.strip_prefix("https://") {
        let (origin_authority, rest) = rest.split_once('/')?;
        let origin_authority = origin_authority
            .rsplit_once('@')
            .map_or(origin_authority, |(_, after)| after);
        if !origin_authority.eq_ignore_ascii_case(authority) {
            return None;
        }
        let install = root.strip_prefix(authority).unwrap_or_default();
        let install = install.trim_start_matches('/');
        let rest = if install.is_empty() {
            rest
        } else {
            rest.strip_prefix(install)?.strip_prefix('/')?
        };
        rest.to_owned()
    } else if let Some(rest) = origin.strip_prefix("ssh://") {
        let rest = rest.split_once('@').map_or(rest, |(_, after)| after);
        let (ssh_authority, path) = rest.split_once('/')?;
        let ssh_host = ssh_authority.split(':').next().unwrap_or_default();
        if !ssh_host.eq_ignore_ascii_case(host) {
            return None;
        }
        path.to_owned()
    } else {
        let (user_host, path) = origin.split_once(':')?;
        let ssh_host = user_host.split_once('@').map_or(user_host, |(_, h)| h);
        if path.starts_with('/') || !ssh_host.eq_ignore_ascii_case(host) {
            return None;
        }
        path.to_owned()
    };
    let path = path.trim_end_matches('/');
    let path = path.strip_suffix(".git").unwrap_or(path);
    let url = format!("https://{root}/{path}.git");
    gitlab_project(&url, root).is_some().then_some(url)
}

/// [`LaunchCommand::forge_fetch`] (nodeProtocol 17): the GitHub repository a
/// sub-agent's git reaches through the backend. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeFetchLaunch {
    /// `https://github.com/<owner>/<repo>.git`.
    pub remote_url: String,
}

impl ForgeFetchLaunch {
    /// The member for a workspace whose checkout's `origin` is `origin`:
    /// `None` unless it names a GitHub repository.
    #[must_use]
    pub fn for_github(origin: &str) -> Option<Self> {
        let repo = crate::git_remote_url::GitRemoteUrl::parse(origin)?.github_repo()?;
        let launch = Self {
            remote_url: format!("https://github.com/{}/{}.git", repo.owner, repo.name),
        };
        launch.owner_repo().is_some().then_some(launch)
    }

    /// `(owner, repo)` when `remote_url` has the form
    /// `https://github.com/<owner>/<repo>.git`; a launch with any other
    /// fails with `node-checkout-failed`.
    #[must_use]
    pub fn owner_repo(&self) -> Option<(&str, &str)> {
        github_owner_repo(&self.remote_url)
    }
}

/// One entry of [`LaunchCommand::forge_fetch_modules`]: a submodule of the
/// workspace checkout whose own `origin` is a GitHub repository. The body is
/// closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeFetchModule {
    /// From the checkout root, `/`-separated, as [`SubmodulePin::path`].
    pub path: String,
    /// The submodule repository's key, as [`SubmodulePin::module_key`].
    pub module_key: String,
    /// `https://github.com/<owner>/<repo>.git`.
    pub remote_url: String,
}

impl ForgeFetchModule {
    /// The entry for the submodule at `path` whose repository is
    /// `module_key` and whose `origin` is `origin`: `None` unless that
    /// names a GitHub repository.
    #[must_use]
    pub fn for_github(path: &str, module_key: &str, origin: &str) -> Option<Self> {
        let remote = ForgeFetchLaunch::for_github(origin)?;
        Some(Self {
            path: path.to_owned(),
            module_key: module_key.to_owned(),
            remote_url: remote.remote_url,
        })
    }

    /// The entry for the submodule at `path` whose repository is
    /// `module_key` and whose `origin` is `origin`: `None` unless that names
    /// a project under the GitLab instance `root`.
    #[must_use]
    pub fn for_gitlab(path: &str, module_key: &str, origin: &str, root: &str) -> Option<Self> {
        Some(Self {
            path: path.to_owned(),
            module_key: module_key.to_owned(),
            remote_url: gitlab_remote_url(origin, root)?,
        })
    }
}

impl LaunchCommand {
    /// Whether the machine should try `session/load` on its recorded provider
    /// session before opening a new one.
    ///
    /// When [`Self::load_recorded_session`] is set (`Some(true)` on a disk
    /// resume or same-machine relaunch, `Some(false)` on a first launch or
    /// new-machine launch), it is authoritative for every provider regardless
    /// of [`Self::session_meta`].
    ///
    /// When absent (`None`, an older backend that predates the field):
    /// - a disk resume (`resumed_from_disk`) loads the recorded session;
    /// - a move to another machine (`new_machine.is_some()`) starts fresh;
    /// - otherwise, loads unless `session_meta.new` injects `systemPrompt`
    ///   without a matching `session_meta.load` (a pre-restart-recovery
    ///   backend omitted `sessionMeta.load` on non-disk-resume launches, so
    ///   loading with `load: None` would drop the system prompt).
    #[must_use]
    pub fn should_load_recorded_session(&self) -> bool {
        if let Some(explicit) = self.load_recorded_session {
            return explicit;
        }
        if self.resumed_from_disk {
            return true;
        }
        if self.new_machine.is_some() {
            return false;
        }
        self.session_meta.as_ref().is_none_or(|meta| {
            meta.load.is_some()
                || meta
                    .new
                    .as_ref()
                    .is_none_or(|new| !new.contains_key("systemPrompt"))
        })
    }

    /// Fit [`Self::session_meta`] to the link `protocol` the launch goes out
    /// on (dropped below [`SESSION_META_PROTOCOL`]) and say whether the
    /// provider session then holds the agent's instructions as its system
    /// prompt, so the first prompt needs no copy of them.
    pub fn fit_session_meta(&mut self, protocol: u32) -> bool {
        if protocol < SESSION_META_PROTOCOL {
            self.session_meta = None;
        }
        self.session_meta
            .as_ref()
            .and_then(|meta| meta.new.as_ref())
            .is_some_and(|meta| meta.contains_key("systemPrompt"))
    }

    /// Whether [`Self::forge_fetch_modules`] may be used: empty, or with
    /// [`Self::forge_fetch`], each entry with a safe relative path and a
    /// safe key no other entry has, and a GitHub URL that is neither the root's
    /// nor another entry's. A launch that fails this ends with
    /// `node-checkout-failed`.
    #[must_use]
    pub fn forge_fetch_modules_valid(&self) -> bool {
        modules_valid(
            self.forge_fetch
                .as_ref()
                .map(|root| root.remote_url.as_str()),
            None,
            &self.forge_fetch_modules,
        )
    }

    /// Whether [`Self::forge_modules`] may be used, as
    /// [`Self::forge_fetch_modules_valid`] with [`Self::forge`] as the root;
    /// with a GitLab `forge`, each entry's URL is a project under the same
    /// GitLab root.
    #[must_use]
    pub fn forge_modules_valid(&self) -> bool {
        modules_valid(
            self.forge.as_ref().map(|root| root.remote_url.as_str()),
            self.forge.as_ref().and_then(|root| root.gitlab.as_deref()),
            &self.forge_modules,
        )
    }
}

/// See [`LaunchCommand::forge_fetch_modules_valid`].
fn modules_valid(root: Option<&str>, gitlab: Option<&str>, modules: &[ForgeFetchModule]) -> bool {
    if modules.is_empty() {
        return true;
    }
    let Some(root) = root else {
        return false;
    };
    let mut paths = std::collections::HashSet::new();
    let mut keys = std::collections::HashSet::new();
    let mut urls = std::collections::HashSet::from([root]);
    modules.iter().all(|module| {
        safe_relative_path(&module.path)
            && safe_ref_component(&module.module_key)
            && match gitlab {
                None => github_owner_repo(&module.remote_url).is_some(),
                Some(gitlab) => gitlab_project(&module.remote_url, gitlab).is_some(),
            }
            && paths.insert(module.path.as_str())
            && keys.insert(module.module_key.as_str())
            && urls.insert(module.remote_url.as_str())
    })
}

/// A `/`-separated relative path with no empty, `.` or `..` component.
fn safe_relative_path(path: &str) -> bool {
    path.split('/')
        .all(|part| !part.is_empty() && part != "." && part != ".." && !part.contains('\\'))
}

/// A single ref name component of `[A-Za-z0-9._-]`, not starting with `.`
/// or `-`, with no `..` and not ending in `.lock`.
fn safe_ref_component(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with(['.', '-'])
        && !value.contains("..")
        && !value.as_bytes().ends_with(b".lock")
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// `(owner, repo)` of `https://github.com/<owner>/<repo>.git`.
fn github_owner_repo(url: &str) -> Option<(&str, &str)> {
    let segment = |s: &str| {
        !s.is_empty()
            && !s.starts_with('.')
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    url.strip_prefix("https://github.com/")
        .and_then(|rest| rest.strip_suffix(".git"))
        .and_then(|rest| rest.split_once('/'))
        .filter(|(owner, name)| segment(owner) && segment(name))
}

/// The agent-local branch a top-level agent with [`LaunchCommand::forge`]
/// works on (nodeProtocol 15).
#[must_use]
pub fn forge_agent_branch(agent_id: &AgentId) -> String {
    format!("intent/{}", agent_id.0)
}

/// The local branch a workspace home's checkout takes for its top-level
/// agents' `forge` (nodeProtocol 23).
#[must_use]
pub fn forge_home_branch(home_id: &HomeId) -> String {
    format!("intent/home/{}", home_id.0)
}

/// Whether `name` is a branch name git accepts (`git check-ref-format
/// --branch` without `@{-N}` shorthands).
#[must_use]
#[expect(
    clippy::case_sensitive_file_extension_comparisons,
    reason = "git refuses only a lowercase `.lock` component suffix"
)]
pub fn valid_branch_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && name != "@"
        && !name.starts_with(['-', '/'])
        && !name.ends_with(['/', '.'])
        && !name.contains("..")
        && !name.contains("//")
        && !name.contains("@{")
        && !name.chars().any(|c| {
            c.is_ascii_control()
                || c.is_whitespace()
                || matches!(c, '~' | '^' | ':' | '?' | '*' | '[' | '\\')
        })
        && name
            .split('/')
            .all(|part| !part.starts_with('.') && !part.ends_with(".lock"))
}

/// Backend to machine (nodeProtocol 13): push `agent_id`'s checkout now,
/// as after a turn. The machine answers with one [`PushWipResult`] for
/// `request_id`. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PushWipRequest {
    pub request_id: LinkId,
    pub agent_id: AgentId,
}

/// Machine to backend (nodeProtocol 13): how a [`PushWipRequest`] ended:
/// `pushed`, `skipped` (the agent has no checkout here) or `failed` with
/// `error`. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PushWipResult {
    pub request_id: LinkId,
    pub agent_id: AgentId,
    pub outcome: FinalPush,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Backend to machine (nodeProtocol 22): run `agent_id`'s setup script
/// `setup` again in its own kept checkout. The machine answers with one
/// [`SetupRetryReply`] for `request_id`. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetupRetry {
    pub request_id: LinkId,
    pub agent_id: AgentId,
    pub setup: SetupCommand,
}

/// How a [`SetupRetry`] was answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SetupRetryOutcome {
    /// The script runs (a new run, or one already under way).
    Started,
    Refused,
}

/// `setupRetryReply.error` codes.
pub mod setup_retry_codes {
    /// The agent does not run on this binding, or its launch has not
    /// settled its setup yet.
    pub const NOT_RUNNING: &str = "node-setup-retry-not-running";
    /// The agent works in another agent's checkout or in a home.
    pub const SHARED: &str = "node-setup-retry-shared";
    /// The checkout's setup is not `failed` and no retry runs.
    pub const NOT_FAILED: &str = "node-setup-retry-not-failed";
}

/// Machine to backend (nodeProtocol 22): the answer to a [`SetupRetry`]:
/// `started` with the run's `startedAt`, or `refused` with `error`
/// (`"<code>: <detail>"`, [`setup_retry_codes`]). The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetupRetryReply {
    pub request_id: LinkId,
    pub agent_id: AgentId,
    pub outcome: SetupRetryOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Backend to machine (nodeProtocol 25): request a short-lived single-use
/// `intent://node` invite for transferring this runner to another backend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NodeInviteRequest {
    pub request_id: LinkId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

/// How a [`NodeInviteRequest`] was answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NodeInviteOutcome {
    Created,
    Refused,
}

/// `nodeInviteReply.error` codes.
pub mod node_invite_link_codes {
    pub const ORCHESTRATOR_MODE: &str = "node-invite-orchestrator-mode";
    pub const NO_ROUTE: &str = "node-invite-no-route";
    pub const FAILED: &str = "node-invite-failed";
}

/// Machine to backend (nodeProtocol 25): answer to a [`NodeInviteRequest`].
/// `uri` carries the invite secret and is redacted from Debug and link traffic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NodeInviteReply {
    pub request_id: LinkId,
    pub outcome: NodeInviteOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<SecretValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// A secret value on the link (nodeProtocol 14): wiped from memory when
/// dropped, never rendered by `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretValue(zeroize::Zeroizing<String>);

impl Serialize for SecretValue {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(self.0.as_str())
    }
}

impl<'de> Deserialize<'de> for SecretValue {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        String::deserialize(deserializer).map(|value| Self(zeroize::Zeroizing::new(value)))
    }
}

impl SecretValue {
    /// The value.
    #[must_use]
    pub fn expose(&self) -> &str {
        self.0.as_str()
    }

    /// The value, moved into a wiping buffer.
    #[must_use]
    pub fn into_inner(self) -> zeroize::Zeroizing<String> {
        self.0
    }
}

impl From<&str> for SecretValue {
    fn from(value: &str) -> Self {
        Self(zeroize::Zeroizing::new(value.to_owned()))
    }
}

impl From<zeroize::Zeroizing<String>> for SecretValue {
    fn from(value: zeroize::Zeroizing<String>) -> Self {
        Self(value)
    }
}

impl std::fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("\"***\"")
    }
}

/// Backend to machine (nodeProtocol 14): hold `value` as `agent_id`'s
/// secret `name`, replacing a held one. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SecretPut {
    pub request_id: LinkId,
    pub agent_id: AgentId,
    pub name: String,
    pub value: SecretValue,
}

/// Backend to machine (nodeProtocol 14): drop `agent_id`'s secret `name`,
/// or all of its secrets without one. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SecretForget {
    pub request_id: LinkId,
    pub agent_id: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// Backend to machine (nodeProtocol 14): the names `agent_id` holds. The
/// body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SecretList {
    pub request_id: LinkId,
    pub agent_id: AgentId,
}

/// How a secret frame ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SecretOutcome {
    Ok,
    Failed,
}

/// `secretReply.error` for an agent that is not on the binding's lease.
pub const SECRET_AGENT_NOT_ON_LEASE: &str = "agent-not-on-lease";
/// `secretReply.error` for an invalid name or value.
pub const SECRET_INVALID_PARAMS: &str = "invalid-params";

/// Machine to backend (nodeProtocol 14): the one answer to a secret frame.
/// Never carries a value. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SecretReply {
    pub request_id: LinkId,
    pub agent_id: AgentId,
    pub outcome: SecretOutcome,
    /// `secretList`: the held names, sorted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub names: Option<Vec<String>>,
    /// `secretForget`: whether anything was dropped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forgotten: Option<bool>,
    /// With [`SecretOutcome::Failed`]: a fixed code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// The forge host [`ForgeToken::host`] names in this build.
pub const FORGE_HOST_GITHUB: &str = "github.com";

/// Backend to machine (nodeProtocol 15): the backend's token for `host`,
/// which every agent of this binding gets as `GH_TOKEN` at its next spawn;
/// `None` drops the held token. Sent after every bind, before any launch,
/// and whenever the token changes. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeToken {
    pub request_id: LinkId,
    pub host: String,
    pub token: Option<SecretValue>,
}

/// `forgeTokenReply.error` for an unknown host or an unusable token.
pub const FORGE_TOKEN_INVALID: &str = "forge-token-invalid";

/// Machine to backend (nodeProtocol 15): the one answer to a
/// [`ForgeToken`]. Never carries a value. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeTokenReply {
    pub request_id: LinkId,
    pub outcome: SecretOutcome,
    /// With [`SecretOutcome::Failed`]: a fixed code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// What a [`CheckoutPiece`] carries: one file's bytes, or a folder packed
/// as one uncompressed tar archive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CheckoutEntryKind {
    File,
    Directory,
}

/// One ranged piece of an agent-file-pull snapshot (`FilePullPiece`): the
/// backend's `file.pullData` answer and [`CheckoutReadReply::piece`].
/// `data` is base64, at most `MAX_LINK_ATTACHMENT_CHUNK_BYTES` bytes from
/// `offset`; `size` is the whole snapshot's, and `transfer_id` names it. At
/// offset 0 the piece also carries the whole snapshot's `sha256`
/// (lowercase hex) and, for a folder, `skipped`: the entries packing left
/// out. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CheckoutPiece {
    pub kind: CheckoutEntryKind,
    pub size: u64,
    pub offset: u64,
    pub data: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    pub transfer_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipped: Option<u64>,
}

/// How a [`CheckoutRead`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CheckoutReadOutcome {
    Ok,
    Failed,
}

/// Backend to machine (nodeProtocol 16): read one piece of `path`, relative
/// to `agent_id`'s checkout on the machine, from `offset`, at most `length`
/// bytes (1 to 4 MiB). The first piece (offset 0, no `transfer_id`) makes a
/// snapshot; every later piece names its `transfer_id` and the same `path`.
/// The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CheckoutRead {
    pub request_id: LinkId,
    pub agent_id: AgentId,
    pub path: String,
    pub offset: u64,
    pub length: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer_id: Option<String>,
}

/// Machine to backend (nodeProtocol 16): the one answer to a
/// [`CheckoutRead`]: `ok` with the `piece`, or `failed` with an `error`
/// that starts with a `file-pull-*` code (fixed text, never file content).
/// The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CheckoutReadReply {
    pub request_id: LinkId,
    pub agent_id: AgentId,
    pub outcome: CheckoutReadOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub piece: Option<CheckoutPiece>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// One user MCP server a remote agent's provider sees: only its name and
/// head's server id, never its command, environment, URL or headers. The
/// body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpProxy {
    pub name: String,
    pub server_id: String,
}

/// The checkout a nodeProtocol 10 launch prepares. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PreparedCheckout {
    /// The submodules populated in head's checkout, parents before children.
    pub submodules: Vec<SubmodulePin>,
    /// The workspace's setup script; absent when it has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<SetupCommand>,
}

/// A submodule populated in head's checkout, at the commit its `HEAD` has
/// checked out (its module `base` ref). The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SubmodulePin {
    /// From the superproject root, `/`-separated, without `.` or `..`.
    pub path: String,
    /// Its `.gitmodules` name.
    pub name: String,
    pub commit: String,
    /// Names the module's git remote and the node's module cache; opaque
    /// to the node (the same recipe as [`LaunchCommand::repo_key`]).
    pub module_key: String,
}

/// The setup script the node runs in a fresh checkout before the agent
/// starts. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetupCommand {
    pub script: String,
    pub branch_name: String,
    pub source_branch: String,
    /// The node's default when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

/// The environment overlay of the provider profile a launch runs with:
/// `{ providerRef, fingerprint, env: [{ key, value | null }] }`, where a
/// `null` value unsets the variable. Account directories (`CLAUDE_CONFIG_DIR`,
/// `CODEX_HOME`) are sent as typed; the node expands a leading `~` against
/// its own home. Values are secrets: `Debug` never renders them, and the
/// node parses the overlay strictly before applying it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LaunchProfileEnv(pub Value);

impl std::fmt::Debug for LaunchProfileEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LaunchProfileEnv(<redacted>)")
    }
}

/// Declares a script frame whose body names its run's owner on the wire as
/// exactly one of `agentId` or (nodeProtocol 19) `workspaceId` with
/// `homeId`, through a closed raw body.
macro_rules! owned_script_frame {
    (
        $(#[$meta:meta])*
        $name:ident via $raw:ident = $raw_lit:literal, $what:literal {
            $($(#[$fmeta:meta])* $field:ident : $ty:ty,)*
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(try_from = $raw_lit, into = $raw_lit)]
        pub struct $name {
            /// Whose run: a remote agent's machine run, or a workspace's
            /// home run.
            pub owner: CheckoutOwner,
            $($(#[$fmeta])* pub $field: $ty,)*
        }

        #[derive(Serialize, Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct $raw {
            #[serde(default, skip_serializing_if = "Option::is_none")]
            agent_id: Option<AgentId>,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            workspace_id: Option<WorkspaceId>,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            home_id: Option<HomeId>,
            $($(#[$fmeta])* $field: $ty,)*
        }

        impl TryFrom<$raw> for $name {
            type Error = &'static str;

            fn try_from(raw: $raw) -> std::result::Result<Self, Self::Error> {
                Ok(Self {
                    owner: CheckoutOwner::from_wire(raw.agent_id, raw.workspace_id, raw.home_id)
                        .ok_or(concat!($what, " names an agentId, or a workspaceId with a homeId"))?,
                    $($field: raw.$field,)*
                })
            }
        }

        impl From<$name> for $raw {
            fn from(frame: $name) -> Self {
                let (agent_id, workspace_id, home_id) = frame.owner.into_wire();
                Self {
                    agent_id,
                    workspace_id,
                    home_id,
                    $($field: frame.$field,)*
                }
            }
        }
    };
}

owned_script_frame! {
    /// Backend asks the machine to run one process of a saved script: a
    /// remote agent's machine run, in that agent's checkout, or
    /// (nodeProtocol 19) a workspace's home run, in its home checkout.
    /// `spawn_id` is a UUID the backend picks for every process it starts,
    /// automatic restarts included, unique within the binding; it is not the
    /// run's §5.8a `runId`. A process is identified by (owner, `script_id`,
    /// `spawn_id`). The body is closed.
    ScriptStartCommand via RawScriptStart = "RawScriptStart", "scriptStart" {
        script_id: String,
        spawn_id: String,
        command: String,
        mode: crate::ScriptMode,
        /// Relative to the owner's checkout.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        /// The saved environment, in saved order. Values may be secrets:
        /// `Debug` renders only the keys.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        env: Vec<ScriptEnvVar>,
        /// Per-run `secretEnv` bindings (nodeProtocol 30): environment variable
        /// name to agent secret name (never secret values). Only valid on
        /// command-mode runs owned by a remote agent (`CheckoutOwner::Agent`).
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        secret_env: Vec<ScriptSecretEnvVar>,
    }
}

impl std::fmt::Debug for ScriptStartCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScriptStartCommand")
            .field("owner", &self.owner)
            .field("script_id", &self.script_id)
            .field("spawn_id", &self.spawn_id)
            .field("mode", &self.mode)
            .field("cwd", &self.cwd)
            .field("env", &self.env)
            .field("secret_env", &self.secret_env)
            .finish_non_exhaustive()
    }
}

/// One per-run secret environment binding on [`ScriptStartCommand`]
/// (nodeProtocol 30): carries only the environment variable name and the
/// agent's secret name, never a secret value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScriptSecretEnvVar {
    pub variable: String,
    pub secret_name: String,
}

/// One saved environment variable of a [`ScriptStartCommand`].
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScriptEnvVar {
    pub key: String,
    pub value: String,
}

impl std::fmt::Debug for ScriptEnvVar {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}=<redacted>", self.key)
    }
}

owned_script_frame! {
    /// Names one script process: the body of `scriptStop`. The machine
    /// answers every stop with that process's `scriptExited`.
    #[derive(Debug)]
    ScriptProcessRef via RawScriptProcessRef = "RawScriptProcessRef", "scriptStop" {
        script_id: String,
        spawn_id: String,
    }
}

owned_script_frame! {
    /// Machine to backend: the run's process is spawned.
    #[derive(Debug)]
    ScriptStarted via RawScriptStarted = "RawScriptStarted", "scriptStarted" {
        script_id: String,
        spawn_id: String,
        pid: u32,
    }
}

owned_script_frame! {
    /// Machine to backend: the next piece of the run's combined output, as
    /// UTF-8 text (invalid bytes replaced), `seq` counting from 0 per
    /// `spawn_id`.
    #[derive(Debug)]
    ScriptOutput via RawScriptOutput = "RawScriptOutput", "scriptOutput" {
        script_id: String,
        spawn_id: String,
        seq: u64,
        data: String,
    }
}

owned_script_frame! {
    /// Machine to backend: the run ended. `exit_code` is absent only
    /// together with `error` (`"<code>: <detail>"`), for a refused start or
    /// a stop of a process that is not running (`node-script-not-running`).
    #[derive(Debug)]
    ScriptExited via RawScriptExited = "RawScriptExited", "scriptExited" {
        script_id: String,
        spawn_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// Why the run ended, when known ([`EXIT_REASON_PROTOCOL`]).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_reason: Option<crate::ExitReason>,
    }
}

/// The largest `data` one [`ScriptOutput`] carries, in bytes.
pub const MAX_SCRIPT_OUTPUT_BYTES: usize = 64 * 1024;

/// The most `scriptOutput` `data` one side keeps queued on a link, in bytes;
/// past it the sender drops output and later reports how much it dropped.
pub const SCRIPT_OUTPUT_QUEUE_BYTES: usize = 4 * 1024 * 1024;

/// One skill the machine discovered: the `skill.list` row, with paths on
/// the machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineSkill {
    pub name: String,
    pub description: String,
    pub location: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_directory: Option<String>,
    /// `"user"` or `"project"`.
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_tools: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compatibility: Option<String>,
}

/// Backend to machine (protocol 12): list the machine's user skills. No
/// profile member is sent: a profile that sets an account folder cannot run
/// on another machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SkillsQuery {
    pub query_id: LinkId,
}

/// Machine to backend (protocol 12): the answer to the [`SkillsQuery`]
/// `query_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillsReply {
    pub query_id: LinkId,
    pub skills: Vec<MachineSkill>,
}

/// A request over the link: node to head for forwarded workspace API calls.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkRequest {
    pub request_id: LinkId,
    /// The agent the call is made for; head checks it is on this lease.
    pub agent_id: AgentId,
    pub method: String,
    pub params: Value,
    pub timeout_ms: u32,
}

/// The JSON-RPC shaped failure of a [`LinkRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkRpcError {
    pub code: i32,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// The outcome of a [`LinkRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LinkOutcome {
    Ok(Value),
    Err(LinkRpcError),
}

/// Which logical lane a frame belongs to. Git traffic uses its own
/// connection and has no frames here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkChannel {
    Control,
    Journal,
    Rpc,
    /// Script runs (protocol 8): queued behind control frames, so output
    /// never delays heartbeats, stops or launches.
    Script,
}

/// Backend to machine (nodeProtocol 26): ask a remote agent's live provider
/// connection to stop one background worker (`_session/async_task/stop`). The
/// body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerStop {
    pub request_id: LinkId,
    pub agent_id: AgentId,
    pub connection_generation: String,
    pub session_id: String,
    pub async_task_id: String,
}

/// Machine to backend (nodeProtocol 26): the answer to a [`WorkerStop`].
/// `error` is set when the generation no longer matches, the provider
/// connection closed, or the provider returned a JSON-RPC/transport error.
/// The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerStopReply {
    pub request_id: LinkId,
    pub stopped: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Backend to machine (nodeProtocol 27): add `prompt` (ACP content blocks) to
/// the agent's running turn with `_session/steering`, without cancelling it.
/// The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SteerRequest {
    pub request_id: LinkId,
    pub agent_id: AgentId,
    pub prompt: Vec<Value>,
}

/// Machine to backend (nodeProtocol 27): the answer to a [`SteerRequest`].
/// `injected` is true only when the content joined the running turn; when it
/// is false the backend sends the content as an ordinary prompt instead.
/// `error` says why nothing was injected. The body is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SteerReply {
    pub request_id: LinkId,
    pub injected: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// One frame on the control/journal/RPC connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum LinkFrame {
    Hello(LinkHello),
    Welcome(LinkWelcome),
    #[serde(rename_all = "camelCase")]
    Heartbeat {
        nonce: u64,
    },
    #[serde(rename_all = "camelCase")]
    HeartbeatReply {
        nonce: u64,
    },
    /// Boxed so `LaunchCommand` can grow without tripping
    /// `clippy::large_enum_variant`.
    Launch(Box<LaunchCommand>),
    /// Start a turn: `prompt` is the ACP content blocks.
    #[serde(rename_all = "camelCase")]
    Prompt {
        agent_id: AgentId,
        turn_id: String,
        prompt: Vec<Value>,
    },
    /// Cancel the agent's running turn.
    #[serde(rename_all = "camelCase")]
    Cancel {
        agent_id: AgentId,
    },
    /// Stop the agent's process. The machine answers with a
    /// [`LinkFrame::StopAck`] for `stop_id` once the stop is applied; a
    /// repeated `stop_id` is the same stop.
    ///
    /// `final_stop` (`final`, nodeProtocol 9): the agent ends for good, so
    /// after the stop the machine pushes its work one last time, removes its
    /// checkout and only then acknowledges.
    #[serde(rename_all = "camelCase")]
    Stop {
        agent_id: AgentId,
        stop_id: StopId,
        #[serde(rename = "final", default, skip_serializing_if = "is_false")]
        final_stop: bool,
    },
    /// Machine to backend: the stop `stop_id` for `agent_id` is applied.
    /// May arrive in any order relative to other frames and acks.
    #[serde(rename_all = "camelCase")]
    ///
    /// `final_push` is present only on a final stop's acknowledgement.
    StopAck {
        stop_id: StopId,
        agent_id: AgentId,
        outcome: StopOutcome,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        final_push: Option<FinalPush>,
    },
    Journal(JournalRecord),
    /// Head has ingested every record up to and including `seq`.
    #[serde(rename_all = "camelCase")]
    Ack {
        seq: NodeCounter,
    },
    /// The node has resent every record after the hello's `ackedSeq`.
    #[serde(rename_all = "camelCase")]
    ReplayComplete {
        through_seq: NodeCounter,
    },
    Request(LinkRequest),
    #[serde(rename_all = "camelCase")]
    Response {
        request_id: LinkId,
        outcome: LinkOutcome,
    },
    #[serde(rename_all = "camelCase")]
    CancelRequest {
        request_id: LinkId,
    },
    /// Head asks for a fresh capabilities report (empty body).
    Capabilities,
    /// The node's answer to [`LinkFrame::Capabilities`].
    #[serde(rename_all = "camelCase")]
    CapabilitiesReply {
        capabilities: MachineCapabilities,
    },
    ScriptStart(ScriptStartCommand),
    ScriptStop(ScriptProcessRef),
    ScriptStarted(ScriptStarted),
    ScriptOutput(ScriptOutput),
    ScriptExited(ScriptExited),
    /// Machine to backend (nodeProtocol 10): the prepared checkout's
    /// progress and setup script output.
    SetupOutput(SetupOutput),
    /// Backend to machine (nodeProtocol 12): list its user skills.
    Skills(SkillsQuery),
    /// Machine to backend (nodeProtocol 12): the skills it found.
    SkillsReply(SkillsReply),
    /// Backend to machine (nodeProtocol 13): push an agent's work now.
    PushWip(PushWipRequest),
    /// Machine to backend (nodeProtocol 13): the answer to a `pushWip`.
    PushWipReply(PushWipResult),
    /// Backend to machine (nodeProtocol 14): hold an agent's secret.
    SecretPut(SecretPut),
    /// Backend to machine (nodeProtocol 14): drop an agent's secrets.
    SecretForget(SecretForget),
    /// Backend to machine (nodeProtocol 14): list an agent's secret names.
    SecretList(SecretList),
    /// Machine to backend (nodeProtocol 14): the answer to a secret frame.
    SecretReply(SecretReply),
    /// Backend to machine (nodeProtocol 15): hold or drop the forge token.
    ForgeToken(ForgeToken),
    /// Machine to backend (nodeProtocol 15): the answer to a `forgeToken`.
    ForgeTokenReply(ForgeTokenReply),
    /// Backend to machine (nodeProtocol 16): read a piece of a checkout file.
    CheckoutRead(CheckoutRead),
    /// Machine to backend (nodeProtocol 16): the answer to a `checkoutRead`.
    CheckoutReadReply(CheckoutReadReply),
    /// Backend to machine (nodeProtocol 18): run one quick action.
    OneShot(OneShot),
    /// Backend to machine (nodeProtocol 18): end a running quick action.
    OneShotCancel(OneShotCancel),
    /// Machine to backend (nodeProtocol 18): the answer to a `oneShot`.
    OneShotReply(OneShotReply),
    /// Backend to machine (nodeProtocol 19): make a home checkout.
    HomeOpen(HomeOpen),
    /// Machine to backend (nodeProtocol 19): the answer to a `homeOpen`.
    HomeOpenReply(HomeOpenReply),
    /// Backend to machine (nodeProtocol 19): push a home checkout now.
    HomePush(HomePush),
    /// Machine to backend (nodeProtocol 19): the answer to a `homePush`.
    HomePushReply(HomePushReply),
    /// Backend to machine (nodeProtocol 19): end a home for good.
    HomeStop(HomeStop),
    /// Machine to backend (nodeProtocol 19): the answer to a `homeStop`.
    HomeStopAck(HomeStopAck),
    /// Backend to machine (nodeProtocol 19): start a home terminal.
    PtyOpen(PtyOpen),
    /// Backend to machine (nodeProtocol 19): a home terminal's input.
    PtyInput(PtyInput),
    /// Backend to machine (nodeProtocol 19): resize a home terminal.
    PtyResize(PtyResize),
    /// Backend to machine (nodeProtocol 19): end a home terminal.
    PtyKill(PtyKill),
    /// Backend to machine (nodeProtocol 19): a home terminal's output arrived.
    PtyAck(PtyAck),
    /// Machine to backend (nodeProtocol 19): a home terminal's output.
    PtyOutput(PtyOutput),
    /// Machine to backend (nodeProtocol 19): a home terminal ended.
    PtyExited(PtyExited),
    /// Backend to machine (nodeProtocol 19): a file or git call on a home.
    HomeCall(HomeCall),
    /// Backend to machine (nodeProtocol 19): end a home call.
    HomeCallCancel(HomeCallCancel),
    /// Machine to backend (nodeProtocol 19): a home call's answer.
    HomeCallReply(HomeCallReply),
    /// Machine to backend (nodeProtocol 19): a home's file and git events.
    HomeEvents(HomeEvents),
    /// Backend to machine (nodeProtocol 22): run an agent's setup again.
    SetupRetry(SetupRetry),
    /// Machine to backend (nodeProtocol 22): the answer to a `setupRetry`.
    SetupRetryReply(SetupRetryReply),
    /// Backend to machine (nodeProtocol 25): ask the runner for a single-use node invite.
    NodeInvite(NodeInviteRequest),
    /// Machine to backend (nodeProtocol 25): the answer to a `nodeInvite`.
    NodeInviteReply(NodeInviteReply),
    /// Backend to machine (nodeProtocol 26): stop one provider background worker.
    WorkerStop(WorkerStop),
    /// Machine to backend (nodeProtocol 26): the answer to a `workerStop`.
    WorkerStopReply(WorkerStopReply),
    /// Backend to machine (nodeProtocol 27): steer the agent's running turn.
    Steer(SteerRequest),
    /// Machine to backend (nodeProtocol 27): the answer to a `steer`.
    SteerReply(SteerReply),
}

/// A chunk of an agent's or (nodeProtocol 19) a home's checkout progress
/// and setup output, `seq` counting from 0 per fresh checkout. The body is
/// closed: `agentId`, or `workspaceId` with `homeId`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawSetupOutput", into = "RawSetupOutput")]
pub struct SetupOutput {
    pub owner: CheckoutOwner,
    pub seq: u64,
    pub data: String,
}

/// Whose checkout a frame is about: a remote agent's, or (nodeProtocol 19)
/// a workspace's home checkout. On the wire it is exactly one of `agentId`
/// or `workspaceId` with `homeId`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CheckoutOwner {
    Agent(AgentId),
    Home(HomeRef),
}

impl CheckoutOwner {
    /// The owner the wire members name, when they name exactly one.
    #[must_use]
    pub fn from_wire(
        agent_id: Option<AgentId>,
        workspace_id: Option<WorkspaceId>,
        home_id: Option<HomeId>,
    ) -> Option<Self> {
        match (agent_id, workspace_id, home_id) {
            (Some(agent), None, None) => Some(Self::Agent(agent)),
            (None, Some(workspace_id), Some(home_id)) => Some(Self::Home(HomeRef {
                workspace_id,
                home_id,
            })),
            _ => None,
        }
    }

    /// The wire members `agentId`, `workspaceId` and `homeId`.
    #[must_use]
    pub fn into_wire(self) -> (Option<AgentId>, Option<WorkspaceId>, Option<HomeId>) {
        match self {
            Self::Agent(agent) => (Some(agent), None, None),
            Self::Home(home) => (None, Some(home.workspace_id), Some(home.home_id)),
        }
    }

    #[must_use]
    pub fn agent(&self) -> Option<&AgentId> {
        match self {
            Self::Agent(agent) => Some(agent),
            Self::Home(_) => None,
        }
    }

    #[must_use]
    pub fn home(&self) -> Option<&HomeRef> {
        match self {
            Self::Agent(_) => None,
            Self::Home(home) => Some(home),
        }
    }
}

impl std::fmt::Display for CheckoutOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Agent(agent) => write!(f, "agent {agent}"),
            Self::Home(home) => write!(
                f,
                "home {} of workspace {}",
                home.home_id, home.workspace_id
            ),
        }
    }
}

impl From<AgentId> for CheckoutOwner {
    fn from(agent: AgentId) -> Self {
        Self::Agent(agent)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawSetupOutput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workspace_id: Option<WorkspaceId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    home_id: Option<HomeId>,
    seq: u64,
    data: String,
}

impl TryFrom<RawSetupOutput> for SetupOutput {
    type Error = &'static str;

    fn try_from(raw: RawSetupOutput) -> std::result::Result<Self, Self::Error> {
        let owner = CheckoutOwner::from_wire(raw.agent_id, raw.workspace_id, raw.home_id)
            .ok_or("setupOutput names an agentId, or a workspaceId with a homeId")?;
        Ok(Self {
            owner,
            seq: raw.seq,
            data: raw.data,
        })
    }
}

impl From<SetupOutput> for RawSetupOutput {
    fn from(output: SetupOutput) -> Self {
        let (agent_id, workspace_id, home_id) = output.owner.into_wire();
        Self {
            agent_id,
            workspace_id,
            home_id,
            seq: output.seq,
            data: output.data,
        }
    }
}

/// How an agent's setup ended, in [`JournalBody::SetupFinished`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SetupState {
    Completed,
    Failed,
    /// The launch carried no setup script.
    Skipped,
}

/// `setupFinished.error` when the setup script could not be written or
/// started (an older machine also uses it for a script it cannot run).
pub const SETUP_FAILED_CODE: &str = "node-setup-failed";

impl LinkFrame {
    /// The lane this frame travels on.
    #[must_use]
    pub fn channel(&self) -> LinkChannel {
        match self {
            Self::Hello(_)
            | Self::Welcome(_)
            | Self::Heartbeat { .. }
            | Self::HeartbeatReply { .. }
            | Self::Launch(_)
            | Self::Prompt { .. }
            | Self::Cancel { .. }
            | Self::Stop { .. }
            | Self::StopAck { .. }
            | Self::Capabilities
            | Self::CapabilitiesReply { .. }
            | Self::Skills(_)
            | Self::SkillsReply(_)
            | Self::PushWip(_)
            | Self::PushWipReply(_)
            | Self::SecretPut(_)
            | Self::SecretForget(_)
            | Self::SecretList(_)
            | Self::SecretReply(_)
            | Self::ForgeToken(_)
            | Self::ForgeTokenReply(_)
            | Self::HomeOpen(_)
            | Self::HomeOpenReply(_)
            | Self::HomePush(_)
            | Self::HomePushReply(_)
            | Self::HomeStop(_)
            | Self::HomeStopAck(_)
            | Self::SetupRetry(_)
            | Self::SetupRetryReply(_)
            | Self::NodeInvite(_)
            | Self::NodeInviteReply(_)
            | Self::WorkerStop(_)
            | Self::WorkerStopReply(_)
            | Self::Steer(_)
            | Self::SteerReply(_)
            // Input first: typing works while output floods.
            | Self::PtyOpen(_)
            | Self::PtyInput(_)
            | Self::PtyResize(_)
            | Self::PtyKill(_)
            | Self::PtyAck(_) => LinkChannel::Control,
            Self::Journal(_) | Self::Ack { .. } | Self::ReplayComplete { .. } => {
                LinkChannel::Journal
            }
            Self::Request(_)
            | Self::Response { .. }
            | Self::CancelRequest { .. }
            | Self::OneShot(_)
            | Self::OneShotCancel(_)
            | Self::OneShotReply(_)
            | Self::HomeCall(_)
            | Self::HomeCallCancel(_)
            | Self::HomeCallReply(_) => LinkChannel::Rpc,
            Self::ScriptStart(_)
            | Self::ScriptStop(_)
            | Self::ScriptStarted(_)
            | Self::ScriptOutput(_)
            | Self::ScriptExited(_)
            | Self::SetupOutput(_)
            // Up to 4 MB of file bytes: behind every control frame.
            | Self::CheckoutRead(_)
            | Self::CheckoutReadReply(_)
            | Self::PtyOutput(_)
            | Self::PtyExited(_)
            | Self::HomeEvents(_) => LinkChannel::Script,
        }
    }

    /// The run owner a script frame names; `None` for any other frame.
    #[must_use]
    pub fn script_owner(&self) -> Option<&CheckoutOwner> {
        match self {
            Self::ScriptStart(frame) => Some(&frame.owner),
            Self::ScriptStop(frame) => Some(&frame.owner),
            Self::ScriptStarted(frame) => Some(&frame.owner),
            Self::ScriptOutput(frame) => Some(&frame.owner),
            Self::ScriptExited(frame) => Some(&frame.owner),
            _ => None,
        }
    }

    /// The lowest negotiated protocol this frame may travel on.
    #[must_use]
    pub fn min_protocol(&self) -> u32 {
        match self {
            Self::ScriptStart(command) if !command.secret_env.is_empty() => SCRIPT_SECRETS_PROTOCOL,
            Self::ForgeToken(token) if token.host != FORGE_HOST_GITHUB => GITLAB_FORGE_PROTOCOL,
            Self::Launch(command)
                if command
                    .forge
                    .as_ref()
                    .is_some_and(|forge| forge.gitlab.is_some()) =>
            {
                GITLAB_FORGE_PROTOCOL
            }
            Self::Launch(command)
                if command.forge.is_some()
                    && command
                        .checkout_of
                        .as_ref()
                        .is_some_and(|of| of.home().is_some()) =>
            {
                HOME_FORGE_PROTOCOL
            }
            Self::Steer(_) | Self::SteerReply(_) => STEERING_PROTOCOL,
            Self::Journal(record) if matches!(record.body, JournalBody::Steering { .. }) => {
                STEERING_PROTOCOL
            }
            Self::WorkerStop(_) | Self::WorkerStopReply(_) => AGENT_WORKERS_PROTOCOL,
            Self::Journal(record)
                if matches!(
                    record.body,
                    JournalBody::WorkerSession { .. } | JournalBody::WorkerEvent { .. }
                ) =>
            {
                AGENT_WORKERS_PROTOCOL
            }
            Self::NodeInvite(_) | Self::NodeInviteReply(_) => NODE_INVITE_PROTOCOL,
            Self::SetupRetry(_) | Self::SetupRetryReply(_) => SETUP_RETRY_PROTOCOL,
            Self::PtyExited(exited) if exited.exit_reason.is_some() => EXIT_REASON_PROTOCOL,
            Self::ScriptExited(exited) if exited.exit_reason.is_some() => EXIT_REASON_PROTOCOL,
            Self::HomeOpen(_)
            | Self::HomeOpenReply(_)
            | Self::HomePush(_)
            | Self::HomePushReply(_)
            | Self::HomeStop(_)
            | Self::HomeStopAck(_)
            | Self::PtyOpen(_)
            | Self::PtyInput(_)
            | Self::PtyResize(_)
            | Self::PtyKill(_)
            | Self::PtyAck(_)
            | Self::PtyOutput(_)
            | Self::PtyExited(_)
            | Self::HomeCall(_)
            | Self::HomeCallCancel(_)
            | Self::HomeCallReply(_)
            | Self::HomeEvents(_) => HOMES_PROTOCOL,
            _ if self
                .script_owner()
                .is_some_and(|owner| owner.home().is_some()) =>
            {
                HOMES_PROTOCOL
            }
            Self::Launch(command)
                if command
                    .checkout_of
                    .as_ref()
                    .is_some_and(|of| of.home().is_some()) =>
            {
                HOMES_PROTOCOL
            }
            Self::Journal(record)
                if matches!(record.owner, RecordOwner::Home(_))
                    || matches!(record.body, JournalBody::HomePushed { .. }) =>
            {
                HOMES_PROTOCOL
            }
            Self::Launch(command) if command.forge_fetch.is_some() => FORGE_FETCH_PROTOCOL,
            Self::Launch(command) if command.checkout_of.is_some() => SHARED_CHECKOUT_PROTOCOL,
            Self::PushWip(_) | Self::PushWipReply(_) => SHARED_CHECKOUT_PROTOCOL,
            Self::SecretPut(_)
            | Self::SecretForget(_)
            | Self::SecretList(_)
            | Self::SecretReply(_) => SECRETS_PROTOCOL,
            Self::ForgeToken(_) | Self::ForgeTokenReply(_) => FORGE_TOKEN_PROTOCOL,
            Self::CheckoutRead(_) | Self::CheckoutReadReply(_) => CHECKOUT_FILES_PROTOCOL,
            Self::OneShot(_) | Self::OneShotCancel(_) | Self::OneShotReply(_) => ONE_SHOT_PROTOCOL,
            Self::Launch(command) if command.forge.is_some() => FORGE_TOKEN_PROTOCOL,
            Self::Launch(command) if !command.mcp_proxies.is_empty() => MCP_PROXY_PROTOCOL,
            Self::Launch(command) if command.checkout.is_some() => PREPARED_CHECKOUT_PROTOCOL,
            Self::SetupOutput(output) if matches!(output.owner, CheckoutOwner::Home(_)) => {
                HOMES_PROTOCOL
            }
            Self::SetupOutput(_) => PREPARED_CHECKOUT_PROTOCOL,
            Self::Skills(_) | Self::SkillsReply(_) => SKILLS_PROTOCOL,
            Self::Journal(record) if matches!(record.body, JournalBody::Skills { .. }) => {
                SKILLS_PROTOCOL
            }
            Self::Journal(record)
                if matches!(
                    record.body,
                    JournalBody::SetupStarted { .. } | JournalBody::SetupFinished { .. }
                ) =>
            {
                PREPARED_CHECKOUT_PROTOCOL
            }
            _ if self.channel() == LinkChannel::Script => SCRIPT_PROTOCOL,
            _ => NODE_LINK_PROTOCOLS.min,
        }
    }

    /// Whether a backend holding an executor credential may send this frame
    /// to the machine; the typed form of [`EXECUTOR_LINK_REQUESTS`].
    #[must_use]
    pub fn admitted_from_executor(&self) -> bool {
        match self {
            Self::Hello(_)
            | Self::Heartbeat { .. }
            | Self::HeartbeatReply { .. }
            | Self::Launch(_)
            | Self::Prompt { .. }
            | Self::Cancel { .. }
            | Self::Stop { .. }
            | Self::Ack { .. }
            | Self::Response { .. }
            | Self::Capabilities
            | Self::ScriptStart(_)
            | Self::ScriptStop(_)
            | Self::Skills(_)
            | Self::PushWip(_)
            | Self::SecretPut(_)
            | Self::SecretForget(_)
            | Self::SecretList(_)
            | Self::ForgeToken(_)
            | Self::CheckoutRead(_)
            | Self::OneShot(_)
            | Self::OneShotCancel(_)
            | Self::HomeOpen(_)
            | Self::HomePush(_)
            | Self::HomeStop(_)
            | Self::PtyOpen(_)
            | Self::PtyInput(_)
            | Self::PtyResize(_)
            | Self::PtyKill(_)
            | Self::PtyAck(_)
            | Self::HomeCall(_)
            | Self::HomeCallCancel(_)
            | Self::SetupRetry(_)
            | Self::NodeInvite(_)
            | Self::WorkerStop(_)
            | Self::Steer(_) => true,
            Self::Welcome(_)
            | Self::Journal(_)
            | Self::ReplayComplete { .. }
            | Self::Request(_)
            | Self::CancelRequest { .. }
            | Self::CapabilitiesReply { .. }
            | Self::StopAck { .. }
            | Self::ScriptStarted(_)
            | Self::ScriptOutput(_)
            | Self::ScriptExited(_)
            | Self::SetupOutput(_)
            | Self::SkillsReply(_)
            | Self::PushWipReply(_)
            | Self::SecretReply(_)
            | Self::ForgeTokenReply(_)
            | Self::CheckoutReadReply(_)
            | Self::OneShotReply(_)
            | Self::HomeOpenReply(_)
            | Self::HomePushReply(_)
            | Self::HomeStopAck(_)
            | Self::PtyOutput(_)
            | Self::PtyExited(_)
            | Self::HomeCallReply(_)
            | Self::HomeEvents(_)
            | Self::SetupRetryReply(_)
            | Self::NodeInviteReply(_)
            | Self::WorkerStopReply(_)
            | Self::SteerReply(_) => false,
        }
    }

    /// A copy of this frame without the fields a link on `protocol` does not
    /// know, or `None` when the frame is fine as it is. Only the optional
    /// exit reason ([`EXIT_REASON_PROTOCOL`]) is dropped this way.
    #[must_use]
    pub fn for_protocol(&self, protocol: u32) -> Option<Self> {
        if protocol >= EXIT_REASON_PROTOCOL {
            return None;
        }
        match self {
            Self::PtyExited(exited) if exited.exit_reason.is_some() => {
                Some(Self::PtyExited(PtyExited {
                    exit_reason: None,
                    ..exited.clone()
                }))
            }
            Self::ScriptExited(exited) if exited.exit_reason.is_some() => {
                let mut exited = exited.clone();
                exited.exit_reason = None;
                Some(Self::ScriptExited(exited))
            }
            _ => None,
        }
    }

    /// Encode as JSON.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidParams`] `node-link-frame-too-large` past
    /// [`MAX_FRAME_BYTES`]; [`Error::Internal`] if serialization fails.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let bytes = serde_json::to_vec(self)
            .map_err(|e| Error::Internal(format!("node link frame encode: {e}")))?;
        check_frame_size(bytes.len())?;
        Ok(bytes)
    }

    /// Decode a JSON frame.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidParams`] for an oversized or malformed frame.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        check_frame_size(bytes.len())?;
        serde_json::from_slice(bytes).map_err(|e| {
            // A malformed secret frame may carry a value anywhere: its
            // error names only the frame type.
            if carries_secret(bytes) {
                Error::InvalidParams("node-link-frame-invalid: malformed secret frame".into())
            } else {
                Error::InvalidParams(format!("node-link-frame-invalid: {e}"))
            }
        })
    }
}

/// Whether undecodable `bytes` may be a secret or forge token frame (any
/// mention of one, or of a `"token"` member, counts, so a value is never
/// echoed by mistake).
fn carries_secret(bytes: &[u8]) -> bool {
    let mentions = |needle: &[u8]| {
        bytes
            .windows(needle.len())
            .any(|w| w.eq_ignore_ascii_case(needle))
    };
    mentions(b"secret") || mentions(b"forgetoken") || mentions(b"\"token\"")
}

fn check_frame_size(len: usize) -> Result<()> {
    if len > MAX_FRAME_BYTES {
        return Err(Error::InvalidParams(format!(
            "node-link-frame-too-large: {len} bytes (limit {MAX_FRAME_BYTES})"
        )));
    }
    Ok(())
}

/// One durable record the node journals for an agent or (nodeProtocol 19)
/// a home, and streams to head. `seq` increases by one per record across
/// the whole lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawJournalRecord", into = "RawJournalRecord")]
pub struct JournalRecord {
    pub seq: NodeCounter,
    pub owner: RecordOwner,
    pub workspace_id: WorkspaceId,
    pub turn_id: Option<String>,
    pub recorded_at: String,
    pub body: JournalBody,
}

impl JournalRecord {
    /// The agent the record is about; `None` for a home's record.
    #[must_use]
    pub fn agent_id(&self) -> Option<&AgentId> {
        self.owner.agent()
    }
}

/// Whose record a [`JournalRecord`] is: exactly one of `agentId` or
/// `homeId` on the wire.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RecordOwner {
    Agent(AgentId),
    Home(HomeId),
}

impl RecordOwner {
    #[must_use]
    pub fn agent(&self) -> Option<&AgentId> {
        match self {
            Self::Agent(agent) => Some(agent),
            Self::Home(_) => None,
        }
    }

    #[must_use]
    pub fn home(&self) -> Option<&HomeId> {
        match self {
            Self::Agent(_) => None,
            Self::Home(home) => Some(home),
        }
    }
}

impl From<AgentId> for RecordOwner {
    fn from(agent: AgentId) -> Self {
        Self::Agent(agent)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawJournalRecord {
    seq: NodeCounter,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    home_id: Option<HomeId>,
    workspace_id: WorkspaceId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    turn_id: Option<String>,
    recorded_at: String,
    body: JournalBody,
}

impl TryFrom<RawJournalRecord> for JournalRecord {
    type Error = &'static str;

    fn try_from(raw: RawJournalRecord) -> std::result::Result<Self, Self::Error> {
        let owner = match (raw.agent_id, raw.home_id) {
            (Some(agent), None) => RecordOwner::Agent(agent),
            (None, Some(home)) => RecordOwner::Home(home),
            _ => return Err("a journal record names exactly one of agentId or homeId"),
        };
        Ok(Self {
            seq: raw.seq,
            owner,
            workspace_id: raw.workspace_id,
            turn_id: raw.turn_id,
            recorded_at: raw.recorded_at,
            body: raw.body,
        })
    }
}

impl From<JournalRecord> for RawJournalRecord {
    fn from(record: JournalRecord) -> Self {
        let (agent_id, home_id) = match record.owner {
            RecordOwner::Agent(agent) => (Some(agent), None),
            RecordOwner::Home(home) => (None, Some(home)),
        };
        Self {
            seq: record.seq,
            agent_id,
            home_id,
            workspace_id: record.workspace_id,
            turn_id: record.turn_id,
            recorded_at: record.recorded_at,
            body: record.body,
        }
    }
}

/// What a [`JournalRecord`] reports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum JournalBody {
    /// The agent's isolated checkout is ready at `base_commit` and its
    /// provider session is set up; prompts can run.
    #[serde(rename_all = "camelCase")]
    Started { base_commit: String },
    /// An ACP notification from the provider (`session/update` params).
    #[serde(rename_all = "camelCase")]
    Notification { notification: Value },
    /// A turn finished; `stop_reason` is the ACP stop reason. `usage` and
    /// `meta` are the provider's end-of-turn `usage` and `_meta`, verbatim,
    /// when it sent them: head records the turn's tokens from them.
    #[serde(rename_all = "camelCase")]
    TurnEnded {
        stop_reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<Value>,
    },
    /// The agent's provider process exited. `error` stays
    /// `"<code>: <detail>"`; protocol 6 adds the structured `failure`.
    #[serde(rename_all = "camelCase")]
    Exited {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        failure: Option<ExitFailure>,
    },
    /// nodeProtocol 10: the setup script started in a fresh checkout.
    #[serde(rename_all = "camelCase")]
    SetupStarted { started_at: String },
    /// nodeProtocol 10: how setup ended, before `started`. `exit_code`
    /// when the script exited; `error` (`"<code>: <detail>"`) when it
    /// failed without one.
    #[serde(rename_all = "camelCase")]
    SetupFinished {
        state: SetupState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        finished_at: String,
    },
    /// nodeProtocol 12: the skills the machine found for the agent (its
    /// user skills for the launch's profile and its checkout's project
    /// skills), before `started`.
    #[serde(rename_all = "camelCase")]
    Skills { skills: Vec<MachineSkill> },
    /// nodeProtocol 19, a home's record: the machine pushed the home
    /// checkout. `rewritten` is the old `home/head` tip a non-fast-forward
    /// push replaced.
    #[serde(rename_all = "camelCase")]
    HomePushed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        head: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wip: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rewritten: Option<String>,
    },
    /// nodeProtocol 26: the remote agent's provider session initialized and
    /// bound its ACP session for §5.5b background-worker observation.
    #[serde(rename_all = "camelCase")]
    WorkerSession {
        connection_generation: String,
        acp_session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        adapter_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        adapter_version: Option<String>,
        negotiated: bool,
    },
    /// nodeProtocol 26: one diverted provider worker frame (§5.5b).
    #[serde(rename_all = "camelCase")]
    WorkerEvent {
        connection_generation: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        update: Value,
        received_at_ms: u64,
    },
    /// nodeProtocol 27: whether the agent's provider session takes a steer
    /// (its adapter advertised `_session/steering`). Sent after each
    /// `started`, and again to a backend that restarted; an `exited` ends it.
    #[serde(rename_all = "camelCase")]
    Steering { supported: bool },
}

/// `exited.failure`: the structured form of an exit error. `data` is
/// present only for `node-capacity` and is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExitFailure {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<CapacityRefusal>,
}

/// How head treats an incoming record given its highest ingested sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JournalOrder {
    /// The next record: ingest it, then ack its `seq`.
    Next,
    /// Already ingested (a replay after reconnect): skip it, ack again.
    Duplicate,
    /// Records are missing before this one: do not ingest; the link resyncs.
    Gap,
}

impl JournalOrder {
    /// Classify `seq` against `acked`, the highest contiguous sequence head
    /// has ingested.
    #[must_use]
    pub fn classify(acked: NodeCounter, seq: NodeCounter) -> Self {
        if seq <= acked {
            Self::Duplicate
        } else if acked.0.checked_add(1) == Some(seq.0) {
            Self::Next
        } else {
            Self::Gap
        }
    }
}

#[cfg(test)]
mod tests;
