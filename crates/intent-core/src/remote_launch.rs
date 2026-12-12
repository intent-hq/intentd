//! The data the remote-launch feature port (`intent_services::RemoteLaunchPort`)
//! exchanges: where a remote agent runs, as recorded on head and projected
//! to clients.

use serde::{Deserialize, Serialize};

use crate::placement::{AgentPlacement, CapacityRefusal};
use crate::{AgentId, WorkspaceId};

pub mod workspace_api;

/// Place the just-created agent `agent_id` on the node its admission
/// resolved (`view`): record it on the node's lease and point its `base`
/// ref at `view.base_commit`. Its provider process starts on its first turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteLaunchRequest {
    pub workspace_id: WorkspaceId,
    pub agent_id: AgentId,
    pub view: RemotePlacementView,
}

/// One agent head runs on an execution node, under `lease_id`. Head claims
/// these agents when it binds a link; the node stops agents it runs that
/// head does not claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteAgentRecord {
    pub agent_id: AgentId,
    pub workspace_id: WorkspaceId,
    pub node_id: String,
    pub lease_id: String,
    pub created_at: String,
}

/// Why a remote agent ends for good on its machine: its checkout is
/// removed there after a final WIP push.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FinalStopReason {
    AgentDeleted,
    AgentRetired,
    WorkspaceRetired,
    WorkspaceDeleted,
    MachineRemoved,
}

impl FinalStopReason {
    /// The stored and documented spelling.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AgentDeleted => "agent-deleted",
            Self::AgentRetired => "agent-retired",
            Self::WorkspaceRetired => "workspace-retired",
            Self::WorkspaceDeleted => "workspace-deleted",
            Self::MachineRemoved => "machine-removed",
        }
    }

    /// Parse the stored spelling.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        [
            Self::AgentDeleted,
            Self::AgentRetired,
            Self::WorkspaceRetired,
            Self::WorkspaceDeleted,
            Self::MachineRemoved,
        ]
        .into_iter()
        .find(|reason| reason.as_str() == value)
    }

    /// Whether the agent's session can come back (a retired agent or
    /// workspace can be restored), so its placement record is kept after
    /// the final stop is acknowledged.
    #[must_use]
    pub fn keeps_placement(self) -> bool {
        matches!(self, Self::AgentRetired | Self::WorkspaceRetired)
    }
}

/// A final stop head has asked for and the machine has not acknowledged
/// yet: kept durably, resent at every bind, and while it exists the
/// machine's final WIP push for the agent is accepted into `repo_path`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteFinalStopRecord {
    pub agent_id: AgentId,
    pub workspace_id: WorkspaceId,
    pub machine_id: String,
    pub lease_id: String,
    /// The stop's id, reused by every resend.
    pub stop_id: String,
    pub reason: FinalStopReason,
    /// The workspace's repository (refs are shared with its worktrees), so
    /// the push lands even after the worktree is removed.
    pub repo_path: String,
    pub requested_at: String,
    /// The agent's submodule pins with their repositories, so its last
    /// module pushes land too.
    pub submodules: Vec<FinalStopSubmodule>,
}

/// A pinned submodule repository a final push may land in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FinalStopSubmodule {
    pub path: String,
    pub module_key: String,
    /// The submodule repository's git dir when the record was written.
    pub git_dir: String,
}

/// What draining a workspace's remote agents before its folder is purged
/// did: the agents given a final stop, and the agents whose machine may
/// still push into the folder.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RemoteDrain {
    /// Agents that got a final stop from this drain.
    pub stopped: Vec<AgentId>,
    /// Final stops not acknowledged when the drain gave up waiting.
    pub holds: Vec<RemoteDrainHold>,
}

/// One remote agent whose machine has not acknowledged its final stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteDrainHold {
    pub agent_id: AgentId,
    pub machine_id: String,
    /// The machine's display name, or its id when unknown.
    pub machine_name: String,
    /// Whether a link to the machine was up when the drain gave up.
    pub online: bool,
}

/// How long head keeps an unacknowledged final stop before it drops the
/// record anyway (the machine's next bind sweep removes the checkout).
pub const FINAL_STOP_BOUND: std::time::Duration = std::time::Duration::from_secs(7 * 24 * 60 * 60);

/// Session `metadata` key recording where a remote agent runs: the agent
/// projection reads it, and an agent carrying it never runs locally.
/// Daemon-owned: it is written when the agent is created with a remote
/// placement and by the remote-launch writers only; whole-document metadata
/// writes and create-time caller metadata can neither set nor clear it. The
/// lease an agent runs under is the remote-agent record's.
pub const REMOTE_PLACEMENT_METADATA_KEY: &str = "remotePlacement";

/// Session `metadata` key of an agent that a workspace import brought in and
/// that still needs a runner from this daemon's ordered machine list
/// (nodes.md "Workspace homes" → "Imported workspaces"). Its value is the
/// string `"1"`. Written by the import only; removed once the agent is
/// placed or chosen to run here.
pub const IMPORT_PLACEMENT_PENDING_METADATA_KEY: &str = "importPlacementPending";

/// `effectiveIsolation` of a remote agent: `pending` until the node has its
/// isolated checkout ready, then `isolated`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EffectiveIsolation {
    Pending,
    Isolated,
}

/// `placementError`: why a remote agent could not be started on its node.
/// `code` is the node's error code (for example `node-capacity`), `detail`
/// its message. A `node-capacity` refusal also carries the limit it hit
/// (`data`) and `retryable: true`; both are absent otherwise.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementError {
    pub code: String,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<PlacementErrorData>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
}

/// `placementError.data`: a machine's capacity refusal, or a cloud machine
/// error's data (`cloud-quota`, `cloud-machine-unavailable`) without its
/// `code`. Never a key or token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PlacementErrorData {
    Capacity(CapacityRefusal),
    Cloud(serde_json::Map<String, serde_json::Value>),
}

/// Longest `placementError.detail` kept, in UTF-8 bytes: the field rides
/// every `agent.list` row, and node errors can quote command output.
pub const PLACEMENT_ERROR_DETAIL_MAX_BYTES: usize = 512;

/// Longest `placementError.code` kept, in bytes.
const PLACEMENT_ERROR_CODE_MAX_BYTES: usize = 64;

fn cap(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_owned();
    }
    let mut end = max.saturating_sub('…'.len_utf8());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

impl PlacementError {
    /// A placement error with `code` and `detail` capped to their list-row
    /// budgets.
    #[must_use]
    pub fn new(code: &str, detail: &str) -> Self {
        Self {
            code: cap(code, PLACEMENT_ERROR_CODE_MAX_BYTES),
            detail: cap(detail, PLACEMENT_ERROR_DETAIL_MAX_BYTES),
            data: None,
            retryable: None,
        }
    }

    /// A machine's capacity refusal: `node-capacity` with the limit it hit,
    /// retryable.
    #[must_use]
    pub fn capacity(detail: &str, refusal: CapacityRefusal) -> Self {
        Self {
            data: Some(PlacementErrorData::Capacity(refusal)),
            retryable: Some(true),
            ..Self::new("node-capacity", detail)
        }
    }

    /// A cloud machine start failure: `data` is the error's data; its `code`
    /// becomes the placement error's code and `retryable` its own field.
    #[must_use]
    pub fn cloud(detail: &str, data: &serde_json::Value) -> Self {
        let mut data = data.as_object().cloned().unwrap_or_default();
        let code = data
            .remove("code")
            .and_then(|code| code.as_str().map(str::to_owned))
            .unwrap_or_else(|| "remote-launch-failed".to_owned());
        let retryable = data.remove("retryable").and_then(|r| r.as_bool());
        Self {
            data: (!data.is_empty()).then_some(PlacementErrorData::Cloud(data)),
            retryable,
            ..Self::new(&code, detail)
        }
    }

    /// Split a node error (`"<code>: <detail>"`) into its code and detail;
    /// an error without a code is `node-agent-start-failed`.
    #[must_use]
    pub fn from_node_error(error: &str) -> Self {
        match error.split_once(": ") {
            Some((code, detail))
                if !code.is_empty()
                    && code
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') =>
            {
                Self::new(code, detail)
            }
            _ => Self::new("node-agent-start-failed", error),
        }
    }
}

/// What a remote launch needs from the machine it is placed on, for
/// placement across exposed machines.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent facts placement reads, not a state machine"
)]
pub struct RemoteLaunchNeeds {
    /// The base provider id the machines report (`claude-code`, `codex`),
    /// without a profile suffix.
    pub provider: String,
    /// The requested model; `None` for the provider's default.
    pub model: Option<String>,
    /// The launch sends a selected profile's environment, so the machine's
    /// own sign-in does not apply.
    pub with_profile: bool,
    /// The launch's profile environment sets at least one variable (a
    /// `kind: "set"` entry). A cloud machine has no sign-in of its own and
    /// runs only such launches.
    pub sets_profile_env: bool,
    /// The provider reference as given (`claude-code`, `codex@work`), for
    /// `cloud-profile-required` data.
    pub provider_ref: String,
    /// The placement is the parent's, inherited by a sub-agent created
    /// with none: from an agent on a cloud machine it means that sandbox.
    /// An explicit `target: "e2b"` always means a new sandbox.
    pub inherited: bool,
    /// A machine sign-in launch: the Default configuration sending nothing,
    /// so a signed-out machine is `machine-not-signed-in`.
    pub machine_sign_in: bool,
    /// A machine sign-in launch with a marked profile to fall back on: a
    /// signed-out machine stays a candidate, and the profile is sent if one
    /// is chosen.
    pub profile_fallback: bool,
}

/// The [`REMOTE_PLACEMENT_METADATA_KEY`] value: the projection fields of an
/// agent placed on a node, computed when they change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemotePlacementView {
    pub node_id: String,
    pub lease_id: String,
    pub node_name: String,
    /// The resolved placement: the request with the node's platform and id.
    pub placement: AgentPlacement,
    pub effective_isolation: EffectiveIsolation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement_error: Option<PlacementError>,
    /// The commit the agent starts from (its `base` ref).
    pub base_commit: String,
    /// The submodules populated in the workspace's checkout when the agent
    /// was placed, each with its module `base` ref. They name the only
    /// submodule repositories its machine may reach. `None` for an agent
    /// placed before pins were captured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submodules: Option<Vec<crate::node_link::SubmodulePin>>,
    /// The setup of the agent's checkout on its machine, from its first
    /// nodeProtocol 10 launch; stored without output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<RemoteSetupStatus>,
    /// `workspace.create`'s explicit setup script, kept for its initial
    /// agent's later launches; never projected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_script: Option<String>,
    /// The skills its machine last reported for it (nodeProtocol 12), for
    /// `skill.list` with its `agentId`; never projected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skills: Option<Vec<crate::node_link::MachineSkill>>,
    /// The agent whose checkout this sub-agent works in on their machine
    /// (nodeProtocol 13), sent as `checkoutOf` at every launch; never
    /// projected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_checkout_of: Option<crate::AgentId>,
    /// The workspace home (its `homeId`) whose checkout the agent works in
    /// on its machine (nodeProtocol 19), set when it was placed on the
    /// home's machine without an explicit checkout; sent as `checkoutOf`
    /// while it is still the workspace's home there. Never projected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home_checkout: Option<crate::HomeId>,
    /// The parent whose work this sub-agent, on another machine than the
    /// parent's, starts from (nodeProtocol 13); never projected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_work: Option<ParentWork>,
    /// The machine (`nodeId`) of the agent's last launch, kept without a
    /// machine, so a launch on another one tells the agent; never projected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launched_on: Option<String>,
    /// Whether the agent's last launch ran on its machine's own sign-in
    /// (sent nothing), kept so a run reattached after a restart keeps that
    /// account (intent-hq/intent#9100); never projected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launched_machine_sign_in: Option<bool>,
    /// While the agent's cloud machine starts (`AgentLite.cloudStart`).
    /// `node_id` and `lease_id` stay empty until its link binds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloud_start: Option<crate::machines::CloudStart>,
}

/// Where a sub-agent with its own checkout starts from: the owner of the
/// parent's checkout, and how its work was copied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParentWork {
    pub agent_id: crate::AgentId,
    /// `None` until copied, and when the parent had no saved work: the
    /// sub-agent then starts from the workspace's last commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copied: Option<ParentWorkCopy>,
    /// The parent runs on the backend, in the workspace checkout: the copy
    /// is that checkout's commit and uncommitted changes, not the parent's
    /// refs (an isolated sub-agent of a local parent).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub workspace: bool,
    /// The parent works in this workspace home's checkout: the copy is the
    /// home's `home/head` and `home/wip`, pushed when the sub-agent starts
    /// (an isolated sub-agent of a parent in the home checkout).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home: Option<crate::HomeId>,
}

/// How a sub-agent got its parent's work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ParentWorkCopy {
    /// The parent's machine pushed it when the sub-agent was created.
    Pushed,
    /// The parent's machine could not push now: its last push.
    LastPush,
}

/// Session `metadata` key of a backend sub-agent of a remote agent: where
/// the parent's work was saved when the sub-agent was created
/// ([`BackendParentWork`]). Written only by the daemon.
pub const BACKEND_PARENT_WORK_METADATA_KEY: &str = "backendParentWork";

/// The parent's work a backend (`target: "local"`) sub-agent of a remote
/// agent can read: the commits of the owner of the parent's checkout and
/// its uncommitted changes, as saved in its refs. The sub-agent works in the
/// workspace's shared checkout and is told where they are.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackendParentWork {
    pub agent_id: crate::AgentId,
    /// The parent's `head` commit; `None` when it has saved no work yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    /// The parent's `wip` commit, when it differs from `head`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wip: Option<String>,
    /// The same for each pinned submodule the parent saved work in.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub submodules: Vec<BackendParentModule>,
    pub copied: ParentWorkCopy,
}

/// A submodule's part of [`BackendParentWork`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackendParentModule {
    /// From the superproject root.
    pub path: String,
    pub head: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wip: Option<String>,
}

impl BackendParentWork {
    /// The parent's ref `name` (`head` or `wip`) in workspace `workspace_id`.
    #[must_use]
    pub fn parent_ref(&self, workspace_id: &str, name: &str) -> String {
        format!(
            "refs/intent/ws/{workspace_id}/agents/{}/{name}",
            self.agent_id
        )
    }

    fn saved(&self) -> &'static str {
        match self.copied {
            ParentWorkCopy::Pushed => "saved when this agent was created",
            ParentWorkCopy::LastPush => {
                "as its machine last pushed it (it could not push again now)"
            }
        }
    }

    /// Where the parent's work is, for the sub-agent's instructions and the
    /// create result's `notice`.
    #[must_use]
    pub fn notice(&self, workspace_id: &str) -> String {
        let short = |commit: &str| commit.get(..12).unwrap_or(commit).to_owned();
        let Some(head) = self.head.as_deref() else {
            return format!(
                "This sub-agent runs on the backend, and its parent has saved no work yet: its commits will be at `{}` and its uncommitted changes at `{}` once its machine pushes them (after each `ws.git.commit`, before each report to its parent, and at the end of its turns).",
                self.parent_ref(workspace_id, "head"),
                self.parent_ref(workspace_id, "wip")
            );
        };
        let wip = self.wip.as_deref().map_or_else(
            || " The parent had no uncommitted changes.".to_owned(),
            |wip| {
                format!(
                    " Its uncommitted changes are commit {} at `{}` (its tree is the parent's working tree).",
                    short(wip),
                    self.parent_ref(workspace_id, "wip")
                )
            },
        );
        format!(
            "This sub-agent runs on the backend in the workspace's checkout, which does not have its parent's work. The parent's commits are at `{}` (commit {}), {}.{wip} Read them with git (for example `git show <ref>:<path>` or `git diff HEAD <ref>`); do not reset the shared checkout to them.",
            self.parent_ref(workspace_id, "head"),
            short(head),
            self.saved()
        )
    }

    /// Read the value from a session's `metadata`, if it carries one.
    #[must_use]
    pub fn from_metadata(metadata: Option<&serde_json::Value>) -> Option<Self> {
        let value = metadata?.get(BACKEND_PARENT_WORK_METADATA_KEY)?;
        serde_json::from_value(value.clone()).ok()
    }
}

/// Where a remote agent's checkout setup is (`methods/nodes.md` §
/// Prepared checkout).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RemoteSetupState {
    /// The machine is preparing the checkout.
    Pending,
    /// The setup script runs.
    Running,
    Completed,
    Failed,
    /// The workspace has no setup script.
    Skipped,
}

/// A remote agent's checkout setup on its machine. `output` and
/// `outputTruncated` are on detail reads only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteSetupStatus {
    pub state: RemoteSetupState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_truncated: Option<bool>,
}

/// `error.data.code` values of `agent.retrySetup` and
/// `ws.workspace.retrySetup()` (nodes.md "Retrying a remote agent's setup").
pub mod setup_retry {
    /// The agent is not a remote agent with a prepared checkout.
    pub const NOT_REMOTE: &str = "setup-retry-not-remote";
    /// Its setup is not `failed` (and no retry runs).
    pub const NOT_FAILED: &str = "setup-retry-not-failed";
    /// It works in another agent's checkout or in a home.
    pub const SHARED_CHECKOUT: &str = "setup-retry-shared-checkout";
    /// The workspace has no setup script now.
    pub const NO_SCRIPT: &str = "setup-retry-no-script";
    /// A user's call while the agent runs a turn.
    pub const AGENT_BUSY: &str = "agent-busy";
    /// The agent does not run on its machine now.
    pub const AGENT_NOT_RUNNING: &str = "agent-not-running";
    /// How long the backend waits for the machine's `setupRetryReply`.
    pub const REPLY_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
}

/// The longest `setup.error` a placement keeps, in bytes.
pub const SETUP_ERROR_CAP_BYTES: usize = 160;

impl RemoteSetupStatus {
    /// `error` cut to [`SETUP_ERROR_CAP_BYTES`] on a character boundary.
    #[must_use]
    /// Control characters become spaces, so the cap holds after JSON
    /// escaping too.
    pub fn capped_error(error: &str) -> String {
        let error: String = error
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        let mut end = error.len().min(SETUP_ERROR_CAP_BYTES);
        while !error.is_char_boundary(end) {
            end -= 1;
        }
        error[..end].to_owned()
    }

    #[must_use]
    pub fn pending() -> Self {
        Self {
            state: RemoteSetupState::Pending,
            exit_code: None,
            error: None,
            started_at: None,
            finished_at: None,
            output: None,
            output_truncated: None,
        }
    }
}

impl RemotePlacementView {
    /// The agent's submodule pins; empty when it has none.
    #[must_use]
    pub fn pins(&self) -> &[crate::node_link::SubmodulePin] {
        self.submodules.as_deref().unwrap_or_default()
    }

    /// Whether the agent was placed on a cloud machine (`target: "e2b"`).
    #[must_use]
    pub fn is_cloud(&self) -> bool {
        self.placement.is_cloud()
    }

    /// Whether the agent runs on no machine yet: a cloud agent whose
    /// sandbox starts or is gone.
    #[must_use]
    pub fn is_unlinked(&self) -> bool {
        self.node_id.is_empty()
    }

    /// Whether both agents run on the same machine now. Two agents with no
    /// machine yet do not: their sandboxes may differ.
    #[must_use]
    pub fn shares_machine_with(&self, other: &Self) -> bool {
        !self.is_unlinked() && self.node_id == other.node_id
    }

    /// Read the view from a session's `metadata`, if it carries one.
    #[must_use]
    pub fn from_metadata(metadata: Option<&serde_json::Value>) -> Option<Self> {
        let value = metadata?.get(REMOTE_PLACEMENT_METADATA_KEY)?;
        serde_json::from_value(value.clone()).ok()
    }
}

/// A placed agent's submodule pin as the agent projection shows it
/// (detail reads only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteSubmodulePin {
    /// From the superproject root.
    pub path: String,
    pub commit: String,
}

/// What a remote agent starts from, captured together when it is placed:
/// the checkout's `HEAD` commit and its populated submodules' commits.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RemoteCheckoutBase {
    pub commit: String,
    pub submodules: Vec<crate::node_link::SubmodulePin>,
}

/// The message a remote launch reports to its caller: what the agent starts
/// from. Uncommitted changes in the workspace (and, with `submodules`,
/// in its submodules) stay on head.
#[must_use]
pub fn launch_notice(node_name: &str, base_commit: &str, submodules: bool) -> String {
    launch_notice_with_setup(node_name, base_commit, submodules, false)
}

/// [`launch_notice`], saying also that the workspace's setup script runs on
/// the machine before the agent starts when `setup`.
#[must_use]
pub fn launch_notice_with_setup(
    node_name: &str,
    base_commit: &str,
    submodules: bool,
    setup: bool,
) -> String {
    let short = base_commit.get(..12).unwrap_or(base_commit);
    let mut notice = format!(
        "The agent runs on execution node \"{node_name}\" and starts from commit {short} (the workspace's last commit). Uncommitted changes in the workspace are not carried to the remote agent; commit them first if it needs them."
    );
    if !crate::node_link::offers_prepared_checkout() {
        return notice;
    }
    if submodules {
        notice.push_str(" Its submodules start from the commits checked out in the workspace; uncommitted changes inside them are not carried either.");
    }
    if setup {
        notice.push_str(
            " The workspace's setup script runs on that machine before the agent starts.",
        );
    }
    notice
}

/// What an agent that shared the workspace's home checkout, and the user,
/// are told when it starts in a checkout of its own after the home moved.
#[must_use]
pub fn home_moved_notice(node_name: &str) -> String {
    format!(
        "The workspace's home moved. This agent stays on \"{node_name}\" with its own copy of the home's last saved work. Changes here and in the home no longer reach each other."
    )
}

/// The launch notice of a remote agent's sub-agent that starts from its
/// parent's work (nodeProtocol 13), or `None` for any other agent.
/// `workspace_id` and `agent_id` name the sub-agent's `head` ref, which
/// nothing merges on its own; `parent_here` says its parent runs on the same
/// machine, where each push of the sub-agent's work also leaves that ref.
#[must_use]
pub fn sub_agent_notice(
    view: &RemotePlacementView,
    workspace_id: &str,
    agent_id: &str,
    parent_here: bool,
) -> Option<String> {
    let node_name = &view.node_name;
    if view.home_checkout.is_some() {
        return Some(format!(
            "The agent runs on \"{node_name}\" in the workspace's home checkout there: it sees the user's and other agents' changes as they happen, and its work is backed up with the home."
        ));
    }
    if view.shared_checkout_of.is_some() {
        return Some(format!(
            "The agent runs on execution node \"{node_name}\" in its parent's checkout there: it sees the parent's uncommitted changes as they happen, and its work reaches the backend in the parent's refs."
        ));
    }
    let work = view.parent_work.as_ref()?;
    let short = view.base_commit.get(..12).unwrap_or(&view.base_commit);
    let start = match work.copied {
        Some(ParentWorkCopy::Pushed) => format!(
            "starts from its parent's commits: commit {short}, saved when its checkout was set up"
        ),
        Some(ParentWorkCopy::LastPush) => format!(
            "starts from its parent's last pushed commit {short} (the parent's machine could not push now)"
        ),
        // A copy not taken yet: the create reads it before it returns,
        // also for a cloud sandbox that starts after.
        None if work.workspace => "starts from its parent's last commit".to_owned(),
        // A new sandbox: its copy is taken when it starts, not at create.
        None if view.is_unlinked() => "starts from its parent's commits as they are when its sandbox starts (the parent's checkout is pushed then), or the workspace's last commit if the parent has pushed none".to_owned(),
        // Not copied yet, or the parent had pushed nothing.
        None => "starts from its parent's last pushed commit, or the workspace's last commit if the parent has pushed none".to_owned(),
    };
    // A parent on another machine reads only its own refs there.
    let head = format!("refs/intent/ws/{workspace_id}/agents/{agent_id}/head");
    // Its turn ends before its turn-end push lands, and a push that fails
    // does not hold back its report.
    let when = "The ref is updated after each `ws.git.commit`, before each report it sends and a few seconds after each of its turns; if a merge lacks a commit, wait a few seconds and merge again.";
    let back = if work.workspace {
        format!(
            "Nothing merges its commits on its own: they reach the backend on its `head` ref. Run `git merge {head}` to take them. {when}"
        )
    } else if parent_here {
        format!(
            "Nothing merges its commits on its own: they reach its `head` ref, also on this machine. Run `git merge {head}` in the parent's checkout to take them. {when}"
        )
    } else {
        format!(
            "Nothing merges its commits on its own: they reach the backend on its `head` ref, `{head}`, which is not on the parent's machine. Merge it in the workspace checkout. {when}"
        )
    };
    Some(format!(
        "The agent runs on execution node \"{node_name}\" in its own checkout and {start}. {NOT_COPIED} Later work of either agent is not shared. {back}"
    ))
}

/// What a sub-agent's notice says about uncommitted changes: only commits
/// are copied, so the parent commits first.
const NOT_COPIED: &str =
    "Uncommitted changes are not copied: commit what a sub-agent needs before you create it.";

/// A sub-agent's own note on where its checkout starts, for its
/// instructions: only for one in a checkout of its own that starts from its
/// parent's commits, else `None`.
#[must_use]
pub fn child_start_note(
    view: &RemotePlacementView,
    workspace_id: &str,
    agent_id: &str,
) -> Option<String> {
    if view.home_checkout.is_some() || view.shared_checkout_of.is_some() {
        return None;
    }
    let work = view.parent_work.as_ref()?;
    let at = match work.copied {
        Some(_) => format!(
            " (commit {})",
            view.base_commit.get(..12).unwrap_or(&view.base_commit)
        ),
        None if !work.workspace && view.is_unlinked() => {
            " as they were when your sandbox started (or the workspace's last commit if it had pushed none)".to_owned()
        }
        None => String::new(),
    };
    Some(format!(
        "You work in a checkout of your own. It starts from your parent's commits{at}; your parent's uncommitted changes are not in it. Your commits reach the backend on `refs/intent/ws/{workspace_id}/agents/{agent_id}/head`, where your parent merges them, after each `ws.git.commit`, before each `ws.agent.reportToParent` and at the end of each turn."
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn own_checkout_view(parent_work: ParentWork) -> RemotePlacementView {
        RemotePlacementView {
            node_id: String::new(),
            lease_id: String::new(),
            node_name: "Agent37".into(),
            placement: AgentPlacement::default(),
            effective_isolation: EffectiveIsolation::Pending,
            placement_error: None,
            base_commit: "5ce732947ed4aa".into(),
            submodules: None,
            setup: None,
            setup_script: None,
            skills: None,
            shared_checkout_of: None,
            home_checkout: None,
            parent_work: Some(parent_work),
            launched_on: None,
            launched_machine_sign_in: None,
            cloud_start: None,
        }
    }

    /// A local parent's isolated child whose copy is not taken yet: its
    /// notice says it starts from the parent's work, never that changes are
    /// not carried.
    #[test]
    fn pending_copy_of_a_local_parents_work_is_announced() {
        let view = own_checkout_view(ParentWork {
            agent_id: crate::AgentId::from("agent-parent"),
            copied: None,
            workspace: true,
            home: None,
        });
        let notice = sub_agent_notice(&view, "ws-1", "agent-child", false).expect("a notice");
        assert!(notice.contains("in its own checkout"), "{notice}");
        assert!(
            notice.contains("Uncommitted changes are not copied"),
            "{notice}"
        );
        assert!(!notice.contains("not carried"), "{notice}");
        assert!(
            notice.contains("git merge refs/intent/ws/ws-1/agents/agent-child/head"),
            "{notice}"
        );
    }

    /// Nothing merges a child's commits on its own: every notice names its
    /// `head` ref. A parent in the workspace checkout, or on the child's
    /// machine, is told to merge it; one on another machine cannot read it
    /// there (the intent1 re-test found a cloud parent given no ref).
    #[test]
    fn a_parent_that_can_read_the_head_ref_is_told_to_merge_it() {
        let head = "refs/intent/ws/ws-1/agents/agent-child/head";
        let merge = format!("git merge {head}");
        for copied in [
            None,
            Some(ParentWorkCopy::Pushed),
            Some(ParentWorkCopy::LastPush),
        ] {
            for (workspace, home) in [
                (true, None),
                (false, None),
                (false, Some(crate::HomeId::from("home-1"))),
            ] {
                for parent_here in [false, true] {
                    let view = own_checkout_view(ParentWork {
                        agent_id: crate::AgentId::from("agent-parent"),
                        copied,
                        workspace,
                        home: home.clone(),
                    });
                    let notice = sub_agent_notice(&view, "ws-1", "agent-child", parent_here)
                        .expect("a notice");
                    assert!(notice.contains("in its own checkout"), "{notice}");
                    assert!(!notice.contains("not carried"), "{notice}");
                    assert!(notice.contains(head), "{notice}");
                    // Its turn ends before its turn-end push lands (the
                    // intent1 re-test merged on the completion wake, too soon).
                    assert!(
                        notice.contains("a few seconds after each of its turns"),
                        "{notice}"
                    );
                    assert_eq!(
                        notice.contains(&merge),
                        workspace || parent_here,
                        "{copied:?} here={parent_here}: {notice}"
                    );
                }
            }
        }
    }

    /// A sub-agent starts from its parent's commits only, wherever either
    /// runs: every notice says so and tells the parent to commit first; the
    /// child's own note says the same (user decision, 2026-12-11).
    #[test]
    fn only_commits_are_copied_and_both_agents_are_told() {
        for copied in [
            None,
            Some(ParentWorkCopy::Pushed),
            Some(ParentWorkCopy::LastPush),
        ] {
            for (workspace, home) in [
                (true, None),
                (false, None),
                (false, Some(crate::HomeId::from("home-1"))),
            ] {
                let view = own_checkout_view(ParentWork {
                    agent_id: crate::AgentId::from("agent-parent"),
                    copied,
                    workspace,
                    home,
                });
                let notice =
                    sub_agent_notice(&view, "ws-1", "agent-child", false).expect("a notice");
                assert!(
                    notice.contains("Uncommitted changes are not copied")
                        && notice.contains("commit what a sub-agent needs"),
                    "{copied:?}: {notice}"
                );
                assert!(
                    !notice.contains("with the parent's uncommitted"),
                    "{notice}"
                );
                let note = child_start_note(&view, "ws-1", "agent-child").expect("a note");
                assert!(note.contains("checkout of your own"), "{note}");
                assert!(note.contains("uncommitted changes are not in it"), "{note}");
                assert!(
                    note.contains("refs/intent/ws/ws-1/agents/agent-child/head"),
                    "{note}"
                );
                assert_eq!(
                    note.contains("5ce732947ed4"),
                    copied.is_some(),
                    "a copied commit is named: {note}"
                );
            }
        }
    }

    /// Only a sub-agent in a checkout of its own gets the note: one in its
    /// parent's checkout or the home's sees their changes as they happen.
    #[test]
    fn a_child_in_a_shared_checkout_gets_no_start_note() {
        let work = ParentWork {
            agent_id: crate::AgentId::from("agent-parent"),
            copied: None,
            workspace: false,
            home: None,
        };
        let mut shared = own_checkout_view(work.clone());
        shared.shared_checkout_of = Some(crate::AgentId::from("agent-parent"));
        assert_eq!(child_start_note(&shared, "ws-1", "agent-child"), None);
        let mut home = own_checkout_view(work);
        home.home_checkout = Some(crate::HomeId::from("home-1"));
        assert_eq!(child_start_note(&home, "ws-1", "agent-child"), None);
        let mut top = own_checkout_view(ParentWork {
            agent_id: crate::AgentId::from("x"),
            copied: None,
            workspace: false,
            home: None,
        });
        top.parent_work = None;
        assert_eq!(child_start_note(&top, "ws-1", "agent-child"), None);
    }

    /// Agents share a machine only once both are on it: a parent and a
    /// child whose sandboxes are still starting may end up apart.
    #[test]
    fn agents_with_no_machine_yet_do_not_share_one() {
        let on = |node: &str| {
            let mut view = own_checkout_view(ParentWork {
                agent_id: crate::AgentId::from("agent-parent"),
                copied: None,
                workspace: false,
                home: None,
            });
            view.node_id = node.into();
            view
        };
        assert!(on("sandbox-1").shares_machine_with(&on("sandbox-1")));
        assert!(!on("sandbox-1").shares_machine_with(&on("sandbox-2")));
        assert!(!on("").shares_machine_with(&on("")));
        assert!(!on("sandbox-1").shares_machine_with(&on("")));
    }

    /// A remote parent may have saved nothing: its child's notice never
    /// promises a copy still to come.
    #[test]
    fn a_remote_parents_child_without_a_copy_is_not_promised_one() {
        let mut view = own_checkout_view(ParentWork {
            agent_id: crate::AgentId::from("agent-parent"),
            copied: None,
            workspace: false,
            home: None,
        });
        view.node_id = "node-1".into();
        let notice = sub_agent_notice(&view, "ws-1", "agent-child", false).expect("a notice");
        assert!(!notice.contains("copied when"), "{notice}");
        assert!(notice.contains("the workspace's last commit"), "{notice}");
    }

    /// A remote parent's child in a new sandbox gets the parent's commits
    /// when its sandbox starts, not at create: its notice and its own note
    /// say so (the intent1 re-test saw a commit made just after the create
    /// in the child, under a notice that named no time).
    #[test]
    fn a_new_sandboxs_copy_is_said_to_be_taken_when_it_starts() {
        let view = own_checkout_view(ParentWork {
            agent_id: crate::AgentId::from("agent-parent"),
            copied: None,
            workspace: false,
            home: None,
        });
        assert!(view.is_unlinked());
        let notice = sub_agent_notice(&view, "ws-1", "agent-child", false).expect("a notice");
        assert!(
            notice.contains("as they are when its sandbox starts"),
            "{notice}"
        );
        let note = child_start_note(&view, "ws-1", "agent-child").expect("a note");
        assert!(note.contains("when your sandbox started"), "{note}");
    }

    /// Per-agent `CoW` sandboxes are retired: a backend sub-agent of a remote
    /// agent always works in the shared workspace checkout, so its notice
    /// names the parent's refs, even for metadata an older daemon marked
    /// `seeded` (its own checkout started from the parent's work).
    #[test]
    fn backend_parent_work_notice_always_names_the_shared_checkout() {
        for seeded in [false, true] {
            let work: BackendParentWork = serde_json::from_value(serde_json::json!({
                "agentId": "agent-parent",
                "head": "0123456789abcdef0123",
                "wip": "fedcba9876543210fedc",
                "copied": "pushed",
                "seeded": seeded,
            }))
            .expect("legacy metadata still parses");
            let notice = work.notice("ws-1");
            assert!(
                notice.contains("in the workspace's checkout"),
                "seeded={seeded}: {notice}"
            );
            assert!(
                notice.contains("`refs/intent/ws/ws-1/agents/agent-parent/head`")
                    && notice.contains("`refs/intent/ws/ws-1/agents/agent-parent/wip`"),
                "seeded={seeded}: names the parent's refs: {notice}"
            );
            assert!(
                !notice.contains("its own checkout"),
                "seeded={seeded}: no own checkout: {notice}"
            );
        }
        let fresh: BackendParentWork = serde_json::from_value(serde_json::json!({
            "agentId": "agent-parent",
            "head": "0123456789abcdef0123",
            "copied": "pushed",
        }))
        .expect("metadata without seeded parses");
        let value = serde_json::to_value(&fresh).unwrap();
        assert!(
            value.get("seeded").is_none(),
            "new metadata drops seeded: {value}"
        );
    }

    #[test]
    fn placement_errors_split_the_node_code_and_cap_the_detail() {
        let error =
            PlacementError::from_node_error("node-capacity: this node is running 2 of 2 agents");
        assert_eq!(error.code, "node-capacity");
        assert_eq!(error.detail, "this node is running 2 of 2 agents");
        let plain = PlacementError::from_node_error("Something: broke");
        assert_eq!(plain.code, "node-agent-start-failed");
        assert_eq!(plain.detail, "Something: broke");
        let long =
            PlacementError::from_node_error(&format!("node-checkout-failed: {}", "é".repeat(1000)));
        assert!(long.detail.len() <= PLACEMENT_ERROR_DETAIL_MAX_BYTES);
        assert!(long.detail.ends_with('…'));
        assert_eq!(
            serde_json::to_value(&plain).unwrap(),
            serde_json::json!({ "code": "node-agent-start-failed", "detail": "Something: broke" }),
            "data and retryable stay absent outside node-capacity"
        );
    }

    #[test]
    fn capacity_placement_errors_carry_the_limit_and_retry() {
        let error = PlacementError::capacity(
            "this machine is running 4 of 4 agents",
            CapacityRefusal::Count {
                running_agents: 4,
                agent_cap: 4,
            },
        );
        let wire = serde_json::to_value(&error).unwrap();
        assert_eq!(
            wire,
            serde_json::json!({
                "code": "node-capacity",
                "detail": "this machine is running 4 of 4 agents",
                "data": { "limit": "count", "runningAgents": 4, "agentCap": 4 },
                "retryable": true,
            })
        );
        assert_eq!(
            serde_json::from_value::<PlacementError>(wire).unwrap(),
            error
        );
        let legacy: PlacementError =
            serde_json::from_value(serde_json::json!({ "code": "x", "detail": "y" })).unwrap();
        assert_eq!(legacy, PlacementError::new("x", "y"));
    }
}
