//! Agent placement vocabulary: the documented `placement` object on agent
//! creation and the `placement-unavailable` error data (monorepo
//! `docs/protocol/model-platform-routing.md`, `methods/nodes.md`).
//!
//! A placement is a launch constraint, never authority: matching a node's
//! platform grants nothing. Callers still check spawn authority, the node's
//! link and its capacity before launching.

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize};

use crate::nodes::{NodeArch, NodeOs};
use crate::Error;

/// Longest accepted `placement.nodeId`, in UTF-8 bytes.
pub const MAX_NODE_ID_BYTES: usize = 128;

/// `placement.target`: a location filter, not a configured target name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PlacementTarget {
    Local,
    Remote,
    /// A new cloud machine from an E2B entry (`cloudMachines: 1`); with a
    /// `cloudMachineId`, from that entry of any provider. Also every
    /// resolved cloud placement, whatever the provider.
    E2b,
    /// A request value only (`cloudMachineProviders: 1`): a new cloud
    /// machine from an entry of any provider. Admission resolves it to
    /// [`Self::E2b`].
    Cloud,
}

/// `placement.checkout`. Absent on a placement object means `isolated`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PlacementCheckout {
    Shared,
    Worktree,
    Isolated,
}

/// The closed `placement` request object. Every member is optional and `{}`
/// is a deliberate whole request. Deserialization rejects null members,
/// unknown or duplicate members and contradictory constraints before any
/// effect. Use [`present`] on the containing field so an omitted
/// `placement` stays distinct from an explicit one and `null` is rejected.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireObject", rename_all = "camelCase")]
pub struct AgentPlacement {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<PlacementTarget>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkout: Option<PlacementCheckout>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub os: Option<NodeOs>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arch: Option<NodeArch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exclusive: Option<bool>,
    /// The named E2B entry a `target: "e2b"` placement starts its sandbox
    /// with. Absent: the caller's own entry, else the only one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cloud_machine_id: Option<String>,
}

/// Wire form of [`AgentPlacement`]: serde's derive rejects unknown and
/// duplicate members (escaped equivalent keys included, since keys are
/// compared after unescaping); [`present`] rejects explicit nulls.
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct WirePlacement {
    #[serde(default, deserialize_with = "present")]
    target: Option<PlacementTarget>,
    #[serde(default, deserialize_with = "present")]
    checkout: Option<PlacementCheckout>,
    #[serde(default, deserialize_with = "present")]
    os: Option<NodeOs>,
    #[serde(default, deserialize_with = "present")]
    arch: Option<NodeArch>,
    #[serde(default, deserialize_with = "present")]
    node_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    exclusive: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    cloud_machine_id: Option<String>,
}

/// Accepts only a JSON object: a derived struct would also accept an array
/// of members in declaration order.
struct WireObject(WirePlacement);

impl<'de> Deserialize<'de> for WireObject {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor;
        impl<'de> serde::de::Visitor<'de> for ObjectVisitor {
            type Value = WireObject;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a placement object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<WireObject, A::Error> {
                WirePlacement::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                    .map(WireObject)
            }
        }
        deserializer.deserialize_map(ObjectVisitor)
    }
}

/// Field adapter for an optional member that may be omitted but never set
/// to `null`. Pair it with `#[serde(default)]`.
///
/// # Errors
///
/// The inner type's deserialization error, including for `null`.
pub fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

impl TryFrom<WireObject> for AgentPlacement {
    type Error = &'static str;

    fn try_from(WireObject(wire): WireObject) -> Result<Self, Self::Error> {
        let placement = Self {
            target: wire.target,
            checkout: wire.checkout,
            os: wire.os,
            arch: wire.arch,
            node_id: wire.node_id,
            exclusive: wire.exclusive,
            cloud_machine_id: wire.cloud_machine_id,
        };
        placement.validate()?;
        Ok(placement)
    }
}

impl AgentPlacement {
    /// The documented validity rules, also for placements built in Rust.
    ///
    /// # Errors
    ///
    /// A safe description of the first rule the placement breaks.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self
            .node_id
            .as_ref()
            .is_some_and(|id| id.is_empty() || id.len() > MAX_NODE_ID_BYTES)
        {
            return Err("placement.nodeId must contain 1-128 UTF-8 bytes");
        }
        if let Some(entry) = &self.cloud_machine_id {
            if !self.is_cloud() {
                return Err("placement.cloudMachineId needs placement.target \"e2b\" or \"cloud\"");
            }
            if entry.len() > crate::machines::MAX_CLOUD_MACHINE_ID_BYTES {
                return Err("placement.cloudMachineId must contain at most 64 UTF-8 bytes");
            }
        }
        if self.target == Some(PlacementTarget::Remote)
            && self.effective_checkout() != PlacementCheckout::Isolated
        {
            return Err("remote placement requires isolated checkout");
        }
        if self.is_cloud() {
            if self.os.is_some() || self.arch.is_some() || self.node_id.is_some() {
                return Err("a cloud placement takes no os, arch or nodeId");
            }
            if self.exclusive.is_some() {
                return Err("a cloud placement takes no exclusive");
            }
            if self.effective_checkout() != PlacementCheckout::Isolated {
                return Err("remote placement requires isolated checkout");
            }
        }
        if self.exclusive == Some(true)
            && (self.target == Some(PlacementTarget::Local)
                || self.effective_checkout() != PlacementCheckout::Isolated)
        {
            return Err("exclusive placement requires remote isolated checkout");
        }
        Ok(())
    }

    /// Whether this placement asks for a cloud machine (`target` `"e2b"`
    /// or `"cloud"`).
    #[must_use]
    pub fn is_cloud(&self) -> bool {
        matches!(
            self.target,
            Some(PlacementTarget::E2b | PlacementTarget::Cloud)
        )
    }

    /// Whether this placement is open (nodes.md "Ordered machine list"):
    /// only `os`, `arch` and `target: "remote"` constrain it, so the backend
    /// matches it against the parent's place and then the ordered list.
    /// One naming a machine, an entry, the backend or a cloud target is
    /// explicit.
    #[must_use]
    pub fn is_open(&self) -> bool {
        self.node_id.is_none()
            && self.cloud_machine_id.is_none()
            && matches!(self.target, None | Some(PlacementTarget::Remote))
            && self.exclusive != Some(true)
            && self.effective_checkout() == PlacementCheckout::Isolated
    }

    /// Whether this placement constrains the platform.
    #[must_use]
    pub fn constrains_platform(&self) -> bool {
        self.os.is_some() || self.arch.is_some()
    }

    /// Whether an omitted `cloudMachineId` picks among the entries of
    /// every provider (`target: "cloud"`), not only E2B's.
    #[must_use]
    pub fn any_provider(&self) -> bool {
        self.target == Some(PlacementTarget::Cloud)
    }

    /// The checkout this placement asks for: `isolated` when absent.
    #[must_use]
    pub fn effective_checkout(&self) -> PlacementCheckout {
        self.checkout.unwrap_or(PlacementCheckout::Isolated)
    }

    /// Whether `platform` satisfies the requested `os` and `arch`, each
    /// independently. Identity, capacity and authority are separate checks.
    #[must_use]
    pub fn matches_platform(&self, platform: AgentPlatform) -> bool {
        self.os.is_none_or(|os| os == platform.os)
            && self.arch.is_none_or(|arch| arch == platform.arch)
    }

    /// Whether this placement asks for the backend: `{ target: "local" }`
    /// with no other member, from any caller (for a remote agent's
    /// sub-agent it turns the inherited machine off). Every other placement
    /// asks for a remote machine.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidParams`] when `target` is `"local"` with any other
    /// member.
    pub fn runs_on_backend(&self) -> crate::Result<bool> {
        if self.target != Some(PlacementTarget::Local) {
            return Ok(false);
        }
        if *self
            != (Self {
                target: Some(PlacementTarget::Local),
                ..Self::default()
            })
        {
            return Err(Error::InvalidParams(
                "placement.target \"local\" runs the agent on the backend; omit os, arch, nodeId, checkout and exclusive".into(),
            ));
        }
        Ok(true)
    }

    /// The subset this daemon's remote launch supports: a valid placement
    /// that is not explicitly local, uses an isolated checkout (also when
    /// `target` is omitted) and does not ask for an exclusive node.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidParams`] naming the unsupported member.
    pub fn check_remote_supported(&self) -> crate::Result<()> {
        self.validate()
            .map_err(|reason| Error::InvalidParams(reason.into()))?;
        if self.target == Some(PlacementTarget::Local) {
            return Err(Error::InvalidParams(
                "remote launch requires placement.target \"remote\", not \"local\"".into(),
            ));
        }
        if self.effective_checkout() != PlacementCheckout::Isolated {
            return Err(Error::InvalidParams(
                "remote placement requires isolated checkout".into(),
            ));
        }
        if self.exclusive == Some(true) {
            return Err(Error::InvalidParams(
                "placement.exclusive is not supported yet; omit it or set it to false".into(),
            ));
        }
        Ok(())
    }
}

/// One `{ os, arch }` pair a node actually advertises. Never built as a
/// cross product of separate OS and architecture lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentPlatform {
    pub os: NodeOs,
    pub arch: NodeArch,
}

impl AgentPlatform {
    /// The platform for Rust's `std::env::consts::{OS, ARCH}` names, or
    /// `None` for one remote agents do not run on.
    #[must_use]
    pub fn of(os: &str, arch: &str) -> Option<Self> {
        let os = match os {
            "linux" => NodeOs::Linux,
            "macos" => NodeOs::Macos,
            _ => return None,
        };
        let arch = match arch {
            "x86_64" => NodeArch::X86_64,
            "aarch64" => NodeArch::Aarch64,
            _ => return None,
        };
        Some(Self { os, arch })
    }

    /// This process's platform, or `None` where remote agents do not run.
    #[must_use]
    pub fn host() -> Option<Self> {
        Self::of(std::env::consts::OS, std::env::consts::ARCH)
    }

    fn sort_key(self) -> (&'static str, &'static str) {
        (os_name(self.os), arch_name(self.arch))
    }
}

impl fmt::Display for AgentPlatform {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", os_name(self.os), arch_name(self.arch))
    }
}

/// The wire name of an OS (`linux`, `macos`).
#[must_use]
pub fn os_name(os: NodeOs) -> &'static str {
    match os {
        NodeOs::Linux => "linux",
        NodeOs::Macos => "macos",
    }
}

/// The wire name of an architecture (`x86_64`, `aarch64`).
#[must_use]
pub fn arch_name(arch: NodeArch) -> &'static str {
    match arch {
        NodeArch::X86_64 => "x86_64",
        NodeArch::Aarch64 => "aarch64",
    }
}

/// Platform discovery shared by tool help and `placement-unavailable`
/// errors. `supported_platforms` are the platforms a configured node runs;
/// `available_platforms` those it can admit an agent on right now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PlatformAvailability {
    pub available_platforms: Vec<AgentPlatform>,
    pub supported_platforms: Vec<AgentPlatform>,
    /// The sorted unique OS projection of `available_platforms`.
    pub available_os: Vec<NodeOs>,
    pub observed_at: String,
}

impl PlatformAvailability {
    /// Build discovery data, sorting and de-duplicating both platform lists
    /// and deriving `available_os` from the available ones.
    #[must_use]
    pub fn new(
        supported: impl IntoIterator<Item = AgentPlatform>,
        available: impl IntoIterator<Item = AgentPlatform>,
        observed_at: String,
    ) -> Self {
        let available_platforms = sorted_platforms(available);
        let mut available_os: Vec<NodeOs> = available_platforms.iter().map(|p| p.os).collect();
        available_os.sort_by_key(|os| os_name(*os));
        available_os.dedup();
        Self {
            available_platforms,
            supported_platforms: sorted_platforms(supported),
            available_os,
            observed_at,
        }
    }

    /// Discovery when no node is configured: nothing supported or available.
    #[must_use]
    pub fn none(observed_at: String) -> Self {
        Self::new([], [], observed_at)
    }

    /// The `placement-unavailable` failure for `requested`: `no-capacity`
    /// (retryable) when a supported platform matches the request,
    /// `unsupported-platform` (not retryable) otherwise.
    #[must_use]
    pub fn unavailable(self, requested: AgentPlacement) -> PlacementUnavailable {
        let supported = self
            .supported_platforms
            .iter()
            .any(|platform| requested.matches_platform(*platform));
        let reason = if supported {
            PlacementUnavailableReason::NoCapacity
        } else {
            PlacementUnavailableReason::UnsupportedPlatform
        };
        PlacementUnavailable {
            requested,
            reason,
            availability: self,
            machine: None,
            capacity: None,
            machines: Vec::new(),
            hint: None,
        }
    }

    /// The `placement-unavailable` failure for one machine: `no-capacity`
    /// with the limit it hit, or `machine-unreachable`, `machine-unknown`
    /// or `machine-revoked` (pass `capacity: None`).
    #[must_use]
    pub fn machine_unavailable(
        self,
        requested: AgentPlacement,
        reason: PlacementUnavailableReason,
        machine: MachineRef,
        capacity: Option<CapacityRefusal>,
    ) -> PlacementUnavailable {
        PlacementUnavailable {
            requested,
            reason,
            availability: self,
            machine: Some(machine),
            capacity,
            machines: Vec::new(),
            hint: None,
        }
    }
}

fn sorted_platforms(platforms: impl IntoIterator<Item = AgentPlatform>) -> Vec<AgentPlatform> {
    let mut platforms: Vec<AgentPlatform> = platforms.into_iter().collect();
    platforms.sort_by_key(|p| p.sort_key());
    platforms.dedup();
    platforms
}

/// The `no-agent-machine` message: nowhere to run an agent.
pub const NO_AGENT_MACHINE_MESSAGE: &str =
    "Add a machine under Settings → Machines; agents on this backend only run on other machines.";

/// The `no-isolated-place` message: no place gives an own checkout.
pub const NO_ISOLATED_PLACE_MESSAGE: &str =
    "No place can give this agent its own checkout. Add a machine or a cloud machine entry under Settings → Machines, or create it without isolated.";

/// `placement-unavailable` `reason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum PlacementUnavailableReason {
    UnsupportedPlatform,
    NoCapacity,
    /// No route to the machine answered (it may be asleep or offline).
    MachineUnreachable,
    /// `placement.nodeId` names no machine exposed to this backend.
    MachineUnknown,
    /// The machine revoked this backend's executor credential.
    MachineRevoked,
    /// The ordered machine list has no row: an orchestrator with no
    /// machine or cloud entry added.
    NoAgentMachine,
    /// An `isolated: true` create found no place that gives the agent its
    /// own checkout (nodes.md "Isolated sub-agents").
    NoIsolatedPlace,
}

impl PlacementUnavailableReason {
    /// `no-capacity` and `machine-unreachable` may succeed later; the
    /// others cannot without a change on either side.
    #[must_use]
    pub fn retryable(self) -> bool {
        matches!(self, Self::NoCapacity | Self::MachineUnreachable)
    }
}

/// Which of a machine's shared limits refused a launch, with the numbers:
/// its agent process cap (`count`) or its aggregate agent memory budget
/// (`memory`). A closed payload (unknown members reject): it rides the
/// `placement-unavailable` / `no-capacity` data (flattened), the executor
/// link's `exited.failure.data`, and `placementError.data`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "limit", rename_all = "lowercase", deny_unknown_fields)]
pub enum CapacityRefusal {
    #[serde(rename_all = "camelCase")]
    Count { running_agents: u32, agent_cap: u32 },
    #[serde(rename_all = "camelCase")]
    Memory {
        charged_memory_bytes: u64,
        memory_budget_bytes: u64,
    },
}

impl fmt::Display for CapacityRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const MIB: u64 = 1024 * 1024;
        match *self {
            Self::Count {
                running_agents,
                agent_cap,
            } => write!(f, "{running_agents} of {agent_cap} agents running"),
            Self::Memory {
                charged_memory_bytes,
                memory_budget_bytes,
            } => write!(
                f,
                "{} of {} MiB agent memory in use",
                charged_memory_bytes / MIB,
                memory_budget_bytes / MIB
            ),
        }
    }
}

/// The machine a machine-specific refusal is about. The data carries its
/// `nodeId`; the message uses its name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineRef {
    pub node_id: String,
    /// Its display name; the id again when the machine is unknown.
    pub name: String,
}

/// One candidate's capacity refusal in `placement-unavailable`
/// `machines[]`, when several machines were full.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineCapacityRefusal {
    pub node_id: String,
    #[serde(flatten)]
    pub refusal: CapacityRefusal,
}

/// No node can run the requested placement. Surfaces as JSON-RPC `-32602`
/// with [`PlacementUnavailable::message`] and [`PlacementUnavailable::data`];
/// the `Display` form (the MCP error text) carries both.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementUnavailable {
    pub requested: AgentPlacement,
    pub reason: PlacementUnavailableReason,
    pub availability: PlatformAvailability,
    /// The one machine the refusal is about (`nodeId` in the data).
    pub machine: Option<MachineRef>,
    /// The limit that machine's `no-capacity` refusal hit.
    pub capacity: Option<CapacityRefusal>,
    /// Per-candidate `no-capacity` limits when several machines were full.
    pub machines: Vec<MachineCapacityRefusal>,
    /// A sentence appended to the message (never to the data), such as how
    /// to run an inherited placement on the backend instead.
    pub hint: Option<String>,
}

/// `error.data.code` of [`PlacementUnavailable`].
pub const PLACEMENT_UNAVAILABLE_CODE: &str = "placement-unavailable";

impl PlacementUnavailable {
    /// Record each full candidate's limit (`machines[]` in the data).
    #[must_use]
    pub fn with_machines(mut self, machines: Vec<MachineCapacityRefusal>) -> Self {
        self.machines = machines;
        self
    }

    /// Append `hint` to the message; the data is unchanged.
    #[must_use]
    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    /// The human message, for example
    /// `No capacity for x86_64; available: none; supported: linux/x86_64`,
    /// or for one machine `No capacity on Build box: 4 of 4 agents running`,
    /// followed by the hint if any.
    #[must_use]
    pub fn message(&self) -> String {
        let message = self.bare_message();
        match &self.hint {
            Some(hint) if message.ends_with(['.', '!', '?']) => format!("{message} {hint}"),
            Some(hint) => format!("{message}. {hint}"),
            None => message,
        }
    }

    fn bare_message(&self) -> String {
        let requested = match (self.requested.os, self.requested.arch) {
            (Some(os), Some(arch)) => format!("{}/{}", os_name(os), arch_name(arch)),
            (Some(os), None) => os_name(os).to_string(),
            (None, Some(arch)) => arch_name(arch).to_string(),
            (None, None) => "any platform".to_string(),
        };
        if let Some(machine) = &self.machine {
            let name = &machine.name;
            return match self.reason {
                PlacementUnavailableReason::NoCapacity => match self.capacity {
                    Some(limit) => format!("No capacity on {name}: {limit}"),
                    None => format!("No capacity on {name}"),
                },
                PlacementUnavailableReason::UnsupportedPlatform => {
                    format!("{name} does not run {requested}")
                }
                PlacementUnavailableReason::MachineUnreachable => {
                    format!("{name} is unreachable")
                }
                PlacementUnavailableReason::MachineUnknown => {
                    format!("No machine {} is exposed to this backend", machine.node_id)
                }
                PlacementUnavailableReason::MachineRevoked => {
                    format!("{name} revoked this backend's access")
                }
                PlacementUnavailableReason::NoAgentMachine => NO_AGENT_MACHINE_MESSAGE.to_owned(),
                PlacementUnavailableReason::NoIsolatedPlace => NO_ISOLATED_PLACE_MESSAGE.to_owned(),
            };
        }
        let lead = match self.reason {
            PlacementUnavailableReason::NoCapacity => "No capacity for",
            PlacementUnavailableReason::UnsupportedPlatform => "Unsupported",
            PlacementUnavailableReason::MachineUnreachable => "No reachable machine for",
            PlacementUnavailableReason::MachineUnknown => "No exposed machine for",
            PlacementUnavailableReason::MachineRevoked => "No machine accepts this backend for",
            PlacementUnavailableReason::NoAgentMachine => {
                return NO_AGENT_MACHINE_MESSAGE.to_owned()
            }
            PlacementUnavailableReason::NoIsolatedPlace => {
                return NO_ISOLATED_PLACE_MESSAGE.to_owned()
            }
        };
        format!(
            "{lead} {requested}; available: {}; supported: {}",
            platform_list(&self.availability.available_platforms),
            platform_list(&self.availability.supported_platforms),
        )
    }

    /// The documented `error.data` object.
    #[must_use]
    pub fn data(&self) -> serde_json::Value {
        let mut data = serde_json::json!({
            "code": PLACEMENT_UNAVAILABLE_CODE,
            "requested": self.requested,
            "reason": self.reason,
            "retryable": self.reason.retryable(),
        });
        let Some(object) = data.as_object_mut() else {
            return data;
        };
        if let Ok(serde_json::Value::Object(availability)) =
            serde_json::to_value(&self.availability)
        {
            object.extend(availability);
        }
        if let Some(machine) = &self.machine {
            object.insert("nodeId".into(), machine.node_id.clone().into());
        }
        if let Some(Ok(serde_json::Value::Object(limit))) = self.capacity.map(serde_json::to_value)
        {
            object.extend(limit);
        }
        if !self.machines.is_empty() {
            object.insert("machines".into(), serde_json::json!(self.machines));
        }
        data
    }
}

fn platform_list(platforms: &[AgentPlatform]) -> String {
    if platforms.is_empty() {
        return "none".to_string();
    }
    platforms
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

impl fmt::Display for PlacementUnavailable {
    /// MCP renders errors as text, so the text keeps the typed data too.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.message(), self.data())
    }
}

/// The members of the `placement` object, in wire spelling.
pub const PLACEMENT_MEMBERS: &[&str] = &[
    "target",
    "checkout",
    "os",
    "arch",
    "nodeId",
    "exclusive",
    "cloudMachineId",
];

/// The refusal for a `placement` member passed beside `placement` instead
/// of inside it (`{ target: "remote" }` rather than
/// `{ placement: { target: "remote" } }`), or `None`. Such a key would
/// otherwise be ignored and the agent would quietly start on the backend.
#[must_use]
pub fn misplaced_member(params: &serde_json::Map<String, serde_json::Value>) -> Option<String> {
    PLACEMENT_MEMBERS
        .iter()
        .find(|member| params.contains_key(**member))
        .map(|member| {
            format!(
                "`{member}` belongs inside `placement`, e.g. {{ placement: {{ {member}: ... }} }}"
            )
        })
}

/// [`misplaced_member`], then the refusal for any key outside `accepted`.
///
/// # Errors
///
/// The refusal text, naming the first offending key and, for an unknown
/// key, the accepted ones.
pub fn check_option_keys(
    params: &serde_json::Map<String, serde_json::Value>,
    what: &str,
    accepted: &[&str],
) -> Result<(), String> {
    if let Some(message) = misplaced_member(params) {
        return Err(message);
    }
    match params.keys().find(|k| !accepted.contains(&k.as_str())) {
        Some(key) => Err(format!(
            "unknown option `{key}` for {what}; accepted options: {}",
            accepted.join(", ")
        )),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests;
