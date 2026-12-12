//! The machine strategy (monorepo `docs/protocol/methods/nodes.md`,
//! "Machine strategy"): under `leastBusy` the ordered machine list is tried
//! ranked by load, not in the user's order. Only the order of the rows
//! changes; each row's admission is the same.

use serde::{Deserialize, Serialize};

use crate::machine_order::{MachineOrderKey, MachineRole};
use crate::node_link::HostResources;

/// The settings-table key holding the saved strategy.
pub const MACHINE_STRATEGY_STATE_KEY: &str = "remoteMachines.strategy";

/// A row whose pressure reaches this percentage is busy.
pub const BUSY_PRESSURE: u32 = 90;

/// Free memory below this share of the total (capped at
/// [`LOW_MEMORY_CAP_BYTES`]) makes a row busy.
const LOW_MEMORY_DIVISOR: u64 = 10;
const LOW_MEMORY_CAP_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Rows not busy are compared in steps of this many points, so a small
/// swing does not reorder close rows.
const PRESSURE_STEP: u32 = 10;

/// How the walk orders the rows of the list.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MachineStrategy {
    /// The user's order.
    #[default]
    Order,
    /// The rows ranked by load; ties keep the user's order.
    LeastBusy,
}

impl MachineStrategy {
    /// The wire and saved name.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Order => "order",
            Self::LeastBusy => "leastBusy",
        }
    }

    /// The saved strategy; a missing or unknown value is [`Self::Order`].
    #[must_use]
    pub fn parse_saved(raw: Option<&str>) -> Self {
        match raw.map(str::trim) {
            Some("leastBusy") => Self::LeastBusy,
            _ => Self::Order,
        }
    }
}

/// What a row's load is known from: its agent slots and, when reported,
/// its host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowLoad {
    pub running_agents: u32,
    /// Idle agents the row takes back before it refuses a launch.
    pub reclaimable_agents: u32,
    pub agent_cap: u32,
    pub resources: Option<HostResources>,
}

impl RowLoad {
    /// Agent slots in use as a percentage of the cap (100 with no cap).
    #[must_use]
    pub fn slots_percent(&self) -> u32 {
        if self.agent_cap == 0 {
            return 100;
        }
        let busy = self.running_agents.saturating_sub(self.reclaimable_agents);
        let percent = u64::from(busy) * 100 / u64::from(self.agent_cap);
        u32::try_from(percent).unwrap_or(u32::MAX)
    }

    /// The host's CPU figure: its load average per CPU, else its CPU use.
    #[must_use]
    pub fn cpu_percent(&self) -> Option<u32> {
        let host = self.resources?;
        host.load_average_percent
            .map(u32::from)
            .or(host.cpu_percent.map(u32::from))
    }

    /// The largest of slots, memory and CPU in use: the row's bottleneck.
    #[must_use]
    pub fn pressure(&self) -> u32 {
        let memory = self
            .resources
            .filter(|host| host.memory_total_bytes > 0)
            .map(|host| u32::from(host.memory_percent()));
        [Some(self.slots_percent()), memory, self.cpu_percent()]
            .into_iter()
            .flatten()
            .max()
            .unwrap_or(0)
    }

    /// Whether the host's free memory is below the smaller of 10 % of its
    /// total and 2 GiB.
    #[must_use]
    pub fn memory_low(&self) -> bool {
        self.resources
            .filter(|host| host.memory_total_bytes > 0)
            .is_some_and(|host| {
                let free = host
                    .memory_total_bytes
                    .saturating_sub(host.memory_used_bytes);
                free < (host.memory_total_bytes / LOW_MEMORY_DIVISOR).min(LOW_MEMORY_CAP_BYTES)
            })
    }

    /// Whether the row is busy: pressure at [`BUSY_PRESSURE`] or more, or
    /// memory low.
    #[must_use]
    pub fn is_busy(&self) -> bool {
        self.pressure() >= BUSY_PRESSURE || self.memory_low()
    }
}

/// `order` ranked for [`MachineStrategy::LeastBusy`] using each key's default
/// [`MachineRole`].
#[must_use]
pub fn rank_by_load<F>(order: &[MachineOrderKey], load: F) -> Vec<MachineOrderKey>
where
    F: Fn(&MachineOrderKey) -> Option<RowLoad>,
{
    let rows: Vec<(MachineOrderKey, MachineRole)> = order
        .iter()
        .map(|key| (key.clone(), MachineRole::default_for(key)))
        .collect();
    rank_by_load_with_roles(&rows, false, load)
}

/// `rows` ranked for [`MachineStrategy::LeastBusy`]: `Auto` non-busy, `Auto`
/// unknown load, `Overflow` non-busy, `Overflow` unknown load, `Overflow`
/// cloud entries (burst before busy machines), `Auto` busy, `Overflow` busy.
/// When `include_on_request` is false (unconstrained placement), `OnRequest`
/// rows are excluded; when true (platform-constrained placement), `OnRequest`
/// rows follow in the same load order. Each group keeps the user's order on
/// ties. `load` is not asked for cloud entries.
#[must_use]
pub fn rank_by_load_with_roles<F>(
    rows: &[(MachineOrderKey, MachineRole)],
    include_on_request: bool,
    load: F,
) -> Vec<MachineOrderKey>
where
    F: Fn(&MachineOrderKey) -> Option<RowLoad>,
{
    let mut ranked: Vec<((u8, u32, u32), &MachineOrderKey)> = rows
        .iter()
        .filter(|(_, role)| include_on_request || *role != MachineRole::OnRequest)
        .map(|(key, role)| {
            let rank = match (role, key) {
                (MachineRole::Auto, MachineOrderKey::Cloud { .. }) => (0, 0, 0),
                (MachineRole::Auto, _) => match load(key) {
                    Some(row) if row.is_busy() => (5, row.pressure(), row.slots_percent()),
                    Some(row) => (0, row.pressure() / PRESSURE_STEP, row.slots_percent()),
                    None => (1, 0, 0),
                },
                (MachineRole::Overflow, MachineOrderKey::Cloud { .. }) => (4, 0, 0),
                (MachineRole::Overflow, _) => match load(key) {
                    Some(row) if row.is_busy() => (6, row.pressure(), row.slots_percent()),
                    Some(row) => (2, row.pressure() / PRESSURE_STEP, row.slots_percent()),
                    None => (3, 0, 0),
                },
                (MachineRole::OnRequest, MachineOrderKey::Cloud { .. }) => (9, 0, 0),
                (MachineRole::OnRequest, _) => match load(key) {
                    Some(row) if row.is_busy() => (10, row.pressure(), row.slots_percent()),
                    Some(row) => (7, row.pressure() / PRESSURE_STEP, row.slots_percent()),
                    None => (8, 0, 0),
                },
            };
            (rank, key)
        })
        .collect();
    ranked.sort_by_key(|(rank, _)| *rank);
    ranked.into_iter().map(|(_, key)| key.clone()).collect()
}

/// The rows a placement walk tries for `strategy`, honoring each row's
/// [`MachineRole`]. Under [`MachineStrategy::Order`], `Auto` and `Overflow`
/// keep the user's order; `OnRequest` rows are excluded when
/// `include_on_request` is false and appended in user order when true.
#[must_use]
pub fn walk_order_for_strategy<F>(
    strategy: MachineStrategy,
    rows: &[(MachineOrderKey, MachineRole)],
    include_on_request: bool,
    load: F,
) -> Vec<MachineOrderKey>
where
    F: Fn(&MachineOrderKey) -> Option<RowLoad>,
{
    match strategy {
        MachineStrategy::LeastBusy => rank_by_load_with_roles(rows, include_on_request, load),
        MachineStrategy::Order => {
            let mut out: Vec<MachineOrderKey> = rows
                .iter()
                .filter(|(_, role)| *role != MachineRole::OnRequest)
                .map(|(key, _)| key.clone())
                .collect();
            if include_on_request {
                out.extend(
                    rows.iter()
                        .filter(|(_, role)| *role == MachineRole::OnRequest)
                        .map(|(key, _)| key.clone()),
                );
            }
            out
        }
    }
}

#[cfg(test)]
mod tests;
