//! The ordered machine list (monorepo `docs/protocol/methods/nodes.md`,
//! "Ordered machine list"): one user-ordered list of every place this
//! backend can run agents — "This computer" (regular mode only), exposed
//! machines and cloud machine entries.
//!
//! Only the user's saved order is stored (a list of keys). The list itself
//! is derived from it and the live rows each time: saved keys that still
//! name a row keep their place, rows the saved order does not name yet are
//! appended (the backend first, then machines, then entries), and keys
//! naming a removed row drop out. So expose, claim, remove and entry
//! changes never have to touch the order.

use std::collections::HashMap;
use std::hash::BuildHasher;

use serde::{Deserialize, Serialize};

/// The settings-table key holding the saved order (a JSON array of
/// [`MachineOrderKey`]).
pub const MACHINE_ORDER_STATE_KEY: &str = "remoteMachines.order";

/// The settings-table key holding saved per-row role overrides (a JSON array
/// of [`MachineRoleEntry`]).
pub const MACHINE_ROLES_STATE_KEY: &str = "remoteMachines.roles";

/// The `data.code` of `remoteMachines.setOrder` / `setRole` when its target
/// does not match the current rows.
pub const ORDER_STALE_CODE: &str = "order-stale";

/// How automatic placement treats a row of the ordered machine list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MachineRole {
    /// Eligible for general automatic placement.
    Auto,
    /// Under `leastBusy`, tried after non-busy/unknown `Auto` rows and before
    /// busy rows (burst).
    Overflow,
    /// Skipped by unconstrained automatic placement; matched by platform
    /// constraints (`os`/`arch`) or explicit picks.
    OnRequest,
}

impl MachineRole {
    /// The default role for a row with no saved override.
    #[must_use]
    pub fn default_for(key: &MachineOrderKey) -> Self {
        match key {
            MachineOrderKey::Local | MachineOrderKey::Machine { .. } => Self::Auto,
            MachineOrderKey::Cloud { .. } => Self::Overflow,
        }
    }

    /// The wire and saved name.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Overflow => "overflow",
            Self::OnRequest => "onRequest",
        }
    }
}

/// One saved or transferred per-row role entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MachineRoleEntry {
    pub row: MachineOrderKey,
    pub role: MachineRole,
}

/// One row of the list, without its display name.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum MachineOrderKey {
    /// "This computer": the backend itself.
    Local,
    /// An exposed machine, by `nodeId`.
    #[serde(rename_all = "camelCase")]
    Machine { node_id: String },
    /// A cloud machine entry, by `cloudMachineId`.
    #[serde(rename_all = "camelCase")]
    Cloud { cloud_machine_id: String },
}

/// One row of the list as `remoteMachines.order` returns it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MachineOrderRow {
    #[serde(flatten)]
    pub key: MachineOrderKey,
    pub name: String,
    pub role: MachineRole,
}

/// The live rows the list is derived from.
#[derive(Debug, Clone, Default)]
pub struct MachineOrderRows {
    /// The backend's own display name, `None` when it has no "This
    /// computer" row (an orchestrator).
    pub local: Option<String>,
    /// Exposed machines `(nodeId, name)`, oldest first.
    pub machines: Vec<(String, String)>,
    /// Cloud machine entries `(cloudMachineId, name)`, in creation order.
    pub entries: Vec<(String, String)>,
}

impl MachineOrderRows {
    fn all<S: BuildHasher>(
        &self,
        roles: &HashMap<MachineOrderKey, MachineRole, S>,
    ) -> Vec<MachineOrderRow> {
        let role_for = |key: &MachineOrderKey| {
            roles
                .get(key)
                .copied()
                .unwrap_or_else(|| MachineRole::default_for(key))
        };
        let local = self.local.iter().map(|name| {
            let key = MachineOrderKey::Local;
            MachineOrderRow {
                role: role_for(&key),
                key,
                name: name.clone(),
            }
        });
        let machines = self.machines.iter().map(|(id, name)| {
            let key = MachineOrderKey::Machine {
                node_id: id.clone(),
            };
            MachineOrderRow {
                role: role_for(&key),
                key,
                name: name.clone(),
            }
        });
        let entries = self.entries.iter().map(|(id, name)| {
            let key = MachineOrderKey::Cloud {
                cloud_machine_id: id.clone(),
            };
            MachineOrderRow {
                role: role_for(&key),
                key,
                name: name.clone(),
            }
        });
        local.chain(machines).chain(entries).collect()
    }
}

/// The list with default roles.
#[must_use]
pub fn ordered(saved: &[MachineOrderKey], rows: &MachineOrderRows) -> Vec<MachineOrderRow> {
    ordered_with_roles(saved, &HashMap::new(), rows)
}

/// The list: `saved` keys that still name a row, in saved order, then the
/// rows `saved` does not name, each carrying its saved role override or kind
/// default. A missing "This computer" row goes first, so a backend keeps
/// running unplaced agents locally until the user moves another row above it.
#[must_use]
pub fn ordered_with_roles<S: BuildHasher>(
    saved: &[MachineOrderKey],
    saved_roles: &HashMap<MachineOrderKey, MachineRole, S>,
    rows: &MachineOrderRows,
) -> Vec<MachineOrderRow> {
    let mut pending = rows.all(saved_roles);
    let mut out = Vec::with_capacity(pending.len());
    if !saved.contains(&MachineOrderKey::Local) {
        if let Some(at) = pending
            .iter()
            .position(|row| row.key == MachineOrderKey::Local)
        {
            out.push(pending.remove(at));
        }
    }
    for key in saved {
        if let Some(at) = pending.iter().position(|row| &row.key == key) {
            out.push(pending.remove(at));
        }
    }
    out.extend(pending);
    out
}

/// Whether `order` names exactly the rows of `current`, each once.
#[must_use]
pub fn names_exactly(order: &[MachineOrderKey], current: &[MachineOrderRow]) -> bool {
    if order.len() != current.len() {
        return false;
    }
    let mut seen = std::collections::HashSet::with_capacity(order.len());
    order
        .iter()
        .all(|key| seen.insert(key) && current.iter().any(|row| &row.key == key))
}

/// Read the saved order. An entry that does not parse (for example a kind
/// a newer build saved) is skipped on its own, so the rest of the user's
/// order stands; an unreadable value is no saved order.
#[must_use]
pub fn parse_saved(raw: Option<&str>) -> Vec<MachineOrderKey> {
    let Some(entries) =
        raw.and_then(|raw| serde_json::from_str::<Vec<serde_json::Value>>(raw).ok())
    else {
        return Vec::new();
    };
    entries
        .into_iter()
        .filter_map(|entry| serde_json::from_value(entry).ok())
        .collect()
}

/// `saved` without `removed`: a removed machine or entry leaves the list,
/// so re-adding it later appends it at the end.
#[must_use]
pub fn without(saved: &[MachineOrderKey], removed: &MachineOrderKey) -> Vec<MachineOrderKey> {
    saved
        .iter()
        .filter(|key| *key != removed)
        .cloned()
        .collect()
}

/// Read the saved role overrides. Unreadable or unknown entries are skipped
/// individually so the remaining overrides stand.
#[must_use]
pub fn parse_saved_roles(raw: Option<&str>) -> HashMap<MachineOrderKey, MachineRole> {
    let Some(entries) =
        raw.and_then(|raw| serde_json::from_str::<Vec<serde_json::Value>>(raw).ok())
    else {
        return HashMap::new();
    };
    entries
        .into_iter()
        .filter_map(|entry| serde_json::from_value::<MachineRoleEntry>(entry).ok())
        .map(|entry| (entry.row, entry.role))
        .collect()
}

/// `saved` without `removed`: removing a machine or entry clears its saved
/// role override so adding it again starts at its default.
#[must_use]
pub fn without_role<S: BuildHasher>(
    saved: &HashMap<MachineOrderKey, MachineRole, S>,
    removed: &MachineOrderKey,
) -> HashMap<MachineOrderKey, MachineRole> {
    saved
        .iter()
        .filter(|(key, _)| *key != removed)
        .map(|(key, role)| (key.clone(), *role))
        .collect()
}

/// Serialize role overrides as a list of [`MachineRoleEntry`] for persistence.
#[must_use]
pub fn role_entries<S: BuildHasher>(
    roles: &HashMap<MachineOrderKey, MachineRole, S>,
) -> Vec<MachineRoleEntry> {
    roles
        .iter()
        .map(|(row, role)| MachineRoleEntry {
            row: row.clone(),
            role: *role,
        })
        .collect()
}

#[cfg(test)]
mod tests;
