//! `remoteMachines.order` / `setOrder` / `setStrategy` (monorepo
//! `docs/protocol/methods/nodes.md`, "Ordered machine list" and "Machine
//! strategy"): the user's order of the places this backend runs agents,
//! derived from the saved keys and the live machines and entries (see
//! [`intent_core::machine_order`]), and the strategy the walk tries them in
//! (see [`intent_core::machine_load`]).

use std::collections::HashMap;

use serde_json::{json, Value};

use intent_core::machine_load::{
    walk_order_for_strategy, MachineStrategy, RowLoad, MACHINE_STRATEGY_STATE_KEY,
};
use intent_core::machine_order::{
    names_exactly, ordered_with_roles, parse_saved, parse_saved_roles, role_entries, without_role,
    MachineOrderKey, MachineOrderRow, MachineOrderRows, MachineRole, MachineRoleEntry,
    MACHINE_ORDER_STATE_KEY, MACHINE_ROLES_STATE_KEY, ORDER_STALE_CODE,
};
use intent_core::{Error, Result};
use intent_services::feature_api::Services;

use crate::RemoteServicesExt as _;

/// Every change of `svc`'s list takes this lock: `setOrder` reads, checks,
/// saves and announces as one step, and an add or remove announces the list
/// read after its own change, so the last event a client receives is never
/// an older list. Each backend's remote feature holds its own; without one,
/// a process-wide lock.
pub(crate) async fn lock(svc: &Services) -> tokio::sync::MutexGuard<'_, ()> {
    static UNREGISTERED: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    match svc.remote_feature() {
        Some(feature) => feature.order_lock.lock().await,
        None => UNREGISTERED.lock().await,
    }
}

/// The saved role overrides.
async fn saved_roles(svc: &Services) -> Result<HashMap<MachineOrderKey, MachineRole>> {
    Ok(parse_saved_roles(
        svc.store()
            .get_setting(MACHINE_ROLES_STATE_KEY)
            .await?
            .as_deref(),
    ))
}

/// The ordered list now, with each row's effective role.
///
/// # Errors
///
/// When the store cannot be read.
pub async fn current(svc: &Services) -> Result<Vec<MachineOrderRow>> {
    let saved = parse_saved(
        svc.store()
            .get_setting(MACHINE_ORDER_STATE_KEY)
            .await?
            .as_deref(),
    );
    let roles = saved_roles(svc).await?;
    Ok(ordered_with_roles(&saved, &roles, &rows(svc).await?))
}

/// The paired local runner's machine id. It is where "This computer" runs
/// isolated agents, not a place of its own: no list of places names it.
pub(crate) fn local_runner_id(svc: &Services) -> Option<String> {
    svc.remote_feature()?.local_runner.paired()
}

async fn rows(svc: &Services) -> Result<MachineOrderRows> {
    let local = if svc.may_run_agents_locally() {
        Some(crate::methods::backend_name(svc).await)
    } else {
        None
    };
    let runner = local_runner_id(svc);
    let machines = svc
        .store()
        .list_exposed_machines()
        .await?
        .into_iter()
        .filter(|row| runner.as_deref() != Some(row.id.as_str()))
        .map(|row| (row.id, row.name))
        .collect();
    let entries = crate::cloud::entry_names(svc).await?;
    Ok(MachineOrderRows {
        local,
        machines,
        entries,
    })
}

/// The saved strategy; [`MachineStrategy::Order`] when none was saved.
///
/// # Errors
///
/// When the store cannot be read.
pub async fn strategy(svc: &Services) -> Result<MachineStrategy> {
    Ok(MachineStrategy::parse_saved(
        svc.store()
            .get_setting(MACHINE_STRATEGY_STATE_KEY)
            .await?
            .as_deref(),
    ))
}

/// The rows a placement without a machine tries, in the saved strategy's
/// order and respecting each row's [`MachineRole`]: when `include_on_request`
/// is false, `OnRequest` rows are excluded; when true (platform-constrained),
/// they are included after `Auto` and `Overflow`.
///
/// # Errors
///
/// When the store cannot be read.
pub async fn walk_order(svc: &Services, include_on_request: bool) -> Result<Vec<MachineOrderKey>> {
    let pairs: Vec<(MachineOrderKey, MachineRole)> = current(svc)
        .await?
        .into_iter()
        .map(|row| (row.key, row.role))
        .collect();
    let chosen = strategy(svc).await?;
    if chosen != MachineStrategy::LeastBusy {
        return Ok(walk_order_for_strategy(
            chosen,
            &pairs,
            include_on_request,
            |_| None,
        ));
    }
    let loads = row_loads(svc).await?;
    Ok(walk_order_for_strategy(
        chosen,
        &pairs,
        include_on_request,
        |key| loads.get(key).copied(),
    ))
}

/// The effective role of "This computer" (`MachineOrderKey::Local`), or
/// [`MachineRole::Auto`] when no override is saved.
pub(crate) async fn local_role(svc: &Services) -> Result<MachineRole> {
    let roles = saved_roles(svc).await?;
    Ok(roles
        .get(&MachineOrderKey::Local)
        .copied()
        .unwrap_or(MachineRole::Auto))
}

/// The load of each row whose load is known now: "This computer" and the
/// connected machines that push their load.
async fn row_loads(svc: &Services) -> Result<HashMap<MachineOrderKey, RowLoad>> {
    let mut loads = HashMap::new();
    if let Some(local) = crate::methods::local_row_load(svc) {
        loads.insert(MachineOrderKey::Local, local);
    }
    let Some(feature) = svc.remote_feature() else {
        return Ok(loads);
    };
    for row in svc.store().list_exposed_machines().await? {
        let live = feature.running_node(&row.id);
        if let Some(load) = crate::methods::machine_row_load(&row, live.as_ref()) {
            loads.insert(MachineOrderKey::Machine { node_id: row.id }, load);
        }
    }
    Ok(loads)
}

/// `remoteMachines.order`.
pub(crate) async fn order(svc: &Services) -> Result<Value> {
    Ok(json!({ "order": current(svc).await?, "strategy": strategy(svc).await? }))
}

/// `remoteMachines.setStrategy`: save `order` or `leastBusy`, then announce
/// the list with it.
pub(crate) async fn set_strategy(svc: &Services, params: &Value) -> Result<Value> {
    let chosen: MachineStrategy = params
        .get("strategy")
        .filter(|value| value.is_string())
        .ok_or_else(|| Error::InvalidParams("strategy is required and must be a string".into()))
        .and_then(|value| {
            serde_json::from_value(value.clone()).map_err(|_| {
                Error::InvalidParams("strategy must be \"order\" or \"leastBusy\"".into())
            })
        })?;
    let _turn = lock(svc).await;
    svc.store()
        .set_setting(MACHINE_STRATEGY_STATE_KEY, chosen.as_str())
        .await?;
    let list = current(svc).await?;
    publish_list(svc, &list, chosen).await;
    Ok(json!({ "order": list, "strategy": chosen }))
}

/// `remoteMachines.setRole`: save `auto`, `overflow`, or `onRequest` for one
/// current row of the list, then announce the list with its strategy.
pub(crate) async fn set_role(svc: &Services, params: &Value) -> Result<Value> {
    let raw_row = params
        .get("row")
        .filter(|value| value.is_object())
        .ok_or_else(|| Error::InvalidParams("row is required and must be an object".into()))?;
    let row: MachineOrderKey = serde_json::from_value(raw_row.clone())
        .map_err(|error| Error::InvalidParams(format!("row: {error}")))?;
    let chosen: MachineRole = params
        .get("role")
        .filter(|value| value.is_string())
        .ok_or_else(|| Error::InvalidParams("role is required and must be a string".into()))
        .and_then(|value| {
            serde_json::from_value(value.clone()).map_err(|_| {
                Error::InvalidParams("role must be \"auto\", \"overflow\", or \"onRequest\"".into())
            })
        })?;
    let _turn = lock(svc).await;
    let now = current(svc).await?;
    if !now.iter().any(|item| item.key == row) {
        return Err(Error::remote_machine(
            false,
            "The machine list changed; reload it and try again.",
            json!({ "code": ORDER_STALE_CODE, "order": now }),
        ));
    }
    let mut roles = saved_roles(svc).await?;
    if chosen == MachineRole::default_for(&row) {
        roles.remove(&row);
    } else {
        roles.insert(row, chosen);
    }
    save_roles(svc, &roles).await?;
    let list = current(svc).await?;
    let strategy = strategy(svc).await?;
    publish_list(svc, &list, strategy).await;
    Ok(json!({ "order": list, "strategy": strategy }))
}

/// `remoteMachines.setOrder`: the whole list, naming exactly the current
/// rows, else `order-stale` with the current list.
pub(crate) async fn set_order(svc: &Services, params: &Value) -> Result<Value> {
    let raw = params
        .get("order")
        .filter(|order| order.is_array())
        .ok_or_else(|| Error::InvalidParams("order is required and must be an array".into()))?;
    let order: Vec<MachineOrderKey> = serde_json::from_value(raw.clone())
        .map_err(|error| Error::InvalidParams(format!("order: {error}")))?;
    let _turn = lock(svc).await;
    let rows = rows(svc).await?;
    let roles = saved_roles(svc).await?;
    let now = ordered_with_roles(
        &parse_saved(
            svc.store()
                .get_setting(MACHINE_ORDER_STATE_KEY)
                .await?
                .as_deref(),
        ),
        &roles,
        &rows,
    );
    if !names_exactly(&order, &now) {
        return Err(Error::remote_machine(
            false,
            "The machine list changed; reload it and reorder again.",
            json!({ "code": ORDER_STALE_CODE, "order": now }),
        ));
    }
    save(svc, &order).await?;
    let list = current(svc).await?;
    let strategy = strategy(svc).await?;
    publish_list(svc, &list, strategy).await;
    Ok(json!({ "order": list, "strategy": strategy }))
}

async fn save(svc: &Services, order: &[MachineOrderKey]) -> Result<()> {
    let encoded = serde_json::to_string(order)
        .map_err(|error| Error::Internal(format!("machine order: {error}")))?;
    svc.store()
        .set_setting(MACHINE_ORDER_STATE_KEY, &encoded)
        .await
}

async fn save_roles(svc: &Services, roles: &HashMap<MachineOrderKey, MachineRole>) -> Result<()> {
    let encoded = serde_json::to_string(&role_entries(roles))
        .map_err(|error| Error::Internal(format!("machine roles: {error}")))?;
    svc.store()
        .set_setting(MACHINE_ROLES_STATE_KEY, &encoded)
        .await
}

/// Drop a removed machine or entry from the saved order and saved roles, so a
/// later add of the same id is appended at the end with its default role, then
/// announce the list.
pub(crate) async fn forget(svc: &Services, removed: &MachineOrderKey) {
    let _turn = lock(svc).await;
    let pruned = svc
        .store()
        .get_setting(MACHINE_ORDER_STATE_KEY)
        .await
        .map(|raw| parse_saved(raw.as_deref()));
    match pruned {
        Ok(saved) if saved.contains(removed) => {
            if let Err(error) =
                save(svc, &intent_core::machine_order::without(&saved, removed)).await
            {
                tracing::warn!(%error, "machine order: could not drop a removed row");
            }
        }
        Ok(_) => {}
        Err(error) => tracing::warn!(%error, "machine order: could not read the saved order"),
    }
    match saved_roles(svc).await {
        Ok(roles) if roles.contains_key(removed) => {
            if let Err(error) = save_roles(svc, &without_role(&roles, removed)).await {
                tracing::warn!(%error, "machine roles: could not drop a removed row");
            }
        }
        Ok(_) => {}
        Err(error) => tracing::warn!(%error, "machine roles: could not read the saved roles"),
    }
    announce(svc).await;
}

/// Announce the list after a machine or entry was added or renamed.
pub(crate) async fn publish(svc: &Services) {
    let _turn = lock(svc).await;
    announce(svc).await;
}

/// Merge a transferred runner order, strategy, and/or roles into this host's
/// current rows atomically under [`lock`] and announce the updated list.
pub(crate) async fn apply_transfer_order(
    svc: &Services,
    incoming_order: Option<&[MachineOrderKey]>,
    incoming_strategy: Option<MachineStrategy>,
    incoming_roles: Option<&[MachineRoleEntry]>,
    cloud_id_map: &HashMap<String, String>,
) -> Result<(bool, bool, bool)> {
    let _turn = lock(svc).await;
    let mut order_applied = false;
    let mut strategy_applied = false;
    let mut roles_applied = false;

    let current_rows = current(svc).await?;
    let valid_keys: Vec<MachineOrderKey> = current_rows.iter().map(|row| row.key.clone()).collect();
    let map_key = |key: &MachineOrderKey| match key {
        MachineOrderKey::Local => MachineOrderKey::Local,
        MachineOrderKey::Machine { node_id } => MachineOrderKey::Machine {
            node_id: node_id.clone(),
        },
        MachineOrderKey::Cloud { cloud_machine_id } => MachineOrderKey::Cloud {
            cloud_machine_id: cloud_id_map
                .get(cloud_machine_id)
                .cloned()
                .unwrap_or_else(|| cloud_machine_id.clone()),
        },
    };

    if let Some(incoming) = incoming_order {
        if !incoming.is_empty() {
            let mut merged: Vec<MachineOrderKey> = Vec::with_capacity(valid_keys.len());
            for key in incoming {
                let mapped = map_key(key);
                if valid_keys.contains(&mapped) && !merged.contains(&mapped) {
                    merged.push(mapped);
                }
            }
            for key in &valid_keys {
                if !merged.contains(key) {
                    merged.push(key.clone());
                }
            }
            if !merged.is_empty() {
                save(svc, &merged).await?;
                order_applied = true;
            }
        }
    }

    if let Some(chosen) = incoming_strategy {
        svc.store()
            .set_setting(MACHINE_STRATEGY_STATE_KEY, chosen.as_str())
            .await?;
        strategy_applied = true;
    }

    if let Some(entries) = incoming_roles {
        if !entries.is_empty() {
            let mut roles = saved_roles(svc).await?;
            let mut changed = false;
            for entry in entries {
                let mapped = map_key(&entry.row);
                if !valid_keys.contains(&mapped) {
                    continue;
                }
                if entry.role == MachineRole::default_for(&mapped) {
                    roles.remove(&mapped);
                } else {
                    roles.insert(mapped, entry.role);
                }
                changed = true;
            }
            if changed {
                save_roles(svc, &roles).await?;
                roles_applied = true;
            }
        }
    }

    announce(svc).await;
    Ok((order_applied, strategy_applied, roles_applied))
}

async fn announce(svc: &Services) {
    match (current(svc).await, strategy(svc).await) {
        (Ok(list), Ok(strategy)) => publish_list(svc, &list, strategy).await,
        (Err(error), _) | (_, Err(error)) => {
            tracing::warn!(%error, "machine order: could not read the list to announce it");
        }
    }
}

async fn publish_list(svc: &Services, list: &[MachineOrderRow], strategy: MachineStrategy) {
    svc.publish_remote_machine_changed(json!({ "order": list, "strategy": strategy }))
        .await;
}
