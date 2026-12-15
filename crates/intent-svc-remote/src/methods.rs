//! `remoteMachines.*` on the backend (monorepo
//! `docs/protocol/methods/nodes.md`, "Backend methods: exposed machines").
//! The services have already checked the caller is the owner.
//!
//! `add` probes before saving: it races the machine's routes, checks the
//! pin and the token, binds and reads the capabilities from the welcome.
//! Only then are the machine row, its token (in the secret store, never the
//! row) and a fresh lease saved. Nothing ever returns the token.

use serde_json::{json, Map, Value};

use intent_core::machine_load::RowLoad;
use intent_core::machine_order::MachineOrderKey;
use intent_core::machines::{ExposedMachine, RemoteMachineState};
use intent_core::nodes::NodeCounter;
use intent_core::{now_iso, AgentId, Error, ExecutorCredentialId, Result};
use intent_services::feature_api::Services;

use crate::connect::{connect, ConnectFailure, Connected};
use crate::lease::{new_owner, probe_hello, record_new_lease, HeadLease};
use crate::machine::MachineTarget;
use crate::{Node, RemoteFeature};
use intent_node_connections::LinkView;

/// Longest id, name, credential id or route, in UTF-8 bytes.
const MAX_TEXT_BYTES: usize = 256;
/// Most hosts a machine may list.
const MAX_HOSTS: usize = 32;

/// `RemoteMachine` on the wire. `live` is the machine's connector, when one
/// runs: it overlays `connected` and counts this backend's live agents.
pub(crate) fn machine_json(row: &ExposedMachine, live: Option<&dyn LinkView>) -> Value {
    let connected = live.is_some_and(LinkView::is_connected);
    let state = if connected {
        RemoteMachineState::Connected
    } else {
        row.state
    };
    let mut machine = Map::new();
    machine.insert("id".into(), json!(row.id));
    machine.insert("name".into(), json!(row.name));
    if let Some(platform) = &row.platform {
        machine.insert("platform".into(), json!(platform));
    }
    machine.insert("hosts".into(), json!(row.hosts));
    machine.insert("port".into(), json!(row.port));
    if let Some(tc_address) = &row.tc_address {
        machine.insert("tcAddress".into(), json!(tc_address));
    }
    machine.insert("fingerprint".into(), json!(row.fingerprint));
    // Keep legacy `"disconnected"` on desktop-facing `RemoteMachine` payloads
    // so older desktop builds do not drop standby rows; `remoteMachines.models`
    // emits `"standby"` directly.
    machine.insert("state".into(), json!(state.legacy_wire_str()));
    let attached = live.map_or(0, LinkView::live_agents);
    machine.insert("runningAgents".into(), json!(attached));
    if let Some(capabilities) = &row.capabilities {
        let mut capabilities = capabilities.clone();
        if connected {
            let attached = u32::try_from(attached).unwrap_or(u32::MAX);
            capabilities.capacity.running_agents =
                capabilities.capacity.running_agents.max(attached);
        }
        machine.insert("capabilities".into(), json!(capabilities));
    }
    if let Some(observed_at) = &row.observed_at {
        machine.insert("observedAt".into(), json!(observed_at));
    }
    machine.insert("addedAt".into(), json!(row.added_at));
    if let Some(last) = &row.last_connected_at {
        machine.insert("lastConnectedAt".into(), json!(last));
    }
    // Served with `remoteScripts: 1`: a machine below 8 needs an update
    // before its agents can use saved scripts.
    if let Some(protocol) = row.node_protocol {
        machine.insert("nodeProtocol".into(), json!(protocol));
    }
    if let Some(cloud) = &row.cloud {
        machine.insert(
            "cloud".into(),
            cloud.to_wire(time::OffsetDateTime::now_utc()),
        );
    }
    Value::Object(machine)
}

/// [`machine_json`] with the backend's own local runner (`runner`, from
/// [`crate::order::local_runner_id`]) marked `localRunner`, so a client
/// never offers it as a place to start on.
pub(crate) fn exposed_machine_json(
    runner: Option<&str>,
    row: &ExposedMachine,
    live: Option<&dyn LinkView>,
) -> Value {
    let mut machine = machine_json(row, live);
    if runner == Some(row.id.as_str()) {
        machine["localRunner"] = json!(true);
    }
    machine
}

/// Publish a machine row change: `cloudMachine:changed` for a cloud machine
/// (never `remoteMachine:changed`), else `remoteMachine:changed`.
pub(crate) async fn publish_machine(
    svc: &Services,
    row: &ExposedMachine,
    live: Option<&dyn LinkView>,
) {
    let runner = crate::order::local_runner_id(svc);
    let machine = exposed_machine_json(runner.as_deref(), row, live);
    if row.is_cloud() {
        svc.publish_cloud_machine_changed(
            json!({ "machine": machine }),
            row.cloud.as_ref().map(|cloud| cloud.workspace_id.as_str()),
        )
        .await;
    } else {
        svc.publish_remote_machine_changed(json!({ "machine": machine }))
            .await;
    }
}

fn coded(internal: bool, code: &str, message: impl Into<String>, extra: Value) -> Error {
    let mut data = json!({ "code": code });
    if let (Some(data), Value::Object(extra)) = (data.as_object_mut(), extra) {
        data.extend(extra);
    }
    Error::remote_machine(internal, message, data)
}

fn text<'a>(params: &'a Value, name: &str, required: bool) -> Result<Option<&'a str>> {
    match params.get(name) {
        None | Some(Value::Null) if !required => Ok(None),
        None | Some(Value::Null) => Err(Error::InvalidParams(format!("{name} is required"))),
        Some(Value::String(value)) if !value.trim().is_empty() && value.len() <= MAX_TEXT_BYTES => {
            Ok(Some(value.as_str()))
        }
        Some(_) => Err(Error::InvalidParams(format!(
            "{name} must be a non-blank string of at most {MAX_TEXT_BYTES} bytes"
        ))),
    }
}

fn required<'a>(params: &'a Value, name: &str) -> Result<&'a str> {
    text(params, name, true).map(Option::unwrap_or_default)
}

fn not_found(machine_id: &str) -> Error {
    coded(
        false,
        "not-found",
        format!("No exposed machine has id {machine_id}."),
        json!({}),
    )
}

/// Run `remoteMachines.<method>`.
pub(crate) async fn call(
    feature: &RemoteFeature,
    svc: &Services,
    method: &str,
    params: Value,
) -> Result<Value> {
    match method {
        "backendInfo" => backend_info(svc).await,
        "list" => list(feature, svc).await,
        "models" => models(feature, svc, &params).await,
        "order" => crate::order::order(svc).await,
        "setOrder" => crate::order::set_order(svc, &params).await,
        "setRole" => crate::order::set_role(svc, &params).await,
        "setStrategy" => crate::order::set_strategy(svc, &params).await,
        "add" => add(feature, svc, &params).await,
        "claim" => crate::claim::claim(feature, svc, &params).await,
        "remove" => remove(feature, svc, &params).await,
        "refresh" => refresh(feature, svc, &params).await,
        "transferExport" => crate::transfer::export(feature, svc, &params).await,
        "transferImport" => crate::transfer::import(feature, svc, &params).await,
        other => Err(Error::InvalidParams(format!(
            "unknown method remoteMachines.{other}"
        ))),
    }
}

/// This backend's display name, as `remoteMachines.backendInfo` reports it.
pub(crate) async fn backend_name(svc: &Services) -> String {
    svc.own_machine_routes()
        .await
        .map(|routes| routes.name.trim().to_owned())
        .filter(|name| !name.is_empty())
        .unwrap_or_else(host_name)
}

async fn backend_info(svc: &Services) -> Result<Value> {
    let backend_id = svc.store().daemon_id().await?;
    let routes = svc.own_machine_routes().await;
    let name = backend_name(svc).await;
    let mut info = json!({ "backendId": backend_id, "backendName": name });
    if let Some(routes) = routes {
        info["fingerprint"] = json!(routes.fingerprint);
    }
    Ok(info)
}

/// This host's name, when the listener cannot report it.
fn host_name() -> String {
    #[cfg(unix)]
    {
        let mut buffer = [0_u8; 256];
        // SAFETY: the buffer is valid for its length; gethostname writes a
        // NUL-terminated name into it (or truncates).
        let done = unsafe { libc::gethostname(buffer.as_mut_ptr().cast(), buffer.len()) };
        if done == 0 {
            let end = buffer.iter().position(|b| *b == 0).unwrap_or(buffer.len());
            if let Ok(name) = std::str::from_utf8(&buffer[..end]) {
                if !name.trim().is_empty() {
                    return name.trim().to_owned();
                }
            }
        }
    }
    "Intent backend".to_owned()
}

async fn list(feature: &RemoteFeature, svc: &Services) -> Result<Value> {
    let rows = svc.store().list_exposed_machines().await?;
    // Read after the rows: pairing saves the runner's id before its row.
    let runner = crate::order::local_runner_id(svc);
    let machines: Vec<Value> = rows
        .iter()
        .map(|row| {
            let live = feature.running_node(&row.id);
            exposed_machine_json(
                runner.as_deref(),
                row,
                live.as_ref().map(|node| node.view()),
            )
        })
        .collect();
    Ok(json!({ "machines": machines }))
}

/// `remoteMachines.models`: each exposed machine's state and, from its last
/// report, its providers' sign-in status and full model lists, in the
/// ordered machine list's order, with cloud entries as rows. Reads the saved rows only: no connect, no refresh. `nodeId`,
/// `provider` and `model` filter by exact match.
async fn models(feature: &RemoteFeature, svc: &Services, params: &Value) -> Result<Value> {
    let node_id = text(params, "nodeId", false)?;
    let provider = text(params, "provider", false)?;
    let model = text(params, "model", false)?;
    let all_rows = svc.store().list_exposed_machines().await?;
    let mut rows = all_rows.clone();
    if let Some(node_id) = node_id {
        rows.retain(|row| row.id == node_id);
        if rows.is_empty() {
            return Err(coded(
                false,
                "machine-unknown",
                format!("No exposed machine has id {node_id}."),
                json!({}),
            ));
        }
    }
    // The ordered machine list decides the rows' order and rank ("This
    // computer" counts but is not a row); cloud entries are rows too.
    let order = crate::order::current(svc).await?;
    let entries = crate::cloud::config::load_all(svc).await?;
    let sandboxes = if node_id.is_none() && model.is_none() {
        svc.store().list_cloud_machines().await?
    } else {
        Vec::new()
    };
    let mut machines = Vec::new();
    // `rank` numbers the rows the agent-facing list shows, whatever the
    // filters keep: not "This computer", not a revoked machine.
    let listed_rows = order.iter().filter(|row| match &row.key {
        MachineOrderKey::Local => false,
        MachineOrderKey::Machine { node_id } => all_rows
            .iter()
            .any(|machine| &machine.id == node_id && machine.state != RemoteMachineState::Revoked),
        MachineOrderKey::Cloud { .. } => true,
    });
    for (at, listed) in listed_rows.enumerate() {
        let rank = at + 1;
        match &listed.key {
            MachineOrderKey::Local => {}
            MachineOrderKey::Machine { node_id } => {
                let Some(row) = rows.iter().find(|row| &row.id == node_id) else {
                    continue;
                };
                let live = feature.running_node(&row.id);
                if let Some(mut machine) =
                    machine_models_json(row, live.as_ref().map(|node| node.view()), provider, model)
                {
                    machine["kind"] = json!("machine");
                    machine["rank"] = json!(rank);
                    machines.push(machine);
                }
            }
            MachineOrderKey::Cloud { cloud_machine_id } => {
                if node_id.is_some() || model.is_some() {
                    continue;
                }
                let Some((_, entry)) = entries.iter().find(|(id, _)| id == cloud_machine_id) else {
                    continue;
                };
                let providers: Vec<Value> = crate::cloud::config::agent_providers()
                    .into_iter()
                    .filter(|id| provider.is_none_or(|wanted| id == wanted))
                    .map(|id| json!({ "id": id, "status": "unknown", "models": [], "modelsStale": true }))
                    .collect();
                if providers.is_empty() && provider.is_some() {
                    continue;
                }
                let running: usize = sandboxes
                    .iter()
                    .filter(|row| {
                        row.cloud
                            .as_ref()
                            .is_some_and(|cloud| &cloud.cloud_machine_id == cloud_machine_id)
                    })
                    .filter_map(|row| feature.running_node(&row.id))
                    .map(|node| node.live_agents())
                    .sum();
                let state = if entry.state == crate::cloud::config::ProviderState::Ready {
                    RemoteMachineState::Connected
                } else {
                    RemoteMachineState::Unreachable
                };
                machines.push(json!({
                    "kind": "cloud",
                    "cloudMachineId": cloud_machine_id,
                    "name": listed.name,
                    "rank": rank,
                    "state": state,
                    "runningAgents": running,
                    "providers": providers,
                }));
            }
        }
    }
    let mut result = json!({ "machines": machines });
    if let Some(local) = local_load(svc) {
        result["local"] = local;
    }
    Ok(result)
}

/// `MachineLoad`: running agents against the agent cap, and the host's CPU
/// and memory when known.
fn load_json(
    running_agents: u32,
    agent_cap: u32,
    resources: Option<intent_core::node_link::HostResources>,
) -> Value {
    let mut load = json!({ "runningAgents": running_agents, "agentCap": agent_cap });
    if let Some(resources) = resources {
        if let Some(cpu) = resources.cpu_percent {
            load["cpuPercent"] = json!(cpu);
        }
        load["memoryUsedBytes"] = json!(resources.memory_used_bytes);
        load["memoryTotalBytes"] = json!(resources.memory_total_bytes);
        if let Some(average) = resources.load_average_percent {
            load["loadAveragePercent"] = json!(average);
        }
    }
    load
}

/// This backend's own load from its process registry, while it runs agents
/// itself: `None` in orchestrator mode or without an agent manager.
fn local_load(svc: &Services) -> Option<Value> {
    let load = local_row_load(svc)?;
    Some(load_json(
        load.running_agents,
        load.agent_cap,
        load.resources,
    ))
}

/// "This computer"'s load: its process registry and host sample. `None` in
/// orchestrator mode or without an agent manager.
pub(crate) fn local_row_load(svc: &Services) -> Option<RowLoad> {
    if svc.orchestrator_mode() {
        return None;
    }
    let manager = svc.agent_manager()?;
    let registry = manager.registry();
    Some(RowLoad {
        running_agents: u32::try_from(registry.size()).unwrap_or(u32::MAX),
        reclaimable_agents: 0,
        agent_cap: u32::try_from(registry.cap()).unwrap_or(u32::MAX),
        resources: intent_services::host_resources::sample_host(),
    })
}

/// An exposed machine's load from its report, while it is connected and
/// pushes its load (the report has `resources`), as `MachineModels.load`;
/// the running count raised to this backend's agents attached there since.
/// `None` otherwise: its load is unknown.
pub(crate) fn machine_row_load(row: &ExposedMachine, live: Option<&Node>) -> Option<RowLoad> {
    let node = live.filter(|node| node.view().is_connected())?;
    let caps = row
        .capabilities
        .as_ref()
        .filter(|caps| caps.resources.is_some())?;
    let attached = u32::try_from(node.running()).unwrap_or(u32::MAX);
    Some(RowLoad {
        running_agents: caps.capacity.running_agents.max(attached),
        reclaimable_agents: caps.capacity.reclaimable_agents,
        agent_cap: caps.capacity.agent_cap,
        resources: caps.resources,
    })
}

/// One `MachineModels` row, or `None` when a `provider` or `model` filter
/// leaves it no provider. Never carries routes, the pin, the memory figures
/// or the link protocol; `load` only while the machine is connected and
/// pushes its load.
fn machine_models_json(
    row: &ExposedMachine,
    live: Option<&dyn LinkView>,
    provider: Option<&str>,
    model: Option<&str>,
) -> Option<Value> {
    let connected = live.is_some_and(LinkView::is_connected);
    let state = if connected {
        RemoteMachineState::Connected
    } else {
        row.state
    };
    let providers: Vec<Value> = row
        .capabilities
        .iter()
        .flat_map(|caps| caps.providers.iter())
        .filter(|entry| provider.is_none_or(|id| entry.id == id))
        .filter(|entry| model.is_none_or(|model| entry.models.iter().any(|m| m == model)))
        .map(|entry| {
            let mut value = json!({
                "id": entry.id,
                "status": entry.status,
                "models": entry.models,
                "modelsStale": entry.models_stale,
            });
            if !entry.model_labels.is_empty() {
                value["modelLabels"] = json!(entry.model_labels);
            }
            if !entry.model_effort_levels.is_empty() {
                value["modelEffortLevels"] = json!(entry.model_effort_levels);
            }
            value
        })
        .collect();
    if providers.is_empty() && (provider.is_some() || model.is_some()) {
        return None;
    }
    let mut machine = Map::new();
    machine.insert("nodeId".into(), json!(row.id));
    machine.insert("name".into(), json!(row.name));
    if let Some(platform) = &row.platform {
        machine.insert("platform".into(), json!(platform));
    }
    machine.insert("state".into(), json!(state));
    if let Some(last) = &row.last_connected_at {
        machine.insert("lastConnectedAt".into(), json!(last));
    }
    if let Some(observed_at) = &row.observed_at {
        machine.insert("observedAt".into(), json!(observed_at));
    }
    let attached = live.map_or(0, LinkView::live_agents);
    machine.insert("runningAgents".into(), json!(attached));
    // Only a machine that pushes its load keeps `capacity` current; it is
    // the one that sends `resources`. An older one's count can be an hour
    // old, so it gets no `load`.
    if let Some(caps) = row
        .capabilities
        .as_ref()
        .filter(|caps| connected && caps.resources.is_some())
    {
        let attached = u32::try_from(attached).unwrap_or(u32::MAX);
        machine.insert(
            "load".into(),
            load_json(
                caps.capacity.running_agents.max(attached),
                caps.capacity.agent_cap,
                caps.resources,
            ),
        );
    }
    machine.insert("providers".into(), Value::Array(providers));
    if let Some(disabled) = row
        .capabilities
        .as_ref()
        .map(|caps| &caps.disabled_providers)
        .filter(|disabled| !disabled.is_empty())
    {
        machine.insert("disabledProviders".into(), json!(disabled));
    }
    Some(Value::Object(machine))
}

/// The validated `add` params.
pub(crate) struct AddParams {
    pub(crate) machine_id: String,
    pub(crate) name: String,
    pub(crate) hosts: Vec<String>,
    pub(crate) port: u16,
    pub(crate) tc_address: Option<String>,
    pub(crate) fingerprint: String,
    pub(crate) credential_id: String,
    pub(crate) token: String,
}

fn add_params(params: &Value) -> Result<AddParams> {
    let machine_id = required(params, "machineId")?;
    if !machine_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(Error::InvalidParams(
            "machineId must be letters, digits, '-', '_' or '.'".into(),
        ));
    }
    let name = required(params, "name")?;
    if name.len() > 128 || name.chars().any(char::is_control) {
        return Err(Error::InvalidParams(
            "name must be 1-128 UTF-8 bytes without control characters".into(),
        ));
    }
    let hosts = params
        .get("hosts")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::InvalidParams("hosts must be an array of strings".into()))?;
    if hosts.len() > MAX_HOSTS {
        return Err(Error::InvalidParams(format!(
            "hosts must list at most {MAX_HOSTS} hosts"
        )));
    }
    let hosts = hosts
        .iter()
        .map(|host| match host.as_str() {
            Some(host)
                if !host.trim().is_empty()
                    && host.len() <= MAX_TEXT_BYTES
                    && !host.contains(['/', '?', '#', '@', ' ']) =>
            {
                Ok(host.trim().to_owned())
            }
            _ => Err(Error::InvalidParams(
                "each host must be a host name or address".into(),
            )),
        })
        .collect::<Result<Vec<_>>>()?;
    let port = params
        .get("port")
        .and_then(Value::as_u64)
        .and_then(|port| u16::try_from(port).ok())
        .filter(|port| *port != 0)
        .ok_or_else(|| Error::InvalidParams("port must be 1-65535".into()))?;
    let tc_address = text(params, "tcAddress", false)?.map(str::to_owned);
    // A loopback-only listener advertises no hosts: its tailcat address is
    // then the only route.
    if hosts.is_empty() && tc_address.is_none() {
        return Err(Error::InvalidParams(
            "hosts or tcAddress must give at least one route".into(),
        ));
    }
    Ok(AddParams {
        machine_id: machine_id.to_owned(),
        name: name.to_owned(),
        hosts,
        port,
        tc_address,
        fingerprint: required(params, "fingerprint")?.to_owned(),
        credential_id: required(params, "credentialId")?.to_owned(),
        // Validated (and never echoed) when the target is built.
        token: params
            .get("token")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::InvalidParams("token is required".into()))?
            .to_owned(),
    })
}

async fn add(feature: &RemoteFeature, svc: &Services, params: &Value) -> Result<Value> {
    let params = add_params(params)?;
    let (_, result) = add_machine(feature, svc, params, None).await?;
    Ok(result)
}

/// Probe and save a machine, as `remoteMachines.add` does; with `cloud`, a
/// cloud machine row the backend started itself. Returns the saved row and
/// the method's result.
pub(crate) async fn add_machine(
    feature: &RemoteFeature,
    svc: &Services,
    params: AddParams,
    cloud: Option<intent_core::machines::CloudMachine>,
) -> Result<(ExposedMachine, Value)> {
    // Held until saved, so no agent starts on the machine between the
    // in-use check and a credential replacement.
    let _lifecycle = feature.lifecycle(&params.machine_id).await;
    let store = svc.store();
    let previous = store.get_exposed_machine(&params.machine_id).await?;
    let stored_token = match &previous {
        Some(row) if !row.is_cloud() => svc.load_remote_machine_token(&row.id).await?,
        _ => None,
    };
    // A cloud machine's id is never taken over by the expose flow, nor the
    // other way round.
    if previous
        .as_ref()
        .is_some_and(|row| row.is_cloud() != cloud.is_some())
    {
        return Err(Error::InvalidParams(format!(
            "machine {} is already known to this backend as another kind of machine",
            params.machine_id
        )));
    }
    let replacing_credential = previous
        .as_ref()
        .is_some_and(|row| row.credential_id.as_str() != params.credential_id);
    let mut current = feature.running_node(&params.machine_id);
    if replacing_credential {
        // After a backend restart, survivors are known only once the old
        // credential's connector binds: reclaim them before replacing it.
        if let Some(previous) = previous
            .as_ref()
            .filter(|_| current.as_ref().is_none_or(|node| !node.has_claimed()))
        {
            current = recover_survivors(feature, svc, previous, current).await?;
        }
        if let Some(node) = &current {
            let running = node.running();
            if running > 0 {
                return Err(in_use(&params.name, running));
            }
        }
    }
    let target = MachineTarget::from_parts(
        &params.machine_id,
        &params.name,
        params.hosts.clone(),
        params.port,
        params.tc_address.clone(),
        &params.fingerprint,
        &params.token,
        feature.tailcat_bin(),
    )?
    .tapped(svc.link_traffic().clone());

    // Adding the machine's current credential again only refreshes its
    // routes: keep its live lease and offer that lease's next generation, as
    // the connector would, since the machine refuses one it already saw.
    let kept = if previous.is_some() && !replacing_credential {
        HeadLease::open(
            store.clone(),
            &params.machine_id,
            crate::lease::ownership(store, &feature.tuning()),
        )
        .await
        .ok()
    } else {
        None
    };
    // Otherwise probe a new lease of this credential, exactly as the
    // connector will, without saving anything yet.
    let owner = match &kept {
        Some(lease) => lease.owner().clone(),
        None => new_owner(store, &params.machine_id).await?,
    };
    let acked = match &kept {
        Some(lease) => lease.acked().await?,
        None => NodeCounter(0),
    };
    let generation = std::sync::atomic::AtomicU64::new(0);
    let probed = connect(&target, &feature.tuning().connect, None, || {
        let kept = kept.clone();
        let next = generation.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        let fresh = probe_hello(&owner, NodeCounter(next), feature.head_session());
        async move {
            match kept {
                Some(lease) => lease.next_hello(acked).await,
                None => Ok(fresh),
            }
        }
    })
    .await
    .map_err(|failure| match failure {
        // A refused credential at add time is one more route error.
        ConnectFailure::Revoked(attempts) => ConnectFailure::Unreachable(attempts),
        // A saved machine that is now an orchestrator is removed.
        ConnectFailure::Orchestrator => {
            if let Some(token) = &stored_token {
                forget_orchestrator(svc.clone(), params.machine_id.clone(), token.clone());
            }
            ConnectFailure::Orchestrator
        }
        other => other,
    })
    .map_err(|failure| failure.into_error(&params.name))?;
    let Connected { dialed, .. } = probed;
    dialed.link.close();
    let welcome = dialed.welcome;
    let bound_at = NodeCounter(generation.load(std::sync::atomic::Ordering::SeqCst));

    let hosts = if welcome.hosts.is_empty() && welcome.tc_address.is_none() {
        params.hosts.clone()
    } else {
        welcome.hosts.clone()
    };
    // The tailcat address is stable, so a machine whose tunnel is down
    // right now keeps the one it was added with or last reported.
    let tc_address = welcome
        .tc_address
        .clone()
        .or_else(|| params.tc_address.clone())
        .or_else(|| {
            previous
                .as_ref()
                .filter(|row| same_fingerprint(&row.fingerprint, &params.fingerprint))
                .and_then(|row| row.tc_address.clone())
        });
    let now = now_iso();
    let row = ExposedMachine {
        id: params.machine_id.clone(),
        name: params.name.clone(),
        hosts,
        port: params.port,
        tc_address,
        fingerprint: params.fingerprint.clone(),
        credential_id: ExecutorCredentialId::from(params.credential_id.clone()),
        platform: Some(welcome.capabilities.platform),
        capabilities: Some(welcome.capabilities.clone()),
        observed_at: Some(welcome.capabilities.observed_at.clone()),
        state: RemoteMachineState::Standby,
        added_at: previous
            .as_ref()
            .map_or_else(|| now.clone(), |row| row.added_at.clone()),
        last_connected_at: Some(now),
        node_protocol: Some(welcome.protocol),
        cloud,
    };

    // Save. A new credential replaces the lease: the old connector stops
    // first, so nothing dials with the old credential or lease once the new
    // ones are in place. The same credential keeps its connector (and any
    // live agents), which takes the refreshed routes.
    if kept.is_none() {
        if let Some(node) = feature.take_node(&params.machine_id) {
            node.shutdown();
        }
    }
    svc.store_remote_machine_token(&params.machine_id, &params.token)
        .await?;
    let saved = async {
        if kept.is_none() {
            record_new_lease(store, &target, &owner, bound_at).await?;
        }
        store.save_exposed_machine(&row).await
    }
    .await;
    let replaced = match saved {
        Ok(replaced) => replaced,
        Err(error) => {
            if previous.is_none() {
                let _ = svc.delete_remote_machine_token(&params.machine_id).await;
            }
            return Err(error);
        }
    };
    let node = feature.node_locked(svc, &params.machine_id).await?;
    let mut accepted = target;
    accepted.hosts.clone_from(&row.hosts);
    accepted.tc_address.clone_from(&row.tc_address);
    node.set_target(accepted);
    let runner = crate::order::local_runner_id(svc);
    let machine = exposed_machine_json(runner.as_deref(), &row, Some(node.view()));
    publish_machine(svc, &row, Some(node.view())).await;
    if !row.is_cloud() {
        crate::order::publish(svc).await;
    }
    let mut result = json!({ "machine": machine });
    if let Some(replaced) = replaced {
        result["replacedCredentialId"] = json!(replaced);
    }
    Ok((row, result))
}

fn same_fingerprint(a: &str, b: &str) -> bool {
    let normalize = |fingerprint: &str| {
        fingerprint
            .chars()
            .filter(|c| *c != ':')
            .map(|c| c.to_ascii_lowercase())
            .collect::<String>()
    };
    normalize(a) == normalize(b)
}

pub(crate) fn in_use(name: &str, running: usize) -> Error {
    coded(
        false,
        "machine-in-use",
        format!(
            "{running} remote agent(s) still run on {name}; stop them or pass stopAgents: true."
        ),
        json!({ "runningAgents": running }),
    )
}

async fn remove(feature: &RemoteFeature, svc: &Services, params: &Value) -> Result<Value> {
    let machine_id = required(params, "machineId")?.to_owned();
    let stop_agents = match params.get("stopAgents") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(stop)) => *stop,
        Some(_) => {
            return Err(Error::InvalidParams("stopAgents must be a boolean".into()));
        }
    };
    let _lifecycle = feature.lifecycle(&machine_id).await;
    let store = svc.store();
    // A cloud machine is unknown here: `cloudMachines.kill` removes it.
    let Some(row) = store
        .get_exposed_machine(&machine_id)
        .await?
        .filter(|row| !row.is_cloud())
    else {
        return Ok(json!({ "ok": true }));
    };
    let node = match feature.running_node(&machine_id) {
        Some(node) if node.has_claimed() => Some(node),
        unbound => recover_survivors(feature, svc, &row, unbound).await?,
    };
    if let Some(node) = node {
        let running = node.running();
        if running > 0 && !stop_agents {
            return Err(in_use(&row.name, running));
        }
        let stopped = node.stop_all().await;
        deliver_stops(feature, &node, &stopped, &row.name).await?;
    }
    if let Some(node) = feature.take_node(&machine_id) {
        node.shutdown();
    }
    let mut result = json!({ "ok": true });
    if let Some(credential) = forget(svc, &machine_id, None).await? {
        result["credentialId"] = json!(credential);
    }
    Ok(result)
}

/// Forget exposed machine `machine_id`: its final stop and home stop
/// records, token and leases, then its row (last, so a failure leaves a row
/// to remove again), then announce the removal (with `reason`, when the
/// backend removed it on its own) and drop its order entry. The removed
/// credential's id, if any.
pub(crate) async fn forget(
    svc: &Services,
    machine_id: &str,
    reason: Option<&str>,
) -> Result<Option<ExecutorCredentialId>> {
    let store = svc.store();
    let orchestrator = reason == Some(ORCHESTRATOR_REASON);
    if orchestrator {
        // Its homes are detached first, durably, not after the link-loss
        // grace: the connector that would time that grace stops, and a home
        // left attached to a forgotten machine could not move (a move first
        // asks an attached home for a last push). A move away from it rolls
        // back to detached. A restart during the cleanup below leaves no
        // home attached. Nothing is deleted; the orchestrator runs no home
        // stop, so the checkout stays on its disk.
        store
            .detach_orchestrator_homes(machine_id, &intent_core::now_iso())
            .await?;
        crate::home_state::publish_homes_of(svc, machine_id).await;
    }
    // The machine is forgotten: no connector will resend a final stop it
    // did not acknowledge (it was revoked), so their records go too.
    let head_id = store.daemon_id().await?;
    for lease in store.list_owned_node_leases(&head_id).await? {
        if lease.owner.node_id != machine_id {
            continue;
        }
        for stop in store.list_final_stops(&lease.owner.lease_id).await? {
            store
                .finish_final_stop(&stop.agent_id, &stop.stop_id)
                .await?;
        }
    }
    // Its pending home stops go too: removing the machine is the user's
    // choice to drop those checkouts (node-link.md "Home final stop").
    store.delete_home_stops_on_machine(machine_id).await?;
    svc.delete_remote_machine_token(machine_id).await?;
    store.end_machine_leases(machine_id, &head_id).await?;
    let credential = if orchestrator {
        // Its homes are detached again in the row's deletion.
        store
            .remove_orchestrator_machine(machine_id, &intent_core::now_iso())
            .await?
    } else {
        store.remove_exposed_machine(machine_id).await?
    };
    let mut removed = json!({ "machineId": machine_id, "removed": true });
    if let Some(reason) = reason {
        removed["reason"] = json!(reason);
    }
    svc.publish_remote_machine_changed(removed).await;
    crate::order::forget(
        svc,
        &MachineOrderKey::Machine {
            node_id: machine_id.to_owned(),
        },
    )
    .await;
    Ok(credential)
}

/// The `remoteMachine:changed` removal `reason` for a machine that is now an
/// orchestrator.
const ORCHESTRATOR_REASON: &str = "orchestrator";

/// Remove exposed machine `machine_id` in the background after it refused a
/// bind because it now runs as an orchestrator (nodes.md "Orchestrator
/// mode"). Only while the stored token is still `refused` (or already
/// deleted by a removal that failed later): a machine paired again meanwhile
/// is kept. Its agents end; an orchestrator runs none. A store failure is
/// retried with backoff until the removal succeeds or no longer applies;
/// the connector stops only then.
pub(crate) fn forget_orchestrator(svc: Services, machine_id: String, refused: String) {
    tokio::spawn(async move {
        use crate::RemoteServicesExt as _;
        let Some(feature) = svc.remote_feature() else {
            return;
        };
        // A store failure is retried here, not by the connector: once its
        // leases ended it can no longer dial.
        let mut retry = intent_transport::node_link::Backoff::new(
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(60),
        );
        loop {
            match forget_orchestrator_once(feature, &svc, &machine_id, &refused).await {
                Ok(()) => return,
                Err(error) => {
                    tracing::warn!(%error, machine = %machine_id, "remote machine: could not remove the orchestrator; retrying");
                    tokio::time::sleep(retry.next_delay()).await;
                }
            }
        }
    });
}

async fn forget_orchestrator_once(
    feature: &RemoteFeature,
    svc: &Services,
    machine_id: &str,
    refused: &str,
) -> Result<()> {
    let _lifecycle = feature.lifecycle(machine_id).await;
    let Some(row) = svc
        .store()
        .get_exposed_machine(machine_id)
        .await?
        .filter(|row| !row.is_cloud())
    else {
        return Ok(());
    };
    let stored = svc.load_remote_machine_token(machine_id).await?;
    if stored.is_some_and(|token| token != refused) {
        return Ok(());
    }
    if let Some(node) = feature.running_node(machine_id) {
        node.drop_stops();
        node.end_all_agents(&format!(
            "{}: {} is now an orchestrator and no longer runs agents for other backends",
            crate::connect::MACHINE_ORCHESTRATOR,
            row.name
        ));
    }
    forget(svc, machine_id, Some(ORCHESTRATOR_REASON)).await?;
    if let Some(node) = feature.take_node(machine_id) {
        node.shutdown();
    }
    tracing::info!(machine = %machine_id, "remote machine: now an orchestrator; removed");
    Ok(())
}

/// The connector to use for removing `row` when no bind in this process has
/// claimed its agents yet (no connector, one that has not connected since it
/// started, or one whose first bind is still between its route and its claim):
/// after a backend restart the machine keeps its agents running, and only a
/// bind's welcome tells which of the agents recorded on its live leases
/// still run. With none recorded, `unbound` is kept as is. Otherwise the
/// connector is started (the caller holds the lifecycle lock) and connected
/// within [`crate::connector::Tuning::remove_timeout`], so the welcome
/// claims the survivors before they are counted. A revoked credential needs
/// no stops; an unreachable machine fails the removal `machine-unreachable`
/// and keeps the machine, its token and its lease.
pub(crate) async fn recover_survivors(
    feature: &RemoteFeature,
    svc: &Services,
    row: &ExposedMachine,
    unbound: Option<Node>,
) -> Result<Option<Node>> {
    let store = svc.store();
    let head_id = store.daemon_id().await?;
    let mut recorded = 0;
    for lease in store.list_owned_node_leases(&head_id).await? {
        if lease.owner.node_id == row.id && !lease.state.is_terminal() {
            recorded += store.list_remote_agents(&lease.owner.lease_id).await?.len();
        }
    }
    if recorded == 0 {
        return Ok(unbound);
    }
    let node = match unbound {
        Some(node) => node,
        None => feature.node_locked(svc, &row.id).await?,
    };
    let connected = tokio::time::timeout(feature.tuning().remove_timeout, node.connect()).await;
    match connected {
        // Connected, but its bind may not have read this lease's records:
        // claim again before anything is counted, and refuse while the
        // survivors cannot be told apart.
        Ok(Ok(())) if node.reclaim().await => Ok(Some(node)),
        Ok(Ok(())) => Err(Error::Internal(format!(
            "{}: could not tell which of its {recorded} recorded remote agent(s) still run, because this backend's agent records could not be read; nothing was changed. Try again.",
            row.name
        ))),
        Ok(Err(Error::RemoteMachine(failure))) if needs_no_stops(&failure.data) => Ok(Some(node)),
        Ok(Err(Error::RemoteMachine(failure))) => Err(survivors_unknown(
            &row.name,
            recorded,
            &failure.data["attempts"],
        )),
        Ok(Err(other)) => Err(other),
        Err(_) => Err(survivors_unknown(&row.name, recorded, &json!([]))),
    }
}

/// A revoked credential, or a machine that is now an orchestrator, runs no
/// agents for this backend: there is nothing to stop.
fn needs_no_stops(data: &Value) -> bool {
    data["code"] == crate::connect::MACHINE_REVOKED
        || data["code"] == crate::connect::MACHINE_ORCHESTRATOR
}

fn survivors_unknown(name: &str, recorded: usize, attempts: &Value) -> Error {
    coded(
        true,
        crate::connect::MACHINE_UNREACHABLE,
        format!(
            "{name} is unreachable, so it cannot confirm whether its {recorded} remote agent(s) still run; try again when it is reachable, or revoke the credential on the machine."
        ),
        json!({ "attempts": attempts }),
    )
}

/// Wait for the machine to acknowledge the stops of `agents` before it is
/// forgotten: the machine keeps its agents running across a lost link, and
/// once its credential and lease are gone nothing could reach them. Waits at
/// most [`crate::connector::Tuning::remove_timeout`] (30 s), the connect
/// included, or [`crate::connector::Tuning::final_remove_timeout`] (90 s, to
/// fit the machine's 60 s final push) once the link speaks nodeProtocol 9. When any stop is unacknowledged the removal fails
/// `machine-unreachable` with `unconfirmedStops` and everything stays, the
/// stops still queued and resent. A revoked credential needs no stops.
pub(crate) async fn deliver_stops(
    feature: &RemoteFeature,
    node: &Node,
    agents: &[AgentId],
    name: &str,
) -> Result<()> {
    if agents.is_empty() {
        return Ok(());
    }
    let started = tokio::time::Instant::now();
    let deadline = started + feature.tuning().remove_timeout;
    let mut attempts = json!([]);
    // A connect that does not finish in time leaves the stops unconfirmed.
    if let Ok(Err(error)) = tokio::time::timeout_at(deadline, node.connect()).await {
        match error {
            Error::RemoteMachine(failure) if needs_no_stops(&failure.data) => return Ok(()),
            Error::RemoteMachine(failure) => attempts = failure.data["attempts"].clone(),
            other => return Err(other),
        }
    }
    // An unreachable machine cannot ack now; the stops stay queued.
    let unreachable = attempts.as_array().is_some_and(|a| !a.is_empty());
    let wait_until = if unreachable {
        tokio::time::Instant::now()
    } else {
        started + node.remove_budget()
    };
    // The agents' stops and their script runs' stops are awaited together,
    // within the same budget: every script stop is sent before any wait, and
    // an unacknowledged script stop leaves its agent unconfirmed.
    let (mut unconfirmed, scripts_unacked) = tokio::join!(
        node.wait_stops(agents, wait_until),
        node.end_agents_machine_runs(
            agents,
            wait_until,
            "remote-script-lost: the machine was removed",
        ),
    );
    for agent in scripts_unacked {
        if !unconfirmed.contains(&agent) {
            unconfirmed.push(agent);
        }
    }
    if unconfirmed.is_empty() {
        return Ok(());
    }
    Err(coded(
        true,
        crate::connect::MACHINE_UNREACHABLE,
        format!(
            "{name} did not acknowledge the stops of {} agent(s); try again when it is reachable, or revoke the credential on the machine.",
            unconfirmed.len()
        ),
        json!({
            "attempts": attempts,
            "unconfirmedStops": unconfirmed.iter().map(ToString::to_string).collect::<Vec<_>>(),
        }),
    ))
}

async fn refresh(feature: &RemoteFeature, svc: &Services, params: &Value) -> Result<Value> {
    let machine_id = required(params, "machineId")?.to_owned();
    if svc
        .store()
        .get_exposed_machine(&machine_id)
        .await?
        .is_none_or(|row| row.is_cloud())
    {
        return Err(not_found(&machine_id));
    }
    let node = feature.node(svc, &machine_id).await?;
    if let Err(error) = node.refresh_capabilities().await {
        // A connect failure is already `machine-unreachable` / `-revoked` /
        // `-update-required`; a link that bound and then failed (no report
        // in time, closed) is unreachable on that route too.
        return Err(match intent_transport::node_link::error_code(&error) {
            Some(code) => crate::connect::live_link_failure(
                &node.status().node_name,
                node.route().as_deref().unwrap_or("none"),
                code,
            ),
            None => error,
        });
    }
    let row = svc
        .store()
        .get_exposed_machine(&machine_id)
        .await?
        .ok_or_else(|| not_found(&machine_id))?;
    let runner = crate::order::local_runner_id(svc);
    Ok(json!({ "machine": exposed_machine_json(runner.as_deref(), &row, Some(node.view())) }))
}

#[cfg(test)]
mod capacity_tests {
    use super::*;
    use intent_core::ids::ExecutorCredentialId;
    use intent_core::node_link::{
        HomeStopRecord, HostResources, LeaseBinding, MachineCapabilities, MachineCapacity,
        ProviderCapability, ProviderStatus, WorkerStop, WorkerStopReply,
    };
    use intent_core::placement::AgentPlatform;
    use intent_core::{BoxFuture, HomeId};

    struct StubLink {
        connected: bool,
        live_agents: usize,
    }

    impl LinkView for StubLink {
        fn machine_id(&self) -> String {
            "node-1".into()
        }

        fn is_connected(&self) -> bool {
            self.connected
        }

        fn live_agents(&self) -> usize {
            self.live_agents
        }

        fn protocol(&self) -> u32 {
            15
        }

        fn current_binding(&self) -> Option<LeaseBinding> {
            None
        }

        fn lease_id(&self) -> String {
            "lease-1".into()
        }

        fn set_holds_homes(&self, _holds: bool) {}

        fn home_backed_up(&self, _home_id: &HomeId) {}

        fn send_home_stop<'a>(&'a self, _stop: &'a HomeStopRecord) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }

        fn resend_home_stops(&self) {}

        fn watch_backup_warning(&self, _home_id: &HomeId, _wait: BoxFuture<'static, ()>) {}

        fn worker_stop(
            &self,
            _stop: WorkerStop,
            _wait: std::time::Duration,
        ) -> BoxFuture<'_, intent_core::Result<WorkerStopReply>> {
            Box::pin(async { Err(intent_core::Error::Internal("unused".into())) })
        }
    }

    fn exposed_row(reported_running: u32) -> ExposedMachine {
        let platform = AgentPlatform::of("linux", "x86_64").unwrap();
        ExposedMachine {
            id: "node-1".into(),
            name: "Mac Studio".into(),
            platform: Some(platform),
            hosts: vec!["127.0.0.1".into()],
            port: 9999,
            tc_address: None,
            fingerprint: "AA:BB".into(),
            credential_id: ExecutorCredentialId::from("cred-1"),
            state: RemoteMachineState::Standby,
            capabilities: Some(MachineCapabilities {
                platform,
                intentd_version: "0.11.372".into(),
                homes: None,
                providers: vec![ProviderCapability {
                    id: "claude-code".into(),
                    visible: true,
                    status: ProviderStatus::SignedIn,
                    models: vec!["claude-sonnet-4-6".into()],
                    model_labels: std::collections::BTreeMap::new(),
                    model_effort_levels: std::collections::BTreeMap::new(),
                    models_stale: false,
                }],
                disabled_providers: vec![],
                capacity: MachineCapacity {
                    running_agents: reported_running,
                    reclaimable_agents: 0,
                    agent_cap: 8,
                    charged_memory_bytes: 0,
                    memory_budget_bytes: None,
                    host_memory_short: None,
                },
                resources: Some(HostResources {
                    cpu_percent: Some(10),
                    memory_used_bytes: 1024,
                    memory_total_bytes: 4096,
                    load_average_percent: Some(20),
                }),
                observed_at: "2026-12-08T00:00:00Z".into(),
            }),
            observed_at: Some("2026-12-08T00:00:00Z".into()),
            added_at: "2026-12-08T00:00:00Z".into(),
            last_connected_at: Some("2026-12-08T00:00:00Z".into()),
            node_protocol: Some(15),
            cloud: None,
        }
    }

    #[test]
    fn machine_json_and_models_overlay_attached_running_agents_when_connected() {
        let row = exposed_row(0);
        let live = StubLink {
            connected: true,
            live_agents: 3,
        };
        let listed = machine_json(&row, Some(&live));
        assert_eq!(listed["runningAgents"], json!(3));
        assert_eq!(
            listed["capabilities"]["capacity"]["runningAgents"],
            json!(3)
        );

        let models = machine_models_json(&row, Some(&live), None, None).unwrap();
        assert_eq!(models["runningAgents"], json!(3));
        assert_eq!(models["load"]["runningAgents"], json!(3));

        // When reported running agents exceed this backend's attached count (e.g.
        // other backends running agents on the machine), keep the higher count.
        let busier = exposed_row(5);
        let listed_busier = machine_json(&busier, Some(&live));
        assert_eq!(
            listed_busier["capabilities"]["capacity"]["runningAgents"],
            json!(5)
        );
        let models_busier = machine_models_json(&busier, Some(&live), None, None).unwrap();
        assert_eq!(models_busier["load"]["runningAgents"], json!(5));

        // When disconnected, do not mutate reported capacity.
        let offline = StubLink {
            connected: false,
            live_agents: 3,
        };
        let listed_offline = machine_json(&row, Some(&offline));
        assert_eq!(
            listed_offline["capabilities"]["capacity"]["runningAgents"],
            json!(0)
        );
    }
}
