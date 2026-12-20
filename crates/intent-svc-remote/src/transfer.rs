//! Copy-only machine transfer: `remoteMachines.transferExport` and
//! `remoteMachines.transferImport` (monorepo `docs/protocol/methods/nodes.md`
//! → "Machine transfer").

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use serde_json::{json, Map, Value};

use intent_core::machine_load::MachineStrategy;
use intent_core::machine_order::{MachineOrderKey, MachineRoleEntry};
use intent_core::machines::{
    CloudMachineSize, RemoteMachineState, CLOUD_PROVIDER_AGENT37, CLOUD_PROVIDER_E2B,
    CLOUD_PROVIDER_KINDS, CLOUD_PROVIDER_NOMAC, CLOUD_PROVIDER_NORTHFLANK, CLOUD_PROVIDER_VERCEL,
    MAX_CLOUD_MACHINE_ENTRIES, MAX_CLOUD_MACHINE_ID_BYTES,
};
use intent_core::node_link::{NodeInviteOutcome, NODE_INVITE_PROTOCOL};
use intent_core::{now_iso, Error, Result};
use intent_services::feature_api::Services;

use crate::cloud::config::{
    self, Agent37Settings, NorthflankSettings, ProviderConfig, ProviderState, VercelSettings,
    DEFAULT_TEMPLATE_PROJECT, MAX_ENTRY_NAME_BYTES,
};
use crate::RemoteFeature;

/// How long `transferExport` waits for a runner to answer `nodeInvite`.
const NODE_INVITE_WAIT: Duration = Duration::from_secs(15);

fn error_code_of(error: &Error) -> Option<&str> {
    match error {
        Error::RemoteMachine(failure) => failure.data.get("code").and_then(Value::as_str),
        Error::MachineUpdateRequired(_) => Some("machine-update-required"),
        _ => None,
    }
}

/// `remoteMachines.transferExport`: export this host's exposed runners
/// (minting single-use `intent://node` invites via `nodeProtocol 25` when
/// `includeInvites` is true), active cloud entries (with API keys when
/// `includeInvites` is true), runner order, and runner strategy. The local
/// runner is part of "This computer", not a runner to copy: it is left out.
pub(crate) async fn export(
    feature: &RemoteFeature,
    svc: &Services,
    params: &Value,
) -> Result<Value> {
    let target_backend_id = params
        .get("targetBackendId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let target_backend_name = params
        .get("targetBackendName")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let include_invites = params
        .get("includeInvites")
        .and_then(Value::as_bool)
        .unwrap_or(true);

    let source_backend_id = svc.store().daemon_id().await?;
    let source_backend_name = crate::methods::backend_name(svc).await;
    let invite_label = match target_backend_name {
        Some(target) => format!("Transferred from {source_backend_name} to {target}"),
        None => format!("Transferred from {source_backend_name}"),
    };

    let exposed = svc.store().list_exposed_machines().await?;
    let local_runner = feature.local_runner.paired();
    let mut runners = Vec::new();
    for row in exposed {
        if row.is_cloud() || local_runner.as_deref() == Some(row.id.as_str()) {
            continue;
        }
        let mut entry = Map::new();
        entry.insert("id".into(), json!(row.id));
        entry.insert("name".into(), json!(row.name));
        entry.insert("fingerprint".into(), json!(row.fingerprint));
        entry.insert("hosts".into(), json!(row.hosts));
        entry.insert("port".into(), json!(row.port));
        if let Some(tc) = &row.tc_address {
            entry.insert("tcAddress".into(), json!(tc));
        }
        if let Some(proto) = row.node_protocol {
            entry.insert("nodeProtocol".into(), json!(proto));
        }

        if target_backend_id == Some(row.id.as_str()) {
            entry.insert("status".into(), json!("skipped-self"));
            runners.push(Value::Object(entry));
            continue;
        }
        if !include_invites {
            entry.insert("status".into(), json!("preview"));
            runners.push(Value::Object(entry));
            continue;
        }
        if row.state == RemoteMachineState::Revoked {
            entry.insert("status".into(), json!("revoked"));
            entry.insert(
                "error".into(),
                json!("This runner revoked access for the source host."),
            );
            runners.push(Value::Object(entry));
            continue;
        }

        let node = match feature.node(svc, &row.id).await {
            Ok(node) => node,
            Err(error) => {
                entry.insert("status".into(), json!("unreachable"));
                entry.insert("error".into(), json!(error.to_string()));
                runners.push(Value::Object(entry));
                continue;
            }
        };
        if let Err(error) = node.connect().await {
            let status = match error_code_of(&error) {
                Some("machine-revoked") => "revoked",
                Some("machine-update-required") => "update-required",
                _ => "unreachable",
            };
            entry.insert("status".into(), json!(status));
            entry.insert("error".into(), json!(error.to_string()));
            runners.push(Value::Object(entry));
            continue;
        }
        let negotiated = node.protocol();
        entry.insert("nodeProtocol".into(), json!(negotiated));
        if negotiated < NODE_INVITE_PROTOCOL {
            entry.insert("status".into(), json!("update-required"));
            entry.insert(
                "error".into(),
                json!(format!(
                    "Update Intent on {} to transfer this runner without an owner connection.",
                    row.name
                )),
            );
            runners.push(Value::Object(entry));
            continue;
        }
        match node
            .node_invite(Some(invite_label.clone()), NODE_INVITE_WAIT)
            .await
        {
            Ok(reply) if reply.outcome == NodeInviteOutcome::Created => {
                if let Some(uri) = reply.uri {
                    entry.insert("status".into(), json!("ready"));
                    entry.insert("inviteUri".into(), json!(uri.expose()));
                } else {
                    entry.insert("status".into(), json!("failed"));
                    entry.insert("error".into(), json!("Runner returned no invite URI."));
                }
            }
            Ok(reply) => {
                entry.insert("status".into(), json!("failed"));
                entry.insert(
                    "error".into(),
                    json!(reply
                        .error
                        .unwrap_or_else(|| "Runner refused to create a transfer invite.".into())),
                );
            }
            Err(error) => {
                entry.insert("status".into(), json!("unreachable"));
                entry.insert("error".into(), json!(error.to_string()));
            }
        }
        runners.push(Value::Object(entry));
    }

    config::migrate(svc).await?;
    let active_cloud = config::load_all(svc).await?;
    let mut cloud_entries = Vec::with_capacity(active_cloud.len());
    for (id, cfg) in active_cloud {
        let mut entry = Map::new();
        entry.insert("id".into(), json!(id));
        entry.insert("provider".into(), json!(cfg.provider));
        entry.insert("name".into(), json!(cfg.name));
        entry.insert("templateProject".into(), json!(cfg.template_project));
        entry.insert("size".into(), json!(cfg.size));
        entry.insert("idlePauseMinutes".into(), json!(cfg.idle_pause_minutes));
        entry.insert("pausedDeleteDays".into(), json!(cfg.paused_delete_days));
        if let Some(nf) = &cfg.northflank {
            entry.insert("northflank".into(), json!(nf));
        }
        if let Some(a37) = &cfg.agent37 {
            entry.insert("agent37".into(), json!(a37));
        }
        if let Some(vc) = &cfg.vercel {
            entry.insert("vercel".into(), json!(vc));
        }
        if include_invites {
            if let Some(key) = config::saved_key(svc, &id).await? {
                entry.insert("apiKey".into(), json!(key.expose()));
            }
        }
        cloud_entries.push(Value::Object(entry));
    }

    let current = crate::order::current(svc).await?;
    let order: Vec<MachineOrderKey> = current.iter().map(|row| row.key.clone()).collect();
    let roles: Vec<MachineRoleEntry> = current
        .iter()
        .map(|row| MachineRoleEntry {
            row: row.key.clone(),
            role: row.role,
        })
        .collect();
    let strategy = crate::order::strategy(svc).await?;

    Ok(json!({
        "sourceBackendId": source_backend_id,
        "sourceBackendName": source_backend_name,
        "runners": runners,
        "cloudEntries": cloud_entries,
        "order": order,
        "strategy": strategy,
        "roles": roles,
    }))
}

/// `remoteMachines.transferImport`: import runners (claiming single-use invites),
/// cloud entries, runner order/strategy, and optionally saved hosts.
pub(crate) async fn import(
    feature: &RemoteFeature,
    svc: &Services,
    params: &Value,
) -> Result<Value> {
    let own_id = svc.store().daemon_id().await?;
    let existing_runners: HashMap<String, RemoteMachineState> = svc
        .store()
        .list_exposed_machines()
        .await?
        .into_iter()
        .filter(|row| !row.is_cloud())
        .map(|row| (row.id, row.state))
        .collect();

    let mut runner_results = Vec::new();
    if let Some(raw_runners) = params.get("runners").and_then(Value::as_array) {
        let mut seen_ids = HashSet::new();
        for raw in raw_runners {
            let id = raw
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default()
                .to_owned();
            let name = raw
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Runner")
                .to_owned();
            if !id.is_empty() && !seen_ids.insert(id.clone()) {
                continue;
            }
            if !id.is_empty() && id == own_id {
                runner_results.push(json!({
                    "id": id,
                    "name": name,
                    "status": "skipped-self",
                }));
                continue;
            }
            if let Some(state) = existing_runners.get(&id) {
                if *state != RemoteMachineState::Revoked {
                    runner_results.push(json!({
                        "id": id,
                        "name": name,
                        "status": "already-present",
                    }));
                    continue;
                }
            }
            let Some(invite_uri) = raw
                .get("inviteUri")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            else {
                runner_results.push(json!({
                    "id": id,
                    "name": name,
                    "status": "failed",
                    "code": "missing-invite",
                    "error": "Missing node invite URI.",
                }));
                continue;
            };
            match crate::claim::claim(feature, svc, &json!({ "uri": invite_uri })).await {
                Ok(_) => {
                    runner_results.push(json!({
                        "id": id,
                        "name": name,
                        "status": "copied",
                    }));
                }
                Err(error) => {
                    let mut item = Map::new();
                    item.insert("id".into(), json!(id));
                    item.insert("name".into(), json!(name));
                    item.insert("status".into(), json!("failed"));
                    if let Some(code) = error_code_of(&error) {
                        item.insert("code".into(), json!(code));
                    }
                    item.insert("error".into(), json!(error.to_string()));
                    runner_results.push(Value::Object(item));
                }
            }
        }
    }

    config::migrate(svc).await?;
    let mut active_cloud = config::load_all(svc).await?;
    let mut cloud_id_map: HashMap<String, String> = HashMap::new();
    let mut cloud_results = Vec::new();
    if let Some(raw_cloud) = params.get("cloudEntries").and_then(Value::as_array) {
        for raw in raw_cloud {
            let source_id = raw
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default()
                .to_owned();
            let provider = raw
                .get("provider")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default()
                .to_owned();
            let name = raw
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default()
                .to_owned();
            if !CLOUD_PROVIDER_KINDS.contains(&provider.as_str()) {
                cloud_results.push(json!({
                    "id": source_id,
                    "name": name,
                    "provider": provider,
                    "status": "failed",
                    "code": "invalid-provider",
                    "error": "Unsupported cloud machine provider.",
                }));
                continue;
            }
            if name.is_empty() || name.len() > MAX_ENTRY_NAME_BYTES {
                cloud_results.push(json!({
                    "id": source_id,
                    "name": name,
                    "provider": provider,
                    "status": "failed",
                    "code": "invalid-name",
                    "error": "Cloud machine entry name is invalid.",
                }));
                continue;
            }

            if let Some((existing_id, _)) = active_cloud.iter().find(|(id, cfg)| {
                (!source_id.is_empty() && id == &source_id)
                    || (cfg.provider == provider && cfg.name.trim().eq_ignore_ascii_case(&name))
            }) {
                let target_id = existing_id.clone();
                if !source_id.is_empty() {
                    cloud_id_map.insert(source_id.clone(), target_id.clone());
                }
                cloud_results.push(json!({
                    "id": source_id,
                    "targetId": target_id,
                    "name": name,
                    "provider": provider,
                    "status": "already-present",
                }));
                continue;
            }

            if active_cloud.len() >= MAX_CLOUD_MACHINE_ENTRIES {
                cloud_results.push(json!({
                    "id": source_id,
                    "name": name,
                    "provider": provider,
                    "status": "failed",
                    "code": "cloud-entry-limit",
                    "error": format!("Cloud machine limit ({MAX_CLOUD_MACHINE_ENTRIES}) reached on target."),
                }));
                continue;
            }

            let Some(api_key) = raw
                .get("apiKey")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            else {
                cloud_results.push(json!({
                    "id": source_id,
                    "name": name,
                    "provider": provider,
                    "status": "failed",
                    "code": "missing-api-key",
                    "error": "Cloud entry has no API key to transfer.",
                }));
                continue;
            };

            let size = raw
                .get("size")
                .and_then(|v| serde_json::from_value::<CloudMachineSize>(v.clone()).ok())
                .unwrap_or(match provider.as_str() {
                    CLOUD_PROVIDER_NORTHFLANK | CLOUD_PROVIDER_AGENT37 | CLOUD_PROVIDER_VERCEL => {
                        CloudMachineSize::S2x4
                    }
                    CLOUD_PROVIDER_NOMAC => CloudMachineSize::S6x10,
                    _ => CloudMachineSize::S4x8,
                });
            let idle_pause_minutes = raw
                .get("idlePauseMinutes")
                .and_then(Value::as_u64)
                .and_then(|n| u32::try_from(n).ok())
                .unwrap_or(15);
            let paused_delete_days = raw
                .get("pausedDeleteDays")
                .and_then(Value::as_u64)
                .and_then(|n| u32::try_from(n).ok())
                .unwrap_or(7);
            let template_project = raw
                .get("templateProject")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(DEFAULT_TEMPLATE_PROJECT)
                .to_owned();

            let northflank = if provider == CLOUD_PROVIDER_NORTHFLANK {
                let Some(nf) = raw
                    .get("northflank")
                    .and_then(|v| serde_json::from_value::<NorthflankSettings>(v.clone()).ok())
                else {
                    cloud_results.push(json!({
                        "id": source_id,
                        "name": name,
                        "provider": provider,
                        "status": "failed",
                        "code": "invalid-config",
                        "error": "Missing Northflank settings.",
                    }));
                    continue;
                };
                Some(nf)
            } else {
                None
            };
            let agent37 = if provider == CLOUD_PROVIDER_AGENT37 {
                Some(
                    raw.get("agent37")
                        .and_then(|v| serde_json::from_value::<Agent37Settings>(v.clone()).ok())
                        .unwrap_or_default(),
                )
            } else {
                None
            };
            let vercel = if provider == CLOUD_PROVIDER_VERCEL {
                let Some(vc) = raw
                    .get("vercel")
                    .and_then(|v| serde_json::from_value::<VercelSettings>(v.clone()).ok())
                else {
                    cloud_results.push(json!({
                        "id": source_id,
                        "name": name,
                        "provider": provider,
                        "status": "failed",
                        "code": "invalid-config",
                        "error": "Missing Vercel settings.",
                    }));
                    continue;
                };
                Some(vc)
            } else {
                None
            };

            let target_id = if !source_id.is_empty()
                && source_id.len() <= MAX_CLOUD_MACHINE_ID_BYTES
                && !active_cloud.iter().any(|(id, _)| id == &source_id)
                && !config::is_retired(svc, &source_id).await?
            {
                source_id.clone()
            } else {
                config::new_cloud_machine_id(svc, &provider).await?
            };

            let cfg = ProviderConfig {
                provider: provider.clone(),
                northflank,
                agent37,
                vercel,
                name: name.clone(),
                retired_from: None,
                migrated: true,
                template_project: if provider == CLOUD_PROVIDER_E2B {
                    template_project
                } else {
                    String::new()
                },
                size,
                idle_pause_minutes,
                paused_delete_days,
                configured_at: now_iso(),
                checked_at: None,
                state: ProviderState::Ready,
                sizes: Vec::new(),
                sizes_checked_at: None,
                sizes_version: None,
                sizes_verified: false,
            };

            svc.store_cloud_machine_key(&target_id, api_key).await?;
            config::save(svc, &target_id, &cfg).await?;
            svc.publish_cloud_machine_changed(json!({ "provider": cfg.to_json(&target_id) }), None)
                .await;

            active_cloud.push((target_id.clone(), cfg));
            if !source_id.is_empty() {
                cloud_id_map.insert(source_id.clone(), target_id.clone());
            }
            cloud_results.push(json!({
                "id": source_id,
                "targetId": target_id,
                "name": name,
                "provider": provider,
                "status": "copied",
            }));
        }
    }

    let incoming_order: Option<Vec<MachineOrderKey>> = params
        .get("order")
        .filter(|v| v.is_array())
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    let incoming_strategy: Option<MachineStrategy> = params
        .get("strategy")
        .filter(|v| v.is_string())
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    let incoming_roles: Option<Vec<MachineRoleEntry>> = params
        .get("roles")
        .filter(|v| v.is_array())
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    let (order_applied, strategy_applied, roles_applied) = crate::order::apply_transfer_order(
        svc,
        incoming_order.as_deref(),
        incoming_strategy,
        incoming_roles.as_deref(),
        &cloud_id_map,
    )
    .await?;

    let mut result = json!({
        "runners": runner_results,
        "cloudEntries": cloud_results,
        "orderApplied": order_applied,
        "strategyApplied": strategy_applied,
        "rolesApplied": roles_applied,
    });

    if let Some(saved_hosts) = params.get("savedHosts").filter(|v| v.is_array()) {
        let upsert_result = svc
            .saved_hosts_upsert_inner(json!({
                "hosts": saved_hosts,
                "mode": "import",
            }))
            .await?;
        result["savedHosts"] = json!({
            "items": upsert_result.get("items").cloned().unwrap_or_else(|| json!([])),
        });
    }

    Ok(result)
}
