//! Draining a workspace's remote agents before its standalone (`cow` /
//! `direct`) folder is purged (`workspace.retire`, PROTOCOL §5.1 "Retired
//! workspaces"): the folder IS the workspace's repository, where each
//! machine pushes the agent's work refs, so every remote agent gets a
//! `workspace-retired` final stop and the purge waits, within the machine
//! removal budget, for the machines' acknowledgements (sent after the last
//! push). What is still pending afterwards is reported as a hold.

use std::collections::HashMap;

use intent_core::remote_launch::{FinalStopReason, RemoteDrain, RemoteDrainHold};
use intent_core::{AgentId, Result, WorkspaceId};
use intent_services::feature_api::Services;

use crate::{Node, RemoteFeature};

/// See the module docs. Agents placed under an ended lease are skipped:
/// their machine can no longer push for them. A final stop recorded earlier
/// (a deleted agent's) is waited for too.
pub(crate) async fn drain(
    feature: &RemoteFeature,
    svc: &Services,
    workspace_id: &WorkspaceId,
    agent_ids: &[AgentId],
) -> Result<RemoteDrain> {
    let mut machines: HashMap<String, (Node, Vec<AgentId>)> = HashMap::new();
    let mut unresolved: Vec<RemoteDrainHold> = Vec::new();
    let mut stopped = Vec::new();
    for record in svc.store().get_remote_agents(agent_ids).await? {
        let node = match feature.node(svc, &record.node_id).await {
            Ok(node) => node,
            Err(error) => {
                tracing::warn!(agent = %record.agent_id, machine = %record.node_id, %error, "purge: the remote agent's machine is unavailable; no final stop");
                unresolved.push(RemoteDrainHold {
                    agent_id: record.agent_id,
                    machine_name: machine_name(svc, &record.node_id).await,
                    machine_id: record.node_id,
                    online: false,
                });
                continue;
            }
        };
        if node.status().lease_id != record.lease_id {
            continue;
        }
        crate::launch::final_stop_placed(
            svc,
            &node,
            &record.agent_id,
            &record.node_id,
            FinalStopReason::WorkspaceRetired,
        )
        .await;
        stopped.push(record.agent_id.clone());
        machines
            .entry(record.node_id)
            .or_insert_with(|| (node, Vec::new()))
            .1
            .push(record.agent_id);
    }
    for stop in svc.store().list_workspace_final_stops(workspace_id).await? {
        if let Some((_, agents)) = machines.get_mut(&stop.machine_id) {
            if !agents.contains(&stop.agent_id) {
                agents.push(stop.agent_id);
            }
            continue;
        }
        if let Ok(node) = feature.node(svc, &stop.machine_id).await {
            if node.status().lease_id == stop.lease_id {
                machines.insert(stop.machine_id, (node, vec![stop.agent_id]));
            }
        }
    }

    let connect_budget = feature.tuning().remove_timeout;
    let mut waits = tokio::task::JoinSet::new();
    for (node, agents) in machines.values() {
        let (node, agents) = (node.clone(), agents.clone());
        // caller-binding: allow — waits on one machine's stop acks; touches no capability gate
        waits.spawn(async move {
            let started = tokio::time::Instant::now();
            let connected = matches!(
                tokio::time::timeout_at(started + connect_budget, node.connect()).await,
                Ok(Ok(()))
            );
            // An unreachable machine cannot ack now; its stops stay queued.
            if connected {
                node.wait_stops(&agents, started + node.remove_budget())
                    .await;
            }
        });
    }
    while waits.join_next().await.is_some() {}

    let mut holds = unresolved;
    for stop in svc.store().list_workspace_final_stops(workspace_id).await? {
        let status = machines
            .get(&stop.machine_id)
            .map(|(node, _)| node.status());
        let named = status
            .as_ref()
            .map(|s| s.node_name.clone())
            .filter(|name| !name.is_empty());
        holds.push(RemoteDrainHold {
            agent_id: stop.agent_id,
            machine_name: match named {
                Some(name) => name,
                None => machine_name(svc, &stop.machine_id).await,
            },
            online: status.is_some_and(|s| s.connected),
            machine_id: stop.machine_id,
        });
    }
    Ok(RemoteDrain { stopped, holds })
}

/// The name the user gave machine `id`, or the id when it has none here.
async fn machine_name(svc: &Services, id: &str) -> String {
    match svc.store().get_exposed_machine(id).await {
        Ok(Some(machine)) if !machine.name.is_empty() => machine.name,
        _ => id.to_owned(),
    }
}
