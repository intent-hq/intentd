//! Draining a workspace's remote agents before its standalone (`cow` /
//! `direct`) folder is purged (`workspace.retire`, PROTOCOL §5.1 "Retired
//! workspaces"): the folder IS the workspace's repository, where each
//! machine pushes the agent's work refs, so every remote agent gets a
//! `workspace-retired` final stop and the purge waits, within the machine
//! removal budget, for the machines' acknowledgements (sent after the last
//! push). What is still pending afterwards is reported as a hold.

use std::collections::HashMap;

use intent_core::remote_launch::{FinalStopReason, RemoteDrain, RemoteDrainHold};
use intent_core::{AgentId, Error, Result, WorkspaceId};
use intent_services::feature_api::Services;

use crate::{Node, RemoteFeature};

/// A machine as the drain sees it.
#[derive(Clone)]
enum Machine {
    Live(Node),
    /// Removed (`remoteMachines.remove`): its credential and leases are
    /// gone, so nothing it holds can push here any more.
    Gone,
    /// Unknown for now (links closed, node mode, a missing token): it may
    /// still push, so its agents hold the purge.
    Unavailable,
}

/// The machines the drain has looked up, each once.
struct Machines<'a> {
    feature: &'a RemoteFeature,
    svc: &'a Services,
    seen: HashMap<String, Machine>,
}

impl Machines<'_> {
    async fn get(&mut self, id: &str) -> Machine {
        if let Some(machine) = self.seen.get(id) {
            return machine.clone();
        }
        let machine = match self.feature.node(self.svc, id).await {
            Ok(node) => Machine::Live(node),
            Err(Error::NotFound(_)) => Machine::Gone,
            Err(error) => {
                tracing::warn!(machine = %id, %error, "purge: a remote agent's machine is unavailable");
                Machine::Unavailable
            }
        };
        self.seen.insert(id.to_owned(), machine.clone());
        machine
    }
}

/// See the module docs. Only agents and final stops on a machine's current
/// lease count: a removed machine, or an ended lease, can no longer push.
/// A final stop recorded earlier (a deleted agent's) is waited for too.
pub(crate) async fn drain(
    feature: &RemoteFeature,
    svc: &Services,
    workspace_id: &WorkspaceId,
    agent_ids: &[AgentId],
) -> Result<RemoteDrain> {
    let mut lookup = Machines {
        feature,
        svc,
        seen: HashMap::new(),
    };
    let mut waits: HashMap<String, (Node, Vec<AgentId>)> = HashMap::new();
    let mut unavailable: Vec<(AgentId, String)> = Vec::new();
    let mut stopped = Vec::new();
    for record in svc.store().get_remote_agents(agent_ids).await? {
        let node = match lookup.get(&record.node_id).await {
            Machine::Live(node) => node,
            Machine::Gone => continue,
            Machine::Unavailable => {
                unavailable.push((record.agent_id, record.node_id));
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
        waits
            .entry(record.node_id)
            .or_insert_with(|| (node, Vec::new()))
            .1
            .push(record.agent_id);
    }
    for stop in svc.store().list_workspace_final_stops(workspace_id).await? {
        let Machine::Live(node) = lookup.get(&stop.machine_id).await else {
            continue;
        };
        if node.status().lease_id != stop.lease_id {
            continue;
        }
        let agents = &mut waits
            .entry(stop.machine_id)
            .or_insert_with(|| (node, Vec::new()))
            .1;
        if !agents.contains(&stop.agent_id) {
            agents.push(stop.agent_id);
        }
    }

    let connect_budget = feature.tuning().remove_timeout;
    let mut pending = tokio::task::JoinSet::new();
    let mut task_machines: HashMap<tokio::task::Id, String> = HashMap::new();
    for (machine_id, (node, agents)) in &waits {
        let (machine_id, node, agents) = (machine_id.clone(), node.clone(), agents.clone());
        let task_machine = machine_id.clone();
        // caller-binding: allow — waits on one machine's stop acks; touches no capability gate
        let task = pending.spawn(async move {
            let started = tokio::time::Instant::now();
            let connected = matches!(
                tokio::time::timeout_at(started + connect_budget, node.connect()).await,
                Ok(Ok(()))
            );
            // An unreachable machine cannot ack now; its stops stay queued.
            let unconfirmed = if connected {
                node.wait_stops(&agents, started + node.remove_budget())
                    .await
            } else {
                agents
            };
            (machine_id, unconfirmed)
        });
        task_machines.insert(task.id(), task_machine);
    }
    // Unacknowledged stops hold the purge even without a durable record: a
    // final stop whose record could not be written is queued in memory only.
    let mut unconfirmed: Vec<(AgentId, String)> = Vec::new();
    while let Some(joined) = pending.join_next_with_id().await {
        let (machine_id, agents) = match joined {
            Ok((_, done)) => done,
            // A wait that failed confirmed nothing: all its agents hold.
            Err(error) => {
                let Some(machine_id) = task_machines.get(&error.id()) else {
                    continue;
                };
                let agents = waits
                    .get(machine_id)
                    .map(|(_, a)| a.clone())
                    .unwrap_or_default();
                (machine_id.clone(), agents)
            }
        };
        unconfirmed.extend(agents.into_iter().map(|a| (a, machine_id.clone())));
    }

    let mut holds = Vec::new();
    for (agent_id, machine_id) in unavailable {
        holds.push(RemoteDrainHold {
            agent_id,
            machine_name: machine_name(svc, &machine_id).await,
            machine_id,
            online: false,
        });
    }
    for (agent_id, machine_id) in unconfirmed {
        let status = waits.get(&machine_id).map(|(node, _)| node.status());
        let name = status
            .as_ref()
            .map(|s| s.node_name.clone())
            .filter(|n| !n.is_empty());
        holds.push(RemoteDrainHold {
            agent_id,
            machine_name: match name {
                Some(name) => name,
                None => machine_name(svc, &machine_id).await,
            },
            online: status.is_some_and(|s| s.connected),
            machine_id,
        });
    }
    for stop in svc.store().list_workspace_final_stops(workspace_id).await? {
        if holds.iter().any(|hold| hold.agent_id == stop.agent_id) {
            continue;
        }
        let (name, online) = match lookup.get(&stop.machine_id).await {
            Machine::Gone => continue,
            Machine::Live(node) => {
                let status = node.status();
                if status.lease_id != stop.lease_id {
                    continue;
                }
                (
                    Some(status.node_name).filter(|n| !n.is_empty()),
                    status.connected,
                )
            }
            Machine::Unavailable => (None, false),
        };
        holds.push(RemoteDrainHold {
            agent_id: stop.agent_id,
            machine_name: match name {
                Some(name) => name,
                None => machine_name(svc, &stop.machine_id).await,
            },
            online,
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
