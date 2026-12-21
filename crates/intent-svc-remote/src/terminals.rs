//! Terminals on a workspace home, domain side: find the workspace's home
//! and its linked machine, then start the terminal on its link
//! ([`crate::link::terminals`]).

use std::sync::Arc;

use intent_core::node_link::{HOMES_PROTOCOL, PTY_TARGETS_PROTOCOL};
use intent_core::terminal_targets::{
    TerminalTarget, TerminalTargetKind, TerminalTargetReason, TerminalTargetRequest,
    TERMINAL_TARGET_UNKNOWN,
};
use intent_core::{Error, Result, WorkspaceId};
use intent_node_connections::link::terminals::TerminalPlace;
use intent_pty::home::{HomeExec, HomeExecOpen, HomeTerminalOpen};
use intent_pty::{PtyHost, PtyId};
use intent_services::Services;

pub(crate) use crate::link::terminals::{home_moving, home_starting, home_unavailable};
use crate::RemoteServicesExt as _;

/// `home-unavailable` while `home` is detached: nothing waits on a dial to
/// a machine whose link has been down for the link-loss grace, but its
/// connector is asked to dial again.
pub(crate) fn ensure_attached(svc: &Services, home: &intent_core::WorkspaceHome) -> Result<()> {
    if home.state == intent_core::HomeState::Moving {
        return Err(home_moving(home));
    }
    if home.state == intent_core::HomeState::Detached {
        crate::home_state::redial(svc, home);
        return Err(home_unavailable(
            home,
            "its machine's link has been down for the link-loss grace",
        ));
    }
    Ok(())
}

/// Dial `workspace_id`'s home machine ahead of a terminal start, outside
/// the workspace's archive fence; nothing when it has no home on one.
///
/// # Errors
///
/// `home-unavailable` when the home's machine cannot be reached.
pub(crate) async fn connect_home(svc: &Services, workspace_id: &WorkspaceId) -> Result<()> {
    if !svc.workspace_homes() {
        return Ok(());
    }
    let Some(home) = svc.store().get_workspace_home(workspace_id).await? else {
        return Ok(());
    };
    let home = crate::cloud::home::ready(svc, workspace_id, home).await?;
    ensure_attached(svc, &home)?;
    let Some(node_id) = home.node_id.clone() else {
        return Ok(());
    };
    let feature = svc
        .remote_feature()
        .ok_or_else(|| home_unavailable(&home, "no remote machine feature"))?;
    let node = match feature.node(svc, &node_id).await {
        Ok(node) => node,
        Err(error) => {
            return Err(crate::cloud::home::unreachable(svc, workspace_id, &home, &error).await)
        }
    };
    match node.connect().await {
        Ok(()) => Ok(()),
        Err(error) => Err(crate::cloud::home::unreachable(svc, workspace_id, &home, &error).await),
    }
}

/// The connected machine of `workspace_id`'s home, speaking nodeProtocol
/// 19; `None` when the workspace has no home on a machine.
/// The workspace's home and its connected machine, with the use of the
/// machine the caller holds while it opens its terminal
/// ([`MachineLink::begin_use`]).
///
/// [`MachineLink::begin_use`]: intent_node_connections::MachineLink::begin_use
async fn linked_home(
    svc: &Services,
    workspace_id: &WorkspaceId,
) -> Result<
    Option<(
        intent_core::WorkspaceHome,
        crate::Node,
        intent_node_connections::UseGuard,
    )>,
> {
    if !svc.workspace_homes() {
        return Ok(None);
    }
    let Some(home) = svc.store().get_workspace_home(workspace_id).await? else {
        return Ok(None);
    };
    let home = crate::cloud::home::ready(svc, workspace_id, home).await?;
    ensure_attached(svc, &home)?;
    let Some(node_id) = home.node_id.clone() else {
        return Ok(None);
    };
    let feature = svc
        .remote_feature()
        .ok_or_else(|| home_unavailable(&home, "no remote machine feature"))?;
    let node = match feature.node(svc, &node_id).await {
        Ok(node) => node,
        Err(error) => {
            return Err(crate::cloud::home::unreachable(svc, workspace_id, &home, &error).await)
        }
    };
    let gate = node.begin_use().await;
    if let Err(error) = node.connect().await {
        return Err(crate::cloud::home::unreachable(svc, workspace_id, &home, &error).await);
    }
    if node.protocol() < HOMES_PROTOCOL {
        return Err(home_unavailable(
            &home,
            "its machine needs an intentd update for workspace homes",
        ));
    }
    Ok(Some((home, node, gate)))
}

/// Start a terminal (or, in `exec` mode, a command) on `workspace_id`'s
/// home as a remote PTY in `pty`. `None` when the workspace has no home on
/// a machine, so the caller runs it here.
///
/// # Errors
///
/// `home-unavailable` when the home's machine cannot be reached or does
/// not speak nodeProtocol 19.
pub(crate) async fn open(
    svc: &Services,
    workspace_id: &WorkspaceId,
    pty: &Arc<PtyHost>,
    open: HomeTerminalOpen,
) -> Result<Option<PtyId>> {
    let Some((home, node, _use)) = linked_home(svc, workspace_id).await? else {
        return Ok(None);
    };
    node.open_home_terminal(&home, workspace_id, pty, open)
        .map(Some)
}

/// Start a `host.execStream` process on `workspace_id`'s home: an
/// exec-mode `ptyOpen` whose output arrives by stream, then its end.
/// `None` when the workspace has no home on a machine.
///
/// # Errors
///
/// `home-unavailable` when the home's machine cannot be reached or does
/// not speak nodeProtocol 19.
pub(crate) async fn open_exec(
    svc: &Services,
    workspace_id: &WorkspaceId,
    open: HomeExecOpen,
) -> Result<Option<HomeExec>> {
    let Some((home, node, _use)) = linked_home(svc, workspace_id).await? else {
        return Ok(None);
    };
    Ok(Some(node.open_home_exec(&home, workspace_id, open)))
}

/// The node to open a terminal on, held for the open.
struct TargetNode {
    node: crate::Node,
    name: String,
    _use: intent_node_connections::UseGuard,
}

/// Connect exposed machine `node_id` for a terminal (nodes.md "Terminal
/// targets"): `terminal-target-unknown` when no such machine,
/// `terminal-target-unavailable` when it cannot be reached and
/// `machine-update-required` below nodeProtocol 29.
async fn target_node(svc: &Services, node_id: &str) -> Result<TargetNode> {
    use crate::link::terminals::target_unavailable;
    let row = svc
        .store()
        .list_exposed_machines()
        .await?
        .into_iter()
        .find(|row| row.id == node_id)
        .ok_or_else(|| target_unknown(&format!("No machine has id {node_id}.")))?;
    let feature = svc
        .remote_feature()
        .ok_or_else(|| target_unavailable(&row.name, "offline", "no remote machine feature"))?;
    let node = feature
        .node(svc, node_id)
        .await
        .map_err(|error| target_unavailable(&row.name, "offline", &error.to_string()))?;
    let gate = node.begin_use().await;
    node.connect()
        .await
        .map_err(|error| target_unavailable(&row.name, "offline", &error.to_string()))?;
    if node.protocol() < PTY_TARGETS_PROTOCOL {
        return Err(Error::MachineUpdateRequired(Box::new(
            intent_core::machines::MachineUpdateRequired {
                machine_name: row.name.clone(),
                machine_version: node.status().intentd_version.unwrap_or_default(),
                backend_version: env!("CARGO_PKG_VERSION").to_owned(),
                update: intent_core::machines::UpdateSide::Machine,
                hint: Some("Terminals on this machine need it on a newer Intent.".to_owned()),
                reason: None,
            },
        )));
    }
    Ok(TargetNode {
        node,
        name: row.name,
        _use: gate,
    })
}

fn target_unknown(message: &str) -> Error {
    Error::remote_machine(
        false,
        message.to_owned(),
        serde_json::json!({ "code": TERMINAL_TARGET_UNKNOWN }),
    )
}

/// Where a terminal target resolves to.
enum Resolved {
    /// The workspace home, opened as [`open`] does.
    Home,
    /// Another machine's home directory, or a remote agent's checkout.
    Off {
        node_id: String,
        agent: Option<(intent_core::AgentId, String)>,
    },
}

/// Resolve `target` for `workspace_id`. A machine other than the home's
/// needs a caller with host execution: its shell is not the workspace's.
async fn resolve(
    svc: &Services,
    workspace_id: &WorkspaceId,
    target: &TerminalTargetRequest,
) -> Result<Resolved> {
    let home_node = svc
        .store()
        .get_workspace_home(workspace_id)
        .await?
        .and_then(|home| home.node_id);
    match target {
        TerminalTargetRequest::Home => Ok(Resolved::Home),
        TerminalTargetRequest::Machine { node_id } => {
            if home_node.as_deref() == Some(node_id.as_str()) {
                return Ok(Resolved::Home);
            }
            svc.require_host_execution("terminal.create on another machine")
                .await?;
            Ok(Resolved::Off {
                node_id: node_id.clone(),
                agent: None,
            })
        }
        TerminalTargetRequest::Agent { remote_agent_id } => {
            let agent_id = intent_core::AgentId::from(remote_agent_id.as_str());
            let record = svc
                .store()
                .get_remote_agent(&agent_id)
                .await?
                .filter(|record| &record.workspace_id == workspace_id)
                .ok_or_else(|| {
                    target_unknown(&format!(
                        "No remote agent {remote_agent_id} in this workspace."
                    ))
                })?;
            let session = svc.store().get_agent_session_summary(&agent_id).await?;
            if session.retired_at.is_some()
                || matches!(
                    session.status,
                    intent_core::AgentStatus::Deleted | intent_core::AgentStatus::Completed
                )
            {
                return Err(crate::link::terminals::target_unavailable(
                    &session.name,
                    "agent-stopped",
                    "the agent's checkout is gone",
                ));
            }
            Ok(Resolved::Off {
                node_id: record.node_id,
                agent: Some((agent_id, session.name.clone())),
            })
        }
    }
}

/// Dial `target`'s machine ahead of [`open_target`], so the archive fence
/// it runs under never waits on a dial; the home as [`connect_home`].
///
/// # Errors
///
/// As [`open_target`].
pub(crate) async fn connect_target(
    svc: &Services,
    workspace_id: &WorkspaceId,
    target: &TerminalTargetRequest,
) -> Result<()> {
    match resolve(svc, workspace_id, target).await? {
        Resolved::Home => connect_home(svc, workspace_id).await,
        Resolved::Off { node_id, .. } => target_node(svc, &node_id).await.map(drop),
    }
}

/// Start a terminal on `target` for `workspace_id` (nodes.md "Terminal
/// targets"). The home, or a machine that is the home, opens on the home as
/// [`open`] does, with no row `target`. `None` when the target is the home
/// and the workspace has no home on a machine.
///
/// # Errors
///
/// `terminal-target-unknown`, `terminal-target-unavailable`,
/// `machine-update-required`, `Forbidden` for another machine without host
/// execution, and the home's errors.
pub(crate) async fn open_target(
    svc: &Services,
    workspace_id: &WorkspaceId,
    target: &TerminalTargetRequest,
    pty: &Arc<PtyHost>,
    terminal: HomeTerminalOpen,
) -> Result<Option<PtyId>> {
    let (node_id, place_of) = match resolve(svc, workspace_id, target).await? {
        Resolved::Home => return open(svc, workspace_id, pty, terminal).await,
        Resolved::Off { node_id, agent } => (node_id, agent),
    };
    let target_node = target_node(svc, &node_id).await?;
    let (place, row) = match place_of {
        Some((agent_id, agent_name)) => (
            TerminalPlace::Agent {
                agent_id: agent_id.clone(),
                name: target_node.name.clone(),
            },
            TerminalTarget {
                kind: TerminalTargetKind::Agent,
                node_id: Some(node_id.clone()),
                remote_agent_id: Some(agent_id.to_string()),
                label: agent_name,
                machine_name: Some(target_node.name.clone()),
                available: true,
                reason: None,
            },
        ),
        None => (
            TerminalPlace::Machine {
                name: target_node.name.clone(),
            },
            TerminalTarget {
                kind: TerminalTargetKind::Machine,
                node_id: Some(node_id.clone()),
                remote_agent_id: None,
                label: target_node.name.clone(),
                machine_name: None,
                available: true,
                reason: None,
            },
        ),
    };
    let mut terminal = terminal;
    terminal.target = serde_json::to_string(&row).ok();
    let id = target_node
        .node
        .open_terminal_at(&place, workspace_id, pty, terminal)?;
    Ok(Some(id))
}

/// `terminal.targets` rows for `workspace_id` (nodes.md "Terminal
/// targets"): the home, the workspace's live remote agents newest first,
/// then every other machine in the ordered machine list. Reads saved rows
/// only; nothing is dialled.
///
/// # Errors
///
/// When the store cannot be read.
pub(crate) async fn targets(
    svc: &Services,
    workspace_id: &WorkspaceId,
) -> Result<Vec<TerminalTarget>> {
    let feature = svc.remote_feature();
    let machines = svc.store().list_exposed_machines().await?;
    let state_of = |node_id: &str| -> Option<(String, Option<TerminalTargetReason>)> {
        let row = machines.iter().find(|row| row.id == node_id)?;
        let live = feature.and_then(|feature| feature.running_node(&row.id));
        let json = crate::methods::machine_json(row, live.as_ref().map(|node| node.view()));
        let state = json["state"].as_str().unwrap_or_default();
        let reason = match state {
            "connected" | "standby" | "disconnected" => json["nodeProtocol"]
                .as_u64()
                .filter(|protocol| *protocol < u64::from(PTY_TARGETS_PROTOCOL))
                .map(|_| TerminalTargetReason::UpdateRequired),
            "update-required" => Some(TerminalTargetReason::UpdateRequired),
            _ => Some(TerminalTargetReason::Offline),
        };
        Some((row.name.clone(), reason))
    };
    let mut rows = Vec::new();
    let home = svc.store().get_workspace_home(workspace_id).await?;
    if let Some(home) = &home {
        let unavailable = matches!(
            home.state,
            intent_core::HomeState::Detached | intent_core::HomeState::Moving
        );
        rows.push(TerminalTarget {
            kind: TerminalTargetKind::Home,
            node_id: home.node_id.clone(),
            remote_agent_id: None,
            label: home.name.clone(),
            machine_name: None,
            available: !unavailable,
            reason: unavailable.then_some(TerminalTargetReason::HomeUnavailable),
        });
    }
    let home_node = home.as_ref().and_then(|home| home.node_id.clone());
    let sessions = svc
        .store()
        .list_agent_session_summaries_by_workspace(std::slice::from_ref(workspace_id))
        .await?
        .remove(workspace_id)
        .unwrap_or_default();
    let ids: Vec<intent_core::AgentId> =
        sessions.iter().map(|session| session.id.clone()).collect();
    let mut agents: Vec<_> = svc
        .store()
        .get_remote_agents(&ids)
        .await?
        .into_iter()
        .filter_map(|record| {
            let session = sessions
                .iter()
                .find(|session| session.id == record.agent_id)?;
            let live = session.retired_at.is_none()
                && !matches!(
                    session.status,
                    intent_core::AgentStatus::Deleted | intent_core::AgentStatus::Completed
                );
            live.then_some((record, session.name.clone()))
        })
        .collect();
    agents.sort_by(|a, b| b.0.created_at.cmp(&a.0.created_at));
    for (record, name) in agents {
        let (machine_name, reason) = state_of(&record.node_id)
            .unwrap_or_else(|| (record.node_id.clone(), Some(TerminalTargetReason::Offline)));
        rows.push(TerminalTarget {
            kind: TerminalTargetKind::Agent,
            node_id: Some(record.node_id.clone()),
            remote_agent_id: Some(record.agent_id.to_string()),
            label: name,
            machine_name: Some(machine_name),
            available: reason.is_none(),
            reason,
        });
    }
    // Only a caller with host execution may open another machine's shell.
    if svc
        .require_host_execution("terminal.create on another machine")
        .await
        .is_err()
    {
        return Ok(rows);
    }
    let order = crate::order::walk_order(svc, true)
        .await
        .unwrap_or_default();
    let mut ordered: Vec<String> = order
        .into_iter()
        .filter_map(|key| match key {
            intent_core::machine_order::MachineOrderKey::Machine { node_id } => Some(node_id),
            _ => None,
        })
        .collect();
    for row in &machines {
        if !ordered.contains(&row.id) {
            ordered.push(row.id.clone());
        }
    }
    for node_id in ordered {
        if home_node.as_deref() == Some(node_id.as_str()) {
            continue;
        }
        let Some((name, reason)) = state_of(&node_id) else {
            continue;
        };
        rows.push(TerminalTarget {
            kind: TerminalTargetKind::Machine,
            node_id: Some(node_id),
            remote_agent_id: None,
            label: name,
            machine_name: None,
            available: reason.is_none(),
            reason,
        });
    }
    Ok(rows)
}
