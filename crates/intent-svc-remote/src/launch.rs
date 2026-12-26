//! The remote-launch feature port: admission against the exposed machines,
//! placing a created agent on it (its `base` ref and its record on the
//! lease), and the runtime that starts it there on its first turn.
//!
//! Auth is the selected provider profile's environment overlay, resolved
//! on head under the local selection rules and sent with the launch; the
//! node expands `~` against its own home and applies it like a local launch.
//! With no profile selected (and no Default-configuration overrides) head
//! sends nothing and the node uses its own provider login. A selected
//! profile that cannot be resolved fails the launch; it never falls back to
//! another account. Only environment values are sent: login files stay on
//! the node.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use intent_core::machine_selection::{
    select_machines, HelpCloudEntry, PlacementHelpInputs, PlacementHelpRenderer, PlacementMachines,
    PlacementRequest, RefreshFailure,
};
use intent_core::machines::ExposedMachine;
use intent_core::node_link::MachineCapabilities;
use intent_core::node_link::{
    FinalPush, ForgeFetchLaunch, ForgeFetchModule, ForgeLaunch, GitIdentity, LaunchCommand,
    LaunchLabels, LaunchProfileEnv, MachineName, PreparedCheckout, SetupCommand, SubmodulePin,
    MCP_PROXY_PROTOCOL, PREPARED_CHECKOUT_PROTOCOL, SESSION_META_PROTOCOL,
    SHARED_CHECKOUT_PROTOCOL,
};
use intent_core::placement::{
    AgentPlacement, MachineRef, PlacementCheckout, PlacementTarget, PlacementUnavailable,
    PlacementUnavailableReason, PlatformAvailability,
};
use intent_core::remote_launch::{
    BackendParentModule, BackendParentWork, EffectiveIsolation, ParentWork, ParentWorkCopy,
    RemoteAgentRecord, RemoteCheckoutBase, RemoteLaunchNeeds, RemoteLaunchRequest,
    RemotePlacementView, RemoteSetupStatus,
};
use intent_core::{AgentId, BoxFuture, Error, Result, WorkspaceId};
use intent_git::hub::AgentRef;
use intent_git::node_git::{self, AgentRemote};
use intent_git::ref_storage::GitStorage;
use intent_services::feature_api::feature_ports::{RemoteLaunchPort, RemoteRuntime};
use intent_services::feature_api::{harness, Services};

use intent_core::machines::{MachineUpdateRequired, RemoteMachineState};

use crate::link::checkout::{checkout_path, checkout_pins};
use crate::RemoteServicesExt as _;

/// The remote-launch port of the feature. With no exposed machine it
/// behaves like the unavailable port.
#[derive(Default)]
pub struct RemoteLaunch;

/// Point the agent's `base` ref in submodule `pin`'s repository at its
/// pinned commit, after checking it is still that submodule of `checkout`.
pub(crate) fn write_module_base_ref(
    git: &dyn GitStorage,
    checkout: &Path,
    remote: &AgentRemote,
    pin: &SubmodulePin,
) -> Result<()> {
    let module =
        node_git::module_repository(checkout, &pin.path, &pin.module_key).map_err(|refusal| {
            Error::Internal(format!(
                "remote launch: submodule {} is not the pinned repository: {refusal:?}",
                pin.path
            ))
        })?;
    let commit = git2::Oid::from_str(&pin.commit).map_err(|_| {
        Error::Internal(format!(
            "remote launch: invalid commit for submodule {}",
            pin.path
        ))
    })?;
    node_git::write_base_ref(git, &module.worktree, remote, commit)
}

fn unavailable(placement: &AgentPlacement, availability: PlatformAvailability) -> Error {
    Error::PlacementUnavailable(Box::new(availability.unavailable(placement.clone())))
}

fn no_node() -> Error {
    Error::InvalidParams(
        "node-unavailable: this daemon has no remote feature for exposed machines".into(),
    )
}

pub(crate) async fn workspace_checkout(
    svc: &Services,
    workspace_id: &WorkspaceId,
) -> Result<PathBuf> {
    let workspace = svc.store().get_workspace(workspace_id).await?;
    checkout_path(&workspace).ok_or_else(|| {
        Error::InvalidParams(
            "remote agents need a workspace with a git repository to start from".into(),
        )
    })
}

/// The `forge` member a top-level agent of `workspace_id` would carry
/// (nodeProtocol 15): the workspace branch and its checkout's `origin`,
/// normalized to HTTPS GitHub; `None` when that `origin` is not on GitHub.
/// The connector drops it unless the machine holds a token.
async fn forge_launch(svc: &Services, workspace_id: &WorkspaceId) -> Option<ForgeLaunch> {
    let workspace = svc.store().get_workspace(workspace_id).await.ok()?;
    let checkout = checkout_path(&workspace)?;
    let repo_host = svc.repository_host();
    let origin = blocking(move || repo_host.remote_url(&checkout, "origin"))
        .await
        .ok()??;
    if let Some(forge) = ForgeLaunch::for_github(&origin, &workspace.branch) {
        return Some(forge);
    }
    // A project on the backend's bound GitLab instance (nodeProtocol 24);
    // the connector drops it on an older link or without a GitLab token.
    ForgeLaunch::for_gitlab(&origin, &gitlab_root(svc), &workspace.branch)
}

/// The backend's bound GitLab instance root, as `forgeToken.host` carries
/// it, without resolving a token.
fn gitlab_root(svc: &Services) -> String {
    svc.settings_registry()
        .and_then(|r| {
            intent_services::gitlab_machine_root(&r.snapshot().effective.source_control.gitlab)
        })
        .unwrap_or_else(|| intent_core::settings_file::DEFAULT_GITLAB_HOST.to_owned())
}

/// The `forgeFetch` member a sub-agent of `workspace_id` would carry
/// (nodeProtocol 17): its checkout's `origin`, normalized to HTTPS GitHub;
/// `None` when that `origin` is not on GitHub. With it, the
/// `forgeFetchModules`: those of `pins` whose submodule is on GitHub.
async fn forge_fetch_launch(
    svc: &Services,
    workspace_id: &WorkspaceId,
    pins: Vec<SubmodulePin>,
) -> Option<(ForgeFetchLaunch, Vec<ForgeFetchModule>)> {
    let workspace = svc.store().get_workspace(workspace_id).await.ok()?;
    let checkout = checkout_path(&workspace)?;
    let repo_host = svc.repository_host();
    blocking(move || {
        let launch = repo_host
            .remote_url(&checkout, "origin")?
            .as_deref()
            .and_then(ForgeFetchLaunch::for_github);
        Ok(launch.map(|launch| {
            let modules = if node_git::parse_cloud_repo_id(&checkout).is_some() {
                Vec::new()
            } else {
                node_git::forge::modules(&checkout, &launch.remote_url, &pins)
            };
            (launch, modules)
        }))
    })
    .await
    .ok()?
}

/// The `forgeModules` of a launch whose `forge` names `remote_url`: those
/// of `pins` whose submodule is on GitHub (or, with `gitlab`, on that GitLab
/// instance). Empty when none is, or when the workspace checkout cannot be
/// read.
async fn forge_modules(
    svc: &Services,
    workspace_id: &WorkspaceId,
    (remote_url, gitlab): (&str, Option<&str>),
    pins: Vec<SubmodulePin>,
) -> Vec<ForgeFetchModule> {
    let Ok(workspace) = svc.store().get_workspace(workspace_id).await else {
        return Vec::new();
    };
    let Some(checkout) = checkout_path(&workspace) else {
        return Vec::new();
    };
    if node_git::parse_cloud_repo_id(&checkout).is_some() {
        return Vec::new();
    }
    let remote_url = remote_url.to_owned();
    let gitlab = gitlab.map(str::to_owned);
    blocking(move || {
        Ok(node_git::forge::modules_on(
            &checkout,
            &remote_url,
            gitlab.as_deref(),
            &pins,
        ))
    })
    .await
    .unwrap_or_default()
}

/// The `launch.gitIdentity` for a workspace whose checkout is `checkout`:
/// the identity a local agent's spawn there would get, or `None`.
async fn git_identity(checkout: PathBuf) -> Option<GitIdentity> {
    if node_git::parse_cloud_repo_id(&checkout).is_some() {
        return None;
    }
    let (name, email) = blocking(move || Ok(intent_git::identity::commit_identity(&checkout)))
        .await
        .ok()??;
    Some(GitIdentity { name, email })
}

/// Whether an agent with `submodules` and `setup` starts from a checkout a
/// machine must prepare.
fn needs_prepared_checkout(submodules: &[SubmodulePin], setup: Option<&SetupCommand>) -> bool {
    !submodules.is_empty() || setup.is_some()
}

/// The protocol of `node`'s link, connecting first when none is up.
async fn link_protocol(node: &crate::Node) -> Result<u32> {
    if node.current_link().is_none() {
        node.connect().await?;
    }
    Ok(node.protocol())
}

/// How long the backend waits for the machine's answer to one piece of a
/// remote agent's checkout file.
const CHECKOUT_READ_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// One piece of a file or folder in remote agent `agent_id`'s checkout, read
/// on its machine (`checkoutRead`, nodeProtocol 16). The machine's protocol
/// is checked first, from its live link or its last `welcome`; a paused
/// cloud machine is resumed before the read.
async fn read_machine_checkout(
    svc: &Services,
    agent_id: &AgentId,
    read: intent_services::checkout_transfer::PieceRequest,
) -> Result<intent_core::node_link::CheckoutPiece> {
    use intent_core::node_link::{CheckoutReadOutcome, CHECKOUT_FILES_PROTOCOL};
    let unavailable = |why: &str| {
        Error::InvalidParams(format!(
            "file-pull-source-unavailable: agent {agent_id}'s machine {why}; retry later"
        ))
    };
    let feature = svc
        .remote_feature()
        .ok_or_else(|| unavailable("is not reachable from this backend"))?;
    let record = svc
        .store()
        .get_remote_agent(agent_id)
        .await?
        .ok_or_else(|| unavailable("no longer runs the agent"))?;
    let node = feature
        .node(svc, &record.node_id)
        .await
        .map_err(|_| unavailable("is not reachable"))?;
    if node.status().lease_id != record.lease_id {
        return Err(unavailable("no longer runs the agent"));
    }
    let older = |protocol: u32| {
        Error::InvalidParams(format!(
            "file-pull-unsupported: the machine {} runs node-link protocol {protocol}, and pulls need {CHECKOUT_FILES_PROTOCOL}; update Intent there",
            node.status().node_name
        ))
    };
    let recorded = node.protocol();
    if recorded != 0 && recorded < CHECKOUT_FILES_PROTOCOL {
        return Err(older(recorded));
    }
    let protocol = link_protocol(&node)
        .await
        .map_err(|_| unavailable("is offline or did not resume"))?;
    if protocol < CHECKOUT_FILES_PROTOCOL {
        return Err(older(protocol));
    }
    let reply = node
        .checkout_read(
            intent_core::node_link::CheckoutRead {
                request_id: intent_core::node_link::LinkId::new_v4(),
                agent_id: agent_id.clone(),
                path: read.path,
                offset: read.offset,
                length: read.length,
                transfer_id: read.transfer_id,
            },
            CHECKOUT_READ_WAIT,
        )
        .await
        .map_err(|_| unavailable("did not answer within 60 seconds"))?;
    match (reply.outcome, reply.piece, reply.error) {
        (CheckoutReadOutcome::Ok, Some(piece), _) => Ok(piece),
        (_, _, Some(error)) if error.starts_with("file-pull-") => Err(Error::InvalidParams(error)),
        _ => Err(unavailable("sent a malformed answer")),
    }
}

/// What a remote agent's instructions say when its machine's link is older
/// than [`MCP_PROXY_PROTOCOL`] and it would have had user MCP servers.
pub(crate) fn mcp_servers_notice(machine: &str) -> String {
    format!("Your MCP servers are not available on {machine} until Intent there is updated.")
}

/// Refuse a checkout that needs preparing on a machine whose link is older
/// than [`PREPARED_CHECKOUT_PROTOCOL`]: it would start the agent with empty
/// submodules and without the setup script.
/// Nothing is refused while this build does not offer the prepared checkout.
fn require_prepared_checkout(node: &crate::Node, protocol: u32) -> Result<()> {
    if protocol >= PREPARED_CHECKOUT_PROTOCOL || !node.offers_prepared_checkout() {
        return Ok(());
    }
    let status = node.status();
    Err(Error::MachineUpdateRequired(Box::new(
        MachineUpdateRequired::prepared_checkout(
            status.node_name,
            status
                .intentd_version
                .unwrap_or_else(|| "an older version".into()),
        ),
    )))
}

/// [`require_prepared_checkout`] for an agent placed with `view`, when its
/// checkout needs preparing.
async fn check_machine_prepares(
    svc: &Services,
    workspace_id: &WorkspaceId,
    view: &RemotePlacementView,
) -> Result<()> {
    // A cloud agent whose sandbox is not started yet: its machine is
    // checked when it links.
    if view.is_unlinked() {
        return Ok(());
    }
    let feature = svc.remote_feature().ok_or_else(no_node)?;
    let node = feature.node(svc, &view.node_id).await?;
    if !node.offers_prepared_checkout() {
        return Ok(());
    }
    let setup = svc.remote_setup_command(workspace_id, view).await?;
    if !needs_prepared_checkout(view.pins(), setup.as_ref()) {
        return Ok(());
    }
    require_prepared_checkout(&node, link_protocol(&node).await?)
}

/// How long the backend waits for a remote agent's machine to answer a
/// secret frame, connecting included (node-link.md § Secrets on the
/// machine).
const MACHINE_SECRET_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// A safety cap on the wait for a parent's machine to push before its
/// sub-agent starts from the parent's last push: a push ends long before,
/// and a link that drops ends the wait at once. Only a machine that stays
/// connected and never answers reaches it.
const PARENT_PUSH_CAP: std::time::Duration = std::time::Duration::from_secs(600);

/// Ask `owner`'s machine to push its checkout now (`pushWip`, nodeProtocol
/// 13); whether it did, within [`PARENT_PUSH_CAP`].
async fn push_parent_now(svc: &Services, owner: &AgentId) -> bool {
    let Some(feature) = svc.remote_feature() else {
        return false;
    };
    let record = match svc.store().get_remote_agent(owner).await {
        Ok(Some(record)) => record,
        Ok(None) => return false,
        Err(error) => {
            tracing::warn!(agent = %owner, %error, "remote launch: could not read the parent's placement");
            return false;
        }
    };
    let Ok(node) = feature.node(svc, &record.node_id).await else {
        return false;
    };
    if node.status().lease_id != record.lease_id {
        return false;
    }
    match link_protocol(&node).await {
        Ok(protocol) if protocol >= SHARED_CHECKOUT_PROTOCOL => {}
        _ => return false,
    }
    match node.push_wip(owner, Some(PARENT_PUSH_CAP)).await {
        Ok(reply) if reply.outcome == FinalPush::Pushed => true,
        Ok(reply) => {
            tracing::info!(agent = %owner, outcome = ?reply.outcome, error = ?reply.error, "remote launch: the parent's machine did not push its work now");
            false
        }
        Err(error) => {
            tracing::warn!(agent = %owner, %error, "remote launch: the parent's machine did not answer the push request");
            false
        }
    }
}

/// Ask the workspace's home `home_id` to push its work now. `false` when it
/// is no longer the workspace's home or could not push: the copy is then
/// its last backup.
async fn push_home_now(
    svc: &Services,
    workspace_id: &WorkspaceId,
    home_id: &intent_core::HomeId,
) -> bool {
    let home = match svc.store().get_workspace_home(workspace_id).await {
        Ok(Some(home)) if home.home_id == *home_id => home,
        Ok(_) => return false,
        Err(error) => {
            tracing::warn!(workspace = %workspace_id, %error, "remote launch: could not read the workspace's home");
            return false;
        }
    };
    match crate::home_calls::push_home(svc, &home, workspace_id).await {
        Ok(()) => true,
        Err(error) => {
            tracing::info!(workspace = %workspace_id, %error, "remote launch: the home did not push its work now");
            false
        }
    }
}

/// `from`'s saved work in head's repositories: its `head`, and `pins` moved
/// to its module heads, or `None` when `from` has no `head`. With `wip_to`,
/// `from`'s `wip` (when it is not its `head`) becomes that agent's, also in
/// each submodule; a sub-agent gets none, as it starts from commits only.
/// The `base` refs are left to the caller.
pub(crate) fn copy_work(
    git: &dyn GitStorage,
    checkout: &Path,
    from: &AgentRemote,
    wip_to: Option<&AgentRemote>,
    pins: Vec<SubmodulePin>,
) -> Result<Option<(String, Vec<SubmodulePin>)>> {
    let Some(head) = node_git::read_agent_ref(git, checkout, from, AgentRef::Head)? else {
        return Ok(None);
    };
    if let Some(to) = wip_to {
        if let Some(wip) =
            node_git::read_agent_ref(git, checkout, from, AgentRef::Wip)?.filter(|wip| *wip != head)
        {
            node_git::write_agent_ref(git, checkout, to, AgentRef::Wip, wip)?;
        }
    }
    let mut copied_pins = Vec::with_capacity(pins.len());
    for mut pin in pins {
        let module = node_git::module_repository(checkout, &pin.path, &pin.module_key).map_err(
            |refusal| {
                Error::Internal(format!(
                    "remote launch: submodule {} is not the pinned repository: {refusal:?}",
                    pin.path
                ))
            },
        )?;
        let from_module = from.with_module(&pin.module_key)?;
        if let Some(module_head) =
            node_git::read_agent_ref(git, &module.worktree, &from_module, AgentRef::Head)?
        {
            pin.commit = module_head.to_string();
            if let Some(to) = wip_to {
                if let Some(wip) =
                    node_git::read_agent_ref(git, &module.worktree, &from_module, AgentRef::Wip)?
                        .filter(|wip| *wip != module_head)
                {
                    let to_module = to.with_module(&pin.module_key)?;
                    node_git::write_agent_ref(
                        git,
                        &module.worktree,
                        &to_module,
                        AgentRef::Wip,
                        wip,
                    )?;
                }
            }
        }
        copied_pins.push(pin);
    }
    Ok(Some((head.to_string(), copied_pins)))
}

/// Longest a workspace copy may take, all its repositories together.
const COPY_GIT_WAIT: std::time::Duration = std::time::Duration::from_secs(120);

/// The workspace checkout's commits now: its `HEAD`, and `pins` moved to
/// each checked-out submodule's `HEAD`. Its uncommitted changes are not
/// copied. No checkout or index is changed.
pub(crate) async fn copy_workspace_work(
    checkout: &Path,
    pins: Vec<SubmodulePin>,
) -> Result<(String, Vec<SubmodulePin>)> {
    let deadline = tokio::time::Instant::now() + COPY_GIT_WAIT;
    let head = head_commit(checkout, deadline).await?;
    let mut copied = Vec::with_capacity(pins.len());
    for mut pin in pins {
        match node_git::module_repository(checkout, &pin.path, &pin.module_key) {
            Ok(module) => pin.commit = head_commit(&module.worktree, deadline).await?,
            // A submodule that is not checked out keeps the pinned commit.
            Err(node_git::ModuleRefusal::Unavailable(_)) => {}
            Err(refusal) => {
                return Err(Error::Internal(format!(
                    "remote launch: submodule {} is not the pinned repository: {refusal:?}",
                    pin.path
                )))
            }
        }
        copied.push(pin);
    }
    Ok((head, copied))
}

/// [`copy_workspace_work`] in one repository: its `HEAD` commit.
async fn head_commit(checkout: &Path, deadline: tokio::time::Instant) -> Result<String> {
    let mut command = intent_git::git_command_tokio();
    command
        .arg("-C")
        .arg(checkout)
        .args(["rev-parse", "--verify", "HEAD^{commit}"])
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    let output = tokio::time::timeout_at(deadline, command.output())
        .await
        .map_err(|_| {
            Error::Internal(format!(
                "remote launch: workspace copy: the copy took over {}s",
                COPY_GIT_WAIT.as_secs()
            ))
        })?
        .map_err(|e| Error::Internal(format!("remote launch: workspace copy: {e}")))?;
    if !output.status.success() {
        return Err(Error::Internal(format!(
            "remote launch: workspace copy: git rev-parse failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// Point `remote`'s `base` refs at `commit` and at each of `pins`.
pub(crate) fn write_base_refs(
    git: &dyn GitStorage,
    checkout: &Path,
    remote: &AgentRemote,
    commit: &str,
    pins: &[SubmodulePin],
) -> Result<()> {
    let commit = git2::Oid::from_str(commit)
        .map_err(|_| Error::Internal("remote launch: invalid base commit".into()))?;
    node_git::write_base_ref(git, checkout, remote, commit)?;
    for pin in pins {
        write_module_base_ref(git, checkout, remote, pin)?;
    }
    Ok(())
}

/// Reset every remote agent in `workspace_id` after `workspace.retire` →
/// revive creates a fresh head checkout at `base_commit_sha`: drop stale
/// `head`/`wip`/`unapplied` refs, rewrite `base` refs to the revived commit
/// and submodule pins, and reset each session's stored `RemotePlacementView`
/// so the next launch starts from the revived state instead of pre-purge work.
async fn reset_revived_workspace_agents(
    svc: &Services,
    workspace_id: &WorkspaceId,
    checkout: &Path,
    base_commit_sha: &str,
) -> Result<()> {
    let sessions = svc
        .store()
        .list_agent_session_summaries(workspace_id)
        .await?;
    let remote_sessions: Vec<_> = sessions
        .into_iter()
        .filter_map(|session| {
            let view = RemotePlacementView::from_metadata(session.metadata.as_ref())?;
            Some((session.id.clone(), view))
        })
        .collect();
    if remote_sessions.is_empty() {
        return Ok(());
    }
    let checkout_for_pins = checkout.to_path_buf();
    let pins = blocking(move || node_git::submodule_pins(&checkout_for_pins)).await?;
    let git = crate::git_storage(svc);
    let mut first_error: Option<Error> = None;
    for (agent_id, view) in remote_sessions {
        let reset_result: Result<()> = async {
            if view.home_checkout.is_none() && view.shared_checkout_of.is_none() {
                let remote = AgentRemote::new(workspace_id.as_str(), agent_id.as_str())?;
                let git_for_agent = git.clone();
                let checkout_for_agent = checkout.to_path_buf();
                let commit = base_commit_sha.to_owned();
                let pins_for_agent = pins.clone();
                blocking(move || -> Result<()> {
                    node_git::delete_agent_work_refs(&checkout_for_agent, &remote)?;
                    write_base_refs(
                        git_for_agent.as_ref(),
                        &checkout_for_agent,
                        &remote,
                        &commit,
                        &pins_for_agent,
                    )
                })
                .await?;
            }
            let new_commit = base_commit_sha.to_owned();
            let new_pins = pins.clone();
            if crate::view::update(svc.store(), workspace_id, &agent_id, move |current| {
                current.base_commit = new_commit;
                current.submodules = Some(new_pins);
                current.setup = None;
                current.parent_work = None;
                current.placement_error = None;
            })
            .await?
            {
                svc.publish_agent_placement_changed(workspace_id, &agent_id)
                    .await;
            }
            Ok(())
        }
        .await;
        if let Err(error) = reset_result {
            tracing::warn!(
                workspace = %workspace_id.as_str(),
                agent = %agent_id.as_str(),
                error = %error,
                "revive: failed to reset remote agent placement state"
            );
            if first_error.is_none() {
                first_error = Some(error);
            }
        }
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    Ok(())
}

/// Start sub-agent `agent_id` from its parent `owner`'s pushed commits: its
/// `base` is the parent's `head`, in the superproject and each pinned
/// submodule (nodeProtocol 13); the parent's uncommitted changes are not
/// copied. The parent's machine is asked to push first; for a parent in the
/// home checkout, the home is, and its `home/head` is copied. Without a
/// parent `head` the view is left as admitted (the workspace's last commit).
async fn copy_parent_work(
    svc: &Services,
    workspace_id: &WorkspaceId,
    (checkout, agent_id): (&Path, &AgentId),
    work: ParentWork,
    view: &mut RemotePlacementView,
) -> Result<()> {
    let ParentWork {
        agent_id: owner,
        workspace: from_workspace,
        home,
        ..
    } = work;
    let pins = view.pins().to_vec();
    let checkout = checkout.to_path_buf();
    let git = crate::git_storage(svc);
    let (pushed, copied) = if from_workspace {
        let copied = copy_workspace_work(&checkout, pins).await?;
        (true, Some(copied))
    } else if let Some(home_id) = &home {
        let pushed = push_home_now(svc, workspace_id, home_id).await;
        let from = AgentRemote::home(workspace_id.as_str(), home_id.as_str())?;
        let copied =
            blocking(move || copy_work(git.as_ref(), &checkout, &from, None, pins)).await?;
        (pushed, copied)
    } else {
        let pushed = push_parent_now(svc, &owner).await;
        let parent = AgentRemote::new(workspace_id.as_str(), owner.as_str())?;
        let copied =
            blocking(move || copy_work(git.as_ref(), &checkout, &parent, None, pins)).await?;
        (pushed, copied)
    };
    let Some((head, pins)) = copied else {
        return Ok(());
    };
    view.base_commit = head;
    if view.submodules.is_some() {
        view.submodules = Some(pins);
    }
    view.parent_work = Some(ParentWork {
        agent_id: owner,
        copied: Some(if pushed {
            ParentWorkCopy::Pushed
        } else {
            ParentWorkCopy::LastPush
        }),
        workspace: from_workspace,
        home,
    });
    let stored = view.clone();
    crate::view::update(svc.store(), workspace_id, agent_id, move |current| {
        *current = stored;
    })
    .await?;
    Ok(())
}

/// [`copy_parent_work`] for a local parent's sub-agent whose sandbox has
/// not started: the workspace checkout's commits at create, from the
/// workspace's base so its submodule pins are copied too. Its sandbox's link
/// keeps the copy ([`launch_linked`] skips a copied view). A parent on a
/// machine or in a home is asked to push when the sandbox starts, as
/// before: that push may wait longer than a create's budget.
async fn copy_before_start(svc: &Services, request: &mut RemoteLaunchRequest) -> Result<()> {
    let Some(from) = request
        .view
        .parent_work
        .clone()
        .filter(|work| work.workspace && work.copied.is_none())
    else {
        return Ok(());
    };
    let workspace_id = request.workspace_id.clone();
    if request.view.base_commit.is_empty() {
        let base = checkout_base(svc, &workspace_id).await?;
        request.view.base_commit = base.commit;
        request.view.submodules = Some(base.submodules);
    }
    let checkout = workspace_checkout(svc, &workspace_id).await?;
    copy_parent_work(
        svc,
        &workspace_id,
        (&checkout, &request.agent_id),
        from,
        &mut request.view,
    )
    .await
}

/// An agent's first prepared launch: its machine is preparing the checkout.
/// Later launches keep the last result until the machine reports a new one
/// (a kept checkout reports none).
async fn record_setup_pending(svc: &Services, workspace_id: &WorkspaceId, agent_id: &AgentId) {
    match crate::view::update(svc.store(), workspace_id, agent_id, |view| {
        view.setup.get_or_insert_with(RemoteSetupStatus::pending);
    })
    .await
    {
        Ok(true) => {
            svc.publish_agent_placement_changed(workspace_id, agent_id)
                .await;
        }
        Ok(false) => {}
        Err(error) => {
            tracing::warn!(agent = %agent_id, %error, "remote launch: could not record the pending setup");
        }
    }
}

/// Record a start refused for `error` as the agent's `placementError`.
async fn record_refused_start(
    svc: &Services,
    workspace_id: &WorkspaceId,
    agent_id: &AgentId,
    error: &Error,
) {
    let detail = match error {
        Error::MachineUpdateRequired(update) => update.message(),
        other => other.to_string(),
    };
    let placement_error = intent_core::remote_launch::PlacementError::new(
        intent_core::machines::MACHINE_UPDATE_REQUIRED_CODE,
        &detail,
    );
    match crate::view::update(svc.store(), workspace_id, agent_id, |view| {
        view.placement_error = Some(placement_error);
    })
    .await
    {
        Ok(true) => {
            svc.publish_agent_placement_changed(workspace_id, agent_id)
                .await;
        }
        Ok(false) => {}
        Err(error) => {
            tracing::warn!(agent = %agent_id, %error, "remote launch: could not record the refused start");
        }
    }
}

pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::Internal(format!("remote launch task failed: {e}")))?
}

/// The exposed machines' cached platforms: supported once a machine has
/// reported what it runs; available when its last report has a free slot
/// and it is neither revoked nor in need of an update.
async fn machines_availability(svc: &Services) -> Result<PlatformAvailability> {
    let now = intent_core::now_iso();
    let mut supported = Vec::new();
    let mut available = Vec::new();
    for row in svc.store().list_exposed_machines().await? {
        let Some(platform) = row.platform else {
            continue;
        };
        if !supported.contains(&platform) {
            supported.push(platform);
        }
        let usable = !matches!(
            row.state,
            RemoteMachineState::Revoked | RemoteMachineState::UpdateRequired
        ) && row
            .capabilities
            .as_ref()
            .is_none_or(|caps| caps.capacity.refusal().is_none());
        if usable && !available.contains(&platform) {
            available.push(platform);
        }
    }
    Ok(PlatformAvailability::new(supported, available, now))
}

/// The exposed machines as placement sees them: the stored rows with
/// their last reports, refreshed on demand over the machine's link.
struct ExposedMachines<'a> {
    svc: &'a Services,
    feature: &'a crate::RemoteFeature,
    include_on_request: bool,
}

/// What a failed refresh means for placement: a version gap, a revoked
/// credential, a report that did not come in time over a live link, or
/// anything else (no route, a closed link) as unreachable.
fn refresh_failure(error: Error) -> RefreshFailure {
    match error {
        Error::MachineUpdateRequired(update) => RefreshFailure::UpdateRequired(update),
        ref timeout
            if intent_transport::node_link::error_code(timeout)
                == Some(intent_transport::node_link::codes::TIMEOUT) =>
        {
            RefreshFailure::Slow
        }
        Error::RemoteMachine(failure)
            if failure.data.get("code").and_then(serde_json::Value::as_str)
                == Some(crate::connect::MACHINE_REVOKED) =>
        {
            RefreshFailure::Revoked
        }
        _ => RefreshFailure::Unreachable,
    }
}

impl PlacementMachines for ExposedMachines<'_> {
    /// The stored rows, each report's running count raised to the agents
    /// this backend has attached there since (the report can be up to an
    /// hour old).
    fn machines(&self) -> BoxFuture<'_, Result<Vec<ExposedMachine>>> {
        Box::pin(async move {
            let mut rows = ranked_machines(self.svc, self.include_on_request).await?;
            for row in &mut rows {
                let attached = self
                    .feature
                    .running_node(&row.id)
                    .map_or(0, |node| u32::try_from(node.running()).unwrap_or(u32::MAX));
                if let Some(capabilities) = row.capabilities.as_mut() {
                    let running = &mut capabilities.capacity.running_agents;
                    *running = (*running).max(attached);
                }
            }
            Ok(rows)
        })
    }

    fn refresh<'a>(
        &'a self,
        machine_id: &'a str,
    ) -> BoxFuture<'a, std::result::Result<MachineCapabilities, RefreshFailure>> {
        Box::pin(async move {
            let node = self
                .feature
                .node(self.svc, machine_id)
                .await
                .map_err(refresh_failure)?;
            node.refresh_capabilities().await.map_err(refresh_failure)
        })
    }
}

/// The exposed machines in the walk's order (the ordered machine list,
/// ranked by load under `leastBusy`); a machine the list does not name yet
/// keeps its `addedAt` place at the end. When `include_on_request` is false,
/// exposed machines with role `onRequest` (and the backend's local runner when
/// `"local"` has role `onRequest`) are omitted.
pub(crate) async fn ranked_machines(
    svc: &Services,
    include_on_request: bool,
) -> Result<Vec<ExposedMachine>> {
    let mut rows = svc.store().list_exposed_machines().await?;
    let order = crate::order::walk_order(svc, include_on_request).await?;
    if !include_on_request {
        let local_runner = crate::order::local_runner_id(svc);
        let local_is_on_request = local_runner.is_some()
            && crate::order::local_role(svc).await?
                == intent_core::machine_order::MachineRole::OnRequest;
        let current = crate::order::current(svc).await?;
        rows.retain(|row| {
            if local_runner.as_deref() == Some(row.id.as_str()) {
                return !local_is_on_request;
            }
            !current.iter().any(|item| {
                item.role == intent_core::machine_order::MachineRole::OnRequest
                    && matches!(
                        &item.key,
                        intent_core::machine_order::MachineOrderKey::Machine { node_id }
                            if node_id == &row.id
                    )
            })
        });
    }
    let rank = |id: &str| {
        order.iter().position(|key| {
            matches!(key, intent_core::machine_order::MachineOrderKey::Machine { node_id } if node_id == id)
        })
    };
    rows.sort_by_key(|row| rank(&row.id).unwrap_or(usize::MAX));
    Ok(rows)
}

/// The discovery text: the exposed machines with their providers, models
/// and sign-in, and how to place an agent on one. `None` while no machine
/// is exposed to this backend, so the model sees no remote-placement text.
async fn help_text(
    svc: &Services,
    workspace_id: &intent_core::WorkspaceId,
    render: PlacementHelpRenderer,
) -> Option<String> {
    let mut rows = svc.store().list_exposed_machines().await.ok()?;
    let runner = crate::order::local_runner_id(svc);
    rows.retain(|row| runner.as_deref() != Some(row.id.as_str()));
    // A failed read of the order or the entries drops only that part, never
    // the whole remote-placement text.
    let order: Vec<intent_core::machine_order::MachineOrderKey> = crate::order::current(svc)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|row| row.key)
        .collect();
    let providers = crate::cloud::config::agent_providers();
    let entries: Vec<HelpCloudEntry> = crate::cloud::entry_names(svc)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|(id, name)| HelpCloudEntry {
            id,
            name,
            providers: providers.clone(),
        })
        .collect();
    if rows.is_empty() && entries.is_empty() {
        return None;
    }
    let feature = svc.remote_feature();
    let connected = |id: &str| {
        feature
            .and_then(|feature| feature.running_node(id))
            .is_some_and(|node| node.status().connected)
    };
    let facts = svc.placement_backend_facts(workspace_id).await;
    let disabled = |id: &str| facts.disabled_providers.iter().any(|off| off == id);
    render(&PlacementHelpInputs {
        machines: &rows,
        cloud_entries: &entries,
        order: &order,
        connected: &connected,
        disabled: &disabled,
        profiles: &facts.profiles,
        incompatible_defaults: &facts.incompatible_defaults,
        remote_profile_bases: &facts.remote_profile_bases,
    })
}

/// The refusal when no chosen machine could be reached at admission: its
/// version gap or revocation for a single candidate, else
/// `machine-unreachable`.
async fn connect_failure(
    svc: &Services,
    placement: &AgentPlacement,
    mut failures: Vec<(ExposedMachine, Error)>,
) -> Result<Error> {
    let availability = machines_availability(svc).await?;
    let offline = PlatformAvailability::new(
        availability.supported_platforms,
        Vec::new(),
        intent_core::now_iso(),
    );
    if failures.len() == 1 {
        let (row, error) = failures.remove(0);
        let reason = match refresh_failure(error) {
            RefreshFailure::UpdateRequired(update) => {
                return Ok(Error::MachineUpdateRequired(update));
            }
            RefreshFailure::Revoked => PlacementUnavailableReason::MachineRevoked,
            RefreshFailure::Unreachable | RefreshFailure::Slow => {
                PlacementUnavailableReason::MachineUnreachable
            }
        };
        return Ok(Error::PlacementUnavailable(Box::new(
            offline.machine_unavailable(
                placement.clone(),
                reason,
                MachineRef {
                    node_id: row.id,
                    name: row.name,
                },
                None,
            ),
        )));
    }
    let failure = offline.unavailable(placement.clone());
    Ok(Error::PlacementUnavailable(Box::new(
        PlacementUnavailable {
            reason: PlacementUnavailableReason::MachineUnreachable,
            ..failure
        },
    )))
}

/// The checkout a workspace's remote agents start from: its `HEAD` commit
/// and populated submodules.
pub(crate) async fn checkout_base(
    svc: &Services,
    workspace_id: &WorkspaceId,
) -> Result<RemoteCheckoutBase> {
    let workspace = svc.store().get_workspace(workspace_id).await?;
    let checkout = checkout_path(&workspace).ok_or_else(|| {
        Error::InvalidParams(
            "remote agents need a workspace with a git repository to start from".into(),
        )
    })?;
    if node_git::parse_cloud_repo_id(&checkout).is_some() {
        let git = crate::git_storage(svc);
        let ws_id = workspace_id.as_str().to_owned();
        let fallback_sha = workspace.base_commit_sha.clone();
        let base_ref = workspace.base_ref.clone();
        let branch = workspace.branch.clone();
        return blocking(move || {
            let repo = git
                .open(&checkout)
                .map_err(|e| Error::Internal(format!("open cloud repository: {e}")))?;
            let home_head = format!("refs/intent/ws/{ws_id}/home/head");
            if let Ok(Some(oid)) = repo.find_commit_ref(&home_head) {
                return Ok(RemoteCheckoutBase {
                    commit: oid.to_string(),
                    submodules: Vec::new(),
                });
            }
            if let Some(sha) = fallback_sha.filter(|s| !s.is_empty()) {
                return Ok(RemoteCheckoutBase {
                    commit: sha,
                    submodules: Vec::new(),
                });
            }
            for candidate in [
                base_ref.as_deref().map(|r| format!("refs/heads/{r}")),
                (!branch.is_empty()).then(|| format!("refs/heads/{branch}")),
                Some("HEAD".to_owned()),
            ]
            .into_iter()
            .flatten()
            {
                if let Ok(Some(oid)) = repo.find_commit_ref(&candidate) {
                    return Ok(RemoteCheckoutBase {
                        commit: oid.to_string(),
                        submodules: Vec::new(),
                    });
                }
            }
            Err(Error::Internal(
                "cloud workspace has no resolvable base commit in repository service".into(),
            ))
        })
        .await;
    }
    blocking(move || {
        Ok(RemoteCheckoutBase {
            commit: node_git::head_commit(&checkout)?,
            submodules: node_git::submodule_pins(&checkout)?,
        })
    })
    .await
}

/// Place an agent admitted on a machine there: its `base` refs and its
/// record on the machine's lease.
pub(crate) async fn launch_linked(svc: &Services, request: RemoteLaunchRequest) -> Result<()> {
    let RemoteLaunchRequest {
        workspace_id,
        agent_id,
        mut view,
    } = request;
    if view.home_checkout.is_none() {
        check_machine_prepares(svc, &workspace_id, &view).await?;
    }
    let checkout = workspace_checkout(svc, &workspace_id).await?;
    if let Some(from) = view
        .parent_work
        .clone()
        .filter(|work| work.copied.is_none())
    {
        copy_parent_work(svc, &workspace_id, (&checkout, &agent_id), from, &mut view).await?;
    }
    let remote = AgentRemote::new(workspace_id.as_str(), agent_id.as_str())?;
    let commit = view.base_commit.clone();
    let submodules = view.pins().to_vec();
    let git = crate::git_storage(svc);
    blocking(move || write_base_refs(git.as_ref(), &checkout, &remote, &commit, &submodules))
        .await?;
    svc.store()
        .record_remote_agent(&RemoteAgentRecord {
            agent_id,
            workspace_id,
            node_id: view.node_id,
            lease_id: view.lease_id,
            created_at: intent_core::now_iso(),
        })
        .await
}

impl RemoteLaunchPort for RemoteLaunch {
    fn placements<'a>(&'a self, svc: &'a Services) -> BoxFuture<'a, Result<PlatformAvailability>> {
        Box::pin(machines_availability(svc))
    }

    fn choose_home<'a>(
        &'a self,
        svc: &'a Services,
        initial: Option<&'a RemotePlacementView>,
    ) -> BoxFuture<'a, Result<intent_core::WorkspaceHome>> {
        Box::pin(crate::homes::choose_home(svc, initial))
    }

    fn open_home<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(crate::homes::open_home(svc, workspace_id))
    }

    fn prepare_self_archive_home_stop<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        caller_agent_id: Option<&'a AgentId>,
    ) -> BoxFuture<'a, Option<intent_services::feature_api::feature_ports::SelfArchiveHomeStopHold>>
    {
        Box::pin(crate::homes::prepare_self_archive_home_stop(
            svc,
            workspace_id,
            caller_agent_id,
        ))
    }

    fn send_home_stops<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        hold: Option<intent_services::feature_api::feature_ports::SelfArchiveHomeStopHold>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            // An archive or delete may have ended a move calls wait on.
            crate::cloud::home::changed(svc);
            crate::homes::send_workspace_stops(svc, workspace_id, hold).await;
        })
    }

    fn wait_retired_home_stops<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, ()> {
        Box::pin(crate::homes::wait_retired_workspace_stops(
            svc,
            workspace_id,
        ))
    }

    fn set_home<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        params: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        Box::pin(async move { crate::home_move::set_home(svc, workspace_id, &params).await })
    }

    fn home_call<'a>(
        &'a self,
        svc: &'a Services,
        home: &'a intent_core::WorkspaceHome,
        workspace_id: &'a intent_core::WorkspaceId,
        method: &'a str,
        params: serde_json::Map<String, serde_json::Value>,
        timeout: std::time::Duration,
    ) -> BoxFuture<
        'a,
        Result<std::result::Result<serde_json::Value, intent_core::node_link::HomeCallError>>,
    > {
        Box::pin(crate::home_calls::home_call(
            svc,
            home,
            workspace_id,
            method,
            params,
            timeout,
        ))
    }

    fn home_media_open<'a>(
        &'a self,
        svc: &'a Services,
        home: &'a intent_core::WorkspaceHome,
        workspace_id: &'a intent_core::WorkspaceId,
        rel_path: &'a str,
        git_root_rel: Option<&'a str>,
        range: Option<intent_core::media::MediaStreamRange>,
        include_body: bool,
    ) -> BoxFuture<'a, Result<intent_core::media::MediaOpen>> {
        Box::pin(crate::home_calls::home_media_open(
            svc,
            home,
            workspace_id,
            rel_path,
            git_root_rel,
            range,
            include_body,
        ))
    }

    fn push_home<'a>(
        &'a self,
        svc: &'a Services,
        home: &'a intent_core::WorkspaceHome,
        workspace_id: &'a intent_core::WorkspaceId,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(crate::home_calls::push_home(svc, home, workspace_id))
    }

    fn connect_home<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(crate::terminals::connect_home(svc, workspace_id))
    }

    fn open_home_terminal<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        pty: &'a std::sync::Arc<intent_pty::PtyHost>,
        open: intent_services::feature_api::feature_ports::HomeTerminalOpen,
    ) -> BoxFuture<'a, Result<Option<intent_pty::PtyId>>> {
        Box::pin(crate::terminals::open(svc, workspace_id, pty, open))
    }

    fn connect_terminal_target<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        target: &'a intent_core::terminal_targets::TerminalTargetRequest,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(crate::terminals::connect_target(svc, workspace_id, target))
    }

    fn open_target_terminal<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        target: &'a intent_core::terminal_targets::TerminalTargetRequest,
        pty: &'a std::sync::Arc<intent_pty::PtyHost>,
        open: intent_services::feature_api::feature_ports::HomeTerminalOpen,
    ) -> BoxFuture<'a, Result<Option<intent_pty::PtyId>>> {
        Box::pin(crate::terminals::open_target(
            svc,
            workspace_id,
            target,
            pty,
            open,
        ))
    }

    fn terminal_targets<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<Vec<intent_core::terminal_targets::TerminalTarget>>> {
        Box::pin(crate::terminals::targets(svc, workspace_id))
    }

    fn open_home_exec<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        open: intent_services::feature_api::feature_ports::HomeExecOpen,
    ) -> BoxFuture<'a, Result<Option<intent_services::feature_api::feature_ports::HomeExec>>> {
        Box::pin(crate::terminals::open_exec(svc, workspace_id, open))
    }

    fn open_home_script<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        pty: &'a std::sync::Arc<intent_pty::PtyHost>,
        open: intent_services::feature_api::feature_ports::HomeScriptOpen,
    ) -> BoxFuture<'a, Result<Option<intent_pty::PtyId>>> {
        Box::pin(crate::home_scripts::open(svc, workspace_id, pty, open))
    }

    fn reset_revived_workspace<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        checkout: &'a Path,
        base_commit_sha: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(reset_revived_workspace_agents(
            svc,
            workspace_id,
            checkout,
            base_commit_sha,
        ))
    }

    fn stop_home_script<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        pty: &'a std::sync::Arc<intent_pty::PtyHost>,
        id: intent_pty::PtyId,
        wait: std::time::Duration,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(crate::home_scripts::stop(svc, workspace_id, pty, id, wait))
    }

    fn placement_help<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a intent_core::WorkspaceId,
        render: PlacementHelpRenderer,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(help_text(svc, workspace_id, render))
    }

    fn checkout_piece<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        read: intent_services::checkout_transfer::PieceRequest,
    ) -> BoxFuture<'a, Result<intent_core::node_link::CheckoutPiece>> {
        Box::pin(read_machine_checkout(svc, agent_id, read))
    }

    fn mcp_servers_notice<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async move {
            let record = svc.store().get_remote_agent(agent_id).await.ok()??;
            let node = svc
                .remote_feature()?
                .node(svc, &record.node_id)
                .await
                .ok()?;
            let protocol = link_protocol(&node).await.ok()?;
            if protocol >= MCP_PROXY_PROTOCOL
                || svc
                    .remote_mcp_proxies(&record.workspace_id)
                    .await
                    .is_empty()
            {
                return None;
            }
            Some(mcp_servers_notice(&node.status().node_name))
        })
    }

    fn admit<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        placement: &'a AgentPlacement,
        needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, Result<RemotePlacementView>> {
        Box::pin(async move {
            let mut view = self.admit_new_workspace(svc, placement, needs).await?;
            let base = self.checkout_base(svc, workspace_id).await?;
            view.base_commit = base.commit;
            view.submodules = Some(base.submodules);
            view.home_checkout =
                crate::homes::home_checkout_for(svc, workspace_id, placement, &view).await;
            if view.home_checkout.is_none() {
                check_machine_prepares(svc, workspace_id, &view).await?;
            }
            Ok(view)
        })
    }

    fn admit_new_workspace<'a>(
        &'a self,
        svc: &'a Services,
        placement: &'a AgentPlacement,
        needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, Result<RemotePlacementView>> {
        Box::pin(async move {
            let Some(feature) = svc.remote_feature() else {
                return Err(unavailable(
                    placement,
                    PlatformAvailability::none(intent_core::now_iso()),
                ));
            };
            if let Some(view) = crate::cloud::admit(feature, svc, placement, needs).await? {
                return Ok(view);
            }
            let source = ExposedMachines {
                svc,
                feature,
                include_on_request: placement.node_id.is_some() || placement.constrains_platform(),
            };
            let request = PlacementRequest {
                placement,
                provider: &needs.provider,
                model: needs.model.as_deref(),
                with_profile: needs.with_profile,
                machine_sign_in: needs.machine_sign_in,
                profile_fallback: needs.profile_fallback,
            };
            let candidates =
                select_machines(&source, request, time::OffsetDateTime::now_utc()).await?;
            // Connect on demand, best candidate first.
            let mut failures = Vec::new();
            let mut chosen = None;
            for row in candidates {
                let node = feature.node(svc, &row.id).await?;
                match node.connect().await {
                    Ok(()) => {
                        chosen = Some((row, node));
                        break;
                    }
                    Err(error) => failures.push((row, error)),
                }
            }
            let Some((row, node)) = chosen else {
                return Err(connect_failure(svc, placement, failures).await?);
            };
            let status = node.status();
            let Some(platform) = status.platform.or(row.platform) else {
                return Err(unavailable(placement, node.availability()));
            };
            Ok(RemotePlacementView {
                node_id: status.node_id.clone(),
                lease_id: status.lease_id,
                node_name: status.node_name,
                placement: AgentPlacement {
                    target: Some(PlacementTarget::Remote),
                    checkout: Some(PlacementCheckout::Isolated),
                    os: Some(platform.os),
                    arch: Some(platform.arch),
                    node_id: Some(status.node_id),
                    exclusive: None,
                    cloud_machine_id: None,
                },
                effective_isolation: EffectiveIsolation::Pending,
                placement_error: None,
                base_commit: String::new(),
                submodules: None,
                setup: None,
                setup_script: None,
                skills: None,
                shared_checkout_of: None,
                parent_work: None,
                launched_on: None,
                launched_machine_sign_in: None,
                cloud_start: None,
                home_checkout: None,
            })
        })
    }

    fn checkout_base<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<RemoteCheckoutBase>> {
        Box::pin(checkout_base(svc, workspace_id))
    }

    fn manages_machines(&self) -> bool {
        true
    }

    fn machine_one_shot<'a>(
        &'a self,
        svc: &'a Services,
        request: intent_services::feature_api::feature_ports::MachineOneShotRequest,
    ) -> BoxFuture<'a, intent_services::feature_api::feature_ports::MachineOneShotAnswer> {
        Box::pin(crate::quick_action::machine_one_shot(svc, request))
    }

    fn machine_order<'a>(
        &'a self,
        svc: &'a Services,
        include_on_request: bool,
    ) -> BoxFuture<'a, Result<Vec<intent_core::machine_order::MachineOrderKey>>> {
        Box::pin(crate::order::walk_order(svc, include_on_request))
    }

    fn place_sub_agent<'a>(
        &'a self,
        svc: &'a Services,
        (parent, parent_view): (&'a AgentId, &'a RemotePlacementView),
        child: &'a mut RemotePlacementView,
        isolated: bool,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            // A parent in the home checkout has no checkout of its own: a
            // child on the home's machine works in the home checkout too
            // (when it was placed there and is not isolated), one elsewhere
            // starts from the workspace's base, the home's last backup. An
            // isolated child starts from the home's work, pushed at launch.
            if let Some(home) = parent_view
                .home_checkout
                .clone()
                .filter(|_| !parent_view.is_unlinked())
            {
                if isolated {
                    child.home_checkout = None;
                    child.parent_work = Some(ParentWork {
                        agent_id: parent.clone(),
                        copied: None,
                        workspace: false,
                        home: Some(home),
                    });
                } else if child.node_id != parent_view.node_id {
                    child.home_checkout = None;
                }
                return Ok(());
            }
            // A parent that shares a checkout passes on that checkout's owner.
            let owner = parent_view
                .shared_checkout_of
                .clone()
                .unwrap_or_else(|| parent.clone());
            // A child waiting for a new sandbox never shares, even while
            // its parent's own sandbox is still starting (both unlinked).
            // It continues the parent's work, so it leaves the home.
            // An isolated child gets a new checkout from the same copy, also
            // on the parent's own machine (nodes.md "Isolated sub-agents").
            if isolated || child.is_unlinked() || child.node_id != parent_view.node_id {
                child.home_checkout = None;
                child.parent_work = Some(ParentWork {
                    agent_id: owner,
                    copied: None,
                    workspace: false,
                    home: None,
                });
                return Ok(());
            }
            let feature = svc.remote_feature().ok_or_else(no_node)?;
            let node = feature.node(svc, &child.node_id).await?;
            if link_protocol(&node).await? >= SHARED_CHECKOUT_PROTOCOL {
                child.shared_checkout_of = Some(owner);
                child.home_checkout = None;
            }
            Ok(())
        })
    }

    fn local_runner<'a>(
        &'a self,
        svc: &'a Services,
        provider: &'a str,
        model: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Option<String>>> {
        Box::pin(async move {
            match svc.remote_feature() {
                Some(feature) => {
                    crate::local_runner::ensure(feature, svc, Some((provider, model))).await
                }
                None => Ok(None),
            }
        })
    }

    fn backend_parent_work<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        (parent, parent_view): (&'a AgentId, &'a RemotePlacementView),
    ) -> BoxFuture<'a, Result<Option<BackendParentWork>>> {
        Box::pin(async move {
            // A parent in the home checkout has no refs of its own: the
            // sub-agent starts from the workspace, which follows the home.
            if parent_view.home_checkout.is_some() && !parent_view.is_unlinked() {
                return Ok(None);
            }
            let owner = parent_view
                .shared_checkout_of
                .clone()
                .unwrap_or_else(|| parent.clone());
            let pushed = push_parent_now(svc, &owner).await;
            let checkout = workspace_checkout(svc, workspace_id).await?;
            let remote = AgentRemote::new(workspace_id.as_str(), owner.as_str())?;
            let pins = parent_view.pins().to_vec();
            let git = crate::git_storage(svc);
            let (head, wip, submodules) = blocking(move || {
                let git = git.as_ref();
                let head = node_git::read_agent_ref(git, &checkout, &remote, AgentRef::Head)?;
                let wip = node_git::read_agent_ref(git, &checkout, &remote, AgentRef::Wip)?
                    .filter(|wip| Some(*wip) != head);
                let mut submodules = Vec::new();
                for pin in pins {
                    let Ok(module) =
                        node_git::module_repository(&checkout, &pin.path, &pin.module_key)
                    else {
                        continue;
                    };
                    let module_remote = remote.with_module(&pin.module_key)?;
                    let Some(module_head) = node_git::read_agent_ref(
                        git,
                        &module.worktree,
                        &module_remote,
                        AgentRef::Head,
                    )?
                    else {
                        continue;
                    };
                    let module_wip = node_git::read_agent_ref(
                        git,
                        &module.worktree,
                        &module_remote,
                        AgentRef::Wip,
                    )?
                    .filter(|wip| *wip != module_head);
                    submodules.push(BackendParentModule {
                        path: pin.path,
                        head: module_head.to_string(),
                        wip: module_wip.map(|wip| wip.to_string()),
                    });
                }
                Ok((
                    head.map(|head| head.to_string()),
                    wip.map(|wip| wip.to_string()),
                    submodules,
                ))
            })
            .await?;
            Ok(Some(BackendParentWork {
                agent_id: owner,
                head,
                wip,
                submodules,
                copied: if pushed {
                    ParentWorkCopy::Pushed
                } else {
                    ParentWorkCopy::LastPush
                },
            }))
        })
    }

    fn setup_output(
        &self,
        svc: &Services,
        node_id: &str,
        agent_id: &AgentId,
    ) -> Option<(String, bool)> {
        svc.remote_feature()?
            .running_node(node_id)?
            .setup_output_tail(agent_id)
    }

    fn launch<'a>(
        &'a self,
        svc: &'a Services,
        request: RemoteLaunchRequest,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            // A new cloud agent: its sandbox starts after the reply, and
            // its first turn waits for it. A local parent's sub-agent gets
            // its copy of the workspace now, as on a machine.
            if request.view.is_cloud() && request.view.is_unlinked() {
                let mut request = request;
                copy_before_start(svc, &mut request).await?;
                crate::cloud::begin_start(
                    svc,
                    &request.workspace_id,
                    &request.agent_id,
                    request.view.placement_error.as_ref(),
                )
                .await;
                return Ok(());
            }
            launch_linked(svc, request).await
        })
    }

    fn final_stop<'a>(
        &'a self,
        svc: &'a Services,
        agent_ids: &'a [AgentId],
        reason: intent_core::remote_launch::FinalStopReason,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let Some(feature) = svc.remote_feature() else {
                return;
            };
            for agent_id in agent_ids {
                feature.clear_pending_node_resume(agent_id);
            }
            // One read for the whole list, so deleting a workspace of local
            // agents costs one statement, not one per agent.
            let records = match svc.store().get_remote_agents(agent_ids).await {
                Ok(records) => records,
                Err(error) => {
                    tracing::warn!(%error, "remote agents: could not read their placements; no final stops");
                    return;
                }
            };
            for record in records {
                let agent_id = &record.agent_id;
                let node = match feature.node(svc, &record.node_id).await {
                    Ok(node) => node,
                    Err(error) => {
                        tracing::warn!(agent = %agent_id, machine = %record.node_id, %error, "remote agent: its machine is unavailable; no final stop");
                        continue;
                    }
                };
                if node.status().lease_id != record.lease_id {
                    tracing::info!(agent = %agent_id, "remote agent: placed under an ended lease; no final stop");
                    continue;
                }
                // An agent that retires itself during a turn finishes that
                // turn first, as a local agent does: stopping it now would
                // fail the turn that asked for the stop.
                let own_turn = reason == intent_core::remote_launch::FinalStopReason::AgentRetired
                    && matches!(
                        intent_core::current_caller(),
                        Some(intent_core::Caller::Agent { agent_id: caller }) if caller == *agent_id
                    );
                if own_turn {
                    let svc = svc.clone();
                    let agent_id = agent_id.clone();
                    let node_id = record.node_id.clone();
                    let lease_id = record.lease_id.clone();
                    intent_core::spawn_daemon(async move {
                        if node
                            .await_turn_before_final_stop(&agent_id, SELF_RETIRE_TURN_BOUND)
                            .await
                            && node.status().lease_id == lease_id
                        {
                            final_stop_placed(&svc, &node, &agent_id, &node_id, reason).await;
                        }
                    });
                    continue;
                }
                final_stop_placed(svc, &node, agent_id, &record.node_id, reason).await;
            }
        })
    }

    fn drain_for_purge<'a>(
        &'a self,
        svc: &'a Services,
        workspace_id: &'a WorkspaceId,
        agent_ids: &'a [AgentId],
    ) -> BoxFuture<'a, Result<intent_core::remote_launch::RemoteDrain>> {
        Box::pin(async move {
            match svc.remote_feature() {
                Some(feature) => {
                    crate::purge_drain::drain(feature, svc, workspace_id, agent_ids).await
                }
                None => {
                    intent_services::feature_api::feature_ports::UnavailableRemoteLaunch
                        .drain_for_purge(svc, workspace_id, agent_ids)
                        .await
                }
            }
        })
    }

    fn retry_setup<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        view: &'a RemotePlacementView,
    ) -> BoxFuture<'a, Result<RemoteSetupStatus>> {
        Box::pin(crate::setup_retry::retry(svc, agent_id, view))
    }

    fn machine_script_link<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Result<intent_services::feature_api::feature_ports::MachineScriptLink>> {
        Box::pin(async move {
            let record = svc
                .store()
                .get_remote_agent(agent_id)
                .await?
                .ok_or_else(|| {
                    Error::InvalidParams(format!(
                        "node-agent-unplaced: agent {agent_id} was not placed on a machine"
                    ))
                })?;
            let feature = svc.remote_feature().ok_or_else(no_node)?;
            let node = feature.node(svc, &record.node_id).await?;
            node.connect().await?;
            let link = node.current_link().ok_or_else(|| {
                Error::Internal("machine-unreachable: the machine's link closed".into())
            })?;
            let status = node.status();
            let sender = link.clone();
            Ok(
                intent_services::feature_api::feature_ports::MachineScriptLink {
                    node_id: record.node_id.clone(),
                    protocol: link.protocol(),
                    machine_name: status.node_name.clone(),
                    machine_version: status.intentd_version.clone().unwrap_or_default(),
                    send: Arc::new(move |frame| {
                        let link = sender.clone();
                        Box::pin(async move { link.send(&frame).await })
                    }),
                },
            )
        })
    }

    fn machine_skills<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        query: bool,
    ) -> BoxFuture<'a, intent_core::machine_calls::MachineSkills> {
        use intent_core::machine_calls::MachineSkills;
        Box::pin(async move {
            let Ok(Some(record)) = svc.store().get_remote_agent(agent_id).await else {
                return MachineSkills::Offline;
            };
            let Some(feature) = svc.remote_feature() else {
                return MachineSkills::Offline;
            };
            match feature.node(svc, &record.node_id).await {
                Ok(node) => node.machine_skills(query).await,
                Err(_) => MachineSkills::Offline,
            }
        })
    }

    fn machine_secret<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
        op: intent_core::machine_calls::MachineSecretOp,
    ) -> BoxFuture<'a, intent_core::machine_calls::MachineSecretAnswer> {
        use intent_core::machine_calls::{MachineSecretAnswer, MachineSecretOp};
        Box::pin(async move {
            let forget = match &op {
                MachineSecretOp::Forget { name } => Some(name.clone()),
                MachineSecretOp::Put { .. } | MachineSecretOp::List => None,
            };
            let node = match svc.store().get_remote_agent(agent_id).await {
                Ok(Some(record)) => match svc.remote_feature() {
                    Some(feature) => match feature.node(svc, &record.node_id).await {
                        Ok(node) if node.status().lease_id == record.lease_id => Some(node),
                        _ => None,
                    },
                    None => None,
                },
                _ => None,
            };
            match node {
                Some(node) => node.machine_secret(agent_id, op, MACHINE_SECRET_WAIT).await,
                // No machine to reach: a forget has nothing left to drop.
                None if forget.is_some() => MachineSecretAnswer::Forgotten(false),
                None => MachineSecretAnswer::Offline,
            }
        })
    }

    fn runtime<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Result<Arc<RemoteRuntime>>> {
        Box::pin(async move {
            let mut record = svc.store().get_remote_agent(agent_id).await?;
            // A cloud agent whose sandbox is starting (or gone) waits for
            // it; a message sent meanwhile runs once it is linked.
            if record.is_none() {
                let session = svc.store().get_agent_session_summary(agent_id).await?;
                if RemotePlacementView::from_metadata(session.metadata.as_ref())
                    .is_some_and(|view| view.is_cloud())
                {
                    crate::cloud::wait_linked(svc, agent_id).await?;
                    record = svc.store().get_remote_agent(agent_id).await?;
                }
            }
            let record = record.ok_or_else(|| {
                Error::InvalidParams(format!(
                    "node-agent-unplaced: agent {agent_id} was not placed on the execution node"
                ))
            })?;
            let feature = svc.remote_feature().ok_or_else(no_node)?;
            // Held until the runtime is attached, so a replacement or removal
            // of the machine either sees this agent or happens first.
            let _lifecycle = feature.lifecycle(&record.node_id).await;
            let node = feature.node_locked(svc, &record.node_id).await?;
            let status = node.status();
            if record.lease_id != status.lease_id {
                return Err(Error::InvalidParams(format!(
                    "node-agent-unplaced: agent {agent_id} runs under a lease this daemon no longer holds"
                )));
            }
            let session = svc.store().get_agent_session_summary(agent_id).await?;
            let mut view = RemotePlacementView::from_metadata(session.metadata.as_ref())
                .ok_or_else(|| {
                    Error::InvalidParams(format!(
                        "node-agent-unplaced: agent {agent_id} has no remote placement"
                    ))
                })?;
            let provider = session.provider.clone().unwrap_or_default();
            // Resolved at every start, so the node runs with the profile's
            // current values; an unresolvable profile fails the start.
            let target = if view.is_cloud() {
                intent_services::RemoteTarget::Cloud
            } else {
                intent_services::RemoteTarget::Machine
            };
            // The launch rules again: a configuration unmarked since
            // placement is refused, and an unmarked Default sends nothing.
            let plan = svc.remote_launch_plan(&provider, target).await?;
            let machine_sign_in = plan.machine_sign_in;
            let profile_env = plan
                .env
                .map(|profile| LaunchProfileEnv(profile.to_node_wire()));
            let agent_features =
                remote_launch_agent_features(&svc.session_agent_features(&session))?;
            let is_sub_agent = session.parent_agent_id.is_some() || session.is_background;
            // A prepared agent (its pins captured, possibly none) gets
            // `checkout` on every protocol 10 launch, and never starts below
            // 10 when its workspace needs a prepared checkout. An agent
            // placed before pins were captured, or any agent while this
            // build does not offer the prepared checkout, starts as before.
            // A sub-agent sharing its parent's checkout (nodeProtocol 13)
            // gets no checkout of its own.
            let home = crate::homes::current_home_checkout(svc, &record, &view).await?;
            if let Some(home_ref) = &home {
                // Ensure the home checkout exists on the machine before the
                // launch asks `home_checkout_for` for it (e.g. immediately
                // after `workspace.create` or an auto-unarchive re-homing).
                crate::homes::open_home_on_node(
                    svc,
                    &node,
                    &record.workspace_id,
                    &home_ref.home_id,
                )
                .await?;
            }
            if home.is_none() && view.home_checkout.is_some() {
                crate::homes::leave_moved_home(svc, &record, &mut view).await?;
            }
            let checkout_of = view.shared_checkout_of.clone();
            if checkout_of.is_some() {
                let protocol = link_protocol(&node).await?;
                if protocol < SHARED_CHECKOUT_PROTOCOL {
                    return Err(Error::InvalidParams(format!(
                        "node-link-protocol: \"{}\" speaks nodeProtocol {protocol}; this sub-agent works in its parent's checkout there, which needs {SHARED_CHECKOUT_PROTOCOL}",
                        view.node_name
                    )));
                }
            }
            let checkout = if checkout_of.is_some() || home.is_some() {
                None
            } else if view.submodules.is_some() && node.offers_prepared_checkout() {
                let protocol = link_protocol(&node).await?;
                let setup = svc
                    .remote_setup_command(&record.workspace_id, &view)
                    .await?;
                if needs_prepared_checkout(view.pins(), setup.as_ref()) {
                    if let Err(error) = require_prepared_checkout(&node, protocol) {
                        record_refused_start(svc, &record.workspace_id, agent_id, &error).await;
                        return Err(error);
                    }
                }
                (protocol >= PREPARED_CHECKOUT_PROTOCOL).then(|| PreparedCheckout {
                    submodules: view.pins().to_vec(),
                    setup,
                })
            } else {
                None
            };
            if checkout.is_some() && view.setup.is_none() {
                record_setup_pending(svc, &record.workspace_id, agent_id).await;
            }
            // Only with a checkout of the agent's own: a home or a shared
            // checkout is never new.
            let warm = if checkout.is_some() {
                svc.remote_warm_command(&record.workspace_id).await
            } else {
                None
            };
            // The user's MCP servers, proxied to this daemon's hub, only on a
            // link that has them; an older machine would start without them
            // anyway (its instructions say so).
            let mcp_proxies = if link_protocol(&node).await? >= MCP_PROXY_PROTOCOL {
                svc.remote_mcp_proxies(&record.workspace_id).await
            } else {
                Vec::new()
            };
            // The same call that puts the condensed reference in the
            // instructions, so the compact description never points at a
            // missing section.
            let compact_tool_descriptions =
                intent_providers::find_provider(intent_providers::base_provider_id(&provider))
                    .is_some_and(|entry| entry.truncates_tool_descriptions);
            let checkout_dir = workspace_checkout(svc, &record.workspace_id).await?;
            // Every agent commits as one on this backend would: resolved
            // from the workspace checkout's config at each start.
            let git_identity = git_identity(checkout_dir.clone()).await;
            let repo_key = blocking(move || node_git::repo_key(&checkout_dir)).await?;
            // Only a top-level agent gets the workspace branch and `origin`:
            // in its own checkout, or in the workspace's home (dropped by the
            // connector on a link before nodeProtocol 23). With them, its
            // checkout's GitHub submodules get their `origin`.
            let forge = if is_sub_agent || checkout_of.is_some() {
                None
            } else {
                forge_launch(svc, &record.workspace_id).await
            };
            let forge_modules = match &forge {
                Some(forge) => {
                    let pins = if home.is_some() {
                        checkout_base(svc, &record.workspace_id)
                            .await
                            .map(|base| base.submodules)
                    } else {
                        Ok(view.pins().to_vec())
                    };
                    match pins {
                        Ok(pins) => {
                            forge_modules(
                                svc,
                                &record.workspace_id,
                                (&forge.remote_url, forge.gitlab.as_deref()),
                                pins,
                            )
                            .await
                        }
                        Err(error) => {
                            tracing::warn!(agent = %agent_id, %error, "no submodule origins: the checkout's pins are unreadable");
                            Vec::new()
                        }
                    }
                }
                None => Vec::new(),
            };
            // A first launch, or one on the machine of the last, says nothing.
            let new_machine = view
                .launched_on
                .as_deref()
                .is_some_and(|last| last != record.node_id)
                .then(|| MachineName(status.node_name.clone()));
            // Read before the disk-resume mark is taken: a dial that fails
            // here leaves the mark for the spawn's retry.
            let protocol = link_protocol(&node).await?;
            // A machine that keeps only its disk started again since this
            // agent last ran there (a Northflank resume or restart).
            // Taken on every launch, so a mark never outlives the machine.
            let disk_resumed = feature.cloud.take_disk_resumed(agent_id.as_str());
            let resumed_from_disk = new_machine.is_none() && disk_resumed;
            // A launch of a new process: a later not-running stop answer
            // owes its exit record again.
            node.launching(agent_id);
            // A sub-agent reaches GitHub through this backend (nodeProtocol
            // 17); the connector drops it on an older link.
            let (forge_fetch, forge_fetch_modules) = if is_sub_agent
                || checkout_of.is_some()
                || home.is_some()
            {
                // Submodule entries never fail a launch: without pins
                // the sub-agent gets none.
                let pins = checkout_pins(svc.store(), agent_id)
                        .await
                        .unwrap_or_else(|error| {
                            tracing::warn!(agent = %agent_id, %error, "no submodule forge fetch: the checkout's pins are unreadable");
                            Vec::new()
                        });
                forge_fetch_launch(svc, &record.workspace_id, pins)
                    .await
                    .map_or((None, Vec::new()), |(root, modules)| (Some(root), modules))
            } else {
                (None, Vec::new())
            };
            // The provider session `_meta` a local session gets (for Claude
            // Code its instructions as the system prompt and the native-tool
            // denylist), on a link that has it; below, the instructions ride
            // the first prompt. `load` rides on a disk resume or a relaunch on
            // the same machine (so `session/load` restores the recorded
            // provider session); first launches, moves to another machine, and
            // remote identity switches (quota failover, timed return home,
            // model switch) omit it so the node opens a fresh session instead
            // of reloading the previous account's session alongside head's
            // replayed history.
            let same_machine_relaunch =
                view.launched_on.as_deref() == Some(record.node_id.as_str());
            let load_recorded_session = (resumed_from_disk || same_machine_relaunch)
                && !svc.remote_identity_switch_pending(agent_id, &session);
            let session_meta = if protocol >= SESSION_META_PROTOCOL {
                svc.remote_session_meta(agent_id).await.map(|mut meta| {
                    if !load_recorded_session {
                        meta.load = None;
                    }
                    meta
                })
            } else {
                None
            };
            let workspace_title = svc
                .store()
                .get_workspace(&record.workspace_id)
                .await
                .ok()
                .map(|workspace| workspace.title);
            // A run the machine kept across a restart keeps the account it
            // launched with: only a fresh launch records this one's.
            let reattach = node.reattaches(agent_id);
            let workspace_id = record.workspace_id.clone();
            if !reattach && view.placement_error.is_some() {
                match crate::view::update(svc.store(), &workspace_id, agent_id, |current| {
                    current.placement_error = None;
                })
                .await
                {
                    Ok(true) => {
                        svc.publish_agent_placement_changed(&workspace_id, agent_id)
                            .await;
                    }
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(agent = %agent_id, %error, "remote launch: could not clear the prior placement error");
                    }
                }
            }
            let runtime = node
                .launch(LaunchCommand {
                    agent_id: agent_id.clone(),
                    workspace_id: record.workspace_id,
                    provider: intent_providers::base_provider_id(&provider).to_owned(),
                    model: session.model.clone(),
                    reasoning_effort: session.reasoning_effort.as_deref().map(Into::into),
                    base_commit: view.base_commit,
                    repo_key,
                    profile_env,
                    agent_features,
                    is_sub_agent,
                    checkout,
                    mcp_proxies,
                    compact_tool_descriptions,
                    checkout_of: home
                        .map(intent_core::node_link::CheckoutOf::Home)
                        .or_else(|| checkout_of.map(Into::into)),
                    forge,
                    forge_modules,
                    forge_fetch,
                    forge_fetch_modules,
                    git_identity,
                    new_machine,
                    resumed_from_disk,
                    load_recorded_session: Some(load_recorded_session),
                    // Every launch, relaunches included: the machine builds
                    // the agent's `workspace_api` description for the version
                    // the local path would serve this stamp.
                    harness_version: Some(
                        harness::launch_harness_version(session.harness_version.as_str()).into(),
                    ),
                    session_meta,
                    warm,
                    // Every launch, so a rename shows on the machine after
                    // the next one.
                    labels: LaunchLabels::new(Some(&session.name), workspace_title.as_deref()),
                })
                .await?;
            if reattach {
                // A run kept across a backend restart holds the session its
                // launch opened: no first-prompt copy when that one had the
                // instructions.
                if session_prompt_recorded(&session) {
                    runtime.set_session_prompt();
                }
            } else {
                if let Err(error) =
                    crate::view::update(svc.store(), &workspace_id, agent_id, |view| {
                        view.launched_machine_sign_in = Some(machine_sign_in);
                    })
                    .await
                {
                    tracing::warn!(agent = %agent_id, %error, "remote launch: could not record its sign-in");
                }
                let delivered = intent_core::agent_runtime::AgentRuntime::session_has_system_prompt(
                    runtime.as_ref(),
                );
                if let Err(error) = svc
                    .store()
                    .set_agent_session_metadata_key(
                        &workspace_id,
                        agent_id,
                        SESSION_PROMPT_KEY,
                        if delivered { "true" } else { "false" },
                        None,
                        None,
                    )
                    .await
                {
                    tracing::warn!(agent = %agent_id, %error, "remote launch: could not record where its instructions went");
                }
            }
            Ok(runtime as Arc<RemoteRuntime>)
        })
    }

    fn remote_machines<'a>(
        &'a self,
        svc: &'a Services,
        method: &'static str,
        params: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        Box::pin(async move {
            let feature = svc.remote_feature().ok_or_else(no_node)?;
            crate::methods::call(feature, svc, method, params).await
        })
    }

    fn cloud_machines<'a>(
        &'a self,
        svc: &'a Services,
        method: &'static str,
        params: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value>> {
        Box::pin(crate::cloud::call(svc, method, params))
    }

    fn note_node_restart_interrupted<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async move {
            let feature = svc.remote_feature()?;
            let node_id = match svc.store().get_remote_agent(agent_id).await {
                Ok(Some(record)) => record.node_id,
                _ => svc
                    .store()
                    .get_agent_session_summary(agent_id)
                    .await
                    .ok()
                    .and_then(|s| RemotePlacementView::from_metadata(s.metadata.as_ref()))
                    .map(|v| v.node_id)?,
            };
            feature.note_pending_node_resume(&node_id, agent_id);
            if let Some(node) = feature.running_node(&node_id) {
                let shutdown_gen = node.take_shutdown_exit_generation(agent_id);
                let current_gen = node.current_link().map(|l| l.binding().generation.0);
                if let (Some(at), Some(now)) = (shutdown_gen, current_gen) {
                    if now > at {
                        return Some(node_id);
                    }
                }
                if current_gen.is_none() {
                    node.wake();
                }
            }
            None
        })
    }

    fn clear_node_restart_interrupted(&self, svc: &Services, agent_id: &AgentId) {
        if let Some(feature) = svc.remote_feature() {
            feature.clear_pending_node_resume(agent_id);
        }
    }

    fn clear_node_restart_interrupted_on_machine(
        &self,
        svc: &Services,
        machine_id: &str,
        agent_id: &AgentId,
    ) {
        if let Some(feature) = svc.remote_feature() {
            feature.clear_pending_node_resume_on_machine(machine_id, agent_id);
        }
    }

    fn remote_resume_readiness<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, intent_services::feature_api::feature_ports::RemoteResumeReadiness> {
        use intent_core::machines::{CloudSandboxState, RemoteMachineState};
        use intent_services::feature_api::feature_ports::RemoteResumeReadiness;

        Box::pin(async move {
            let Some(feature) = svc.remote_feature() else {
                return RemoteResumeReadiness::Ready;
            };
            let Ok(Some(record)) = svc.store().get_remote_agent(agent_id).await else {
                feature.clear_pending_startup_resume(agent_id);
                return RemoteResumeReadiness::Ready;
            };
            let Ok(Some(row)) = svc.store().get_exposed_machine(&record.node_id).await else {
                feature.clear_pending_startup_resume(agent_id);
                return RemoteResumeReadiness::Ready;
            };
            if matches!(
                row.state,
                RemoteMachineState::Revoked | RemoteMachineState::UpdateRequired
            ) {
                feature.clear_pending_startup_resume(agent_id);
                return RemoteResumeReadiness::Ready;
            }
            if row
                .cloud
                .as_ref()
                .is_some_and(|cloud| cloud.state != CloudSandboxState::Running)
            {
                feature.clear_pending_startup_resume(agent_id);
                return RemoteResumeReadiness::Ready;
            }
            let Ok(node) = feature.node(svc, &record.node_id).await else {
                feature.clear_pending_startup_resume(agent_id);
                return RemoteResumeReadiness::Ready;
            };
            if node.status().lease_id != record.lease_id {
                node.clear_pending_startup_resume(agent_id);
                return RemoteResumeReadiness::Ready;
            }
            if node.is_link_replayed() {
                node.clear_pending_startup_resume(agent_id);
                return RemoteResumeReadiness::Ready;
            }
            node.note_pending_startup_resume(agent_id);
            RemoteResumeReadiness::WaitingForReconnect
        })
    }

    fn prepare_interrupted_resume<'a>(
        &'a self,
        svc: &'a Services,
        agent_id: &'a AgentId,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let Ok(Some(record)) = svc.store().get_remote_agent(agent_id).await else {
                return;
            };
            let Some(feature) = svc.remote_feature() else {
                return;
            };
            let Ok(node) = feature.node(svc, &record.node_id).await else {
                return;
            };
            if node.status().lease_id != record.lease_id {
                return;
            }
            node.prepare_interrupted_resume(agent_id).await;
        })
    }

    fn clear_pending_startup_resume(&self, svc: &Services, agent_id: &AgentId) {
        if let Some(feature) = svc.remote_feature() {
            feature.clear_pending_startup_resume(agent_id);
        }
    }
}

/// Session metadata key: whether the agent's current run on its machine got
/// its instructions as the provider session's system prompt (nodeProtocol
/// 21), so a run reattached after a backend restart gets no second copy.
const SESSION_PROMPT_KEY: &str = "remoteSessionPrompt";

fn session_prompt_recorded(session: &intent_core::AgentSession) -> bool {
    session
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get(SESSION_PROMPT_KEY))
        .and_then(serde_json::Value::as_str)
        == Some("true")
}

/// Longest an agent that retired itself during a turn keeps running for
/// that turn before its machine stops it.
const SELF_RETIRE_TURN_BOUND: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// Send placed agent `agent_id` its final stop on `node`; the agent a cloud
/// sandbox was started for also takes the sandbox with it, unless the
/// sandbox holds a workspace's home.
pub(crate) async fn final_stop_placed(
    svc: &Services,
    node: &crate::Node,
    agent_id: &AgentId,
    node_id: &str,
    reason: intent_core::remote_launch::FinalStopReason,
) {
    node.final_stop(agent_id, reason).await;
    // The agent a sandbox was started for ends for good: its sub-agents
    // there get final stops too, then the sandbox goes, unless it holds a
    // workspace's home (nodes.md "Cloud homes" 1).
    crate::cloud::home::release(svc, node_id, Some(agent_id)).await;
}

/// Encode `AgentFeaturesSettings` for `LaunchCommand.agent_features`.
///
/// Remote nodes deserialize `agent_features` into `AgentFeaturesSettings`,
/// which carries `#[serde(deny_unknown_fields)]`. Omit `crossWorkspaceSearch`
/// (whose access enforcement and prompt hint run on head) so launches against
/// older remote nodes continue to succeed without a protocol bump.
pub(crate) fn remote_launch_agent_features(
    features: &intent_core::settings_file::AgentFeaturesSettings,
) -> Result<serde_json::Value> {
    let mut value = serde_json::to_value(features)
        .map_err(|e| Error::Internal(format!("encode the agent's features: {e}")))?;
    if let Some(map) = value.as_object_mut() {
        map.remove("crossWorkspaceSearch");
    }
    Ok(value)
}
