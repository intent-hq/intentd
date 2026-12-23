//! `ws.workspace.*` bindings (WSAPI-5).
//!
//! Extends the WSAPI-2 `workspace.info` proof point with the reference
//! `ws-workspace-api.ts` surface. Methods without a backing daemon RPC
//! (`context`, `referenceDocs`, `emitNotification`, and the timeline data
//! source itself) surface a clear "not yet available in port" error so the
//! JS caller sees why the binding cannot resolve, instead of inventing
//! behavior.

use std::sync::Arc;

use intent_core::placement::{AgentPlacement, PlacementTarget};
use intent_core::{
    AgentId, AgentStatus, ConversationProjection, Error, GitRemoteUrl, RepoRef, WorkspaceApi,
    WorkspaceCreate, WorkspaceCreateOrigin, WorkspaceId, WorkspaceStatus, WorkspaceUpdate,
    PROPOSAL_OUTCOME_APPLIED, PROPOSAL_OUTCOME_DISMISSED, WORKSPACE_STATUS_MESSAGE_MAX_LENGTH,
};
use serde_json::{json, Value};

use super::app::proposal::PROPOSAL_RESOURCE_MIME_TYPE;
use super::{map_err, opt_strict_bool, req_str, strip_agent_hidden_fields};

pub(crate) const PRELUDE: &str = r"
    globalThis.ws = globalThis.ws || {};
    ws.workspace = {
        info: () => host({ method: 'workspace.info' }),
        details: () => host({ method: 'workspace.details' }),
        setTitle: (title, opts) =>
            host({ method: 'workspace.setTitle', args: { ...(opts || {}), title } }),
        setStatusMessage: (statusMessage, opts) =>
            host({
                method: 'workspace.setStatusMessage',
                args: { ...(opts || {}), statusMessage },
            }),
        setStatusImage: (image) =>
            host({ method: 'workspace.setStatusImage', args: { image } }),
        setAgentName: (name) => host({ method: 'workspace.setAgentName', args: { name } }),
        getPrimaryClient: () => host({ method: 'workspace.getPrimaryClient' }),
        setPrimaryClient: (clientId) =>
            host({ method: 'workspace.setPrimaryClient', args: { clientId } }),
        archive: () => host({ method: 'workspace.archive' }),
        unarchive: () => host({ method: 'workspace.unarchive' }),
        proposeSibling: (params) =>
            host({ method: 'workspace.proposeSibling', args: params || {} }),
        applyProposal: (proposalId, options) =>
            host({ method: 'workspace.applyProposal', args: { proposalId, options } }),
        context: () => host({ method: 'workspace.context' }),
        timeline: (limit, type) =>
            host({ method: 'workspace.timeline', args: { limit, type } }),
        referenceDocs: (topic) =>
            host({ method: 'workspace.referenceDocs', args: { topic } }),
        emitNotification: (topic, message, metadata) =>
            host({ method: 'workspace.emitNotification', args: { topic, message, metadata } }),
    };
";

/// `ws.workspace.retrySetup()`, installed only for a remote agent that can
/// use it ([`intent_core::WorkspaceApi::offers_setup_retry`]).
pub(crate) const RETRY_SETUP_PRELUDE: &str =
    "\n    ws.workspace.retrySetup = () => host({ method: 'workspace.retrySetup' });\n";

/// The `ws.help("workspace")` line of `ws.workspace.retrySetup()`, added
/// only for a remote agent that can use it
/// ([`intent_core::WorkspaceApi::offers_setup_retry`]).
pub(crate) const RETRY_SETUP_HELP: &str = "  ws.workspace.retrySetup() → { state, exitCode?, error?, startedAt?, finishedAt?, output? }  // Run the workspace setup script again in your own checkout on this machine after it failed there (fix the cause first). Waits for the result within the call and returns the last 4 KiB of its `output`; `state: \"running\"` means it is still running, so call it again to keep waiting. `ws.workspace.details().setupStatus` follows the run. A refusal starts with its code: `setup-retry-not-failed`, `setup-retry-shared-checkout` (a sub-agent in its parent's checkout), `setup-retry-no-script`, `agent-not-running`, `machine-update-required`.";

const PROPOSE_SIBLING_PRELUDE: &str = "        proposeSibling: (params) =>\n            host({ method: 'workspace.proposeSibling', args: params || {} }),\n";
const APPLY_PROPOSAL_PRELUDE: &str = "        applyProposal: (proposalId, options) =>\n            host({ method: 'workspace.applyProposal', args: { proposalId, options } }),\n";

pub(crate) fn prelude_for(is_sub_agent: bool) -> String {
    if is_sub_agent {
        PRELUDE
            .replacen(PROPOSE_SIBLING_PRELUDE, "", 1)
            .replacen(APPLY_PROPOSAL_PRELUDE, "", 1)
    } else {
        PRELUDE.to_string()
    }
}

pub(crate) async fn dispatch(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    method: &str,
    args: &Value,
) -> Result<Value, String> {
    match method {
        "info" => info(api, ws).await,
        "details" => details(api, ws).await,
        "setTitle" => set_title(api, ws, args).await,
        "setStatusMessage" => set_status_message(api, ws, args).await,
        "setStatusImage" => set_status_image(api, ws, args).await,
        "setAgentName" => set_agent_name(api, caller_agent_id, args).await,
        "getPrimaryClient" => get_primary_client(api, ws).await,
        "setPrimaryClient" => set_primary_client(api, ws, args).await,
        "archive" => archive(api, ws, caller_agent_id).await,
        "unarchive" => unarchive(api, ws).await,
        "retrySetup" => retry_setup(api, ws, caller_agent_id).await,
        "proposeSibling" => propose_sibling(api, ws, caller_agent_id, args).await,
        "applyProposal" => apply_proposal(api, ws, caller_agent_id, args).await,
        "context" => {
            Err("ws.workspace.context is not yet available in this daemon port".to_string())
        }
        "timeline" => {
            Err("ws.workspace.timeline is not yet available in this daemon port".to_string())
        }
        "referenceDocs" => {
            Err("ws.workspace.referenceDocs is not yet available in this daemon port".to_string())
        }
        "emitNotification" => Err(
            "ws.workspace.emitNotification is not yet available in this daemon port".to_string(),
        ),
        other => Err(format!("host: unknown method `workspace.{other}`")),
    }
}

const SIBLING_PROPOSAL_ALLOWED_KEYS: &[&str] = &[
    "title",
    "initialPrompt",
    "specialist",
    "baseRef",
    "repository",
];

fn strict_non_empty_string(
    args: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<String, String> {
    match args.get(key) {
        Some(Value::String(value)) if !value.trim().is_empty() => Ok(value.trim().to_string()),
        Some(_) => Err(format!("{key} must be a non-empty string")),
        None => Err(format!("{key} is required and must be a non-empty string")),
    }
}

fn strict_optional_string(
    args: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<String>, String> {
    match args.get(key) {
        None => Ok(None),
        Some(Value::String(value)) if !value.trim().is_empty() => {
            Ok(Some(value.trim().to_string()))
        }
        Some(_) => Err(format!("{key} must be a non-empty string when provided")),
    }
}

fn new_sibling_idempotency_key() -> String {
    format!("sibling-workspace-{}", uuid::Uuid::new_v4())
}

/// How a sibling proposal provisions its checkout on Apply.
#[derive(Debug, PartialEq, Eq)]
enum SiblingCheckout {
    /// Linked worktree (or `CoW` copy) of the caller's source repository.
    Worktree,
    /// Worktree although `origin` is the caller's GitHub repository: the base
    /// ref is local-only, so a clone would not have it.
    WorktreeForLocalBaseRef,
    /// Standalone checkout hydrated from the repo cache of the GitHub `origin`.
    GithubClone,
}

/// The GitHub repository the source repo's `origin` names (HTTPS or SSH,
/// strict `github.com`), or `None` without a readable GitHub `origin`.
fn sibling_github_origin(repo_path: &std::path::Path) -> Option<RepoRef> {
    intent_git::remote::origin_url(repo_path)
        .ok()
        .flatten()
        .and_then(|url| GitRemoteUrl::parse(&url))
        .and_then(|url| url.github_repo())
}

/// Clone when `origin` is the caller row's own GitHub repository
/// (`row_repo`, case-insensitive `RepoRef` identity). Requiring the row's
/// identity keeps the clone a `crossWorkspace.*` sibling of its parent — the
/// clone no longer shares `repositoryPath`, so the owner/name pair is the only
/// remaining link — and keeps the persisted identity consistent with
/// `githubUrl` (a fork / renamed `origin` stays a worktree). The resolved
/// `base_ref` (named or the default branch) must also have a
/// `refs/remotes/origin/<ref>`: a ref that resolves only locally would be
/// missing from the clone. A ref that resolves nowhere keeps the clone (Apply
/// fails the same way either way, and pushing the ref later fixes it).
fn sibling_checkout(
    repo_path: &std::path::Path,
    row_repo: Option<&RepoRef>,
    base_ref: &str,
    base_ref_resolves_locally: bool,
) -> SiblingCheckout {
    let Some(row_repo) = row_repo else {
        return SiblingCheckout::Worktree;
    };
    if sibling_github_origin(repo_path).as_ref() != Some(row_repo) {
        return SiblingCheckout::Worktree;
    }
    let canonical = intent_git::refs::canonicalise_base_ref(base_ref);
    let on_origin = intent_git::remote::remote_tracking_exists(repo_path, "origin", &canonical)
        .unwrap_or(false);
    if !on_origin && base_ref_resolves_locally {
        return SiblingCheckout::WorktreeForLocalBaseRef;
    }
    SiblingCheckout::GithubClone
}

fn github_https_url(repo: &RepoRef) -> String {
    format!("https://github.com/{}/{}", repo.owner, repo.name)
}

/// Where the caller runs, as the closed placement object a proposal stamps
/// (PROTOCOL §5.1 "Proposer placement"): the backend, its machine, or a new
/// sandbox from its E2B entry. `None` without `remoteInitialAgent`, for an
/// unknown caller, or a remote caller not yet bound to a machine.
fn proposer_placement_from_lite(
    api: &Arc<dyn WorkspaceApi>,
    lite: Option<&intent_core::AgentLite>,
) -> Option<AgentPlacement> {
    if !api.remote_machines_capability() {
        return None;
    }
    let lite = lite?;
    let node_id = lite.node_id.clone().filter(|id| !id.is_empty());
    match lite.placement.as_ref() {
        Some(placed) if placed.target == Some(PlacementTarget::E2b) => Some(AgentPlacement {
            target: Some(PlacementTarget::E2b),
            cloud_machine_id: placed.cloud_machine_id.clone(),
            ..AgentPlacement::default()
        }),
        placed if placed.is_some() || node_id.is_some() => node_id.map(|id| AgentPlacement {
            target: Some(PlacementTarget::Remote),
            node_id: Some(id),
            ..AgentPlacement::default()
        }),
        _ => Some(AgentPlacement {
            target: Some(PlacementTarget::Local),
            ..AgentPlacement::default()
        }),
    }
}

fn push_proposal_warning(proposal: &mut Value, warning: String) {
    let Some(preview) = proposal.get_mut("preview").and_then(Value::as_object_mut) else {
        return;
    };
    let warnings = preview
        .entry("warnings".to_string())
        .or_insert_with(|| Value::Array(Vec::new()));
    if let Some(arr) = warnings.as_array_mut() {
        arr.push(Value::String(warning));
    }
}

pub(crate) fn merge_proposal_result_fields(
    result: &mut Value,
    fields: &serde_json::Map<String, Value>,
) {
    if fields.is_empty() {
        return;
    }
    if let Some(obj) = result.as_object_mut() {
        for (k, v) in fields {
            obj.insert(k.clone(), v.clone());
        }
    }
    if let Some(text) = result
        .get_mut("__mcpContentItems")
        .and_then(Value::as_array_mut)
        .and_then(|items| items.first_mut())
        .and_then(|item| item.get_mut("text"))
    {
        if let Some(mut body) = text
            .as_str()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
        {
            if let Some(obj) = body.as_object_mut() {
                for (k, v) in fields {
                    obj.insert(k.clone(), v.clone());
                }
            }
            *text = json!(serde_json::to_string_pretty(&body).unwrap_or_else(|_| "{}".to_string()));
        }
    }
}

pub(crate) fn record_auto_approve_fallback(
    proposal: &mut Value,
    error: &str,
    fields: &mut serde_json::Map<String, Value>,
) {
    push_proposal_warning(
        proposal,
        format!("Auto-approve failed: {error}. Review and click Apply to retry."),
    );
    fields.insert("autoApproved".to_string(), json!(false));
    fields.insert("autoApproveError".to_string(), json!(error));
}

/// Automatically create the proposed workspace using workspace and daemon
/// defaults when the proposing agent has `autoApproveProposedWorkspaces` on.
/// On success (or post-commit `launch-failed`), stamps `proposal.autoApproved`
/// and records the applied resolution without delivering a user-applied wake.
/// On pre-commit failure, leaves the proposal pending with a preview warning.
pub(crate) async fn try_auto_approve_workspace_create(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: &AgentId,
    proposal: &mut Value,
    mut input: WorkspaceCreate,
    idempotency_key: String,
) -> serde_json::Map<String, Value> {
    let mut fields = serde_json::Map::new();
    let Some(proposal_id) = proposal_identity(proposal).map(str::to_string) else {
        record_auto_approve_fallback(proposal, "proposal has no stable identity", &mut fields);
        return fields;
    };
    input.origin_request = None;
    input.origin = Some(WorkspaceCreateOrigin::Proposal {
        proposal_id: proposal_id.clone(),
        agent_id: caller.clone(),
        source_workspace_id: ws.clone(),
    });
    let fallback_title = input.title.clone().unwrap_or_default();
    match api.create_workspace(input, Some(idempotency_key)).await {
        Ok(created) => {
            proposal["autoApproved"] = json!(true);
            let resolve_warning = match api
                .agent_record_auto_approved_proposal(
                    ws.clone(),
                    caller.clone(),
                    proposal_id.clone(),
                    created.workspace.id.clone(),
                )
                .await
            {
                Ok(()) => None,
                Err(e) => Some(format!(
                    "workspace {} was created (auto-approved) but the proposal could not be marked applied: {e}; link it for the user with `workspace.markdownLink`",
                    created.workspace.id.as_str()
                )),
            };
            let mut ws_json = json!({
                "id": created.workspace.id.as_str(),
                "title": created.workspace.title,
                "branch": created.workspace.branch,
                "path": created.workspace.effective_path(),
            });
            super::insert_workspace_links(&mut ws_json);
            fields.insert("autoApproved".to_string(), json!(true));
            fields.insert("outcome".to_string(), json!(PROPOSAL_OUTCOME_APPLIED));
            fields.insert("workspace".to_string(), ws_json);
            if let Some(mut agent) = created.initial_agent {
                strip_agent_hidden_fields(&mut agent);
                fields.insert("initialAgent".to_string(), agent);
            }
            if let Some(warning) = resolve_warning {
                fields.insert("resolveWarning".to_string(), json!(warning));
            }
            fields
        }
        Err(error) => {
            let data = structured_error_data(&error);
            let code = data
                .as_ref()
                .and_then(|d| d.get("code"))
                .and_then(Value::as_str)
                .map(str::to_string);
            let message = map_err(error);
            if let (Some(data), Some("launch-failed")) = (data.as_ref(), code.as_deref()) {
                if let Some(workspace_id) = data
                    .get("workspaceId")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                {
                    let cause_code = data
                        .pointer("/cause/code")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown");
                    proposal["autoApproved"] = json!(true);
                    let resolve_warning = match api
                        .agent_record_auto_approved_proposal(
                            ws.clone(),
                            caller.clone(),
                            proposal_id.clone(),
                            WorkspaceId::from_string(workspace_id),
                        )
                        .await
                    {
                        Ok(()) => None,
                        Err(e) => Some(format!(
                            "workspace {workspace_id} was created (auto-approved) but the proposal could not be marked applied: {e}"
                        )),
                    };
                    let mut ws_json = json!({
                        "id": workspace_id,
                        "title": fallback_title,
                    });
                    super::insert_workspace_links(&mut ws_json);
                    let (_, markdown_link) = super::workspace_links(workspace_id, &fallback_title);
                    fields.insert("autoApproved".to_string(), json!(true));
                    fields.insert("outcome".to_string(), json!(PROPOSAL_OUTCOME_APPLIED));
                    fields.insert("workspace".to_string(), ws_json);
                    fields.insert(
                        "launchError".to_string(),
                        json!(format!(
                            "launch-failed ({cause_code}): {message} Workspace {workspace_id} was created, \
                             but its first agent did not start. Do not propose or apply this again; \
                             tell the user and link the workspace as {markdown_link}."
                        )),
                    );
                    if let Some(warning) = resolve_warning {
                        fields.insert("resolveWarning".to_string(), json!(warning));
                    }
                    return fields;
                }
            }
            let formatted = match (
                code.as_deref(),
                data.as_ref()
                    .and_then(|d| d.get("reason"))
                    .and_then(Value::as_str),
            ) {
                (Some(code), Some(reason)) => format!("{code} ({reason}): {message}"),
                (Some(code), None) => format!("{code}: {message}"),
                (None, _) => message,
            };
            record_auto_approve_fallback(proposal, &formatted, &mut fields);
            fields
        }
    }
}

pub(crate) fn caller_can_auto_approve_proposals(lite: &intent_core::AgentLite) -> bool {
    lite.auto_approve_proposed_workspaces
        && !lite.metadata.is_background
        && lite.parent_agent_id.is_none()
        && lite.metadata.created_by_agent_id.is_none()
}

fn build_workspace_create_from_proposal(proposal: &Value) -> Result<WorkspaceCreate, String> {
    let mut params = proposal
        .get("payload")
        .and_then(|p| p.get("params"))
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| "proposal has no payload.params object".to_string())?;
    if let Some(stamp) = proposal.get("placement").filter(|p| p.is_object()) {
        if let Some(initial_agent) = params
            .get_mut("initialAgent")
            .and_then(Value::as_object_mut)
        {
            initial_agent.insert("placement".to_string(), stamp.clone());
        }
    }
    serde_json::from_value(Value::Object(params))
        .map_err(|e| format!("invalid proposal params: {e}"))
}

async fn propose_sibling(
    api: &Arc<dyn WorkspaceApi>,
    workspace_id: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let params = args
        .as_object()
        .ok_or_else(|| "proposeSibling requires one options object".to_string())?;
    if let Some(key) = params
        .keys()
        .find(|key| !SIBLING_PROPOSAL_ALLOWED_KEYS.contains(&key.as_str()))
    {
        return Err(format!(
            "unknown proposeSibling field `{key}`; allowed fields are title, initialPrompt, specialist, baseRef, repository"
        ));
    }
    let title = strict_non_empty_string(params, "title")?;
    let initial_prompt = strict_non_empty_string(params, "initialPrompt")?;
    let specialist = strict_optional_string(params, "specialist")?;
    let base_ref = strict_optional_string(params, "baseRef")?;
    let repository = strict_optional_string(params, "repository")?;
    let target_url = repository
        .as_deref()
        .map(|repository| {
            super::app::workspaces::repository_to_github_url(repository).ok_or_else(|| {
                "repository must be a GitHub repository URL or owner/name".to_string()
            })
        })
        .transpose()?;
    let mut warnings = Vec::new();

    let (repository_path, github_url, clone_url, resolved_base_ref, owner, name) = if let Some(
        url,
    ) = target_url
    {
        (None, Some(url.clone()), Some(url), base_ref, None, None)
    } else {
        let workspace = api
            .get_workspace(workspace_id.clone())
            .await
            .map_err(map_err)?;
        let repository_path = workspace
        .repository_path
        .as_deref()
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .filter(|path| std::path::Path::new(path).is_dir())
        .ok_or_else(|| {
            "The current workspace has no usable repository; a sibling workspace cannot be proposed"
                .to_string()
        })?
        .to_string();

        let repo_path = repository_path.clone();
        let default_branch = tokio::task::spawn_blocking(move || {
        intent_git::branches::repo_default_branch(std::path::Path::new(&repo_path))
    })
    .await
    .map_err(|error| format!("Could not inspect the current workspace repository: {error}"))?
    .map_err(|_| {
        "The current workspace has no usable Git repository; a sibling workspace cannot be proposed"
            .to_string()
    })?;
        let resolved_base_ref = base_ref.as_deref().unwrap_or(&default_branch);

        let mut base_ref_resolves_locally = true;
        if let Some(named_ref) = base_ref.as_deref() {
            let repo_path = repository_path.clone();
            let canonical = intent_git::refs::canonicalise_base_ref(named_ref);
            let resolves = tokio::task::spawn_blocking(move || {
                intent_git::worktree::base_ref_resolves(
                    std::path::Path::new(&repo_path),
                    &canonical,
                    "origin",
                )
            })
            .await
            .map_err(|error| format!("Could not validate baseRef: {error}"))?
            .unwrap_or(false);
            if !resolves {
                warnings.push(format!(
                "Base ref '{named_ref}' does not exist in the current repository; applying this proposal will fail until the ref exists"
            ));
            }
            base_ref_resolves_locally = resolves;
        }

        let row_repo = workspace.repo();
        let repo_path = repository_path.clone();
        let probe_row_repo = row_repo.clone();
        let probe_base_ref = resolved_base_ref.to_string();
        let checkout = tokio::task::spawn_blocking(move || {
            sibling_checkout(
                std::path::Path::new(&repo_path),
                probe_row_repo.as_ref(),
                &probe_base_ref,
                base_ref_resolves_locally,
            )
        })
        .await
        .map_err(|error| format!("Could not inspect the current workspace repository: {error}"))?;
        if checkout == SiblingCheckout::WorktreeForLocalBaseRef {
            warnings.push(format!(
            "Base ref '{resolved_base_ref}' has no branch on origin, so this workspace will be a linked worktree of the current repository instead of a fresh clone"
        ));
        }
        let github_url = row_repo.as_ref().map(github_https_url);
        let clone_url = match checkout {
            SiblingCheckout::GithubClone => github_url.clone(),
            SiblingCheckout::Worktree | SiblingCheckout::WorktreeForLocalBaseRef => None,
        };
        (
            Some(repository_path),
            github_url,
            clone_url,
            Some(resolved_base_ref.to_string()),
            workspace.repository_owner,
            workspace.repository_name,
        )
    };

    let idempotency_key = new_sibling_idempotency_key();
    let mut create_params = serde_json::Map::new();
    create_params.insert("title".to_string(), json!(title));
    // GitHub origin: a `githubUrl` with no `repositoryPath` / `clonePath`
    // hydrates a standalone checkout from the repo cache (PROTOCOL §5.1) —
    // the FE's GitHub-pick request shape. Otherwise a linked worktree.
    if let Some(url) = clone_url.as_ref() {
        create_params.insert("githubUrl".to_string(), json!(url));
    } else if let Some(repository_path) = repository_path.as_ref() {
        create_params.insert("repositoryPath".to_string(), json!(repository_path));
    }
    if let Some(owner) = owner {
        create_params.insert("repositoryOwner".to_string(), json!(owner));
    }
    if let Some(name) = name {
        create_params.insert("repositoryName".to_string(), json!(name));
    }
    if let Some(base_ref) = resolved_base_ref.as_ref() {
        create_params.insert("baseRef".to_string(), json!(base_ref));
    }
    // Workspace lineage (§5.1): applying the card records the proposer as
    // the new workspace's parent.
    create_params.insert(
        "parentWorkspaceId".to_string(),
        json!(workspace_id.as_str()),
    );
    let mut initial_agent = serde_json::Map::new();
    initial_agent.insert("name".to_string(), json!("Coordinator"));
    initial_agent.insert("prompt".to_string(), json!(initial_prompt));
    initial_agent.insert("agentType".to_string(), json!("workspace"));
    let mut metadata = serde_json::Map::new();
    metadata.insert("isInitialAgent".to_string(), json!(true));
    if let Some(value) = specialist.as_deref() {
        initial_agent.insert("specialist".to_string(), json!(value));
        metadata.insert("specialist".to_string(), json!(value));
    }
    initial_agent.insert("metadata".to_string(), Value::Object(metadata));
    create_params.insert("initialAgent".to_string(), Value::Object(initial_agent));
    create_params.insert("idempotencyKey".to_string(), json!(idempotency_key));

    let mut workspace_create = serde_json::Map::new();
    workspace_create.insert("mode".to_string(), json!("sibling"));
    workspace_create.insert("title".to_string(), json!(title));
    workspace_create.insert("initialPrompt".to_string(), json!(initial_prompt));
    if let Some(repository_path) = repository_path {
        workspace_create.insert("repoPath".to_string(), json!(repository_path));
    }
    workspace_create.insert(
        "repoType".to_string(),
        json!(if clone_url.is_some() {
            "github"
        } else {
            "local"
        }),
    );
    if let Some(base_ref) = resolved_base_ref {
        workspace_create.insert("branch".to_string(), json!(base_ref));
    }
    workspace_create.insert("isNewRepo".to_string(), json!(false));
    if let Some(url) = github_url {
        workspace_create.insert("githubUrl".to_string(), json!(url));
    }
    if let Some(value) = specialist.as_deref() {
        workspace_create.insert("specialist".to_string(), json!(value));
    }

    let mut preview = serde_json::Map::new();
    preview.insert(
        "title".to_string(),
        json!(format!("Create workspace: {title}")),
    );
    preview.insert(
        "summary".to_string(),
        json!("Review this follow-up workspace before creating it."),
    );
    preview.insert(
        "workspaceCreate".to_string(),
        Value::Object(workspace_create),
    );
    if !warnings.is_empty() {
        preview.insert("warnings".to_string(), json!(warnings));
    }
    // A unique card id: the identity rule is `applyToolCallId ??
    // preview.title`, and a title-keyed card shares its pending entry,
    // resolution and created-workspace link with every same-titled follow-up
    // card this agent proposes.
    let mut proposal = json!({
        "kind": "workspace-create",
        "applyToolCallId": format!("workspace-create-{}", uuid::Uuid::new_v4()),
        "payload": {
            "operation": "workspace.create",
            "params": create_params,
        },
        "preview": preview,
    });
    // Outside `payload.params`, so a client that does not know the stamp
    // still creates a local initial agent.
    let caller_lite = match caller_agent_id {
        Some(caller) => api
            .agent_get(caller.clone(), Some(workspace_id.clone()))
            .await
            .ok(),
        None => None,
    };
    if let Some(placement) = proposer_placement_from_lite(api, caller_lite.as_ref()) {
        proposal["placement"] = serde_json::to_value(placement)
            .map_err(|error| format!("Could not encode the proposer placement: {error}"))?;
    }
    let mut extra_fields = serde_json::Map::new();
    if let (Some(caller), Some(lite)) = (caller_agent_id, caller_lite.as_ref()) {
        if caller_can_auto_approve_proposals(lite) {
            match build_workspace_create_from_proposal(&proposal) {
                Ok(input) => {
                    extra_fields = try_auto_approve_workspace_create(
                        api,
                        workspace_id,
                        caller,
                        &mut proposal,
                        input,
                        idempotency_key,
                    )
                    .await;
                }
                Err(error) => {
                    record_auto_approve_fallback(&mut proposal, &error, &mut extra_fields);
                }
            }
        }
    }
    let mut result = super::app::workspaces::proposal_result(&proposal)?;
    // Surface the stable handle applyProposal accepts across resolution
    // (additive): the idempotencyKey only addresses the proposal while pending.
    if let Some(proposal_id) = proposal_identity(&proposal).map(str::to_string) {
        extra_fields.insert("proposalId".to_string(), json!(proposal_id));
    }
    merge_proposal_result_fields(&mut result, &extra_fields);
    Ok(result)
}

/// `error.data` of a structured create failure (placement, model, machine
/// and provider-profile refusals, and the post-commit `launch-failed`).
fn structured_error_data(error: &Error) -> Option<Value> {
    match error {
        Error::PlacementUnavailable(failure) => Some(failure.data()),
        Error::ModelUnavailable(failure) => Some(failure.data()),
        Error::MachineUpdateRequired(failure) => Some(failure.data()),
        Error::RemoteMachine(failure) | Error::ProviderProfile(failure) => {
            Some(failure.data.clone())
        }
        _ => None,
    }
}

/// The agent-facing text of a failed `applyProposal` create. A refusal
/// before any effect leaves the card pending and names its `data.code`. A
/// `launch-failed` after the workspace committed resolves the proposal
/// `applied`, since a retry with the same key only replays the error.
async fn apply_create_failure(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller: &AgentId,
    proposal_id: &str,
    title: &str,
    error: Error,
) -> String {
    let data = structured_error_data(&error);
    let code = data
        .as_ref()
        .and_then(|d| d.get("code"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let message = map_err(error);
    let Some(code) = code else {
        return message;
    };
    let data = data.unwrap_or_default();
    let workspace_id = data
        .get("workspaceId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty());
    let (Some(workspace_id), "launch-failed") = (workspace_id, code.as_str()) else {
        return match data.get("reason").and_then(Value::as_str) {
            Some(reason) => format!("{code} ({reason}): {message}"),
            None => format!("{code}: {message}"),
        };
    };
    let cause_code = data
        .pointer("/cause/code")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let resolved = api
        .agent_resolve_proposal(
            ws.clone(),
            caller.clone(),
            proposal_id.to_string(),
            PROPOSAL_OUTCOME_APPLIED.to_string(),
            Some(format!(
                "Created workspace {workspace_id}; its first agent failed to start: {cause_code}"
            )),
            Some(WorkspaceId::from_string(workspace_id)),
        )
        .await;
    let resolution = match resolved {
        Ok(_) => "the proposal is marked applied".to_string(),
        Err(e) => format!("the proposal could not be marked applied: {e}"),
    };
    let (_, markdown_link) = super::workspace_links(workspace_id, title);
    format!(
        "launch-failed ({cause_code}): {message} Workspace {workspace_id} was created and \
         {resolution}, but its first agent did not start. Do not apply this proposal again; \
         tell the user and link the workspace as {markdown_link}."
    )
}

const APPLY_PROPOSAL_ALLOWED_KEYS: &[&str] = &["userRequested", "title", "initialPrompt"];

const APPLY_PROPOSAL_USER_REQUESTED_REQUIRED: &str = "applyProposal requires { userRequested: true } — only call it when the user explicitly asked to apply this proposal in chat";

/// Parse one proposal-resource content block into its embedded proposal
/// JSON; `None` for any other block (wrong type / MIME / unparseable text).
fn proposal_in_block(block: &Value) -> Option<Value> {
    if block.get("type").and_then(Value::as_str) != Some("resource") {
        return None;
    }
    let resource = block.get("resource")?;
    if resource.get("mimeType").and_then(Value::as_str) != Some(PROPOSAL_RESOURCE_MIME_TYPE) {
        return None;
    }
    serde_json::from_str(resource.get("text")?.as_str()?).ok()
}

/// The proposal identity the pending-tracking records
/// (`applyToolCallId ?? preview.title`, the same rule as
/// `intent_services::tool_block::proposal_block_id`).
fn proposal_identity(proposal: &Value) -> Option<&str> {
    proposal
        .get("applyToolCallId")
        .and_then(Value::as_str)
        .or_else(|| {
            proposal
                .get("preview")
                .and_then(|p| p.get("title"))
                .and_then(Value::as_str)
        })
        .filter(|id| !id.is_empty())
}

fn proposal_idempotency_key(proposal: &Value) -> Option<&str> {
    proposal
        .get("payload")
        .and_then(|p| p.get("params"))
        .and_then(|p| p.get("idempotencyKey"))
        .and_then(Value::as_str)
        .filter(|key| !key.trim().is_empty())
}

/// Load the proposal blocks of ONE carrying message: a single-message seek
/// page (`limit: 1`, `aroundMessageId`) — the same bounded pattern the
/// service's own resolve path uses, never a transcript hydration.
async fn proposals_in_message(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    agent_id: &AgentId,
    message_id: &str,
) -> Result<Vec<Value>, String> {
    let page = api
        .agent_get_conversation(
            agent_id.clone(),
            Some(1),
            Some(ws.clone()),
            None,
            Some(message_id.to_string()),
            None,
            Some(ConversationProjection::Slim),
            false,
        )
        .await
        .map_err(map_err)?;
    let blocks = page
        .get("messages")
        .and_then(Value::as_array)
        .and_then(|messages| {
            messages
                .iter()
                .find(|m| m.get("id").and_then(Value::as_str) == Some(message_id))
        })
        .and_then(|m| m.get("contentBlocks"))
        .and_then(Value::as_array);
    Ok(blocks
        .map(|blocks| blocks.iter().filter_map(proposal_in_block).collect())
        .unwrap_or_default())
}

/// `ws.workspace.applyProposal(proposalIdOrIdempotencyKey, { userRequested:
/// true, title?, initialPrompt? })` (intent-hq/intent#5413): apply one of the
/// CALLER's own pending `workspace-create` proposals on explicit user
/// instruction. The lookup is scoped to the caller's session, so another
/// agent's proposal is never applicable. The proposal's stored
/// `idempotencyKey` is reused verbatim (with or without overrides) so agent
/// Apply, card Apply and card Retry converge on one workspace; on create
/// success the proposal is resolved `applied` (same notice + `agent:updated`
/// the UI Apply produces), on create failure nothing is recorded so the card
/// stays pending for Retry.
async fn apply_proposal(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let proposal_ref = match args.get("proposalId") {
        Some(Value::String(value)) if !value.trim().is_empty() => value.clone(),
        _ => {
            return Err(
                "applyProposal requires a non-empty proposal id (or the proposal's idempotencyKey) as its first argument"
                    .to_string(),
            )
        }
    };
    let options = args
        .get("options")
        .and_then(Value::as_object)
        .ok_or_else(|| APPLY_PROPOSAL_USER_REQUESTED_REQUIRED.to_string())?;
    if let Some(key) = options
        .keys()
        .find(|key| !APPLY_PROPOSAL_ALLOWED_KEYS.contains(&key.as_str()))
    {
        return Err(format!(
            "unknown applyProposal option `{key}`; allowed options are userRequested, title, initialPrompt"
        ));
    }
    if options.get("userRequested") != Some(&Value::Bool(true)) {
        return Err(APPLY_PROPOSAL_USER_REQUESTED_REQUIRED.to_string());
    }
    let title_override = strict_optional_string(options, "title")?;
    let prompt_override = strict_optional_string(options, "initialPrompt")?;
    let caller = caller_agent_id
        .cloned()
        .ok_or_else(|| "Could not determine agent ID from request context".to_string())?;

    let lite = api
        .agent_get(caller.clone(), Some(ws.clone()))
        .await
        .map_err(map_err)?;
    let pending = &lite.metadata.pending_proposals;
    let resolutions = &lite.metadata.proposal_resolutions;

    // (a) a pending entry's `proposalId` verbatim; (b) the `idempotencyKey`
    // of a pending entry's proposal block.
    let mut matched: Option<(String, Value)> = None;
    if let Some(entry) = pending.iter().find(|p| p.proposal_id == proposal_ref) {
        let proposal = proposals_in_message(api, ws, &caller, &entry.message_id)
            .await?
            .into_iter()
            .find(|p| proposal_identity(p) == Some(entry.proposal_id.as_str()))
            .ok_or_else(|| {
                format!(
                    "proposal `{proposal_ref}` is pending but its proposal block could not be loaded from message {}",
                    entry.message_id
                )
            })?;
        matched = Some((entry.proposal_id.clone(), proposal));
    } else {
        for entry in pending {
            let found = proposals_in_message(api, ws, &caller, &entry.message_id)
                .await?
                .into_iter()
                .find(|p| {
                    proposal_identity(p) == Some(entry.proposal_id.as_str())
                        && proposal_idempotency_key(p) == Some(proposal_ref.as_str())
                });
            if let Some(proposal) = found {
                matched = Some((entry.proposal_id.clone(), proposal));
                break;
            }
        }
    }
    // (c) the `preview.title` of exactly one pending proposal — follow-up
    // cards were title-keyed before they carried a unique `applyToolCallId`,
    // so an agent may still address a pending card by its title.
    if matched.is_none() {
        let mut by_title: Vec<(String, Value)> = Vec::new();
        for entry in pending {
            let found = proposals_in_message(api, ws, &caller, &entry.message_id)
                .await?
                .into_iter()
                .find(|p| {
                    proposal_identity(p) == Some(entry.proposal_id.as_str())
                        && p.get("preview")
                            .and_then(|preview| preview.get("title"))
                            .and_then(Value::as_str)
                            == Some(proposal_ref.as_str())
                });
            if let Some(proposal) = found {
                by_title.push((entry.proposal_id.clone(), proposal));
            }
        }
        if by_title.len() > 1 {
            return Err(format!(
                "{} pending proposals are titled `{proposal_ref}`; apply one by the `proposalId` from its proposeSibling result",
                by_title.len()
            ));
        }
        matched = by_title.pop();
    }
    let Some((proposal_id, proposal)) = matched else {
        return match resolutions.get(&proposal_ref).and_then(Value::as_str) {
            Some(PROPOSAL_OUTCOME_APPLIED) => Ok(json!({
                "ok": true,
                "proposalId": proposal_ref,
                "outcome": PROPOSAL_OUTCOME_APPLIED,
                "alreadyResolved": true,
            })),
            Some(PROPOSAL_OUTCOME_DISMISSED) => Err(format!(
                "proposal `{proposal_ref}` was dismissed by the user; propose it again with ws.workspace.proposeSibling if still wanted"
            )),
            _ => Err(format!(
                "proposal `{proposal_ref}` matched neither a pending proposalId/idempotencyKey nor a resolved proposalId on this agent. \
                 An idempotencyKey only addresses a proposal while it is pending; if the card may already have been applied or dismissed, retry with the `proposalId` from the proposeSibling result. \
                 A proposal emitted in the CURRENT turn is recorded as pending only at turn end — end your turn and wait for the user's instruction before applying it."
            )),
        };
    };

    let kind = proposal
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let operation = proposal
        .get("payload")
        .and_then(|p| p.get("operation"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if kind != "workspace-create" || operation != "workspace.create" {
        return Err(format!(
            "proposal `{proposal_id}` is a `{kind}` proposal ({operation}); applyProposal only applies workspace-create proposals"
        ));
    }
    let mut params = proposal
        .get("payload")
        .and_then(|p| p.get("params"))
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| format!("proposal `{proposal_id}` has no payload.params object"))?;
    let idempotency_key = proposal_idempotency_key(&proposal)
        .ok_or_else(|| {
            format!("proposal `{proposal_id}` has no payload.params.idempotencyKey; it cannot be applied safely")
        })?
        .to_string();
    if let Some(title) = title_override.as_deref() {
        params.insert("title".to_string(), json!(title));
    }
    if let Some(prompt) = prompt_override.as_deref() {
        let Some(initial_agent) = params
            .get_mut("initialAgent")
            .and_then(Value::as_object_mut)
        else {
            return Err(format!(
                "proposal `{proposal_id}` has no initialAgent; initialPrompt cannot be overridden"
            ));
        };
        initial_agent.insert("prompt".to_string(), json!(prompt));
    }
    if let Some(stamp) = proposal.get("placement").filter(|p| p.is_object()) {
        if let Some(initial_agent) = params
            .get_mut("initialAgent")
            .and_then(Value::as_object_mut)
        {
            initial_agent.insert("placement".to_string(), stamp.clone());
        }
    }
    if params
        .get("initialAgent")
        .and_then(|a| a.get("agentId"))
        .is_some_and(|v| !v.is_null())
    {
        return Err(
            "initialAgent.agentId: agent IDs are server-assigned and the field must be omitted"
                .to_string(),
        );
    }
    let mut input: WorkspaceCreate = serde_json::from_value(Value::Object(params))
        .map_err(|e| format!("invalid proposal params: {e}"))?;
    // Lets clients open the new workspace as a background tab beside the
    // conversation that proposed it (`workspace:created` `data.origin`). A
    // wire `origin` carried in the proposal params never names another card:
    // this binding resolves its own proposal below.
    input.origin_request = None;
    input.origin = Some(WorkspaceCreateOrigin::Proposal {
        proposal_id: proposal_id.clone(),
        agent_id: caller.clone(),
        source_workspace_id: ws.clone(),
    });
    let title = input.title.clone().unwrap_or_default();
    let created = match api.create_workspace(input, Some(idempotency_key)).await {
        Ok(created) => created,
        Err(error) => {
            return Err(apply_create_failure(api, ws, &caller, &proposal_id, &title, error).await);
        }
    };

    let override_note = match (title_override.is_some(), prompt_override.is_some()) {
        (true, true) => " with overridden title and prompt",
        (true, false) => " with overridden title",
        (false, true) => " with overridden prompt",
        (false, false) => "",
    };
    let detail = format!(
        "Created workspace {} ({}) via ws.workspace.applyProposal{override_note}",
        created.workspace.id.as_str(),
        created.workspace.title
    );
    // The resolver echoes the persisted outcome (no rewrite) when the card was
    // resolved concurrently, so a UI dismissal that landed during create is
    // reported rather than silently overwritten.
    let (outcome, resolve_warning) = match api
        .agent_resolve_proposal(
            ws.clone(),
            caller,
            proposal_id.clone(),
            PROPOSAL_OUTCOME_APPLIED.to_string(),
            Some(detail),
            Some(created.workspace.id.clone()),
        )
        .await
    {
        Ok(resolved) => match resolved.get("outcome").and_then(Value::as_str) {
            Some(persisted) if persisted != PROPOSAL_OUTCOME_APPLIED => (
                persisted.to_string(),
                Some(format!(
                    "workspace {} exists (it was created by this call), but the proposal had \
                     already been resolved '{persisted}' from the UI while it was being created; \
                     that resolution was kept and the card does not show applied — tell the user \
                     the workspace exists, linking it with `workspace.markdownLink`",
                    created.workspace.id.as_str()
                )),
            ),
            _ => (PROPOSAL_OUTCOME_APPLIED.to_string(), None),
        },
        Err(e) => (
            PROPOSAL_OUTCOME_APPLIED.to_string(),
            Some(format!(
                "workspace {} was created but the proposal could not be marked applied: {e}; \
                 link it for the user with `workspace.markdownLink`",
                created.workspace.id.as_str()
            )),
        ),
    };

    let mut out = json!({
        "ok": true,
        "proposalId": proposal_id,
        "outcome": outcome,
        "workspace": {
            "id": created.workspace.id.as_str(),
            "title": created.workspace.title,
            "branch": created.workspace.branch,
            "path": created.workspace.effective_path(),
        },
    });
    super::insert_workspace_links(&mut out["workspace"]);
    if let Some(mut agent) = created.initial_agent {
        strip_agent_hidden_fields(&mut agent);
        out["initialAgent"] = agent;
    }
    if title_override.is_some() || prompt_override.is_some() {
        let mut overrides = serde_json::Map::new();
        if title_override.is_some() {
            overrides.insert("title".to_string(), json!(true));
        }
        if prompt_override.is_some() {
            overrides.insert("initialPrompt".to_string(), json!(true));
        }
        out["overrides"] = Value::Object(overrides);
    }
    if let Some(warning) = resolve_warning {
        out["resolveWarning"] = json!(warning);
    }
    Ok(out)
}

async fn info(api: &Arc<dyn WorkspaceApi>, ws: &WorkspaceId) -> Result<Value, String> {
    let workspace = api.get_workspace(ws.clone()).await.map_err(map_err)?;
    let path = workspace.effective_path().map(String::from);
    Ok(json!({
        "id": ws.as_str(),
        "path": path,
    }))
}

async fn details(api: &Arc<dyn WorkspaceApi>, ws: &WorkspaceId) -> Result<Value, String> {
    // Daemon-owned setup-stage state (§6.5), rebuilt from the persisted
    // setup events after a restart; `unknown` only when neither exists.
    // Agent-facing only — never part of the wire `Workspace` row.
    match api.get_workspace(ws.clone()).await {
        Ok(w) => {
            let setup_status = api.workspace_setup_status_resolved(ws.clone()).await;
            let title = w.title.trim();
            let has_title = !title.is_empty() && title != w.id.as_str();
            // Legacy rows persisted before the services-layer clear
            // normalization (and any other writer that still emits `""`
            // or whitespace) can leak an empty string here, which would
            // break the documented clear contract (`empty/null ⇒ null`).
            // Normalize on read so `details()` always surfaces `null`
            // for a cleared status message.
            let status_message = w
                .status_message
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map_or(Value::Null, |s| Value::String(s.to_string()));
            let mut out = json!({
                "id": w.id.as_str(),
                "title": if title.is_empty() { "(untitled)" } else { title },
                "hasTitle": has_title,
                "status": w.status,
                "statusMessage": status_message,
                "statusImageAssetId": w.status_image_asset_id,
                "branch": w.branch,
                "repositoryName": w.repository_name,
                "tags": w.tags,
                "setupStatus": setup_status,
            });
            // A plain-folder workspace has no branch (§5.1): omit the key.
            if w.plain_folder {
                if let Some(obj) = out.as_object_mut() {
                    obj.remove("branch");
                }
            }
            // Workspace lineage (§5.1): `parent`, `children` and `siblings`,
            // each row with agent-facing links. Fail-soft: a daemon that
            // cannot answer leaves the keys out.
            if let Ok(mut lineage) = api.workspace_lineage(ws.clone()).await {
                if let Some(parent) = lineage.get_mut("parent") {
                    super::insert_workspace_links(parent);
                }
                for key in ["children", "siblings"] {
                    if let Some(rows) = lineage.get_mut(key).and_then(Value::as_array_mut) {
                        rows.iter_mut().for_each(super::insert_workspace_links);
                    }
                }
                if let (Some(obj), Some(lineage)) = (out.as_object_mut(), lineage.as_object()) {
                    for key in ["parent", "children", "siblings"] {
                        if let Some(value) = lineage.get(key) {
                            obj.insert(key.to_string(), value.clone());
                        }
                    }
                }
            }
            Ok(out)
        }
        Err(Error::NotFound(_)) => Ok(json!({
            "id": ws.as_str(),
            "title": "(untitled)",
            "hasTitle": false,
            "status": WorkspaceStatus::Active,
            "statusMessage": Value::Null,
            "statusImageAssetId": Value::Null,
            "branch": Value::Null,
            "repositoryName": Value::Null,
            "tags": Vec::<String>::new(),
            "setupStatus": api.workspace_setup_status(ws),
        })),
        Err(e) => Err(e.to_string()),
    }
}

const SET_TITLE_ALLOWED_KEYS: &[&str] = &["title", "userRequested"];
const SET_TITLE_SKIPPED_HINT: &str = "The workspace already has a title. Only if the user explicitly asked to rename it, call setTitle(title, { userRequested: true }).";

async fn set_title(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let title = req_str(args, "title").map_err(|_| "title is required".to_string())?;
    let trimmed = title.trim().to_string();
    if trimmed.is_empty() {
        return Err("title is required".to_string());
    }
    // `userRequested: true` attests that the user explicitly asked for this
    // rename (the `ws.git.commit` convention). Without it a named workspace
    // keeps its title, so first-turn auto-naming never overwrites one. An
    // unknown key (a `userRequest` typo) is refused rather than ignored.
    if let Some(key) = args.as_object().and_then(|o| {
        o.keys()
            .find(|k| !SET_TITLE_ALLOWED_KEYS.contains(&k.as_str()))
    }) {
        return Err(format!(
            "unknown setTitle option `{key}`; the only option is userRequested"
        ));
    }
    let user_requested = opt_strict_bool(args, "userRequested")?.unwrap_or(false);
    let existing = api.get_workspace(ws.clone()).await.map_err(map_err)?;
    let existing_title = existing.title.trim();
    if !user_requested && !existing_title.is_empty() && existing_title != existing.id.as_str() {
        return Ok(json!({
            "ok": true,
            "skipped": true,
            "title": existing_title,
            "branch": existing.branch,
            "hint": SET_TITLE_SKIPPED_HINT,
        }));
    }
    let update = WorkspaceUpdate {
        title: Some(trimmed.clone()),
        ..Default::default()
    };
    let updated = api
        .update_workspace(ws.clone(), update)
        .await
        .map_err(map_err)?;
    Ok(json!({
        "ok": true,
        "title": updated.title,
        "branch": updated.branch,
    }))
}

async fn set_status_message(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let raw = match args.get("statusMessage") {
        Some(Value::Null) | None => String::new(),
        Some(Value::String(s)) => s.clone(),
        _ => return Err("statusMessage must be a string or null".to_string()),
    };
    let trimmed = raw.trim().to_string();
    // The reference contract (`WORKSPACE_STATUS_MESSAGE_MAX_LENGTH`,
    // `src/shared/types.ts`) is a *character* limit, not a byte limit —
    // count Unicode scalars via `chars()` so multi-byte characters (emoji,
    // CJK, etc.) are not rejected well below 500 characters.
    if trimmed.chars().count() > WORKSPACE_STATUS_MESSAGE_MAX_LENGTH {
        return Err(format!(
            "statusMessage must be {WORKSPACE_STATUS_MESSAGE_MAX_LENGTH} characters or fewer"
        ));
    }
    // Every agent status update writes the declared `workDone` flag (§5.1):
    // `true` only when it says `done: true`, so a later update that does not
    // say done clears it.
    let done = opt_strict_bool(args, "done")?.unwrap_or(false);
    let update = WorkspaceUpdate {
        status_message: Some(trimmed.clone()),
        work_done: Some(done && !trimmed.is_empty()),
        ..Default::default()
    };
    let updated = api
        .update_workspace(ws.clone(), update)
        .await
        .map_err(map_err)?;
    // Preserve the `Option<String>` shape end-to-end: `None` maps to
    // `Value::Null`, `Some(v)` to `Value::String(v)`. Never collapse to `""`
    // via `unwrap_or_default()` — that would conflate a cleared value with
    // an explicitly empty string and reintroduce the exact empty-vs-null
    // mismatch the services-side clear normalization is fixing.
    let out = updated.status_message.map_or(Value::Null, Value::String);
    Ok(json!({ "ok": true, "statusMessage": out, "workDone": updated.work_done }))
}

/// `ws.workspace.setStatusImage({ data, mimeType, originalName? } | null)`
/// (intent-hq/monorepo#997 part 1): store an agent-authored status screenshot
/// through the content-addressed asset machinery (`note.saveAsset`) and point
/// `Workspace.statusImageAssetId` at it; `null` clears the reference. The
/// asset write happens BEFORE the workspace update so a failed save never
/// leaves a dangling asset id on the row.
async fn set_status_image(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    chief_guard(ws, "setStatusImage")?;
    // Missing vs explicit `null` matters: a clear is destructive, so a no-arg
    // call (the prelude's JSON.stringify drops `undefined` keys) errors
    // instead of silently clearing — only an explicit `null` clears.
    let Some(image) = args.get("image") else {
        return Err(
            "image is required: pass { data, mimeType, originalName? } to set or null to clear"
                .to_string(),
        );
    };
    if image.is_null() {
        let update = WorkspaceUpdate {
            status_image_asset_id: Some(None),
            ..Default::default()
        };
        api.update_workspace(ws.clone(), update)
            .await
            .map_err(map_err)?;
        return Ok(json!({ "ok": true, "statusImageAssetId": Value::Null }));
    }
    let Some(obj) = image.as_object() else {
        return Err(
            "image must be an object { data, mimeType, originalName? } or null".to_string(),
        );
    };
    let data = obj
        .get("data")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "image.data (base64) is required".to_string())?;
    let mime_type = obj
        .get("mimeType")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "image.mimeType is required".to_string())?;
    if !mime_type.starts_with("image/") {
        return Err(format!(
            "image.mimeType must be an image/* type, got `{mime_type}`"
        ));
    }
    let original_name = obj
        .get("originalName")
        .and_then(Value::as_str)
        .map(str::to_string);
    let saved = api
        .save_asset(
            ws.clone(),
            data.to_string(),
            mime_type.to_string(),
            original_name,
        )
        .await
        .map_err(map_err)?;
    let update = WorkspaceUpdate {
        status_image_asset_id: Some(Some(saved.asset_id.clone())),
        ..Default::default()
    };
    api.update_workspace(ws.clone(), update)
        .await
        .map_err(map_err)?;
    Ok(json!({
        "ok": true,
        "statusImageAssetId": saved.asset_id,
        "url": saved.url,
    }))
}

/// `ws.workspace.retrySetup()`: the calling remote agent's failed setup runs
/// again in its checkout. Here (on the backend) the answer is the started
/// run, `{ state: "running", startedAt }`; a remote agent's machine then
/// waits for the result. A refusal reads `<code>: <message>`.
async fn retry_setup(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
) -> Result<Value, String> {
    let agent_id = caller_agent_id.cloned().ok_or_else(|| {
        "ws.workspace.retrySetup is for an agent's own setup; no calling agent".to_string()
    })?;
    let answer =
        api.agent_retry_setup(ws.clone(), agent_id)
            .await
            .map_err(|error| match &error {
                Error::RemoteMachine(failure) => {
                    match failure.data.get("code").and_then(Value::as_str) {
                        Some(code) => format!("{code}: {}", failure.message),
                        None => failure.message.clone(),
                    }
                }
                _ => map_err(error),
            })?;
    Ok(answer.get("setup").cloned().unwrap_or(answer))
}

async fn get_primary_client(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
) -> Result<Value, String> {
    api.get_workspace_browser_client(ws.clone())
        .await
        .map_err(map_err)
}

async fn set_primary_client(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    chief_guard(ws, "setPrimaryClient")?;
    let client_id = match args.get("clientId") {
        Some(Value::String(s)) if !s.trim().is_empty() => {
            Some(intent_core::ClientId::from_string(s.clone()))
        }
        Some(Value::Null) => None,
        Some(_) => {
            return Err("clientId must be a non-empty string or null".to_string());
        }
        None => {
            return Err(
                "clientId is required: pass a non-empty clientId string to pin or null to clear"
                    .to_string(),
            );
        }
    };
    api.set_workspace_browser_client(ws.clone(), client_id)
        .await
        .map_err(map_err)
}

async fn set_agent_name(
    api: &Arc<dyn WorkspaceApi>,
    caller_agent_id: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let name = req_str(args, "name").map_err(|_| "name is required".to_string())?;
    let agent_id = caller_agent_id
        .cloned()
        .ok_or_else(|| "Could not determine agent ID from request context".to_string())?;
    let r = api
        .agent_rename(agent_id, name, true)
        .await
        .map_err(map_err)?;
    Ok(r)
}

/// The chief workspace is virtual and cannot be archived/unarchived. The
/// service methods silently no-op for chief (they return the synthesized
/// `chief_workspace()` unchanged), which would misleadingly look like
/// success to the agent — so the refusal lives here in the binding layer.
fn chief_guard(ws: &WorkspaceId, method: &str) -> Result<(), String> {
    if ws.is_chief() {
        return Err(format!(
            "ws.workspace.{method} is not available in the Assistant workspace"
        ));
    }
    Ok(())
}

/// Whether an [`intent_core::AgentLite`] projection counts as running/queued
/// for the archive guardrail: the daemon-owned in-flight signal
/// (`is_responding`) or a persisted in-flight/queued status. `RuntimeIdle`,
/// `Idle`, `Completed`, `Error`, and `Deleted` sessions do not block.
fn is_running_or_queued(agent: &intent_core::AgentLite) -> bool {
    agent.is_responding
        || matches!(
            agent.status,
            AgentStatus::Pending
                | AgentStatus::Active
                | AgentStatus::Processing
                | AgentStatus::Waiting
        )
}

async fn archive(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
) -> Result<Value, String> {
    chief_guard(ws, "archive")?;
    // Hard refusal when OTHER agents are running/queued — no force override.
    // The calling agent is necessarily mid-turn, so it is excluded.
    let agents = api.agent_list(ws.clone()).await.map_err(map_err)?;
    let blocking: Vec<String> = agents
        .iter()
        .filter(|a| Some(&a.id) != caller_agent_id)
        .filter(|a| is_running_or_queued(a))
        .map(|a| format!("{} ({})", a.name, a.id.as_str()))
        .collect();
    if !blocking.is_empty() {
        return Err(format!(
            "Cannot archive: {} other agent(s) running or queued in this workspace: {}. \
             Wait for them to finish or stop them first.",
            blocking.len(),
            blocking.join(", ")
        ));
    }
    // The caller rides along so the service-layer interrupt sweep skips it:
    // the calling agent is mid-turn awaiting this tool result, and
    // interrupting it would abort the worker owning this dispatch.
    let updated = api
        .archive_workspace(ws.clone(), caller_agent_id.cloned())
        .await
        .map_err(map_err)?;
    Ok(json!({
        "ok": true,
        "status": updated.status,
        "archivedAt": updated.archived_at,
    }))
}

async fn unarchive(api: &Arc<dyn WorkspaceApi>, ws: &WorkspaceId) -> Result<Value, String> {
    chief_guard(ws, "unarchive")?;
    let updated = api.unarchive_workspace(ws.clone()).await.map_err(map_err)?;
    Ok(json!({
        "ok": true,
        "status": updated.status,
    }))
}
