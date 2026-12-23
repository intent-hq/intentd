//! `ws.app.workspaces.*` bindings (chief-gated).
//!
//! Exposes workspace management methods (`list`, `get`) exclusively to
//! Chief-of-Staff workspace agents. Non-chief agents receive a clear gating
//! error. Shape parity with the TS reference
//! `packages/cloudlands-fe/src/features/mcp/main/mcp/ws-app-workspaces-api.ts`.

use std::sync::Arc;

use intent_core::{
    AgentId, GitRemoteUrl, PublishEvent, RepoRef, Workspace, WorkspaceApi, WorkspaceId,
    WorkspaceStatus,
};
use serde_json::{json, Value};

use crate::mcp_server::bindings::{map_err, opt_bool, opt_str, opt_strict_bool, opt_vec_str};

pub(crate) const PRELUDE: &str = r"
    globalThis.ws = globalThis.ws || {};
    ws.app = ws.app || {};
    ws.app.workspaces = {
        list: (options) => host({ method: 'app.workspaces.list', args: options || {} }),
        listLabels: async ({ backend = 'local' } = {}) => {
            if (!ws.rpc?.call) throw new Error('Workspace label helpers require the top-level Assistant');
            if (typeof backend !== 'string' || !backend.trim()) throw new Error('Expected a backend id');
            const read = async (method, params) => {
                const reply = await ws.rpc.call(method, params, { backend });
                if (!reply.ok || !reply.result) throw new Error(reply.error?.message || 'Label lookup failed on ' + backend);
                return reply.result;
            };
            const caps = await read('system.capabilities', {});
            if (caps.workspaceLabels !== 1) throw new Error('Workspace labels unavailable on ' + backend);
            const labels = new Map();
            const seen = new Set();
            let nextToken;
            do {
                const params = { includeArchived: true, limit: 100 };
                if (nextToken) params.nextToken = nextToken;
                const page = await read('workspace.list', params);
                for (const row of page.workspaces) {
                    if (!row.label || row.id === '__chief__' || row.status === 'Deleted') continue;
                    const key = row.label.toLowerCase();
                    if (!labels.has(key)) labels.set(key, { label: row.label, count: 0 });
                    labels.get(key).count++;
                }
                nextToken = page.nextToken;
                if (nextToken && seen.has(nextToken)) throw new Error('Repeated workspace page on ' + backend);
                seen.add(nextToken);
            } while (nextToken);
            return { backend, labels: Array.from(labels.values()).sort((a,b) => a.label.toLowerCase().localeCompare(b.label.toLowerCase())) };
        },
        setLabel: (id, label, options) => {
            if (!ws.rpc?.call) throw new Error('Workspace label helpers require the top-level Assistant');
            if (typeof id !== 'string' || !id.trim() || id === '__chief__') throw new Error('Expected a workspace id');
            if (label !== null && (typeof label !== 'string' || !label.trim())) throw new Error('Expected a label or null to clear');
            return ws.rpc.call('workspace.update', { workspaceId: id, label: label === null ? null : label.trim() }, options);
        },
        get: (id) => host({ method: 'app.workspaces.get', args: { id } }),
        search: (options) => host({
            method: 'app.workspaces.search',
            args: typeof options === 'string' ? { query: options } : (options || {}),
        }),
        transfer: (id, options) => {
            if (options !== undefined && (options === null || typeof options !== 'object' || Array.isArray(options))) throw new Error('transfer options must be an object');
            return host({ method: 'app.workspaces.transfer', args: { ...(options || {}), id } });
        },
        create: (params) => host({ method: 'app.workspaces.create', args: params || {} }),
        archive: (id) => host({ method: 'app.workspaces.archive', args: { id } }),
        delete: (id) => host({ method: 'app.workspaces.delete', args: { id } }),
        open: (id, options) => host({ method: 'app.workspaces.open', args: { id, ...(options || {}) } }),
        bulkArchive: (ids) => host({ method: 'app.workspaces.bulkArchive', args: { ids } }),
        bulkDelete: (ids) => host({ method: 'app.workspaces.bulkDelete', args: { ids } }),
    };
";

pub(crate) async fn dispatch(
    api: &Arc<dyn WorkspaceApi>,
    workspace_id: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    method: &str,
    args: &Value,
) -> Result<Value, String> {
    // Chief-workspace gating: all ws.app.* methods require the caller to be
    // in the Chief workspace.
    if !workspace_id.is_chief() {
        return Err("ws.app.* is only available in the Assistant workspace".to_string());
    }

    match method {
        "list" => list(api, args).await,
        "get" => get(api, args).await,
        "search" => search(api, workspace_id, args).await,
        "transfer" => transfer(api, args).await,
        "create" => create(api, workspace_id, caller_agent_id, args).await,
        "archive" => archive(api, args).await,
        "delete" => delete(api, args).await,
        "open" => open(api, workspace_id, caller_agent_id, args).await,
        "bulkArchive" => bulk_archive(api, args).await,
        "bulkDelete" => bulk_delete(api, args).await,
        other => Err(format!("host: unknown method `app.workspaces.{other}`")),
    }
}

async fn list(api: &Arc<dyn WorkspaceApi>, args: &Value) -> Result<Value, String> {
    // Extract filter options
    let filter_obj = args.get("filter");
    let query = filter_obj.and_then(|f| opt_str(f, "query").or_else(|| opt_str(f, "search")));
    let status_filter = filter_obj.and_then(|f| {
        f.get("status").and_then(|s| {
            if let Some(arr) = s.as_array() {
                Some(
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_lowercase))
                        .collect::<Vec<_>>(),
                )
            } else {
                s.as_str().map(|s| vec![s.to_lowercase()])
            }
        })
    });
    let repository_path = filter_obj.and_then(|f| opt_str(f, "repositoryPath"));
    let repository_owner = filter_obj.and_then(|f| opt_str(f, "repositoryOwner"));
    let repository_name = filter_obj.and_then(|f| opt_str(f, "repositoryName"));
    let label = filter_obj
        .and_then(|f| opt_str(f, "label"))
        .map(|s| s.trim().to_lowercase());
    let tag = filter_obj.and_then(|f| opt_str(f, "tag"));
    let tags = filter_obj.and_then(|f| opt_vec_str(f, "tags"));
    let include_deleted = filter_obj
        .and_then(|f| opt_bool(f, "includeDeleted"))
        .unwrap_or(false);
    // Retired workspaces are opt-in only (PROTOCOL §5.1): listed only with
    // an explicit `filter.includeRetired: true`, never via a status filter
    // alone.
    let include_retired = match filter_obj {
        Some(f) => opt_strict_bool(f, "includeRetired")?,
        None => None,
    }
    .unwrap_or(false);

    // Fetch all workspaces (include archived so we can apply status filter)
    let workspaces = api
        .list_workspaces(intent_core::WorkspaceListFilter::new(true, include_retired))
        .await
        .map_err(map_err)?;

    // Filter and summarize
    let mut results = Vec::new();
    for ws in workspaces {
        // Never surface __chief__ itself
        if ws.id.is_chief() {
            continue;
        }

        if let Some(ref wanted) = label {
            if ws.label.as_deref().map(str::to_lowercase).as_ref() != Some(wanted) {
                continue;
            }
        }
        // Status filtering
        let status_str = format!("{:?}", ws.status).to_lowercase();
        if !include_deleted && status_str == "deleted" && status_filter.is_none() {
            continue;
        }
        if let Some(ref statuses) = status_filter {
            if !statuses.contains(&status_str) {
                continue;
            }
        }

        // Repository filters
        if let Some(ref path) = repository_path {
            if ws.repository_path.as_deref() != Some(path.as_str()) {
                continue;
            }
        }
        if !repo_filter_matches(&ws, repository_owner.as_deref(), repository_name.as_deref()) {
            continue;
        }

        // Tag filters
        if let Some(ref single_tag) = tag {
            if !ws.tags.contains(single_tag) {
                continue;
            }
        }
        if let Some(ref tag_list) = tags {
            if !tag_list.iter().all(|t| ws.tags.contains(t)) {
                continue;
            }
        }

        // Query filter (searches across multiple fields)
        if let Some(ref q) = query {
            let q_lower = q.to_lowercase();
            // repo-slug-fold: allow — free-text substring search over display fields, not slug identity
            let matches = [
                ws.id.as_str(),
                &ws.title,
                ws.status_message.as_deref().unwrap_or(""),
                &ws.branch,
                ws.repository_path.as_deref().unwrap_or(""),
                ws.repository_owner.as_deref().unwrap_or(""),
                ws.repository_name.as_deref().unwrap_or(""),
            ]
            .iter()
            .any(|field| field.to_lowercase().contains(&q_lower));
            if !matches {
                continue;
            }
        }

        results.push(summarize_workspace(&ws));
    }

    // Apply sort
    if let Some(sort_obj) = args.get("sort") {
        let (sort_by, sort_order) = if let Some(s) = sort_obj.as_str() {
            let order = if s.starts_with('-') { "desc" } else { "asc" };
            let by = s.trim_start_matches('-').to_string();
            (by, order.to_string())
        } else {
            let by = opt_str(sort_obj, "by").unwrap_or_else(|| "updatedAt".to_string());
            let order = opt_str(sort_obj, "order").unwrap_or_else(|| "desc".to_string());
            (by, order)
        };

        results.sort_by(|a, b| {
            let left = a.get(&sort_by).and_then(|v| v.as_str()).unwrap_or("");
            let right = b.get(&sort_by).and_then(|v| v.as_str()).unwrap_or("");
            let cmp = left.to_lowercase().cmp(&right.to_lowercase());
            if sort_order == "asc" {
                cmp
            } else {
                cmp.reverse()
            }
        });
    }

    Ok(Value::Array(results))
}

async fn get(api: &Arc<dyn WorkspaceApi>, args: &Value) -> Result<Value, String> {
    let id = args
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| "id is required".to_string())?;

    let workspace = api
        .get_workspace(WorkspaceId::from_string(id.to_string()))
        .await
        .map_err(map_err)?;

    // Never surface __chief__ via ws.app.workspaces.get
    if workspace.id.is_chief() {
        return Err(format!("Workspace not found: {id}"));
    }

    Ok(summarize_workspace(&workspace))
}

/// Read-only proposal creation. Export and agent teardown belong to the
/// desktop's existing transfer relay, after the user approves the card.
async fn transfer(api: &Arc<dyn WorkspaceApi>, args: &Value) -> Result<Value, String> {
    let params = args
        .as_object()
        .ok_or_else(|| "transfer arguments must be an object".to_string())?;
    if let Some(key) = params
        .keys()
        .find(|key| !matches!(key.as_str(), "id" | "destination"))
    {
        return Err(format!("Unknown transfer option: {key}"));
    }
    let id = args
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())
        .ok_or_else(|| "id must be a non-empty string".to_string())?;
    assert_mutable_workspace_id(id)?;
    let destination = args
        .get("destination")
        .map(|value| {
            value
                .as_str()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| "destination must be a non-empty string".to_string())
        })
        .transpose()?;
    let workspace_id = WorkspaceId::from_string(id);
    let workspace = api
        .get_workspace(workspace_id.clone())
        .await
        .map_err(map_err)?;
    if workspace.status == WorkspaceStatus::Deleted || workspace.pending_delete_at.is_some() {
        return Err(
            "Deleted workspaces or workspaces pending deletion cannot be transferred".to_string(),
        );
    }
    let source_path = workspace
        .worktree_path
        .as_deref()
        .or(workspace.repository_path.as_deref())
        .filter(|path| !path.trim().is_empty())
        .ok_or_else(|| "Workspace has no source path to transfer".to_string())?;
    let plan = api
        .workspace_transfer_plan(workspace_id)
        .await
        .map_err(map_err)?;
    let mut warnings: Vec<String> = plan
        .warnings
        .into_iter()
        .map(|warning| warning.message)
        .collect();
    warnings.push("The source workspace will be archived after a successful transfer.".to_string());
    warnings.push("Agents will not restart automatically on the destination.".to_string());
    let title = if workspace.title.is_empty() {
        id
    } else {
        &workspace.title
    };
    let mut payload = json!({
        "operation": "workspace.transfer",
        "workspaceId": id,
        "sourceWorkspacePath": source_path,
    });
    if let Some(destination) = destination {
        payload["destination"] = json!(destination);
    }
    proposal_result(&json!({
        "kind": "workspace-transfer",
        "applyToolCallId": format!("workspace-transfer-{}", uuid::Uuid::new_v4()),
        "payload": payload,
        "preview": {
            "title": format!("Transfer {title}"),
            "summary": format!("Transfer {title} from {source_path}. Review the destination before approving."),
            "applyLabel": "Transfer",
            "warnings": warnings,
            "fields": [
                { "key": "workspaceTitle", "label": "Project", "value": title, "editable": false },
                { "key": "sourceWorkspacePath", "label": "Source path", "value": source_path, "editable": false },
            ],
        },
    }))
}

/// Applies the `repositoryOwner` / `repositoryName` filters through [`RepoRef`]
/// identity, so forge-slug casing (`Intent-HQ` vs `intent-hq`) never excludes a
/// match. A half that is not filtered on is taken from the workspace row so the
/// comparison stays a plain `RepoRef` equality.
/// `ws.app.workspaces.search({ query?, pr?, repository?, includeRetired?,
/// limit? })` (a bare string is shorthand for `{ query }`): the
/// `ws.crossWorkspace.search` ranking over every visible workspace in any
/// repository. `repository` (`"owner/name"`) narrows to one GitHub
/// repository. Each row gains `link` / `markdownLink`.
async fn search(
    api: &Arc<dyn WorkspaceApi>,
    workspace_id: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let search = crate::mcp_server::bindings::cross_workspace::parse_search(args)?;
    let repository = parse_repository(args)?;
    let mut result = api
        .app_workspaces_search(workspace_id.clone(), search, repository)
        .await
        .map_err(map_err)?;
    if let Some(rows) = result.get_mut("matches").and_then(Value::as_array_mut) {
        rows.iter_mut()
            .for_each(crate::mcp_server::bindings::insert_workspace_links);
    }
    Ok(result)
}

/// `repository: "owner/name"` (surrounding whitespace and a `.git` suffix
/// tolerated).
fn parse_repository(args: &Value) -> Result<Option<RepoRef>, String> {
    let raw = match args.get("repository") {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::String(s)) => s.trim(),
        Some(_) => return Err("repository must be an \"owner/name\" string".to_string()),
    };
    let parsed = raw.split_once('/').and_then(|(owner, name)| {
        let name = name.strip_suffix(".git").unwrap_or(name);
        let valid = |part: &str| !part.is_empty() && !part.contains(['/', ' ', '#']);
        (valid(owner) && valid(name)).then(|| RepoRef::new(owner, name))
    });
    parsed
        .map(Some)
        .ok_or_else(|| format!("repository `{raw}` must be \"owner/name\""))
}

fn repo_filter_matches(ws: &Workspace, owner: Option<&str>, name: Option<&str>) -> bool {
    match (owner, name) {
        (None, None) => true,
        (Some(owner), Some(name)) => ws.repo().as_ref() == Some(&RepoRef::new(owner, name)),
        (Some(owner), None) => ws.repository_owner.as_deref().is_some_and(|row_owner| {
            let row_name = ws.repository_name.as_deref().unwrap_or("");
            RepoRef::new(owner, row_name) == RepoRef::new(row_owner, row_name)
        }),
        (None, Some(name)) => ws.repository_name.as_deref().is_some_and(|row_name| {
            let row_owner = ws.repository_owner.as_deref().unwrap_or("");
            RepoRef::new(row_owner, name) == RepoRef::new(row_owner, row_name)
        }),
    }
}

fn summarize_workspace(ws: &Workspace) -> Value {
    json!({
        "id": ws.id.as_str(),
        "title": if ws.title.is_empty() { "Untitled" } else { &ws.title },
        "status": format!("{:?}", ws.status),
        "statusMessage": ws.status_message.as_deref(),
        "branch": &ws.branch,
        "baseRef": ws.base_ref.as_deref(),
        "repositoryPath": ws.repository_path.as_deref(),
        "repositoryOwner": ws.repository_owner.as_deref(),
        "repositoryName": ws.repository_name.as_deref(),
        "worktreePath": ws.worktree_path.as_deref(),
        "tags": &ws.tags,
        "label": &ws.label,
        "createdAt": ws.created_at.as_str(),
        "updatedAt": ws.updated_at.as_str(),
        "lastActivity": ws.last_activity.as_deref(),
    })
}

async fn open(
    api: &Arc<dyn WorkspaceApi>,
    caller_workspace_id: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    let id = args
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| "id is required".to_string())?;

    assert_mutable_workspace_id(id)?;

    let open_in_new_window = opt_bool(args, "openInNewWindow").unwrap_or(false);

    // Validate workspace exists
    let workspace_id = WorkspaceId::from_string(id.to_string());
    let _workspace = api
        .get_workspace(workspace_id.clone())
        .await
        .map_err(map_err)?;

    // Emit app:workspace-open event scoped to the caller (chief) workspace,
    // not the target workspace. App-level UI events are subscribed to via
    // the chief workspace context so subscribers can observe all workspace
    // navigation.
    let mut event_data = json!({
        "workspaceId": id,
        "openInNewWindow": open_in_new_window,
    });
    if let Some(agent_id) = caller_agent_id {
        event_data
            .as_object_mut()
            .unwrap()
            .insert("agentId".to_string(), json!(agent_id.as_str()));
    }
    let event = PublishEvent {
        workspace_id: caller_workspace_id.clone(),
        event_type: intent_core::events::APP_WORKSPACE_OPEN.to_string(),
        data: event_data,
    };
    api.publish_event(event).await.map_err(map_err)?;

    Ok(json!({
        "ok": true,
        "queued": true,
    }))
}

/// MCP resource MIME type for proposals (parity with FE `proposal-resource.ts`).
const PROPOSAL_RESOURCE_MIME_TYPE: &str = "application/vnd.intent.proposal+json";

/// Build proposal resource URI (parity with TS `proposalResourceId` + `createProposalResource`).
fn proposal_resource_uri(proposal: &Value) -> String {
    let kind = proposal
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("unknown");

    // Use applyToolCallId if present, otherwise use preview.title
    let id = proposal
        .get("applyToolCallId")
        .and_then(Value::as_str)
        .or_else(|| {
            proposal
                .get("preview")
                .and_then(|p| p.get("title"))
                .and_then(Value::as_str)
        })
        .unwrap_or("untitled");

    // RFC3986 percent-encode the id portion for URI path segment use
    let encoded_id = super::proposal::percent_encode_path_segment(id);
    format!("intent-proposal://{kind}/{encoded_id}")
}

/// Return a proposal with dual text+resource content items.
#[expect(clippy::unnecessary_wraps)] // dispatch arm helper; keeps the uniform Result shape
pub(crate) fn proposal_result(proposal: &Value) -> Result<Value, String> {
    // Build resource name from preview.title
    let name = proposal
        .get("preview")
        .and_then(|p| p.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("Proposal");

    // Build MCP content items: text item with {ok, proposal} + resource item
    let text_item = json!({
        "type": "text",
        "text": serde_json::to_string_pretty(&json!({
            "ok": true,
            "proposal": proposal
        })).unwrap_or_else(|_| "{}".to_string())
    });

    let resource_item = json!({
        "type": "resource",
        "resource": {
            "uri": proposal_resource_uri(proposal),
            "name": name,
            "mimeType": PROPOSAL_RESOURCE_MIME_TYPE,
            "text": serde_json::to_string(&proposal).unwrap_or_else(|_| "{}".to_string())
        }
    });

    // Return with __mcpContentItems marker (dispatch.rs will extract this)
    Ok(json!({
        "ok": true,
        "proposal": proposal,
        "__mcpContentItems": [text_item, resource_item]
    }))
}

/// Validate that a workspace ID is mutable (not __chief__).
fn assert_mutable_workspace_id(id: &str) -> Result<(), String> {
    if id.is_empty() {
        return Err("workspace id is required".to_string());
    }
    if id == "__chief__" {
        return Err("The Assistant virtual workspace cannot be modified".to_string());
    }
    Ok(())
}

/// Normalized workspace-create fields (parity with the TS
/// `WorkspaceCreateProposalFields` shape in `shared/types/proposal.ts`).
#[derive(Debug, Default)]
struct WorkspaceCreateFields {
    initial_prompt: Option<String>,
    repo_path: Option<String>,
    repo_type: &'static str,
    github_url: Option<String>,
    pr_number: Option<u64>,
    clone_path: Option<String>,
    /// `None` when the caller supplied no branch/baseRef; `create()` fills in
    /// the repo's actual default branch (or `main`) before building the preview.
    branch: Option<String>,
    is_new_repo: bool,
    scope: Option<String>,
    specialist: Option<String>,
}

/// Trimmed non-empty string field (TS `stringValue`).
fn string_value(params: &serde_json::Map<String, Value>, key: &str) -> Option<String> {
    params
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Strip a trailing `.git` suffix (case-insensitive). Compares bytes so
/// non-ASCII input can't hit a char-boundary panic; an ASCII byte match
/// guarantees the re-slice boundary is valid.
fn strip_git_suffix(s: &str) -> &str {
    if s.len() >= 4 && s.as_bytes()[s.len() - 4..].eq_ignore_ascii_case(b".git") {
        &s[..s.len() - 4]
    } else {
        s
    }
}

/// Case-insensitive prefix strip. Compares bytes so non-ASCII input can't
/// hit a char-boundary panic (prefixes are pure ASCII).
fn strip_prefix_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.len() >= prefix.len()
        && s.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
    {
        Some(&s[prefix.len()..])
    } else {
        None
    }
}

/// `owner/repo` shorthand check (TS `GITHUB_OWNER_REPO_PATTERN`).
fn is_owner_repo_shorthand(s: &str) -> bool {
    let mut parts = s.split('/');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(owner), Some(repo), None) => {
            let valid = |part: &str| {
                part.chars()
                    .all(|c| c.is_ascii_alphanumeric() || "_.-".contains(c))
            };
            !owner.is_empty()
                && !repo.is_empty()
                && !matches!(owner, "." | "..")
                && !matches!(repo, "." | "..")
                && valid(owner)
                && valid(repo)
        }
        _ => false,
    }
}

/// Convert a `repository` param (owner/repo shorthand, https URL, or git@
/// SSH form) to a canonical GitHub https URL (TS `repositoryToGithubUrl`).
pub(crate) fn repository_to_github_url(repository: &str) -> Option<String> {
    let trimmed = strip_git_suffix(repository.trim());
    if is_owner_repo_shorthand(trimmed) {
        return Some(format!("https://github.com/{trimmed}"));
    }

    if let Some(rest) = strip_prefix_ci(trimmed, "https://github.com/")
        .or_else(|| strip_prefix_ci(trimmed, "http://github.com/"))
    {
        let path = rest.split(['?', '#']).next().unwrap_or("");
        let mut segs = path.split('/').filter(|s| !s.is_empty());
        if let (Some(owner), Some(repo)) = (segs.next(), segs.next()) {
            return Some(format!(
                "https://github.com/{owner}/{}",
                strip_git_suffix(repo)
            ));
        }
        return None;
    }

    if let Some(rest) = strip_prefix_ci(trimmed, "git@github.com:") {
        let mut segs = rest.split('/').filter(|s| !s.is_empty());
        if let (Some(owner), Some(repo)) = (segs.next(), segs.next()) {
            return Some(format!(
                "https://github.com/{owner}/{}",
                strip_git_suffix(repo)
            ));
        }
    }

    None
}

/// Treat a `repository` param as a local path when it looks path-like
/// (TS `repositoryToLocalPath`).
fn repository_to_local_path(repository: &str) -> Option<String> {
    let t = repository.trim();
    if t.is_empty() {
        return None;
    }
    let bytes = t.as_bytes();
    let windows_drive = bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && (bytes[2] == b'/' || bytes[2] == b'\\');
    if t.starts_with('~') || t.starts_with("./") || t.starts_with('/') || windows_drive {
        return Some(t.to_string());
    }
    if !t.contains('/') {
        return Some(t.to_string());
    }
    None
}

/// Parse `https://github.com/<owner>/<repo>/pull/<n>` or `/issues/<n>` URLs
/// down to the plain repo URL. Returns the repo URL plus the PR number when
/// the URL was a pull-request link. The TS reference (`parseGithubPrUrl`)
/// only handles `/pull/`; issues URLs are normalized here too because Chief
/// agents pass them as `githubUrl` when proposing issue-fix workspaces.
fn parse_github_pr_or_issue_url(url: &str) -> Option<(String, Option<u64>)> {
    let rest = strip_prefix_ci(url.trim(), "https://")?;
    let (host, path) = rest.split_once('/')?;
    if !host.eq_ignore_ascii_case("github.com") && !host.eq_ignore_ascii_case("www.github.com") {
        return None;
    }
    let path = path.split(['?', '#']).next().unwrap_or("");
    let mut segs = path.split('/').filter(|s| !s.is_empty());
    let owner = segs.next()?;
    let repo = segs.next()?;
    let segment = segs.next()?;
    let number = segs.next()?;
    if segment != "pull" && segment != "issues" {
        return None;
    }
    let n: u64 = number.parse().ok()?;
    if n == 0 {
        return None;
    }
    let repo_url = format!("https://github.com/{owner}/{}", strip_git_suffix(repo));
    Some((repo_url, (segment == "pull").then_some(n)))
}

/// Whether a repository name (a workspace row's `repositoryName` or a
/// checkout folder name) names the same repository as `wanted.name`, under
/// [`RepoRef`] identity. The owner half is pinned to `wanted.owner` on both
/// sides so the comparison stays a plain `RepoRef` equality on the name.
fn repo_name_matches(wanted: &RepoRef, candidate: &str) -> bool {
    RepoRef::new(wanted.owner.as_str(), strip_git_suffix(candidate)) == *wanted
}

/// Port of the TS `normalizeWorkspaceCreateFields`: derive the editable
/// preview fields for a workspace-create proposal from raw caller params.
fn normalize_workspace_create_fields(
    params: &serde_json::Map<String, Value>,
) -> WorkspaceCreateFields {
    let initial_agent = params.get("initialAgent").and_then(Value::as_object);
    let repository = string_value(params, "repository");
    let owner_name_github_url = match (
        string_value(params, "repositoryOwner"),
        string_value(params, "repositoryName"),
    ) {
        (Some(owner), Some(name)) => Some(format!(
            "https://github.com/{owner}/{}",
            strip_git_suffix(&name)
        )),
        _ => None,
    };

    // Callers commonly pass a PR or issue URL directly as `githubUrl` (e.g.
    // when proposing a PR-review or issue-fix workspace). Strip the
    // `/pull/<n>` / `/issues/<n>` suffix down to the repo URL so the cloner
    // doesn't try to fetch a non-existent ref.
    let github_url_parsed =
        string_value(params, "githubUrl").and_then(|s| parse_github_pr_or_issue_url(&s));
    let pr_url_parsed =
        string_value(params, "prUrl").and_then(|s| parse_github_pr_or_issue_url(&s));
    let github_url = github_url_parsed
        .as_ref()
        .map(|(u, _)| u.clone())
        .or_else(|| string_value(params, "githubUrl"))
        .or_else(|| repository.as_deref().and_then(repository_to_github_url))
        .or(owner_name_github_url)
        .or_else(|| pr_url_parsed.as_ref().map(|(u, _)| u.clone()));
    // Only take `prUrl`'s number when its repo matches the resolved
    // `githubUrl`, so an issues URL of repo A plus a pull URL of repo B
    // can't yield a mismatched `(githubUrl, prNumber)` pair.
    let pr_number = github_url_parsed
        .as_ref()
        .and_then(|(_, n)| *n)
        .or_else(|| {
            pr_url_parsed.as_ref().and_then(|(u, n)| {
                if github_url.as_deref() == Some(u.as_str()) {
                    *n
                } else {
                    None
                }
            })
        });

    let repo_path = string_value(params, "repositoryPath")
        .or_else(|| string_value(params, "repoPath"))
        .or_else(|| {
            if github_url.is_none() {
                repository.as_deref().and_then(repository_to_local_path)
            } else {
                None
            }
        });

    // Intentional divergence from TS truthiness (`params.environmentConfig ?
    // 'remote' : 'local'`): only object values count as an environment
    // config, so `false` / `0` / `""` stay "local" here too.
    let repo_type = if github_url.is_some() {
        "github"
    } else if params
        .get("environmentConfig")
        .and_then(Value::as_object)
        .is_some()
    {
        "remote"
    } else {
        "local"
    };

    WorkspaceCreateFields {
        initial_prompt: initial_agent
            .and_then(|a| string_value(a, "prompt"))
            .or_else(|| string_value(params, "initialMessage"))
            .or_else(|| string_value(params, "initialPrompt"))
            .or_else(|| string_value(params, "prompt")),
        // workspace.service requires `clonePath` whenever `githubUrl` is set;
        // the cloner reuses an existing checkout when the directory already
        // points at the same remote, so falling back to `repoPath` lets MCP
        // callers omit `clonePath` when they only know the local repo path.
        clone_path: string_value(params, "clonePath").or_else(|| {
            if github_url.is_some() {
                repo_path.clone()
            } else {
                None
            }
        }),
        branch: string_value(params, "branch").or_else(|| string_value(params, "baseRef")),
        is_new_repo: params
            .get("isNewRepo")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        scope: string_value(params, "scope"),
        specialist: initial_agent
            .and_then(|a| string_value(a, "specialist"))
            .or_else(|| string_value(params, "specialist")),
        repo_path,
        repo_type,
        github_url,
        pr_number,
    }
}

/// Serialize normalized fields as the `preview.workspaceCreate` object,
/// omitting unset optionals (parity with TS JSON serialization dropping
/// `undefined` values).
fn workspace_create_preview(fields: &WorkspaceCreateFields) -> Value {
    let mut m = serde_json::Map::new();
    if let Some(v) = &fields.initial_prompt {
        m.insert("initialPrompt".to_string(), json!(v));
    }
    if let Some(v) = &fields.repo_path {
        m.insert("repoPath".to_string(), json!(v));
    }
    m.insert("repoType".to_string(), json!(fields.repo_type));
    if let Some(v) = &fields.github_url {
        m.insert("githubUrl".to_string(), json!(v));
    }
    if let Some(n) = fields.pr_number {
        m.insert("prNumber".to_string(), json!(n));
    }
    if let Some(v) = &fields.clone_path {
        m.insert("clonePath".to_string(), json!(v));
    }
    m.insert(
        "branch".to_string(),
        json!(fields.branch.as_deref().unwrap_or("main")),
    );
    m.insert("isNewRepo".to_string(), json!(fields.is_new_repo));
    if let Some(v) = &fields.scope {
        m.insert("scope".to_string(), json!(v));
    }
    if let Some(v) = &fields.specialist {
        m.insert("specialist".to_string(), json!(v));
    }
    Value::Object(m)
}

/// Resolve a GitHub URL to a locally-known repository path using workspace
/// rows the daemon already stores (mirrors the intent of the FE known-repos
/// lookup `lookupKnownRepoLocalPath`). Matching tiers:
/// 1. Strict: `repositoryOwner` + `repositoryName` both match.
/// 2. Name-only: ownerless rows whose `repositoryName` matches.
/// 3. Path-basename: ownerless rows whose folder name matches.
///
/// Returns `None` unless the winning tier yields a single distinct path.
async fn lookup_known_repo_local_path(
    api: &Arc<dyn WorkspaceApi>,
    github_url: &str,
) -> Option<String> {
    let wanted = GitRemoteUrl::parse(github_url)?.github_repo()?;
    let workspaces = api
        .list_workspaces(intent_core::WorkspaceListFilter::WITH_ARCHIVED)
        .await
        .ok()?;

    let mut strict = Vec::new();
    let mut name_only = Vec::new();
    let mut basename_only = Vec::new();
    for ws in &workspaces {
        // Skip deleted workspaces: their repositoryPath may no longer exist
        // on disk (the FE lookup consults user-visible checkouts only).
        if ws.status == WorkspaceStatus::Deleted {
            continue;
        }
        let Some(path) = ws.repository_path.as_deref().filter(|p| !p.is_empty()) else {
            continue;
        };
        if path.contains("/.clones/") || path.contains("\\.clones\\") {
            continue;
        }
        let entry_owner = ws.repository_owner.as_deref().filter(|o| !o.is_empty());
        let entry_name = ws.repository_name.as_deref().filter(|n| !n.is_empty());
        let entry_basename = path.rsplit(['/', '\\']).next();

        if entry_name.is_some_and(|n| repo_name_matches(&wanted, n)) {
            // Strict tier: the row's full slug under `RepoRef` identity
            // (`ws.repo()` is `None` for ownerless rows, which fall through
            // to the name-only tier).
            let row = ws
                .repo()
                .map(|r| RepoRef::new(r.owner.as_str(), strip_git_suffix(&r.name)));
            if row.as_ref() == Some(&wanted) {
                strict.push(path.to_string());
            } else if entry_owner.is_none() {
                name_only.push(path.to_string());
            }
        } else if entry_owner.is_none()
            && entry_basename.is_some_and(|b| repo_name_matches(&wanted, b))
        {
            basename_only.push(path.to_string());
        }
    }

    strict.sort();
    strict.dedup();
    if strict.len() == 1 {
        return Some(strict.remove(0));
    }
    if !strict.is_empty() {
        return None;
    }
    name_only.sort();
    name_only.dedup();
    if name_only.len() == 1 {
        return Some(name_only.remove(0));
    }
    basename_only.sort();
    basename_only.dedup();
    if basename_only.len() == 1 {
        return Some(basename_only.remove(0));
    }
    None
}

fn build_assistant_workspace_create(
    raw_params: &serde_json::Map<String, Value>,
    payload_params: &serde_json::Map<String, Value>,
    fields: &WorkspaceCreateFields,
    resolved_default_branch: Option<&str>,
) -> Result<intent_core::WorkspaceCreate, String> {
    let mut create_params = payload_params.clone();
    create_params.remove("origin");
    if let Some(title) = string_value(raw_params, "title") {
        create_params.insert("title".to_string(), json!(title));
    }
    if let Some(status_message) = string_value(raw_params, "statusMessage") {
        create_params.insert("statusMessage".to_string(), json!(status_message));
    }
    let is_github_pick = fields.github_url.is_some() && fields.clone_path.is_none();
    if is_github_pick {
        create_params.remove("repositoryPath");
        create_params.remove("clonePath");
    } else {
        if let Some(path) = &fields.repo_path {
            create_params.insert("repositoryPath".to_string(), json!(path));
        }
        if let Some(path) = &fields.clone_path {
            create_params.insert("clonePath".to_string(), json!(path));
        }
    }
    if let Some(url) = &fields.github_url {
        create_params.insert("githubUrl".to_string(), json!(url));
    }
    if let Some(n) = fields.pr_number {
        create_params.insert("prNumber".to_string(), json!(n));
    }
    if let Some(base_ref) = resolved_default_branch
        .map(str::to_string)
        .or_else(|| string_value(raw_params, "branch"))
        .or_else(|| string_value(raw_params, "baseRef"))
    {
        create_params.insert("baseRef".to_string(), json!(base_ref));
    }
    create_params.remove("branch");
    if fields.is_new_repo {
        create_params.insert("isNewRepo".to_string(), json!(true));
    }
    if let Some(scope) = &fields.scope {
        create_params.insert("scope".to_string(), json!(scope));
    }
    let mut initial_agent = create_params
        .get("initialAgent")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    initial_agent.remove("agentId");
    if !initial_agent.contains_key("prompt") {
        if let Some(prompt) = &fields.initial_prompt {
            initial_agent.insert("prompt".to_string(), json!(prompt));
        }
    }
    if !initial_agent.contains_key("specialist") {
        if let Some(specialist) = &fields.specialist {
            initial_agent.insert("specialist".to_string(), json!(specialist));
        }
    }
    if !initial_agent.contains_key("agentType") {
        initial_agent.insert("agentType".to_string(), json!("workspace"));
    }
    let mut metadata = initial_agent
        .get("metadata")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    metadata.insert("isInitialAgent".to_string(), json!(true));
    if let Some(specialist) = initial_agent
        .get("specialist")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        metadata.insert("specialist".to_string(), json!(specialist));
    }
    initial_agent.insert("metadata".to_string(), Value::Object(metadata));
    create_params.insert("initialAgent".to_string(), Value::Object(initial_agent));
    serde_json::from_value(Value::Object(create_params))
        .map_err(|e| format!("invalid workspace-create params: {e}"))
}

async fn create(
    api: &Arc<dyn WorkspaceApi>,
    workspace_id: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    args: &Value,
) -> Result<Value, String> {
    // Build workspace-create proposal from params
    let params = args.as_object().cloned().unwrap_or_default();
    let raw_params_snapshot = params.clone();

    // Extract title for preview
    let title = params
        .get("title")
        .and_then(Value::as_str)
        .map(|s| format!(": {s}"))
        .unwrap_or_default();

    let mut fields = normalize_workspace_create_fields(&params);

    // Hydrate repoPath/clonePath from repositories the daemon already knows
    // (parity with FE `hydrateWorkspaceCreateProposal`): when the caller only
    // sends a GitHub URL for a repo that already has local workspaces, fill
    // in the local checkout so the user can apply without picking a folder.
    if fields.repo_path.is_none() {
        if let Some(url) = fields.github_url.clone() {
            if let Some(path) = lookup_known_repo_local_path(api, &url).await {
                fields.repo_path = Some(path.clone());
                if fields.clone_path.is_none() {
                    fields.clone_path = Some(path);
                }
            }
        }
    }

    // Best-effort branch defaulting + validation against the local checkout
    // (monorepo#761). Only runs when the proposal references a local repo
    // path that exists on disk; any repo-open/IO failure degrades silently
    // (empty branch falls back to `main`, no warning) — propose never fails
    // because of validation. Apply-time worktree provisioning stays the
    // enforcement point.
    let mut warnings: Vec<String> = Vec::new();
    // The default branch actually resolved from the local repo (not the
    // static `main` fallback); written back into the payload below so
    // applying the proposal provisions from the same branch the preview
    // shows instead of whatever HEAD happens to be.
    let mut resolved_default_branch: Option<String> = None;
    let local_repo = fields
        .repo_path
        .clone()
        .filter(|p| std::path::Path::new(p).exists());
    match (fields.branch.clone(), local_repo) {
        // Explicit branch + local repo: apply-time canonicalises the wire
        // `baseRef` (allowlist remote-prefix strip) before `provision_worktree`
        // resolves it with the 3-spec order against `input.remote` (default
        // `origin`) — mirror both steps here so propose-time and apply-time
        // agree on what "resolvable" means.
        (Some(branch), Some(repo_path)) => {
            let canonical = intent_git::refs::canonicalise_base_ref(&branch);
            let remote = string_value(&params, "remote").unwrap_or_else(|| "origin".to_string());
            let p = repo_path.clone();
            let resolved = tokio::task::spawn_blocking(move || {
                intent_git::worktree::base_ref_resolves(
                    std::path::Path::new(&p),
                    &canonical,
                    &remote,
                )
            })
            .await;
            if matches!(resolved, Ok(Ok(false))) {
                warnings.push(format!(
                    "Base branch '{branch}' does not exist in {repo_path}; \
                     the default branch will be preselected in the dialog"
                ));
            }
        }
        // Empty branch + local repo: default to the repo's actual default
        // branch (origin/HEAD, else HEAD's branch), `main` as last resort.
        (None, Some(repo_path)) => {
            let default = tokio::task::spawn_blocking(move || {
                intent_git::branches::repo_default_branch(std::path::Path::new(&repo_path))
            })
            .await;
            fields.branch = Some(match default {
                Ok(Ok(name)) => {
                    resolved_default_branch = Some(name.clone());
                    name
                }
                _ => "main".to_string(),
            });
        }
        // No local repo to ask (GitHub-URL-only, missing path): static
        // default; the FE branch listing handles those flows.
        (None, None) => fields.branch = Some("main".to_string()),
        (Some(_), None) => {}
    }

    // Payload params: strip preview-only fields (TS
    // `workspaceCreatePayloadParams`) and write back the normalized repo
    // fields so applying the proposal uses the same sane values the preview
    // shows (e.g. an issues URL stripped down to the repo URL).
    let mut payload_params = params;
    payload_params.remove("title");
    payload_params.remove("statusMessage");
    if let Some(url) = &fields.github_url {
        payload_params.insert("githubUrl".to_string(), json!(url));
    }
    if let Some(n) = fields.pr_number {
        payload_params.insert("prNumber".to_string(), json!(n));
    }
    if let Some(path) = &fields.repo_path {
        payload_params.insert("repositoryPath".to_string(), json!(path));
    }
    if let Some(path) = &fields.clone_path {
        payload_params.insert("clonePath".to_string(), json!(path));
    }
    // Write the repo-resolved default branch back as `baseRef` (the wire key
    // the FE apply path also maps the dialog's branch into) so a direct
    // payload apply provisions from the branch the preview shows, not from
    // whatever HEAD the checkout happens to be on. The static `main` fallback
    // is intentionally NOT written back: it is a display guess, and forcing it
    // into the payload could turn a working HEAD-based apply into a failure
    // when no `main` exists.
    if let Some(branch) = &resolved_default_branch {
        payload_params.insert("baseRef".to_string(), json!(branch));
    }

    // `warnings` is the optional `preview.warnings?: string[]` of the TS
    // reference (`shared/types/proposal.ts`); omitted when empty, matching
    // JSON serialization dropping `undefined`.
    let mut preview = serde_json::Map::new();
    preview.insert(
        "title".to_string(),
        json!(format!("Create workspace{}", title)),
    );
    preview.insert(
        "summary".to_string(),
        json!("Review and adjust workspace creation details before creating a new space."),
    );
    preview.insert(
        "workspaceCreate".to_string(),
        workspace_create_preview(&fields),
    );
    if !warnings.is_empty() {
        preview.insert("warnings".to_string(), json!(warnings));
    }

    // A per-card identity (as for workspace-transfer): without it the card is
    // keyed by its title, so a later card with the same title or content
    // inherited an earlier card's pending/resolution and local apply state.
    let mut proposal = json!({
        "kind": "workspace-create",
        "applyToolCallId": format!("workspace-create-{}", uuid::Uuid::new_v4()),
        "payload": {
            "operation": "workspace.create",
            "params": payload_params
        },
        "preview": preview
    });

    let mut extra_fields = serde_json::Map::new();
    if let Some(caller) = caller_agent_id {
        let auto_approve = api
            .agent_get(caller.clone(), Some(workspace_id.clone()))
            .await
            .ok()
            .is_some_and(|lite| {
                crate::mcp_server::bindings::workspace::caller_can_auto_approve_proposals(&lite)
            });
        if auto_approve {
            let idempotency_key = string_value(&raw_params_snapshot, "idempotencyKey")
                .unwrap_or_else(|| format!("workspace-create-{}", uuid::Uuid::new_v4()));
            let normalized_payload = proposal
                .get("payload")
                .and_then(|p| p.get("params"))
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            match build_assistant_workspace_create(
                &raw_params_snapshot,
                &normalized_payload,
                &fields,
                resolved_default_branch.as_deref(),
            ) {
                Ok(input) => {
                    extra_fields =
                        crate::mcp_server::bindings::workspace::try_auto_approve_workspace_create(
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
                    crate::mcp_server::bindings::workspace::record_auto_approve_fallback(
                        &mut proposal,
                        &error,
                        &mut extra_fields,
                    );
                }
            }
            if let Some(proposal_id) = proposal.get("applyToolCallId").and_then(Value::as_str) {
                extra_fields.insert("proposalId".to_string(), json!(proposal_id));
            }
        }
    }

    let mut result = proposal_result(&proposal)?;
    crate::mcp_server::bindings::workspace::merge_proposal_result_fields(
        &mut result,
        &extra_fields,
    );
    Ok(result)
}

async fn archive(api: &Arc<dyn WorkspaceApi>, args: &Value) -> Result<Value, String> {
    let id = args
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| "id is required".to_string())?;

    assert_mutable_workspace_id(id)?;

    // Validate workspace exists (id validation, not a listing: retired ids stay deletable)
    let workspaces = api
        .list_workspaces(intent_core::WorkspaceListFilter::ALL)
        .await
        .map_err(map_err)?;
    let workspace = workspaces
        .iter()
        .find(|w| w.id.as_str() == id)
        .ok_or_else(|| format!("Workspace not found: {id}"))?;

    // Build bulk-op proposal with single item
    let summary = workspace
        .repository_name
        .as_deref()
        .or(workspace.repository_path.as_deref())
        .map_or_else(|| format!("{:?}", workspace.status), String::from);

    // A per-card identity (as for workspace-create): without it the card is
    // keyed by its title, so a later card with the same title inherited an
    // earlier card's pending/resolution and applied state (intent-hq/intent#8560).
    let proposal = json!({
        "kind": "bulk-op",
        "applyToolCallId": format!("bulk-op-{}", uuid::Uuid::new_v4()),
        "payload": {
            "operation": "workspace.bulkArchive",
            "ids": [id]
        },
        "preview": {
            "title": "Archive 1 workspace",
            "summary": "Review the selected workspaces before archiving them.",
            "applyLabel": "Archive",
            "bulkItems": [{
                "id": id,
                "title": if workspace.title.is_empty() { id } else { &workspace.title },
                "summary": summary,
                "selected": true,
                "metadata": summarize_workspace(workspace)
            }]
        }
    });

    proposal_result(&proposal)
}

async fn delete(api: &Arc<dyn WorkspaceApi>, args: &Value) -> Result<Value, String> {
    let id = args
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| "id is required".to_string())?;

    assert_mutable_workspace_id(id)?;

    // Validate workspace exists (id validation, not a listing: retired ids stay deletable)
    let workspaces = api
        .list_workspaces(intent_core::WorkspaceListFilter::ALL)
        .await
        .map_err(map_err)?;
    let workspace = workspaces
        .iter()
        .find(|w| w.id.as_str() == id)
        .ok_or_else(|| format!("Workspace not found: {id}"))?;

    // Build bulk-op proposal with single item
    let summary = workspace
        .repository_name
        .as_deref()
        .or(workspace.repository_path.as_deref())
        .map_or_else(|| format!("{:?}", workspace.status), String::from);

    // A per-card identity (as for workspace-create): without it the card is
    // keyed by its title, so a later card with the same title inherited an
    // earlier card's pending/resolution and applied state (intent-hq/intent#8560).
    let proposal = json!({
        "kind": "bulk-op",
        "applyToolCallId": format!("bulk-op-{}", uuid::Uuid::new_v4()),
        "payload": {
            "operation": "workspace.bulkDelete",
            "ids": [id]
        },
        "preview": {
            "title": "Delete 1 workspace",
            "summary": "Review the selected workspaces before deleting them.",
            "applyLabel": "Delete",
            "bulkItems": [{
                "id": id,
                "title": if workspace.title.is_empty() { id } else { &workspace.title },
                "summary": summary,
                "selected": true,
                "metadata": summarize_workspace(workspace)
            }],
            "warnings": ["Deleting workspaces is destructive. Confirm the selected workspaces before applying."]
        }
    });

    proposal_result(&proposal)
}

async fn bulk_archive(api: &Arc<dyn WorkspaceApi>, args: &Value) -> Result<Value, String> {
    let ids = args
        .get("ids")
        .and_then(Value::as_array)
        .ok_or_else(|| "ids must be a non-empty array".to_string())?;

    if ids.is_empty() {
        return Err("ids must be a non-empty array".to_string());
    }

    // Validate all IDs are mutable
    for id_val in ids {
        if let Some(id) = id_val.as_str() {
            assert_mutable_workspace_id(id)?;
        } else {
            return Err("all ids must be strings".to_string());
        }
    }

    // Validate all workspaces exist (id validation, not a listing: retired ids stay deletable)
    let workspaces = api
        .list_workspaces(intent_core::WorkspaceListFilter::ALL)
        .await
        .map_err(map_err)?;
    let mut bulk_items = Vec::new();

    for id_val in ids {
        let id = id_val.as_str().unwrap(); // Already validated above
        let workspace = workspaces
            .iter()
            .find(|w| w.id.as_str() == id)
            .ok_or_else(|| format!("Workspace not found: {id}"))?;

        let summary = workspace
            .repository_name
            .as_deref()
            .or(workspace.repository_path.as_deref())
            .map_or_else(|| format!("{:?}", workspace.status), String::from);

        bulk_items.push(json!({
            "id": id,
            "title": if workspace.title.is_empty() { id } else { &workspace.title },
            "summary": summary,
            "selected": true,
            "metadata": summarize_workspace(workspace)
        }));
    }

    let count = ids.len();
    // A per-card identity (as for workspace-create): without it the card is
    // keyed by its title, so a later card with the same title inherited an
    // earlier card's pending/resolution and applied state (intent-hq/intent#8560).
    let proposal = json!({
        "kind": "bulk-op",
        "applyToolCallId": format!("bulk-op-{}", uuid::Uuid::new_v4()),
        "payload": {
            "operation": "workspace.bulkArchive",
            "ids": ids
        },
        "preview": {
            "title": format!("Archive {} workspace{}", count, if count == 1 { "" } else { "s" }),
            "summary": "Review the selected workspaces before archiving them.",
            "applyLabel": "Archive",
            "bulkItems": bulk_items
        }
    });

    proposal_result(&proposal)
}

async fn bulk_delete(api: &Arc<dyn WorkspaceApi>, args: &Value) -> Result<Value, String> {
    let ids = args
        .get("ids")
        .and_then(Value::as_array)
        .ok_or_else(|| "ids must be a non-empty array".to_string())?;

    if ids.is_empty() {
        return Err("ids must be a non-empty array".to_string());
    }

    // Validate all IDs are mutable
    for id_val in ids {
        if let Some(id) = id_val.as_str() {
            assert_mutable_workspace_id(id)?;
        } else {
            return Err("all ids must be strings".to_string());
        }
    }

    // Validate all workspaces exist (id validation, not a listing: retired ids stay deletable)
    let workspaces = api
        .list_workspaces(intent_core::WorkspaceListFilter::ALL)
        .await
        .map_err(map_err)?;
    let mut bulk_items = Vec::new();

    for id_val in ids {
        let id = id_val.as_str().unwrap(); // Already validated above
        let workspace = workspaces
            .iter()
            .find(|w| w.id.as_str() == id)
            .ok_or_else(|| format!("Workspace not found: {id}"))?;

        let summary = workspace
            .repository_name
            .as_deref()
            .or(workspace.repository_path.as_deref())
            .map_or_else(|| format!("{:?}", workspace.status), String::from);

        bulk_items.push(json!({
            "id": id,
            "title": if workspace.title.is_empty() { id } else { &workspace.title },
            "summary": summary,
            "selected": true,
            "metadata": summarize_workspace(workspace)
        }));
    }

    let count = ids.len();
    // A per-card identity (as for workspace-create): without it the card is
    // keyed by its title, so a later card with the same title inherited an
    // earlier card's pending/resolution and applied state (intent-hq/intent#8560).
    let proposal = json!({
        "kind": "bulk-op",
        "applyToolCallId": format!("bulk-op-{}", uuid::Uuid::new_v4()),
        "payload": {
            "operation": "workspace.bulkDelete",
            "ids": ids
        },
        "preview": {
            "title": format!("Delete {} workspace{}", count, if count == 1 { "" } else { "s" }),
            "summary": "Review the selected workspaces before deleting them.",
            "applyLabel": "Delete",
            "bulkItems": bulk_items,
            "warnings": ["Deleting workspaces is destructive. Confirm the selected workspaces before applying."]
        }
    });

    proposal_result(&proposal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_core::{BoxFuture, Error, Result, Workspace, WorkspaceStatus};
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct FakeApi {
        workspaces: Arc<Mutex<Vec<Workspace>>>,
        events: Arc<Mutex<Vec<PublishEvent>>>,
        plan_calls: Arc<Mutex<Vec<WorkspaceId>>>,
        plan_error: bool,
        search_calls: Arc<Mutex<Vec<SearchCall>>>,
    }

    type SearchCall = (
        WorkspaceId,
        intent_core::CrossWorkspaceSearch,
        Option<RepoRef>,
    );

    impl FakeApi {
        fn published_events(&self) -> Vec<PublishEvent> {
            self.events.lock().unwrap().clone()
        }
    }

    impl WorkspaceApi for FakeApi {
        fn list_workspaces(
            &self,
            filter: intent_core::WorkspaceListFilter,
        ) -> BoxFuture<'_, Result<Vec<Workspace>>> {
            let workspaces: Vec<Workspace> = self
                .workspaces
                .lock()
                .unwrap()
                .iter()
                .filter(|w| filter.admits(w))
                .cloned()
                .collect();
            Box::pin(async move { Ok(workspaces) })
        }

        fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
            let workspaces = self.workspaces.lock().unwrap().clone();
            Box::pin(async move {
                workspaces
                    .into_iter()
                    .find(|w| w.id == id)
                    .ok_or_else(|| Error::NotFound(format!("Workspace not found: {}", id.as_str())))
            })
        }

        fn publish_event(&self, event: PublishEvent) -> BoxFuture<'_, Result<()>> {
            let events = self.events.clone();
            Box::pin(async move {
                events.lock().unwrap().push(event);
                Ok(())
            })
        }

        fn app_workspaces_search(
            &self,
            workspace_id: WorkspaceId,
            search: intent_core::CrossWorkspaceSearch,
            repository: Option<RepoRef>,
        ) -> BoxFuture<'_, Result<Value>> {
            self.search_calls
                .lock()
                .unwrap()
                .push((workspace_id, search, repository));
            Box::pin(async {
                Ok(json!({
                    "matches": [{ "id": "ws-fe", "title": "Login polish", "repository": "intent-hq/cloudlands-fe" }],
                    "truncated": false,
                }))
            })
        }

        fn workspace_transfer_plan(
            &self,
            id: WorkspaceId,
        ) -> BoxFuture<'_, Result<intent_core::transfer::TransferPlan>> {
            self.plan_calls.lock().unwrap().push(id.clone());
            Box::pin(async move {
                if self.plan_error {
                    return Err(Error::Internal("transfer plan unavailable".to_string()));
                }
                Ok(serde_json::from_value(json!({
                    "manifest": {
                        "formatVersion": 1, "creatingIntentdVersion": "test",
                        "workspaceId": id, "createdAt": "2026-01-01T00:00:00Z",
                        "tables": [], "assets": [], "attachments": [],
                        "git": { "hasRepository": true, "dirtyFiles": ["file.txt"], "sandboxBranches": [] }
                    },
                    "totalSizeBytes": 0, "dbRowBytes": 0, "assetBytes": 0,
                    "attachmentBytes": 0, "estimatedGitBundleBytes": 0,
                    "warnings": [{ "code": "uncommitted-changes", "message": "Uncommitted file will be snapshotted." }]
                })).unwrap())
            })
        }
    }

    fn make_workspace(id: &str, title: &str) -> Workspace {
        Workspace {
            id: WorkspaceId::from_string(id),
            title: title.to_string(),
            branch: "main".to_string(),
            created_at: "2026-01-01T00:00:00Z".to_string(),
            updated_at: "2026-01-01T00:00:00Z".to_string(),
            repository_path: Some("/repo".to_string()),
            repository_owner: Some("owner".to_string()),
            repository_name: Some("repo".to_string()),
            ..Default::default()
        }
    }

    /// `app.workspaces.delete` / `bulkDelete` validate ids against every
    /// row, retired included: a retired workspace stays deletable (its id is
    /// not reported as not found just because lists hide it).
    #[tokio::test]
    async fn delete_accepts_retired_workspace_ids() {
        let fake = Arc::new(FakeApi::default());
        let mut retired = make_workspace("ws-retired", "Retired");
        retired.status = WorkspaceStatus::Retired;
        retired.archived = true;
        fake.workspaces.lock().unwrap().push(retired);
        let api: Arc<dyn WorkspaceApi> = fake;
        let chief = WorkspaceId::chief();
        let one = dispatch(&api, &chief, None, "delete", &json!({ "id": "ws-retired" })).await;
        assert!(
            one.as_ref().err().is_none_or(|e| !e.contains("not found")),
            "{one:?}"
        );
        let bulk = dispatch(
            &api,
            &chief,
            None,
            "bulkDelete",
            &json!({ "ids": ["ws-retired"] }),
        )
        .await;
        assert!(
            bulk.as_ref().err().is_none_or(|e| !e.contains("not found")),
            "{bulk:?}"
        );
    }

    /// `app.workspaces.list` (the ws.app.* MCP binding) hides retired
    /// workspaces unless `filter.includeRetired: true` — even a
    /// `status: "retired"` filter alone does not surface them.
    #[tokio::test]
    async fn list_hides_retired_unless_include_retired() {
        let fake = Arc::new(FakeApi::default());
        let live = make_workspace("ws-live", "Live");
        let mut retired = make_workspace("ws-retired", "Retired");
        retired.status = WorkspaceStatus::Retired;
        retired.archived = true;
        retired.retired_at = Some("2026-10-22T00:00:00Z".to_string());
        fake.workspaces.lock().unwrap().extend([live, retired]);
        let api: Arc<dyn WorkspaceApi> = fake;
        let chief = WorkspaceId::chief();
        let ids = |v: Value| -> Vec<String> {
            v.as_array()
                .unwrap()
                .iter()
                .map(|w| w["id"].as_str().unwrap().to_string())
                .collect()
        };

        let default = dispatch(&api, &chief, None, "list", &json!({}))
            .await
            .unwrap();
        assert_eq!(ids(default), vec!["ws-live"]);
        let by_status = dispatch(
            &api,
            &chief,
            None,
            "list",
            &json!({ "filter": { "status": "retired" } }),
        )
        .await
        .unwrap();
        assert!(ids(by_status).is_empty());
        let opted_in = dispatch(
            &api,
            &chief,
            None,
            "list",
            &json!({ "filter": { "includeRetired": true } }),
        )
        .await
        .unwrap();
        let mut got = ids(opted_in);
        got.sort();
        assert_eq!(got, vec!["ws-live", "ws-retired"]);
    }

    /// `filter.includeRetired` is strictly boolean: explicit `false` behaves
    /// like omission, and a non-boolean value is an invalid-params error
    /// instead of silently meaning `false`.
    #[tokio::test]
    async fn list_rejects_a_non_boolean_include_retired() {
        let fake = Arc::new(FakeApi::default());
        let mut retired = make_workspace("ws-retired", "Retired");
        retired.status = WorkspaceStatus::Retired;
        retired.archived = true;
        fake.workspaces
            .lock()
            .unwrap()
            .extend([make_workspace("ws-live", "Live"), retired]);
        let api: Arc<dyn WorkspaceApi> = fake;
        let chief = WorkspaceId::chief();
        let list = |filter: Value| {
            let api = api.clone();
            let chief = chief.clone();
            async move { dispatch(&api, &chief, None, "list", &json!({ "filter": filter })).await }
        };
        let count = |v: Value| v.as_array().unwrap().len();

        assert_eq!(
            count(list(json!({ "includeRetired": false })).await.unwrap()),
            1
        );
        assert_eq!(
            count(list(json!({ "includeRetired": true })).await.unwrap()),
            2
        );
        for bad in [json!("true"), Value::Null, json!(1), json!({})] {
            let err = list(json!({ "includeRetired": bad.clone() }))
                .await
                .expect_err("non-boolean includeRetired must be rejected");
            assert!(
                err.contains("invalid params") && err.contains("includeRetired"),
                "{bad}: {err}"
            );
        }
    }

    /// `app.workspaces.search` peels `repository` beside the shared
    /// crossWorkspace search arguments and adds workspace links to rows.
    #[tokio::test]
    async fn search_parses_arguments_and_links_rows() {
        let fake = Arc::new(FakeApi::default());
        let api: Arc<dyn WorkspaceApi> = fake.clone();
        let chief = WorkspaceId::from_string(intent_core::CHIEF_WORKSPACE_ID);
        let v = dispatch(
            &api,
            &chief,
            None,
            "search",
            &json!({ "query": " login ", "pr": "#7", "repository": " Intent-HQ/cloudlands-fe.git ", "limit": 5 }),
        )
        .await
        .unwrap();
        assert!(v["matches"][0]["link"].as_str().unwrap().contains("ws-fe"));
        assert!(v["matches"][0]["markdownLink"].is_string());
        let calls = fake.search_calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 1);
        let (caller, search, repository) = &calls[0];
        assert!(caller.is_chief());
        assert_eq!(search.query.as_deref(), Some("login"));
        assert!(search.pr.is_some());
        assert_eq!(search.limit, 5);
        assert_eq!(
            repository.as_ref(),
            Some(&RepoRef::new("intent-hq", "cloudlands-fe"))
        );

        dispatch(&api, &chief, None, "search", &json!({ "pr": 12 }))
            .await
            .unwrap();
        assert_eq!(fake.search_calls.lock().unwrap()[1].2, None);

        for (args, needle) in [
            (
                json!({ "query": "x", "repository": "cloudlands-fe" }),
                "owner/name",
            ),
            (json!({ "query": "x", "repository": "a/b/c" }), "owner/name"),
            (json!({ "query": "x", "repository": "/b" }), "owner/name"),
            (json!({ "query": "x", "repository": 7 }), "owner/name"),
            (json!({ "repository": "a/b" }), "non-empty query"),
        ] {
            let err = dispatch(&api, &chief, None, "search", &args)
                .await
                .unwrap_err();
            assert!(err.contains(needle), "{args}: {err}");
        }
        assert_eq!(fake.search_calls.lock().unwrap().len(), 2);

        let err = dispatch(
            &api,
            &WorkspaceId::from_string("amber-forest"),
            None,
            "search",
            &json!({ "query": "x" }),
        )
        .await
        .unwrap_err();
        assert_eq!(err, "ws.app.* is only available in the Assistant workspace");
    }

    #[tokio::test]
    async fn test_dispatch_rejects_non_chief_workspace() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
        let non_chief_id = WorkspaceId::from_string("amber-forest");
        let result = dispatch(&api, &non_chief_id, None, "list", &json!({})).await;
        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err(),
            "ws.app.* is only available in the Assistant workspace"
        );
    }

    #[tokio::test]
    async fn transfer_rejects_non_chief_and_bad_arguments_before_planning() {
        let fake = Arc::new(FakeApi::default());
        let api: Arc<dyn WorkspaceApi> = fake.clone();
        let denied = dispatch(
            &api,
            &WorkspaceId::new(),
            None,
            "transfer",
            &json!({"id": "ws-1"}),
        )
        .await
        .unwrap_err();
        assert!(denied.contains("only available in the Assistant"));
        for args in [
            json!(null),
            json!({}),
            json!({"id": 4}),
            json!({"id": "  "}),
            json!({"id": "__chief__"}),
            json!({"id": "ws-1", "destination": null}),
            json!({"id": "ws-1", "destination": 3}),
            json!({"id": "ws-1", "destination": " "}),
            json!({"id": "ws-1", "archiveSource": false}),
        ] {
            assert!(
                dispatch(&api, &WorkspaceId::chief(), None, "transfer", &args)
                    .await
                    .is_err(),
                "{args}"
            );
        }
        assert!(fake.plan_calls.lock().unwrap().is_empty());
        assert!(fake.published_events().is_empty());
    }

    #[tokio::test]
    async fn transfer_rejects_ineligible_workspaces_before_planning() {
        let fake = Arc::new(FakeApi::default());
        let mut deleted = make_workspace("deleted", "Deleted");
        deleted.status = WorkspaceStatus::Deleted;
        let mut pending = make_workspace("pending", "Pending");
        pending.pending_delete_at = Some("2026-01-01T00:00:00Z".into());
        let mut pathless = make_workspace("pathless", "Pathless");
        pathless.repository_path = None;
        fake.workspaces
            .lock()
            .unwrap()
            .extend([deleted, pending, pathless]);
        let api: Arc<dyn WorkspaceApi> = fake.clone();
        for (id, message) in [
            ("missing", "not found"),
            ("deleted", "cannot be transferred"),
            ("pending", "cannot be transferred"),
            ("pathless", "no source path"),
        ] {
            let error = dispatch(
                &api,
                &WorkspaceId::chief(),
                None,
                "transfer",
                &json!({"id": id}),
            )
            .await
            .unwrap_err();
            assert!(error.contains(message), "{error}");
        }
        assert!(fake.plan_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn transfer_returns_unique_readonly_proposals_with_plan_warnings() {
        let fake = Arc::new(FakeApi::default());
        let mut workspace = make_workspace("ws-1", "Project One");
        workspace.worktree_path = Some("/repo/worktrees/project-one".into());
        fake.workspaces.lock().unwrap().push(workspace.clone());
        let before = serde_json::to_value(&workspace).unwrap();
        let api: Arc<dyn WorkspaceApi> = fake.clone();
        let first = dispatch(
            &api,
            &WorkspaceId::chief(),
            None,
            "transfer",
            &json!({"id": "ws-1", "destination": "  Laptop  "}),
        )
        .await
        .unwrap();
        let second = dispatch(
            &api,
            &WorkspaceId::chief(),
            None,
            "transfer",
            &json!({"id": "ws-1"}),
        )
        .await
        .unwrap();
        let proposal = &first["proposal"];
        assert_eq!(proposal["kind"], "workspace-transfer");
        assert_eq!(
            proposal["payload"],
            json!({"operation": "workspace.transfer", "workspaceId": "ws-1", "sourceWorkspacePath": "/repo/worktrees/project-one", "destination": "Laptop"})
        );
        assert_eq!(proposal["preview"]["title"], "Transfer Project One");
        assert_eq!(
            proposal["preview"]["fields"][0],
            json!({
                "key": "workspaceTitle", "label": "Project", "value": "Project One", "editable": false
            })
        );
        assert_eq!(
            proposal["preview"]["fields"][1]["value"],
            "/repo/worktrees/project-one"
        );
        assert!(proposal["preview"]["summary"]
            .as_str()
            .unwrap()
            .contains("/repo/worktrees/project-one"));
        assert_eq!(
            proposal["preview"]["warnings"][0],
            "Uncommitted file will be snapshotted."
        );
        assert!(proposal["preview"]["warnings"][1]
            .as_str()
            .unwrap()
            .contains("archived"));
        assert!(proposal["preview"]["warnings"][2]
            .as_str()
            .unwrap()
            .contains("not restart"));
        assert!(second["proposal"]["payload"].get("destination").is_none());
        assert_ne!(
            proposal["applyToolCallId"],
            second["proposal"]["applyToolCallId"]
        );
        assert!(super::super::proposal::is_valid_proposal(proposal));
        let resource = &first["__mcpContentItems"][1]["resource"];
        assert_eq!(resource["mimeType"], "application/vnd.intent.proposal+json");
        assert_eq!(
            resource["uri"],
            format!(
                "intent-proposal://workspace-transfer/{}",
                proposal["applyToolCallId"].as_str().unwrap()
            )
        );
        assert_eq!(
            serde_json::from_str::<Value>(resource["text"].as_str().unwrap()).unwrap(),
            *proposal
        );
        assert_eq!(fake.plan_calls.lock().unwrap().len(), 2);
        assert_eq!(
            serde_json::to_value(&fake.workspaces.lock().unwrap()[0]).unwrap(),
            before
        );
        assert!(fake.published_events().is_empty());
    }

    #[tokio::test]
    async fn transfer_supports_archived_workspace_and_repository_path_fallback() {
        let fake = Arc::new(FakeApi::default());
        let mut workspace = make_workspace("ws-1", "Archived project");
        workspace.status = WorkspaceStatus::Archived;
        workspace.archived = true;
        fake.workspaces.lock().unwrap().push(workspace);
        let api: Arc<dyn WorkspaceApi> = fake;
        let result = dispatch(
            &api,
            &WorkspaceId::chief(),
            None,
            "transfer",
            &json!({"id": "ws-1"}),
        )
        .await
        .unwrap();
        assert_eq!(
            result["proposal"]["payload"]["sourceWorkspacePath"],
            "/repo"
        );
    }

    #[tokio::test]
    async fn transfer_propagates_plan_failure_without_proposal() {
        let fake = Arc::new(FakeApi {
            plan_error: true,
            ..Default::default()
        });
        fake.workspaces
            .lock()
            .unwrap()
            .push(make_workspace("ws-1", "Project One"));
        let api: Arc<dyn WorkspaceApi> = fake;
        let error = dispatch(
            &api,
            &WorkspaceId::chief(),
            None,
            "transfer",
            &json!({"id": "ws-1"}),
        )
        .await
        .unwrap_err();
        assert!(error.contains("transfer plan unavailable"));
    }

    #[tokio::test]
    async fn assistant_can_find_workspace_labels() {
        let fake = Arc::new(FakeApi::default());
        let mut work = make_workspace("w", "Work");
        work.label = Some("Team".into());
        fake.workspaces
            .lock()
            .unwrap()
            .extend([work, make_workspace("other", "Other")]);
        let api: Arc<dyn WorkspaceApi> = fake;
        let filter = json!({"filter":{"label":"team"}});
        let rows = dispatch(&api, &WorkspaceId::chief(), None, "list", &filter)
            .await
            .unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 1);
        assert_eq!(rows[0]["label"], "Team");
    }

    #[tokio::test]
    async fn test_list_excludes_chief_workspace() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("__chief__", "Chief of Staff"));
            workspaces.push(make_workspace("ws-1", "Workspace 1"));
            workspaces.push(make_workspace("ws-2", "Workspace 2"));
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "list", &json!({}))
            .await
            .unwrap();
        let workspaces = result.as_array().unwrap();

        // __chief__ should not appear in results
        assert_eq!(workspaces.len(), 2);
        assert!(workspaces
            .iter()
            .all(|w| w.get("id").unwrap().as_str().unwrap() != "__chief__"));
    }

    #[tokio::test]
    async fn test_get_missing_workspace_returns_error() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "get", &json!({ "id": "missing-ws" })).await;
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .contains("Workspace not found: missing-ws"));
    }

    #[tokio::test]
    async fn test_get_chief_workspace_returns_error() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("__chief__", "Chief of Staff"));
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "get", &json!({ "id": "__chief__" })).await;
        // Even if chief exists in the list, get should reject it
        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "Workspace not found: __chief__");
    }

    #[tokio::test]
    async fn test_list_returns_expected_shape() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "Test Workspace"));
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "list", &json!({}))
            .await
            .unwrap();
        let workspaces = result.as_array().unwrap();
        assert_eq!(workspaces.len(), 1);

        let ws = &workspaces[0];
        // Check expected fields are present
        assert!(ws.get("id").is_some());
        assert!(ws.get("title").is_some());
        assert!(ws.get("status").is_some());
        assert!(ws.get("branch").is_some());
        assert!(ws.get("tags").is_some());
        assert!(ws.get("createdAt").is_some());
        assert!(ws.get("updatedAt").is_some());
    }

    #[tokio::test]
    async fn test_list_filter_by_status() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            let mut ws_active = make_workspace("ws-1", "Active");
            ws_active.status = WorkspaceStatus::Active;
            workspaces.push(ws_active);

            let mut ws_archived = make_workspace("ws-2", "Archived");
            ws_archived.status = WorkspaceStatus::Archived;
            workspaces.push(ws_archived);
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "list",
            &json!({ "filter": { "status": ["active"] } }),
        )
        .await
        .unwrap();
        let workspaces = result.as_array().unwrap();
        assert_eq!(workspaces.len(), 1);
        assert_eq!(workspaces[0].get("id").unwrap().as_str().unwrap(), "ws-1");
    }

    #[tokio::test]
    async fn test_list_repository_filters_fold_slug_case() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            let mut ws_intent = make_workspace("ws-1", "intentd");
            ws_intent.repository_owner = Some("intent-hq".to_string());
            ws_intent.repository_name = Some("intentd".to_string());
            workspaces.push(ws_intent);

            let mut ws_other = make_workspace("ws-2", "other");
            ws_other.repository_owner = Some("other-org".to_string());
            ws_other.repository_name = Some("intentd".to_string());
            workspaces.push(ws_other);
        }
        let api: Arc<dyn WorkspaceApi> = fake;
        let chief_id = WorkspaceId::chief();

        let ids = |result: Value| -> Vec<String> {
            result
                .as_array()
                .unwrap()
                .iter()
                .map(|w| w.get("id").unwrap().as_str().unwrap().to_string())
                .collect()
        };

        // Case-variant owner matches.
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "list",
            &json!({ "filter": { "repositoryOwner": "Intent-HQ" } }),
        )
        .await
        .unwrap();
        assert_eq!(ids(result), vec!["ws-1".to_string()]);

        // Case-variant name matches (both rows share the name).
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "list",
            &json!({ "filter": { "repositoryName": "IntentD" } }),
        )
        .await
        .unwrap();
        assert_eq!(ids(result), vec!["ws-1".to_string(), "ws-2".to_string()]);

        // Both halves, case-variant, still narrow to the one repository.
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "list",
            &json!({ "filter": { "repositoryOwner": "INTENT-HQ", "repositoryName": "IntentD" } }),
        )
        .await
        .unwrap();
        assert_eq!(ids(result), vec!["ws-1".to_string()]);

        // A different owner still excludes.
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "list",
            &json!({ "filter": { "repositoryOwner": "someone-else" } }),
        )
        .await
        .unwrap();
        assert!(ids(result).is_empty());
    }

    /// `repo_filter_matches` over the full partial-filter matrix — neither /
    /// owner-only / name-only / both — against fully-slugged, ownerless,
    /// nameless, and slugless rows. A row missing the filtered half never
    /// matches; a half that is not filtered on never excludes.
    #[test]
    fn test_repo_filter_matches_partial_filter_matrix() {
        let full = make_workspace("full", "full");
        let mut ownerless = make_workspace("ownerless", "ownerless");
        ownerless.repository_owner = None;
        let mut nameless = make_workspace("nameless", "nameless");
        nameless.repository_name = None;
        let mut slugless = make_workspace("slugless", "slugless");
        slugless.repository_owner = None;
        slugless.repository_name = None;
        let mut empty_owner = make_workspace("empty-owner", "empty-owner");
        empty_owner.repository_owner = Some(String::new());

        // (row, neither, owner-only, name-only, both)
        let matrix = [
            (&full, true, true, true, true),
            (&ownerless, true, false, true, false),
            (&nameless, true, true, false, false),
            (&slugless, true, false, false, false),
            (&empty_owner, true, false, true, false),
        ];
        for (ws, neither, owner_only, name_only, both) in matrix {
            let id = &ws.title;
            assert_eq!(
                repo_filter_matches(ws, None, None),
                neither,
                "{id}: neither"
            );
            assert_eq!(
                repo_filter_matches(ws, Some("OWNER"), None),
                owner_only,
                "{id}: owner-only"
            );
            assert_eq!(
                repo_filter_matches(ws, None, Some("Repo")),
                name_only,
                "{id}: name-only"
            );
            assert_eq!(
                repo_filter_matches(ws, Some("Owner"), Some("REPO")),
                both,
                "{id}: both"
            );
        }

        // A mismatching half excludes regardless of the other half.
        assert!(!repo_filter_matches(&full, Some("other"), None));
        assert!(!repo_filter_matches(&full, None, Some("other")));
        assert!(!repo_filter_matches(&full, Some("owner"), Some("other")));
        assert!(!repo_filter_matches(&full, Some("other"), Some("repo")));
    }

    #[tokio::test]
    async fn test_list_sort_by_title() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "Zebra"));
            workspaces.push(make_workspace("ws-2", "Apple"));
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "list",
            &json!({ "sort": { "by": "title", "order": "asc" } }),
        )
        .await
        .unwrap();
        let workspaces = result.as_array().unwrap();
        assert_eq!(workspaces.len(), 2);
        assert_eq!(
            workspaces[0].get("title").unwrap().as_str().unwrap(),
            "Apple"
        );
        assert_eq!(
            workspaces[1].get("title").unwrap().as_str().unwrap(),
            "Zebra"
        );
    }

    #[tokio::test]
    async fn test_get_returns_expected_shape() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "Test Workspace"));
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "get", &json!({ "id": "ws-1" }))
            .await
            .unwrap();

        // Check expected fields are present
        assert_eq!(result.get("id").unwrap().as_str().unwrap(), "ws-1");
        assert_eq!(
            result.get("title").unwrap().as_str().unwrap(),
            "Test Workspace"
        );
        assert!(result.get("status").is_some());
        assert!(result.get("branch").is_some());
        assert!(result.get("tags").is_some());
        assert!(result.get("createdAt").is_some());
        assert!(result.get("updatedAt").is_some());
    }

    // Proposal methods tests

    #[tokio::test]
    async fn test_create_returns_proposal() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "create",
            &json!({ "title": "New WS" }),
        )
        .await
        .unwrap();

        // Should have proposal and content items
        assert!(result.get("ok").unwrap().as_bool().unwrap());
        let proposal = result.get("proposal").unwrap();
        assert_eq!(
            proposal.get("kind").unwrap().as_str().unwrap(),
            "workspace-create"
        );
        assert!(proposal.get("preview").is_some());
        assert!(proposal.get("payload").is_some());

        let items = result.get("__mcpContentItems").unwrap().as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].get("type").unwrap().as_str().unwrap(), "text");
        assert_eq!(items[1].get("type").unwrap().as_str().unwrap(), "resource");
    }

    /// Two identical `create` calls must yield two distinct cards: the
    /// per-card `applyToolCallId` is the identity clients key pending state,
    /// resolutions and local apply state by, so a title- or content-derived
    /// identity would let a new card inherit an earlier card's outcome.
    #[tokio::test]
    async fn test_create_stamps_unique_apply_tool_call_id() {
        let args = json!({ "title": "Same WS" });
        let first = create_proposal(args.clone()).await;
        let second = create_proposal(args).await;
        let first_id = first["applyToolCallId"].as_str().expect("first id");
        let second_id = second["applyToolCallId"].as_str().expect("second id");
        assert!(first_id.starts_with("workspace-create-"));
        assert_ne!(first_id, second_id);
        assert_eq!(first["payload"], second["payload"]);
        assert!(super::super::proposal::is_valid_proposal(&first));
    }

    /// Helper: run `create` against a fresh `FakeApi` and return the proposal.
    async fn create_proposal(args: serde_json::Value) -> Value {
        create_proposal_with(Arc::new(FakeApi::default()), args).await
    }

    async fn create_proposal_with(fake: Arc<FakeApi>, args: serde_json::Value) -> Value {
        let api: Arc<dyn WorkspaceApi> = fake;
        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "create", &args)
            .await
            .unwrap();
        result.get("proposal").unwrap().clone()
    }

    fn preview_fields(proposal: &Value) -> &Value {
        proposal
            .get("preview")
            .unwrap()
            .get("workspaceCreate")
            .unwrap()
    }

    fn payload_params(proposal: &Value) -> &Value {
        proposal.get("payload").unwrap().get("params").unwrap()
    }

    fn preview_warnings(proposal: &Value) -> Option<&Value> {
        proposal.get("preview").unwrap().get("warnings")
    }

    /// Temp git repo fixture for the propose-time base-ref validation tests;
    /// removed on drop.
    struct TempRepo {
        path: std::path::PathBuf,
    }

    impl TempRepo {
        fn unique_dir(tag: &str) -> std::path::PathBuf {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir().join(format!("intent-acp-ws-{tag}-{nanos}"));
            std::fs::create_dir_all(&path).unwrap();
            path
        }

        /// Init a repo whose initial (HEAD) branch is `head_branch`, with one
        /// commit so refs resolve.
        fn init(tag: &str, head_branch: &str) -> Self {
            let path = Self::unique_dir(tag);
            let mut opts = git2::RepositoryInitOptions::new();
            opts.initial_head(head_branch);
            let repo = git2::Repository::init_opts(&path, &opts).unwrap();
            let mut cfg = repo.config().unwrap();
            cfg.set_str("user.name", "Test").unwrap();
            cfg.set_str("user.email", "test@example.com").unwrap();
            std::fs::write(path.join("a.txt"), "x\n").unwrap();
            let mut index = repo.index().unwrap();
            index.add_path(std::path::Path::new("a.txt")).unwrap();
            index.write().unwrap();
            let tree_oid = index.write_tree().unwrap();
            let tree = repo.find_tree(tree_oid).unwrap();
            let sig = git2::Signature::now("Test", "test@example.com").unwrap();
            repo.commit(Some("HEAD"), &sig, &sig, "init", &tree, &[])
                .unwrap();
            Self { path }
        }

        /// A plain directory that exists on disk but is not a git repository
        /// (repo-open fails → validation must degrade silently).
        fn plain_dir(tag: &str) -> Self {
            Self {
                path: Self::unique_dir(tag),
            }
        }

        fn path_str(&self) -> String {
            self.path.to_string_lossy().to_string()
        }
    }

    impl Drop for TempRepo {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    #[tokio::test]
    async fn test_create_normalizes_issues_url_to_repo_url() {
        let proposal = create_proposal(json!({
            "title": "Fix bug",
            "githubUrl": "https://github.com/o/r/issues/465"
        }))
        .await;

        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("githubUrl").unwrap().as_str().unwrap(),
            "https://github.com/o/r"
        );
        assert!(fields.get("prNumber").is_none());
        assert_eq!(fields.get("repoType").unwrap().as_str().unwrap(), "github");

        // Payload params are normalized the same way; title is stripped.
        let params = payload_params(&proposal);
        assert_eq!(
            params.get("githubUrl").unwrap().as_str().unwrap(),
            "https://github.com/o/r"
        );
        assert!(params.get("title").is_none());
    }

    #[tokio::test]
    async fn test_create_normalizes_pull_url_and_sets_pr_number() {
        let proposal = create_proposal(json!({
            "githubUrl": "https://github.com/o/r/pull/123"
        }))
        .await;

        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("githubUrl").unwrap().as_str().unwrap(),
            "https://github.com/o/r"
        );
        assert_eq!(fields.get("prNumber").unwrap().as_u64().unwrap(), 123);

        let params = payload_params(&proposal);
        assert_eq!(
            params.get("githubUrl").unwrap().as_str().unwrap(),
            "https://github.com/o/r"
        );
        assert_eq!(params.get("prNumber").unwrap().as_u64().unwrap(), 123);
    }

    #[tokio::test]
    async fn test_create_parses_pr_url_param() {
        let proposal = create_proposal(json!({
            "prUrl": "https://github.com/o/r/pull/9"
        }))
        .await;

        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("githubUrl").unwrap().as_str().unwrap(),
            "https://github.com/o/r"
        );
        assert_eq!(fields.get("prNumber").unwrap().as_u64().unwrap(), 9);
    }

    #[tokio::test]
    async fn test_create_owner_repo_shorthand_becomes_https_url() {
        let proposal = create_proposal(json!({ "repository": "octo/repo" })).await;

        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("githubUrl").unwrap().as_str().unwrap(),
            "https://github.com/octo/repo"
        );
        assert_eq!(fields.get("repoType").unwrap().as_str().unwrap(), "github");
        assert_eq!(
            payload_params(&proposal)
                .get("githubUrl")
                .unwrap()
                .as_str()
                .unwrap(),
            "https://github.com/octo/repo"
        );
    }

    #[tokio::test]
    async fn test_create_git_ssh_repository_becomes_https_url() {
        let proposal =
            create_proposal(json!({ "repository": "git@github.com:octo/repo.git" })).await;

        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("githubUrl").unwrap().as_str().unwrap(),
            "https://github.com/octo/repo"
        );
    }

    #[tokio::test]
    async fn test_create_owner_name_params_derive_github_url() {
        let proposal = create_proposal(json!({
            "repositoryOwner": "octo",
            "repositoryName": "repo.git"
        }))
        .await;

        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("githubUrl").unwrap().as_str().unwrap(),
            "https://github.com/octo/repo"
        );
    }

    #[tokio::test]
    async fn test_create_local_repository_path() {
        let proposal = create_proposal(json!({ "repository": "/Users/me/code/thing" })).await;

        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("repoPath").unwrap().as_str().unwrap(),
            "/Users/me/code/thing"
        );
        assert_eq!(fields.get("repoType").unwrap().as_str().unwrap(), "local");
        assert!(fields.get("githubUrl").is_none());
        assert!(fields.get("clonePath").is_none());
    }

    #[tokio::test]
    async fn test_create_remote_repo_type_from_environment_config() {
        let proposal = create_proposal(json!({ "environmentConfig": { "image": "ubuntu" } })).await;
        let fields = preview_fields(&proposal);
        assert_eq!(fields.get("repoType").unwrap().as_str().unwrap(), "remote");
    }

    #[tokio::test]
    async fn test_create_initial_prompt_and_specialist_from_initial_agent() {
        let proposal = create_proposal(json!({
            "initialMessage": "fallback message",
            "initialAgent": { "prompt": "agent prompt", "specialist": "implementor" }
        }))
        .await;

        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("initialPrompt").unwrap().as_str().unwrap(),
            "agent prompt"
        );
        assert_eq!(
            fields.get("specialist").unwrap().as_str().unwrap(),
            "implementor"
        );
    }

    #[tokio::test]
    async fn test_create_initial_prompt_falls_back_to_initial_message() {
        let proposal = create_proposal(json!({ "initialMessage": "do the thing" })).await;
        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("initialPrompt").unwrap().as_str().unwrap(),
            "do the thing"
        );
    }

    #[tokio::test]
    async fn test_create_branch_defaults_and_base_ref_fallback() {
        // No repo path at all → nothing to ask, static `main` fallback.
        let proposal = create_proposal(json!({})).await;
        let fields = preview_fields(&proposal);
        assert_eq!(fields.get("branch").unwrap().as_str().unwrap(), "main");
        assert!(!fields.get("isNewRepo").unwrap().as_bool().unwrap());

        let proposal = create_proposal(json!({ "baseRef": "develop" })).await;
        let fields = preview_fields(&proposal);
        assert_eq!(fields.get("branch").unwrap().as_str().unwrap(), "develop");
    }

    #[tokio::test]
    async fn test_create_unresolvable_branch_warns_but_returns_proposal() {
        let repo = TempRepo::init("badref", "trunk");
        let proposal = create_proposal(json!({
            "repositoryPath": repo.path_str(),
            "branch": "no-such-branch"
        }))
        .await;

        // Warn-don't-reject: the proposal is returned with the proposed
        // value intact in preview and payload.
        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("branch").unwrap().as_str().unwrap(),
            "no-such-branch"
        );
        assert_eq!(
            payload_params(&proposal)
                .get("branch")
                .unwrap()
                .as_str()
                .unwrap(),
            "no-such-branch"
        );

        let warnings = preview_warnings(&proposal).unwrap().as_array().unwrap();
        assert_eq!(warnings.len(), 1);
        let warning = warnings[0].as_str().unwrap();
        assert!(warning.contains("Base branch 'no-such-branch' does not exist"));
        assert!(warning.contains(&repo.path_str()));
        assert!(warning.contains("default branch will be preselected"));
    }

    #[tokio::test]
    async fn test_create_resolvable_branch_no_warning() {
        let repo = TempRepo::init("goodref", "trunk");
        let proposal = create_proposal(json!({
            "repositoryPath": repo.path_str(),
            "branch": "trunk"
        }))
        .await;

        let fields = preview_fields(&proposal);
        assert_eq!(fields.get("branch").unwrap().as_str().unwrap(), "trunk");
        assert!(preview_warnings(&proposal).is_none());
    }

    #[tokio::test]
    async fn test_create_empty_branch_defaults_to_repo_default_branch() {
        let repo = TempRepo::init("repodefault", "trunk");
        let proposal = create_proposal(json!({ "repositoryPath": repo.path_str() })).await;

        // Empty branch → the repo's actual default branch, not hardcoded
        // `main`; defaulting is not a warning. The resolved default is also
        // written back into the payload as `baseRef` so a direct payload
        // apply provisions from the branch the preview shows, not from
        // whatever HEAD happens to be.
        let fields = preview_fields(&proposal);
        assert_eq!(fields.get("branch").unwrap().as_str().unwrap(), "trunk");
        assert!(preview_warnings(&proposal).is_none());
        assert_eq!(
            payload_params(&proposal)
                .get("baseRef")
                .unwrap()
                .as_str()
                .unwrap(),
            "trunk"
        );
    }

    #[tokio::test]
    async fn test_create_branch_validation_canonicalises_like_apply_time() {
        // Apply-time strips allowlisted remote prefixes (`origin/` etc.) via
        // canonicalise_base_ref before resolving; propose-time must probe the
        // same canonical value so `origin/trunk` never warns when `trunk`
        // resolves.
        let repo = TempRepo::init("canon", "trunk");
        let proposal = create_proposal(json!({
            "repositoryPath": repo.path_str(),
            "branch": "origin/trunk"
        }))
        .await;
        assert!(preview_warnings(&proposal).is_none());

        // Non-allowlisted first segments are not stripped: still a warning.
        let proposal = create_proposal(json!({
            "repositoryPath": repo.path_str(),
            "branch": "feature/trunk"
        }))
        .await;
        assert!(preview_warnings(&proposal).is_some());
    }

    #[tokio::test]
    async fn test_create_validation_degrades_silently_on_io_failure() {
        // Path missing on disk: no validation runs — no warning, no error.
        let proposal = create_proposal(json!({
            "repositoryPath": "/no/such/checkout",
            "branch": "anything-goes"
        }))
        .await;
        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("branch").unwrap().as_str().unwrap(),
            "anything-goes"
        );
        assert!(preview_warnings(&proposal).is_none());

        // Existing dir that is not a git repo: repo open fails → degrade.
        let plain = TempRepo::plain_dir("plain");
        let proposal = create_proposal(json!({
            "repositoryPath": plain.path_str(),
            "branch": "anything-goes"
        }))
        .await;
        assert!(preview_warnings(&proposal).is_none());

        // Same dir with an empty branch: default-branch lookup fails →
        // static `main` fallback, which stays a display guess: it is NOT
        // written back into the payload as `baseRef`.
        let proposal = create_proposal(json!({ "repositoryPath": plain.path_str() })).await;
        let fields = preview_fields(&proposal);
        assert_eq!(fields.get("branch").unwrap().as_str().unwrap(), "main");
        assert!(preview_warnings(&proposal).is_none());
        assert!(payload_params(&proposal).get("baseRef").is_none());
    }

    #[tokio::test]
    async fn test_create_clone_path_falls_back_to_repo_path() {
        let proposal = create_proposal(json!({
            "githubUrl": "https://github.com/o/r",
            "repositoryPath": "/Users/me/code/r"
        }))
        .await;

        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("clonePath").unwrap().as_str().unwrap(),
            "/Users/me/code/r"
        );
        assert_eq!(
            payload_params(&proposal)
                .get("clonePath")
                .unwrap()
                .as_str()
                .unwrap(),
            "/Users/me/code/r"
        );
    }

    #[tokio::test]
    async fn test_create_hydrates_repo_path_from_known_workspace() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            // make_workspace defaults: owner "owner", name "repo", path "/repo"
            workspaces.push(make_workspace("ws-1", "Existing"));
        }

        let proposal = create_proposal_with(
            fake,
            json!({ "githubUrl": "https://github.com/Owner/Repo" }),
        )
        .await;

        let fields = preview_fields(&proposal);
        assert_eq!(fields.get("repoPath").unwrap().as_str().unwrap(), "/repo");
        assert_eq!(fields.get("clonePath").unwrap().as_str().unwrap(), "/repo");

        let params = payload_params(&proposal);
        assert_eq!(
            params.get("repositoryPath").unwrap().as_str().unwrap(),
            "/repo"
        );
        assert_eq!(params.get("clonePath").unwrap().as_str().unwrap(), "/repo");
    }

    #[tokio::test]
    async fn test_create_hydration_ambiguous_match_leaves_paths_unset() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            let ws1 = make_workspace("ws-1", "One");
            let mut ws2 = make_workspace("ws-2", "Two");
            ws2.repository_path = Some("/other/repo".to_string());
            workspaces.push(ws1);
            workspaces.push(ws2);
        }

        let proposal = create_proposal_with(
            fake,
            json!({ "githubUrl": "https://github.com/owner/repo" }),
        )
        .await;

        let fields = preview_fields(&proposal);
        assert!(fields.get("repoPath").is_none());
        assert!(fields.get("clonePath").is_none());
    }

    /// The strict tier compares the row's full slug under `RepoRef`
    /// identity: a case-variant owner AND name (with a `.git` suffix on the
    /// row) still hydrates from the known workspace.
    #[tokio::test]
    async fn test_lookup_strict_tier_matches_case_variant_owner_and_name() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            let mut ws = make_workspace("ws-1", "Existing");
            ws.repository_owner = Some("Intent-HQ".to_string());
            ws.repository_name = Some("IntentD.git".to_string());
            ws.repository_path = Some("/checkouts/IntentD".to_string());
            workspaces.push(ws);
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        for url in [
            "https://github.com/intent-hq/intentd",
            "https://GITHUB.COM/INTENT-HQ/INTENTD.git",
            "git@github.com:Intent-hq/intentd.git",
        ] {
            assert_eq!(
                lookup_known_repo_local_path(&api, url).await.as_deref(),
                Some("/checkouts/IntentD"),
                "{url}"
            );
        }
        // A different owner with the same name is not a strict match, and
        // the owner-bearing row never falls back to the name-only tier.
        assert_eq!(
            lookup_known_repo_local_path(&api, "https://github.com/someone-else/intentd").await,
            None
        );
    }

    /// Ownerless rows match through the name tier (then the path-basename
    /// tier) under `RepoRef` folding of the name; the strict tier wins over
    /// both and ambiguity within a tier yields `None`.
    #[tokio::test]
    async fn test_lookup_ownerless_tiers_fold_case_and_respect_priority() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            let mut by_name = make_workspace("ws-1", "ByName");
            by_name.repository_owner = None;
            by_name.repository_name = Some("Widget.GIT".to_string());
            by_name.repository_path = Some("/checkouts/named".to_string());
            let mut by_basename = make_workspace("ws-2", "ByBasename");
            by_basename.repository_owner = None;
            by_basename.repository_name = None;
            by_basename.repository_path = Some("/checkouts/WIDGET".to_string());
            workspaces.push(by_name);
            workspaces.push(by_basename);
        }
        let api: Arc<dyn WorkspaceApi> = fake.clone();

        // Name tier beats the basename tier.
        assert_eq!(
            lookup_known_repo_local_path(&api, "https://github.com/acme/widget")
                .await
                .as_deref(),
            Some("/checkouts/named")
        );

        // With the name row gone, the case-variant basename row is found.
        fake.workspaces.lock().unwrap().remove(0);
        assert_eq!(
            lookup_known_repo_local_path(&api, "https://github.com/Acme/Widget")
                .await
                .as_deref(),
            Some("/checkouts/WIDGET")
        );

        // A strict (owner-bearing) row wins over the ownerless tiers.
        {
            let mut ws = make_workspace("ws-3", "Strict");
            ws.repository_owner = Some("ACME".to_string());
            ws.repository_name = Some("widget".to_string());
            ws.repository_path = Some("/checkouts/strict".to_string());
            fake.workspaces.lock().unwrap().push(ws);
        }
        assert_eq!(
            lookup_known_repo_local_path(&api, "https://github.com/acme/widget")
                .await
                .as_deref(),
            Some("/checkouts/strict")
        );

        // Two distinct strict paths (case-variant slugs) are ambiguous.
        {
            let mut ws = make_workspace("ws-4", "Strict2");
            ws.repository_owner = Some("acme".to_string());
            ws.repository_name = Some("WIDGET".to_string());
            ws.repository_path = Some("/checkouts/strict-2".to_string());
            fake.workspaces.lock().unwrap().push(ws);
        }
        assert_eq!(
            lookup_known_repo_local_path(&api, "https://github.com/acme/widget").await,
            None
        );
    }

    #[tokio::test]
    async fn test_create_hydration_no_match_leaves_paths_unset() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "Existing"));
        }

        let proposal = create_proposal_with(
            fake,
            json!({ "githubUrl": "https://github.com/someone/else" }),
        )
        .await;

        let fields = preview_fields(&proposal);
        assert!(fields.get("repoPath").is_none());
        assert!(fields.get("clonePath").is_none());
    }

    #[test]
    fn test_parse_github_pr_or_issue_url_shapes() {
        assert_eq!(
            parse_github_pr_or_issue_url("https://github.com/o/r/pull/12"),
            Some(("https://github.com/o/r".to_string(), Some(12)))
        );
        assert_eq!(
            parse_github_pr_or_issue_url("https://github.com/o/r/issues/465"),
            Some(("https://github.com/o/r".to_string(), None))
        );
        // Repo URL without a pull/issues segment is not parsed
        assert_eq!(parse_github_pr_or_issue_url("https://github.com/o/r"), None);
        // Non-https and non-github hosts are rejected
        assert_eq!(
            parse_github_pr_or_issue_url("http://github.com/o/r/pull/12"),
            None
        );
        assert_eq!(
            parse_github_pr_or_issue_url("https://gitlab.com/o/r/pull/12"),
            None
        );
        // Non-numeric or zero numbers are rejected
        assert_eq!(
            parse_github_pr_or_issue_url("https://github.com/o/r/pull/abc"),
            None
        );
        assert_eq!(
            parse_github_pr_or_issue_url("https://github.com/o/r/issues/0"),
            None
        );
    }

    #[test]
    fn test_repository_to_github_url_shapes() {
        assert_eq!(
            repository_to_github_url("octo/repo"),
            Some("https://github.com/octo/repo".to_string())
        );
        assert_eq!(
            repository_to_github_url("https://github.com/octo/repo.git"),
            Some("https://github.com/octo/repo".to_string())
        );
        assert_eq!(
            repository_to_github_url("git@github.com:octo/repo.git"),
            Some("https://github.com/octo/repo".to_string())
        );
        assert_eq!(repository_to_github_url("/local/path"), None);
        assert_eq!(repository_to_github_url("just-a-name"), None);
    }

    #[tokio::test]
    async fn test_create_non_ascii_github_url_does_not_panic() {
        // Regression: strip_prefix_ci used to slice at a byte offset that
        // could split a multi-byte char ("aaaaaaa€rest"[..8] panics).
        let proposal = create_proposal(json!({ "githubUrl": "aaaaaaa\u{20AC}rest" })).await;
        let fields = preview_fields(&proposal);
        // Falls through as an opaque githubUrl string, no panic.
        assert_eq!(
            fields.get("githubUrl").unwrap().as_str().unwrap(),
            "aaaaaaa\u{20AC}rest"
        );
    }

    #[tokio::test]
    async fn test_create_non_ascii_repository_does_not_panic() {
        // Regression: strip_git_suffix used to slice s[s.len()-4..] which
        // panics on "€€" (4 bytes, boundary at 2).
        let proposal = create_proposal(json!({ "repository": "\u{20AC}\u{20AC}" })).await;
        let fields = preview_fields(&proposal);
        assert!(fields.get("githubUrl").is_none());
    }

    #[tokio::test]
    async fn test_create_www_github_pull_url_normalized() {
        let proposal = create_proposal(json!({
            "githubUrl": "https://www.github.com/o/r/pull/7"
        }))
        .await;
        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("githubUrl").unwrap().as_str().unwrap(),
            "https://github.com/o/r"
        );
        assert_eq!(fields.get("prNumber").unwrap().as_u64().unwrap(), 7);
    }

    #[tokio::test]
    async fn test_create_caller_pr_number_overridden_by_derived() {
        // Payload must agree with the preview: a caller-supplied prNumber is
        // replaced by the URL-derived one.
        let proposal = create_proposal(json!({
            "githubUrl": "https://github.com/o/r/pull/123",
            "prNumber": 999
        }))
        .await;
        assert_eq!(
            preview_fields(&proposal)
                .get("prNumber")
                .unwrap()
                .as_u64()
                .unwrap(),
            123
        );
        assert_eq!(
            payload_params(&proposal)
                .get("prNumber")
                .unwrap()
                .as_u64()
                .unwrap(),
            123
        );
    }

    #[tokio::test]
    async fn test_create_foreign_pr_url_number_not_mixed_with_other_repo() {
        // githubUrl resolves to repo A; prUrl points at repo B. The PR
        // number must not be attached to repo A.
        let proposal = create_proposal(json!({
            "githubUrl": "https://github.com/a/a/issues/1",
            "prUrl": "https://github.com/b/b/pull/2"
        }))
        .await;
        let fields = preview_fields(&proposal);
        assert_eq!(
            fields.get("githubUrl").unwrap().as_str().unwrap(),
            "https://github.com/a/a"
        );
        assert!(fields.get("prNumber").is_none());
    }

    #[tokio::test]
    async fn test_create_environment_config_non_object_stays_local() {
        let proposal = create_proposal(json!({ "environmentConfig": false })).await;
        let fields = preview_fields(&proposal);
        assert_eq!(fields.get("repoType").unwrap().as_str().unwrap(), "local");
    }

    #[tokio::test]
    async fn test_create_shorthand_repository_coexists_with_derived_github_url() {
        // Payload keeps the original `repository` param alongside the
        // derived githubUrl.
        let proposal = create_proposal(json!({ "repository": "octo/repo" })).await;
        let params = payload_params(&proposal);
        assert_eq!(
            params.get("repository").unwrap().as_str().unwrap(),
            "octo/repo"
        );
        assert_eq!(
            params.get("githubUrl").unwrap().as_str().unwrap(),
            "https://github.com/octo/repo"
        );
    }

    #[tokio::test]
    async fn test_create_hydration_skips_deleted_workspaces() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            let mut ws = make_workspace("ws-1", "Deleted");
            ws.status = WorkspaceStatus::Deleted;
            workspaces.push(ws);
        }

        let proposal = create_proposal_with(
            fake,
            json!({ "githubUrl": "https://github.com/owner/repo" }),
        )
        .await;

        let fields = preview_fields(&proposal);
        assert!(fields.get("repoPath").is_none());
        assert!(fields.get("clonePath").is_none());
    }

    #[tokio::test]
    async fn test_archive_rejects_chief_workspace() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "archive",
            &json!({ "id": "__chief__" }),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err(),
            "The Assistant virtual workspace cannot be modified"
        );
    }

    #[tokio::test]
    async fn test_archive_validates_workspace_exists() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "archive",
            &json!({ "id": "missing-ws" }),
        )
        .await;
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .contains("Workspace not found: missing-ws"));
    }

    #[tokio::test]
    async fn test_archive_returns_proposal() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "Test Workspace"));
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "archive", &json!({ "id": "ws-1" }))
            .await
            .unwrap();

        // Should have proposal and content items
        assert!(result.get("ok").unwrap().as_bool().unwrap());
        let proposal = result.get("proposal").unwrap();
        assert_eq!(proposal.get("kind").unwrap().as_str().unwrap(), "bulk-op");

        let payload = proposal.get("payload").unwrap();
        assert_eq!(
            payload.get("operation").unwrap().as_str().unwrap(),
            "workspace.bulkArchive"
        );
        assert_eq!(payload.get("ids").unwrap().as_array().unwrap().len(), 1);

        let preview = proposal.get("preview").unwrap();
        assert_eq!(
            preview.get("title").unwrap().as_str().unwrap(),
            "Archive 1 workspace"
        );
    }

    /// Every bulk-op card gets its own identity: single-workspace archive and
    /// delete cards all share a title ("Archive 1 workspace"), so a later card
    /// for another workspace inherited the earlier card's applied state
    /// (intent-hq/intent#8560).
    #[tokio::test]
    async fn test_bulk_op_proposals_stamp_unique_apply_tool_call_ids() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "One"));
            workspaces.push(make_workspace("ws-2", "Two"));
        }
        let api: Arc<dyn WorkspaceApi> = fake;
        let chief_id = WorkspaceId::chief();
        let calls = [
            ("archive", json!({ "id": "ws-1" })),
            ("archive", json!({ "id": "ws-2" })),
            ("delete", json!({ "id": "ws-1" })),
            ("bulkArchive", json!({ "ids": ["ws-1"] })),
            ("bulkDelete", json!({ "ids": ["ws-1"] })),
        ];
        let mut ids = std::collections::HashSet::new();
        for (method, args) in calls {
            let result = dispatch(&api, &chief_id, None, method, &args)
                .await
                .unwrap_or_else(|e| panic!("{method}: {e}"));
            let proposal = &result["proposal"];
            let id = proposal["applyToolCallId"]
                .as_str()
                .unwrap_or_else(|| panic!("{method}: missing applyToolCallId"));
            assert!(id.starts_with("bulk-op-"), "{method}: {id}");
            assert!(ids.insert(id.to_string()), "{method}: duplicate id {id}");
            assert!(super::super::proposal::is_valid_proposal(proposal));
        }
    }

    #[tokio::test]
    async fn test_delete_rejects_chief_workspace() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "delete",
            &json!({ "id": "__chief__" }),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err(),
            "The Assistant virtual workspace cannot be modified"
        );
    }

    #[tokio::test]
    async fn test_delete_validates_workspace_exists() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "delete",
            &json!({ "id": "missing-ws" }),
        )
        .await;
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .contains("Workspace not found: missing-ws"));
    }

    #[tokio::test]
    async fn test_delete_returns_proposal_with_warnings() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "Test Workspace"));
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "delete", &json!({ "id": "ws-1" }))
            .await
            .unwrap();

        let proposal = result.get("proposal").unwrap();
        assert_eq!(proposal.get("kind").unwrap().as_str().unwrap(), "bulk-op");

        let payload = proposal.get("payload").unwrap();
        assert_eq!(
            payload.get("operation").unwrap().as_str().unwrap(),
            "workspace.bulkDelete"
        );

        let preview = proposal.get("preview").unwrap();
        assert_eq!(
            preview.get("title").unwrap().as_str().unwrap(),
            "Delete 1 workspace"
        );
        assert!(preview.get("warnings").is_some());
    }

    #[tokio::test]
    async fn test_bulk_archive_rejects_empty_array() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "bulkArchive", &json!({ "ids": [] })).await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "ids must be a non-empty array");
    }

    #[tokio::test]
    async fn test_bulk_archive_rejects_chief_in_list() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "bulkArchive",
            &json!({ "ids": ["ws-1", "__chief__"] }),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err(),
            "The Assistant virtual workspace cannot be modified"
        );
    }

    #[tokio::test]
    async fn test_bulk_archive_validates_all_exist() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "WS 1"));
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "bulkArchive",
            &json!({ "ids": ["ws-1", "ws-2"] }),
        )
        .await;
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Workspace not found: ws-2"));
    }

    #[tokio::test]
    async fn test_bulk_archive_returns_proposal() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "WS 1"));
            workspaces.push(make_workspace("ws-2", "WS 2"));
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "bulkArchive",
            &json!({ "ids": ["ws-1", "ws-2"] }),
        )
        .await
        .unwrap();

        let proposal = result.get("proposal").unwrap();
        assert_eq!(proposal.get("kind").unwrap().as_str().unwrap(), "bulk-op");

        let payload = proposal.get("payload").unwrap();
        assert_eq!(
            payload.get("operation").unwrap().as_str().unwrap(),
            "workspace.bulkArchive"
        );
        assert_eq!(payload.get("ids").unwrap().as_array().unwrap().len(), 2);

        let preview = proposal.get("preview").unwrap();
        assert_eq!(
            preview.get("title").unwrap().as_str().unwrap(),
            "Archive 2 workspaces"
        );

        let bulk_items = preview.get("bulkItems").unwrap().as_array().unwrap();
        assert_eq!(bulk_items.len(), 2);
    }

    #[tokio::test]
    async fn test_bulk_delete_rejects_empty_array() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "bulkDelete", &json!({ "ids": [] })).await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err(), "ids must be a non-empty array");
    }

    #[tokio::test]
    async fn test_bulk_delete_returns_proposal_with_warnings() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "WS 1"));
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "bulkDelete",
            &json!({ "ids": ["ws-1"] }),
        )
        .await
        .unwrap();

        let proposal = result.get("proposal").unwrap();
        assert_eq!(proposal.get("kind").unwrap().as_str().unwrap(), "bulk-op");

        let payload = proposal.get("payload").unwrap();
        assert_eq!(
            payload.get("operation").unwrap().as_str().unwrap(),
            "workspace.bulkDelete"
        );

        let preview = proposal.get("preview").unwrap();
        assert!(preview.get("warnings").is_some());
    }

    #[tokio::test]
    async fn test_proposal_has_mcp_content_items() {
        let fake = Arc::new(FakeApi::default());
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "Test"));
        }
        let api: Arc<dyn WorkspaceApi> = fake;

        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "archive", &json!({ "id": "ws-1" }))
            .await
            .unwrap();

        let items = result.get("__mcpContentItems").unwrap().as_array().unwrap();
        assert_eq!(items.len(), 2);

        // Text item
        assert_eq!(items[0].get("type").unwrap().as_str().unwrap(), "text");
        let text = items[0].get("text").unwrap().as_str().unwrap();
        assert!(text.contains("\"ok\": true"));

        // Resource item
        assert_eq!(items[1].get("type").unwrap().as_str().unwrap(), "resource");
        let resource = items[1].get("resource").unwrap();
        assert_eq!(
            resource.get("mimeType").unwrap().as_str().unwrap(),
            "application/vnd.intent.proposal+json"
        );
        assert!(resource
            .get("uri")
            .unwrap()
            .as_str()
            .unwrap()
            .starts_with("intent-proposal://"));
    }

    #[tokio::test]
    async fn test_open_rejects_chief_workspace() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "open", &json!({ "id": "__chief__" })).await;
        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err(),
            "The Assistant virtual workspace cannot be modified"
        );
    }

    #[tokio::test]
    async fn test_open_validates_workspace_exists() {
        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeApi::default());
        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "open",
            &json!({ "id": "missing-ws" }),
        )
        .await;
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Workspace not found"));
    }

    #[tokio::test]
    async fn test_open_returns_expected_shape() {
        let fake = FakeApi::default();
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "Test Workspace"));
        }
        let api: Arc<dyn WorkspaceApi> = Arc::new(fake.clone());

        let chief_id = WorkspaceId::chief();
        let result = dispatch(&api, &chief_id, None, "open", &json!({ "id": "ws-1" }))
            .await
            .unwrap();

        assert!(result.get("ok").unwrap().as_bool().unwrap());
        assert!(result.get("queued").unwrap().as_bool().unwrap());

        // Assert event was published
        let events = fake.published_events();
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].event_type,
            intent_core::events::APP_WORKSPACE_OPEN
        );
        assert_eq!(
            events[0].data.get("workspaceId").unwrap().as_str().unwrap(),
            "ws-1"
        );
        assert!(!events[0]
            .data
            .get("openInNewWindow")
            .unwrap()
            .as_bool()
            .unwrap());
    }

    #[tokio::test]
    async fn test_open_accepts_open_in_new_window_option() {
        let fake = FakeApi::default();
        {
            let mut workspaces = fake.workspaces.lock().unwrap();
            workspaces.push(make_workspace("ws-1", "Test"));
        }
        let api: Arc<dyn WorkspaceApi> = Arc::new(fake.clone());

        let chief_id = WorkspaceId::chief();
        let result = dispatch(
            &api,
            &chief_id,
            None,
            "open",
            &json!({ "id": "ws-1", "openInNewWindow": true }),
        )
        .await
        .unwrap();

        assert!(result.get("ok").unwrap().as_bool().unwrap());
        assert!(result.get("queued").unwrap().as_bool().unwrap());

        // Assert event includes openInNewWindow
        let events = fake.published_events();
        assert_eq!(events.len(), 1);
        assert!(events[0]
            .data
            .get("openInNewWindow")
            .unwrap()
            .as_bool()
            .unwrap());
    }
}
