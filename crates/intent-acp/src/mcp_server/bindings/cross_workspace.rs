//! `ws.crossWorkspace.*` bindings (WSAPI-6).
//!
//! Thin wrappers over the [`WorkspaceApi`] cross-workspace surface: sibling
//! discovery, sibling search (`search`, binding-only — no wire method),
//! cross-workspace note reads, and the binding-only lineage methods
//! `listAgents` / `readConversation` / `send` (§5.11 "Lineage access"),
//! which accept a direct parent or child workspace (the reads also a
//! lineage sibling: another child of the same parent). The daemon already enforces the
//! "same repositoryPath" access rule and shapes the returned payload — the
//! binding peels arguments and echoes the trait's `serde_json::Value`
//! result, adding only agent-facing workspace links to sibling rows (reference parity with `buildCrossWorkspaceApi` in
//! `ws-misc-api.ts`).

use std::sync::Arc;

use intent_core::note_read_bounds::LineWindow;
use intent_core::{
    AgentId, AgentStatus, CrossWorkspaceSearch, NoteId, PullRequestSelector, WorkspaceApi,
    WorkspaceId,
};
use serde_json::{json, Value};

use super::{map_err, opt_bool, req_str, EvalBudget};

pub(crate) const PRELUDE: &str = r"
    globalThis.ws = globalThis.ws || {};
    ws.crossWorkspace = {
        listSiblings: (options) => host({ method: 'crossWorkspace.listSiblings', args: options || {} }),
        readNote: (targetWorkspaceId, noteId, options) => host({
            method: 'crossWorkspace.readNote',
            args: { ...(options || {}), targetWorkspaceId, noteId },
        }),
        listNotes: (targetWorkspaceId) =>
            host({ method: 'crossWorkspace.listNotes', args: { targetWorkspaceId } }),
        search: (options) => host({
            method: 'crossWorkspace.search',
            args: typeof options === 'string' ? { query: options } : (options || {}),
        }),
        listAgents: (targetWorkspaceId, options) => host({
            method: 'crossWorkspace.listAgents',
            args: { ...(options || {}), targetWorkspaceId },
        }),
        readConversation: (targetWorkspaceId, agentId, options) => host({
            method: 'crossWorkspace.readConversation',
            args: { ...(options || {}), targetWorkspaceId, agentId },
        }),
        send: (targetWorkspaceId, agentId, message, priority) => host({
            method: 'crossWorkspace.send',
            args: { targetWorkspaceId, agentId, message, priority },
        }),
    };
";

pub(crate) async fn dispatch(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    eval_budget: EvalBudget,
    method: &str,
    args: &Value,
) -> Result<Value, String> {
    match method {
        "listSiblings" => list_siblings(api, ws, args).await,
        "readNote" => read_note(api, ws, args).await,
        "listNotes" => list_notes(api, ws, args).await,
        "search" => search(api, ws, args).await,
        "listAgents" => list_agents(api, ws, args).await.map(strip_hidden),
        "readConversation" => read_conversation(api, ws, args).await.map(strip_hidden),
        "send" => send(api, ws, caller_agent_id, eval_budget, args).await,
        other => Err(format!("host: unknown method `crossWorkspace.{other}`")),
    }
}

/// Retired siblings are opt-in: `ws.crossWorkspace.listSiblings({ includeRetired: true })`.
/// Each row gains `link` / `markdownLink` (agent-facing only; the daemon RPC
/// row is unchanged) so agents can name a sibling with a clickable link.
async fn list_siblings(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let include_retired = super::opt_strict_bool(args, "includeRetired")?.unwrap_or(false);
    let mut siblings = api
        .cross_workspace_list_siblings(ws.clone(), include_retired)
        .await
        .map_err(map_err)?;
    if let Some(rows) = siblings.as_array_mut() {
        rows.iter_mut().for_each(super::insert_workspace_links);
    }
    Ok(siblings)
}

async fn read_note(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let target = req_str(args, "targetWorkspaceId")
        .map_err(|_| "Both workspaceId and noteId are required".to_string())?;
    let note_id = req_str(args, "noteId")
        .map_err(|_| "Both workspaceId and noteId are required".to_string())?;
    let window = LineWindow {
        start_line: super::note::opt_positive_line(args, "startLine")?,
        max_lines: super::note::opt_positive_line(args, "maxLines")?,
        start_offset: super::note::opt_positive_line(args, "startOffset")?,
    };
    api.cross_workspace_read_note(
        ws.clone(),
        WorkspaceId::from_string(target),
        NoteId::from_string(&note_id),
        window,
        true,
    )
    .await
    .map_err(map_err)
}

async fn list_notes(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let target =
        req_str(args, "targetWorkspaceId").map_err(|_| "workspaceId is required".to_string())?;
    let mut notes = api
        .cross_workspace_list_notes(ws.clone(), WorkspaceId::from_string(target.clone()))
        .await
        .map_err(map_err)?;
    if let Some(rows) = notes.as_array_mut() {
        for row in rows {
            super::insert_note_links(&target, row);
        }
    }
    Ok(notes)
}

fn strip_hidden(mut value: Value) -> Value {
    super::strip_agent_hidden_fields(&mut value);
    value
}

fn target_workspace(args: &Value) -> Result<WorkspaceId, String> {
    req_str(args, "targetWorkspaceId")
        .map(WorkspaceId::from_string)
        .map_err(|_| "targetWorkspaceId is required".to_string())
}

/// `ws.crossWorkspace.listAgents(targetWorkspaceId, { includeCompleted? })`:
/// the agents of a direct lineage relative, newest activity first.
async fn list_agents(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let target_id = target_workspace(args)?;
    let include_completed = opt_bool(args, "includeCompleted").unwrap_or(false);
    let target = api
        .cross_workspace_lineage_target(ws.clone(), target_id)
        .await
        .map_err(map_err)?;
    let mut agents = api.agent_list(target.id.clone()).await.map_err(map_err)?;
    agents.retain(|agent| {
        agent.status != AgentStatus::Deleted
            && (include_completed
                || !matches!(agent.status, AgentStatus::Completed | AgentStatus::Error))
    });
    agents.sort_by(|a, b| {
        let at = a.last_activity.as_deref().unwrap_or(&a.updated_at);
        let bt = b.last_activity.as_deref().unwrap_or(&b.updated_at);
        bt.cmp(at)
    });
    let rows: Vec<Value> = agents
        .iter()
        .map(|agent| {
            let (link, markdown_link) =
                super::agent_links(target.id.as_str(), agent.id.as_str(), &agent.name);
            let mut row = json!({
                "id": agent.id.0,
                "name": agent.name,
                "status": agent.status,
                "lastActivity": agent.last_activity.as_deref().unwrap_or(&agent.updated_at),
                "link": link,
                "markdownLink": markdown_link,
            });
            if let Some(parent) = &agent.parent_agent_id {
                row["parentAgentId"] = json!(parent.0);
            }
            if let Some(task) = &agent.metadata.task_note_id {
                row["taskNoteId"] = json!(task.0);
            }
            row
        })
        .collect();
    let title = match target.title.trim() {
        "" => "Untitled",
        title => title,
    };
    Ok(json!({
        "workspaceId": target.id.0,
        "workspaceTitle": title,
        "agents": rows,
    }))
}

/// `ws.crossWorkspace.readConversation(targetWorkspaceId, agentId, opts)`:
/// the `ws.app.agents.readConversation` result for an agent of a direct
/// lineage relative.
async fn read_conversation(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let target_id = target_workspace(args)?;
    let agent_id = req_str(args, "agentId").map_err(|_| "agentId is required".to_string())?;
    let target = api
        .cross_workspace_lineage_target(ws.clone(), target_id)
        .await
        .map_err(map_err)?;
    let agent = api
        .agent_get(AgentId::from(agent_id.as_str()), Some(target.id.clone()))
        .await
        .map_err(map_err)?;
    if agent.workspace_id != target.id {
        return Err(format!(
            "agent {agent_id} not found in workspace {}",
            target.id.0
        ));
    }
    super::app::agents::read_conversation_for_agent(api, &target, &agent, args).await
}

/// `ws.crossWorkspace.send(targetWorkspaceId, agentId, message, priority?)`:
/// queue (default) or interrupt an agent of a direct lineage relative. Like
/// `ws.agent.send`, the delivery runs as a spawned task so an eval timeout
/// cannot cancel it half-way (intent-hq/intent#5387), the message id is
/// minted up front so an in-flight error can name it, and a caller with a
/// pending message in the target's queue is refused.
async fn send(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    caller_agent_id: Option<&AgentId>,
    eval_budget: EvalBudget,
    args: &Value,
) -> Result<Value, String> {
    let caller = caller_agent_id.cloned().ok_or_else(|| {
        "No agent context available. This tool must be called by an agent.".to_string()
    })?;
    let target_id = target_workspace(args)?;
    let agent_id = req_str(args, "agentId").map_err(|_| "agentId is required".to_string())?;
    let message = match args.get("message") {
        Some(Value::String(m)) if !m.trim().is_empty() => m.clone(),
        _ => return Err("message must be a non-empty string".to_string()),
    };
    let priority = match args.get("priority") {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) if value == "queue" => None,
        Some(Value::String(value)) if value == "interrupt" => Some(value.clone()),
        Some(_) => return Err("priority must be \"queue\" or \"interrupt\"".to_string()),
    };
    let message_id = super::agent::new_send_message_id();
    let target_agent = AgentId::from(agent_id.as_str());
    let api = Arc::clone(api);
    let ws = ws.clone();
    let in_flight_id = message_id.clone();
    let in_flight_target = agent_id.clone();
    let delivery = async move {
        // Authorize the lineage link (and the guest rule) before the
        // pending-message guard reads the target's queue, so a refused
        // caller never sees queue previews. The read gate also admits this
        // workspace and lineage siblings, so keep only the parent and the
        // children: siblings are read-only.
        let target = api
            .cross_workspace_lineage_target(ws.clone(), target_id.clone())
            .await
            .map_err(map_err)?;
        let is_child = target.id != ws && target.parent_workspace_id.as_ref() == Some(&ws);
        let is_parent = target.id != ws
            && api
                .get_workspace(ws.clone())
                .await
                .map_err(map_err)?
                .parent_workspace_id
                .as_ref()
                == Some(&target.id);
        if !is_child && !is_parent {
            return Err(format!(
                "workspace {} is not a parent or child of this workspace; ws.crossWorkspace lineage messaging covers only direct relatives (siblings are read-only; use ws.agent.send within this workspace)",
                target.id.0
            ));
        }
        if let Some(refusal) =
            super::agent::pending_send_refusal(&api, &target_id, Some(&caller), &target_agent).await
        {
            return Ok(refusal);
        }
        api.cross_workspace_send(
            ws,
            caller,
            target_id,
            target_agent,
            message,
            priority,
            Some(message_id.clone()),
        )
        .await
        .map(|mut out| {
            if let Some(obj) = out.as_object_mut() {
                obj.entry("messageId").or_insert_with(|| json!(message_id));
            }
            out
        })
        .map_err(map_err)
    };
    let label = format!("messageId {in_flight_id} to {in_flight_target}");
    super::agent::spawn_send_within_budget(eval_budget, label, delivery, move |wait_ms| {
        format!(
            "crossWorkspace.send to {in_flight_target} is still in flight after {wait_ms}ms: delivery of messageId {in_flight_id} is not confirmed. The attempt keeps running in the background; check ws.crossWorkspace.readConversation for that agent before sending again."
        )
    })
    .await
}

/// Default and maximum `limit` for `ws.crossWorkspace.search`.
const SEARCH_DEFAULT_LIMIT: usize = 20;
const SEARCH_MAX_LIMIT: usize = 100;

/// `ws.crossWorkspace.search({ query?, pr?, includeRetired?, limit? })`
/// (a bare string is shorthand for `{ query }`). `pr` accepts a number or a
/// `123` / `#123` / `owner/repo#123` / PR-URL string. Each match row gains
/// `link` / `markdownLink`, as `listSiblings` rows do.
async fn search(
    api: &Arc<dyn WorkspaceApi>,
    ws: &WorkspaceId,
    args: &Value,
) -> Result<Value, String> {
    let search = parse_search(args)?;
    let mut result = api
        .cross_workspace_search(ws.clone(), search)
        .await
        .map_err(map_err)?;
    if let Some(rows) = result.get_mut("matches").and_then(Value::as_array_mut) {
        rows.iter_mut().for_each(super::insert_workspace_links);
    }
    Ok(result)
}

pub(crate) fn parse_search(args: &Value) -> Result<CrossWorkspaceSearch, String> {
    let query = match args.get("query") {
        None | Some(Value::Null) => None,
        Some(Value::String(q)) => Some(q.trim().to_string()).filter(|q| !q.is_empty()),
        Some(_) => return Err("query must be a string".to_string()),
    };
    let pr = match args.get("pr") {
        None | Some(Value::Null) => None,
        Some(Value::Number(n)) => Some(n.to_string()),
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return Err("pr must be a number or a string".to_string()),
    }
    .map(|raw| {
        PullRequestSelector::parse(&raw).ok_or_else(|| {
            format!(
                "pr `{raw}` is not a PR number, #number, owner/repo#number, or pull-request URL"
            )
        })
    })
    .transpose()?;
    if query.is_none() && pr.is_none() {
        return Err("Provide a non-empty query, a pr, or both".to_string());
    }
    let include_retired = super::opt_strict_bool(args, "includeRetired")?.unwrap_or(false);
    let limit = match args.get("limit") {
        None | Some(Value::Null) => SEARCH_DEFAULT_LIMIT,
        Some(v) => v
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| (1..=SEARCH_MAX_LIMIT).contains(n))
            .ok_or_else(|| format!("limit must be an integer from 1 to {SEARCH_MAX_LIMIT}"))?,
    };
    Ok(CrossWorkspaceSearch {
        query,
        pr,
        include_retired,
        limit,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_search_accepts_query_pr_and_both() {
        let s = parse_search(&json!({ "query": "  login bug " })).unwrap();
        assert_eq!(s.query.as_deref(), Some("login bug"));
        assert_eq!(s.pr, None);
        assert_eq!(s.limit, SEARCH_DEFAULT_LIMIT);
        assert!(!s.include_retired);

        let s = parse_search(&json!({ "pr": 2100 })).unwrap();
        assert_eq!(s.pr, PullRequestSelector::parse("2100"));
        let s = parse_search(&json!({ "pr": "intent-hq/intentd#7", "query": "x", "limit": 5, "includeRetired": true }))
            .unwrap();
        assert_eq!(s.pr, PullRequestSelector::parse("intent-hq/intentd#7"));
        assert_eq!(s.limit, 5);
        assert!(s.include_retired);
    }

    #[test]
    fn parse_search_rejects_bad_input() {
        for (args, want) in [
            (json!({}), "Provide a non-empty query"),
            (json!({ "query": "   " }), "Provide a non-empty query"),
            (json!({ "query": 3 }), "query must be a string"),
            (json!({ "pr": true }), "pr must be a number"),
            (json!({ "pr": "intentd#7" }), "is not a PR number"),
            (json!({ "pr": -1 }), "is not a PR number"),
            (json!({ "query": "x", "limit": 0 }), "limit must be"),
            (json!({ "query": "x", "limit": 101 }), "limit must be"),
            (json!({ "query": "x", "limit": "5" }), "limit must be"),
            (
                json!({ "query": "x", "includeRetired": "yes" }),
                "includeRetired",
            ),
        ] {
            let err = parse_search(&args).unwrap_err();
            assert!(err.contains(want), "{args}: {err}");
        }
    }

    #[tokio::test]
    async fn list_agents_and_notes_attach_target_workspace_links() {
        use intent_core::{AgentLite, BoxFuture, Result, Workspace};

        struct FakeLineageApi;
        impl WorkspaceApi for FakeLineageApi {
            fn cross_workspace_list_notes(
                &self,
                _ws: WorkspaceId,
                _target: WorkspaceId,
            ) -> BoxFuture<'_, Result<Value>> {
                Box::pin(async {
                    Ok(json!([
                        { "id": "spec", "title": "Spec [v2]", "createdAt": "t", "updatedAt": "t" }
                    ]))
                })
            }

            fn cross_workspace_lineage_target(
                &self,
                _ws: WorkspaceId,
                target: WorkspaceId,
            ) -> BoxFuture<'_, Result<Workspace>> {
                Box::pin(async move {
                    Ok(serde_json::from_value(json!({
                        "id": target,
                        "title": "Parent Workspace",
                        "branch": "main",
                        "status": "Active",
                        "activity": "idle",
                        "attention": "none",
                        "createdAt": "2026-12-01T00:00:00Z",
                        "updatedAt": "2026-12-01T00:00:00Z",
                        "tags": [],
                        "skipWorktree": false,
                        "isRemote": false,
                        "archived": false,
                    }))
                    .unwrap())
                })
            }

            fn agent_list(&self, ws: WorkspaceId) -> BoxFuture<'_, Result<Vec<AgentLite>>> {
                Box::pin(async move {
                    Ok(vec![serde_json::from_value(json!({
                        "id": "agent-parent",
                        "workspaceId": ws,
                        "name": "Lead [1]",
                        "status": "idle",
                        "createdAt": "2026-12-01T00:00:00Z",
                        "updatedAt": "2026-12-01T00:00:00Z",
                        "messageCount": 1,
                        "metadata": { "isBackground": false },
                    }))
                    .unwrap()])
                })
            }
        }

        let api: Arc<dyn WorkspaceApi> = Arc::new(FakeLineageApi);
        let caller_ws = WorkspaceId::from("child-ws");
        let notes = list_notes(
            &api,
            &caller_ws,
            &json!({ "targetWorkspaceId": "parent-ws" }),
        )
        .await
        .unwrap();
        assert_eq!(notes[0]["link"], "intent://local/parent-ws/note/spec");
        assert_eq!(
            notes[0]["markdownLink"],
            r"[Spec \[v2\]](intent://local/parent-ws/note/spec)"
        );

        let agents = list_agents(
            &api,
            &caller_ws,
            &json!({ "targetWorkspaceId": "parent-ws" }),
        )
        .await
        .unwrap();
        assert_eq!(
            agents["agents"][0]["link"],
            "intent://local/parent-ws/agent/agent-parent"
        );
        assert_eq!(
            agents["agents"][0]["markdownLink"],
            r"[Lead \[1\]](intent://local/parent-ws/agent/agent-parent)"
        );
    }
}
