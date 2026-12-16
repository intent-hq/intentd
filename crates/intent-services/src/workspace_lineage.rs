//! Workspace lineage (PROTOCOL §5.1 "Workspace lineage", §5.11 "Lineage
//! access"): a workspace may record the workspace it started from. Direct
//! relatives — a parent and its children — read each other's notes and
//! agent conversations and message each other's agents, in any repository.
//! Siblings — the other children of a visible parent — read each other the
//! same way but do not message each other.

use intent_core::{
    AgentId, AgentStatus, Error, Result, Workspace, WorkspaceApi, WorkspaceCreate, WorkspaceId,
};
use serde_json::{json, Value};

use crate::Services;

/// Whether `a` and `b` are direct lineage relatives: one names the other as
/// its parent. A workspace is never its own relative.
pub(crate) fn are_relatives(a: &Workspace, b: &Workspace) -> bool {
    a.id != b.id
        && (a.parent_workspace_id.as_ref() == Some(&b.id)
            || b.parent_workspace_id.as_ref() == Some(&a.id))
}

/// Whether `a` and `b` are lineage siblings: different workspaces naming
/// the same parent. Callers still check that the parent is visible.
pub(crate) fn are_siblings(a: &Workspace, b: &Workspace) -> bool {
    a.id != b.id
        && a.parent_workspace_id.is_some()
        && a.parent_workspace_id == b.parent_workspace_id
}

/// The agent-facing row for a relative in `ws.workspace.details()`.
fn relative_row(ws: &Workspace) -> Value {
    let title = ws.title.trim();
    json!({
        "id": ws.id,
        "title": if title.is_empty() { "Untitled" } else { title },
        "status": ws.status,
    })
}

/// Lineage access is off while `workspace_id` has guest collaborators
/// (§5.11 "Lineage access"): agents act for the owner, so a guest could
/// otherwise reach a parent or child the guest is not a member of.
pub(crate) async fn refuse_if_shared_with_guests(
    store: &intent_store::Store,
    workspace_id: &WorkspaceId,
) -> Result<()> {
    if store
        .count_workspace_guests(workspace_id)
        .await?
        .collaborators
        > 0
    {
        return Err(Error::Forbidden(format!(
            "workspace {workspace_id} is shared with guests; ws.crossWorkspace \
             lineage access to its parent, children and siblings is off while it has guest collaborators"
        )));
    }
    Ok(())
}

fn not_relative(target: &WorkspaceId) -> Error {
    Error::NotFound(format!(
        "workspace {target} is not a parent or child of this workspace; \
         ws.crossWorkspace lineage messaging covers only direct relatives"
    ))
}

fn not_readable_relative(target: &WorkspaceId) -> Error {
    Error::NotFound(format!(
        "workspace {target} is not a parent, child or sibling of this workspace; \
         ws.crossWorkspace lineage reads cover only direct relatives and siblings"
    ))
}

impl Services {
    /// `workspace.create { parentWorkspaceId }`: validated before any side
    /// effect and normalized in place (trimmed). One not-found code covers an
    /// unknown, deleted, virtual or non-member parent, as for `workspace.get`.
    /// The Assistant workspace is the exception: the user never sees it, so
    /// naming it drops the parent and the create proceeds without lineage.
    pub(crate) async fn validate_create_parent(&self, input: &mut WorkspaceCreate) -> Result<()> {
        let Some(raw) = input.parent_workspace_id.take() else {
            return Ok(());
        };
        let id = raw.trim().to_string();
        if id.is_empty() {
            return Err(Error::InvalidParams(
                "parentWorkspaceId must be a non-blank string".to_string(),
            ));
        }
        let parent = WorkspaceId::from_string(id.clone());
        let not_found = || Error::ParentWorkspaceNotFound {
            parent_workspace_id: id.clone(),
        };
        if parent.is_chief() {
            return Ok(());
        }
        if parent.is_home_record() {
            return Err(not_found());
        }
        match self.require_member(&parent).await {
            Ok(()) => {}
            Err(Error::NotFound(_)) => return Err(not_found()),
            Err(e) => return Err(e),
        }
        match self.store.get_workspace(&parent).await {
            Ok(_) => {}
            Err(Error::NotFound(_)) => return Err(not_found()),
            Err(e) => return Err(e),
        }
        input.parent_workspace_id = Some(id);
        Ok(())
    }

    /// `{ parent, children, siblings }` for `ws.workspace.details()`: the
    /// visible parent (or `null`), the visible children and the visible
    /// siblings (the parent's other children; none without a visible
    /// parent), oldest first. Deleted relatives are left out.
    pub(crate) async fn workspace_lineage_op(&self, workspace_id: WorkspaceId) -> Result<Value> {
        self.require_member(&workspace_id).await?;
        let current = self.store.get_workspace(&workspace_id).await?;
        let parent = match current.parent_workspace_id.as_ref() {
            Some(parent_id) => self.visible_workspace(parent_id).await?,
            None => None,
        };
        let mut children = self.store.list_workspace_children(&workspace_id).await?;
        self.retain_member_workspaces(&mut children).await?;
        let mut siblings = match parent.as_ref() {
            Some(parent) => self.store.list_workspace_children(&parent.id).await?,
            None => Vec::new(),
        };
        siblings.retain(|ws| ws.id != workspace_id);
        self.retain_member_workspaces(&mut siblings).await?;
        Ok(json!({
            "parent": parent.as_ref().map(relative_row),
            "children": children.iter().map(relative_row).collect::<Vec<_>>(),
            "siblings": siblings.iter().map(relative_row).collect::<Vec<_>>(),
        }))
    }

    /// The target workspace when it is a direct relative of `workspace_id`
    /// that the caller can see; otherwise a not-found naming the rule. The
    /// reads pass `allow_self`, which also admits `workspace_id` itself (an
    /// agent can already read its own workspace's agents) and its siblings
    /// under a visible parent. Messaging passes `false`: parent and children
    /// only.
    pub(crate) async fn lineage_relative_op(
        &self,
        workspace_id: WorkspaceId,
        target_workspace_id: WorkspaceId,
        allow_self: bool,
    ) -> Result<Workspace> {
        self.require_member(&workspace_id).await?;
        let current = self.store.get_workspace(&workspace_id).await?;
        // An unknown or invisible target gets the same refusal as a visible
        // stranger, so the refusal never tells the two apart.
        let refusal = || {
            if allow_self {
                not_readable_relative(&target_workspace_id)
            } else {
                not_relative(&target_workspace_id)
            }
        };
        let target = self
            .visible_workspace(&target_workspace_id)
            .await?
            .ok_or_else(refusal)?;
        let is_self = allow_self && current.id == target.id;
        if is_self {
            return Ok(target);
        }
        let cross_workspace_read = allow_self
            && self
                .effective_settings()
                .agent_features
                .cross_workspace_search;
        let related = are_relatives(&current, &target)
            || (allow_self && self.are_visible_siblings(&current, &target).await?)
            || cross_workspace_read;
        if !related {
            return Err(refusal());
        }
        refuse_if_shared_with_guests(&self.store, &workspace_id).await?;
        Ok(target)
    }

    /// `ws.crossWorkspace.send`: deliver an agent-origin message from
    /// `caller_agent_id` to an agent in a direct relative workspace. The
    /// recipient sees the sender's name and workspace in the A2A header.
    #[expect(clippy::too_many_arguments)]
    pub(crate) async fn cross_workspace_send_op(
        &self,
        workspace_id: WorkspaceId,
        caller_agent_id: AgentId,
        target_workspace_id: WorkspaceId,
        target_agent_id: AgentId,
        message: String,
        priority: Option<String>,
        message_id: Option<String>,
    ) -> Result<Value> {
        let source = self
            .lineage_relative_op(workspace_id.clone(), target_workspace_id.clone(), false)
            .await?;
        let caller = self.require_agent_session(&caller_agent_id).await?;
        if caller.workspace_id != workspace_id || caller.status == AgentStatus::Deleted {
            return Err(Error::InvalidParams(format!(
                "caller agent {} is not an active agent of this workspace",
                caller_agent_id.0
            )));
        }
        let target = match self.require_agent_session(&target_agent_id).await {
            Ok(target) if target.workspace_id == target_workspace_id => target,
            Ok(_) | Err(Error::NotFound(_)) => {
                return Err(Error::NotFound(format!(
                    "agent {} not found in workspace {}",
                    target_agent_id.0, target_workspace_id.0
                )));
            }
            Err(e) => return Err(e),
        };
        if target.status == AgentStatus::Deleted {
            return Err(Error::InvalidParams(format!(
                "agent {} is deleted",
                target_agent_id.0
            )));
        }
        let current = self.store.get_workspace(&workspace_id).await?;
        let current_title = match current.title.trim() {
            "" => "Untitled",
            title => title,
        };
        let metadata = json!({
            "type": "lineage_message",
            "fromAgentId": caller_agent_id.0,
            "fromAgentName": format!(
                "{}, workspace {} \"{current_title}\"",
                caller.name, workspace_id.0
            ),
            "fromWorkspaceId": workspace_id.0,
            // Per-message provenance: only composed sends keep it
            // (`intent_core::daemon_only_metadata`).
            "senderVerified": true,
        });
        // The daemon composed this sender (the caller's name and workspace)
        // after checking it, so the send is not re-attributed.
        let outcome = crate::principal_ops::with_composed_sender(WorkspaceApi::agent_send_message(
            self,
            target_workspace_id.clone(),
            target_agent_id.clone(),
            message,
            message_id,
            None,
            None,
            priority,
            None,
            None,
            None,
            Some(metadata),
            intent_core::MessageOrigin::Automatic,
        ))
        .await?;
        let mut result = json!({
            "ok": true,
            "agentId": target_agent_id.0,
            "agentName": target.name,
            "workspaceId": target_workspace_id.0,
            "workspaceTitle": source.title,
        });
        if let (Some(result), Some(outcome)) = (result.as_object_mut(), outcome.as_object()) {
            result.extend(outcome.clone());
        }
        Ok(result)
    }

    /// Whether `a` and `b` are siblings whose shared parent the caller can
    /// see: not deleted, not the Assistant, not a home record, and the
    /// caller is a member.
    pub(crate) async fn are_visible_siblings(&self, a: &Workspace, b: &Workspace) -> Result<bool> {
        if !are_siblings(a, b) {
            return Ok(false);
        }
        match a.parent_workspace_id.as_ref() {
            Some(parent) => Ok(self.visible_workspace(parent).await?.is_some()),
            None => Ok(false),
        }
    }

    /// `id`'s row when it exists and the caller is a member; `None` otherwise.
    async fn visible_workspace(&self, id: &WorkspaceId) -> Result<Option<Workspace>> {
        if id.is_chief() || id.is_home_record() {
            return Ok(None);
        }
        match self.require_member(id).await {
            Ok(()) => {}
            Err(Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        }
        match self.store.get_workspace(id).await {
            Ok(ws) if ws.status != intent_core::WorkspaceStatus::Deleted => Ok(Some(ws)),
            Ok(_) | Err(Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }
}
