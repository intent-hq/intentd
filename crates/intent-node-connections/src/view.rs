//! The remote agent's projected placement (`remotePlacement` session
//! metadata): read, change and write it back.

use intent_core::remote_launch::{RemotePlacementView, REMOTE_PLACEMENT_METADATA_KEY};
use intent_core::{AgentId, Error, Result, WorkspaceId};
use intent_store::Store;

/// Apply `change` to the agent's view and store it; `true` when the stored
/// view changed. An agent without a view (not remote, or deleted) is left
/// alone.
///
/// # Errors
///
/// When the store cannot read or write the session.
pub async fn update(
    store: &Store,
    workspace_id: &WorkspaceId,
    agent_id: &AgentId,
    change: impl FnOnce(&mut RemotePlacementView),
) -> Result<bool> {
    let session = match store.get_agent_session_summary(agent_id).await {
        Ok(session) => session,
        Err(Error::NotFound(_)) => return Ok(false),
        Err(error) => return Err(error),
    };
    if &session.workspace_id != workspace_id {
        return Ok(false);
    }
    let Some(mut view) = RemotePlacementView::from_metadata(session.metadata.as_ref()) else {
        return Ok(false);
    };
    let before = view.clone();
    change(&mut view);
    if view == before {
        return Ok(false);
    }
    let encoded = serde_json::to_string(&view)
        .map_err(|e| Error::Internal(format!("encode remote placement: {e}")))?;
    store
        .set_agent_session_metadata_key_json(
            workspace_id,
            agent_id,
            REMOTE_PLACEMENT_METADATA_KEY,
            &encoded,
            &intent_core::now_iso(),
        )
        .await?;
    Ok(true)
}

/// Whether the agent's view places it on `machine` now. A missing view, an
/// unreadable session or another workspace reads as not placed there.
pub async fn placed_on(
    store: &Store,
    workspace_id: &WorkspaceId,
    agent_id: &AgentId,
    machine: &str,
) -> bool {
    if machine.is_empty() {
        return false;
    }
    let Ok(session) = store.get_agent_session_summary(agent_id).await else {
        return false;
    };
    &session.workspace_id == workspace_id
        && RemotePlacementView::from_metadata(session.metadata.as_ref())
            .is_some_and(|view| view.node_id == machine)
}
