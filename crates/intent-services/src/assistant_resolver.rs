//! Optional Assistant lookup: never creates, selects, starts or changes a thread.
use crate::Services;
use intent_core::{current_caller, AgentId, Caller, Error, Result, WorkspaceId};
use serde_json::{json, Value};

impl Services {
    pub(crate) async fn assistant_resolve_op(&self, selected: Option<AgentId>) -> Result<Value> {
        Self::require_administrator("assistant.resolve")?;
        if matches!(current_caller(), Some(Caller::Agent { .. })) {
            return Err(Error::Forbidden(
                "Assistant resolution is person-only".into(),
            ));
        }
        let ids = self.store.assistant_candidates(selected.as_ref()).await?;
        let workspace = WorkspaceId::chief();
        Ok(match ids.as_slice() {
            [id] => json!({"state":"ready","workspaceId":workspace,"agentId":id}),
            [] if selected.is_some() => json!({"state":"unavailable","workspaceId":workspace}),
            [] => json!({"state":"unconfigured","workspaceId":workspace}),
            _ => json!({"state":"selection-required","workspaceId":workspace}),
        })
    }
}
