//! Homes and runners for an imported workspace (monorepo
//! `docs/protocol/methods/nodes.md`, "Workspace homes" → "Imported
//! workspaces").
//!
//! The import marks each agent that needs a runner from this daemon with
//! [`IMPORT_PLACEMENT_PENDING_METADATA_KEY`]. Once the rows land, the
//! workspace gets a home (on an orchestrator) and each marked agent walks
//! the ordered machine list with its provider and model, as an unplaced
//! `agent.create` does. An agent that finds no runner keeps its mark and a
//! blocker that says why; its next start tries again.

use intent_core::remote_launch::{
    RemoteLaunchRequest, RemotePlacementView, IMPORT_PLACEMENT_PENDING_METADATA_KEY,
    REMOTE_PLACEMENT_METADATA_KEY,
};
use intent_core::{now_iso, AgentId, Error, Result, WorkspaceId};

use crate::Services;

impl Services {
    /// Give the imported workspace `workspace_id` its home (on an
    /// orchestrator, when it has none) and place its marked agents.
    /// Best-effort: failures are logged, and a marked agent tries again at
    /// its next start.
    pub async fn place_imported_workspace(&self, workspace_id: &WorkspaceId) {
        if let Err(error) = self.home_imported_workspace(workspace_id).await {
            tracing::warn!(workspace = %workspace_id, %error, "import: no home for the workspace; move it with workspace.setHome");
        }
        let sessions = match self.store.list_agent_session_summaries(workspace_id).await {
            Ok(sessions) => sessions,
            Err(error) => {
                tracing::warn!(workspace = %workspace_id, %error, "import: could not list the agents to place");
                return;
            }
        };
        for session in sessions {
            if !placement_pending(session.metadata.as_ref()) {
                continue;
            }
            if let Err(error) = self.place_imported_agent(workspace_id, &session.id).await {
                tracing::info!(agent = %session.id, %error, "import: agent not placed; it tries again at its next start");
            }
        }
    }

    async fn home_imported_workspace(&self, workspace_id: &WorkspaceId) -> Result<()> {
        if !self.workspace_homes() || self.store.get_workspace_home(workspace_id).await?.is_some() {
            return Ok(());
        }
        let workspace = self.store.get_workspace(workspace_id).await?;
        if workspace.repository_path.is_none() {
            return Ok(());
        }
        let home = self
            .choose_workspace_home(workspace.plain_folder, None)
            .await?;
        self.record_workspace_home(workspace_id, home).await
    }

    /// Place the imported agent `agent_id` when it still carries the import's
    /// mark: the first row of the ordered machine list that admits its
    /// provider and model takes it. A machine records it at once; a cloud
    /// entry starts its sandbox at the agent's first message. The "This
    /// computer" row leaves it to run here. When no row admits it, the
    /// mark stays, the agent gets a blocker naming the refusal, and the
    /// refusal is returned.
    ///
    /// # Errors
    ///
    /// The placement refusal, or a store or launch failure.
    pub async fn place_imported_agent(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
    ) -> Result<()> {
        // One placement per mark: a concurrent start sees no mark.
        if self
            .store
            .take_agent_session_metadata_key(
                workspace_id,
                agent_id,
                IMPORT_PLACEMENT_PENDING_METADATA_KEY,
            )
            .await?
            .is_none()
        {
            return Ok(());
        }
        let placed = self.place_marked_agent(workspace_id, agent_id).await;
        if placed.is_err() {
            if let Err(error) = self
                .store
                .set_agent_session_metadata_key(
                    workspace_id,
                    agent_id,
                    IMPORT_PLACEMENT_PENDING_METADATA_KEY,
                    "1",
                    Some(None),
                    None,
                )
                .await
            {
                tracing::warn!(agent = %agent_id, %error, "import: could not keep the agent's placement mark");
            }
        }
        self.invalidate_agent_list_cache(workspace_id);
        self.publish_agent_placement_changed(workspace_id, agent_id)
            .await;
        placed
    }

    async fn place_marked_agent(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
    ) -> Result<()> {
        let session = self.store.get_agent_session_summary(agent_id).await?;
        if session.retired_at.is_some()
            || RemotePlacementView::from_metadata(session.metadata.as_ref()).is_some()
        {
            return Ok(());
        }
        let settings = self.effective_settings();
        let provider = crate::agent_session::resolve_provider_id(
            session.provider.as_deref(),
            crate::agent_session::derived_default_provider(&settings).as_deref(),
        )
        .ok_or_else(|| {
            Error::InvalidParams("the imported agent has no provider and no default is set".into())
        })?;
        let model = session.model.clone().filter(|m| !m.trim().is_empty());
        let walked = self
            .walk_machine_order(&provider, |placement| {
                let provider = provider.clone();
                let model = model.clone();
                async move {
                    self.admit_remote_agent(
                        workspace_id,
                        &provider,
                        model.as_deref(),
                        &placement,
                        false,
                    )
                    .await
                }
            })
            .await;
        let (view, picked) = match walked {
            Ok(Some(admitted)) => admitted,
            // The "This computer" row: it runs here.
            Ok(None) => return Ok(()),
            Err(error) => {
                let reason = format!(
                    "No runner can take this transferred agent yet; it tries again at your next message. {error}"
                );
                if let Err(e) = self
                    .store
                    .set_attention_request(workspace_id, agent_id, "blocker", &reason, &now_iso())
                    .await
                {
                    tracing::warn!(agent = %agent_id, error = %e, "import: could not record why the agent has no runner");
                }
                return Err(error);
            }
        };
        // A machine records the agent now; a cloud sandbox starts at its
        // first message.
        if !(view.is_cloud() && view.is_unlinked()) {
            self.ports
                .remote_launch()
                .launch(
                    self,
                    RemoteLaunchRequest {
                        workspace_id: workspace_id.clone(),
                        agent_id: agent_id.clone(),
                        view: view.clone(),
                    },
                )
                .await?;
        }
        if let Some(picked) = &picked {
            self.store
                .set_agent_session_model(
                    workspace_id,
                    agent_id,
                    model.as_deref().unwrap_or("default"),
                    Some(&picked.provider_ref),
                    &now_iso(),
                )
                .await?;
        }
        let encoded = serde_json::to_string(&view)
            .map_err(|e| Error::Internal(format!("encode the imported agent's placement: {e}")))?;
        self.store
            .set_agent_session_metadata_key_json(
                workspace_id,
                agent_id,
                REMOTE_PLACEMENT_METADATA_KEY,
                &encoded,
                &now_iso(),
            )
            .await?;
        if let Some(picked) = &picked {
            self.persist_auto_selected_notice(workspace_id, agent_id, picked, model.as_deref())
                .await;
        }
        Ok(())
    }
}

/// Whether session `metadata` carries the import's placement mark.
pub(crate) fn placement_pending(metadata: Option<&serde_json::Value>) -> bool {
    metadata
        .and_then(|m| m.get(IMPORT_PLACEMENT_PENDING_METADATA_KEY))
        .is_some()
}
