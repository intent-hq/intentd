//! Homes and runners for an imported workspace (monorepo
//! `docs/protocol/methods/nodes.md`, "Workspace homes" → "Imported
//! workspaces").
//!
//! The import marks each agent that needs a runner from this daemon with
//! [`IMPORT_PLACEMENT_PENDING_METADATA_KEY`]. Once the rows land, the
//! workspace gets a home (on an orchestrator) and each marked agent walks
//! the ordered machine list with its provider and model, as an unplaced
//! `agent.create` does. On an orchestrator, an agent that finds no runner
//! keeps its mark and a blocker that says why; its next start tries again.

use intent_core::remote_launch::{
    RemoteLaunchRequest, RemotePlacementView, IMPORT_PLACEMENT_PENDING_METADATA_KEY,
    REMOTE_PLACEMENT_METADATA_KEY,
};
use intent_core::{now_iso, AgentId, Error, Result, WorkspaceId};

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use tokio::sync::Mutex as AsyncMutex;

use crate::Services;

/// Start of the blocker reason an agent gets when no runner takes it.
const NO_RUNNER_REASON: &str =
    "No runner can take this transferred agent yet; it tries again at your next message.";

/// Per-agent placement locks. Process-wide, like the MCP refresh locks: one
/// daemon owns one store. An entry lives only while a placement runs or
/// waits.
static PLACEMENT_LOCKS: LazyLock<Mutex<HashMap<AgentId, Arc<AsyncMutex<()>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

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
        if workspace.repository_path.is_none() && workspace.repo_id.is_none() {
            return Ok(());
        }
        let home = self
            .choose_workspace_home(workspace.plain_folder, None)
            .await?;
        self.record_workspace_home(workspace_id, home, None).await
    }

    /// Place the imported agent `agent_id` when it still carries the import's
    /// mark: the first row of the ordered machine list that admits its
    /// provider and model takes it. A machine records it at once; a cloud
    /// entry starts its sandbox at the agent's first message. The mark goes
    /// once the agent is placed. When no row admits it on an orchestrator,
    /// the mark stays, the agent gets a blocker naming the refusal, and the
    /// refusal is returned; on any other daemon the agent runs here.
    ///
    /// Callers for one agent run one at a time, so a start that arrives
    /// while the import places the agent waits for that placement.
    ///
    /// # Errors
    ///
    /// The placement refusal, or a store or launch failure.
    pub async fn place_imported_agent(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
    ) -> Result<()> {
        let lock = PLACEMENT_LOCKS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(agent_id.clone())
            .or_default()
            .clone();
        let guard = lock.lock().await;
        let result = self
            .place_imported_agent_locked(workspace_id, agent_id)
            .await;
        drop(guard);
        let mut locks = PLACEMENT_LOCKS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if locks
            .get(agent_id)
            .is_some_and(|l| Arc::strong_count(l) <= 2)
        {
            locks.remove(agent_id);
        }
        result
    }

    async fn place_imported_agent_locked(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
    ) -> Result<()> {
        let session = self.store.get_agent_session_summary(agent_id).await?;
        if !placement_pending(session.metadata.as_ref()) {
            return Ok(());
        }
        let placed = self.place_marked_agent(workspace_id, agent_id).await;
        let result = match placed {
            Ok(()) => {
                self.clear_import_mark(workspace_id, agent_id).await?;
                if let (Some(reason), Some("blocker")) = (
                    session.attention_request_reason.as_deref(),
                    session.attention_request_kind.as_deref(),
                ) {
                    if reason.starts_with(NO_RUNNER_REASON) {
                        let _ = self
                            .store
                            .clear_blocker_request_if_matches(
                                workspace_id,
                                agent_id,
                                reason,
                                session.attention_request_timestamp.as_deref(),
                                &now_iso(),
                            )
                            .await;
                    }
                }
                Ok(())
            }
            // A daemon that runs providers itself keeps the agent here.
            Err(error) if self.may_spawn_provider_locally() => {
                tracing::info!(agent = %agent_id, %error, "import: no machine takes the agent; it runs here");
                self.clear_import_mark(workspace_id, agent_id).await
            }
            Err(error) => {
                let reason = format!("{NO_RUNNER_REASON} {error}");
                if let Err(e) = self
                    .store
                    .set_attention_request(workspace_id, agent_id, "blocker", &reason, &now_iso())
                    .await
                {
                    tracing::warn!(agent = %agent_id, error = %e, "import: could not record why the agent has no runner");
                }
                Err(error)
            }
        };
        self.invalidate_agent_list_cache(workspace_id);
        self.publish_agent_placement_changed(workspace_id, agent_id)
            .await;
        result
    }

    async fn clear_import_mark(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
    ) -> Result<()> {
        self.store
            .take_agent_session_metadata_key(
                workspace_id,
                agent_id,
                IMPORT_PLACEMENT_PENDING_METADATA_KEY,
            )
            .await
            .map(|_| ())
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
            .walk_machine_order(
                &provider,
                &intent_core::placement::AgentPlacement::default(),
                false,
                crate::agent_ops::RunnerAsk::default(),
                |placement| {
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
                },
            )
            .await;
        let (view, picked) = match walked? {
            Some(admitted) => admitted,
            // The "This computer" row: it runs here, where it can.
            None if self.may_spawn_provider_locally() => return Ok(()),
            None => {
                return Err(Error::Internal(
                    "the ordered machine list chose this orchestrator, which runs no agents".into(),
                ))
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
