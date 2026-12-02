//! Serialize human instruction admission with committed host and
//! workspace removal.
use std::future::Future;

use intent_core::{
    lift_from_principal_id, AgentId, BoxFuture, Error, HostRole, PrincipalId, Result, WorkspaceId,
};

use crate::Services;

#[cfg(test)]
#[derive(Default)]
pub(crate) struct MutationBarrier(
    std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
);

#[cfg(test)]
impl MutationBarrier {
    pub(crate) fn arm(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered, reached) = tokio::sync::oneshot::channel();
        let (release, wait) = tokio::sync::oneshot::channel();
        *self.0.lock().unwrap() = Some((entered, wait));
        (reached, release)
    }
    pub(crate) async fn pause(&self) {
        let barrier = self.0.lock().unwrap().take();
        if let Some((entered, wait)) = barrier {
            let _ = entered.send(());
            let _ = wait.await;
        }
    }
}

/// A held read admission. Clones share one guard, so a detached task can
/// keep its caller's admission alive after the caller is dropped.
#[derive(Clone)]
pub(crate) struct InstructionAuthority {
    identity: usize,
    _guard: std::sync::Arc<tokio::sync::OwnedRwLockReadGuard<()>>,
}

tokio::task_local! {
    static INSTRUCTION_AUTHORITY: InstructionAuthority;
}

/// The admission held by the current task, for [`with_instruction_authority`].
pub(crate) fn current_instruction_authority() -> Option<InstructionAuthority> {
    INSTRUCTION_AUTHORITY.try_with(Clone::clone).ok()
}

/// Run `future` under `authority`, so nested admissions reuse it instead of
/// queueing a second read behind a pending removal writer.
pub(crate) async fn with_instruction_authority<F: Future>(
    authority: Option<InstructionAuthority>,
    future: F,
) -> F::Output {
    match authority {
        Some(authority) => INSTRUCTION_AUTHORITY.scope(authority, future).await,
        None => future.await,
    }
}

impl Services {
    /// Nested send/drain paths share one read admission. A worker's actual
    /// execution runs outside this scope, so removal never waits for a turn.
    pub(crate) fn instruction_admission<'a, F, T>(&'a self, future: F) -> BoxFuture<'a, T>
    where
        F: Future<Output = T> + Send + 'a,
        T: Send + 'a,
    {
        if self.holds_instruction_authority() {
            return Box::pin(future);
        }
        let identity = std::sync::Arc::as_ptr(&self.human_instruction_authority) as usize;
        Box::pin(async move {
            let guard = (*self.human_instruction_authority)
                .clone()
                .read_owned()
                .await;
            let authority = InstructionAuthority {
                identity,
                _guard: std::sync::Arc::new(guard),
            };
            INSTRUCTION_AUTHORITY.scope(authority, future).await
        })
    }

    /// Whether the current task already holds this daemon's read admission.
    pub(crate) fn holds_instruction_authority(&self) -> bool {
        let identity = std::sync::Arc::as_ptr(&self.human_instruction_authority) as usize;
        INSTRUCTION_AUTHORITY
            .try_with(|held| held.identity == identity)
            .unwrap_or(false)
    }

    /// The write side for a workspace removal: once granted, every
    /// instruction admitted before it has finished queueing, and every later
    /// one reads the committed removal. Refused inside a read admission,
    /// where it would wait on its own guard.
    pub(crate) async fn workspace_removal_authority(
        &self,
        what: &str,
    ) -> Result<tokio::sync::RwLockWriteGuard<'_, ()>> {
        if self.holds_instruction_authority() {
            return Err(Error::Internal(format!(
                "{what} cannot run inside an instruction admission"
            )));
        }
        Ok(self.human_instruction_authority.write().await)
    }

    /// Whether `principal` lost access to `workspace`: a guest with no
    /// membership row. Host owners and members keep access, and an unknown
    /// principal is left to the host revocation check.
    pub(crate) async fn lost_workspace_access(
        &self,
        workspace: &WorkspaceId,
        principal: &PrincipalId,
    ) -> Result<bool> {
        match self.store.get_host_role(principal).await {
            Ok(HostRole::Guest) => Ok(self
                .store
                .get_workspace_member_role(workspace, principal)
                .await?
                .is_none()),
            Ok(HostRole::Owner | HostRole::Member) | Err(Error::NotFound(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Called only after the durable sweep, with queue persistence excluded.
    pub(crate) fn drop_principal_queues(
        &self,
        principal: &PrincipalId,
        removed: bool,
    ) -> Vec<AgentId> {
        if !removed {
            return Vec::new();
        }
        let mut changed = Vec::new();
        let mut queues = self.agent_queues.lock().expect("agent queues poisoned");
        for (agent, queue) in queues.iter_mut() {
            let before = queue.len();
            queue.retain(|m| {
                lift_from_principal_id(m.message_metadata.as_ref()).as_ref() != Some(principal)
            });
            if before != queue.len() {
                changed.push(agent.clone());
            }
        }
        changed
    }

    /// Restart/retry backstop: a removed person's stale queued instructions
    /// cannot be admitted even if an old snapshot was persisted late. Covers
    /// host revocation and loss of the agent's workspace.
    pub(crate) async fn discard_revoked_instructions(&self, agent: &AgentId) -> Result<()> {
        let principals: std::collections::HashSet<_> = self
            .agent_queues
            .lock()
            .expect("agent queues poisoned")
            .get(agent)
            .into_iter()
            .flatten()
            .filter_map(|m| lift_from_principal_id(m.message_metadata.as_ref()))
            .collect();
        let mut changed = false;
        let workspace = if principals.is_empty() {
            None
        } else {
            match self.store.get_agent_session_summary(agent).await {
                Ok(summary) => Some(summary.workspace_id.clone()),
                Err(Error::NotFound(_)) => None,
                // The membership half is a backstop to the removal sweep:
                // a failed read keeps the entries rather than stall the drain.
                Err(e) => {
                    tracing::warn!(error = %e, agent = %agent, "queue drain: workspace lookup failed; membership backstop skipped");
                    None
                }
            }
        };
        for principal in principals {
            let discard = self
                .store
                .principal_instructions_revoked(&principal)
                .await?
                || match &workspace {
                    Some(workspace) => self
                        .lost_workspace_access(workspace, &principal)
                        .await
                        .unwrap_or_else(|e| {
                            tracing::warn!(error = %e, agent = %agent, "queue drain: membership read failed; entries kept");
                            false
                        }),
                    None => false,
                };
            if discard {
                let mut queues = self.agent_queues.lock().expect("agent queues poisoned");
                if let Some(queue) = queues.get_mut(agent) {
                    let before = queue.len();
                    queue.retain(|m| {
                        lift_from_principal_id(m.message_metadata.as_ref()).as_ref()
                            != Some(&principal)
                    });
                    changed |= before != queue.len();
                }
            }
        }
        if changed {
            #[cfg(test)]
            self.hold_periodic_commit("revoked-queue").await;
            self.publish_queue_updated(agent).await;
        }
        Ok(())
    }
}
