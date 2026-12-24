//! Durable script-monitor wake delivery and lifecycle suppression.
use intent_services::feature_api::Services;
use std::sync::Arc;

use intent_core::{AgentId, Result, ScriptMonitor, WorkspaceId};
use serde_json::{json, Value};

use crate::runtime::RuntimeStateExt;
use intent_services::feature_api::feature_ports::{monitor_id, wake_id};

/// Minimum cadence for script-monitor maintenance while work is active or
/// immediately after a wake (preserves desktop 1 s responsiveness).
const MONITOR_MAINTENANCE_MIN_POLL: std::time::Duration = std::time::Duration::from_secs(1);

/// Maximum fallback poll interval while the tenant has no active script
/// monitors, notification jobs, admission rows, or pending completion retries.
const MONITOR_MAINTENANCE_MAX_POLL: std::time::Duration = std::time::Duration::from_secs(30);

/// Script-monitor delivery, export deferral and maintenance, on [`Services`].
pub(crate) trait ScriptMonitorExt {
    async fn active_script_monitor_ids(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
    ) -> Result<Vec<String>>;
    fn track_script_monitor_worker(&self, agent: &AgentId, metadata: Option<&Value>);
    async fn settle_script_monitor_worker(&self, agent: &AgentId);
    async fn complete_script_monitor_delivery(&self, agent: &AgentId, id: &str);
    async fn retry_script_monitor_completion(&self, agent: &AgentId, id: &str);
    fn script_monitor_export_blocked(&self, metadata: Option<&Value>) -> bool;
    fn defer_script_monitor_for_export(
        &self,
        agent: &AgentId,
        content: &str,
        metadata: Option<&Value>,
    ) -> bool;
    fn start_script_monitor_maintenance(&self);
    fn wake_script_monitor_maintenance(&self);
    async fn run_script_monitor_maintenance_pass(&self) -> bool;
    async fn active_script_monitors_for_agent(&self, agent: &AgentId) -> Vec<Value>;
    async fn annotate_waiting_on_script_monitors(&self, agent: &AgentId, data: &mut Value);
    async fn dispatch_script_monitor(&self, row: &ScriptMonitor);
    async fn dispatch_script_monitor_inner(&self, row: &ScriptMonitor) -> Result<()>;
    async fn dispatch_script_notification(
        &self,
        job: &intent_store::ScriptNotificationJob,
    ) -> Result<()>;
    async fn admit_script_monitor_turn(
        &self,
        agent: &AgentId,
        metadata: Option<&Value>,
    ) -> Result<bool>;
    async fn script_monitor_delivery_allowed(
        &self,
        agent: &AgentId,
        metadata: Option<&Value>,
    ) -> Result<bool>;
    async fn script_monitor_job_delivery_allowed(
        &self,
        agent: &AgentId,
        id: &str,
        metadata: Option<&Value>,
    ) -> Result<bool>;
    async fn cancel_script_monitors(
        &self,
        ws: &WorkspaceId,
        agent: Option<&AgentId>,
        reason: &str,
    ) -> Result<()>;
    async fn cancel_script_monitors_deferring_redelivery(
        &self,
        ws: &WorkspaceId,
        agent: Option<&AgentId>,
        reason: &str,
    ) -> Result<Vec<AgentId>>;
}

impl ScriptMonitorExt for Services {
    /// Ids of the active monitors on `script_id` (any owner).
    async fn active_script_monitor_ids(
        &self,
        workspace_id: &WorkspaceId,
        script_id: &str,
    ) -> Result<Vec<String>> {
        Ok(self
            .store()
            .script_monitors(workspace_id, None)
            .await?
            .into_iter()
            .filter(|m| m.script_id == script_id && m.state == "active")
            .map(|m| m.monitor_id)
            .collect())
    }
    fn track_script_monitor_worker(&self, agent: &AgentId, metadata: Option<&Value>) {
        let mut workers = self
            .runtime()
            .script_locks
            .monitor_workers
            .lock()
            .expect("monitor worker registry");
        if let Some(id) = monitor_id(metadata) {
            workers.insert(agent.clone(), id.to_owned());
        } else {
            workers.remove(agent);
        }
    }

    async fn settle_script_monitor_worker(&self, agent: &AgentId) {
        let id = self
            .runtime()
            .script_locks
            .monitor_workers
            .lock()
            .expect("monitor worker registry")
            .remove(agent);
        if let Some(id) = id {
            self.complete_script_monitor_delivery(agent, &id).await;
        }
    }

    async fn complete_script_monitor_delivery(&self, agent: &AgentId, id: &str) {
        {
            let mut workers = self
                .runtime()
                .script_locks
                .monitor_workers
                .lock()
                .expect("monitor worker registry");
            if workers.get(agent).is_some_and(|current| current == id) {
                workers.remove(agent);
            }
        }
        // Record the exact finished delivery before awaiting SQL. A temporary
        // marker-write failure must neither lose retry ownership nor re-prompt.
        self.runtime()
            .script_locks
            .monitor_completions
            .lock()
            .expect("monitor completion retries")
            .insert((agent.clone(), id.to_owned()));
        self.wake_script_monitor_maintenance();
        self.retry_script_monitor_completion(agent, id).await;
    }

    async fn retry_script_monitor_completion(&self, agent: &AgentId, id: &str) {
        match self.store().complete_script_notification(agent, id).await {
            Ok(()) => {
                self.runtime()
                    .script_locks
                    .monitor_completions
                    .lock()
                    .expect("monitor completion retries")
                    .remove(&(agent.clone(), id.to_owned()));
                // The earlier idle event may have been deferred by this receipt.
                self.redeliver_completion_after_queue_mutation(agent).await;
            }
            Err(error) => {
                tracing::warn!(%error, monitor=id, "notification completion remains owned for retry");
            }
        }
    }

    fn script_monitor_export_blocked(&self, metadata: Option<&Value>) -> bool {
        let Some(md) = metadata.filter(|md| monitor_id(Some(md)).is_some()) else {
            return false;
        };
        md["workspaceId"]
            .as_str()
            .is_some_and(|workspace| self.feature_transfer_port().export_in_progress(workspace))
    }

    fn defer_script_monitor_for_export(
        &self,
        agent: &AgentId,
        content: &str,
        metadata: Option<&Value>,
    ) -> bool {
        if !self.script_monitor_export_blocked(metadata) {
            return false;
        }
        // The queued entry is what matters; its receipt is not needed here.
        let _receipt = self.feature_agent_wake().enqueue_automatic_message(
            self,
            agent,
            wake_id(metadata),
            content.to_owned(),
            metadata.cloned(),
        );
        self.wake_script_monitor_maintenance();
        true
    }
    fn wake_script_monitor_maintenance(&self) {
        self.runtime()
            .script_locks
            .monitor_maintenance_wake
            .notify_one();
    }

    async fn run_script_monitor_maintenance_pass(&self) -> bool {
        #[cfg(test)]
        self.runtime()
            .script_locks
            .monitor_maintenance_passes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);

        let completions = self
            .runtime()
            .script_locks
            .monitor_completions
            .lock()
            .expect("monitor completion retries")
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        let mut had_work = !completions.is_empty();
        for (agent, id) in completions {
            self.retry_script_monitor_completion(&agent, &id).await;
        }
        if !had_work {
            match self.store().script_monitor_maintenance_needed().await {
                Ok(false) => return false,
                Ok(true) => {
                    had_work = true;
                }
                Err(error) => {
                    if self.store().refused_by_own_fence(&error) {
                        tracing::debug!(%error, "script monitor maintenance probe refused by the fired tenant fence");
                        return false;
                    }
                    tracing::warn!(%error, "script monitor maintenance probe failed; will retry");
                    return true;
                }
            }
        }
        if let Err(error) = self.store().cleanup_completed_script_notifications().await {
            if self.store().refused_by_own_fence(&error) {
                // The fence fired during this tick; the next one stops.
                tracing::debug!(%error, "completed notification cleanup refused by the fired tenant fence");
                return false;
            }
            tracing::warn!(%error, "completed notification cleanup will retry");
            had_work = true;
        }
        if let Ok(rows) = self.store().pending_script_monitors().await {
            if !rows.is_empty() {
                had_work = true;
            }
            for (row, _) in rows {
                if row.state == "active" {
                    if let Err(error) = self
                        .script_manager()
                        .reconcile_monitor(&row.workspace_id, &row.monitor_id)
                        .await
                    {
                        if self.store().refused_by_own_fence(&error) {
                            tracing::debug!(%error, monitor=%row.monitor_id, "script monitor reconciliation refused by the fired tenant fence");
                        } else {
                            tracing::warn!(%error, monitor=%row.monitor_id, "script monitor reconciliation failed; will retry");
                        }
                    }
                } else {
                    self.dispatch_script_monitor(&row).await;
                }
            }
        }
        if let Ok(jobs) = self.store().script_notification_jobs().await {
            if !jobs.is_empty() {
                had_work = true;
            }
            for job in jobs {
                if let Err(error) = self.dispatch_script_notification(&job).await {
                    if self.store().refused_by_own_fence(&error) {
                        tracing::debug!(%error, wake=%job.wake_id, "script notification refused by the fired tenant fence");
                    } else {
                        tracing::warn!(%error, wake=%job.wake_id, "script notification remains pending");
                    }
                }
            }
        }
        if let (Some(drainer), Ok(owners)) = (
            self.feature_agent_wake().queue_drainer(self),
            self.store().script_notification_delivery_owners().await,
        ) {
            if !owners.is_empty() {
                had_work = true;
            }
            for (agent, ws) in owners {
                Arc::clone(&drainer).try_drain_queue(agent, ws).await;
            }
        }
        had_work
    }

    fn start_script_monitor_maintenance(&self) {
        if self
            .runtime()
            .script_locks
            .monitor_maintenance
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            self.wake_script_monitor_maintenance();
            return;
        }
        let services = self.clone();
        let wake = Arc::clone(&self.runtime().script_locks.monitor_maintenance_wake);
        #[cfg(test)]
        let (min_poll, max_poll) = self
            .runtime()
            .script_locks
            .monitor_maintenance_timing
            .lock()
            .expect("monitor maintenance timing")
            .unwrap_or((MONITOR_MAINTENANCE_MIN_POLL, MONITOR_MAINTENANCE_MAX_POLL));
        #[cfg(not(test))]
        let (min_poll, max_poll) = (MONITOR_MAINTENANCE_MIN_POLL, MONITOR_MAINTENANCE_MAX_POLL);
        intent_core::spawn_daemon(async move {
            let fence = services.store().tenant_fence();
            let fenced = async {
                match &fence {
                    Some(fence) => fence.fenced().await,
                    None => std::future::pending().await,
                }
            };
            tokio::pin!(fenced);
            let mut backoff = min_poll.saturating_mul(2).min(max_poll);
            loop {
                // Shutdown closes the settings task group before the store
                // closes; stop here so no tick writes to a closing store.
                if services.feature_settings_tasks().is_closed() {
                    break;
                }
                // Once this process's tenant fence fired, every write of
                // the tenant is refused: nothing is left to maintain here.
                if services
                    .store()
                    .tenant_fence()
                    .is_some_and(|fence| fence.is_fenced())
                {
                    break;
                }
                // Run immediately on tenant open / lease takeover and after
                // every wake or fallback expiry.
                let had_work = services.run_script_monitor_maintenance_pass().await;
                let sleep_for = if had_work {
                    backoff = min_poll;
                    min_poll
                } else {
                    let current = backoff;
                    backoff = backoff.saturating_mul(4).min(max_poll);
                    current
                };
                tokio::select! {
                    biased;
                    () = services.feature_settings_tasks().closed() => break,
                    () = &mut fenced => break,
                    () = wake.notified() => {
                        backoff = min_poll;
                    }
                    () = tokio::time::sleep(sleep_for) => {}
                }
            }
            services
                .runtime()
                .script_locks
                .monitor_maintenance
                .store(false, std::sync::atomic::Ordering::SeqCst);
        });
    }

    async fn active_script_monitors_for_agent(&self, agent: &AgentId) -> Vec<Value> {
        let mut rows: Vec<Value> = self
            .store()
            .script_monitor_waiting(None, Some(agent))
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|(_, row)| row)
            .collect();
        // A remote agent's watches are its machine runs' monitors.
        if let Some(runs) = self.script_manager().machine_runs() {
            rows.extend(
                runs.waiting(None)
                    .into_iter()
                    .filter(|(_, owner, _)| owner == agent)
                    .map(|(_, _, row)| row),
            );
        }
        rows
    }

    async fn annotate_waiting_on_script_monitors(&self, agent: &AgentId, data: &mut Value) {
        let rows = self.active_script_monitors_for_agent(agent).await;
        if !rows.is_empty() {
            data["waitingOnScriptMonitors"] = json!(rows);
        }
    }

    async fn dispatch_script_monitor(&self, row: &ScriptMonitor) {
        if let Err(error) = self.dispatch_script_monitor_inner(row).await {
            tracing::warn!(%error,monitor=%row.monitor_id,"script monitor wake remains pending");
        }
        self.redeliver_completion_after_queue_mutation(&row.agent_id)
            .await;
    }

    async fn dispatch_script_monitor_inner(&self, row: &ScriptMonitor) -> Result<()> {
        if let Some(job) = self
            .store()
            .script_notification_jobs()
            .await?
            .into_iter()
            .find(|job| job.wake_id == format!("script-monitor:{}", row.monitor_id))
        {
            self.dispatch_script_notification(&job).await?;
        }
        Ok(())
    }

    async fn dispatch_script_notification(
        &self,
        job: &intent_store::ScriptNotificationJob,
    ) -> Result<()> {
        let lane = self.runtime().script_locks.monitor_lane.lock().await;
        if job.metadata["workspaceId"]
            .as_str()
            .is_some_and(|workspace| self.feature_transfer_port().export_in_progress(workspace))
        {
            return Ok(());
        }
        let Some(id) =
            monitor_id(Some(&job.metadata)).or_else(|| job.wake_id.strip_prefix("script-monitor:"))
        else {
            return Ok(());
        };
        if !self.store().script_monitor_wake_pending(id).await? {
            return Ok(());
        }
        if !self
            .script_monitor_job_delivery_allowed(&job.agent_id, id, Some(&job.metadata))
            .await?
        {
            self.store().finish_script_monitor_wake(id, true).await?;
            return Ok(());
        }
        let agents = self.feature_agent_wake();
        let Some(drainer) = agents.queue_drainer(self) else {
            return Ok(());
        };
        // Machine-run shutdown wakes (intent-hq/intent#10943) carry
        // `remoteAgentId` and ride the same `deliver_wake_message` path as live
        // machine-run wakes so existing fences stay untouched; clear the
        // durable job once accepted by delivery.
        if job.metadata.get("remoteAgentId").is_some() {
            drop(lane);
            match agents
                .deliver_wake_message(
                    self,
                    &job.workspace_id,
                    &job.agent_id,
                    &job.body,
                    Some(&job.metadata),
                )
                .await
            {
                Ok(_) => {
                    self.store().finish_script_monitor_wake(id, true).await?;
                    self.redeliver_completion_after_queue_mutation(&job.agent_id)
                        .await;
                }
                Err(intent_core::Error::InvalidParams(_)) => {
                    self.store().finish_script_monitor_wake(id, true).await?;
                }
                Err(error) => return Err(error),
            }
            return Ok(());
        }
        let receipt = agents.enqueue_automatic_message(
            self,
            &job.agent_id,
            Some(job.wake_id.clone()),
            job.body.clone(),
            Some(job.metadata.clone()),
        )?;
        // This transaction, not the transcript or best-effort snapshot, transfers ownership.
        self.store().admit_script_notification(&receipt).await?;
        self.wake_script_monitor_maintenance();
        agents.publish_queue_updated(self, &job.agent_id).await;
        drop(lane);
        drainer
            .try_drain_queue(job.agent_id.clone(), job.workspace_id.clone())
            .await;
        Ok(())
    }

    async fn admit_script_monitor_turn(
        &self,
        agent: &AgentId,
        metadata: Option<&Value>,
    ) -> Result<bool> {
        if monitor_id(metadata).is_none() {
            return Ok(true);
        }
        let _lane = self.runtime().script_locks.monitor_lane.lock().await;
        if !self
            .script_monitor_delivery_allowed(agent, metadata)
            .await?
        {
            return Ok(false);
        }
        let accepted = self
            .store()
            .accept_script_notification(agent, monitor_id(metadata).expect("monitor checked"))
            .await?;
        if accepted {
            self.wake_script_monitor_maintenance();
        }
        Ok(accepted)
    }

    async fn script_monitor_delivery_allowed(
        &self,
        agent: &AgentId,
        metadata: Option<&Value>,
    ) -> Result<bool> {
        let Some(id) = monitor_id(metadata) else {
            return Ok(true);
        };
        self.script_monitor_job_delivery_allowed(agent, id, metadata)
            .await
    }

    async fn script_monitor_job_delivery_allowed(
        &self,
        agent: &AgentId,
        id: &str,
        metadata: Option<&Value>,
    ) -> Result<bool> {
        if self
            .runtime()
            .script_locks
            .monitor_completions
            .lock()
            .expect("monitor completion retries")
            .contains(&(agent.clone(), id.to_owned()))
        {
            return Ok(false);
        }
        let owner = match self.store().get_agent_session_summary(agent).await {
            Ok(owner) => owner,
            Err(intent_core::Error::NotFound(_)) => return Ok(false),
            Err(error) => return Err(error),
        };
        if metadata.and_then(|md| md["workspaceId"].as_str()) != Some(owner.workspace_id.as_str())
            || metadata
                .and_then(|md| md["agentId"].as_str())
                .is_some_and(|id| id != agent.as_str())
            || self
                .store()
                .get_agent_session_retired_at(agent)
                .await?
                .is_some()
            || (!owner.workspace_id.is_chief()
                && match self.store().get_workspace(&owner.workspace_id).await {
                    Ok(workspace) => workspace.archived,
                    Err(intent_core::Error::NotFound(_)) => true,
                    Err(error) => return Err(error),
                })
        {
            return Ok(false);
        }
        self.store()
            .script_monitor_wake_allowed_for_agent(id, agent, &owner.workspace_id)
            .await
    }

    async fn cancel_script_monitors(
        &self,
        ws: &WorkspaceId,
        agent: Option<&AgentId>,
        reason: &str,
    ) -> Result<()> {
        for agent in self
            .cancel_script_monitors_deferring_redelivery(ws, agent, reason)
            .await?
        {
            self.redeliver_completion_after_queue_mutation(&agent).await;
        }
        Ok(())
    }

    async fn cancel_script_monitors_deferring_redelivery(
        &self,
        ws: &WorkspaceId,
        agent: Option<&AgentId>,
        reason: &str,
    ) -> Result<Vec<AgentId>> {
        let mut owners = self
            .script_manager()
            .cleanup_monitors(ws, agent, reason)
            .await?;
        // A machine-run wake has no notification row, so `cleanup_monitors`
        // does not see its owner: drop its persisted copy here too.
        let mut machine_owners = Vec::new();
        {
            let mut queues = self.feature_agent_queues().lock().expect("queue registry");
            for (id, queue) in queues.iter_mut() {
                if agent.is_some_and(|a| a != id) {
                    continue;
                }
                let mut machine = false;
                queue.retain(|entry| {
                    entry.message_metadata.as_ref().is_none_or(|md| {
                        let keep = md["type"] != "script_monitor_wake"
                            || md["workspaceId"].as_str() != Some(ws.as_str());
                        machine |= !keep && md.get("remoteAgentId").is_some();
                        keep
                    })
                });
                if machine {
                    machine_owners.push(id.clone());
                }
            }
        }
        for id in machine_owners {
            self.store()
                .suppress_script_notifications(ws, Some(&id))
                .await?;
            if !owners.contains(&id) {
                owners.push(id);
            }
        }
        Ok(owners)
    }
}
