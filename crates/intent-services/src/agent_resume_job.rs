//! Interrupted-agent startup resume job (`agent.resume`, slice 4e).
//!
//! At startup (or tenant claim/takeover), `intent_app::tenant::seed_startup_jobs`
//! seeds one one-shot keyed `agent.resume` job row per pending
//! `interrupted_agent` row (excluding `node_restart` rows, which wait for their
//! execution node to reconnect) when resume-on-start is enabled, and clears any
//! leftover `agent.resume` rows when disabled.
//!
//! - **Placement (`JobPlacement::RuntimeHost`):** Only a process that can host
//!   agent runtimes registers `agent.resume`; replicas and non-host runners
//!   never run it.
//! - **Reservation from job rows:** `agent.listInterrupted` hides any pending
//!   agent whose `agent.resume` row exists (`Store::job_rows_exist`), working
//!   across processes without in-memory reservation maps.
//! - **Order after completion recovery:** A run returns `JobNext::After(1 s)`
//!   while any `completion.child` or `completion.group` row with
//!   `origin = "recovery"` is still scheduled (or while the test completion
//!   gate is held).
//! - **Drain safety:** The claimed resume runs inside
//!   `settings_tasks.spawn_draining` so a shutdown never cancels an admitted
//!   resume or strands its durable claim (the tenant lease + atomic
//!   `set_interrupted_resolution` CAS protect the claim and rollback even if
//!   the job runner releases its job lease on graceful shutdown).
//! - **Failure handling:** A normal resume failure or unattended hold deletes
//!   the `agent.resume` row *before* emitting `agent:updated`
//!   (`startupRecoveryFailed: true`) so clients immediately see the agent in
//!   `agent.listInterrupted`, and returns `JobNext::Period` (one-shot done; no
//!   automatic retry). A lease/ownership loss (`LeaseLost` / `TenantClosed` /
//!   `NotOwner` / fired fence) or graceful shutdown returns `Err` without
//!   deleting the row or emitting `startupRecoveryFailed`, leaving the row for
//!   the new owner to take over and resume exactly once.

use std::time::Duration;

use intent_core::events::AGENT_UPDATED;
use intent_core::{AgentId, Error, Result};
use intent_store::LeaseFence;
use serde_json::json;

use crate::jobs::{JobClass, JobContext, JobFuture, JobHandler, JobNext, JobPlacement, JobSpec};
use crate::Services;

/// Keyed job kind for interrupted-agent startup resumes (key: agent id).
pub const AGENT_RESUME_JOB: &str = intent_store::AGENT_RESUME_JOB_KIND;

/// Delay when deferring `agent.resume` behind pending startup completion
/// recovery rows (design a591ceb3 section 7).
pub const AGENT_RESUME_DEFER_DELAY: Duration = Duration::from_secs(1);

/// Retry base for `agent.resume` when a transient lease/store error occurs
/// (design a591ceb3 section 4.3).
pub const AGENT_RESUME_RETRY_BASE: Duration = Duration::from_secs(1);

/// Poll interval while the e2e `INTENTD_TEST_STARTUP_RESUME_GATE` test seam is
/// held; short enough that shutdown finishes immediately without waiting on
/// the gate.
const TEST_GATE_DEFER_DELAY: Duration = Duration::from_millis(50);

/// Keyed `JobPlacement::RuntimeHost` handler for [`AGENT_RESUME_JOB`].
pub struct AgentResumeJob;

/// Outcome of one admitted `agent.resume` attempt inside `spawn_draining`.
pub(crate) enum AgentResumeOutcome {
    Resumed,
    FailedLeavePending,
}

impl JobHandler for AgentResumeJob {
    fn spec(&self) -> JobSpec {
        JobSpec::keyed(AGENT_RESUME_JOB, JobClass::Agent)
            .with_placement(JobPlacement::RuntimeHost)
            .with_retry_base(AGENT_RESUME_RETRY_BASE)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        Box::pin(async move {
            #[cfg(any(test, feature = "test-hooks"))]
            if std::env::var_os("INTENTD_TEST_AGENT_RESUME_JOB_PARK").is_some() {
                tracing::info!(
                    kind = ctx.run().kind,
                    key = ctx.run().key,
                    "agent.resume job parked for test"
                );
                std::future::pending::<()>().await;
            }
            ctx.services().run_agent_resume_job(&ctx).await
        })
    }
}

impl Services {
    /// E2E test seam: hold startup completion recovery behind
    /// `INTENTD_TEST_STARTUP_COMPLETION_GATE` so `agent.resume` jobs defer
    /// until `seed_startup_completion_jobs` runs.
    pub fn hold_startup_completion_gate(&self) {
        self.startup_completion_gate_held
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Release the e2e startup completion gate and wake the job runner.
    pub fn release_startup_completion_gate(&self) {
        if self
            .startup_completion_gate_held
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            self.job_wake.notify_one();
        }
    }

    pub(crate) fn is_startup_completion_gate_held(&self) -> bool {
        self.startup_completion_gate_held
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// E2E test seam: hold `agent.resume` execution behind
    /// `INTENTD_TEST_STARTUP_RESUME_GATE` while keeping seeded rows in the
    /// store so `agent.listInterrupted` hides candidates.
    pub fn hold_startup_resume_gate(&self) {
        self.startup_resume_gate_held
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Release the e2e startup resume gate and wake the job runner.
    pub fn release_startup_resume_gate(&self) {
        if self
            .startup_resume_gate_held
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            self.job_wake.notify_one();
        }
    }

    pub(crate) fn is_startup_resume_gate_held(&self) -> bool {
        self.startup_resume_gate_held
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Seed one-shot `agent.resume` job rows for every pending
    /// `interrupted_agent` row eligible for startup resume (excluding
    /// `node_restart` rows, which wait for their execution node to reconnect).
    ///
    /// Refused on a replica ([`Self::refuse_owner_start`]).
    ///
    /// # Errors
    /// Returns a store error if listing interrupted agents or ensuring a job
    /// row fails.
    pub async fn seed_startup_agent_resume_jobs(&self) -> Result<usize> {
        if self.refuse_owner_start("seed_startup_agent_resume_jobs") {
            return Ok(0);
        }
        let ids: Vec<AgentId> = self
            .store
            .list_interrupted_agents()
            .await?
            .into_iter()
            .filter(|row| {
                row.reason.as_deref() != Some(crate::agent_session::NODE_RESTART_INTERRUPTED_REASON)
            })
            .map(|row| row.agent_id)
            .collect();
        let mut seeded = 0usize;
        for agent_id in ids {
            self.store
                .ensure_keyed_job(AGENT_RESUME_JOB, &agent_id.0, Duration::ZERO, None, None)
                .await?;
            seeded += 1;
        }
        if seeded > 0 {
            self.job_wake.notify_one();
        }
        Ok(seeded)
    }

    /// Delete any leftover `agent.resume` job rows (used at startup when
    /// resume-on-start is disabled so manual recovery exposes pending rows and
    /// the runner does not resume them).
    ///
    /// Refused on a replica ([`Self::refuse_owner_start`]).
    ///
    /// # Errors
    /// Returns a store error if the delete fails.
    pub async fn clear_startup_agent_resume_jobs(&self) -> Result<u64> {
        if self.refuse_owner_start("clear_startup_agent_resume_jobs") {
            return Ok(0);
        }
        self.store.delete_keyed_jobs_by_kind(AGENT_RESUME_JOB).await
    }

    /// Execute one `agent.resume` job run for `ctx.key()`.
    pub(crate) async fn run_agent_resume_job(&self, ctx: &JobContext) -> Result<JobNext> {
        let fence = ctx.fence().clone();
        if fence.is_fired() {
            return Err(Error::LeaseLost(
                "agent.resume job lease lost before start".into(),
            ));
        }
        if self.is_startup_resume_gate_held() {
            return Ok(JobNext::After(TEST_GATE_DEFER_DELAY));
        }
        if self.has_pending_startup_completion_jobs().await {
            return Ok(JobNext::After(AGENT_RESUME_DEFER_DELAY));
        }
        if fence.is_fired() {
            return Err(Error::LeaseLost(
                "agent.resume job lease lost before admission".into(),
            ));
        }
        let agent_id = AgentId::from(ctx.run().key.clone());
        match self.store.get_interrupted_agent(&agent_id).await {
            Ok(None) => {
                self.feature_remote_launch_port()
                    .clear_pending_startup_resume(self, &agent_id);
                return Ok(JobNext::Period);
            }
            Err(e)
                if matches!(
                    e,
                    Error::LeaseLost(_) | Error::TenantClosed(_) | Error::NotOwner(_)
                ) =>
            {
                return Err(e);
            }
            Ok(Some(_)) | Err(_) => {}
        }
        if matches!(
            self.feature_remote_launch_port()
                .remote_resume_readiness(self, &agent_id)
                .await,
            crate::feature_ports::RemoteResumeReadiness::WaitingForReconnect
        ) {
            return Ok(JobNext::After(AGENT_RESUME_DEFER_DELAY));
        }
        let this = self.clone();
        // Run the claimed resume inside `settings_tasks.spawn_draining` so a
        // stop never cancels an admitted resume (its durable claim and rollback
        // stay protected by the tenant lease and atomic `set_interrupted_resolution`
        // CAS even if the job runner releases its job lease during graceful
        // shutdown). Only the `delete_keyed_job` write on normal failure
        // inherits the job-lease write guard.
        let Some(handle) = self.settings_tasks.spawn_draining(async move {
            this.execute_agent_resume_candidate(&agent_id, &fence).await
        }) else {
            // Shutdown already closed admission; keep the row scheduled for
            // the next owner.
            return Ok(JobNext::After(AGENT_RESUME_DEFER_DELAY));
        };
        let outcome = handle
            .await
            .map_err(|e| Error::Internal(format!("agent.resume task failed to join: {e}")))??;
        let finished_agent_id = AgentId::from(ctx.run().key.clone());
        self.feature_remote_launch_port()
            .clear_pending_startup_resume(self, &finished_agent_id);
        if let AgentResumeOutcome::FailedLeavePending = outcome {
            // Delete the `agent.resume` row under the active job-lease write
            // guard BEFORE publishing `startupRecoveryFailed: true` so any
            // client immediately calling `agent.listInterrupted` sees the
            // pending row, while a fenced holder cannot delete the row or
            // publish a spurious failure event.
            match self
                .store
                .delete_keyed_job(AGENT_RESUME_JOB, ctx.run().key.as_str())
                .await
            {
                Ok(_) => {}
                Err(e)
                    if matches!(
                        e,
                        Error::LeaseLost(_) | Error::TenantClosed(_) | Error::NotOwner(_)
                    ) =>
                {
                    return Err(e);
                }
                Err(e) => {
                    tracing::warn!(
                        agent_id = %ctx.run().key,
                        error = %e,
                        "startup recovery failed to delete agent.resume row before notify"
                    );
                }
            }
            let agent_id = AgentId::from(ctx.run().key.clone());
            // Use the durable pending row's workspace, never a caller-supplied
            // envelope. A concurrent manual winner may already have removed it.
            match self.store.get_interrupted_agent(&agent_id).await {
                Ok(Some(pending)) => {
                    self.publish_agent_mutation_event(
                        &pending.workspace_id,
                        &agent_id,
                        AGENT_UPDATED,
                        json!({"agentId": agent_id, "startupRecoveryFailed": true}),
                    )
                    .await;
                }
                Ok(None) => {}
                Err(lookup_err) => {
                    tracing::warn!(
                        %agent_id,
                        error = %lookup_err,
                        "startup recovery failure notification lookup failed"
                    );
                }
            }
        }
        Ok(JobNext::Period)
    }

    /// Resume one `agent.resume` candidate, distinguishing normal failures
    /// (left pending for manual recovery) from lease/ownership loss or
    /// graceful shutdown (row kept for takeover).
    pub(crate) async fn execute_agent_resume_candidate(
        &self,
        agent_id: &AgentId,
        fence: &LeaseFence,
    ) -> Result<AgentResumeOutcome> {
        let result = match self.unattended_resume_hold(agent_id).await {
            Some(reason) => Err(Error::InvalidParams(format!(
                "left pending for manual resume: {reason}"
            ))),
            None => self.resume_interrupted_agent(agent_id).await,
        };
        match result {
            Ok(()) => {
                tracing::info!(%agent_id, "resume-on-start: resumed agent");
                Ok(AgentResumeOutcome::Resumed)
            }
            Err(error)
                if matches!(
                    error,
                    Error::LeaseLost(_) | Error::TenantClosed(_) | Error::NotOwner(_)
                ) || fence.is_fired()
                    || self.is_settings_shutting_down() =>
            {
                tracing::info!(
                    %agent_id,
                    %error,
                    "resume-on-start: lease lost or shutting down during resume; leaving row for takeover"
                );
                Err(error)
            }
            Err(error) => {
                tracing::warn!(%agent_id, %error, "resume-on-start: failed to resume agent");
                Ok(AgentResumeOutcome::FailedLeavePending)
            }
        }
    }

    /// Test helper: attach a pause point inside `resume_interrupted_agent`
    /// right after `set_interrupted_resolution("resumed")` commits and before
    /// continuation delivery.
    #[cfg(any(test, feature = "test-hooks"))]
    #[must_use]
    pub fn with_interrupted_resume_park_for_test(
        mut self,
        park: std::sync::Arc<crate::CompletionClassifyPark>,
    ) -> Self {
        self.interrupted_resume_park = Some(park);
        self
    }

    /// Test helper: spawn a fast in-process job runner wired with
    /// [`AgentResumeJob`] for unit and integration tests.
    #[cfg(any(test, feature = "test-hooks"))]
    #[must_use]
    pub fn spawn_agent_resume_job_runner_for_test(&self) -> Option<tokio::task::JoinHandle<()>> {
        let limits = crate::jobs::JobLimits {
            poll_min: Duration::from_millis(20),
            poll_max: Duration::from_millis(200),
            ..crate::jobs::JobLimits::default()
        };
        self.spawn_job_runner(vec![std::sync::Arc::new(AgentResumeJob)], limits)
    }
}

#[cfg(test)]
mod tests;
