//! Background hooks as jobs of the tenant's job runner
//! ([`intent_services::jobs`]), so a hook runs on whichever process holds the
//! tenant and resumes after a restart or a takeover with no rehydrate step:
//!
//! - [`HookRunJob`]: the keyed kind `hook` (class hook, key the hook id), one
//!   row per active hook, which the hook's own writes create and delete
//!   (`intent_store`'s `hook_job_repo`). A run re-reads the hook, executes
//!   it once and makes the row due at its next fire, capped at `expiresAt`
//!   ([`HookServicesExt::run_hook_job`](crate::hook_manager::HookServicesExt::run_hook_job)).
//!   `jobs.reconcile-keyed` repairs the rows (hooks from before this job, or
//!   imported).
//! - [`HookWakeOutboxJob`]: `hook.wake-outbox` (upkeep, first at once, then
//!   every few minutes) redelivers owner wakes left in hooks' outboxes by a
//!   crash between a hook's state write and its delivery. Each wake has a
//!   deterministic id, so one that was delivered after all is not doubled.

use std::sync::Arc;
use std::time::Duration;

use intent_core::HookId;
use intent_services::jobs::{JobClass, JobContext, JobFuture, JobHandler, JobNext, JobSpec};
use intent_store::HOOK_JOB_KIND;
use time::OffsetDateTime;

use crate::hook_manager::HookServicesExt as _;

/// A hook run's job lease TTL: past the 60 s script budget plus its store
/// steps, and renewed by the runner's keeper, so a long run keeps its lease.
pub const HOOK_JOB_LEASE_TTL: Duration = Duration::from_secs(90);

/// The outbox job's kind.
pub const HOOK_WAKE_OUTBOX_JOB: &str = "hook.wake-outbox";

/// The outbox job's period.
pub const HOOK_WAKE_OUTBOX_PERIOD: Duration = Duration::from_secs(300);

/// A wake younger than this may still be in its own run's delivery, so the
/// outbox job leaves it for a later pass (unless it predates this process).
pub const HOOK_WAKE_REDELIVERY_AGE: Duration = Duration::from_secs(60);

/// The background hook jobs: [`HookRunJob`] and [`HookWakeOutboxJob`].
#[must_use]
pub fn hook_job_handlers() -> Vec<Arc<dyn JobHandler>> {
    vec![
        Arc::new(HookRunJob),
        Arc::new(HookWakeOutboxJob::new(HOOK_WAKE_OUTBOX_PERIOD)),
    ]
}

/// One run of a background hook (the keyed kind `hook`).
pub struct HookRunJob;

impl JobHandler for HookRunJob {
    fn spec(&self) -> JobSpec {
        JobSpec::keyed(HOOK_JOB_KIND, JobClass::Hook).with_lease_ttl(HOOK_JOB_LEASE_TTL)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let services = ctx.services().clone();
        let hook_id = HookId(ctx.run().key.clone());
        Box::pin(async move { services.run_hook_job(&hook_id).await })
    }
}

/// Redelivers the wakes left in hooks' outboxes (`hook.wake-outbox`).
pub struct HookWakeOutboxJob {
    period: Duration,
    /// When this handler was built (this process's runner start): a wake
    /// written before it was not this process's delivery in flight.
    started: OffsetDateTime,
}

impl HookWakeOutboxJob {
    #[must_use]
    pub fn new(period: Duration) -> Self {
        Self {
            period,
            started: OffsetDateTime::now_utc(),
        }
    }
}

impl JobHandler for HookWakeOutboxJob {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(HOOK_WAKE_OUTBOX_JOB, self.period).with_class(JobClass::Upkeep)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let services = ctx.services().clone();
        let started = self.started;
        Box::pin(async move {
            let settled = OffsetDateTime::now_utc() - HOOK_WAKE_REDELIVERY_AGE;
            let written_before = settled.max(started);
            let delivered = services.redeliver_hook_wakes(written_before).await?;
            if delivered > 0 {
                tracing::info!(delivered, "redelivered hook wakes from the outbox");
            }
            Ok(JobNext::Period)
        })
    }
}
