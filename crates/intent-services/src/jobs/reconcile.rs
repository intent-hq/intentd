//! `jobs.reconcile-keyed`: repairs the rows of every keyed job kind
//! ([`intent_store::KEYED_KINDS`]) against their resources, hourly and at
//! once when a runner first seeds it. A resource's own write keeps its row;
//! this repairs what drifted anyway (an upgrade that adds a keyed kind, a
//! crash, a missed path), so a kind with no rows yet gets them on the first
//! pass.

use std::time::Duration;

use intent_store::KeyedKind;

use super::{JobClass, JobContext, JobFuture, JobHandler, JobNext, JobSpec};

/// The job's kind.
pub const RECONCILE_KEYED_JOB: &str = "jobs.reconcile-keyed";

/// The default period.
pub const RECONCILE_KEYED_PERIOD: Duration = Duration::from_secs(3600);

/// Reconciles `kinds` (every [`intent_store::KEYED_KINDS`] by default).
pub struct ReconcileKeyedJobsJob {
    period: Duration,
    kinds: &'static [KeyedKind],
}

impl ReconcileKeyedJobsJob {
    #[must_use]
    pub fn new(period: Duration) -> Self {
        Self::with_kinds(period, intent_store::KEYED_KINDS)
    }

    /// Reconciles `kinds` instead of every keyed kind (tests).
    #[must_use]
    pub fn with_kinds(period: Duration, kinds: &'static [KeyedKind]) -> Self {
        Self { period, kinds }
    }
}

impl JobHandler for ReconcileKeyedJobsJob {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(RECONCILE_KEYED_JOB, self.period).with_class(JobClass::Upkeep)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let kinds = self.kinds;
        Box::pin(async move {
            let store = ctx.services().store();
            for kind in kinds {
                let changed = store.reconcile_keyed_jobs(kind).await?;
                if changed.inserted > 0 || changed.deleted > 0 {
                    tracing::info!(
                        kind = kind.kind,
                        inserted = changed.inserted,
                        deleted = changed.deleted,
                        "reconciled keyed job rows"
                    );
                }
            }
            Ok(JobNext::Period)
        })
    }
}
