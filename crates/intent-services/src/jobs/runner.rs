//! The runner's loop; see the [module docs](super).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use intent_core::caller::{with_caller, Caller};
use intent_core::Error;
use intent_store::{DueJob, JobResult, LeaseKeeper, Store, JOB_DELAY_MAX};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;

use super::{job_retry_after, JobContext, JobHandler, JobLimits, JobNext, JobSpec};
use crate::Services;

/// Why the runner stops before its next pass, or how long it sleeps.
enum Pass {
    /// Sleep this long.
    Sleep(Duration),
    /// The tenant is not open: take nothing until it is.
    NotOpen,
    /// This process no longer owns the tenant: stop.
    NotOwner,
}

/// What a store error means for the runner.
fn classify(error: &Error) -> Option<Pass> {
    match error {
        Error::TenantClosed(_) => Some(Pass::NotOpen),
        Error::NotOwner(_) => Some(Pass::NotOwner),
        _ => None,
    }
}

/// A store error the runner expects while the tenant stops or moves: not
/// worth a warning.
fn expected(error: &Error) -> bool {
    matches!(
        error,
        Error::TenantClosed(_) | Error::NotOwner(_) | Error::LeaseLost(_)
    )
}

struct Kind {
    handler: Arc<dyn JobHandler>,
    spec: JobSpec,
    seeded: bool,
}

pub(super) struct JobRunner {
    services: Services,
    store: Store,
    kinds: HashMap<String, Kind>,
    limits: JobLimits,
    slots: Arc<Semaphore>,
    running: JoinSet<()>,
    stop: watch::Sender<bool>,
    /// Whether the last pass found the tenant not open (logged once).
    closed: bool,
}

impl JobRunner {
    pub(super) fn new(
        services: Services,
        handlers: Vec<Arc<dyn JobHandler>>,
        limits: JobLimits,
    ) -> Self {
        let limits = JobLimits {
            tenant_cap: limits.tenant_cap.max(1),
            poll_max: limits.poll_max.max(limits.poll_min),
            ..limits
        };
        let mut kinds = HashMap::new();
        for handler in handlers {
            let spec = handler.spec();
            if kinds.contains_key(&spec.kind) {
                tracing::warn!(
                    kind = spec.kind,
                    "a second handler of a job kind is ignored"
                );
                continue;
            }
            kinds.insert(
                spec.kind.clone(),
                Kind {
                    handler,
                    spec,
                    seeded: false,
                },
            );
        }
        let slots = usize::try_from(limits.tenant_cap).unwrap_or(usize::MAX);
        Self {
            store: services.store().clone(),
            services,
            kinds,
            limits,
            slots: Arc::new(Semaphore::new(slots)),
            // request-scope: allow — the runner is owner work started by spawn_daemon (which records the tripwire); its runs bind Caller::Daemon
            running: JoinSet::new(),
            stop: watch::channel(false).0,
            closed: false,
        }
    }

    pub(super) async fn run(mut self) {
        let fence = self.store.tenant_fence();
        let fenced = async {
            match &fence {
                Some(fence) => fence.fenced().await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(fenced);
        let services = self.services.clone();
        let mut sleep = Duration::ZERO;
        loop {
            tokio::select! {
                biased;
                () = services.settings_tasks.closed() => break,
                () = &mut fenced => {
                    tracing::info!("job runner: the tenant's fence fired; stopping");
                    break;
                }
                Some(ended) = self.running.join_next() => {
                    if let Err(e) = ended {
                        if e.is_panic() {
                            tracing::error!(error = %e, "job runner: a job run panicked; its lease lapses");
                        }
                    }
                }
                () = tokio::time::sleep(sleep) => {}
            }
            sleep = match self.pass().await {
                Pass::Sleep(sleep) => sleep,
                Pass::NotOpen => self.limits.poll_max,
                Pass::NotOwner => {
                    tracing::info!("job runner: this process no longer owns the tenant; stopping");
                    break;
                }
            };
        }
        self.shut_down().await;
    }

    /// The drain: tell the runs to stop and release their leases, then
    /// drop whatever is left after the grace.
    async fn shut_down(mut self) {
        self.stop.send_replace(true);
        let drained = tokio::time::timeout(self.limits.stop_grace, async {
            while self.running.join_next().await.is_some() {}
        })
        .await;
        if drained.is_err() {
            tracing::warn!(
                running = self.running.len(),
                "job runner: runs did not stop within the grace; dropping them (their leases lapse)"
            );
            self.running.abort_all();
        }
    }

    async fn pass(&mut self) -> Pass {
        match self.pass_inner().await {
            Pass::NotOpen => {
                if !self.closed {
                    self.closed = true;
                    tracing::info!("job runner: the tenant is not open; taking no job until it is");
                }
                Pass::NotOpen
            }
            other => {
                if self.closed && matches!(other, Pass::Sleep(_)) {
                    self.closed = false;
                    tracing::info!("job runner: the tenant is open again");
                }
                other
            }
        }
    }

    async fn pass_inner(&mut self) -> Pass {
        if let Some(stop) = self.seed().await {
            return stop;
        }
        let limit = self.limits.tenant_cap.saturating_mul(4);
        let due = match self.store.due_jobs(limit).await {
            Ok(due) => due,
            Err(e) => {
                tracing::warn!(error = %e, "job runner: reading the due jobs failed");
                return Pass::Sleep(self.limits.poll_max);
            }
        };
        for job in due {
            if !self.kinds.get(&job.kind).is_some_and(|k| k.seeded) {
                continue;
            }
            let Ok(slot) = Arc::clone(&self.slots).try_acquire_owned() else {
                break;
            };
            if let Some(stop) = self.take(&job, slot).await {
                return stop;
            }
        }
        match self.store.next_job_due_in().await {
            // Something is due that this pass could not take (held by
            // another runner, no free slot, no handler): look again later;
            // a run that ends here wakes the runner sooner.
            Ok(Some(due_in)) if due_in.is_zero() => Pass::Sleep(self.limits.poll_max),
            Ok(Some(due_in)) => {
                Pass::Sleep(due_in.clamp(self.limits.poll_min, self.limits.poll_max))
            }
            Ok(None) => Pass::Sleep(self.limits.poll_max),
            Err(e) => {
                tracing::warn!(error = %e, "job runner: reading the next due time failed");
                Pass::Sleep(self.limits.poll_max)
            }
        }
    }

    /// Seeds every job not seeded yet. A refused seed (a job that changed
    /// shape) drops its kind and the runner runs the others.
    async fn seed(&mut self) -> Option<Pass> {
        let mut refused = Vec::new();
        for (name, kind) in &mut self.kinds {
            if kind.seeded {
                continue;
            }
            match self.store.ensure_job(&kind.spec.seed()).await {
                Ok(()) => kind.seeded = true,
                Err(e) => {
                    if let Some(stop) = classify(&e) {
                        return Some(stop);
                    }
                    if matches!(e, Error::InvalidParams(_)) {
                        tracing::warn!(kind = name, error = %e, "job runner: the job's seed was refused; its kind does not run");
                        refused.push(name.clone());
                    } else {
                        tracing::warn!(kind = name, error = %e, "job runner: seeding the job failed; retrying next pass");
                    }
                }
            }
        }
        for name in refused {
            self.kinds.remove(&name);
        }
        None
    }

    /// Takes the due `job`: its lease, then its start, then a run on its
    /// own task holding `slot`.
    async fn take(&mut self, job: &DueJob, slot: OwnedSemaphorePermit) -> Option<Pass> {
        let kind = self.kinds.get(&job.kind)?;
        let spec = kind.spec.clone();
        let handler = Arc::clone(&kind.handler);
        let lease = match self
            .store
            .acquire_job_lease(&job.kind, &job.key, spec.lease_ttl, self.limits.tenant_cap)
            .await
        {
            Ok(Some(lease)) => lease,
            Ok(None) => return None,
            Err(e) => {
                if let Some(stop) = classify(&e) {
                    return Some(stop);
                }
                tracing::warn!(kind = job.kind, key = job.key, error = %e, "job runner: acquiring the job lease failed");
                return None;
            }
        };
        let keeper = LeaseKeeper::keep(self.store.clone(), lease);
        let retry_after = job_retry_after(job.attempt.saturating_add(1), spec.period);
        let started = {
            let held = keeper.lease().await;
            match held.as_ref() {
                Some(lease) => self.store.start_job(lease, retry_after).await,
                None => Ok(None),
            }
        };
        let run = match started {
            Ok(Some(run)) => run,
            Ok(None) => {
                keeper.release(&self.store).await;
                return None;
            }
            Err(e) => {
                keeper.release(&self.store).await;
                if let Some(stop) = classify(&e) {
                    return Some(stop);
                }
                if !expected(&e) {
                    tracing::warn!(kind = job.kind, key = job.key, error = %e, "job runner: starting the job failed");
                }
                return None;
            }
        };
        if run.period.is_none() && run.attempt > spec.max_attempts {
            let gave_up = JobResult::Dead {
                error: format!(
                    "gave up: {} attempts failed or never finished",
                    run.attempt - 1
                ),
            };
            finish(&self.store, &keeper, &run.kind, gave_up).await;
            keeper.release(&self.store).await;
            return None;
        }
        let ctx = JobContext {
            services: self.services.clone(),
            fence: keeper.fence(),
            run,
        };
        let stop = self.stop.subscribe();
        self.running.spawn(with_caller(
            Caller::Daemon,
            run_one(self.store.clone(), handler, spec, keeper, ctx, stop, slot),
        ));
        None
    }
}

/// One run: the handler under the lease's write guard, until it ends, the
/// lease is lost or the runner stops; then its result and the release.
async fn run_one(
    store: Store,
    handler: Arc<dyn JobHandler>,
    spec: JobSpec,
    keeper: LeaseKeeper,
    ctx: JobContext,
    mut stop: watch::Receiver<bool>,
    _slot: OwnedSemaphorePermit,
) {
    let run = ctx.run().clone();
    let ran = tokio::select! {
        biased;
        _ = stop.wait_for(|stop| *stop) => None,
        () = keeper.fired() => {
            tracing::info!(kind = run.kind, key = run.key, "job runner: the job lease was lost; the run records nothing");
            return;
        }
        ran = keeper.guard_writes(handler.run(ctx)) => Some(ran),
    };
    let Some(ran) = ran else {
        keeper.release(&store).await;
        return;
    };
    let result = match ran {
        Ok(next) => JobResult::Done {
            next: match next {
                JobNext::Period => None,
                JobNext::After(after) => Some(after.min(JOB_DELAY_MAX)),
            },
        },
        Err(e) => {
            if expected(&e) {
                tracing::info!(kind = run.kind, key = run.key, attempt = run.attempt, error = %e, "job run stopped");
            } else {
                tracing::warn!(kind = run.kind, key = run.key, attempt = run.attempt, error = %e, "job run failed");
            }
            let error = e.to_string();
            if run.period.is_none() && run.attempt >= spec.max_attempts {
                JobResult::Dead { error }
            } else {
                JobResult::Failed {
                    error,
                    retry_after: job_retry_after(run.attempt, run.period),
                }
            }
        }
    };
    finish(&store, &keeper, &run.kind, result).await;
    keeper.release(&store).await;
}

async fn finish(store: &Store, keeper: &LeaseKeeper, kind: &str, result: JobResult) {
    let finished = {
        let held = keeper.lease().await;
        match held.as_ref() {
            Some(lease) => store.finish_job(lease, result).await,
            None => return,
        }
    };
    match finished {
        Ok(()) => {}
        Err(e) if expected(&e) => {
            tracing::info!(kind, error = %e, "job runner: the run's result was not recorded");
        }
        Err(e) => tracing::warn!(kind, error = %e, "job runner: recording the run's result failed"),
    }
}
