//! The runner's loop; see the [module docs](super).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use intent_core::Error;
use intent_store::{DueJob, JobResult, LeaseKeeper, Store, JOB_DELAY_MAX};
use tokio::sync::{oneshot, watch, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;

use super::{job_retry_after, JobContext, JobHandler, JobLimits, JobNext, JobSpec};
use crate::Services;

/// What a pass found.
enum Pass {
    /// Sleep this long before the next pass.
    Sleep(Duration),
    /// The tenant is not open: take nothing until it is.
    NotOpen,
    /// This process no longer owns the tenant: stop.
    NotOwner,
    /// The drain began: stop.
    Draining,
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
    /// Whether the handler was asked [`JobHandler::wanted`] (once per
    /// runner).
    asked: bool,
    seeded: bool,
}

/// The runs this runner started (on the settings task group, so the drain
/// waits for them); dropping the runner aborts them.
#[derive(Default)]
struct Runs(Vec<JoinHandle<()>>);

impl Drop for Runs {
    fn drop(&mut self) {
        for run in &self.0 {
            run.abort();
        }
    }
}

/// Wakes the runner when a run ends, however it ends (a panic or an abort
/// included), so its slot is used again at once.
struct Ended(Arc<Notify>);

impl Drop for Ended {
    fn drop(&mut self) {
        if std::thread::panicking() {
            tracing::error!("job runner: a job run panicked; its lease lapses");
        }
        self.0.notify_one();
    }
}

pub(super) struct JobRunner {
    services: Services,
    store: Store,
    kinds: HashMap<String, Kind>,
    limits: JobLimits,
    slots: Arc<Semaphore>,
    runs: Runs,
    ended: Arc<Notify>,
    stop: watch::Sender<bool>,
    /// A job lease the pass in flight holds and has not handed to a run
    /// yet: a stop that cuts the pass short releases it.
    pending: Option<LeaseKeeper>,
    /// Whether the last pass found the tenant not open (logged once).
    closed: bool,
    /// Whether this pass failed to take a due job for a reason other than
    /// a held lease (a store error, or a job no longer due at its start):
    /// the runner then looks again after `poll_max`, not at a lease's
    /// expiry.
    take_failed: bool,
    /// When the pass in flight began.
    pass_started: tokio::time::Instant,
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
            let mut spec = handler.spec();
            spec.max_attempts = spec.max_attempts.max(1);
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
                    asked: false,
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
            runs: Runs::default(),
            ended: Arc::new(Notify::new()),
            stop: watch::channel(false).0,
            pending: None,
            closed: false,
            take_failed: false,
            pass_started: tokio::time::Instant::now(),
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
        let ended = Arc::clone(&self.ended);
        let mut sleep = Duration::ZERO;
        loop {
            // Every wait and every pass races the drain and the fence, so a
            // pass stalled on the store does not hold up either.
            tokio::select! {
                biased;
                () = services.settings_tasks.closed() => break,
                () = &mut fenced => {
                    tracing::info!("job runner: the tenant's fence fired; stopping");
                    break;
                }
                () = ended.notified() => {}
                () = tokio::time::sleep(sleep) => {}
            }
            let pass = tokio::select! {
                biased;
                () = services.settings_tasks.closed() => break,
                () = &mut fenced => {
                    tracing::info!("job runner: the tenant's fence fired; stopping");
                    break;
                }
                pass = self.pass() => pass,
            };
            sleep = match pass {
                Pass::Sleep(sleep) => sleep,
                Pass::NotOpen => self.limits.poll_max,
                Pass::Draining => break,
                Pass::NotOwner => {
                    tracing::info!("job runner: this process no longer owns the tenant; stopping");
                    break;
                }
            };
        }
        self.shut_down().await;
    }

    /// Tells the runs to stop and release their leases, releases a lease a
    /// cut-short pass held, and waits for the runs up to the grace; the
    /// runs still going then are aborted (their leases lapse).
    async fn shut_down(mut self) {
        self.stop.send_replace(true);
        let grace = self.limits.stop_grace;
        if let Some(keeper) = self.pending.take() {
            let _ = tokio::time::timeout(grace, keeper.release(&self.store)).await;
        }
        let runs = &mut self.runs.0;
        let drained = tokio::time::timeout(grace, async {
            for run in runs.iter_mut() {
                let _ = run.await;
            }
        })
        .await;
        if drained.is_err() {
            tracing::warn!(
                "job runner: runs did not stop within the grace; aborting them (their leases lapse)"
            );
        }
        // Dropping `self.runs` aborts whatever is left.
    }

    async fn pass(&mut self) -> Pass {
        self.runs.0.retain(|run| !run.is_finished());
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

    /// The kinds this runner runs (seeded, with a handler).
    fn runnable(&self) -> Vec<String> {
        self.kinds
            .iter()
            .filter(|(_, kind)| kind.seeded)
            .map(|(name, _)| name.clone())
            .collect()
    }

    async fn pass_inner(&mut self) -> Pass {
        self.take_failed = false;
        self.pass_started = tokio::time::Instant::now();
        if let Some(stop) = self.seed().await {
            return stop;
        }
        let runnable = self.runnable();
        let kinds: Vec<&str> = runnable.iter().map(String::as_str).collect();
        let limit = self.limits.tenant_cap.saturating_mul(4);
        let due = match self.store.due_jobs(&kinds, limit).await {
            Ok(due) => due,
            Err(e) => {
                tracing::warn!(error = %e, "job runner: reading the due jobs failed");
                return Pass::Sleep(self.limits.poll_max);
            }
        };
        for job in due {
            let Ok(slot) = Arc::clone(&self.slots).try_acquire_owned() else {
                break;
            };
            if let Some(stop) = self.take(&job, slot).await {
                return stop;
            }
        }
        match self.store.next_job_due_in(&kinds).await {
            // A job is due that this pass could not take (another runner
            // holds it, no slot was free, or taking it failed): see
            // `untaken_wait`; a run that ends here wakes the runner sooner.
            Ok(Some(due_in)) if due_in.is_zero() => Pass::Sleep(self.untaken_wait().await),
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

    /// How long to sleep while a due job is left untaken. After a failed
    /// take (a store error, or a job no longer due at its start), as
    /// after any store error, `poll_max`: a write that keeps failing is
    /// not retried every `poll_min` (a job held by a dead runner then waits
    /// that long too, as before this wait existed, while another take in
    /// the same pass keeps failing). Otherwise every untaken job was held
    /// (by a lease, or the cap): [`Self::held_lease_wait`], counting a
    /// lease that lapsed since the pass began, which may have been the
    /// blocker.
    pub(super) async fn untaken_wait(&self) -> Duration {
        if self.take_failed {
            return self.limits.poll_max;
        }
        // A `poll_min` before the pass, so the read's own round trip cannot
        // leave out a blocker that lapsed at its start (at worst one more
        // `poll_min` wake for a lease that lapsed just before the pass).
        let since = self
            .pass_started
            .checked_sub(self.limits.poll_min)
            .unwrap_or(self.pass_started);
        self.held_lease_wait(since).await
    }

    /// Marks this pass's take as failed, as a store error in `take` does.
    #[cfg(test)]
    pub(super) fn fail_take_for_tests(&mut self) {
        self.take_failed = true;
    }

    /// How long to sleep while a due job is held: until the tenant's
    /// earliest job lease lapses (a dead runner's lease lapses then and
    /// frees its job or a place under the cap; a live one is renewed
    /// before it), between `poll_min` and `poll_max`. A lease that lapsed
    /// at or after `lapsed_since` (the blocker may have lapsed during the
    /// pass), or no job lease at all, means the job may be free now:
    /// `poll_min`.
    pub(super) async fn held_lease_wait(&self, lapsed_since: tokio::time::Instant) -> Duration {
        match self.store.next_job_lease_expiry_in(lapsed_since).await {
            Ok(Some(expiry_in)) => expiry_in.clamp(self.limits.poll_min, self.limits.poll_max),
            Ok(None) => self.limits.poll_min,
            Err(e) => {
                tracing::warn!(error = %e, "job runner: reading the next job lease expiry failed");
                self.limits.poll_max
            }
        }
    }

    /// Seeds every job not seeded yet. A job its handler does not want
    /// ([`JobHandler::wanted`], asked once) or a refused seed (a job that
    /// changed shape) drops its kind and the runner runs the others. A job
    /// that revives ([`JobSpec::revive_dead`]) is revived before its seed.
    async fn seed(&mut self) -> Option<Pass> {
        let mut refused = Vec::new();
        for (name, kind) in &mut self.kinds {
            if kind.seeded {
                continue;
            }
            if !kind.asked {
                if !kind.handler.wanted(&self.services).await {
                    tracing::info!(
                        kind = name,
                        "job runner: the job is not wanted here; not seeding it"
                    );
                    refused.push(name.clone());
                    continue;
                }
                kind.asked = true;
            }
            if kind.spec.revive_dead {
                match self.store.revive_dead_job(&kind.spec.seed()).await {
                    Ok(true) => tracing::info!(kind = name, "job runner: revived the dead job"),
                    Ok(false) => {}
                    Err(e) => {
                        if let Some(stop) = classify(&e) {
                            return Some(stop);
                        }
                        tracing::warn!(kind = name, error = %e, "job runner: reviving the job failed; retrying next pass");
                        continue;
                    }
                }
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

    /// Takes the due `job`: its lease, then its start, then a run on the
    /// settings task group holding `slot`.
    async fn take(&mut self, job: &DueJob, slot: OwnedSemaphorePermit) -> Option<Pass> {
        if self.services.settings_tasks.is_closed() {
            return Some(Pass::Draining);
        }
        // Unreachable while `due_jobs` reads only runnable kinds; counted as
        // a failed take so it could never retry every `poll_min` unlogged.
        let Some(kind) = self.kinds.get(&job.kind) else {
            self.take_failed = true;
            return None;
        };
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
                self.take_failed = true;
                return None;
            }
        };
        let keeper = self
            .pending
            .insert(LeaseKeeper::keep(self.store.clone(), lease));
        let retry_after = job_retry_after(job.attempt.saturating_add(1), spec.period);
        let started = {
            let held = keeper.lease().await;
            match held.as_ref() {
                Some(lease) => self.store.start_job(lease, retry_after).await,
                None => Ok(None),
            }
        };
        let keeper = self.pending.take()?;
        let run = match started {
            Ok(Some(run)) => run,
            Ok(None) => {
                keeper.release(&self.store).await;
                self.take_failed = true;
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
                self.take_failed = true;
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
        // The run's task gets the lease only once it is spawned: if the
        // drain refuses the spawn, this pass still holds the lease and
        // releases it rather than leaving it to lapse.
        let (handoff, receive) = oneshot::channel::<LeaseKeeper>();
        let services = self.services.clone();
        let stop = self.stop.subscribe();
        let next_min = self.limits.poll_min;
        let max_attempts = spec.max_attempts;
        let ended = Ended(Arc::clone(&self.ended));
        // Relies on every settings drain closing the group before it waits
        // (`Services::shutdown_settings`): a run waits on `closed()`.
        let spawned = self.services.settings_tasks.spawn_draining(async move {
            let _slot = slot;
            let _ended = ended;
            let Ok(keeper) = receive.await else { return };
            run_one(services, handler, max_attempts, keeper, ctx, stop, next_min).await;
        });
        let Some(run) = spawned else {
            keeper.release(&self.store).await;
            return Some(Pass::Draining);
        };
        if let Err(keeper) = handoff.send(keeper) {
            keeper.release(&self.store).await;
        }
        self.runs.0.push(run);
        None
    }
}

/// One run: the handler under the lease's write guard, until it ends, the
/// lease is lost, or the runner or the drain stops it; then its result and
/// the release.
async fn run_one(
    services: Services,
    handler: Arc<dyn JobHandler>,
    max_attempts: u32,
    keeper: LeaseKeeper,
    ctx: JobContext,
    mut stop: watch::Receiver<bool>,
    next_min: Duration,
) {
    let store = services.store().clone();
    let run = ctx.run().clone();
    let ran = tokio::select! {
        biased;
        () = services.settings_tasks.closed() => None,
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
                JobNext::After(after) => Some(after.max(next_min).min(JOB_DELAY_MAX)),
            },
        },
        Err(e) => {
            if expected(&e) {
                tracing::info!(kind = run.kind, key = run.key, attempt = run.attempt, error = %e, "job run stopped");
            } else {
                tracing::warn!(kind = run.kind, key = run.key, attempt = run.attempt, error = %e, "job run failed");
            }
            let error = e.to_string();
            if run.period.is_none() && run.attempt >= max_attempts {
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
