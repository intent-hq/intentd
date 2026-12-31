//! The runner's loop; see the [module docs](super).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use intent_core::Error;
use intent_store::{DueJob, JobCap, JobLeaseId, JobResult, LeaseKeeper, Store, JOB_DELAY_MAX};
use tokio::sync::{oneshot, watch, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;

use super::{job_retry_after_from, JobClass, JobContext, JobHandler, JobLimits, JobNext, JobSpec};
use crate::Services;

/// What a pass found.
pub(super) enum Pass {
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
    /// Seeded, or keyed and wanted (a keyed kind has nothing to seed).
    seeded: bool,
}

/// One job class in this runner: its local slots and the kinds whose live
/// leases its store cap counts. The kinds are this runner's handlers of the
/// class, so during a rolling upgrade a newer process's extra kind of the
/// class is not counted here (the class may briefly exceed its cap by that
/// kind's runs).
struct Class {
    slots: Arc<Semaphore>,
    cap: u32,
    kinds: Vec<String>,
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
    classes: HashMap<JobClass, Class>,
    runs: Runs,
    ended: Arc<Notify>,
    stop: watch::Sender<bool>,
    /// A job lease the pass in flight holds and has not handed to a run
    /// yet: a stop that cuts the pass short releases it.
    pending: Option<LeaseKeeper>,
    /// The job lease acquire the pass in flight started and has not handed
    /// to a run or released yet, by kind, key and lease id: set before the
    /// acquire, so a stop that cuts the pass short anywhere from the
    /// acquire's commit to the hand-off (before [`Self::pending`] holds the
    /// keeper, or while a release is under way) still frees the lease.
    held: Option<(String, String, JobLeaseId)>,
    /// Whether the last pass found the tenant not open (logged once).
    closed: bool,
    /// Whether this pass failed to take a due job for a reason other than
    /// a held lease (a store error, or a job no longer due at its start):
    /// the runner then looks again after `poll_max`, not at a lease's
    /// expiry.
    take_failed: bool,
    /// When the pass in flight began.
    pass_started: tokio::time::Instant,
    /// Test seam: once set, `take` signals it right after a job lease is
    /// acquired and then waits forever (a stop that lands between the
    /// lease's commit and its keeper).
    #[cfg(test)]
    pause_after_acquire: Option<Arc<Notify>>,
}

impl JobRunner {
    pub(super) fn new(
        services: Services,
        handlers: Vec<Arc<dyn JobHandler>>,
        limits: JobLimits,
    ) -> Self {
        let limits = JobLimits {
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
        let classes = JobClass::ALL
            .into_iter()
            .map(|class| {
                let cap = limits.caps.get(class).max(1);
                let mut members: Vec<String> = kinds
                    .values()
                    .filter(|kind| kind.spec.class == class)
                    .map(|kind| kind.spec.kind.clone())
                    .collect();
                members.sort();
                let slots = Arc::new(Semaphore::new(usize::try_from(cap).unwrap_or(usize::MAX)));
                (
                    class,
                    Class {
                        slots,
                        cap,
                        kinds: members,
                    },
                )
            })
            .collect();
        Self {
            store: services.store().clone(),
            services,
            kinds,
            limits,
            classes,
            runs: Runs::default(),
            ended: Arc::new(Notify::new()),
            stop: watch::channel(false).0,
            pending: None,
            held: None,
            closed: false,
            take_failed: false,
            pass_started: tokio::time::Instant::now(),
            #[cfg(test)]
            pause_after_acquire: None,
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
        let woken = services.job_wake();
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
                () = woken.notified() => {}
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
    /// cut-short pass held (no handler ever ran under it), and waits for the
    /// runs up to the grace; the runs still going then are aborted and keep
    /// their leases until they lapse, so no successor runs their jobs while
    /// a handler here may still be running.
    pub(super) async fn shut_down(mut self) {
        self.stop.send_replace(true);
        let grace = self.limits.stop_grace;
        let pending = self.pending.take();
        let held = self.held.take();
        let store = self.store.clone();
        let _ = tokio::time::timeout(grace, async move {
            if let Some(keeper) = pending {
                keeper.release(&store).await;
            }
            if let Some((kind, key, id)) = held {
                if let Err(e) = store.release_job_lease_by_id(&kind, &key, &id).await {
                    tracing::warn!(kind, key, error = %e, "job runner: releasing a cut-short take's lease failed; it lapses");
                }
            }
        })
        .await;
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

    pub(super) async fn pass(&mut self) -> Pass {
        self.runs.0.retain(|run| !run.is_finished());
        // An abandoned sandbox starts no more background work (hooks, pull
        // request polls, agent wakes); its shutdown follows.
        if intent_core::sandbox_idle::expired() {
            return Pass::Sleep(self.limits.poll_max);
        }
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
        // A page per kind: twice the largest class cap, so each kind has
        // more due rows than its class has places (some may be held).
        let per_kind = JobClass::ALL
            .into_iter()
            .map(|class| self.limits.caps.get(class))
            .max()
            .unwrap_or(1)
            .max(1)
            .saturating_mul(2);
        let due = match self.store.due_jobs_fair(&kinds, per_kind).await {
            Ok(due) => due,
            Err(e) => {
                tracing::warn!(error = %e, "job runner: reading the due jobs failed");
                return Pass::Sleep(self.limits.poll_max);
            }
        };
        for job in due {
            let Some(class) = self.kinds.get(&job.kind).map(|kind| kind.spec.class) else {
                continue;
            };
            let Some(slots) = self.classes.get(&class).map(|c| Arc::clone(&c.slots)) else {
                continue;
            };
            // A full class skips its jobs; other classes still take theirs.
            let Ok(slot) = slots.try_acquire_owned() else {
                continue;
            };
            if let Some(stop) = self.take(&job, slot).await {
                return stop;
            }
        }
        match self.store.next_job_due_in(&kinds).await {
            // A job is due that this pass could not take (another runner
            // holds it, its class had no free place, or taking it failed):
            // see `untaken_wait`; a run that ends here, or a wake, wakes the
            // runner sooner.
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

    /// Makes the next take pause for good right after its lease is
    /// acquired; the returned notify fires when it gets there.
    #[cfg(test)]
    pub(super) fn pause_after_acquire_for_tests(&mut self) -> Arc<Notify> {
        Arc::clone(self.pause_after_acquire.insert(Arc::new(Notify::new())))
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
            // A keyed kind's rows are its resources' own: nothing to seed.
            if kind.spec.keyed {
                kind.seeded = true;
                continue;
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
        let class = self.classes.get(&spec.class)?;
        let class_kinds: Vec<&str> = class.kinds.iter().map(String::as_str).collect();
        let cap = JobCap {
            kinds: &class_kinds,
            cap: class.cap,
        };
        let id = JobLeaseId::new();
        self.held = Some((job.kind.clone(), job.key.clone(), id.clone()));
        let lease = match self
            .store
            .acquire_class_job_lease_as(&job.kind, &job.key, spec.lease_ttl, cap, &id)
            .await
        {
            Ok(Some(lease)) => lease,
            Ok(None) => {
                self.held = None;
                return None;
            }
            Err(e) => {
                // The acquire may have committed before it failed.
                self.release_held().await;
                if let Some(stop) = classify(&e) {
                    return Some(stop);
                }
                tracing::warn!(kind = job.kind, key = job.key, error = %e, "job runner: acquiring the job lease failed");
                self.take_failed = true;
                return None;
            }
        };
        #[cfg(test)]
        if let Some(reached) = &self.pause_after_acquire {
            reached.notify_one();
            std::future::pending::<()>().await;
        }
        let keeper = self
            .pending
            .insert(LeaseKeeper::keep(self.store.clone(), lease));
        let retry_after =
            job_retry_after_from(spec.retry_base, job.attempt.saturating_add(1), spec.period);
        let started = {
            let held = keeper.lease().await;
            match held.as_ref() {
                Some(lease) => self.store.start_job(lease, retry_after).await,
                None => Ok(None),
            }
        };
        let Some(keeper) = self.pending.take() else {
            self.release_held().await;
            return None;
        };
        let run = match started {
            Ok(Some(run)) => run,
            Ok(None) => {
                keeper.release(&self.store).await;
                self.held = None;
                self.take_failed = true;
                return None;
            }
            Err(e) => {
                keeper.release(&self.store).await;
                self.held = None;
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
            self.held = None;
            return None;
        }
        let ctx = JobContext {
            services: self.services.clone(),
            fence: keeper.fence(),
            run,
            #[cfg(any(test, feature = "test-hooks"))]
            loss: Arc::new(keeper.loss_for_tests(&self.store)),
        };
        // The run's task gets the lease only once it is spawned: if the
        // drain refuses the spawn, this pass still holds the lease and
        // releases it rather than leaving it to lapse.
        let (handoff, receive) = oneshot::channel::<LeaseKeeper>();
        let services = self.services.clone();
        let stop = self.stop.subscribe();
        let next_min = self.limits.poll_min;
        let max_attempts = spec.max_attempts;
        let keyed = spec.keyed;
        let retry_base = spec.retry_base;
        let ended = Ended(Arc::clone(&self.ended));
        // Relies on every settings drain closing the group before it waits
        // (`Services::shutdown_settings`): a run waits on `closed()`.
        let spawned = self.services.settings_tasks.spawn_draining(async move {
            let _slot = slot;
            let _ended = ended;
            let Ok(keeper) = receive.await else { return };
            let rules = RunRules {
                max_attempts,
                keyed,
                next_min,
                retry_base,
            };
            run_one(services, handler, rules, keeper, ctx, stop).await;
        });
        let Some(run) = spawned else {
            keeper.release(&self.store).await;
            self.held = None;
            return Some(Pass::Draining);
        };
        self.runs.0.push(run);
        if let Err(keeper) = handoff.send(keeper) {
            keeper.release(&self.store).await;
        }
        // The run owns the lease now (or it was released): its handler's
        // stop decides the release, not this pass.
        self.held = None;
        None
    }

    /// Releases the lease of the take in flight by its id (whatever the
    /// acquire committed), logged when the release fails (it then lapses).
    /// Cleared only once the release returns, so a stop during it still
    /// releases in [`Self::shut_down`].
    async fn release_held(&mut self) {
        let Some((kind, key, id)) = self.held.clone() else {
            return;
        };
        match self.store.release_job_lease_by_id(&kind, &key, &id).await {
            Ok(()) => {}
            Err(e) if expected(&e) => {
                tracing::debug!(kind, key, error = %e, "job runner: a failed take's lease was not released; it lapses");
            }
            Err(e) => {
                tracing::warn!(kind, key, error = %e, "job runner: releasing a failed take's lease failed; it lapses");
            }
        }
        self.held = None;
    }
}

/// The rules a run's result follows.
#[derive(Clone, Copy)]
pub(super) struct RunRules {
    /// A one-shot job goes dead after this many attempts.
    pub(super) max_attempts: u32,
    /// Whether the job is keyed: only then may a run remove its row.
    pub(super) keyed: bool,
    /// The floor on a handler's next delay.
    pub(super) next_min: Duration,
    /// The first retry delay after a failed run.
    pub(super) retry_base: Duration,
}

/// The result `ran` records for `run` under `rules`.
pub(super) fn result_of(
    ran: Result<JobNext, &Error>,
    run: &intent_store::JobRun,
    rules: RunRules,
) -> JobResult {
    let failed = |error: String| {
        if run.period.is_none() && run.attempt >= rules.max_attempts {
            JobResult::Dead { error }
        } else {
            JobResult::Failed {
                error,
                retry_after: job_retry_after_from(rules.retry_base, run.attempt, run.period),
            }
        }
    };
    match ran {
        Ok(JobNext::Period) => JobResult::Done { next: None },
        Ok(JobNext::After(after)) => JobResult::Done {
            next: Some(after.max(rules.next_min).min(JOB_DELAY_MAX)),
        },
        Ok(JobNext::Remove) if rules.keyed => JobResult::Remove,
        Ok(JobNext::Remove) => {
            tracing::warn!(
                kind = run.kind,
                key = run.key,
                "job run asked to remove the row of a job the runner seeds; recorded as a failure"
            );
            failed("a job the runner seeds cannot remove its row".to_owned())
        }
        Err(e) => {
            if expected(e) {
                tracing::info!(kind = run.kind, key = run.key, attempt = run.attempt, error = %e, "job run stopped");
            } else {
                tracing::warn!(kind = run.kind, key = run.key, attempt = run.attempt, error = %e, "job run failed");
            }
            failed(e.to_string())
        }
    }
}

/// One run: the handler under the lease's write guard, until it ends, the
/// lease is lost, or the runner or the drain stops it; then its result and
/// the release.
async fn run_one(
    services: Services,
    handler: Arc<dyn JobHandler>,
    rules: RunRules,
    keeper: LeaseKeeper,
    ctx: JobContext,
    mut stop: watch::Receiver<bool>,
) {
    let store = services.store().clone();
    let run = ctx.run().clone();
    let token = keeper.token();
    tracing::debug!(
        target: super::RUN_LOG_TARGET,
        kind = run.kind,
        key = run.key,
        attempt = run.attempt,
        token,
        "job run started"
    );
    let ran = tokio::select! {
        biased;
        () = services.settings_tasks.closed() => None,
        _ = stop.wait_for(|stop| *stop) => None,
        () = keeper.fired() => {
            tracing::info!(kind = run.kind, key = run.key, "job runner: the job lease was lost; the run records nothing");
            run_ended(&run, token, "lost");
            return;
        }
        ran = keeper.guard_writes(handler.run(ctx)) => Some(ran),
    };
    let Some(ran) = ran else {
        keeper.release(&store).await;
        run_ended(&run, token, "stopped");
        return;
    };
    let result = result_of(ran.as_ref().copied(), &run, rules);
    finish(&store, &keeper, &run.kind, result).await;
    keeper.release(&store).await;
    run_ended(&run, token, if ran.is_ok() { "ok" } else { "failed" });
}

/// The `job run ended` line ([`super::RUN_LOG_TARGET`]) of `run`.
fn run_ended(run: &intent_store::JobRun, token: u64, outcome: &'static str) {
    tracing::debug!(
        target: super::RUN_LOG_TARGET,
        kind = run.kind,
        key = run.key,
        attempt = run.attempt,
        token,
        outcome,
        "job run ended"
    );
}

pub(super) async fn finish(store: &Store, keeper: &LeaseKeeper, kind: &str, result: JobResult) {
    let finished = {
        let held = keeper.lease().await;
        match held.as_ref() {
            Some(lease) => store.finish_job(lease, result).await,
            None => return,
        }
    };
    match finished {
        Ok(()) => {}
        // A keyed job's resource deleted its row during the run: nothing to
        // record.
        Err(Error::NotFound(e)) => {
            tracing::debug!(kind, error = %e, "job runner: the run's row is gone");
        }
        Err(e) if expected(&e) => {
            tracing::info!(kind, error = %e, "job runner: the run's result was not recorded");
        }
        Err(e) => tracing::warn!(kind, error = %e, "job runner: recording the run's result failed"),
    }
}
