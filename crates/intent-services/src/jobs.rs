//! The job runner: runs a tenant's background jobs, the rows of the
//! store's `job` table ([`intent_store::Store::ensure_job`] and the rest of
//! `job_repo`), one run at a time per (`kind`, `key`) across every process
//! of the tenant.
//!
//! A [`JobHandler`] names its job ([`JobSpec`]) and does one run. The
//! runner ([`Services::spawn_job_runner`]) seeds every handler's job that
//! the handler wants on this start ([`JobHandler::wanted`]), first reviving
//! a dead one-shot job whose spec asks for it ([`JobSpec::revive_dead`]); a
//! keyed kind ([`JobSpec::keyed`]) has one row per resource that the
//! resource's own write keeps, so the runner seeds nothing for it. Then in
//! each pass:
//!
//! 1. reads the due jobs of its kinds, at most a page of each kind, the
//!    kinds in turn and the oldest due first within a kind
//!    ([`intent_store::Store::due_jobs_fair`]), so neither a kind with a
//!    long backlog nor due rows of other kinds (a retired kind) hide a
//!    kind's jobs;
//! 2. for each job whose class ([`JobClass`]) has a free local slot,
//!    acquires the job lease (`None` while another run holds it, or while
//!    the tenant holds its class's cap, [`JobCaps`], of live leases of the
//!    class's kinds in any process) and keeps it renewed ([`LeaseKeeper`]);
//! 3. starts the run under the lease, which makes the job due again at its
//!    retry time should the run never finish (a crash, a lost lease, a
//!    stop);
//! 4. runs the handler on the settings task group, inside the lease's write
//!    guard, and records the result and the next due time;
//! 5. sleeps until the next job is due, between [`JobLimits::poll_min`] and
//!    [`JobLimits::poll_max`] (another process may add or move jobs), until
//!    a run ends, or until this process makes a job due
//!    ([`Services::wake_job`], [`Services::pull_job_due`]). While a due job
//!    is left untaken (its lease held, or its class's cap full), it sleeps
//!    until the tenant's earliest live job lease lapses instead, in the same
//!    bounds, so a killed runner's job is taken soon after its lease lapses.
//!
//! A run ends in a result: success with the next delay ([`JobNext`]), a
//! failure, or, for a keyed job whose resource is gone, [`JobNext::Remove`],
//! which deletes the row. A wake that came during the run makes the row due
//! at once whatever the next delay.
//!
//! Policy lives here, not in the store: the retry delay (the store's
//! [`job_retry_delay`], capped at the period or an hour, ±10 % jitter),
//! [`JobSpec::max_attempts`] for a one-shot job, and a floor of
//! [`JobLimits::poll_min`] on a handler's next delay. A periodic job never
//! gives up. Delivery is at least once, so every handler must be safe to
//! repeat.
//!
//! Stopping. Every wait and every pass races the drain and the tenant's
//! fence, so a pass stalled on the store holds up neither.
//! - The drain (the settings task group closes): the runner takes no more
//!   jobs, and each running handler is cancelled at its next await and
//!   releases its lease. The runs are tasks of the settings task group, so
//!   the drain (`Services::shutdown_settings`) waits for them before the
//!   store closes. A cancelled run records no result and is due again at
//!   its retry time.
//! - The tenant's self-fence, or a write refused with `NotOwner`: the runner
//!   stops and tells its runs to stop and release their leases, waiting up
//!   to [`JobLimits::stop_grace`]; a release the fence refuses leaves the
//!   lease to lapse by its TTL.
//! - A lease the stopped pass took and had not handed to a run yet is
//!   released too, by the acquire's lease id, even when the stop cut short
//!   the acquire (after its commit), a release, or a result write in the
//!   pass. The release is best effort: one the fence refuses, or that does
//!   not finish within [`JobLimits::stop_grace`], leaves the lease to lapse
//!   by its TTL. A run still going when the grace ends keeps its lease
//!   until the TTL, so no successor runs a job this process may still run.
//! - An abort (`JoinHandle::abort`): the runs are aborted with it, and
//!   their leases lapse. A graceful stop of a tenant runtime
//!   (`intent_app::tenant::JobRunnerSlot::stop`) closes the settings task
//!   group first and waits for the runner to end on its own, aborting it
//!   only past its own worst case (twice [`JobLimits::stop_grace`], plus a
//!   margin), so the next owner takes its jobs at once. The fence's stop aborts the runner
//!   (the fence refuses the releases anyway), so a run in flight then
//!   holds its job lease, and one of its class's places, until its TTL.
//! - A tenant that is not open (`TenantClosed`): the runner takes no job,
//!   logs that at INFO once, and polls every [`JobLimits::poll_max`] until
//!   the tenant opens again.
//! - A lost job lease: its handler is dropped and records nothing.
//! - A dropped [`Services::run_job_now`] call: a lease it held outside its
//!   run is released by the acquire's lease id; one whose run was in
//!   flight lapses by its TTL.
//!
//! A replica never runs jobs: [`Services::spawn_job_runner`] refuses to
//! start there ([`Services::refuse_owner_start`]).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use intent_core::Result;
use intent_store::{
    job_retry_delay_from, JobCap, JobLeaseId, JobRun, JobSeed, JobState, LeaseFence, LeaseKeeper,
    DEFAULT_RETRY_BASE as STORE_DEFAULT_RETRY_BASE, JOB_DELAY_MAX,
};

use crate::Services;

#[cfg(any(test, feature = "test-hooks"))]
pub mod cancel_harness;
#[cfg(test)]
mod keyed_tests;
pub mod reconcile;
mod runner;
#[cfg(any(test, feature = "test-hooks"))]
pub mod test_block;
#[cfg(test)]
mod tests;

/// Test seam: parks [`Services::run_job_now`] for job (`kind`, `key`) at a
/// [`Stage`](run_now_park::Stage), so a test can change the row or drop the
/// call there. One-shot: the park is taken on arrival.
#[cfg(test)]
pub(crate) mod run_now_park {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, OnceLock, PoisonError};

    use intentd_test_support::PausePoint;

    /// Where in `run_job_now` a park waits.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub(crate) enum Stage {
        /// After the first status read, before the job lease is taken.
        BeforeLease,
        /// After the job lease's acquire committed, before its keeper.
        AfterAcquire,
        /// After the run was started, before `run` is called.
        BeforeRun,
    }

    type Parks = Mutex<HashMap<(Stage, String, String), Arc<PausePoint>>>;

    fn parks() -> &'static Parks {
        static PARKS: OnceLock<Parks> = OnceLock::new();
        PARKS.get_or_init(Parks::default)
    }

    /// Parks the next `run_job_now` of (`kind`, `key`) before its lease.
    pub(crate) fn add(kind: &str, key: &str) -> Arc<PausePoint> {
        add_at(Stage::BeforeLease, kind, key)
    }

    /// Parks the next `run_job_now` of (`kind`, `key`) at `stage`.
    pub(crate) fn add_at(stage: Stage, kind: &str, key: &str) -> Arc<PausePoint> {
        let park = PausePoint::new(format!("run_job_now {stage:?} {kind} {key}"));
        parks()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((stage, kind.to_owned(), key.to_owned()), Arc::clone(&park));
        park
    }

    pub(super) async fn pause(stage: Stage, kind: &str, key: &str) {
        let park = parks()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(stage, kind.to_owned(), key.to_owned()));
        if let Some(park) = park {
            park.pause().await;
        }
    }
}

/// The job lease a [`Services::run_job_now`] call took, by its acquire's
/// id. Armed from before the acquire to the release, except while the run
/// is in flight: a call dropped while armed (a client that went away, a
/// request timeout, a shutdown) frees the lease in the background, so the
/// job does not wait out the lease's TTL. Releasing by the acquire's id
/// never frees another holder's lease, or a later one of the same key.
struct HeldRunLease {
    store: intent_store::Store,
    kind: String,
    key: String,
    id: JobLeaseId,
    armed: bool,
}

impl HeldRunLease {
    fn new(store: &intent_store::Store, kind: &str, key: &str, id: JobLeaseId) -> Self {
        Self {
            store: store.clone(),
            kind: kind.to_owned(),
            key: key.to_owned(),
            id,
            armed: true,
        }
    }

    fn arm(&mut self) {
        self.armed = true;
    }

    /// The lease was released, never taken, or is held by a run in flight.
    fn disarm(&mut self) {
        self.armed = false;
    }

    /// Frees the lease now; still armed until the release returns, so a
    /// drop during it frees the lease in the background.
    async fn release(mut self) {
        let released = self
            .store
            .release_job_lease_by_id(&self.kind, &self.key, &self.id)
            .await;
        self.armed = false;
        if let Err(error) = released {
            tracing::debug!(kind = self.kind, key = self.key, %error, "job run now: releasing the job lease failed; it lapses");
        }
    }
}

impl Drop for HeldRunLease {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // `spawn_daemon` needs a runtime; with none the lease lapses.
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let store = self.store.clone();
        let (kind, key, id) = (
            std::mem::take(&mut self.kind),
            std::mem::take(&mut self.key),
            self.id.clone(),
        );
        // Daemon work: the call that held the lease is gone.
        intent_core::spawn_daemon(async move {
            if let Err(error) = store.release_job_lease_by_id(&kind, &key, &id).await {
                tracing::debug!(kind, key, %error, "job run now: releasing a dropped call's job lease failed; it lapses");
            }
        });
    }
}

/// The lease TTL of a job run: renewed at half of it, and the bound on how
/// long a killed runner's job waits before another runner may take it.
pub const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(60);

/// How many runs of a one-shot job may fail or never finish before it goes
/// dead.
pub const DEFAULT_MAX_ATTEMPTS: u32 = 5;

/// The default first retry delay of a job ([`JobSpec::retry_base`]).
pub const DEFAULT_RETRY_BASE: Duration = STORE_DEFAULT_RETRY_BASE;

/// The retry cap of a one-shot job (a periodic job's is its period).
const ONE_SHOT_RETRY_CAP: Duration = Duration::from_secs(3600);

/// The default [`JobLimits::stop_grace`].
pub const DEFAULT_STOP_GRACE: Duration = Duration::from_secs(5);

/// The tracing target of the per-run lines: `job run started` and `job run
/// ended`, at debug, with the run's kind, key, attempt and lease token (the
/// fencing token of its job lease, unique per run of a job across every
/// process of the tenant). Off by default; the two-daemon proof enables it
/// to tell which process ran each run.
pub const RUN_LOG_TARGET: &str = "intent_services::jobs::runs";

/// The unkeyed job that repairs keyed jobs' rows
/// ([`reconcile::ReconcileKeyedJobsJob`]).
pub const RECONCILE_KEYED_JOB: &str = reconcile::RECONCILE_KEYED_JOB;

/// One run of a job: its result is the next delay.
pub type JobFuture = Pin<Box<dyn Future<Output = Result<JobNext>> + Send>>;

/// Whether a runner seeds and runs a handler's job ([`JobHandler::wanted`]).
pub type WantedFuture = Pin<Box<dyn Future<Output = bool> + Send>>;

/// Where a job kind may run: on any runner of the tenant, or only on a
/// process that hosts agent runtimes and local worktrees.
///
/// The guard is registration, not routing: [`Services::spawn_job_runner`]
/// refuses to register [`Self::RuntimeHost`] kinds when
/// [`Services::hosts_runtimes`] is `false`, and `due_jobs_fair` reads only
/// registered kinds. No placement column is stored in the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum JobPlacement {
    /// Any runner of the tenant may run this kind.
    #[default]
    Any,
    /// Only a process that hosts agent runtimes and local worktrees may run
    /// this kind.
    RuntimeHost,
}

/// What a job's runs share a cap with ([`JobCaps`]): one class's runs never
/// take another class's places.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JobClass {
    /// Store and workspace upkeep (the periodic sweeps).
    Upkeep,
    /// Background forge work (PR refresh, PR monitors).
    Forge,
    /// Background hook runs (`QuickJS` evals of up to a minute).
    Hook,
    /// Runs that drive agent runtimes (completion delivery, resumes, catch-up).
    Agent,
}

impl JobClass {
    pub const ALL: [Self; 4] = [Self::Upkeep, Self::Forge, Self::Hook, Self::Agent];
}

/// Concurrent job runs per [`JobClass`], across every process of a tenant
/// (the store counts the class's live job leases) and in one runner. The
/// tenant's total is their sum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobCaps {
    pub upkeep: u32,
    pub forge: u32,
    pub hook: u32,
    pub agent: u32,
}

impl JobCaps {
    /// Every class capped at `cap`.
    #[must_use]
    pub const fn all(cap: u32) -> Self {
        Self {
            upkeep: cap,
            forge: cap,
            hook: cap,
            agent: cap,
        }
    }

    #[must_use]
    pub const fn get(&self, class: JobClass) -> u32 {
        match class {
            JobClass::Upkeep => self.upkeep,
            JobClass::Forge => self.forge,
            JobClass::Hook => self.hook,
            JobClass::Agent => self.agent,
        }
    }
}

impl Default for JobCaps {
    /// Upkeep 2 (the periodic sweeps), forge 2 (open forge connections; the
    /// forge budget bounds the calls), hook 4 (a slow script must not hold
    /// up the others), agent 4 (completion wakes and resumes must not wait
    /// behind long sweeps or forge backlogs).
    fn default() -> Self {
        Self {
            upkeep: 2,
            forge: 2,
            hook: 4,
            agent: 4,
        }
    }
}

/// The job a handler runs. A (`kind`, `key`) keeps its one-shot or periodic
/// shape for good; a job whose shape changes takes a new kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobSpec {
    /// What the work is, for example `store.event-retention`.
    pub kind: String,
    /// Which unit of `kind`; `""` for one-per-tenant work, and unused for a
    /// keyed kind.
    pub key: String,
    /// Whether `kind` is keyed ([`Self::keyed`]): one row per resource,
    /// written by the resource's own write, so the runner seeds none. Only a
    /// keyed job's run may end in [`JobNext::Remove`].
    pub keyed: bool,
    /// The cap its runs share ([`JobCaps`]).
    pub class: JobClass,
    /// Where this kind may run ([`JobPlacement`]).
    pub placement: JobPlacement,
    /// The default time from a success to the next run; `None` for a
    /// one-shot job, whose row goes on success.
    pub period: Option<Duration>,
    /// The time from seeding the row to its first run. A row that exists
    /// keeps its due time.
    pub first_delay: Duration,
    /// The job lease's TTL.
    pub lease_ttl: Duration,
    /// The first retry delay after a failed or unfinished run (doubles with
    /// each attempt, capped at the period or an hour, ±10 % jitter). Defaults
    /// to [`DEFAULT_RETRY_BASE`] (30 s).
    pub retry_base: Duration,
    /// A one-shot job goes dead once this many runs failed or never
    /// finished (at least 1). A run cancelled by a drain or a lost lease
    /// counts too, so a long one-shot job interrupted by this many restarts
    /// goes dead. A periodic job ignores it.
    pub max_attempts: u32,
    /// Input for the run (JSON), kept from the first seed.
    pub payload: Option<String>,
    /// Whether each runner start revives the job when it is dead
    /// ([`intent_store::Store::revive_dead_job`]): scheduled again after
    /// `first_delay`, with `max_attempts` fresh attempts. Without it a dead
    /// one-shot job stays dead. A periodic job is never dead.
    pub revive_dead: bool,
}

impl JobSpec {
    /// A periodic job of `kind` (key `""`), first due at once.
    #[must_use]
    pub fn periodic(kind: &str, period: Duration) -> Self {
        Self {
            period: Some(period),
            ..Self::one_shot(kind, "")
        }
    }

    /// A one-shot job (`kind`, `key`), due at once. A runner seeds its
    /// handlers' jobs each time it starts, so a handler's one-shot job runs
    /// once per runner start (its row goes on success); a dead one stays
    /// dead unless [`Self::with_revive_dead`]. A start while the row is
    /// still pending keeps it as is (its due time and attempts).
    #[must_use]
    pub fn one_shot(kind: &str, key: &str) -> Self {
        Self {
            kind: kind.to_owned(),
            key: key.to_owned(),
            keyed: false,
            class: JobClass::Upkeep,
            placement: JobPlacement::Any,
            period: None,
            first_delay: Duration::ZERO,
            lease_ttl: DEFAULT_LEASE_TTL,
            retry_base: DEFAULT_RETRY_BASE,
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            payload: None,
            revive_dead: false,
        }
    }

    /// A keyed kind of `class`: one row per resource, which the resource's
    /// write creates, moves and deletes (`intent_store`'s keyed job
    /// writes), and `jobs.reconcile-keyed` repairs. The runner registers
    /// its handler and seeds nothing; a row's period and due time are the
    /// row's. Its run first re-reads its resource and returns
    /// [`JobNext::Remove`] when it is gone.
    #[must_use]
    pub fn keyed(kind: &str, class: JobClass) -> Self {
        Self {
            keyed: true,
            class,
            ..Self::one_shot(kind, "")
        }
    }

    #[must_use]
    pub fn with_class(mut self, class: JobClass) -> Self {
        self.class = class;
        self
    }

    #[must_use]
    pub fn with_placement(mut self, placement: JobPlacement) -> Self {
        self.placement = placement;
        self
    }

    #[must_use]
    pub fn with_retry_base(mut self, retry_base: Duration) -> Self {
        self.retry_base = retry_base;
        self
    }

    #[must_use]
    pub fn with_first_delay(mut self, first_delay: Duration) -> Self {
        self.first_delay = first_delay;
        self
    }

    #[must_use]
    pub fn with_lease_ttl(mut self, lease_ttl: Duration) -> Self {
        self.lease_ttl = lease_ttl;
        self
    }

    #[must_use]
    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    #[must_use]
    pub fn with_payload(mut self, payload: impl Into<String>) -> Self {
        self.payload = Some(payload.into());
        self
    }

    /// Each runner start revives the job when it is dead; see
    /// [`Self::revive_dead`].
    #[must_use]
    pub fn with_revive_dead(mut self) -> Self {
        self.revive_dead = true;
        self
    }

    fn seed(&self) -> JobSeed<'_> {
        JobSeed {
            kind: &self.kind,
            key: &self.key,
            period: self.period,
            first_delay: self.first_delay,
            payload: self.payload.as_deref(),
        }
    }
}

/// When a successful run's job is due again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobNext {
    /// After its period (a one-shot job's row goes either way).
    Period,
    /// After this delay, capped at [`JOB_DELAY_MAX`].
    After(Duration),
    /// The keyed job's resource is gone: its row is deleted. A job the
    /// runner seeds (not keyed) records a failure instead.
    Remove,
}

/// What a run gets: the services, the run the store started, and the job
/// lease's fence.
pub struct JobContext {
    services: Services,
    run: JobRun,
    fence: LeaseFence,
    /// The test seam behind [`Self::lease_loss`].
    #[cfg(any(test, feature = "test-hooks"))]
    loss: Arc<intent_store::LeaseLoss>,
}

impl JobContext {
    #[must_use]
    pub fn services(&self) -> &Services {
        &self.services
    }

    /// The run: kind, key, attempt (1 after a success), period, payload.
    #[must_use]
    pub fn run(&self) -> &JobRun {
        &self.run
    }

    /// Fires once the job lease is lost; the runner then drops the run. A
    /// handler with a step that must not be cut short may check it first.
    #[must_use]
    pub fn fence(&self) -> &LeaseFence {
        &self.fence
    }

    /// Test seam: loses this run's job lease on demand, as if another
    /// process took it. `take` hands the lease to a new holder (on Postgres
    /// the run's guarded writes then fail with `LeaseLost`), `fire` fires
    /// [`Self::fence`] (the runner then drops the run, recording nothing),
    /// and `lose` does both. Clones share the lease; keep one past the
    /// handler's `run` to lose the lease at a later point of the run.
    #[cfg(any(test, feature = "test-hooks"))]
    #[must_use]
    pub fn lease_loss(&self) -> Arc<intent_store::LeaseLoss> {
        Arc::clone(&self.loss)
    }
}

/// One kind of job. Its run must be safe to repeat (delivery is at least
/// once). The runner runs it inside the job lease's write guard, so on
/// Postgres a run whose lease was lost writes nothing (`LeaseLost`); the
/// `SQLite` store does not guard writes by lease (one process per file). A
/// task the handler spawns leaves the guard unless it inherits it
/// (`intent_store::inherit_lease_write_guards`).
pub trait JobHandler: Send + Sync + 'static {
    /// The job this handler runs; read once, when the runner starts.
    fn spec(&self) -> JobSpec;

    /// Whether this runner seeds and runs the job; asked once per runner
    /// start, before the seed. `false` leaves the kind out of this runner:
    /// no row is written and an existing row is left as it is. Every job
    /// is wanted unless its handler says otherwise.
    fn wanted(&self, _services: &Services) -> WantedFuture {
        Box::pin(std::future::ready(true))
    }

    /// One run.
    fn run(&self, ctx: JobContext) -> JobFuture;
}

/// How much a tenant's runner does at once, and how often it looks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobLimits {
    /// Concurrent job runs per class, across every process of the tenant
    /// (the store counts the class's live job leases) and in this runner.
    pub caps: JobCaps,
    /// The shortest sleep between two passes, and the shortest next delay
    /// a handler gets.
    pub poll_min: Duration,
    /// The longest sleep between two passes, so the runner sees jobs that
    /// another process added or moved.
    pub poll_max: Duration,
    /// How long a stopping runner waits for its runs to release their
    /// leases before it aborts them.
    pub stop_grace: Duration,
}

impl Default for JobLimits {
    fn default() -> Self {
        Self {
            caps: JobCaps::default(),
            poll_min: Duration::from_secs(1),
            poll_max: Duration::from_secs(30),
            stop_grace: DEFAULT_STOP_GRACE,
        }
    }
}

/// The retry delay before attempt `attempt + 1` of a job of `period`: the
/// store's [`intent_store::job_retry_delay`] capped at the period (an hour
/// for a one-shot job), with ±10 % jitter.
#[must_use]
pub fn job_retry_after(attempt: u32, period: Option<Duration>) -> Duration {
    job_retry_after_from(DEFAULT_RETRY_BASE, attempt, period)
}

/// The retry delay before attempt `attempt + 1` of a job with `retry_base`
/// and `period`: [`job_retry_delay_from`] capped at the period (an hour for
/// a one-shot job), with ±10 % jitter.
#[must_use]
pub fn job_retry_after_from(
    retry_base: Duration,
    attempt: u32,
    period: Option<Duration>,
) -> Duration {
    let cap = period.unwrap_or(ONE_SHOT_RETRY_CAP);
    jittered(
        job_retry_delay_from(retry_base, attempt, cap),
        unit_random(),
    )
}

/// `delay` scaled by 0.9 + 0.2 × `unit` (`unit` in 0..=1), at most
/// [`JOB_DELAY_MAX`].
pub(crate) fn jittered(delay: Duration, unit: f64) -> Duration {
    let factor = 0.9 + 0.2 * unit.clamp(0.0, 1.0);
    delay.mul_f64(factor).min(JOB_DELAY_MAX)
}

/// A uniform number in 0..=1; 0.5 (no jitter) if the OS has no randomness.
pub(crate) fn unit_random() -> f64 {
    let mut bytes = [0_u8; 4];
    if getrandom::fill(&mut bytes).is_err() {
        return 0.5;
    }
    f64::from(u32::from_le_bytes(bytes)) / f64::from(u32::MAX)
}

/// The job handlers a test build adds from the environment: the
/// `test.block` kind when `INTENTD_TEST_BLOCK_JOB` names a mode
/// (`test_block`, compiled only with the `test-hooks` feature). Always empty
/// in a build without that feature.
#[must_use]
pub fn test_handlers_from_env() -> Vec<Arc<dyn JobHandler>> {
    #[cfg(any(test, feature = "test-hooks"))]
    {
        test_block::handlers_from_env()
    }
    #[cfg(not(any(test, feature = "test-hooks")))]
    {
        Vec::new()
    }
}

impl Services {
    /// "Run this job now": makes keyed or unkeyed job (`kind`, `key`) due
    /// now, so a run in flight that finishes after this leaves it due now
    /// too ([`intent_store::Store::wake_job`]), and wakes this process's
    /// runner. `false` when the job has no scheduled row.
    ///
    /// # Errors
    ///
    /// As [`intent_store::Store::wake_job`].
    pub async fn wake_job(&self, kind: &str, key: &str) -> Result<bool> {
        let woken = self.store().wake_job(kind, key).await?;
        if woken {
            self.job_wake.notify_one();
        }
        Ok(woken)
    }

    /// Makes job (`kind`, `key`) due within `within` (never later), and
    /// wakes this process's runner ([`intent_store::Store::pull_job_due`]).
    /// `false` when the job has no scheduled row.
    ///
    /// # Errors
    ///
    /// As [`intent_store::Store::pull_job_due`].
    pub async fn pull_job_due(&self, kind: &str, key: &str, within: Duration) -> Result<bool> {
        let pulled = self.store().pull_job_due(kind, key, within).await?;
        if pulled {
            self.job_wake.notify_one();
        }
        Ok(pulled)
    }

    /// Runs job (`kind`, `key`) here and now, as a runner would, when `ready`
    /// says so of its row: under its job lease (counted against `class`'s
    /// default cap for `kind`), with `run`'s store writes guarding the lease,
    /// then records the result and the next due time as the runner does
    /// ([`JobNext`]; an error is a failed attempt). A row `ready` accepts
    /// before its due time is made due under the lease first. For work a
    /// request runs inline whose result it needs (`pr.refreshAutomatic`).
    /// `run` gets the lease's fence and returns the next due time and its
    /// output.
    ///
    /// `Ok(None)` (and `run` never runs) when the row is missing or dead,
    /// `ready` refuses it (asked before the lease and again under it), its
    /// lease is held, or the class is full; also when the lease is lost
    /// during the run, whose result is then not recorded. `keyed` says
    /// whether the run may remove the row ([`JobNext::Remove`]).
    ///
    /// Cancel-safe for the lease: a call dropped anywhere outside its run
    /// (from the acquire's commit to the release) frees the lease in the
    /// background, by the acquire's id ([`HeldRunLease`]). A call dropped
    /// while its run is in flight leaves the lease to lapse by its TTL, so
    /// no other holder starts the job while the run may go on; the row is
    /// due again at its retry time, as for a run that never finished.
    ///
    /// # Errors
    ///
    /// A store error before the run; the run's own error, after it was
    /// recorded as a failed attempt.
    pub(crate) async fn run_job_now<T, F>(
        &self,
        kind: &str,
        key: &str,
        class: JobClass,
        keyed: bool,
        ready: impl Fn(&intent_store::JobStatus) -> bool,
        run: impl FnOnce(LeaseFence) -> F,
    ) -> Result<Option<T>>
    where
        F: Future<Output = Result<(JobNext, T)>>,
    {
        let store = self.store();
        let Some(status) = store.job_status(kind, key).await? else {
            return Ok(None);
        };
        // A cheap first look, so a call whose row is not ready writes no
        // lease; readiness is decided again under the lease below.
        if status.state != JobState::Scheduled || !ready(&status) {
            return Ok(None);
        }
        #[cfg(test)]
        run_now_park::pause(run_now_park::Stage::BeforeLease, kind, key).await;
        let kinds = [kind];
        let cap = JobCap {
            kinds: &kinds,
            cap: JobCaps::default().get(class),
        };
        let id = JobLeaseId::new();
        let mut held = HeldRunLease::new(store, kind, key, id.clone());
        let lease = match store
            .acquire_class_job_lease_as(kind, key, DEFAULT_LEASE_TTL, cap, &id)
            .await
        {
            Ok(Some(lease)) => lease,
            Ok(None) => {
                held.disarm();
                return Ok(None);
            }
            Err(e) => {
                // The acquire may have committed before it failed.
                held.release().await;
                return Err(e);
            }
        };
        #[cfg(test)]
        run_now_park::pause(run_now_park::Stage::AfterAcquire, kind, key).await;
        let keeper = LeaseKeeper::keep(store.clone(), lease);
        let started = {
            let held = keeper.lease().await;
            match held.as_ref() {
                // The first look is stale by now: a run that held the lease
                // may have finished and released it in between, so its
                // finish and next due time decide (the review of #4219).
                Some(lease) => match store.job_status(kind, key).await {
                    Ok(Some(status)) if status.state == JobState::Scheduled && ready(&status) => {
                        let retry_after =
                            job_retry_after(status.attempt.saturating_add(1), status.period);
                        // Under the lease no runner starts the row between
                        // the pull and the start; the start clears the
                        // pull's wake.
                        let due = if status.due_in.is_zero() {
                            Ok(true)
                        } else {
                            store.pull_job_due(kind, key, Duration::ZERO).await
                        };
                        match due {
                            Ok(true) => store.start_job(lease, retry_after).await,
                            Ok(false) => Ok(None),
                            Err(e) => Err(e),
                        }
                    }
                    Ok(_) => Ok(None),
                    Err(e) => Err(e),
                },
                None => Ok(None),
            }
        };
        let started = match started {
            Ok(Some(started)) => started,
            Ok(None) => {
                keeper.release(store).await;
                held.disarm();
                return Ok(None);
            }
            Err(e) => {
                keeper.release(store).await;
                held.disarm();
                return Err(e);
            }
        };
        #[cfg(test)]
        run_now_park::pause(run_now_park::Stage::BeforeRun, kind, key).await;
        // A call dropped while its run is in flight leaves the lease to
        // lapse: no other holder starts the job while the run may go on.
        held.disarm();
        let ran = tokio::select! {
            biased;
            () = keeper.fired() => {
                tracing::info!(kind, key, "job run now: the job lease was lost; the run records nothing");
                return Ok(None);
            }
            ran = keeper.guard_writes(run(keeper.fence())) => ran,
        };
        held.arm();
        let rules = runner::RunRules {
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            keyed,
            next_min: JobLimits::default().poll_min,
            retry_base: DEFAULT_RETRY_BASE,
        };
        let result = runner::result_of(ran.as_ref().map(|(next, _)| *next), &started, rules);
        runner::finish(store, &keeper, kind, result).await;
        keeper.release(store).await;
        held.disarm();
        // The row's next due time moved: a runner sleeping on the old one
        // reads it again.
        self.job_wake.notify_one();
        ran.map(|(_, out)| Some(out))
    }

    /// Wakes this process's runner to read the due rows again: after a
    /// write that added a row due before the runner's next pass (a keyed
    /// resource's insert, whose ensure has no runner notify of its own).
    pub fn notify_job_runner(&self) {
        self.job_wake.notify_one();
    }

    /// The notify [`Self::wake_job`] fires, which the runner waits on.
    pub(crate) fn job_wake(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&*self.job_wake)
    }

    /// Starts this tenant's job runner with `handlers` (one per kind; a
    /// second handler of a kind is ignored) under `limits`; see the
    /// [module docs](self). `None` on a replica, which runs no jobs
    /// ([`Self::refuse_owner_start`]). The runner runs until the settings
    /// task group closes, the tenant's fence fires, or the handle is
    /// aborted.
    #[must_use]
    pub fn spawn_job_runner(
        &self,
        handlers: Vec<Arc<dyn JobHandler>>,
        limits: JobLimits,
    ) -> Option<tokio::task::JoinHandle<()>> {
        if self.refuse_owner_start("spawn_job_runner") {
            return None;
        }
        let hosts_runtimes = self.hosts_runtimes();
        let handlers: Vec<Arc<dyn JobHandler>> = handlers
            .into_iter()
            .filter(|handler| {
                let spec = handler.spec();
                if spec.placement == JobPlacement::RuntimeHost && !hosts_runtimes {
                    tracing::warn!(
                        kind = spec.kind,
                        "job runner: refusing to register a RuntimeHost job kind on a non-host process"
                    );
                    return false;
                }
                true
            })
            .collect();
        let runner = runner::JobRunner::new(self.clone(), handlers, limits);
        Some(intent_core::spawn_daemon(runner.run()))
    }
}
