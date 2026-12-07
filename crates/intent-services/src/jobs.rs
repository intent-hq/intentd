//! The job runner: runs a tenant's background jobs, the rows of the
//! store's `job` table ([`intent_store::Store::ensure_job`] and the rest of
//! `job_repo`), one run at a time per (`kind`, `key`) across every process
//! of the tenant.
//!
//! A [`JobHandler`] names its job ([`JobSpec`]) and does one run. The
//! runner ([`Services::spawn_job_runner`]) seeds every handler's job that
//! the handler wants on this start ([`JobHandler::wanted`]), first reviving
//! a dead one-shot job whose spec asks for it ([`JobSpec::revive_dead`]),
//! then in each pass:
//!
//! 1. reads the due jobs of its kinds, the oldest due first (due rows of
//!    other kinds, such as a retired kind, never fill the list);
//! 2. for each job it has a free local slot for, acquires the job lease
//!    (`None` while another run holds it, or while the tenant holds
//!    [`JobLimits::tenant_cap`] job leases in any process) and keeps it
//!    renewed ([`LeaseKeeper`]);
//! 3. starts the run under the lease, which makes the job due again at its
//!    retry time should the run never finish (a crash, a lost lease, a
//!    stop);
//! 4. runs the handler on the settings task group, inside the lease's write
//!    guard, and records the result and the next due time;
//! 5. sleeps until the next job is due, between [`JobLimits::poll_min`] and
//!    [`JobLimits::poll_max`] (another process may add or move jobs), or
//!    until a run ends. While a due job is left untaken (its lease held,
//!    or the tenant cap full), it sleeps until the tenant's earliest live
//!    job lease lapses instead, in the same bounds, so a killed runner's
//!    job is taken soon after its lease lapses.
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
//! - A lease the stopped pass had just acquired is released too. A lease
//!   lapses by its TTL instead when the stop cuts short its acquire, its
//!   release, or a result write in the pass.
//! - An abort (`JoinHandle::abort`): the runs are aborted with it, and
//!   their leases lapse. A graceful stop of a tenant runtime
//!   (`intent_app::tenant::JobRunnerSlot::stop`) closes the settings task
//!   group first and waits for the runner to end on its own, aborting it
//!   only past its own worst case (twice [`JobLimits::stop_grace`], plus a
//!   margin), so the next owner takes its jobs at once. The fence's stop aborts the runner
//!   (the fence refuses the releases anyway), so a run in flight then
//!   holds its job lease, and one of the tenant's [`JobLimits::tenant_cap`]
//!   places, until its TTL.
//! - A tenant that is not open (`TenantClosed`): the runner takes no job,
//!   logs that at INFO once, and polls every [`JobLimits::poll_max`] until
//!   the tenant opens again.
//! - A lost job lease: its handler is dropped and records nothing.
//!
//! A replica never runs jobs: [`Services::spawn_job_runner`] refuses to
//! start there ([`Services::refuse_owner_start`]).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use intent_core::Result;
use intent_store::{job_retry_delay, JobRun, JobSeed, LeaseFence, JOB_DELAY_MAX};

use crate::Services;

mod runner;
#[cfg(any(test, feature = "test-hooks"))]
pub mod test_block;
#[cfg(test)]
mod tests;

/// The lease TTL of a job run: renewed at half of it, and the bound on how
/// long a killed runner's job waits before another runner may take it.
pub const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(60);

/// How many runs of a one-shot job may fail or never finish before it goes
/// dead.
pub const DEFAULT_MAX_ATTEMPTS: u32 = 5;

/// The retry cap of a one-shot job (a periodic job's is its period).
const ONE_SHOT_RETRY_CAP: Duration = Duration::from_secs(3600);

/// The default [`JobLimits::stop_grace`].
pub const DEFAULT_STOP_GRACE: Duration = Duration::from_secs(5);

/// One run of a job: its result is the next delay.
pub type JobFuture = Pin<Box<dyn Future<Output = Result<JobNext>> + Send>>;

/// Whether a runner seeds and runs a handler's job ([`JobHandler::wanted`]).
pub type WantedFuture = Pin<Box<dyn Future<Output = bool> + Send>>;

/// The job a handler runs. A (`kind`, `key`) keeps its one-shot or periodic
/// shape for good; a job whose shape changes takes a new kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobSpec {
    /// What the work is, for example `store.event-retention`.
    pub kind: String,
    /// Which unit of `kind`; `""` for one-per-tenant work.
    pub key: String,
    /// The default time from a success to the next run; `None` for a
    /// one-shot job, whose row goes on success.
    pub period: Option<Duration>,
    /// The time from seeding the row to its first run. A row that exists
    /// keeps its due time.
    pub first_delay: Duration,
    /// The job lease's TTL.
    pub lease_ttl: Duration,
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
            period: None,
            first_delay: Duration::ZERO,
            lease_ttl: DEFAULT_LEASE_TTL,
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            payload: None,
            revive_dead: false,
        }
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
}

/// What a run gets: the services, the run the store started, and the job
/// lease's fence.
pub struct JobContext {
    services: Services,
    run: JobRun,
    fence: LeaseFence,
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
    /// Concurrent job runs of the tenant across every process (the store
    /// counts live job leases) and in this runner.
    pub tenant_cap: u32,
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
            tenant_cap: 2,
            poll_min: Duration::from_secs(1),
            poll_max: Duration::from_secs(30),
            stop_grace: DEFAULT_STOP_GRACE,
        }
    }
}

/// The retry delay before attempt `attempt + 1` of a job of `period`: the
/// store's [`job_retry_delay`] capped at the period (an hour for a one-shot
/// job), with ±10 % jitter.
#[must_use]
pub fn job_retry_after(attempt: u32, period: Option<Duration>) -> Duration {
    let cap = period.unwrap_or(ONE_SHOT_RETRY_CAP);
    jittered(job_retry_delay(attempt, cap), unit_random())
}

/// `delay` scaled by 0.9 + 0.2 × `unit` (`unit` in 0..=1), at most
/// [`JOB_DELAY_MAX`].
pub(crate) fn jittered(delay: Duration, unit: f64) -> Duration {
    let factor = 0.9 + 0.2 * unit.clamp(0.0, 1.0);
    delay.mul_f64(factor).min(JOB_DELAY_MAX)
}

/// A uniform number in 0..=1; 0.5 (no jitter) if the OS has no randomness.
fn unit_random() -> f64 {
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
        let runner = runner::JobRunner::new(self.clone(), handlers, limits);
        Some(intent_core::spawn_daemon(runner.run()))
    }
}
