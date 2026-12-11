//! Cancel-at-every-waiting-point test harness for [`JobHandler`]s.
//!
//! Runs a [`JobHandler`] on a real [`Services::spawn_job_runner`] in two phases:
//!
//! 1. **Stable boundary sweep**: cancels at every instrumented
//!    [`intentd_test_support::cancel_point`] boundary (`1, 2, 3, …`, such as
//!    store write commits and lease acquires/releases) until an iteration runs
//!    to completion, regardless of timing-dependent `Poll::Pending` counts in
//!    earlier async work, and asserts that every boundary observed on the
//!    completed run was cancelled.
//! 2. **Raw `Poll::Pending` sweep**: cancels at every uninstrumented
//!    `Poll::Pending` waiting point (`1, 2, 3, …`) until completion while
//!    observing boundaries to verify none were skipped.
//!
//! On each cancellation:
//!
//! 1. The handler's future is dropped immediately at that waiting point and
//!    `settings_tasks` is closed (the exact production daemon-stop path), so
//!    the runner executes its real shutdown and lease-release path.
//! 2. The harness asserts that no live non-tenant lease remains on the store
//!    ([`Store::live_leases_for_tests`]).
//! 3. Caller-supplied invariants verify that the job's saved records agree.
//! 4. A fresh successor [`Services`] and [`JobRunner`] sharing the same
//!    [`Store`] runs the job immediately (proving no leaked lease blocks
//!    takeover) and caller-supplied recovery invariants verify the result.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use intent_core::Result;
use intent_store::{JobSeed, JobState, JobStatus, Store};
use intentd_test_support::{
    assert_boundaries_covered, CancelPointHandle, CancelPointId, CancelledAt,
};

use super::{
    JobCaps, JobContext, JobFuture, JobHandler, JobLimits, JobNext, JobSpec, WantedFuture,
};
use crate::Services;

/// Default maximum number of waiting points before a sweep aborts as stuck.
pub const DEFAULT_MAX_CANCEL_POINTS: usize = 512;

fn step_wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(20))
}

/// Fast runner limits so cancel-safety sweeps wait on the job, not poll sleeps.
#[must_use]
pub fn fast_runner_limits() -> JobLimits {
    JobLimits {
        caps: JobCaps::all(2),
        poll_min: Duration::from_millis(5),
        poll_max: Duration::from_millis(25),
        stop_grace: Duration::from_secs(5),
    }
}

/// Configuration for [`sweep_job_handler_cancellations`].
#[derive(Debug, Clone, Copy)]
pub struct JobCancelConfig {
    /// Upper bound on waiting points per phase before panicking as an infinite loop.
    pub max_points: usize,
    /// Minimum total cancelled points (stable boundaries + raw pending polls)
    /// the handler must hit (defaults to 1, so a fixture that short-circuits
    /// synchronously fails loudly).
    pub min_points: usize,
    /// Whether the final uncanceled run is allowed to return `Err(_)`.
    pub allow_handler_error: bool,
}

impl Default for JobCancelConfig {
    fn default() -> Self {
        Self {
            max_points: DEFAULT_MAX_CANCEL_POINTS,
            min_points: 1,
            allow_handler_error: false,
        }
    }
}

/// Async factory that builds a fresh successor [`Services`] sharing the same
/// [`Store`] (simulating a replacement daemon taking over after the first
/// stops).
pub type SuccessorFactory =
    Box<dyn Fn(Store) -> Pin<Box<dyn Future<Output = Services> + Send>> + Send + Sync>;

/// Builds a [`SuccessorFactory`] from a synchronous constructor.
#[must_use]
pub fn sync_successor(f: impl Fn(Store) -> Services + Send + Sync + 'static) -> SuccessorFactory {
    Box::new(move |store| {
        let services = f(store);
        Box::pin(async move { services })
    })
}

/// Fresh fixture produced for each iteration of [`sweep_job_handler_cancellations`].
pub struct JobCancelCase<Ctx> {
    /// Services for the runner being cancelled.
    pub services: Services,
    /// Builds a fresh successor `Services` sharing the same `Store` (simulating
    /// a replacement daemon after the first stops).
    pub make_successor: SuccessorFactory,
    /// The production [`JobHandler`] under test.
    pub handler: Arc<dyn JobHandler>,
    /// Key of the job row (`""` for unkeyed jobs; the resource key for keyed jobs).
    pub key: String,
    /// Fixture context (tempdirs, IDs, handles) passed to the check closures.
    pub context: Ctx,
}

/// Point label passed to recovery invariant callbacks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SweepPoint {
    /// Recovery after a cancellation at a stable boundary or raw pending poll.
    Cancelled(CancelledAt),
    /// Check after an uncanceled completion run.
    Uncancelled,
}

impl fmt::Display for SweepPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancelled(at) => write!(f, "{at}"),
            Self::Uncancelled => f.write_str("final"),
        }
    }
}

/// Summary returned by [`sweep_job_handler_cancellations`].
#[derive(Debug)]
pub struct JobCancelReport {
    /// Stable instrumented [`CancelPointId`] boundaries observed on the
    /// completed run and verified cancelled during Phase 1.
    pub covered_boundaries: Vec<CancelPointId>,
    /// Number of raw `Poll::Pending` waiting points cancelled during Phase 2.
    pub cancelled_points: usize,
    /// Result of the final uncanceled run.
    pub final_result: Result<JobNext>,
}

#[derive(Debug, Clone, Copy)]
enum CancelStrategy {
    Boundary(usize),
    PendingPoll(usize),
}

impl fmt::Display for CancelStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Boundary(n) => write!(f, "boundary #{n}"),
            Self::PendingPoll(n) => write!(f, "pending #{n}"),
        }
    }
}

#[derive(Debug)]
enum RunAttemptOutcome {
    Cancelled {
        cancelled_at: CancelledAt,
    },
    Finished {
        result: Result<JobNext>,
        pending_polls: usize,
        observed_points: Vec<CancelPointId>,
    },
}

struct CancelAndClose {
    future: Option<JobFuture>,
    handle: CancelPointHandle,
    strategy: CancelStrategy,
    services: Services,
    pending_seen: usize,
    outcome: Arc<Mutex<Option<RunAttemptOutcome>>>,
}

impl Future for CancelAndClose {
    type Output = Result<JobNext>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let Some(fut) = this.future.as_mut() else {
            return Poll::Pending;
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(result) => {
                this.future = None;
                let summary = match &result {
                    Ok(next) => Ok(*next),
                    Err(e) => Err(intent_core::Error::Internal(e.to_string())),
                };
                *this.outcome.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some(RunAttemptOutcome::Finished {
                        result: summary,
                        pending_polls: this.pending_seen,
                        observed_points: this.handle.seen(),
                    });
                // Close settings_tasks now: `run_one` is past its `select!` on
                // this poll, so it will finish recording the result and release
                // its lease, and then the runner will shut down cleanly.
                this.services.settings_tasks.close();
                Poll::Ready(result)
            }
            Poll::Pending => {
                this.pending_seen += 1;
                let cancel_at = match this.strategy {
                    CancelStrategy::Boundary(_) => {
                        this.handle.triggered().map(CancelledAt::Boundary)
                    }
                    CancelStrategy::PendingPoll(target) if this.pending_seen >= target => {
                        Some(CancelledAt::PendingPoll(this.pending_seen))
                    }
                    CancelStrategy::PendingPoll(_) => None,
                };
                if let Some(cancelled_at) = cancel_at {
                    // Drop the inner handler future immediately at this waiting
                    // point before closing settings_tasks so it is never polled
                    // again.
                    this.future = None;
                    *this.outcome.lock().unwrap_or_else(PoisonError::into_inner) =
                        Some(RunAttemptOutcome::Cancelled { cancelled_at });
                    this.services.settings_tasks.close();
                }
                Poll::Pending
            }
        }
    }
}

struct CancelAtHandler {
    inner: Arc<dyn JobHandler>,
    strategy: CancelStrategy,
    outcome: Arc<Mutex<Option<RunAttemptOutcome>>>,
    started: AtomicBool,
}

impl JobHandler for CancelAtHandler {
    fn spec(&self) -> JobSpec {
        self.inner.spec()
    }

    fn wanted(&self, services: &Services) -> WantedFuture {
        self.inner.wanted(services)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        assert!(
            !self.started.swap(true, Ordering::SeqCst),
            "CancelAtHandler should only be invoked once per iteration"
        );
        let services = ctx.services().clone();
        let handle = match self.strategy {
            CancelStrategy::Boundary(target) => CancelPointHandle::cancel_at(target),
            CancelStrategy::PendingPoll(_) => CancelPointHandle::observe(),
        };
        let scoped_handle = handle.clone();
        let inner = self.inner.run(ctx);
        let inner_fut: JobFuture = Box::pin(async move { scoped_handle.run(inner).await });
        Box::pin(CancelAndClose {
            future: Some(inner_fut),
            handle,
            strategy: self.strategy,
            services,
            pending_seen: 0,
            outcome: Arc::clone(&self.outcome),
        })
    }
}

/// Runs `inner` once on the successor runner, then closes its `settings_tasks`
/// so the successor runner shuts down cleanly after finishing the run.
struct RunOnceSuccessorHandler {
    inner: Arc<dyn JobHandler>,
    ran: Arc<AtomicBool>,
    result: Arc<Mutex<Option<Result<JobNext>>>>,
}

impl JobHandler for RunOnceSuccessorHandler {
    fn spec(&self) -> JobSpec {
        self.inner.spec()
    }

    fn wanted(&self, services: &Services) -> WantedFuture {
        self.inner.wanted(services)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let services = ctx.services().clone();
        let ran = Arc::clone(&self.ran);
        let result_slot = Arc::clone(&self.result);
        let fut = self.inner.run(ctx);
        Box::pin(async move {
            let res = fut.await;
            let summary = match &res {
                Ok(next) => Ok(*next),
                Err(e) => Err(intent_core::Error::Internal(e.to_string())),
            };
            *result_slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(summary);
            ran.store(true, Ordering::SeqCst);
            services.settings_tasks.close();
            res
        })
    }
}

/// Ensures the job row is due immediately so the runner does not sit waiting
/// on `first_delay` or a future schedule.
async fn make_job_due_now(store: &Store, spec: &JobSpec, key: &str) {
    if !spec.keyed {
        store
            .ensure_job(&JobSeed {
                kind: &spec.kind,
                key: &spec.key,
                period: spec.period,
                first_delay: Duration::ZERO,
                payload: spec.payload.as_deref(),
            })
            .await
            .expect("seed job due now");
    }
    if let Some(status) = store.job_status(&spec.kind, key).await.expect("job_status") {
        if status.state == JobState::Scheduled && !status.due_in.is_zero() {
            store.wake_job(&spec.kind, key).await.expect("wake_job");
        }
    }
}

struct AttemptResult<Ctx> {
    services: Services,
    make_successor: SuccessorFactory,
    handler: Arc<dyn JobHandler>,
    context: Arc<Ctx>,
    kind: String,
    key: String,
    store: Store,
    outcome: RunAttemptOutcome,
}

async fn run_one_attempt<Ctx>(
    case: JobCancelCase<Ctx>,
    strategy: CancelStrategy,
) -> AttemptResult<Ctx> {
    let context = Arc::new(case.context);
    let spec = case.handler.spec();
    let kind = spec.kind.clone();
    let key = case.key.clone();
    let store = case.services.store().clone();

    make_job_due_now(&store, &spec, &key).await;

    let outcome = Arc::new(Mutex::new(None));
    let wrapped = Arc::new(CancelAtHandler {
        inner: Arc::clone(&case.handler),
        strategy,
        outcome: Arc::clone(&outcome),
        started: AtomicBool::new(false),
    });
    let runner = case
        .services
        .spawn_job_runner(vec![wrapped as Arc<dyn JobHandler>], fast_runner_limits())
        .expect("owner spawns job runner");

    tokio::time::timeout(step_wait(), runner)
        .await
        .unwrap_or_else(|_| {
            panic!(
                "runner did not stop for job ({kind}, {key}) at {strategy} \
                 (check wanted() and job row scheduling)"
            )
        })
        .expect("runner task did not panic");
    tokio::time::timeout(step_wait(), case.services.shutdown_settings())
        .await
        .expect("settings drain completes");
    // Drain any in-flight SQLite write-worker COMMIT/ROLLBACK queued right
    // before cancellation so `job_status` and `check_after_cancel` read a
    // single consistent post-cancel snapshot.
    tokio::time::timeout(step_wait(), store.quiesce_writes_for_tests())
        .await
        .expect("quiesce_writes_for_tests completes")
        .expect("quiesce_writes_for_tests succeeds");

    // Allow any Drop-spawned `release_lease_by_id` task (e.g. delivery
    // claim guards) to settle; bounded far below lease TTLs so a leaked
    // lease fails instead of lapsing.
    let settle_budget =
        intentd_test_support::test_timeout(Duration::from_secs(2)).min(Duration::from_secs(5));
    let _ = tokio::time::timeout(settle_budget, async {
        loop {
            if store
                .live_leases_for_tests()
                .await
                .expect("live_leases_for_tests")
                .is_empty()
            {
                return;
            }
            // timing-guard: let Drop-spawned lease release tasks finish
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    let live_leases = store
        .live_leases_for_tests()
        .await
        .expect("live_leases_for_tests");
    assert!(
        live_leases.is_empty(),
        "job ({kind}, {key}) at {strategy} leaked live leases: {live_leases:?}"
    );

    let recorded = outcome
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .unwrap_or_else(|| {
            panic!("job ({kind}, {key}) runner exited before invoking handler at {strategy}")
        });

    AttemptResult {
        services: case.services,
        make_successor: case.make_successor,
        handler: case.handler,
        context,
        kind,
        key,
        store,
        outcome: recorded,
    }
}

async fn verify_cancel_and_recovery<
    Ctx,
    CheckCancel,
    CheckCancelFut,
    CheckRecovery,
    CheckRecoveryFut,
>(
    attempt: AttemptResult<Ctx>,
    cancelled_at: CancelledAt,
    config: JobCancelConfig,
    check_after_cancel: &mut CheckCancel,
    check_after_recovery: &mut CheckRecovery,
) where
    CheckCancel: FnMut(Services, Arc<Ctx>, CancelledAt, Option<JobStatus>) -> CheckCancelFut,
    CheckCancelFut: Future<Output = ()>,
    CheckRecovery: FnMut(Services, Arc<Ctx>, SweepPoint) -> CheckRecoveryFut,
    CheckRecoveryFut: Future<Output = ()>,
{
    let AttemptResult {
        services,
        make_successor,
        handler,
        context,
        kind,
        key,
        store,
        ..
    } = attempt;

    let status = store.job_status(&kind, &key).await.expect("job_status");
    check_after_cancel(
        services,
        Arc::clone(&context),
        cancelled_at.clone(),
        status.clone(),
    )
    .await;

    // Prove a fresh successor runner can take and finish the job immediately,
    // without waiting for any lease TTL.
    let successor = (make_successor)(store.clone()).await;
    let row_scheduled = status
        .as_ref()
        .is_some_and(|s| s.state == JobState::Scheduled);
    if row_scheduled {
        successor
            .wake_job(&kind, &key)
            .await
            .expect("wake job for successor");
        let ran = Arc::new(AtomicBool::new(false));
        let successor_result = Arc::new(Mutex::new(None));
        let successor_handler = Arc::new(RunOnceSuccessorHandler {
            inner: Arc::clone(&handler),
            ran: Arc::clone(&ran),
            result: Arc::clone(&successor_result),
        });
        let successor_runner = successor
            .spawn_job_runner(
                vec![successor_handler as Arc<dyn JobHandler>],
                fast_runner_limits(),
            )
            .expect("successor spawns job runner");
        tokio::time::timeout(step_wait(), successor_runner)
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "successor runner did not run ({kind}, {key}) immediately after \
                     cancel at {cancelled_at}"
                )
            })
            .expect("successor runner task did not panic");
        tokio::time::timeout(step_wait(), successor.shutdown_settings())
            .await
            .expect("successor settings drain completes");
        assert!(
            ran.load(Ordering::SeqCst),
            "successor runner exited without running ({kind}, {key}) after cancel at {cancelled_at}"
        );
        if !config.allow_handler_error {
            let res = successor_result
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .expect("successor recorded result");
            assert!(
                res.is_ok(),
                "successor run of ({kind}, {key}) failed after cancel at {cancelled_at}: {res:?}"
            );
        }
        let after_leases = store
            .live_leases_for_tests()
            .await
            .expect("live_leases_for_tests after successor");
        assert!(
            after_leases.is_empty(),
            "successor run of ({kind}, {key}) after cancel at {cancelled_at} \
             leaked live leases: {after_leases:?}"
        );
    } else {
        // The handler itself removed the job row (e.g. atomic finish);
        // still prove another holder can acquire the job lease right now.
        let lease = store
            .acquire_job_lease(&kind, &key, Duration::from_secs(60), 4)
            .await
            .expect("acquire_job_lease probe");
        let lease = lease.unwrap_or_else(|| {
            panic!("job lease ({kind}, {key}) remained unavailable after cancel at {cancelled_at}")
        });
        store
            .release_lease(lease)
            .await
            .expect("release probe lease");
    }

    check_after_recovery(successor, context, SweepPoint::Cancelled(cancelled_at)).await;
}

/// Runs `handler` through a real [`JobRunner`] and cancels it at every stable
/// instrumented boundary (Phase 1) and every raw `Poll::Pending` waiting point
/// (Phase 2) until each phase finishes cleanly.
///
/// After each cancel, this helper:
/// 1. Asserts no live non-tenant lease remains on the store.
/// 2. Calls `check_after_cancel(services, context, cancelled_at, job_status)`
///    to verify the job's saved records agree.
/// 3. Spawns a fresh successor runner on the same store, proves it can take
///    and run the job immediately (without waiting for any lease TTL), asserts
///    no live lease remains afterwards, and calls
///    `check_after_recovery(successor, context, SweepPoint::Cancelled(at))`.
///
/// On each phase's uncanceled completion run, it verifies full coverage of
/// every observed [`CancelPointId`] boundary and calls
/// `check_after_recovery(services, context, SweepPoint::Uncancelled)`.
///
/// # Panics
///
/// Panics if any invariant fails, if a lease leaks, if a successor cannot take
/// the job immediately, if any instrumented boundary is skipped or shifts
/// between iterations, if `min_points` is not met, or if `max_points` is
/// exceeded.
pub async fn sweep_job_handler_cancellations<
    Ctx,
    MkCase,
    MkCaseFut,
    CheckCancel,
    CheckCancelFut,
    CheckRecovery,
    CheckRecoveryFut,
>(
    config: JobCancelConfig,
    mut make_case: MkCase,
    mut check_after_cancel: CheckCancel,
    mut check_after_recovery: CheckRecovery,
) -> JobCancelReport
where
    MkCase: FnMut(usize) -> MkCaseFut,
    MkCaseFut: Future<Output = JobCancelCase<Ctx>>,
    CheckCancel: FnMut(Services, Arc<Ctx>, CancelledAt, Option<JobStatus>) -> CheckCancelFut,
    CheckCancelFut: Future<Output = ()>,
    CheckRecovery: FnMut(Services, Arc<Ctx>, SweepPoint) -> CheckRecoveryFut,
    CheckRecoveryFut: Future<Output = ()>,
{
    assert!(config.max_points >= 1, "max_points must be at least 1");
    let mut step_index = 1usize;

    // Phase 1: sweep every stable instrumented cancel_point boundary.
    let mut cancelled_boundaries = Vec::new();
    let mut covered_boundaries = None;
    for target in 1..=config.max_points {
        let case = make_case(step_index).await;
        step_index += 1;
        let attempt = run_one_attempt(case, CancelStrategy::Boundary(target)).await;
        match attempt.outcome {
            RunAttemptOutcome::Cancelled { ref cancelled_at } => {
                let cancelled_at = cancelled_at.clone();
                if let CancelledAt::Boundary(ref point) = cancelled_at {
                    cancelled_boundaries.push(point.clone());
                }
                verify_cancel_and_recovery(
                    attempt,
                    cancelled_at,
                    config,
                    &mut check_after_cancel,
                    &mut check_after_recovery,
                )
                .await;
            }
            RunAttemptOutcome::Finished {
                result,
                observed_points,
                ..
            } => {
                if !config.allow_handler_error {
                    assert!(
                        result.is_ok(),
                        "uncanceled boundary-sweep run of ({}, {}) failed: {result:?}",
                        attempt.kind,
                        attempt.key
                    );
                }
                assert_boundaries_covered(
                    &format!("job ({}, {})", attempt.kind, attempt.key),
                    &cancelled_boundaries,
                    &observed_points,
                );
                check_after_recovery(attempt.services, attempt.context, SweepPoint::Uncancelled)
                    .await;
                covered_boundaries = Some(observed_points);
                break;
            }
        }
    }
    let covered_boundaries = covered_boundaries.unwrap_or_else(|| {
        panic!(
            "stable boundary sweep exceeded max_points ({}) without the job finishing",
            config.max_points
        )
    });

    // Phase 2: sweep every raw Poll::Pending waiting point, verifying that
    // every observed boundary was already covered in Phase 1.
    for target in 1..=config.max_points {
        let case = make_case(step_index).await;
        step_index += 1;
        let attempt = run_one_attempt(case, CancelStrategy::PendingPoll(target)).await;
        match attempt.outcome {
            RunAttemptOutcome::Cancelled { ref cancelled_at } => {
                let cancelled_at = cancelled_at.clone();
                verify_cancel_and_recovery(
                    attempt,
                    cancelled_at,
                    config,
                    &mut check_after_cancel,
                    &mut check_after_recovery,
                )
                .await;
            }
            RunAttemptOutcome::Finished {
                result,
                pending_polls,
                observed_points,
            } => {
                if !config.allow_handler_error {
                    assert!(
                        result.is_ok(),
                        "final uncanceled run of ({}, {}) failed: {result:?}",
                        attempt.kind,
                        attempt.key
                    );
                }
                assert_boundaries_covered(
                    &format!(
                        "job ({}, {}) (raw-pending verification)",
                        attempt.kind, attempt.key
                    ),
                    &covered_boundaries,
                    &observed_points,
                );
                check_after_recovery(attempt.services, attempt.context, SweepPoint::Uncancelled)
                    .await;
                let cancelled_points = target - 1;
                let total_cancelled = covered_boundaries.len() + cancelled_points;
                assert!(
                    total_cancelled >= config.min_points,
                    "job ({}, {}) completed with {} stable boundaries and {pending_polls} raw \
                     pending polls (total cancelled {total_cancelled}, required min_points={}); \
                     make sure the fixture exercises real async work",
                    attempt.kind,
                    attempt.key,
                    covered_boundaries.len(),
                    config.min_points
                );
                return JobCancelReport {
                    covered_boundaries,
                    cancelled_points,
                    final_result: result,
                };
            }
        }
    }
    panic!(
        "cancel sweep exceeded max_points ({}) without the job finishing",
        config.max_points
    );
}
