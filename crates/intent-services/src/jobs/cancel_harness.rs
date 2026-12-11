//! Cancel-at-every-waiting-point test harness for [`JobHandler`]s.
//!
//! Runs a [`JobHandler`] on a real [`Services::spawn_job_runner`] and cancels
//! the handler at its 1st, 2nd, 3rd, … `Poll::Pending` waiting point, one at a
//! time, until an iteration runs to completion. On each cancellation:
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

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use intent_core::Result;
use intent_store::{JobSeed, JobState, JobStatus, Store};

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
    /// Upper bound on waiting points before panicking as an infinite loop.
    pub max_points: usize,
    /// Minimum number of waiting points the handler must hit (defaults to 1,
    /// so a fixture that short-circuits synchronously fails loudly).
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

/// Summary returned by [`sweep_job_handler_cancellations`].
#[derive(Debug)]
pub struct JobCancelReport {
    /// Number of waiting points (`1..=cancelled_points`) cancelled and verified.
    pub cancelled_points: usize,
    /// Result of the final uncanceled run.
    pub final_result: Result<JobNext>,
}

#[derive(Debug)]
enum RunAttemptOutcome {
    Cancelled {
        pending_polls: usize,
    },
    Finished {
        result: Result<JobNext>,
        pending_polls: usize,
    },
}

struct CancelAndClose {
    future: Option<JobFuture>,
    services: Services,
    target_pending: usize,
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
                    });
                // Close settings_tasks now: `run_one` is past its `select!` on
                // this poll, so it will finish recording the result and release
                // its lease, and then the runner will shut down cleanly.
                this.services.settings_tasks.close();
                Poll::Ready(result)
            }
            Poll::Pending => {
                this.pending_seen += 1;
                if this.pending_seen >= this.target_pending {
                    // Drop the inner handler future immediately at this waiting
                    // point before closing settings_tasks so it is never polled
                    // again.
                    this.future = None;
                    *this.outcome.lock().unwrap_or_else(PoisonError::into_inner) =
                        Some(RunAttemptOutcome::Cancelled {
                            pending_polls: this.pending_seen,
                        });
                    this.services.settings_tasks.close();
                }
                Poll::Pending
            }
        }
    }
}

struct CancelAtPendingHandler {
    inner: Arc<dyn JobHandler>,
    target_pending: usize,
    outcome: Arc<Mutex<Option<RunAttemptOutcome>>>,
    started: AtomicBool,
}

impl JobHandler for CancelAtPendingHandler {
    fn spec(&self) -> JobSpec {
        self.inner.spec()
    }

    fn wanted(&self, services: &Services) -> WantedFuture {
        self.inner.wanted(services)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        assert!(
            !self.started.swap(true, Ordering::SeqCst),
            "CancelAtPendingHandler should only be invoked once per iteration"
        );
        let services = ctx.services().clone();
        let inner_fut: JobFuture = Box::pin(intent_store::with_cancel_points(self.inner.run(ctx)));
        Box::pin(CancelAndClose {
            future: Some(inner_fut),
            services,
            target_pending: self.target_pending,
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

/// Runs `handler` through a real [`JobRunner`] and cancels it at every waiting
/// point (`1, 2, 3, …`) until an iteration finishes cleanly.
///
/// After each cancel at waiting point `point`, this helper:
/// 1. Asserts no live non-tenant lease remains on the store.
/// 2. Calls `check_after_cancel(&services, &context, point, job_status)` to
///    verify the job's saved records agree.
/// 3. Spawns a fresh successor runner on the same store, proves it can take
///    and run the job immediately (without waiting for any lease TTL), asserts
///    no live lease remains afterwards, and calls
///    `check_after_recovery(&successor, &context, point)`.
///
/// On the final uncanceled iteration, it asserts no live lease remains and
/// calls `check_after_recovery(&services, &context, 0)`.
///
/// # Panics
///
/// Panics if any invariant fails, if a lease leaks, if a successor cannot take
/// the job immediately, if `min_points` is not met, or if `max_points` is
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
    CheckCancel: FnMut(Services, Arc<Ctx>, usize, Option<JobStatus>) -> CheckCancelFut,
    CheckCancelFut: Future<Output = ()>,
    CheckRecovery: FnMut(Services, Arc<Ctx>, usize) -> CheckRecoveryFut,
    CheckRecoveryFut: Future<Output = ()>,
{
    assert!(config.max_points >= 1, "max_points must be at least 1");
    for target in 1..=config.max_points {
        let case = make_case(target).await;
        let context = Arc::new(case.context);
        let spec = case.handler.spec();
        let kind = spec.kind.clone();
        let key = case.key.clone();
        let store = case.services.store().clone();

        make_job_due_now(&store, &spec, &key).await;

        let outcome = Arc::new(Mutex::new(None));
        let wrapped = Arc::new(CancelAtPendingHandler {
            inner: Arc::clone(&case.handler),
            target_pending: target,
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
                    "runner did not stop for job ({kind}, {key}) at waiting point #{target} \
                     (check wanted() and job row scheduling)"
                )
            })
            .expect("runner task did not panic");
        tokio::time::timeout(step_wait(), case.services.shutdown_settings())
            .await
            .expect("settings drain completes");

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
            "job ({kind}, {key}) at waiting point #{target} leaked live leases: {live_leases:?}"
        );

        let recorded = outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .unwrap_or_else(|| {
                panic!("job ({kind}, {key}) runner exited before invoking handler at #{target}")
            });

        match recorded {
            RunAttemptOutcome::Cancelled { pending_polls } => {
                let status = store.job_status(&kind, &key).await.expect("job_status");
                check_after_cancel(
                    case.services.clone(),
                    Arc::clone(&context),
                    pending_polls,
                    status.clone(),
                )
                .await;

                // Prove a fresh successor runner can take and finish the job
                // immediately, without waiting for any lease TTL.
                let successor = (case.make_successor)(store.clone()).await;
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
                        inner: Arc::clone(&case.handler),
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
                                 cancel at waiting point #{pending_polls}"
                            )
                        })
                        .expect("successor runner task did not panic");
                    tokio::time::timeout(step_wait(), successor.shutdown_settings())
                        .await
                        .expect("successor settings drain completes");
                    assert!(
                        ran.load(Ordering::SeqCst),
                        "successor runner exited without running ({kind}, {key}) after cancel at \
                         #{pending_polls}"
                    );
                    if !config.allow_handler_error {
                        let res = successor_result
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .take()
                            .expect("successor recorded result");
                        assert!(
                            res.is_ok(),
                            "successor run of ({kind}, {key}) failed after cancel at \
                             #{pending_polls}: {res:?}"
                        );
                    }
                    let after_leases = store
                        .live_leases_for_tests()
                        .await
                        .expect("live_leases_for_tests after successor");
                    assert!(
                        after_leases.is_empty(),
                        "successor run of ({kind}, {key}) after cancel at #{pending_polls} \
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
                        panic!(
                            "job lease ({kind}, {key}) remained unavailable after cancel at \
                             #{pending_polls}"
                        )
                    });
                    store
                        .release_lease(lease)
                        .await
                        .expect("release probe lease");
                }

                check_after_recovery(successor, Arc::clone(&context), pending_polls).await;
            }
            RunAttemptOutcome::Finished {
                result,
                pending_polls,
            } => {
                if !config.allow_handler_error {
                    assert!(
                        result.is_ok(),
                        "final uncanceled run of ({kind}, {key}) failed: {result:?}"
                    );
                }
                check_after_recovery(case.services.clone(), Arc::clone(&context), 0).await;
                let cancelled_points = target - 1;
                assert!(
                    cancelled_points >= config.min_points,
                    "job ({kind}, {key}) completed with only {pending_polls} waiting points \
                     (cancelled {cancelled_points}, required min_points={}); make sure the \
                     fixture exercises real async work",
                    config.min_points
                );
                return JobCancelReport {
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
