//! Cancel an async operation at every stable instrumented boundary and every
//! waiting point (`Poll::Pending`), one at a time, until it finishes.
//!
//! When a daemon stops, Tokio drops every in-flight future at its current
//! `.await`. Bugs that leak a lease or split a multi-write update only surface
//! when cancellation lands at a specific `.await`.
//!
//! Counting only raw `Poll::Pending` ordinals is vulnerable to timing jitter in
//! earlier async operations (for example `SQLite` worker-thread replies whose
//! pending count varies between runs): an earlier run can spend target `k` on
//! an extra pending poll and run `k + 1` can finish faster without ever
//! cancelling a later commit or lease-release boundary.
//!
//! To eliminate that blind spot, [`cancel_point`] marks stable, named
//! boundaries (such as immediately after a store write commit or before/after a
//! lease acquire or release). [`cancel_at_point`] targets the `n`-th
//! instrumented boundary directly, ignoring variable `Poll::Pending` counts in
//! earlier async work, and [`sweep_cancel_points`] runs two phases:
//!
//! 1. **Stable boundary sweep**: cancels at every [`cancel_point`] ordinal
//!    `1, 2, …` until the operation completes and verifies with
//!    [`assert_boundaries_covered`] that every boundary observed on the
//!    completed run was cancelled.
//! 2. **Raw `Poll::Pending` sweep**: cancels at every uninstrumented
//!    `Poll::Pending` `1, 2, …` until completion while observing [`cancel_point`]
//!    boundaries to confirm none were missed.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

/// Stable identity of an instrumented [`cancel_point`] boundary reached during
/// an async operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelPointId {
    /// 1-indexed occurrence ordinal of this boundary within the run.
    pub ordinal: usize,
    /// Static label naming the boundary (for example `"store.write_txn.after"`).
    pub label: &'static str,
}

impl fmt::Display for CancelPointId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "boundary {} ({})", self.ordinal, self.label)
    }
}

/// Identifies the waiting point at which an iteration was cancelled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelledAt {
    /// Cancelled at a stable instrumented [`cancel_point`] boundary.
    Boundary(CancelPointId),
    /// Cancelled at a raw `Poll::Pending` suspension (`1`-indexed).
    PendingPoll(usize),
}

impl fmt::Display for CancelledAt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Boundary(id) => write!(f, "{id}"),
            Self::PendingPoll(n) => write!(f, "pending {n}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PointMode {
    ObserveOnly,
    CancelAt(usize),
}

#[derive(Debug)]
struct PointTracker {
    mode: PointMode,
    seen: Vec<CancelPointId>,
    triggered: Option<CancelPointId>,
}

tokio::task_local! {
    static CANCEL_POINTS: Arc<Mutex<PointTracker>>;
}

/// Handle for a task-local [`cancel_point`] scope, used by harnesses that
/// drive a future directly inside `Future::poll`.
#[derive(Clone, Debug)]
pub struct CancelPointHandle {
    tracker: Arc<Mutex<PointTracker>>,
}

impl CancelPointHandle {
    /// Creates a handle that observes all [`cancel_point`] boundaries without
    /// triggering cancellation.
    #[must_use]
    pub fn observe() -> Self {
        Self {
            tracker: Arc::new(Mutex::new(PointTracker {
                mode: PointMode::ObserveOnly,
                seen: Vec::new(),
                triggered: None,
            })),
        }
    }

    /// Creates a handle that triggers cancellation at the 1-indexed
    /// instrumented boundary `target_ordinal`.
    ///
    /// # Panics
    ///
    /// Panics if `target_ordinal == 0`.
    #[must_use]
    #[track_caller]
    pub fn cancel_at(target_ordinal: usize) -> Self {
        assert!(target_ordinal >= 1, "target_ordinal must be at least 1");
        Self {
            tracker: Arc::new(Mutex::new(PointTracker {
                mode: PointMode::CancelAt(target_ordinal),
                seen: Vec::new(),
                triggered: None,
            })),
        }
    }

    /// Runs `future` inside this handle's task-local [`cancel_point`] scope.
    pub async fn run<F: Future>(&self, future: F) -> F::Output {
        CANCEL_POINTS.scope(Arc::clone(&self.tracker), future).await
    }

    /// Returns the boundary that triggered cancellation, if any.
    #[must_use]
    pub fn triggered(&self) -> Option<CancelPointId> {
        self.tracker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .triggered
            .clone()
    }

    /// Returns every instrumented boundary seen so far in this scope.
    #[must_use]
    pub fn seen(&self) -> Vec<CancelPointId> {
        self.tracker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .seen
            .clone()
    }
}

/// Marks a stable cancellation boundary (for example immediately after a store
/// write commit or before/after a lease acquire or release).
///
/// Outside a [`cancel_at_point`] or [`CancelPointHandle::run`] scope this is a
/// no-op. Inside a targeted cancel scope, hitting the targeted 1-indexed
/// boundary ordinal records the boundary as triggered and suspends immediately
/// so the enclosing driver drops the future right here without polling past it
/// — regardless of how many timing-dependent `Poll::Pending` results earlier
/// async operations produced.
pub async fn cancel_point(label: &'static str) {
    let should_pend = CANCEL_POINTS
        .try_with(|tracker| {
            let mut guard = tracker.lock().unwrap_or_else(PoisonError::into_inner);
            let ordinal = guard.seen.len() + 1;
            let point = CancelPointId { ordinal, label };
            guard.seen.push(point.clone());
            match guard.mode {
                PointMode::CancelAt(target) if ordinal == target => {
                    guard.triggered = Some(point);
                    true
                }
                PointMode::ObserveOnly | PointMode::CancelAt(_) => false,
            }
        })
        .unwrap_or(false);

    if should_pend {
        std::future::pending::<()>().await;
    }
}

/// Verifies that every instrumented boundary observed on a completed run was
/// cancelled at the exact same ordinal and label during the boundary sweep.
///
/// # Panics
///
/// Panics if any observed boundary was skipped or shifted between iterations.
#[track_caller]
pub fn assert_boundaries_covered(
    context: &str,
    cancelled: &[CancelPointId],
    observed: &[CancelPointId],
) {
    assert_eq!(
        cancelled, observed,
        "{context}: stable cancel-point coverage mismatch\n  cancelled: {cancelled:?}\n  observed:  {observed:?}"
    );
}

/// Outcome of polling a future under [`cancel_at_point`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelPointOutcome<T> {
    /// The future reached the targeted instrumented [`cancel_point`] boundary
    /// and was dropped immediately without being polled again.
    Cancelled { point: CancelPointId },
    /// The future completed before reaching the targeted boundary ordinal,
    /// observing `observed_points` along the way.
    Finished {
        output: T,
        observed_points: Vec<CancelPointId>,
    },
}

/// Future returned by [`cancel_at_point`].
pub struct CancelAtPoint<F: Future> {
    future: Option<Pin<Box<dyn Future<Output = F::Output> + Send>>>,
    handle: CancelPointHandle,
}

impl<F: Future> Unpin for CancelAtPoint<F> {}

impl<F: Future> Future for CancelAtPoint<F> {
    type Output = CancelPointOutcome<F::Output>;

    // track-caller: allow — Future::poll trait method cannot carry #[track_caller]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let Some(fut) = this.future.as_mut() else {
            panic!("CancelAtPoint polled after completion");
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(output) => {
                this.future = None;
                Poll::Ready(CancelPointOutcome::Finished {
                    output,
                    observed_points: this.handle.seen(),
                })
            }
            Poll::Pending => {
                if let Some(point) = this.handle.triggered() {
                    this.future = None;
                    Poll::Ready(CancelPointOutcome::Cancelled { point })
                } else {
                    Poll::Pending
                }
            }
        }
    }
}

/// Polls `future` inside a task-local [`cancel_point`] scope, dropping it
/// immediately upon reaching its `target_ordinal`-th instrumented boundary
/// (`1`-indexed), regardless of how many `Poll::Pending` suspensions earlier
/// async work produced.
///
/// # Panics
///
/// Panics if `target_ordinal == 0`.
#[track_caller]
pub fn cancel_at_point<F>(future: F, target_ordinal: usize) -> CancelAtPoint<F>
where
    F: Future + Send + 'static,
{
    let handle = CancelPointHandle::cancel_at(target_ordinal);
    let scoped = {
        let h = handle.clone();
        async move { h.run(future).await }
    };
    CancelAtPoint {
        future: Some(Box::pin(scoped)),
        handle,
    }
}

/// Non-`Send`-compatible variant of [`cancel_at_point`] for futures that borrow
/// local state on the current task (such as `runner.pass()` or `run_job_now`).
pub struct CancelAtPointLocal<'a, T> {
    future: Option<Pin<Box<dyn Future<Output = T> + 'a>>>,
    handle: CancelPointHandle,
}

impl<T> Unpin for CancelAtPointLocal<'_, T> {}

impl<T> Future for CancelAtPointLocal<'_, T> {
    type Output = CancelPointOutcome<T>;

    // track-caller: allow — Future::poll trait method cannot carry #[track_caller]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let Some(fut) = this.future.as_mut() else {
            panic!("CancelAtPointLocal polled after completion");
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(output) => {
                this.future = None;
                Poll::Ready(CancelPointOutcome::Finished {
                    output,
                    observed_points: this.handle.seen(),
                })
            }
            Poll::Pending => {
                if let Some(point) = this.handle.triggered() {
                    this.future = None;
                    Poll::Ready(CancelPointOutcome::Cancelled { point })
                } else {
                    Poll::Pending
                }
            }
        }
    }
}

/// Polls a borrowed or `!Send` `future` inside a task-local [`cancel_point`]
/// scope, dropping it immediately upon reaching its `target_ordinal`-th
/// instrumented boundary (`1`-indexed).
///
/// # Panics
///
/// Panics if `target_ordinal == 0`.
#[track_caller]
pub fn cancel_at_point_local<'a, F>(
    future: F,
    target_ordinal: usize,
) -> CancelAtPointLocal<'a, F::Output>
where
    F: Future + 'a,
{
    let handle = CancelPointHandle::cancel_at(target_ordinal);
    let scoped = {
        let h = handle.clone();
        async move { h.run(future).await }
    };
    CancelAtPointLocal {
        future: Some(Box::pin(scoped)),
        handle,
    }
}

/// Outcome of polling a future under [`cancel_after_pending`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOutcome<T> {
    /// The future suspended `pending_polls` times and was dropped immediately
    /// at that waiting point without being polled again.
    Cancelled { pending_polls: usize },
    /// The future completed before hitting the target waiting point, after
    /// `pending_polls` suspensions.
    Finished { output: T, pending_polls: usize },
}

/// Future returned by [`cancel_after_pending`].
pub struct CancelAfterPending<F> {
    future: Option<Pin<Box<F>>>,
    target_pending: usize,
    pending_seen: usize,
}

impl<F> Unpin for CancelAfterPending<F> {}

impl<F: Future> Future for CancelAfterPending<F> {
    type Output = CancelOutcome<F::Output>;

    // track-caller: allow — Future::poll trait method cannot carry #[track_caller]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let Some(fut) = this.future.as_mut() else {
            panic!("CancelAfterPending polled after completion");
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(output) => {
                this.future = None;
                Poll::Ready(CancelOutcome::Finished {
                    output,
                    pending_polls: this.pending_seen,
                })
            }
            Poll::Pending => {
                this.pending_seen += 1;
                if this.pending_seen >= this.target_pending {
                    this.future = None;
                    Poll::Ready(CancelOutcome::Cancelled {
                        pending_polls: this.pending_seen,
                    })
                } else {
                    Poll::Pending
                }
            }
        }
    }
}

/// Polls `future`, dropping it immediately on its `target_pending`-th
/// `Poll::Pending` (1-indexed: `1` cancels at the very first waiting point).
///
/// # Panics
///
/// Panics if `target_pending == 0`.
#[track_caller]
pub fn cancel_after_pending<F: Future>(future: F, target_pending: usize) -> CancelAfterPending<F> {
    assert!(target_pending >= 1, "target_pending must be at least 1");
    CancelAfterPending {
        future: Some(Box::pin(future)),
        target_pending,
        pending_seen: 0,
    }
}

/// Summary returned by [`sweep_cancel_points`] once both phases finish.
#[derive(Debug)]
pub struct CancelSweepReport<S, T> {
    /// Stable instrumented [`cancel_point`] boundaries observed on the
    /// completed run and verified cancelled during Phase 1.
    pub covered_boundaries: Vec<CancelPointId>,
    /// Number of raw `Poll::Pending` waiting points cancelled during Phase 2.
    pub cancelled_points: usize,
    /// State produced by the final iteration that ran to completion.
    pub final_state: S,
    /// Output returned by the final iteration.
    pub final_output: T,
}

/// Sweeps every stable instrumented [`cancel_point`] boundary (Phase 1) and
/// then every raw `Poll::Pending` waiting point (Phase 2), calling
/// `after_cancel` after each cancel until an iteration completes.
///
/// Phase 1 guarantees every instrumented boundary observed on the completed
/// run is cancelled even when earlier async operations have timing-dependent
/// `Poll::Pending` counts across iterations. Phase 2 additionally sweeps
/// uninstrumented `.await` points and re-checks that no new instrumented
/// boundary appeared uncovered.
///
/// # Panics
///
/// Panics if `max_points == 0`, if any instrumented boundary is skipped or
/// shifts between iterations, or if either phase exceeds `max_points`.
pub async fn sweep_cancel_points<S, Fut, MkStep, MkStepFut, Check, CheckFut>(
    max_points: usize,
    mut make_step: MkStep,
    mut after_cancel: Check,
) -> CancelSweepReport<S, Fut::Output>
where
    Fut: Future,
    MkStep: FnMut(usize) -> MkStepFut,
    MkStepFut: Future<Output = (S, Fut)>,
    Check: FnMut(S, CancelledAt) -> CheckFut,
    CheckFut: Future<Output = ()>,
{
    assert!(max_points >= 1, "max_points must be at least 1");
    let mut step_index = 1usize;

    // Phase 1: stable instrumented cancel_point boundaries.
    let mut cancelled_boundaries = Vec::new();
    let mut covered_boundaries = None;
    for target in 1..=max_points {
        let (state, fut) = make_step(step_index).await;
        step_index += 1;
        match cancel_at_point_local(fut, target).await {
            CancelPointOutcome::Cancelled { point } => {
                cancelled_boundaries.push(point.clone());
                after_cancel(state, CancelledAt::Boundary(point)).await;
            }
            CancelPointOutcome::Finished {
                observed_points, ..
            } => {
                assert_boundaries_covered(
                    "sweep_cancel_points",
                    &cancelled_boundaries,
                    &observed_points,
                );
                covered_boundaries = Some(observed_points);
                break;
            }
        }
    }
    let covered_boundaries = covered_boundaries.unwrap_or_else(|| {
        panic!(
            "stable boundary sweep exceeded max_points ({max_points}) without the future \
             finishing; increase max_points or check for an unbounded loop"
        )
    });

    // Phase 2: raw Poll::Pending sweep (observing boundaries without injecting
    // synthetic yields, and verifying no uncovered boundary appeared).
    for target in 1..=max_points {
        let (state, fut) = make_step(step_index).await;
        step_index += 1;
        let handle = CancelPointHandle::observe();
        match cancel_after_pending(handle.run(fut), target).await {
            CancelOutcome::Cancelled { pending_polls } => {
                after_cancel(state, CancelledAt::PendingPoll(pending_polls)).await;
            }
            CancelOutcome::Finished { output, .. } => {
                let phase2_observed = handle.seen();
                assert_boundaries_covered(
                    "sweep_cancel_points (raw-pending verification)",
                    &covered_boundaries,
                    &phase2_observed,
                );
                return CancelSweepReport {
                    covered_boundaries,
                    cancelled_points: target - 1,
                    final_state: state,
                    final_output: output,
                };
            }
        }
    }
    panic!(
        "cancel sweep exceeded max_points ({max_points}) without the future finishing; \
         increase max_points or check for an unbounded wait"
    );
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    use super::*;

    struct DropCounter(Arc<AtomicUsize>);

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn cancels_at_each_pending_poll_and_drops_immediately() {
        let mut observed = Vec::new();
        let report = sweep_cancel_points(
            16,
            |_| async {
                let stage = Arc::new(AtomicUsize::new(0));
                let drops = Arc::new(AtomicUsize::new(0));
                let s = Arc::clone(&stage);
                let d = Arc::clone(&drops);
                let fut = async move {
                    let _guard = DropCounter(d);
                    s.store(1, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                    s.store(2, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                    s.store(3, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                    s.store(4, Ordering::SeqCst);
                    42_u32
                };
                ((stage, drops), fut)
            },
            |(stage, drops), cancelled_at| {
                let reached = stage.load(Ordering::SeqCst);
                let dropped = drops.load(Ordering::SeqCst);
                observed.push((cancelled_at, reached, dropped));
                async {}
            },
        )
        .await;

        assert!(report.covered_boundaries.is_empty());
        assert_eq!(report.cancelled_points, 3);
        assert_eq!(report.final_output, 42);
        assert_eq!(report.final_state.0.load(Ordering::SeqCst), 4);
        assert_eq!(report.final_state.1.load(Ordering::SeqCst), 1);
        assert_eq!(
            observed,
            vec![
                (CancelledAt::PendingPoll(1), 1, 1),
                (CancelledAt::PendingPoll(2), 2, 1),
                (CancelledAt::PendingPoll(3), 3, 1),
            ]
        );
    }

    #[tokio::test]
    async fn zero_pending_future_finishes_on_first_iteration() {
        let report = sweep_cancel_points(
            8,
            |_| async { ((), std::future::ready("done")) },
            |(), _| async { panic!("should not cancel") },
        )
        .await;
        assert!(report.covered_boundaries.is_empty());
        assert_eq!(report.cancelled_points, 0);
        assert_eq!(report.final_output, "done");
    }

    /// Regression (PR #4335 review): when an early async operation's
    /// `Poll::Pending` count varies across iterations (e.g. 3 pending polls on
    /// early runs, dropping to 1 on later runs), a raw pending-count sweep
    /// terminates on the faster run without ever cancelling a later
    /// cancellation-sensitive boundary. Stable [`cancel_point`] boundaries must
    /// still be cancelled deterministically regardless of earlier jitter.
    #[tokio::test]
    async fn sweeps_late_cancel_point_even_when_early_pending_count_varies() {
        let run_index = Arc::new(AtomicUsize::new(0));
        let cancelled_at_commit = Arc::new(AtomicBool::new(false));
        let cancelled_at_release = Arc::new(AtomicBool::new(false));

        let report = sweep_cancel_points(
            32,
            |_| {
                let idx = run_index.fetch_add(1, Ordering::SeqCst);
                async move {
                    // Simulate timing-dependent SQL worker replies: 3 pending
                    // polls on runs 0..2, then 1 pending poll on later runs.
                    let early_pends = if idx < 2 { 3 } else { 1 };
                    let stage = Arc::new(AtomicUsize::new(0));
                    let drops = Arc::new(AtomicUsize::new(0));
                    let s = Arc::clone(&stage);
                    let d = Arc::clone(&drops);
                    let fut = async move {
                        let _guard = DropCounter(d);
                        for _ in 0..early_pends {
                            tokio::task::yield_now().await;
                        }
                        s.store(1, Ordering::SeqCst);
                        cancel_point("commit_boundary").await;
                        s.store(2, Ordering::SeqCst);
                        cancel_point("lease_release_boundary").await;
                        s.store(3, Ordering::SeqCst);
                        "done"
                    };
                    ((stage, drops), fut)
                }
            },
            |(stage, drops), cancelled_at| {
                let commit_flag = Arc::clone(&cancelled_at_commit);
                let release_flag = Arc::clone(&cancelled_at_release);
                async move {
                    assert_eq!(
                        drops.load(Ordering::SeqCst),
                        1,
                        "inner future must drop immediately at {cancelled_at}"
                    );
                    if let CancelledAt::Boundary(point) = cancelled_at {
                        match point.label {
                            "commit_boundary" => {
                                assert_eq!(stage.load(Ordering::SeqCst), 1);
                                commit_flag.store(true, Ordering::SeqCst);
                            }
                            "lease_release_boundary" => {
                                assert_eq!(stage.load(Ordering::SeqCst), 2);
                                release_flag.store(true, Ordering::SeqCst);
                            }
                            other => panic!("unexpected boundary label {other}"),
                        }
                    }
                }
            },
        )
        .await;

        assert!(
            cancelled_at_commit.load(Ordering::SeqCst),
            "commit_boundary must be cancelled despite variable early Poll::Pending counts"
        );
        assert!(
            cancelled_at_release.load(Ordering::SeqCst),
            "lease_release_boundary must be cancelled despite variable early Poll::Pending counts"
        );
        assert_eq!(
            report.covered_boundaries,
            vec![
                CancelPointId {
                    ordinal: 1,
                    label: "commit_boundary",
                },
                CancelPointId {
                    ordinal: 2,
                    label: "lease_release_boundary",
                },
            ]
        );
        assert_eq!(report.final_output, "done");
    }
}
