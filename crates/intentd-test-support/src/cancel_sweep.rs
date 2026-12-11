//! Cancel an async operation at every waiting point (`Poll::Pending`), one at
//! a time, until it finishes.
//!
//! When a daemon stops, Tokio drops every in-flight future at its current
//! `.await`. Bugs that leak a lease or split a multi-write update only surface
//! when cancellation lands at a specific `.await`. Polling a future through
//! [`cancel_after_pending`] (or sweeping every point with
//! [`sweep_cancel_points`]) hits the 1st, 2nd, 3rd, … `Poll::Pending`
//! deterministically, dropping the inner future right there before running
//! post-cancel invariants.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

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

/// Summary returned by [`sweep_cancel_points`] once the operation finishes.
#[derive(Debug)]
pub struct CancelSweepReport<S, T> {
    /// Number of waiting points (`1..=cancelled_points`) at which the
    /// operation was cancelled and verified.
    pub cancelled_points: usize,
    /// State produced by the final iteration that ran to completion.
    pub final_state: S,
    /// Output returned by the final iteration.
    pub final_output: T,
}

/// Sweeps `target_pending = 1, 2, 3, …` up to `max_points`, cancelling the
/// future produced by `make_step` at each waiting point and running
/// `after_cancel` on the state after each cancel, until an iteration completes.
///
/// # Panics
///
/// Panics if `max_points == 0` or if the operation still does not finish after
/// `max_points` waiting points.
pub async fn sweep_cancel_points<S, Fut, MkStep, MkStepFut, Check, CheckFut>(
    max_points: usize,
    mut make_step: MkStep,
    mut after_cancel: Check,
) -> CancelSweepReport<S, Fut::Output>
where
    Fut: Future,
    MkStep: FnMut(usize) -> MkStepFut,
    MkStepFut: Future<Output = (S, Fut)>,
    Check: FnMut(S, usize) -> CheckFut,
    CheckFut: Future<Output = ()>,
{
    assert!(max_points >= 1, "max_points must be at least 1");
    for target in 1..=max_points {
        let (state, fut) = make_step(target).await;
        match cancel_after_pending(fut, target).await {
            CancelOutcome::Cancelled { pending_polls } => {
                after_cancel(state, pending_polls).await;
            }
            CancelOutcome::Finished { output, .. } => {
                return CancelSweepReport {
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
    use std::sync::atomic::{AtomicUsize, Ordering};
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
            |(stage, drops), point| {
                let reached = stage.load(Ordering::SeqCst);
                let dropped = drops.load(Ordering::SeqCst);
                observed.push((point, reached, dropped));
                async {}
            },
        )
        .await;

        assert_eq!(report.cancelled_points, 3);
        assert_eq!(report.final_output, 42);
        assert_eq!(report.final_state.0.load(Ordering::SeqCst), 4);
        assert_eq!(report.final_state.1.load(Ordering::SeqCst), 1);
        assert_eq!(observed, vec![(1, 1, 1), (2, 2, 1), (3, 3, 1)]);
    }

    #[tokio::test]
    async fn zero_pending_future_finishes_on_first_iteration() {
        let report = sweep_cancel_points(
            8,
            |_| async { ((), std::future::ready("done")) },
            |(), _| async { panic!("should not cancel") },
        )
        .await;
        assert_eq!(report.cancelled_points, 0);
        assert_eq!(report.final_output, "done");
    }
}
