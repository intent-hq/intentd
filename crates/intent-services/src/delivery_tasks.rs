//! Shutdown ownership for automatic agent deliveries. Durable watches, hooks,
//! and queued messages stay in the store for the next daemon.

use std::{collections::VecDeque, future::Future, sync::Mutex, time::Duration};

use tokio::{
    sync::oneshot,
    task::{AbortHandle, JoinHandle},
};

/// Per-step budget allocator carved out of an overall shutdown deadline.
///
/// Each step gets at most a fraction of the total budget while reserving a
/// minimum slice for every remaining step so one stuck step never starves
/// later steps or pushes the sequence past `deadline`.
#[derive(Debug, Clone, Copy)]
pub struct ShutdownStepBudget {
    deadline: tokio::time::Instant,
    cap: Duration,
}

impl ShutdownStepBudget {
    /// Allocate budgets for `total_steps` sequential steps inside `total`.
    #[must_use]
    pub fn new(total: Duration, total_steps: usize) -> Self {
        let count = u32::try_from(total_steps.max(1)).unwrap_or(u32::MAX);
        let cap = (total / 4).max(total / count);
        Self {
            deadline: tokio::time::Instant::now() + total,
            cap,
        }
    }

    /// Time left until the overall deadline.
    #[must_use]
    pub fn remaining(&self) -> Duration {
        self.deadline
            .saturating_duration_since(tokio::time::Instant::now())
    }

    /// Budget for the next step when `remaining_steps` steps (including this
    /// one) remain.
    #[must_use]
    pub fn next_step(&self, remaining_steps: usize) -> Duration {
        let remaining = self.remaining();
        if remaining.is_zero() {
            return Duration::ZERO;
        }
        let count = u32::try_from(remaining_steps.max(1)).unwrap_or(u32::MAX);
        let equal_share = remaining / count;
        let floor = equal_share.min(self.cap / 4);
        let reserve = floor.saturating_mul(count - 1);
        remaining
            .saturating_sub(reserve)
            .min(self.cap)
            .max(equal_share)
    }
}

/// Outcome of [`crate::Services::shutdown_store_writers_with_budget`].
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct StoreWritersShutdownReport {
    /// Steps that hit their per-step budget and had stuck work aborted/skipped.
    pub timed_out_steps: Vec<&'static str>,
    /// Total background tasks aborted across timed-out steps.
    pub aborted_tasks: usize,
}

#[derive(Default)]
pub struct DeliveryTasks(
    Mutex<State>,
    tokio::sync::Notify,
    std::sync::Arc<std::sync::atomic::AtomicBool>,
    tokio::sync::Mutex<()>,
);

#[derive(Default)]
struct State {
    closed: bool,
    tasks: Vec<DeliveryTask>,
    draining: Vec<tokio::task::Id>,
}

struct DeliveryTask {
    abort: AbortHandle,
    finished: oneshot::Receiver<()>,
    finish_on_shutdown: bool,
}

/// Restores unfinished tasks (and clears `draining` when draining finitely) if
/// an awaiting drainer is cancelled mid-loop.
struct RestoreTasksGuard<'a> {
    owner: &'a DeliveryTasks,
    remaining: VecDeque<DeliveryTask>,
    clear_draining: bool,
}

impl Drop for RestoreTasksGuard<'_> {
    fn drop(&mut self) {
        let mut state = self
            .owner
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.clear_draining {
            state.draining.clear();
        }
        if !self.remaining.is_empty() {
            let mut restored: Vec<DeliveryTask> = self
                .remaining
                .drain(..)
                .filter(|task| !task.abort.is_finished())
                .collect();
            restored.append(&mut state.tasks);
            state.tasks = restored;
        }
    }
}

impl DeliveryTasks {
    pub fn cancellation_flag(&self) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        self.2.clone()
    }

    #[expect(
        clippy::missing_panics_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub fn is_closed(&self) -> bool {
        self.0.lock().unwrap().closed
    }

    pub(crate) fn spawn(
        &self,
        future: impl Future<Output = ()> + Send + 'static,
    ) -> Option<JoinHandle<()>> {
        self.spawn_owned(future, false, false)
    }

    /// A committed hook outcome must finish queueing its wake. Its scheduler
    /// observes closure between runs instead of being aborted mid-commit.
    pub fn spawn_draining<T: Send + 'static>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> Option<JoinHandle<T>> {
        self.spawn_owned(future, true, false)
    }

    /// Retain a finite original request through cancellation without replacing
    /// its caller or wire credential with daemon authority.
    pub fn spawn_draining_with_current_caller<T: Send + 'static>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> Option<JoinHandle<T>> {
        self.spawn_owned(future, true, true)
    }

    pub async fn closed(&self) {
        let notified = self.1.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.is_closed() {
            notified.await;
        }
    }

    fn spawn_owned<T: Send + 'static>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
        finish_on_shutdown: bool,
        preserve_caller: bool,
    ) -> Option<JoinHandle<T>> {
        let mut state = self.0.lock().unwrap();
        if state.closed {
            return None;
        }
        state.tasks.retain(|task| !task.abort.is_finished());
        let (finished, receiver) = oneshot::channel();
        // Capture the sender BEFORE spawning: cancellation before the first poll
        // must also signal completion. Callers may still own/abort the JoinHandle.
        // Pin before the caller wrappers: moving a large delivery future through
        // their by-value scopes can overflow Windows' 1 MiB main stack while
        // starting the completion worker, before Tokio can box the task.
        let owned = Box::pin(async move {
            let _finished = finished;
            future.await
        });
        let handle = if preserve_caller {
            intent_core::caller::spawn_with_current_caller(owned)
        } else {
            intent_core::spawn_daemon(owned)
        };
        state.tasks.push(DeliveryTask {
            abort: handle.abort_handle(),
            finished: receiver,
            finish_on_shutdown,
        });
        Some(handle)
    }

    /// Drain finite service tails after all root admission and recurrence have
    /// stopped. Parents may still register children until the final empty check
    /// closes registration under the same lock. Never use this for schedulers
    /// or tasks that await `closed()`; automatic-delivery shutdown is separate.
    ///
    /// Cancel-safe: if dropped mid-drain, unfinished tasks are restored to the
    /// queue and `draining` is cleared so a subsequent drain or abort sees them.
    pub(crate) async fn drain_finite(&self) {
        let is_owned = {
            let state = self.0.lock().unwrap();
            tokio::task::try_id().is_some_and(|current| {
                state.tasks.iter().any(|task| task.abort.id() == current)
                    || state.draining.contains(&current)
            })
        };
        // Refuse self-join without poisoning the state needed by the real
        // external shutdown owner.
        assert!(
            !is_owned,
            "finite task drain must be called by an external owner"
        );
        // One external drainer owns all removed completion receivers. Another
        // drainer must wait for it, not mistake the temporarily empty list for
        // completion while the first owner is still joining parents.
        let _drainer = self.3.lock().await;
        loop {
            let tasks = {
                let mut state = self.0.lock().unwrap();
                assert!(state.draining.is_empty(), "finite drainer was cancelled");
                if state.tasks.is_empty() {
                    state.closed = true;
                    self.2.store(true, std::sync::atomic::Ordering::Relaxed);
                    self.1.notify_waiters();
                    return;
                }
                assert!(
                    state.tasks.iter().all(|task| task.finish_on_shutdown),
                    "finite drain cannot own cancellable schedulers"
                );
                let tasks = std::mem::take(&mut state.tasks);
                state.draining = tasks.iter().map(|task| task.abort.id()).collect();
                tasks
            };
            let mut guard = RestoreTasksGuard {
                owner: self,
                remaining: tasks.into(),
                clear_draining: true,
            };
            while let Some(task) = guard.remaining.front_mut() {
                let _ = (&mut task.finished).await;
                guard.remaining.pop_front();
            }
            drop(guard);
        }
    }

    /// Drain finite tasks for at most `budget`. On timeout, closes admission,
    /// aborts every remaining task (including `finish_on_shutdown` tasks), and
    /// awaits their cancellation so no task outlives the call. Returns the
    /// number of tasks aborted.
    pub(crate) async fn drain_finite_with_budget(&self, budget: Duration) -> usize {
        if tokio::time::timeout(budget, self.drain_finite())
            .await
            .is_ok()
        {
            return 0;
        }
        let _drainer = self.3.lock().await;
        self.abort_remaining().await
    }

    /// Close synchronously so recovery can be persisted before any joins.
    #[expect(
        clippy::missing_panics_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub fn close(&self) {
        let mut state = self.0.lock().unwrap();
        state.closed = true;
        self.2.store(true, std::sync::atomic::Ordering::Relaxed);
        self.1.notify_waiters();
        let current = tokio::task::try_id();
        for task in &state.tasks {
            if !task.finish_on_shutdown && Some(task.abort.id()) != current {
                task.abort.abort();
            }
        }
    }

    pub(crate) async fn shutdown(&self) {
        self.close();
        let tasks = {
            let mut state = self.0.lock().unwrap();
            state.closed = true;
            self.1.notify_waiters();
            let current = tokio::task::try_id();
            let (callers, others): (Vec<_>, Vec<_>) = std::mem::take(&mut state.tasks)
                .into_iter()
                .partition(|task| Some(task.abort.id()) == current);
            // A callback may request shutdown itself. Its caller owns its tail;
            // retain it so a later external shutdown can still drain it.
            state.tasks = callers;
            others
        };
        for task in &tasks {
            if !task.finish_on_shutdown {
                task.abort.abort();
            }
        }
        let mut guard = RestoreTasksGuard {
            owner: self,
            remaining: tasks.into(),
            clear_draining: false,
        };
        while let Some(task) = guard.remaining.front_mut() {
            let _ = (&mut task.finished).await;
            guard.remaining.pop_front();
        }
        drop(guard);
    }

    /// Shut down for at most `budget`. On timeout, aborts any remaining
    /// `finish_on_shutdown` tasks and awaits their cancellation. Returns the
    /// number of tasks aborted.
    pub(crate) async fn shutdown_with_budget(&self, budget: Duration) -> usize {
        if tokio::time::timeout(budget, self.shutdown()).await.is_ok() {
            return 0;
        }
        self.abort_remaining().await
    }

    /// Close admission, abort every remaining task (except the caller, if
    /// tracked), and await their cancellation so no task outlives the call.
    async fn abort_remaining(&self) -> usize {
        let tasks = {
            let mut state = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.closed = true;
            self.2.store(true, std::sync::atomic::Ordering::Relaxed);
            self.1.notify_waiters();
            let current = tokio::task::try_id();
            let (callers, others): (Vec<_>, Vec<_>) = std::mem::take(&mut state.tasks)
                .into_iter()
                .partition(|task| Some(task.abort.id()) == current);
            state.tasks = callers;
            others
        };
        let mut aborted = 0;
        for task in &tasks {
            if !task.abort.is_finished() {
                aborted += 1;
                task.abort.abort();
            }
        }
        let mut guard = RestoreTasksGuard {
            owner: self,
            remaining: tasks.into(),
            clear_draining: false,
        };
        while let Some(task) = guard.remaining.front_mut() {
            let _ = (&mut task.finished).await;
            guard.remaining.pop_front();
        }
        drop(guard);
        aborted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn draining_request_retains_original_caller_and_absence_after_waiter_drop() {
        use intent_core::caller::{current_caller, with_caller, Caller};
        use intent_core::caller::{current_wire_credential, with_wire_credential, WireCredential};
        let tasks = DeliveryTasks::default();
        let caller = Caller::Agent {
            agent_id: intent_core::AgentId::new(),
        };
        let (release, wait) = oneshot::channel();
        let (seen, observed) = oneshot::channel();
        let (handle,) = with_caller(caller.clone(), async {
            (tasks
                .spawn_draining_with_current_caller(async move {
                    wait.await.unwrap();
                    seen.send(current_caller()).unwrap();
                })
                .unwrap(),)
        })
        .await;
        drop(handle);
        release.send(()).unwrap();
        assert_eq!(observed.await.unwrap(), Some(caller));
        let absent = tasks
            .spawn_draining_with_current_caller(async { current_caller() })
            .unwrap()
            .await
            .unwrap();
        assert_eq!(absent, None);

        let credential = WireCredential::Principal {
            principal_id: intent_core::PrincipalId("original-wire-principal".into()),
            token_hash: "fixture-credential-hash".into(),
        };
        let (handle,) = with_wire_credential(Some(credential), async {
            (tasks
                .spawn_draining_with_current_caller(async { current_wire_credential() })
                .unwrap(),)
        })
        .await;
        let Some(WireCredential::Principal {
            principal_id,
            token_hash,
        }) = handle.await.unwrap()
        else {
            panic!("original wire credential was lost");
        };
        assert_eq!(principal_id.as_str(), "original-wire-principal");
        assert_eq!(token_hash, "fixture-credential-hash");
        tasks.drain_finite().await;
    }

    #[tokio::test]
    async fn finite_drain_joins_children_registered_by_admitted_parents() {
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("store.db"))
            .await
            .unwrap();
        let tasks = std::sync::Arc::new(DeliveryTasks::default());
        let (release_parent, parent_wait) = oneshot::channel();
        let (child_admitted, child_wait) = oneshot::channel();
        let (release_child, child_release) = oneshot::channel();
        let owner = tasks.clone();
        let writer = store.clone();
        tasks
            .spawn_draining(async move {
                parent_wait.await.unwrap();
                owner
                    .spawn_draining(async move {
                        child_admitted.send(()).unwrap();
                        child_release.await.unwrap();
                        writer
                            .set_setting("test.nested", "persisted")
                            .await
                            .unwrap();
                    })
                    .unwrap();
            })
            .unwrap();
        let drain = tasks.drain_finite();
        tokio::pin!(drain);
        tokio::select! {
            biased;
            () = &mut drain => panic!("parent escaped the drain"),
            () = std::future::ready(()) => {}
        }
        release_parent.send(()).unwrap();
        child_wait.await.unwrap();
        let second = tasks.drain_finite();
        tokio::pin!(second);
        tokio::select! {
            biased;
            () = &mut drain => panic!("nested writer escaped the drain"),
            () = &mut second => panic!("concurrent drain returned early"),
            () = std::future::ready(()) => {}
        }
        release_child.send(()).unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
            async {
                tokio::join!(drain, second);
            },
        )
        .await
        .unwrap();
        assert_eq!(
            store.get_setting("test.nested").await.unwrap().as_deref(),
            Some("persisted")
        );
        assert!(tasks.spawn_draining(async {}).is_none());
        store.close().await;
    }

    #[tokio::test]
    async fn finite_drain_refuses_self_join() {
        let tasks = std::sync::Arc::new(DeliveryTasks::default());
        let inside = tasks.clone();
        let task = tasks
            .spawn_draining(async move {
                inside.drain_finite().await;
            })
            .unwrap();
        let result = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
            task,
        )
        .await
        .unwrap();
        assert!(result.unwrap_err().is_panic());
        tasks.drain_finite().await;
        assert!(tasks.is_closed());
    }

    #[tokio::test]
    async fn shutdown_from_tracked_callback_does_not_join_itself() {
        let tasks = std::sync::Arc::new(DeliveryTasks::default());
        let inside = tasks.clone();
        let callback = tasks
            .spawn(async move {
                inside.shutdown().await;
            })
            .unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(1)),
            callback,
        )
        .await
        .unwrap()
        .unwrap();
        tasks.shutdown().await;
        assert!(tasks.is_closed());
    }

    #[tokio::test]
    async fn shutdown_draining_callback_does_not_join_itself() {
        let tasks = std::sync::Arc::new(DeliveryTasks::default());
        let inside = tasks.clone();
        let callback = tasks
            .spawn_draining(async move {
                inside.shutdown().await;
            })
            .unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(1)),
            callback,
        )
        .await
        .unwrap()
        .unwrap();
        tasks.shutdown().await;
    }

    #[tokio::test]
    async fn shutdown_notifies_unpolled_graceful_scheduler() {
        let tasks = std::sync::Arc::new(DeliveryTasks::default());
        let inside = tasks.clone();
        let scheduler = tasks
            .spawn_draining(async move {
                inside.closed().await;
            })
            .unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(1)),
            tasks.shutdown(),
        )
        .await
        .unwrap();
        scheduler.await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_drains_even_unpolled_tasks_and_refuses_late_registration() {
        let tasks = DeliveryTasks::default();
        let (held, released) = oneshot::channel::<()>();
        let handle = tasks
            .spawn(async move {
                let _held = held;
                std::future::pending::<()>().await;
            })
            .unwrap();
        tasks.shutdown().await;
        assert!(released.await.is_err());
        assert!(handle.await.unwrap_err().is_cancelled());
        assert!(tasks
            .spawn(async { panic!("closed delivery ran") })
            .is_none());
    }

    #[tokio::test]
    async fn drain_finite_is_cancel_safe() {
        let tasks = DeliveryTasks::default();
        let (release, wait) = oneshot::channel::<()>();
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let (done_tx, done_rx) = oneshot::channel::<()>();
        tasks
            .spawn_draining(async move {
                let _ = started_tx.send(());
                let _ = wait.await;
                let _ = done_tx.send(());
            })
            .unwrap();
        started_rx.await.unwrap();
        // Cancel drain_finite mid-await; it must not poison state or drop the task.
        // fixed-deadline: allow — intentional cancellation of an in-flight drain
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), tasks.drain_finite())
                .await
                .is_err()
        );
        assert!(!tasks.is_closed());
        release.send(()).unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            tasks.drain_finite(),
        )
        .await
        .expect("second drain_finite completes after prior cancellation");
        assert!(tasks.is_closed());
        assert!(done_rx.await.is_ok());
    }

    #[tokio::test]
    async fn drain_finite_with_budget_aborts_stuck_task_and_closes_admission() {
        let tasks = DeliveryTasks::default();
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let (held, mut dropped_rx) = oneshot::channel::<()>();
        let handle = tasks
            .spawn_draining(async move {
                let _held = held;
                let _ = started_tx.send(());
                std::future::pending::<()>().await;
            })
            .unwrap();
        started_rx.await.unwrap();

        // fixed-deadline: allow — intentional short budget to trigger abort
        let aborted = tasks
            .drain_finite_with_budget(Duration::from_millis(25))
            .await;
        assert_eq!(aborted, 1);
        assert!(tasks.is_closed());
        assert!(
            matches!(
                dropped_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Closed)
            ),
            "stuck task must already be dropped before drain_finite_with_budget returns"
        );
        assert!(handle.await.unwrap_err().is_cancelled());
        assert!(tasks.spawn_draining(async {}).is_none());
    }

    #[tokio::test]
    async fn shutdown_is_cancel_safe_and_budgeted_aborts_stuck_draining_task() {
        let tasks = DeliveryTasks::default();
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let (held, mut dropped_rx) = oneshot::channel::<()>();
        let handle = tasks
            .spawn_draining(async move {
                let _held = held;
                let _ = started_tx.send(());
                std::future::pending::<()>().await;
            })
            .unwrap();
        started_rx.await.unwrap();

        // Cancel shutdown mid-await; the draining task must remain tracked.
        // fixed-deadline: allow — intentional cancellation of an in-flight shutdown
        assert!(
            tokio::time::timeout(Duration::from_millis(20), tasks.shutdown())
                .await
                .is_err()
        );
        // Budgeted shutdown now aborts and joins the restored task.
        // fixed-deadline: allow — intentional short budget to trigger abort
        let aborted = tasks.shutdown_with_budget(Duration::from_millis(25)).await;
        assert_eq!(aborted, 1);
        assert!(tasks.is_closed());
        assert!(
            matches!(
                dropped_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Closed)
            ),
            "stuck task must be dropped before shutdown_with_budget returns"
        );
        assert!(handle.await.unwrap_err().is_cancelled());
    }
}
