//! Shared controllable clock for background-job tests, on `SQLite` and
//! Postgres.
//!
//! Background jobs schedule `due_at` on the database clock while in-memory
//! caches and timers read Tokio's test clock. Advancing Tokio time alone
//! drifts the two clocks apart (e.g. `intentd#4219`). [`JobTestClock`] owns
//! paused Tokio time (blocking silent auto-advance during real DB or socket
//! I/O) and shifts all stored `job` rows together with every
//! [`JobTestClock::advance`] call.
//!
//! Because stored job rows are still judged against the database wall clock
//! (`SystemTime::now()` on `SQLite`, `clock_timestamp()` on Postgres), leave
//! comfortable headroom (e.g. 10–15 s, not 1 s) before a due boundary when
//! asserting a job is not yet due so a loaded CI stall cannot cross it.

use std::time::Duration;

use intent_core::Result;

use crate::Store;

/// Moves Tokio's paused test clock and the store's `job` timestamps together,
/// on both `SQLite` and Postgres.
///
/// Keeping one yielding task alive prevents Tokio's paused runtime from
/// auto-advancing past transport or database deadlines while real I/O is
/// pending; only explicit [`Self::advance`] calls move time. Dropping the
/// guard aborts the keeper task and resumes Tokio time (when started via
/// [`Self::start`]), including on panic.
pub struct JobTestClock {
    store: Store,
    keeper: tokio::task::JoinHandle<()>,
    resume_on_drop: bool,
}

impl JobTestClock {
    /// Pauses Tokio time and binds this clock to `store`.
    ///
    /// Must be called on a current-thread Tokio runtime whose clock is not
    /// already paused (use [`Self::from_paused`] inside
    /// `#[tokio::test(start_paused = true)]`).
    #[must_use]
    pub fn start(store: Store) -> Self {
        tokio::time::pause();
        Self::new_inner(store, true)
    }

    /// Attaches to an already-paused Tokio test clock
    /// (`#[tokio::test(start_paused = true)]`) and binds it to `store`.
    ///
    /// Does not pause or resume Tokio time on drop.
    ///
    /// Attach it before the first call on `store`: until then nothing stops
    /// paused time from jumping past a database deadline while the runtime
    /// waits on the database.
    #[must_use]
    pub fn from_paused(store: Store) -> Self {
        Self::new_inner(store, false)
    }

    fn new_inner(store: Store, resume_on_drop: bool) -> Self {
        // request-scope: allow — test-only yielding keeper task performs no store writes
        let keeper = tokio::spawn(async {
            loop {
                tokio::task::yield_now().await;
            }
        });
        Self {
            store,
            keeper,
            resume_on_drop,
        }
    }

    /// Advances stored job timestamps (for every job in `self.store`) and
    /// Tokio's test clock together by `by`.
    ///
    /// Stored job rows are shifted before Tokio time advances so any timer
    /// woken by the advance immediately sees the updated due times.
    /// Returns the number of job rows shifted.
    ///
    /// # Errors
    ///
    /// Propagates any store write error without advancing Tokio time.
    pub async fn advance(&self, by: Duration) -> Result<u64> {
        if by.is_zero() {
            return Ok(0);
        }
        let aged = self.store.age_all_jobs(by).await?;
        tokio::time::advance(by).await;
        Ok(aged)
    }

    /// Makes job `earlier` strictly due before `later` on this clock's store.
    /// See [`Store::make_job_due_before`].
    ///
    /// # Errors
    ///
    /// As [`Store::make_job_due_before`].
    pub async fn make_due_before(&self, earlier: (&str, &str), later: (&str, &str)) -> Result<()> {
        self.store.make_job_due_before(earlier, later).await
    }

    /// Orders `jobs` so each entry is strictly due before the next one on this
    /// clock's store. See [`Store::make_jobs_due_in_order`].
    ///
    /// # Errors
    ///
    /// As [`Store::make_jobs_due_in_order`].
    pub async fn make_due_in_order(&self, jobs: &[(&str, &str)]) -> Result<()> {
        self.store.make_jobs_due_in_order(jobs).await
    }

    /// The bound store.
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.store
    }
}

impl Drop for JobTestClock {
    fn drop(&mut self) {
        self.keeper.abort();
        if self.resume_on_drop {
            tokio::time::resume();
        }
    }
}
