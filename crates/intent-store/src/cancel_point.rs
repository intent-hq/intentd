//! Deterministic yield points for cancel-at-every-waiting-point tests.
//!
//! `SqliteStore` keeps leases in memory (`LocalLeases`), so its acquire and
//! release methods normally return `Poll::Ready` without yielding, whereas
//! Postgres performs network round-trips after committing. Similarly, a fast
//! `SQLite` worker thread can occasionally finish a write before the caller
//! suspends. Wrapping a test operation in [`with_cancel_points`] enables a
//! single `tokio::task::yield_now().await` at those store boundaries for that
//! task alone, so cancel sweeps hit every commit/release boundary
//! deterministically without affecting any other test or production code.

use std::future::Future;

tokio::task_local! {
    static ACTIVE: bool;
}

/// Runs `future` with deterministic store cancel yield points enabled on this
/// task.
pub async fn with_cancel_points<F: Future>(future: F) -> F::Output {
    ACTIVE.scope(true, future).await
}

/// Yields once when [`with_cancel_points`] is active on the current task.
pub(crate) async fn maybe_yield() {
    if ACTIVE.try_with(|&active| active).unwrap_or(false) {
        tokio::task::yield_now().await;
    }
}
