//! Stable cancellation boundaries for cancel-at-every-waiting-point tests.
//!
//! `SqliteStore` keeps leases in memory (`LocalLeases`), so its acquire and
//! release methods normally return `Poll::Ready` without yielding, whereas
//! Postgres performs network round-trips after committing. Similarly, `SQLite`
//! worker replies have timing-dependent `Poll::Pending` counts across runs.
//! Marking each store lease and write boundary with [`mark`] hooks into
//! [`intentd_test_support::cancel_point`]: a no-op outside a cancel sweep, and
//! a stable, label-identified cancellation boundary inside one.

/// Marks a stable store cancellation boundary (for example immediately after a
/// lease acquire or write commit, or before/after a lease release).
pub(crate) async fn mark(label: &'static str) {
    intentd_test_support::cancel_point(label).await;
}
