//! Shutdown observation for daemon-owned runs.
//!
//! A hook script reaches daemon services through the JS bridge, which turns
//! every [`Error`] into plain text. A run wrapped in [`observe`] still learns
//! whether any call it made failed with [`Error::ShuttingDown`]: the bridge
//! calls [`note`] for each error it hands to the script, so the hook runner
//! can retry the run after a restart instead of evicting it.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::Error;

tokio::task_local! {
    // Follows future polls, including the JS host futures of the run.
    static OBSERVED: Arc<AtomicBool>;
}

/// Run `f` and report whether a call inside it hit [`Error::ShuttingDown`].
pub async fn observe<F: Future>(f: F) -> (F::Output, bool) {
    let seen = Arc::new(AtomicBool::new(false));
    let output = OBSERVED.scope(seen.clone(), f).await;
    (output, seen.load(Ordering::SeqCst))
}

/// Record `error` for the enclosing [`observe`] scope, if it is a shutdown.
/// Outside such a scope this does nothing.
pub fn note(error: &Error) {
    if matches!(error, Error::ShuttingDown) {
        let _ = OBSERVED.try_with(|seen| seen.store(true, Ordering::SeqCst));
    }
}
