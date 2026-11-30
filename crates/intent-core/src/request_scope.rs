//! The request-write scope (stateless replicas, stage C): a task-local
//! marker the router sets around the dispatch of an allow-listed client RPC
//! (`intent-transport`'s `request_role`). While it is set:
//!
//! - a Postgres write through an owner store handle takes the request fence
//!   instead of the owner fence, and owner-only store work (tenant and store
//!   lease writes, machine link ownership rows) refuses with
//!   `Error::NotOwner`, as on a request handle (`intent-store`, `WriteRole`);
//! - the process-local gates that do not hold across processes call
//!   [`owner_local`], the tripwire: it records the gate in the scope's
//!   [`ScopeLog`] and warns once per gate, so tests can fail on a hit and
//!   production shows which allow-listed method still reaches one.
//!
//! `SQLite` (one daemon per database) only records the writes it opens.
//!
//! The scope is set in one place, the router; services must not branch on
//! it. A task spawned from inside the scope does not inherit it: its writes
//! run as the owner, so [`crate::spawn_daemon`] counts as a tripwire hit.
//! See `docs/ARCHITECTURE.md` (monorepo), "Owner work vs request writes".

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

/// What one request-write scope did, for tests and the tripwire.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScopeCounts {
    /// Store write transactions opened (or attempted) under the scope.
    pub writes_opened: u32,
    /// Owner-only store work reached under the scope, each refused with
    /// `NotOwner`; the description of each.
    pub owner_writes: Vec<String>,
    /// Process-local gates reached under the scope ([`owner_local`]), in
    /// order, repeats included.
    pub owner_local: Vec<&'static str>,
}

/// The log one scope writes; clones share it.
#[derive(Debug, Clone, Default)]
pub struct ScopeLog(Arc<Mutex<ScopeCounts>>);

impl ScopeLog {
    /// What the scope did so far.
    #[must_use]
    pub fn counts(&self) -> ScopeCounts {
        self.lock().clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ScopeCounts> {
        // Only counters are written under the lock: a poisoned one is safe.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

tokio::task_local! {
    static REQUEST_WRITE: ScopeLog;
}

/// The gates [`owner_local`] already warned about in this process.
static WARNED: Mutex<BTreeSet<&'static str>> = Mutex::new(BTreeSet::new());

/// Run `f` inside a request-write scope that logs to `log`.
///
/// Returns the scope future directly rather than being an `async fn`, like
/// [`crate::with_caller`]: a wrapper would hold `f` twice and double the
/// size of the request futures it wraps.
pub fn scope<F: Future>(log: ScopeLog, f: F) -> impl Future<Output = F::Output> {
    REQUEST_WRITE.scope(log, f)
}

/// Whether the current task runs inside a request-write scope. For the
/// store's fence and the tripwire only: services must not branch on it.
#[doc(hidden)]
#[must_use]
pub fn is_set() -> bool {
    REQUEST_WRITE.try_with(|_| ()).is_ok()
}

/// Record a store write transaction opened under the scope; a no-op outside
/// one.
#[doc(hidden)]
pub fn record_write_opened() {
    let _ = REQUEST_WRITE.try_with(|log| log.lock().writes_opened += 1);
}

/// Record owner-only store work (`what`) reached under the scope; a no-op
/// outside one. The store refuses it with `NotOwner`.
#[doc(hidden)]
pub fn record_owner_write(what: &str) {
    let _ = REQUEST_WRITE.try_with(|log| log.lock().owner_writes.push(what.to_owned()));
}

/// The tripwire: `gate` is process-local (it orders work only inside this
/// process), so a request write that reaches it is not yet safe across
/// processes. Under a scope, record it and warn the first time this
/// process sees `gate` hit; outside a scope, do nothing.
pub fn owner_local(gate: &'static str) {
    let Ok(()) = REQUEST_WRITE.try_with(|log| log.lock().owner_local.push(gate)) else {
        return;
    };
    let first = WARNED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(gate);
    if first {
        tracing::warn!(
            gate,
            "a request write reached a process-local gate; it is not yet safe across processes"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_scope_logs_only_inside_it() {
        assert!(!is_set());
        record_write_opened();
        owner_local("outside");
        let log = ScopeLog::default();
        scope(log.clone(), async {
            assert!(is_set());
            record_write_opened();
            record_owner_write("a store lease write");
            owner_local("gate");
            owner_local("gate");
        })
        .await;
        assert!(!is_set());
        assert_eq!(
            log.counts(),
            ScopeCounts {
                writes_opened: 1,
                owner_writes: vec!["a store lease write".to_owned()],
                owner_local: vec!["gate", "gate"],
            }
        );
    }

    #[tokio::test]
    async fn a_spawned_task_does_not_inherit_the_scope() {
        let log = ScopeLog::default();
        let inner = scope(log.clone(), async {
            let spawned = tokio::spawn(async { is_set() }).await.unwrap();
            crate::spawn_daemon(async {}).await.unwrap();
            spawned
        })
        .await;
        assert!(!inner, "a spawned task runs outside the scope");
        assert_eq!(log.counts().owner_local, vec!["spawn_daemon"]);
    }
}
