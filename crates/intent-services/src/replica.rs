//! Replica mode (stage D): a tenant's `Services` in a process that serves
//! the tenant's clients while another instance holds the tenant lease.
//!
//! A replica runs none of the tenant's owner work (no agent manager, loops,
//! rehydration, machine links, hook timers or queue drains): the
//! orchestrator's `serve_replica` never starts it, and each owner starter
//! also checks [`crate::Services::refuse_owner_start`] first, so a call that
//! slips through does nothing, logs at ERROR and is counted
//! ([`ReplicaState::refused_starts`]). Every call it dispatches runs inside
//! the request-write scope ([`intent_core::request_scope::ScopeLog::for_replica`]),
//! whose totals the replica keeps ([`ReplicaState::scope_totals`]). See
//! `docs/ARCHITECTURE.md` (monorepo), "Replica mode".

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use intent_core::request_scope::ReplicaScopeTotals;
use tokio::sync::watch;

/// What a replica's `Services` know about their role: the lease holder as
/// the replica's lease watcher last read it, and what the replica refused or
/// dispatched. Clones share all of it.
#[derive(Debug, Clone)]
pub struct ReplicaState {
    lease_holder: watch::Receiver<Option<String>>,
    refused_starts: Arc<AtomicU64>,
    scope_totals: Arc<ReplicaScopeTotals>,
}

impl ReplicaState {
    /// A replica whose lease watcher publishes the tenant lease's holder on
    /// `lease_holder` (`None` while no live lease exists).
    #[must_use]
    pub fn new(lease_holder: watch::Receiver<Option<String>>) -> Self {
        Self {
            lease_holder,
            refused_starts: Arc::default(),
            scope_totals: Arc::default(),
        }
    }

    /// The instance that holds the tenant lease, as last read.
    #[must_use]
    pub fn lease_holder(&self) -> Option<String> {
        self.lease_holder.borrow().clone()
    }

    /// How many owner starters were called on this replica (each did
    /// nothing). Always 0 unless a caller is wrong.
    #[must_use]
    pub fn refused_starts(&self) -> u64 {
        self.refused_starts.load(Ordering::Relaxed)
    }

    /// The totals of every request-write scope this replica dispatched in.
    #[must_use]
    pub fn scope_totals(&self) -> &Arc<ReplicaScopeTotals> {
        &self.scope_totals
    }

    pub(crate) fn refuse_start(&self, starter: &'static str) {
        self.refused_starts.fetch_add(1, Ordering::Relaxed);
        tracing::error!(
            starter,
            "owner work was started on a replica; it did nothing (only the lease holder runs it)"
        );
    }
}

#[cfg(test)]
mod tests {
    use intent_core::WorkspaceApi;

    use super::*;

    #[tokio::test]
    async fn a_replica_refuses_owner_starts_and_scopes_every_call() {
        let (holder, watching) = watch::channel(Some("orch-a".to_owned()));
        let dir = crate::test_support::test_tempdir("intentd-replica-");
        let store = intent_store::Store::open(&dir.path().join("db.sqlite"))
            .await
            .unwrap();
        let services =
            crate::Services::new_isolated(store).with_replica(ReplicaState::new(watching));
        assert!(services.is_replica());
        assert!(WorkspaceApi::is_replica(&services));
        assert_eq!(
            WorkspaceApi::replica_lease_holder(&services).as_deref(),
            Some("orch-a")
        );
        holder.send_replace(None);
        assert_eq!(WorkspaceApi::replica_lease_holder(&services), None);

        let state = services.replica().unwrap().clone();
        assert!(services.refuse_owner_start("test starter"));
        assert_eq!(state.refused_starts(), 1);

        let _scope = WorkspaceApi::replica_scope(&services).expect("a replica scope");
        assert_eq!(state.scope_totals().dispatches(), 1);
    }

    #[tokio::test]
    async fn an_owner_runs_its_starters_and_scopes_nothing_by_itself() {
        let dir = crate::test_support::test_tempdir("intentd-replica-");
        let store = intent_store::Store::open(&dir.path().join("db.sqlite"))
            .await
            .unwrap();
        let services = crate::Services::new_isolated(store);
        assert!(!services.is_replica());
        assert!(!services.refuse_owner_start("test starter"));
        assert!(WorkspaceApi::replica_scope(&services).is_none());
        assert_eq!(WorkspaceApi::replica_lease_holder(&services), None);
    }
}
