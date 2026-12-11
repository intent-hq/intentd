//! The tenant owner's agent counts, published for its replicas
//! (orchestrator mode).
//!
//! An agent's turn is in-memory state of the process that holds the tenant
//! lease (its agent manager), so a replica cannot count it. The owner
//! publishes its counts to the tenant's `tenant_agent_counts` row with
//! [`Store::publish_agent_counts`]: through the owner-only writer, so a
//! fenced or taken-over owner, or a replica, writes nothing. A replica
//! reads them with [`Store::owner_agent_counts`], which returns them only
//! while the row was written under the live tenant lease and has not
//! expired (database clock): a stopped or replaced owner's counts are never
//! reported.
//!
//! `SQLite` (the desktop daemon) is one process with no replicas: nothing is
//! published and the read finds nothing.

use std::time::Duration;

use intent_core::Result;

use crate::Store;

/// The agent counts of the process holding the tenant lease, as its
/// `system.status` reports them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AgentCounts {
    /// Agents the owner's agent manager runs on its own host.
    pub agents: u64,
    /// The owner's agent cap.
    pub max_agents: u64,
    /// Agents with a turn in flight.
    pub busy_agents: u64,
}

impl Store {
    /// Publish this process's agent counts as the tenant owner's, live for
    /// `fresh_for` past now (database clock). Returns whether the row was
    /// written: `false` when the tenant has no live lease holder (a store
    /// that never claimed an unclaimed tenant), and always on `SQLite`.
    ///
    /// # Errors
    /// `Error::NotOwner` from a request handle (a replica), inside a
    /// request-write scope, or when this process's claim was fenced or
    /// taken over; `Error::TenantClosed` once the tenant is closing;
    /// `Error::StoreBusy` / `Error::Internal` as any write.
    #[cfg_attr(
        not(feature = "postgres"),
        expect(clippy::unused_async, unused_variables, reason = "SQLite: no replicas")
    )]
    pub async fn publish_agent_counts(
        &self,
        counts: AgentCounts,
        fresh_for: Duration,
    ) -> Result<bool> {
        match &self.backend {
            crate::Backend::Sqlite(_) => Ok(false),
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(store) => {
                crate::postgres::boxed_call(|| store.publish_agent_counts(counts, fresh_for)).await
            }
        }
    }

    /// The tenant owner's published agent counts: `None` when none were
    /// published under the live tenant lease, or they expired (the owner
    /// stopped publishing). Always `None` on `SQLite`.
    ///
    /// # Errors
    /// `Error::StoreBusy` when no pool connection comes free;
    /// `Error::Internal` when the statement fails.
    #[cfg_attr(
        not(feature = "postgres"),
        expect(clippy::unused_async, reason = "SQLite: no replicas")
    )]
    pub async fn owner_agent_counts(&self) -> Result<Option<AgentCounts>> {
        match &self.backend {
            crate::Backend::Sqlite(_) => Ok(None),
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(store) => {
                crate::postgres::boxed_call(|| store.owner_agent_counts()).await
            }
        }
    }
}
