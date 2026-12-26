//! The node-connection service: everything that holds a link to a machine.
//!
//! Every intentd uses this one component, so desktop and orchestrator mode
//! keep feature parity. The desktop links it in-process; orchestrator mode
//! will reach the same traits over RPC. The crate sits below
//! `intent-services` and may never depend on it
//! (`scripts/check-feature-crate-deps.py`): the head's domain reaches the
//! service through its traits, and the service calls back through traits.
//!
//! [`LinkOwnership`] decides which process owns a machine's link and fences
//! every durable link write. On the desktop one process always owns every
//! link ([`LocalOwnership`]), but the claim and fence calls still run, so
//! one code path serves both deployments.
//!
//! [`connector::RemoteNode`] is one machine's connector: it dials the
//! machine, ingests its journal and relays its agents through
//! [`runtime::RemoteAgentRuntime`]. The `link` modules hold the link halves
//! of homes, home terminals and scripts, the forge token and the dial gate.

pub mod agents;
pub mod connect;
mod connections;
pub mod connector;
pub mod final_stop;
pub mod git;
pub mod handle;
mod inbound;
pub mod ingest;
pub mod lease;
pub mod link;
pub mod machine;
mod ownership;
pub mod runtime;
pub mod view;

pub use connections::{InProcessNodeConnections, LifecycleGuard, NodeConnections};
pub use handle::{
    MachineAgents, MachineConnection, MachineHomes, MachineLifecycle, MachineLink, QuiesceGuard,
    UseGuard,
};
pub use inbound::{LinkView, NodeInbound};
pub use intent_node_link::{dial_media_http, DialedMediaResponse, NodeMediaError};
pub use ownership::{
    process_head_session, Fenced, LeaseLinkOwnership, LinkClaim, LinkOwnership, LocalOwnership,
    LINK_LEASE_SCOPE, LINK_LEASE_TTL,
};

/// Lock `mutex`, taking over a poisoned one.
#[doc(hidden)]
pub fn lock<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
