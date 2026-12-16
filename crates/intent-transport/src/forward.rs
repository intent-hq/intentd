//! Transport seam for server-side unary RPC forwarding (P1).
//!
//! `intent-transport` defines only the trait and request/outcome DTOs so that
//! `WsApiServer` and `conn` can hand refused unary calls to an installed
//! [`ReplicaForwarder`] without linking any server-only forwarding, Postgres,
//! or peer-mTLS mux code into desktop `intentd`.

use std::net::IpAddr;

use intent_core::caller::WireCredential;
use intent_core::desktop::DesktopConnection;
use intent_core::{BoxFuture, Caller, ClientId};
use serde_json::Value;

/// One refused unary JSON-RPC frame handed by a replica's WebSocket connection
/// to the installed [`ReplicaForwarder`].
pub struct ForwardUnaryRequest {
    /// Monotonic per-process identifier of the client WebSocket connection on
    /// the replica (correlated with [`ReplicaForwarder::notify_conn_dropped`]).
    pub parent_conn_id: u64,
    /// Original raw JSON-RPC request frame text.
    pub raw_request: String,
    /// Canonical or wire method name extracted from the JSON-RPC frame.
    pub method: String,
    /// Extracted `params` value (or `Value::Null` when absent).
    pub params: Value,
    /// Echoed JSON-RPC `id` (`None` for notifications).
    pub rpc_id: Option<Value>,
    /// Connection-bound authenticated caller (never read from RPC `params`).
    pub caller: Option<Caller>,
    /// Connection-bound wire credential provenance.
    pub credential: Option<WireCredential>,
    /// Connection-bound desktop identity established by `client.hello`, if any.
    pub desktop: Option<DesktopConnection>,
    /// Logical client id established by `client.hello`, if any.
    pub client_id: Option<ClientId>,
    /// Whether the client arrived over TCP/WSS (always `true` for forwarded WSS).
    pub is_tcp: bool,
    /// Effective client IP address (from router `X-Forwarded-For` or peer socket).
    pub client_ip: IpAddr,
}

/// Outcome of forwarding one unary JSON-RPC call to the resource holder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForwardUnaryOutcome {
    /// Complete JSON-RPC response frame to send to the client (`None` for
    /// notifications that produce no reply).
    Response(Option<String>),
    /// Holder rejected the caller's credential or membership; the replica must
    /// close the client WebSocket with `1008 Policy Violation`.
    AuthRevoked,
}

/// Server-installed forwarder for refused unary RPCs on a replica.
///
/// Desktop `intentd` installs none; `intentd-server` installs its pooled
/// `/internal/forward` mTLS forwarder when `INTENTD_SERVER_FORWARDING=1`.
pub trait ReplicaForwarder: Send + Sync + 'static {
    /// Forward one refused unary call to the resource holder and return its
    /// JSON-RPC response frame (or an [`ForwardUnaryOutcome::AuthRevoked`] signal).
    fn forward_unary(&self, req: ForwardUnaryRequest) -> BoxFuture<'_, ForwardUnaryOutcome>;

    /// Notify the forwarder that client connection `parent_conn_id` dropped on
    /// this replica so in-flight forwarded calls for it can be cancelled.
    fn notify_conn_dropped(&self, parent_conn_id: u64) -> BoxFuture<'_, ()>;
}
