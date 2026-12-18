//! Transport seam for server-side RPC and channel forwarding (P1, P3).
//!
//! `intent-transport` defines only the trait and request/outcome DTOs so that
//! `WsApiServer` and `conn` can hand refused unary calls and channels to an
//! installed [`ReplicaForwarder`] without linking any server-only forwarding,
//! Postgres, or peer-mTLS mux code into desktop `intentd`.

use std::net::IpAddr;
use std::sync::Arc;

use intent_core::caller::WireCredential;
use intent_core::desktop::DesktopConnection;
use intent_core::{BoxFuture, Caller, ClientId};
use serde_json::Value;
use tokio::sync::{mpsc, watch};

/// Bounded per-forwarded-channel notification queue capacity on the replica
/// (P0 §9). When a slow client fills this queue, the peer-link reader drops
/// that channel and closes the client WS with `1001` without blocking the
/// shared peer link.
pub const FORWARD_CHANNEL_QUEUE_CAPACITY: usize = 256;

/// One refused JSON-RPC frame handed by a replica's WebSocket connection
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
    /// The connection's own `client.hello` identity (id, name, capabilities,
    /// host) as the replica's reverse registry reserved it, if any. The
    /// holder re-binds it on its per-call reverse guard so hello-gated
    /// methods (tab hosting, `backends.report`, message provenance) behave as
    /// on a direct connection. Taken from connection state, never from params.
    pub hello: Option<crate::reverse::ReverseClientIdentity>,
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

/// Terminal close signal for an open forwarded channel or app session.
/// Delivered out-of-band via a `watch` channel so a full notification queue
/// can never drop or block delivery of the close signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForwardChannelClose {
    /// Channel ended cleanly on the holder (e.g. target agent deleted).
    Ended,
    /// Holder crashed, fenced, or peer link dropped mid-channel -> WS `1001`.
    HolderChanged,
    /// Client fell behind the bounded per-channel queue -> WS `1001`.
    SlowClient,
    /// Caller's credential was revoked or membership removed -> WS `1008`.
    AuthRevoked,
    /// Attached app session ended on the holder -> WS `1008`.
    AppSessionEnded,
}

/// Callback invoked when the replica drops/unsubscribes a forwarded channel
/// or app session, sending `ChannelClose` to the holder.
pub struct ForwardChannelDropGuard {
    on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl ForwardChannelDropGuard {
    /// Create a drop guard that invokes `on_drop` once when dropped.
    pub fn new(on_drop: impl FnOnce() + Send + 'static) -> Self {
        Self {
            on_drop: Some(Box::new(on_drop)),
        }
    }
}

impl Drop for ForwardChannelDropGuard {
    fn drop(&mut self) {
        if let Some(f) = self.on_drop.take() {
            f();
        }
    }
}

/// Active forwarded subscription channel returned by [`ReplicaForwarder::open_channel`].
pub struct ForwardChannelHandle {
    /// JSON-RPC ack frame to send to the client (contains `result.subscriptionId`).
    pub ack: String,
    /// Subscription ID allocated by the holder (used to key `ConnSubs` for
    /// unsubscribe / `replaceGroup` / `MAX_WORKER_SUBSCRIPTIONS`).
    pub subscription_id: String,
    /// Bounded stream of JSON-RPC notification frames from the holder.
    pub frames: mpsc::Receiver<String>,
    /// Out-of-band terminal close signal (never blocked by a full `frames` queue).
    pub closed: watch::Receiver<Option<ForwardChannelClose>>,
    /// Drop guard that notifies the holder (`ChannelClose`) when the replica
    /// tears down the channel.
    pub drop_guard: ForwardChannelDropGuard,
}

/// Outcome of opening a forwarded subscription channel on the holder.
pub enum ForwardChannelOutcome {
    /// Channel opened on the holder; replica should send `ack` and pump `frames`.
    Opened(ForwardChannelHandle),
    /// Channel did not open (validation error, not-found, holder-unavailable,
    /// etc.); send the JSON-RPC frame if present.
    Response(Option<String>),
    /// Holder rejected the caller's credential or membership -> WS `1008`.
    AuthRevoked,
}

/// Async sender for piping subsequent raw frames from a forwarded app WS
/// connection (`app.session.attach`) to the holder over `/internal/forward`.
pub type ForwardAppFrameSender =
    Arc<dyn Fn(String) -> BoxFuture<'static, Result<(), ()>> + Send + Sync>;

/// Active forwarded `app.session.attach` whole-socket session.
pub struct ForwardAppSessionHandle {
    /// JSON-RPC attach success frame to send to the app client.
    pub ack: String,
    /// Bounded stream of JSON-RPC reply/notification frames from the holder.
    pub frames: mpsc::Receiver<String>,
    /// Out-of-band terminal close signal.
    pub closed: watch::Receiver<Option<ForwardChannelClose>>,
    /// Pipes every subsequent raw JSON-RPC frame from the app client to the holder.
    pub send_frame: ForwardAppFrameSender,
    /// Drop guard that sends `ChannelClose` to the holder when the app WS closes.
    pub drop_guard: ForwardChannelDropGuard,
}

/// Outcome of forwarding `app.session.attach` to the tenant holder.
pub enum ForwardAppAttachOutcome {
    /// Attach succeeded; replica switches the socket into forwarded-app mode.
    Attached(ForwardAppSessionHandle),
    /// Attach failed; replica sends the error frame (if any) and closes with `1008`.
    Rejected(Option<String>),
    /// Holder rejected the caller's credential or membership -> WS `1008`.
    AuthRevoked,
}

/// Which streaming RPC family a forwarded stream belongs to (P3b).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ForwardStreamKind {
    /// `host.execStream` (`requestId`, `host:exec:*`).
    HostExecStream,
    /// `terminal.create` (`terminalId`, `terminal:*`).
    Terminal,
    /// `remoteLinkTraffic.start` (`remoteLinkTraffic:records`).
    RemoteLinkTraffic,
}

impl ForwardStreamKind {
    /// Classify a stream-opening RPC method name.
    #[must_use]
    pub fn from_open_method(method: &str) -> Option<Self> {
        match method {
            "host.execStream" => Some(Self::HostExecStream),
            "terminal.create" => Some(Self::Terminal),
            "remoteLinkTraffic.start" => Some(Self::RemoteLinkTraffic),
            _ => None,
        }
    }
}

/// Active forwarded stream (`host.execStream`, `terminal.create`,
/// `remoteLinkTraffic.start`) on a replica.
pub struct ForwardStreamHandle {
    /// JSON-RPC open acknowledgement frame to send to the client first.
    pub ack: String,
    /// Stream kind (determines synthetic holder-loss terminal event).
    pub kind: ForwardStreamKind,
    /// Holder-assigned resource identifier (`requestId` or `terminalId`, or
    /// empty for `remoteLinkTraffic.start`).
    pub resource_id: String,
    /// Workspace identifier for synthetic terminal events, if scoped.
    pub workspace_id: String,
    /// Bounded stream of raw serialized `intent_core::Event` JSON strings from
    /// the holder (capped at [`FORWARD_CHANNEL_QUEUE_CAPACITY`]).
    pub frames: mpsc::Receiver<String>,
    /// Out-of-band terminal close signal.
    pub closed: watch::Receiver<Option<ForwardChannelClose>>,
    /// Drop guard that sends `ChannelClose` to the holder when the stream ends.
    pub drop_guard: ForwardChannelDropGuard,
}

/// Outcome of opening a forwarded stream on the resource holder.
pub enum ForwardStreamOutcome {
    /// Stream opened on the holder; replica should send `ack` and pump events.
    Opened(ForwardStreamHandle),
    /// Stream did not open (validation error, holder-unavailable, etc.); send
    /// the JSON-RPC frame if present.
    Response(Option<String>),
    /// Holder rejected the caller's credential or membership -> WS `1008`.
    AuthRevoked,
}

/// Request metadata for forwarding a `/tunnel` WebSocket upgrade to the holder.
#[derive(Clone)]
pub struct ForwardTunnelRequest {
    /// Authenticated caller established at the replica `/tunnel` upgrade.
    pub caller: Option<Caller>,
    /// Wire credential metadata for holder-side re-verification against the store.
    pub credential: Option<WireCredential>,
    /// Guest preview workspace binding (`?workspaceId=`), if caller is a guest.
    pub guest_workspace: Option<intent_core::WorkspaceId>,
    /// Client IP address for audit/logging.
    pub client_ip: Option<IpAddr>,
}

/// Active forwarded `/tunnel` binary WebSocket bridge to the tenant holder.
pub struct ForwardTunnelHandle {
    /// Bounded client -> holder binary mux frame channel.
    pub to_holder: mpsc::Sender<Vec<u8>>,
    /// Bounded holder -> client binary mux frame channel.
    pub from_holder: mpsc::Receiver<Vec<u8>>,
    /// Out-of-band terminal close signal (e.g. `HolderChanged` -> client `1001`,
    /// `AuthRevoked` -> client `1008`).
    pub closed: watch::Receiver<Option<ForwardChannelClose>>,
    /// Drop guard that tears down the upstream `/internal/tunnel` task.
    pub drop_guard: ForwardChannelDropGuard,
}

/// Outcome of dialing `/internal/tunnel` on the holder before sending `101`.
pub enum ForwardTunnelOutcome {
    /// Upstream `/internal/tunnel` authenticated and accepted; replica may send
    /// `101 Switching Protocols` and proxy binary mux frames verbatim.
    Opened(ForwardTunnelHandle),
    /// Upgrade rejected before `101` (e.g. `403`, `401`, or `503` when no live
    /// holder is available).
    Rejected { status: u16, reason: &'static str },
}

/// Server-installed forwarder for refused RPCs, channels, streams, and `/tunnel`
/// on a replica.
///
/// Desktop `intentd` installs none; `intentd-server` installs its pooled
/// `/internal/forward` + `/internal/tunnel` mTLS forwarder when
/// `INTENTD_SERVER_FORWARDING=1`.
pub trait ReplicaForwarder: Send + Sync + 'static {
    /// Forward one refused unary call to the resource holder and return its
    /// JSON-RPC response frame (or an [`ForwardUnaryOutcome::AuthRevoked`] signal).
    fn forward_unary(&self, req: ForwardUnaryRequest) -> BoxFuture<'_, ForwardUnaryOutcome>;

    /// Open a forwarded subscription channel (`agent.subscribe`,
    /// `agent.workers.subscribe`, `chat.subscribe`, `workspace.subscribe`) on
    /// the resource holder.
    fn open_channel(&self, req: ForwardUnaryRequest) -> BoxFuture<'_, ForwardChannelOutcome> {
        let rpc_id = req.rpc_id.unwrap_or(Value::Null);
        Box::pin(async move {
            ForwardChannelOutcome::Response(Some(
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "error": {
                        "code": -32603,
                        "message": "Channel forwarding not supported by this forwarder",
                    }
                })
                .to_string(),
            ))
        })
    }

    /// Forward `app.session.attach` to the tenant holder and enter whole-socket
    /// forwarded-app mode on success.
    fn attach_app_session(
        &self,
        req: ForwardUnaryRequest,
    ) -> BoxFuture<'_, ForwardAppAttachOutcome> {
        let rpc_id = req.rpc_id.unwrap_or(Value::Null);
        Box::pin(async move {
            ForwardAppAttachOutcome::Rejected(Some(
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "error": {
                        "code": -32603,
                        "message": "App session forwarding not supported by this forwarder",
                    }
                })
                .to_string(),
            ))
        })
    }

    /// Open a forwarded stream (`host.execStream`, `terminal.create`,
    /// `remoteLinkTraffic.start`) on the resource holder.
    fn open_stream(&self, req: ForwardUnaryRequest) -> BoxFuture<'_, ForwardStreamOutcome> {
        let rpc_id = req.rpc_id.unwrap_or(Value::Null);
        Box::pin(async move {
            ForwardStreamOutcome::Response(Some(
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "error": {
                        "code": -32603,
                        "message": "Stream forwarding not supported by this forwarder",
                    }
                })
                .to_string(),
            ))
        })
    }

    /// Dial `/internal/tunnel` on the tenant holder over `HopKind::ServerPeerMtls`
    /// and return a binary mux frame bridge.
    fn open_tunnel(&self, _req: ForwardTunnelRequest) -> BoxFuture<'_, ForwardTunnelOutcome> {
        Box::pin(async {
            ForwardTunnelOutcome::Rejected {
                status: 403,
                reason: "Forbidden",
            }
        })
    }

    /// Notify the forwarder that client connection `parent_conn_id` dropped on
    /// this replica so in-flight forwarded calls, channels, and streams can be torn down.
    fn notify_conn_dropped(&self, parent_conn_id: u64) -> BoxFuture<'_, ()>;
}
