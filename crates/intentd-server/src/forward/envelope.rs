//! Wire envelope and JSON-RPC error contract for `/internal/forward` (P0 §2.2, §4, §9, §13).

use std::net::IpAddr;

use intent_core::{HostRole, PrincipalId};
use intent_transport::MAX_OUTBOUND_MESSAGE_BYTES;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// Maximum WebSocket frame/message size on `/internal/forward`:
/// `MAX_OUTBOUND_MESSAGE_BYTES` (40 MiB) + 64 KiB envelope overhead so any valid
/// 40 MiB JSON-RPC payload never fails peer framing (P0 §9).
pub const MAX_PEER_FRAME_BYTES: usize = MAX_OUTBOUND_MESSAGE_BYTES + 64 * 1024;

/// Multiplexed frame sent from a replica (caller) to a holder over `/internal/forward`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForwardEnvelope {
    pub tenant_id: String,
    pub source_instance_id: String,
    pub stream_id: u64,
    pub parent_conn_id: u64,
    pub kind: ForwardKind,
    pub caller: ForwardedCaller,
    pub client_id: Option<String>,
    pub device_name: Option<String>,
    pub is_tcp: bool,
    pub desktop: Option<ForwardedDesktopConnection>,
    pub client_ip: IpAddr,
    pub rpc_id: Option<Value>,
    pub method: String,
    pub params: Value,
    pub deadline_ms: u64,
    /// The replica connection's own `client.hello` identity, taken from its
    /// reverse registry binding (never from `params`). The holder re-binds it
    /// for the call so hello-gated methods behave as on a direct connection.
    /// Absent from older replicas, which the holder treats as un-hello'd.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hello: Option<ForwardedHello>,
}

/// Hello'd client identity carried on a forwarded unary call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardedHello {
    pub client_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default = "empty_object")]
    pub capabilities: Value,
    #[serde(default)]
    pub host: intent_core::ClientHostInfo,
}

fn empty_object() -> Value {
    json!({})
}

impl From<intent_transport::ReverseClientIdentity> for ForwardedHello {
    fn from(identity: intent_transport::ReverseClientIdentity) -> Self {
        Self {
            client_id: identity.client_id.0,
            name: identity.name,
            capabilities: identity.capabilities,
            host: identity.host,
        }
    }
}

impl From<ForwardedHello> for intent_transport::ReverseClientIdentity {
    fn from(hello: ForwardedHello) -> Self {
        Self {
            client_id: intent_core::ClientId(hello.client_id),
            name: hello.name,
            capabilities: hello.capabilities,
            host: hello.host,
        }
    }
}

/// Unique isolation key for a forwarded channel or app session on a shared
/// `/internal/forward` peer link (Coordinator condition: prevents cross-tenant
/// or cross-connection notification leaks, including after `stream_id` reuse).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ForwardChannelKey {
    pub tenant_id: String,
    pub parent_conn_id: u64,
    pub stream_id: u64,
}

/// Reason a holder-side forwarded channel or app session closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChannelCloseReason {
    /// Channel ended cleanly on the holder (e.g. target agent deleted).
    Ended,
    /// Holder fenced or lost ownership mid-channel -> replica closes WS `1001`.
    HolderChanged,
    /// Caller credential revoked or membership removed -> replica closes WS `1008`.
    AuthRevoked,
    /// Attached app session ended on the holder -> replica closes WS `1008`.
    AppSessionEnded,
}

/// Frame kind on `/internal/forward` (P1 unary + P3a channels/app sessions).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForwardKind {
    /// One unary JSON-RPC request (or notification when `rpc_id` is `None`).
    Unary,
    /// Cancel an in-flight unary `stream_id` (e.g. after replica timeout).
    Cancel,
    /// The client WebSocket `parent_conn_id` dropped on the replica; cancel all
    /// in-flight work, channels, and opened app sessions bound to it.
    ParentConnDropped,
    /// Holder-to-replica reverse RPC targeting a specific desktop connection
    /// (`desktop.client_id`, `desktop.connection_epoch`, `desktop.principal_id`)
    /// hosted by the receiving process (P4).
    ReverseCall,
    /// Open a subscription channel (`agent.subscribe`, `agent.workers.subscribe`,
    /// `chat.subscribe`, `workspace.subscribe`) on the holder.
    ChannelOpen,
    /// Close an open forwarded channel or app session identified by
    /// `(tenant_id, parent_conn_id, stream_id)`.
    ChannelClose,
    /// Forward `app.session.attach` to the tenant holder to enter whole-socket
    /// forwarded-app mode.
    AppSessionAttach,
    /// Forward one raw JSON-RPC frame from an attached app WS on the replica
    /// to its holder-side `OpenedForwardedAppSession`.
    AppSessionFrame,
    /// Open a forwarded stream (`host.execStream`, `terminal.create`,
    /// `remoteLinkTraffic.start`) on the holder (P3b).
    StreamOpen,
}

/// Authenticated caller metadata carried across `/internal/forward` (P0 §2.2).
/// Every credential is re-verified at the holder against the store before dispatch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForwardedCaller {
    LegacyOwner {
        principal_id: PrincipalId,
        token_hash: String,
    },
    Principal {
        principal_id: PrincipalId,
        host_role: HostRole,
        token_hash: String,
    },
    /// An Intent cloud sign-in on a cloud tenant (monorepo cloud accounts
    /// design §6.7): the holder re-checks the session against its
    /// revocation set and the mirrored host role before every call.
    Cloud {
        principal_id: PrincipalId,
        host_role: HostRole,
        session: intent_core::cloud_session::CloudSession,
    },
    App {
        app_id: String,
        session_id: String,
        level: String,
    },
    UnauthenticatedInvite,
}

impl ForwardedCaller {
    /// Principal bound to this forwarded caller, if it is a wire principal.
    #[must_use]
    pub fn principal_id(&self) -> Option<&PrincipalId> {
        match self {
            Self::LegacyOwner { principal_id, .. }
            | Self::Principal { principal_id, .. }
            | Self::Cloud { principal_id, .. } => Some(principal_id),
            Self::App { .. } | Self::UnauthenticatedInvite => None,
        }
    }
}

/// Desktop connection identity established by `client.hello` on the replica.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardedDesktopConnection {
    pub client_id: String,
    pub principal_id: PrincipalId,
    pub connection_epoch: String,
}

/// Multiplexed reply frame sent from holder back to replica over `/internal/forward`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForwardReplyFrame {
    pub stream_id: u64,
    pub outcome: ForwardReply,
}

/// Outcome of one forwarded unary call on the holder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForwardReply {
    /// Complete JSON-RPC response object (embedded as JSON without string
    /// double-escaping so 40 MiB payloads stay within `MAX_PEER_FRAME_BYTES`),
    /// or `None` for notifications.
    RpcResponse(Option<Value>),
    /// Pre-dispatch check failed: this process is not the unfenced holder of
    /// `tenant_id`. Guaranteed zero side effects; replica may retry once (§13.3).
    NotHolder,
    /// Holdership was lost after dispatch started. Outcome is unknown; replica
    /// must NOT retry (§13.3, §13.4).
    HolderChanged,
    /// Credential was revoked, host role changed, or desktop principal mismatched;
    /// replica closes the client WS with `1008 Policy Violation`.
    AuthRevoked { reason: String },
    /// Successful reverse RPC result returned by the target desktop (P4).
    ReverseOk(Value),
    /// Reverse RPC failed on the receiving process (forbidden, timeout, or
    /// desktop-returned JSON-RPC error) (P4).
    ReverseErr {
        code: i64,
        message: String,
        data: Option<Value>,
        timed_out: bool,
    },
    /// Target `(connection_epoch, client_id)` is not live on the receiving
    /// process (stale `desktop_connection` row) (P4).
    ReverseTargetGone,
    /// Forwarded subscription channel opened on the holder.
    ChannelOpened {
        tenant_id: String,
        parent_conn_id: u64,
        ack: Value,
        subscription_id: String,
    },
    /// One notification frame emitted by an open forwarded subscription channel.
    ChannelNotify {
        tenant_id: String,
        parent_conn_id: u64,
        frame: Value,
    },
    /// Open forwarded subscription channel terminated on the holder.
    ChannelClosed {
        tenant_id: String,
        parent_conn_id: u64,
        reason: ChannelCloseReason,
    },
    /// Forwarded `app.session.attach` succeeded on the holder.
    AppSessionAttached {
        tenant_id: String,
        parent_conn_id: u64,
        ack: Value,
    },
    /// One response or notification frame from an attached app session on the holder.
    AppSessionNotify {
        tenant_id: String,
        parent_conn_id: u64,
        frame: Value,
    },
    /// Attached app session terminated on the holder.
    AppSessionClosed {
        tenant_id: String,
        parent_conn_id: u64,
        reason: ChannelCloseReason,
    },
    /// Forwarded stream (`host.execStream`, `terminal.create`,
    /// `remoteLinkTraffic.start`) opened on the holder (P3b).
    StreamOpened {
        tenant_id: String,
        parent_conn_id: u64,
        ack: Value,
        resource_id: String,
    },
    /// One event emitted by an open forwarded stream on the holder (P3b).
    StreamNotify {
        tenant_id: String,
        parent_conn_id: u64,
        frame: Value,
    },
    /// Open forwarded stream terminated on the holder (P3b).
    StreamClosed {
        tenant_id: String,
        parent_conn_id: u64,
        reason: ChannelCloseReason,
    },
    /// Last frame of a link the stopping process closes (`stream_id` 0,
    /// [`super::drain`]). `may_have_run` names every envelope it read and may
    /// have dispatched without answering. It read nothing after this frame,
    /// so a call still pending on the replica that is not named never ran: the
    /// replica treats it as `NotHolder`. A named one is a post-send loss
    /// (`HolderChanged`). A replica that predates this frame cannot parse it
    /// and drops the link, as it did when the process exited.
    Goaway { may_have_run: Vec<u64> },
}

/// First JSON text frame sent by a replica over `/internal/tunnel` (P3b)
/// before binary tunnel mux frames begin.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TunnelOpenRequest {
    pub tenant_id: String,
    pub source_instance_id: String,
    pub caller: ForwardedCaller,
    #[serde(default)]
    pub guest_workspace_id: Option<String>,
}

/// Holder's JSON text response to [`TunnelOpenRequest`] on `/internal/tunnel`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TunnelOpenResponse {
    /// Accepted; binary tunnel mux frames follow immediately on this WebSocket.
    Ok,
    /// Pre-dispatch check failed: this process is not the unfenced holder of
    /// `tenant_id`. Replica may retry once against a newly resolved holder.
    NotHolder,
    /// Caller credential or guest preview admission was rejected at the holder.
    AuthRevoked { reason: String },
}

/// JSON-RPC error frame when no live holder is available after the 2 s grace
/// window (pre-send, zero side effects: `retryable: true`).
#[must_use]
pub fn holder_unavailable_frame(rpc_id: &Value) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "error": {
            "code": -32603,
            "message": "Resource holder temporarily unavailable",
            "data": {
                "code": "holder-unavailable",
                "retryable": true,
            }
        }
    })
    .to_string()
}

/// JSON-RPC error frame when holdership is lost after the request was sent
/// (§13.4: `retryable: false`, `outcome: "unknown"` because a write may have committed).
#[must_use]
pub fn holder_changed_frame(rpc_id: &Value) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "error": {
            "code": -32603,
            "message": "Resource holder changed while request was in flight",
            "data": {
                "code": "holder-changed",
                "retryable": false,
                "outcome": "unknown",
            }
        }
    })
    .to_string()
}

/// JSON-RPC error frame when a forwarded unary call times out.
///
/// Per §13.4:
/// - Before send (`after_send == false`): `retryable: true` (nothing ran).
/// - After send (`after_send == true`): `retryable: false`, `outcome: "unknown"`
///   (a write may have committed on the holder).
#[must_use]
pub fn forward_timeout_frame(rpc_id: &Value, after_send: bool) -> String {
    let data = if after_send {
        json!({
            "code": "forward-timeout",
            "retryable": false,
            "outcome": "unknown",
        })
    } else {
        json!({
            "code": "forward-timeout",
            "retryable": true,
        })
    };
    json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "error": {
            "code": -32603,
            "message": "Forwarded request timed out",
            "data": data,
        }
    })
    .to_string()
}

/// JSON-RPC error frame when the replica's forward-concurrency cap is full (P0 §9).
#[must_use]
pub fn server_overloaded_frame(rpc_id: &Value) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "error": {
            "code": -32011,
            "message": "Server overloaded",
            "data": {
                "code": "server-overloaded",
                "retryable": true,
            }
        }
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope_json() -> Value {
        json!({
            "tenant_id": "t",
            "source_instance_id": "peer",
            "stream_id": 1,
            "parent_conn_id": 2,
            "kind": "Unary",
            "caller": "UnauthenticatedInvite",
            "client_id": null,
            "device_name": null,
            "is_tcp": true,
            "desktop": null,
            "client_ip": "127.0.0.1",
            "rpc_id": 1,
            "method": "browser.listTabs",
            "params": {},
            "deadline_ms": 1000
        })
    }

    /// An older replica's envelope (no `hello`) still parses, as un-hello'd,
    /// and a `None` hello is not serialized, so an older holder sees the
    /// envelope it always did.
    #[test]
    fn hello_is_optional_on_the_wire() {
        let old: ForwardEnvelope = serde_json::from_value(envelope_json()).unwrap();
        assert_eq!(old.hello, None);
        let back = serde_json::to_value(&old).unwrap();
        assert!(back.get("hello").is_none(), "{back}");
    }

    /// A hello with only its id fills the same defaults as a direct hello
    /// (`capabilities: {}`) and round-trips unchanged.
    #[test]
    fn hello_round_trips_with_direct_hello_defaults() {
        let mut raw = envelope_json();
        raw["hello"] = json!({ "client_id": "p-1:desk" });
        let env: ForwardEnvelope = serde_json::from_value(raw).unwrap();
        let hello = env.hello.clone().unwrap();
        assert_eq!(hello.client_id, "p-1:desk");
        assert_eq!(hello.capabilities, json!({}));
        assert_eq!(hello.name, None);
        let again: ForwardEnvelope =
            serde_json::from_value(serde_json::to_value(&env).unwrap()).unwrap();
        assert_eq!(again.hello, Some(hello.clone()));
        let identity: intent_transport::ReverseClientIdentity = hello.clone().into();
        assert_eq!(ForwardedHello::from(identity), hello);
    }
}
