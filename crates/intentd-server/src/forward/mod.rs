//! Server-to-server internal forwarding link (router phase 2, P1a).
//!
//! Server-only (`intentd-server`; never linked into desktop `intentd`).
//!
//! When `INTENTD_SERVER_FORWARDING=1`, `intentd-server` accepts peer-authenticated
//! mTLS WebSocket mux links on `/internal/forward` (`HopKind::ServerPeerMtls`,
//! leaf cert carrying `urn:intent:peer:server`). When off (the default), every
//! hop kind receives `404 Not Found` on `/internal/*`.

pub mod channel;
pub mod channel_client;
pub mod client;
pub mod drain;
pub mod envelope;
pub mod resolver;
pub mod reverse;
pub mod server;
pub mod tunnel;

use std::time::Duration;

pub use client::{
    HolderLookupFn, PeerLinkPool, PeerPoolConfig, PeerTarget, ReverseCallSendError, ServerForwarder,
};
pub use drain::{PeerLinkDrain, PEER_LINK_DRAIN_GRACE};
#[cfg(feature = "postgres")]
pub use resolver::PostgresResourceResolver;
pub use resolver::{ResourceHolderResolver, ResourceSlot, MACHINE_LINK_LEASE_SCOPE};

pub use envelope::{
    forward_timeout_frame, holder_changed_frame, holder_unavailable_frame, server_overloaded_frame,
    ChannelCloseReason, ForwardChannelKey, ForwardEnvelope, ForwardKind, ForwardReply,
    ForwardReplyFrame, ForwardedCaller, ForwardedDesktopConnection, TunnelOpenRequest,
    TunnelOpenResponse, MAX_PEER_FRAME_BYTES,
};
pub use reverse::handle_reverse_call_envelope;
#[cfg(feature = "postgres")]
pub use reverse::ClusterReverseRegistry;
pub use server::{handle_internal_forward_ws, ForwardTargetLookup, MountedForwardTarget};

/// Internal server-peer forwarding path served only on `HopKind::ServerPeerMtls`
/// when [`FORWARDING_ENV`] is enabled.
pub const INTERNAL_FORWARD_PATH: &str = "/internal/forward";

/// Internal server-peer `/tunnel` forwarding path served only on
/// `HopKind::ServerPeerMtls` when [`FORWARDING_ENV`] is enabled (P3b).
pub const INTERNAL_TUNNEL_PATH: &str = "/internal/tunnel";

/// Environment variable enabling `/internal/forward` and replica-to-holder
/// unary RPC forwarding. Off by default (`0`).
pub const FORWARDING_ENV: &str = "INTENTD_SERVER_FORWARDING";

/// Optional environment variable capping in-flight forwarded calls per replica
/// (default [`DEFAULT_FORWARD_MAX_INFLIGHT`] = 256).
pub const FORWARD_MAX_INFLIGHT_ENV: &str = "INTENTD_SERVER_FORWARD_MAX_INFLIGHT";

/// Optional TLS SNI server name override when dialing peer `intentd-server`
/// instances on `/internal/forward` (defaults to the host part of `internal_addr`).
pub const PEER_SERVER_NAME_ENV: &str = "INTENTD_SERVER_PEER_SERVER_NAME";

/// Default per-replica cap on concurrent in-flight forwarded calls (P0 §9).
pub const DEFAULT_FORWARD_MAX_INFLIGHT: usize = 256;

/// Default per-call deadline for forwarded unary RPCs (P0 §9). A method
/// whose holder-side budget is longer gets that budget plus a margin
/// (`intent_transport::forward_deadline`).
pub const DEFAULT_FORWARD_TIMEOUT: Duration =
    intent_transport::forward_deadline::DEFAULT_FORWARD_DEADLINE;

/// Default holder-gap grace window before returning `holder-unavailable` (P0 §4.2 / §9).
pub const DEFAULT_HOLDER_GAP_GRACE: Duration = Duration::from_secs(2);

/// Default poll interval during the holder-gap grace window (P0 §9).
pub const DEFAULT_HOLDER_GAP_POLL: Duration = Duration::from_millis(200);

/// Default peer mux ping interval (P0 §2.1).
pub const DEFAULT_PEER_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

/// Default peer mux pong timeout (P0 §2.1).
pub const DEFAULT_PEER_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(20);

/// Default bounded outbound queue capacity per peer link (P0 §9).
pub const PEER_OUTBOUND_QUEUE_CAPACITY: usize = 1024;

/// Parse [`FORWARDING_ENV`]: off (`false`) when unset or `0`/`false`, on (`true`)
/// when `1`/`true`.
///
/// # Errors
/// When the value is neither a boolean flag nor empty.
pub fn forwarding_from_env(raw: Option<&str>) -> Result<bool, String> {
    let Some(value) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(false);
    };
    match value {
        "0" | "false" | "FALSE" => Ok(false),
        "1" | "true" | "TRUE" => Ok(true),
        other => Err(format!("{FORWARDING_ENV}: {other:?} (expected 0 or 1)")),
    }
}

/// Parse [`FORWARD_MAX_INFLIGHT_ENV`]: defaults to [`DEFAULT_FORWARD_MAX_INFLIGHT`].
///
/// # Errors
/// When the value is not a positive integer.
pub fn forward_max_inflight_from_env(raw: Option<&str>) -> Result<usize, String> {
    let Some(value) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(DEFAULT_FORWARD_MAX_INFLIGHT);
    };
    let parsed: usize = value
        .parse()
        .map_err(|_| format!("{FORWARD_MAX_INFLIGHT_ENV}: {value:?} is not a positive integer"))?;
    if parsed == 0 {
        return Err(format!("{FORWARD_MAX_INFLIGHT_ENV} must be at least 1"));
    }
    Ok(parsed)
}
