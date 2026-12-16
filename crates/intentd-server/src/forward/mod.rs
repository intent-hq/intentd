//! Server-to-server internal forwarding link (router phase 2, P1a).
//!
//! Server-only (`intentd-server`; never linked into desktop `intentd`).
//!
//! When `INTENTD_SERVER_FORWARDING=1`, `intentd-server` accepts peer-authenticated
//! mTLS WebSocket mux links on `/internal/forward` (`HopKind::ServerPeerMtls`,
//! leaf cert carrying `urn:intent:peer:server`). When off (the default), every
//! hop kind receives `404 Not Found` on `/internal/*`.

pub mod envelope;
pub mod server;

use std::time::Duration;

pub use envelope::{
    forward_timeout_frame, holder_changed_frame, holder_unavailable_frame, server_overloaded_frame,
    ForwardEnvelope, ForwardKind, ForwardReply, ForwardReplyFrame, ForwardedCaller,
    ForwardedDesktopConnection, MAX_PEER_FRAME_BYTES,
};
pub use server::{handle_internal_forward_ws, ForwardTargetLookup, MountedForwardTarget};

/// Internal server-peer forwarding path served only on `HopKind::ServerPeerMtls`
/// when [`FORWARDING_ENV`] is enabled.
pub const INTERNAL_FORWARD_PATH: &str = "/internal/forward";

/// Environment variable enabling `/internal/forward` and replica-to-holder
/// unary RPC forwarding. Off by default (`0`).
pub const FORWARDING_ENV: &str = "INTENTD_SERVER_FORWARDING";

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
