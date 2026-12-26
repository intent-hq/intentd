//! intent-transport — listeners + JSON-RPC router (§16).
//!
//! Depends ONLY on `intent-core` and `intent-services` (§3.2 rule 2); it never
//! touches `intent-store` directly. This guarantees the WS router and the agent
//! MCP server share one code path. This slice implements the UDS listener and
//! the transport-agnostic JSON-RPC router.

pub use intent_core::Result;
pub use intent_services::Services;

pub use accept_backoff::{sleep_unless_shutdown, AcceptBackoff, AcceptFailure};
pub use agent_rpc::LoopbackAgentRpc;
pub use auth::{
    constant_time_str_eq, generate_token, get_or_create_token, hash_token, is_allowed_origin,
    AsyncTokenStore, FileTokenStore, OriginPolicy, SecretTokenStore, TokenStore,
};
pub use connection_set::{ConnectionGuard, ConnectionHook, ConnectionSet};
pub use context::{
    current_caller, is_tcp_connection, with_caller, with_connection_context, with_request_context,
    Caller,
};
pub use control::{
    FileWatchStatus, HomeLockWait, IdleUpdateCheckStatus, LaunchWait, LoadAverage, LockHolder,
    LockWait, LockWaiter, RemoteLinks, RunnerWaits, SystemControl, SystemStatus,
};
pub use drafts::handle_frame as drafts_fast_path;
pub use forward::{
    ForwardAppAttachOutcome, ForwardAppFrameSender, ForwardAppSessionHandle, ForwardChannelClose,
    ForwardChannelDropGuard, ForwardChannelHandle, ForwardChannelOutcome, ForwardStreamHandle,
    ForwardStreamKind, ForwardStreamOutcome, ForwardTunnelHandle, ForwardTunnelOutcome,
    ForwardTunnelRequest, ForwardUnaryOutcome, ForwardUnaryRequest, ReplicaForwarder,
    FORWARD_CHANNEL_QUEUE_CAPACITY,
};
pub use host_env::{
    detect_has_display, detect_host_environment, local_hostname, pretty_hostname, HostEnvironment,
};
pub use invite::InviteLinkResolver;
#[cfg(windows)]
pub use listener::pipe_name_for_socket_path;
#[cfg(unix)]
pub use listener::{bind_uds, serve_bound_uds_with_connections, serve_uds_with_connections};
pub use listener::{serve_uds, serve_uds_with_reverse};
pub use protocol::{
    MAX_INBOUND_MESSAGE_BYTES, MAX_OUTBOUND_MESSAGE_BYTES, PEER_PROTOCOL_VERSION, PROTOCOL_VERSION,
    ROUTER_PROTOCOL_VERSION,
};
pub use reverse::{
    ClientPresence, ClientTransition, ClusterReverseBridge, LiveClient, LocalDesktopEntry,
    PrimaryReverseGuard, PrimaryReverseRegistry, RemoteDesktopEntry, RemoteReverseError,
    ResolvedClient, ReverseChannel, ReverseClientIdentity, ReverseError, ReverseTransport,
};
pub use router::handle_message;
pub use rpc_limit::RpcLimiter;
pub use server::{
    advertised_hosts, collect_bind_interfaces, collect_local_ips, collect_local_ipv6s, parse_bind,
    MachineRoutesResolver, PairingSnapshot, ServerPairingInfo,
};
pub use tls::{
    build_internal_client_tls_config, build_mtls_server_tls_config,
    build_mtls_server_tls_config_with_peer_ca, build_server_tls_config,
    classify_internal_peer_cert, classify_internal_peer_cert_pem, ensure_tls_certificate,
    fingerprint_from_der, generate_certificate, inspect_cert, load_or_generate_cert,
    parse_certs_pem, parse_key_pem, parse_tls_certificate, ring_crypto_provider, CertStatus,
    InternalPeerRole, TlsCertificate, PEER_ROLE_ROUTER_URI, PEER_ROLE_SERVER_URI,
};
pub use ws::{
    AcceptedHop, ForwardedAppOutbound, ForwardedAppStart, ForwardedChannelStart,
    ForwardedStreamStart, GuestConnectionLimits, OpenedForwardedAppSession, OpenedForwardedChannel,
    OpenedForwardedStream, SharedGuestLimits, SharedGuestSeats, SharedSeat, WsApiServer, WsOptions,
    BEARER_SUBPROTOCOL_PREFIX, GUEST_CAP_RETRY_AFTER_SECS,
};

/// This crate's version, which ships in `intentd`'s release-plz version
/// group: what `client.hello` advertises for a composition without its own
/// daemon binary version.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

static EMBEDDED_BUILD_COMMIT: std::sync::OnceLock<Option<&'static str>> =
    std::sync::OnceLock::new();

/// Register the binary's build-time source commit once at startup so
/// `intent-transport` does not need a git-watching `build.rs` (which
/// otherwise invalidates this crate on every commit).
pub fn init_build_commit(commit: Option<&'static str>) {
    let _ = EMBEDDED_BUILD_COMMIT.set(commit);
}

/// Source commit embedded in the running binary at build time, when available.
#[must_use]
pub fn build_commit() -> Option<&'static str> {
    EMBEDDED_BUILD_COMMIT.get().copied().flatten()
}

/// Test-only process-global env setup. Runs before `main()` — and therefore
/// before any test threads exist, making `set_var` race-free. Node children
/// spawned by lib tests (e.g. real provider CLIs in host-ops probes) inherit
/// this and skip `module.enableCompileCache()`, which would otherwise leave a
/// `node-compile-cache/` residue at the TMPDIR root after the suite.
#[cfg(test)]
#[ctor::ctor(unsafe)]
fn disable_node_compile_cache() {
    std::env::set_var("NODE_DISABLE_COMPILE_CACHE", "1");
}

pub mod accept_backoff;
pub mod agent_rpc;
mod agent_workers;
mod app_conn;
pub mod auth;
mod backends;
pub(crate) mod browser;
pub mod catalog;
mod client;
mod conflate;
mod conn;
pub mod connection_set;
pub mod context;
pub mod control;
mod drafts;
mod events;
pub mod forward;
pub mod forward_conn_state;
pub mod forward_deadline;
#[cfg(all(test, debug_assertions))]
mod future_size_tests;
pub mod host;
pub mod host_env;
mod host_ops;
pub mod http_head;
mod invite;
pub mod lifecycle;
pub mod listener;
pub mod media;
pub mod node_link;
pub mod pairing;
mod panic_guard;
mod plain_folder_gate;
pub(crate) mod policy_assert;
mod presence;
mod private_output;
pub mod request_role;
mod retired_gate;
pub use private_output::OutboundFrame;
mod protocol;
pub mod replica_gate;
pub mod replica_resource;
pub mod reverse;
pub mod router;
pub(crate) mod rpc_limit;
pub mod server;
mod stack_frame;
pub mod startup;
mod subscriptions;
pub mod tls;
pub mod tunnel;
pub mod ws;
