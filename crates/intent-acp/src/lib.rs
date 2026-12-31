//! intent-acp — ACP client, session multiplexing, agent→BE MCP server (§3.1, §6).
//!
//! Depends on `intent-core` and `intent-providers` (§3.2 rule 3). It must NOT
//! depend on `intent-services`; instead it calls back into business logic
//! through the `WorkspaceApi` trait (defined in core, implemented in services),
//! breaking the `services → acp → services` cycle (§6.8).
//!
//! M3.3 lands the client core: spawning piped-stdio providers ([`spawn`]), the
//! serialized NDJSON JSON-RPC transport ([`transport`]), and the ACP handshake
//! ([`handshake`]). M3.4 adds session new/load/prompt/streaming ([`session`]);
//! M3.5 adds the client-served handlers ([`handler`]) backed by a sandboxed file
//! service ([`fs`]), mediated permission prompts ([`permission`]), and the
//! terminal stub ([`terminal`]). M3.7 adds the agent→BE MCP server
//! ([`mcp_server`]), the universal MCP config conversions ([`mcp_config`]), the
//! baseline-env + redaction helpers ([`mcp_env`]), and the per-agent-type tool
//! denylist ([`tool_restrictions`]).

pub mod callback_registration;
pub mod codex_sandbox;
pub mod control_marker;
#[cfg(unix)]
pub mod descendant_sweep;
pub mod error;
pub mod fs;
pub mod handler;
pub mod handshake;
pub mod intent_app_kit;
pub use intent_core::io_priority;
pub mod mcp_bridge;
pub mod mcp_config;
pub(crate) mod mcp_env;
pub mod mcp_server;
pub mod permission;
pub mod profile_env;
pub mod review_monitoring;
pub mod session;
pub mod session_import;
pub mod spawn;
pub mod steering;
pub mod terminal;
pub(crate) mod tool_restrictions;
pub mod transport;
pub mod workers;

#[cfg(unix)]
pub use descendant_sweep::{descendant_pids, descendant_pids_many, sweep_escaped_descendants};
pub use error::{
    is_quota_exceeded, is_transient_provider_fetch_failure, is_transient_upstream_disconnect,
    message_is_quota_exceeded, AcpError, AcpResult, JsonRpcError, PROMPT_IDLE_TIMEOUT_PREFIX,
    PROVIDER_STALL_PREFIX,
};
pub use fs::FileService;
pub use handler::{
    cursor_ask_question_skipped, ClientRequestHandler, EventSink, SinkEvent,
    CURSOR_ASK_QUESTION_METHOD, CURSOR_TASK_METHOD,
};
pub use handshake::{
    handshake, handshake_within, handshake_within_with_workers, initialize_timeout,
    NPX_INITIALIZE_TIMEOUT,
};
pub use mcp_bridge::{
    bridge_auth_line, run_stdio_bridge, serve_mcp_handler_tcp, serve_workspace_mcp_tcp, McpBridge,
    McpHandler, BRIDGE_TOKEN_ENV,
};
pub use mcp_config::{
    apply_baseline_env_to_stdio_servers, normalize_mcp_servers, normalize_spaced_bridge_command,
    to_acp_session_mcp_servers, to_auggie_mcp_config, to_opencode_mcp_config, NormalizedMcpServer,
    NormalizedMcpServers,
};
pub use mcp_env::is_likely_secret_env_key;
pub use mcp_env::{build_baseline_mcp_env_from_process, EnvMap};
pub use mcp_server::bindings_prelude_for_bridge;
pub use mcp_server::bindings_prelude_for_workspace;
pub use mcp_server::default_workspace_api_timeout;
pub use mcp_server::dispatch_script_method;
pub use mcp_server::workspace_api_docs::{
    WorkspaceApiDocs, WORKSPACE_API_DOCS_V1, WORKSPACE_API_DOCS_V3_10, WORKSPACE_API_DOCS_V3_21,
    WORKSPACE_API_DOCS_V3_24,
};
pub use mcp_server::{
    make_workspace_host_for_bridge, HostFrameRouter, SpecialistModelOption, SpecialistModelOptions,
    WorkspaceMcpServer, MCP_PROTOCOL_VERSION, WORKSPACE_API_SYSTEM_PROMPT_HEADING,
    WORKSPACE_MCP_SERVER_NAME,
};
pub use permission::{
    PermissionOutcome, PermissionPolicy, PermissionRegistry, PermissionRequestData,
};
pub use profile_env::{NodeAccountDirMissing, ProfileEnv};
pub use session::{MappedToolCall, MappedUpdate};
pub use spawn::{spawn_provider, AgentPriority, LaunchMode, NpxLaunchDir, SpawnOptions};
pub use terminal::{TerminalCreateParams, TerminalExitInfo, TerminalHost, TerminalOutputInfo};
pub use tool_restrictions::{
    get_native_tools_to_remove, get_tool_denylist_for_agent_type, get_tools_to_remove,
    CLAUDE_CODE_ORCHESTRATOR_DISALLOWED_TOOLS, DROID_ORCHESTRATOR_DISALLOWED_TOOLS,
    EXECUTION_TOOLS, FILE_WRITE_TOOLS, SUBAGENT_TOOLS,
};
pub use transport::{
    Connection, ConnectionHooks, IncomingNotification, IncomingRequest, PendingCall,
};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod tests_wsapi5;

#[cfg(test)]
mod tests_mcp_identity;

#[cfg(any(test, feature = "test-hooks"))]
pub mod egress_registry;

#[cfg(all(unix, any(test, feature = "test-hooks")))]
pub mod fake_npx;

#[cfg(test)]
mod tests_hidden_field_egress;

#[cfg(test)]
mod tests_large_note;

#[cfg(test)]
mod tests_hook_get;

#[cfg(test)]
mod tests_call_ledger;

/// Test-only process-global env setup. Runs before `main()` — and therefore
/// before any test threads exist, making `set_var` race-free. Node children
/// spawned by lib tests (e.g. MCP fixture servers) inherit this and skip
/// `module.enableCompileCache()`, which would otherwise leave a
/// `node-compile-cache/` residue at the TMPDIR root after the suite.
#[cfg(test)]
#[ctor::ctor(unsafe)]
fn disable_node_compile_cache() {
    std::env::set_var("NODE_DISABLE_COMPILE_CACHE", "1");
    // Dead local proxy: see `intentd_test_support::block_test_egress`.
    intentd_test_support::block_test_egress();
}
