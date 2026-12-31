//! External MCP-server lifecycle/config (§18.3, PROTOCOL §5.22): manage the set
//! of **user-configured external** MCP servers (distinct from the §6.8 agent→BE
//! callback). Config lives in the **sensitive** `mcp.servers` setting (`env`/
//! `headers` redacted over the wire); the [`McpHub`] spawns/stops/restarts
//! **stdio** servers, probes remote **http**/**sse** endpoints from the daemon
//! host, and a health monitor pings/re-probes them, pushing
//! `mcp.servers:status-changed` (§10) on every transition. Runtime status is
//! never persisted. Ports `mcp-hub.ts`/`server-manager.ts`/`health-monitor.ts`/
//! `user-mcp-settings.ts`.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use intent_acp::{Connection, ConnectionHooks, IncomingNotification};
use intent_core::settings_file::SettingsFile;
use intent_core::{events::MCP_SERVERS_STATUS_CHANGED, now_iso, Error, Result, WorkspaceId};
use intent_store::{NewEvent, Store};
use serde_json::{json, Map, Value};
use tokio::io::AsyncRead;
use tokio::process::{Child, Command};
use tokio::sync::{broadcast, mpsc, watch};
use uuid::Uuid;

use crate::mcp_client::cache::{CacheKind, McpCache};
use crate::mcp_client::events::{
    build_poll_params, build_stream_params, parse_events_list, parse_poll_response,
    parse_stream_notification, PollResponse, StreamNotification,
};
#[cfg(test)]
use crate::mcp_client::http::scrub_url;
use crate::mcp_client::http::{
    auth_failure_from_response, build_mcp_http_client, build_mcp_http_stream_client,
    check_http_status, classify_send_error, legacy_http_tool_session, modern_http_request,
    modern_http_request_raw, modern_list_events_paginated, modern_list_tools_paginated,
    post_test_connection, probe_http, HttpAuthFailure, HttpCallError, HttpProbeOutcome,
    HttpSseStream, SseFrame,
};
use crate::mcp_client::protocol::{
    attach_modern_meta, build_client_capabilities, classify_modern_rpc_error, extract_extensions,
    next_pagination_cursor, notification_subscription_id, parse_cache_hints, parse_discover_result,
    parse_result_type, select_modern_version, CacheScope, ModernRpcError, PageCacheAccumulator,
    ResultType,
};
use crate::mcp_client::subscriptions::{spawn_http_listener, spawn_stdio_listener};
use crate::mcp_client::{
    LegacyServerMeta, ModernServerMeta, ServerEra, MAX_PAGINATION_PAGES, MCP_CLIENT_NAME,
    MCP_EVENTS_EXTENSION_ID, MCP_LEGACY_STDIO_VERSION, MCP_MODERN_PROTOCOL_VERSION,
};
use crate::mcp_elicitation::{resolve_mrtr_retry_params, ElicitationContext, MAX_MRTR_ROUNDS};
use crate::mcp_oauth::McpOauthService;
use crate::settings::{AsyncSecretStore, REDACTED_PLACEHOLDER};
use crate::settings_registry::SettingsRegistry;
use crate::{system_actor, EventBus};

/// Keychain account for the sensitive `mcp.servers` setting (§9.8). Mirrors the
/// `SettingsService` redaction seam — the config (with secrets) lives here.
const SETTING_KEY: &str = "mcp.servers";
/// Timeout for the discovery / `initialize` / `tools/list` startup requests.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Overall wall-clock bound for one remote probe (handshake + follow-ups),
/// so a slow endpoint cannot hold a probe for multiple per-request timeouts.
const PROBE_TIMEOUT: Duration = Duration::from_secs(15);
/// Timeout for a single health `ping`.
const PING_TIMEOUT: Duration = Duration::from_secs(5);
/// Default timeout for a forwarded `tools/list` / `tools/call`.
const TOOL_TIMEOUT: Duration = Duration::from_secs(30);
/// Hard cap on a caller-supplied tool-call timeout, kept below the 60s hook
/// budget so a forwarded call always resolves within one hook run.
const TOOL_TIMEOUT_CAP: Duration = Duration::from_secs(55);
/// Why a stdio server is refused on an orchestrator, which starts no
/// process for a tenant.
const STDIO_REFUSED: &str = "stdio MCP servers are not supported on this backend: it runs no local processes for MCP servers. Use an http server instead.";
/// The built-in workspace server's name, never given to a user server.
const RESERVED_SERVER_NAME: &str = "workspace-mcp";
/// Bound on a remote agent's proxied `tools/call` (nodeProtocol 11), longer
/// than [`TOOL_TIMEOUT_CAP`]: it is the provider's own call, not a hook run.
const PROXY_TOOL_TIMEOUT: Duration =
    intent_core::remote_launch::workspace_api::MCP_PROXY_CALL_TIMEOUT;
/// Default health-check interval (parity: `HealthMonitor` 30s).
const HEALTH_INTERVAL: Duration = Duration::from_secs(30);
/// Consecutive ping failures before the monitor restarts a server (parity: 3).
const MAX_FAILURES: u32 = 3;
/// Grace window between SIGTERM and SIGKILL when reaping (PTY-host parity).
#[cfg(unix)]
const TERM_GRACE: Duration = Duration::from_millis(500);
/// Poll cadence while waiting for a reaped child to exit.
#[cfg(unix)]
const REAP_POLL: Duration = Duration::from_millis(25);

/// Epoch milliseconds (the `startedAt` shape in PROTOCOL §5.22's example).
fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Build a wire `McpServerStatus` (§5.22), omitting absent optional fields.
fn status_value(
    server_id: &str,
    state: &str,
    pid: Option<u32>,
    tool_count: Option<u64>,
    last_error: Option<&str>,
    started_at: Option<u64>,
) -> Value {
    let mut m = Map::new();
    m.insert("serverId".into(), json!(server_id));
    m.insert("state".into(), json!(state));
    if let Some(pid) = pid {
        m.insert("pid".into(), json!(pid));
    }
    if let Some(tc) = tool_count {
        m.insert("toolCount".into(), json!(tc));
    }
    if let Some(err) = last_error {
        m.insert("lastError".into(), json!(err));
    }
    if let Some(at) = started_at {
        m.insert("startedAt".into(), json!(at));
    }
    Value::Object(m)
}

/// A `stopped` status snapshot for `server_id`.
fn status_stopped(server_id: &str) -> Value {
    status_value(server_id, "stopped", None, None, None, None)
}

/// An `error` status snapshot carrying `last_error` for `server_id`.
fn status_error(server_id: &str, last_error: &str) -> Value {
    status_value(server_id, "error", None, None, Some(last_error), None)
}

/// An `auth_required` status snapshot for a remote server whose endpoint
/// rejected the daemon's configured or stored credentials.
fn status_auth_required(server_id: &str, last_error: &str) -> Value {
    status_value(
        server_id,
        "auth_required",
        None,
        None,
        Some(last_error),
        None,
    )
}

/// Attach additive MCP 2026-07-28 status metadata (`protocolVersion`, `extensions`,
/// `requiredScopes`) to an `McpServerStatus` object, omitting empty/absent fields.
fn enrich_status_metadata(
    status: &mut Value,
    era: Option<&ServerEra>,
    required_scopes: Option<&[String]>,
) {
    let Some(obj) = status.as_object_mut() else {
        return;
    };
    if let Some(era) = era {
        obj.insert("protocolVersion".to_string(), json!(era.protocol_version()));
        let exts = era.extensions();
        if !exts.is_empty() {
            obj.insert("extensions".to_string(), json!(exts));
        }
    }
    if let Some(scopes) = required_scopes.filter(|s| !s.is_empty()) {
        obj.insert("requiredScopes".to_string(), json!(scopes));
    }
}

/// The `id` of a config Value (empty when absent).
fn config_id(config: &Value) -> String {
    config
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

/// Return a copy of `config` with every `env`/`headers` **value** replaced by the
/// redaction placeholder (presence/placeholder only, PROTOCOL §5.22 / §5.12).
fn redact_config(config: &Value) -> Value {
    let mut c = config.clone();
    for key in ["env", "headers"] {
        if let Some(obj) = c.get_mut(key).and_then(Value::as_object_mut) {
            for (_k, val) in obj.iter_mut() {
                *val = json!(REDACTED_PLACEHOLDER);
            }
        }
    }
    c
}

/// Merge a client-supplied config that may echo the redaction placeholder
/// back over the stored one: for each `env`/`headers` key, the placeholder
/// means "keep the stored value" (dropped when the stored config has no such
/// key), a literal value replaces it, and an omitted key is deleted.
fn merge_redacted_secrets(mut incoming: Value, stored: &Value) -> Value {
    for key in ["env", "headers"] {
        let Some(obj) = incoming.get_mut(key).and_then(Value::as_object_mut) else {
            continue;
        };
        let stored_obj = stored.get(key).and_then(Value::as_object);
        obj.retain(|k, val| {
            if val.as_str() != Some(REDACTED_PLACEHOLDER) {
                return true;
            }
            match stored_obj.and_then(|s| s.get(k)) {
                Some(real) => {
                    *val = real.clone();
                    true
                }
                None => false,
            }
        });
    }
    incoming
}

/// Reject a config whose `env`/`headers` carry the redaction placeholder —
/// there is no stored value for `create` to resolve it against.
fn reject_redacted_secrets(config: &Value) -> Result<()> {
    for key in ["env", "headers"] {
        if let Some(obj) = config.get(key).and_then(Value::as_object) {
            if let Some(k) = obj
                .iter()
                .find(|(_, v)| v.as_str() == Some(REDACTED_PLACEHOLDER))
                .map(|(k, _)| k)
            {
                return Err(Error::InvalidParams(format!(
                    "{key}.{k} must not be the redaction placeholder"
                )));
            }
        }
    }
    Ok(())
}

/// Fill defaults + validate a wire `McpServerConfig` (§5.22). `forced_id` pins
/// the id (update); otherwise an absent id is generated. stdio requires a
/// `command`; http/sse require a `url`.
fn normalize_config(mut config: Value, forced_id: Option<&str>) -> Result<Value> {
    let obj = config
        .as_object_mut()
        .ok_or_else(|| Error::InvalidParams("config must be an object".to_string()))?;
    let id = match forced_id {
        Some(i) => i.to_string(),
        None => obj
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map_or_else(
                || format!("srv-{}", &Uuid::new_v4().simple().to_string()[..8]),
                String::from,
            ),
    };
    obj.insert("id".into(), json!(id));
    let transport = obj
        .get("transport")
        .and_then(Value::as_str)
        .unwrap_or("stdio")
        .to_string();
    if !["stdio", "http", "sse"].contains(&transport.as_str()) {
        return Err(Error::InvalidParams(format!(
            "invalid transport: {transport}"
        )));
    }
    obj.insert("transport".into(), json!(transport.clone()));
    validate_transport_fields(obj, &transport)?;
    if obj
        .get("name")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
    {
        obj.insert("name".into(), json!(id));
    }
    if !obj.get("enabled").is_some_and(Value::is_boolean) {
        obj.insert("enabled".into(), json!(false));
    }
    Ok(config)
}

/// Validate the transport-specific required fields of a config object.
fn validate_transport_fields(obj: &Map<String, Value>, transport: &str) -> Result<()> {
    if transport == "stdio" {
        let has_cmd = obj
            .get("command")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty());
        if !has_cmd {
            return Err(Error::InvalidParams(
                "stdio server requires a non-empty command".to_string(),
            ));
        }
    } else {
        let has_url = obj
            .get("url")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty());
        if !has_url {
            return Err(Error::InvalidParams(format!(
                "{transport} server requires a url"
            )));
        }
    }
    Ok(())
}

/// The effective `mcp.enableUserServers` gate (default `true`, §9.8 group A).
pub(crate) fn enable_user_servers(settings: &SettingsFile) -> bool {
    settings.mcp.enable_user_servers
}

/// The effective `mcp.disabledServers` list (ids that stay stopped, default `[]`).
pub(crate) fn disabled_servers(settings: &SettingsFile) -> Vec<String> {
    settings.mcp.disabled_servers.clone()
}

/// Persist the `mcp.disabledServers` list through the registry (`config.toml`).
/// Without a wired registry (read-only/test wiring) the write is a quiet no-op.
fn set_disabled_servers(registry: Option<&SettingsRegistry>, list: &[String]) -> Result<()> {
    match registry {
        Some(reg) => reg
            .apply(&[("mcp.disabledServers".to_string(), json!(list))])
            .map(|_| ()),
        None => Ok(()),
    }
}

/// Read the configured external servers from the sensitive `mcp.servers` secret,
/// keyed by id. A missing/garbled secret yields an empty map. Best-effort: errors
/// (timeout/backing failure) treated as absent.
pub(crate) async fn read_configs(secrets: &AsyncSecretStore) -> Map<String, Value> {
    match secrets.load(SETTING_KEY).await {
        Ok(Some(raw)) => serde_json::from_str::<Value>(&raw)
            .ok()
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default(),
        Ok(None) | Err(_) => Map::new(),
    }
}

/// The user's configs plus the servers of enabled plugins (Agent Plugins,
/// `plugin:<plugin>/<server>` ids). Plugin entries are derived on every read and
/// never persisted; a user server keeps its name when a plugin server clashes.
/// A plugin server listed in `disabled` (`mcp.disabledServers`) reads as
/// `enabled: false`, the way a switched-off user server does.
/// Under [`HostCatalogPolicy::TenantIsolated`] (cloud tenants and self-hosted
/// orchestrators), no plugin is read: the folder is the daemon process's own,
/// shared by every tenant it serves ([`crate::plugins::PluginPaths::for_catalog`]).
pub(crate) async fn read_all_configs(
    secrets: &AsyncSecretStore,
    disabled: &[String],
    policy: intent_core::HostCatalogPolicy,
) -> Map<String, Value> {
    read_all_configs_from(
        secrets,
        disabled,
        crate::plugins::PluginPaths::for_catalog(policy),
    )
    .await
}

/// [`read_all_configs`] with the plugin folder given (`None`: no plugins).
pub(crate) async fn read_all_configs_from(
    secrets: &AsyncSecretStore,
    disabled: &[String],
    plugin_paths: Option<crate::plugins::PluginPaths>,
) -> Map<String, Value> {
    let mut configs = read_configs(secrets).await;
    let Some(plugin_paths) = plugin_paths else {
        return configs;
    };
    let plugin_configs = tokio::task::spawn_blocking(move || {
        let plugins = crate::plugins::enabled_plugins(&plugin_paths);
        crate::plugins::ensure_data_dirs(&plugins);
        let exe = std::env::current_exe().unwrap_or_else(|_| "intentd".into());
        let (launcher, path) =
            intent_acp::normalize_spaced_bridge_command(&exe, std::env::var_os("PATH").as_deref());
        let env = path.map(|p| ("PATH".to_string(), p)).into_iter().collect();
        crate::plugins::mcp_configs(&plugins, &launcher, &env)
    })
    .await
    .unwrap_or_default();
    let taken: std::collections::HashSet<String> = configs
        .values()
        .filter_map(|c| c.get("name").and_then(Value::as_str).map(str::to_owned))
        .collect();
    for (id, mut config) in plugin_configs {
        if disabled.contains(&id) {
            config["enabled"] = json!(false);
        }
        let name = config
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if taken.contains(name) || configs.contains_key(&id) {
            tracing::warn!(server = %id, name, "plugin MCP server name is taken; skipping");
            continue;
        }
        configs.insert(id, config);
    }
    configs
}

/// Refuse a definition change on a plugin-provided server or a reserved id.
fn reject_plugin_server(server_id: &str) -> Result<()> {
    if !server_id.starts_with(crate::plugins::MCP_ID_PREFIX) {
        return Ok(());
    }
    Err(Error::InvalidParams(
        match crate::plugins::mcp_id_plugin(server_id) {
            Some(plugin) => {
                format!("mcp server {server_id} comes from plugin `{plugin}`; change the plugin instead")
            }
            None => format!(
                "mcp server ids starting with `{}` are reserved",
                crate::plugins::MCP_ID_PREFIX
            ),
        },
    ))
}

/// Persist the configured external servers back to the sensitive secret.
async fn write_configs(secrets: &AsyncSecretStore, map: &Map<String, Value>) -> Result<()> {
    let raw = serde_json::to_string(&Value::Object(map.clone()))
        .map_err(|e| Error::Internal(format!("encode mcp.servers failed: {e}")))?;
    secrets.store(SETTING_KEY, &raw).await
}

/// Resolved forwarding target for one tool request against a tracked server.
enum ToolTarget {
    /// Forward over the live stdio [`Connection`].
    Stdio {
        conn: Arc<Connection>,
        era: ServerEra,
    },
    /// Forward over a Streamable HTTP endpoint.
    Http {
        url: String,
        config: Value,
        generation: u64,
        era: ServerEra,
    },
}

/// Transport-specific runtime half of a tracked server entry.
enum ServerRuntime {
    /// A spawned stdio child + its JSON-RPC stdio connection. The child is
    /// boxed: `tokio::process::Child` is large on Windows, which would make
    /// the data-less `Remote` variant pay for it (`clippy::large_enum_variant`).
    Stdio {
        child: Box<Child>,
        pid: Option<u32>,
        conn: Arc<Connection>,
        notifications: broadcast::Sender<IncomingNotification>,
    },
    /// A remote (`http`/`sse`) endpoint probed over the network — no process.
    Remote,
    /// A failed stdio start has no process; retain its error until stopped or retried.
    FailedStdio,
}

/// A tracked MCP server: its config, transport runtime, negotiated protocol era,
/// the last published status, optional `subscriptions/listen` stop handle, and
/// the consecutive health-failure count (stdio only).
struct RunningServer {
    config: Value,
    runtime: ServerRuntime,
    era: Option<ServerEra>,
    listener_stop: Option<watch::Sender<bool>>,
    status: Value,
    failures: u32,
    generation: u64,
}

/// Shared runtime state for the [`McpHub`].
struct HubInner {
    servers: Mutex<HashMap<String, RunningServer>>,
    bus: Mutex<Option<EventBus>>,
    oauth_store: Option<Store>,
    cache: Arc<McpCache>,
    next_generation: AtomicU64,
    background_stop: tokio::sync::watch::Sender<bool>,
    /// Set on an orchestrator: stdio servers are refused ([`STDIO_REFUSED`]).
    stdio_refused: AtomicBool,
    /// Outbound HTTP SSRF egress policy for remote MCP probes, tool calls, and
    /// OAuth token refreshes.
    egress_policy: std::sync::RwLock<intent_core::EgressPolicy>,
    #[cfg(test)]
    before_reap: Mutex<Option<Arc<crate::CompletionClassifyPark>>>,
}

/// Runtime manager for external MCP servers (the `ServerManager` + `HealthMonitor`
/// + `McpHub` of §18.3 collapsed into one BE-owned handle). Cloneable; every
///   clone shares the same server map and event bus.
#[derive(Clone)]
pub struct McpHub {
    inner: Arc<HubInner>,
}

impl Default for McpHub {
    fn default() -> Self {
        Self::new()
    }
}

impl McpHub {
    /// Build an empty hub with no event bus wired yet.
    pub fn new() -> Self {
        Self::build(None)
    }

    /// Build an empty hub backed by the daemon store for refresh-aware OAuth
    /// header construction on remote probes and tool calls.
    pub(crate) fn with_oauth_store(store: Store) -> Self {
        Self::build(Some(store))
    }

    fn build(oauth_store: Option<Store>) -> Self {
        Self {
            inner: Arc::new(HubInner {
                servers: Mutex::new(HashMap::new()),
                bus: Mutex::new(None),
                oauth_store,
                cache: Arc::new(McpCache::default()),
                next_generation: AtomicU64::new(1),
                background_stop: tokio::sync::watch::channel(false).0,
                stdio_refused: AtomicBool::new(false),
                egress_policy: std::sync::RwLock::new(intent_core::EgressPolicy::Unrestricted),
                #[cfg(test)]
                before_reap: Mutex::new(None),
            }),
        }
    }

    /// Fence boot starts and health ticks while their current operation settles.
    pub fn begin_background_shutdown(&self) {
        self.inner.background_stop.send_replace(true);
    }

    #[must_use]
    pub fn background_stopping(&self) -> bool {
        *self.inner.background_stop.borrow()
    }

    /// Subscribe to the hub's background-shutdown signal (fires on daemon shutdown).
    #[must_use]
    pub(crate) fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.inner.background_stop.subscribe()
    }

    /// Refuse stdio servers from now on: definitions are rejected and a
    /// stored one is never spawned (a multi-tenant orchestrator, which runs
    /// no process for a tenant).
    pub fn refuse_stdio(&self) {
        self.inner.stdio_refused.store(true, Ordering::Relaxed);
    }

    pub(crate) fn set_stdio_refused(&self, refused: bool) {
        self.inner.stdio_refused.store(refused, Ordering::Relaxed);
    }

    fn stdio_refused(&self) -> bool {
        self.inner.stdio_refused.load(Ordering::Relaxed)
    }

    /// Update the outbound HTTP SSRF egress policy enforced by this hub for
    /// remote MCP probes, tool calls, and OAuth token refreshes.
    pub fn set_egress_policy(&self, policy: intent_core::EgressPolicy) {
        *self
            .inner
            .egress_policy
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = policy;
    }

    /// Current outbound HTTP SSRF egress policy enforced by this hub.
    #[must_use]
    pub fn egress_policy(&self) -> intent_core::EgressPolicy {
        self.inner
            .egress_policy
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn next_generation(&self) -> u64 {
        self.inner.next_generation.fetch_add(1, Ordering::Relaxed)
    }

    /// Wire the event bus the hub publishes `mcp.servers:status-changed` onto.
    pub(crate) fn set_event_bus(&self, bus: EventBus) {
        *self.inner.bus.lock().unwrap() = Some(bus);
    }

    /// Build + publish a self-sufficient `mcp.servers:status-changed` event
    /// (`{ serverId, status }`, §10.1) when a bus is wired.
    async fn publish_status(&self, status: &Value) {
        let bus = { self.inner.bus.lock().unwrap().clone() };
        let Some(bus) = bus else {
            return;
        };
        let server_id = status
            .get("serverId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let event = NewEvent {
            workspace_id: WorkspaceId::from_string(String::new()),
            timestamp: now_iso(),
            event_type: MCP_SERVERS_STATUS_CHANGED.to_string(),
            actor: system_actor(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: json!({ "serverId": server_id, "status": status }),
        };
        if let Err(e) = bus.publish(&event).await {
            tracing::warn!(error = %e, "failed to publish mcp.servers:status-changed");
        }
    }

    /// Last runtime status for `id`, or `stopped` when untracked.
    pub fn status(&self, id: &str) -> Value {
        self.inner
            .servers
            .lock()
            .unwrap()
            .get(id)
            .map_or_else(|| status_stopped(id), |rs| rs.status.clone())
    }

    /// The definitions of every tracked server, keyed by id.
    fn tracked_configs(&self) -> HashMap<String, Value> {
        self.inner
            .servers
            .lock()
            .unwrap()
            .iter()
            .map(|(id, rs)| (id.clone(), rs.config.clone()))
            .collect()
    }

    /// Remove + reap `id` without emitting a `stopped` event (used before a
    /// (re)start, where a `running`/`error` event follows).
    async fn stop_inner(&self, id: &str) -> bool {
        self.inner.cache.invalidate_server(id);
        let rs = self.inner.servers.lock().unwrap().remove(id);
        match rs {
            Some(mut rs) => {
                if let Some(stop) = rs.listener_stop.take() {
                    let _ = stop.send(true);
                }
                #[cfg(test)]
                {
                    let park = self.inner.before_reap.lock().unwrap().take();
                    if let Some(park) = park {
                        park.pause().await;
                    }
                }
                reap(&mut rs).await;
                true
            }
            None => false,
        }
    }

    /// Stop `id`, emitting `stopped` when a server was tracked.
    pub async fn stop(&self, id: &str) -> bool {
        let existed = self.stop_inner(id).await;
        if existed {
            self.publish_status(&status_stopped(id)).await;
        }
        existed
    }

    /// Start `config`. Replaces any existing instance and emits `running` (or
    /// `error`): stdio configs spawn a child + MCP handshake, `http`/`sse`
    /// configs are probed over the network from the daemon host. When
    /// `enable_user_servers` is false the server is left `stopped`.
    pub async fn start(&self, config: Value, enable_user_servers: bool) -> Value {
        let id = config_id(&config);
        self.stop_inner(&id).await;
        if !enable_user_servers {
            let st = status_stopped(&id);
            self.publish_status(&st).await;
            return st;
        }
        let transport = config
            .get("transport")
            .and_then(Value::as_str)
            .unwrap_or("stdio")
            .to_string();
        if transport != "stdio" {
            return self.start_remote(id, config).await;
        }
        let spawned = if self.stdio_refused() {
            Err(Error::InvalidParams(STDIO_REFUSED.to_owned()))
        } else {
            spawn_stdio(&config).await
        };
        match spawned {
            Ok(outcome) => {
                let mut status = status_value(
                    &id,
                    "running",
                    outcome.pid,
                    outcome.tool_count,
                    None,
                    Some(now_millis()),
                );
                enrich_status_metadata(&mut status, Some(&outcome.era), None);
                let initial_cache = outcome.tools_result.map(|tools_result| PendingToolsCache {
                    scope: outcome.tools_cache_scope,
                    auth_fp: "stdio".to_string(),
                    ttl_ms: outcome.tools_ttl_ms,
                    tools_result,
                    header_mappings: HashMap::new(),
                    captured_epoch: 0,
                });
                let conn = Arc::new(outcome.conn);
                let generation = self.next_generation();
                let listener_stop = self.maybe_spawn_stdio_subscription_listener(
                    &id,
                    generation,
                    &outcome.era,
                    &conn,
                    &outcome.notifications,
                );
                let rs = RunningServer {
                    config,
                    runtime: ServerRuntime::Stdio {
                        child: Box::new(outcome.child),
                        pid: outcome.pid,
                        conn,
                        notifications: outcome.notifications,
                    },
                    era: Some(outcome.era),
                    listener_stop,
                    status: status.clone(),
                    failures: 0,
                    generation,
                };
                self.register_runtime(id, rs, initial_cache).await;
                self.publish_status(&status).await;
                status
            }
            Err(e) => {
                let status = status_error(&id, &e.to_string());
                let rs = RunningServer {
                    config,
                    runtime: ServerRuntime::FailedStdio,
                    era: None,
                    listener_stop: None,
                    status: status.clone(),
                    failures: 0,
                    generation: self.next_generation(),
                };
                self.register_runtime(id, rs, None).await;
                self.publish_status(&status).await;
                status
            }
        }
    }

    /// Probe a remote (`http`/`sse`) config and register the outcome. Unlike a
    /// failed stdio spawn, a failed probe is retried by the health sweep —
    /// there is no process to restart, only status to flip.
    async fn start_remote(&self, id: String, config: Value) -> Value {
        let (status, era, pending_cache) = self.remote_probe_status(&id, &config).await;
        let generation = self.next_generation();
        let listener_stop = era.as_ref().and_then(|era| {
            self.maybe_spawn_http_subscription_listener(&id, generation, &config, era)
        });
        let rs = RunningServer {
            config,
            runtime: ServerRuntime::Remote,
            era,
            listener_stop,
            status: status.clone(),
            failures: 0,
            generation,
        };
        self.register_runtime(id, rs, pending_cache).await;
        self.publish_status(&status).await;
        status
    }

    /// A concurrent start can register during our handshake. Keep its displaced
    /// runtime owned until cleanup finishes, without holding the map lock.
    /// Invalidates prior cache entries and installs `initial_cache` atomically
    /// under `servers.lock()` so no stale in-flight fill can overtake the new runtime.
    async fn register_runtime(
        &self,
        id: String,
        server: RunningServer,
        initial_cache: Option<PendingToolsCache>,
    ) {
        let displaced = {
            let mut map = self.inner.servers.lock().unwrap();
            self.inner.cache.invalidate_server(&id);
            if let Some(fill) = initial_cache {
                let fresh_epoch = self.inner.cache.epoch(&id, CacheKind::ToolsList);
                self.inner.cache.put_if_epoch(
                    &id,
                    CacheKind::ToolsList,
                    fill.scope,
                    &fill.auth_fp,
                    fill.ttl_ms,
                    fill.tools_result,
                    fill.header_mappings,
                    fresh_epoch,
                );
            }
            map.insert(id, server)
        };
        if let Some(mut displaced) = displaced {
            if let Some(stop) = displaced.listener_stop.take() {
                let _ = stop.send(true);
            }
            reap(&mut displaced).await;
        }
    }

    fn is_current_generation(&self, id: &str, generation: u64) -> bool {
        self.inner
            .servers
            .lock()
            .unwrap()
            .get(id)
            .is_some_and(|rs| rs.generation == generation)
    }

    fn maybe_spawn_stdio_subscription_listener(
        &self,
        server_id: &str,
        generation: u64,
        era: &ServerEra,
        conn: &Arc<Connection>,
        notifications: &broadcast::Sender<IncomingNotification>,
    ) -> Option<watch::Sender<bool>> {
        let tools_changed = era.supports_tools_list_changed();
        let events_changed = era.supports_events_list_changed();
        if !era.is_modern() || (!tools_changed && !events_changed) {
            return None;
        }
        let (stop_tx, stop_rx) = watch::channel(false);
        let hub = self.clone();
        let sid = server_id.to_string();
        let on_tools_changed = Arc::new(move || {
            let hub = hub.clone();
            let sid = sid.clone();
            intent_core::spawn_daemon(async move {
                hub.refresh_tool_count_after_list_changed(&sid, generation)
                    .await;
            });
        });
        spawn_stdio_listener(
            server_id.to_string(),
            era.protocol_version().to_string(),
            Arc::clone(conn),
            notifications.subscribe(),
            Arc::clone(&self.inner.cache),
            tools_changed,
            events_changed,
            on_tools_changed,
            stop_rx,
        );
        Some(stop_tx)
    }

    fn maybe_spawn_http_subscription_listener(
        &self,
        server_id: &str,
        generation: u64,
        config: &Value,
        era: &ServerEra,
    ) -> Option<watch::Sender<bool>> {
        let tools_changed = era.supports_tools_list_changed();
        let events_changed = era.supports_events_list_changed();
        if !era.is_modern() || (!tools_changed && !events_changed) {
            return None;
        }
        let url = config.get("url").and_then(Value::as_str)?.to_string();
        if url.is_empty() {
            return None;
        }
        let (stop_tx, stop_rx) = watch::channel(false);
        let hub_headers = self.clone();
        let sid_headers = server_id.to_string();
        let cfg_headers = config.clone();
        let headers_fn = Arc::new(move || {
            let hub = hub_headers.clone();
            let sid = sid_headers.clone();
            let cfg = cfg_headers.clone();
            Box::pin(async move { hub.remote_headers(&sid, &cfg).await })
                as intent_core::BoxFuture<'static, Vec<(String, String)>>
        });
        let hub_egress = self.clone();
        let egress_fn = Arc::new(move || hub_egress.egress_policy());
        let hub_refresh = self.clone();
        let sid_refresh = server_id.to_string();
        let on_tools_changed = Arc::new(move || {
            let hub = hub_refresh.clone();
            let sid = sid_refresh.clone();
            intent_core::spawn_daemon(async move {
                hub.refresh_tool_count_after_list_changed(&sid, generation)
                    .await;
            });
        });
        spawn_http_listener(
            server_id.to_string(),
            era.protocol_version().to_string(),
            url,
            headers_fn,
            egress_fn,
            Arc::clone(&self.inner.cache),
            tools_changed,
            events_changed,
            on_tools_changed,
            stop_rx,
        );
        Some(stop_tx)
    }

    async fn refresh_tool_count_after_list_changed(&self, server_id: &str, generation: u64) {
        let Ok(result) = self.list_tools(server_id).await else {
            return;
        };
        let Some(new_count) = result
            .get("tools")
            .and_then(Value::as_array)
            .map(|a| a.len() as u64)
        else {
            return;
        };
        let updated = {
            let mut map = self.inner.servers.lock().unwrap();
            let Some(rs) = map.get_mut(server_id) else {
                return;
            };
            if rs.generation != generation {
                return;
            }
            if rs.status.get("toolCount").and_then(Value::as_u64) == Some(new_count) {
                return;
            }
            if let Some(obj) = rs.status.as_object_mut() {
                obj.insert("toolCount".to_string(), json!(new_count));
            }
            rs.status.clone()
        };
        self.publish_status(&updated).await;
    }

    /// Restart `config`: stop-then-start (emits `stopped` then `running`/`error`).
    pub async fn restart(&self, config: Value, enable_user_servers: bool) -> Value {
        let id = config_id(&config);
        self.stop(&id).await;
        self.start(config, enable_user_servers).await
    }

    /// One health sweep. Modern stdio servers are checked with child liveness +
    /// `server/discover` (since 2026-07-28 removes `ping`), legacy stdio servers
    /// use `ping`, and either is restarted after [`MAX_FAILURES`] consecutive
    /// failures. Remote (`http`/`sse`) servers are re-probed from the daemon
    /// host and their status flipped on transition — never restarted.
    async fn health_tick(&self) {
        enum Probe {
            Stdio {
                conn: Arc<Connection>,
                modern_version: Option<String>,
            },
            Remote(Value),
        }
        let targets: Vec<(String, Probe)> = {
            let mut map = self.inner.servers.lock().unwrap();
            map.iter_mut()
                .filter_map(|(id, rs)| {
                    let probe = match &mut rs.runtime {
                        ServerRuntime::Stdio { child, conn, .. } => {
                            // Fast-fail if child already exited.
                            if matches!(child.try_wait(), Ok(Some(_))) {
                                rs.failures = MAX_FAILURES;
                            }
                            let modern_version = match &rs.era {
                                Some(ServerEra::Modern(m)) => Some(m.version.clone()),
                                _ => None,
                            };
                            Probe::Stdio {
                                conn: conn.clone(),
                                modern_version,
                            }
                        }
                        ServerRuntime::Remote => Probe::Remote(rs.config.clone()),
                        ServerRuntime::FailedStdio => return None,
                    };
                    Some((id.clone(), probe))
                })
                .collect()
        };
        // Remote probes run concurrently (each bounded by [`PROBE_TIMEOUT`]),
        // so slow endpoints cannot serialize the sweep and starve stdio checks.
        // request-scope: allow — joined in place; MCP health probes (the hub and mcp.* methods are owner-only)
        let mut remote_probes = tokio::task::JoinSet::new();
        for (id, probe) in targets {
            if self.background_stopping() {
                break;
            }
            let (conn, modern_version) = match probe {
                Probe::Remote(config) => {
                    let hub = self.clone();
                    remote_probes.spawn(async move { hub.reprobe_remote(&id, &config).await });
                    continue;
                }
                Probe::Stdio {
                    conn,
                    modern_version,
                } => (conn, modern_version),
            };
            let healthy = match modern_version.as_deref() {
                Some(version) => health_discover(&conn, version).await,
                None => ping(&conn).await,
            };
            if healthy {
                if let Some(rs) = self.inner.servers.lock().unwrap().get_mut(&id) {
                    rs.failures = 0;
                }
                continue;
            }
            let (failures, config) = {
                let mut map = self.inner.servers.lock().unwrap();
                match map.get_mut(&id) {
                    Some(rs) => {
                        rs.failures += 1;
                        (rs.failures, rs.config.clone())
                    }
                    None => continue,
                }
            };
            if failures >= MAX_FAILURES && !self.background_stopping() {
                tracing::warn!(server = %id, "mcp server unhealthy; restarting");
                self.restart(config, true).await;
            }
        }
        while remote_probes.join_next().await.is_some() {}
    }

    /// Re-probe a remote server and store the fresh status, emitting
    /// `mcp.servers:status-changed` on a state transition. `startedAt` is
    /// preserved across consecutive `running` probes.
    async fn reprobe_remote(&self, id: &str, config: &Value) {
        let (mut next, era, pending_cache) = self.remote_probe_status(id, config).await;
        let (changed, maybe_spawn) = {
            let mut map = self.inner.servers.lock().unwrap();
            // The entry may have been stopped or replaced while the probe ran.
            let Some(rs) = map.get_mut(id) else { return };
            if !matches!(rs.runtime, ServerRuntime::Remote) || rs.config != *config {
                return;
            }
            if let Some(fill) = pending_cache {
                self.inner.cache.put_if_epoch(
                    id,
                    CacheKind::ToolsList,
                    fill.scope,
                    &fill.auth_fp,
                    fill.ttl_ms,
                    fill.tools_result,
                    fill.header_mappings,
                    fill.captured_epoch,
                );
            }
            let changed = rs.status.get("state") != next.get("state");
            if !changed {
                if let (Some(prev), Some(obj)) =
                    (rs.status.get("startedAt").cloned(), next.as_object_mut())
                {
                    obj.insert("startedAt".into(), prev);
                }
            }
            if era.is_some() {
                rs.era.clone_from(&era);
            }
            let spawn_info = if rs.listener_stop.is_none() {
                era.as_ref().map(|e| (rs.generation, e.clone()))
            } else {
                None
            };
            rs.status = next.clone();
            (changed, spawn_info)
        };
        if let Some((generation, era)) = maybe_spawn {
            if let Some(stop_tx) =
                self.maybe_spawn_http_subscription_listener(id, generation, config, &era)
            {
                let mut map = self.inner.servers.lock().unwrap();
                if let Some(rs) = map.get_mut(id) {
                    if rs.generation == generation && rs.listener_stop.is_none() {
                        rs.listener_stop = Some(stop_tx);
                    } else {
                        let _ = stop_tx.send(true);
                    }
                } else {
                    let _ = stop_tx.send(true);
                }
            }
        }
        if changed {
            self.publish_status(&next).await;
        }
    }

    /// Spawn the periodic health-monitor loop (ping + auto-restart). The first
    /// sweep runs after one interval; missed ticks are skipped.
    pub fn spawn_health_monitor(&self) -> tokio::task::JoinHandle<()> {
        self.spawn_health_monitor_with_interval(HEALTH_INTERVAL)
    }

    fn spawn_health_monitor_with_interval(
        &self,
        interval: Duration,
    ) -> tokio::task::JoinHandle<()> {
        let hub = self.clone();
        let mut stopping = self.inner.background_stop.subscribe();
        intent_core::spawn_daemon(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                tokio::select! {
                    biased;
                    _ = stopping.wait_for(|stop| *stop) => break,
                    _ = ticker.tick() => {}
                }
                hub.health_tick().await;
            }
        })
    }

    /// Reap every running server (clean daemon shutdown — no orphans, mirroring
    /// the PTY-host process-group reaping).
    pub async fn shutdown(&self) {
        let victims: Vec<RunningServer> = {
            let mut map = self.inner.servers.lock().unwrap();
            map.drain().map(|(_, rs)| rs).collect()
        };
        for mut rs in victims {
            if let Some(stop) = rs.listener_stop.take() {
                let _ = stop.send(true);
            }
            reap(&mut rs).await;
        }
    }

    // -- tool forwarding (tools/list + tools/call) --------------------------

    /// Resolve the forwarding target for a tracked server: the live stdio
    /// [`Connection`], or the url + headers of an `http` endpoint. Untracked
    /// ids are `NotFound`; `sse` servers don't support tool calls (the daemon
    /// only holds a reachability probe for them, never a live session).
    ///
    /// A remote entry whose tracked state is not `running` (a failed probe
    /// keeps it tracked as `error` so the health sweep re-probes it) is also
    /// `NotFound`: forwarding to it would bypass the hub's liveness state.
    /// The gate is never permanent — [`Self::health_tick`] re-probes every
    /// [`HEALTH_INTERVAL`] and a config update re-probes immediately, either
    /// of which flips a recovered server back to `running`.
    fn tool_target(&self, server_id: &str) -> Result<ToolTarget> {
        let map = self.inner.servers.lock().unwrap();
        let rs = map
            .get(server_id)
            .ok_or_else(|| Error::NotFound(format!("mcp server {server_id} is not running")))?;
        let default_legacy = || {
            ServerEra::Legacy(LegacyServerMeta {
                version: MCP_LEGACY_STDIO_VERSION.to_string(),
                extensions: Vec::new(),
            })
        };
        match &rs.runtime {
            ServerRuntime::Stdio { conn, .. } => Ok(ToolTarget::Stdio {
                conn: conn.clone(),
                era: rs.era.clone().unwrap_or_else(default_legacy),
            }),
            ServerRuntime::FailedStdio => Err(Error::NotFound(format!(
                "mcp server {server_id} is not running (state: error)"
            ))),
            ServerRuntime::Remote => {
                let transport = rs
                    .config
                    .get("transport")
                    .and_then(Value::as_str)
                    .unwrap_or("http");
                if transport == "sse" {
                    return Err(Error::Unsupported(
                        "tool calls not supported over sse".to_string(),
                    ));
                }
                let state = rs.status.get("state").and_then(Value::as_str);
                if state != Some("running") {
                    return Err(Error::NotFound(format!(
                        "mcp server {server_id} is not running (state: {})",
                        state.unwrap_or("unknown")
                    )));
                }
                let url = rs
                    .config
                    .get("url")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        Error::InvalidParams(format!("{transport} server requires a url"))
                    })?
                    .to_string();
                Ok(ToolTarget::Http {
                    url,
                    config: rs.config.clone(),
                    generation: rs.generation,
                    era: rs.era.clone().unwrap_or_else(default_legacy),
                })
            }
        }
    }

    /// Forward `tools/list` to a running server, returning the raw MCP result
    /// (`{ tools: [...] }`). Bounded by [`TOOL_TIMEOUT`].
    pub async fn list_tools(&self, server_id: &str) -> Result<Value> {
        self.forward(server_id, "tools/list", json!({}), TOOL_TIMEOUT)
            .await
    }

    /// Forward `tools/call` to a running server, returning the raw MCP result.
    /// `timeout` (capped at [`TOOL_TIMEOUT_CAP`]) defaults to [`TOOL_TIMEOUT`].
    pub async fn call_tool(
        &self,
        server_id: &str,
        tool_name: &str,
        args: Value,
        timeout: Option<Duration>,
    ) -> Result<Value> {
        self.call_tool_with_elicitation(server_id, tool_name, args, timeout, None)
            .await
    }

    /// Forward `tools/call` with optional interactive MRTR `input_required`
    /// elicitation support (enabled ONLY for interactive agent turns).
    pub(crate) async fn call_tool_with_elicitation(
        &self,
        server_id: &str,
        tool_name: &str,
        args: Value,
        timeout: Option<Duration>,
        elicitation_ctx: Option<&ElicitationContext>,
    ) -> Result<Value> {
        let timeout = timeout.unwrap_or(TOOL_TIMEOUT).min(TOOL_TIMEOUT_CAP);
        let params = json!({ "name": tool_name, "arguments": args });
        self.forward_with_elicitation(server_id, "tools/call", params, timeout, elicitation_ctx)
            .await
    }

    /// Return the configured human-readable name for `server_id`, falling back
    /// to `server_id` when no display name is set.
    pub(crate) fn server_display_name(&self, server_id: &str) -> String {
        let guard = self.inner.servers.lock().unwrap();
        guard
            .get(server_id)
            .and_then(|rs| rs.config.get("name").and_then(Value::as_str))
            .filter(|s| !s.is_empty())
            .map_or_else(|| server_id.to_string(), ToString::to_string)
    }

    /// Forward `tools/call` for a remote agent's provider, bounded by
    /// [`PROXY_TOOL_TIMEOUT`] instead of the `ws.mcp` cap.
    pub(crate) async fn proxy_call_tool(
        &self,
        server_id: &str,
        tool_name: &str,
        args: Value,
    ) -> Result<Value> {
        let params = json!({ "name": tool_name, "arguments": args });
        self.forward(server_id, "tools/call", params, PROXY_TOOL_TIMEOUT)
            .await
    }

    /// Whether the hub can take a tool request for `server_id` now; `false`
    /// when it is not running (another refusal, such as `sse`, passes).
    fn is_running(&self, server_id: &str) -> bool {
        !matches!(self.tool_target(server_id), Err(Error::NotFound(_)))
    }

    /// Forward one tool request to the server's transport. stdio reuses the
    /// live [`Connection`], and a request abandoned on timeout is followed by
    /// an MCP `notifications/cancelled` naming its id so the server can stop
    /// the work (the HTTP session below drops its connection instead); `http`
    /// runs a stateless streamable-HTTP session per call (initialize →
    /// notifications/initialized → the request), the whole session bounded
    /// by `timeout` on top of each request's own bound.
    async fn forward(
        &self,
        server_id: &str,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value> {
        self.forward_with_elicitation(server_id, method, params, timeout, None)
            .await
    }

    async fn forward_with_elicitation(
        &self,
        server_id: &str,
        method: &str,
        params: Value,
        timeout: Duration,
        elicitation_ctx: Option<&ElicitationContext>,
    ) -> Result<Value> {
        match self.tool_target(server_id)? {
            ToolTarget::Stdio { conn, era } => {
                self.forward_stdio(
                    server_id,
                    &conn,
                    &era,
                    method,
                    params,
                    timeout,
                    elicitation_ctx,
                )
                .await
            }
            ToolTarget::Http {
                url,
                config,
                generation,
                era,
            } => {
                self.forward_http(
                    server_id,
                    &url,
                    &config,
                    generation,
                    &era,
                    method,
                    params,
                    timeout,
                    elicitation_ctx,
                )
                .await
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "forwards one stdio MCP request with optional MRTR elicitation loop"
    )]
    async fn forward_stdio(
        &self,
        server_id: &str,
        conn: &Connection,
        era: &ServerEra,
        method: &str,
        params: Value,
        timeout: Duration,
        elicitation_ctx: Option<&ElicitationContext>,
    ) -> Result<Value> {
        let cancel = |id: i64| {
            (
                "notifications/cancelled".to_string(),
                json!({
                    "requestId": id,
                    "reason": format!("{method} timed out after {}ms", timeout.as_millis()),
                }),
            )
        };
        if let ServerEra::Modern(modern) = era {
            let caps = build_client_capabilities(elicitation_ctx.is_some());
            if method == "tools/list" {
                if let Some((cached, _)) =
                    self.inner
                        .cache
                        .get(server_id, CacheKind::ToolsList, "stdio")
                {
                    return Ok(cached);
                }
                let cache_epoch = self.inner.cache.epoch(server_id, CacheKind::ToolsList);
                let result =
                    stdio_list_tools_paginated(conn, &modern.version, &caps, timeout).await?;
                let (ttl_ms, scope) = parse_cache_hints(&result);
                self.inner.cache.put_if_epoch(
                    server_id,
                    CacheKind::ToolsList,
                    scope,
                    "stdio",
                    ttl_ms,
                    result.clone(),
                    HashMap::new(),
                    cache_epoch,
                );
                return Ok(result);
            }
            let base_params = params.clone();
            let mut current_params = params;
            let mut round = 0usize;
            loop {
                let params_with_meta = attach_modern_meta(current_params, &modern.version, &caps);
                let result = conn
                    .request_timeout_with_cancel(method, params_with_meta, timeout, cancel)
                    .await
                    .map_err(|e| match e {
                        intent_acp::AcpError::Timeout(_) => {
                            Error::Internal(format!("mcp {method} timed out"))
                        }
                        other => Error::Internal(format!("mcp {method} failed: {other}")),
                    })?;
                match parse_result_type(&result) {
                    ResultType::Complete => return Ok(result),
                    ResultType::InputRequired {
                        input_requests,
                        request_state,
                    } => {
                        let Some(ctx) = elicitation_ctx else {
                            return Err(Error::Unsupported(format!(
                                "mcp {method} requires interactive input (resultType: input_required)"
                            )));
                        };
                        if round >= MAX_MRTR_ROUNDS {
                            return Err(Error::Internal(format!(
                                "mcp {method} exceeded maximum multi round-trip limit ({MAX_MRTR_ROUNDS})"
                            )));
                        }
                        current_params = resolve_mrtr_retry_params(
                            &base_params,
                            input_requests.as_ref(),
                            request_state.as_deref(),
                            ctx,
                        )
                        .await?;
                        round += 1;
                    }
                    ResultType::Other(other) => {
                        return Err(Error::Unsupported(format!(
                            "mcp {method} returned unsupported resultType `{other}`"
                        )));
                    }
                }
            }
        }
        conn.request_timeout_with_cancel(method, params, timeout, cancel)
            .await
            .map_err(|e| match e {
                intent_acp::AcpError::Timeout(_) => {
                    Error::Internal(format!("mcp {method} timed out"))
                }
                other => Error::Internal(format!("mcp {method} failed: {other}")),
            })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "forwards one HTTP MCP request with cached era, generation fencing, and optional MRTR elicitation"
    )]
    async fn forward_http(
        &self,
        server_id: &str,
        url: &str,
        config: &Value,
        generation: u64,
        era: &ServerEra,
        method: &str,
        params: Value,
        timeout: Duration,
        elicitation_ctx: Option<&ElicitationContext>,
    ) -> Result<Value> {
        let headers = self.remote_headers(server_id, config).await;
        let egress_policy = self.egress_policy();
        let auth_fp = McpCache::auth_fingerprint(&headers);

        if let ServerEra::Modern(modern) = era {
            let caps = build_client_capabilities(elicitation_ctx.is_some());
            if method == "tools/list" {
                if let Some((cached, _)) =
                    self.inner
                        .cache
                        .get(server_id, CacheKind::ToolsList, &auth_fp)
                {
                    return Ok(cached);
                }
                let cache_epoch = self.inner.cache.epoch(server_id, CacheKind::ToolsList);
                let client = build_mcp_http_client(url, &egress_policy, timeout).await?;
                let outcome = tokio::time::timeout(
                    timeout,
                    modern_list_tools_paginated(&client, url, &headers, &modern.version, &caps),
                )
                .await
                .map_err(|_| Error::Internal(format!("mcp {method} timed out")))?;
                return match outcome {
                    Ok((result, mappings)) => {
                        if self.is_current_generation(server_id, generation) {
                            let (ttl_ms, scope) = parse_cache_hints(&result);
                            self.inner.cache.put_if_epoch(
                                server_id,
                                CacheKind::ToolsList,
                                scope,
                                &auth_fp,
                                ttl_ms,
                                result.clone(),
                                mappings,
                                cache_epoch,
                            );
                        }
                        Ok(result)
                    }
                    Err(HttpCallError::Auth(auth)) => {
                        self.mark_auth_required_detail(server_id, generation, &auth)
                            .await;
                        Err(Error::Internal(auth.message))
                    }
                    Err(e) => Err(e.into_error()),
                };
            }

            let client = build_mcp_http_client(url, &egress_policy, timeout).await?;
            let tool_name = params.get("name").and_then(Value::as_str).map(String::from);
            let base_params = params.clone();
            let mut current_params = params;
            let mut round = 0usize;

            loop {
                let mappings = tool_name.as_deref().and_then(|name| {
                    self.inner.cache.header_mappings_for(
                        server_id,
                        CacheKind::ToolsList,
                        &auth_fp,
                        name,
                    )
                });
                let first = tokio::time::timeout(
                    timeout,
                    modern_http_request_raw(
                        &client,
                        url,
                        &headers,
                        &modern.version,
                        &caps,
                        method,
                        current_params.clone(),
                        mappings.as_deref(),
                    ),
                )
                .await
                .map_err(|_| Error::Internal(format!("mcp {method} timed out")))?;

                let raw_result = match first {
                    Ok(result) => result,
                    Err(HttpCallError::HeaderMismatch(_)) if method == "tools/call" => {
                        // Per SEP-2243: refresh tools/list and retry once with updated headers.
                        self.inner
                            .cache
                            .invalidate_kind(server_id, CacheKind::ToolsList);
                        let refresh_epoch = self.inner.cache.epoch(server_id, CacheKind::ToolsList);
                        let refreshed = tokio::time::timeout(
                            timeout,
                            modern_list_tools_paginated(
                                &client,
                                url,
                                &headers,
                                &modern.version,
                                &caps,
                            ),
                        )
                        .await
                        .map_err(|_| Error::Internal(format!("mcp {method} timed out")))?;
                        let fresh_mappings = match refreshed {
                            Ok((list_res, map)) => {
                                let (ttl_ms, scope) = parse_cache_hints(&list_res);
                                let selected =
                                    tool_name.as_deref().and_then(|n| map.get(n).cloned());
                                if self.is_current_generation(server_id, generation) {
                                    self.inner.cache.put_if_epoch(
                                        server_id,
                                        CacheKind::ToolsList,
                                        scope,
                                        &auth_fp,
                                        ttl_ms,
                                        list_res,
                                        map,
                                        refresh_epoch,
                                    );
                                }
                                selected
                            }
                            Err(HttpCallError::Auth(auth)) => {
                                self.mark_auth_required_detail(server_id, generation, &auth)
                                    .await;
                                return Err(Error::Internal(auth.message));
                            }
                            Err(e) => return Err(e.into_error()),
                        };
                        let retry = tokio::time::timeout(
                            timeout,
                            modern_http_request_raw(
                                &client,
                                url,
                                &headers,
                                &modern.version,
                                &caps,
                                method,
                                current_params,
                                fresh_mappings.as_deref(),
                            ),
                        )
                        .await
                        .map_err(|_| Error::Internal(format!("mcp {method} timed out")))?;
                        match retry {
                            Ok(result) => result,
                            Err(HttpCallError::Auth(auth)) => {
                                self.mark_auth_required_detail(server_id, generation, &auth)
                                    .await;
                                return Err(Error::Internal(auth.message));
                            }
                            Err(e) => return Err(e.into_error()),
                        }
                    }
                    Err(HttpCallError::Auth(auth)) => {
                        self.mark_auth_required_detail(server_id, generation, &auth)
                            .await;
                        return Err(Error::Internal(auth.message));
                    }
                    Err(e) => return Err(e.into_error()),
                };

                match parse_result_type(&raw_result) {
                    ResultType::Complete => return Ok(raw_result),
                    ResultType::InputRequired {
                        input_requests,
                        request_state,
                    } => {
                        let Some(ctx) = elicitation_ctx else {
                            return Err(Error::Unsupported(format!(
                                "mcp {method} requires interactive input (resultType: input_required)"
                            )));
                        };
                        if round >= MAX_MRTR_ROUNDS {
                            return Err(Error::Internal(format!(
                                "mcp {method} exceeded maximum multi round-trip limit ({MAX_MRTR_ROUNDS})"
                            )));
                        }
                        current_params = resolve_mrtr_retry_params(
                            &base_params,
                            input_requests.as_ref(),
                            request_state.as_deref(),
                            ctx,
                        )
                        .await?;
                        round += 1;
                    }
                    ResultType::Other(other) => {
                        return Err(Error::Unsupported(format!(
                            "mcp {method} returned unsupported resultType `{other}`"
                        )));
                    }
                }
            }
        }

        let session = http_tool_session(url, &headers, method, params, timeout, &egress_policy);
        let outcome = tokio::time::timeout(timeout, session)
            .await
            .map_err(|_| Error::Internal(format!("mcp {method} timed out")))?;
        if let Err(error) = &outcome {
            if is_auth_failure(error) {
                self.mark_auth_required(server_id, generation, error).await;
            }
        }
        outcome
    }

    /// Build outbound headers for a saved remote config. An explicit
    /// `Authorization` config header wins; otherwise the daemon reads the
    /// server's stored OAuth bag and performs refresh when needed.
    async fn remote_headers(&self, server_id: &str, config: &Value) -> Vec<(String, String)> {
        let mut headers = config_headers(config);
        if headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        {
            return headers;
        }
        let Some(store) = self.inner.oauth_store.as_ref() else {
            return headers;
        };
        let server_url = config.get("url").and_then(Value::as_str);
        match McpOauthService::new(store)
            .with_egress_policy(self.egress_policy())
            .authorization_header_for_url(server_id, server_url)
            .await
        {
            Ok(Some(value)) => headers.push(("Authorization".to_string(), value)),
            Ok(None) => {}
            Err(error) => tracing::warn!(
                server = %server_id,
                error = %error,
                "failed to read mcp oauth bag; continuing without stored authorization"
            ),
        }
        headers
    }

    /// Probe a remote config and shape the result as its lifecycle status, negotiated era,
    /// and an optional fenced cache fill to commit once the caller verifies ownership.
    async fn remote_probe_status(
        &self,
        id: &str,
        config: &Value,
    ) -> (Value, Option<ServerEra>, Option<PendingToolsCache>) {
        let cache_epoch = self.inner.cache.epoch(id, CacheKind::ToolsList);
        let headers = self.remote_headers(id, config).await;
        let egress_policy = self.egress_policy();
        let auth_fp = McpCache::auth_fingerprint(&headers);
        match probe_remote(config, &headers, &egress_policy).await {
            Ok(Some(outcome)) => {
                let mut status = status_value(
                    id,
                    "running",
                    None,
                    outcome.tool_count,
                    None,
                    Some(now_millis()),
                );
                enrich_status_metadata(&mut status, Some(&outcome.era), None);
                let pending_cache = outcome.tools_result.map(|tools_result| PendingToolsCache {
                    scope: outcome.tools_cache_scope,
                    auth_fp,
                    ttl_ms: outcome.tools_ttl_ms,
                    tools_result,
                    header_mappings: outcome.tool_header_mappings,
                    captured_epoch: cache_epoch,
                });
                (status, Some(outcome.era), pending_cache)
            }
            Ok(None) => (
                status_value(id, "running", None, None, None, Some(now_millis())),
                None,
                None,
            ),
            Err(HttpCallError::Auth(auth)) => {
                let mut status = status_auth_required(id, &auth.message);
                enrich_status_metadata(&mut status, None, auth.required_scopes.as_deref());
                (status, None, None)
            }
            Err(err) => {
                let e = err.into_error();
                if is_auth_failure(&e) {
                    (status_auth_required(id, &e.to_string()), None, None)
                } else {
                    (status_error(id, &e.to_string()), None, None)
                }
            }
        }
    }

    /// Move a tracked remote server to `auth_required` after a forwarded HTTP
    /// request receives 401/403. Publish only on a real state transition.
    async fn mark_auth_required(&self, server_id: &str, generation: u64, error: &Error) {
        let status = status_auth_required(server_id, &error.to_string());
        self.apply_auth_required_status(server_id, generation, status)
            .await;
    }

    async fn mark_auth_required_detail(
        &self,
        server_id: &str,
        generation: u64,
        auth: &HttpAuthFailure,
    ) {
        let mut status = status_auth_required(server_id, &auth.message);
        enrich_status_metadata(&mut status, None, auth.required_scopes.as_deref());
        self.apply_auth_required_status(server_id, generation, status)
            .await;
    }

    async fn apply_auth_required_status(&self, server_id: &str, generation: u64, status: Value) {
        let changed = {
            let mut servers = self.inner.servers.lock().unwrap();
            let Some(server) = servers.get_mut(server_id) else {
                return;
            };
            if !matches!(server.runtime, ServerRuntime::Remote) || server.generation != generation {
                return;
            }
            let changed = server.status.get("state") != status.get("state")
                || server.status.get("requiredScopes") != status.get("requiredScopes");
            server.status = status.clone();
            changed
        };
        if changed {
            self.publish_status(&status).await;
        }
    }

    // -- Events extension (`io.modelcontextprotocol/events`, SEP-3415) ------

    /// Resolve a live event-capable target for `server_id`, refusing legacy
    /// servers or modern servers that did not advertise `io.modelcontextprotocol/events`.
    fn event_target(&self, server_id: &str) -> Result<EventTarget> {
        let map = self.inner.servers.lock().unwrap();
        let rs = map
            .get(server_id)
            .ok_or_else(|| Error::NotFound(format!("mcp server {server_id} is not running")))?;
        let Some(ServerEra::Modern(modern)) = &rs.era else {
            return Err(Error::Unsupported(format!(
                "mcp server {server_id} does not support MCP 2026-07-28 or the Events extension"
            )));
        };
        if !modern
            .extensions
            .iter()
            .any(|e| e == MCP_EVENTS_EXTENSION_ID)
        {
            return Err(Error::Unsupported(format!(
                "mcp server {server_id} does not advertise {MCP_EVENTS_EXTENSION_ID}"
            )));
        }
        match &rs.runtime {
            ServerRuntime::Stdio {
                conn,
                notifications,
                ..
            } => Ok(EventTarget::Stdio {
                conn: Arc::clone(conn),
                notifications: notifications.clone(),
                version: modern.version.clone(),
            }),
            ServerRuntime::FailedStdio => Err(Error::NotFound(format!(
                "mcp server {server_id} is not running (state: error)"
            ))),
            ServerRuntime::Remote => {
                let transport = rs
                    .config
                    .get("transport")
                    .and_then(Value::as_str)
                    .unwrap_or("http");
                if transport == "sse" {
                    return Err(Error::Unsupported(
                        "MCP Events extension is not supported over deprecated sse transport"
                            .to_string(),
                    ));
                }
                let state = rs.status.get("state").and_then(Value::as_str);
                if state != Some("running") {
                    return Err(Error::NotFound(format!(
                        "mcp server {server_id} is not running (state: {})",
                        state.unwrap_or("unknown")
                    )));
                }
                let url = rs
                    .config
                    .get("url")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        Error::InvalidParams(format!("{transport} server requires a url"))
                    })?
                    .to_string();
                Ok(EventTarget::Http {
                    url,
                    config: rs.config.clone(),
                    generation: rs.generation,
                    version: modern.version.clone(),
                })
            }
        }
    }

    /// List event types advertised by `server_id` via `events/list` (paginated,
    /// honoring `""` cursors, `ttlMs`/`cacheScope`, and `x-mcp-header` validation).
    pub(crate) async fn list_events(&self, server_id: &str) -> Result<Value> {
        let caps = build_client_capabilities(false);
        match self.event_target(server_id)? {
            EventTarget::Stdio { conn, version, .. } => {
                if let Some((cached, _)) =
                    self.inner
                        .cache
                        .get(server_id, CacheKind::EventsList, "stdio")
                {
                    return Ok(cached);
                }
                let cache_epoch = self.inner.cache.epoch(server_id, CacheKind::EventsList);
                let raw = stdio_list_events_paginated(&conn, &version, &caps, TOOL_TIMEOUT).await?;
                let (filtered, _, mappings) = parse_events_list(&raw);
                let (ttl_ms, scope) = parse_cache_hints(&filtered);
                self.inner.cache.put_if_epoch(
                    server_id,
                    CacheKind::EventsList,
                    scope,
                    "stdio",
                    ttl_ms,
                    filtered.clone(),
                    mappings,
                    cache_epoch,
                );
                Ok(filtered)
            }
            EventTarget::Http {
                url,
                config,
                generation,
                version,
            } => {
                let headers = self.remote_headers(server_id, &config).await;
                let auth_fp = McpCache::auth_fingerprint(&headers);
                if let Some((cached, _)) =
                    self.inner
                        .cache
                        .get(server_id, CacheKind::EventsList, &auth_fp)
                {
                    return Ok(cached);
                }
                let cache_epoch = self.inner.cache.epoch(server_id, CacheKind::EventsList);
                let policy = self.egress_policy();
                let client = build_mcp_http_client(&url, &policy, TOOL_TIMEOUT).await?;
                match modern_list_events_paginated(&client, &url, &headers, &version, &caps).await {
                    Ok((filtered, mappings)) => {
                        if self.is_current_generation(server_id, generation) {
                            let (ttl_ms, scope) = parse_cache_hints(&filtered);
                            self.inner.cache.put_if_epoch(
                                server_id,
                                CacheKind::EventsList,
                                scope,
                                &auth_fp,
                                ttl_ms,
                                filtered.clone(),
                                mappings,
                                cache_epoch,
                            );
                        }
                        Ok(filtered)
                    }
                    Err(HttpCallError::Auth(auth)) => {
                        self.mark_auth_required_detail(server_id, generation, &auth)
                            .await;
                        Err(Error::Internal(auth.message))
                    }
                    Err(err) => Err(err.into_error()),
                }
            }
        }
    }

    /// Execute one `events/poll` request against `server_id`, with automatic
    /// `-32020 HeaderMismatch` refresh of `events/list` + retry.
    pub(crate) async fn poll_events(
        &self,
        server_id: &str,
        event_name: &str,
        arguments: &Value,
        cursor: Option<&str>,
        max_age_ms: Option<i64>,
    ) -> std::result::Result<PollResponse, EventRpcFailure> {
        let caps = build_client_capabilities(false);
        let params = build_poll_params(event_name, arguments, cursor, max_age_ms);
        match self
            .event_target(server_id)
            .map_err(EventRpcFailure::Other)?
        {
            EventTarget::Stdio { conn, version, .. } => {
                let params_with_meta = attach_modern_meta(params, &version, &caps);
                let result = conn
                    .request_timeout("events/poll", params_with_meta, TOOL_TIMEOUT)
                    .await
                    .map_err(acp_err_to_event_failure)?;
                Ok(parse_poll_response(&result))
            }
            EventTarget::Http {
                url,
                config,
                generation,
                version,
            } => {
                let headers = self.remote_headers(server_id, &config).await;
                let auth_fp = McpCache::auth_fingerprint(&headers);
                let policy = self.egress_policy();
                let client = build_mcp_http_client(&url, &policy, TOOL_TIMEOUT)
                    .await
                    .map_err(EventRpcFailure::Other)?;
                let mut mappings = self.inner.cache.header_mappings_for(
                    server_id,
                    CacheKind::EventsList,
                    &auth_fp,
                    event_name,
                );
                for attempt in 0..2 {
                    match modern_http_request(
                        &client,
                        &url,
                        &headers,
                        &version,
                        &caps,
                        "events/poll",
                        params.clone(),
                        mappings.as_deref(),
                    )
                    .await
                    {
                        Ok(result) => return Ok(parse_poll_response(&result)),
                        Err(HttpCallError::HeaderMismatch(_)) if attempt == 0 => {
                            self.inner
                                .cache
                                .invalidate_kind(server_id, CacheKind::EventsList);
                            if let Ok((_, fresh_mappings)) = modern_list_events_paginated(
                                &client, &url, &headers, &version, &caps,
                            )
                            .await
                            {
                                mappings = fresh_mappings.get(event_name).cloned();
                            }
                        }
                        Err(HttpCallError::Auth(auth)) => {
                            self.mark_auth_required_detail(server_id, generation, &auth)
                                .await;
                            return Err(EventRpcFailure::Auth(auth.message));
                        }
                        Err(HttpCallError::RpcError {
                            code,
                            message,
                            data,
                        }) => {
                            return Err(EventRpcFailure::Rpc {
                                code,
                                message,
                                data,
                            });
                        }
                        Err(err) => return Err(EventRpcFailure::Other(err.into_error())),
                    }
                }
                Err(EventRpcFailure::Other(Error::Internal(
                    "events/poll header mismatch persisted after refresh".to_string(),
                )))
            }
        }
    }

    /// Open a long-lived `events/stream` push subscription against `server_id`
    /// (HTTP POST SSE or stdio pending request), with automatic `-32020` refresh + retry.
    pub(crate) async fn open_event_stream(
        &self,
        server_id: &str,
        event_name: &str,
        arguments: &Value,
        cursor: Option<&str>,
        max_age_ms: Option<i64>,
        heartbeat_ms: u64,
    ) -> std::result::Result<EventStreamHandle, EventRpcFailure> {
        let caps = build_client_capabilities(false);
        let params = build_stream_params(event_name, arguments, cursor, max_age_ms, heartbeat_ms);
        match self
            .event_target(server_id)
            .map_err(EventRpcFailure::Other)?
        {
            EventTarget::Stdio {
                conn,
                notifications,
                version,
            } => {
                let notif_rx = notifications.subscribe();
                let params_with_meta = attach_modern_meta(params, &version, &caps);
                let pending = conn
                    .start_request("events/stream", params_with_meta)
                    .await
                    .map_err(acp_err_to_event_failure)?;
                let request_id = pending.id();
                Ok(EventStreamHandle::Stdio {
                    conn,
                    pending: Box::pin(pending.wait()),
                    request_id,
                    notif_rx,
                })
            }
            EventTarget::Http {
                url,
                config,
                generation,
                version,
            } => {
                let headers = self.remote_headers(server_id, &config).await;
                let auth_fp = McpCache::auth_fingerprint(&headers);
                let policy = self.egress_policy();
                // Per SEP-3415: do not apply default request timeout to events/stream;
                // heartbeat watchdog governs stream liveness, while connect stays bounded.
                let client = build_mcp_http_stream_client(&url, &policy)
                    .await
                    .map_err(EventRpcFailure::Other)?;
                let mut mappings = self.inner.cache.header_mappings_for(
                    server_id,
                    CacheKind::EventsList,
                    &auth_fp,
                    event_name,
                );
                for attempt in 0..2 {
                    match HttpSseStream::open(
                        &client,
                        &url,
                        &headers,
                        &version,
                        &caps,
                        "events/stream",
                        params.clone(),
                        1,
                        mappings.as_deref(),
                    )
                    .await
                    {
                        Ok(stream) => return Ok(EventStreamHandle::Http(stream)),
                        Err(HttpCallError::HeaderMismatch(_)) if attempt == 0 => {
                            self.inner
                                .cache
                                .invalidate_kind(server_id, CacheKind::EventsList);
                            let list_client = build_mcp_http_client(&url, &policy, TOOL_TIMEOUT)
                                .await
                                .map_err(EventRpcFailure::Other)?;
                            if let Ok((_, fresh_mappings)) = modern_list_events_paginated(
                                &list_client,
                                &url,
                                &headers,
                                &version,
                                &caps,
                            )
                            .await
                            {
                                mappings = fresh_mappings.get(event_name).cloned();
                            }
                        }
                        Err(HttpCallError::Auth(auth)) => {
                            self.mark_auth_required_detail(server_id, generation, &auth)
                                .await;
                            return Err(EventRpcFailure::Auth(auth.message));
                        }
                        Err(HttpCallError::RpcError {
                            code,
                            message,
                            data,
                        }) => {
                            return Err(EventRpcFailure::Rpc {
                                code,
                                message,
                                data,
                            });
                        }
                        Err(err) => return Err(EventRpcFailure::Other(err.into_error())),
                    }
                }
                Err(EventRpcFailure::Other(Error::Internal(
                    "events/stream header mismatch persisted after refresh".to_string(),
                )))
            }
        }
    }
}

enum EventTarget {
    Stdio {
        conn: Arc<Connection>,
        notifications: broadcast::Sender<IncomingNotification>,
        version: String,
    },
    Http {
        url: String,
        config: Value,
        generation: u64,
        version: String,
    },
}

/// Structured error from `events/poll` or `events/stream`.
#[derive(Debug)]
pub(crate) enum EventRpcFailure {
    Auth(String),
    Rpc {
        code: i64,
        message: String,
        data: Option<Value>,
    },
    Other(Error),
}

fn acp_err_to_event_failure(err: intent_acp::AcpError) -> EventRpcFailure {
    match err {
        intent_acp::AcpError::Rpc(rpc) => EventRpcFailure::Rpc {
            code: rpc.code,
            message: rpc.message,
            data: rpc.data,
        },
        intent_acp::AcpError::Timeout(_) => {
            EventRpcFailure::Other(Error::Internal("mcp events request timed out".to_string()))
        }
        other => EventRpcFailure::Other(Error::Internal(format!("mcp events error: {other}"))),
    }
}

/// Next item read from an open [`EventStreamHandle`].
pub(crate) enum EventStreamItem {
    Notification(StreamNotification),
    /// Server gracefully ended the stream with a final JSON-RPC response.
    ClosedGracefully,
    /// Server rejected the stream synchronously with a JSON-RPC error (stdio).
    Rejected(EventRpcFailure),
    /// Stream dropped unexpectedly or errored (caller should reconnect with backoff).
    Disconnected(String),
}

/// Open `events/stream` handle over either Streamable HTTP SSE or stdio.
pub(crate) enum EventStreamHandle {
    Http(HttpSseStream),
    Stdio {
        conn: Arc<Connection>,
        pending: std::pin::Pin<
            Box<
                dyn std::future::Future<Output = std::result::Result<Value, intent_acp::AcpError>>
                    + Send,
            >,
        >,
        request_id: i64,
        notif_rx: broadcast::Receiver<IncomingNotification>,
    },
}

impl EventStreamHandle {
    /// Read the next `notifications/events/*` event or stream termination signal.
    pub(crate) async fn next_item(&mut self) -> EventStreamItem {
        match self {
            Self::Http(stream) => loop {
                match stream.next_frame().await {
                    Ok(Some(SseFrame::Notification { method, params })) => {
                        if let Some(notif) = parse_stream_notification(&method, &params) {
                            return EventStreamItem::Notification(notif);
                        }
                    }
                    Ok(Some(SseFrame::Response(env))) => {
                        if let Some(err) = env.get("error") {
                            let code = err.get("code").and_then(Value::as_i64).unwrap_or(-32603);
                            let message = err
                                .get("message")
                                .and_then(Value::as_str)
                                .unwrap_or("events/stream rejected")
                                .to_string();
                            let data = err.get("data").cloned();
                            return EventStreamItem::Rejected(EventRpcFailure::Rpc {
                                code,
                                message,
                                data,
                            });
                        }
                        return EventStreamItem::ClosedGracefully;
                    }
                    Ok(None) => {
                        return EventStreamItem::Disconnected("SSE stream ended".to_string());
                    }
                    Err(e) => return EventStreamItem::Disconnected(e.to_string()),
                }
            },
            Self::Stdio {
                pending,
                request_id,
                notif_rx,
                ..
            } => {
                let expected_id = json!(*request_id);
                loop {
                    tokio::select! {
                        biased;
                        res = pending.as_mut() => {
                            return match res {
                                Ok(_) => EventStreamItem::ClosedGracefully,
                                Err(e) => EventStreamItem::Rejected(acp_err_to_event_failure(e)),
                            };
                        }
                        recv = notif_rx.recv() => {
                            match recv {
                                Ok(notif) => {
                                    if notification_subscription_id(&notif.params).as_ref() != Some(&expected_id) {
                                        continue;
                                    }
                                    if let Some(parsed) = parse_stream_notification(&notif.method, &notif.params) {
                                        return EventStreamItem::Notification(parsed);
                                    }
                                }
                                Err(broadcast::error::RecvError::Lagged(_)) => {
                                    return EventStreamItem::Disconnected("stdio notification buffer lagged".to_string());
                                }
                                Err(broadcast::error::RecvError::Closed) => {
                                    return EventStreamItem::Disconnected("stdio connection closed".to_string());
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /// Cancel and release this stream cleanly (drops HTTP response stream or sends
    /// `notifications/cancelled` on stdio).
    pub(crate) fn cancel(self) {
        match self {
            Self::Http(stream) => drop(stream),
            Self::Stdio {
                conn, request_id, ..
            } => {
                let _ = conn.try_notify_if_room(
                    "notifications/cancelled",
                    &json!({ "requestId": request_id, "reason": "subscription stopped" }),
                );
            }
        }
    }
}

async fn stdio_list_events_paginated(
    conn: &Connection,
    version: &str,
    caps: &Value,
    timeout: Duration,
) -> Result<Value> {
    let mut all_events = Vec::new();
    let mut cursor: Option<String> = None;
    let mut cache_acc = PageCacheAccumulator::default();
    for _ in 0..MAX_PAGINATION_PAGES {
        let base = match &cursor {
            Some(c) => json!({ "cursor": c }),
            None => json!({}),
        };
        let params = attach_modern_meta(base, version, caps);
        let page = conn
            .request_timeout("events/list", params, timeout)
            .await
            .map_err(|e| Error::Internal(format!("mcp events/list failed: {e}")))?;
        cache_acc.record_page(parse_cache_hints(&page), Instant::now());
        if let Some(events) = page.get("events").and_then(Value::as_array) {
            all_events.extend(events.iter().cloned());
        }
        cursor = next_pagination_cursor(&page);
        if cursor.is_none() {
            break;
        }
    }
    let mut out = json!({
        "resultType": "complete",
        "events": all_events,
    });
    if let Some((ttl_ms, scope)) = cache_acc.finish(Instant::now()) {
        if let Some(ms) = ttl_ms {
            out["ttlMs"] = json!(ms);
        }
        out["cacheScope"] = json!(match scope {
            CacheScope::Public => "public",
            CacheScope::Private => "private",
        });
    }
    Ok(out)
}

struct PendingToolsCache {
    scope: CacheScope,
    auth_fp: String,
    ttl_ms: Option<u64>,
    tools_result: Value,
    header_mappings: HashMap<String, Vec<crate::mcp_client::headers::HeaderMapping>>,
    captured_epoch: u64,
}

struct SpawnStdioOutcome {
    child: Child,
    pid: Option<u32>,
    conn: Connection,
    notifications: broadcast::Sender<IncomingNotification>,
    era: ServerEra,
    tool_count: Option<u64>,
    tools_result: Option<Value>,
    tools_ttl_ms: Option<u64>,
    tools_cache_scope: CacheScope,
}

/// Spawn a stdio MCP server child and run dual-era negotiation (`server/discover`
/// with automatic legacy `initialize` fallback), returning the child, its pid,
/// the live [`Connection`], notification broadcast handle, negotiated era, and
/// initial tool discovery.
async fn spawn_stdio(config: &Value) -> Result<SpawnStdioOutcome> {
    let transport = config
        .get("transport")
        .and_then(Value::as_str)
        .unwrap_or("stdio");
    if transport != "stdio" {
        return Err(Error::InvalidParams(format!(
            "transport {transport} not supported (stdio only)"
        )));
    }
    let command = config
        .get("command")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::InvalidParams("stdio server requires a command".to_string()))?;
    let args: Vec<String> = config
        .get("args")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let mut cmd = Command::new(command);
    cmd.args(&args);
    cmd.env_remove(intent_acp::spawn::LAUNCHD_XPC_FLAGS_ENV);
    if let Some(env) = config.get("env").and_then(Value::as_object) {
        for (k, v) in env {
            let val = match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            cmd.env(k, val);
        }
    }
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    // Own process group so reaping signals the whole tree (no orphans, §5.6).
    #[cfg(unix)]
    cmd.process_group(0);
    intent_core::workload::Workload::new(
        intent_core::workload::WorkloadKind::Mcp,
        format!("mcp server {command}"),
    )
    .apply_pinned(&mut cmd);
    let mut child = cmd
        .spawn()
        .map_err(|e| Error::Internal(format!("{command}: {e}")))?;
    let pid = child.id();
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| Error::Internal("mcp server stdin not piped".to_string()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| Error::Internal("mcp server stdout not piped".to_string()))?;
    let stderr = child
        .stderr
        .take()
        .map(|s| Box::new(s) as Box<dyn AsyncRead + Unpin + Send>);
    let (notif_tx, mut notif_rx) = mpsc::unbounded_channel();
    let (broadcast_tx, _) = broadcast::channel(256);
    let forward_tx = broadcast_tx.clone();
    intent_core::spawn_daemon(async move {
        while let Some(notif) = notif_rx.recv().await {
            let _ = forward_tx.send(notif);
        }
    });
    let hooks = ConnectionHooks {
        notifications: Some(notif_tx),
        ..ConnectionHooks::default()
    };
    let conn = Connection::new(stdin, stdout, stderr, hooks);
    match stdio_handshake(&conn).await {
        Ok((era, tool_count, tools_result, tools_ttl_ms, tools_cache_scope)) => {
            Ok(SpawnStdioOutcome {
                child,
                pid,
                conn,
                notifications: broadcast_tx,
                era,
                tool_count,
                tools_result,
                tools_ttl_ms,
                tools_cache_scope,
            })
        }
        Err(error) => {
            reap_child(&mut child, pid).await;
            Err(error)
        }
    }
}

/// Dual-era stdio negotiation: probe with `server/discover` (2026-07-28) first,
/// and fall back to legacy `initialize` → `notifications/initialized` on any
/// non-modern error or missing `supportedVersions`.
async fn stdio_handshake(
    conn: &Connection,
) -> Result<(
    ServerEra,
    Option<u64>,
    Option<Value>,
    Option<u64>,
    CacheScope,
)> {
    let caps = build_client_capabilities(false);
    let discover_params = attach_modern_meta(json!({}), MCP_MODERN_PROTOCOL_VERSION, &caps);
    match conn
        .request_timeout("server/discover", discover_params, HANDSHAKE_TIMEOUT)
        .await
    {
        Ok(res) => {
            if let Some(info) = parse_discover_result(&res) {
                if let Some(version) = select_modern_version(&info.supported_versions) {
                    let era = ServerEra::Modern(ModernServerMeta {
                        version: version.clone(),
                        capabilities: info.capabilities,
                        extensions: info.extensions,
                        server_info: info.server_info,
                    });
                    let (tools_result, tool_count, ttl_ms, scope) =
                        match stdio_list_tools_paginated(conn, &version, &caps, HANDSHAKE_TIMEOUT)
                            .await
                        {
                            Ok(v) => {
                                let count = v
                                    .get("tools")
                                    .and_then(Value::as_array)
                                    .map(|a| a.len() as u64);
                                let (ttl, scope) = parse_cache_hints(&v);
                                (Some(v), count, ttl, scope)
                            }
                            Err(_) => (None, None, None, CacheScope::Private),
                        };
                    return Ok((era, tool_count, tools_result, ttl_ms, scope));
                }
                if !info
                    .supported_versions
                    .iter()
                    .any(|v| !v.starts_with("2026-"))
                {
                    return Err(Error::Internal(format!(
                        "mcp server supports no compatible protocol version: {:?}",
                        info.supported_versions
                    )));
                }
            }
        }
        Err(intent_acp::AcpError::Rpc(rpc)) => {
            if let Some(modern_err) =
                classify_modern_rpc_error(rpc.code, &rpc.message, rpc.data.as_ref())
            {
                match modern_err {
                    ModernRpcError::UnsupportedProtocolVersion { supported, message } => {
                        if let Some(retry_ver) = select_modern_version(&supported) {
                            let retry_params = attach_modern_meta(json!({}), &retry_ver, &caps);
                            let res = conn
                                .request_timeout("server/discover", retry_params, HANDSHAKE_TIMEOUT)
                                .await
                                .map_err(|e| {
                                    Error::Internal(format!("mcp server/discover failed: {e}"))
                                })?;
                            if let Some(info) = parse_discover_result(&res) {
                                let era = ServerEra::Modern(ModernServerMeta {
                                    version: retry_ver.clone(),
                                    capabilities: info.capabilities,
                                    extensions: info.extensions,
                                    server_info: info.server_info,
                                });
                                let (tools_result, tool_count, ttl_ms, scope) =
                                    match stdio_list_tools_paginated(
                                        conn,
                                        &retry_ver,
                                        &caps,
                                        HANDSHAKE_TIMEOUT,
                                    )
                                    .await
                                    {
                                        Ok(v) => {
                                            let count = v
                                                .get("tools")
                                                .and_then(Value::as_array)
                                                .map(|a| a.len() as u64);
                                            let (ttl, scope) = parse_cache_hints(&v);
                                            (Some(v), count, ttl, scope)
                                        }
                                        Err(_) => (None, None, None, CacheScope::Private),
                                    };
                                return Ok((era, tool_count, tools_result, ttl_ms, scope));
                            }
                        }
                        if !supported.iter().any(|v| !v.starts_with("2026-")) {
                            return Err(Error::Internal(format!(
                                "mcp server/discover failed: {message}"
                            )));
                        }
                    }
                    ModernRpcError::HeaderMismatch { message }
                    | ModernRpcError::MissingRequiredClientCapability { message } => {
                        return Err(Error::Internal(format!(
                            "mcp server/discover failed: {message}"
                        )));
                    }
                }
            }
        }
        Err(_) => {
            // Non-modern error or timeout: fall back to legacy `initialize`.
        }
    }

    // Legacy stdio handshake: `initialize` → `notifications/initialized` → `tools/list`.
    let init = json!({
        "protocolVersion": MCP_LEGACY_STDIO_VERSION,
        "capabilities": {},
        "clientInfo": { "name": MCP_CLIENT_NAME, "version": env!("CARGO_PKG_VERSION") },
    });
    let init_res = conn
        .request_timeout("initialize", init, HANDSHAKE_TIMEOUT)
        .await
        .map_err(|e| Error::Internal(format!("mcp initialize failed: {e}")))?;
    let proto = init_res
        .get("protocolVersion")
        .and_then(Value::as_str)
        .unwrap_or(MCP_LEGACY_STDIO_VERSION)
        .to_string();
    let extensions = init_res
        .get("capabilities")
        .map(extract_extensions)
        .unwrap_or_default();
    let _ = conn.notify("notifications/initialized", json!({})).await;
    let (tools_result, tool_count) = match conn
        .request_timeout("tools/list", json!({}), HANDSHAKE_TIMEOUT)
        .await
    {
        Ok(v) => {
            let count = v
                .get("tools")
                .and_then(Value::as_array)
                .map(|a| a.len() as u64);
            (Some(v), count)
        }
        Err(_) => (None, None),
    };
    Ok((
        ServerEra::Legacy(LegacyServerMeta {
            version: proto,
            extensions,
        }),
        tool_count,
        tools_result,
        None,
        CacheScope::Private,
    ))
}

/// Paginated modern `tools/list` over stdio (honoring empty-string cursors).
async fn stdio_list_tools_paginated(
    conn: &Connection,
    version: &str,
    capabilities: &Value,
    timeout: Duration,
) -> Result<Value> {
    let mut all_tools = Vec::new();
    let mut cursor: Option<String> = None;
    let mut cache_acc = PageCacheAccumulator::default();

    for _ in 0..MAX_PAGINATION_PAGES {
        let base_params = match &cursor {
            Some(c) => json!({ "cursor": c }),
            None => json!({}),
        };
        let params = attach_modern_meta(base_params, version, capabilities);
        let page = conn
            .request_timeout("tools/list", params, timeout)
            .await
            .map_err(|e| match e {
                intent_acp::AcpError::Timeout(_) => {
                    Error::Internal("mcp tools/list timed out".to_string())
                }
                other => Error::Internal(format!("mcp tools/list failed: {other}")),
            })?;
        cache_acc.record_page(parse_cache_hints(&page), Instant::now());
        if let Some(tools) = page.get("tools").and_then(Value::as_array) {
            all_tools.extend(tools.iter().cloned());
        }
        cursor = next_pagination_cursor(&page);
        if cursor.is_none() {
            break;
        }
    }

    let mut out = json!({
        "resultType": "complete",
        "tools": all_tools,
    });
    if let Some((ttl_ms, scope)) = cache_acc.finish(Instant::now()) {
        if let Some(ms) = ttl_ms {
            out["ttlMs"] = json!(ms);
        }
        out["cacheScope"] = json!(match scope {
            CacheScope::Public => "public",
            CacheScope::Private => "private",
        });
    }
    Ok(out)
}

/// A health `ping` for legacy stdio servers: true iff answered within [`PING_TIMEOUT`].
async fn ping(conn: &Connection) -> bool {
    conn.request_timeout("ping", json!({}), PING_TIMEOUT)
        .await
        .is_ok()
}

/// A health check for modern 2026-07-28 stdio servers (where `ping` was removed):
/// calls the mandatory `server/discover` within [`PING_TIMEOUT`].
async fn health_discover(conn: &Connection, version: &str) -> bool {
    let caps = build_client_capabilities(false);
    let params = attach_modern_meta(json!({}), version, &caps);
    conn.request_timeout("server/discover", params, PING_TIMEOUT)
        .await
        .is_ok()
}

/// Probe a remote MCP endpoint from the daemon host. `http` runs dual-era
/// `server/discover` with legacy `initialize` fallback; `sse` is a reachability
/// probe only.
async fn probe_remote(
    config: &Value,
    headers: &[(String, String)],
    egress_policy: &intent_core::EgressPolicy,
) -> std::result::Result<Option<HttpProbeOutcome>, HttpCallError> {
    let transport = config
        .get("transport")
        .and_then(Value::as_str)
        .unwrap_or("stdio");
    let url = config
        .get("url")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            HttpCallError::Other(Error::InvalidParams(format!(
                "{transport} server requires a url"
            )))
        })?
        .to_string();
    let client = build_mcp_http_client(&url, egress_policy, HANDSHAKE_TIMEOUT)
        .await
        .map_err(HttpCallError::Other)?;
    let probe = async move {
        match transport {
            "sse" => probe_sse(&client, &url, headers)
                .await
                .map(|()| None)
                .map_err(HttpCallError::Other),
            _ => probe_http(&client, &url, headers).await.map(Some),
        }
    };
    tokio::time::timeout(PROBE_TIMEOUT, probe)
        .await
        .map_err(|_| HttpCallError::Other(Error::Internal("probe timed out".to_string())))?
}

/// The configured request headers of a remote config (`headers` object;
/// non-string values are serialized, mirroring the stdio `env` handling).
fn config_headers(config: &Value) -> Vec<(String, String)> {
    header_pairs(config.get("headers"))
}

/// Whether two URLs share an origin (scheme + host + port, with known default
/// ports normalized). Guards the `mcp.testConnection` OAuth-bag injection
/// (§5.22.2): the stored bearer token is only attached when the probe URL
/// matches the saved server config's origin, so a caller cannot pair a saved
/// server id with an arbitrary URL to exfiltrate the token. Unparseable URLs
/// never match.
pub(crate) fn same_origin(a: &str, b: &str) -> bool {
    let (Ok(a), Ok(b)) = (reqwest::Url::parse(a), reqwest::Url::parse(b)) else {
        return false;
    };
    a.scheme() == b.scheme()
        && a.host_str() == b.host_str()
        && a.port_or_known_default() == b.port_or_known_default()
}

/// The configured `url` of the saved external server `server_id`, when one
/// exists (§5.22.2 OAuth-injection guard).
pub(crate) async fn config_url(
    secrets: &AsyncSecretStore,
    policy: intent_core::HostCatalogPolicy,
    server_id: &str,
) -> Option<String> {
    read_all_configs(secrets, &[], policy)
        .await
        .get(server_id)?
        .get("url")
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// Flatten an optional `headers` JSON object into `(name, value)` pairs;
/// non-string values are serialized, mirroring the stdio `env` handling.
pub(crate) fn header_pairs(headers: Option<&Value>) -> Vec<(String, String)> {
    headers
        .and_then(Value::as_object)
        .map(|obj| {
            obj.iter()
                .map(|(k, v)| {
                    let val = match v {
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    };
                    (k.clone(), val)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// `mcp.testConnection` (PROTOCOL §5.22.2): probe an HTTP/SSE MCP endpoint
/// with a single JSON-RPC `initialize` POST from the daemon host and map the
/// outcome onto a connection status — 401/403 → `auth_required`, any other
/// status below 500 → `connected` (the server is reachable; 404/405 just mean
/// the endpoint shape differs), 5xx → `error`, network failure / timeout →
/// `error` with no `statusCode`. The response body is never read — only the
/// HTTP status matters — and redirects are never followed (headers may carry
/// credentials that would otherwise be forwarded cross-host).
#[cfg(test)]
pub(crate) async fn test_connection(url: &str, headers: &[(String, String)]) -> Value {
    test_connection_with_egress(url, headers, &intent_core::EgressPolicy::Unrestricted).await
}

/// [`test_connection`] enforcing `egress_policy` (DNS-pinned, `.no_proxy()`, no redirects).
pub(crate) async fn test_connection_with_egress(
    url: &str,
    headers: &[(String, String)],
    egress_policy: &intent_core::EgressPolicy,
) -> Value {
    let client = match intent_sourcecontrol::egress_http::build_pinned_client(
        url,
        egress_policy,
        None,
        HANDSHAKE_TIMEOUT,
        None,
    )
    .await
    {
        Ok(c) => c,
        Err(msg) => return connection_error_value(&msg),
    };
    test_connection_with(&client, url, headers).await
}

/// [`test_connection`] against a caller-supplied client (test seam: lets the
/// timeout path be exercised with a short-timeout client).
async fn test_connection_with(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
) -> Value {
    match post_test_connection(client, url, headers).await {
        Ok(resp) => {
            let status_code = resp.status().as_u16();
            let mut out = connection_status_value(status_code);
            if status_code == 403 {
                let auth = auth_failure_from_response(&resp);
                if let Some(scopes) = auth.required_scopes {
                    if let Some(obj) = out.as_object_mut() {
                        obj.insert("requiredScopes".to_string(), json!(scopes));
                    }
                }
            }
            out
        }
        Err(Error::Internal(msg)) => connection_error_value(&msg),
        Err(e) => connection_error_value(&e.to_string()),
    }
}

/// Map the HTTP status of the connection-test POST onto the
/// `mcp.testConnection` result shape (§5.22.2).
fn connection_status_value(status: u16) -> Value {
    match status {
        401 | 403 => json!({
            "status": "auth_required",
            "statusCode": status,
            "errorMessage": format!("authentication required (HTTP {status}) — check configured headers"),
        }),
        s if s < 500 => json!({ "status": "connected", "statusCode": s }),
        s => json!({
            "status": "error",
            "statusCode": s,
            "errorMessage": format!("server error (HTTP {s})"),
        }),
    }
}

/// The transport-failure `mcp.testConnection` result (no HTTP status:
/// unreachable, timeout, or request build failure).
fn connection_error_value(message: &str) -> Value {
    json!({ "status": "error", "errorMessage": message })
}

/// Reachability probe for an `sse` endpoint: a GET with
/// `Accept: text/event-stream` must answer 2xx. The stream body is never read.
async fn probe_sse(
    client: &reqwest::Client,
    url: &str,
    headers: &[(String, String)],
) -> Result<()> {
    let mut req = client
        .get(url)
        .header(reqwest::header::ACCEPT, "text/event-stream");
    for (k, v) in headers {
        req = req.header(k.as_str(), v.as_str());
    }
    let resp = req.send().await.map_err(|e| classify_send_error(e, url))?;
    check_http_status(resp.status())
}

/// Legacy streamable-HTTP tool session wrapper (`initialize` →
/// `notifications/initialized` → `method` → `DELETE`), kept for legacy HTTP
/// servers and existing unit tests.
async fn http_tool_session(
    url: &str,
    headers: &[(String, String)],
    method: &str,
    params: Value,
    timeout: Duration,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<Value> {
    let client = build_mcp_http_client(url, egress_policy, timeout).await?;
    legacy_http_tool_session(&client, url, headers, method, params)
        .await
        .map_err(HttpCallError::into_error)
}

/// Whether an internally-shaped remote HTTP failure represents a 401/403.
/// Only messages emitted by [`check_http_status`] / [`auth_failure_from_response`] reach this helper.
fn is_auth_failure(error: &Error) -> bool {
    matches!(error, Error::Internal(message) if message.starts_with("authentication failed (HTTP 401)") || message.starts_with("authentication failed (HTTP 403)"))
}

/// Terminate a stdio server's whole process group (SIGTERM → grace → SIGKILL),
/// then let the [`Connection`] drop to abort its reader/writer tasks.
/// Descendants that escaped into their OWN process groups survive the group
/// kill, so they are snapshotted before signalling and swept afterwards
/// (`intent_acp::descendant_sweep`). Remote entries have no process — no-op.
async fn reap(rs: &mut RunningServer) {
    let ServerRuntime::Stdio { child, pid, .. } = &mut rs.runtime else {
        return;
    };
    reap_child(child, *pid).await;
}

async fn reap_child(child: &mut Child, pid: Option<u32>) {
    #[cfg(unix)]
    {
        if let Some(pid) = pid {
            let descendants = intent_acp::descendant_pids(pid).await;
            let _ = kill_group(pid, nix::sys::signal::Signal::SIGTERM);
            let mut exited = false;
            let iters = (TERM_GRACE.as_millis() / REAP_POLL.as_millis()).max(1);
            for _ in 0..iters {
                if matches!(child.try_wait(), Ok(Some(_))) {
                    exited = true;
                    break;
                }
                tokio::time::sleep(REAP_POLL).await;
            }
            if !exited {
                let _ = kill_group(pid, nix::sys::signal::Signal::SIGKILL);
            }
            intent_acp::sweep_escaped_descendants(&descendants).await;
        } else {
            let _ = child.kill().await;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        let _ = child.kill().await;
    }
    // SIGKILL is a signal, not a join: retain ownership through actual exit.
    let _ = child.wait().await;
}

/// Signal a whole process group by its leader pid (pgid == pid via `process_group`).
#[cfg(unix)]
fn kill_group(
    pid: u32,
    sig: nix::sys::signal::Signal,
) -> std::result::Result<(), nix::errno::Errno> {
    use nix::sys::signal::killpg;
    use nix::unistd::Pid;
    killpg(Pid::from_raw(pid.cast_signed()), sig)
}

/// Stateless executor for the `mcp.servers.*` namespace (PROTOCOL §5.22) over
/// the settings registry (`mcp.enableUserServers`/`mcp.disabledServers`), the
/// [`AsyncSecretStore`] (the sensitive `mcp.servers` config), the runtime
/// [`McpHub`], and the [`Store`] (per-workspace disabled state, layered over
/// the global setting — global disable always wins, a workspace row only
/// narrows). Construct one per call from the long-lived `Services`.
pub(crate) struct McpServersService<'a> {
    registry: Option<&'a SettingsRegistry>,
    secrets: &'a AsyncSecretStore,
    hub: &'a McpHub,
    store: Option<&'a Store>,
    /// Under [`HostCatalogPolicy::TenantIsolated`] (cloud tenants and
    /// self-hosted orchestrators), no plugin servers are read
    /// ([`read_all_configs`]).
    host_catalog: intent_core::HostCatalogPolicy,
}

impl<'a> McpServersService<'a> {
    pub(crate) fn new(
        registry: Option<&'a SettingsRegistry>,
        secrets: &'a AsyncSecretStore,
        hub: &'a McpHub,
        store: Option<&'a Store>,
    ) -> Self {
        Self {
            registry,
            secrets,
            hub,
            store,
            host_catalog: intent_core::HostCatalogPolicy::HostLocal,
        }
    }

    /// Set the host-catalog isolation policy (default [`HostCatalogPolicy::HostLocal`]).
    #[must_use]
    pub(crate) fn with_host_catalog(
        mut self,
        host_catalog: intent_core::HostCatalogPolicy,
    ) -> Self {
        self.host_catalog = host_catalog;
        self
    }

    /// Refuse a stdio definition when the hub refuses stdio servers.
    fn reject_refused_transport(&self, config: &Value) -> Result<()> {
        if self.hub.stdio_refused()
            && config.get("transport").and_then(Value::as_str) == Some("stdio")
        {
            return Err(Error::InvalidParams(STDIO_REFUSED.to_owned()));
        }
        Ok(())
    }

    /// Refuse a remote HTTP/SSE MCP server URL disallowed by the hub's
    /// restricted SSRF egress policy before persisting the definition.
    async fn reject_refused_remote_url(&self, config: &Value) -> Result<()> {
        let policy = self.hub.egress_policy();
        if !policy.is_restricted() {
            return Ok(());
        }
        let transport = config.get("transport").and_then(Value::as_str);
        if !matches!(transport, Some("http" | "sse")) {
            return Ok(());
        }
        let Some(url) = config
            .get("url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Ok(());
        };
        intent_sourcecontrol::egress_http::validate_admission_url(url, &policy)
            .await
            .map_err(Error::InvalidParams)
    }

    /// The effective typed settings; schema defaults when no registry is wired.
    fn effective(&self) -> SettingsFile {
        self.registry
            .map(|r| r.snapshot().effective.clone())
            .unwrap_or_default()
    }

    /// Fetch one stored config by id, or `NotFound`.
    async fn require_config(&self, server_id: &str) -> Result<Value> {
        read_all_configs(
            self.secrets,
            &disabled_servers(&self.effective()),
            self.host_catalog,
        )
        .await
        .remove(server_id)
        .ok_or_else(|| Error::NotFound(format!("mcp server not found: {server_id}")))
    }

    /// The server ids disabled in `workspace_id` (§5.22 per-workspace layer).
    /// Empty without a store (unit-test construction) or for unknown ids —
    /// reads are lenient; the strict path is the toggle write.
    async fn workspace_disabled_ids(&self, workspace_id: Option<&str>) -> Result<Vec<String>> {
        match (self.store, workspace_id) {
            (Some(store), Some(ws)) => {
                store
                    .workspace_mcp_disabled_servers(&WorkspaceId(ws.to_string()))
                    .await
            }
            _ => Ok(Vec::new()),
        }
    }

    /// Single-pair point read for the per-tool-call hot path
    /// (`require_agent_server`); same leniency as `workspace_disabled_ids`.
    async fn workspace_disabled(
        &self,
        workspace_id: Option<&str>,
        server_id: &str,
    ) -> Result<bool> {
        match (self.store, workspace_id) {
            (Some(store), Some(ws)) => {
                store
                    .workspace_mcp_server_disabled(&WorkspaceId(ws.to_string()), server_id)
                    .await
            }
            _ => Ok(false),
        }
    }

    /// `mcp.servers.list` → `{ servers: McpServerConfig[] }` (env/headers redacted),
    /// sorted by id for a stable wire order. With a `workspaceId` scope each
    /// entry additionally carries `workspaceDisabled` — the per-workspace
    /// disable layered over the global setting (global disable wins; the
    /// workspace layer only narrows an otherwise-enabled server).
    pub(crate) async fn list(&self, workspace_id: Option<&str>) -> Result<Value> {
        let configs = read_all_configs(
            self.secrets,
            &disabled_servers(&self.effective()),
            self.host_catalog,
        )
        .await;
        let mut servers: Vec<Value> = configs.values().map(redact_config).collect();
        servers.sort_by_key(config_id);
        if workspace_id.is_some() {
            let ws_disabled = self.workspace_disabled_ids(workspace_id).await?;
            for server in &mut servers {
                let id = config_id(server);
                if let Some(obj) = server.as_object_mut() {
                    obj.insert("workspaceDisabled".into(), json!(ws_disabled.contains(&id)));
                }
            }
        }
        Ok(json!({ "servers": servers }))
    }

    /// `mcp.servers.create` → persist a new definition; `{ server }` (redacted).
    /// An `env`/`headers` value equal to the redaction placeholder is rejected
    /// with `InvalidParams` — there is no stored secret to keep.
    pub(crate) async fn create(&self, config: Value) -> Result<Value> {
        let normalized = normalize_config(config, None)?;
        self.reject_refused_transport(&normalized)?;
        self.reject_refused_remote_url(&normalized).await?;
        reject_redacted_secrets(&normalized)?;
        let id = config_id(&normalized);
        reject_plugin_server(&id)?;
        let mut configs = read_configs(self.secrets).await;
        if configs.contains_key(&id) {
            return Err(Error::InvalidParams(format!(
                "mcp server already exists: {id}"
            )));
        }
        configs.insert(id, normalized.clone());
        write_configs(self.secrets, &configs).await?;
        Ok(json!({ "server": redact_config(&normalized) }))
    }

    /// `mcp.servers.update` → replace an existing definition; `{ server }`
    /// (redacted). An eligible enabled server reconnects, even if stopped.
    ///
    /// `env`/`headers` values equal to the redaction placeholder (what `list`
    /// returns) keep the stored secret for that key; a placeholder for a key
    /// not in storage is dropped; a literal value replaces the stored one;
    /// an omitted key is deleted. The merged config is what gets persisted
    /// and handed to the hub restart.
    pub(crate) async fn update(&self, server_id: &str, config: Value) -> Result<Value> {
        reject_plugin_server(server_id)?;
        let mut configs = read_configs(self.secrets).await;
        let Some(stored) = configs.get(server_id) else {
            return Err(Error::NotFound(format!(
                "mcp server not found: {server_id}"
            )));
        };
        let normalized = merge_redacted_secrets(normalize_config(config, Some(server_id))?, stored);
        self.reject_refused_transport(&normalized)?;
        self.reject_refused_remote_url(&normalized).await?;
        configs.insert(server_id.to_string(), normalized.clone());
        write_configs(self.secrets, &configs).await?;
        // Apply the saved definition using configured eligibility, not the
        // transient runtime state. An enabled server may have no hub entry
        // after creation or a failed launch; saving must reconnect it too.
        let settings = self.effective();
        let enabled = normalized["enabled"].as_bool().unwrap_or(false)
            && enable_user_servers(&settings)
            && !disabled_servers(&settings).iter().any(|id| id == server_id);
        if enabled {
            self.hub.restart(normalized.clone(), true).await;
        } else {
            self.hub.stop(server_id).await;
        }
        Ok(json!({ "server": redact_config(&normalized) }))
    }

    /// `mcp.servers.delete` → stop + remove a definition; `{ success: true }`.
    pub(crate) async fn delete(&self, server_id: &str) -> Result<Value> {
        reject_plugin_server(server_id)?;
        let mut configs = read_configs(self.secrets).await;
        if configs.remove(server_id).is_none() {
            return Err(Error::NotFound(format!(
                "mcp server not found: {server_id}"
            )));
        }
        self.hub.stop(server_id).await;
        write_configs(self.secrets, &configs).await?;
        Ok(json!({ "success": true }))
    }

    /// `mcp.servers.toggle` with a `workspaceId` scope → set/clear the
    /// per-workspace disabled marker only. The global config (`enabled` flag,
    /// `mcp.disabledServers`) and the hub lifecycle are untouched — the hub
    /// is a single shared runtime and other workspaces may still use the
    /// server; enforcement happens per call on the agent surface. Returns
    /// `{ status, workspaceDisabled }`.
    pub(crate) async fn toggle_workspace(
        &self,
        workspace_id: &str,
        server_id: &str,
        enabled: bool,
    ) -> Result<Value> {
        self.require_config(server_id).await?;
        let store = self.store.ok_or_else(|| {
            Error::Internal("workspace-scoped mcp toggle requires a store".to_string())
        })?;
        store
            .set_workspace_mcp_server_disabled(
                &WorkspaceId(workspace_id.to_string()),
                server_id,
                !enabled,
            )
            .await?;
        Ok(json!({
            "status": self.hub.status(server_id),
            "workspaceDisabled": !enabled,
        }))
    }

    /// `mcp.servers.toggle` → enable (start) / disable (stop). Updates the config's
    /// `enabled` flag + `mcp.disabledServers`, drives the lifecycle, and returns
    /// `{ status }`.
    pub(crate) async fn toggle(&self, server_id: &str, enabled: bool) -> Result<Value> {
        let mut config = self.require_config(server_id).await?;
        if let Some(obj) = config.as_object_mut() {
            obj.insert("enabled".into(), json!(enabled));
        }
        // A plugin server's definition is derived; only `mcp.disabledServers`
        // records its switch.
        if crate::plugins::mcp_id_plugin(server_id).is_none() {
            let mut configs = read_configs(self.secrets).await;
            configs.insert(server_id.to_string(), config.clone());
            write_configs(self.secrets, &configs).await?;
        }

        let settings = self.effective();
        let mut disabled = disabled_servers(&settings);
        let was_present = disabled.iter().any(|d| d == server_id);
        if enabled {
            disabled.retain(|d| d != server_id);
        } else if !was_present {
            disabled.push(server_id.to_string());
        }
        set_disabled_servers(self.registry, &disabled)?;

        let status = if enabled {
            let enable = enable_user_servers(&settings);
            self.hub.start(config, enable).await
        } else {
            self.hub.stop(server_id).await;
            status_stopped(server_id)
        };
        Ok(json!({ "status": status }))
    }

    /// `mcp.servers.restart` → stop-then-start; `{ status }`.
    pub(crate) async fn restart(&self, server_id: &str) -> Result<Value> {
        let config = self.require_config(server_id).await?;
        let enable = enable_user_servers(&self.effective());
        let status = self.hub.restart(config, enable).await;
        Ok(json!({ "status": status }))
    }

    /// `mcp.servers.getStatus` → live status point read; `{ status }`.
    pub(crate) async fn get_status(&self, server_id: &str) -> Result<Value> {
        // Surface NotFound for an unknown id; otherwise the live runtime status.
        self.require_config(server_id).await?;
        Ok(json!({ "status": self.hub.status(server_id) }))
    }

    /// Start every enabled, non-disabled server (daemon boot). Best-effort: a
    /// failed spawn surfaces as an `error` status event, not a hard failure.
    ///
    /// The sweep runs in the background off the daemon's bind path, so
    /// `mcp.servers.*` RPCs can mutate definitions while a handshake is in
    /// flight. Eligibility is therefore re-read from the live settings/config
    /// immediately before each start, and re-checked after it, so a server the
    /// user deleted/disabled/updated mid-sweep is never left running from this
    /// task's stale snapshot.
    pub(crate) async fn start_enabled(&self) {
        if self.hub.background_stopping() || !enable_user_servers(&self.effective()) {
            return;
        }
        let ids: Vec<String> = read_all_configs(
            self.secrets,
            &disabled_servers(&self.effective()),
            self.host_catalog,
        )
        .await
        .keys()
        .map(String::from)
        .collect();
        for id in ids {
            if self.hub.background_stopping() {
                break;
            }
            let Some(config) = self.eligible_config(&id).await else {
                continue;
            };
            if self.hub.background_stopping() {
                break;
            }
            self.hub.start(config.clone(), true).await;
            if self.hub.background_stopping() {
                break;
            }
            // A mutation that landed during the handshake found no hub entry to
            // stop or restart, so reconcile it here.
            match self.eligible_config(&id).await {
                // Deleted or disabled mid-handshake → tear the server back down.
                None => {
                    self.hub.stop(&id).await;
                }
                // Redefined mid-handshake → replace with the live definition.
                Some(current) if current != config => {
                    self.hub.start(current, true).await;
                }
                Some(_) => {}
            }
        }
    }

    /// The current definition for `id` if it is still boot-eligible against the
    /// **live** settings and stored configs: the gate is on, the definition
    /// exists with `enabled: true`, and the id is not in `mcp.disabledServers`.
    async fn eligible_config(&self, id: &str) -> Option<Value> {
        let settings = self.effective();
        if !enable_user_servers(&settings) || disabled_servers(&settings).iter().any(|d| d == id) {
            return None;
        }
        let config = read_all_configs(
            self.secrets,
            &disabled_servers(&self.effective()),
            self.host_catalog,
        )
        .await
        .remove(id)?;
        config
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            .then_some(config)
    }

    /// Bring the hub in line with the installed plugins after a plugin change:
    /// stop servers that are gone or no longer eligible, start new ones, and
    /// restart changed ones. `refresh` restarts every server of that plugin
    /// even when its definition is unchanged (its files may have changed).
    pub(crate) async fn sync_plugin_servers(&self, refresh: Option<&str>) {
        if self.hub.background_stopping() {
            return;
        }
        let tracked = self.hub.tracked_configs();
        let configs = read_all_configs(
            self.secrets,
            &disabled_servers(&self.effective()),
            self.host_catalog,
        )
        .await;
        let mut ids: Vec<&String> = tracked
            .keys()
            .chain(configs.keys())
            .filter(|id| crate::plugins::mcp_id_plugin(id).is_some())
            .collect();
        ids.sort();
        ids.dedup();
        for id in ids {
            let forced = refresh.is_some() && crate::plugins::mcp_id_plugin(id) == refresh;
            match (self.eligible_config(id).await, tracked.get(id)) {
                (None, Some(_)) => {
                    self.hub.stop(id).await;
                }
                (Some(config), current) if forced || current != Some(&config) => {
                    self.hub.start(config, true).await;
                }
                _ => {}
            }
        }
    }

    // -- agent surface (`ws.mcp.*` — bridge/hooks, no wire method) -----------

    /// Gate shared by every agent-facing entry point: the
    /// `agentFeatures.mcpTools` toggle and the `mcp.enableUserServers`
    /// master switch, both read live per call.
    fn require_agent_mcp(&self) -> Result<SettingsFile> {
        let settings = self.effective();
        if !settings.agent_features.mcp_tools {
            return Err(Error::InvalidParams(
                "mcp: disabled in settings (agentFeatures.mcpTools = false)".to_string(),
            ));
        }
        Self::require_user_servers(settings)
    }

    /// The `mcp.enableUserServers` master switch alone: the gate on the
    /// servers a provider gets, which `agentFeatures.mcpTools` (the
    /// `ws.mcp` toggle) does not gate.
    fn require_user_servers(settings: SettingsFile) -> Result<SettingsFile> {
        if !enable_user_servers(&settings) {
            return Err(Error::InvalidParams(
                "mcp: user servers disabled in settings (mcp.enableUserServers = false)"
                    .to_string(),
            ));
        }
        Ok(settings)
    }

    /// Preconditions for forwarding one tool request on behalf of an agent:
    /// the settings gates, the server is defined, and it is neither
    /// `enabled: false`, listed in `mcp.disabledServers`, nor disabled in the
    /// calling workspace (per-workspace layer; global disable wins, the
    /// workspace row only narrows).
    async fn require_agent_server(
        &self,
        workspace_id: Option<&str>,
        server_id: &str,
    ) -> Result<()> {
        let settings = self.require_agent_mcp()?;
        self.require_enabled_server(settings, workspace_id, server_id)
            .await
            .map(|_| ())
    }

    /// The per-server half of [`Self::require_agent_server`]; the server's
    /// config when it passes.
    async fn require_enabled_server(
        &self,
        settings: SettingsFile,
        workspace_id: Option<&str>,
        server_id: &str,
    ) -> Result<Value> {
        let config = self.require_config(server_id).await?;
        let enabled = config
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !enabled || disabled_servers(&settings).iter().any(|d| d == server_id) {
            return Err(Error::InvalidParams(format!(
                "mcp server {server_id} is disabled"
            )));
        }
        if self.workspace_disabled(workspace_id, server_id).await? {
            return Err(Error::InvalidParams(format!(
                "mcp server {server_id} is disabled for this workspace"
            )));
        }
        Ok(config)
    }

    /// The user MCP servers a remote agent of `workspace_id` gets proxied to
    /// this hub (nodeProtocol 11): the servers a local agent's spawn merges
    /// (`mcp.enableUserServers` on, `enabled`, not in `mcp.disabledServers`,
    /// a usable `command` or `url`, not the reserved `workspace-mcp`), less
    /// those disabled for the workspace and `sse` ones (the hub calls no
    /// tools over `sse`), sorted by name; on a repeated name
    /// the last config wins, as at a local spawn. Names and ids only.
    pub(crate) async fn remote_proxies(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<intent_core::node_link::McpProxy>> {
        let settings = self.effective();
        if !enable_user_servers(&settings) {
            return Ok(Vec::new());
        }
        let disabled = disabled_servers(&settings);
        let ws_disabled = self.workspace_disabled_ids(Some(workspace_id)).await?;
        let mut named = std::collections::BTreeMap::new();
        for (id, config) in &read_configs(self.secrets).await {
            let Some(obj) = config.as_object() else {
                continue;
            };
            let text = |key: &str| {
                obj.get(key)
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
            };
            // The hub calls no tools over `sse`, so it is not offered.
            let usable = match text("transport").unwrap_or("stdio") {
                "http" => text("url").is_some(),
                "sse" => false,
                _ => !self.hub.stdio_refused() && text("command").is_some(),
            };
            if !usable
                || !obj.get("enabled").and_then(Value::as_bool).unwrap_or(false)
                || disabled.contains(id)
                || ws_disabled.contains(id)
            {
                continue;
            }
            let name = text("name").unwrap_or(id.as_str());
            if name == RESERVED_SERVER_NAME {
                continue;
            }
            named.insert(name.to_owned(), id.clone());
        }
        Ok(named
            .into_iter()
            .map(|(name, server_id)| intent_core::node_link::McpProxy { name, server_id })
            .collect())
    }

    /// The gates on a remote agent's proxied request to `server_id`: the
    /// launch's server gates read again (not `agentFeatures.mcpTools`), then
    /// the hub must be running it. The server's display name when it passes.
    async fn require_proxy_server(&self, workspace_id: &str, server_id: &str) -> Result<String> {
        let settings = Self::require_user_servers(self.effective())?;
        let config = self
            .require_enabled_server(settings, Some(workspace_id), server_id)
            .await?;
        let name = config
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .unwrap_or(server_id)
            .to_owned();
        if !self.hub.is_running(server_id) {
            return Err(Error::InvalidParams(format!(
                "mcp-proxy-unavailable: MCP server {name} is not running on the backend. Start it in Settings → MCP servers."
            )));
        }
        Ok(name)
    }

    /// A remote agent's proxied `tools/list`: the raw MCP result.
    pub(crate) async fn proxy_list_tools(
        &self,
        workspace_id: &str,
        server_id: &str,
    ) -> Result<Value> {
        self.require_proxy_server(workspace_id, server_id).await?;
        self.hub.list_tools(server_id).await
    }

    /// A remote agent's proxied `tools/call`, bounded by
    /// [`PROXY_TOOL_TIMEOUT`]: the raw MCP result and the server's name.
    pub(crate) async fn proxy_call_tool(
        &self,
        workspace_id: &str,
        server_id: &str,
        tool_name: &str,
        args: Value,
    ) -> Result<(Value, String)> {
        let name = self.require_proxy_server(workspace_id, server_id).await?;
        let result = self.hub.proxy_call_tool(server_id, tool_name, args).await?;
        Ok((result, name))
    }

    /// `ws.mcp.listServers`: every configured server projected to a
    /// non-sensitive allowlist — id, name, transport, enabled, live state
    /// and toolCount — sorted by id. The shape is built fresh (never a
    /// redacted config copy) so `env`/`headers`/`command` cannot leak.
    /// With a workspace scope, servers disabled in that workspace carry
    /// `workspaceDisabled: true` (they stay listed — parity with globally
    /// disabled servers, which surface with `enabled: false`).
    pub(crate) async fn agent_list_servers(&self, workspace_id: Option<&str>) -> Result<Value> {
        self.require_agent_mcp()?;
        let ws_disabled = self.workspace_disabled_ids(workspace_id).await?;
        let configs = read_all_configs(
            self.secrets,
            &disabled_servers(&self.effective()),
            self.host_catalog,
        )
        .await;
        let mut servers: Vec<Value> = configs
            .values()
            .map(|config| {
                let id = config_id(config);
                let status = self.hub.status(&id);
                let mut m = Map::new();
                m.insert("id".into(), json!(id));
                m.insert(
                    "name".into(),
                    json!(config.get("name").and_then(Value::as_str).unwrap_or(&id)),
                );
                m.insert(
                    "transport".into(),
                    json!(config
                        .get("transport")
                        .and_then(Value::as_str)
                        .unwrap_or("stdio")),
                );
                m.insert(
                    "enabled".into(),
                    json!(config
                        .get("enabled")
                        .and_then(Value::as_bool)
                        .unwrap_or(false)),
                );
                m.insert(
                    "state".into(),
                    status.get("state").cloned().unwrap_or(json!("stopped")),
                );
                if let Some(tc) = status.get("toolCount") {
                    m.insert("toolCount".into(), tc.clone());
                }
                if ws_disabled.contains(&id) {
                    m.insert("workspaceDisabled".into(), json!(true));
                }
                Value::Object(m)
            })
            .collect();
        servers.sort_by_key(config_id);
        Ok(json!({ "servers": servers }))
    }

    /// `ws.mcp.listTools`: forward `tools/list` to one enabled server after
    /// the settings gates; the raw MCP result (`{ tools: [...] }`).
    pub(crate) async fn agent_list_tools(
        &self,
        workspace_id: Option<&str>,
        server_id: &str,
    ) -> Result<Value> {
        self.require_agent_server(workspace_id, server_id).await?;
        self.hub.list_tools(server_id).await
    }

    /// `ws.mcp.callTool`: forward `tools/call` to one enabled server after
    /// the settings gates; the raw MCP result. `timeout_ms` is the caller
    /// override the hub caps at its own bound.
    #[cfg(test)]
    pub(crate) async fn agent_call_tool(
        &self,
        workspace_id: Option<&str>,
        server_id: &str,
        tool_name: &str,
        args: Value,
        timeout_ms: Option<u64>,
    ) -> Result<Value> {
        self.agent_call_tool_with_elicitation(
            workspace_id,
            server_id,
            tool_name,
            args,
            timeout_ms,
            None,
        )
        .await
    }

    /// `ws.mcp.callTool` with optional interactive MRTR elicitation context.
    pub(crate) async fn agent_call_tool_with_elicitation(
        &self,
        workspace_id: Option<&str>,
        server_id: &str,
        tool_name: &str,
        args: Value,
        timeout_ms: Option<u64>,
        elicitation_ctx: Option<&ElicitationContext>,
    ) -> Result<Value> {
        self.require_agent_server(workspace_id, server_id).await?;
        self.hub
            .call_tool_with_elicitation(
                server_id,
                tool_name,
                args,
                timeout_ms.map(Duration::from_millis),
                elicitation_ctx,
            )
            .await
    }

    /// `ws.mcp.listEvents`: list event types advertised by one enabled modern server.
    pub(crate) async fn agent_list_events(
        &self,
        workspace_id: Option<&str>,
        server_id: &str,
    ) -> Result<Value> {
        self.require_agent_server(workspace_id, server_id).await?;
        self.hub.list_events(server_id).await
    }

    /// Validate that `server_id` is enabled and accessible to agents in `workspace_id`.
    pub(crate) async fn check_agent_server_access(
        &self,
        workspace_id: Option<&str>,
        server_id: &str,
    ) -> Result<()> {
        self.require_agent_server(workspace_id, server_id).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::Duration;

    use intent_store::Store;
    use serde_json::{json, Value};

    use super::*;
    use crate::events::{EventBus, SubscriptionFilter};
    use crate::settings::{InMemorySecretStore, SecretStore};

    /// Wrap an [`InMemorySecretStore`] in an [`AsyncSecretStore`] for tests, so
    /// helper call sites read like `mem_async()` without repeating the
    /// `Arc<dyn SecretStore>` scaffolding.
    fn mem_async() -> AsyncSecretStore {
        let inner: Arc<dyn SecretStore> = Arc::new(InMemorySecretStore::default());
        AsyncSecretStore::new(inner)
    }

    /// Self-cleaning sqlite path so the tests never share Store state.
    struct TempDb {
        path: PathBuf,
    }
    impl TempDb {
        fn new() -> Self {
            Self {
                path: std::env::temp_dir().join(format!("intentd-mcp-srv-{}.db", Uuid::new_v4())),
            }
        }
    }
    impl Drop for TempDb {
        fn drop(&mut self) {
            for suffix in ["", "-wal", "-shm"] {
                let _ =
                    std::fs::remove_file(PathBuf::from(format!("{}{suffix}", self.path.display())));
            }
        }
    }

    async fn open_store() -> (TempDb, Store) {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        (tmp, store)
    }

    /// A command guaranteed not to exist so `Command::spawn` fails synchronously
    /// (keeps the `start`/`spawn_stdio` error paths fast and deterministic).
    const BOGUS_CMD: &str = "/this/does/not/exist/intentd-mcp-test-cmd";

    fn stdio_cfg(id: &str, command: &str) -> Value {
        json!({
            "id": id,
            "name": id,
            "transport": "stdio",
            "command": command,
            "enabled": true,
        })
    }

    // -- pure helpers ------------------------------------------------------

    #[test]
    fn now_millis_is_monotonic_enough() {
        let a = now_millis();
        let b = now_millis();
        assert!(b >= a, "now_millis must not go backwards");
    }

    #[test]
    fn status_value_omits_absent_optional_fields() {
        let v = status_value("s", "running", None, None, None, None);
        let obj = v.as_object().unwrap();
        assert_eq!(obj.get("serverId"), Some(&json!("s")));
        assert_eq!(obj.get("state"), Some(&json!("running")));
        assert!(obj.get("pid").is_none());
        assert!(obj.get("toolCount").is_none());
        assert!(obj.get("lastError").is_none());
        assert!(obj.get("startedAt").is_none());
    }

    #[test]
    fn status_value_includes_all_optionals_when_present() {
        let v = status_value("s", "running", Some(42), Some(3), Some("err"), Some(123));
        assert_eq!(v["pid"], json!(42));
        assert_eq!(v["toolCount"], json!(3));
        assert_eq!(v["lastError"], json!("err"));
        assert_eq!(v["startedAt"], json!(123));
    }

    #[test]
    fn status_stopped_is_minimal() {
        let v = status_stopped("abc");
        assert_eq!(v["serverId"], json!("abc"));
        assert_eq!(v["state"], json!("stopped"));
        assert_eq!(v.as_object().unwrap().len(), 2);
    }

    #[test]
    fn status_error_carries_last_error() {
        let v = status_error("abc", "boom");
        assert_eq!(v["state"], json!("error"));
        assert_eq!(v["lastError"], json!("boom"));
    }

    #[test]
    fn config_id_absent_is_empty_string() {
        assert_eq!(config_id(&json!({})), "");
        assert_eq!(config_id(&json!({"id": 7})), ""); // non-string id is ignored
    }

    #[test]
    fn config_id_returns_string_id() {
        assert_eq!(config_id(&json!({"id": "srv-1"})), "srv-1");
    }

    #[test]
    fn redact_config_replaces_env_and_headers_values() {
        let c = json!({
            "id": "s",
            "command": "node",
            "env": { "TOKEN": "supersecret", "OTHER": "value" },
            "headers": { "Authorization": "Bearer xyz" },
        });
        let r = redact_config(&c);
        assert_eq!(r["id"], json!("s"));
        assert_eq!(r["command"], json!("node"));
        for (_, v) in r["env"].as_object().unwrap() {
            assert_eq!(v, &json!(REDACTED_PLACEHOLDER));
        }
        for (_, v) in r["headers"].as_object().unwrap() {
            assert_eq!(v, &json!(REDACTED_PLACEHOLDER));
        }
        // Original is untouched.
        assert_eq!(c["env"]["TOKEN"], json!("supersecret"));
    }

    #[test]
    fn redact_config_noop_without_env_or_headers() {
        let c = json!({ "id": "s", "command": "x" });
        assert_eq!(redact_config(&c), c);
    }

    #[test]
    fn redact_config_skips_non_object_env_and_headers() {
        // env/headers must be objects to be redacted; non-object values are passthrough.
        let c = json!({ "env": "stringy", "headers": ["a"] });
        let r = redact_config(&c);
        assert_eq!(r, c);
    }

    // -- normalize_config branches ----------------------------------------

    #[test]
    fn merge_redacted_secrets_keeps_replaces_and_drops() {
        let stored = json!({ "env": { "A": "a", "B": "b" }, "headers": { "H": "h" } });
        let incoming = json!({
            "env": { "A": REDACTED_PLACEHOLDER, "B": "new-b", "X": REDACTED_PLACEHOLDER },
            "headers": { "Z": REDACTED_PLACEHOLDER },
        });
        let merged = merge_redacted_secrets(incoming, &stored);
        assert_eq!(merged["env"], json!({ "A": "a", "B": "new-b" }));
        assert_eq!(merged["headers"], json!({}));
    }

    #[test]
    fn merge_redacted_secrets_noop_without_env_or_headers() {
        let stored = json!({ "env": { "A": "a" } });
        let incoming = json!({ "command": "x", "env": "not-an-object" });
        assert_eq!(merge_redacted_secrets(incoming.clone(), &stored), incoming);
    }

    #[test]
    fn reject_redacted_secrets_flags_placeholder_values_only() {
        assert!(reject_redacted_secrets(&json!({ "env": { "K": "v" } })).is_ok());
        assert!(reject_redacted_secrets(&json!({ "command": "x" })).is_ok());
        let err = reject_redacted_secrets(&json!({ "headers": { "H": REDACTED_PLACEHOLDER } }))
            .unwrap_err();
        assert!(matches!(err, Error::InvalidParams(_)));
        assert!(format!("{err}").contains("headers.H"));
    }

    #[test]
    fn normalize_config_rejects_non_object() {
        let err = normalize_config(json!("nope"), None).unwrap_err();
        assert!(matches!(err, Error::InvalidParams(_)));
    }

    #[test]
    fn normalize_config_generates_id_and_fills_defaults() {
        let v = normalize_config(json!({ "command": "x" }), None).unwrap();
        let id = v["id"].as_str().unwrap();
        assert!(id.starts_with("srv-") && id.len() > 4);
        assert_eq!(v["transport"], json!("stdio"));
        assert_eq!(v["name"], json!(id), "name defaults to id when absent");
        assert_eq!(v["enabled"], json!(false));
    }

    #[test]
    fn normalize_config_preserves_existing_id_name_enabled() {
        let v = normalize_config(
            json!({ "id": "keep", "name": "n", "enabled": true, "command": "x" }),
            None,
        )
        .unwrap();
        assert_eq!(v["id"], json!("keep"));
        assert_eq!(v["name"], json!("n"));
        assert_eq!(v["enabled"], json!(true));
    }

    #[test]
    fn normalize_config_forced_id_overrides_payload_id() {
        let v =
            normalize_config(json!({ "id": "ignored", "command": "x" }), Some("forced")).unwrap();
        assert_eq!(v["id"], json!("forced"));
    }

    #[test]
    fn normalize_config_empty_id_is_replaced() {
        let v = normalize_config(json!({ "id": "", "command": "x" }), None).unwrap();
        assert!(v["id"].as_str().unwrap().starts_with("srv-"));
    }

    #[test]
    fn normalize_config_rejects_unknown_transport() {
        let err = normalize_config(json!({ "transport": "carrier-pigeon" }), None).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("invalid transport"), "got: {msg}");
    }

    #[test]
    fn normalize_config_stdio_requires_non_empty_command() {
        let err = normalize_config(json!({}), None).unwrap_err();
        assert!(format!("{err}").contains("stdio server requires"));
        let err = normalize_config(json!({ "command": "" }), None).unwrap_err();
        assert!(format!("{err}").contains("stdio server requires"));
    }

    #[test]
    fn normalize_config_http_and_sse_require_url() {
        for t in ["http", "sse"] {
            let err = normalize_config(json!({ "transport": t }), None).unwrap_err();
            assert!(format!("{err}").contains("requires a url"), "{t}");
        }
        // happy path: url present → ok
        let v = normalize_config(json!({ "transport": "http", "url": "https://x" }), None).unwrap();
        assert_eq!(v["transport"], json!("http"));
    }

    // -- secret / setting accessors ---------------------------------------

    #[tokio::test]
    async fn read_configs_missing_returns_empty_map() {
        let s = mem_async();
        assert!(read_configs(&s).await.is_empty());
    }

    #[tokio::test]
    async fn read_configs_garbled_returns_empty_map() {
        let s = mem_async();
        s.store(SETTING_KEY, "this is not json").await.unwrap();
        assert!(read_configs(&s).await.is_empty());
    }

    #[tokio::test]
    async fn read_configs_non_object_returns_empty_map() {
        let s = mem_async();
        s.store(SETTING_KEY, "[1,2,3]").await.unwrap();
        assert!(read_configs(&s).await.is_empty());
    }

    #[tokio::test]
    async fn write_then_read_configs_round_trips() {
        let s = mem_async();
        let mut m = Map::new();
        m.insert("a".into(), json!({"id":"a","command":"x"}));
        write_configs(&s, &m).await.unwrap();
        let got = read_configs(&s).await;
        assert_eq!(got, m);
    }

    /// Fresh registry over a `config.toml` in a self-cleaning temp dir.
    fn temp_registry() -> (SettingsRegistry, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("temp config dir");
        let reg = SettingsRegistry::load(dir.path().join("config.toml")).expect("load registry");
        (reg, dir)
    }

    #[test]
    fn enable_user_servers_defaults_true_without_setting() {
        assert!(enable_user_servers(&SettingsFile::default()));
    }

    #[test]
    fn enable_user_servers_reads_false() {
        let (reg, _cfg) = temp_registry();
        reg.apply(&[("mcp.enableUserServers".to_string(), json!(false))])
            .unwrap();
        assert!(!enable_user_servers(&reg.snapshot().effective));
    }

    #[test]
    fn disabled_servers_empty_without_setting() {
        assert!(disabled_servers(&SettingsFile::default()).is_empty());
    }

    #[test]
    fn disabled_servers_round_trip_via_setter() {
        let (reg, _cfg) = temp_registry();
        let list = vec!["a".to_string(), "b".to_string()];
        set_disabled_servers(Some(&reg), &list).unwrap();
        let got = disabled_servers(&reg.snapshot().effective);
        assert_eq!(got, list);
    }

    #[test]
    fn set_disabled_servers_without_registry_is_noop() {
        set_disabled_servers(None, &["a".to_string()]).unwrap();
    }

    // -- McpHub: non-spawning lifecycle -----------------------------------

    #[test]
    fn hub_default_constructs_empty_hub() {
        let h = McpHub::default();
        assert_eq!(h.status("anything"), status_stopped("anything"));
    }

    #[tokio::test]
    async fn hub_status_unknown_id_is_stopped() {
        let h = McpHub::new();
        assert_eq!(h.status("ghost"), status_stopped("ghost"));
    }

    #[tokio::test]
    async fn hub_stop_unknown_id_returns_false() {
        let h = McpHub::new();
        assert!(!h.stop("nope").await);
    }

    #[tokio::test]
    async fn hub_start_with_user_servers_disabled_emits_stopped_no_spawn() {
        let h = McpHub::new();
        let status = h.start(stdio_cfg("s1", BOGUS_CMD), false).await;
        assert_eq!(status, status_stopped("s1"));
        // Server is never registered when the gate is off.
        assert_eq!(h.status("s1"), status_stopped("s1"));
    }

    /// An orchestrator's hub spawns no stdio server, even a stored or
    /// plugin one that would start: it reports why instead.
    #[tokio::test]
    async fn a_hub_that_refuses_stdio_spawns_nothing_and_says_why() {
        let h = McpHub::new();
        h.refuse_stdio();
        let status = h.start(stdio_cfg("cat", "/bin/cat"), true).await;
        assert_eq!(status["state"], json!("error"), "{status}");
        assert!(status["pid"].is_null(), "{status}");
        assert!(
            status["lastError"]
                .as_str()
                .is_some_and(|e| e.contains(STDIO_REFUSED)),
            "{status}"
        );
        assert!(!h.is_running("cat"));
    }

    #[tokio::test]
    async fn hub_start_spawn_failure_returns_error_status() {
        let h = McpHub::new();
        let status = h.start(stdio_cfg("err", BOGUS_CMD), true).await;
        assert_eq!(status["state"], json!("error"));
        let msg = status["lastError"].as_str().unwrap();
        assert!(
            msg.contains(BOGUS_CMD),
            "lastError should mention command: {msg}"
        );
        assert_eq!(h.status("err"), status);
        let generation = h.inner.servers.lock().unwrap()["err"].generation;
        h.health_tick().await;
        assert_eq!(h.status("err"), status);
        assert_eq!(
            h.inner.servers.lock().unwrap()["err"].generation,
            generation
        );
        assert!(matches!(h.list_tools("err").await, Err(Error::NotFound(_))));
        assert!(matches!(
            h.call_tool("err", "echo", json!({}), None).await,
            Err(Error::NotFound(_))
        ));
        assert!(h.stop("err").await);
        assert_eq!(h.status("err"), status_stopped("err"));
        assert!(!h.stop("err").await);
    }

    #[tokio::test]
    async fn hub_start_non_stdio_transport_probes_and_stays_tracked_on_error() {
        // Non-stdio configs are probed, not rejected. A failed probe keeps the
        // entry tracked in `error` and the sweep re-probes it.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);

        let h = McpHub::new();
        let cfg = json!({ "id": "h", "transport": "http", "url": url });
        let status = h.start(cfg, true).await;
        assert_eq!(status["state"], json!("error"));
        assert_eq!(h.status("h")["state"], json!("error"));
    }

    #[tokio::test]
    async fn hub_start_missing_command_returns_error_status() {
        let h = McpHub::new();
        let cfg = json!({ "id": "h", "transport": "stdio" });
        let status = h.start(cfg, true).await;
        assert_eq!(status["state"], json!("error"));
        assert!(status["lastError"]
            .as_str()
            .unwrap()
            .contains("requires a command"));
        assert_eq!(h.status("h"), status);
    }

    #[tokio::test]
    async fn hub_restart_with_disabled_gate_returns_stopped() {
        let h = McpHub::new();
        assert_eq!(
            h.start(stdio_cfg("r1", BOGUS_CMD), true).await["state"],
            "error"
        );
        let status = h.restart(stdio_cfg("r1", BOGUS_CMD), false).await;
        assert_eq!(status, status_stopped("r1"));
        assert_eq!(h.status("r1"), status);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn overlapping_starts_reap_displaced_child_and_descendant() {
        use nix::sys::signal::{kill, killpg, Signal};
        use nix::unistd::Pid;
        use tokio::io::AsyncWriteExt;
        struct Cleanup(Vec<i32>);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                for pid in &self.0 {
                    let _ = killpg(Pid::from_raw(*pid), Signal::SIGKILL);
                    let _ = kill(Pid::from_raw(*pid), Signal::SIGKILL);
                }
            }
        }
        let dir = crate::test_support::test_tempdir("mcp-overlapping-starts");
        let path = dir.path().join("state.db");
        let store = Store::open(&path).await.unwrap();
        let bus = EventBus::new(store.clone());
        let hub = McpHub::new();
        hub.set_event_bus(bus.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let script = r"import json,os,signal,socket,subprocess,sys
child=subprocess.Popen(['sleep','3600'],stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
def stop(signum, frame):
    child.wait()
    sys.exit(0)
signal.signal(signal.SIGTERM,stop)
for line in sys.stdin:
    req=json.loads(line)
    if req.get('method')=='initialize':
        host,port=sys.argv[1].rsplit(':',1)
        with socket.create_connection((host,int(port))) as control:
            control.sendall((str(os.getpid())+' '+str(child.pid)+'\n').encode())
            control.recv(1)
    if 'id' in req:
        result={'tools':[]} if req.get('method')=='tools/list' else {}
        print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':result}),flush=True)
";
        let config = json!({"id":"overlap", "transport":"stdio", "command":"python3", "args":["-u","-c",script,address]});
        let mut cleanup = Cleanup(Vec::new());
        let mut starts = Vec::new();
        let mut controls = Vec::new();
        for _ in 0..2 {
            let worker = hub.clone();
            let config = config.clone();
            starts.push(tokio::spawn(
                async move { worker.start(config, true).await },
            ));
            let (stream, _) = tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                listener.accept(),
            )
            .await
            .unwrap()
            .unwrap();
            let (read, write) = stream.into_split();
            let mut reader = tokio::io::BufReader::new(read);
            let mut line = String::new();
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                reader.read_line(&mut line),
            )
            .await
            .unwrap()
            .unwrap();
            let pids: Vec<i32> = line
                .split_whitespace()
                .map(|pid| pid.parse().unwrap())
                .collect();
            assert_eq!(pids.len(), 2);
            cleanup.0.extend(pids);
            controls.push(write);
        }
        for pid in &cleanup.0 {
            assert!(kill(Pid::from_raw(*pid), None).is_ok());
        }
        // B registers while A is still positively held in initialize.
        controls[1].write_all(b"x").await.unwrap();
        let second = starts.pop().unwrap();
        let second_status = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            second,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(second_status["state"], "running");
        assert_eq!(hub.status("overlap")["pid"], cleanup.0[2]);
        controls[0].write_all(b"x").await.unwrap();
        let first_status = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            starts.pop().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(first_status["state"], "running");
        hub.begin_background_shutdown();
        hub.shutdown().await;
        let settled =
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(1)),
                async {
                    loop {
                        if cleanup.0.iter().all(|pid| {
                            kill(Pid::from_raw(*pid), None) == Err(nix::errno::Errno::ESRCH)
                        }) {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                },
            )
            .await
            .is_ok();
        assert!(
            settled,
            "overlapping MCP starts discarded a child or descendant before reap"
        );
        cleanup.0.clear();
        bus.shutdown().await.unwrap();
        store.close().await;
        let reopened = Store::open(&path).await.unwrap();
        let events = reopened
            .query_events(&intent_store::EventQuery::default())
            .await
            .unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| event.data["serverId"] == "overlap"
                    && event.data["status"]["state"] == "running")
                .count(),
            2
        );
        reopened.close().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn health_shutdown_joins_removed_child_reap_and_status() {
        use tokio::io::AsyncWriteExt;
        let dir = crate::test_support::test_tempdir("mcp-health-drain");
        let path = dir.path().join("state.db");
        let store = Store::open(&path).await.unwrap();
        let bus = EventBus::new(store.clone());
        let (hub, read, mut write) = stdio_hub_with_duplex("held-health");
        hub.set_event_bus(bus.clone());
        let pid = {
            let mut map = hub.inner.servers.lock().unwrap();
            let server = map.get_mut("held-health").unwrap();
            server.failures = MAX_FAILURES - 1;
            server.config = stdio_cfg("held-health", BOGUS_CMD);
            let ServerRuntime::Stdio { child, .. } = &server.runtime else {
                unreachable!()
            };
            child.id().unwrap()
        };
        let park = crate::CompletionClassifyPark::new("park");
        *hub.inner.before_reap.lock().unwrap() = Some(park.clone());
        let mut monitor = hub.spawn_health_monitor_with_interval(Duration::from_millis(1));
        let mut reader = tokio::io::BufReader::new(read);
        let mut line = String::new();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            reader.read_line(&mut line),
        )
        .await
        .unwrap()
        .unwrap();
        let request: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(request["method"], "ping");
        let response = json!({"jsonrpc":"2.0", "id":request["id"], "error":{"code":-32603,"message":"controlled ping failure"}});
        write
            .write_all(format!("{response}\n").as_bytes())
            .await
            .unwrap();
        park.wait_reached().await;
        assert!(!hub
            .inner
            .servers
            .lock()
            .unwrap()
            .contains_key("held-health"));
        hub.begin_background_shutdown();
        let pending = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(
                std::future::Future::poll(std::pin::Pin::new(&mut monitor), cx).is_pending(),
            )
        })
        .await;
        assert!(pending, "health monitor discarded a removed child");
        park.release();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            monitor,
        )
        .await
        .unwrap()
        .unwrap();
        hub.shutdown().await;
        assert_eq!(
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid.cast_signed()), None),
            Err(nix::errno::Errno::ESRCH)
        );
        bus.shutdown().await.unwrap();
        store.close().await;
        let reopened = Store::open(&path).await.unwrap();
        let events = reopened
            .query_events(&intent_store::EventQuery::default())
            .await
            .unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| event.data["serverId"] == "held-health"
                    && event.data["status"]["state"] == "error")
                .count(),
            1
        );
        reopened.close().await;
    }

    #[tokio::test]
    async fn start_enabled_refuses_after_background_stop() {
        let dir = crate::test_support::test_tempdir("mcp-boot-refusal");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let bus = EventBus::new(store.clone());
        let secrets = mem_async();
        let hub = McpHub::new();
        hub.set_event_bus(bus.clone());
        let mut configs = Map::new();
        configs.insert("refused".into(), stdio_cfg("refused", BOGUS_CMD));
        write_configs(&secrets, &configs).await.unwrap();
        hub.begin_background_shutdown();
        svc(None, &secrets, &hub).start_enabled().await;
        let monitor = hub.spawn_health_monitor();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(1)),
            monitor,
        )
        .await
        .unwrap()
        .unwrap();
        hub.shutdown().await;
        bus.shutdown().await.unwrap();
        assert!(store
            .query_events(&intent_store::EventQuery::default())
            .await
            .unwrap()
            .is_empty());
        store.close().await;
    }

    #[tokio::test]
    async fn hub_shutdown_empty_is_noop() {
        let h = McpHub::new();
        h.shutdown().await;
    }

    #[tokio::test]
    async fn hub_health_tick_empty_is_noop() {
        let h = McpHub::new();
        h.health_tick().await;
    }

    #[tokio::test]
    async fn hub_publish_status_without_bus_is_noop() {
        let h = McpHub::new();
        // Should simply return without panicking when no bus is wired.
        h.publish_status(&status_stopped("x")).await;
    }

    #[tokio::test]
    async fn hub_publish_status_emits_event_when_bus_is_wired() {
        let (_tmp, store) = open_store().await;
        let bus = EventBus::new(store);
        let mut sub = bus.subscribe(SubscriptionFilter::default());
        let h = McpHub::new();
        h.set_event_bus(bus);

        let status = status_value("s1", "running", Some(7), Some(2), None, Some(99));
        h.publish_status(&status).await;

        let batch = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("event delivered")
        .expect("subscription open");
        assert_eq!(batch.len(), 1);
        let ev = &batch[0];
        assert_eq!(ev.event_type, MCP_SERVERS_STATUS_CHANGED);
        let data = serde_json::to_value(&ev.data).unwrap();
        assert_eq!(data["serverId"], json!("s1"));
        assert_eq!(data["status"]["state"], json!("running"));
        assert_eq!(data["status"]["pid"], json!(7));
    }

    // -- McpServersService -------------------------------------------------

    fn svc<'a>(
        registry: Option<&'a SettingsRegistry>,
        secrets: &'a AsyncSecretStore,
        hub: &'a McpHub,
    ) -> McpServersService<'a> {
        McpServersService::new(registry, secrets, hub, None)
    }

    /// Like [`svc`] but with a [`Store`] wired, for the per-workspace
    /// disabled-layer tests.
    fn svc_with_store<'a>(
        registry: Option<&'a SettingsRegistry>,
        secrets: &'a AsyncSecretStore,
        hub: &'a McpHub,
        store: &'a Store,
    ) -> McpServersService<'a> {
        McpServersService::new(registry, secrets, hub, Some(store))
    }

    #[tokio::test]
    async fn list_empty_when_no_configs() {
        let s = mem_async();
        let h = McpHub::new();
        let r = svc(None, &s, &h).list(None).await.unwrap();
        assert_eq!(r["servers"].as_array().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn list_sorted_by_id_and_redacts_secrets() {
        let secrets = mem_async();
        let h = McpHub::new();
        let mut m = Map::new();
        m.insert(
            "b".into(),
            json!({"id":"b","command":"x","env":{"K":"VAL"}}),
        );
        m.insert(
            "a".into(),
            json!({"id":"a","command":"x","headers":{"H":"hidden"}}),
        );
        write_configs(&secrets, &m).await.unwrap();

        let r = svc(None, &secrets, &h).list(None).await.unwrap();
        let arr = r["servers"].as_array().unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["id"], json!("a"));
        assert_eq!(arr[1]["id"], json!("b"));
        assert_eq!(arr[0]["headers"]["H"], json!(REDACTED_PLACEHOLDER));
        assert_eq!(arr[1]["env"]["K"], json!(REDACTED_PLACEHOLDER));
    }

    #[tokio::test]
    async fn create_persists_and_redacts() {
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        let out = s
            .create(json!({
                "id": "n1",
                "transport": "stdio",
                "command": "node",
                "env": { "T": "secret" },
            }))
            .await
            .unwrap();
        assert_eq!(out["server"]["id"], json!("n1"));
        assert_eq!(out["server"]["env"]["T"], json!(REDACTED_PLACEHOLDER));
        // Stored plaintext keeps the original secret.
        let stored = read_configs(&secrets).await;
        assert_eq!(stored["n1"]["env"]["T"], json!("secret"));
    }

    #[tokio::test]
    async fn create_rejects_duplicate_id() {
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        let cfg = json!({ "id": "dup", "transport": "stdio", "command": "x" });
        s.create(cfg.clone()).await.unwrap();
        let err = s.create(cfg).await.unwrap_err();
        assert!(matches!(err, Error::InvalidParams(_)));
        assert!(format!("{err}").contains("already exists"));
    }

    #[tokio::test]
    async fn create_propagates_normalize_error() {
        let secrets = mem_async();
        let h = McpHub::new();
        let err = svc(None, &secrets, &h)
            .create(json!({ "transport": "stdio" }))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidParams(_)));
    }

    #[tokio::test]
    async fn update_returns_not_found_for_unknown_id() {
        let secrets = mem_async();
        let h = McpHub::new();
        let err = svc(None, &secrets, &h)
            .update("missing", json!({ "command": "x" }))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)));
    }

    #[tokio::test]
    async fn update_pins_id_and_redacts() {
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        s.create(json!({ "id": "u1", "transport": "stdio", "command": "x" }))
            .await
            .unwrap();
        // The payload id is ignored — server_id pins the id.
        let out = s
            .update(
                "u1",
                json!({
                    "id": "WRONG",
                    "transport": "stdio",
                    "command": "y",
                    "env": { "K": "v" },
                    "name": "renamed",
                }),
            )
            .await
            .unwrap();
        assert_eq!(out["server"]["id"], json!("u1"));
        assert_eq!(out["server"]["name"], json!("renamed"));
        assert_eq!(out["server"]["env"]["K"], json!(REDACTED_PLACEHOLDER));
    }

    #[tokio::test]
    async fn update_with_redacted_placeholder_keeps_stored_secrets() {
        // Regression (intent#1181): list → edit the redacted config → update
        // must keep the real stored env/headers values, not persist `********`.
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        s.create(json!({
            "id": "p1", "transport": "http", "url": "http://x",
            "env": { "TOKEN": "real-env" },
            "headers": { "Authorization": "Bearer real-hdr" },
        }))
        .await
        .unwrap();

        let listed = s.list(None).await.unwrap();
        let mut echoed = listed["servers"][0].clone();
        assert_eq!(echoed["env"]["TOKEN"], json!(REDACTED_PLACEHOLDER));
        echoed["url"] = json!("http://y");

        let out = s.update("p1", echoed).await.unwrap();
        assert_eq!(out["server"]["url"], json!("http://y"));
        assert_eq!(out["server"]["env"]["TOKEN"], json!(REDACTED_PLACEHOLDER));
        assert_eq!(
            out["server"]["headers"]["Authorization"],
            json!(REDACTED_PLACEHOLDER)
        );

        let stored = read_configs(&secrets).await;
        assert_eq!(stored["p1"]["url"], json!("http://y"));
        assert_eq!(stored["p1"]["env"]["TOKEN"], json!("real-env"));
        assert_eq!(
            stored["p1"]["headers"]["Authorization"],
            json!("Bearer real-hdr")
        );
    }

    #[tokio::test]
    async fn update_transport_switch_with_placeholder_stays_section_scoped() {
        // stdio → http while echoing the redacted env: the env placeholder
        // resolves against the stored env only, and a headers placeholder with
        // no stored headers counterpart is dropped rather than borrowing the
        // env secret.
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        s.create(json!({
            "id": "sw1", "transport": "stdio", "command": "srv",
            "env": { "TOKEN": "real-env" },
        }))
        .await
        .unwrap();

        let listed = s.list(None).await.unwrap();
        let mut echoed = listed["servers"][0].clone();
        assert_eq!(echoed["env"]["TOKEN"], json!(REDACTED_PLACEHOLDER));
        let obj = echoed.as_object_mut().unwrap();
        obj.remove("command");
        obj.insert("transport".into(), json!("http"));
        obj.insert("url".into(), json!("http://y"));
        obj.insert(
            "headers".into(),
            json!({ "Authorization": REDACTED_PLACEHOLDER }),
        );

        let out = s.update("sw1", echoed).await.unwrap();
        assert_eq!(out["server"]["transport"], json!("http"));
        assert_eq!(out["server"]["env"]["TOKEN"], json!(REDACTED_PLACEHOLDER));

        let stored = read_configs(&secrets).await;
        assert_eq!(stored["sw1"]["transport"], json!("http"));
        assert_eq!(stored["sw1"]["url"], json!("http://y"));
        assert_eq!(stored["sw1"]["env"], json!({ "TOKEN": "real-env" }));
        assert_eq!(stored["sw1"]["headers"], json!({}));
        assert!(stored["sw1"].get("command").is_none());
    }

    #[tokio::test]
    async fn update_placeholder_for_unknown_key_is_dropped() {
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        s.create(json!({
            "id": "p2", "transport": "stdio", "command": "x",
            "env": { "A": "a" },
        }))
        .await
        .unwrap();

        s.update(
            "p2",
            json!({
                "transport": "stdio", "command": "x",
                "env": { "A": REDACTED_PLACEHOLDER, "NEW": REDACTED_PLACEHOLDER },
                "headers": { "H": REDACTED_PLACEHOLDER },
            }),
        )
        .await
        .unwrap();

        let stored = read_configs(&secrets).await;
        assert_eq!(stored["p2"]["env"], json!({ "A": "a" }));
        assert_eq!(stored["p2"]["headers"], json!({}));
    }

    #[tokio::test]
    async fn update_literal_value_replaces_and_omitted_key_deletes() {
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        s.create(json!({
            "id": "p3", "transport": "stdio", "command": "x",
            "env": { "KEEP": "old-keep", "GONE": "old-gone", "SET": "old-set" },
        }))
        .await
        .unwrap();

        s.update(
            "p3",
            json!({
                "transport": "stdio", "command": "x",
                "env": { "KEEP": REDACTED_PLACEHOLDER, "SET": "new-set" },
            }),
        )
        .await
        .unwrap();

        let stored = read_configs(&secrets).await;
        assert_eq!(
            stored["p3"]["env"],
            json!({ "KEEP": "old-keep", "SET": "new-set" })
        );

        // Omitting `env` entirely deletes every key.
        s.update("p3", json!({ "transport": "stdio", "command": "x" }))
            .await
            .unwrap();
        assert!(read_configs(&secrets).await["p3"].get("env").is_none());
    }

    #[tokio::test]
    async fn create_rejects_redacted_placeholder_value() {
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        for cfg in [
            json!({ "id": "c1", "transport": "stdio", "command": "x",
                    "env": { "K": REDACTED_PLACEHOLDER } }),
            json!({ "id": "c2", "transport": "http", "url": "http://x",
                    "headers": { "H": REDACTED_PLACEHOLDER } }),
        ] {
            let err = s.create(cfg).await.unwrap_err();
            assert!(matches!(err, Error::InvalidParams(_)), "{err}");
        }
        assert!(read_configs(&secrets).await.is_empty());
    }

    #[tokio::test]
    async fn delete_returns_not_found_for_unknown_id() {
        let secrets = mem_async();
        let h = McpHub::new();
        let err = svc(None, &secrets, &h).delete("missing").await.unwrap_err();
        assert!(matches!(err, Error::NotFound(_)));
    }

    #[tokio::test]
    async fn delete_removes_config_and_returns_success() {
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        s.create(json!({ "id": "d1", "transport": "stdio", "command": "x" }))
            .await
            .unwrap();
        let out = s.delete("d1").await.unwrap();
        assert_eq!(out["success"], json!(true));
        assert!(read_configs(&secrets).await.is_empty());
    }

    #[tokio::test]
    async fn toggle_enable_with_user_servers_off_returns_stopped_and_persists_flag() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(Some(&reg), &secrets, &h);
        s.create(json!({ "id": "t1", "transport": "stdio", "command": "x", "enabled": false }))
            .await
            .unwrap();
        // Gate off: even toggle(true) yields stopped status.
        reg.apply(&[("mcp.enableUserServers".to_string(), json!(false))])
            .unwrap();

        let out = s.toggle("t1", true).await.unwrap();
        assert_eq!(out["status"]["state"], json!("stopped"));
        // Persisted enabled flag flipped to true.
        assert_eq!(read_configs(&secrets).await["t1"]["enabled"], json!(true));
        // Enabled means the id should NOT be in disabledServers.
        assert!(!disabled_servers(&reg.snapshot().effective)
            .iter()
            .any(|d| d == "t1"));
    }

    #[tokio::test]
    async fn toggle_disable_emits_stopped_and_tracks_disabled_list() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(Some(&reg), &secrets, &h);
        s.create(json!({ "id": "t2", "transport": "stdio", "command": "x", "enabled": true }))
            .await
            .unwrap();

        let out = s.toggle("t2", false).await.unwrap();
        assert_eq!(out["status"]["state"], json!("stopped"));
        assert_eq!(read_configs(&secrets).await["t2"]["enabled"], json!(false));
        assert!(disabled_servers(&reg.snapshot().effective)
            .iter()
            .any(|d| d == "t2"));

        // Disabling again is idempotent — id appears only once.
        s.toggle("t2", false).await.unwrap();
        let list = disabled_servers(&reg.snapshot().effective);
        assert_eq!(list.iter().filter(|d| *d == "t2").count(), 1);
    }

    #[tokio::test]
    async fn toggle_enable_removes_id_from_disabled_list() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(Some(&reg), &secrets, &h);
        s.create(json!({ "id": "t3", "transport": "stdio", "command": "x" }))
            .await
            .unwrap();
        // Pre-populate the disabled list.
        set_disabled_servers(Some(&reg), &["t3".to_string(), "other".to_string()]).unwrap();
        reg.apply(&[("mcp.enableUserServers".to_string(), json!(false))])
            .unwrap();

        let _ = s.toggle("t3", true).await.unwrap();
        let list = disabled_servers(&reg.snapshot().effective);
        assert!(!list.iter().any(|d| d == "t3"));
        assert!(list.iter().any(|d| d == "other"));
    }

    // -- per-workspace disable layer (§5.22) --------------------------------

    /// Store with one workspace row inserted (the FK target a
    /// `workspace_mcp_disabled_server` row needs).
    async fn store_with_workspace() -> (TempDb, Store, String) {
        let (tmp, store) = open_store().await;
        let mut ws = intent_core::chief_workspace();
        let ws_id = format!("ws-{}", Uuid::new_v4());
        ws.id = intent_core::WorkspaceId(ws_id.clone());
        ws.title = "Test".to_string();
        store.insert_workspace(&ws).await.expect("insert workspace");
        (tmp, store, ws_id)
    }

    #[tokio::test]
    async fn toggle_workspace_persists_marker_without_touching_global() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let (_tmp, store, ws_id) = store_with_workspace().await;
        let s = svc_with_store(Some(&reg), &secrets, &h, &store);
        s.create(json!({ "id": "w1", "transport": "stdio", "command": "x", "enabled": true }))
            .await
            .unwrap();

        let out = s.toggle_workspace(&ws_id, "w1", false).await.unwrap();
        assert_eq!(out["workspaceDisabled"], json!(true));
        assert!(out["status"].is_object());
        // Global layers untouched: config stays enabled, global list empty.
        assert_eq!(read_configs(&secrets).await["w1"]["enabled"], json!(true));
        assert!(disabled_servers(&reg.snapshot().effective).is_empty());

        // Re-enable clears the marker.
        let out = s.toggle_workspace(&ws_id, "w1", true).await.unwrap();
        assert_eq!(out["workspaceDisabled"], json!(false));
        let ws = intent_core::WorkspaceId(ws_id.clone());
        assert!(store
            .workspace_mcp_disabled_servers(&ws)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn toggle_workspace_unknown_server_or_workspace_is_not_found() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let (_tmp, store, ws_id) = store_with_workspace().await;
        let s = svc_with_store(Some(&reg), &secrets, &h, &store);

        let err = s
            .toggle_workspace(&ws_id, "ghost", false)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)));

        s.create(json!({ "id": "w2", "transport": "stdio", "command": "x", "enabled": true }))
            .await
            .unwrap();
        let err = s
            .toggle_workspace("ws-ghost", "w2", false)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)));
    }

    #[tokio::test]
    async fn list_with_workspace_scope_carries_workspace_disabled_flag() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let (_tmp, store, ws_id) = store_with_workspace().await;
        let s = svc_with_store(Some(&reg), &secrets, &h, &store);
        s.create(json!({ "id": "a", "transport": "stdio", "command": "x", "enabled": true }))
            .await
            .unwrap();
        s.create(json!({ "id": "b", "transport": "stdio", "command": "x", "enabled": true }))
            .await
            .unwrap();
        s.toggle_workspace(&ws_id, "a", false).await.unwrap();

        // Workspace scope: every entry carries the flag.
        let r = s.list(Some(&ws_id)).await.unwrap();
        let arr = r["servers"].as_array().unwrap();
        assert_eq!(arr[0]["id"], json!("a"));
        assert_eq!(arr[0]["workspaceDisabled"], json!(true));
        assert_eq!(arr[1]["id"], json!("b"));
        assert_eq!(arr[1]["workspaceDisabled"], json!(false));

        // Global (unscoped) list: no flag at all.
        let r = s.list(None).await.unwrap();
        for server in r["servers"].as_array().unwrap() {
            assert!(server.get("workspaceDisabled").is_none());
        }

        // Unknown workspace id: lenient read, everything enabled.
        let r = s.list(Some("ws-ghost")).await.unwrap();
        for server in r["servers"].as_array().unwrap() {
            assert_eq!(server["workspaceDisabled"], json!(false));
        }
    }

    #[tokio::test]
    async fn agent_surface_honors_workspace_disable_global_wins() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let (_tmp, store, ws_id) = store_with_workspace().await;
        let s = svc_with_store(Some(&reg), &secrets, &h, &store);
        s.create(json!({ "id": "w3", "transport": "stdio", "command": "x", "enabled": true }))
            .await
            .unwrap();
        s.toggle_workspace(&ws_id, "w3", false).await.unwrap();

        // Workspace-scoped agent calls are rejected with the workspace flavor.
        let err = s.agent_list_tools(Some(&ws_id), "w3").await.unwrap_err();
        assert!(matches!(err, Error::InvalidParams(_)));
        assert!(format!("{err}").contains("disabled for this workspace"));
        let err = s
            .agent_call_tool(Some(&ws_id), "w3", "t", json!({}), None)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidParams(_)));

        // Other workspaces (or unscoped callers) are unaffected.
        assert!(s
            .agent_list_tools(None, "w3")
            .await
            .unwrap_err()
            .to_string()
            .contains("not running"));

        // agent_list_servers keeps the server listed with the flag.
        let r = s.agent_list_servers(Some(&ws_id)).await.unwrap();
        let arr = r["servers"].as_array().unwrap();
        assert_eq!(arr[0]["id"], json!("w3"));
        assert_eq!(arr[0]["workspaceDisabled"], json!(true));
        // Unscoped projection carries no flag.
        let r = s.agent_list_servers(None).await.unwrap();
        assert!(r["servers"][0].get("workspaceDisabled").is_none());

        // Global disable wins regardless of the workspace layer: clear the
        // workspace marker, disable globally, and the reject flips flavor.
        s.toggle_workspace(&ws_id, "w3", true).await.unwrap();
        set_disabled_servers(Some(&reg), &["w3".to_string()]).unwrap();
        let err = s.agent_list_tools(Some(&ws_id), "w3").await.unwrap_err();
        assert!(format!("{err}").contains("is disabled"));
        assert!(!format!("{err}").contains("for this workspace"));
    }

    #[tokio::test]
    async fn toggle_returns_not_found_for_unknown_id() {
        let secrets = mem_async();
        let h = McpHub::new();
        let err = svc(None, &secrets, &h)
            .toggle("ghost", true)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)));
    }

    #[tokio::test]
    async fn restart_returns_not_found_for_unknown_id() {
        let secrets = mem_async();
        let h = McpHub::new();
        let err = svc(None, &secrets, &h).restart("ghost").await.unwrap_err();
        assert!(matches!(err, Error::NotFound(_)));
    }

    #[tokio::test]
    async fn restart_returns_stopped_when_user_servers_gate_off() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(Some(&reg), &secrets, &h);
        s.create(json!({ "id": "r1", "transport": "stdio", "command": BOGUS_CMD }))
            .await
            .unwrap();
        reg.apply(&[("mcp.enableUserServers".to_string(), json!(false))])
            .unwrap();
        let out = s.restart("r1").await.unwrap();
        assert_eq!(out["status"]["state"], json!("stopped"));
    }

    #[tokio::test]
    async fn get_status_returns_not_found_for_unknown_id() {
        let secrets = mem_async();
        let h = McpHub::new();
        let err = svc(None, &secrets, &h)
            .get_status("ghost")
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)));
    }

    #[tokio::test]
    async fn get_status_returns_stopped_for_known_but_inactive_server() {
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        s.create(json!({ "id": "g1", "transport": "stdio", "command": "x" }))
            .await
            .unwrap();
        let out = s.get_status("g1").await.unwrap();
        assert_eq!(out["status"], status_stopped("g1"));
    }

    #[tokio::test]
    async fn start_enabled_no_op_when_gate_off() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        // Even a config that would normally be started is skipped.
        let mut m = Map::new();
        m.insert(
            "x".into(),
            json!({"id":"x","command":BOGUS_CMD,"enabled":true}),
        );
        write_configs(&secrets, &m).await.unwrap();
        reg.apply(&[("mcp.enableUserServers".to_string(), json!(false))])
            .unwrap();

        svc(Some(&reg), &secrets, &h).start_enabled().await;
        // Nothing was started.
        assert_eq!(h.status("x"), status_stopped("x"));
    }

    #[tokio::test]
    async fn start_enabled_skips_disabled_ids_and_disabled_configs() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let mut m = Map::new();
        // (1) enabled=true but id in disabledServers → skipped
        m.insert(
            "blocked".into(),
            json!({"id":"blocked","command":BOGUS_CMD,"enabled":true}),
        );
        // (2) enabled=false → skipped
        m.insert(
            "off".into(),
            json!({"id":"off","command":BOGUS_CMD,"enabled":false}),
        );
        write_configs(&secrets, &m).await.unwrap();
        set_disabled_servers(Some(&reg), &["blocked".to_string()]).unwrap();

        svc(Some(&reg), &secrets, &h).start_enabled().await;

        // Neither id was started (no error status from a failed spawn either).
        assert_eq!(h.status("blocked"), status_stopped("blocked"));
        assert_eq!(h.status("off"), status_stopped("off"));
    }

    // The boot sweep runs in the background, so it re-reads eligibility from the
    // live settings/configs around every start instead of trusting its opening
    // snapshot. These cover each way a concurrent `mcp.servers.*` mutation makes
    // an id ineligible (monorepo#1581).
    #[tokio::test]
    async fn eligible_config_returns_live_definition_when_startable() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let cfg = json!({"id":"go","command":BOGUS_CMD,"enabled":true});
        let mut m = Map::new();
        m.insert("go".into(), cfg.clone());
        write_configs(&secrets, &m).await.unwrap();

        assert_eq!(
            svc(Some(&reg), &secrets, &h).eligible_config("go").await,
            Some(cfg)
        );
    }

    #[tokio::test]
    async fn eligible_config_rejects_deleted_disabled_and_gated_off_ids() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let mut m = Map::new();
        m.insert(
            "go".into(),
            json!({"id":"go","command":BOGUS_CMD,"enabled":true}),
        );
        m.insert(
            "off".into(),
            json!({"id":"off","command":BOGUS_CMD,"enabled":false}),
        );
        write_configs(&secrets, &m).await.unwrap();

        // Deleted definition (the `delete` RPC removed it mid-sweep).
        assert_eq!(
            svc(Some(&reg), &secrets, &h).eligible_config("gone").await,
            None
        );
        // `toggle(false)` cleared the config's `enabled` flag.
        assert_eq!(
            svc(Some(&reg), &secrets, &h).eligible_config("off").await,
            None
        );
        // `toggle(false)` also adds the id to `mcp.disabledServers`.
        set_disabled_servers(Some(&reg), &["go".to_string()]).unwrap();
        assert_eq!(
            svc(Some(&reg), &secrets, &h).eligible_config("go").await,
            None
        );
        // The global gate flipping off makes every id ineligible.
        set_disabled_servers(Some(&reg), &[]).unwrap();
        reg.apply(&[("mcp.enableUserServers".to_string(), json!(false))])
            .unwrap();
        assert_eq!(
            svc(Some(&reg), &secrets, &h).eligible_config("go").await,
            None
        );
    }

    #[tokio::test]
    async fn start_enabled_skips_ids_deleted_after_the_snapshot() {
        // The sweep snapshots ids first, then re-checks each one: an id removed
        // between the snapshot and its turn must never be started.
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let mut m = Map::new();
        m.insert(
            "doomed".into(),
            json!({"id":"doomed","command":BOGUS_CMD,"enabled":true}),
        );
        write_configs(&secrets, &m).await.unwrap();
        // Stand in for the concurrent `delete`: the definition is gone by the
        // time the per-id re-check runs.
        write_configs(&secrets, &Map::new()).await.unwrap();

        svc(Some(&reg), &secrets, &h).start_enabled().await;
        assert_eq!(h.status("doomed"), status_stopped("doomed"));
    }

    #[tokio::test]
    async fn start_enabled_attempts_to_start_eligible_configs() {
        // Eligible config has enabled=true and is NOT in disabledServers; the gate
        // is on by default. A bogus command makes spawn fail fast (error status),
        // which is the best-effort branch we want to cover.
        let secrets = mem_async();
        let h = McpHub::new();
        let mut m = Map::new();
        m.insert(
            "go".into(),
            json!({"id":"go","command":BOGUS_CMD,"enabled":true,"transport":"stdio"}),
        );
        write_configs(&secrets, &m).await.unwrap();

        svc(None, &secrets, &h).start_enabled().await;
        assert_eq!(h.status("go")["state"], "error");
        assert!(h.status("go")["lastError"]
            .as_str()
            .unwrap()
            .contains(BOGUS_CMD));
    }

    // -- agent surface (ws.mcp.*) -------------------------------------------

    #[tokio::test]
    async fn agent_list_servers_projects_allowlist_never_secrets() {
        let secrets = mem_async();
        let h = McpHub::new();
        let mut m = Map::new();
        m.insert(
            "b".into(),
            json!({"id":"b","name":"Beta","transport":"http","url":"http://x",
                   "enabled":true,"headers":{"Authorization":"Bearer hidden"}}),
        );
        m.insert(
            "a".into(),
            json!({"id":"a","command":"secret-cmd","args":["--token","hush"],
                   "enabled":false,"env":{"KEY":"VAL"}}),
        );
        write_configs(&secrets, &m).await.unwrap();

        let r = svc(None, &secrets, &h)
            .agent_list_servers(None)
            .await
            .unwrap();
        let arr = r["servers"].as_array().unwrap();
        assert_eq!(arr.len(), 2);
        // Sorted by id; only allowlisted keys appear.
        assert_eq!(arr[0]["id"], json!("a"));
        assert_eq!(arr[1]["id"], json!("b"));
        assert_eq!(arr[0]["name"], json!("a")); // name falls back to id
        assert_eq!(arr[1]["name"], json!("Beta"));
        assert_eq!(arr[0]["transport"], json!("stdio"));
        assert_eq!(arr[1]["transport"], json!("http"));
        assert_eq!(arr[0]["enabled"], json!(false));
        assert_eq!(arr[1]["enabled"], json!(true));
        assert_eq!(arr[0]["state"], json!("stopped"));
        for server in arr {
            let keys: Vec<&str> = server
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            for key in keys {
                assert!(
                    ["id", "name", "transport", "enabled", "state", "toolCount"].contains(&key),
                    "unexpected key leaked: {key}"
                );
            }
        }
    }

    /// Remote parity S4: a remote agent's provider is offered the servers a
    /// local agent's spawn merges, less those disabled for its workspace;
    /// names and ids only, sorted by name.
    #[tokio::test]
    async fn remote_proxies_are_a_local_agents_servers_less_the_workspace_disabled() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let (_tmp, store, ws_id) = store_with_workspace().await;
        reg.apply(&[("mcp.disabledServers".to_string(), json!(["g"]))])
            .unwrap();
        let s = svc_with_store(Some(&reg), &secrets, &h, &store);
        for config in [
            json!({ "id": "a", "name": "Zed", "transport": "stdio", "command": "x", "enabled": true }),
            json!({ "id": "b", "name": "Off", "transport": "stdio", "command": "x", "enabled": false }),
            json!({ "id": "g", "name": "Global", "transport": "stdio", "command": "x", "enabled": true }),
            json!({ "id": "w", "name": "Here", "transport": "stdio", "command": "x", "enabled": true }),
            json!({ "id": "r", "name": "workspace-mcp", "transport": "stdio", "command": "x", "enabled": true }),
            json!({ "id": "h", "name": "Alpha", "transport": "http", "url": "http://127.0.0.1:9/mcp", "enabled": true }),
            json!({ "id": "s", "name": "Streamed", "transport": "sse", "url": "http://127.0.0.1:9/sse", "enabled": true }),
        ] {
            s.create(config).await.unwrap();
        }
        s.toggle_workspace(&ws_id, "w", false).await.unwrap();
        let proxies = s.remote_proxies(&ws_id).await.unwrap();
        let pairs: Vec<(&str, &str)> = proxies
            .iter()
            .map(|p| (p.name.as_str(), p.server_id.as_str()))
            .collect();
        assert_eq!(pairs, [("Alpha", "h"), ("Zed", "a")]);
        // Another workspace still gets the workspace-disabled one.
        let elsewhere = s.remote_proxies("ws-other").await.unwrap();
        assert!(elsewhere.iter().any(|p| p.server_id == "w"));
        reg.apply(&[("mcp.enableUserServers".to_string(), json!(false))])
            .unwrap();
        assert!(s.remote_proxies(&ws_id).await.unwrap().is_empty());
    }

    /// A self-hosted orchestrator refuses stdio MCP servers by default and
    /// accepts them only when head execution is explicitly opted in; cloud
    /// tenants refuse stdio regardless of the opt-in.
    #[tokio::test]
    async fn orchestrator_stdio_servers_follow_head_execution_policy() {
        use intent_core::WorkspaceApi as _;

        let (_tmp, store) = open_store().await;
        let default_orch = crate::Services::new(store.clone())
            .with_secret_store(Arc::new(InMemorySecretStore::default()))
            .with_orchestrator_mode(true);
        assert!(default_orch.mcp_hub().stdio_refused());
        let err = intent_core::with_caller(
            intent_core::Caller::Daemon,
            default_orch.mcp_servers_create(json!({
                "id": "local", "transport": "stdio", "command": BOGUS_CMD, "enabled": false,
            })),
        )
        .await
        .expect_err("default orchestrator must refuse stdio MCP servers");
        assert!(matches!(err, Error::InvalidParams(_)), "{err:?}");

        let opt_in_orch = crate::Services::new(store.clone())
            .with_secret_store(Arc::new(InMemorySecretStore::default()))
            .with_orchestrator_mode(true)
            .with_orchestrator_allow_head_execution(true);
        assert!(!opt_in_orch.mcp_hub().stdio_refused());
        intent_core::with_caller(
            intent_core::Caller::Daemon,
            opt_in_orch.mcp_servers_create(json!({
                "id": "local", "transport": "stdio", "command": BOGUS_CMD, "enabled": false,
            })),
        )
        .await
        .expect("opt-in single-host orchestrator accepts stdio MCP servers");

        let cloud_orch = crate::Services::new(store)
            .with_secret_store(Arc::new(InMemorySecretStore::default()))
            .with_orchestrator_mode(true)
            .with_orchestrator_allow_head_execution(true)
            .with_tenant_kind(intent_core::TenantKind::Cloud);
        assert!(cloud_orch.mcp_hub().stdio_refused());
        let cloud_err = intent_core::with_caller(
            intent_core::Caller::Daemon,
            cloud_orch.mcp_servers_create(json!({
                "id": "local", "transport": "stdio", "command": BOGUS_CMD, "enabled": false,
            })),
        )
        .await
        .expect_err("cloud tenant must refuse stdio MCP servers even with opt-in");
        assert!(
            matches!(cloud_err, Error::InvalidParams(_)),
            "{cloud_err:?}"
        );
    }

    /// A hub that refuses stdio is offered no stdio server, even one stored
    /// before the refusal, and refuses a new stdio definition.
    #[tokio::test]
    async fn a_hub_that_refuses_stdio_offers_remote_agents_no_stdio_server() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        h.refuse_stdio();
        let (_tmp, store, ws_id) = store_with_workspace().await;
        let mut stored = Map::new();
        stored.insert(
            "a".into(),
            json!({ "id": "a", "name": "Local", "transport": "stdio", "command": "x", "enabled": true }),
        );
        stored.insert(
            "h".into(),
            json!({ "id": "h", "name": "Alpha", "transport": "http", "url": "http://127.0.0.1:9/mcp", "enabled": true }),
        );
        write_configs(&secrets, &stored).await.unwrap();
        let s = svc_with_store(Some(&reg), &secrets, &h, &store);
        let proxies = s.remote_proxies(&ws_id).await.unwrap();
        let ids: Vec<&str> = proxies.iter().map(|p| p.server_id.as_str()).collect();
        assert_eq!(ids, ["h"]);
        let error = s
            .create(json!({ "id": "b", "transport": "stdio", "command": "x", "enabled": true }))
            .await
            .unwrap_err();
        assert!(error.to_string().contains(STDIO_REFUSED), "{error}");
    }

    /// A provider's proxied request is not gated by `agentFeatures.mcpTools`
    /// (the `ws.mcp` toggle; a local provider gets its servers regardless),
    /// but keeps every server gate, read per call, and names a server the
    /// hub is not running.
    #[tokio::test]
    async fn proxied_requests_keep_the_server_gates_but_not_the_ws_mcp_toggle() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let (_tmp, store, ws_id) = store_with_workspace().await;
        reg.apply(&[("agentFeatures.mcpTools".to_string(), json!(false))])
            .unwrap();
        let s = svc_with_store(Some(&reg), &secrets, &h, &store);
        for config in [
            json!({ "id": "a", "name": "Alpha", "transport": "stdio", "command": "x", "enabled": true }),
            json!({ "id": "b", "transport": "stdio", "command": "x", "enabled": false }),
            json!({ "id": "w", "transport": "stdio", "command": "x", "enabled": true }),
        ] {
            s.create(config).await.unwrap();
        }
        s.toggle_workspace(&ws_id, "w", false).await.unwrap();
        let error = s
            .proxy_list_tools(&ws_id, "a")
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("mcp-proxy-unavailable: MCP server Alpha is not running on the backend. Start it in Settings → MCP servers."),
            "{error}"
        );
        let error = s
            .proxy_call_tool(&ws_id, "b", "t", json!({}))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("mcp server b is disabled"), "{error}");
        let error = s
            .proxy_list_tools(&ws_id, "w")
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("disabled for this workspace"), "{error}");
        assert!(matches!(
            s.proxy_list_tools(&ws_id, "nope").await.unwrap_err(),
            Error::NotFound(_)
        ));
        reg.apply(&[("mcp.enableUserServers".to_string(), json!(false))])
            .unwrap();
        let error = s
            .proxy_list_tools(&ws_id, "a")
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("mcp.enableUserServers"), "{error}");
    }

    #[tokio::test]
    async fn agent_surface_rejected_when_mcp_tools_toggle_off() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        reg.apply(&[("agentFeatures.mcpTools".to_string(), json!(false))])
            .unwrap();
        let s = svc(Some(&reg), &secrets, &h);

        for err in [
            s.agent_list_servers(None).await.unwrap_err(),
            s.agent_list_tools(None, "any").await.unwrap_err(),
            s.agent_call_tool(None, "any", "t", json!({}), None)
                .await
                .unwrap_err(),
        ] {
            assert!(matches!(err, Error::InvalidParams(_)));
            assert!(format!("{err}").contains("agentFeatures.mcpTools"));
        }
    }

    #[tokio::test]
    async fn agent_surface_rejected_when_user_servers_gate_off() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        reg.apply(&[("mcp.enableUserServers".to_string(), json!(false))])
            .unwrap();
        let s = svc(Some(&reg), &secrets, &h);

        for err in [
            s.agent_list_servers(None).await.unwrap_err(),
            s.agent_list_tools(None, "any").await.unwrap_err(),
            s.agent_call_tool(None, "any", "t", json!({}), None)
                .await
                .unwrap_err(),
        ] {
            assert!(matches!(err, Error::InvalidParams(_)));
            assert!(format!("{err}").contains("mcp.enableUserServers"));
        }
    }

    #[tokio::test]
    async fn agent_list_tools_unknown_server_is_not_found() {
        let secrets = mem_async();
        let h = McpHub::new();
        let err = svc(None, &secrets, &h)
            .agent_list_tools(None, "ghost")
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)));
    }

    #[tokio::test]
    async fn agent_forwarding_rejects_disabled_servers() {
        let (reg, _cfg) = temp_registry();
        let secrets = mem_async();
        let h = McpHub::new();
        let mut m = Map::new();
        // enabled:false in the config.
        m.insert(
            "off".into(),
            json!({"id":"off","command":"x","enabled":false}),
        );
        // enabled:true but listed in mcp.disabledServers.
        m.insert(
            "blocked".into(),
            json!({"id":"blocked","command":"x","enabled":true}),
        );
        write_configs(&secrets, &m).await.unwrap();
        set_disabled_servers(Some(&reg), &["blocked".to_string()]).unwrap();
        let s = svc(Some(&reg), &secrets, &h);

        for id in ["off", "blocked"] {
            let err = s.agent_list_tools(None, id).await.unwrap_err();
            assert!(matches!(err, Error::InvalidParams(_)), "{id}");
            assert!(format!("{err}").contains("disabled"), "{id}");
            let err = s
                .agent_call_tool(None, id, "t", json!({}), None)
                .await
                .unwrap_err();
            assert!(matches!(err, Error::InvalidParams(_)), "{id}");
        }
    }

    // -- remote (http/sse) probing ------------------------------------------

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Minimal one-shot HTTP stub: accepts connections and answers every
    /// request on each connection with `response` (raw bytes). Returns the
    /// bound URL. Lives until the returned guard is dropped.
    async fn http_stub(response: &'static str) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 65536];
                    loop {
                        // Read one request's worth of bytes (best-effort framing:
                        // the tiny probe requests always arrive in one read).
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(_) => {}
                        }
                        if sock.write_all(response.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (format!("http://{addr}"), handle)
    }

    /// A well-formed streamable-HTTP MCP response body answering whatever id
    /// the request carried is impossible in a canned stub, so the stub answers
    /// id 1 (initialize) and relies on tools/list being best-effort.
    fn ok_json_response(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{}",
            body.len(),
            body
        )
    }

    fn remote_cfg(id: &str, transport: &str, url: &str) -> Value {
        json!({
            "id": id,
            "name": id,
            "transport": transport,
            "url": url,
            "enabled": true,
        })
    }

    #[tokio::test]
    async fn http_probe_success_maps_to_running() {
        let body = r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2024-11-05","capabilities":{},"serverInfo":{"name":"stub","version":"0"}}}"#;
        let resp = ok_json_response(body);
        let leaked: &'static str = Box::leak(resp.into_boxed_str());
        let (url, _guard) = http_stub(leaked).await;

        let h = McpHub::new();
        let status = h.start(remote_cfg("r-ok", "http", &url), true).await;
        assert_eq!(status["state"], json!("running"));
        assert!(status["pid"].is_null(), "remote servers have no pid");
        assert!(status["startedAt"].is_number());
    }

    #[tokio::test]
    async fn http_probe_401_maps_to_auth_required() {
        let (url, _guard) =
            http_stub("HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\n\r\n").await;
        let h = McpHub::new();
        let status = h.start(remote_cfg("r-auth", "http", &url), true).await;
        assert_eq!(status["state"], json!("auth_required"));
        let err = status["lastError"].as_str().unwrap();
        assert!(err.contains("authentication failed"), "got: {err}");
        assert!(err.contains("401"), "got: {err}");
        assert!(err.contains("configured credentials"), "got: {err}");
    }

    #[tokio::test]
    async fn http_probe_500_maps_to_server_error() {
        let (url, _guard) =
            http_stub("HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\n\r\n").await;
        let h = McpHub::new();
        let status = h.start(remote_cfg("r-500", "http", &url), true).await;
        assert_eq!(status["state"], json!("error"));
        assert!(status["lastError"]
            .as_str()
            .unwrap()
            .contains("server error (HTTP 500)"));
    }

    #[tokio::test]
    async fn http_probe_closed_port_maps_to_unreachable() {
        // Bind + drop to get a port that is closed at probe time.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);

        let h = McpHub::new();
        let status = h.start(remote_cfg("r-dead", "http", &url), true).await;
        assert_eq!(status["state"], json!("error"));
        assert!(status["lastError"]
            .as_str()
            .unwrap()
            .contains("unreachable from daemon host"));
    }

    #[tokio::test]
    async fn sse_probe_2xx_maps_to_running_without_tool_count() {
        let (url, _guard) = http_stub(
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: 0\r\n\r\n",
        )
        .await;
        let h = McpHub::new();
        let status = h.start(remote_cfg("r-sse", "sse", &url), true).await;
        assert_eq!(status["state"], json!("running"));
        assert!(status["toolCount"].is_null());
    }

    #[tokio::test]
    async fn remote_config_without_url_maps_to_error() {
        let h = McpHub::new();
        let status = h
            .start(json!({ "id": "r-nourl", "transport": "http" }), true)
            .await;
        assert_eq!(status["state"], json!("error"));
        assert!(status["lastError"]
            .as_str()
            .unwrap()
            .contains("requires a url"));
    }

    #[tokio::test]
    async fn health_tick_reprobe_emits_event_on_remote_transition() {
        // Start against a live stub (running), kill the stub, then a sweep
        // must flip the status to error and publish the transition.
        let body = r#"{"jsonrpc":"2.0","id":1,"result":{}}"#;
        let resp = ok_json_response(body);
        let leaked: &'static str = Box::leak(resp.into_boxed_str());
        let (url, guard) = http_stub(leaked).await;

        let (_tmp, store) = open_store().await;
        let bus = EventBus::new(store);
        let mut sub = bus.subscribe(SubscriptionFilter::default());
        let h = McpHub::new();
        h.set_event_bus(bus);

        let status = h.start(remote_cfg("r-flip", "http", &url), true).await;
        assert_eq!(status["state"], json!("running"));
        // Drain the `running` event.
        let _ = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("running event")
        .expect("subscription open");

        guard.abort(); // stub gone → next probe fails
        let _ = guard.await; // listener provably dropped before the re-probe
        h.health_tick().await;
        assert_eq!(h.status("r-flip")["state"], json!("error"));
        let batch = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("error event delivered")
        .expect("subscription open");
        let data = serde_json::to_value(&batch[0].data).unwrap();
        assert_eq!(data["serverId"], json!("r-flip"));
        assert_eq!(data["status"]["state"], json!("error"));
    }

    #[tokio::test]
    async fn health_tick_reprobe_no_event_when_state_unchanged() {
        let body = r#"{"jsonrpc":"2.0","id":1,"result":{}}"#;
        let resp = ok_json_response(body);
        let leaked: &'static str = Box::leak(resp.into_boxed_str());
        let (url, _guard) = http_stub(leaked).await;

        let (_tmp, store) = open_store().await;
        let bus = EventBus::new(store);
        let mut sub = bus.subscribe(SubscriptionFilter::default());
        let h = McpHub::new();
        h.set_event_bus(bus);

        let started = h.start(remote_cfg("r-same", "http", &url), true).await;
        assert_eq!(started["state"], json!("running"));
        let _ = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            sub.recv(),
        )
        .await
        .expect("running event")
        .expect("subscription open");
        let started_at = started["startedAt"].clone();

        h.health_tick().await;
        // Still running, startedAt preserved, and no second event.
        let now = h.status("r-same");
        assert_eq!(now["state"], json!("running"));
        assert_eq!(now["startedAt"], started_at);
        assert!(
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_millis(300)),
                sub.recv()
            )
            .await
            .is_err(),
            "no event on an unchanged state"
        );
    }

    #[tokio::test]
    async fn hub_stop_removes_remote_entry() {
        let (url, _guard) =
            http_stub("HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\n\r\n").await;
        let h = McpHub::new();
        let _ = h.start(remote_cfg("r-stop", "http", &url), true).await;
        assert_eq!(h.status("r-stop")["state"], json!("auth_required"));
        assert!(h.stop("r-stop").await, "tracked entry is stopped");
        assert_eq!(h.status("r-stop"), status_stopped("r-stop"));
    }

    #[tokio::test]
    async fn http_probe_non_jsonrpc_body_maps_to_error() {
        // A JSON endpoint that is not an MCP server (no jsonrpc/id/result
        // envelope) must NOT be reported as running.
        let resp = ok_json_response(r#"{"hello":"world"}"#);
        let leaked: &'static str = Box::leak(resp.into_boxed_str());
        let (url, _guard) = http_stub(leaked).await;

        let h = McpHub::new();
        let status = h.start(remote_cfg("r-notmcp", "http", &url), true).await;
        assert_eq!(status["state"], json!("error"));
        assert!(status["lastError"]
            .as_str()
            .unwrap()
            .contains("not a JSON-RPC 2.0 response"));
    }

    #[tokio::test]
    async fn update_reprobes_error_state_remote() {
        // A remote stuck in `error` (dead URL) must re-probe the NEW config on
        // update, not stay pinned to the old one until the next health tick.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let body = r#"{"jsonrpc":"2.0","id":1,"result":{}}"#;
        let resp = ok_json_response(body);
        let leaked: &'static str = Box::leak(resp.into_boxed_str());
        let (live_url, _guard) = http_stub(leaked).await;

        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        s.create(json!({
            "id": "r-upd", "transport": "http", "url": dead_url, "enabled": true,
        }))
        .await
        .unwrap();
        let out = s.toggle("r-upd", true).await.unwrap();
        assert_eq!(out["status"]["state"], json!("error"));

        s.update(
            "r-upd",
            json!({ "transport": "http", "url": live_url, "enabled": true }),
        )
        .await
        .unwrap();
        assert_eq!(h.status("r-upd")["state"], json!("running"));
    }

    // Verify forwarding, not just the saved definition or lifecycle status.
    async fn assert_endpoint(s: &McpServersService<'_>, id: &str, endpoint: &str) {
        let tools = s.agent_list_tools(None, id).await.unwrap();
        assert_eq!(tools["tools"][0]["name"], "t1");
        let result = s
            .agent_call_tool(None, id, "t1", json!({}), None)
            .await
            .unwrap();
        assert_eq!(result["content"][0]["text"], endpoint);
    }

    #[tokio::test]
    async fn url_save_switches_live_tool_endpoint() {
        let (a, guard_a) = http_tool_stub_named(None, None, "endpoint-a").await;
        let (b, guard_b) = http_tool_stub_named(None, None, "endpoint-b").await;
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        s.create(remote_cfg("edit", "http", &a)).await.unwrap();
        s.toggle("edit", true).await.unwrap();
        assert_endpoint(&s, "edit", "endpoint-a").await;
        s.update("edit", remote_cfg("edit", "http", &b))
            .await
            .unwrap();
        assert_endpoint(&s, "edit", "endpoint-b").await;
        guard_a.abort();
        guard_b.abort();
    }

    #[intent_test_macros::daemon_test]
    async fn url_save_reconnects_enabled_stopped_server() {
        use intent_core::WorkspaceApi;
        let (a, guard_a) = http_tool_stub_named(None, None, "endpoint-a").await;
        let (b, guard_b) = http_tool_stub_named(None, None, "endpoint-b").await;
        let dir = crate::test_support::test_tempdir("mcp-stopped-url-save-");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let services = crate::Services::new_with_file_secrets(
            store,
            intent_core::FileSecretStore::with_path(dir.path().join("secrets.json")),
        );
        // The settings client's create path persists enabled=true without
        // toggling it. Editing that saved server must apply its new endpoint.
        services
            .mcp_servers_create(remote_cfg("edit", "http", &a))
            .await
            .unwrap();
        assert_eq!(
            services
                .mcp_servers_get_status("edit".into())
                .await
                .unwrap()["status"]["state"],
            "stopped"
        );
        let saved = services
            .mcp_servers_update("edit".into(), remote_cfg("edit", "http", &b))
            .await
            .unwrap();
        assert_eq!(saved["server"]["url"], b);
        assert_endpoint(&services.mcp_servers_service(), "edit", "endpoint-b").await;
        services.shutdown_store_writers().await;
        services.mcp_hub.stop("edit").await;
        services.store.close().await;
        guard_a.abort();
        guard_b.abort();
    }

    #[tokio::test]
    async fn url_save_reports_unreachable_endpoint_and_recovers() {
        let (a, guard_a) = http_tool_stub_named(None, None, "endpoint-a").await;
        let (b, guard_b) = http_tool_stub_named(None, None, "endpoint-b").await;
        let unavailable = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead = format!("http://{}", unavailable.local_addr().unwrap());
        drop(unavailable);
        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        s.create(remote_cfg("edit", "http", &a)).await.unwrap();
        s.toggle("edit", true).await.unwrap();
        assert_endpoint(&s, "edit", "endpoint-a").await;
        s.update("edit", remote_cfg("edit", "http", &dead))
            .await
            .unwrap();
        assert_eq!(h.status("edit")["state"], "error");
        assert!(s
            .agent_call_tool(None, "edit", "t1", json!({}), None)
            .await
            .is_err());
        s.update("edit", remote_cfg("edit", "http", &b))
            .await
            .unwrap();
        assert_endpoint(&s, "edit", "endpoint-b").await;
        guard_a.abort();
        guard_b.abort();
    }

    #[tokio::test]
    async fn url_save_preserves_disable_gates() {
        for (gate, running) in [
            ("server", false),
            ("master", false),
            ("disabled-list", false),
            ("server", true),
            ("master", true),
            ("disabled-list", true),
        ] {
            let (url, guard) = http_tool_stub_named(None, None, "endpoint-b").await;
            let (reg, _cfg) = temp_registry();
            let secrets = mem_async();
            let h = McpHub::new();
            let s = svc(Some(&reg), &secrets, &h);
            let mut config = remote_cfg("edit", "http", &url);
            s.create(config.clone()).await.unwrap();
            if running {
                s.toggle("edit", true).await.unwrap();
                assert_endpoint(&s, "edit", "endpoint-b").await;
            }
            if gate == "server" {
                config["enabled"] = json!(false);
            }
            if gate == "master" {
                reg.apply(&[("mcp.enableUserServers".into(), json!(false))])
                    .unwrap();
            }
            if gate == "disabled-list" {
                set_disabled_servers(Some(&reg), &["edit".into()]).unwrap();
            }
            config["url"] = json!(format!("{url}/saved"));
            let saved = s.update("edit", config.clone()).await.unwrap();
            assert_eq!(saved["server"]["enabled"], config["enabled"], "{gate}");
            assert_eq!(h.status("edit")["state"], "stopped", "{gate}");
            assert!(
                s.agent_call_tool(None, "edit", "t1", json!({}), None)
                    .await
                    .is_err(),
                "{gate}"
            );
            guard.abort();
        }
    }

    #[intent_test_macros::daemon_test]
    async fn url_save_concurrent_requests_keep_saved_and_live_endpoints_aligned() {
        use intent_core::WorkspaceApi;
        let (a, guard_a) = http_tool_stub_named(None, None, "endpoint-a").await;
        let (b, guard_b) = http_tool_stub_named(None, None, "endpoint-b").await;
        let dir = crate::test_support::test_tempdir("mcp-url-save-");
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let services = crate::Services::new_with_file_secrets(
            store,
            intent_core::FileSecretStore::with_path(dir.path().join("secrets.json")),
        );
        services
            .mcp_servers_create(remote_cfg("edit", "http", &a))
            .await
            .unwrap();
        services
            .mcp_servers_toggle("edit".into(), true, None)
            .await
            .unwrap();
        let (first, second) = tokio::join!(
            services.mcp_servers_update("edit".into(), remote_cfg("edit", "http", &b)),
            services.mcp_servers_update("edit".into(), remote_cfg("edit", "http", &a)),
        );
        first.unwrap();
        second.unwrap();
        let saved = services.mcp_servers_list(None).await.unwrap();
        let expected = if saved["servers"][0]["url"] == a {
            "endpoint-a"
        } else {
            "endpoint-b"
        };
        assert_endpoint(&services.mcp_servers_service(), "edit", expected).await;
        services.shutdown_store_writers().await;
        services.mcp_hub.stop("edit").await;
        services.store.close().await;
        guard_a.abort();
        guard_b.abort();
    }

    #[tokio::test]
    async fn update_restart_receives_merged_secrets_not_placeholder() {
        // The hub restart on update must get the merged (real-secret) config:
        // a redacted echo of `headers` would otherwise probe with `********`.
        let body = r#"{"jsonrpc":"2.0","id":1,"result":{}}"#;
        let resp = ok_json_response(body);
        let leaked: &'static str = Box::leak(resp.into_boxed_str());
        let (url, _guard) = http_stub(leaked).await;

        let secrets = mem_async();
        let h = McpHub::new();
        let s = svc(None, &secrets, &h);
        s.create(json!({
            "id": "r-merge", "transport": "http", "url": url, "enabled": true,
            "headers": { "Authorization": "Bearer real" },
        }))
        .await
        .unwrap();
        let out = s.toggle("r-merge", true).await.unwrap();
        assert_eq!(out["status"]["state"], json!("running"));

        s.update(
            "r-merge",
            json!({
                "transport": "http", "url": url, "enabled": true,
                "headers": { "Authorization": REDACTED_PLACEHOLDER },
            }),
        )
        .await
        .unwrap();

        let tracked = h
            .inner
            .servers
            .lock()
            .unwrap()
            .get("r-merge")
            .map(|rs| rs.config.clone())
            .expect("server stays tracked after update");
        assert_eq!(
            tracked["headers"]["Authorization"],
            json!("Bearer real"),
            "hub restart must receive the merged config"
        );
    }

    // -- mcp.testConnection (§5.22.2) ----------------------------------------

    #[test]
    fn same_origin_matches_scheme_host_port() {
        assert!(same_origin(
            "https://mcp.example.com/mcp",
            "https://mcp.example.com/other/path?q=1"
        ));
        assert!(same_origin(
            "https://mcp.example.com:443/mcp",
            "https://mcp.example.com/mcp"
        ));
        assert!(!same_origin(
            "https://mcp.example.com/mcp",
            "https://evil.example.com/mcp"
        ));
        assert!(!same_origin(
            "https://mcp.example.com/mcp",
            "http://mcp.example.com/mcp"
        ));
        assert!(!same_origin(
            "https://mcp.example.com/mcp",
            "https://mcp.example.com:8443/mcp"
        ));
        assert!(!same_origin("not a url", "https://mcp.example.com/mcp"));
    }

    #[test]
    fn connection_status_2xx_and_reachable_4xx_map_to_connected() {
        for code in [200u16, 202, 404, 405, 422] {
            let v = connection_status_value(code);
            assert_eq!(v["status"], json!("connected"), "HTTP {code}");
            assert_eq!(v["statusCode"], json!(code));
            assert!(v.get("errorMessage").is_none(), "HTTP {code}");
        }
    }

    #[test]
    fn connection_status_401_403_map_to_auth_required() {
        for code in [401u16, 403] {
            let v = connection_status_value(code);
            assert_eq!(v["status"], json!("auth_required"), "HTTP {code}");
            assert_eq!(v["statusCode"], json!(code));
            let msg = v["errorMessage"].as_str().unwrap();
            assert!(msg.contains(&code.to_string()), "got: {msg}");
        }
    }

    #[test]
    fn connection_status_5xx_maps_to_error() {
        let v = connection_status_value(503);
        assert_eq!(v["status"], json!("error"));
        assert_eq!(v["statusCode"], json!(503));
        assert!(v["errorMessage"]
            .as_str()
            .unwrap()
            .contains("server error (HTTP 503)"));
    }

    #[tokio::test]
    async fn test_connection_success_reports_connected() {
        let body = r#"{"jsonrpc":"2.0","id":1,"result":{}}"#;
        let resp = ok_json_response(body);
        let leaked: &'static str = Box::leak(resp.into_boxed_str());
        let (url, _guard) = http_stub(leaked).await;

        let v = test_connection(&url, &[]).await;
        assert_eq!(v["status"], json!("connected"));
        assert_eq!(v["statusCode"], json!(200));
    }

    #[tokio::test]
    async fn test_connection_401_reports_auth_required() {
        let (url, _guard) =
            http_stub("HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\n\r\n").await;
        let v = test_connection(&url, &[]).await;
        assert_eq!(v["status"], json!("auth_required"));
        assert_eq!(v["statusCode"], json!(401));
    }

    #[tokio::test]
    async fn test_connection_unreachable_reports_error_without_status_code() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);

        let v = test_connection(&url, &[]).await;
        assert_eq!(v["status"], json!("error"));
        assert!(v.get("statusCode").is_none());
        assert!(v["errorMessage"]
            .as_str()
            .unwrap()
            .contains("unreachable from daemon host"));
    }

    #[tokio::test]
    async fn test_connection_timeout_reports_error() {
        // A listener that accepts but never answers; a short-timeout client
        // exercises the timeout arm without waiting HANDSHAKE_TIMEOUT.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let hold = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });

        #[expect(
            clippy::disallowed_methods,
            reason = "unit test targeting loopback listener to exercise timeout handling"
        )]
        let client = reqwest::Client::builder()
            .timeout(intentd_test_support::test_timeout(Duration::from_millis(
                200,
            )))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let v = test_connection_with(&client, &url, &[]).await;
        hold.abort();
        assert_eq!(v["status"], json!("error"));
        assert!(v.get("statusCode").is_none());
        assert!(v["errorMessage"].as_str().unwrap().contains("timed out"));
    }

    // -- tool forwarding (tools/list + tools/call) ---------------------------

    use tokio::io::AsyncBufReadExt;

    /// A hub tracking a stdio server whose [`Connection`] is duplex-backed:
    /// the test drives the server side by hand over the returned streams.
    /// The `Child` slot is filled with a real (idle) `sleep` so the runtime
    /// shape matches production; `kill_on_drop` reaps it.
    fn stdio_hub_with_duplex(
        id: &str,
    ) -> (McpHub, tokio::io::DuplexStream, tokio::io::DuplexStream) {
        let (c2s_client, c2s_server) = tokio::io::duplex(65536);
        let (s2c_server, s2c_client) = tokio::io::duplex(65536);
        let conn = Connection::new(c2s_client, s2c_client, None, ConnectionHooks::default());
        let child = Command::new("sleep")
            .arg("60")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn sleep");
        let h = McpHub::new();
        let (notifications, _) = broadcast::channel(16);
        let rs = RunningServer {
            config: stdio_cfg(id, "sleep"),
            runtime: ServerRuntime::Stdio {
                child: Box::new(child),
                pid: None,
                conn: Arc::new(conn),
                notifications,
            },
            era: None,
            listener_stop: None,
            status: status_value(id, "running", None, None, None, None),
            failures: 0,
            generation: h.next_generation(),
        };
        h.inner.servers.lock().unwrap().insert(id.to_string(), rs);
        (h, c2s_server, s2c_server)
    }

    /// A hub tracking a remote server entry without probing it.
    fn remote_hub(id: &str, transport: &str, url: &str, headers: Value) -> McpHub {
        let mut config = remote_cfg(id, transport, url);
        config["headers"] = headers;
        let h = McpHub::new();
        let rs = RunningServer {
            config,
            runtime: ServerRuntime::Remote,
            era: None,
            listener_stop: None,
            status: status_value(id, "running", None, None, None, None),
            failures: 0,
            generation: h.next_generation(),
        };
        h.inner.servers.lock().unwrap().insert(id.to_string(), rs);
        h
    }

    #[tokio::test]
    async fn list_tools_unknown_server_is_not_found() {
        let h = McpHub::new();
        let err = h.list_tools("ghost").await.unwrap_err();
        assert!(matches!(err, Error::NotFound(_)), "got: {err}");
    }

    #[tokio::test]
    async fn call_tool_unknown_server_is_not_found() {
        let h = McpHub::new();
        let err = h
            .call_tool("ghost", "t", json!({}), None)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)), "got: {err}");
    }

    #[tokio::test]
    async fn tool_calls_rejected_over_sse() {
        let h = remote_hub("s", "sse", "http://127.0.0.1:1", json!({}));
        for err in [
            h.list_tools("s").await.unwrap_err(),
            h.call_tool("s", "t", json!({}), None).await.unwrap_err(),
        ] {
            assert!(matches!(err, Error::Unsupported(_)), "got: {err}");
            assert!(format!("{err}").contains("not supported over sse"));
        }
    }

    #[tokio::test]
    async fn tool_calls_rejected_for_remote_in_error_state() {
        // A failed probe keeps the remote tracked with state `error`; the
        // forwarder must honor that liveness state instead of forwarding to
        // an endpoint the hub reports as not running.
        let h = remote_hub("r-err", "http", "http://127.0.0.1:1", json!({}));
        h.inner
            .servers
            .lock()
            .unwrap()
            .get_mut("r-err")
            .unwrap()
            .status = status_error("r-err", "probe failed");
        for err in [
            h.list_tools("r-err").await.unwrap_err(),
            h.call_tool("r-err", "t", json!({}), None)
                .await
                .unwrap_err(),
        ] {
            assert!(matches!(err, Error::NotFound(_)), "got: {err}");
            let msg = format!("{err}");
            assert!(msg.contains("is not running"), "got: {msg}");
            assert!(msg.contains("state: error"), "got: {msg}");
        }
    }

    #[tokio::test]
    async fn health_tick_reprobe_unbricks_error_state_remote_for_tools() {
        // A transient probe failure must not permanently gate tool calls: the
        // health sweep's re-probe flips a recovered server back to `running`,
        // after which forwarding works again.
        let (url, _guard) = http_tool_stub().await;
        let h = remote_hub("r-rec", "http", &url, json!({}));
        h.inner
            .servers
            .lock()
            .unwrap()
            .get_mut("r-rec")
            .unwrap()
            .status = status_error("r-rec", "transient probe failure");
        let err = h
            .call_tool("r-rec", "t1", json!({}), None)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotFound(_)), "got: {err}");
        h.health_tick().await;
        assert_eq!(h.status("r-rec")["state"], json!("running"));
        let result = h.call_tool("r-rec", "t1", json!({}), None).await.unwrap();
        assert_eq!(result["content"][0]["text"], json!("http-ok"));
    }

    #[tokio::test]
    async fn stdio_list_tools_round_trip() {
        let (h, c2s, mut s2c) = stdio_hub_with_duplex("s1");
        let responder = tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(c2s);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let req: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(req["method"], json!("tools/list"));
            let id = req["id"].as_i64().unwrap();
            let resp = format!(
                "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{\"tools\":[{{\"name\":\"echo\"}}]}}}}\n"
            );
            s2c.write_all(resp.as_bytes()).await.unwrap();
        });
        let result = h.list_tools("s1").await.unwrap();
        responder.await.unwrap();
        assert_eq!(result["tools"][0]["name"], json!("echo"));
    }

    #[tokio::test]
    async fn stdio_call_tool_round_trip() {
        let (h, c2s, mut s2c) = stdio_hub_with_duplex("s1");
        let responder = tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(c2s);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let req: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(req["method"], json!("tools/call"));
            assert_eq!(req["params"]["name"], json!("echo"));
            assert_eq!(req["params"]["arguments"], json!({ "x": 1 }));
            let id = req["id"].as_i64().unwrap();
            let resp = format!(
                "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{\"content\":[{{\"type\":\"text\",\"text\":\"ok\"}}]}}}}\n"
            );
            s2c.write_all(resp.as_bytes()).await.unwrap();
            reader
        });
        let result = h
            .call_tool("s1", "echo", json!({ "x": 1 }), None)
            .await
            .unwrap();
        let mut reader = responder.await.unwrap();
        assert_eq!(result["content"][0]["text"], json!("ok"));
        // An answered call is followed by nothing — no stray cancel.
        let mut extra = String::new();
        let quiet = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(100)),
            reader.read_line(&mut extra),
        )
        .await
        .is_err();
        assert!(quiet, "unexpected line after the answered call: {extra}");
    }

    /// The live stdio [`Connection`] behind a hub entry.
    fn stdio_conn(h: &McpHub, id: &str) -> Arc<Connection> {
        match &h.inner.servers.lock().unwrap()[id].runtime {
            ServerRuntime::Stdio { conn, .. } => Arc::clone(conn),
            ServerRuntime::Remote | ServerRuntime::FailedStdio => {
                panic!("{id} is not a running stdio server")
            }
        }
    }

    /// Read one JSON-RPC line from the fake server's stdin.
    async fn read_json(reader: &mut tokio::io::BufReader<tokio::io::DuplexStream>) -> Value {
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        serde_json::from_str(&line).unwrap()
    }

    #[tokio::test]
    async fn stdio_call_tool_timeout_sends_one_cancelled_notification() {
        // The server never answers the first call. Once the per-call timeout
        // fires the client sends exactly one notifications/cancelled naming
        // the abandoned id: the next line on the wire is the follow-up call,
        // not a second cancel.
        let (h, c2s, mut s2c) = stdio_hub_with_duplex("s1");
        let server = tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(c2s);
            let req = read_json(&mut reader).await;
            assert_eq!(req["method"], json!("tools/call"));
            let abandoned = req["id"].as_i64().unwrap();

            let cancel = read_json(&mut reader).await;
            assert_eq!(cancel["method"], json!("notifications/cancelled"));
            assert!(cancel.get("id").is_none(), "notification: {cancel}");
            assert_eq!(cancel["params"]["requestId"], json!(abandoned));
            let reason = cancel["params"]["reason"].as_str().unwrap();
            assert!(
                reason.contains("tools/call timed out after 100ms"),
                "got: {reason}"
            );

            let next = read_json(&mut reader).await;
            assert_eq!(
                next["method"],
                json!("tools/call"),
                "one cancel only: {next}"
            );
            assert_eq!(next["params"]["name"], json!("fast"));
            let id = next["id"].as_i64().unwrap();
            let resp =
                format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{\"content\":[]}}}}\n");
            s2c.write_all(resp.as_bytes()).await.unwrap();
        });
        let err = h
            .call_tool("s1", "slow", json!({}), Some(Duration::from_millis(100)))
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("timed out"), "got: {err}");
        h.call_tool("s1", "fast", json!({}), None).await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn stdio_late_reply_after_cancel_is_discarded() {
        // A reply landing after the cancel is read and dropped — the
        // connection stays usable and the next call gets its own answer.
        let (h, c2s, mut s2c) = stdio_hub_with_duplex("s1");
        let conn = stdio_conn(&h, "s1");
        let server = tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(c2s);
            let abandoned = read_json(&mut reader).await["id"].as_i64().unwrap();
            let cancel = read_json(&mut reader).await;
            assert_eq!(cancel["params"]["requestId"], json!(abandoned));
            let late = format!(
                "{{\"jsonrpc\":\"2.0\",\"id\":{abandoned},\"result\":{{\"content\":[{{\"type\":\"text\",\"text\":\"late\"}}]}}}}\n"
            );
            s2c.write_all(late.as_bytes()).await.unwrap();

            let next = read_json(&mut reader).await;
            assert_eq!(next["params"]["name"], json!("fresh"));
            let id = next["id"].as_i64().unwrap();
            assert_ne!(id, abandoned);
            let resp = format!(
                "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{\"content\":[{{\"type\":\"text\",\"text\":\"fresh\"}}]}}}}\n"
            );
            s2c.write_all(resp.as_bytes()).await.unwrap();
        });
        let before = conn.response_seq();
        let err = h
            .call_tool("s1", "slow", json!({}), Some(Duration::from_millis(100)))
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("timed out"), "got: {err}");
        // The late reply is consumed with no slot to land in: the response
        // watermark advances while nothing is pending.
        assert!(
            conn.await_response_after(before, Duration::from_secs(2))
                .await,
            "late reply was read by the connection"
        );
        let result = h.call_tool("s1", "fresh", json!({}), None).await.unwrap();
        assert_eq!(result["content"][0]["text"], json!("fresh"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn stdio_call_tool_surfaces_server_error_message() {
        let (h, c2s, mut s2c) = stdio_hub_with_duplex("s1");
        let responder = tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(c2s);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let req: Value = serde_json::from_str(&line).unwrap();
            let id = req["id"].as_i64().unwrap();
            let resp = format!(
                "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"error\":{{\"code\":-32602,\"message\":\"no such tool\"}}}}\n"
            );
            s2c.write_all(resp.as_bytes()).await.unwrap();
        });
        let err = h
            .call_tool("s1", "nope", json!({}), None)
            .await
            .unwrap_err();
        responder.await.unwrap();
        assert!(format!("{err}").contains("no such tool"), "got: {err}");
    }

    #[tokio::test]
    async fn stdio_call_tool_times_out() {
        // The server side never answers; the per-call timeout must fire.
        let (h, _c2s, _s2c) = stdio_hub_with_duplex("s1");
        let err = h
            .call_tool("s1", "slow", json!({}), Some(Duration::from_millis(100)))
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("timed out"), "got: {err}");
    }

    /// Body-aware streamable-HTTP stub for the tool-forwarding tests: answers
    /// `initialize` / `notifications/initialized` / `tools/list` /
    /// `tools/call` based on the request body (a `tools/call` naming the tool
    /// `boom` gets a JSON-RPC error envelope).
    async fn http_tool_stub() -> (String, tokio::task::JoinHandle<()>) {
        http_tool_stub_with_options(None, None).await
    }

    /// The body-aware tool stub with an optional exact bearer requirement.
    async fn http_tool_stub_with_auth(
        required_auth: Option<&str>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        http_tool_stub_with_options(required_auth, None).await
    }

    /// The body-aware tool stub with optional auth and one denied request kind.
    async fn http_tool_stub_with_options(
        required_auth: Option<&str>,
        denied_request: Option<&str>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        http_tool_stub_named(required_auth, denied_request, "http-ok").await
    }

    async fn http_tool_stub_named(
        required_auth: Option<&str>,
        denied_request: Option<&str>,
        endpoint: &'static str,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let required_auth = required_auth.map(String::from);
        let denied_request = denied_request.map(String::from);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let required_auth = required_auth.clone();
                let denied_request = denied_request.clone();
                tokio::spawn(async move {
                    while let Some(req) = read_http_request(&mut sock).await {
                        let authorized = required_auth.as_ref().is_none_or(|expected| {
                            req.lines().any(|line| {
                                line.split_once(':').is_some_and(|(name, value)| {
                                    name.eq_ignore_ascii_case("authorization")
                                        && value.trim() == expected
                                })
                            })
                        });
                        let denied = denied_request
                            .as_ref()
                            .is_some_and(|request_kind| req.contains(request_kind));
                        let resp = if !authorized || denied {
                            "HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\n\r\n".to_string()
                        } else if req.contains("\"method\":\"initialize\"") {
                            ok_json_response(
                                r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-03-26","capabilities":{},"serverInfo":{"name":"stub","version":"0"}}}"#,
                            )
                        } else if req.contains("notifications/initialized") {
                            "HTTP/1.1 202 Accepted\r\ncontent-length: 0\r\n\r\n".to_string()
                        } else if req.contains("\"method\":\"tools/list\"") {
                            ok_json_response(
                                r#"{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"t1"},{"name":"t2"}]}}"#,
                            )
                        } else if req.contains("\"method\":\"tools/call\"") {
                            if req.contains("\"name\":\"boom\"") {
                                ok_json_response(
                                    r#"{"jsonrpc":"2.0","id":2,"error":{"code":-32602,"message":"tool exploded"}}"#,
                                )
                            } else {
                                ok_json_response(
                                    &json!({
                                        "jsonrpc": "2.0", "id": 2,
                                        "result": {"content": [{"type": "text", "text": endpoint}]},
                                    })
                                    .to_string(),
                                )
                            }
                        } else {
                            // DELETE session teardown and anything else.
                            "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n".to_string()
                        };
                        if sock.write_all(resp.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (format!("http://{addr}"), handle)
    }

    /// Read one full HTTP request (headers + content-length body) as a string.
    async fn read_http_request(sock: &mut tokio::net::TcpStream) -> Option<String> {
        let mut buf: Vec<u8> = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            match sock.read(&mut tmp).await {
                Ok(0) | Err(_) => return None,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
            }
            let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let head = String::from_utf8_lossy(&buf[..pos]).to_string();
            let cl = head
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    if k.eq_ignore_ascii_case("content-length") {
                        v.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            let body_end = pos + 4 + cl;
            while buf.len() < body_end {
                match sock.read(&mut tmp).await {
                    Ok(0) | Err(_) => return None,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                }
            }
            return Some(String::from_utf8_lossy(&buf[..body_end]).to_string());
        }
    }

    #[tokio::test]
    async fn http_list_tools_round_trip() {
        let (url, _guard) = http_tool_stub().await;
        let h = remote_hub("r1", "http", &url, json!({}));
        let result = h.list_tools("r1").await.unwrap();
        assert_eq!(result["tools"].as_array().unwrap().len(), 2);
        assert_eq!(result["tools"][0]["name"], json!("t1"));
    }

    #[tokio::test]
    async fn http_call_tool_round_trip() {
        let (url, _guard) = http_tool_stub().await;
        let h = remote_hub("r1", "http", &url, json!({}));
        let result = h
            .call_tool("r1", "t1", json!({ "a": 1 }), None)
            .await
            .unwrap();
        assert_eq!(result["content"][0]["text"], json!("http-ok"));
    }

    #[tokio::test]
    async fn remote_probe_and_tool_call_use_stored_oauth_header() {
        const TOKEN: &str = "unit-oauth-token";
        let (url, _guard) = http_tool_stub_with_auth(Some(&format!("Bearer {TOKEN}"))).await;
        let (_tmp, store) = open_store().await;
        McpOauthService::new(&store)
            .set(
                "r-oauth",
                json!({ "access_token": TOKEN, "token_type": "bearer" }),
            )
            .await
            .unwrap();
        let h = McpHub::with_oauth_store(store);

        let status = h.start(remote_cfg("r-oauth", "http", &url), true).await;
        assert_eq!(status["state"], json!("running"));
        let result = h.call_tool("r-oauth", "t1", json!({}), None).await.unwrap();
        assert_eq!(result["content"][0]["text"], json!("http-ok"));
        assert!(!status.to_string().contains(TOKEN));
        assert!(!result.to_string().contains(TOKEN));
    }

    #[tokio::test]
    async fn http_call_tool_surfaces_server_error_message() {
        let (url, _guard) = http_tool_stub().await;
        let h = remote_hub("r1", "http", &url, json!({}));
        let err = h
            .call_tool("r1", "boom", json!({}), None)
            .await
            .unwrap_err();
        assert!(format!("{err}").contains("tool exploded"), "got: {err}");
    }

    #[tokio::test]
    async fn http_call_tool_times_out() {
        // A listener that accepts but never answers; the caller-supplied
        // timeout bounds the whole session.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let hold = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });
        let h = remote_hub("r1", "http", &url, json!({}));
        let err = h
            .call_tool("r1", "t", json!({}), Some(Duration::from_millis(200)))
            .await
            .unwrap_err();
        hold.abort();
        assert!(format!("{err}").contains("timed out"), "got: {err}");
    }

    #[tokio::test]
    async fn http_tool_auth_error_updates_status_without_echoing_headers() {
        let (url, _guard) =
            http_stub("HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\n\r\n").await;
        let h = remote_hub(
            "r1",
            "http",
            &url,
            json!({ "Authorization": "Bearer supersecret-token" }),
        );
        let err = h.call_tool("r1", "t", json!({}), None).await.unwrap_err();
        let msg = format!("{err}");
        assert!(!msg.contains("supersecret-token"), "leaked secret: {msg}");
        assert!(msg.contains("authentication failed"), "got: {msg}");
        let status = h.status("r1");
        assert_eq!(status["state"], json!("auth_required"));
        assert!(!status.to_string().contains("supersecret-token"));
    }

    #[tokio::test]
    async fn http_probe_follow_up_auth_errors_require_authentication() {
        for denied_request in ["notifications/initialized", "\"method\":\"tools/list\""] {
            let (url, guard) = http_tool_stub_with_options(None, Some(denied_request)).await;
            let h = McpHub::new();
            let status = h.start(remote_cfg("r-follow-up", "http", &url), true).await;
            guard.abort();

            assert_eq!(status["state"], json!("auth_required"), "{denied_request}");
            assert!(
                status["lastError"]
                    .as_str()
                    .is_some_and(|message| message.contains("HTTP 401")),
                "{denied_request}: {status}"
            );
        }
    }

    #[tokio::test]
    async fn stale_http_auth_error_does_not_replace_restarted_status() {
        let (url, _guard) = http_tool_stub().await;
        let h = remote_hub("r-stale", "http", &url, json!({}));
        let old_generation = match h.tool_target("r-stale").unwrap() {
            ToolTarget::Http { generation, .. } => generation,
            ToolTarget::Stdio { .. } => panic!("expected HTTP target"),
        };

        let restarted = h.restart(remote_cfg("r-stale", "http", &url), true).await;
        assert_eq!(restarted["state"], json!("running"));

        let stale_error = Error::Internal(
            "authentication failed (HTTP 401) — authenticate or check configured credentials"
                .to_string(),
        );
        h.mark_auth_required("r-stale", old_generation, &stale_error)
            .await;

        assert_eq!(h.status("r-stale")["state"], json!("running"));
    }

    #[test]
    fn scrub_url_strips_userinfo_query_and_fragment() {
        let scrubbed = scrub_url("https://user:hunter2@mcp.example.com:8443/rpc?token=tok123#f");
        assert!(!scrubbed.contains("user"), "userinfo leaked: {scrubbed}");
        assert!(!scrubbed.contains("hunter2"), "password leaked: {scrubbed}");
        assert!(!scrubbed.contains("tok123"), "query leaked: {scrubbed}");
        assert!(!scrubbed.contains('#'), "fragment leaked: {scrubbed}");
        assert_eq!(scrubbed, "https://mcp.example.com:8443/rpc");
        assert_eq!(scrub_url("not a url"), "<configured url>");
    }

    #[tokio::test(start_paused = true)]
    async fn http_tool_session_request_bound_tracks_caller_timeout() {
        // The session's per-request client timeout must be the caller's
        // timeout, not the fixed 10s HANDSHAKE_TIMEOUT — otherwise a slow
        // HTTP tool silently caps at ~10s regardless of `timeoutMs`. A
        // never-answering listener + a short session timeout proves the
        // request bound follows the parameter: with the old fixed bound this
        // would take the full 10s. The clock is paused, so the request timer
        // fires as soon as the runtime idles and `elapsed` is the virtual
        // time to the first timer that ended the session.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let hold = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });
        let started = tokio::time::Instant::now();
        let err = http_tool_session(
            &url,
            &[],
            "tools/call",
            json!({}),
            Duration::from_millis(200),
            &intent_core::EgressPolicy::Unrestricted,
        )
        .await
        .unwrap_err();
        hold.abort();
        let msg = format!("{err}");
        assert!(msg.contains("timed out"), "got: {msg}");
        assert!(
            // elapsed-assert: allow — paused tokio clock: the elapsed time is virtual, so it names the timer that fired, not host speed
            started.elapsed() < HANDSHAKE_TIMEOUT,
            "request bound did not track the caller timeout: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn classify_timeout_does_not_claim_connecting() {
        // A request timeout covers connect *and* response-read expiry, so the
        // message must not misreport it as a connect failure.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let hold = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });
        #[expect(
            clippy::disallowed_methods,
            reason = "unit test targeting loopback listener to verify timeout error classification"
        )]
        let client = reqwest::Client::builder()
            .timeout(intentd_test_support::test_timeout(Duration::from_millis(
                100,
            )))
            .build()
            .unwrap();
        let e = client.post(&url).send().await.unwrap_err();
        hold.abort();
        assert!(e.is_timeout(), "expected a timeout error: {e}");
        let msg = format!("{}", classify_send_error(e, &url));
        assert!(msg.contains("timed out"), "got: {msg}");
        assert!(!msg.contains("connecting"), "misreported: {msg}");
    }

    #[tokio::test]
    async fn http_tool_error_never_echoes_url_credentials() {
        // Unreachable endpoint with credentials embedded in the URL: the
        // agent-facing error must carry the scrubbed URL only.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let url = format!("http://user:hunter2@{addr}/rpc?token=tok123");
        let h = remote_hub("r1", "http", &url, json!({}));
        let err = h.call_tool("r1", "t", json!({}), None).await.unwrap_err();
        let msg = format!("{err}");
        assert!(!msg.contains("hunter2"), "password leaked: {msg}");
        assert!(!msg.contains("tok123"), "query token leaked: {msg}");
        assert!(msg.contains("unreachable from daemon host"), "got: {msg}");
    }

    #[tokio::test]
    async fn egress_policy_blocks_loopback_and_honors_allowlist_for_remote_mcp() {
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}/mcp");
        let hits_task = Arc::clone(&hits);
        let server = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                hits_task.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                let body = r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-03-26","capabilities":{},"serverInfo":{"name":"test","version":"1"}}}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let restricted = intent_core::EgressPolicy::restricted_default();
        // 1. test_connection_with_egress blocks loopback with 0 hits and no IP echo.
        let res = test_connection_with_egress(&url, &[], &restricted).await;
        assert_eq!(res["status"], "error", "expected refusal: {res}");
        let err_msg = res["errorMessage"].as_str().unwrap_or("");
        assert!(
            !err_msg.contains("127.0.0.1"),
            "must not echo IP: {err_msg}"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        // 2. http_tool_session blocks loopback with 0 hits.
        let err = http_tool_session(
            &url,
            &[],
            "tools/list",
            json!({}),
            Duration::from_secs(2),
            &restricted,
        )
        .await
        .unwrap_err();
        assert!(
            !err.to_string().contains("127.0.0.1"),
            "must not echo IP: {err}"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        // 3. McpHub::call_tool blocks loopback when set_egress_policy is restricted.
        let h = remote_hub("r-ssrf", "http", &url, json!({}));
        h.set_egress_policy(restricted);
        let hub_err = h
            .call_tool("r-ssrf", "t", json!({}), None)
            .await
            .unwrap_err();
        assert!(
            !hub_err.to_string().contains("127.0.0.1"),
            "must not echo IP: {hub_err}"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        // 4. Operator allowlist for exact 127.0.0.1:<port> permits the connection.
        let allow = intent_core::EgressAllowlist::parse(Some(&format!("{addr}"))).unwrap();
        let allowed_policy = intent_core::EgressPolicy::for_daemon(
            intent_core::TenantKind::SelfHosted,
            true,
            &allow,
        );
        let allowed_res = test_connection_with_egress(&url, &[], &allowed_policy).await;
        assert_eq!(
            allowed_res["status"], "connected",
            "allowlisted endpoint must connect: {allowed_res}"
        );
        assert!(hits.load(Ordering::SeqCst) >= 1);
        server.abort();
    }

    #[tokio::test]
    async fn modern_2026_07_28_http_probe_pagination_cache_headers_and_retry() {
        use std::sync::atomic::AtomicUsize;

        let list_hits = Arc::new(AtomicUsize::new(0));
        let call_hits = Arc::new(AtomicUsize::new(0));
        let seen_tenant_headers = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}/mcp");

        let list_hits_srv = Arc::clone(&list_hits);
        let call_hits_srv = Arc::clone(&call_hits);
        let seen_headers_srv = Arc::clone(&seen_tenant_headers);

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let list_hits_srv = Arc::clone(&list_hits_srv);
                let call_hits_srv = Arc::clone(&call_hits_srv);
                let seen_headers_srv = Arc::clone(&seen_headers_srv);
                tokio::spawn(async move {
                    while let Some(req) = read_http_request(&mut sock).await {
                        let body = req.split_once("\r\n\r\n").map_or("", |(_, b)| b);
                        let msg: Value = serde_json::from_str(body).unwrap_or_default();
                        let method = msg["method"].as_str().unwrap_or("");
                        let id = msg["id"].clone();

                        let header_val = |target: &str| -> Option<String> {
                            req.lines().find_map(|line| {
                                let (k, v) = line.split_once(':')?;
                                k.eq_ignore_ascii_case(target).then(|| v.trim().to_string())
                            })
                        };

                        let resp = match method {
                            "server/discover" => ok_json_response(
                                &json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "resultType": "complete",
                                        "supportedVersions": ["2026-07-28"],
                                        "capabilities": {
                                            "tools": { "listChanged": false },
                                            "extensions": {
                                                "io.modelcontextprotocol/events": {
                                                    "modes": ["stream", "poll"]
                                                }
                                            }
                                        },
                                        "_meta": {
                                            "io.modelcontextprotocol/serverInfo": {
                                                "name": "modern-stub",
                                                "version": "2.0.0"
                                            }
                                        },
                                        "ttlMs": 60_000,
                                        "cacheScope": "public"
                                    }
                                })
                                .to_string(),
                            ),
                            "tools/list" => {
                                let count = list_hits_srv.fetch_add(1, Ordering::SeqCst);
                                let has_cursor = msg["params"]
                                    .as_object()
                                    .is_some_and(|p| p.contains_key("cursor"));
                                if has_cursor {
                                    // First probe has no x-mcp-header; after retry refresh it adds x-mcp-header!
                                    let props = if count >= 2 {
                                        json!({
                                            "input": { "type": "string" },
                                            "tenant": { "type": "string", "x-mcp-header": "Tenant" }
                                        })
                                    } else {
                                        json!({
                                            "input": { "type": "string" },
                                            "tenant": { "type": "string" }
                                        })
                                    };
                                    ok_json_response(
                                        &json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": {
                                                "resultType": "complete",
                                                "tools": [{
                                                    "name": "reverse",
                                                    "inputSchema": {
                                                        "$schema": "https://json-schema.org/draft/2020-12/schema",
                                                        "type": "object",
                                                        "properties": props
                                                    }
                                                }],
                                                "ttlMs": 60_000,
                                                "cacheScope": "public"
                                            }
                                        })
                                        .to_string(),
                                    )
                                } else {
                                    ok_json_response(
                                        &json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": {
                                                "resultType": "complete",
                                                "tools": [{
                                                    "name": "echo",
                                                    "inputSchema": {
                                                        "$schema": "https://json-schema.org/draft/2020-12/schema",
                                                        "type": "object",
                                                        "properties": { "input": { "type": "string" } }
                                                    }
                                                }],
                                                "nextCursor": "",
                                                "ttlMs": 60_000,
                                                "cacheScope": "public"
                                            }
                                        })
                                        .to_string(),
                                    )
                                }
                            }
                            "tools/call" => {
                                let attempt = call_hits_srv.fetch_add(1, Ordering::SeqCst);
                                assert_eq!(header_val("mcp-method").as_deref(), Some("tools/call"));
                                assert_eq!(header_val("mcp-name").as_deref(), Some("reverse"));
                                let tenant_hdr = header_val("mcp-param-tenant");
                                if let Some(h) = &tenant_hdr {
                                    seen_headers_srv.lock().unwrap().push(h.clone());
                                }
                                if attempt == 0 {
                                    // Trigger -32020 HeaderMismatch so client refreshes tools/list and retries with Mcp-Param-Tenant!
                                    ok_json_response(
                                        &json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "error": {
                                                "code": -32020,
                                                "message": "Mcp-Param-Tenant required"
                                            }
                                        })
                                        .to_string(),
                                    )
                                } else {
                                    ok_json_response(
                                        &json!({
                                            "jsonrpc": "2.0",
                                            "id": id,
                                            "result": {
                                                "resultType": "complete",
                                                "content": [{ "type": "text", "text": "retried-ok" }],
                                                "structuredContent": ["non-object", 123]
                                            }
                                        })
                                        .to_string(),
                                    )
                                }
                            }
                            _ => ok_json_response(
                                &json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "error": { "code": -32601, "message": "unknown" }
                                })
                                .to_string(),
                            ),
                        };
                        if sock.write_all(resp.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });

        let hub = McpHub::new();
        let status = hub.start(remote_cfg("modern-1", "http", &url), true).await;
        assert_eq!(status["state"], json!("running"), "status: {status}");
        assert_eq!(status["protocolVersion"], json!("2026-07-28"));
        assert_eq!(status["toolCount"], json!(2));
        assert_eq!(
            status["extensions"],
            json!(["io.modelcontextprotocol/events"])
        );
        // Probe fetched 2 pages across empty-string cursor `""`.
        assert_eq!(list_hits.load(Ordering::SeqCst), 2);

        // Cached tools/list must NOT hit the server again within ttlMs.
        let cached = hub.list_tools("modern-1").await.unwrap();
        assert_eq!(cached["tools"].as_array().unwrap().len(), 2);
        assert_eq!(list_hits.load(Ordering::SeqCst), 2);

        // tools/call with non-ASCII tenant hits -32020 once, refreshes tools/list, and retries with Base64 sentinel header!
        let call_res = hub
            .call_tool(
                "modern-1",
                "reverse",
                json!({ "input": "hi", "tenant": "caf\u{00e9}" }),
                None,
            )
            .await
            .unwrap();
        assert_eq!(call_res["content"][0]["text"], json!("retried-ok"));
        assert_eq!(call_res["structuredContent"], json!(["non-object", 123]));
        assert_eq!(call_hits.load(Ordering::SeqCst), 2);
        assert_eq!(list_hits.load(Ordering::SeqCst), 4);
        let captured = seen_tenant_headers.lock().unwrap().clone();
        assert_eq!(captured, vec!["=?base64?Y2Fmw6k=?=".to_string()]);

        server.abort();
    }

    #[tokio::test]
    async fn modern_http_403_insufficient_scope_sets_required_scopes_on_status() {
        let (url, guard) = http_stub(
            "HTTP/1.1 403 Forbidden\r\nWWW-Authenticate: Bearer error=\"insufficient_scope\", scope=\"events:read tools:write\"\r\ncontent-length: 0\r\n\r\n",
        )
        .await;
        let hub = McpHub::new();
        let status = hub.start(remote_cfg("r-403", "http", &url), true).await;
        guard.abort();
        assert_eq!(status["state"], json!("auth_required"), "status: {status}");
        assert_eq!(
            status["requiredScopes"],
            json!(["events:read", "tools:write"])
        );
    }

    #[tokio::test]
    async fn modern_2026_07_28_stdio_discover_health_and_subscriptions_listen() {
        if !std::process::Command::new("node")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
        {
            return;
        }
        let script = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../intentd/tests/fixtures/mock-mcp-server.mjs");
        if !script.exists() {
            return;
        }
        let hub = McpHub::new();
        let cfg = json!({
            "id": "modern-stdio",
            "transport": "stdio",
            "command": "node",
            "args": [script.to_string_lossy(), "--modern"],
            "enabled": true,
        });
        let status = hub.start(cfg, true).await;
        assert_eq!(status["state"], json!("running"), "status: {status}");
        assert_eq!(status["protocolVersion"], json!("2026-07-28"));
        assert_eq!(status["toolCount"], json!(2));

        // Modern health tick uses server/discover (ping returns -32601 on --modern).
        hub.health_tick().await;
        assert_eq!(hub.status("modern-stdio")["state"], json!("running"));

        // Calling add_tool emits notifications/tools/list_changed over stdio subscriptions/listen.
        let res = hub
            .call_tool("modern-stdio", "add_tool", json!({}), None)
            .await
            .unwrap();
        assert_eq!(res["structuredContent"], json!(true));

        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(5));
        loop {
            if hub.status("modern-stdio")["toolCount"] == json!(3) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "toolCount never updated via subscriptions/listen: {}",
                hub.status("modern-stdio")
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        hub.stop("modern-stdio").await;
    }

    #[tokio::test]
    async fn modern_2026_07_28_mrtr_elicitation_round_trip_on_stdio_and_http() {
        use crate::mcp_elicitation::{
            emit_elicitation_resolved, ElicitationContext, McpElicitationManager,
        };
        use intent_core::events::{MCP_ELICITATION_REQUESTED, MCP_ELICITATION_RESOLVED};
        use tokio::io::AsyncBufReadExt;

        if !std::process::Command::new("node")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
        {
            return;
        }
        let script = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../intentd/tests/fixtures/mock-mcp-server.mjs");
        if !script.exists() {
            return;
        }

        // 1. Modern stdio MRTR round-trip + non-interactive refusal.
        let hub = McpHub::new();
        let cfg = json!({
            "id": "mrtr-stdio",
            "name": "MRTR Stdio",
            "transport": "stdio",
            "command": "node",
            "args": [script.to_string_lossy(), "--modern"],
            "enabled": true,
        });
        let status = hub.start(cfg, true).await;
        assert_eq!(status["state"], json!("running"), "status: {status}");

        // Without interactive elicitation context, client does NOT advertise elicitation
        // and the server rejects with -32021 MissingRequiredClientCapability.
        let non_interactive = hub
            .call_tool("mrtr-stdio", "elicit_confirm", json!({}), None)
            .await;
        assert!(non_interactive.is_err());

        let manager = Arc::new(McpElicitationManager::new());
        let event_bus = EventBus::new(Store::open_in_memory().await.unwrap());
        let mut rx_events = event_bus.subscribe(crate::SubscriptionFilter::default());
        let ctx = ElicitationContext::new(
            Arc::clone(&manager),
            Some(event_bus.clone()),
            "ws-mrtr".to_string(),
            "agent-mrtr".to_string(),
            "mrtr-stdio".to_string(),
            "MRTR Stdio".to_string(),
        );

        let mgr_task = Arc::clone(&manager);
        let bus_task = event_bus.clone();
        let responder = tokio::spawn(async move {
            let ev = tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                rx_events.recv(),
            )
            .await
            .unwrap()
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
            assert_eq!(ev.event_type, MCP_ELICITATION_REQUESTED);
            let req_id = ev.data["elicitation"]["requestId"]
                .as_str()
                .unwrap()
                .to_string();
            mgr_task
                .respond(
                    "ws-mrtr",
                    &req_id,
                    "accept",
                    Some(json!({ "code": "ALPHA-99" })),
                )
                .unwrap();
            emit_elicitation_resolved(Some(&bus_task), "ws-mrtr", &req_id, "accept");
            let ev2 = tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                rx_events.recv(),
            )
            .await
            .unwrap()
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
            assert_eq!(ev2.event_type, MCP_ELICITATION_RESOLVED);
            assert!(!ev2.data.to_string().contains("ALPHA-99"));
        });

        let stdio_res = hub
            .call_tool_with_elicitation("mrtr-stdio", "elicit_confirm", json!({}), None, Some(&ctx))
            .await
            .unwrap();
        responder.await.unwrap();
        assert_eq!(
            stdio_res["content"][0]["text"],
            json!("confirmed:accept:ALPHA-99:state=true:freshId=true")
        );
        hub.stop("mrtr-stdio").await;

        // 2. Modern HTTP MRTR round-trip (proves fresh JSON-RPC id + state echo over HTTP).
        let mut http_child = tokio::process::Command::new("node")
            .arg(&script)
            .arg("--http")
            .arg("--modern")
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn modern http mock");
        let stdout = http_child.stdout.take().expect("stdout");
        let mut lines = tokio::io::BufReader::new(stdout).lines();
        let port_line = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            lines.next_line(),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        let port: u16 = port_line.strip_prefix("PORT=").unwrap().parse().unwrap();
        let url = format!("http://127.0.0.1:{port}/mcp");

        let http_status = hub.start(remote_cfg("mrtr-http", "http", &url), true).await;
        assert_eq!(
            http_status["state"],
            json!("running"),
            "status: {http_status}"
        );

        let mut rx_http = event_bus.subscribe(crate::SubscriptionFilter::default());
        let http_ctx = ElicitationContext::new(
            Arc::clone(&manager),
            Some(event_bus.clone()),
            "ws-mrtr".to_string(),
            "agent-mrtr".to_string(),
            "mrtr-http".to_string(),
            "MRTR HTTP".to_string(),
        );
        let mgr_http = Arc::clone(&manager);
        let bus_http = event_bus.clone();
        let http_resp = tokio::spawn(async move {
            let ev = tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                rx_http.recv(),
            )
            .await
            .unwrap()
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
            assert_eq!(ev.event_type, MCP_ELICITATION_REQUESTED);
            let req_id = ev.data["elicitation"]["requestId"]
                .as_str()
                .unwrap()
                .to_string();
            mgr_http
                .respond(
                    "ws-mrtr",
                    &req_id,
                    "accept",
                    Some(json!({ "code": "BETA-42" })),
                )
                .unwrap();
            emit_elicitation_resolved(Some(&bus_http), "ws-mrtr", &req_id, "accept");
        });

        let http_res = hub
            .call_tool_with_elicitation(
                "mrtr-http",
                "elicit_confirm",
                json!({}),
                None,
                Some(&http_ctx),
            )
            .await
            .unwrap();
        http_resp.await.unwrap();
        assert_eq!(
            http_res["content"][0]["text"],
            json!("confirmed:accept:BETA-42:state=true:freshId=true")
        );
        hub.stop("mrtr-http").await;
        let _ = http_child.kill().await;
    }
}
