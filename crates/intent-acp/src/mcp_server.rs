//! In-process agent→BE MCP server (§6.8) — the key orchestration loop.
//!
//! Exposes the workspace tools over the SAME `Arc<dyn WorkspaceApi>` the FE's
//! JSON-RPC router uses ("one impl, two front doors"). Agents reach these tools
//! via MCP (`tools/list` / `tools/call`); the per-agent-type denylist (§18.4) is
//! enforced internally here while filtering the exposed set — there is no
//! `agent.getAvailableTools` wire method.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use intent_core::settings_file::AgentFeaturesSettings;
use intent_core::{AgentId, TurnAttachmentRegistry, WorkspaceApi, WorkspaceId};
use serde_json::{json, Value};

use crate::tool_restrictions::get_tool_denylist_for_agent_type;

pub(crate) mod bindings;
mod call_ledger;
mod compact_reference;
pub(crate) mod dispatch;
pub mod private_results;
pub mod repository_guidance;
pub mod request_context;
mod tools;
pub mod workspace_api_docs;

use private_results::DeliveryResponse;
use repository_guidance::{BridgeResponse, GuidanceBinding, RepositoryGuidanceSource};
use request_context::{CapturedRequestContext, McpRequestContext};
use workspace_api_docs::{WorkspaceApiDocs, WorkspaceApiDocsInputs, WorkspaceApiDocsV1};

pub(crate) use tools::ToolDef;
pub use tools::{
    SpecialistModelOption, SpecialistModelOptions, WORKSPACE_API_SYSTEM_PROMPT_HEADING,
};

// Static description const, exposed for the segment-assembly parity tests
// in `crate::tests` (the assembled all-defaults description must be
// byte-identical to it).
#[cfg(test)]
pub(crate) use tools::WORKSPACE_API_DESCRIPTION;

// Canonical proposal helpers (§7.1): the collapsed-output proposal lift in
// `intent-services::tool_block` reuses these so validation and resource-item
// construction cannot drift from what `ws.app.proposal.show` emits.
pub use bindings::app::proposal::{
    is_valid_proposal, proposal_resource_uri, PROPOSAL_RESOURCE_MIME_TYPE,
};

// Canonical question MIME type (§7.1): the pending-questions derivation in
// `intent-services` reuses this so question detection cannot drift from what
// `ws.app.question.ask` emits.
pub use bindings::app::question::QUESTION_RESOURCE_MIME_TYPE;
pub use bindings::secret::SECRET_REQUEST_RESOURCE_MIME_TYPE;

// Hook-scheduler seam: the background hook runner in `intent-services`
// evaluates agent scripts with the same `ws.*` prelude + host dispatch the
// `workspace_api` tool installs, so the two environments cannot drift.
pub use bindings::prelude_for_bridge as bindings_prelude_for_bridge;
pub use bindings::prelude_for_workspace as bindings_prelude_for_workspace;
/// The `ws.script.<method>` binding dispatch, for the backend's handling of a
/// remote agent's forwarded script calls.
pub use bindings::script::dispatch as dispatch_script_method;
pub use dispatch::{default_workspace_api_timeout, make_workspace_host_for_bridge};

/// Protocol version advertised on legacy `initialize` (matches the TS server).
pub const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

/// Modern stateless MCP protocol version supported alongside legacy `initialize`.
pub const MCP_MODERN_PROTOCOL_VERSION: &str = "2026-07-28";

/// All protocol versions accepted by this dual-era server (newest first).
const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &[
    MCP_MODERN_PROTOCOL_VERSION,
    "2025-11-25",
    "2025-06-18",
    "2025-03-26",
    MCP_PROTOCOL_VERSION,
];

const UNSUPPORTED_PROTOCOL_VERSION_CODE: i32 = -32022;
const META_PROTOCOL_VERSION: &str = "io.modelcontextprotocol/protocolVersion";
const META_SERVER_INFO: &str = "io.modelcontextprotocol/serverInfo";

/// Reserved MCP server name of Intent's per-agent workspace bridge.
pub const WORKSPACE_MCP_SERVER_NAME: &str = "workspace-mcp";

/// The agent→BE MCP server: a fixed workspace context, the shared service
/// surface, and the set of tool names denied for this agent's type.
// Each bool is an independent spawn-time capture (chief-ness, sub-agent,
// compact descriptions, plain folder), not a state machine.
#[expect(clippy::struct_excessive_bools)]
pub struct WorkspaceMcpServer {
    api: Arc<dyn WorkspaceApi>,
    workspace_id: WorkspaceId,
    denylist: HashSet<String>,
    name: String,
    version: String,
    /// The agent this server front-doors for. Caller-aware tools (e.g.
    /// `delegate_task`) attribute their actions to this id so children can be
    /// stamped with their spawning parent. `None` for the FE/RPC front door.
    caller_agent_id: Option<AgentId>,
    /// Whether this server serves the chief workspace. Used to select between
    /// the base tool description (which omits most `ws.app.*`) and the chief
    /// variant (which advertises the full `ws.app.*` surface).
    is_chief: bool,
    /// Wall-clock budget for one `workspace_api` invocation. Production keeps
    /// the 30s default; tests compress it so timeout-path coverage completes
    /// in milliseconds.
    workspace_api_timeout: Duration,
    /// Turn-attachment registry (§7.1 deterministic attach). When wired —
    /// together with a `caller_agent_id` — a `workspace_api` result carrying
    /// a resource content item registers the canonical payload in-process
    /// (nonce stamped into the model-facing output) so the transcript writer
    /// attaches it without depending on the provider's echo fidelity. `None`
    /// keeps the legacy echo-parse-only behavior (FE front door, tests).
    turn_attachments: Option<Arc<TurnAttachmentRegistry>>,
    /// `[agentFeatures]` toggles captured at bridge creation (new sessions
    /// only — mid-session settings changes never affect a live bridge).
    /// Disabled features are pruned from the tool description and JS prelude
    /// and denied at dispatch. Defaults to all-on (FE front door, tests).
    agent_features: AgentFeaturesSettings,
    /// Per-specialist delegation model options (PROTOCOL §5.11
    /// `modelOptions`), captured at bridge creation like `agent_features` and
    /// injected into the `workspace_api` description's `ws.agent.delegate`
    /// docs. Only specialists that carry options appear; empty — the default
    /// — leaves the description byte-identical.
    specialist_model_options: Vec<tools::SpecialistModelOptions>,
    /// Remote-placement discovery for the `ws.agent.create` docs, captured
    /// at bridge creation: present only when the daemon has a configured
    /// execution node, so the default description stays byte-identical.
    remote_placement_help: Option<String>,
    /// Whether to install `ws.agent.machineModels` when this server's API
    /// does not itself serve `remoteMachines.models`: a remote agent's
    /// machine forwards the call to its backend. Defaults to `false`.
    machine_models: bool,
    /// Whether this server front-doors a sub-agent (a session with a
    /// `parent_agent_id` or `is_background`), captured once at bridge
    /// creation like `agent_features`. Sub-agents don't own a user-facing
    /// chat turn, so `ws.app.question.*` is pruned from their description
    /// and prelude and denied at dispatch with a redirect to the
    /// attention-request methods. Defaults to `false` (top-level).
    is_sub_agent: bool,
    /// Whether `tools/list` serves the compact `workspace_api` description
    /// (`ProviderConfig::truncates_tool_descriptions` — providers whose MCP
    /// client cuts long descriptions at ~2k chars). The condensed reference
    /// then rides the session's system prompt via
    /// [`Self::condensed_workspace_api_description`]. Defaults to `false`:
    /// every non-flagged provider keeps today's full description
    /// byte-identical.
    compact_tool_descriptions: bool,
    /// Whether this server front-doors a plain-folder workspace
    /// (`Workspace.plainFolder`, §5.1), captured at bridge creation. Its
    /// `workspace_api` description leaves out the git and forge surfaces
    /// (`ws.git.*`, `ws.pr.*`, `ws.mr.*`, `ws.workspace.proposeSibling`);
    /// dispatch and `ws.help` read the persisted flag themselves. Defaults
    /// to `false`, which keeps every description byte-identical.
    plain_folder: bool,
    /// The session's harness-versioned `workspace_api` text surfaces.
    /// Defaults to [`workspace_api_docs::WORKSPACE_API_DOCS_V1`].
    workspace_api_docs: &'static dyn WorkspaceApiDocs,
    /// Optional trusted producer; disabled for all existing construction paths.
    repository_guidance: Option<GuidanceBinding>,
    /// Original endpoint context; no runtime construction path installs it yet.
    request_context: Option<Arc<dyn McpRequestContext>>,
    /// Sees every `host({method, args})` frame before the local dispatch;
    /// `None` (every head-side bridge) dispatches all frames locally.
    frame_router: Option<Arc<dyn HostFrameRouter>>,
}

/// Decides, per `host({method, args})` frame, whether the bridge handles it
/// itself. A remote agent's node uses it to forward control-plane calls to
/// head and refuse the namespaces a node cannot serve.
pub trait HostFrameRouter: Send + Sync {
    /// The frame's result when the router handles it; `None` dispatches the
    /// frame to the bridge's `WorkspaceApi` as usual.
    fn route(
        &self,
        method: &str,
        args: &Value,
    ) -> Option<intent_core::BoxFuture<'static, std::result::Result<Value, String>>>;

    /// Whether [`Self::publish_attachments`] takes the cards a
    /// `workspace_api` call produced, for a bridge with no turn-attachment
    /// registry of its own (a remote agent's node, whose transcript is on
    /// head).
    fn publishes_attachments(&self) -> bool {
        false
    }

    /// Publish one `workspace_api` call's cards as one batch, before the
    /// call answers the provider. Best effort: the cards are already in the
    /// tool output.
    fn publish_attachments(
        &self,
        _batch: Vec<intent_core::TurnAttachment>,
    ) -> intent_core::BoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

impl WorkspaceMcpServer {
    /// Build a server with no tool restrictions (interactive/foreground agents).
    pub fn new(api: Arc<dyn WorkspaceApi>, workspace_id: WorkspaceId) -> Self {
        let is_chief = workspace_id.is_chief();
        Self {
            api,
            workspace_id,
            denylist: HashSet::new(),
            name: WORKSPACE_MCP_SERVER_NAME.to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            caller_agent_id: None,
            is_chief,
            workspace_api_timeout: dispatch::default_workspace_api_timeout(),
            turn_attachments: None,
            agent_features: AgentFeaturesSettings::default(),
            specialist_model_options: Vec::new(),
            remote_placement_help: None,
            machine_models: false,
            is_sub_agent: false,
            compact_tool_descriptions: false,
            plain_folder: false,
            workspace_api_docs: &workspace_api_docs::WORKSPACE_API_DOCS_V1,
            repository_guidance: None,
            request_context: None,
            frame_router: None,
        }
    }

    /// Build a server whose exposed tool set has the §18.4 denylist for
    /// `agent_type` removed (the spawn-time enforcement point).
    pub fn for_agent_type(
        api: Arc<dyn WorkspaceApi>,
        workspace_id: WorkspaceId,
        agent_type: &str,
    ) -> Self {
        let denylist = get_tool_denylist_for_agent_type(agent_type)
            .into_iter()
            .map(std::string::ToString::to_string)
            .collect();
        Self {
            denylist,
            ..Self::new(api, workspace_id)
        }
    }

    /// Override the denied tool names directly (testing / custom policies).
    #[cfg(test)]
    pub(crate) fn with_denylist<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.denylist = names.into_iter().map(Into::into).collect();
        self
    }

    /// Set the calling agent this server front-doors for (the spawn-time wiring
    /// point). Caller-aware tools attribute their actions to this id.
    #[must_use]
    pub fn with_caller_agent_id(mut self, caller: Option<AgentId>) -> Self {
        self.caller_agent_id = caller;
        self
    }

    /// Attach the trusted original endpoint context without granting access.
    /// Each request captures it before any transport queue or spawned dispatch.
    #[must_use]
    pub fn with_request_context(mut self, context: Arc<dyn McpRequestContext>) -> Self {
        self.request_context = Some(context);
        self
    }

    /// Route `host` frames through `router` before the local dispatch (the
    /// remote node's wiring point).
    #[must_use]
    pub fn with_frame_router(mut self, router: Arc<dyn HostFrameRouter>) -> Self {
        self.frame_router = Some(router);
        self
    }

    pub(crate) fn capture_request_context(&self) -> CapturedRequestContext {
        let caller = self
            .caller_agent_id
            .clone()
            .map(|agent_id| intent_core::Caller::Agent { agent_id })
            .or_else(intent_core::current_caller);
        CapturedRequestContext::capture_with_budget(
            caller,
            self.request_context.as_deref(),
            self.workspace_api_timeout
                .saturating_mul(2)
                .max(Duration::from_secs(120)),
        )
    }

    /// Opt in a verified immutable session to the optional transport sidecar.
    /// The source must independently admit each bound caller/context read; a
    /// matching session ID is only a delivery correlation check, not permission.
    /// No current runtime construction path enables this inactive integration.
    #[must_use]
    pub fn with_repository_guidance(
        mut self,
        session: &intent_core::AgentSession,
        source: Arc<dyn RepositoryGuidanceSource>,
    ) -> Self {
        self.repository_guidance = GuidanceBinding::new(
            session,
            &self.workspace_id,
            self.caller_agent_id.as_ref(),
            source,
        );
        self
    }

    /// Wire the daemon-wide turn-attachment registry (§7.1 deterministic
    /// attach). Registration only activates when a `caller_agent_id` is also
    /// set — the registry keys pending attachments by agent.
    #[must_use]
    pub fn with_turn_attachments(mut self, registry: Option<Arc<TurnAttachmentRegistry>>) -> Self {
        self.turn_attachments = registry;
        self
    }

    /// Capture the `[agentFeatures]` toggles for this bridge (the spawn-time
    /// wiring point — settings are read once at bridge creation so live
    /// sessions keep their original surface). Disabled features are pruned
    /// from the tool description and JS prelude and denied at dispatch.
    #[must_use]
    pub fn with_agent_features(mut self, features: AgentFeaturesSettings) -> Self {
        self.agent_features = features;
        self
    }

    /// Set the per-specialist delegation model options advertised in the
    /// `workspace_api` description (the spawn-time wiring point — resolved
    /// once at bridge creation, like `agent_features`). Pass only specialists
    /// that carry options; an empty list keeps the default description.
    #[must_use]
    pub fn with_specialist_model_options(
        mut self,
        options: Vec<tools::SpecialistModelOptions>,
    ) -> Self {
        self.specialist_model_options = options;
        self
    }

    /// Set the remote-placement discovery text appended to the
    /// `ws.agent.create` docs (the spawn-time wiring point). `None` — no
    /// configured execution node — keeps the default description.
    #[must_use]
    pub fn with_remote_placement_help(mut self, help: Option<String>) -> Self {
        self.remote_placement_help = help;
        self
    }

    /// Install `ws.agent.machineModels` even though this server's API does
    /// not serve `remoteMachines.models` itself (a remote agent's machine,
    /// whose `ws.agent.*` calls its backend answers).
    #[must_use]
    pub fn with_machine_models(mut self, machine_models: bool) -> Self {
        self.machine_models = machine_models;
        self
    }

    /// Mark this bridge as serving a sub-agent (the spawn-time wiring point —
    /// derived once at bridge creation from the session:
    /// `parent_agent_id.is_some() || is_background`). Sub-agent bridges prune
    /// `ws.app.question.*` from the tool description and JS prelude and deny
    /// it at dispatch with a redirect to the attention-request methods.
    #[must_use]
    pub fn with_sub_agent(mut self, is_sub_agent: bool) -> Self {
        self.is_sub_agent = is_sub_agent;
        self
    }

    /// Serve the compact `workspace_api` description from `tools/list` (the
    /// spawn-time wiring point for providers with
    /// `ProviderConfig::truncates_tool_descriptions`). The caller pairs this
    /// with [`Self::condensed_workspace_api_description`] appended to the
    /// system prompt so the reference survives client-side truncation.
    #[must_use]
    pub fn with_compact_tool_descriptions(mut self, compact: bool) -> Self {
        self.compact_tool_descriptions = compact;
        self
    }

    /// Mark this bridge as serving a plain-folder workspace (the spawn-time
    /// wiring point, read from the persisted `Workspace.plainFolder`): the
    /// `workspace_api` description in every variant (full, compact,
    /// condensed) leaves out the git and forge surfaces.
    #[must_use]
    pub fn with_plain_folder(mut self, plain_folder: bool) -> Self {
        self.plain_folder = plain_folder;
        self
    }

    /// Render the `workspace_api` text surfaces with `docs`, the session's
    /// harness version's (the spawn-time wiring point).
    #[must_use]
    pub fn with_workspace_api_docs(mut self, docs: &'static dyn WorkspaceApiDocs) -> Self {
        self.workspace_api_docs = docs;
        self
    }

    /// Whether the prelude installs `ws.agent.machineModels`: set on a
    /// remote machine whose head serves it, or the backend serves
    /// `remoteMachines.models` itself.
    pub(crate) fn installs_machine_models(&self) -> bool {
        self.machine_models || self.api.remote_machines_capability()
    }

    /// This bridge's captured spawn state, rendered by a docs version.
    fn render_docs<T>(&self, render: impl FnOnce(&WorkspaceApiDocsInputs<'_>) -> T) -> T {
        let features = self.effective_agent_features();
        render(&WorkspaceApiDocsInputs {
            is_chief: self.is_chief,
            features: &features,
            model_options: &self.specialist_model_options,
            is_sub_agent: self.is_sub_agent,
            plain_folder: self.plain_folder,
            remote_placement_help: self.remote_placement_help.as_deref(),
            truncating_provider: self.compact_tool_descriptions,
            capability_methods: if self.installs_machine_models() {
                &["agent.machineModels"]
            } else {
                &[]
            },
        })
    }

    /// The fully assembled `workspace_api` description for THIS bridge —
    /// chief-ness, effective `[agentFeatures]` gating (sub-agent question
    /// gate folded in), and specialist model options all applied — exactly
    /// what a non-truncating provider's `tools/list` serves on harness 1.0
    /// through 3.9.
    #[must_use]
    pub fn full_workspace_api_description(&self) -> String {
        self.render_docs(WorkspaceApiDocsV1::full)
    }

    /// The `workspace_api` description `tools/list` serves on THIS bridge:
    /// the compact variant for a provider that truncates tool descriptions,
    /// else [`Self::full_workspace_api_description`].
    #[must_use]
    pub fn workspace_api_tool_description(&self) -> String {
        self.render_docs(|inputs| self.workspace_api_docs.tool_description(inputs))
    }

    /// The `workspace_api` reference the session's system prompt carries,
    /// as this bridge's docs version renders it; `None` when the tool
    /// description carries everything.
    #[must_use]
    pub fn workspace_api_prompt_reference(&self) -> Option<String> {
        self.render_docs(|inputs| self.workspace_api_docs.prompt_reference(inputs))
    }

    /// The remote-placement text this bridge's `ws.agent` docs carry, if
    /// any: the machine list a prompt breakdown reports as its own section.
    #[must_use]
    pub fn remote_placement_help(&self) -> Option<&str> {
        self.remote_placement_help.as_deref()
    }

    /// The condensed `workspace_api` reference for THIS bridge — the same
    /// per-agent assembly as [`Self::full_workspace_api_description`]
    /// (chief-ness, gating, model options) with every API method line cut at
    /// its first summary sentence and continuation lines dropped (full docs
    /// stay reachable via `ws.help()`). Used by the spawn path to append the
    /// reference to the system prompt when `tools/list` serves the compact
    /// variant, on harness 1.0 through 3.9.
    #[must_use]
    pub fn condensed_workspace_api_description(&self) -> String {
        self.render_docs(WorkspaceApiDocsV1::condensed)
    }

    /// Override the wall-clock budget for one `workspace_api` invocation
    /// (testing) — compresses the 30s production default so timeout-path
    /// tests finish in milliseconds, or widens it for load-bound controls in
    /// other crates (the dev-only `test-hooks` feature).
    #[cfg(any(test, feature = "test-hooks"))]
    #[must_use]
    pub fn with_workspace_api_timeout(mut self, timeout: Duration) -> Self {
        self.workspace_api_timeout = timeout;
        self
    }

    /// The effective wall-clock budget for one `workspace_api` invocation
    /// (30s default, `INTENTD_WORKSPACE_API_TIMEOUT_MS` override, or the
    /// builder override above). The bridge derives its dispatch watchdog
    /// deadline from this so the two budgets can never cross (monorepo#2709).
    /// Public so other crates' load-bound controls can prove which budget the
    /// server they actually serve carries.
    #[must_use]
    pub fn workspace_api_timeout(&self) -> Duration {
        self.workspace_api_timeout
    }

    /// Whether `name` is denied for this agent.
    #[cfg(test)]
    pub(crate) fn is_denied(&self, name: &str) -> bool {
        self.denylist.contains(name)
    }

    /// The `[agentFeatures]` toggles as they apply to THIS bridge: a
    /// sub-agent bridge sees `structuredQuestions` forced off, so the
    /// description and prelude layers prune `ws.app.question.*` through the
    /// exact same machinery as the settings toggle (the surfaces cannot
    /// drift). The dispatch layer additionally checks `is_sub_agent` FIRST,
    /// so a raw `host({...})` frame gets the explicit top-level-only
    /// redirect error rather than a misleading "disabled in settings".
    fn effective_agent_features(&self) -> AgentFeaturesSettings {
        effective_agent_features(&self.agent_features, self.is_sub_agent, self.is_chief)
    }

    /// Names exposed to this caller, for provider-native policy configuration.
    #[must_use]
    pub fn available_tool_names(&self) -> Vec<&'static str> {
        self.available_tools()
            .into_iter()
            .map(|tool| tool.name)
            .collect()
    }

    /// The tool definitions exposed to this agent (full registry minus denylist).
    pub(crate) fn available_tools(&self) -> Vec<&'static ToolDef> {
        tools::all_tools(self.is_chief)
            .iter()
            .filter(|t| !self.denylist.contains(t.name))
            .collect()
    }

    /// Handle one MCP JSON-RPC message. Returns `Some(response)` for requests and
    /// `None` for notifications (port of `MCPServer.handleMessage`).
    ///
    /// The whole message runs as the bridge's caller agent — not just the
    /// `workspace_api` eval — so the service calls around it (output settings
    /// read, retired-caller guard, feature lookups) reach the fail-closed
    /// capability gates bound. The bridge listener dispatches every message
    /// on a fresh task, which would otherwise arrive unbound. A bridge with no
    /// caller agent leaves whatever caller the enclosing scope bound.
    pub async fn handle_message(&self, message: &Value) -> Option<Value> {
        let response = self
            .handle_message_response(message, false, self.capture_request_context())
            .await?;
        Some(response.into_direct().await.value)
    }

    pub(crate) async fn handle_message_for_bridge(
        &self,
        message: &Value,
        context: CapturedRequestContext,
    ) -> Option<BridgeResponse> {
        let response = self.handle_message_response(message, true, context).await?;
        Some(response.into_direct().await)
    }

    pub(crate) async fn handle_message_for_delivery(
        &self,
        message: &Value,
        context: CapturedRequestContext,
    ) -> Option<DeliveryResponse> {
        self.handle_message_response(message, true, context).await
    }

    async fn handle_message_response(
        &self,
        message: &Value,
        sidecar: bool,
        context: CapturedRequestContext,
    ) -> Option<DeliveryResponse> {
        let method = message.get("method").and_then(Value::as_str)?;
        let id = message.get("id").cloned()?;
        let handled = async {
            let value = self.handle_request(&id, method, message).await;
            let mut response = BridgeResponse::plain(value);
            if sidecar
                && method == "tools/call"
                && message.pointer("/params/name").and_then(Value::as_str) == Some("workspace_api")
                && response
                    .value
                    .pointer("/result/content")
                    .is_some_and(Value::is_array)
            {
                if let Some(binding) = &self.repository_guidance {
                    response.guidance_request =
                        binding.capture(&self.workspace_id, self.caller_agent_id.as_ref());
                    if let Some(request) = &mut response.guidance_request {
                        request.set_context(context.clone());
                    }
                }
            }
            response
        };
        let response = context.run(handled).await;
        Some(DeliveryResponse::from_context(response, &context))
    }

    async fn handle_request(&self, id: &Value, method: &str, message: &Value) -> Value {
        let modern_version = message
            .get("params")
            .and_then(|params| params.get("_meta"))
            .and_then(|meta| meta.get(META_PROTOCOL_VERSION))
            .and_then(Value::as_str);
        if let Some(requested) = modern_version {
            if !SUPPORTED_PROTOCOL_VERSIONS.contains(&requested) {
                return err_with_data(
                    id,
                    UNSUPPORTED_PROTOCOL_VERSION_CODE,
                    "Unsupported protocol version",
                    &json!({
                        "supported": SUPPORTED_PROTOCOL_VERSIONS,
                        "requested": requested,
                    }),
                );
            }
        }
        let is_modern = modern_version == Some(MCP_MODERN_PROTOCOL_VERSION);
        match method {
            "server/discover" => ok(id, self.discover_result()),
            "initialize" => ok(id, self.initialize_result()),
            "ping" => ok(id, json!({})),
            "tools/list" => {
                let mut result = self.list_tools_result();
                if is_modern {
                    self.stamp_modern_result(&mut result, true);
                }
                ok(id, result)
            }
            "tools/call" => {
                let mut response = self.call_tool(id, message.get("params")).await;
                if is_modern {
                    if let Some(result) = response.get_mut("result") {
                        self.stamp_modern_result(result, false);
                    }
                }
                response
            }
            other => err(id, -32601, &format!("Unknown method: {other}")),
        }
    }

    fn discover_result(&self) -> Value {
        json!({
            "resultType": "complete",
            "supportedVersions": SUPPORTED_PROTOCOL_VERSIONS,
            "capabilities": { "tools": { "listChanged": false } },
            "_meta": {
                META_SERVER_INFO: { "name": self.name, "version": self.version },
            },
            "ttlMs": 3_600_000,
            "cacheScope": "private",
        })
    }

    fn stamp_modern_result(&self, result: &mut Value, cacheable: bool) {
        let Some(obj) = result.as_object_mut() else {
            return;
        };
        obj.entry("resultType".to_string())
            .or_insert_with(|| json!("complete"));
        let meta = obj.entry("_meta".to_string()).or_insert_with(|| json!({}));
        if let Some(meta_obj) = meta.as_object_mut() {
            meta_obj.insert(
                META_SERVER_INFO.to_string(),
                json!({ "name": self.name, "version": self.version }),
            );
        }
        if cacheable {
            obj.entry("ttlMs".to_string())
                .or_insert_with(|| json!(3_600_000));
            obj.entry("cacheScope".to_string())
                .or_insert_with(|| json!("private"));
        }
    }

    fn initialize_result(&self) -> Value {
        json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": { "tools": { "listChanged": false } },
            "serverInfo": { "name": self.name, "version": self.version },
        })
    }

    fn list_tools_result(&self) -> Value {
        let tools: Vec<Value> = self
            .available_tools()
            .iter()
            .map(|t| {
                // `workspace_api` gets its description assembled per-bridge so
                // `[agentFeatures]` toggles captured at creation (with the
                // sub-agent question gate folded in) prune the disabled
                // surface and specialist `modelOptions` extend the delegate
                // docs; with all defaults on (and no options, top-level) the
                // assembled text is the static const unchanged. Bridges for
                // truncating providers serve the compact variant instead —
                // the condensed reference rides the system prompt
                // (`condensed_workspace_api_description`).
                let description = if t.name == "workspace_api" {
                    self.workspace_api_tool_description()
                } else {
                    t.description.to_string()
                };
                json!({
                    "name": t.name,
                    "description": description,
                    "inputSchema": t.schema(),
                })
            })
            .collect();
        json!({ "tools": tools })
    }

    async fn call_tool(&self, id: &Value, params: Option<&Value>) -> Value {
        let params = params.cloned().unwrap_or_else(|| json!({}));
        let Some(name) = params.get("name").and_then(Value::as_str) else {
            return err(id, -32602, "Missing tool name");
        };
        // After the WSAPI-8 cutover `workspace_api` is the only tool the
        // daemon registers or dispatches. Check registration BEFORE the
        // denylist so that legacy discrete names or agent-provider built-ins
        // that happen to also appear on the denylist surface the accurate
        // "Tool not found" error rather than the misleading
        // "Tool not available", and so that a future registry entry cannot
        // silently mis-dispatch through the JS-eval path below.
        if name != "workspace_api" {
            return err(id, -32602, &format!("Tool not found: {name}"));
        }
        if self.denylist.contains(name) {
            return err(id, -32602, &format!("Tool not available: {name}"));
        }
        let args = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));
        // The `workspace_api` input schema declares both `code` and `summary`
        // as required; `code` is validated inside `dispatch_workspace_api`,
        // and `summary` is enforced here so malformed calls fail with a clear
        // MCP error before we spin up the JS engine (reference parity with
        // the TS `workspace-js-api-tool`, which lists both as required).
        if !args.get("summary").is_some_and(Value::is_string) {
            return err(id, -32602, "`summary` is required and must be a string");
        }
        // `workspace_api` shapes its own MCP tool result (isError=true
        // text bodies for JS-side failures — reference parity with the TS
        // tool) instead of the discrete-tool `Ok(value) -> tool_content` map.
        ok(id, self.dispatch_workspace_api(&args).await)
    }
}

// By-value: callers hand over freshly built payloads.
#[expect(clippy::needless_pass_by_value)]
fn ok(id: &Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn err(id: &Value, code: i32, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

fn err_with_data(id: &Value, code: i32, message: &str, data: &Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message, "data": data } })
}

/// A bridge's `[agentFeatures]` with its sub-agent and Assistant gates
/// folded in.
pub(crate) fn effective_agent_features(
    configured: &AgentFeaturesSettings,
    is_sub_agent: bool,
    is_chief: bool,
) -> AgentFeaturesSettings {
    let mut features = configured.clone();
    if is_sub_agent {
        features.structured_questions = false;
        features.secret_requests = false;
    }
    // Secret requests (PROTOCOL §5.56) are usable only through
    // `ws.host.exec`, which the chief description never advertises.
    if !features.host_exec || is_chief {
        features.secret_requests = false;
    }
    features
}
