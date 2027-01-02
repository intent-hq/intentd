//! Mapping between ACP sessions and `intentd` workspaces/agents, plus interactive
//! mode and configuration option controls.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use agent_client_protocol::schema::v1::{
    AvailableCommand, AvailableCommandInput, Content, ContentBlock, ContentChunk, SessionConfigId,
    SessionConfigOption, SessionConfigOptionCategory, SessionConfigOptionValue,
    SessionConfigSelectGroup, SessionConfigSelectOption, SessionConfigSelectOptions, SessionInfo,
    SessionMode, SessionModeState, SessionUpdate, TextContent, ToolCall, ToolCallContent,
    ToolCallId, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields, ToolKind,
    UnstructuredCommandInput,
};
use anyhow::{bail, Context, Result};
use clap::Args;
use futures_util::future::join_all;
use serde_json::{json, Value};
use tokio::sync::Mutex;

use crate::daemon::DaemonClient;

/// How long provider and model catalog responses are cached on one `intentd-acp`
/// connection so ACP client model-discovery probe loops stay fast.
const CATALOG_CACHE_TTL: Duration = Duration::from_secs(60);

/// Per-provider timeout when querying `models.list` so one slow provider never
/// stalls `session/new` or model discovery.
const MODEL_LIST_TIMEOUT: Duration = Duration::from_secs(3);

/// CLI / environment defaults for newly created `intentd` agents.
#[derive(Debug, Clone, Default, Args)]
pub struct AgentDefaults {
    /// Target an existing Intent workspace ID instead of matching/creating by `cwd`.
    #[arg(long, env = "INTENTD_ACP_WORKSPACE", value_name = "WORKSPACE_ID")]
    pub workspace: Option<String>,

    /// Attach the first `session/new` to an existing Intent agent ID.
    #[arg(long, env = "INTENTD_ACP_AGENT", value_name = "AGENT_ID")]
    pub agent: Option<String>,

    /// Default provider for newly created agents (e.g. `claude-code`, `codex`, `auggie`, `pi`).
    #[arg(long, env = "INTENTD_ACP_PROVIDER", value_name = "PROVIDER")]
    pub provider: Option<String>,

    /// Default model ID for newly created agents.
    #[arg(long, env = "INTENTD_ACP_MODEL", value_name = "MODEL")]
    pub model: Option<String>,

    /// Default specialist ID for newly created agents.
    #[arg(long, env = "INTENTD_ACP_SPECIALIST", value_name = "SPECIALIST")]
    pub specialist: Option<String>,

    /// Default reasoning effort level for newly created agents.
    #[arg(long, env = "INTENTD_ACP_REASONING_EFFORT", value_name = "LEVEL")]
    pub reasoning_effort: Option<String>,

    /// Default per-agent permission policy (`allow`, `interactive`, `auto`, `deny`).
    #[arg(long, env = "INTENTD_ACP_PERMISSION_POLICY", value_name = "POLICY")]
    pub permission_policy: Option<String>,

    /// Display name for newly created Intent agents.
    #[arg(long, env = "INTENTD_ACP_AGENT_NAME", value_name = "NAME")]
    pub agent_name: Option<String>,
}

/// Live state for one ACP session backed by an `intentd` agent.
#[derive(Debug, Clone)]
pub struct SessionState {
    pub session_id: String,
    pub workspace_id: String,
    pub cwd: PathBuf,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub reasoning_effort: Option<String>,
    pub permission_policy: String,
    pub effort_levels: Vec<String>,
    pub turn_lock: Arc<Mutex<()>>,
    pub cancel_flag: Arc<AtomicBool>,
    pub created_here: bool,
    pub has_prompted: Arc<AtomicBool>,
}

/// Result of creating or loading an ACP session.
pub struct OpenedSession {
    pub state: SessionState,
    pub modes: SessionModeState,
    pub config_options: Vec<SessionConfigOption>,
    pub replay_updates: Vec<SessionUpdate>,
}

#[derive(Default)]
struct CatalogCache {
    providers: Option<(Instant, Vec<ProviderSummary>)>,
    models: HashMap<String, (Instant, Vec<ModelSummary>)>,
}

/// Thread-safe registry of ACP sessions active on this connection.
pub struct SessionStore {
    sessions: Mutex<HashMap<String, SessionState>>,
    claimed_initial_agent: AtomicBool,
    catalog: Mutex<CatalogCache>,
}

impl SessionStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
            claimed_initial_agent: AtomicBool::new(false),
            catalog: Mutex::new(CatalogCache::default()),
        }
    }

    pub async fn insert(&self, state: SessionState) {
        self.sessions
            .lock()
            .await
            .insert(state.session_id.clone(), state);
    }

    pub async fn get(&self, session_id: &str) -> Option<SessionState> {
        self.sessions.lock().await.get(session_id).cloned()
    }

    pub async fn update(&self, state: SessionState) {
        self.sessions
            .lock()
            .await
            .insert(state.session_id.clone(), state);
    }

    /// Return `(agent_id, workspace_id)` for every session created via
    /// `session/new` on this connection that never received a prompt.
    pub async fn unprompted_sessions(&self) -> Vec<(String, String)> {
        self.sessions
            .lock()
            .await
            .values()
            .filter(|s| s.created_here && !s.has_prompted.load(Ordering::SeqCst))
            .map(|s| (s.session_id.clone(), s.workspace_id.clone()))
            .collect()
    }

    fn take_initial_agent<'a>(&self, defaults: &'a AgentDefaults) -> Option<&'a str> {
        let agent = non_empty(defaults.agent.as_deref())?;
        if self.claimed_initial_agent.swap(true, Ordering::SeqCst) {
            None
        } else {
            Some(agent)
        }
    }
}

impl Default for SessionStore {
    fn default() -> Self {
        Self::new()
    }
}

/// Valid permission modes mapped onto `intentd`'s per-agent `permissionPolicy`.
pub const PERMISSION_MODES: [(&str, &str, &str); 4] = [
    (
        "allow",
        "Auto-approve",
        "Allow all tool actions without prompting",
    ),
    (
        "interactive",
        "Ask permission",
        "Prompt for approval before running tools",
    ),
    (
        "auto",
        "Auto by risk",
        "Allow low-risk actions; deny medium and high risk",
    ),
    ("deny", "Deny all", "Deny all tool permission requests"),
];

/// Build ACP `SessionModeState` for a permission policy.
#[must_use]
pub fn build_mode_state(current_policy: &str) -> SessionModeState {
    let current = normalize_policy(current_policy);
    let modes = PERMISSION_MODES
        .iter()
        .map(|(id, name, desc)| SessionMode::new(*id, *name).description((*desc).to_owned()))
        .collect();
    SessionModeState::new(current, modes)
}

/// Build the slash commands advertised via `available_commands_update`.
#[must_use]
pub fn available_commands(daemon: &DaemonClient) -> Vec<AvailableCommand> {
    let mut commands = Vec::new();
    if daemon.has_capability("agentCompact") {
        commands.push(AvailableCommand::new(
            "compact",
            "Compact the Intent agent's conversation context",
        ));
    }
    commands.push(
        AvailableCommand::new("goal", "Set, show, or clear the agent's conversation goal").input(
            AvailableCommandInput::Unstructured(UnstructuredCommandInput::new(
                "goal text (or 'clear')",
            )),
        ),
    );
    commands.push(AvailableCommand::new(
        "status",
        "Show the linked Intent workspace, branch, agent, and active configuration",
    ));
    commands
}

/// Create a new ACP session by reusing a matching `cwd` workspace (or creating
/// a non-isolated workspace with `skipIsolation: true`) and creating an agent.
///
/// # Errors
///
/// Returns an error if workspace discovery/creation or agent creation fails.
pub async fn create_session(
    daemon: &DaemonClient,
    store: &SessionStore,
    cwd: &Path,
    defaults: &AgentDefaults,
) -> Result<OpenedSession> {
    if let Some(agent_id) = store.take_initial_agent(defaults) {
        return load_session(daemon, store, agent_id, Some(cwd), false, defaults).await;
    }

    let workspace_id =
        resolve_or_create_workspace(daemon, cwd, non_empty(defaults.workspace.as_deref())).await?;

    let mut params = json!({ "workspaceId": workspace_id });
    if let Some(name) = non_empty(defaults.agent_name.as_deref()) {
        params["name"] = json!(name);
        params["nameExplicitlySet"] = json!(true);
    }
    if let Some(provider) = non_empty(defaults.provider.as_deref()) {
        params["provider"] = json!(provider);
    }
    if let Some(model) = non_empty(defaults.model.as_deref()) {
        params["model"] = json!(model);
    }
    if let Some(specialist) = non_empty(defaults.specialist.as_deref()) {
        params["specialistId"] = json!(specialist);
    }
    if let Some(effort) = non_empty(defaults.reasoning_effort.as_deref()) {
        params["reasoningEffort"] = json!(effort);
    }

    let created = daemon
        .call("agent.create", params)
        .await
        .context("agent.create failed")?;
    let mut agent = created
        .get("agent")
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("agent.create response missing `agent`"))?;

    let agent_id = agent["id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("agent.create response missing `agent.id`"))?
        .to_owned();

    if let Some(policy) = non_empty(defaults.permission_policy.as_deref()) {
        let normalized = validate_policy(policy)?;
        daemon
            .call(
                "agent.update",
                json!({
                    "agentId": agent_id,
                    "workspaceId": workspace_id,
                    "changes": { "permissionPolicy": normalized },
                }),
            )
            .await
            .context("failed to apply --permission-policy")?;
        if let Ok(refreshed) = daemon
            .call(
                "agent.get",
                json!({ "agentId": agent_id, "workspaceId": workspace_id }),
            )
            .await
        {
            if let Some(a) = refreshed.get("agent") {
                agent = a.clone();
            }
        }
    }

    let state = session_from_agent(&agent, workspace_id, cwd.to_path_buf(), true);
    store.insert(state.clone()).await;

    let modes = build_mode_state(&state.permission_policy);
    let config_options = build_config_options(daemon, store, &state, defaults).await;

    Ok(OpenedSession {
        state,
        modes,
        config_options,
        replay_updates: Vec::new(),
    })
}

/// Load an existing `intentd` agent by ID and optionally replay its persisted
/// conversation history as ACP `SessionUpdate`s.
///
/// # Errors
///
/// Returns an error if the agent does not exist or cannot be read.
pub async fn load_session(
    daemon: &DaemonClient,
    store: &SessionStore,
    session_id: &str,
    fallback_cwd: Option<&Path>,
    replay_history: bool,
    defaults: &AgentDefaults,
) -> Result<OpenedSession> {
    let fetched = daemon
        .call("agent.get", json!({ "agentId": session_id }))
        .await
        .with_context(|| format!("agent.get failed for {session_id}"))?;
    let agent = fetched
        .get("agent")
        .ok_or_else(|| anyhow::anyhow!("agent.get response missing `agent`"))?;
    let workspace_id = agent["workspaceId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("agent {session_id} missing workspaceId"))?
        .to_owned();

    let cwd = resolve_workspace_cwd(daemon, &workspace_id)
        .await
        .or_else(|| fallback_cwd.map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."));

    let state = session_from_agent(agent, workspace_id.clone(), cwd, false);
    store.insert(state.clone()).await;

    let replay_updates = if replay_history {
        load_conversation_replay(daemon, session_id, &workspace_id).await
    } else {
        Vec::new()
    };

    let modes = build_mode_state(&state.permission_policy);
    let config_options = build_config_options(daemon, store, &state, defaults).await;

    Ok(OpenedSession {
        state,
        modes,
        config_options,
        replay_updates,
    })
}

/// List existing `intentd` top-level agents as ACP [`SessionInfo`] entries,
/// optionally filtered to workspaces matching `cwd_filter`.
///
/// # Errors
///
/// Returns an error if `workspace.list` fails.
pub async fn list_sessions(
    daemon: &DaemonClient,
    cwd_filter: Option<&Path>,
) -> Result<Vec<SessionInfo>> {
    let workspaces = fetch_active_workspaces(daemon).await?;
    let normalized_filter = cwd_filter.map(normalize_path);

    let mut out = Vec::new();
    for ws in &workspaces {
        let Some(ws_id) = ws["id"].as_str() else {
            continue;
        };
        let Some(ws_path) = workspace_effective_path(ws) else {
            continue;
        };
        if let Some(ref filter) = normalized_filter {
            if !workspace_matches_path(ws, filter) {
                continue;
            }
        }
        let Ok(agents_res) = daemon
            .call(
                "agent.list",
                json!({
                    "workspaceId": ws_id,
                    "scope": "topLevel",
                }),
            )
            .await
        else {
            continue;
        };
        let Some(agents) = agents_res["agents"].as_array() else {
            continue;
        };
        let ws_title = ws["title"].as_str().unwrap_or("");
        for agent in agents {
            let Some(agent_id) = agent["id"].as_str() else {
                continue;
            };
            let name = agent["name"].as_str().unwrap_or(agent_id);
            let title = if ws_title.is_empty() {
                name.to_owned()
            } else {
                format!("{ws_title} — {name}")
            };
            let updated_at = agent["lastActivity"]
                .as_str()
                .or_else(|| agent["updatedAt"].as_str())
                .map(str::to_owned);
            let info = SessionInfo::new(agent_id.to_owned(), PathBuf::from(&ws_path))
                .title(title)
                .updated_at(updated_at);
            out.push(info);
        }
    }
    Ok(out)
}

/// Apply `session/set_mode` by updating the agent's `permissionPolicy` in `intentd`.
///
/// # Errors
///
/// Returns an error if `mode_id` is unsupported or `agent.update` fails.
pub async fn set_mode(
    daemon: &DaemonClient,
    store: &SessionStore,
    session_id: &str,
    mode_id: &str,
    defaults: &AgentDefaults,
) -> Result<(SessionState, Vec<SessionConfigOption>)> {
    let policy = validate_policy(mode_id)?;
    let mut session = ensure_session(daemon, store, session_id, defaults).await?;
    daemon
        .call(
            "agent.update",
            json!({
                "agentId": session.session_id,
                "workspaceId": session.workspace_id,
                "changes": { "permissionPolicy": policy },
            }),
        )
        .await
        .context("agent.update(permissionPolicy) failed")?;
    session.permission_policy = policy.to_owned();
    store.update(session.clone()).await;
    let config_options = build_config_options(daemon, store, &session, defaults).await;
    Ok((session, config_options))
}

/// Apply `session/set_config_option` (`mode`, `provider`, `model`, `thought_level`).
///
/// Returns the updated session state, the full refreshed `config_options` list,
/// and `Some(mode_id)` when the mode itself changed so the caller can also emit
/// a `current_mode_update` notification.
///
/// # Errors
///
/// Returns an error if the config ID or value is invalid, or if the daemon RPC fails.
pub async fn set_config_option(
    daemon: &DaemonClient,
    store: &SessionStore,
    session_id: &str,
    config_id: &str,
    value: &SessionConfigOptionValue,
    defaults: &AgentDefaults,
) -> Result<(SessionState, Vec<SessionConfigOption>, Option<String>)> {
    let raw_val = value
        .as_value_id()
        .map(|v| v.0.as_ref())
        .ok_or_else(|| anyhow::anyhow!("config option `{config_id}` requires a string value"))?;

    match config_id {
        "mode" => {
            let (state, opts) = set_mode(daemon, store, session_id, raw_val, defaults).await?;
            let mode = state.permission_policy.clone();
            Ok((state, opts, Some(mode)))
        }
        "provider" => {
            let mut session = ensure_session(daemon, store, session_id, defaults).await?;
            let provider_id = raw_val.trim();
            if provider_id.is_empty() {
                bail!("provider value cannot be empty");
            }
            let models = fetch_models_for_provider(daemon, store, provider_id).await;
            let chosen_model = models
                .iter()
                .find(|m| m.is_default)
                .or_else(|| models.first())
                .map_or_else(|| "default".to_owned(), |m| m.id.clone());
            daemon
                .call(
                    "agent.setModel",
                    json!({
                        "workspaceId": session.workspace_id,
                        "agentId": session.session_id,
                        "modelId": chosen_model,
                        "providerId": provider_id,
                    }),
                )
                .await
                .with_context(|| format!("agent.setModel failed for provider `{provider_id}`"))?;
            refresh_session_from_daemon(daemon, &mut session).await;
            if session.provider.is_none() {
                session.provider = Some(provider_id.to_owned());
            }
            store.update(session.clone()).await;
            let opts = build_config_options(daemon, store, &session, defaults).await;
            Ok((session, opts, None))
        }
        "model" => {
            let (state, opts) = set_model(daemon, store, session_id, raw_val, defaults).await?;
            Ok((state, opts, None))
        }
        "thought_level" => {
            let mut session = ensure_session(daemon, store, session_id, defaults).await?;
            let effort_value = if raw_val.eq_ignore_ascii_case("default") || raw_val.is_empty() {
                Value::Null
            } else {
                Value::String(raw_val.to_owned())
            };
            daemon
                .call(
                    "agent.update",
                    json!({
                        "agentId": session.session_id,
                        "workspaceId": session.workspace_id,
                        "changes": { "reasoningEffort": effort_value },
                    }),
                )
                .await
                .context("agent.update(reasoningEffort) failed")?;
            refresh_session_from_daemon(daemon, &mut session).await;
            store.update(session.clone()).await;
            let opts = build_config_options(daemon, store, &session, defaults).await;
            Ok((session, opts, None))
        }
        other => bail!("unknown session config option `{other}`"),
    }
}

/// Apply a model switch (used by both `session/set_config_option(model)` and
/// the legacy `session/set_model` method). Accepts either bare `model_id` or
/// `provider:model_id`.
///
/// # Errors
///
/// Returns an error if the session cannot be found or `agent.setModel` fails.
pub async fn set_model(
    daemon: &DaemonClient,
    store: &SessionStore,
    session_id: &str,
    model_spec: &str,
    defaults: &AgentDefaults,
) -> Result<(SessionState, Vec<SessionConfigOption>)> {
    let mut session = ensure_session(daemon, store, session_id, defaults).await?;
    let trimmed = model_spec.trim();
    if trimmed.is_empty() {
        bail!("modelId cannot be empty");
    }

    let providers = fetch_visible_providers(daemon, store).await;
    let (provider_id, model_id) = match trimmed.split_once(':') {
        Some((prefix, rest))
            if !prefix.is_empty()
                && !rest.is_empty()
                && (providers.iter().any(|p| p.id == prefix)
                    || session.provider.as_deref() == Some(prefix)
                    || prefix == "mock") =>
        {
            (Some(prefix.to_owned()), rest.to_owned())
        }
        _ => (session.provider.clone(), trimmed.to_owned()),
    };

    let mut params = json!({
        "workspaceId": session.workspace_id,
        "agentId": session.session_id,
        "modelId": model_id,
    });
    if let Some(ref prov) = provider_id {
        params["providerId"] = json!(prov);
    }

    daemon
        .call("agent.setModel", params)
        .await
        .with_context(|| format!("agent.setModel failed for `{trimmed}`"))?;
    refresh_session_from_daemon(daemon, &mut session).await;
    store.update(session.clone()).await;
    let opts = build_config_options(daemon, store, &session, defaults).await;
    Ok((session, opts))
}

/// Ensure a session is loaded in `store`, falling back to `agent.get` if the
/// client addresses an existing daemon agent ID directly.
///
/// # Errors
///
/// Returns an error if the session is unknown to both the store and `intentd`.
pub async fn ensure_session(
    daemon: &DaemonClient,
    store: &SessionStore,
    session_id: &str,
    defaults: &AgentDefaults,
) -> Result<SessionState> {
    if let Some(existing) = store.get(session_id).await {
        return Ok(existing);
    }
    let opened = load_session(daemon, store, session_id, None, false, defaults).await?;
    Ok(opened.state)
}

/// Build the full list of ACP `SessionConfigOption`s for `session`:
/// `mode`, `provider`, `model`, and (when available) `thought_level`.
pub async fn build_config_options(
    daemon: &DaemonClient,
    store: &SessionStore,
    session: &SessionState,
    defaults: &AgentDefaults,
) -> Vec<SessionConfigOption> {
    let mut options = Vec::new();

    // 1. Permission mode
    let mode_choices: Vec<SessionConfigSelectOption> = PERMISSION_MODES
        .iter()
        .map(|(id, name, desc)| {
            SessionConfigSelectOption::new(*id, *name).description((*desc).to_owned())
        })
        .collect();
    options.push(
        SessionConfigOption::select(
            SessionConfigId::new("mode"),
            "Permission Mode",
            normalize_policy(&session.permission_policy),
            mode_choices,
        )
        .category(SessionConfigOptionCategory::Mode)
        .description("Controls how tool permission requests are handled".to_owned()),
    );

    // 2. Provider selector
    let providers = fetch_visible_providers(daemon, store).await;
    let current_provider = session
        .provider
        .clone()
        .or_else(|| providers.first().map(|p| p.id.clone()));

    if !providers.is_empty() {
        let mut provider_choices: Vec<SessionConfigSelectOption> = providers
            .iter()
            .map(|p| SessionConfigSelectOption::new(p.id.clone(), p.display_name.clone()))
            .collect();
        let current_val = current_provider
            .clone()
            .unwrap_or_else(|| providers[0].id.clone());
        if !providers.iter().any(|p| p.id == current_val) {
            provider_choices.push(SessionConfigSelectOption::new(
                current_val.clone(),
                current_val.clone(),
            ));
        }
        options.push(
            SessionConfigOption::select(
                SessionConfigId::new("provider"),
                "Provider",
                current_val,
                provider_choices,
            )
            .category(SessionConfigOptionCategory::ModelConfig)
            .description("Underlying AI provider run by intentd".to_owned()),
        );
    }

    // 3. Model selector (grouped across providers when --provider is unpinned so
    // ACP clients like Pi expose every configured intentd provider in `/model`).
    let pinned_provider = non_empty(defaults.provider.as_deref()).is_some();
    let (model_option, active_effort_levels) = build_model_config_option(
        daemon,
        store,
        session,
        &providers,
        current_provider.as_deref(),
        pinned_provider,
    )
    .await;
    options.push(model_option);

    // 4. Reasoning effort / thought level selector
    if !active_effort_levels.is_empty() || session.reasoning_effort.is_some() {
        let mut effort_choices = vec![SessionConfigSelectOption::new("default", "Default")];
        for level in &active_effort_levels {
            if !effort_choices.iter().any(|o| o.value.0.as_ref() == level) {
                effort_choices.push(SessionConfigSelectOption::new(
                    level.clone(),
                    capitalize(level),
                ));
            }
        }
        let current_effort = session
            .reasoning_effort
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "default".to_owned());
        if !effort_choices
            .iter()
            .any(|o| o.value.0.as_ref() == current_effort)
        {
            effort_choices.push(SessionConfigSelectOption::new(
                current_effort.clone(),
                capitalize(&current_effort),
            ));
        }
        options.push(
            SessionConfigOption::select(
                SessionConfigId::new("thought_level"),
                "Reasoning Effort",
                current_effort,
                effort_choices,
            )
            .category(SessionConfigOptionCategory::ThoughtLevel)
            .description("Reasoning depth / thinking effort".to_owned()),
        );
    }

    options
}

async fn build_model_config_option(
    daemon: &DaemonClient,
    store: &SessionStore,
    session: &SessionState,
    providers: &[ProviderSummary],
    current_provider: Option<&str>,
    pinned_provider: bool,
) -> (SessionConfigOption, Vec<String>) {
    let mut active_effort_levels = session.effort_levels.clone();

    if !pinned_provider && providers.len() > 1 {
        let mut targets: Vec<ProviderSummary> = providers.to_vec();
        if let Some(cur) = current_provider {
            if !targets.iter().any(|p| p.id == cur) {
                targets.push(ProviderSummary {
                    id: cur.to_owned(),
                    display_name: cur.to_owned(),
                });
            }
        }

        let fetched = join_all(targets.iter().map(|p| async move {
            let list = fetch_models_for_provider(daemon, store, &p.id).await;
            (p.clone(), list)
        }))
        .await;

        let non_empty_count = fetched.iter().filter(|(_, m)| !m.is_empty()).count();
        if non_empty_count > 1
            || (non_empty_count == 1
                && fetched
                    .iter()
                    .any(|(p, m)| !m.is_empty() && Some(p.id.as_str()) != current_provider))
        {
            let cur_prov = current_provider
                .map(str::to_owned)
                .or_else(|| {
                    fetched
                        .iter()
                        .find(|(_, m)| !m.is_empty())
                        .map(|(p, _)| p.id.clone())
                })
                .unwrap_or_else(|| "default".to_owned());

            let cur_prov_models = fetched
                .iter()
                .find(|(p, _)| p.id == cur_prov)
                .map_or(&[][..], |(_, m)| m.as_slice());

            let cur_model = session
                .model
                .clone()
                .or_else(|| {
                    cur_prov_models
                        .iter()
                        .find(|m| m.is_default)
                        .map(|m| m.id.clone())
                })
                .or_else(|| cur_prov_models.first().map(|m| m.id.clone()))
                .unwrap_or_else(|| "default".to_owned());

            if active_effort_levels.is_empty() {
                if let Some(found) = cur_prov_models.iter().find(|m| m.id == cur_model) {
                    active_effort_levels.clone_from(&found.effort_levels);
                }
            }

            let current_qualified = format!("{cur_prov}:{cur_model}");
            let mut groups: Vec<SessionConfigSelectGroup> = Vec::new();
            let mut has_current = false;

            for (prov, list) in fetched {
                if list.is_empty() {
                    continue;
                }
                let mut group_opts: Vec<SessionConfigSelectOption> = list
                    .into_iter()
                    .map(|m| {
                        let qualified = format!("{}:{}", prov.id, m.id);
                        if qualified == current_qualified {
                            has_current = true;
                        }
                        let mut opt = SessionConfigSelectOption::new(qualified, m.name);
                        if let Some(desc) = m.description {
                            opt = opt.description(desc);
                        }
                        opt
                    })
                    .collect();
                if prov.id == cur_prov && !has_current {
                    group_opts.insert(
                        0,
                        SessionConfigSelectOption::new(
                            current_qualified.clone(),
                            cur_model.clone(),
                        ),
                    );
                    has_current = true;
                }
                groups.push(SessionConfigSelectGroup::new(
                    prov.id,
                    prov.display_name,
                    group_opts,
                ));
            }

            if !has_current {
                groups.insert(
                    0,
                    SessionConfigSelectGroup::new(
                        cur_prov.clone(),
                        cur_prov,
                        vec![SessionConfigSelectOption::new(
                            current_qualified.clone(),
                            cur_model,
                        )],
                    ),
                );
            }

            let option = SessionConfigOption::select(
                SessionConfigId::new("model"),
                "Model",
                current_qualified,
                SessionConfigSelectOptions::Grouped(groups),
            )
            .category(SessionConfigOptionCategory::Model)
            .description("Model used by the Intent agent".to_owned());
            return (option, active_effort_levels);
        }
    }

    let models = match current_provider {
        Some(prov) => fetch_models_for_provider(daemon, store, prov).await,
        None => Vec::new(),
    };
    let mut selectable_models: Vec<SessionConfigSelectOption> = models
        .iter()
        .map(|m| {
            let mut opt = SessionConfigSelectOption::new(m.id.clone(), m.name.clone());
            if let Some(ref desc) = m.description {
                opt = opt.description(desc.clone());
            }
            opt
        })
        .collect();
    let current_model = session
        .model
        .clone()
        .or_else(|| models.iter().find(|m| m.is_default).map(|m| m.id.clone()))
        .or_else(|| models.first().map(|m| m.id.clone()))
        .unwrap_or_else(|| "default".to_owned());
    if !selectable_models
        .iter()
        .any(|o| o.value.0.as_ref() == current_model)
    {
        selectable_models.insert(
            0,
            SessionConfigSelectOption::new(current_model.clone(), current_model.clone()),
        );
    }
    if active_effort_levels.is_empty() {
        if let Some(found) = models.iter().find(|m| m.id == current_model) {
            active_effort_levels.clone_from(&found.effort_levels);
        }
    }
    let option = SessionConfigOption::select(
        SessionConfigId::new("model"),
        "Model",
        current_model,
        selectable_models,
    )
    .category(SessionConfigOptionCategory::Model)
    .description("Model used by the Intent agent".to_owned());
    (option, active_effort_levels)
}

#[derive(Clone)]
struct ProviderSummary {
    id: String,
    display_name: String,
}

#[derive(Clone)]
struct ModelSummary {
    id: String,
    name: String,
    description: Option<String>,
    effort_levels: Vec<String>,
    is_default: bool,
}

async fn fetch_visible_providers(
    daemon: &DaemonClient,
    store: &SessionStore,
) -> Vec<ProviderSummary> {
    {
        let cache = store.catalog.lock().await;
        if let Some((fetched_at, ref cached)) = cache.providers {
            if fetched_at.elapsed() < CATALOG_CACHE_TTL {
                return cached.clone();
            }
        }
    }

    let Ok(res) = daemon
        .call_with_timeout("providers.catalog", json!({}), MODEL_LIST_TIMEOUT)
        .await
    else {
        return Vec::new();
    };
    let Some(arr) = res["providers"].as_array() else {
        return Vec::new();
    };
    let list: Vec<ProviderSummary> = arr
        .iter()
        .filter(|p| p["visible"].as_bool().unwrap_or(false))
        .filter_map(|p| {
            let id = p["id"].as_str()?.to_owned();
            let display_name = p["displayName"]
                .as_str()
                .or_else(|| p["shortName"].as_str())
                .unwrap_or(&id)
                .to_owned();
            Some(ProviderSummary { id, display_name })
        })
        .collect();

    store.catalog.lock().await.providers = Some((Instant::now(), list.clone()));
    list
}

async fn fetch_models_for_provider(
    daemon: &DaemonClient,
    store: &SessionStore,
    provider_id: &str,
) -> Vec<ModelSummary> {
    {
        let cache = store.catalog.lock().await;
        if let Some((fetched_at, cached)) = cache.models.get(provider_id) {
            if fetched_at.elapsed() < CATALOG_CACHE_TTL {
                return cached.clone();
            }
        }
    }

    let Ok(res) = daemon
        .call_with_timeout(
            "models.list",
            json!({ "providerId": provider_id, "forceRefresh": false }),
            MODEL_LIST_TIMEOUT,
        )
        .await
    else {
        return Vec::new();
    };
    let Some(arr) = res["models"].as_array() else {
        return Vec::new();
    };
    let list: Vec<ModelSummary> = arr
        .iter()
        .filter_map(|m| {
            let id = m["id"].as_str()?.to_owned();
            let name = m["name"].as_str().unwrap_or(&id).to_owned();
            let description = m["description"].as_str().map(str::to_owned);
            let effort_levels = m["effortLevels"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            let is_default = m["isDefault"].as_bool().unwrap_or(false);
            Some(ModelSummary {
                id,
                name,
                description,
                effort_levels,
                is_default,
            })
        })
        .collect();

    store
        .catalog
        .lock()
        .await
        .models
        .insert(provider_id.to_owned(), (Instant::now(), list.clone()));
    list
}

async fn resolve_or_create_workspace(
    daemon: &DaemonClient,
    cwd: &Path,
    explicit_workspace: Option<&str>,
) -> Result<String> {
    if let Some(ws_id) = explicit_workspace {
        daemon
            .call("workspace.get", json!({ "workspaceId": ws_id }))
            .await
            .with_context(|| format!("workspace `{ws_id}` not found on intentd"))?;
        return Ok(ws_id.to_owned());
    }

    let target_norm = normalize_path(cwd);
    let workspaces = fetch_active_workspaces(daemon).await?;
    if let Some(matched) = workspaces
        .iter()
        .find(|ws| workspace_matches_path(ws, &target_norm))
    {
        if let Some(id) = matched["id"].as_str() {
            return Ok(id.to_owned());
        }
    }

    let cwd_str = cwd.to_string_lossy().into_owned();
    let title = cwd
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let mut create_params = json!({
        "repositoryPath": cwd_str,
        "skipIsolation": true,
    });
    if let Some(t) = title {
        create_params["title"] = json!(t);
    }

    let created = daemon
        .call("workspace.create", create_params)
        .await
        .with_context(|| format!("workspace.create failed for cwd `{}`", cwd.display()))?;
    let ws_id = created
        .pointer("/workspace/id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("workspace.create response missing `workspace.id`"))?;
    Ok(ws_id.to_owned())
}

async fn fetch_active_workspaces(daemon: &DaemonClient) -> Result<Vec<Value>> {
    let mut all = Vec::new();
    let mut next_token: Option<String> = None;
    loop {
        let mut params = json!({
            "includeArchived": false,
            "includeRetired": false,
        });
        if let Some(ref tok) = next_token {
            params["nextToken"] = json!(tok);
        }
        let res = daemon
            .call("workspace.list", params)
            .await
            .context("workspace.list failed")?;
        if let Some(arr) = res["workspaces"].as_array() {
            all.extend(arr.iter().cloned());
        }
        next_token = res["nextToken"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        if next_token.is_none() {
            break;
        }
    }
    Ok(all)
}

async fn resolve_workspace_cwd(daemon: &DaemonClient, workspace_id: &str) -> Option<PathBuf> {
    let res = daemon
        .call("workspace.get", json!({ "workspaceId": workspace_id }))
        .await
        .ok()?;
    let ws = res.get("workspace")?;
    workspace_effective_path(ws).map(PathBuf::from)
}

fn workspace_effective_path(ws: &Value) -> Option<String> {
    for key in ["worktreePath", "path", "repositoryPath"] {
        if let Some(p) = ws[key].as_str().map(str::trim).filter(|s| !s.is_empty()) {
            return Some(p.to_owned());
        }
    }
    None
}

fn workspace_matches_path(ws: &Value, normalized_target: &str) -> bool {
    for key in ["worktreePath", "path", "repositoryPath"] {
        if let Some(raw) = ws[key].as_str().map(str::trim).filter(|s| !s.is_empty()) {
            if normalize_path(Path::new(raw)) == normalized_target {
                return true;
            }
        }
    }
    false
}

/// Normalize a path for comparison across local and remote hosts.
/// Canonicalizes when the path exists locally, and trims trailing separators.
#[must_use]
pub fn normalize_path(path: &Path) -> String {
    let resolved = intent_core::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let s = resolved.to_string_lossy();
    let trimmed = s.trim_end_matches(['/', '\\']);
    if trimmed.is_empty() {
        s.into_owned()
    } else {
        trimmed.to_owned()
    }
}

fn session_from_agent(
    agent: &Value,
    workspace_id: String,
    cwd: PathBuf,
    created_here: bool,
) -> SessionState {
    let session_id = agent["id"].as_str().unwrap_or_default().to_owned();
    let provider = agent["provider"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let model = agent["model"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let reasoning_effort = agent["reasoningEffort"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let permission_policy = agent["effectivePermissionPolicy"]
        .as_str()
        .or_else(|| agent["permissionPolicy"].as_str())
        .map_or_else(|| "allow".to_owned(), |p| normalize_policy(p).to_owned());
    let effort_levels = agent["effortLevels"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();

    SessionState {
        session_id,
        workspace_id,
        cwd,
        provider,
        model,
        reasoning_effort,
        permission_policy,
        effort_levels,
        turn_lock: Arc::new(Mutex::new(())),
        cancel_flag: Arc::new(AtomicBool::new(false)),
        created_here,
        has_prompted: Arc::new(AtomicBool::new(false)),
    }
}

async fn refresh_session_from_daemon(daemon: &DaemonClient, session: &mut SessionState) {
    let Ok(res) = daemon
        .call(
            "agent.get",
            json!({
                "agentId": session.session_id,
                "workspaceId": session.workspace_id,
            }),
        )
        .await
    else {
        return;
    };
    let Some(agent) = res.get("agent") else {
        return;
    };
    let updated = session_from_agent(
        agent,
        session.workspace_id.clone(),
        session.cwd.clone(),
        session.created_here,
    );
    session.provider = updated.provider;
    session.model = updated.model;
    session.reasoning_effort = updated.reasoning_effort;
    session.permission_policy = updated.permission_policy;
    session.effort_levels = updated.effort_levels;
}

async fn load_conversation_replay(
    daemon: &DaemonClient,
    agent_id: &str,
    workspace_id: &str,
) -> Vec<SessionUpdate> {
    let Ok(res) = daemon
        .call(
            "agent.getConversation",
            json!({
                "agentId": agent_id,
                "workspaceId": workspace_id,
                "limit": 200,
            }),
        )
        .await
    else {
        return Vec::new();
    };
    let Some(messages) = res["messages"].as_array() else {
        return Vec::new();
    };

    let mut updates = Vec::new();
    for msg in messages {
        let role = msg["role"].as_str().unwrap_or("");
        let blocks = msg["contentBlocks"]
            .as_array()
            .or_else(|| msg["content"].as_array());
        if let Some(blocks) = blocks {
            for block in blocks {
                let kind = block["type"].as_str().unwrap_or("");
                match (role, kind) {
                    ("user", "text") => {
                        if let Some(text) = block["text"].as_str().filter(|s| !s.is_empty()) {
                            updates.push(SessionUpdate::UserMessageChunk(ContentChunk::new(
                                ContentBlock::Text(TextContent::new(text)),
                            )));
                        }
                    }
                    ("assistant", "text") => {
                        if let Some(text) = block["text"].as_str().filter(|s| !s.is_empty()) {
                            updates.push(SessionUpdate::AgentMessageChunk(ContentChunk::new(
                                ContentBlock::Text(TextContent::new(text)),
                            )));
                        }
                    }
                    ("assistant", "thinking") => {
                        if let Some(text) = block["text"].as_str().filter(|s| !s.is_empty()) {
                            updates.push(SessionUpdate::AgentThoughtChunk(ContentChunk::new(
                                ContentBlock::Text(TextContent::new(text)),
                            )));
                        }
                    }
                    ("assistant", "tool_use") => {
                        updates.push(SessionUpdate::ToolCall(tool_call_from_block(block)));
                    }
                    ("assistant", "tool_result") => {
                        if let Some(update) = tool_result_update_from_block(block) {
                            updates.push(SessionUpdate::ToolCallUpdate(update));
                        }
                    }
                    _ => {}
                }
            }
        } else if let Some(text) = msg["content"].as_str().filter(|s| !s.is_empty()) {
            match role {
                "user" => updates.push(SessionUpdate::UserMessageChunk(ContentChunk::new(
                    ContentBlock::Text(TextContent::new(text)),
                ))),
                "assistant" => updates.push(SessionUpdate::AgentMessageChunk(ContentChunk::new(
                    ContentBlock::Text(TextContent::new(text)),
                ))),
                _ => {}
            }
        }
    }
    updates
}

/// Strip `intentd`'s internal `_acpTitle` metadata key from a tool input object
/// before forwarding `rawInput` to ACP clients.
#[must_use]
pub fn sanitize_tool_input(input: Option<&Value>) -> Option<Value> {
    let mut val = input?.clone();
    if let Some(obj) = val.as_object_mut() {
        obj.remove("_acpTitle");
    }
    Some(val)
}

/// Convert a daemon `tool_use` content block to an ACP [`ToolCall`].
#[must_use]
pub fn tool_call_from_block(block: &Value) -> ToolCall {
    let call_id = block["toolCallId"]
        .as_str()
        .or_else(|| block["id"].as_str())
        .unwrap_or("tool-call");
    let title = block
        .pointer("/input/_acpTitle")
        .and_then(Value::as_str)
        .or_else(|| block["name"].as_str())
        .unwrap_or("Tool call");
    let name = block["name"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let kind = map_tool_kind(block.pointer("/metadata/toolKind").and_then(Value::as_str));
    let status = map_tool_status(block.pointer("/metadata/status").and_then(Value::as_str));
    let raw_input = sanitize_tool_input(block.get("input"));

    ToolCall::new(ToolCallId::new(call_id.to_owned()), title.to_owned())
        .name(name)
        .kind(kind)
        .status(status)
        .raw_input(raw_input)
}

/// Convert a daemon `tool_result` content block to an ACP [`ToolCallUpdate`].
#[must_use]
pub fn tool_result_update_from_block(block: &Value) -> Option<ToolCallUpdate> {
    let call_id = block["tool_use_id"]
        .as_str()
        .or_else(|| block["toolCallId"].as_str())
        .or_else(|| block["id"].as_str())?;
    let is_error = block["is_error"].as_bool().unwrap_or(false);
    let status = if is_error {
        ToolCallStatus::Failed
    } else {
        ToolCallStatus::Completed
    };
    let raw_output = block.get("output").cloned();
    let content_text = raw_output.as_ref().map(format_tool_output);
    let content = content_text.filter(|s| !s.is_empty()).map(|text| {
        vec![ToolCallContent::Content(Content::new(ContentBlock::Text(
            TextContent::new(text),
        )))]
    });

    let fields = ToolCallUpdateFields::new()
        .status(status)
        .raw_output(raw_output)
        .content(content);

    Some(ToolCallUpdate::new(
        ToolCallId::new(call_id.to_owned()),
        fields,
    ))
}

/// Map an `intentd` tool kind string to an ACP [`ToolKind`].
#[must_use]
pub fn map_tool_kind(kind: Option<&str>) -> ToolKind {
    match kind.unwrap_or("other").to_ascii_lowercase().as_str() {
        "read" => ToolKind::Read,
        "edit" => ToolKind::Edit,
        "delete" => ToolKind::Delete,
        "move" => ToolKind::Move,
        "search" => ToolKind::Search,
        "execute" => ToolKind::Execute,
        "think" => ToolKind::Think,
        "fetch" => ToolKind::Fetch,
        "switch_mode" => ToolKind::SwitchMode,
        _ => ToolKind::Other,
    }
}

/// Map an `intentd` tool status string to an ACP [`ToolCallStatus`].
#[must_use]
pub fn map_tool_status(status: Option<&str>) -> ToolCallStatus {
    match status.unwrap_or("started").to_ascii_lowercase().as_str() {
        "pending" => ToolCallStatus::Pending,
        "completed" | "success" => ToolCallStatus::Completed,
        "error" | "failed" => ToolCallStatus::Failed,
        _ => ToolCallStatus::InProgress,
    }
}

fn format_tool_output(val: &Value) -> String {
    match val {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        other => serde_json::to_string_pretty(other).unwrap_or_default(),
    }
}

fn normalize_policy(policy: &str) -> &'static str {
    match policy.trim().to_ascii_lowercase().as_str() {
        "interactive" => "interactive",
        "auto" => "auto",
        "deny" => "deny",
        _ => "allow",
    }
}

fn validate_policy(policy: &str) -> Result<&'static str> {
    match policy.trim().to_ascii_lowercase().as_str() {
        "allow" => Ok("allow"),
        "interactive" => Ok("interactive"),
        "auto" => Ok("auto"),
        "deny" => Ok("deny"),
        other => bail!(
            "invalid permission mode `{other}` (expected one of: allow, interactive, auto, deny)"
        ),
    }
}

fn non_empty(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}

fn capitalize(s: &str) -> String {
    let mut chars = s.chars();
    match chars.next() {
        None => String::new(),
        Some(first) => first.to_uppercase().chain(chars).collect(),
    }
}
