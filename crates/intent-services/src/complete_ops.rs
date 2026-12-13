//! `agent.completeOnce` — one-shot prompt→completion RPC (PROTOCOL §5.32).
//!
//! Stateless one-shot completion so background FE requests (slug generation,
//! note-status checks — the two remaining `background-request.service.ts`
//! callers) no longer need an `ACPProvider` or an ephemeral agent session. The
//! daemon owns the full lifecycle: spawn the provider, collect its cleaned
//! reply, reap the process on any failure path (timeout, cancel, drop). No
//! session/agent state is created, so there is nothing to garbage-collect on
//! error — cleanup is `kill_on_drop` + a unix process-group SIGKILL on
//! timeout, inherited from the shared `run_auggie_print` helper on the auggie
//! path and from [`crate::acp_adapter`] on the ACP path.
//!
//! Routing is by effective provider (`derived_default_provider`): auggie runs
//! the `auggie --print` CLI, every other provider runs an ephemeral ACP
//! session started like its agent sessions ([`crate::provider_launch`],
//! [`crate::one_shot_acp`]), and unset/undecidable settings or a provider whose
//! adapter cannot be resolved
//! — returns `{ available: false, reason }` rather than an error.
//!
//! The ACP route is bounded: adapters are claimed from the daemon-wide
//! ephemeral-adapter semaphore ([`crate::acp_adapter`],
//! `agents.maxConcurrentAdapters`, monorepo#2062), so a fan-out of quick
//! actions queues instead of spawning a ~610 MB provider-CLI chain per call.
//! A call that spends its whole `timeoutMs` queued fails with
//! [`Error::AdapterBusy`] (`error.data.code = "adapter-busy"`), which is
//! deliberately distinguishable from a model/prompt timeout: nothing was
//! spawned, so the client may retry as soon as the daemon drains.

use std::path::PathBuf;
use std::time::Duration;

use intent_core::{Error, Result, WorkspaceId};
use serde_json::{json, Value};

use crate::enhance_ops::{
    clean_agent_message, run_auggie_print, DEFAULT_TIMEOUT_MS, MAX_TIMEOUT_MS,
};
use crate::file_ops;
use crate::one_shot_acp::{
    OneShotCommand, OneShotEffort, OneShotError, OneShotTools, WEB_TOOL_NAMES,
};
use crate::Services;

/// System prompt for a claude-code one-shot whose caller supplied none. The
/// adapter treats an absent (or empty) `_meta.systemPrompt` as "use the
/// `claude_code` preset", which is exactly the agentic context a utility
/// completion must not load, so the slot is always filled.
const CLAUDE_CODE_UTILITY_SYSTEM_PROMPT: &str =
    "You are a text-only utility answering a single request. Reply with the requested output and nothing else.";

/// [`CLAUDE_CODE_UTILITY_SYSTEM_PROMPT`] for a one-shot with web tools.
const CLAUDE_CODE_WEB_UTILITY_SYSTEM_PROMPT: &str =
    "You are a utility answering a single request. You may use web search and web fetch when the request needs current or external information. Reply with the requested output and nothing else.";

/// Base providers whose one-shot can run with [`OneShotTools::Web`]: their
/// session shape enables only the web tools. Others run without tools.
pub(crate) const WEB_TOOL_PROVIDERS: &[&str] = &["claude-code"];

/// The typed `{ available: false, reason }` result for a provider that cannot
/// serve a one-shot completion.
fn unavailable(reason: impl std::fmt::Display) -> Value {
    json!({ "available": false, "reason": reason.to_string() })
}

/// `System: <system>\n\n<prompt>` — the FE streamChat composition used when a
/// system prompt is supplied and the provider has no dedicated system-prompt
/// channel; otherwise the raw prompt verbatim.
fn compose_prompt(prompt: &str, system_prompt: Option<&str>) -> String {
    match system_prompt {
        Some(s) => format!("System: {s}\n\n{prompt}"),
        None => prompt.to_string(),
    }
}

/// The turn text and `session/new` `_meta` for a one-shot on `provider_id`.
///
/// claude-code gets the slimmed utility session (intent-hq/intent#4587): the
/// caller's system prompt (or [`CLAUDE_CODE_UTILITY_SYSTEM_PROMPT`]) goes out
/// as a string `_meta.systemPrompt`, and `_meta.claudeCode.options` disables
/// the built-in tools and drops the project/local setting tiers. The prompt
/// then rides the turn alone — composing `System:` into the user text as
/// well would say it twice. Every other provider keeps the composed prompt
/// and no `_meta`, exactly as before.
///
/// First verified by hand against `@agentclientprotocol/claude-agent-acp` 0.81.1
/// (`dist/acp-agent.js`, `session/new`) and its `@anthropic-ai/claude-agent-sdk`
/// 0.3.280; every pinned adapter is now checked mechanically by
/// `claude_adapter_contract`, which runs the exact pin in CI (`check` job)
/// against a stand-in Claude CLI and asserts each point below:
/// - a string `_meta.systemPrompt` is passed to the SDK as `systemPrompt`
///   verbatim and REPLACES the `claude_code` preset (an object form would only
///   append to it);
/// - `_meta.claudeCode.options` is spread over the adapter's SDK options, so
///   `tools: []` wins over the adapter's `{ preset: "claude_code" }` tools
///   default and the SDK spawns the CLI with `--tools ""` (no built-in tools;
///   the adapter documents `tools` as the preferred spelling of the legacy
///   `disableBuiltInTools`) — no tool schemas in context and no tool calls
///   possible, mechanically;
/// - the same spread lets `settingSources` override the adapter's
///   `["user", "project", "local"]` default (`--setting-sources=user`), so the
///   repo's `.claude/settings*.json` and `CLAUDE.md` no longer load. The
///   `user` tier is deliberately kept: `~/.claude/settings.json` carries
///   `apiKeyHelper` / `env` auth routing, and dropping it would break
///   completions for anyone authenticating that way;
/// - `strictMcpConfig: true` reaches the SDK through the same spread and
///   spawns the CLI with `--strict-mcp-config`. `--tools ""` only removes the
///   built-in tools and `--setting-sources` only governs `settings*.json`;
///   user-scope MCP servers live in `~/.claude.json`, which neither flag
///   touches, so without this the CLI would still connect them and attach
///   their tool schemas. The adapter never sets it on its own, and it only
///   passes `--mcp-config` for a non-empty `mcpServers` map (the one-shot
///   sends none), so strict mode means zero MCP servers.
///
/// With [`OneShotTools::Web`], `tools` and `allowedTools` both name only
/// [`WEB_TOOL_NAMES`]: the CLI gets just those two built-ins (no file, shell
/// or edit tools; still no MCP servers), and they run without a permission
/// prompt. The runner also approves a web tool's permission request, so a
/// user deny rule that still asks cannot stall the turn.
pub(crate) fn one_shot_session_shape(
    provider_id: &str,
    prompt: &str,
    system_prompt: Option<&str>,
    tools: OneShotTools,
) -> (String, Option<Value>) {
    if provider_id != "claude-code" {
        return (compose_prompt(prompt, system_prompt), None);
    }
    let (default_system, tool_names): (_, &[&str]) = match tools {
        OneShotTools::None => (CLAUDE_CODE_UTILITY_SYSTEM_PROMPT, &[]),
        OneShotTools::Web => (CLAUDE_CODE_WEB_UTILITY_SYSTEM_PROMPT, WEB_TOOL_NAMES),
    };
    let mut options = json!({
        "tools": tool_names,
        "settingSources": ["user"],
        "strictMcpConfig": true,
    });
    if !tool_names.is_empty() {
        options["allowedTools"] = json!(tool_names);
    }
    let meta = json!({
        "systemPrompt": system_prompt.unwrap_or(default_system),
        "claudeCode": { "options": options }
    });
    (prompt.to_string(), Some(meta))
}

/// Effort is independent of model selection, and saved choices belong only
/// to the active provider. Never filter these against cached capabilities.
/// The deprecated shared `quickActions.defaultReasoningEffort` is never a
/// candidate: boot copies it into each action.
fn resolve_quick_action_effort(
    settings: &intent_core::settings_file::SettingsFile,
    quick_action_type: Option<&str>,
    effective_provider: Option<&str>,
    run_provider: &str,
    explicit: Option<&str>,
) -> OneShotEffort {
    let nonblank = |s: &str| (!s.trim().is_empty()).then(|| s.trim().to_owned());
    let explicit = explicit.and_then(nonblank);
    let mut saved = Vec::new();
    if effective_provider == Some(run_provider) {
        let quick = &settings.quick_actions;
        if let Some(value) = quick_action_type
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .and_then(|t| quick.type_reasoning_effort_overrides.get(t))
            .and_then(|v| nonblank(v))
        {
            saved.push(value);
        }
    }
    OneShotEffort { explicit, saved }
}

/// Resolve the quick-action model for a one-shot completion the caller sent no
/// `model` for (monorepo#1734): `quickActions.typeOverrides[type]`, then
/// `None` — the provider CLI default. The deprecated shared
/// `quickActions.defaultModel` is not a rung: boot copies it into each
/// action. `quick_action_type` is the caller's optional `type` hint
/// (`commit`, `pr`, `review`, `walkthrough`); the override map is FE-owned,
/// so an unknown key simply misses and falls through to the CLI default.
///
/// `quickActions.providerSettings` is deliberately NOT a rung: it is the FE's
/// opaque per-provider snapshot cache (restored into the override map on a
/// provider switch), not an additional precedence tier.
///
/// The result is a `(provider, bare model)` pair — quick-action settings
/// resolve the same way as the default-model triple. A bare value pairs with
/// the effective provider; a legacy compound `{provider}:{model}` value
/// (pre-wire-rejection, user-authored TOML is never rejected) splits on read:
/// the prefix names the provider to run on when it is registered (every
/// registered provider serves one-shots) — the remainder is the bare model. Either
/// shape is provider-guarded — the CLI must never be fed a foreign model id
/// — via `agent.create`'s asymmetric cached-catalog evidence rule
/// ([`ensure_bare_model_matches_provider`]): the model is dropped only when
/// the paired provider's own cached catalog affirmatively disproves
/// ownership, so a cold start still passes it through. An unregistered
/// compound prefix, a blank half, or a remainder that still carries a `:`
/// (never a bare id) drops the rung with a warn log.
///
/// `effective_provider` is `None` when the settings resolve no default
/// provider. A compound rung names its own provider and still resolves; a
/// bare rung has no provider to pair with and drops. `None` is returned only
/// when the chain produces no pair AND there is no effective provider to
/// fall back to — the caller's closed gate.
///
/// A dropped override falls through to the effective provider's CLI default
/// rather than erroring — a `-32602` here would reject a model the caller
/// never sent.
///
/// This chain is scoped to one-shot quick actions only — agent sessions,
/// delegated ones included, keep the background-agnostic creation-time chain
/// (monorepo#1729).
fn resolve_quick_action_model(
    settings: &intent_core::settings_file::SettingsFile,
    catalog: &crate::model_catalog::ModelCatalogReader<'_>,
    quick_action_type: Option<&str>,
    effective_provider: Option<&str>,
) -> Option<(String, Option<String>)> {
    let quick = &settings.quick_actions;
    let vet = |configured: &str| -> Option<(String, String)> {
        // Split a legacy compound value into its (provider, model) pair; a
        // bare value pairs with the effective provider (when there is one).
        let pair = match configured.split_once(':') {
            Some((prefix, bare)) => {
                let bare = bare.trim();
                intent_providers::find_provider(prefix.trim())
                    .map(|p| p.id.to_string())
                    // A remainder still carrying `:` is not a bare id; the
                    // rung drops rather than feeding a compound to the CLI.
                    .filter(|_| !bare.is_empty() && !bare.contains(':'))
                    .map(|p| (p, bare.to_string()))
            }
            None => effective_provider.map(|p| (p.to_string(), configured.to_string())),
        };
        let owned = pair.filter(|(provider, bare)| {
            crate::agent_ops::ensure_bare_model_matches_provider(
                "agent.completeOnce",
                catalog,
                provider,
                bare,
            )
            .is_ok()
        });
        if owned.is_none() {
            tracing::warn!(
                model = configured,
                provider = effective_provider,
                "configured quick-action model does not resolve to a (provider, \
                 model) pair; falling back to the next rung"
            );
        }
        owned
    };
    quick_action_type
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .and_then(|t| quick.type_overrides.get(t))
        .map(String::as_str)
        .map(str::trim)
        .filter(|m| !m.is_empty())
        .and_then(vet)
        .map(|(provider, model)| (provider, Some(model)))
        .or_else(|| effective_provider.map(|p| (p.to_string(), None)))
}

/// Pick the one-shot launch for `provider`, mirroring `resolve_spawn`: a
/// `resolved_bin` wins unless the provider forbids overrides — for an
/// `npx_only_package` provider that is ONLY an opted-in, validated
/// `providers.paths` adapter override
/// ([`intent_providers::resolve_npx_only_override`], monorepo#4352), with the
/// pinned package via `npx -y` otherwise; for other providers it is the
/// discovered binary, with the pinned `fallback_npx_package` as the fallback.
/// `None` when nothing resolves — the caller turns that into
/// `{ available: false, reason }`.
///
/// `resolved_bin` / `npx` are the caller's discovery results (parameterized so
/// the precedence is unit-testable without an install). The provider's own
/// launch args (`base_args` plus the caller's `model` when the provider has a
/// CLI model flag) come from [`intent_providers::build_provider_args`], which
/// gates the flag itself — for providers with no CLI model flag the caller
/// applies `model` best-effort after `session/new` instead (see
/// [`config_option_model`]).
pub(crate) fn one_shot_launch(
    provider: &intent_providers::ProviderConfig,
    resolved_bin: Option<PathBuf>,
    npx: Option<PathBuf>,
    model: Option<&str>,
) -> Option<OneShotCommand> {
    let inputs = intent_providers::ArgInputs {
        model,
        ..Default::default()
    };
    let args = intent_providers::build_provider_args(provider, &inputs);
    let resolved_bin = resolved_bin
        .filter(|_| provider.npx_only_package.is_none() || provider.npx_only_honors_path_override);
    let via_npx = resolved_bin.is_none();
    let mut cmd = if let Some(bin) = resolved_bin {
        OneShotCommand::binary(bin, args)
    } else if let Some(pkg) = provider.npx_only_package {
        OneShotCommand::npx(npx?, pkg).args(args)
    } else {
        let pkg = provider.fallback_npx_package?;
        // The daemon-managed npx fallback: keep a stray env override from
        // redirecting the adapter (mirrors the codex probe launch, #555).
        OneShotCommand::npx(npx?, pkg)
            .args(args)
            .env_remove("CODEX_PATH")
            .env_remove("CODEX_CONFIG")
    };
    if intent_providers::installed_cli::InstalledCli::for_provider(provider.id).is_some() {
        for (key, value) in intent_providers::build_provider_env_for_spawn(
            provider, model, None, None, None, via_npx, None,
        ) {
            cmd = cmd.env(key, value);
        }
    }
    Some(apply_one_shot_launch_policy(provider, cmd))
}

/// Apply daemon-owned launch policy after caller-specific environment merges.
/// The adapter command applies removals after sets, so `CODEX_CONFIG` is replaced
/// without adding it to the removal list.
pub(crate) fn apply_one_shot_launch_policy(
    provider: &intent_providers::ProviderConfig,
    cmd: OneShotCommand,
) -> OneShotCommand {
    if provider.id == "codex" {
        cmd.env(
            "CODEX_CONFIG",
            intent_providers::CODEX_SUBAGENT_POLICY_CONFIG,
        )
    } else {
        cmd
    }
}

pub(crate) fn missing_one_shot_adapter_message(provider_id: &str) -> String {
    if provider_id == "codex" {
        intent_providers::CODEX_ACP_PREREQUISITE_ERROR.to_string()
    } else {
        format!(
            "{provider_id}: no adapter could be resolved (binary not found and npx unavailable)"
        )
    }
}

/// Resolve the adapter binary a one-shot launch (`agent.completeOnce`, the
/// live test prompt) runs for `provider`, matching `resolve_spawn`'s
/// precedence: an npx-only provider honors ONLY a valid `providers.paths`
/// adapter override, and only when it opts in (never auto-discovery —
/// monorepo#4352; codex and pi resolve nothing), any other provider walks
/// `find_provider_binary`'s tiers. `explicit_path` is the raw
/// `providers.paths[primary_binary_provider_id]` value (blank = unset).
pub(crate) fn resolve_one_shot_binary(
    provider: &intent_providers::ProviderConfig,
    explicit_path: Option<&str>,
) -> Option<PathBuf> {
    if provider.npx_only_package.is_some() {
        intent_providers::resolve_npx_only_override(provider, explicit_path)
    } else {
        intent_providers::find_provider_binary(
            provider.primary_binary_provider_id(),
            provider.command,
            explicit_path,
        )
    }
}

/// The model to apply post-`session/new` via `session/set_config_option`:
/// the caller's `model` when the provider has no CLI model flag (claude-code
/// / codex / pi — their adapters take the model as a session config option,
/// not a spawn arg), filtered like [`intent_providers::build_provider_args`]
/// filters the flag (empty and the `"default"` sentinel mean "adapter
/// default"). `None` when the launch args already carry the model.
///
/// Providers flagged `config_option_model_strips_effort` (codex) get a
/// `{base}/{effort}` id stripped to its base, mirroring
/// `AgentManager::config_option_model_target`: the adapter's
/// `configOptions[id="model"]` select values are bare base ids, so a
/// suffixed value would never match.
pub(crate) fn config_option_model<'m>(
    provider: &intent_providers::ProviderConfig,
    model: Option<&'m str>,
) -> Option<&'m str> {
    if provider.model_flag.is_some() {
        return None;
    }
    let model = model.filter(|m| !m.is_empty() && *m != "default")?;
    if provider.config_option_model_strips_effort {
        let base = model.split_once('/').map_or(model, |(base, _)| base);
        return (!base.is_empty()).then_some(base);
    }
    Some(model)
}

/// The working directory of a one-shot completion.
pub(crate) enum CompleteOnceCwd {
    /// `agent.completeOnce`: the optional workspace root (no cwd without one).
    Workspace(Option<WorkspaceId>),
    /// `app.complete`: a private temporary directory the caller owns.
    Private(PathBuf),
}

impl Services {
    /// `agent.completeOnce` (PROTOCOL §5.32): stateless one-shot completion.
    /// Composes an optional `system_prompt` with `prompt` in the same shape as
    /// `agent.enhancePrompt` (§5.31) and returns the cleaned reply verbatim
    /// under `text`. The router pre-validates `prompt` is non-empty and
    /// `timeout_ms` is positive.
    ///
    /// Routed on the settings-derived effective provider
    /// (`model.defaultProvider`): auggie keeps the existing
    /// CLI path, every other provider runs an ephemeral ACP session, and an
    /// adapter that cannot launch returns `{ available: false, reason }`. Unset/undecidable
    /// settings resolve the gate CLOSED: falling through to the first
    /// registered provider would always be auggie and functionally reinstate
    /// the removed hardcoded default (matches FE #759, where unset resolves
    /// disabled).
    ///
    /// With no explicit `model`, the daemon resolves the user's quick-action
    /// settings itself ([`resolve_quick_action_model`], monorepo#1734) so any
    /// client — not just the FE — gets `quickActions.typeOverrides[type]`
    /// for free; `quick_action_type` is the
    /// caller's optional `type` hint keying the override map. The chain
    /// resolves to a `(provider, model)` pair, so a legacy compound value
    /// naming another registered provider routes the one-shot there.
    #[expect(clippy::too_many_arguments)]
    pub(crate) async fn agent_complete_once_op(
        &self,
        prompt: String,
        system_prompt: Option<String>,
        model: Option<String>,
        quick_action_type: Option<String>,
        workspace_id: Option<WorkspaceId>,
        timeout_ms: Option<u64>,
        reasoning_effort: Option<String>,
    ) -> Result<Value> {
        let settings = self.effective_settings();
        let effective_provider = crate::agent_session::derived_default_provider(&settings);

        // An explicit client model always wins, but it is bare and so needs
        // the effective provider to run on. A caller that sent none falls
        // through to the quick-action settings chain, whose result is a
        // (provider, model) pair — a compound rung names its own provider, so
        // the chain can still resolve when the default provider is unset;
        // the gate closes only when neither yields a provider.
        let (run_provider, model) = match model.filter(|m| !m.trim().is_empty()) {
            Some(m) => match effective_provider.clone() {
                Some(p) => (p, Some(m)),
                None => {
                    return Ok(unavailable(
                        "completeOnce requires a decidable effective default provider",
                    ))
                }
            },
            None => match resolve_quick_action_model(
                &settings,
                &self.cached_models(),
                quick_action_type.as_deref(),
                effective_provider.as_deref(),
            ) {
                Some(pair) => pair,
                None => {
                    return Ok(unavailable(
                        "completeOnce requires a decidable effective default provider",
                    ))
                }
            },
        };

        self.complete_once_on_route(
            &settings,
            effective_provider.as_deref(),
            run_provider,
            model,
            quick_action_type.as_deref(),
            reasoning_effort.as_deref(),
            prompt,
            system_prompt,
            CompleteOnceCwd::Workspace(workspace_id),
            timeout_ms,
            MAX_TIMEOUT_MS,
            OneShotTools::None,
        )
        .await
    }

    /// The half of `agent.completeOnce` after the route is chosen: the
    /// provider gates, effort resolution, orchestrator hand-off, cwd and the
    /// auggie / ACP runners. `app.complete` (PROTOCOL §5.60) enters here with
    /// the app's explicit provider and model and a private temporary cwd.
    /// `tools` applies on the local ACP route of a [`WEB_TOOL_PROVIDERS`]
    /// provider only; every other route runs without tools.
    #[expect(clippy::too_many_arguments)]
    pub(crate) async fn complete_once_on_route(
        &self,
        settings: &intent_core::settings_file::SettingsFile,
        effective_provider: Option<&str>,
        run_provider: String,
        model: Option<String>,
        quick_action_type: Option<&str>,
        reasoning_effort: Option<&str>,
        prompt: String,
        system_prompt: Option<String>,
        cwd: CompleteOnceCwd,
        timeout_ms: Option<u64>,
        max_timeout_ms: u64,
        tools: OneShotTools,
    ) -> Result<Value> {
        // Keep named-profile replacement errors intact; a bare selection uses
        // the existing one-shot unavailable result. Check the resolved route,
        // since a legacy quick-action override can name a different provider.
        self.ensure_provider_ref_selectable_in(&run_provider, settings)?;
        if let Err(error) = crate::agent_ops::ensure_provider_enabled(
            "agent.completeOnce",
            &run_provider,
            crate::provider_enablement::ProviderEnablement::of(settings),
        ) {
            return Ok(unavailable(error));
        }

        let effort = resolve_quick_action_effort(
            settings,
            quick_action_type,
            effective_provider,
            &run_provider,
            reasoning_effort,
        );

        // An orchestrator runs the one-shot on a machine (agent-aux.md
        // "Quick actions on an orchestrator"), never here.
        if !self.may_spawn_provider_locally() {
            let system_prompt = system_prompt
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let timeout = timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS).min(max_timeout_ms);
            return self
                .complete_once_on_machine(
                    &run_provider,
                    &prompt,
                    system_prompt,
                    model.as_deref(),
                    match &cwd {
                        CompleteOnceCwd::Workspace(id) => id.clone(),
                        CompleteOnceCwd::Private(_) => None,
                    },
                    timeout,
                    &effort,
                )
                .await;
        }

        // Optional cwd pin: unknown workspace surfaces as -32602 (NotFound);
        // a workspace without a filesystem root just runs without a cwd
        // (mirrors §5.31).
        let cwd: Option<PathBuf> = match cwd {
            CompleteOnceCwd::Workspace(Some(id)) => {
                let ws = self.store.get_workspace(&id).await?;
                let root = file_ops::workspace_root(&ws);
                (!root.is_empty()).then(|| PathBuf::from(root))
            }
            CompleteOnceCwd::Workspace(None) => None,
            CompleteOnceCwd::Private(dir) => Some(dir),
        };
        // A blank system prompt counts as none. The auggie CLI route composes
        // it into the prompt text; the ACP route decides per provider
        // (`one_shot_session_shape`).
        let system_prompt = system_prompt
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let timeout = timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS).min(max_timeout_ms);

        // `auggie` and its profiles take the `auggie --print` route.
        if intent_providers::base_provider_id(&run_provider) != "auggie" {
            return self
                .complete_once_failing_over(
                    &run_provider,
                    &prompt,
                    system_prompt,
                    model.as_deref(),
                    cwd,
                    timeout,
                    &effort,
                    tools,
                )
                .await;
        }
        if let Some(requested) = effort.explicit.as_deref() {
            return Err(Error::InvalidParams(format!(
                "reasoningEffort {requested:?} is not supported by the auggie print path"
            )));
        }
        if !effort.saved.is_empty() {
            tracing::warn!("saved quick-action effort is unsupported by the auggie print path; using provider default");
        }
        let full_prompt = compose_prompt(&prompt, system_prompt);

        let auggie = self.one_shot_auggie_bin()?;
        // An `auggie@…` profile runs with its own session (PROTOCOL §5.54).
        // An auggie Default with saved overrides runs with them too; `None`
        // when nothing is saved, and an unreadable Default fails closed.
        let overlay = Box::pin(self.resolve_selected_profile(&run_provider))
            .await?
            .overlay
            .map(|p| crate::agent_manager::local_launch_overlay(&p));
        let stdout = run_auggie_print(
            &auggie,
            model.as_deref(),
            cwd.as_deref(),
            &full_prompt,
            timeout,
            "One-shot completion",
            overlay.as_ref(),
        )
        .await?;
        let text = clean_agent_message(&stdout);
        Ok(json!({ "text": text }))
    }

    /// The auggie CLI for a one-shot: the test seam, else
    /// `context.auggiePath` (exclusive when set), else discovery.
    ///
    /// # Errors
    ///
    /// A set `context.auggiePath` that is not a file, or no CLI found.
    pub(crate) fn one_shot_auggie_bin(&self) -> Result<PathBuf> {
        // Binary resolution order (per spec Design): self.auggie_bin (test seam) →
        // context.auggiePath (user setting, EXCLUSIVE when set) → find_auggie().
        let settings = self.effective_settings();
        Ok(match &self.auggie_bin {
            Some(bin) => bin.clone(),
            None => {
                // Check context.auggiePath first; when set and non-empty, use it
                // EXCLUSIVELY (fail hard if invalid rather than falling through).
                match settings
                    .context
                    .auggie_path
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    Some(trimmed) => {
                        let p = PathBuf::from(trimmed);
                        if p.is_file() {
                            p
                        } else {
                            return Err(Error::InvalidParams(format!(
                                "configured auggie path is not a valid file: {trimmed}"
                            )));
                        }
                    }
                    None => {
                        // Setting unset/empty → fall through to discovery
                        intent_context::discovery::find_auggie()
                            .ok_or_else(|| Error::Internal("auggie CLI not found".to_string()))?
                    }
                }
            }
        })
    }

    /// The non-auggie route with backup failover (PROTOCOL §5.54 Backup
    /// failover). A quick action whose configuration is out of quota runs
    /// again on the next `backup: true` profile of the same base provider,
    /// in saved order, each at most once, with the same prompt and model and
    /// within the caller's one time budget. The configured selection plays
    /// the part of a conversation's home: once on a backup, it is a
    /// candidate again. Like a chat turn, the action starts on the first
    /// configuration the shared quota cache does not mark exhausted and
    /// reports what it sees to that cache. Every other failure is returned
    /// at once. The last quota error is returned when no candidate is left,
    /// when less than [`MIN_BACKUP_BUDGET`] remains (a backup could not
    /// finish, yet its account would pay for the prompt), and when a backup
    /// times out or cannot be resolved.
    ///
    /// A named profile runs with its saved overlay on its base provider's
    /// installation; a missing profile or disabled base needs a replacement.
    #[expect(clippy::too_many_arguments)]
    async fn complete_once_failing_over(
        &self,
        selection: &str,
        prompt: &str,
        system_prompt: Option<&str>,
        model: Option<&str>,
        cwd: Option<PathBuf>,
        timeout_ms: u64,
        effort: &OneShotEffort,
        tools: OneShotTools,
    ) -> Result<Value> {
        let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms);
        let home = crate::provider_profiles::canonical_selection(selection);
        let mut current = home.clone();
        if self
            .provider_quota_cache
            .is_exhausted(&current, chrono::Utc::now())
        {
            if let Some(start) = self.quick_action_backup(&current, &home, None) {
                tracing::info!(from_provider = %current, to_provider = %start, "quick action starts on a backup: provider marked out of quota");
                current = start;
            }
        }
        let mut tried = Vec::new();
        let mut last_quota: Option<Error> = None;
        loop {
            tried.push(current.clone());
            let attempt = async {
                let selected = Box::pin(self.resolve_selected_profile(&current)).await?;
                let started = chrono::Utc::now();
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                let result = self
                    .complete_once_attempt(
                        intent_providers::base_provider_id(&current),
                        prompt,
                        system_prompt,
                        model,
                        cwd.clone(),
                        u64::try_from(remaining.as_millis())
                            .unwrap_or(u64::MAX)
                            .max(1),
                        effort,
                        selected.overlay,
                        tools,
                    )
                    .await;
                Ok::<_, Error>((selected.read, started, result))
            };
            // A backup is bounded by the call's deadline as a whole, setup
            // included; dropping the attempt reaps its adapter. The first
            // attempt keeps the adapter's own setup budgets.
            let outcome = match &last_quota {
                Some(_) => tokio::time::timeout_at(deadline.into(), attempt).await,
                None => Ok(attempt.await),
            };
            let (read, started, result) = match outcome {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(error)) => return Err(last_quota.unwrap_or(error)),
                Err(_) => {
                    tracing::info!(provider = %current, "quick action deadline reached on a backup; returning the quota error");
                    return Err(last_quota.unwrap_or_else(|| {
                        Error::Internal(format!("{current}: one-shot prompt timed out"))
                    }));
                }
            };
            let quota_error = match result {
                Ok(value) => {
                    if value.get("text").is_some() {
                        self.provider_quota_cache
                            .mark_working(&read, started, chrono::Utc::now());
                    }
                    return Ok(value);
                }
                Err(failure) => match failure.kind {
                    FailureKind::Quota => failure.error,
                    FailureKind::Timeout => return Err(last_quota.unwrap_or(failure.error)),
                    FailureKind::Other => return Err(failure.error),
                },
            };
            let now = chrono::Utc::now();
            let reported = crate::provider_return::parse_reset_time(&quota_error.to_string(), now);
            self.provider_quota_cache
                .mark_exhausted(&read, reported, now);
            if deadline.saturating_duration_since(std::time::Instant::now()) < MIN_BACKUP_BUDGET {
                return Err(quota_error);
            }
            let Some(next) = self.quick_action_backup(&current, &home, Some(&tried)) else {
                return Err(quota_error);
            };
            tracing::info!(from_provider = %current, to_provider = %next, "provider quota exhausted; quick action retries on backup profile");
            last_quota = Some(quota_error);
            current = next;
        }
    }

    /// The next configuration of `current`'s backup rotation for a quick
    /// action whose configured selection is `home` (a candidate again once
    /// the action is on a backup). With `tried`, the walk after a quota failure
    /// ([`crate::quota_failover::next_candidate_avoiding`]); without, where
    /// to start instead of a configuration marked exhausted
    /// ([`crate::quota_failover::first_unmarked_candidate`]).
    fn quick_action_backup(
        &self,
        current: &str,
        home: &str,
        tried: Option<&[String]>,
    ) -> Option<String> {
        let profiles = self
            .provider_profiles
            .profiles()
            .inspect_err(|e| tracing::warn!(error = %e, "quick-action failover skipped: profiles unreadable"))
            .ok()?;
        let settings = self.effective_settings();
        let enabled = crate::provider_enablement::ProviderEnablement::of(&settings);
        let exhausted = self.exhausted_providers();
        match tried {
            Some(tried) => crate::quota_failover::next_candidate_avoiding(
                current,
                Some(home),
                tried,
                &exhausted,
                &profiles,
                enabled,
            ),
            None => crate::quota_failover::first_unmarked_candidate(
                current,
                Some(home),
                &exhausted,
                &profiles,
                enabled,
            ),
        }
    }

    /// [`Self::complete_once_attempt`] without the failure kind.
    #[cfg(all(test, unix))]
    #[expect(clippy::too_many_arguments)]
    async fn complete_once_via_acp(
        &self,
        provider_id: &str,
        prompt: &str,
        system_prompt: Option<&str>,
        model: Option<&str>,
        cwd: Option<PathBuf>,
        timeout_ms: u64,
        effort: &OneShotEffort,
        profile: Option<std::sync::Arc<intent_acp::ProfileEnv>>,
    ) -> Result<Value> {
        self.complete_once_attempt(
            provider_id,
            prompt,
            system_prompt,
            model,
            cwd,
            timeout_ms,
            effort,
            profile,
            OneShotTools::None,
        )
        .await
        .map_err(|failure| failure.error)
    }

    /// One attempt on the non-auggie route: run `prompt` (+ `system_prompt`,
    /// shaped per provider by [`one_shot_session_shape`]) through an
    /// ephemeral ACP session on the provider's adapter. A provider with no
    /// one-shot support and one whose adapter cannot be resolved (no binary,
    /// no npx) both return `{ available: false, reason }`; a resolved adapter
    /// that then fails the turn surfaces as an error, matching the auggie
    /// route's spawn/exit failures, flagged when it is a quota rejection.
    ///
    /// With `tools` other than none, the reply also carries `tools` (what the
    /// turn could use: `["web"]`, or `[]` for a provider outside
    /// [`WEB_TOOL_PROVIDERS`]) and `toolUses`. Without, it is `{ text }` as
    /// it always was.
    #[expect(clippy::too_many_arguments)]
    async fn complete_once_attempt(
        &self,
        provider_id: &str,
        prompt: &str,
        system_prompt: Option<&str>,
        model: Option<&str>,
        cwd: Option<PathBuf>,
        timeout_ms: u64,
        effort: &OneShotEffort,
        profile: Option<std::sync::Arc<intent_acp::ProfileEnv>>,
        tools: OneShotTools,
    ) -> std::result::Result<Value, AttemptFailure> {
        let requested_tools = tools;
        let tools = if WEB_TOOL_PROVIDERS.contains(&provider_id) {
            tools
        } else {
            OneShotTools::None
        };
        if intent_providers::find_provider(provider_id).is_none() {
            return Ok(unavailable(format!("unknown provider: {provider_id}")));
        }
        // Fast mode and the launch follow the selection: a named profile reads
        // its own `providers.fastMode` entry and runs with its own overlay.
        let selection = profile
            .as_ref()
            .map_or_else(|| provider_id.to_owned(), |p| p.provider_ref().to_owned());
        let cwd = cwd.unwrap_or_else(std::env::temp_dir);
        // Started exactly as an agent turn starts this provider
        // (`provider_launch`), with the adapter slot wait bounded by the
        // caller's timeout.
        let launched = match self
            .launch_adapter(&crate::provider_launch::LaunchRequest {
                selection: &selection,
                model,
                cwd: &cwd,
                slot_wait: Duration::from_millis(timeout_ms),
                isolate_codex_home: true,
                serve_requests: true,
                overlay: crate::provider_launch::Overlay::Given(profile.clone()),
            })
            .await
        {
            Ok(launched) => launched,
            Err(crate::provider_launch::LaunchError::QueueTimeout { waited, limit }) => {
                return Err(AttemptFailure {
                    error: Error::AdapterBusy {
                        provider: provider_id.to_string(),
                        waited_ms: u64::try_from(waited.as_millis()).unwrap_or(u64::MAX),
                        limit,
                    },
                    kind: FailureKind::Timeout,
                })
            }
            Err(crate::provider_launch::LaunchError::Unavailable(reason)) => {
                return Ok(unavailable(reason))
            }
            Err(crate::provider_launch::LaunchError::Failed(error)) => return Err(error.into()),
        };
        let (turn_prompt, session_meta) =
            one_shot_session_shape(provider_id, prompt, system_prompt, tools);
        match crate::one_shot_acp::run_one_shot_on(
            Some((
                provider_id,
                Box::pin(async {
                    crate::fast_mode::preference(
                        &self.effective_settings().providers.fast_mode,
                        &selection,
                    )
                }),
            )),
            launched,
            &turn_prompt,
            session_meta,
            Duration::from_millis(timeout_ms),
            effort,
            tools,
        )
        .await
        {
            Ok(output) if requested_tools == OneShotTools::None => {
                Ok(json!({ "text": clean_agent_message(&output.text) }))
            }
            Ok(output) => Ok(json!({
                "text": clean_agent_message(&output.text),
                "tools": if tools == OneShotTools::Web { json!(["web"]) } else { json!([]) },
                "toolUses": output
                    .tool_uses
                    .iter()
                    .map(|u| json!({ "name": u.name, "title": u.title }))
                    .collect::<Vec<_>>(),
            })),
            // Queueing pressure is its own error shape, not a generic internal
            // failure: the caller waited out its whole timeout for a slot in
            // the daemon-wide adapter bound and no provider was ever launched,
            // so the client can back off and retry safely (monorepo#2062).
            Err(OneShotError::QueueTimeout { waited_ms, limit }) => Err(AttemptFailure {
                error: Error::AdapterBusy {
                    provider: provider_id.to_string(),
                    waited_ms,
                    limit,
                },
                kind: FailureKind::Timeout,
            }),
            Err(OneShotError::InvalidEffort(message) | OneShotError::Model(message)) => {
                Err(Error::InvalidParams(message).into())
            }
            Err(err) => Err(AttemptFailure {
                kind: if is_quota_rejection(&err) {
                    FailureKind::Quota
                } else if matches!(
                    err,
                    OneShotError::SetupTimeout | OneShotError::PromptTimeout
                ) {
                    FailureKind::Timeout
                } else {
                    FailureKind::Other
                },
                error: Error::Internal(format!("{provider_id}: {err}")),
            }),
        }
    }
}

/// The least time a quota failover leaves a backup: with less, a quick
/// action returns the quota error instead of starting a prompt it cannot
/// wait for.
const MIN_BACKUP_BUDGET: Duration = Duration::from_secs(5);

/// A failed one-shot attempt and its kind.
struct AttemptFailure {
    error: Error,
    kind: FailureKind,
}

/// What a failed one-shot attempt means for backup failover.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FailureKind {
    /// The provider rejected it for quota ([`is_quota_rejection`]).
    Quota,
    /// It ran out of time: queued for an adapter slot, in setup, or in the
    /// prompt.
    Timeout,
    Other,
}

impl From<Error> for AttemptFailure {
    fn from(error: Error) -> Self {
        Self {
            error,
            kind: FailureKind::Other,
        }
    }
}

/// Whether a one-shot failure is a provider quota rejection: an adapter
/// error, or an adapter exit whose stderr says so, read with the message
/// classifier chat uses. Spawn and transport failures are local, like the
/// variants [`intent_acp::is_quota_exceeded`] excludes.
fn is_quota_rejection(err: &OneShotError) -> bool {
    matches!(
        err,
        OneShotError::Rpc(_) | OneShotError::Exited(_) | OneShotError::Executor(_)
    ) && intent_acp::message_is_quota_exceeded(&err.to_string())
}

mod remote;

#[cfg(test)]
mod tests {
    use super::*;
    use intent_store::Store;

    /// Only a provider rejection counts as quota: a local failure never
    /// moves a quick action to a backup, whatever its text says.
    #[test]
    fn only_adapter_errors_and_exits_can_be_quota_rejections() {
        let rate_limited = intent_acp::JsonRpcError {
            code: -32603,
            message: "Internal error".into(),
            data: Some(json!(
                r#"{"type":"rate_limit_error","message":"usage limit reached"}"#
            )),
        };
        let usage = "429 Too Many Requests: usage limit reached";
        assert!(is_quota_rejection(&OneShotError::Rpc(rate_limited)));
        assert!(is_quota_rejection(&OneShotError::Exited(format!(
            "exit 1: {usage}"
        ))));
        for local in [
            OneShotError::Spawn(usage.into()),
            OneShotError::Transport(usage.into()),
            OneShotError::Exited("exit 1: write failed: Disk quota exceeded (os error 122)".into()),
            OneShotError::PromptTimeout,
            OneShotError::Empty,
        ] {
            assert!(!is_quota_rejection(&local), "{local}");
        }
        let plain = intent_acp::JsonRpcError {
            code: -32603,
            message: "Internal error".into(),
            data: Some(json!("model not found")),
        };
        assert!(!is_quota_rejection(&OneShotError::Rpc(plain)));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fast_mode_complete_once_reads_live_daemon_preferences() {
        use std::os::unix::fs::PermissionsExt;
        for provider in ["claude-code", "codex"] {
            let dir = crate::test_support::test_tempdir("fast-mode-complete-");
            let bin = dir.path().join("adapter.mjs");
            std::fs::write(&bin, format!("#!/usr/bin/env node\nif(process.argv.includes('--version')){{console.log('11.0.0');process.exit(0);}}\nconst provider = {provider:?}; const failOff = false; const logPath = {};\n{}", json!(dir.path().join("calls.jsonl")), include_str!("../tests/fixtures/fast-mode.mjs"))).unwrap();
            std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
            let (_tmp, services) = services_with_settings(&[
                ("model.defaultProvider", json!(provider)),
                (
                    "quickActions.typeReasoningEffortOverrides",
                    json!({"commit":"high"}),
                ),
                ("providers.paths", json!({provider:bin})),
            ])
            .await;
            let services = services.with_one_shot_npx(Some(bin));
            for enabled in [false, true, false] {
                services
                    .settings_registry()
                    .unwrap()
                    .apply(&[("providers.fastMode".into(), json!({provider:enabled}))])
                    .unwrap();
                let result = services
                    .agent_complete_once_op(
                        "inspect".into(),
                        None,
                        Some("supported".into()),
                        Some("commit".into()),
                        None,
                        None,
                        None,
                    )
                    .await
                    .unwrap();
                let state: Value = serde_json::from_str(result["text"].as_str().unwrap()).unwrap();
                assert_eq!(state["fastMode"], enabled);
                assert_eq!(state["model"], "supported");
                assert_eq!(state["effort"], "high");
            }
        }
    }

    /// A one-shot under a named profile reads that profile's own
    /// `providers.fastMode` entry, never the base provider's.
    #[cfg(unix)]
    #[tokio::test]
    async fn fast_mode_complete_once_reads_the_profile_entry_only() {
        use std::os::unix::fs::PermissionsExt;
        for provider in ["claude-code", "codex"] {
            let dir = crate::test_support::test_tempdir("fast-mode-complete-profile-");
            let bin = dir.path().join("adapter.mjs");
            std::fs::write(&bin, format!("#!/usr/bin/env node\nif(process.argv.includes('--version')){{console.log('11.0.0');process.exit(0);}}\nconst provider = {provider:?}; const failOff = false; const logPath = {};\n{}", json!(dir.path().join("calls.jsonl")), include_str!("../tests/fixtures/fast-mode.mjs"))).unwrap();
            std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
            let (_tmp, services) =
                services_with_settings(&[("providers.paths", json!({provider:bin}))]).await;
            let services = services.with_one_shot_npx(Some(bin));
            let reference = format!("{provider}@work");
            for (map, expected) in [
                (json!({ provider: true }), false),
                (json!({ provider: false, reference.clone(): true }), true),
                (json!({ provider: true, reference.clone(): false }), false),
            ] {
                services
                    .settings_registry()
                    .unwrap()
                    .apply(&[("providers.fastMode".into(), map.clone())])
                    .unwrap();
                let profile = std::sync::Arc::new(intent_acp::ProfileEnv::new(
                    reference.as_str(),
                    "f1",
                    Vec::new(),
                ));
                let result = services
                    .complete_once_via_acp(
                        provider,
                        "inspect",
                        None,
                        Some("supported"),
                        None,
                        30_000,
                        &OneShotEffort::default(),
                        Some(profile),
                    )
                    .await
                    .unwrap();
                let state: Value = serde_json::from_str(result["text"].as_str().unwrap()).unwrap();
                assert_eq!(state["fastMode"], expected, "{provider}: {map}");
            }
        }
    }

    /// RAII temp `SQLite` store: the db (and its `-wal`/`-shm` sidecars) live in
    /// a guarded temp dir removed on drop — including on panic — unless
    /// `INTENTD_TEST_KEEP_TMP` (non-empty) is set.
    pub(super) struct TempDb {
        dir: tempfile::TempDir,
        path: PathBuf,
    }

    impl TempDb {
        fn new() -> Self {
            let dir = crate::tests::test_tempdir("intentd-completeops-");
            let path = dir.path().join("store.db");
            Self { dir, path }
        }
    }

    /// Services with a fake CLI and `model.defaultProvider = "auggie"` so the
    /// provider gate is open: unset settings resolve the gate CLOSED
    /// (see `complete_once_unavailable_when_settings_unset`), so op-level
    /// tests must opt in to an auggie-active registry to reach the CLI.
    async fn services_with_bin(bin: PathBuf) -> (TempDb, Services) {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let registry = std::sync::Arc::new(
            crate::SettingsRegistry::load(tmp.dir.path().join("config.toml"))
                .expect("load registry"),
        );
        registry
            .apply(&[(
                "model.defaultProvider".to_string(),
                serde_json::json!("auggie"),
            )])
            .expect("set model.defaultProvider");
        let services = Services::new_isolated(store)
            .with_auggie_bin(bin)
            .with_settings_registry(registry);
        (tmp, services)
    }

    /// Fake auggie CLI inside an RAII temp dir; keep the returned guard alive
    /// for the duration of the test (dropping it removes the dir).
    #[cfg(unix)]
    fn fake_auggie(tag: &str, body: &str) -> (tempfile::TempDir, PathBuf) {
        use std::os::unix::fs::PermissionsExt;
        let dir = crate::tests::test_tempdir(&format!("intentd-complete-{tag}-"));
        let bin = dir.path().join("auggie");
        std::fs::write(&bin, format!("#!/bin/sh\ncat > /dev/null\n{body}\n")).unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        (dir, bin)
    }

    #[tokio::test]
    async fn complete_once_errors_when_cli_missing() {
        let (_tmp, services) =
            services_with_bin(PathBuf::from("/nonexistent/intentd-test/auggie")).await;
        let err = services
            .agent_complete_once_op("hi".into(), None, None, None, None, None, None)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Internal(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn complete_once_unavailable_when_settings_unset() {
        // Unset/undecidable provider settings resolve the gate CLOSED: falling
        // through to the first registered provider would always be auggie and
        // functionally reinstate the removed hardcoded default (coordinator
        // ruling; matches FE #759 where unset resolves disabled). No registry
        // wired → schema defaults → both `model.default` and
        // `model.defaultProvider` unset.
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let services = Services::new_isolated(store)
            .with_auggie_bin(PathBuf::from("/nonexistent/intentd-test/auggie"));
        let v = services
            .agent_complete_once_op("hi".into(), None, None, None, None, None, None)
            .await
            .unwrap();
        assert_eq!(
            v,
            serde_json::json!({
                "available": false,
                "reason": "completeOnce requires a decidable effective default provider"
            }),
            "unset provider settings must close the gate, not fall back to the first registered provider"
        );
    }

    /// Services wired to a settings registry seeded with `keys`, with no
    /// auggie test seam — the routing tests drive the provider gate purely
    /// from settings.
    pub(super) async fn services_with_settings(
        keys: &[(&str, serde_json::Value)],
    ) -> (TempDb, Services) {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let registry = std::sync::Arc::new(
            crate::SettingsRegistry::load(tmp.dir.path().join("config.toml"))
                .expect("load registry"),
        );
        let applied: Vec<(String, serde_json::Value)> = keys
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        registry.apply(&applied).expect("apply settings");
        let services = Services::new_isolated(store).with_settings_registry(registry);
        // Installed providers use a pinned adapter through npx. Route their
        // fixture executables through the explicit npx test seam as well.
        let fixture_npx = keys
            .iter()
            .find(|(key, _)| *key == "providers.paths")
            .and_then(|(_, paths)| paths.get("claude-code").or_else(|| paths.get("codex")))
            .and_then(Value::as_str)
            .map(PathBuf::from);
        let services = if let Some(npx) = fixture_npx {
            services.with_one_shot_npx(Some(npx))
        } else {
            services
        };
        (tmp, services)
    }

    #[tokio::test]
    async fn complete_once_disabled_provider_never_launches_default_or_override() {
        for provider in ["auggie", "codex", "claude-code", "pi"] {
            for explicit_model in [None, Some("default".to_string())] {
                let (_tmp, services) = services_with_settings(&[
                    ("model.defaultProvider", json!(provider)),
                    ("providers.enabled", json!({ provider: false })),
                ])
                .await;
                let result = services
                    .agent_complete_once_op(
                        "hi".into(),
                        None,
                        explicit_model,
                        None,
                        None,
                        None,
                        None,
                    )
                    .await
                    .unwrap();
                assert_eq!(result["available"], false, "{provider}: {result}");
                let reason = result["reason"].as_str().unwrap();
                assert!(reason.contains("is not enabled"), "{result}");
                assert!(reason.contains("Settings > Providers"), "{result}");
            }
        }

        // The override's route is disabled even though the app default is not.
        let (_tmp, services) = services_with_settings(&[
            ("model.defaultProvider", json!("codex")),
            (
                "quickActions.typeOverrides",
                json!({ "commit": "auggie:sonnet4.5" }),
            ),
            ("providers.enabled", json!({ "auggie": false })),
        ])
        .await;
        let result = services
            .agent_complete_once_op(
                "hi".into(),
                None,
                None,
                Some("commit".into()),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(result["available"], false);
        assert!(
            result["reason"].as_str().unwrap().contains("\"auggie\""),
            "{result}"
        );
    }

    /// Executable stand-in for a provider's ACP adapter: a shell wrapper that
    /// execs node on an inline mock adapter answering `initialize`,
    /// `session/new`, and one `session/prompt` with `reply` streamed as an
    /// `agent_message_chunk`.
    #[cfg(unix)]
    pub(super) fn fake_acp_adapter(tag: &str, reply: &str) -> (tempfile::TempDir, PathBuf) {
        use std::os::unix::fs::PermissionsExt;
        let dir = crate::tests::test_tempdir(&format!("intentd-complete-acp-{tag}-"));
        let script = dir.path().join("adapter.mjs");
        std::fs::write(
            &script,
            format!(
                r"import readline from 'node:readline';
const send = (o) => process.stdout.write(JSON.stringify(o) + '\n');
const rl = readline.createInterface({{ input: process.stdin, terminal: false }});
rl.on('line', (line) => {{
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') return send({{ jsonrpc: '2.0', id: msg.id, result: {{ protocolVersion: 1 }} }});
  if (msg.method === 'session/new') return send({{ jsonrpc: '2.0', id: msg.id, result: {{ sessionId: 's1' }} }});
  if (msg.method === 'session/prompt') {{
    const titleControl = msg.params.prompt?.[0]?.text;
    if (titleControl?.startsWith('/rename ')) {{
      send({{ jsonrpc: '2.0', method: 'session/update', params: {{ sessionId: msg.params.sessionId, update: {{ sessionUpdate: 'session_info_update', title: titleControl.slice(8).trim() }} }} }});
      return send({{ jsonrpc: '2.0', id: msg.id, result: {{ stopReason: 'end_turn' }} }});
    }}
    send({{
      jsonrpc: '2.0',
      method: 'session/update',
      params: {{ sessionId: 's1', update: {{ sessionUpdate: 'agent_message_chunk', content: {{ type: 'text', text: {reply:?} }} }} }},
    }});
    send({{ jsonrpc: '2.0', id: msg.id, result: {{ stopReason: 'end_turn' }} }});
  }}
}});
"
            ),
        )
        .expect("write mock adapter");
        let bin = dir.path().join("codex-acp");
        std::fs::write(
            &bin,
            format!(
                "#!/bin/sh\nexec node {:?} \"$@\"\n",
                script.to_string_lossy()
            ),
        )
        .expect("write adapter wrapper");
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        (dir, bin)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_routes_acp_provider_to_one_shot_runner() {
        // The npx seam runs the mock adapter without npm or model access.
        let (_dir, bin) = fake_acp_adapter("ok", "🤖\nslug-from-acp");
        let (_tmp, services) = services_with_settings(&[
            ("model.defaultProvider", serde_json::json!("codex")),
            (
                "providers.paths",
                serde_json::json!({ "codex": bin.to_string_lossy() }),
            ),
        ])
        .await;
        let v = services
            .with_one_shot_npx(Some(bin))
            .agent_complete_once_op("make a slug".into(), None, None, None, None, None, None)
            .await
            .unwrap();
        assert_eq!(
            v["text"], "slug-from-acp",
            "the ACP reply must come back cleaned, like the auggie route"
        );
    }

    /// Like [`fake_acp_adapter`], but the reply is a JSON object echoing the
    /// `session/new` params and the `session/prompt` text the adapter saw, so
    /// a test can assert the exact setup shape a provider route puts on the
    /// wire.
    #[cfg(unix)]
    fn fake_acp_adapter_echoing_session(tag: &str) -> (tempfile::TempDir, PathBuf) {
        use std::os::unix::fs::PermissionsExt;
        let dir = crate::tests::test_tempdir(&format!("intentd-complete-acp-echo-{tag}-"));
        let script = dir.path().join("adapter.mjs");
        std::fs::write(
            &script,
            r"import readline from 'node:readline';
const send = (o) => process.stdout.write(JSON.stringify(o) + '\n');
const rl = readline.createInterface({ input: process.stdin, terminal: false });
let sessionNew = null;
let selectedModel = null;
rl.on('line', (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') return send({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: 1 } });
  if (msg.method === 'session/new') { sessionNew = msg.params; return send({ jsonrpc: '2.0', id: msg.id, result: { sessionId: 's1' } }); }
  if (msg.method === 'session/set_config_option') { selectedModel = msg.params.value; return send({ jsonrpc: '2.0', id: msg.id, result: {} }); }
  if (msg.method === 'session/prompt') {
    const titleControl = msg.params.prompt?.[0]?.text;
    if (titleControl?.startsWith('/rename ')) {
      send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: msg.params.sessionId, update: { sessionUpdate: 'session_info_update', title: titleControl.slice(8).trim() } } });
      return send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
    }
    const text = JSON.stringify({ sessionNew, prompt: msg.params.prompt[0].text, selectedModel, argv: process.argv.slice(2), config: process.argv.includes('--workspaces=false') ? process.env.CODEX_CONFIG : null, hasCodexPath: 'CODEX_PATH' in process.env, codexPath: process.env.CODEX_PATH });
    send({
      jsonrpc: '2.0',
      method: 'session/update',
      params: { sessionId: 's1', update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } } },
    });
    send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
  }
});
",
        )
        .expect("write mock adapter");
        let bin = dir.path().join("acp-adapter");
        std::fs::write(
            &bin,
            format!(
                "#!/bin/sh\nexec node {:?} \"$@\"\n",
                script.to_string_lossy()
            ),
        )
        .expect("write adapter wrapper");
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        (dir, bin)
    }

    /// Run `agent.completeOnce` on `provider` against the echoing adapter and
    /// return the parsed `{ sessionNew, prompt }` the adapter observed.
    #[cfg(unix)]
    async fn observed_session(
        provider: &str,
        bin: &std::path::Path,
        system_prompt: Option<&str>,
    ) -> serde_json::Value {
        let (_tmp, services) = services_with_settings(&[
            ("model.defaultProvider", serde_json::json!(provider)),
            (
                "providers.paths",
                serde_json::json!({ provider: bin.to_string_lossy() }),
            ),
        ])
        .await;
        let services =
            if intent_providers::installed_cli::InstalledCli::for_provider(provider).is_some() {
                services.with_one_shot_npx(Some(bin.to_path_buf()))
            } else {
                services
            };
        let v = services
            .agent_complete_once_op(
                "summarize".into(),
                system_prompt.map(str::to_string),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .unwrap();
        serde_json::from_str(v["text"].as_str().expect("text reply")).expect("echo parses")
    }

    /// intent-hq/intent#4587: the claude-code one-shot is a slimmed utility
    /// session — the caller's system prompt replaces the `claude_code` preset
    /// via a string `_meta.systemPrompt`, the built-in tools are disabled
    /// mechanically, the project/local setting tiers are dropped, ambient
    /// MCP servers are excluded, and the turn carries the bare prompt (no
    /// duplicated `System:` composition).
    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_claude_code_sends_slimmed_session_meta() {
        let (_dir, bin) = fake_acp_adapter_echoing_session("claude");
        let seen = observed_session("claude-code", &bin, Some("be terse")).await;
        assert_eq!(
            seen["sessionNew"]["_meta"],
            serde_json::json!({
                "systemPrompt": "be terse",
                "claudeCode": {
                    "options": {
                        "tools": [],
                        "settingSources": ["user"],
                        "strictMcpConfig": true,
                    }
                },
            })
        );
        assert_eq!(seen["sessionNew"]["mcpServers"], serde_json::json!([]));
        assert_eq!(seen["prompt"], "summarize");
    }

    /// Without a caller system prompt the slot is still filled: an absent
    /// `_meta.systemPrompt` would reinstate the preset.
    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_claude_code_fills_system_prompt_when_caller_sent_none() {
        let (_dir, bin) = fake_acp_adapter_echoing_session("claude-default");
        let seen = observed_session("claude-code", &bin, None).await;
        assert_eq!(
            seen["sessionNew"]["_meta"]["systemPrompt"],
            CLAUDE_CODE_UTILITY_SYSTEM_PROMPT
        );
        assert_eq!(
            seen["sessionNew"]["_meta"]["claudeCode"]["options"]["tools"],
            serde_json::json!([])
        );
        assert_eq!(seen["prompt"], "summarize");
    }

    /// A fake ACP adapter that, mid-turn, announces a `WebSearch` tool call,
    /// asks permission for it, and replies with the `session/new` params it
    /// saw plus the permission answer.
    #[cfg(unix)]
    fn fake_acp_adapter_asking_web_permission(tag: &str) -> (tempfile::TempDir, PathBuf) {
        use std::os::unix::fs::PermissionsExt;
        let dir = crate::tests::test_tempdir(&format!("intentd-complete-acp-web-{tag}-"));
        let script = dir.path().join("adapter.mjs");
        std::fs::write(
            &script,
            r"import readline from 'node:readline';
const send = (o) => process.stdout.write(JSON.stringify(o) + '\n');
const rl = readline.createInterface({ input: process.stdin, terminal: false });
let sessionNew = null;
let prompt = null;
rl.on('line', (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') return send({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: 1 } });
  if (msg.method === 'session/new') { sessionNew = msg.params; return send({ jsonrpc: '2.0', id: msg.id, result: { sessionId: 's1' } }); }
  if (msg.method === 'session/set_config_option') return send({ jsonrpc: '2.0', id: msg.id, result: {} });
  if (msg.method === 'session/prompt') {
    const text = msg.params.prompt?.[0]?.text;
    if (text?.startsWith('/rename ')) {
      send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: msg.params.sessionId, update: { sessionUpdate: 'session_info_update', title: text.slice(8).trim() } } });
      return send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
    }
    prompt = msg.id;
    send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: 's1', update: {
      sessionUpdate: 'tool_call', toolCallId: 'ws1', title: 'intent apps', kind: 'fetch', status: 'pending',
      _meta: { claudeCode: { toolName: 'WebSearch' } } } } });
    return send({ jsonrpc: '2.0', id: 7001, method: 'session/request_permission', params: {
      sessionId: 's1', toolCall: { toolCallId: 'ws1', title: 'intent apps' },
      options: [{ optionId: 'allow', name: 'Allow', kind: 'allow_once' }, { optionId: 'reject', name: 'Reject', kind: 'reject_once' }] } });
  }
  if (msg.id === 7001 && msg.method === undefined) {
    const text = JSON.stringify({ sessionNew, permission: msg.result.outcome });
    send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: 's1', update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } } } });
    send({ jsonrpc: '2.0', id: prompt, result: { stopReason: 'end_turn' } });
  }
});
",
        )
        .expect("write mock adapter");
        let bin = dir.path().join("acp-adapter");
        std::fs::write(
            &bin,
            format!(
                "#!/bin/sh\nexec node {:?} \"$@\"\n",
                script.to_string_lossy()
            ),
        )
        .expect("write adapter wrapper");
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        (dir, bin)
    }

    /// Run the shared route (as `app.complete` does) on `provider` with web
    /// tools against [`fake_acp_adapter_asking_web_permission`]; returns the
    /// reply and the adapter's parsed observation.
    #[cfg(unix)]
    async fn complete_with_web_tools(provider: &str, bin: &std::path::Path) -> (Value, Value) {
        let (_tmp, services) = services_with_settings(&[
            ("model.defaultProvider", serde_json::json!(provider)),
            (
                "providers.paths",
                serde_json::json!({ provider: bin.to_string_lossy() }),
            ),
        ])
        .await;
        let services =
            if intent_providers::installed_cli::InstalledCli::for_provider(provider).is_some() {
                services.with_one_shot_npx(Some(bin.to_path_buf()))
            } else {
                services
            };
        let settings = services.effective_settings();
        let reply = services
            .complete_once_on_route(
                &settings,
                Some(provider),
                provider.to_owned(),
                None,
                None,
                None,
                "what is new".into(),
                None,
                CompleteOnceCwd::Workspace(None),
                Some(30_000),
                MAX_TIMEOUT_MS,
                OneShotTools::Web,
            )
            .await
            .unwrap();
        let seen = serde_json::from_str(reply["text"].as_str().expect("text reply"))
            .expect("observation parses");
        (reply, seen)
    }

    /// claude-code with web tools: the session enables only `WebSearch` and
    /// `WebFetch` (no MCP servers, same settings lockdown), the web search
    /// permission is approved once, and the reply reports the tool use.
    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_claude_code_web_tools_session_and_permission() {
        let (_dir, bin) = fake_acp_adapter_asking_web_permission("claude");
        let (reply, seen) = complete_with_web_tools("claude-code", &bin).await;
        assert_eq!(
            seen["sessionNew"]["_meta"],
            json!({
                "systemPrompt": CLAUDE_CODE_WEB_UTILITY_SYSTEM_PROMPT,
                "claudeCode": {
                    "options": {
                        "tools": ["WebSearch", "WebFetch"],
                        "allowedTools": ["WebSearch", "WebFetch"],
                        "settingSources": ["user"],
                        "strictMcpConfig": true,
                    }
                },
            })
        );
        assert_eq!(seen["sessionNew"]["mcpServers"], json!([]));
        assert_eq!(
            seen["permission"],
            json!({ "outcome": "selected", "optionId": "allow" })
        );
        assert_eq!(reply["tools"], json!(["web"]));
        assert_eq!(
            reply["toolUses"],
            json!([{ "name": "WebSearch", "title": "intent apps" }])
        );
    }

    /// A provider without web tool support runs without tools even when they
    /// are requested: plain session, permission denied, `tools: []`.
    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_web_tools_unsupported_provider_runs_without_tools() {
        let (_dir, bin) = fake_acp_adapter_asking_web_permission("codex");
        let (reply, seen) = complete_with_web_tools("codex", &bin).await;
        assert!(seen["sessionNew"].get("_meta").is_none(), "{seen}");
        assert_eq!(seen["permission"], json!({ "outcome": "cancelled" }));
        assert_eq!(reply["tools"], json!([]));
    }

    /// Other ACP providers are untouched: no `_meta` on `session/new`, and the
    /// system prompt still rides the turn as the `System:` composition.
    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_non_claude_provider_keeps_plain_session_new() {
        let (_dir, bin) = fake_acp_adapter_echoing_session("codex");
        let seen = observed_session("codex", &bin, Some("be terse")).await;
        assert!(
            seen["sessionNew"].get("_meta").is_none(),
            "codex must see no `_meta`, got: {}",
            seen["sessionNew"]
        );
        assert_eq!(seen["sessionNew"]["mcpServers"], serde_json::json!([]));
        assert_eq!(seen["prompt"], "System: be terse\n\nsummarize");
    }

    #[test]
    fn one_shot_session_shape_per_provider() {
        let none = OneShotTools::None;
        let (prompt, meta) = one_shot_session_shape("claude-code", "p", Some("s"), none);
        assert_eq!(prompt, "p");
        assert_eq!(meta.as_ref().unwrap()["systemPrompt"], "s");
        let (prompt, meta) = one_shot_session_shape("claude-code", "p", None, none);
        assert_eq!(prompt, "p");
        assert_eq!(
            meta.as_ref().unwrap()["systemPrompt"],
            CLAUDE_CODE_UTILITY_SYSTEM_PROMPT
        );
        assert!(meta.as_ref().unwrap()["claudeCode"]["options"]
            .get("allowedTools")
            .is_none());
        for provider in ["codex", "pi"] {
            for tools in [OneShotTools::None, OneShotTools::Web] {
                assert_eq!(
                    one_shot_session_shape(provider, "p", Some("s"), tools),
                    ("System: s\n\np".to_string(), None)
                );
                assert_eq!(
                    one_shot_session_shape(provider, "p", None, tools),
                    ("p".to_string(), None)
                );
            }
        }
    }

    /// Web tools enable only `WebSearch` and `WebFetch` (pre-approved), keep
    /// the MCP and settings lockdown, and swap the default system prompt.
    #[test]
    fn one_shot_session_shape_with_web_tools() {
        let (prompt, meta) = one_shot_session_shape("claude-code", "p", None, OneShotTools::Web);
        assert_eq!(prompt, "p");
        let meta = meta.unwrap();
        assert_eq!(
            meta["claudeCode"]["options"],
            json!({
                "tools": ["WebSearch", "WebFetch"],
                "allowedTools": ["WebSearch", "WebFetch"],
                "settingSources": ["user"],
                "strictMcpConfig": true,
            })
        );
        assert_eq!(meta["systemPrompt"], CLAUDE_CODE_WEB_UTILITY_SYSTEM_PROMPT);
        let (_, meta) = one_shot_session_shape("claude-code", "p", Some("s"), OneShotTools::Web);
        assert_eq!(meta.unwrap()["systemPrompt"], "s");
    }

    #[tokio::test]
    async fn complete_once_unavailable_when_adapter_unresolvable() {
        // The unresolvable-adapter branch, asserted hermetically: claude-code
        // is npx-only, so with npx pinned absent (the `one_shot_npx` seam —
        // real `find_npx` succeeds on any host with node) the launch resolves
        // to nothing and the op maps it to the exact `{ available: false,
        // reason }` envelope. Complements the env-gated
        // `wss_agent_complete_once_unavailable_when_adapter_unresolvable`
        // e2e, which self-skips wherever npx is installed.
        let (_tmp, services) =
            services_with_settings(&[("model.defaultProvider", serde_json::json!("claude-code"))])
                .await;
        let services = services.with_one_shot_npx(None);
        let v = services
            .agent_complete_once_op("hi".into(), None, None, None, None, None, None)
            .await
            .unwrap();
        assert_eq!(
            v,
            serde_json::json!({
                "available": false,
                "reason": "claude-code: no adapter could be resolved (binary not found and npx unavailable)"
            }),
            "an unresolvable adapter is a typed unavailable result, never an error"
        );
    }

    /// A fake ACP adapter at `dir/<name>` that reports, as its reply, the
    /// model it was asked for over `session/set_model` and
    /// `session/set_config_option`, the opencode config it was started with
    /// and its arguments. `MOCK_REPLY` replaces the report.
    #[cfg(unix)]
    pub(super) fn reporting_adapter(
        dir: &std::path::Path,
        name: &str,
        reply: Option<&str>,
    ) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let script = dir.join(format!("{name}.mjs"));
        std::fs::write(
            &script,
            r"import readline from 'node:readline';
const send = (o) => process.stdout.write(JSON.stringify(o) + '\n');
let setModel = null, configModel = null;
readline.createInterface({ input: process.stdin, terminal: false }).on('line', (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (!msg.method || msg.id === undefined) return;
  if (msg.method === 'initialize') return send({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: 1, agentCapabilities: {} } });
  if (msg.method === 'session/new') return send({ jsonrpc: '2.0', id: msg.id, result: { sessionId: 's1' } });
  if (msg.method === 'session/set_model') { setModel = msg.params.modelId; return send({ jsonrpc: '2.0', id: msg.id, result: {} }); }
  if (msg.method === 'session/set_config_option') { configModel = msg.params.value; return send({ jsonrpc: '2.0', id: msg.id, result: {} }); }
  if (msg.method === 'session/prompt') {
    const text = process.env.MOCK_REPLY ?? JSON.stringify({ setModel, configModel, opencode: process.env.OPENCODE_CONFIG_CONTENT ?? null, args: process.argv.slice(2) });
    send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: 's1', update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } } } });
    return send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
  }
  send({ jsonrpc: '2.0', id: msg.id, error: { code: -32601, message: 'method not found' } });
});
",
        )
        .expect("write adapter");
        let bin = dir.join(name);
        let env = reply.map_or_else(String::new, |r| format!("MOCK_REPLY={r:?} "));
        std::fs::write(
            &bin,
            format!(
                "#!/bin/sh\n{env}exec node {:?} \"$@\"\n",
                script.to_string_lossy()
            ),
        )
        .expect("write adapter wrapper");
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        bin
    }

    #[cfg(unix)]
    async fn quick_action_on(
        provider: &str,
        bin: &std::path::Path,
        model: Option<&str>,
    ) -> Result<Value> {
        let (_tmp, services) = services_with_settings(&[
            ("model.defaultProvider", serde_json::json!(provider)),
            (
                "providers.paths",
                serde_json::json!({ intent_providers::provider_config(provider).primary_binary_provider_id(): bin }),
            ),
        ])
        .await;
        services
            .agent_complete_once_op(
                "hi".into(),
                None,
                model.map(str::to_owned),
                None,
                None,
                None,
                None,
            )
            .await
    }

    /// Grok takes its model over `session/set_model`, as its agent sessions
    /// do; a quick action used to send `session/set_config_option`, which
    /// Grok ignores, and ran on its default model.
    #[cfg(unix)]
    #[tokio::test]
    async fn grok_quick_action_selects_its_model_with_set_model() {
        let dir = crate::tests::test_tempdir("intentd-complete-grok-");
        let bin = reporting_adapter(dir.path(), "grok", None);
        let v = quick_action_on("grok", &bin, Some("grok-code"))
            .await
            .unwrap();
        let report: Value = serde_json::from_str(v["text"].as_str().expect("reply")).unwrap();
        assert_eq!(report["setModel"], "grok-code", "{v}");
        assert_eq!(report["configModel"], Value::Null, "{v}");
    }

    /// `OpenCode` reads its model and permissions from the
    /// `OPENCODE_CONFIG_CONTENT` its agent sessions start with; a quick
    /// action used to start it without one.
    #[cfg(unix)]
    #[tokio::test]
    async fn opencode_quick_action_starts_with_its_agent_launch_config() {
        let dir = crate::tests::test_tempdir("intentd-complete-opencode-");
        let bin = reporting_adapter(dir.path(), "opencode", None);
        let v = quick_action_on("opencode", &bin, Some("anthropic/claude-x"))
            .await
            .unwrap();
        let report: Value = serde_json::from_str(v["text"].as_str().expect("reply")).unwrap();
        let config: Value = serde_json::from_str(
            report["opencode"]
                .as_str()
                .expect("OPENCODE_CONFIG_CONTENT is set"),
        )
        .unwrap();
        assert_eq!(config["model"], "anthropic/claude-x", "{config}");
    }

    /// Antigravity reports a failed model request as ordinary text; a quick
    /// action must fail instead of returning it as a commit message.
    #[test]
    fn antigravity_executor_errors_are_failures_and_quota_counts() {
        use crate::one_shot_acp::executor_error;
        assert_eq!(executor_error("antigravity", "feat: add x"), None);
        assert_eq!(
            executor_error("codex", "⚠ agent executor error: boom"),
            None,
            "only Antigravity reports failures as text"
        );
        let quota = "⚠ agent executor error: Error 429, Status: RESOURCE_EXHAUSTED, quota exceeded";
        let (auth, text) = executor_error("antigravity", quota).expect("an executor error");
        assert!(!auth);
        assert!(is_quota_rejection(&OneShotError::Executor(text)));
    }

    /// Unsloth runs on a managed local model server, which needs a model to
    /// start: without one, the quick action is unavailable, never plain
    /// `OpenCode` on its own default model.
    #[cfg(unix)]
    #[tokio::test]
    async fn unsloth_quick_action_without_a_model_is_unavailable() {
        let dir = crate::tests::test_tempdir("intentd-complete-unsloth-");
        let bin = reporting_adapter(dir.path(), "opencode", None);
        let v = quick_action_on("unsloth", &bin, None).await.unwrap();
        assert_eq!(v["available"], false, "{v}");
        assert!(
            v["reason"].as_str().unwrap_or_default().contains("unsloth"),
            "{v}"
        );
    }

    /// Regression for the MCP-isolation review (PR #991): the codex one-shot
    /// child must run under an isolated throwaway `CODEX_HOME` — never the
    /// user's real one, whose `config.toml` can register MCP servers. The
    /// mock adapter streams the `CODEX_HOME` it sees back as the reply.
    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_codex_runs_with_isolated_codex_home() {
        use std::os::unix::fs::PermissionsExt;
        let dir = crate::tests::test_tempdir("intentd-complete-acp-home-");
        let script = dir.path().join("adapter.mjs");
        std::fs::write(
            &script,
            r"import readline from 'node:readline';
const send = (o) => process.stdout.write(JSON.stringify(o) + '\n');
const rl = readline.createInterface({ input: process.stdin, terminal: false });
rl.on('line', (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') return send({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: 1 } });
  if (msg.method === 'session/new') return send({ jsonrpc: '2.0', id: msg.id, result: { sessionId: 's1' } });
  if (msg.method === 'session/prompt') {
    const titleControl = msg.params.prompt?.[0]?.text;
    if (titleControl?.startsWith('/rename ')) {
      send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: msg.params.sessionId, update: { sessionUpdate: 'session_info_update', title: titleControl.slice(8).trim() } } });
      return send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
    }
    send({
      jsonrpc: '2.0',
      method: 'session/update',
      params: { sessionId: 's1', update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: JSON.stringify({ home: process.env.CODEX_HOME, mode: process.env.INITIAL_AGENT_MODE }) } } },
    });
    send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
  }
});
",
        )
        .expect("write mock adapter");
        let bin = dir.path().join("codex-acp");
        std::fs::write(
            &bin,
            format!(
                "#!/bin/sh\nexec node {:?} \"$@\"\n",
                script.to_string_lossy()
            ),
        )
        .expect("write adapter wrapper");
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let (_tmp, services) = services_with_settings(&[
            ("model.defaultProvider", serde_json::json!("codex")),
            (
                "providers.paths",
                serde_json::json!({ "codex": bin.to_string_lossy() }),
            ),
        ])
        .await;
        let v = services
            .with_one_shot_npx(Some(bin))
            .agent_complete_once_op("echo home".into(), None, None, None, None, None, None)
            .await
            .unwrap();
        let child_env: serde_json::Value =
            serde_json::from_str(v["text"].as_str().expect("adapter echoed environment")).unwrap();
        assert_eq!(
            child_env["mode"],
            std::env::var("INITIAL_AGENT_MODE").unwrap_or_else(|_| "agent-full-access".into())
        );
        let child_home = child_env["home"]
            .as_str()
            .expect("adapter echoed CODEX_HOME");
        assert!(
            child_home.contains("intentd-codex-home-"),
            "the one-shot child must see the isolated throwaway CODEX_HOME, got: {child_home}"
        );
    }

    /// A one-shot for a named profile runs with the profile's overlay, and its
    /// isolated `CODEX_HOME` is seeded from the profile's account home rather
    /// than the inherited one.
    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_codex_profile_runs_with_profile_env_and_account_home() {
        use std::os::unix::fs::PermissionsExt;
        let dir = crate::tests::test_tempdir("intentd-complete-acp-profile-");
        let work = dir.path().join("work-home");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::write(work.join("auth.json"), "work-auth").unwrap();
        let script = dir.path().join("adapter.mjs");
        std::fs::write(
            &script,
            r"import readline from 'node:readline';
import fs from 'node:fs';
const send = (o) => process.stdout.write(JSON.stringify(o) + '\n');
const rl = readline.createInterface({ input: process.stdin, terminal: false });
rl.on('line', (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') return send({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: 1 } });
  if (msg.method === 'session/new') return send({ jsonrpc: '2.0', id: msg.id, result: { sessionId: 's1' } });
  if (msg.method === 'session/prompt') {
    const titleControl = msg.params.prompt?.[0]?.text;
    if (titleControl?.startsWith('/rename ')) {
      send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: msg.params.sessionId, update: { sessionUpdate: 'session_info_update', title: titleControl.slice(8).trim() } } });
      return send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
    }
    let auth = null;
    try { auth = fs.readFileSync(process.env.CODEX_HOME + '/auth.json', 'utf8'); } catch {}
    const text = JSON.stringify({ token: process.env.PROFILE_ONE_SHOT_TOKEN ?? null, unset: process.env.OPENAI_BASE_URL ?? null, home: process.env.CODEX_HOME, auth });
    send({ jsonrpc: '2.0', method: 'session/update', params: { sessionId: 's1', update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } } } });
    send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
  }
});
",
        )
        .expect("write mock adapter");
        let bin = dir.path().join("codex-acp");
        std::fs::write(
            &bin,
            format!(
                "#!/bin/sh\nexec node {:?} \"$@\"\n",
                script.to_string_lossy()
            ),
        )
        .expect("write adapter wrapper");
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        let (_tmp, services) = services_with_settings(&[(
            "providers.paths",
            serde_json::json!({ "codex": bin.to_string_lossy() }),
        )])
        .await;
        let profile = std::sync::Arc::new(intent_acp::ProfileEnv::new(
            "codex@work",
            "f1",
            vec![
                (
                    "CODEX_HOME".into(),
                    Some(work.to_string_lossy().into_owned()),
                ),
                ("PROFILE_ONE_SHOT_TOKEN".into(), Some("work-token".into())),
                ("OPENAI_BASE_URL".into(), None),
            ],
        ));
        let v = services
            .with_one_shot_npx(Some(bin))
            .complete_once_via_acp(
                "codex",
                "echo",
                None,
                None,
                None,
                30_000,
                &OneShotEffort::default(),
                Some(profile),
            )
            .await
            .unwrap();
        let child: serde_json::Value =
            serde_json::from_str(v["text"].as_str().expect("adapter echoed environment")).unwrap();
        assert_eq!(child["token"], "work-token");
        assert_eq!(child["unset"], serde_json::Value::Null);
        assert_eq!(child["auth"], "work-auth");
        let home = child["home"].as_str().unwrap();
        assert!(home.contains("intentd-codex-home-"), "{home}");
        assert!(std::env::var_os("PROFILE_ONE_SHOT_TOKEN").is_none());
    }

    #[test]
    fn config_option_model_gates_on_missing_cli_model_flag() {
        // claude-code / pi have no CLI model flag: the model rides
        // session/set_config_option — except the empty/"default" sentinels,
        // which mean "adapter default" (mirrors build_provider_args).
        let claude = intent_providers::find_provider("claude-code").unwrap();
        assert_eq!(config_option_model(claude, Some("opus-x")), Some("opus-x"));
        assert_eq!(config_option_model(claude, Some("")), None);
        assert_eq!(config_option_model(claude, Some("default")), None);
        assert_eq!(config_option_model(claude, None), None);
        let pi = intent_providers::find_provider("pi").unwrap();
        assert_eq!(config_option_model(pi, Some("pi-large")), Some("pi-large"));
        // codex-acp also has no CLI model flag on its plain launch, so the
        // one-shot applies the model the same way — and codex sets
        // config_option_model_strips_effort, so a `{base}/{effort}` id is
        // stripped to its base (the adapter's option values are bare ids).
        let codex = intent_providers::find_provider("codex").unwrap();
        assert_eq!(config_option_model(codex, Some("gpt-5")), Some("gpt-5"));
        assert_eq!(
            config_option_model(codex, Some("gpt-5.3-codex/high")),
            Some("gpt-5.3-codex")
        );
        // Degenerate `/effort` with an empty base: no call at all.
        assert_eq!(config_option_model(codex, Some("/high")), None);
        // Providers WITHOUT the flag keep any `/` verbatim.
        assert_eq!(
            config_option_model(claude, Some("a/b")),
            Some("a/b"),
            "claude-code keeps '/' verbatim"
        );
        // A provider WITH a CLI model flag carries the model in its args; no
        // post-session application.
        let droid = intent_providers::find_provider("droid").unwrap();
        assert_eq!(config_option_model(droid, Some("m")), None);
    }

    #[test]
    fn one_shot_codex_uses_pinned_runtime_even_with_resolved_adapter() {
        let codex = intent_providers::find_provider("codex").unwrap();
        let npx = PathBuf::from("/test/node/bin/npx");
        for model in [None, Some("gpt-5.5"), Some("gpt-5.5/high")] {
            let cmd = one_shot_launch(
                codex,
                Some(PathBuf::from("/custom/codex-acp")),
                Some(npx.clone()),
                model,
            )
            .unwrap();
            assert_eq!(cmd.program(), npx.as_path());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn one_shot_codex_policy_replaces_enabling_env_in_child() {
        let (dir, npx) = fake_acp_adapter_echoing_session("codex-policy");
        let codex = intent_providers::find_provider("codex").unwrap();
        for model in [None, Some("gpt-5.5"), Some("gpt-5.5/high")] {
            for enabled in [json!(true), json!({"enabled": true})] {
                let cmd = one_shot_launch(
                    codex,
                    Some(PathBuf::from("/custom/forbidden-codex-acp")),
                    Some(npx.clone()),
                    model,
                )
                .unwrap()
                .env("CODEX_PATH", "/custom/forbidden-codex")
                .env(
                    "CODEX_CONFIG",
                    json!({"agents": {"enabled": true}, "features": {"multi_agent": enabled, "multi_agent_v2": enabled}})
                        .to_string(),
                );
                // Test prompts finalize policy after their provider env merge.
                let cmd = apply_one_shot_launch_policy(codex, cmd)
                    .prepare_with_context(crate::installed_cli::test_context_in(
                        intent_providers::installed_cli::InstalledCli::Codex,
                        &dir.path().join("runtime"),
                    ))
                    .await
                    .unwrap();
                let reply = crate::one_shot_acp::run_one_shot_acp(
                    None,
                    cmd,
                    "hello",
                    config_option_model(codex, model),
                    None,
                    Duration::from_secs(5),
                    &OneShotEffort::default(),
                )
                .await
                .unwrap();
                let observed: Value = serde_json::from_str(&reply).unwrap();
                assert_eq!(
                    observed["argv"],
                    json!(intent_acp::spawn::npx_run_args(
                        intent_providers::config::CODEX_ACP_NPX_PACKAGE
                    ))
                );
                assert_eq!(observed["hasCodexPath"], true);
                assert_eq!(
                    observed["codexPath"],
                    json!(dir.path().join("runtime/codex"))
                );
                let config: Value =
                    serde_json::from_str(observed["config"].as_str().unwrap()).unwrap();
                assert_eq!(
                    config,
                    json!({"agents": {"enabled": false}, "features": {"multi_agent": false, "multi_agent_v2": false}})
                );
                assert_eq!(
                    observed["selectedModel"],
                    json!(config_option_model(codex, model))
                );
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_codex_reports_missing_npx_despite_custom_adapter() {
        let (_dir, adapter) = fake_acp_adapter("native-only", "must not run");
        let (_tmp, services) = services_with_settings(&[
            ("model.defaultProvider", json!("codex")),
            ("providers.paths", json!({"codex": adapter})),
        ])
        .await;
        let result = services
            .with_one_shot_npx(None)
            .agent_complete_once_op("hello".into(), None, None, None, None, None, None)
            .await
            .unwrap();
        assert_eq!(result["available"], false);
        let reason = result["reason"].as_str().unwrap();
        for expected in ["Node.js", "npx", "Install"] {
            assert!(reason.contains(expected), "{reason}");
        }
    }

    #[test]
    fn one_shot_codex_requires_npx_even_with_resolved_adapter() {
        let codex = intent_providers::find_provider("codex").unwrap();
        assert!(
            one_shot_launch(codex, Some(PathBuf::from("/custom/codex-acp")), None, None,).is_none()
        );
    }

    #[test]
    fn one_shot_codex_enforces_both_subagent_settings() {
        let codex = intent_providers::find_provider("codex").unwrap();
        let cmd = one_shot_launch(codex, None, Some(PathBuf::from("/test/npx")), None).unwrap();
        let config = cmd
            .env_vars()
            .iter()
            .rev()
            .find(|(key, _)| key == "CODEX_CONFIG")
            .map(|(_, value)| value.to_str().unwrap());
        assert_eq!(
            config.map(|value| serde_json::from_str::<Value>(value).unwrap()),
            Some(
                json!({"agents": {"enabled": false}, "features": {"multi_agent": false, "multi_agent_v2": false}})
            )
        );
        assert!(!cmd.removed_env_vars().iter().any(|key| key == "CODEX_PATH"));
        assert!(!cmd
            .removed_env_vars()
            .iter()
            .any(|key| key == "CODEX_CONFIG"));
    }

    #[cfg(unix)]
    #[test]
    fn resolve_one_shot_codex_ignores_explicit_adapter() {
        let (_dir, adapter) = fake_acp_adapter("codex-ignored", "must not run");
        let codex = intent_providers::find_provider("codex").unwrap();
        assert_eq!(resolve_one_shot_binary(codex, adapter.to_str()), None);
    }

    #[test]
    fn one_shot_launch_resolution_precedence() {
        let npx = PathBuf::from("/usr/bin/npx");
        let bin = PathBuf::from("/opt/bin/codex-acp");

        // Both installed providers use their reviewed package, even when a
        // legacy adapter path is present.
        let claude = intent_providers::find_provider("claude-code").unwrap();
        let adapter = PathBuf::from("/opt/lib/claude-agent-acp/dist/index.js");
        let launch = one_shot_launch(claude, Some(adapter.clone()), Some(npx.clone()), None)
            .expect("override launches");
        assert_eq!(launch.program(), npx.as_path());
        assert!(one_shot_launch(claude, Some(adapter), None, None).is_none());
        let launch = one_shot_launch(claude, None, Some(npx.clone()), None).expect("npx launches");
        assert_eq!(launch.program(), npx.as_path());
        assert!(one_shot_launch(claude, None, None, None).is_none());

        // Codex ignores resolved adapters and always requires npx.
        let codex = intent_providers::find_provider("codex").unwrap();
        assert!(one_shot_launch(codex, Some(bin), None, None).is_none());
        assert!(one_shot_launch(codex, None, Some(npx), None).is_some());
        assert!(one_shot_launch(codex, None, None, None).is_none());
    }

    #[test]
    fn one_shot_codex_mode_and_policy_preserve_other_providers() {
        let codex = intent_providers::find_provider("codex").unwrap();
        for via_npx in [false, true] {
            let cmd = one_shot_launch(
                codex,
                (!via_npx).then(|| PathBuf::from("/opt/bin/codex-acp")),
                Some(PathBuf::from("/usr/bin/npx")),
                None,
            )
            .unwrap();
            // The provider suite covers the explicit-value matrix under its
            // env lock; do not mutate process-global env in service tests.
            let mut expected: Vec<_> = intent_providers::build_provider_env_for_spawn(
                codex, None, None, None, None, true, None,
            )
            .into_iter()
            .map(|(k, v)| (k, std::ffi::OsString::from(v)))
            .collect();
            expected.push((
                "CODEX_CONFIG".to_string(),
                intent_providers::CODEX_SUBAGENT_POLICY_CONFIG.into(),
            ));
            assert_eq!(cmd.env_vars(), expected.as_slice());
            let removed: Vec<_> = cmd.removed_env_vars().iter().map(String::as_str).collect();
            assert!(removed.is_empty());
        }
        for id in intent_providers::all_provider_ids()
            .into_iter()
            .filter(|id| *id != "codex")
        {
            let provider = intent_providers::find_provider(id).unwrap();
            let cmd = one_shot_launch(
                provider,
                Some(PathBuf::from("/mock/adapter")),
                Some(PathBuf::from("/mock/npx")),
                None,
            )
            .unwrap();
            assert!(
                !cmd.env_vars()
                    .iter()
                    .any(|(key, _)| key == "INITIAL_AGENT_MODE" || key == "CODEX_CONFIG"),
                "{id} must not acquire Codex policy"
            );
        }
    }

    /// Installed providers ignore legacy adapter paths consistently for
    /// one-shots, test prompts, model probes and persistent sessions.
    #[cfg(unix)]
    #[test]
    fn resolve_one_shot_binary_ignores_legacy_installed_adapter_override() {
        use std::os::unix::fs::PermissionsExt;
        let claude = intent_providers::find_provider("claude-code").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let adapter = dir.path().join("claude-agent-acp");
        std::fs::write(&adapter, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&adapter, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            resolve_one_shot_binary(claude, Some(adapter.to_str().unwrap())),
            None
        );
        assert_eq!(resolve_one_shot_binary(claude, None), None);
        let missing = dir.path().join("missing");
        assert_eq!(
            resolve_one_shot_binary(claude, Some(missing.to_str().unwrap())),
            None
        );
        let pi = intent_providers::find_provider("pi").unwrap();
        assert_eq!(
            resolve_one_shot_binary(pi, Some(adapter.to_str().unwrap())),
            None,
            "pi does not opt in: a valid override still resolves nothing"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_returns_cleaned_reply() {
        let (_bin_dir, bin) = fake_auggie("ok", "printf '🤖\\nslug-goes-here\\n'");
        let (_tmp, services) = services_with_bin(bin).await;
        let v = services
            .agent_complete_once_op("make a slug".into(), None, None, None, None, None, None)
            .await
            .unwrap();
        assert_eq!(v["text"], "slug-goes-here");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_times_out_and_reaps() {
        let (_bin_dir, bin) = fake_auggie("slow", "sleep 30");
        let (_tmp, services) = services_with_bin(bin).await;
        let err = services
            .agent_complete_once_op("hi".into(), None, None, None, None, Some(200), None)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("One-shot completion timed out after 200ms"),
            "got {err:?}"
        );
        // monorepo#4032: completeOnce timeouts (auto-commit generation rides
        // this op) must not masquerade as prompt-enhancement failures.
        assert!(
            !err.to_string().contains("Prompt enhancement"),
            "got {err:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_errors_on_nonzero_exit() {
        let (_bin_dir, bin) = fake_auggie("fail", "exit 3");
        let (_tmp, services) = services_with_bin(bin).await;
        let err = services
            .agent_complete_once_op("hi".into(), None, None, None, None, None, None)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("exited with code 3"),
            "got {err:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn binary_resolution_order() {
        use serde_json::json;
        use std::sync::Arc;

        let (_fake_dir, fake) = fake_auggie("setting", "printf 'from-setting\\n'");
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let config_dir = tempfile::tempdir().expect("temp config dir");
        let registry = Arc::new(
            crate::SettingsRegistry::load(config_dir.path().join("config.toml"))
                .expect("load registry"),
        );
        // Keep the provider gate open (unset settings resolve it closed).
        registry
            .apply(&[("model.defaultProvider".to_string(), json!("auggie"))])
            .expect("set model.defaultProvider");

        // Case 1: context.auggiePath set and valid → use it exclusively
        registry
            .apply(&[(
                "context.auggiePath".to_string(),
                json!(fake.to_str().unwrap()),
            )])
            .expect("set setting");
        let services =
            Services::new_isolated(store.clone()).with_settings_registry(registry.clone());
        let result = services
            .agent_complete_once_op("test".into(), None, None, None, None, None, None)
            .await
            .unwrap();
        assert_eq!(result["text"], "from-setting");

        // Case 2: context.auggiePath set but invalid → fail hard
        registry
            .apply(&[(
                "context.auggiePath".to_string(),
                json!("/nonexistent/auggie"),
            )])
            .expect("set setting");
        let services =
            Services::new_isolated(store.clone()).with_settings_registry(registry.clone());
        let err = services
            .agent_complete_once_op("test".into(), None, None, None, None, None, None)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("configured auggie path is not a valid file"),
            "got {err:?}"
        );

        // Case 3: context.auggiePath empty → fall through to discovery
        // (skip this case since a real auggie on the system would make it nondeterministic)
    }

    #[tokio::test]
    async fn complete_once_rejects_unknown_workspace() {
        let (_tmp, services) =
            services_with_bin(PathBuf::from("/nonexistent/intentd-test/auggie")).await;
        let err = services
            .agent_complete_once_op(
                "hi".into(),
                None,
                None,
                None,
                Some(WorkspaceId::from("ws-missing")),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), -32602);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_with_system_prompt_passes_composed_prompt() {
        // Fake CLI echoes stdin back so we can confirm the "System: …\n\n<prompt>"
        // composition rides on the wire when systemPrompt is supplied.
        use std::os::unix::fs::PermissionsExt;
        let dir = crate::tests::test_tempdir("intentd-complete-sysprompt-");
        let bin = dir.path().join("auggie");
        std::fs::write(&bin, "#!/bin/sh\nprintf '🤖\\n'\ncat\n").unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        let (_tmp, services) = services_with_bin(bin).await;
        let v = services
            .agent_complete_once_op(
                "why?".into(),
                Some("be terse".into()),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(v["text"], "System: be terse\n\nwhy?");
    }

    /// A `SettingsFile` carrying only the per-action quick-action models.
    fn quick_action_settings(
        type_overrides: &[(&str, &str)],
    ) -> intent_core::settings_file::SettingsFile {
        let mut settings = intent_core::settings_file::SettingsFile::default();
        settings.quick_actions.type_overrides = type_overrides
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        settings
    }

    /// Resolve the `commit` action against `settings` on the given catalog.
    fn commit_model(
        settings: &intent_core::settings_file::SettingsFile,
        catalog: &crate::model_catalog::ModelCatalogCache,
        effective: Option<&str>,
    ) -> Option<(String, Option<String>)> {
        resolve_quick_action_model(settings, &catalog.reader(None), Some("commit"), effective)
    }

    /// Empty catalog cache: no cached entry for any provider, so bare ids pass
    /// the asymmetric evidence guard (absence of evidence is not a mismatch).
    fn empty_catalog() -> crate::model_catalog::ModelCatalogCache {
        crate::model_catalog::ModelCatalogCache::new(None)
    }

    /// The expected pair for a rung that resolved on the effective provider.
    /// (Wrapped in `Some` to mirror the resolver's return type — `None` is
    /// the closed gate.)
    #[expect(clippy::unnecessary_wraps)]
    fn on(provider: &str, model: &str) -> Option<(String, Option<String>)> {
        Some((provider.to_string(), Some(model.to_string())))
    }

    /// The expected pair for a chain that fell through entirely: the
    /// effective provider with its CLI default.
    #[expect(clippy::unnecessary_wraps)]
    fn cli_default(provider: &str) -> Option<(String, Option<String>)> {
        Some((provider.to_string(), None))
    }

    #[test]
    fn quick_action_model_precedence() {
        // typeOverrides[type] is the only rung; an absent/blank override, an
        // unknown type key, or no type resolves to the CLI default. Bare
        // values pair with the effective provider.
        let catalog = empty_catalog();
        let settings = quick_action_settings(&[("commit", "haiku4.5")]);
        assert_eq!(
            commit_model(&settings, &catalog, Some("auggie")),
            on("auggie", "haiku4.5")
        );
        for kind in [Some("pr"), Some("not-a-type"), None] {
            assert_eq!(
                resolve_quick_action_model(&settings, &catalog.reader(None), kind, Some("auggie")),
                cli_default("auggie"),
                "{kind:?} has no override"
            );
        }
        let blank = quick_action_settings(&[("commit", "  ")]);
        assert_eq!(
            commit_model(&blank, &catalog, Some("auggie")),
            cli_default("auggie"),
            "blank values read as unset, not as an empty model id"
        );
    }

    #[test]
    fn quick_action_shared_model_is_never_a_rung() {
        // The deprecated shared model is copied into each action at boot; a
        // value left in the file must not change any resolution.
        let catalog = empty_catalog();
        let mut settings = quick_action_settings(&[("commit", "not-a-provider:haiku")]);
        settings.quick_actions.default_model = Some("sonnet4.5".into());
        for kind in [Some("commit"), Some("pr"), None] {
            assert_eq!(
                resolve_quick_action_model(&settings, &catalog.reader(None), kind, Some("auggie")),
                cli_default("auggie"),
                "{kind:?} must not fall back to the shared model"
            );
        }
    }

    #[test]
    fn quick_action_compound_value_resolves_to_its_own_pair() {
        // A legacy compound value splits on read into a (provider, model)
        // pair: a registered prefix routes the one-shot to that provider —
        // even a foreign one — instead of being dropped.
        let catalog = empty_catalog();
        let settings = quick_action_settings(&[("commit", "auggie:sonnet4.5")]);
        assert_eq!(
            commit_model(&settings, &catalog, Some("auggie")),
            on("auggie", "sonnet4.5")
        );
        let settings = quick_action_settings(&[("commit", "codex:gpt-5")]);
        assert_eq!(
            commit_model(&settings, &catalog, Some("auggie")),
            on("codex", "gpt-5"),
            "a foreign registered prefix routes the one-shot to that provider"
        );
    }

    #[test]
    fn quick_action_compound_rung_resolves_without_an_effective_provider() {
        // A compound rung names its own provider, so the chain still yields a
        // pair when the default provider is undecidable; a bare rung has
        // nothing to pair with and the chain resolves to None (closed gate).
        let catalog = empty_catalog();
        let compound = quick_action_settings(&[("commit", "codex:gpt-5")]);
        assert_eq!(
            commit_model(&compound, &catalog, None),
            on("codex", "gpt-5"),
            "a decidable compound rung must open the gate on its own"
        );
        let bare = quick_action_settings(&[("commit", "sonnet4.5")]);
        assert_eq!(
            commit_model(&bare, &catalog, None),
            None,
            "a bare rung with no effective provider must close the gate"
        );
        assert_eq!(
            commit_model(
                &intent_core::settings_file::SettingsFile::default(),
                &catalog,
                None
            ),
            None,
            "nothing configured and no effective provider must close the gate"
        );
    }

    #[test]
    fn quick_action_malformed_compound_values_drop_the_rung() {
        // An unregistered prefix, a blank half, or a remainder still carrying
        // a colon cannot form a (provider, bare model) pair; the rung drops
        // with a warn log and the chain falls through.
        let catalog = empty_catalog();
        for legacy in [
            ":sonnet4.5",
            "not-a-provider:sonnet4.5",
            "auggie:",
            "codex:org:model",
        ] {
            let settings = quick_action_settings(&[("commit", legacy)]);
            assert_eq!(
                commit_model(&settings, &catalog, Some("auggie")),
                cli_default("auggie"),
                "{legacy} must fall through to the CLI default"
            );
        }
    }

    #[test]
    fn quick_action_compound_rung_routes_to_any_registered_provider() {
        // Every registered provider serves one-shots, so a legacy compound
        // prefix routes to its own provider, with or without an effective one.
        let catalog = empty_catalog();
        for (legacy, provider) in [
            ("grok:m", "grok"),
            ("droid:m", "droid"),
            ("opencode:m", "opencode"),
        ] {
            let settings = quick_action_settings(&[("commit", legacy)]);
            assert_eq!(
                commit_model(&settings, &catalog, Some("auggie")),
                on(provider, "m")
            );
            assert_eq!(commit_model(&settings, &catalog, None), on(provider, "m"));
        }
    }

    #[test]
    fn quick_action_bare_model_is_dropped_only_on_disproven_ownership() {
        // Bare ids reuse agent.create's asymmetric evidence rule: with no
        // cached catalog for the effective provider the id passes, and it is
        // dropped only when that provider's own catalog disproves ownership
        // while another provider claims it.
        let settings = quick_action_settings(&[("commit", "grok-4")]);
        assert_eq!(
            commit_model(&settings, &empty_catalog(), Some("auggie")),
            on("auggie", "grok-4"),
            "no cached evidence must not drop a bare id"
        );

        // Use each provider's current catalog version key for ownership evidence.
        let catalog = empty_catalog();
        catalog.store_for_test(
            "auggie",
            crate::model_catalog::AUGGIE_CATALOG_VERSION,
            vec![serde_json::json!({ "id": "sonnet4.5", "provider": "auggie" })],
        );
        catalog.store_for_test(
            "grok",
            "",
            vec![serde_json::json!({ "id": "grok-4", "provider": "grok" })],
        );
        assert_eq!(
            commit_model(&settings, &catalog, Some("auggie")),
            cli_default("auggie"),
            "a bare id the effective provider's catalog disproves is dropped"
        );
        let owned = quick_action_settings(&[("commit", "sonnet4.5")]);
        assert_eq!(
            commit_model(&owned, &catalog, Some("auggie")),
            on("auggie", "sonnet4.5")
        );
        // The ownership guard applies to a compound rung's own pair too: a
        // split pair whose provider's catalog disproves the model drops.
        // (codex is one-shot capable, so the rung reaches the guard; the
        // entry is stored under codex's CURRENT version key so it counts as
        // live evidence on any host.)
        let codex_version = (crate::model_catalog::source_for("codex")
            .expect("codex source")
            .version_key)();
        catalog.store_for_test(
            "codex",
            &codex_version,
            vec![serde_json::json!({ "id": "gpt-5", "provider": "codex" })],
        );
        let foreign = quick_action_settings(&[("commit", "codex:sonnet4.5")]);
        assert_eq!(
            commit_model(&foreign, &catalog, Some("auggie")),
            cli_default("auggie"),
            "a split pair failing its own provider's ownership guard drops"
        );
    }

    /// Fake auggie echoing its own argv so a test can assert the resolved
    /// `--model` reached the CLI.
    #[cfg(unix)]
    fn fake_auggie_echoing_args(tag: &str) -> (tempfile::TempDir, PathBuf) {
        fake_auggie(tag, "printf '🤖\\n%s\\n' \"$*\"")
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_applies_quick_action_settings_when_model_omitted() {
        // monorepo#1734: with no explicit `model`, the daemon resolves the
        // user's quick-action settings itself — the `type` override, else the
        // CLI default — so any client gets the setting for free.
        let (_bin_dir, bin) = fake_auggie_echoing_args("quick-actions");
        let (tmp, services) = services_with_bin(bin).await;
        let registry = crate::SettingsRegistry::load(tmp.dir.path().join("config.toml"))
            .expect("load registry");
        registry
            .apply(&[
                (
                    "model.defaultProvider".to_string(),
                    serde_json::json!("auggie"),
                ),
                (
                    "quickActions.typeOverrides".to_string(),
                    serde_json::json!({ "commit": "haiku4.5" }),
                ),
            ])
            .expect("apply quick-action settings");
        let services = services.with_settings_registry(std::sync::Arc::new(registry));

        let v = services
            .agent_complete_once_op(
                "hi".into(),
                None,
                None,
                Some("commit".into()),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert!(
            v["text"].as_str().unwrap().contains("--model haiku4.5"),
            "the commit override must reach the CLI, got {v:?}"
        );

        let v = services
            .agent_complete_once_op("hi".into(), None, None, Some("pr".into()), None, None, None)
            .await
            .unwrap();
        assert!(
            !v["text"].as_str().unwrap().contains("--model"),
            "an unset override falls through to the CLI default, got {v:?}"
        );

        // An explicit client model always wins over the settings chain.
        let v = services
            .agent_complete_once_op(
                "hi".into(),
                None,
                Some("opus4.7".into()),
                Some("commit".into()),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert!(
            v["text"].as_str().unwrap().contains("--model opus4.7"),
            "an explicit model outranks quickActions.*, got {v:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn complete_once_ignores_quick_action_provider_settings() {
        // `quickActions.providerSettings` is the FE's opaque per-provider
        // snapshot cache, not a precedence rung: with it as the only
        // quick-action key set, the CLI still runs with no `--model`.
        let (_bin_dir, bin) = fake_auggie_echoing_args("provider-settings");
        let (tmp, services) = services_with_bin(bin).await;
        let registry = crate::SettingsRegistry::load(tmp.dir.path().join("config.toml"))
            .expect("load registry");
        registry
            .apply(&[
                (
                    "model.defaultProvider".to_string(),
                    serde_json::json!("auggie"),
                ),
                (
                    "quickActions.providerSettings".to_string(),
                    serde_json::json!({ "auggie": { "defaultModel": "from-provider-settings" } }),
                ),
            ])
            .expect("apply quick-action settings");
        let services = services.with_settings_registry(std::sync::Arc::new(registry));

        let v = services
            .agent_complete_once_op(
                "hi".into(),
                None,
                None,
                Some("commit".into()),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert!(
            !v["text"].as_str().unwrap().contains("--model"),
            "providerSettings must not resolve a model, got {v:?}"
        );
    }
    #[test]
    fn quick_action_effort_resolution_preserves_candidates_and_provider_isolation() {
        let mut settings = intent_core::settings_file::SettingsFile::default();
        settings.model.default_reasoning_effort = Some("ordinary-agent-only".into());
        assert!(
            resolve_quick_action_effort(&settings, None, Some("codex"), "codex", None)
                .saved
                .is_empty()
        );
        settings.quick_actions.default_reasoning_effort = Some(" low ".into());
        settings
            .quick_actions
            .type_reasoning_effort_overrides
            .insert("commit".into(), " high ".into());
        for explicit in [None, Some(""), Some(" "), Some("max")] {
            let resolved = resolve_quick_action_effort(
                &settings,
                Some("commit"),
                Some("codex"),
                "codex",
                explicit,
            );
            assert_eq!(
                resolved.saved,
                ["high"],
                "the shared effort is never a candidate"
            );
            assert_eq!(
                resolved.explicit.as_deref(),
                explicit.filter(|s| !s.trim().is_empty())
            );
        }
        assert_eq!(
            resolve_quick_action_effort(&settings, Some(" commit "), Some("codex"), "codex", None)
                .saved,
            ["high"],
            "action type normalization must match model resolution"
        );
        let other = resolve_quick_action_effort(
            &settings,
            Some("commit"),
            Some("codex"),
            "claude-code",
            Some("high"),
        );
        assert!(other.saved.is_empty());
        assert_eq!(other.explicit.as_deref(), Some("high"));
        assert!(
            resolve_quick_action_effort(&settings, None, Some("codex"), "codex", None)
                .saved
                .is_empty()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn quick_action_effort_reaches_provider_with_explicit_model_and_cold_catalog() {
        let (_dir, bin, _, _cli_env) = crate::test_support::quick_action_effort_adapter(&json!({}));
        let (_tmp, svc) = services_with_settings(&[
            ("model.defaultProvider", json!("claude-code")),
            ("providers.paths", json!({"claude-code":bin})),
            (
                "quickActions.typeReasoningEffortOverrides",
                json!({"commit":"high", "pr":"low", "fast":""}),
            ),
            ("model.defaultReasoningEffort", json!("ordinary-agent-only")),
        ])
        .await;
        // "medium" is the adapter's own default: nothing was applied.
        for (kind, explicit, expected) in [
            (Some("commit"), None, "high"),
            (Some("pr"), None, "low"),
            (Some("fast"), None, "medium"),
            (None, None, "medium"),
            (Some("commit"), Some("low"), "low"),
            (Some("commit"), Some("  "), "high"),
        ] {
            let result = svc
                .agent_complete_once_op(
                    "hello".into(),
                    None,
                    Some("chosen".into()),
                    kind.map(str::to_owned),
                    None,
                    None,
                    explicit.map(str::to_owned),
                )
                .await
                .unwrap();
            let reply: Value = serde_json::from_str(result["text"].as_str().unwrap()).unwrap();
            assert_eq!(reply, json!({"model":"chosen", "effort":expected}));
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn quick_action_effort_auggie_explicit_rejects_and_saved_does_not_add_flags() {
        let (_dir, bin) = fake_auggie_echoing_args("effort");
        let (_tmp, svc) = services_with_bin(bin).await;
        let error = svc
            .agent_complete_once_op(
                "hi".into(),
                None,
                None,
                None,
                None,
                None,
                Some("high".into()),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), -32602);
        svc.settings_registry
            .as_ref()
            .unwrap()
            .apply(&[(
                "quickActions.typeReasoningEffortOverrides".into(),
                json!({"commit":"high"}),
            )])
            .unwrap();
        let reply = svc
            .agent_complete_once_op(
                "hi".into(),
                None,
                None,
                Some("commit".into()),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert!(!reply["text"].as_str().unwrap().contains("effort"));
    }
    #[cfg(unix)]
    #[tokio::test]
    async fn quick_action_effort_live_selector_overrules_nonempty_cached_levels() {
        // An unsupported saved effort is skipped: no shared fallback remains,
        // so the adapter keeps its own default ("medium").
        for (cached, live, expected) in [("low", "high", "high"), ("high", "low", "medium")] {
            let (_dir, bin, _, _cli_env) =
                crate::test_support::quick_action_effort_adapter(&json!({"modelValues":[live]}));
            let (_tmp, svc) = services_with_settings(&[
                ("model.defaultProvider", json!("claude-code")),
                ("providers.paths", json!({"claude-code":bin})),
                ("quickActions.typeOverrides", json!({"commit":"chosen"})),
                (
                    "quickActions.typeReasoningEffortOverrides",
                    json!({"commit":"high"}),
                ),
            ])
            .await;
            let version = (crate::model_catalog::source_for("claude-code")
                .unwrap()
                .version_key)();
            svc.models_catalog.store_for_test(
                "claude-code",
                &version,
                vec![json!({
                    "id":"chosen", "provider":"claude-code", "effortLevels":[cached]
                })],
            );
            assert_eq!(
                svc.cached_models().cached_effort_levels("chosen"),
                Some(vec![cached.to_owned()])
            );
            let reply = svc
                .agent_complete_once_op(
                    "hi".into(),
                    None,
                    None,
                    Some("commit".into()),
                    None,
                    None,
                    None,
                )
                .await
                .unwrap();
            let text: Value = serde_json::from_str(reply["text"].as_str().unwrap()).unwrap();
            assert_eq!(text["effort"], expected);
            let explicit = svc
                .agent_complete_once_op(
                    "hi".into(),
                    None,
                    None,
                    Some("commit".into()),
                    None,
                    None,
                    Some("high".into()),
                )
                .await;
            if live == "high" {
                assert!(explicit.is_ok());
            } else {
                assert_eq!(explicit.unwrap_err().code(), -32602);
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn quick_action_effort_legacy_compound_model_does_not_leak_provider_defaults() {
        let (_dir, bin, _, _cli_env) = crate::test_support::quick_action_effort_adapter(&json!({}));
        let (tmp, svc) =
            services_with_settings(&[("providers.paths", json!({"claude-code":bin}))]).await;
        let config = tmp.dir.path().join("legacy.toml");
        std::fs::write(&config, format!("[model]\ndefaultProvider = \"codex\"\n[quickActions.typeOverrides]\ncommit = \"claude-code:chosen\"\n[quickActions.typeReasoningEffortOverrides]\ncommit = \"high\"\n[providers.paths]\nclaude-code = {bin:?}\n")).unwrap();
        let svc = svc.with_settings_registry(std::sync::Arc::new(
            crate::SettingsRegistry::load(config).unwrap(),
        ));
        let reply = svc
            .agent_complete_once_op(
                "hi".into(),
                None,
                None,
                Some("commit".into()),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let text: Value = serde_json::from_str(reply["text"].as_str().unwrap()).unwrap();
        assert_eq!(text, json!({"model":"chosen", "effort":"medium"}));
    }
}
