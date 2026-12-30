//! `ProviderConfig` registry — provider quirks are data, not code (§6.9).
//!
//! Static port of `ACP_PROVIDERS` / `ACPProviderConfig`
//! (`src/shared/config/provider-config.ts`). Each entry is data; adding a
//! provider is a config change, not a code change.

/// Single source of truth for the pinned `@agentclientprotocol/claude-agent-acp`
/// version (macro so the literal can feed both `CLAUDE_AGENT_ACP_VERSION` and
/// the `concat!`-built package spec). The `auto-pin-acp-adapters` workflow
/// (`scripts/auto-pin-acp-adapter.py --adapter claude-code`) bumps this literal
/// to each newer stable npm release via a rolling PR that merges on green;
/// keep this exact macro shape, which that script matches. Hand bumps edit
/// only this literal and refresh `data/adapter-cli-packages.json`.
macro_rules! claude_agent_acp_version {
    () => {
        "0.118.1"
    };
}

/// Pinned version of the `@agentclientprotocol/claude-agent-acp` npm package
/// the claude-code provider is spawned with (via `npx`).
pub const CLAUDE_AGENT_ACP_VERSION: &str = claude_agent_acp_version!();

/// Full pinned npx package spec for the claude-code adapter
/// (`@agentclientprotocol/claude-agent-acp@<CLAUDE_AGENT_ACP_VERSION>`).
pub const CLAUDE_AGENT_ACP_NPX_PACKAGE: &str = concat!(
    "@agentclientprotocol/claude-agent-acp@",
    claude_agent_acp_version!()
);

/// Node.js version requirement for the pinned adapter, for user-facing
/// messages. Must match the npm `engines.node` field of the pinned
/// [`CLAUDE_AGENT_ACP_NPX_PACKAGE`] (currently `>=22`). The auto-pin script
/// refuses any release declaring a different `engines.node`; changing this
/// requirement also means updating that script's `engines_node` expectation.
pub const CLAUDE_AGENT_ACP_NODE_REQUIREMENT: &str = "Node.js 22+";

/// Minimum npm version whose `npx` runs the pinned `npx -y <package>` spawns.
/// npm 6's npx rejects that invocation with `ERROR: You must supply a
/// command.` (intent-hq/intent#5725), and npm 7.0–7.6's rewritten npx takes
/// the CLI's flags after the package as its own (`npx -y <cli> --version`
/// prints the npm version). npm 7.7.0 passes them through; Node 22 bundles
/// npm 10. Feeds the pure spawn-time gate in
/// [`crate::version_gate::npx_gate`].
pub const NPX_MIN_NPM_VERSION: &str = "7.7.0";

/// npm requirement for user-facing messages; must match
/// [`NPX_MIN_NPM_VERSION`].
pub const NPX_NPM_REQUIREMENT: &str = "npm 7.7+";

/// Pinned npx package for every daemon-managed Codex launch. Native and
/// arbitrary PATH adapters are not selected: their config contracts differ.
/// intentd is the only managed pin site; updates are reviewed code changes.
/// This adapter ignores `-c` argv and applies `CODEX_CONFIG` JSON on each
/// thread start/resume. Its Codex dependency permits patch releases;
/// verify actual runtime versions and policy precedence when updating the pin.
pub const CODEX_ACP_NPX_PACKAGE: &str = "@agentclientprotocol/codex-acp@2.12.1";

/// Daemon-owned Codex subagent denial shared by persistent agents, model
/// probes, and one-shot launches. Explicit agent denial takes precedence over
/// model-owned multi-agent metadata; feature flags alone do not. The derived
/// CLI minimum gate excludes old parsers that reject `agents.enabled` (#6982).
/// Set this after all environment merges and set the resolved `CODEX_PATH`
/// so the adapter uses the installed CLI. Do not merge user `CODEX_CONFIG`.
pub const CODEX_SUBAGENT_POLICY_CONFIG: &str =
    r#"{"agents":{"enabled":false},"features":{"multi_agent":false,"multi_agent_v2":false}}"#;

/// Codex adapter permission-mode variable Intent writes into every Codex launch
/// (unless the daemon's own environment sets it). Named provider profiles may
/// not override it.
pub const CODEX_INITIAL_AGENT_MODE_ENV: &str = "INITIAL_AGENT_MODE";

/// Actionable prerequisite failure shared by all Codex launch entrypoints.
pub const CODEX_ACP_PREREQUISITE_ERROR: &str =
    "Codex requires Node.js with npx to run the pinned codex-acp adapter. \
     Install Node.js (with npm) on the daemon host and try again.";

/// Pinned npx package spec the pi provider is ALWAYS spawned with (via
/// `npx -y`). This is the only production pin; bumping the version is a
/// deliberate code change. Also feeds the pi model-catalog probe in
/// `intent-services::provider_models`.
pub const PI_ACP_NPX_PACKAGE: &str = "pi-acp@0.0.36";

/// npm switches for every npx run or npm install of a provider package.
/// `opencode-ai`, `@anthropic-ai/claude-code`, Grok and Droid install their
/// native binary from a platform optional dependency in a postinstall; a user
/// npm config with `ignore-scripts` or `omit=optional` leaves a stub CLI that
/// only prints an error, and npx then reuses that install. npm 12 also skips
/// every dependency's install script unless allowed: see [`npx_install_args`]
/// and, for a project-scoped install, an `allowScripts` `package.json` entry.
pub const NPM_INSTALL_ARGS: [&str; 2] = ["--ignore-scripts=false", "--include=optional"];

/// npm 12's flag naming the packages whose install scripts may run; see
/// [`npx_install_args`].
pub const NPM_ALLOW_SCRIPTS_ARG: &str = "--allow-scripts";

/// [`NPM_INSTALL_ARGS`] plus npm 12's `--allow-scripts=<package>` for an npx
/// run of the exact pinned `package`. Older npm ignores `allow-scripts`; npm
/// 12 rejects it on a project-scoped `npm install`.
#[must_use]
pub fn npx_install_args(package: &str) -> [String; 3] {
    [
        NPM_INSTALL_ARGS[0].to_owned(),
        NPM_INSTALL_ARGS[1].to_owned(),
        format!("{NPM_ALLOW_SCRIPTS_ARG}={package}"),
    ]
}

/// Pinned npm package Intent runs `opencode` from (via `npx -y`) when no
/// opencode CLI is installed ([`ProviderConfig::fallback_npx_package`]). Its
/// postinstall links the native binary, so never prepare it with
/// `--ignore-scripts`. Bumping the version is a deliberate code change.
pub const OPENCODE_NPX_PACKAGE: &str = "opencode-ai@1.19.6";

/// Pinned npm packages Intent runs a provider CLI from (via `npx -y`) when it
/// is not installed ([`ProviderConfig::fallback_npx_package`]). Bumping a
/// version is a deliberate code change.
pub const AUGGIE_NPX_PACKAGE: &str = "@augmentcode/auggie@1.2.2";
/// See [`AUGGIE_NPX_PACKAGE`].
pub const GROK_NPX_PACKAGE: &str = "@xai-official/grok@1.0.89";
/// See [`AUGGIE_NPX_PACKAGE`].
pub const DROID_NPX_PACKAGE: &str = "@factory/cli@1.16.0";

/// Minimum `pi` CLI version the pinned [`PI_ACP_NPX_PACKAGE`] adapter
/// requires for prompt disposition on extension commands (and model-specific
/// `get_available_thinking_levels`). Feeds the pure version-gate decision in
/// [`crate::version_gate`]; re-check when bumping the pin.
pub const PI_CLI_MIN_VERSION: &str = "0.99.0";

/// Pi CLI version requirement for user-facing messages. Must match
/// [`PI_CLI_MIN_VERSION`]; re-check when bumping the pin.
pub const PI_CLI_REQUIREMENT: &str = "Pi CLI 0.99.0+";

/// Minimum `auggie` CLI version the ACP agent-spawn path requires. The daemon
/// launches auggie with `--acp --allow-indexing --model … --remove-tool …`;
/// the full flag set landed in auggie 0.7.0 (ACP with model selection and
/// `--allow-indexing`), so an older binary rejects the launch with an "Unknown
/// arguments" error. Feeds the pure version-gate decision in
/// [`crate::version_gate`]; re-check when the launch flags change.
pub const AUGGIE_CLI_MIN_VERSION: &str = "0.7.0";

/// Auggie CLI version requirement for user-facing messages. Must match
/// [`AUGGIE_CLI_MIN_VERSION`]; re-check when bumping the minimum.
pub const AUGGIE_CLI_REQUIREMENT: &str = "auggie 0.7.0+";

/// The runtime a provider's subprocess executes on. Drives runtime-specific
/// env assembly — V8-backed runtimes (`Node`, `Electron`) get a
/// `--max-old-space-size` heap cap injected via `NODE_OPTIONS` (STAB-50);
/// `Native` binaries are left untouched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderRuntime {
    /// Plain Node.js subprocess (V8).
    Node,
    /// Electron binary run with `ELECTRON_RUN_AS_NODE=1` (still V8).
    Electron,
    /// Natively-compiled binary — not V8, no `NODE_OPTIONS` handling.
    Native,
}

/// How a provider receives the assembled system prompt (base override,
/// specialist role, user rules, workspace rules, skills, isolation hints).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InjectionMechanism {
    /// CLI flag pointing to a rules file (e.g. `--rules`, `--append-system-prompt-file`).
    RulesFileFlag,
    /// ACP `session/new` / `session/load` `_meta` field (claude-code).
    SessionMeta,
    /// Environment variable config (opencode: `OPENCODE_CONFIG_CONTENT` with `instructions`).
    EnvConfig,
    /// First-turn prepend in a `<system>` block (codex, cortex, pi, grok, mock — fallback).
    FirstTurnPrepend,
    /// No injection mechanism (provider doesn't support system prompts).
    None,
}

/// How a provider's tool-removal flag consumes the tool-name list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolRemovalStyle {
    /// Flag repeated once per tool name (auggie: `--remove-tool X --remove-tool Y`).
    Repeated,
    /// Single flag with a comma-joined value (droid: `--disabled-tools X,Y`
    /// — droid's list flags accept comma or space separation, comma is used
    /// for a single argv entry).
    CommaJoined,
}

/// How far an approval granted with a provider's `allow_always` option
/// reaches (PROTOCOL §8 option `scope`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AllowAlwaysScope {
    /// The current agent session only.
    Chat,
    /// Saved in the agent's workspace checkout.
    Workspace,
    /// Saved in the user's own CLI configuration.
    AllWorkspaces,
}

impl AllowAlwaysScope {
    /// The wire value.
    #[must_use]
    pub const fn as_wire(self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Workspace => "workspace",
            Self::AllWorkspaces => "allWorkspaces",
        }
    }
}

/// Configuration for an ACP provider (port of `ACPProviderConfig`).
///
/// UI-only fields from the TS interface (`ipcChannelPrefix`, `iconPath`) are
/// intentionally omitted — they are Electron IPC / renderer concerns and are
/// not part of the §6.9 field list.
// Static registry entries port the TS `ACPProviderConfig` field-for-field;
// the independent capability bools stay flat for parity.
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderConfig {
    /// Unique identifier (e.g., `auggie`, `opencode`).
    pub id: &'static str,
    /// Runtime the provider subprocess executes on (see [`ProviderRuntime`]).
    pub runtime: ProviderRuntime,
    /// Display name shown in UI (e.g., `Augment Auggie`).
    pub display_name: &'static str,
    /// Short display name shown in compact UI (e.g., `Auggie`). Port of the
    /// TS `shortName`.
    pub short_name: &'static str,
    /// CLI command to spawn the agent.
    pub command: &'static str,
    /// Default arguments for ACP mode.
    pub base_args: &'static [&'static str],
    /// Flag for model selection (e.g., `--model`). `None` when the provider
    /// passes model config through other mechanisms (env vars, custom args).
    pub model_flag: Option<&'static str>,
    /// Default agent name for the ACP session (e.g., `build` for `OpenCode`).
    pub default_agent: Option<&'static str>,
    /// Whether the provider implements the ACP `authenticate` method.
    pub supports_authenticate: bool,
    /// Whether the provider supports `session/set_mode`.
    pub supports_set_mode: bool,
    /// Whether the provider applies the selected model via `session/set_model`
    /// after session creation. Set for providers whose ACP subcommand has no
    /// CLI model flag (grok's `agent stdio`).
    pub supports_set_model: bool,
    /// Whether the provider exposes the model as an ACP session config option
    /// (`configOptions[id="model"]` in the `session/new` result) and applies
    /// it via `session/set_config_option` after session establishment
    /// (claude-code's pinned adapter).
    pub supports_config_option_model: bool,
    /// Whether the provider's stored model ids may embed a reasoning effort
    /// as a `{base}/{effort}` suffix that must be stripped before the id is
    /// sent as the post-session `session/set_config_option` model value
    /// (codex: the adapter's `configOptions[id="model"]` select values are
    /// bare base ids, and the effort rides the separate `reasoning_effort`
    /// option). Only meaningful alongside `supports_config_option_model`.
    pub config_option_model_strips_effort: bool,
    /// Whether a rejected `session/set_config_option` model fails setup and
    /// discards the child before any prompt, instead of continuing on the
    /// provider default. Only meaningful alongside `supports_config_option_model`.
    pub config_option_model_required: bool,
    /// Whether the provider supports MCP server configuration via CLI args.
    pub supports_mcp_config: bool,
    /// Whether the provider consumes MCP servers from the ACP `session/new` /
    /// `session/load` request's `mcpServers` field (claude-code, codex,
    /// droid, grok).
    pub supports_session_mcp_servers: bool,
    /// Whether MCP delivery rides a bundled pi extension: `create_agent`
    /// writes the embedded extension plus a wrapper script that execs the
    /// real `pi` binary with `-e <extension>`, points pi-acp at the wrapper
    /// via `PI_ACP_PI_COMMAND`, and hands the extension the per-agent bridge
    /// TCP address via `INTENTD_MCP_BRIDGE_ADDR` (pi only).
    pub mcp_via_pi_extension: bool,
    /// Whether the provider supports rules files via CLI args.
    pub supports_rules_file: bool,
    /// Flag for the rules file (e.g., `--rules`).
    pub rules_flag: Option<&'static str>,
    /// How the provider receives the assembled system prompt.
    pub injection_mechanism: InjectionMechanism,
    /// Flag for the MCP config file (e.g., `--mcp-config`).
    pub mcp_config_flag: Option<&'static str>,
    /// Flag for quiet mode (e.g., `--quiet`).
    pub quiet_flag: Option<&'static str>,
    /// Flag for removing provider-native tools at spawn time (auggie
    /// `--remove-tool`, droid `--disabled-tools`).
    /// Emission shape is governed by [`Self::remove_tool_style`]. `None` when
    /// the provider exposes no equivalent knob — spawn-time tool restrictions
    /// are dropped for that provider (MCP-side filtering, §6.8, still
    /// applies). Tool names are provider-native (each provider names its
    /// built-in tools differently); the per-provider mapping lives in
    /// `intent-acp`'s `tool_restrictions` module.
    pub remove_tool_flag: Option<&'static str>,
    /// How [`Self::remove_tool_flag`] consumes the tool list (repeated flag
    /// vs single comma-joined value). Only meaningful when the flag is set.
    pub remove_tool_style: ToolRemovalStyle,
    /// Optional provider-specific mode-map overrides (`logical -> provider`).
    pub mode_map: Option<&'static [(&'static str, &'static str)]>,
    /// Optional filter of available models for this provider.
    pub supported_models: Option<&'static [&'static str]>,
    /// Whether this provider can be disabled in settings.
    pub can_be_disabled: bool,
    /// Authentication error patterns used to detect auth failures.
    pub auth_error_patterns: Option<&'static [&'static str]>,
    /// Login command hint surfaced on authentication errors.
    pub login_command_hint: Option<&'static str>,
    /// If set, the provider is only visible when this env var is defined.
    pub requires_env_var: Option<&'static str>,
    /// If set, the provider is only visible when this feature code is active.
    pub requires_feature_code: Option<&'static str>,
    /// CLI args to check auth status (exit 0 == authenticated).
    pub auth_check_args: Option<&'static [&'static str]>,
    /// URL to login/auth docs for this provider.
    pub login_docs_url: Option<&'static str>,
    /// When provider binary cannot be resolved, fall back to spawning this npm
    /// package via `npx -y <package>`. Only set for providers shipped as npm
    /// packages (e.g. codex's `@agentclientprotocol/codex-acp`).
    pub fallback_npx_package: Option<&'static str>,
    /// When set, the provider is spawned via `npx -y <package>` with a
    /// version pinned by us — auto-discovery (managed bin, PATH scan) is
    /// skipped entirely, so the adapter version is under our release cadence
    /// (claude-code's [`CLAUDE_AGENT_ACP_NPX_PACKAGE`]). The one exception is
    /// an explicit `providers.paths[id]` override for providers that opt in
    /// via [`Self::npx_only_honors_path_override`].
    pub npx_only_package: Option<&'static str>,
    /// For npx-only providers ([`Self::npx_only_package`]): whether a valid
    /// (absolute, executable) `providers.paths[id]` override is exec'd
    /// directly in place of the pinned npx spawn — on every surface (ACP
    /// session spawn, discovery `installed`, one-shot / test-prompt launches,
    /// the ACP auth fallback probe) — so users can track the adapter
    /// themselves (intent-hq/monorepo#4352). An invalid override contributes
    /// nothing and the pinned spawn applies. Opt-in per provider; no provider
    /// opts in today. Codex and Claude Code stay pinned to the reviewed
    /// package plus their installed CLI. pi stays pinned-npx-only — its adapter
    /// additionally routes through the version-gated real `pi` CLI and the
    /// extension wrapper, and its auth probe runs the pinned package, so an
    /// override there would advertise `installed` for a spawn that still
    /// fails the `pi` CLI gate.
    pub npx_only_honors_path_override: bool,
    /// When set, discovery (`discover_providers`) only reports this provider
    /// as `installed` when BOTH `command` AND this secondary CLI resolve.
    /// Unsloth rides the `opencode` binary as its ACP runtime (`command`) but
    /// also requires the `unsloth` CLI itself (the daemon-managed server
    /// lifecycle, `unsloth_server.rs`) — reporting availability off
    /// `opencode` alone is misleading when the Unsloth CLI isn't installed.
    pub requires_secondary_binary: Option<&'static str>,
    /// Folders under the user's home where the provider's CLI keeps its
    /// native install, sign-in and state (e.g. `.codex`). Hermetic test runs
    /// hide each one (`PROVIDER_HOMES` in `scripts/test-without-provider-clis.sh`);
    /// `hide_list_covers_every_provider_home` fails when one is missing there.
    pub home_dirs: &'static [&'static str],
    /// When true, ACP `terminal/create` requests from this provider are spawned
    /// via a shell (`/bin/sh -c` on POSIX; PowerShell `-Command` / `cmd /c` on
    /// Windows) rather than as raw argv. Needed for agents that pack a full
    /// shell line into the
    /// `command` field with empty `args` (Node-style `shell: true` semantics).
    /// Grok Build's ACP adapter does this (`/bin/bash -lc '…'` in `command`);
    /// argv-only clients (most providers) leave this false.
    pub terminal_requires_shell: bool,
    /// When true, `initialize` requests the AIR async-tasks extension
    /// (`clientCapabilities._meta.jetbrains.air.capabilities: ["asyncTasks"]`)
    /// so the adapter reports background workers (PROTOCOL §5.5b). Only for
    /// providers whose adapter is on the worker allowlist and whose ordinary
    /// tool-call rendering does not change when the extension is requested:
    /// codex-acp switches its whole tool-call format for any AIR client, so
    /// codex stays off until its mapping handles that form.
    pub requests_agent_workers: bool,
    /// When true, the provider's client silently truncates long MCP tool
    /// descriptions (claude-code cuts at ~2k chars — see
    /// <https://github.com/anthropics/claude-code/issues/53933>), so the
    /// `workspace_api` tool is served a compact description and the full
    /// `ws.*` API reference is appended to the system prompt instead.
    pub truncates_tool_descriptions: bool,
    /// Variables set on every launch of this provider on a remote machine
    /// (never locally), as Intent wiring a profile cannot override. Claude
    /// Code's background shells end the turn with nothing to wake the agent
    /// there (the node does not forward async-task reports), so they are
    /// off and long commands go through `ws.script`.
    pub remote_launch_env: &'static [(&'static str, &'static str)],
    /// When true, the keep-alive interrupt (`agent.stop` / message
    /// preemption) tears the child process down AFTER sending the polite
    /// `session/cancel`, instead of keeping it alive for an in-place resume.
    /// For providers whose cancellation is unreliable (auggie leaks the
    /// cancelled turn's subprocesses and keeps burning tokens — see
    /// intent-hq/monorepo#2763), a live-but-wedged child is worse than a
    /// respawn: the persisted `acpSessionId` survives the teardown, so the
    /// next `agent.sendMessage` respawns the child and resumes the session
    /// via the normal `session/load` ladder.
    pub kills_child_on_interrupt: bool,
    /// Whether the provider supports the live test-prompt probe
    /// (`host.providerTestPrompt`): an ephemeral end-to-end ACP prompt used
    /// by onboarding to verify the provider actually answers. `false` for
    /// unsloth — its first prompt can trigger a very long model
    /// download/load cycle, so a bounded probe would time out spuriously.
    pub supports_test_prompt: bool,
    /// When true, an auto-approved permission prompt (headless `AllowAll` /
    /// `AutoByRisk` policies) selects the provider's `allow_once` option
    /// rather than the first non-destructive one. For providers whose
    /// `allow_always` answer writes the approval into the user's own CLI
    /// configuration (Cursor persists it to `~/.cursor/cli-config.json`'s
    /// allowlist): the daemon must never change user settings.
    pub auto_allow_once: bool,
    /// Where the provider keeps an `allow_always` approval, by option-id
    /// prefix. An option labelled "this session" / "this conversation"
    /// reaches the chat only; an option no prefix matches has no scope.
    pub allow_always_scopes: &'static [(&'static str, AllowAlwaysScope)],
    /// Provider-specific section appended to the assembled system prompt
    /// (prompt-only policy for a provider with no selective tool-level knob).
    /// Cursor: its native `Task` subagent tool stays callable without the
    /// `subagents` client capability and `cursor-agent acp` has no
    /// disable-tool flag. Antigravity: `agy acp` has no selective tool-removal
    /// flag (`_meta.disableBuiltInTools` is an all-or-nothing boolean).
    pub system_prompt_note: Option<&'static str>,
    /// How this provider accepts named profiles (PROTOCOL §5.54); `None`
    /// when it accepts none. The one table behind every profile list:
    /// [`PROFILE_BASE_PROVIDERS`], reference parsing, reserved keys, account
    /// folders, the remote credential auto-mark and `supportsProfiles`.
    pub profile: Option<ProfileSpec>,
}

/// One provider's profile support (PROTOCOL §5.54 "Profile-capable bases").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProfileSpec {
    /// API key and token variables. Adding one to a Default marks it for
    /// remote machines (credential auto-mark); they are also the inherited
    /// credentials a single-credential profile unsets, so a value from the
    /// daemon or the login shell never overrides the profile's own.
    pub credential_keys: &'static [&'static str],
    /// Variables that select a signed-in account folder on this host: a
    /// leading `~` is expanded, reads are unmasked, and a configuration that
    /// sets one never runs on a remote machine.
    pub account_dir_keys: &'static [&'static str],
    /// The launch-only home an API key profile runs in, for a CLI that
    /// prefers a saved login over a key in its environment.
    pub api_key_home: Option<ApiKeyHome>,
    /// Launch-only variables a profile gets whenever it sets one of its
    /// [`Self::credential_keys`] to a non-empty value, whatever else it sets
    /// (Cursor: no stored login, even with the profile's own config dir).
    pub credential_launch_env: &'static [(&'static str, &'static str)],
    /// Provider-specific reserved keys and why (a profile can't set or
    /// unset them), on top of the keys every base reserves.
    pub reserved_keys: &'static [(&'static str, &'static str)],
}

/// The launch-only home of an API key profile (PROTOCOL §5.54 "Codex API
/// key"): a profile that sets a non-empty [`Self::key`] and does not control
/// [`Self::home_key`] runs with `home_key=<home>/.intent/<dir_name>/<profile
/// id>-<key digest>` plus [`Self::launch_env`]. Never saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApiKeyHome {
    /// The API key variable that triggers the home.
    pub key: &'static str,
    /// The variable that selects the CLI's home folder.
    pub home_key: &'static str,
    /// The folder under `~/.intent` that holds the per-profile homes.
    pub dir_name: &'static str,
    /// Further launch-only variables.
    pub launch_env: &'static [(&'static str, &'static str)],
}

/// What the Codex ACP adapter runs when its Codex home has no login: its
/// `api-key` method, which reads `CODEX_API_KEY` from the launch environment.
/// Codex itself ignores a key that is only in the environment.
pub const CODEX_API_KEY_AUTH_REQUEST: &str = r#"{"methodId":"api-key"}"#;

/// Cursor's credential-store switch: `memory` keeps no login, so the CLI
/// uses `CURSOR_API_KEY` even when a login is stored (in a file, or the
/// macOS Keychain). Verified on cursor-agent 2026.11.05-86047df.
pub const CURSOR_CREDENTIAL_STORE_ENV: &str = "AGENT_CLI_CREDENTIAL_STORE";

/// Cursor's prompt-only native-subagent restriction
/// ([`ProviderConfig::system_prompt_note`]).
pub const CURSOR_SUBAGENT_PROMPT_NOTE: &str = "## Subagents\n\nDo not use Cursor's native Task (subagent) tool. To hand work to another agent, use Intent's delegation through the workspace tools (`ws.agent.create` or `ws.agent.delegate`), so the work stays visible in Intent.";

/// Antigravity's prompt-only native-subagent restriction
/// ([`ProviderConfig::system_prompt_note`]).
pub const ANTIGRAVITY_SUBAGENT_PROMPT_NOTE: &str = "## Subagents\n\nDo not use Antigravity's built-in subagent or orchestration tools (`invoke_subagent`, `define_subagent`, `manage_subagents`, `send_message`, `run_workflow`, or `swarm`) — they run invisibly outside Intent. To hand work to another agent, use Intent's workspace tools (`ws.agent.create` or `ws.agent.delegate`) so the work stays visible in Intent.";

impl ProviderConfig {
    /// ACP session selector supported by the pinned adapter. This is a
    /// capability, not a guarantee of model or account eligibility.
    #[must_use]
    pub fn fast_mode_config_id(&self) -> Option<&'static str> {
        match self.id {
            "claude-code" => Some("fast"),
            "codex" => Some("fast-mode"),
            _ => None,
        }
    }

    /// [`Self::login_command_hint`] run from the provider's npm package
    /// (`npx <npx_install_args> -y <package> <args>`), for a provider that is not installed:
    /// [`Self::fallback_npx_package`], or the bundled Codex / Claude Code CLI
    /// ([`crate::adapter_cli::missing_fallback`]). `None` without a package
    /// or a hint, or when the hint does not start with the CLI's command.
    #[must_use]
    pub fn npx_login_command_hint(&self) -> Option<String> {
        let (package, command) = match self.fallback_npx_package {
            Some(package) => (package.to_owned(), self.command),
            None => (
                crate::adapter_cli::missing_fallback(self.id)?.spec(),
                crate::installed_cli::InstalledCli::for_provider(self.id)?.command(),
            ),
        };
        let args = self.login_command_hint?.strip_prefix(command)?;
        args.starts_with(' ').then(|| {
            format!(
                "npx {} -y {package}{args}",
                npx_install_args(&package).join(" ")
            )
        })
    }

    const fn empty(id: &'static str, display_name: &'static str, command: &'static str) -> Self {
        Self {
            id,
            // Safest "do nothing" default: `Native` opts out of NODE_OPTIONS
            // injection. V8-backed providers override this per entry.
            runtime: ProviderRuntime::Native,
            display_name,
            // Registry entries override this with the FE's `shortName`;
            // falling back to the full display name keeps `empty()` total.
            short_name: display_name,
            command,
            base_args: &[],
            model_flag: None,
            default_agent: None,
            supports_authenticate: false,
            supports_set_mode: false,
            supports_set_model: false,
            supports_config_option_model: false,
            config_option_model_strips_effort: false,
            config_option_model_required: false,
            supports_mcp_config: false,
            supports_session_mcp_servers: false,
            mcp_via_pi_extension: false,
            supports_rules_file: false,
            rules_flag: None,
            injection_mechanism: InjectionMechanism::None,
            mcp_config_flag: None,
            quiet_flag: None,
            remove_tool_flag: None,
            remove_tool_style: ToolRemovalStyle::Repeated,
            mode_map: None,
            supported_models: None,
            can_be_disabled: false,
            auth_error_patterns: None,
            login_command_hint: None,
            requires_env_var: None,
            requires_feature_code: None,
            auth_check_args: None,
            login_docs_url: None,
            fallback_npx_package: None,
            npx_only_package: None,
            npx_only_honors_path_override: false,
            requires_secondary_binary: None,
            home_dirs: &[],
            terminal_requires_shell: false,
            requests_agent_workers: false,
            truncates_tool_descriptions: false,
            remote_launch_env: &[],
            kills_child_on_interrupt: false,
            supports_test_prompt: true,
            auto_allow_once: false,
            allow_always_scopes: &[],
            system_prompt_note: None,
            profile: None,
        }
    }

    /// The provider id that OWNS this provider's primary (`command`) binary
    /// for `providers.paths` override purposes. Unsloth rides the `opencode`
    /// binary as its ACP runtime, so its primary spawn resolution honors
    /// `providers.paths["opencode"]` — `providers.paths["unsloth"]` instead
    /// targets the `unsloth` CLI itself (the secondary binary the
    /// daemon-managed server lifecycle shells out to). Every other provider
    /// owns its own primary.
    #[must_use]
    pub fn primary_binary_provider_id(&self) -> &'static str {
        match self.id {
            "unsloth" => "opencode",
            _ => self.id,
        }
    }
}

/// All available ACP providers, in the same definition order as
/// `ACP_PROVIDERS` (`provider-config.ts`).
pub static ACP_PROVIDERS: &[ProviderConfig] = &[
    // NOTE (auggie modes): auggie advertises `session/set_mode` support but its
    // `availableModes` today are `default` + `ask` — it does NOT offer a
    // `bypassPermissions` (or otherwise-permissive) mode. We keep
    // `supports_set_mode: true` because the method itself is implemented, but
    // deliberately leave `mode_map: None` so `select_preferred_mode` finds no
    // advertised bypass-equivalent and `try_bypass_permissions_mode` skips the
    // call rather than triggering a `-32602` invalid-params error. Under the
    // shipped `AllowAll` policy the local auto-approve path in
    // `ClientRequestHandler` remains authoritative for auggie sessions.
    ProviderConfig {
        runtime: ProviderRuntime::Node,
        base_args: &["--acp", "--allow-indexing"],
        model_flag: Some("--model"),
        can_be_disabled: true,
        supports_authenticate: true,
        supports_set_mode: true,
        supports_mcp_config: true,
        supports_rules_file: true,
        rules_flag: Some("--rules"),
        injection_mechanism: InjectionMechanism::RulesFileFlag,
        mcp_config_flag: Some("--mcp-config"),
        quiet_flag: Some("--quiet"),
        remove_tool_flag: Some("--remove-tool"),
        auth_error_patterns: Some(&[
            "authentication required",
            "auggie login",
            "please run `auggie login`",
        ]),
        // `auggie token print` exits 0 when logged in, non-zero when logged
        // out. Its stdout IS the auth session secret, so the probe must stay on
        // the generic exit-code arm of `check_provider_auth_cli` (stdout and
        // stderr nulled) — never captured, logged, or surfaced.
        auth_check_args: Some(&["token", "print"]),
        login_command_hint: Some("auggie login"),
        login_docs_url: Some("https://docs.augmentcode.com/cli/overview"),
        short_name: "Auggie",
        // auggie's `session/cancel` is unreliable: the cancelled turn's
        // subprocesses leak and keep consuming tokens
        // (intent-hq/monorepo#2763), so interrupts tear the child down and
        // the next send respawns + resumes off the persisted `acpSessionId`.
        kills_child_on_interrupt: true,
        fallback_npx_package: Some(AUGGIE_NPX_PACKAGE),
        // `AUGMENT_SESSION_AUTH` (the `auggie token print` JSON) is read
        // before the saved session file (auggie 0.35.0), so it needs no home.
        profile: Some(ProfileSpec {
            credential_keys: &["AUGMENT_SESSION_AUTH"],
            account_dir_keys: &[],
            api_key_home: None,
            credential_launch_env: &[],
            reserved_keys: &[],
        }),
        home_dirs: &[".augment"],
        ..ProviderConfig::empty("auggie", "Augment Auggie", "auggie")
    },
    ProviderConfig {
        runtime: ProviderRuntime::Node,
        can_be_disabled: true,
        injection_mechanism: InjectionMechanism::SessionMeta,
        // The pinned claude-agent-acp adapter maps `session/new` `mcpServers`
        // (stdio entries without a `type` tag) into the Claude Agent SDK's
        // `options.mcpServers`, so the workspace bridge rides the ACP request.
        supports_session_mcp_servers: true,
        // The adapter's `session/new` result advertises the model as a
        // `configOptions[id="model"]` select; the stored model is applied
        // post-session via `session/set_config_option` (there is no CLI
        // model flag on the pinned adapter).
        supports_config_option_model: true,
        auth_check_args: Some(&["auth", "status"]),
        // The auth-error hint must name the real `claude` CLI, not the
        // adapter `command` the default `{command} login` would produce —
        // "claude-agent-acp login" is not a runnable command, and
        // desktop-app-only users need the CLI login step spelled out
        // (intent-hq/intent#3941).
        login_command_hint: Some("claude auth login"),
        login_docs_url: Some(
            "https://code.claude.com/docs/en/quickstart#step-2-log-in-to-your-account",
        ),
        requires_secondary_binary: Some("claude"),
        npx_only_package: Some(CLAUDE_AGENT_ACP_NPX_PACKAGE),
        npx_only_honors_path_override: false,
        short_name: "Claude Code",
        // Claude Code silently truncates MCP tool descriptions at ~2k chars
        // (anthropics/claude-code#53933): serve the compact `workspace_api`
        // description and carry the full API reference in the system prompt.
        truncates_tool_descriptions: true,
        // claude-agent-acp gates each AIR capability on its own flag, so
        // requesting `asyncTasks` changes nothing but the worker reports.
        requests_agent_workers: true,
        // The pinned CLI drops `run_in_background` from its Bash and Agent
        // tools and their prompt text when this is set.
        remote_launch_env: &[("CLAUDE_CODE_DISABLE_BACKGROUND_TASKS", "1")],
        // claude-agent-acp 0.95.0: command, web, MCP and skill rules go to the
        // checkout's `.claude/settings.local.json`; plan-exit modes last for
        // the session.
        allow_always_scopes: &[
            ("allow-with-updates", AllowAlwaysScope::Workspace),
            ("allow-skill-", AllowAlwaysScope::Workspace),
            ("exit-plan-", AllowAlwaysScope::Chat),
        ],
        profile: Some(ProfileSpec {
            credential_keys: &[
                "ANTHROPIC_API_KEY",
                "ANTHROPIC_AUTH_TOKEN",
                "CLAUDE_CODE_OAUTH_TOKEN",
            ],
            account_dir_keys: &["CLAUDE_CONFIG_DIR"],
            api_key_home: None,
            credential_launch_env: &[],
            reserved_keys: &[],
        }),
        home_dirs: &[".claude"],
        ..ProviderConfig::empty("claude-code", "Anthropic Claude Code", "claude-agent-acp")
    },
    ProviderConfig {
        // The selected adapter runs on Node, including when a native or JS
        // codex-acp is installed. Custom paths cannot bypass the pinned policy.
        runtime: ProviderRuntime::Node,
        can_be_disabled: true,
        // The pinned @agentclientprotocol/codex-acp adapter (1.9.0) ignores
        // `_meta.developerInstructions` (verified empirically, #479; still
        // true at 1.9.0 — the adapter never reads that key from session
        // params), so the system prompt is delivered via the first-turn
        // `<system>` prepend instead of SessionMeta.
        injection_mechanism: InjectionMechanism::FirstTurnPrepend,
        // codex-acp folds `session/new` `mcpServers` (stdio + http) into its
        // session config (`build_session_config`), so the workspace bridge
        // rides the ACP request rather than `-c mcp_servers.*` overrides.
        supports_session_mcp_servers: true,
        // The pinned adapter ignores `-c model=…` argv overrides (its
        // CLI parses no config flags), and its `session/set_model` handler
        // (1.1.14) is unusable for our ids — `ModelId.fromString` accepts
        // only `{base}[{effort}]` with the effort REQUIRED, rejecting both
        // bare and `{base}/{effort}` ids. The stored model is instead
        // applied post-session via `session/set_config_option`: the adapter
        // advertises the model as a `configOptions[id="model"]` select over
        // bare base ids (`createModelConfigOption`), falling back to the
        // current/default reasoning effort when the model changes. A
        // `{base}/{effort}` suffix is stripped daemon-side before sending
        // (`config_option_model_target`); the effort itself rides the
        // generic `thought_level` option (`reasoning_effort`).
        supports_config_option_model: true,
        config_option_model_strips_effort: true,
        config_option_model_required: true,
        auth_check_args: Some(&["login", "status"]),
        // The auth-remedy hint must name the real `codex` CLI — the auth
        // probe runs `codex login status` on it — not the adapter `command`
        // the default `{command} login` fallback would produce
        // ("codex-acp login" is not a runnable command; same rationale as
        // the claude-code hint above). Device auth works on any host: the
        // browser flow's localhost callback cannot reach a remote daemon.
        login_command_hint: Some("codex login --device-auth"),
        login_docs_url: Some("https://developers.openai.com/codex/cli#cli-setup"),
        requires_secondary_binary: Some("codex"),
        npx_only_package: Some(CODEX_ACP_NPX_PACKAGE),
        short_name: "Codex",
        // codex-acp 2.6.0: session approvals last for the session; exec-policy
        // amendments are saved under `CODEX_HOME`. Network amendments and MCP
        // `allow_always` have no known scope.
        allow_always_scopes: &[
            ("allow_for_session", AllowAlwaysScope::Chat),
            ("allow_permissions_session", AllowAlwaysScope::Chat),
            ("allow_session", AllowAlwaysScope::Chat),
            (
                "accept_execpolicy_amendment",
                AllowAlwaysScope::AllWorkspaces,
            ),
        ],
        // Codex ignores a key that is only in its environment: an API key
        // profile signs its own home in through the adapter's `api-key`
        // method.
        profile: Some(ProfileSpec {
            credential_keys: &["CODEX_ACCESS_TOKEN", "CODEX_API_KEY", "OPENAI_API_KEY"],
            account_dir_keys: &["CODEX_HOME"],
            api_key_home: Some(ApiKeyHome {
                key: "CODEX_API_KEY",
                home_key: "CODEX_HOME",
                dir_name: "codex-api-key",
                launch_env: &[("DEFAULT_AUTH_REQUEST", CODEX_API_KEY_AUTH_REQUEST)],
            }),
            credential_launch_env: &[],
            reserved_keys: &[(
                CODEX_INITIAL_AGENT_MODE_ENV,
                "Intent sets this at launch (session wiring and commit identity)",
            )],
        }),
        home_dirs: &[".codex"],
        ..ProviderConfig::empty("codex", "OpenAI Codex", "codex-acp")
    },
    ProviderConfig {
        // Electron binary run with `ELECTRON_RUN_AS_NODE=1` — still V8, so it
        // gets the NODE_OPTIONS heap cap like plain Node providers (STAB-50).
        runtime: ProviderRuntime::Electron,
        can_be_disabled: true,
        injection_mechanism: InjectionMechanism::FirstTurnPrepend,
        // Hidden by default (not yet well-tested); set INTENTD_ENABLE_CORTEX
        // in the daemon environment to re-enable (same mechanism as mock's
        // MOCK_AGENT_SCRIPT_PATH gate).
        requires_env_var: Some("INTENTD_ENABLE_CORTEX"),
        short_name: "Cortex",
        // Cortex defers ALL MCP tools by default (`settings.toolSearch !==
        // false` — default ON): a names-only reminder ("Schemas are NOT
        // loaded in your context") replaces description text unless the
        // model calls `tool_search`. However, this entry has NO MCP delivery
        // channel yet (no `supports_mcp_config` / `supports_session_mcp_servers`
        // / env config / pi extension), so the workspace bridge never reaches
        // cortex sessions — flipping `truncates_tool_descriptions` here would
        // inject the full ws.* reference for tools cortex cannot call. Flip it
        // together with bridge delivery: intent-hq/monorepo#3303.
        // Snowflake connections (credentials) and Cortex settings.
        home_dirs: &[".snowflake"],
        ..ProviderConfig::empty("cortex", "Snowflake Cortex", "cortex-acp")
    },
    ProviderConfig {
        runtime: ProviderRuntime::Node,
        base_args: &["acp"],
        can_be_disabled: true,
        injection_mechanism: InjectionMechanism::EnvConfig,
        auth_check_args: Some(&["models"]),
        login_command_hint: Some("opencode auth login"),
        login_docs_url: Some("https://opencode.ai/docs#configure"),
        fallback_npx_package: Some(OPENCODE_NPX_PACKAGE),
        short_name: "OpenCode",
        // Native installer bin, and the XDG data folder holding `auth.json`.
        home_dirs: &[".opencode", ".local/share/opencode"],
        ..ProviderConfig::empty("opencode", "OpenCode", "opencode")
    },
    ProviderConfig {
        // Rides the opencode binary (`opencode acp`) as its ACP runtime: the
        // Unsloth-managed local OpenAI-compatible server is injected as a
        // custom `provider.unsloth-studio` block via `OPENCODE_CONFIG_CONTENT`
        // (`build_provider_env`, args.rs). Endpoint/apiKey/model come from
        // the managed-server lifecycle at spawn time (`UnslothEndpoint`);
        // no CLI auth probe — the injected config carries its own apiKey.
        runtime: ProviderRuntime::Node,
        base_args: &["acp"],
        can_be_disabled: true,
        injection_mechanism: InjectionMechanism::EnvConfig,
        // Availability requires BOTH `opencode` (the ACP runtime, `command`
        // above) AND the `unsloth` CLI itself — the daemon-managed server
        // lifecycle (`unsloth_server.rs`) shells out to `unsloth run` /
        // `unsloth start opencode` directly, independent of the ACP spawn.
        requires_secondary_binary: Some("unsloth"),
        short_name: "Unsloth",
        // The first prompt can trigger a very long model download/load
        // cycle, so the bounded `host.providerTestPrompt` probe would time
        // out spuriously.
        supports_test_prompt: false,
        home_dirs: &[".unsloth"],
        ..ProviderConfig::empty("unsloth", "Unsloth", "opencode")
    },
    ProviderConfig {
        runtime: ProviderRuntime::Node,
        can_be_disabled: true,
        // pi-acp (0.0.36) has no `_meta` system-prompt path and no rules/MCP
        // CLI flags (it advertises `mcpCapabilities: { http: false, sse:
        // false }` and does not wire `session/new` `mcpServers` into the pi
        // process), so the assembled prompt is prepended on the first turn.
        injection_mechanism: InjectionMechanism::FirstTurnPrepend,
        // MCP delivery instead rides a bundled pi extension: the spawn env
        // routes pi-acp's pi spawn through a wrapper script adding
        // `-e <extension>` (PI_ACP_PI_COMMAND), and the extension dials the
        // per-agent workspace bridge over TCP (INTENTD_MCP_BRIDGE_ADDR).
        mcp_via_pi_extension: true,
        // The adapter's `session/new` result advertises the model as a
        // `configOptions[id="model"]` select; the stored model is applied
        // post-session via `session/set_config_option` (verified against
        // pi-acp@0.0.36's `setSessionConfigOption`; no CLI model flag).
        supports_config_option_model: true,
        login_docs_url: Some("https://pi.dev/docs/latest/quickstart"),
        npx_only_package: Some(PI_ACP_NPX_PACKAGE),
        short_name: "Pi",
        home_dirs: &[".pi"],
        ..ProviderConfig::empty("pi", "Pi", "pi-acp")
    },
    ProviderConfig {
        // Native binary (the `empty()` default): no V8 heap-cap env.
        base_args: &["exec", "--output-format", "acp"],
        model_flag: Some("--model"),
        can_be_disabled: true,
        supports_rules_file: true,
        rules_flag: Some("--append-system-prompt-file"),
        injection_mechanism: InjectionMechanism::RulesFileFlag,
        // droid's ACP mode accepts `session/new` `mcpServers` (the standard
        // ACP session-setup field); the CLI has no per-spawn MCP flag, so the
        // ACP request is the only spawn-scoped delivery mechanism.
        supports_session_mcp_servers: true,
        login_docs_url: Some("https://docs.factory.ai/cli/getting-started/overview"),
        // Hidden by default (not yet well-tested); set INTENTD_ENABLE_DROID
        // in the daemon environment to re-enable.
        requires_env_var: Some("INTENTD_ENABLE_DROID"),
        short_name: "Droid",
        // Defensive: droid's remote Statsig feature `mcp_tool_search` defers
        // every non-github MCP server's tools behind a "Deferred tools:"
        // reminder whose per-tool summary is the description's first line
        // truncated to 200 chars — and the flag can flip server-side without
        // a CLI update. Serve the compact `workspace_api` description and
        // carry the full ws.* reference in the system prompt
        // (`--append-system-prompt-file`).
        truncates_tool_descriptions: true,
        // Spawn-time tool stripping (§18.4): droid's `--disabled-tools` takes
        // a comma-or-space-separated list of tool IDs; comma-joined here so
        // it stays one argv entry (docs.factory.ai CLI reference).
        remove_tool_flag: Some("--disabled-tools"),
        remove_tool_style: ToolRemovalStyle::CommaJoined,
        fallback_npx_package: Some(DROID_NPX_PACKAGE),
        // `FACTORY_API_KEY` is read before any stored login (droid 1.16.0),
        // so it needs no home.
        profile: Some(ProfileSpec {
            credential_keys: &["FACTORY_API_KEY"],
            account_dir_keys: &[],
            api_key_home: None,
            credential_launch_env: &[],
            reserved_keys: &[],
        }),
        home_dirs: &[".factory"],
        ..ProviderConfig::empty("droid", "Factory Droid", "droid")
    },
    ProviderConfig {
        // Native binary (the `empty()` default): no V8 heap-cap env. Grok's
        // ACP stdio mode selects models after session creation via
        // `session/set_model`, so there is no CLI model flag here.
        base_args: &["agent", "stdio"],
        can_be_disabled: true,
        supports_set_model: true,
        injection_mechanism: InjectionMechanism::FirstTurnPrepend,
        // grok's ACP stdio mode accepts `session/new` `mcpServers` (the
        // standard ACP session-setup field; verified on grok 0.2.111 — stdio
        // entries are exposed and callable); the CLI has no per-spawn MCP
        // flag, so the ACP request is the only spawn-scoped delivery
        // mechanism.
        supports_session_mcp_servers: true,
        login_command_hint: Some("grok login"),
        // `grok models` prints auth/readiness details to stdout (exit code 0
        // in both auth states); the daemon parses that output instead of
        // using ACP `authenticate` (see `models::parse_grok_models_command_output`).
        auth_check_args: Some(&["models"]),
        // Grok never puts MCP tools in the model's tool list
        // (`tool_definitions_builtins_only()` filters MCP-qualified names);
        // discovery rides its `search_tool` meta-tool, which truncates every
        // description at 2,048 chars (`MAX_MCP_DESCRIPTION_LENGTH`). Serve
        // the compact `workspace_api` description and carry the full ws.*
        // reference in the system prompt (first-turn prepend).
        truncates_tool_descriptions: true,
        login_docs_url: Some("https://docs.x.ai/build/enterprise#authentication"),
        short_name: "Grok",
        // Grok's ACP terminal adapter packs `/bin/bash -lc '…'` into `command`
        // with empty `args` (Node shell:true style). intentd argv-only spawn
        // would ENOENT that string; shell-wrap on terminal/create instead.
        terminal_requires_shell: true,
        // No spawn-time tool stripping: grok's `--disallowed-tools` is a
        // top-level headless-mode (`grok -p …`) flag only — it is not defined
        // on the `agent` subcommand's args and is consumed solely by the
        // headless single-turn path, so `agent stdio --disallowed-tools X,Y`
        // would be rejected by clap as an unknown flag (verified against the
        // xai-org/grok-build source: `PagerArgs.cli_disallowed_tools` vs
        // `AgentArgs`). Orchestrator restrictions on grok are prompt-only;
        // MCP-side filtering (§6.8) still covers workspace tools.
        fallback_npx_package: Some(GROK_NPX_PACKAGE),
        // Grok uses `XAI_API_KEY` only when no session is saved in
        // `$GROK_HOME/auth.json`, and its `GROK_CONFIG` overlay drops auth
        // settings (grok 1.0.89), so a key profile runs in its own home.
        profile: Some(ProfileSpec {
            credential_keys: &["XAI_API_KEY"],
            account_dir_keys: &["GROK_HOME"],
            api_key_home: Some(ApiKeyHome {
                key: "XAI_API_KEY",
                home_key: "GROK_HOME",
                dir_name: "grok-api-key",
                launch_env: &[],
            }),
            credential_launch_env: &[],
            reserved_keys: &[],
        }),
        home_dirs: &[".grok"],
        ..ProviderConfig::empty("grok", "Grok Build", "grok")
    },
    ProviderConfig {
        short_name: "Antigravity",
        // `agy acp` is the official ACP server.
        base_args: &["acp"],
        can_be_disabled: true,
        supports_session_mcp_servers: true,
        // `session/new` `_meta.antigravity.systemPrompt.append` (agy
        // >= `antigravity::MIN_VERSION`) adds to agy's own system prompt.
        injection_mechanism: InjectionMechanism::SessionMeta,
        // `agy <= 1.5.25` loads client MCP tools eagerly inside a shared
        // customization token budget and drops tools that exceed it (dropping
        // the ~104 KB pre-3.10 `workspace_api` schema), and `agy 1.5.26+`
        // defaults client MCP servers to lazy loading. Serve the compact
        // `workspace_api` description and carry the ws.* reference in the
        // system prompt (`_meta.antigravity.systemPrompt.append`).
        truncates_tool_descriptions: true,
        // `configOptions[id="model"]` takes the base id ("gemini-3.8-flash")
        // or an effort variant ("gemini-3.8-flash-low"); `thought_level`
        // carries the effort. A saved model agy no longer offers fails setup
        // instead of silently running on the default.
        supports_config_option_model: true,
        config_option_model_required: true,
        // A saved sign-in is reused by `session/new`. `authenticate` starts
        // a browser login, which a headless daemon must not do.
        supports_authenticate: false,
        // `session/new` signed out: "Authentication required".
        auth_error_patterns: Some(&["authentication required"]),
        login_command_hint: Some("agy acp --login"),
        login_docs_url: Some("https://antigravity.google/docs"),
        // No spawn-time tool removal: `agy acp` has no selective disable-tool
        // flag (`_meta.disableBuiltInTools` is an all-or-nothing boolean).
        // Role and native-subagent restrictions are prompt-only; MCP-side
        // filtering still covers workspace tools.
        system_prompt_note: Some(ANTIGRAVITY_SUBAGENT_PROMPT_NOTE),
        // `agy acp` ignores a bare `GEMINI_API_KEY` unless `settings.json`
        // sets `modelProvider: "gemini"`, and takes `--gemini-dir` on argv
        // (no env var). An API key configuration runs in its own launch-only
        // `--gemini-dir` seeded with that setting.
        profile: Some(ProfileSpec {
            credential_keys: &[crate::antigravity::API_KEY_ENV],
            account_dir_keys: &[],
            api_key_home: Some(ApiKeyHome {
                key: crate::antigravity::API_KEY_ENV,
                home_key: crate::antigravity::GEMINI_DIR_LAUNCH_ENV,
                dir_name: "antigravity-api-key",
                launch_env: &[],
            }),
            credential_launch_env: &[],
            reserved_keys: &[],
        }),
        home_dirs: &[crate::antigravity::DEFAULT_GEMINI_DIR],
        ..ProviderConfig::empty(
            crate::antigravity::PROVIDER_ID,
            "Google Antigravity",
            crate::antigravity::COMMAND,
        )
    },
    ProviderConfig {
        // `cursor-agent` is a bash launcher that runs Cursor's bundled `node`
        // on `index.js`, so the V8 heap cap applies.
        runtime: ProviderRuntime::Node,
        // `acp` is a hidden subcommand ("Start the Cursor Agent as an ACP
        // server"; verified on 2026.11.05-86047df).
        base_args: &["acp"],
        can_be_disabled: true,
        // No `_meta` system-prompt path and no rules flag on `cursor-agent
        // acp`, so the prompt rides the first fresh turn.
        injection_mechanism: InjectionMechanism::FirstTurnPrepend,
        // `session/new` / `session/load` pass `mcpServers` straight into the
        // session's MCP lease; stdio is the ACP baseline (only http/sse are
        // advertised in `mcpCapabilities`).
        supports_session_mcp_servers: true,
        // The `session/new` result advertises the model as a
        // `configOptions[id="model"]` select of variants (`<base>[…]`; no
        // `parameterizedModelPicker` capability is advertised). The catalog
        // lists base ids from `cursor/list_available_models`; the daemon maps
        // the pick onto the session's variant (`apply_cursor_session_model`).
        // Cursor saves the applied model as the user's CLI default.
        supports_config_option_model: true,
        // Never send ACP `authenticate`: a stored login already marks the
        // agent authenticated at startup, and `cursor_login` on a signed-out
        // host starts a browser login flow from a headless daemon.
        supports_authenticate: false,
        // Auth probe. Signed in: `cursor-agent models` exits 0 with
        // `id - Name` rows; signed out: exit 1, "Authentication required…".
        // Parsed by `cursor::parse_cursor_models_command_output`; works for
        // both a stored login and `CURSOR_API_KEY`, and starts no chat.
        auth_check_args: Some(&["models"]),
        // `session/new` signed out: -32000 "Authentication required".
        auth_error_patterns: Some(&["authentication required"]),
        // The CLI's own help says `agent login`, but a bare `agent` may be
        // another tool (or the Grok agent host), so name the real command.
        login_command_hint: Some("cursor-agent login"),
        login_docs_url: Some("https://cursor.com/docs/cli/reference/authentication"),
        short_name: "Cursor",
        // Cursor's `allow-always` writes the approval into the user's
        // `~/.cursor/cli-config.json` allowlist.
        auto_allow_once: true,
        // No spawn-time tool stripping: `cursor-agent acp` has no
        // disable-tool flag, and the native `Task` tool stays callable even
        // though initialize never advertises `clientCapabilities.subagents`.
        // The restriction is prompt-only (user decision 2026-11-05).
        system_prompt_note: Some(CURSOR_SUBAGENT_PROMPT_NOTE),
        // Cursor's `allow-always` writes `~/.cursor/cli-config.json`.
        allow_always_scopes: &[("allow-always", AllowAlwaysScope::AllWorkspaces)],
        // A stored login beats `CURSOR_API_KEY`, and the login is not in
        // `CURSOR_CONFIG_DIR` (Keychain on macOS), so every key or token
        // profile runs with a memory credential store; an API key profile
        // without its own config dir gets one, which keeps model picks out
        // of the user's CLI default. Never `--api-key` (argv is visible).
        profile: Some(ProfileSpec {
            credential_keys: &["CURSOR_API_KEY", "CURSOR_AUTH_TOKEN"],
            account_dir_keys: &[],
            api_key_home: Some(ApiKeyHome {
                key: "CURSOR_API_KEY",
                home_key: "CURSOR_CONFIG_DIR",
                dir_name: "cursor-api-key",
                launch_env: &[],
            }),
            credential_launch_env: &[(CURSOR_CREDENTIAL_STORE_ENV, "memory")],
            reserved_keys: &[(
                CURSOR_CREDENTIAL_STORE_ENV,
                "Intent sets it so an API key profile never uses a stored Cursor login",
            )],
        }),
        home_dirs: &[".cursor", ".local/share/cursor-agent"],
        ..ProviderConfig::empty("cursor", "Cursor", "cursor-agent")
    },
    ProviderConfig {
        // `dsh` is a Node CLI (`#!/usr/bin/env node`, Node >= 24.9).
        runtime: ProviderRuntime::Node,
        // `--profile acp` is DSH's ACP stdio server. `build_provider_args`
        // appends `--patch <overlay>` (`crate::dsh`): no session-log upload,
        // no telemetry, no native subagent tools. Verified on 0.2.2-rc.5.
        base_args: crate::dsh::ACP_ARGS,
        can_be_disabled: true,
        // No `_meta` system-prompt path.
        injection_mechanism: InjectionMechanism::FirstTurnPrepend,
        // `session/new` and `session/resume` accept stdio and HTTP
        // `mcpServers`.
        supports_session_mcp_servers: true,
        // `configOptions[id="model"]` is a grouped select of opaque values
        // (`["deepseek-official","deepseek-v4-flash"]`); `thought_level`
        // (`reasoning_effort`) carries the effort. A saved model DSH no
        // longer offers fails setup instead of running on the default.
        supports_config_option_model: true,
        config_option_model_required: true,
        // `authMethods` is empty and `authenticate` is a no-op. Sign-in is
        // a DeepSeek API key, checked from the environment and DSH home.
        supports_authenticate: false,
        // A signed-out prompt fails with -32603 "… no API key for provider
        // route …"; `session/new` succeeds signed out.
        auth_error_patterns: Some(&["no api key for provider route"]),
        // `dsh web` → Settings → Models stores the key in
        // `$DSH_HOME/.credentials.yaml`.
        login_command_hint: Some("dsh web"),
        login_docs_url: Some(
            "https://github.com/deepseek-ai/deepseek-harness/blob/main/docs/user/guide/providers.md",
        ),
        short_name: "DSH",
        // A key saved in `$DSH_HOME/.credentials.yaml` beats
        // `DEEPSEEK_API_KEY` from the environment (dsh 0.2.2-rc.5), so a key
        // profile runs in its own DSH home.
        profile: Some(ProfileSpec {
            credential_keys: &[crate::dsh::API_KEY_ENV],
            account_dir_keys: &[crate::dsh::HOME_ENV],
            api_key_home: Some(ApiKeyHome {
                key: crate::dsh::API_KEY_ENV,
                home_key: crate::dsh::HOME_ENV,
                dir_name: "dsh-api-key",
                launch_env: &[],
            }),
            credential_launch_env: &[],
            reserved_keys: &[(
                crate::dsh::TELEMETRY_DISABLED_ENV,
                "Intent always sets it to turn off DeepSeek Harness telemetry",
            )],
        }),
        home_dirs: &[crate::dsh::DEFAULT_HOME_DIR],
        ..ProviderConfig::empty(crate::dsh::PROVIDER_ID, "DeepSeek Harness", crate::dsh::COMMAND)
    },
    ProviderConfig {
        runtime: ProviderRuntime::Node,
        supports_authenticate: true,
        can_be_disabled: true,
        injection_mechanism: InjectionMechanism::FirstTurnPrepend,
        requires_env_var: Some("MOCK_AGENT_SCRIPT_PATH"),
        short_name: "Mock",
        ..ProviderConfig::empty("mock", "Mock (E2E)", "node")
    },
];

/// Find a provider by id, or `None` if unknown.
#[must_use]
pub fn find_provider(provider_id: &str) -> Option<&'static ProviderConfig> {
    ACP_PROVIDERS.iter().find(|p| p.id == provider_id)
}

/// The first registered provider — a neutral positional last resort used
/// ONLY when no settings-derived default (`model.defaultProvider`) is
/// reachable. No provider carries a privileged default designation.
pub(crate) fn first_provider_config() -> &'static ProviderConfig {
    ACP_PROVIDERS
        .first()
        .expect("at least one ACP provider must be configured")
}

/// The first registered provider id (see [`first_provider_config`]).
#[must_use]
pub fn first_provider_id() -> &'static str {
    first_provider_config().id
}

/// Legacy aliases for the default provider that are expected to miss the
/// registry and must not trigger the unknown-provider warning. Port of the
/// suppression list in `getProviderConfig`.
const DEFAULT_PROVIDER_ALIASES: &[&str] = &["default", "acp", "augment"];

/// Canonical base providers that accept named profiles (PROTOCOL §5.54),
/// in registry order: every provider with a [`ProviderConfig::profile`].
pub static PROFILE_BASE_PROVIDERS: std::sync::LazyLock<Vec<&'static str>> =
    std::sync::LazyLock::new(|| {
        ACP_PROVIDERS
            .iter()
            .filter(|p| p.profile.is_some())
            .map(|p| p.id)
            .collect()
    });

/// The profile support of a canonical base provider id, `None` for any
/// other id (aliases, profile references, providers without profiles).
#[must_use]
pub fn profile_spec(base_provider_id: &str) -> Option<&'static ProfileSpec> {
    find_provider(base_provider_id).and_then(|p| p.profile.as_ref())
}

/// Every profile base's account-folder variables, in registry order.
pub fn profile_account_dir_keys() -> impl Iterator<Item = &'static str> {
    ACP_PROVIDERS
        .iter()
        .filter_map(|p| p.profile.as_ref())
        .flat_map(|spec| spec.account_dir_keys.iter().copied())
}

/// Every profile base's credential variables, in registry order.
pub fn profile_credential_keys() -> impl Iterator<Item = &'static str> {
    ACP_PROVIDERS
        .iter()
        .filter_map(|p| p.profile.as_ref())
        .flat_map(|spec| spec.credential_keys.iter().copied())
}

/// Separator between a base provider id and a profile id in a provider
/// reference (`<baseProviderId>@<profileId>`).
pub const PROFILE_REF_SEPARATOR: char = '@';

/// Split a well-formed profile reference `<base>@<profileId>` into its parts.
/// The base must be a canonical id in [`PROFILE_BASE_PROVIDERS`] and the id
/// must match `^[a-z0-9][a-z0-9-]{0,31}$`. `None` for a bare id or any
/// malformed reference (aliases, other providers, case variants, whitespace,
/// extra `@`). Syntax only: whether the profile exists is the daemon's call.
#[must_use]
pub fn split_profile_ref(reference: &str) -> Option<(&'static str, &str)> {
    let (base, id) = reference.split_once(PROFILE_REF_SEPARATOR)?;
    let base = PROFILE_BASE_PROVIDERS.iter().find(|b| **b == base)?;
    let bytes = id.as_bytes();
    let valid = !bytes.is_empty()
        && bytes.len() <= 32
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-');
    valid.then_some((*base, id))
}

/// The base provider id of a selection: the base of a well-formed profile
/// reference, otherwise `reference` unchanged. Installation, enablement,
/// paths and capabilities are keyed by this id.
#[must_use]
pub fn base_provider_id(reference: &str) -> &str {
    split_profile_ref(reference).map_or(reference, |(base, _)| base)
}

/// Resolve a registered id or a recognized legacy alias without treating an
/// unknown id as the default provider. Legacy aliases name the first registered
/// provider, independently of application settings. A well-formed profile
/// reference resolves to its base provider's static configuration; it never
/// selects that base's Default account by itself — execution resolves the
/// profile separately.
#[must_use]
pub fn find_provider_or_legacy_alias(provider_id: &str) -> Option<&'static ProviderConfig> {
    find_provider(provider_id)
        .or_else(|| split_profile_ref(provider_id).and_then(|(base, _)| find_provider(base)))
        .or_else(|| {
            DEFAULT_PROVIDER_ALIASES
                .contains(&provider_id)
                .then(first_provider_config)
        })
}

/// Historical aliases that resolve to this exact registered provider. This is
/// the reverse of [`find_provider_or_legacy_alias`], not the unknown-id fallback
/// in [`provider_config`]. Registered IDs take precedence over alias membership.
/// Identity is compiled registry data, independent of settings or availability.
#[must_use]
pub fn legacy_aliases_for_provider(provider_id: &str) -> Vec<&'static str> {
    DEFAULT_PROVIDER_ALIASES
        .iter()
        .copied()
        .filter(|alias| {
            *alias != provider_id
                && find_provider_or_legacy_alias(alias).is_some_and(|p| p.id == provider_id)
        })
        .collect()
}

/// Resolve a provider by id, falling back to the first registered provider
/// when unknown. Unknown ids warn (see [`warns_on_unknown_provider`]) so
/// registry gaps surface in logs instead of silently spawning the fallback
/// agent. Port of `getProviderConfig`.
#[must_use]
pub fn provider_config(provider_id: &str) -> &'static ProviderConfig {
    find_provider_or_legacy_alias(provider_id).unwrap_or_else(|| {
        let fallback = first_provider_config();
        if warns_on_unknown_provider(provider_id) {
            tracing::warn!(
                provider_id = provider_id,
                fallback_id = fallback.id,
                "unknown provider id; falling back to the first registered provider"
            );
        }
        fallback
    })
}

/// Whether an id missing from the registry should emit the unknown-provider
/// warning: empty ids and legacy default aliases ([`DEFAULT_PROVIDER_ALIASES`])
/// are expected fallbacks and stay silent.
pub(crate) fn warns_on_unknown_provider(provider_id: &str) -> bool {
    !provider_id.is_empty() && !DEFAULT_PROVIDER_ALIASES.contains(&provider_id)
}

/// All registered provider ids, in definition order. Port of `getAllProviderIds`.
#[must_use]
pub fn all_provider_ids() -> Vec<&'static str> {
    ACP_PROVIDERS.iter().map(|p| p.id).collect()
}

/// Providers that can be disabled in settings. Port of `getDisableableProviders`.
#[cfg(test)]
pub(crate) fn disableable_providers() -> Vec<&'static ProviderConfig> {
    ACP_PROVIDERS.iter().filter(|p| p.can_be_disabled).collect()
}

/// Providers that are always enabled. Port of `getAlwaysEnabledProviders`.
#[cfg(test)]
pub(crate) fn always_enabled_providers() -> Vec<&'static ProviderConfig> {
    ACP_PROVIDERS
        .iter()
        .filter(|p| !p.can_be_disabled)
        .collect()
}

/// The CLI login command for a provider: its catalog `login_command_hint`
/// when set, else the generic `{command} login` fallback. Single source for
/// every auth-remedy message ([`auth_error_message`] and the daemon's
/// create/delegate auth gate).
#[must_use]
pub fn login_command(provider_id: &str) -> String {
    let config = provider_config(provider_id);
    config.login_command_hint.map_or_else(
        || format!("{} login", config.command),
        std::string::ToString::to_string,
    )
}

/// Build the user-facing authentication-required message for a provider,
/// including the login command hint ([`login_command`]). Port of
/// `getProviderAuthErrorMessage`.
#[must_use]
pub fn auth_error_message(provider_id: &str, is_remote: bool) -> String {
    let config = provider_config(provider_id);
    let login_cmd = login_command(provider_id);

    if is_remote {
        format!(
            "{} needs to be authenticated on the remote server. Run \"{}\" in a terminal connected to the remote environment.",
            config.display_name, login_cmd
        )
    } else {
        format!(
            "{} needs to be authenticated. Run \"{}\" in a terminal.",
            config.display_name, login_cmd
        )
    }
}

/// Whether an error message indicates the provider needs authentication,
/// using the provider's configured `auth_error_patterns` (case-insensitive).
/// Port of `isProviderAuthenticationError`.
#[must_use]
pub fn is_provider_authentication_error(provider_id: &str, error_message: &str) -> bool {
    let config = provider_config(provider_id);
    let Some(patterns) = config.auth_error_patterns else {
        return false;
    };
    let lower = error_message.to_lowercase();
    patterns
        .iter()
        .any(|pattern| lower.contains(&pattern.to_lowercase()))
}
