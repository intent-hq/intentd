//! intent-providers — provider registry + launch arg/env assembly + model
//! resolution (§3.1, §6.9).
//!
//! Depends on `intent-core` plus `tracing` (§3.2; `tracing` is needed only to
//! WARN when the `INTENTD_ACP_NODE_MAX_OLD_SPACE_MB` override fails to parse).
//! Provider quirks are data, not code:
//! the [`ProviderConfig`] registry ([`ACP_PROVIDERS`]) ports
//! `provider-config.ts` so adding a provider is a config change. Arg/env
//! assembly and PATH enrichment ([`args`]) are pure helpers (no spawning/IO —
//! that is M3.3). Model id + capability-tier helpers live in [`models`].

pub use intent_core::Result;

/// Test-binary-wide guard: export `NODE_DISABLE_COMPILE_CACHE=1` before any
/// test runs. `enhanced_path_dirs()` triggers `intent_core`'s login-shell PATH
/// capture, whose rc files may run node CLIs (nvm/npm, ng completion); those
/// inherit this and skip `module.enableCompileCache()`, which would otherwise
/// leave a `node-compile-cache/` residue at the TMPDIR root.
#[cfg(test)]
#[ctor::ctor(unsafe)]
fn disable_node_compile_cache() {
    std::env::set_var("NODE_DISABLE_COMPILE_CACHE", "1");
}

pub mod adapter_cli;
pub mod antigravity;
pub mod args;
pub mod cache_lifetime;
pub mod checkpoint;
pub mod config;
pub mod cursor;
pub mod discover;
pub mod dsh;
pub mod installed_cli;
pub mod models;
/// Shared Codex/Claude CLI fixtures; compiled only for test builds.
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
pub mod version_gate;

pub use args::{
    build_provider_args, build_provider_env, build_provider_env_for_spawn,
    build_provider_env_with_unsloth, enhanced_path, ArgInputs, UnslothEndpoint, UnslothModelLimit,
};
pub use cache_lifetime::{
    auto_compact_eligible, cache_lifetime, turn_compact_family, TurnCompactFamily,
    AUTO_COMPACT_MIN_LIFETIME, MOCK_LONG_CACHE_MODEL, MOCK_TURN_COMPACT_CLAUDE_MODEL,
    MOCK_TURN_COMPACT_CODEX_MODEL,
};
pub use config::npx_install_args;
pub use config::{
    all_provider_ids, auth_error_message, base_provider_id, find_provider,
    find_provider_or_legacy_alias, first_provider_id, is_provider_authentication_error,
    legacy_aliases_for_provider, login_command, profile_account_dir_keys, profile_credential_keys,
    profile_spec, provider_config, split_profile_ref, AllowAlwaysScope, ApiKeyHome,
    InjectionMechanism, ProfileSpec, ProviderConfig, ToolRemovalStyle, ACP_PROVIDERS,
    ANTIGRAVITY_SUBAGENT_PROMPT_NOTE, AUGGIE_CLI_MIN_VERSION, AUGGIE_CLI_REQUIREMENT,
    AUGGIE_NPX_PACKAGE, CLAUDE_AGENT_ACP_NODE_REQUIREMENT, CLAUDE_AGENT_ACP_NPX_PACKAGE,
    CLAUDE_AGENT_ACP_VERSION, CODEX_ACP_NPX_PACKAGE, CODEX_ACP_PREREQUISITE_ERROR,
    CODEX_API_KEY_AUTH_REQUEST, CODEX_INITIAL_AGENT_MODE_ENV, CODEX_SUBAGENT_POLICY_CONFIG,
    CURSOR_CREDENTIAL_STORE_ENV, CURSOR_SUBAGENT_PROMPT_NOTE, DROID_NPX_PACKAGE, GROK_NPX_PACKAGE,
    NPM_ALLOW_SCRIPTS_ARG, NPM_INSTALL_ARGS, NPX_MIN_NPM_VERSION, NPX_NPM_REQUIREMENT,
    OPENCODE_NPX_PACKAGE, PI_ACP_NPX_PACKAGE, PI_CLI_MIN_VERSION, PI_CLI_REQUIREMENT,
    PROFILE_BASE_PROVIDERS, PROFILE_REF_SEPARATOR,
};
#[cfg(test)]
pub(crate) use config::{
    always_enabled_providers, disableable_providers, first_provider_config, ProviderRuntime,
};
pub use discover::{
    discover_providers_with_overrides, find_auggie_candidates, find_codex_npx, find_node, find_npx,
    find_pi_cli, find_provider_binary, gated_reason, gated_reason_with_env, not_installed_detail,
    probe_npx, provider_availability_for, resolve_npx_only_override, resolve_on_path,
    ProviderAvailability,
};
#[cfg(test)]
pub(crate) use models::{
    fuzzy_match_model_in_pool, parse_grok_initialize_models,
    parse_grok_initialize_response_from_stdout, resolve_preferred_model,
};
pub use models::{parse_grok_models_command_output, GrokModel};
pub use version_gate::{
    auggie_cli_gate, auggie_gate_reason, cli_version_gate, npx_gate, pi_cli_gate, pi_gate_reason,
    stale_npx_reason, CliVersionGate, PiCliGate, PiCliProbe,
};

#[cfg(test)]
mod provider_cli_guard;
#[cfg(test)]
mod tests;
