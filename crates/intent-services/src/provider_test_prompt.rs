//! `host.providerTestPrompt` (§5.14): live end-to-end provider test prompt.
//!
//! Runs one ephemeral ACP completion ("say hello") against a provider's
//! adapter — the only conclusive auth check: some providers (claude-code)
//! serve local probes uncredentialed and only fail at `session/prompt`. The
//! spawn/launch plumbing is shared with `agent.completeOnce`
//! ([`crate::complete_ops::one_shot_launch`] over
//! [`crate::one_shot_acp::run_one_shot_acp`]); this module owns only the
//! structured result contract and the auth-verdict cache coupling.
//!
//! Unlike `completeOnce` (curated to `ACP_ONE_SHOT_PROVIDERS` because its
//! *answer* is the product), the test prompt covers the whole catalog:
//! every provider is driven through the same ACP adapter and launch args
//! (`build_provider_args`) that real agent sessions spawn, and only turn
//! *completion* matters — so any adapter a live session can use, the probe
//! can exercise. Providers outside the completeOnce set are intentionally
//! best-effort: a provider whose adapter cannot complete a bare one-shot
//! turn surfaces a structured failure, never a wire error. `unsloth` opts
//! out because its first prompt can trigger a long model download/load cycle.
//!
//! Result contract (never a wire error once the provider id is known):
//! success is `{ ok: true }`; failure is `{ ok: false, reason, message }`
//! with `reason` ∈ `"unsupported" | "not-installed" | "spawn-failed" |
//! "auth-required" | "busy" | "timeout" | "error"`. `busy` is pre-spawn
//! queueing pressure — the daemon-wide adapter bound never freed a slot, no
//! provider was ever launched, and the client can back off and retry — kept
//! distinct from `timeout` (the provider itself blew a setup/prompt budget),
//! mirroring `agent.completeOnce`'s `adapter-busy` split (monorepo#2062).
//! An auth-required failure demotes
//! the cached `host.providerAuthStatus` verdict to a hard `false`
//! ([`crate::provider_auth::demote_auth_verdict`]); a success promotes it to
//! `true` ([`crate::provider_auth::promote_auth_verdict`]) — a live answer
//! outranks any local probe in both directions.

use std::collections::HashMap;
use std::time::Duration;

use serde_json::{json, Value};

use crate::one_shot_acp::{run_one_shot_acp, OneShotEffort, OneShotError};

/// The literal prompt the probe sends. The answer is never surfaced — any
/// successfully completed turn is a pass.
const TEST_PROMPT: &str = "say hello";

/// Overall `session/prompt` budget (also the adapter-slot queue budget, per
/// the one-shot contract). Sized to absorb a first-run npx package download
/// on top of a slow first reply; setup (`initialize` + `session/new`) keeps
/// the launch's own npx-aware staged budgets.
const TEST_PROMPT_TIMEOUT: Duration = Duration::from_secs(90);

/// The machine-readable failure `reason` for a one-shot error, per the wire
/// contract above. Pure — the verdict-cache side effects key off the
/// returned reason in [`provider_test_prompt`].
fn failure_reason(err: &OneShotError) -> &'static str {
    match err {
        OneShotError::Spawn(_) => "spawn-failed",
        OneShotError::QueueTimeout { .. } => "busy",
        OneShotError::SetupTimeout | OneShotError::PromptTimeout => "timeout",
        OneShotError::Rpc(rpc)
            if crate::provider_models::is_auth_required_error(rpc.code, &rpc.message) =>
        {
            "auth-required"
        }
        // `Empty` (turn completed, no assistant text) is unreachable here —
        // [`provider_test_prompt`] treats it as a pass before mapping — but
        // maps to a generic error defensively.
        OneShotError::Rpc(_)
        | OneShotError::Transport(_)
        | OneShotError::Exited(_)
        | OneShotError::Empty
        | OneShotError::InvalidEffort(_)
        | OneShotError::ApplyEffort(_) => "error",
    }
}

/// `agy acp` returns `stopReason: "end_turn"` even when the model request fails
/// (for example an invalid `GEMINI_API_KEY`), streaming the failure as an
/// `agent_message_chunk` starting with `⚠ agent executor error:`. Classify that
/// output so `host.providerTestPrompt` rejects invalid keys instead of
/// reporting `{ ok: true }`.
fn antigravity_test_prompt_error(text: &str) -> Option<(&'static str, String)> {
    let trimmed = text.trim();
    let lower = trimmed.to_ascii_lowercase();
    if !(lower.starts_with("⚠ agent executor error:") || lower.starts_with("agent executor error:"))
    {
        return None;
    }
    let is_auth = lower.contains("api key not valid")
        || lower.contains("api_key_invalid")
        || lower.contains("invalid api key")
        || lower.contains("authentication required")
        || lower.contains("unauthenticated")
        || lower.contains("permission_denied")
        || lower.contains("error 401")
        || lower.contains("error 403");
    let reason = if is_auth { "auth-required" } else { "error" };
    Some((reason, trimmed.to_owned()))
}

/// A structured failure result: `{ ok: false, reason, message }`.
fn failure(reason: &str, message: impl Into<String>) -> Value {
    json!({ "ok": false, "reason": reason, "message": message.into() })
}

/// `host.providerTestPrompt` (§5.14): run one live test prompt against
/// `provider_id`'s adapter and report the structured outcome. `model` is
/// applied exactly like `agent.completeOnce` applies it (launch args or
/// post-`session/new` config option, provider-dependent); `provider_paths`
/// carries the `providers.paths` overrides, threaded by the caller like the
/// discovery/auth-status surfaces (monorepo#1065); `node_max_old_space_mb`
/// is the live `agents.acpNodeMaxOldSpaceMb` setting (`None` when unset), so
/// the probe child gets the same V8 heap cap a real ACP spawn would.
///
/// # Errors
///
/// Returns an error string only when `provider_id` names an unknown provider
/// (the caller maps it to `-32602`). Every runtime failure is a structured
/// `{ ok: false, reason, message }` result, not a wire error.
pub async fn provider_test_prompt<S: std::hash::BuildHasher>(
    api: Option<&dyn intent_core::WorkspaceApi>,
    provider_id: &str,
    model: Option<&str>,
    provider_paths: &HashMap<String, String, S>,
    node_max_old_space_mb: Option<u32>,
) -> Result<Value, String> {
    provider_test_prompt_for(
        api,
        provider_id,
        model,
        provider_paths,
        node_max_old_space_mb,
        None,
    )
    .await
}

/// [`provider_test_prompt`] under a named profile (PROTOCOL §5.54):
/// `provider_id` is the profile's base provider and the launch carries the
/// profile's saved overlay before account lookup. The outcome promotes or
/// demotes only that profile's verdict, never the base's Default verdict.
pub(crate) async fn provider_test_prompt_for<S: std::hash::BuildHasher>(
    api: Option<&dyn intent_core::WorkspaceApi>,
    provider_id: &str,
    model: Option<&str>,
    provider_paths: &HashMap<String, String, S>,
    node_max_old_space_mb: Option<u32>,
    profile: Option<std::sync::Arc<intent_acp::ProfileEnv>>,
) -> Result<Value, String> {
    let Some(provider) = intent_providers::find_provider(provider_id) else {
        return Err(format!("Unknown providerId: {provider_id}"));
    };
    if !provider.supports_test_prompt {
        return Ok(failure(
            "unsupported",
            format!("provider \"{provider_id}\" does not support the live test prompt"),
        ));
    }
    // Binary resolution mirrors `agent.completeOnce`: the `providers.paths`
    // override is keyed by the provider that OWNS the primary binary, and an
    // empty value counts as unset.
    let explicit_path = provider_paths
        .get(provider.primary_binary_provider_id())
        .map(|p| p.trim().to_string())
        .filter(|p| !p.is_empty());
    let resolved_bin = if provider_id == "auggie" {
        // auggie rides the version-gated candidate walk real ACP spawns use
        // (monorepo#1045): probe `--version` down the candidate list and pick
        // the first one new enough — a stale PATH/override hit must not fail
        // the probe when a compatible install exists later in the order. The
        // caller already merged `context.auggiePath` over
        // `providers.paths["auggie"]`. Blocking (≤3s per candidate).
        let explicit = explicit_path.clone();
        match tokio::task::spawn_blocking(move || {
            crate::auggie_cli::select_auggie_for_spawn(explicit.as_deref())
        })
        .await
        {
            Ok(Ok(path)) => Some(path),
            Ok(Err(e)) => return Ok(failure("not-installed", format!("auggie: {e}"))),
            Err(e) => {
                return Ok(failure(
                    "error",
                    format!("auggie version probe task failed: {e}"),
                ))
            }
        }
    } else {
        // npx-only providers honor only a valid adapter override
        // (monorepo#4352); everything else walks the discovery tiers.
        crate::complete_ops::resolve_one_shot_binary(provider, explicit_path.as_deref())
    };
    // An npx launch runs a Node child whatever the provider's declared
    // runtime — thread the signal into the env builder (STAB-50 heap cap).
    let via_npx = resolved_bin.is_none();
    let npx = if provider_id == "codex" {
        intent_providers::find_codex_npx()
    } else {
        intent_providers::find_npx()
    };
    let Some(mut cmd) = crate::complete_ops::one_shot_launch(provider, resolved_bin, npx, model)
    else {
        return Ok(failure(
            "not-installed",
            crate::complete_ops::missing_one_shot_adapter_message(provider_id),
        ));
    };
    if let Err(err) = cmd.check_npx_version().await {
        return Ok(failure("not-installed", err.to_string()));
    }
    // Provider env parity with real ACP spawns: `one_shot_launch` builds
    // argv and the Codex mode, but some providers need more spawn env —
    // cortex's `ELECTRON_RUN_AS_NODE`, opencode's `OPENCODE_CONFIG_CONTENT`,
    // the Node heap cap. No rules file, MCP block, or unsloth endpoint: the
    // probe wants the barest viable session.
    for (key, value) in intent_providers::build_provider_env_for_spawn(
        provider,
        model,
        None,
        None,
        None,
        via_npx,
        node_max_old_space_mb,
    ) {
        cmd = cmd.env(key, value);
    }
    // A named profile reads its own `providers.fastMode` entry only.
    let fast_mode_selection = profile
        .as_ref()
        .map_or_else(|| provider_id.to_owned(), |p| p.provider_ref().to_owned());
    let cmd = crate::complete_ops::apply_one_shot_launch_policy(provider, cmd)
        .with_profile(profile.clone());
    let cmd = match cmd.prepare_installed().await {
        Ok(cmd) => cmd,
        Err(reason) => return Ok(failure("not-installed", reason)),
    };
    let outcome = run_one_shot_acp(
        Some((
            provider_id,
            Box::pin(async {
                match api {
                    Some(api) => api
                        .settings_get("providers.fastMode".into())
                        .await
                        .ok()
                        .and_then(|v| {
                            v.get("value")
                                .and_then(|m| m.get(fast_mode_selection.as_str()))
                                .and_then(Value::as_bool)
                        })
                        .unwrap_or(false),
                    None => false,
                }
            }),
        )),
        cmd,
        TEST_PROMPT,
        crate::complete_ops::config_option_model(provider, model),
        None,
        TEST_PROMPT_TIMEOUT,
        &OneShotEffort::default(),
    )
    .await;
    Ok(match outcome {
        Ok(output) if provider_id == intent_providers::antigravity::PROVIDER_ID => {
            if let Some((reason, message)) = antigravity_test_prompt_error(&output) {
                if reason == "auth-required" {
                    match &profile {
                        Some(profile) => crate::provider_auth::demote_profile_auth_verdict(profile),
                        None => crate::provider_auth::demote_auth_verdict(provider_id),
                    }
                }
                failure(reason, message)
            } else {
                match &profile {
                    Some(profile) => crate::provider_auth::promote_profile_auth_verdict(profile),
                    None => crate::provider_auth::promote_auth_verdict(provider_id),
                }
                json!({ "ok": true })
            }
        }
        // Any successfully completed turn is a pass — including one that
        // streamed no assistant text (`Empty`): the adapter accepted the
        // prompt and finished the turn, which is the end-to-end signal the
        // probe exists to observe. The answer itself is never surfaced.
        Ok(_) | Err(OneShotError::Empty) => {
            match &profile {
                Some(profile) => crate::provider_auth::promote_profile_auth_verdict(profile),
                None => crate::provider_auth::promote_auth_verdict(provider_id),
            }
            json!({ "ok": true })
        }
        Err(err) => {
            let reason = failure_reason(&err);
            if reason == "auth-required" {
                match &profile {
                    Some(profile) => crate::provider_auth::demote_profile_auth_verdict(profile),
                    None => crate::provider_auth::demote_auth_verdict(provider_id),
                }
            }
            failure(reason, err.to_string())
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_acp::JsonRpcError;

    fn rpc(code: i64, message: &str) -> OneShotError {
        OneShotError::Rpc(JsonRpcError {
            code,
            message: message.to_string(),
            data: None,
        })
    }

    /// Every one-shot failure maps onto the wire `reason` vocabulary:
    /// auth-required detection rides the same code/message heuristic as the
    /// spawn-feedback seam (`is_auth_required_error`), pre-spawn queueing
    /// pressure is `busy` (distinct from the provider's own phase timeouts,
    /// mirroring completeOnce's adapter-busy split), and everything else is
    /// a generic error.
    #[test]
    fn failure_reason_covers_the_wire_vocabulary() {
        assert_eq!(
            failure_reason(&OneShotError::Spawn("enoent".into())),
            "spawn-failed"
        );
        assert_eq!(
            failure_reason(&OneShotError::QueueTimeout {
                waited_ms: 1,
                limit: 4
            }),
            "busy"
        );
        assert_eq!(failure_reason(&OneShotError::SetupTimeout), "timeout");
        assert_eq!(failure_reason(&OneShotError::PromptTimeout), "timeout");
        // The claude-code shape: -32000 with an auth-pattern message.
        assert_eq!(
            failure_reason(&rpc(-32000, "Authentication required")),
            "auth-required"
        );
        assert_eq!(failure_reason(&rpc(401, "nope")), "auth-required");
        assert_eq!(failure_reason(&rpc(-32603, "model exploded")), "error");
        assert_eq!(
            failure_reason(&OneShotError::Transport("pipe closed".into())),
            "error"
        );
        assert_eq!(
            failure_reason(&OneShotError::Exited("exit 9".into())),
            "error"
        );
    }

    /// Opted-out providers (`supports_test_prompt: false`): the RPC answers the
    /// structured `unsupported` result, never a wire error, and without
    /// resolving or spawning anything.
    #[tokio::test]
    async fn unsupported_provider_returns_structured_unsupported() {
        let paths: HashMap<String, String> = HashMap::new();
        for provider in ["unsloth"] {
            let v = provider_test_prompt(None, provider, None, &paths, None)
                .await
                .unwrap();
            assert_eq!(v["ok"], false);
            assert_eq!(v["reason"], "unsupported");
            assert!(v["message"].as_str().unwrap().contains(provider));
        }
    }

    #[test]
    fn antigravity_streamed_executor_errors_fail_test_prompt() {
        assert_eq!(antigravity_test_prompt_error("Hello!"), None);
        let invalid_key = "\n⚠ agent executor error: generating and executing: Error 400, Message: API key not valid. Please pass a valid API key., Status: INVALID_ARGUMENT";
        assert_eq!(
            antigravity_test_prompt_error(invalid_key).map(|(r, _)| r),
            Some("auth-required")
        );
        let forbidden = "⚠ agent executor error: Error 403, Status: PERMISSION_DENIED";
        assert_eq!(
            antigravity_test_prompt_error(forbidden).map(|(r, _)| r),
            Some("auth-required")
        );
        let other = "⚠ agent executor error: dial tcp 127.0.0.1:1: connection refused";
        assert_eq!(
            antigravity_test_prompt_error(other).map(|(r, _)| r),
            Some("error")
        );
    }

    /// An unknown provider id is the caller's `-32602`, mirroring
    /// `host.providerAuthStatus`.
    #[tokio::test]
    async fn unknown_provider_is_an_error() {
        let paths: HashMap<String, String> = HashMap::new();
        let err = provider_test_prompt(None, "not-a-provider", None, &paths, None)
            .await
            .unwrap_err();
        assert!(err.contains("Unknown providerId"), "{err}");
    }
}
