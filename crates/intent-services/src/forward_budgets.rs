//! Holder-side wall-clock budgets of the RPCs a replica forwards (router
//! phase 2). Each constant is the source constant itself, so the replica's
//! per-method forward deadline (`intent_transport::forward_deadline`) tracks
//! the holder's budget when it changes instead of cutting a call off early.
//!
//! Env overrides (`INTENTD_CACHE_*_TIMEOUT_SECS`) raise the effective holder
//! budget above these defaults; forwarded calls still use the default.

use std::time::Duration;

/// `host.exec`: the `timeoutMs` ceiling (`host_exec::MAX_TIMEOUT_MS`).
pub const HOST_EXEC: Duration = Duration::from_millis(crate::host_exec::MAX_TIMEOUT_MS);

/// `git.clone`: one clone child (`clone_ops::CLONE_TIMEOUT`).
pub const GIT_CLONE: Duration = crate::clone_ops::CLONE_TIMEOUT;

/// `git.pull`: the service-layer bound around fetch + rebase
/// (`GIT_PULL_TIMEOUT`).
pub const GIT_PULL: Duration = crate::GIT_PULL_TIMEOUT;

/// `git.fetch`: one `git fetch` shell-out (`intent_git::fetch`).
pub const GIT_FETCH: Duration = intent_git::fetch::SHELL_FETCH_TIMEOUT;

/// `workspace.create` / `sourceControl.checkout.createProject`: the repo
/// cache clones a missing repository or fetches a cached one, then the
/// worktree is created from it. Both bounds are counted.
pub const REPO_CACHE_CHECKOUT: Duration = intent_git::repo_cache::CACHE_CLONE_TIMEOUT_DEFAULT
    .saturating_add(intent_git::repo_cache::CACHE_FETCH_TIMEOUT_DEFAULT);

/// `plugin.install` / `plugin.update`: the plugin repository clone
/// (`plugins::ops::CLONE_TIMEOUT`).
pub const PLUGIN_CLONE: Duration = crate::plugins::ops::CLONE_TIMEOUT;

/// `host.providerTestPrompt` (`provider_test_prompt::TEST_PROMPT_TIMEOUT`).
pub const PROVIDER_TEST_PROMPT: Duration = crate::provider_test_prompt::TEST_PROMPT_TIMEOUT;

/// `agent.resolveRpcProposal`: one approval run of held calls
/// (`agent_rpc::APPROVAL_RUN_BUDGET`).
pub const APPROVAL_RUN: Duration = crate::agent_rpc::APPROVAL_RUN_BUDGET;

/// `providers.authFlow.start`: installing Intent's bundled CLI before the
/// flow starts (`bundled_cli` install + verify).
pub const BUNDLED_CLI_INSTALL: Duration =
    crate::bundled_cli::INSTALL_TIMEOUT.saturating_add(crate::bundled_cli::VERIFY_TIMEOUT);

/// `hook.runNow`: one hook script evaluation (`runtime_config::HOOK_EVAL_TIMEOUT`).
pub const HOOK_EVAL: Duration = crate::runtime_config::HOOK_EVAL_TIMEOUT;

/// Whether `method` runs on the workspace's home when the workspace has one
/// (`home_routing::routed`, plus `git.push`, which has the home push first).
/// `host.execStream` is a stream, not a unary call, and is left out.
#[must_use]
pub fn home_routed(method: &str) -> bool {
    method == "git.push" || crate::home_routing::routed(method)
}

/// How long one routed call of `method` may run on the home
/// (`home_routing::call_timeout`), with `host.exec` at its longest
/// `timeoutMs`.
#[must_use]
pub fn home_call_timeout(method: &str) -> Duration {
    let mut params = serde_json::Map::new();
    params.insert(
        "timeoutMs".to_owned(),
        serde_json::Value::from(crate::host_exec::MAX_TIMEOUT_MS),
    );
    crate::home_routing::call_timeout(method, &params)
}
