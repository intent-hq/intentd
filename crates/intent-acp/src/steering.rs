//! Steering a running turn (PROTOCOL §5.5 "Steering a running turn").
//!
//! A steer adds user content to the turn the agent is running, without
//! cancelling it. Two adapter shapes exist:
//!
//! - **`_session/steering`**: adapters that advertise
//!   `initialize` → `_meta.steering.supported: true` (claude-agent-acp,
//!   codex-acp) take `{ sessionId, prompt, _meta: { steering: { idleBehavior:
//!   "promptRequired" } } }` and answer `{ outcome }`.
//! - **Concurrent `session/prompt`**: `agy acp` does not advertise steering,
//!   but a second `session/prompt` sent while the first runs steers it. The
//!   first prompt then resolves `end_turn` at once and the second carries the
//!   rest of the work, so the caller must treat the two prompts as one turn.

use std::time::Duration;

use agent_client_protocol::schema::v1::{ContentBlock, Meta};
use serde_json::{json, Value};

use crate::error::{AcpError, AcpResult};
use crate::transport::Connection;

/// The adapter extension method that injects content into a running turn.
pub const STEERING_METHOD: &str = "_session/steering";

/// How long a `_session/steering` request may wait for the adapter's answer.
/// The adapters answer at once (probe: 1–7 ms); the bound only protects the
/// caller from a wedged adapter.
pub const STEERING_TIMEOUT: Duration = Duration::from_secs(15);

/// Provider id of Google Antigravity (`agy acp`), which steers with a second
/// concurrent `session/prompt` and does not advertise it.
pub const ANTIGRAVITY_PROVIDER: &str = "antigravity";

/// How a live provider session takes a steer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SteerMethod {
    /// The `_session/steering` extension request.
    Steering,
    /// A second `session/prompt` while the first one runs.
    ConcurrentPrompt,
}

/// The adapter's answer to a `_session/steering` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SteerOutcome {
    /// The content joined the running turn.
    Injected,
    /// No turn could take the content; the host must send it as a prompt.
    /// Also used for `failed` and unknown outcomes, so the caller never drops
    /// the message.
    PromptRequired(String),
}

/// Whether an `initialize` result's `_meta` advertises `_session/steering`.
#[must_use]
pub fn advertised(meta: Option<&Meta>) -> bool {
    meta.and_then(|m| m.get("steering"))
        .and_then(|s| s.get("supported"))
        .and_then(Value::as_bool)
        == Some(true)
}

/// The steer method for a provider session, from the base provider id and the
/// `initialize` result's `_meta`. `None` when the session cannot be steered.
#[must_use]
pub fn method_for(base_provider_id: &str, initialize_meta: Option<&Meta>) -> Option<SteerMethod> {
    if advertised(initialize_meta) {
        Some(SteerMethod::Steering)
    } else if base_provider_id == ANTIGRAVITY_PROVIDER {
        Some(SteerMethod::ConcurrentPrompt)
    } else {
        None
    }
}

/// The `_session/steering` request params.
#[must_use]
pub fn steering_params(session_id: &str, prompt: &[ContentBlock]) -> Value {
    json!({
        "sessionId": session_id,
        "prompt": prompt,
        "_meta": { "steering": { "idleBehavior": "promptRequired" } },
    })
}

/// Read a `_session/steering` result.
#[must_use]
pub fn parse_outcome(result: &Value) -> SteerOutcome {
    match result.get("outcome").and_then(Value::as_str) {
        Some("injected") => SteerOutcome::Injected,
        Some(other) => SteerOutcome::PromptRequired(other.to_string()),
        None => SteerOutcome::PromptRequired("missing outcome".to_string()),
    }
}

/// Send `_session/steering` and read the outcome.
///
/// # Errors
///
/// Propagates the transport, RPC and timeout errors of the request.
pub async fn steer(
    conn: &Connection,
    session_id: &str,
    prompt: &[ContentBlock],
) -> AcpResult<SteerOutcome> {
    let result = conn
        .request_timeout(
            STEERING_METHOD,
            steering_params(session_id, prompt),
            STEERING_TIMEOUT,
        )
        .await?;
    Ok(parse_outcome(&result))
}

/// Send a concurrent `session/prompt` that steers the running turn (agy) and
/// return its raw result. The caller drives this future to completion while
/// the first prompt's turn stays open.
///
/// # Errors
///
/// Propagates the transport, RPC and timeout errors of the request.
pub async fn concurrent_prompt(
    conn: &Connection,
    session_id: &str,
    prompt: Vec<ContentBlock>,
) -> AcpResult<crate::session::PromptOutcome> {
    let request = agent_client_protocol::schema::v1::PromptRequest::new(
        agent_client_protocol::schema::v1::SessionId::new(session_id),
        prompt,
    );
    let params = serde_json::to_value(&request)?;
    let result = conn
        .request_timeout("session/prompt", params, Duration::from_secs(24 * 60 * 60))
        .await?;
    let response: agent_client_protocol::schema::v1::PromptResponse =
        serde_json::from_value(result)
            .map_err(|e| AcpError::Protocol(format!("invalid session/prompt response: {e}")))?;
    Ok(crate::session::PromptOutcome {
        stop_reason: response.stop_reason,
        usage: response.usage,
        meta: response.meta,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(v: Value) -> Meta {
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn advertised_reads_only_a_true_flag() {
        assert!(advertised(Some(&meta(
            json!({ "steering": { "supported": true } })
        ))));
        assert!(!advertised(Some(&meta(
            json!({ "steering": { "supported": "yes" } })
        ))));
        assert!(!advertised(Some(&meta(json!({ "steering": {} })))));
        assert!(!advertised(None));
    }

    #[test]
    fn method_prefers_the_advertised_extension() {
        let steering = meta(json!({ "steering": { "supported": true } }));
        assert_eq!(
            method_for("claude-code", Some(&steering)),
            Some(SteerMethod::Steering)
        );
        assert_eq!(
            method_for("antigravity", Some(&steering)),
            Some(SteerMethod::Steering)
        );
        assert_eq!(
            method_for("antigravity", None),
            Some(SteerMethod::ConcurrentPrompt)
        );
        assert_eq!(method_for("opencode", None), None);
    }

    #[test]
    fn outcome_falls_back_to_prompt_required() {
        assert_eq!(
            parse_outcome(&json!({ "outcome": "injected" })),
            SteerOutcome::Injected
        );
        assert_eq!(
            parse_outcome(&json!({ "outcome": "promptRequired", "reason": "noRunningTurn" })),
            SteerOutcome::PromptRequired("promptRequired".into())
        );
        assert_eq!(
            parse_outcome(&json!({ "outcome": "failed" })),
            SteerOutcome::PromptRequired("failed".into())
        );
        assert!(matches!(
            parse_outcome(&json!({})),
            SteerOutcome::PromptRequired(_)
        ));
    }

    #[test]
    fn params_ask_for_a_host_owned_idle_fallback() {
        let p = steering_params("s1", &[]);
        assert_eq!(p["sessionId"], "s1");
        assert_eq!(p["_meta"]["steering"]["idleBehavior"], "promptRequired");
        assert!(p["prompt"].is_array());
    }
}
