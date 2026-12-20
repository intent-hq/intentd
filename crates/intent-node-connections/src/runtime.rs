//! The agent manager's runtime for an agent running on the node.
//!
//! A prompt is a `Prompt` frame tagged with a fresh turn id; the node's
//! journal then delivers the turn's notifications (through
//! [`AgentRuntime::notifications`], which the manager consumes exactly as a
//! local agent's) and its `TurnEnded` record, which completes the prompt.
//! A turn fails when the agent exits, when the link stays down longer than
//! the link-loss grace, or after the same idle window a local prompt has.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use intent_acp::error::JsonRpcError;
use intent_acp::session::{
    prompt_idle_timeout, ActivityTracker, ContentBlock, PromptOutcome, StopReason,
};
use intent_acp::AcpError;
use intent_core::agent_runtime::AgentRuntime;
use intent_core::node_link::LinkFrame;
use intent_core::{AgentId, BoxFuture};

use crate::agents::{AgentSink, Notifications, TurnEnd};
use crate::connector::Shared;

/// JSON-RPC "internal error", for turns the node reports as failed.
const TURN_FAILED_CODE: i64 = -32603;

/// How much longer than the adapter's own steer bound a remote steer waits.
const STEER_LINK_MARGIN: Duration = Duration::from_secs(5);

/// An agent on an exposed machine, as the agent manager drives it.
pub struct RemoteAgentRuntime {
    agent_id: AgentId,
    sink: Arc<AgentSink>,
    shared: Arc<Shared>,
    stopped: AtomicBool,
    /// The launch sent the agent's instructions as the provider session's
    /// system prompt (nodeProtocol 21).
    session_prompt: AtomicBool,
}

impl std::fmt::Debug for RemoteAgentRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteAgentRuntime")
            .field("agent_id", &self.agent_id)
            .field("stopped", &self.stopped.load(Ordering::SeqCst))
            .finish_non_exhaustive()
    }
}

fn transport(detail: &str) -> AcpError {
    AcpError::Transport(detail.to_owned())
}

/// Removes the turn's waiter if the prompt is dropped or gives up.
struct TurnGuard<'a> {
    sink: &'a AgentSink,
    turn_id: &'a str,
}

impl Drop for TurnGuard<'_> {
    fn drop(&mut self) {
        self.sink.forget_turn(self.turn_id);
    }
}

impl RemoteAgentRuntime {
    pub fn new(agent_id: AgentId, sink: Arc<AgentSink>, shared: Arc<Shared>) -> Self {
        Self {
            agent_id,
            sink,
            shared,
            stopped: AtomicBool::new(false),
            session_prompt: AtomicBool::new(false),
        }
    }

    /// Record the link generation on which `Launch` was sent so reconnect
    /// orphan detection ignores fresh launches that have not yet been sent.
    pub(crate) fn mark_launched(&self, generation: u64) {
        self.sink.mark_launched(generation);
    }

    /// The launch carries the agent's instructions in the provider session.
    pub fn set_session_prompt(&self) {
        self.session_prompt.store(true, Ordering::SeqCst);
    }

    /// The agent this runtime drives.
    #[must_use]
    pub fn agent_id(&self) -> &AgentId {
        &self.agent_id
    }

    /// Neither stopped by head nor exited on the node.
    #[must_use]
    pub fn is_running(&self) -> bool {
        !self.stopped.load(Ordering::SeqCst) && !self.sink.is_closed() && self.sink.exit().is_none()
    }

    /// The node's exit report, once the agent's provider exited.
    #[must_use]
    pub fn exit_error(&self) -> Option<String> {
        self.sink
            .exit()
            .map(|exit| match (exit.error, exit.exit_code) {
                (Some(error), _) => error,
                (None, Some(code)) => format!("the remote agent exited with status {code}"),
                (None, None) => "the remote agent exited".to_owned(),
            })
    }

    fn not_running(&self) -> Option<AcpError> {
        // A final stop closes the sink without stopping this runtime.
        if self.stopped.load(Ordering::SeqCst) || self.sink.is_closed() {
            return Some(transport(
                "node-agent-not-running: the remote agent was stopped",
            ));
        }
        self.exit_failure()
    }

    /// The turn's error for the node's exit report, if the provider exited.
    fn exit_failure(&self) -> Option<AcpError> {
        self.exit_error().map(|error| {
            // A cloud machine's documented failure (its sandbox is gone or
            // was deleted as outdated) is the turn's own error, not a
            // transport hiccup to redrive.
            if error.starts_with(intent_core::machines::CLOUD_MACHINE_UNAVAILABLE_CODE)
                || error.starts_with(intent_core::machines::MACHINE_UPDATE_REQUIRED_CODE)
            {
                AcpError::Rpc(JsonRpcError {
                    code: TURN_FAILED_CODE,
                    message: error,
                    data: None,
                })
            } else {
                AcpError::Transport(format!("node-agent-not-running: {error}"))
            }
        })
    }

    /// The outcome of a prompt for an agent that is no longer running. A
    /// final stop (the agent ends for good, as on a machine removal) stops
    /// the turn: as a transport error it would be redriven on a fresh child
    /// against the machine being removed, or fail and wake the parent. The
    /// agent's next message starts it again, on a new runtime. A provider
    /// that exited first keeps its exit error.
    fn turn_ended_early(&self) -> Result<PromptOutcome, AcpError> {
        if !self.stopped.load(Ordering::SeqCst) && self.sink.is_closed() {
            if let Some(error) = self.exit_failure() {
                return Err(error);
            }
            return Ok(PromptOutcome {
                stop_reason: StopReason::Cancelled,
                usage: None,
                meta: None,
            });
        }
        Err(self
            .not_running()
            .unwrap_or_else(|| transport("node-agent-not-running")))
    }

    /// Detach from ingestion and queue the node-side stop, which is resent
    /// until the machine acknowledges it; idempotent.
    pub(crate) fn begin_stop(&self) {
        if self.stopped.swap(true, Ordering::SeqCst) {
            return;
        }
        self.shared.agents.detach(&self.agent_id, &self.sink);
        // Fail prompts already waiting; they would never see a turn end.
        self.sink.close();
        self.shared.request_stop(&self.agent_id);
    }

    async fn run_prompt(
        &self,
        prompt: Vec<ContentBlock>,
        activity: &ActivityTracker,
    ) -> Result<PromptOutcome, AcpError> {
        if self.not_running().is_some() {
            return self.turn_ended_early();
        }
        let prompt = prompt
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| AcpError::Serde(e.to_string()))?;
        let turn_id = uuid::Uuid::new_v4().to_string();
        let frame = LinkFrame::Prompt {
            agent_id: self.agent_id.clone(),
            turn_id: turn_id.clone(),
            prompt,
        };
        // Large image attachments can outgrow one frame: fail the turn
        // before anything reaches the machine.
        if let Err(error) = frame.encode() {
            return Err(AcpError::Rpc(JsonRpcError {
                code: TURN_FAILED_CODE,
                message: format!(
                    "node-prompt-too-large: this turn's prompt does not fit the link to the remote machine ({error}); send fewer or smaller images"
                ),
                data: None,
            }));
        }
        // The turn is a use of the machine: it waits out an idle pause,
        // then asks for the link, which resumes a sandbox that paused.
        let _use = self.shared.begin_use().await;
        if self.shared.current_link().is_none() {
            self.shared.ask_link();
        }
        let Some(mut ended) = self.sink.expect_turn(&turn_id) else {
            return self.turn_ended_early();
        };
        let _guard = TurnGuard {
            sink: &self.sink,
            turn_id: &turn_id,
        };
        // A prompt may cause provider side effects; a retry must not repeat it.
        self.sink.requests.fetch_add(1, Ordering::SeqCst);
        self.shared.note_activity();
        // A prompt during a reconnect waits for the link, up to the grace.
        let undelivered =
            || transport("node-link-unavailable: the prompt was not delivered to the node");
        // A stop or an exit drops the turn's waiter, which ends the wait. A
        // cloud machine whose resume E2B refuses fails the turn with that
        // refusal at once.
        let mut refusals = self.shared.cloud_refusals();
        refusals.borrow_and_update();
        let link = tokio::select! {
            link = self.shared.link_within(self.shared.tuning.link_loss_grace) => {
                link.ok_or_else(undelivered)?
            }
            refusal = next_refusal(&mut refusals) => {
                return Err(AcpError::Rpc(JsonRpcError {
                    code: TURN_FAILED_CODE,
                    message: refusal,
                    data: None,
                }));
            }
            _ = &mut ended => return self.turn_ended_early(),
        };
        // The agent may have been stopped just as the link came up.
        if self.not_running().is_some() {
            return self.turn_ended_early();
        }
        // Never prompt behind this agent's unacknowledged stop.
        self.shared
            .no_stop_pending(&self.agent_id)
            .await
            .map_err(|error| match error {
                intent_core::Error::Internal(message)
                    if message.starts_with(intent_core::node_link::NODE_STOP_TIMEOUT_CODE) =>
                {
                    transport(&message)
                }
                _ => undelivered(),
            })?;
        link.send(&frame).await.map_err(|_| undelivered())?;
        activity.touch();
        let idle_window = prompt_idle_timeout();
        let mut down_since: Option<Instant> = None;
        loop {
            tokio::select! {
                end = &mut ended => {
                    return match end {
                        Ok(end) => outcome(end),
                        Err(_) => self.turn_ended_early(),
                    };
                }
                () = tokio::time::sleep(self.shared.tuning.turn_poll) => {
                    let idle = Duration::from_millis(activity.idle_ms());
                    if idle >= idle_window {
                        return Err(AcpError::PromptIdleTimeout(idle_window));
                    }
                    if self.shared.current_link().is_some() {
                        down_since = None;
                    } else {
                        let since = *down_since.get_or_insert_with(Instant::now);
                        if since.elapsed() >= self.shared.tuning.link_loss_grace {
                            return Err(transport(
                                "node-link-unavailable: the link to the node was lost during the turn",
                            ));
                        }
                    }
                }
            }
        }
    }
}

/// The next cloud resume refusal; pending forever once none can come.
async fn next_refusal(refusals: &mut tokio::sync::watch::Receiver<Option<String>>) -> String {
    loop {
        if refusals.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
        let refusal = refusals.borrow_and_update().clone();
        if let Some(refusal) = refusal {
            return refusal;
        }
    }
}

fn outcome(end: TurnEnd) -> Result<PromptOutcome, AcpError> {
    if let Some(error) = end.error {
        if error
            .strip_prefix("node-agent-not-running: ")
            .unwrap_or(&error)
            .starts_with(intent_core::node_link::NODE_SHUTTING_DOWN_CODE)
        {
            return Err(transport(&error));
        }
        return Err(AcpError::Rpc(JsonRpcError {
            code: TURN_FAILED_CODE,
            message: error,
            data: None,
        }));
    }
    let stop_reason =
        serde_json::from_value::<StopReason>(serde_json::Value::String(end.stop_reason))
            .unwrap_or(StopReason::EndTurn);
    // Best-effort like a local adapter's report: a malformed one is dropped.
    Ok(PromptOutcome {
        stop_reason,
        usage: end
            .usage
            .and_then(|usage| serde_json::from_value(usage).ok()),
        meta: end.meta.and_then(|meta| serde_json::from_value(meta).ok()),
    })
}

impl AgentRuntime for RemoteAgentRuntime {
    type Prompt = Vec<ContentBlock>;
    type PromptOutcome = PromptOutcome;
    type Activity = ActivityTracker;
    type Error = AcpError;
    type Notifications = Notifications;

    fn session_has_system_prompt(&self) -> bool {
        self.session_prompt.load(Ordering::SeqCst)
    }

    fn prompt<'a>(
        &'a self,
        _session_id: &'a str,
        prompt: Self::Prompt,
        activity: &'a ActivityTracker,
    ) -> BoxFuture<'a, Result<PromptOutcome, AcpError>> {
        Box::pin(self.run_prompt(prompt, activity))
    }

    fn cancel<'a>(&'a self, _session_id: &'a str) -> BoxFuture<'a, Result<(), AcpError>> {
        Box::pin(async move {
            if let Some(error) = self.not_running() {
                return Err(error);
            }
            self.shared
                .send(&LinkFrame::Cancel {
                    agent_id: self.agent_id.clone(),
                })
                .await
                .map_err(|_| {
                    transport("node-link-unavailable: the cancel was not delivered to the node")
                })
        })
    }

    fn steer<'a>(
        &'a self,
        _session_id: &'a str,
        prompt: Self::Prompt,
    ) -> BoxFuture<'a, Result<bool, AcpError>> {
        Box::pin(async move {
            if let Some(error) = self.not_running() {
                return Err(error);
            }
            let prompt = prompt
                .iter()
                .map(serde_json::to_value)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| AcpError::Serde(e.to_string()))?;
            // The machine answers once its adapter does; the margin covers
            // the link round trip.
            let wait = intent_acp::steering::STEERING_TIMEOUT + STEER_LINK_MARGIN;
            let reply = self
                .shared
                .steer(&self.agent_id, prompt, wait)
                .await
                .map_err(|error| transport(&error.to_string()))?;
            if let Some(error) = reply.error {
                tracing::debug!(agent = %self.agent_id, %error, "remote steer not injected");
            }
            Ok(reply.injected)
        })
    }

    fn notifications(&self) -> Notifications {
        self.sink.notes.clone()
    }

    fn is_alive(&self) -> bool {
        self.is_running()
    }

    fn client_request_seq(&self) -> u64 {
        self.sink.requests.load(Ordering::SeqCst)
    }

    fn response_seq(&self) -> u64 {
        *self.sink.responses.borrow()
    }

    fn await_response_after(&self, since: u64, timeout: Duration) -> BoxFuture<'_, bool> {
        let mut responses = self.sink.responses.subscribe();
        Box::pin(async move {
            tokio::time::timeout(timeout, responses.wait_for(|count| *count > since))
                .await
                .is_ok_and(|seen| seen.is_ok())
        })
    }

    fn spawned_pid(&self) -> Option<u32> {
        None
    }

    fn root_pid(&self) -> Option<u32> {
        None
    }

    fn stop(&self) -> BoxFuture<'static, ()> {
        self.begin_stop();
        Box::pin(async {})
    }
}

impl Drop for RemoteAgentRuntime {
    fn drop(&mut self) {
        self.begin_stop();
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn end(usage: Option<serde_json::Value>, meta: Option<serde_json::Value>) -> TurnEnd {
        TurnEnd {
            stop_reason: "end_turn".into(),
            error: None,
            usage,
            meta,
        }
    }

    /// The node's end-of-turn report reaches the turn's outcome, so head
    /// records the turn's tokens in usage stats as for a local agent.
    #[test]
    fn a_turn_end_hands_its_usage_and_meta_to_the_outcome() {
        let got = outcome(end(
            Some(json!({ "totalTokens": 128, "inputTokens": 100, "outputTokens": 20, "cachedReadTokens": 5 })),
            Some(json!({ "usage": { "inputTokens": 1 } })),
        ))
        .unwrap();
        let usage = got.usage.expect("usage");
        assert_eq!((usage.input_tokens, usage.output_tokens), (100, 20));
        assert_eq!(usage.cached_read_tokens, Some(5));
        assert!(got.meta.expect("meta").contains_key("usage"));
    }

    /// A malformed report is dropped, as a local adapter's is; the turn
    /// still ends normally.
    #[test]
    fn a_malformed_report_is_dropped() {
        let got = outcome(end(Some(json!("nope")), Some(json!(3)))).unwrap();
        assert!(got.usage.is_none() && got.meta.is_none());
        assert!(matches!(got.stop_reason, StopReason::EndTurn));
        let got = outcome(end(None, None)).unwrap();
        assert!(got.usage.is_none() && got.meta.is_none());
    }
}
