//! `priority: "steer"` delivery (PROTOCOL §5.5 "Steering a running turn").
//!
//! A steer adds a user message to the running turn without cancelling it:
//! the daemon sends it to the adapter (`_session/steering`, or a concurrent
//! `session/prompt` for Antigravity), persists the user row with
//! `messageMetadata.delivery: "steer"` and emits its `agent:message`. No new
//! turn starts. Before the steer is sent, the running turn persists its
//! assistant output so far as its own row and continues in a new one, so the
//! steered row sits between the two. Every case that cannot steer falls back to the ordinary send
//! path, which queues behind the running turn, except a busy agent whose
//! session cannot steer at all: that is refused with `steer-unsupported`.

use std::sync::Arc;

use intent_acp::session::ContentBlock;
use intent_acp::steering::SteerMethod;
use intent_core::{now_iso, AgentId, Error, Result, WorkspaceId};
use intent_providers::ProviderConfig;
use serde_json::{json, Value};

use super::{
    text_prompt, turn_stdin_context, usage_message_origin, AgentManager, LiveCancel, TurnOptions,
};
use crate::agent_ops::new_message_id;
use crate::agent_steer::{SteerLease, STEER_DELIVERY};

/// The persisted row's `messageMetadata`: the caller's object (when it is
/// one) with `delivery: "steer"` merged in.
pub(super) fn steer_metadata(metadata: Option<Value>) -> Value {
    let mut metadata = match metadata {
        Some(Value::Object(map)) => map,
        _ => serde_json::Map::new(),
    };
    metadata.insert("delivery".into(), json!(STEER_DELIVERY));
    Value::Object(metadata)
}

/// The steer's text: the user content inside the same `Context:` block an
/// ordinary turn gives `stdinContext` / `contextReferences` (the Assistant's
/// guide pointer, not its section list: the running turn has it). Per-turn
/// decorations (snapshot line, role reminder, goal) are not repeated: the
/// running turn already carries them.
pub(super) fn steer_prompt(
    workspace_id: &WorkspaceId,
    content: &str,
    options: &TurnOptions,
    sender_machine_hint: Option<&str>,
) -> Vec<ContentBlock> {
    let stdin_context = turn_stdin_context(workspace_id, options, false);
    let text = crate::harness::latest().compose_turn_prompt(&crate::harness::TurnEnvelopeParams {
        first_turn_prepend: None,
        snapshot_line: None,
        setup_notice: None,
        stdin_context: stdin_context.as_deref(),
        naming_nudge: None,
        lineage_note: None,
        sender_machine_hint,
        role_reminder: None,
        conversation_goal: None,
        body: content,
    });
    text_prompt(&text)
}

/// What the agent's live state allows for a steer right now.
enum SteerTarget {
    /// Not busy: an ordinary send starts a new turn.
    Idle,
    /// Busy, but no turn can take a steer yet (starting up, or a
    /// concurrent-prompt adapter outside a prompt turn): queue.
    Queue,
    /// Busy and the session cannot steer.
    Unsupported,
    /// A running turn the adapter can steer.
    Live(LiveSteer),
}

/// The running turn a steer goes to.
struct LiveSteer {
    method: SteerMethod,
    /// The live runtime: a local provider connection, or a remote
    /// machine's link (nodeProtocol 27).
    runtime: Arc<super::runtime::Runtime<'static>>,
    /// The local provider connection; a concurrent-prompt steer needs it.
    connection: Option<Arc<intent_acp::Connection>>,
    session_id: String,
    turn_id: Option<String>,
}

/// Whether the adapter took the steer.
enum Steered {
    Delivered,
    NotDelivered,
}

impl AgentManager {
    /// Record how this child's session takes a steer, from the handshake,
    /// and publish `agent:updated { steerable }` when the value changed.
    pub(super) async fn install_steer_route(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        provider: &ProviderConfig,
        initialize_meta: Option<&intent_acp::session::Meta>,
    ) {
        let base = intent_providers::base_provider_id(provider.id);
        let method = intent_acp::steering::method_for(base, initialize_meta);
        let registry = self.services.agent_steer().clone();
        let (generation, changed) = registry.set(agent_id, method);
        let lease = method.map(|_| {
            SteerLease::new(
                self.services.clone(),
                registry,
                agent_id.clone(),
                workspace_id.clone(),
                generation,
            )
        });
        // A replaced lease names an older generation, so dropping it leaves
        // the new route in place. With no live handle the lease drops here
        // and clears the route at once.
        let displaced = {
            let mut handles = self.handles.lock().unwrap();
            match handles.get_mut(agent_id) {
                Some(handle) => std::mem::replace(&mut handle.steer_lease, lease),
                None => lease,
            }
        };
        drop(displaced);
        if changed {
            self.services
                .publish_steerable_changed(workspace_id, agent_id)
                .await;
        }
    }

    /// Record whether a remote agent's provider session takes a steer, as
    /// its machine reported (nodeProtocol 27), and publish
    /// `agent:updated { steerable }` when the value changed. The live remote
    /// handle holds the lease, so a stop clears the route; with no handle
    /// yet (the report came first), the machine's `exited` clears it.
    pub(crate) async fn set_remote_steer_route(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        supported: bool,
    ) {
        let method = supported.then_some(SteerMethod::Steering);
        let registry = self.services.agent_steer().clone();
        let (generation, changed) = registry.set(agent_id, method);
        let displaced = method.and_then(|_| {
            let mut handles = self.handles.lock().unwrap();
            let handle = handles
                .get_mut(agent_id)
                .filter(|handle| handle.execution.local.is_none())?;
            let lease = SteerLease::new(
                self.services.clone(),
                registry.clone(),
                agent_id.clone(),
                workspace_id.clone(),
                generation,
            );
            handle.steer_lease.replace(lease)
        });
        drop(displaced);
        if changed {
            self.services
                .publish_steerable_changed(workspace_id, agent_id)
                .await;
        }
    }

    fn steer_target(&self, agent_id: &AgentId) -> SteerTarget {
        if !self.is_busy(agent_id) {
            return SteerTarget::Idle;
        }
        // A compaction turn runs a bare `/compact`: a steer waits behind it.
        if self.services.compaction_running(agent_id) {
            return SteerTarget::Queue;
        }
        let Some(method) = self.services.agent_steer().method(agent_id) else {
            return SteerTarget::Unsupported;
        };
        if !self.services.has_live_turn(agent_id) {
            return SteerTarget::Queue;
        }
        let prompt_turn = self.services.agent_steer().prompt_turn(agent_id);
        if method == SteerMethod::ConcurrentPrompt && prompt_turn.is_none() {
            return SteerTarget::Queue;
        }
        let LiveCancel::Session {
            runtime,
            session_id,
            ..
        } = self.live_cancel(agent_id)
        else {
            return SteerTarget::Queue;
        };
        let connection = {
            let handles = self.handles.lock().unwrap();
            handles
                .get(agent_id)
                .and_then(|handle| handle.execution.connection())
        };
        if method == SteerMethod::ConcurrentPrompt && connection.is_none() {
            return SteerTarget::Unsupported;
        }
        SteerTarget::Live(LiveSteer {
            method,
            runtime,
            connection,
            session_id,
            turn_id: prompt_turn.and_then(|turn| turn.turn_id),
        })
    }

    /// `agent.sendMessage` / `agent.sendToTask` with `priority: "steer"`.
    ///
    /// # Errors
    ///
    /// [`Error::SteerUnsupported`] when the agent is busy and its session
    /// cannot steer; otherwise the errors of [`AgentManager::send_message`]
    /// and of the user-row persist.
    pub(crate) async fn steer_send_message(
        self: &Arc<Self>,
        agent_id: AgentId,
        workspace_id: WorkspaceId,
        mut content: String,
        message_id: Option<String>,
        options: TurnOptions,
    ) -> Result<Value> {
        crate::agent_ops::validate_submission_id(message_id.as_deref())?;
        let session = self.services.require_agent_session(&agent_id).await?;
        let workspace_id = Self::session_workspace(&agent_id, &workspace_id, &session);
        let live = match self.steer_target(&agent_id) {
            SteerTarget::Idle | SteerTarget::Queue => None,
            SteerTarget::Unsupported => {
                return Err(Error::SteerUnsupported {
                    agent_id: agent_id.0.clone(),
                });
            }
            SteerTarget::Live(live) => Some(live),
        };
        if let Some(live) = live {
            crate::agent_ops::annotate_sender_attribution(
                &mut content,
                options.message_metadata.as_ref(),
            );
            self.services.split_turn_for_steer(&agent_id).await;
            if let Steered::Delivered = self
                .deliver_steer(&agent_id, &workspace_id, &live, &content, &options)
                .await?
            {
                let message_id = message_id.unwrap_or_else(new_message_id);
                let mut options = options;
                crate::agent_ops::stamp_direct_correlation(
                    &mut options.message_metadata,
                    &message_id,
                );
                return self
                    .persist_steer_row(
                        &agent_id,
                        &workspace_id,
                        &content,
                        &message_id,
                        &options,
                        live.turn_id,
                    )
                    .await;
            }
        }
        Box::pin(self.send_message(agent_id, workspace_id, content, message_id, options)).await
    }

    /// `agent.sendQueuedMessageNow { mode: "steer" }`: deliver one queued
    /// entry under the `priority: "steer"` rules. An idle agent takes the
    /// ordinary send-now path; a busy agent that cannot take the steer yet
    /// keeps the entry queued; a non-steerable busy agent refuses with
    /// `steer-unsupported` and the entry stays.
    ///
    /// # Errors
    ///
    /// [`Error::SteerUnsupported`]; `-32602` for an absent entry; the errors
    /// of the queue pop and the user-row persist.
    pub(crate) async fn steer_queued_message_now(
        self: &Arc<Self>,
        agent_id: AgentId,
        workspace_id: WorkspaceId,
        message_id: String,
    ) -> Result<Value> {
        let session = self.services.require_agent_session(&agent_id).await?;
        let workspace_id = Self::session_workspace(&agent_id, &workspace_id, &session);
        let gate = self.services.queue_entry_gate(&agent_id, false).await?;
        let not_found = || Error::InvalidParams(format!("queued message not found: {message_id}"));
        let live = match self.steer_target(&agent_id) {
            SteerTarget::Idle => {
                return self
                    .send_queued_message_now(agent_id, workspace_id, message_id)
                    .await;
            }
            SteerTarget::Unsupported => {
                return Err(Error::SteerUnsupported {
                    agent_id: agent_id.0.clone(),
                });
            }
            SteerTarget::Queue => None,
            SteerTarget::Live(live) => Some(live),
        };
        let Some(live) = live else {
            // Same visibility rule as the send-now path: a gated caller sees
            // only the live entries its `agent.getQueue` shows it.
            if let Some(gate) = gate.as_ref() {
                let live_entry = self
                    .services
                    .find_queued_message(&agent_id, &message_id)
                    .ok_or_else(not_found)?;
                gate.check(&live_entry)?;
            }
            let entry = self
                .services
                .queue_snapshot(&agent_id)
                .into_iter()
                .find(|m| m["id"].as_str() == Some(message_id.as_str()))
                .ok_or_else(not_found)?;
            return Ok(json!({ "success": true, "queued": true, "queuedMessage": entry }));
        };
        self.services.park_queue_mutation_gate(gate.as_ref()).await;
        let destination_owner = self
            .services
            .destination_owner_queue_authorization(&agent_id, &message_id)
            .await?;
        let (mut entry, draining) = self
            .services
            .take_queued_message_for_send(
                &agent_id,
                &message_id,
                gate.as_ref(),
                destination_owner.as_ref(),
            )
            .await?;
        drop(destination_owner);
        let options = TurnOptions {
            image_blocks: entry.image_blocks.clone(),
            file_blocks: entry.file_blocks.clone(),
            message_metadata: entry.message_metadata.clone(),
            queued_submission_ids: entry.submission_ids(),
            origin: intent_core::MessageOrigin::User,
            ..TurnOptions::default()
        };
        let delivered = if entry.persisted {
            // Its row already reached the transcript (a failure requeue):
            // a steer would show it twice. Keep it queued.
            Ok(Steered::NotDelivered)
        } else {
            self.services.split_turn_for_steer(&agent_id).await;
            self.deliver_steer(&agent_id, &workspace_id, &live, &entry.content, &options)
                .await
        };
        if !matches!(delivered, Ok(Steered::Delivered)) {
            entry.user_origin = true;
            let (restored, position) = self.services.requeue_front(&agent_id, entry);
            let restored = restored.to_value(position);
            drop(draining);
            self.services.publish_queue_updated(&agent_id).await;
            delivered?;
            return Ok(json!({ "success": true, "queued": true, "queuedMessage": restored }));
        }
        self.services
            .commit_provisional_queue_delivery(&agent_id, std::slice::from_ref(&entry));
        self.services.persist_queue_snapshot(&agent_id).await;
        entry.stamp_correlation();
        let mut options = options;
        options.message_metadata = entry.message_metadata.clone();
        let result = self
            .persist_steer_row(
                &agent_id,
                &workspace_id,
                &entry.content,
                &entry.id,
                &options,
                live.turn_id,
            )
            .await;
        drop(draining);
        self.services.publish_queue_updated(&agent_id).await;
        result
    }

    /// Send the steer to the adapter. `NotDelivered` means the caller must
    /// fall back to an ordinary (queued) delivery.
    async fn deliver_steer(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        live: &LiveSteer,
        content: &str,
        options: &TurnOptions,
    ) -> Result<Steered> {
        let sender_hint = self
            .prepare_steer_sender_machine_hint(agent_id, options)
            .await;
        let mut prompt: Vec<ContentBlock> = steer_prompt(
            workspace_id,
            content,
            options,
            sender_hint.as_ref().map(|hint| hint.text.as_str()),
        );
        self.append_resolved_attachments(
            workspace_id,
            &mut prompt,
            options.image_blocks.as_ref(),
            options.file_blocks.as_ref(),
        )
        .await?;
        prompt.extend(
            self.note_reference_blocks(workspace_id, options.note_ids.as_ref())
                .await,
        );
        match live.method {
            SteerMethod::Steering => {
                // Take the baseline BEFORE the request: the adapter may
                // background the command as it takes the steer, and worker
                // reports reach the projection on their own path, so a task
                // reported before the reply resolves is still steer-caused.
                let running = self.services.agent_workers().running_worker_ids(agent_id);
                match live.runtime.steer(&live.session_id, prompt).await {
                    Ok(true) => {
                        if let Some(hint) = sender_hint.as_ref() {
                            self.commit_sender_machine_hint(workspace_id, agent_id, &hint.record)
                                .await;
                        }
                        self.services.agent_steer().mark_steered(agent_id, running);
                        Ok(Steered::Delivered)
                    }
                    Ok(false) => {
                        tracing::debug!(agent = %agent_id, "steer not injected; delivering as an ordinary send");
                        Ok(Steered::NotDelivered)
                    }
                    Err(error) => {
                        tracing::warn!(agent = %agent_id, %error, "steer request failed; delivering as an ordinary send");
                        Ok(Steered::NotDelivered)
                    }
                }
            }
            SteerMethod::ConcurrentPrompt => {
                // Arm the handoff and grab the turn's cancel fence BEFORE the
                // write: the running prompt resolves within milliseconds of
                // receiving this one, and a concurrent interrupt/stop flips
                // the fence before sending `session/cancel` so an unsent
                // prompt is withheld instead of landing behind the cancel.
                let Some(conn) = live.connection.clone() else {
                    return Ok(Steered::NotDelivered);
                };
                if !conn.is_alive() {
                    return Ok(Steered::NotDelivered);
                }
                let Some(armed) = self.services.agent_steer().arm_handoff(agent_id) else {
                    return Ok(Steered::NotDelivered);
                };
                armed.activity.touch();
                let session = live.session_id.clone();
                let services = self.services.clone();
                let sender_hint_recreated = Arc::clone(&self.sender_hint_recreated);
                let hint_workspace_id = workspace_id.clone();
                let hint_agent_id = agent_id.clone();
                let hint_record = sender_hint.map(|hint| hint.record);
                #[cfg(test)]
                let (write_pause, outcomes) = (
                    self.concurrent_steer_write_pause.lock().unwrap().clone(),
                    self.concurrent_steer_outcomes.lock().unwrap().clone(),
                );
                intent_core::spawn_daemon(async move {
                    #[cfg(test)]
                    if let Some(pause) = write_pause {
                        pause.pause().await;
                    }
                    let result = intent_acp::session::prompt_fenced(
                        &conn,
                        &session,
                        prompt,
                        &armed.activity,
                        armed.cancel_fence,
                    )
                    .await;
                    if matches!(
                        &result,
                        Ok(outcome) if outcome.stop_reason != intent_acp::session::StopReason::Cancelled
                    ) {
                        if let Some(record) = hint_record.as_ref() {
                            super::sender_machine::persist_sender_machine_hint(
                                &services,
                                &sender_hint_recreated,
                                &hint_workspace_id,
                                &hint_agent_id,
                                record,
                            )
                            .await;
                        }
                    }
                    #[cfg(test)]
                    if let Some(tx) = outcomes {
                        let summary = match &result {
                            Ok(outcome) => Ok(intent_acp::session::PromptOutcome {
                                stop_reason: outcome.stop_reason,
                                usage: outcome.usage.clone(),
                                meta: outcome.meta.clone(),
                            }),
                            Err(e) => Err(intent_acp::AcpError::Transport(e.to_string())),
                        };
                        let _ = tx.send(summary);
                    }
                    let _ = armed.sender.send(result);
                });
                Ok(Steered::Delivered)
            }
        }
    }

    pub(super) async fn persist_steer_row(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        content: &str,
        message_id: &str,
        options: &TurnOptions,
        turn_id: Option<String>,
    ) -> Result<Value> {
        let metadata = steer_metadata(options.message_metadata.clone());
        let blocks = crate::agent_ops::user_message_blocks(
            content,
            options.image_blocks.as_ref(),
            options.file_blocks.as_ref(),
        );
        let origin = usage_message_origin(options.origin, Some(&metadata));
        let message = self
            .services
            .store
            .append_agent_message_with_provenance(
                agent_id,
                message_id,
                "user",
                &blocks,
                Some(&metadata),
                &now_iso(),
                origin,
            )
            .await?;
        self.services.invalidate_agent_list_cache(workspace_id);
        self.services
            .publish_agent_message_events(workspace_id, agent_id, &message, turn_id.as_deref())
            .await;
        if options.origin.is_user() {
            self.services
                .schedule_last_activity_event(workspace_id.clone());
        }
        // Answer intake, as on the direct and send-now paths (PROTOCOL §5.5,
        // pending questions): a steered `question_answers` row resolves the
        // pending Q&A, then the displayStatus is recomputed.
        self.services
            .resolve_pending_questions_for_answer(workspace_id, agent_id, Some(&metadata))
            .await;
        self.services
            .maybe_emit_display_status_changed(workspace_id)
            .await;
        let mut result = json!({
            "success": true,
            "queued": false,
            "messageId": message.id,
        });
        if let Some(sources) = metadata.get("recoverySources") {
            result["recoverySources"] = sources.clone();
        } else if let Some(ids) = metadata.get("submissionIds") {
            result["submissionIds"] = ids.clone();
        } else {
            result["submissionIds"] = json!([message.id]);
        }
        if let Some(turn_id) = turn_id {
            result["turnId"] = json!(turn_id);
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prompt_text(blocks: &[ContentBlock]) -> String {
        serde_json::to_value(blocks).unwrap()[0]["text"]
            .as_str()
            .unwrap()
            .to_string()
    }

    #[test]
    fn steer_prompt_carries_supplied_context() {
        let ws = WorkspaceId::from_string("ws-1");
        let plain = steer_prompt(&ws, "steer me", &TurnOptions::default(), None);
        assert_eq!(prompt_text(&plain), "steer me");
        let options = TurnOptions {
            stdin_context: Some("selected lines".into()),
            ..TurnOptions::default()
        };
        let text = prompt_text(&steer_prompt(&ws, "steer me", &options, None));
        assert!(text.contains("selected lines"), "{text}");
        assert!(text.ends_with("steer me"), "{text}");
        let options = TurnOptions {
            context_references: Some(json!([{ "type": "file", "path": "src/a.rs" }])),
            ..TurnOptions::default()
        };
        let text = prompt_text(&steer_prompt(&ws, "steer me", &options, None));
        assert!(text.contains("src/a.rs"), "{text}");
        let hinted = prompt_text(&steer_prompt(
            &ws,
            "steer me",
            &TurnOptions::default(),
            Some("[System: The user switched devices and is now messaging from a mobile phone.]"),
        ));
        assert_eq!(
            hinted,
            "[System: The user switched devices and is now messaging from a mobile phone.]\n\nsteer me"
        );
    }

    #[test]
    fn steer_metadata_merges_into_caller_metadata() {
        let merged = steer_metadata(Some(json!({ "fromAgentId": "a", "delivery": "x" })));
        assert_eq!(merged, json!({ "fromAgentId": "a", "delivery": "steer" }));
        assert_eq!(steer_metadata(None), json!({ "delivery": "steer" }));
        assert_eq!(
            steer_metadata(Some(json!("bad"))),
            json!({ "delivery": "steer" })
        );
    }
}
