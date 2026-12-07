//! `agent.handOff` (PROTOCOL §5.5 "Resume cost", intent-hq/intent#10787).
//!
//! Continue a large conversation in a fresh agent: create a top-level
//! successor with the source's name and specialist that runs the
//! client-written kickoff as its single first turn, move the source's PR
//! monitors, completion watches and task assignment to it, then retire the
//! source directly (no model turn). The source receives nothing.
//!
//! Step 2 runs per category, and moved categories stay moved. PR monitors,
//! watch rows and task assignments each move in one statement; only the
//! watches' delegation-group saves can fail after their rows moved, and the
//! response then still counts the moved watches. Retirement is skipped when
//! a transfer failed or the source has a descendant still running a turn.
//!
//! Step 1 is all-or-nothing: the kickoff's attachments are validated before
//! the successor is created, and a successor whose kickoff the send path
//! still rejects is deleted before the call errors, so a failed step 1
//! leaves nothing behind and records nothing.
//!
//! With an `idempotencyKey` the call is replayable. Under (caller, source,
//! key) the successor is reserved right after it is created and before its
//! kickoff is sent (with the kickoff's message id), the kickoff is marked
//! sent once the send succeeded, and the whole result is recorded once every
//! step succeeded. The records are read before the source guards, so a
//! retry after the source was retired finds the same successor and re-runs
//! only the idempotent steps 2 and 3. A retry that finds the reservation
//! without the sent mark (the call died or its mark failed to save) looks
//! the kickoff up by its message id in the successor's transcript and queue
//! and sends it only when it is missing, so a same-key retry never starts a
//! second kickoff. A watch transfer whose delegation-group save failed is
//! finished by the retry, which saves every group naming the successor
//! again before it retires the source.

use intent_core::placement::AgentPlacement;
use intent_core::{AgentId, Error, MessageOrigin, Result, WorkspaceApi, WorkspaceId};
use serde_json::{json, Value};

use crate::Services;

const METHOD: &str = "agent.handOff";

/// The wire params of `agent.handOff`.
#[derive(Debug, Clone, Default)]
pub struct HandOffParams {
    pub workspace_id: Option<WorkspaceId>,
    pub from_agent_id: AgentId,
    pub message: String,
    pub image_blocks: Option<Value>,
    pub file_blocks: Option<Value>,
    pub note_ids: Option<Value>,
    pub context_references: Option<Value>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub reasoning_effort: Option<String>,
    pub placement: Option<AgentPlacement>,
    pub idempotency_key: Option<String>,
}

impl HandOffParams {
    /// Parse the wire params object.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` naming the bad field.
    pub fn from_wire(params: &Value) -> Result<Self> {
        let str_field = |key: &str| -> Result<Option<String>> {
            match params.get(key) {
                None | Some(Value::Null) => Ok(None),
                Some(Value::String(s)) if s.trim().is_empty() => Ok(None),
                Some(Value::String(s)) => Ok(Some(s.clone())),
                Some(_) => Err(Error::InvalidParams(format!("{key} must be a string"))),
            }
        };
        let value = |key: &str| params.get(key).filter(|v| !v.is_null()).cloned();
        let from = str_field("fromAgentId")?
            .ok_or_else(|| Error::InvalidParams("fromAgentId is required".into()))?;
        let message = match params.get("message") {
            Some(Value::String(s)) if !s.trim().is_empty() => s.clone(),
            _ => return Err(Error::InvalidParams("message is required".into())),
        };
        let placement = match params.get("placement") {
            None => None,
            Some(v) => Some(
                serde_json::from_value(v.clone())
                    .map_err(|e| Error::InvalidParams(format!("placement: {e}")))?,
            ),
        };
        Ok(Self {
            workspace_id: str_field("workspaceId")?.map(|s| WorkspaceId::from(s.as_str())),
            from_agent_id: AgentId::from(from.as_str()),
            message,
            image_blocks: value("imageBlocks"),
            file_blocks: value("fileBlocks"),
            note_ids: value("noteIds"),
            context_references: value("contextReferences"),
            provider: str_field("provider")?,
            model: str_field("model")?,
            reasoning_effort: str_field("reasoningEffort")?,
            placement,
            idempotency_key: str_field("idempotencyKey")?,
        })
    }
}

/// A step that failed (`failedStep` on the wire).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HandOffStep {
    TransferPrMonitors,
    TransferWatches,
    TransferTask,
    Retire,
}

impl HandOffStep {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::TransferPrMonitors => "transfer_pr_monitors",
            Self::TransferWatches => "transfer_watches",
            Self::TransferTask => "transfer_task",
            Self::Retire => "retire",
        }
    }
}

/// The recorded successor of a keyed hand-off.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Successor {
    #[serde(rename = "agentId")]
    agent_id: String,
    #[serde(rename = "agentName")]
    agent_name: String,
    /// The kickoff's message id, so a retry can tell whether it arrived.
    /// Absent on records written before the kickoff was reserved, which
    /// were only written after the kickoff was sent.
    #[serde(
        rename = "kickoffMessageId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    kickoff_message_id: Option<String>,
}

/// The idempotency records of a keyed hand-off.
struct Keyed<'a> {
    /// The successor reserved by an earlier call with the key.
    recorded: Option<Successor>,
    /// Whether that call's kickoff was marked sent.
    kickoff_sent: bool,
    successor_key: &'a str,
    kickoff_key: &'a str,
}

impl Services {
    /// `agent.handOff`. Agents are refused here and at the RPC seam.
    pub(crate) async fn agent_hand_off_op(&self, params: HandOffParams) -> Result<Value> {
        if matches!(
            intent_core::caller::current_caller(),
            Some(intent_core::caller::Caller::Agent { .. })
        ) {
            return Err(Error::Forbidden("agents cannot hand off an agent".into()));
        }
        if params.message.trim().is_empty() {
            return Err(Error::InvalidParams("message is required".into()));
        }
        let from = params.from_agent_id.clone();
        let source = self
            .store
            .get_agent_session_summary(&from)
            .await
            .map_err(|e| match e {
                Error::NotFound(_) => Error::InvalidParams(format!("unknown agent id: {}", from.0)),
                other => other,
            })?;
        if let Some(ws) = params.workspace_id.as_ref() {
            if &source.workspace_id != ws {
                return Err(Error::NotFound(format!("agent session {from}")));
            }
        }
        let workspace_id = source.workspace_id.clone();
        self.require_agent_member(&from).await?;

        let Some(key) = params.idempotency_key.clone() else {
            return self.hand_off_run(&params, &workspace_id, None).await;
        };
        let caller = intent_core::caller::current_caller()
            .and_then(|c| c.principal_id().map(|p| p.0.clone()))
            .unwrap_or_else(|| "daemon".to_string());
        let scope = format!("{METHOD}\u{1f}{caller}\u{1f}{}\u{1f}{key}", from.0);
        // Same-key callers in this process run one at a time, so the second
        // reads the first's records.
        let slot = self
            .idempotency_inflight
            .enter((workspace_id.0.clone(), scope.clone()));
        let _held = slot.acquire().await;
        let result_key = format!("{scope}\u{1f}result");
        if let Some(done) = self
            .store
            .get_idempotent(&workspace_id.0, &result_key)
            .await?
        {
            return serde_json::from_str(&done)
                .map_err(|e| Error::Internal(format!("decode hand-off result failed: {e}")));
        }
        let successor_key = format!("{scope}\u{1f}successor");
        let kickoff_key = format!("{scope}\u{1f}kickoff");
        let recorded = match self
            .store
            .get_idempotent(&workspace_id.0, &successor_key)
            .await?
        {
            Some(json) => Some(
                serde_json::from_str::<Successor>(&json)
                    .map_err(|e| Error::Internal(format!("decode hand-off record failed: {e}")))?,
            ),
            None => None,
        };
        let kickoff_sent = self
            .store
            .get_idempotent(&workspace_id.0, &kickoff_key)
            .await?
            .is_some();
        let keyed = Keyed {
            recorded,
            kickoff_sent,
            successor_key: &successor_key,
            kickoff_key: &kickoff_key,
        };
        let result = self
            .hand_off_run(&params, &workspace_id, Some(keyed))
            .await?;
        if result.get("failedStep").is_none() {
            self.store
                .put_idempotent(&workspace_id.0, &result_key, METHOD, &result.to_string())
                .await?;
        }
        Ok(result)
    }

    /// Steps 1–3. `keyed` carries the key's records.
    async fn hand_off_run(
        &self,
        params: &HandOffParams,
        workspace_id: &WorkspaceId,
        keyed: Option<Keyed<'_>>,
    ) -> Result<Value> {
        let from = &params.from_agent_id;
        let successor = self.hand_off_step_one(params, workspace_id, keyed).await?;
        let to = AgentId::from(successor.agent_id.as_str());

        let mut failed = None;
        let pr_monitors = match self.hand_off_transfer_pr_monitors(from, &to).await {
            Ok(n) => n,
            Err(e) => {
                tracing::warn!(from = %from, to = %to, error = %e, "hand-off: PR monitor transfer failed");
                failed.get_or_insert(HandOffStep::TransferPrMonitors);
                0
            }
        };
        let (watches, saved) = self
            .hand_off_transfer_watches(workspace_id, from, &to, &successor.agent_name)
            .await;
        if let Err(e) = saved {
            tracing::warn!(from = %from, to = %to, error = %e, "hand-off: watch transfer failed");
            failed.get_or_insert(HandOffStep::TransferWatches);
        }
        let task = match self.hand_off_transfer_task(workspace_id, from, &to).await {
            Ok(task) => task,
            Err(e) => {
                tracing::warn!(from = %from, to = %to, error = %e, "hand-off: task transfer failed");
                failed.get_or_insert(HandOffStep::TransferTask);
                None
            }
        };

        let mut result = json!({
            "agentId": successor.agent_id,
            "agentName": successor.agent_name,
            "retired": false,
            "transferred": { "prMonitors": pr_monitors, "watches": watches },
        });
        if let Some(task) = task {
            result["transferred"]["taskNoteId"] = json!(task);
        }
        if let Some(step) = failed {
            result["retireSkippedReason"] = json!("transfer_failed");
            result["failedStep"] = json!(step.as_str());
            return Ok(result);
        }
        if self.has_running_descendant(from).await? {
            result["retireSkippedReason"] = json!("active_children");
            return Ok(result);
        }
        let retire = match hand_off_failpoint(from, HandOffStep::Retire) {
            Ok(()) => {
                self.agent_retire_op(
                    from.clone(),
                    Some(workspace_id.clone()),
                    Some(format!("handed off to {}", successor.agent_id)),
                )
                .await
            }
            Err(e) => Err(e),
        };
        match retire {
            Ok(_) => result["retired"] = json!(true),
            Err(e) => {
                tracing::warn!(from = %from, error = %e, "hand-off: retirement failed");
                result["failedStep"] = json!(HandOffStep::Retire.as_str());
            }
        }
        Ok(result)
    }

    /// Step 1: the successor, with `message` as its first and only turn.
    /// Resumes a keyed call's reserved successor, sending its kickoff only
    /// when it never arrived; otherwise creates one. A failure changes
    /// nothing: a successor whose kickoff is rejected is deleted, together
    /// with its reservation.
    async fn hand_off_step_one(
        &self,
        params: &HandOffParams,
        workspace_id: &WorkspaceId,
        keyed: Option<Keyed<'_>>,
    ) -> Result<Successor> {
        let from = &params.from_agent_id;
        let Some(keyed) = keyed else {
            let successor = self.hand_off_create(params, workspace_id).await?;
            self.hand_off_send_kickoff(params, workspace_id, &successor, None)
                .await?;
            return Ok(successor);
        };
        if let Some(successor) = keyed.recorded {
            if keyed.kickoff_sent || successor.kickoff_message_id.is_none() {
                return Ok(successor);
            }
            let to = AgentId::from(successor.agent_id.as_str());
            let exists = match self.store.get_agent_session_summary(&to).await {
                Ok(_) => true,
                Err(Error::NotFound(_)) => false,
                Err(e) => return Err(e),
            };
            if exists {
                if !self.hand_off_kickoff_arrived(&successor).await? {
                    self.hand_off_send_kickoff(
                        params,
                        workspace_id,
                        &successor,
                        Some(keyed.successor_key),
                    )
                    .await?;
                }
                self.store
                    .put_idempotent(&workspace_id.0, keyed.kickoff_key, METHOD, "{}")
                    .await?;
                return Ok(successor);
            }
            // The reserved successor is gone (its cleanup was cut short):
            // drop the reservation and start over.
            self.store
                .delete_idempotent(&workspace_id.0, keyed.successor_key)
                .await?;
        }
        let successor = self.hand_off_create(params, workspace_id).await?;
        let record = serde_json::to_string(&successor)
            .map_err(|e| Error::Internal(format!("encode hand-off record: {e}")));
        let reserved = match record {
            Ok(record) => {
                self.store
                    .put_idempotent(&workspace_id.0, keyed.successor_key, METHOD, &record)
                    .await
            }
            Err(e) => Err(e),
        };
        if let Err(e) = reserved {
            self.hand_off_delete_successor(from, workspace_id, &successor, None)
                .await;
            return Err(e);
        }
        // A call that dies here leaves a reserved successor without its
        // kickoff; the retry sends it.
        hand_off_fault(from, HandOffFault::CrashBeforeKickoff)?;
        self.hand_off_send_kickoff(params, workspace_id, &successor, Some(keyed.successor_key))
            .await?;
        // A failed mark is safe: the retry finds the kickoff by its id.
        hand_off_fault(from, HandOffFault::KickoffMarkSave)?;
        self.store
            .put_idempotent(&workspace_id.0, keyed.kickoff_key, METHOD, "{}")
            .await?;
        Ok(successor)
    }

    /// Whether the successor already has its kickoff, in its transcript or
    /// waiting in its queue.
    async fn hand_off_kickoff_arrived(&self, successor: &Successor) -> Result<bool> {
        let Some(message_id) = successor.kickoff_message_id.as_deref() else {
            return Ok(true);
        };
        let to = AgentId::from(successor.agent_id.as_str());
        if self
            .store
            .get_agent_message_by_id(&to, message_id)
            .await?
            .is_some()
        {
            return Ok(true);
        }
        Ok(self.submission_replay(&to, message_id, None)?.is_some())
    }

    /// The source guards and the successor itself (no kickoff yet).
    async fn hand_off_create(
        &self,
        params: &HandOffParams,
        workspace_id: &WorkspaceId,
    ) -> Result<Successor> {
        let from = &params.from_agent_id;
        let source = self.require_agent_session(from).await?;
        if source.parent_agent_id.is_some() {
            return Err(Error::InvalidParams(format!(
                "agent {} is a sub-agent; only a top-level agent can be handed off",
                from.0
            )));
        }
        let lite = self
            .agent_get(from.clone(), Some(workspace_id.clone()))
            .await?;
        // A different provider keeps none of the source's model choices.
        let same_provider = params
            .provider
            .as_ref()
            .is_none_or(|p| Some(p) == source.provider.as_ref());
        let provider = params.provider.clone().or_else(|| source.provider.clone());
        let model = params
            .model
            .clone()
            .or_else(|| same_provider.then(|| source.model.clone()).flatten());
        let reasoning_effort = params.reasoning_effort.clone().or_else(|| {
            (same_provider && params.model.is_none())
                .then(|| source.reasoning_effort.clone())
                .flatten()
        });
        let placement = params.placement.clone().or(lite.placement);
        // The send path's own attachment checks, run before anything is
        // created so a malformed kickoff changes nothing.
        crate::agent_ops::validate_file_blocks(METHOD, params.file_blocks.as_ref())?;
        crate::agent_ops::validate_image_blocks(METHOD, params.image_blocks.as_ref())?;
        self.validate_image_block_refs(METHOD, params.image_blocks.as_ref())
            .await?;
        let extra = intent_core::AgentCreateExtra {
            provider,
            reasoning_effort,
            placement,
            name_explicitly_set: Some(true),
            ..Default::default()
        };
        let created = self
            .agent_create(
                workspace_id.clone(),
                Some(source.name.clone()),
                model,
                source.specialist.clone(),
                None,
                None,
                extra,
            )
            .await?;
        let agent = created.get("agent").unwrap_or(&created);
        let agent_id = agent["id"]
            .as_str()
            .ok_or_else(|| Error::Internal("agent.create returned no agent id".into()))?
            .to_string();
        let agent_name = agent["name"].as_str().unwrap_or(&source.name).to_string();
        Ok(Successor {
            agent_id,
            agent_name,
            kickoff_message_id: Some(crate::agent_ops::new_message_id()),
        })
    }

    /// Send the kickoff under its reserved message id. A rejected send
    /// deletes the successor and its reservation (`successor_key`), so
    /// step 1 changes nothing.
    async fn hand_off_send_kickoff(
        &self,
        params: &HandOffParams,
        workspace_id: &WorkspaceId,
        successor: &Successor,
        successor_key: Option<&str>,
    ) -> Result<()> {
        let from = &params.from_agent_id;
        let sent = match hand_off_fault(from, HandOffFault::KickoffSend) {
            Ok(()) => self
                .agent_send_message(
                    workspace_id.clone(),
                    AgentId::from(successor.agent_id.as_str()),
                    params.message.clone(),
                    successor.kickoff_message_id.clone(),
                    params.image_blocks.clone(),
                    params.file_blocks.clone(),
                    None,
                    params.note_ids.clone(),
                    None,
                    params.context_references.clone(),
                    None,
                    MessageOrigin::User,
                )
                .await
                .map(|_| ()),
            Err(e) => Err(e),
        };
        if let Err(e) = sent {
            self.hand_off_delete_successor(from, workspace_id, successor, successor_key)
                .await;
            return Err(e);
        }
        Ok(())
    }

    /// Delete a successor outright (no retirement, no grace window), then
    /// its reservation. Best-effort: a keyed retry finds a reservation whose
    /// successor is gone and starts over.
    async fn hand_off_delete_successor(
        &self,
        from: &AgentId,
        workspace_id: &WorkspaceId,
        successor: &Successor,
        successor_key: Option<&str>,
    ) {
        let id = AgentId::from(successor.agent_id.as_str());
        if let Err(e) = self.agent_delete_op(id, Some(workspace_id.clone())).await {
            tracing::warn!(
                from = %from,
                successor = %successor.agent_id,
                error = %e,
                "hand-off: deleting the successor of a rejected kickoff failed"
            );
            return;
        }
        if let Some(key) = successor_key {
            if let Err(e) = self.store.delete_idempotent(&workspace_id.0, key).await {
                tracing::warn!(
                    from = %from,
                    error = %e,
                    "hand-off: dropping the reservation of a deleted successor failed"
                );
            }
        }
    }

    /// Step 2a: every active PR monitor, in one statement.
    async fn hand_off_transfer_pr_monitors(&self, from: &AgentId, to: &AgentId) -> Result<usize> {
        hand_off_failpoint(from, HandOffStep::TransferPrMonitors)?;
        let moved = self
            .store
            .transfer_active_pr_monitors(from, to, &intent_core::now_iso())
            .await?;
        for id in &moved {
            self.announce_transferred_pr_monitor(id, from).await;
        }
        Ok(moved.len())
    }

    /// Step 2b: the watches the source holds and the watches on it, persisted
    /// in one transaction, then in memory (with their delegation groups).
    /// Returns how many watches moved, which stays true when a group save
    /// fails after the move; the error then keeps the source unretired, and
    /// a keyed retry saves every group naming the successor again.
    async fn hand_off_transfer_watches(
        &self,
        workspace_id: &WorkspaceId,
        from: &AgentId,
        to: &AgentId,
        to_name: &str,
    ) -> (usize, Result<()>) {
        if let Err(e) = hand_off_failpoint(from, HandOffStep::TransferWatches) {
            return (0, Err(e));
        }
        if let Err(e) = self
            .store
            .transfer_completion_watches(from, to, to_name)
            .await
        {
            return (0, Err(e));
        }
        let (moved, groups) = self.transfer_watches_in_memory(from, to, to_name);
        if moved > 0 {
            self.publish_subscriptions_changed(workspace_id, from).await;
            self.publish_subscriptions_changed(workspace_id, to).await;
        }
        for group in groups {
            let saved = match hand_off_fault(from, HandOffFault::GroupSave) {
                Ok(()) => {
                    let ack = self.enqueue_group_persist_acked(
                        crate::agent_subscriptions::GroupPersistOp::Upsert(group),
                    );
                    Self::await_group_persist(ack).await
                }
                Err(e) => Err(e),
            };
            if let Err(e) = saved {
                return (moved, Err(e));
            }
        }
        (moved, Ok(()))
    }

    /// Step 2c: the task notes listing the source list the successor in its
    /// place. Returns the first such note.
    async fn hand_off_transfer_task(
        &self,
        workspace_id: &WorkspaceId,
        from: &AgentId,
        to: &AgentId,
    ) -> Result<Option<String>> {
        hand_off_failpoint(from, HandOffStep::TransferTask)?;
        let notes = self
            .replace_agent_in_workspace_tasks(workspace_id, from, to)
            .await?;
        for note in &notes {
            crate::publish_event(
                self.event_bus.as_ref(),
                crate::note_change_event(
                    workspace_id,
                    &note.id,
                    &note.title,
                    intent_core::events::NOTE_UPDATED,
                    "update",
                ),
            )
            .await;
        }
        Ok(notes.first().map(|n| n.id.0.clone()))
    }
}

/// Test-only fault injection: the step that fails for a source agent.
#[cfg(test)]
static FAILPOINTS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, HandOffStep>>,
> = std::sync::LazyLock::new(Default::default);

/// Make `step` fail for hand-offs of `from` (test builds only).
#[cfg(test)]
pub(crate) fn fail_hand_off_step(from: &AgentId, step: HandOffStep) {
    FAILPOINTS
        .lock()
        .expect("hand-off failpoints poisoned")
        .insert(from.0.clone(), step);
}

#[cfg(test)]
fn hand_off_failpoint(from: &AgentId, step: HandOffStep) -> Result<()> {
    let failing = FAILPOINTS
        .lock()
        .expect("hand-off failpoints poisoned")
        .get(&from.0)
        .copied();
    if failing == Some(step) {
        return Err(Error::Internal(format!(
            "injected {} failure",
            step.as_str()
        )));
    }
    Ok(())
}

#[cfg(not(test))]
#[expect(
    clippy::unnecessary_wraps,
    reason = "the test build injects failures here"
)]
fn hand_off_failpoint(_from: &AgentId, _step: HandOffStep) -> Result<()> {
    Ok(())
}

/// A one-shot fault inside a step (test builds only): it fires once, so a
/// keyed retry runs clean.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HandOffFault {
    /// The kickoff send fails after the successor was created.
    KickoffSend,
    /// The call dies after reserving the successor, before the kickoff.
    CrashBeforeKickoff,
    /// Saving the kickoff-sent mark fails after the kickoff was sent.
    KickoffMarkSave,
    /// Saving a delegation group fails after the watches moved.
    GroupSave,
}

#[cfg(test)]
static FAULTS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, HandOffFault>>,
> = std::sync::LazyLock::new(Default::default);

/// Make `fault` fire once for the next hand-off of `from` (test builds only).
#[cfg(test)]
pub(crate) fn fail_hand_off_at(from: &AgentId, fault: HandOffFault) {
    FAULTS
        .lock()
        .expect("hand-off faults poisoned")
        .insert(from.0.clone(), fault);
}

#[cfg(test)]
fn hand_off_fault(from: &AgentId, fault: HandOffFault) -> Result<()> {
    let mut faults = FAULTS.lock().expect("hand-off faults poisoned");
    if faults.get(&from.0) == Some(&fault) {
        faults.remove(&from.0);
        return Err(Error::Internal(format!("injected {fault:?} failure")));
    }
    Ok(())
}

#[cfg(not(test))]
#[expect(
    clippy::unnecessary_wraps,
    reason = "the test build injects failures here"
)]
fn hand_off_fault(_from: &AgentId, _fault: HandOffFault) -> Result<()> {
    Ok(())
}
