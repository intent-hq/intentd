//! `agent.compact` (PROTOCOL §5.5 "Resume cost: context usage, compaction
//! and hand-off", intent-hq/intent#10787).
//!
//! A compaction is one **bare** `/compact` prompt turn: no harness envelope,
//! no persisted user row, and none of a completion's side effects (no
//! `agent:idle` / `agent:failed`, so no completion-watch wake or
//! notification, and no assistant row, so no unread mark). It holds the
//! agent's single-flight slot, so other deliveries queue behind it.
//!
//! The chat records it with one transcript-only `context_compaction` notice
//! row, written `running` when the turn starts and rewritten in place with
//! the terminal status. The status comes from the turn: a "Compact
//! conversation" tool call that ends `failed` (claude-code, codex), a prompt
//! error or a cancel fail it; otherwise it completed. The first
//! `usage_update` after the start fills `usedAfter`.
//!
//! `thenMessage` is queued (durably, as an ordinary user submission) the
//! moment the compaction claims the slot, so the worker's end-of-turn drain
//! delivers it exactly once after the compaction ends, on every outcome. Its
//! prompt hints (`noteIds`, `contextReferences`) cannot ride a queue entry,
//! so they wait in memory and are applied when the worker runs that entry.
//!
//! The worker also compacts at a turn boundary, holding its slot
//! ([`plan_turn_boundary`]): when a finished turn left a Claude Code or Codex
//! agent at or above `agents.turnCompact*ThresholdTokens`, and when the agent
//! asked for it (`ws.agent.compact`). Both run the same turn as above before
//! the queue drains. An agent that asked continues its work afterwards.

use std::sync::Arc;

use intent_core::{now_iso, AgentId, Error, MessageOrigin, Result, WorkspaceId};
use serde_json::{json, Value};

use super::{AgentManager, TryBeginOutcome, TurnOptions};
use crate::agent_ops::new_message_id;
use crate::Services;

/// The prompt a compaction sends, alone.
pub(crate) const COMPACT_PROMPT: &str = "/compact";
/// The title of the tool call claude-code and codex report for a compaction
/// (its `toolCallId` is random).
pub(crate) const COMPACTION_TOOL_TITLE: &str = "Compact conversation";
/// `metadata.type` of the notice row.
pub(crate) const NOTICE_TYPE: &str = "context_compaction";

/// Who started a compaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompactionTrigger {
    /// `agent.compact`.
    User,
    /// Idle auto-compaction.
    Auto,
    /// The context crossed the provider's threshold in the turn that just
    /// ended.
    Turn,
    /// `ws.agent.compact`: the agent asked for it.
    Agent,
}

impl CompactionTrigger {
    fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Auto | Self::Turn => "auto",
            Self::Agent => "agent",
        }
    }
}

/// A compaction's status, as the notice row carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompactionStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl CompactionStatus {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    fn notice_text(self) -> &'static str {
        match self {
            Self::Running => "Compacting context\u{2026}",
            Self::Completed => "Context compacted.",
            Self::Failed => "Compaction failed.",
            Self::Cancelled => "Compaction cancelled.",
        }
    }
}

/// How the compaction's prompt turn ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TurnEnd {
    /// The prompt resolved with a normal or abnormal stop reason.
    Ended,
    /// The prompt resolved `cancelled`, or the worker was aborted.
    Cancelled,
    /// The prompt failed, or the provider could not start.
    Failed,
}

/// The worker-side marker of a compaction turn ([`TurnOptions::compaction`]).
#[derive(Debug)]
pub(crate) struct CompactionTurn {
    pub(crate) id: String,
}

/// A pending `ws.agent.compact` request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SelfCompaction {
    /// What the summary should keep; Codex ignores it.
    instructions: Option<String>,
}

impl SelfCompaction {
    /// The prompt: the command, then the instructions on the same line (both
    /// CLIs read the command from the first line).
    fn prompt(&self) -> String {
        match self.instructions.as_deref() {
            Some(instructions) => format!("{COMPACT_PROMPT} {instructions}"),
            None => COMPACT_PROMPT.to_string(),
        }
    }
}

/// The longest `ws.agent.compact` instructions, in characters.
const MAX_INSTRUCTION_CHARS: usize = 4_000;

/// After a compaction that did not bring the context below the threshold,
/// the context must grow by this fraction of the threshold before the next
/// turn-boundary compaction, so a failing or useless one does not repeat
/// after every turn.
const RETRY_GROWTH_DIVISOR: u64 = 4;

/// The turn-boundary rule: `used` is at or above `threshold`, and has grown
/// enough since a `last` compaction that left it there.
pub(crate) fn turn_compact_due(
    used: u64,
    threshold: u64,
    last: Option<&CompactionTracker>,
) -> bool {
    if used < threshold {
        return false;
    }
    let Some(last) = last else {
        return true;
    };
    let left_at = last.used_after.or(last.used_before).unwrap_or(0);
    let succeeded = last.status == CompactionStatus::Completed;
    if succeeded && left_at < threshold {
        return true;
    }
    let base = left_at.max(last.used_before.unwrap_or(0));
    used >= base.saturating_add(threshold / RETRY_GROWTH_DIVISOR)
}

/// What the worker does after a finished turn, before it drains the queue.
pub(super) enum TurnBoundary {
    /// Nothing: drain the queue.
    Drain,
    /// Run this compaction turn. `resume` continues the agent's work after it.
    Compact {
        prompt: String,
        options: Box<TurnOptions>,
        resume: bool,
    },
    /// Continue the agent's work now: it asked for a compaction that cannot
    /// run.
    Resume,
}

/// Prompt hints of a queued `thenMessage`, applied when it is delivered.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ThenHints {
    message_id: String,
    note_ids: Option<Value>,
    context_references: Option<Value>,
}

/// One agent's latest compaction (kept in its context state).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CompactionTracker {
    pub(crate) id: String,
    pub(crate) workspace_id: WorkspaceId,
    pub(crate) notice_id: Option<String>,
    pub(crate) trigger: CompactionTrigger,
    pub(crate) status: CompactionStatus,
    pub(crate) used_before: Option<u64>,
    /// `updatedAt` of the usage report current at the start; a report with
    /// another stamp arrived after it.
    usage_at_start: Option<String>,
    pub(crate) used_after: Option<u64>,
    tool_call_ids: Vec<String>,
    tool_failed: bool,
    /// `agent.stop` asked to cancel the compaction: however the turn then
    /// ends, it settles as cancelled.
    cancel_requested: bool,
    then_hints: Option<ThenHints>,
}

impl CompactionTracker {
    fn new(
        workspace_id: WorkspaceId,
        trigger: CompactionTrigger,
        usage: Option<&intent_core::ContextUsage>,
    ) -> Self {
        Self {
            id: format!("compaction-{}", uuid::Uuid::now_v7()),
            workspace_id,
            notice_id: None,
            trigger,
            status: CompactionStatus::Running,
            used_before: usage.map(|u| u.used),
            usage_at_start: usage.map(|u| u.updated_at.clone()),
            used_after: None,
            tool_call_ids: Vec::new(),
            tool_failed: false,
            cancel_requested: false,
            then_hints: None,
        }
    }

    /// Fold one `session/update` `update` object of the compaction turn: a
    /// tool call titled [`COMPACTION_TOOL_TITLE`] is tracked by id, and a
    /// tracked call that reports `failed` fails the compaction.
    pub(crate) fn observe(&mut self, update: &Value) {
        if !matches!(
            update["sessionUpdate"].as_str(),
            Some("tool_call" | "tool_call_update")
        ) {
            return;
        }
        let Some(id) = update["toolCallId"].as_str() else {
            return;
        };
        let titled = update["title"]
            .as_str()
            .is_some_and(|title| title.trim() == COMPACTION_TOOL_TITLE);
        if titled && !self.tool_call_ids.iter().any(|known| known == id) {
            self.tool_call_ids.push(id.to_string());
        }
        if update["status"] == "failed" && self.tool_call_ids.iter().any(|known| known == id) {
            self.tool_failed = true;
        }
    }

    /// The terminal status for how the turn ended.
    pub(crate) fn settle(&mut self, end: TurnEnd) -> CompactionStatus {
        self.status = match end {
            _ if self.cancel_requested => CompactionStatus::Cancelled,
            TurnEnd::Cancelled => CompactionStatus::Cancelled,
            TurnEnd::Failed => CompactionStatus::Failed,
            TurnEnd::Ended if self.tool_failed => CompactionStatus::Failed,
            TurnEnd::Ended => CompactionStatus::Completed,
        };
        self.status
    }

    pub(crate) fn notice_content(&self) -> Value {
        json!([{ "type": "text", "text": self.status.notice_text() }])
    }

    pub(crate) fn notice_metadata(&self) -> Value {
        let mut metadata = json!({
            "type": NOTICE_TYPE,
            "compactionId": self.id,
            "trigger": self.trigger.as_str(),
            "status": self.status.as_str(),
        });
        if let Some(used) = self.used_before {
            metadata["usedBefore"] = json!(used);
        }
        if let Some(used) = self.used_after {
            metadata["usedAfter"] = json!(used);
        }
        metadata
    }
}

/// `agent.compact`'s `thenMessage`, already validated and attributed.
#[derive(Debug, Default)]
pub(crate) struct ThenMessage {
    pub(crate) content: String,
    pub(crate) message_id: Option<String>,
    pub(crate) image_blocks: Option<Value>,
    pub(crate) file_blocks: Option<Value>,
    pub(crate) message_metadata: Option<Value>,
    pub(crate) note_ids: Option<Value>,
    pub(crate) context_references: Option<Value>,
}

impl ThenMessage {
    /// Parse the wire object (`content` required).
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` when it is not an object or `content` is not a
    /// string.
    pub(crate) fn from_wire(value: &Value) -> Result<Self> {
        let Some(object) = value.as_object() else {
            return Err(Error::InvalidParams(
                "thenMessage must be an object".to_string(),
            ));
        };
        let Some(content) = object.get("content").and_then(Value::as_str) else {
            return Err(Error::InvalidParams(
                "thenMessage.content is required (a string)".to_string(),
            ));
        };
        let present = |key: &str| object.get(key).filter(|v| !v.is_null()).cloned();
        let message_id = match object.get("messageId") {
            None | Some(Value::Null) => None,
            Some(Value::String(id)) => Some(id.clone()),
            Some(_) => {
                return Err(Error::InvalidParams(
                    "thenMessage.messageId must be a string".to_string(),
                ))
            }
        };
        Ok(Self {
            content: content.to_string(),
            message_id,
            image_blocks: present("imageBlocks"),
            file_blocks: present("fileBlocks"),
            message_metadata: present("messageMetadata"),
            note_ids: present("noteIds"),
            context_references: present("contextReferences"),
        })
    }
}

/// Fails the compaction as cancelled when the worker is aborted (interrupt,
/// stop, retire) before it settles it.
pub(super) struct CompactionGuard {
    services: Services,
    agent_id: AgentId,
    armed: bool,
}

impl CompactionGuard {
    pub(super) fn new(services: &Services, agent_id: &AgentId) -> Self {
        Self {
            services: services.clone(),
            agent_id: agent_id.clone(),
            armed: true,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CompactionGuard {
    fn drop(&mut self) {
        if !self.armed || tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let services = self.services.clone();
        let agent_id = self.agent_id.clone();
        drop(intent_core::spawn_daemon(async move {
            services
                .finish_compaction(&agent_id, TurnEnd::Cancelled)
                .await;
        }));
    }
}

impl Services {
    fn with_compaction<R>(
        &self,
        agent_id: &AgentId,
        f: impl FnOnce(&mut Option<CompactionTracker>) -> R,
    ) -> Option<R> {
        let mut states = self.context_usages.lock().ok()?;
        let state = states.entry(agent_id.clone()).or_default();
        Some(f(&mut state.compaction))
    }

    /// Whether a compaction turn is running for the agent.
    pub(crate) fn compaction_running(&self, agent_id: &AgentId) -> bool {
        self.context_usages.lock().ok().is_some_and(|states| {
            states
                .get(agent_id)
                .and_then(|s| s.compaction.as_ref())
                .is_some_and(|c| c.status == CompactionStatus::Running)
        })
    }

    /// Fold a `session/update` into the running compaction, if any.
    pub(crate) fn observe_compaction_update(&self, agent_id: &AgentId, update: &Value) {
        if let Ok(mut states) = self.context_usages.lock() {
            if let Some(tracker) = states
                .get_mut(agent_id)
                .and_then(|s| s.compaction.as_mut())
                .filter(|c| c.status == CompactionStatus::Running)
            {
                tracker.observe(update);
            }
        }
    }

    /// `ws.agent.compact(instructions?)`: compact the calling agent when its
    /// current turn ends, then continue its work.
    pub(crate) async fn agent_compact_self_op(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        instructions: Option<String>,
    ) -> Result<Value> {
        let session = self.store.get_agent_session_summary(&agent_id).await?;
        if session.workspace_id != workspace_id {
            return Err(Error::NotFound(format!("agent session {agent_id}")));
        }
        self.refuse_in_node_mode("compacting a local agent")?;
        if !self.compactable_for(&agent_id) {
            return Err(no_compact_command());
        }
        // One line: a CLI reads the command from the prompt's first line.
        let instructions = instructions
            .map(|text| text.split_whitespace().collect::<Vec<_>>().join(" "))
            .filter(|text| !text.is_empty());
        if instructions
            .as_ref()
            .is_some_and(|text| text.chars().count() > MAX_INSTRUCTION_CHARS)
        {
            return Err(Error::InvalidParams(format!(
                "instructions must be at most {MAX_INSTRUCTION_CHARS} characters"
            )));
        }
        if let Ok(mut states) = self.context_usages.lock() {
            states.entry(agent_id.clone()).or_default().self_compaction =
                Some(SelfCompaction { instructions });
        }
        let mut result = json!({ "ok": true, "runs": "after this turn" });
        if let Some(context) = self.context_size_for(&agent_id) {
            result["context"] = context;
        }
        Ok(result)
    }

    /// The agent's context size as `{ used, size, pct }` (`pct` is `used` in
    /// percent of `size`, one decimal), or `None` before its first usage report.
    pub(crate) fn context_size_for(&self, agent_id: &AgentId) -> Option<Value> {
        let usage = self.context_usage_for(agent_id)?;
        let mut context = json!({ "used": usage.used, "size": usage.size });
        if usage.size > 0 {
            let tenths = u128::from(usage.used) * 1_000 / u128::from(usage.size);
            context["pct"] = json!(f64::from(u32::try_from(tenths).unwrap_or(u32::MAX)) / 10.0);
        }
        Some(context)
    }

    pub(crate) fn self_compaction_requested(&self, agent_id: &AgentId) -> bool {
        self.context_usages.lock().is_ok_and(|states| {
            states
                .get(agent_id)
                .is_some_and(|state| state.self_compaction.is_some())
        })
    }

    /// Take the pending `ws.agent.compact` request, if any. Worker-abort
    /// paths also call this to drop the aborted turn's request.
    pub(crate) fn take_self_compaction(&self, agent_id: &AgentId) -> Option<SelfCompaction> {
        self.context_usages
            .lock()
            .ok()?
            .get_mut(agent_id)?
            .self_compaction
            .take()
    }

    /// Whether the turn that just ended left the agent due for a
    /// turn-boundary compaction. A delegated agent that nothing will wake is
    /// done: compacting it would be a wasted turn.
    async fn turn_compaction_due(&self, agent_id: &AgentId) -> bool {
        let Some(usage) = self.context_usage_for(agent_id) else {
            return false;
        };
        let Ok(session) = self.store.get_agent_session_summary(agent_id).await else {
            return false;
        };
        let Some(threshold) = crate::settings::turn_compact_threshold(
            &self.effective_settings(),
            session.provider.as_deref().unwrap_or_default(),
            session.model.as_deref(),
        ) else {
            return false;
        };
        let last = self
            .with_compaction(agent_id, |slot| slot.clone())
            .flatten();
        if !turn_compact_due(usage.used, threshold, last.as_ref())
            || !self.compactable_for(agent_id)
            || session.retired_at.is_some()
        {
            return false;
        }
        // A compaction while the user is being asked something would sit
        // between the question and its answer; the next boundary retries.
        if !matches!(self.try_pending_question_count(agent_id).await, Ok(0)) {
            return false;
        }
        if session.parent_agent_id.is_some() && !self.has_ready_to_send(agent_id) {
            use crate::waiting_reasons::{WaitPolicy, WaitingProbe};
            return self
                .agent_waiting_reasons(
                    WaitingProbe::session(&session),
                    WaitPolicy::BackgroundJobReminder,
                )
                .await
                .is_waiting();
        }
        true
    }

    /// Whether the agent's latest compaction was cancelled (`agent.stop`).
    pub(crate) fn compaction_was_cancelled(&self, agent_id: &AgentId) -> bool {
        self.with_compaction(agent_id, |slot| {
            slot.as_ref()
                .is_some_and(|c| c.status == CompactionStatus::Cancelled)
        })
        .unwrap_or(false)
    }

    /// Start tracking a compaction and persist its `running` notice row.
    async fn begin_compaction(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        trigger: CompactionTrigger,
    ) -> Result<CompactionTracker> {
        let usage = self.context_usage_for(agent_id);
        let mut tracker = CompactionTracker::new(workspace_id.clone(), trigger, usage.as_ref());
        let message = self
            .store
            .append_agent_message_with_metadata(
                agent_id,
                "system",
                &tracker.notice_content(),
                Some(&tracker.notice_metadata()),
                &now_iso(),
            )
            .await?;
        tracker.notice_id = Some(message.id.clone());
        let stored = tracker.clone();
        self.with_compaction(agent_id, |slot| *slot = Some(stored));
        self.invalidate_agent_list_cache(workspace_id);
        self.publish_agent_message_events(workspace_id, agent_id, &message, None)
            .await;
        Ok(tracker)
    }

    /// Settle the running compaction and rewrite its notice row. A no-op
    /// when none is running (already settled, or never started).
    pub(crate) async fn finish_compaction(&self, agent_id: &AgentId, end: TurnEnd) {
        let usage = self.context_usage_for(agent_id);
        let settled = self
            .with_compaction(agent_id, |slot| {
                let tracker = slot
                    .as_mut()
                    .filter(|c| c.status == CompactionStatus::Running)?;
                tracker.settle(end);
                if let Some(usage) = usage.as_ref() {
                    if tracker.usage_at_start.as_deref() != Some(usage.updated_at.as_str()) {
                        tracker.used_after = Some(usage.used);
                    }
                }
                Some(tracker.clone())
            })
            .flatten();
        if let Some(tracker) = settled {
            self.write_compaction_notice(agent_id, &tracker).await;
        }
    }

    /// Mark the running compaction cancel-requested. Returns `false` when no
    /// compaction is running, or when a cancel was already requested (a
    /// second stop takes the full interrupt path).
    pub(crate) fn request_compaction_cancel(&self, agent_id: &AgentId) -> bool {
        self.with_compaction(agent_id, |slot| {
            let tracker = slot
                .as_mut()
                .filter(|c| c.status == CompactionStatus::Running && !c.cancel_requested)?;
            tracker.cancel_requested = true;
            Some(())
        })
        .flatten()
        .is_some()
    }

    /// A `usage_update` arrived: the first one after a settled compaction
    /// fills its `usedAfter` (antigravity reports it after the prompt ends).
    pub(crate) async fn note_compaction_usage(&self, agent_id: &AgentId, used: u64) {
        let updated = self
            .with_compaction(agent_id, |slot| {
                let tracker = slot
                    .as_mut()
                    .filter(|c| c.status != CompactionStatus::Running && c.used_after.is_none())?;
                tracker.used_after = Some(used);
                Some(tracker.clone())
            })
            .flatten();
        if let Some(tracker) = updated {
            self.write_compaction_notice(agent_id, &tracker).await;
        }
    }

    async fn write_compaction_notice(&self, agent_id: &AgentId, tracker: &CompactionTracker) {
        let Some(notice_id) = tracker.notice_id.as_deref() else {
            return;
        };
        let written = self
            .store
            .update_agent_system_notice(
                agent_id,
                notice_id,
                &tracker.notice_content(),
                &tracker.notice_metadata(),
            )
            .await;
        match written {
            Ok(true) => {}
            Ok(false) => return,
            Err(e) => {
                tracing::warn!(agent = %agent_id, error = %e, "compaction notice update failed");
                return;
            }
        }
        self.invalidate_agent_list_cache(&tracker.workspace_id);
        if let Ok(Some(message)) = self
            .store
            .get_agent_message_by_id(agent_id, notice_id)
            .await
        {
            self.publish_agent_message_events(&tracker.workspace_id, agent_id, &message, None)
                .await;
        }
    }

    /// Apply a queued `thenMessage`'s prompt hints to the turn that
    /// delivers it (a single entry or a combined flush that contains it).
    pub(crate) fn apply_then_hints(&self, agent_id: &AgentId, options: &mut TurnOptions) {
        let delivered: Vec<String> = options
            .queued_submission_ids
            .iter()
            .cloned()
            .chain(
                options
                    .flushed_entries
                    .iter()
                    .flatten()
                    .flat_map(crate::agent_ops::QueuedMessage::submission_ids),
            )
            .collect();
        if delivered.is_empty() {
            return;
        }
        let hints = self
            .with_compaction(agent_id, |slot| {
                let tracker = slot.as_mut()?;
                let id = &tracker.then_hints.as_ref()?.message_id;
                if delivered.iter().any(|d| d == id) {
                    tracker.then_hints.take()
                } else {
                    None
                }
            })
            .flatten();
        if let Some(hints) = hints {
            options.note_ids = merge_arrays(options.note_ids.take(), hints.note_ids);
            options.context_references =
                merge_arrays(options.context_references.take(), hints.context_references);
        }
    }

    /// Push the agent's context state (`contextUsage` with its cache expiry,
    /// `compactable`) on `agent:updated`, so clients refresh without polling,
    /// subject to the in-turn rate (§6.5).
    pub(crate) async fn publish_context_state(&self, agent_id: &AgentId) {
        if self.context_emit_due(agent_id) {
            self.emit_context_state(agent_id).await;
        }
    }

    /// `agent:updated { agentId, contextUsage, compactable }`, unthrottled.
    pub(crate) async fn emit_context_state(&self, agent_id: &AgentId) {
        let Ok(session) = self.store.get_agent_session_summary(agent_id).await else {
            return;
        };
        let usage = self.context_usage_for(agent_id).map(|usage| {
            crate::agent_session::with_cache_expiry(
                usage,
                session.provider.as_deref(),
                session.model.as_deref(),
            )
        });
        self.publish_agent_mutation_event(
            &session.workspace_id,
            agent_id,
            intent_core::events::AGENT_UPDATED,
            json!({
                "agentId": agent_id.0,
                "contextUsage": usage,
                "compactable": self.compactable_for(agent_id),
            }),
        )
        .await;
    }

    /// `agent.compact` (callers: the same as `agent.sendMessage`; agents
    /// are refused at the RPC seam and here).
    pub(crate) async fn agent_compact_op(
        &self,
        workspace_id: Option<WorkspaceId>,
        agent_id: AgentId,
        then: Option<ThenMessage>,
    ) -> Result<Value> {
        if matches!(
            intent_core::caller::current_caller(),
            Some(intent_core::caller::Caller::Agent { .. })
        ) {
            return Err(Error::Forbidden(
                "agents cannot compact an agent".to_string(),
            ));
        }
        let session = self.require_agent_session(&agent_id).await?;
        // Membership is checked whether or not the caller names the
        // workspace, as `agent.stop` / `agent.handOff` do: omitting
        // `workspaceId` must not skip it.
        if let Some(workspace_id) = workspace_id.as_ref() {
            self.require_agent_member_in(&agent_id, workspace_id)
                .await?;
        } else {
            self.require_agent_member(&agent_id).await?;
        }
        let workspace_id = session.workspace_id.clone();
        let then = match then {
            Some(then) => Some(self.admit_then_message(&workspace_id, then).await?),
            None => None,
        };
        let Some(manager) = self.agent_manager() else {
            return Err(Error::Internal(
                "agent.compact needs the agent runtime".to_string(),
            ));
        };
        manager
            .compact(agent_id, workspace_id, then, CompactionTrigger::User)
            .await
    }

    /// The `agent.sendMessage` front-door checks and attribution for a
    /// `thenMessage`, run before the compaction starts.
    async fn admit_then_message(
        &self,
        workspace_id: &WorkspaceId,
        mut then: ThenMessage,
    ) -> Result<ThenMessage> {
        then.message_metadata = self
            .attribute_turn_sender(
                &crate::principal_ops::TurnSender::for_origin(true),
                crate::principal_ops::TurnTarget::Workspace(workspace_id),
                crate::principal_ops::TurnText::Caller(&mut then.content),
                then.message_metadata.take(),
            )
            .await?;
        crate::agent_ops::validate_submission_id(then.message_id.as_deref())?;
        if let Some(id) = then.message_id.as_deref() {
            if id.len() > crate::agent_ops::MAX_MESSAGE_ID_LEN {
                return Err(Error::InvalidParams(format!(
                    "messageId exceeds maximum length of {} bytes",
                    crate::agent_ops::MAX_MESSAGE_ID_LEN
                )));
            }
        }
        crate::agent_ops::validate_file_blocks("agent.compact", then.file_blocks.as_ref())?;
        crate::agent_ops::validate_image_blocks("agent.compact", then.image_blocks.as_ref())?;
        self.validate_image_block_refs("agent.compact", then.image_blocks.as_ref())
            .await?;
        Ok(then)
    }
}

/// Settle a finished compaction turn. A failed prompt tears the child down
/// (like a terminal turn failure) so the next delivery spawns fresh, but
/// nothing is requeued and the agent is not parked in Error.
pub(super) async fn finish_compaction_turn(
    mgr: &AgentManager,
    agent_id: &AgentId,
    result: &Result<super::StopReason>,
) {
    let end = match result {
        Ok(super::StopReason::Cancelled) => TurnEnd::Cancelled,
        Ok(_) => TurnEnd::Ended,
        Err(e) if super::is_benign_turn_error(e) => TurnEnd::Cancelled,
        Err(e) => {
            tracing::warn!(agent = %agent_id, error = %e, "compaction turn failed");
            mgr.kill_child_only(agent_id).await;
            TurnEnd::Failed
        }
    };
    mgr.services.take_truncation_redrive(agent_id);
    mgr.services.take_background_job_reminder(agent_id);
    mgr.services.finish_compaction(agent_id, end).await;
}

/// Decide what follows a turn that ended normally, before the worker drains
/// the queue, and start the compaction it returns: its `running` notice is
/// written, and the caller runs the turn on the slot it already holds.
pub(super) async fn plan_turn_boundary(
    mgr: &AgentManager,
    agent_id: &AgentId,
    workspace_id: &WorkspaceId,
) -> TurnBoundary {
    let services = &mgr.services;
    let request = services.take_self_compaction(agent_id);
    // A question the turn asked waits for its answer, not for a continuation.
    let resume = request.is_some() && !services.questions_pending(agent_id).await;
    let blocked = if resume {
        TurnBoundary::Resume
    } else {
        TurnBoundary::Drain
    };
    let (prompt, trigger) = match &request {
        Some(request) => (request.prompt(), CompactionTrigger::Agent),
        None if services.turn_compaction_due(agent_id).await => {
            (COMPACT_PROMPT.to_string(), CompactionTrigger::Turn)
        }
        None => return TurnBoundary::Drain,
    };
    if services
        .refuse_in_node_mode("compacting a local agent")
        .is_err()
        || !services.compactable_for(agent_id)
        || services
            .parked_for_auto_compact(workspace_id, agent_id)
            .await
    {
        return blocked;
    }
    match services
        .begin_compaction(workspace_id, agent_id, trigger)
        .await
    {
        Ok(tracker) => {
            tracing::info!(
                agent = %agent_id,
                trigger = ?trigger,
                used = ?tracker.used_before,
                "compacting an agent between turns"
            );
            TurnBoundary::Compact {
                prompt,
                options: Box::new(compaction_options(&tracker)),
                resume,
            }
        }
        Err(e) => {
            tracing::warn!(agent = %agent_id, error = %e, "between-turn compaction failed to start");
            blocked
        }
    }
}

/// The worker options of a compaction turn. Not a new turn of work: keep a
/// delegated agent's completion report, and start no timed return to the
/// home provider.
fn compaction_options(tracker: &CompactionTracker) -> TurnOptions {
    TurnOptions {
        compaction: Some(Arc::new(CompactionTurn {
            id: tracker.id.clone(),
        })),
        suppress_report_clear: true,
        replay: true,
        ..TurnOptions::default()
    }
}

/// Concatenate two optional JSON arrays (a non-array value is kept whole).
fn merge_arrays(a: Option<Value>, b: Option<Value>) -> Option<Value> {
    match (a, b) {
        (Some(Value::Array(mut a)), Some(Value::Array(b))) => {
            a.extend(b);
            Some(Value::Array(a))
        }
        (a, None) => a,
        (None, b) => b,
        (a, Some(_)) => a,
    }
}

/// `-32602 { code: "no_compact_command" }`: the agent advertised no compact
/// command (`compactable` absent).
fn no_compact_command() -> Error {
    Error::AgentCompact {
        code: "no_compact_command",
        message: "agent has no compact command".to_string(),
    }
}

/// `-32602 { code: "agent_busy" }`: a turn is in flight or the queue is
/// draining; the client sends its draft as an ordinary message instead.
fn agent_busy() -> Error {
    Error::AgentCompact {
        code: "agent_busy",
        message: "agent is busy".to_string(),
    }
}

impl AgentManager {
    /// `agent.stop` during a compaction: mark it cancel-requested and send
    /// the provider `session/cancel` only. The `/compact` turn then ends,
    /// settles its notice as cancelled, and the worker's ordinary drain
    /// delivers the queued `thenMessage` right after; no interrupted row,
    /// synthetic idle or stop redelivery is written. A cancel the runtime
    /// cannot take kills the child (the turn then fails, still settling as
    /// cancelled). Returns `false` when no compaction is running or a cancel
    /// was already requested: the caller then takes the full interrupt path.
    pub(crate) async fn cancel_compaction(&self, agent_id: &AgentId) -> bool {
        if !self.services.request_compaction_cancel(agent_id) {
            return false;
        }
        match self.live_cancel(agent_id) {
            super::LiveCancel::Session {
                runtime,
                repository_origin,
                session_id,
                ..
            } => {
                self.services.agent_steer().revoke_cancel_fence(agent_id);
                let sent = tokio::time::timeout(
                    super::SESSION_CANCEL_WRITE_TIMEOUT,
                    runtime.cancel(&session_id),
                )
                .await;
                if !matches!(sent, Ok(Ok(()))) {
                    tracing::info!(agent = %agent_id, "compaction cancel undeliverable: stopping the child");
                    self.kill_original_child(agent_id, &repository_origin).await;
                }
            }
            // Still starting: no session to cancel. Killing the child fails
            // the start, which settles the compaction as cancelled.
            super::LiveCancel::NoRuntime | super::LiveCancel::NoSession => {
                self.kill_child_only(agent_id).await;
            }
        }
        true
    }

    /// Start a compaction: claim the slot, write the `running` notice, queue
    /// `then`, and spawn the bare `/compact` turn. Returns
    /// `{ success: true, compactionId }` once the turn is spawned.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` when the agent advertised no compact command
    /// or a turn is in flight; store errors from the notice or the enqueue.
    pub(crate) async fn compact(
        self: &Arc<Self>,
        agent_id: AgentId,
        workspace_id: WorkspaceId,
        then: Option<ThenMessage>,
        trigger: CompactionTrigger,
    ) -> Result<Value> {
        self.services
            .refuse_in_node_mode("compacting a local agent")?;
        if !self.services.compactable_for(&agent_id) {
            return Err(no_compact_command());
        }
        if self.is_busy(&agent_id) || self.services.compaction_running(&agent_id) {
            return Err(agent_busy());
        }
        let mutation = self.services.workspace_mutations.enter(&workspace_id)?;
        let this = Arc::clone(self);
        // Detached like `send_message_claimed`: the claim, the notice, the
        // enqueue and the spawn finish together even if the caller drops.
        crate::workspace_mutations::run_detached(
            &self.services.turn_start_tasks,
            Some(mutation),
            Box::pin(async move {
                this.compact_claimed(agent_id, workspace_id, then, trigger)
                    .await
            }),
        )
        .await
    }

    async fn compact_claimed(
        self: Arc<Self>,
        agent_id: AgentId,
        workspace_id: WorkspaceId,
        then: Option<ThenMessage>,
        trigger: CompactionTrigger,
    ) -> Result<Value> {
        let claim = match trigger {
            // A user's `agent.compact` starts a turn like `agent.sendMessage`
            // does, un-archiving the workspace (#1216).
            CompactionTrigger::User => self.try_begin_turn(&agent_id, &workspace_id).await,
            // Auto-compaction must never un-archive or revive a workspace:
            // claim without the auto-unarchive, then re-check the workspace
            // while holding the slot, as the worker's raced re-claim does
            // (monorepo#2513). The sweep checked it already; this closes the
            // window between that read and the claim.
            CompactionTrigger::Auto | CompactionTrigger::Turn | CompactionTrigger::Agent => {
                match self
                    .try_begin_outcome(&agent_id, &workspace_id, false)
                    .await
                {
                    TryBeginOutcome::Started(claim) => {
                        if self
                            .services
                            .parked_for_auto_compact(&workspace_id, &agent_id)
                            .await
                        {
                            claim.release(true).await;
                            return Err(Error::AgentCompact {
                                code: "workspace_parked",
                                message: "the workspace is archived or being deleted".to_string(),
                            });
                        }
                        Some(claim)
                    }
                    TryBeginOutcome::Busy
                    | TryBeginOutcome::ReapClaimed
                    | TryBeginOutcome::ReviveFailed => None,
                }
            }
        };
        let Some(claim) = claim else {
            return Err(agent_busy());
        };
        let tracker = match self
            .services
            .begin_compaction(&workspace_id, &agent_id, trigger)
            .await
        {
            Ok(tracker) => tracker,
            Err(e) => {
                claim.release(true).await;
                return Err(e);
            }
        };
        let mut result = json!({ "success": true, "compactionId": tracker.id });
        if let Some(then) = then {
            let message_id = then.message_id.unwrap_or_else(new_message_id);
            let queued = self.services.enqueue_submission(
                &agent_id,
                Some(message_id.clone()),
                then.content,
                then.image_blocks,
                then.file_blocks,
                then.message_metadata,
                None,
                false,
                MessageOrigin::User,
            );
            match queued {
                Ok((queued, _)) => {
                    if then.note_ids.is_some() || then.context_references.is_some() {
                        let hints = ThenHints {
                            message_id: queued.id.clone(),
                            note_ids: then.note_ids,
                            context_references: then.context_references,
                        };
                        self.services.with_compaction(&agent_id, |slot| {
                            if let Some(tracker) = slot.as_mut() {
                                tracker.then_hints = Some(hints);
                            }
                        });
                    }
                    result["thenMessageId"] = json!(queued.id);
                    self.services.persist_queue_snapshot(&agent_id).await;
                    self.services.publish_queue_updated(&agent_id).await;
                }
                Err(e) => {
                    self.services
                        .finish_compaction(&agent_id, TurnEnd::Failed)
                        .await;
                    claim.release(true).await;
                    return Err(e);
                }
            }
        }
        let options = compaction_options(&tracker);
        self.spawn_worker(
            agent_id,
            workspace_id,
            COMPACT_PROMPT.to_string(),
            options,
            true,
            claim,
        );
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_session::{AgentContextState, CONTEXT_EMIT_INTERVAL};
    use std::time::{Duration, Instant};

    #[test]
    fn context_emits_are_immediate_outside_a_turn() {
        let mut state = AgentContextState::default();
        let now = Instant::now();
        assert!(state.take_emit(now));
        assert!(
            state.take_emit(now + Duration::from_millis(1)),
            "no rate outside a turn"
        );
        assert!(!state.emit_pending);
    }

    #[test]
    fn in_turn_context_emits_are_rate_limited_and_flushed_at_turn_end() {
        let mut state = AgentContextState::default();
        let start = Instant::now();
        state.turn_open = true;
        assert!(state.take_emit(start), "the first change in a turn emits");
        assert!(
            !state.take_emit(start + Duration::from_secs(1)),
            "held back"
        );
        assert!(
            !state.take_emit(start + Duration::from_secs(9)),
            "still held back"
        );
        assert!(state.emit_pending);
        assert!(
            state.take_emit(start + CONTEXT_EMIT_INTERVAL),
            "one per interval"
        );
        assert!(!state.emit_pending, "the emit carried the latest value");
        assert!(!state.take_emit(start + CONTEXT_EMIT_INTERVAL + Duration::from_secs(1)));
        assert!(
            state.end_turn(start + CONTEXT_EMIT_INTERVAL + Duration::from_secs(2)),
            "the value at turn end is emitted"
        );
        assert!(!state.turn_open);
        assert!(
            !state.end_turn(start + Duration::from_secs(30)),
            "nothing left to flush"
        );
    }

    #[test]
    fn a_turn_with_no_held_back_change_emits_nothing_at_its_end() {
        let mut state = AgentContextState::default();
        let start = Instant::now();
        state.turn_open = true;
        assert!(state.take_emit(start));
        assert!(!state.end_turn(start + Duration::from_secs(1)));
    }

    #[test]
    fn a_requested_cancel_settles_as_cancelled_however_the_turn_ends() {
        for end in [TurnEnd::Ended, TurnEnd::Failed, TurnEnd::Cancelled] {
            let mut t = tracker();
            t.cancel_requested = true;
            assert_eq!(t.settle(end), CompactionStatus::Cancelled, "{end:?}");
            assert_eq!(t.status.notice_text(), "Compaction cancelled.");
        }
    }

    #[test]
    fn refusals_carry_their_data_codes() {
        assert!(matches!(
            no_compact_command(),
            Error::AgentCompact {
                code: "no_compact_command",
                ..
            }
        ));
        assert!(matches!(
            agent_busy(),
            Error::AgentCompact {
                code: "agent_busy",
                ..
            }
        ));
    }

    fn tracker() -> CompactionTracker {
        let usage = intent_core::ContextUsage {
            used: 352_000,
            size: 1_000_000,
            updated_at: "2026-12-06T00:00:00Z".to_string(),
            cache_expires_at: None,
            cache_lifetime_ms: None,
        };
        CompactionTracker::new(WorkspaceId::new(), CompactionTrigger::User, Some(&usage))
    }

    #[test]
    fn a_titled_tool_call_that_fails_fails_the_compaction() {
        let mut t = tracker();
        t.observe(&json!({"sessionUpdate":"tool_call","toolCallId":"9f1c","title":"Compact conversation","status":"in_progress"}));
        t.observe(
            &json!({"sessionUpdate":"tool_call_update","toolCallId":"9f1c","status":"failed"}),
        );
        assert_eq!(t.settle(TurnEnd::Ended), CompactionStatus::Failed);
    }

    #[test]
    fn a_completed_titled_tool_call_completes_it() {
        let mut t = tracker();
        t.observe(&json!({"sessionUpdate":"tool_call","toolCallId":"9f1c","title":"Compact conversation","status":"in_progress"}));
        t.observe(
            &json!({"sessionUpdate":"tool_call_update","toolCallId":"9f1c","status":"completed"}),
        );
        assert_eq!(t.settle(TurnEnd::Ended), CompactionStatus::Completed);
    }

    #[test]
    fn other_failed_tool_calls_do_not_count() {
        let mut t = tracker();
        t.observe(&json!({"sessionUpdate":"tool_call","toolCallId":"a","title":"Bash","status":"in_progress"}));
        t.observe(&json!({"sessionUpdate":"tool_call_update","toolCallId":"a","status":"failed"}));
        t.observe(
            &json!({"sessionUpdate":"agent_message_chunk","toolCallId":"a","status":"failed"}),
        );
        assert_eq!(t.settle(TurnEnd::Ended), CompactionStatus::Completed);
    }

    #[test]
    fn turn_end_maps_to_status_without_a_tool_call() {
        for (end, status) in [
            (TurnEnd::Ended, CompactionStatus::Completed),
            (TurnEnd::Failed, CompactionStatus::Failed),
            (TurnEnd::Cancelled, CompactionStatus::Cancelled),
        ] {
            assert_eq!(tracker().settle(end), status);
        }
    }

    #[test]
    fn notice_metadata_follows_the_contract() {
        let mut t = tracker();
        assert_eq!(t.notice_content()[0]["text"], "Compacting context\u{2026}");
        let running = t.notice_metadata();
        assert_eq!(running["type"], "context_compaction");
        assert_eq!(running["trigger"], "user");
        assert_eq!(running["status"], "running");
        assert_eq!(running["usedBefore"], 352_000);
        assert!(running.get("usedAfter").is_none());
        t.settle(TurnEnd::Ended);
        t.used_after = Some(8_122);
        let done = t.notice_metadata();
        assert_eq!(done["status"], "completed");
        assert_eq!(done["usedAfter"], 8_122);
        assert_eq!(done["compactionId"], json!(t.id));
        assert_eq!(t.notice_content()[0]["text"], "Context compacted.");
        let mut auto = CompactionTracker::new(WorkspaceId::new(), CompactionTrigger::Auto, None);
        auto.settle(TurnEnd::Failed);
        let failed = auto.notice_metadata();
        assert_eq!(failed["trigger"], "auto");
        assert!(failed.get("usedBefore").is_none());
        assert_eq!(auto.notice_content()[0]["text"], "Compaction failed.");
    }

    #[test]
    fn then_message_parses_the_wire_object() {
        let then = ThenMessage::from_wire(&json!({
            "content": "go on", "messageId": "m-1", "noteIds": ["n1"],
            "contextReferences": [{"type": "task"}], "imageBlocks": null
        }))
        .unwrap();
        assert_eq!(then.content, "go on");
        assert_eq!(then.message_id.as_deref(), Some("m-1"));
        assert_eq!(then.note_ids, Some(json!(["n1"])));
        assert!(then.image_blocks.is_none());
        assert!(ThenMessage::from_wire(&json!({})).is_err());
        assert!(ThenMessage::from_wire(&json!("text")).is_err());
        assert!(ThenMessage::from_wire(&json!({"content": "x", "messageId": 3})).is_err());
    }

    #[test]
    fn merge_arrays_concatenates() {
        assert_eq!(
            merge_arrays(Some(json!(["a"])), Some(json!(["b"]))),
            Some(json!(["a", "b"]))
        );
        assert_eq!(merge_arrays(None, Some(json!(["b"]))), Some(json!(["b"])));
        assert_eq!(merge_arrays(Some(json!(["a"])), None), Some(json!(["a"])));
    }
}
