//! Versioned prompt **harness** (H5, intent-hq/monorepo#2459): the single
//! owner of every system-generated string that shapes an agent's system
//! prompt or per-turn prompt envelope.
//!
//! One trait, versioned registry entries. [`Harness`] exposes a method per text
//! surface; each version implements it ([`v1`] = the post-#2457 set,
//! byte-pinned by `crate::v1_goldens` and
//! `agent_manager::v1_turn_envelope_goldens`; [`v1_1`] reuses v1's text
//! surfaces and swaps in its own doctrine, byte-pinned by
//! `crate::v1_1_goldens`; [`v2`] builds on v1.1 doctrine with scoped sibling
//! workspace handoffs; [`v2_1`] adds the Vulnerability Scanner specialist;
//! [`v2_2`] rewrites the workspace status-message guidance to one short
//! plain sentence; [`v2_3`] rewords the `## Suggested Next Steps` prompt
//! hint so suggestions are levers on the plan, not a restatement of it,
//! byte-pinned by `crate::v2_3_goldens`; [`v2_4`] extends that hint so
//! prompts may carry markdown inline links for clickable PR/issue
//! references, byte-pinned by `crate::v2_4_goldens`; [`v2_5`] keeps those
//! text surfaces while versioning three PR-context specialists). Call sites carry
//! typed data into the harness and never format doctrine/envelope text themselves, so a
//! future version can reword or reorder surfaces without touching managers.
//! A new version that changes no text surface reuses the prior version's
//! harness singleton and swaps only its doctrine (as [`v1_1`]–[`v2_2`] do);
//! one that rewords a surface adds a unit struct whose [`Harness`] impl
//! forwards every method to the prior implementation and overrides only
//! what changed (as [`v2_3`] and [`v2_4`] do) — the v(N)→v(N+1) diff is exactly the
//! changed surfaces, and the compiler enforces the forwarding set.
//!
//! Wake/queue system messages (hook/PR-monitor/watch wakes, dequeue notes,
//! delegation preamble, notices — H6) live behind the same trait: the
//! producing functions in the managers remain as thin delegators (so tests
//! and goldens keep their call paths) while every byte of wording lives in
//! the version module.
//!
//! Each version also owns a [`Doctrine`] — its bundled instruction/specialist
//! markdown set under `resources/agent-instructions/<ver>/` and
//! `resources/specialists/<ver>/` — and the [`REGISTRY`] maps the stamped
//! session `harnessVersion` (`"1.0"` through `CURRENT_HARNESS_VERSION`) to
//! the pair, so a session keeps assembling the exact doctrine it was created
//! with even after the binary ships a newer set. All past
//! versions stay bundled.

pub(crate) mod review_wake;
pub(crate) mod v1;
pub(crate) mod v1_1;
pub(crate) mod v2;
pub(crate) mod v2_1;
pub(crate) mod v2_10;
pub(crate) mod v2_2;
pub(crate) mod v2_3;
pub(crate) mod v2_4;
pub(crate) mod v2_5;
pub(crate) mod v2_6;
pub(crate) mod v2_7;
pub(crate) mod v2_8;
pub(crate) mod v2_9;
pub(crate) mod v3_1;
pub(crate) mod v3_10;
pub(crate) mod v3_11;
pub(crate) mod v3_12;
pub(crate) mod v3_13;
pub(crate) mod v3_14;
pub(crate) mod v3_15;
pub(crate) mod v3_16;
pub(crate) mod v3_17;
pub(crate) mod v3_18;
pub(crate) mod v3_19;
pub(crate) mod v3_20;
pub(crate) mod v3_21;
pub(crate) mod v3_22;
pub(crate) mod v3_23;
pub(crate) mod v3_24;
pub(crate) mod v3_25;
pub(crate) mod v3_3;
pub(crate) mod v3_4;
pub(crate) mod v3_5;
pub(crate) mod v3_6;
pub(crate) mod v3_7;
pub(crate) mod v3_8;
pub(crate) mod v3_9;

// Context rendering is admitted separately from the versioned text bundle.
#[cfg_attr(not(test), expect(dead_code))]
pub(crate) mod repository_guidance_v3;

use crate::agent_ops::ready_delta::UnblockedTask;
use crate::pr_monitor::PrMonitorSnapshot;
use intent_core::settings_file::AgentFeaturesSettings;

/// Authenticated host-member data for the versioned human sender preamble.
/// Service callers resolve role and identity from durable principal state.
pub(crate) struct HostMemberSender<'a> {
    pub login: Option<&'a str>,
    pub display_name: Option<&'a str>,
    pub principal_id: &'a str,
    pub identity: Option<&'a intent_core::PrincipalIdentity>,
}

/// Typed inputs for [`Harness::compose_turn_prompt`]: the per-turn envelope
/// layers, outermost-first. Each optional layer is either raw data the
/// harness wraps itself (`stdin_context`) or a surface string already
/// rendered by this same harness (`first_turn_prepend` via
/// [`Harness::first_turn_prepend_block`], `snapshot_line` via
/// [`Harness::snapshot_line`], `setup_notice` via
/// [`Harness::setup_in_progress_notice`] / [`Harness::setup_failed_notice`],
/// `naming_nudge` via [`Harness::naming_nudge`], `role_reminder` via
/// [`Harness::role_reminder_prefix`]) — the caller only decides presence,
/// never wording.
pub(crate) struct TurnEnvelopeParams<'a> {
    /// Fire-once `<system>`-wrapped assembled system prompt (§18.1 fallback).
    pub first_turn_prepend: Option<&'a str>,
    /// Recurring `current ws.agent.snapshot() => {json}` line.
    pub snapshot_line: Option<&'a str>,
    /// Workspace setup-stage notice (§6.5): present while the setup script is
    /// still `pending` / `running`, and once after it `failed`.
    pub setup_notice: Option<&'a str>,
    /// Raw stdin/context-reference text; the harness owns the `Context:`
    /// block shape around it.
    pub stdin_context: Option<&'a str>,
    /// Fire-once `<system>`-wrapped workspace-naming instruction.
    pub naming_nudge: Option<&'a str>,
    /// Fire-once hidden workspace-lineage note (§5.1 "Workspace lineage"),
    /// rendered by [`Harness::lineage_note`]: names the parent on the
    /// agent's first turn. Composed next to the naming nudge.
    pub lineage_note: Option<&'a str>,
    /// Ephemeral sender-machine hint rendered by
    /// [`Harness::sender_machine_hint`]: names the machine or mobile device
    /// the user is messaging from in remote/orchestrator mode. Sent once at
    /// chat start and whenever the user switches devices.
    pub sender_machine_hint: Option<&'a str>,
    /// Per-turn `[Role Reminder: …]` prefix (specialist agents only).
    pub role_reminder: Option<&'a str>,
    /// Per-turn conversation goal block (PROTOCOL §5.5 "Conversation
    /// goal"), rendered by [`Harness::conversation_goal_block`]; present
    /// while the user has a goal set. Placed after the role reminder,
    /// directly before the body, by harnesses that have the surface (3.17+).
    pub conversation_goal: Option<&'a str>,
    /// The turn body: user content, possibly history-wrapped.
    pub body: &'a str,
}

/// Typed inputs for the per-child settlement texts
/// ([`Harness::completion_wake`] / [`Harness::group_child_line`]): the data
/// half of a child-settlement report, extracted from the `agent:*` event by
/// the caller. All text fields arrive pre-filtered (empty strings resolved
/// to `None`); precedence between them (report over summary, stall tail
/// suppression next to a rendered report) is wording and belongs to the
/// harness.
pub(crate) struct ChildSettlementParams<'a> {
    /// The child's agent id (`agent-…`), always present.
    pub child_id: &'a str,
    /// Whether the settling agent is a genuine child of the wake's recipient
    /// (its session's `parentAgentId` == the watcher). `true` renders the
    /// "Child agent" label; `false` — an explicit `agent.watch` on a peer,
    /// or a SUB-1 sender watch on a non-child — renders "Watched agent"
    /// (intent-hq/monorepo#3906). Group child lines never render the
    /// relationship label, so the field is inert there.
    pub child_of_recipient: bool,
    /// Resolved display name (event `agentName`, falling back to the event
    /// actor); `None` renders the bare id.
    pub agent_name: Option<&'a str>,
    /// The settlement event type (`agent:idle` / `agent:failed` /
    /// `agent:deleted`); unknown types render verbatim.
    pub event_type: &'a str,
    /// The child's completion report (persisted or event-carried).
    pub completion_report: Option<&'a str>,
    /// The event's `lastResponseSummary`; loses to a present report.
    pub last_response_summary: Option<&'a str>,
    /// The event's `error` text.
    pub error: Option<&'a str>,
    /// Pending attention request folded onto a group line:
    /// `(kind, reason)` with kind `"blocker"` / `"discussion"`.
    pub attention: Option<(&'a str, &'a str)>,
    /// Suspected stall (monorepo#1016): `(task_title, task_status)`.
    pub stall: Option<(&'a str, &'a str)>,
    /// Background jobs `(asyncTaskId, name)` the child left running with
    /// nothing set to wake it, even after a reminder (the idle's
    /// `unwatchedBackgroundJobs`). Empty on every other settlement.
    pub unwatched_background_jobs: Vec<(&'a str, Option<&'a str>)>,
    /// intent-hq/monorepo#4026: the settling report was already delivered to
    /// this recipient by a report-time wake (same report identity, wake left
    /// the queue). The terminal completion wake then renders a short
    /// already-delivered reference instead of repeating the full `Report:`
    /// clause. Callers that cannot prove prior delivery pass `false`
    /// (fail-open to the full report); group child lines ignore the field.
    pub report_already_delivered: bool,
}

/// One method per system-generated text surface. Implementations own 100% of
/// the wording; callers own gating/data resolution only.
pub(crate) trait Harness: Send + Sync {
    // --- System prompt assembly (`rules::assemble_system_prompt`) ---

    /// Join assembled prompt layers with the versioned separator.
    fn join_prompt_layers(&self, parts: &[String]) -> String;
    /// `## User Rules & Guidelines` wrapper around workspace rule-file /
    /// repo-config content.
    fn user_rules_wrapper(&self, content: &str, source: &str) -> String;
    /// RTK instruction line for the given usable subcommands.
    fn rtk_instruction_line(&self, subcommands: &[String]) -> String;
    /// `# Your Specialist Role` section wrapping the behavior prompt.
    fn specialist_role_section(&self, behavior_prompt: &str) -> String;
    /// The status-neutral `## Commit Policy` clause (every agent).
    fn commit_policy_clause(&self) -> String;
    /// `## Role Reminder` footer; `None` reminder uses the versioned default.
    fn role_reminder_footer(&self, name: &str, reminder: Option<&str>) -> String;
    /// `## Asking the User Questions` block (top-level agents,
    /// `structuredQuestions` on).
    fn ask_questions_block(&self) -> String;
    /// `## Suggested Next Steps` block; wording tracks the session's
    /// effective auto-commit state.
    fn suggested_next_steps_block(&self, effective_auto_commit: bool) -> String;

    // --- Turn envelope (`agent_manager::build_turn_prompt`) ---

    /// `<system>`-wrapped assembled system prompt for the `FirstTurnPrepend`
    /// fallback.
    fn first_turn_prepend_block(&self, prompt: &str) -> String;
    /// The per-turn state snapshot line around the serialized snapshot JSON.
    fn snapshot_line(&self, json: &str) -> String;
    /// Provider-correct spelling of the workspace-MCP rename tool for the
    /// naming nudge.
    fn naming_tool_reference(&self, provider_id: &str) -> &'static str;
    /// Provider-correct spelling of the workspace API MCP tool used for agent
    /// self-naming.
    fn agent_naming_tool_reference(&self, provider_id: &str) -> &'static str;
    /// Fire-once `<system>` agent/workspace naming instruction. The caller
    /// independently gates each instruction; each tool reference is present
    /// only when its corresponding name still needs attention.
    fn naming_nudge(
        &self,
        agent_tool_reference: Option<&str>,
        workspace_tool_reference: Option<&str>,
    ) -> String;
    /// Per-turn `[Role Reminder: You are a {name}. {reminder}]` prefix.
    fn role_reminder_prefix(&self, name: &str, reminder: &str) -> String;
    /// Per-turn conversation goal block around the user's verbatim goal
    /// text (PROTOCOL §5.5 "Conversation goal"), framed so newer explicit
    /// user instructions take precedence and escaped so the goal cannot end
    /// the block early. `None` on harnesses older than 3.17, which predate
    /// the surface; the turn envelope always renders it with
    /// [`latest`], so pinned sessions still receive the block.
    fn conversation_goal_block(&self, goal: &str) -> Option<String> {
        let _ = goal;
        None
    }
    /// Fire-once note naming the workspace this one was started from (§5.1
    /// "Workspace lineage"), so the agent can choose to look it up. Children
    /// are left out: they change over a workspace's life. `None` on
    /// harnesses older than 3.17; the turn envelope renders it with
    /// [`latest`], so pinned sessions still receive it.
    fn lineage_note(&self, parent_id: &str, parent_title: &str) -> Option<String> {
        let _ = (parent_id, parent_title);
        None
    }
    /// Ephemeral turn-envelope hint naming the machine or mobile device the
    /// user is messaging from in remote/orchestrator mode. Sent once when the
    /// chat starts (`previous_device: None`) and again whenever the user
    /// switches devices (`previous_device: Some(...)`). `None` on harnesses
    /// older than 3.17; the turn envelope renders it with [`latest`].
    fn sender_machine_hint(
        &self,
        current_device: &str,
        previous_device: Option<&str>,
    ) -> Option<String> {
        let _ = (current_device, previous_device);
        None
    }
    /// Reminder turn for a delegated agent that ended its turn while
    /// background jobs `(asyncTaskId, name)` still run and nothing is set to
    /// wake it. `None` on harnesses older than 3.17; the daemon renders it
    /// with [`latest`].
    fn background_job_reminder(&self, jobs: &[(&str, Option<&str>)]) -> Option<String> {
        let _ = jobs;
        None
    }
    /// The turn that continues an agent's work after the compaction it asked
    /// for with `ws.agent.compact`; the daemon renders it with [`latest`].
    fn self_compaction_continuation(&self) -> String {
        "[SYSTEM NOTE] This turn follows the context compaction you asked for with \
         ws.agent.compact. Continue where you left off. If nothing is left to do, give your \
         result and end your turn."
            .to_string()
    }
    /// `[System: workspace setup is still running …]` notice for a turn that
    /// starts while the workspace's setup script is `pending` / `running`:
    /// names the terminal, marks the worktree provisional, and tells the
    /// agent to wait with a self-checking hook on
    /// `ws.workspace.details().setupStatus` that dispatches once `state` is
    /// anything other than `pending` / `running` (safe under any ordering,
    /// including a stage that settles `skipped`).
    fn setup_in_progress_notice(&self, terminal_name: &str) -> String;
    /// `[System: workspace setup failed …]` notice for the first turn after
    /// the setup script `failed`; `exit_code` is `None` when the script died
    /// before an exit code was observed.
    fn setup_failed_notice(&self, exit_code: Option<u32>, terminal_name: &str) -> String;
    /// Compose the full outbound turn prompt: the layering order
    /// (`FirstTurnPrepend` → snapshot → setup notice → Context → naming nudge
    /// → role reminder → body) is itself versioned.
    fn compose_turn_prompt(&self, params: &TurnEnvelopeParams<'_>) -> String;

    // --- Queue notes and warnings (`agent_manager.rs`) ---

    /// `[SYSTEM NOTE]` appended to a stale queued-message redrive (#576).
    fn stale_redrive_note(&self, report_timestamp: &str) -> String;
    /// `[SYSTEM NOTE]` appended to a drained queue entry (monorepo#2353).
    fn dequeue_wait_note(&self, queued_at: &str, waited: &str) -> String;
    /// `[MESSAGE FROM AGENT {name} ({agent_id})]` sender-attribution header
    /// prepended to agent-origin (A2A) sends; an absent `name` renders
    /// `[MESSAGE FROM AGENT ({agent_id})]`.
    fn a2a_sender_note(&self, name: Option<&str>, agent_id: &str) -> String;
    /// Single-line sender-attribution header prepended to `chief_message`
    /// sends from Intent's built-in app Assistant. Keeps the
    /// `[MESSAGE FROM AGENT … ({agent_id})]` envelope so clients strip it
    /// cleanly while explaining that Assistant acts on the user's behalf and
    /// is not a workspace or sibling. Older harnesses fall back to
    /// `a2a_sender_note(Some("Assistant"), agent_id)`.
    fn chief_sender_note(&self, agent_id: &str) -> String {
        self.a2a_sender_note(Some("Assistant"), agent_id)
    }
    /// `[SYSTEM NOTE]` appended to a non-user interrupt-priority delivery
    /// that actually preempted the recipient's in-flight turn
    /// (intent-hq/intent#9430): the provider renders that cancel as a user
    /// interrupt ("[Request interrupted by user]", or a tool rejection telling
    /// the model to stop and wait for the user), so the note re-attributes it
    /// to this delivery.
    fn preemption_attribution_note(&self) -> String;
    /// `Message from @{login} ({display_name}), a collaborator (guest) of
    /// this workspace — not the workspace owner.` sender preamble prepended
    /// to a human message sent by a collaborator principal (multiplayer).
    /// Falls back to the login alone, then the display name alone, then
    /// `principal {principal_id}`.
    fn collaborator_sender_preamble(
        &self,
        login: Option<&str>,
        display_name: Option<&str>,
        principal_id: &str,
    ) -> String;
    /// Qualified member sender attribution introduced in v2.9. Historical
    /// harnesses retain their original collaborator surface; new inputs use
    /// the latest harness, so stored historical messages are never rewritten.
    fn host_member_sender_preamble(&self, sender: HostMemberSender<'_>) -> String {
        self.collaborator_sender_preamble(sender.login, sender.display_name, sender.principal_id)
    }
    /// Human-readable wait for [`Harness::dequeue_wait_note`]: `Ns` under a
    /// minute, then `Nm Ss`, then `Nh Mm`; negative waits clamp to `0s`.
    fn wait_duration(&self, secs: i64) -> String;
    /// `[SYSTEM WARNING]` injected after a prompt idle-timeout interrupt;
    /// `window` is the pre-rendered seconds value (e.g. `1800` / `1.5`).
    fn idle_timeout_warning(&self, window: &str) -> String;
    /// `[SYSTEM NOTE]` auto-redrive nudge injected after a suspected-truncated
    /// turn on a delegated in-task agent (intent-hq/monorepo#2863).
    fn truncation_redrive_nudge(&self) -> String;
    /// `[SYSTEM NOTE]` auto-recovery nudge injected after a harness-wake turn
    /// that produced no meaningful output on a delegated in-task agent
    /// (intent-hq/monorepo#3262).
    fn empty_wake_redrive_nudge(&self) -> String;
    /// Attention-request reason recorded when an empty harness-wake recovery
    /// cannot be redriven — root/user-facing or taskless agent, or the
    /// consecutive-redrive cap is spent (intent-hq/monorepo#3262).
    fn empty_wake_attention_reason(&self) -> String;

    // --- Prompt notices (`agent_manager.rs`) ---

    /// `[Note in context: …]` reference notice (Fidelity B, PROTOCOL §5.5):
    /// the note's title and id plus its embedded `workspace-asset://` image
    /// URLs (`omitted` more beyond the listed cap), with the `ws.note.read` /
    /// `ws.note.readAsset` retrieval instructions — neither the note content
    /// nor its image bytes ride the prompt.
    fn note_reference_notice(
        &self,
        title: &str,
        id: &str,
        image_urls: &[String],
        omitted: usize,
    ) -> String;
    /// `[Attachment: …]` reference notice (PROTOCOL §5.5): metadata plus the
    /// `ws.file.getAttachment` retrieval instruction.
    fn attachment_reference_notice(
        &self,
        name: &str,
        mime: Option<&str>,
        size: Option<u64>,
        id: &str,
    ) -> String;
    /// `[Queued message of N chars was dropped: …]` recovery marker that
    /// replaces an oversized queue entry whose turn failed with a
    /// context-size error (HTTP 413), so the retry can succeed.
    fn context_size_requeue_marker(&self, original_chars: usize) -> String;

    // --- Completion / group / watch wakes (`lib.rs`, `agent_ops.rs`) ---

    /// `[WORKSPACE EVENTS] {Child|Watched} agent {label} {kind}.` completion
    /// wake with report/summary/error tail and the #2051 watch-retired notes;
    /// the relationship label follows `params.child_of_recipient`
    /// (intent-hq/monorepo#3906).
    fn completion_wake(&self, params: &ChildSettlementParams<'_>, watch_retired: bool) -> String;
    /// One `- {label} {kind}.…` per-child line of an `after_all` group wake,
    /// including the attention fold.
    fn group_child_line(&self, params: &ChildSettlementParams<'_>) -> String;
    /// The aggregated group-settlement wake: header plus accumulated
    /// per-child lines.
    fn group_settlement_wake(&self, total: usize, partial: bool, child_lines: &[String]) -> String;
    /// `[WORKSPACE EVENTS] Child agent … reported.` wake for an ungrouped
    /// `agent.reportToParent`, with the consumed-watch note when the report
    /// disarmed the parent's one-shot watch (monorepo#2528).
    fn report_to_parent_wake(
        &self,
        agent_name: &str,
        agent_id: &str,
        report: &str,
        watch_consumed: bool,
    ) -> String;
    /// Kind-flavored attention-request wake to the parent (`kind` is
    /// `"discussion"` / `"blocker"`).
    fn attention_parent_wake(
        &self,
        agent_name: &str,
        agent_id: &str,
        kind: &str,
        reason: &str,
    ) -> String;
    /// Attention-request fan-out wake to a watcher (monorepo#1229; since
    /// monorepo#3443 every active watch, not just explicit `agent.watch`
    /// registrations); `grouped_watch` flips the completion promise to group
    /// settlement.
    fn attention_watcher_wake(
        &self,
        agent_name: &str,
        agent_id: &str,
        kind: &str,
        reason: &str,
        grouped_watch: bool,
    ) -> String;
    /// `[WORKSPACE EVENTS] {n} event(s) matched your subscription: {types}.`
    fn event_subscription_wake(&self, event_count: usize, event_types: &[&str]) -> String;
    /// The advisory "Tasks now unblocked by …" section (monorepo#2044).
    fn unblocked_section(&self, delta: &[UnblockedTask], multiple_triggers: bool) -> String;

    // --- Hook wakes and notices (`hook_manager.rs`) ---

    /// Append a run's captured console output as a `[hook logs]` section,
    /// head-truncated so a log-heavy run cannot flood the owner's queue.
    fn hook_wake_logs_section(&self, message: &str, logs: Option<&str>) -> String;
    /// Log-line warning for a returned hook `state` exceeding the byte cap.
    fn hook_state_dropped_warning(&self, state_bytes: usize, cap_bytes: usize) -> String;
    /// Trailing marker appended to a dispatch message (or eviction error
    /// text) that was head-truncated to the wake-message char cap.
    fn hook_wake_message_truncated_marker(
        &self,
        omitted_chars: usize,
        total_chars: usize,
        cap_chars: usize,
    ) -> String;
    /// Diagnostic summary for a run whose `ws.host.exec` calls failed
    /// (nonzero exit / timeout) without the script throwing — persisted to
    /// `lastError` so silent check failures stay observable (monorepo#3231).
    /// `total` is the uncapped failure count; when it exceeds `lines.len()`
    /// (the per-run capture cap) the summary flags the omitted rest.
    fn hook_exec_failures_warning(&self, lines: &[&str], total: usize) -> String;
    /// `[Background hook "{name}"] {message}` framing plus the optional
    /// trailing state note.
    fn hook_wake_framing(&self, hook_name: &str, message: &str, state_note: Option<&str>)
        -> String;
    /// State note on a re-armed perpetual dispatch: the hook remains active
    /// until `expires_at` (`None` renders the TTL-elapses fallback).
    fn hook_dispatch_active_note(&self, expires_at: Option<&str>) -> String;
    /// State note on a one-shot dispatch: the hook is retired, with a
    /// `ws.hook.get("<hookId>")` pointer for recovering the script. MUST
    /// stay a single line starting `[This hook` and ending `]` — the FE
    /// strips it with a single-line regex (`hook-wake-attribution.ts`).
    fn hook_dispatch_retired_note(&self, hook_id: &str) -> String;
    /// State note on an eviction wake: the hook will not run again, with a
    /// `ws.hook.get("<hookId>")` pointer for recovering the script. Same
    /// single-line `[This hook …]` constraint as the retired note.
    fn hook_evicted_state_note(&self, hook_id: &str) -> String;
    /// Eviction notice body after a failed run.
    fn hook_evicted_failed_run_notice(&self, hook_name: &str, error: &str) -> String;
    /// Eviction notice body after an internal (store) error.
    fn hook_evicted_internal_error_notice(&self, hook_name: &str, error: &str) -> String;
    /// TTL-expiry notice body, with the perpetual runs+dispatches tally and
    /// a `ws.hook.get("<hookId>")` pointer for recovering the script.
    fn hook_expired_notice(
        &self,
        hook_name: &str,
        hook_id: &str,
        perpetual: bool,
        run_count: i64,
        dispatch_count: i64,
    ) -> String;
    /// One-shot `runAt` fire notice body (the timer fired and continued —
    /// the hook is retired), with a `ws.hook.get("<hookId>")` pointer for
    /// recovering the script.
    fn hook_run_at_fired_notice(&self, hook_name: &str, hook_id: &str, run_at: &str) -> String;
    /// FE-cancel notice body (`hook.cancel` with no agent caller).
    fn hook_cancelled_from_app_notice(&self) -> String;
    /// Pre-v2.7 per-hook archive-sweep cancel notice body. Retired as a
    /// runtime surface by the consolidated
    /// [`Harness::workspace_archived_watches_cancelled_notice`]; kept on the
    /// trait so the per-version goldens keep pinning its bytes.
    // `expect(dead_code)` cannot pin an unused trait method (rustc treats it as a
    // liveness root and reports the expectation unfulfilled), hence the allow.
    #[cfg_attr(not(test), expect(clippy::allow_attributes), allow(dead_code))]
    fn hook_cancelled_workspace_archived_notice(&self) -> String;

    // --- PR monitor wakes and notices (`pr_monitor.rs`) ---

    /// The `<owner>/<name>#<number>` label every wake and event payload uses.
    fn pr_monitor_label(&self, owner: &str, name: &str, number: i64) -> String;
    /// The refreshed merge-requirements checklist ("where the PR stands
    /// now").
    fn pr_checklist(&self, snapshot: &PrMonitorSnapshot) -> String;
    /// Per-field change lines between two snapshots (the diff wording is
    /// versioned: the lines are both wake bullets and the persisted
    /// `pending_changes` set).
    fn pr_diff_lines(&self, old: &PrMonitorSnapshot, new: &PrMonitorSnapshot) -> Vec<String>;
    /// The consolidated change wake: bullets plus the refreshed checklist.
    fn pr_change_wake(
        &self,
        label: &str,
        changes: &[String],
        snapshot: &PrMonitorSnapshot,
    ) -> String;
    /// The terminal wake: merged/closed, monitoring stopped.
    fn pr_terminal_wake(
        &self,
        label: &str,
        changes: &[String],
        snapshot: &PrMonitorSnapshot,
    ) -> String;
    /// FE-cancel notice (`pr.unmonitor` with no agent caller).
    fn pr_monitor_cancelled_from_app_notice(&self, label: &str) -> String;
    /// Pre-v2.7 per-monitor archive-sweep cancel notice. Retired as a
    /// runtime surface by the consolidated
    /// [`Harness::workspace_archived_watches_cancelled_notice`]; kept on the
    /// trait so the per-version goldens keep pinning its bytes.
    #[cfg_attr(not(test), expect(clippy::allow_attributes), allow(dead_code))]
    fn pr_monitor_cancelled_workspace_archived_notice(&self, label: &str) -> String;
    /// Former-owner notice when the monitor was taken over by the owner's
    /// parent (`reason: "transferred"`).
    fn pr_monitor_transferred_to_parent_notice(&self, label: &str, parent_id: &str) -> String;

    // --- Workspace archive notices (`lib.rs`) ---

    /// The one consolidated notice an agent reads after its workspace was
    /// unarchived, naming every background hook (`(name, hook_id)`) and PR
    /// monitor (label) the archive sweep cancelled and how to re-arm each
    /// kind. Callers pass at least one item; empty kinds are omitted.
    fn workspace_archived_watches_cancelled_notice(
        &self,
        hooks: &[(&str, &str)],
        monitors: &[&str],
    ) -> String;

    // --- Other conversation-reaching strings (`agent_ops.rs`) ---

    /// The delegated child's first message: the optional body joined with the
    /// TASK-C "Your Task Note" preamble.
    fn delegation_first_message(&self, body: Option<&str>, title: &str, note_id: &str) -> String;
    /// System notice after the user dismissed pending structured questions.
    fn questions_dismissed_notice(&self, count: usize) -> String;
    /// System notice after the user applied a pending proposal
    /// (`agent.resolveProposal`, outcome `applied`); `detail` is the
    /// caller-supplied context (e.g. the created workspace id).
    fn proposal_applied_notice(&self, title: &str, detail: Option<&str>) -> String;
    /// System notice after the user dismissed a pending proposal without
    /// applying it (`agent.resolveProposal`, outcome `dismissed`).
    fn proposal_dismissed_notice(&self, title: &str) -> String;
}

/// One registry row: a stamped `harnessVersion` and everything that version
/// owns — the [`Harness`] text surfaces, the versioned [`Doctrine`] (bundled
/// instruction + specialist markdown), the feature **defaults** new sessions
/// of that version assumed, and human-readable labels for each feature key.
pub(crate) struct HarnessEntry {
    /// The wire/session version string (intent-core's `"1.0"` form, exactly
    /// what `AgentSession::harness_version` stores).
    pub version: &'static str,
    /// The version's text surfaces.
    pub harness: &'static dyn Harness,
    /// The version's bundled doctrine set.
    pub doctrine: &'static Doctrine,
    /// The version's spawn-time context builders.
    pub context: &'static ContextSurfaces,
    /// The `agentFeatures` default values this version's doctrine assumes —
    /// what a NULL-snapshot gate would have resolved to when the version was
    /// current. Not consumed at runtime yet: legacy NULL-features rows keep
    /// the read-live behavior (`session_agent_features`); exercised by
    /// registry tests meanwhile (hence the allow — the lib build has no
    /// reader).
    #[cfg_attr(not(test), expect(dead_code))]
    pub default_features: fn() -> AgentFeaturesSettings,
    /// `(camelCase key, human-readable label)` for every `agentFeatures`
    /// toggle this version knows about. For diagnostics/UI surfaces;
    /// exercised by registry tests meanwhile (hence the allow — the lib
    /// build has no reader).
    #[cfg_attr(not(test), expect(dead_code))]
    pub feature_labels: &'static [(&'static str, &'static str)],
}

/// A version's bundled doctrine: the instruction markdown set composed by
/// [`crate::instructions`] plus the embedded specialist prompt bundle
/// (`(id, body)` pairs, the floor of the specialist 3-tier resolution).
pub(crate) struct Doctrine {
    pub instructions: &'static crate::instructions::InstructionSet,
    /// The version's embedded specialist bundle — the floor of the specialist
    /// 3-tier resolution for sessions stamped with this version
    /// (`SpecialistsService::with_embedded`); session-less `specialist.*`
    /// RPCs keep reading the latest bundle.
    pub specialists: &'static [(&'static str, &'static str)],
}

/// What the repo-rule policy decides from.
pub(crate) struct RepoRulesInputs<'a> {
    pub workspace_path: &'a std::path::Path,
    /// What runs the agent; `None` when unknown (previews, goldens).
    pub executor: Option<&'a crate::native_rules::RuleExecutor>,
}

/// What the skills block is built from.
pub(crate) struct SkillsBlockInputs<'a> {
    pub skills: &'a [crate::skills::SkillMetadata],
    /// The agent's provider and the MCP servers it can reach.
    pub environment: &'a crate::skill_catalog::SkillEnvironment,
}

/// A version's builders for the context an agent gets at spawn, beyond its
/// doctrine: rebuilt live at every spawn and respawn, so each one is read
/// through the session's stamped version.
pub(crate) struct ContextSurfaces {
    /// The `workspace_api` tool description, the system-prompt reference
    /// and the section around it.
    pub workspace_api: &'static dyn intent_acp::WorkspaceApiDocs,
    /// The workspace rule text injected as user rules, with its source,
    /// and how the agent gets each rule file.
    pub repo_rules: fn(&RepoRulesInputs<'_>) -> crate::rules::RepoRules,
    /// Whether `repo_rules` reads [`RepoRulesInputs::executor`]; when not,
    /// a spawn does not probe the provider CLI for it.
    pub repo_rules_reads_executor: bool,
    /// The `<available_skills>` block; empty adds no layer.
    pub skills_block: fn(&SkillsBlockInputs<'_>) -> String,
    /// The skills [`Self::skills_block`] leaves out, with why: reported in
    /// the session's prompt breakdown (3.10+).
    pub hidden_skills:
        fn(&SkillsBlockInputs<'_>) -> Vec<intent_core::prompt_breakdown::HiddenSkill>,
    /// The remote-placement text in the `ws.agent` docs of the tool
    /// description and system prompt.
    pub placement_help: intent_core::machine_selection::PlacementHelpRenderer,
    /// The remote-placement text `ws.help("agent")` appends, and a remote
    /// agent's machine serves for both.
    pub placement_reference: intent_core::machine_selection::PlacementHelpRenderer,
}

/// The context builders of harness 1.0 through 3.9.
pub(crate) static CONTEXT_V1: ContextSurfaces = ContextSurfaces {
    workspace_api: &intent_acp::WORKSPACE_API_DOCS_V1,
    repo_rules: crate::rules::workspace_rules_v1,
    repo_rules_reads_executor: false,
    skills_block: skills_block_v1,
    hidden_skills: no_hidden_skills,
    placement_help: intent_core::machine_selection::exposed_machines_help,
    placement_reference: intent_core::machine_selection::exposed_machines_help,
};

/// No skill is ever hidden (harness 1.0 through 3.9).
pub(crate) fn no_hidden_skills(
    _: &SkillsBlockInputs<'_>,
) -> Vec<intent_core::prompt_breakdown::HiddenSkill> {
    Vec::new()
}

fn skills_block_v1(inputs: &SkillsBlockInputs<'_>) -> String {
    crate::skills::build_skills_catalog(inputs.skills)
}

/// The `ws.help("agent")` placement renderer of the harness version a
/// session is stamped with, for the backend's answer to a remote agent's
/// machine (its tool description and `ws.help("agent")` both use it).
#[must_use]
pub fn placement_help_renderer(
    harness_version: &str,
) -> intent_core::machine_selection::PlacementHelpRenderer {
    resolve_entry(harness_version).context.placement_reference
}

/// The `workspace_api` docs a remote machine renders for the harness
/// version its launch names (node-link.md § Launch and agent lifecycle):
/// absent, or not `MAJOR.MINOR`, is the legacy text from before harness
/// 3.10; a registered version is its own; a version newer than every
/// registered one is the newest's. Never refuses: any other unknown
/// version is the legacy text too.
#[must_use]
pub fn launch_workspace_api_docs(
    harness_version: Option<&str>,
) -> &'static dyn intent_acp::WorkspaceApiDocs {
    launch_context(harness_version).workspace_api
}

/// The registered version the local path serves for a session's stamp —
/// the stamp itself when registered, else the latest (as
/// [`resolve_entry`]). The backend sends this in a launch so a machine
/// renders what a local spawn would, even for an empty or corrupt stamp.
#[must_use]
pub fn launch_harness_version(stamp: &str) -> &'static str {
    resolve_entry(stamp).version
}

/// The context row [`launch_workspace_api_docs`] reads.
fn launch_context(harness_version: Option<&str>) -> &'static ContextSurfaces {
    let Some(requested) = harness_version.and_then(parse_major_minor) else {
        return &CONTEXT_V1;
    };
    if let Some(entry) = REGISTRY
        .iter()
        .find(|e| parse_major_minor(e.version) == Some(requested))
    {
        return entry.context;
    }
    let newest = REGISTRY[REGISTRY.len() - 1];
    match parse_major_minor(newest.version) {
        Some(known) if requested > known => newest.context,
        _ => &CONTEXT_V1,
    }
}

/// `MAJOR.MINOR` as numbers, compared per part (3.9 < 3.10).
fn parse_major_minor(version: &str) -> Option<(u32, u32)> {
    let (major, minor) = version.split_once('.')?;
    let part = |p: &str| {
        (!p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
            .then(|| p.parse().ok())
            .flatten()
    };
    Some((part(major)?, part(minor)?))
}

/// The latest harness version identifier — intent-core's
/// `CURRENT_HARNESS_VERSION`, the exact string stamped onto new sessions
/// (H1, intentd#1255), consumed here so the stamp and the registry can never
/// drift.
pub(crate) const LATEST_VERSION: &str = intent_core::CURRENT_HARNESS_VERSION;

/// Version 3.0 identifies optional repository-context guidance at consuming
/// boundaries. Its ordinary text, doctrine and feature defaults remain 2.10's;
/// this entry does not enable the callback selector.
static V3_ENTRY: HarnessEntry = HarnessEntry {
    version: "3.0",
    harness: v2_10::ENTRY.harness,
    doctrine: v2_10::ENTRY.doctrine,
    context: &CONTEXT_V1,
    default_features: AgentFeaturesSettings::default,
    feature_labels: v1::FEATURE_LABELS,
};

/// New sessions receive monitor-address guidance through the existing optional
/// context renderer. Ordinary doctrine, wakes and captured feature defaults stay
/// identical to 3.1; no private runtime capability is enabled by this stamp.
static V3_2_ENTRY: HarnessEntry = HarnessEntry {
    version: "3.2",
    harness: v3_1::ENTRY.harness,
    doctrine: v3_1::ENTRY.doctrine,
    context: &CONTEXT_V1,
    default_features: AgentFeaturesSettings::default,
    feature_labels: v1::FEATURE_LABELS,
};

/// Every bundled harness version, oldest first. All past versions stay
/// bundled so an old session keeps resolving the doctrine it was created
/// with. A version with unchanged text and doctrine may reuse their references.
static REGISTRY: &[&HarnessEntry] = &[
    &v1::ENTRY,
    &v1_1::ENTRY,
    &v2::ENTRY,
    &v2_1::ENTRY,
    &v2_2::ENTRY,
    &v2_3::ENTRY,
    &v2_4::ENTRY,
    &v2_5::ENTRY,
    &v2_6::ENTRY,
    &v2_7::ENTRY,
    &v2_8::ENTRY,
    &v2_9::ENTRY,
    &v2_10::ENTRY,
    &V3_ENTRY,
    &v3_1::ENTRY,
    &V3_2_ENTRY,
    &v3_3::ENTRY,
    &v3_4::ENTRY,
    &v3_5::ENTRY,
    &v3_6::ENTRY,
    &v3_7::ENTRY,
    &v3_8::ENTRY,
    &v3_9::ENTRY,
    &v3_10::ENTRY,
    &v3_11::ENTRY,
    &v3_12::ENTRY,
    &v3_13::ENTRY,
    &v3_14::ENTRY,
    &v3_15::ENTRY,
    &v3_16::ENTRY,
    &v3_17::ENTRY,
    &v3_18::ENTRY,
    &v3_19::ENTRY,
    &v3_20::ENTRY,
    &v3_21::ENTRY,
    &v3_22::ENTRY,
    &v3_23::ENTRY,
    &v3_24::ENTRY,
    &v3_25::ENTRY,
];

/// The registry row for [`LATEST_VERSION`]. A unit test pins that the row
/// exists; the tail fallback is unreachable and only avoids a panic path.
pub(crate) fn latest_entry() -> &'static HarnessEntry {
    REGISTRY
        .iter()
        .find(|e| e.version == LATEST_VERSION)
        .copied()
        .unwrap_or(REGISTRY[REGISTRY.len() - 1])
}

/// The latest harness implementation. Call sites not yet routed through a
/// session's stamp (turn envelope, wakes) use this.
pub(crate) fn latest() -> &'static dyn Harness {
    latest_entry().harness
}

/// The hook wake and notice framing of the latest harness, for the runtime
/// feature crate. It forwards to [`Harness`] without making the trait (and
/// the agent-side types its other methods name) public; each method is
/// documented on the trait method of the same name.
#[derive(Clone, Copy)]
pub struct HookFraming(&'static dyn Harness);

/// The hook framing of [`latest`].
#[must_use]
pub fn latest_hook_framing() -> HookFraming {
    HookFraming(latest())
}

impl HookFraming {
    #[must_use]
    pub fn hook_wake_logs_section(&self, message: &str, logs: Option<&str>) -> String {
        self.0.hook_wake_logs_section(message, logs)
    }

    #[must_use]
    pub fn hook_state_dropped_warning(&self, state_bytes: usize, cap_bytes: usize) -> String {
        self.0.hook_state_dropped_warning(state_bytes, cap_bytes)
    }

    #[must_use]
    pub fn hook_wake_message_truncated_marker(
        &self,
        omitted_chars: usize,
        total_chars: usize,
        cap_chars: usize,
    ) -> String {
        self.0
            .hook_wake_message_truncated_marker(omitted_chars, total_chars, cap_chars)
    }

    #[must_use]
    pub fn hook_exec_failures_warning(&self, lines: &[&str], total: usize) -> String {
        self.0.hook_exec_failures_warning(lines, total)
    }

    #[must_use]
    pub fn hook_wake_framing(
        &self,
        hook_name: &str,
        message: &str,
        state_note: Option<&str>,
    ) -> String {
        self.0.hook_wake_framing(hook_name, message, state_note)
    }

    #[must_use]
    pub fn hook_dispatch_active_note(&self, expires_at: Option<&str>) -> String {
        self.0.hook_dispatch_active_note(expires_at)
    }

    #[must_use]
    pub fn hook_dispatch_retired_note(&self, hook_id: &str) -> String {
        self.0.hook_dispatch_retired_note(hook_id)
    }

    #[must_use]
    pub fn hook_evicted_state_note(&self, hook_id: &str) -> String {
        self.0.hook_evicted_state_note(hook_id)
    }

    #[must_use]
    pub fn hook_evicted_failed_run_notice(&self, hook_name: &str, error: &str) -> String {
        self.0.hook_evicted_failed_run_notice(hook_name, error)
    }

    #[must_use]
    pub fn hook_evicted_internal_error_notice(&self, hook_name: &str, error: &str) -> String {
        self.0.hook_evicted_internal_error_notice(hook_name, error)
    }

    #[must_use]
    pub fn hook_expired_notice(
        &self,
        hook_name: &str,
        hook_id: &str,
        perpetual: bool,
        run_count: i64,
        dispatch_count: i64,
    ) -> String {
        self.0
            .hook_expired_notice(hook_name, hook_id, perpetual, run_count, dispatch_count)
    }

    #[must_use]
    pub fn hook_run_at_fired_notice(&self, hook_name: &str, hook_id: &str, run_at: &str) -> String {
        self.0.hook_run_at_fired_notice(hook_name, hook_id, run_at)
    }

    #[must_use]
    pub fn hook_cancelled_from_app_notice(&self) -> String {
        self.0.hook_cancelled_from_app_notice()
    }
}

/// Eval-only: the harness version new sessions get, so an agent eval can
/// compare two versions on one build. Counts only with [`EVAL_MODE_ENV`].
/// Not a user setting.
pub(crate) const EVAL_HARNESS_VERSION_ENV: &str = "INTENTD_EVAL_HARNESS_VERSION";

/// Eval-only: `1` lets [`EVAL_HARNESS_VERSION_ENV`] stamp new sessions.
pub(crate) const EVAL_MODE_ENV: &str = "INTENTD_AGENT_EVAL";

/// The harness version a new session is stamped with: [`LATEST_VERSION`],
/// or in an agent eval the registered version [`EVAL_HARNESS_VERSION_ENV`]
/// names. Read once per process.
///
/// # Errors
///
/// In eval mode, when the named version has no registry row: creating the
/// agent fails rather than silently run the eval on another version.
pub(crate) fn new_session_harness_version() -> Result<&'static str, String> {
    static STAMP: std::sync::OnceLock<Result<&'static str, String>> = std::sync::OnceLock::new();
    STAMP
        .get_or_init(|| {
            eval_stamp(
                std::env::var(EVAL_MODE_ENV).ok().as_deref(),
                std::env::var(EVAL_HARNESS_VERSION_ENV).ok().as_deref(),
            )
        })
        .clone()
}

fn eval_stamp(eval_mode: Option<&str>, version: Option<&str>) -> Result<&'static str, String> {
    let Some(version) = version.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(LATEST_VERSION);
    };
    if eval_mode != Some("1") {
        tracing::warn!(
            version,
            "{EVAL_HARNESS_VERSION_ENV} is ignored without {EVAL_MODE_ENV}=1"
        );
        return Ok(LATEST_VERSION);
    }
    REGISTRY
        .iter()
        .find(|entry| entry.version == version)
        .map(|entry| entry.version)
        .ok_or_else(|| {
            format!("{EVAL_HARNESS_VERSION_ENV}={version} is not a harness version of this build")
        })
}

/// Resolve a session's stamped `harnessVersion` to its registry row. Unknown
/// versions fall back to the latest with a WARN (never fail a turn over a
/// stale or corrupt stamp).
pub(crate) fn resolve_entry(version: &str) -> &'static HarnessEntry {
    if let Some(e) = REGISTRY.iter().find(|e| e.version == version) {
        e
    } else {
        tracing::warn!(
            version = %version,
            latest = LATEST_VERSION,
            "unknown harness version; falling back to latest"
        );
        latest_entry()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A remote machine renders the `workspace_api` docs of the version its
    /// launch names, exactly as the local path resolves that stamp; absent
    /// or malformed is the legacy row, a newer unknown version the newest.
    #[test]
    fn launch_docs_follow_the_launch_harness_version() {
        let row = |v: Option<&str>| std::ptr::from_ref(launch_context(v));
        for entry in REGISTRY {
            assert_eq!(
                row(Some(entry.version)),
                std::ptr::from_ref(entry.context),
                "{}",
                entry.version
            );
        }
        let v3_9 = resolve_entry("3.9").context;
        let v3_10 = resolve_entry("3.10").context;
        assert!(!std::ptr::eq(v3_9, v3_10), "3.10 has its own context row");
        assert_eq!(row(Some("3.9")), std::ptr::from_ref(v3_9));
        assert_eq!(row(Some("3.10")), std::ptr::from_ref(v3_10));
        let legacy = std::ptr::from_ref(&CONTEXT_V1);
        for absent in [
            None,
            Some(""),
            Some("3"),
            Some("3.x"),
            Some("3.10.1"),
            Some("v3.10"),
            Some(" 3.10"),
        ] {
            assert_eq!(row(absent), legacy, "{absent:?}");
        }
        let newest = std::ptr::from_ref(REGISTRY[REGISTRY.len() - 1].context);
        assert_eq!(row(Some("3.99")), newest);
        assert_eq!(row(Some("99.0")), newest);
        assert_eq!(
            row(Some("0.5")),
            legacy,
            "an unknown older version is legacy"
        );
    }

    /// What the backend sends, the machine renders as the local path does:
    /// an empty or corrupt stamp gets the local fallback, not legacy text.
    #[test]
    fn a_launch_names_the_version_the_local_path_serves() {
        for stamp in REGISTRY
            .iter()
            .map(|e| e.version)
            .chain(["", "corrupt", "0.5"])
        {
            let sent = launch_harness_version(stamp);
            assert_eq!(
                std::ptr::from_ref(launch_context(Some(sent))),
                std::ptr::from_ref(resolve_entry(stamp).context),
                "{stamp:?}"
            );
        }
    }

    #[test]
    fn major_minor_compares_numerically() {
        assert!(parse_major_minor("3.9") < parse_major_minor("3.10"));
        assert_eq!(parse_major_minor("3.10"), Some((3, 10)));
        assert_eq!(parse_major_minor("+3.1"), None);
        assert_eq!(parse_major_minor("3."), None);
    }

    fn data_ptr(h: &'static dyn Harness) -> *const () {
        std::ptr::from_ref::<dyn Harness>(h).cast::<()>()
    }

    /// The harness types are unit structs, so pointer identity between two
    /// of them is vacuous (zero-sized statics may share an address). Tell
    /// versions apart by the one surface that differs between them.
    fn next_steps(h: &dyn Harness) -> String {
        h.suggested_next_steps_block(false)
    }

    /// The registry keys on the exact version string sessions are stamped
    /// with (intent-core's `CURRENT_HARNESS_VERSION`): the stamp and
    /// the resolved harness can never drift.
    #[test]
    fn registry_resolves_stamped_current_version() {
        let entry = resolve_entry(intent_core::CURRENT_HARNESS_VERSION);
        assert_eq!(entry.version, intent_core::CURRENT_HARNESS_VERSION);
        assert_eq!(
            REGISTRY[REGISTRY.len() - 1].version,
            intent_core::NEWEST_HARNESS_VERSION,
            "the current (or staged) version is the newest registry row"
        );
        let repository_guidance = resolve_entry("3.0");
        let previous = resolve_entry("2.10");
        assert_eq!(previous.version, "2.10");
        let member = |h: &dyn Harness| {
            h.host_member_sender_preamble(HostMemberSender {
                login: Some("same"),
                display_name: Some("Same Person"),
                principal_id: "person-1",
                identity: None,
            })
        };
        assert_eq!(member(entry.harness), member(previous.harness));
        assert_ne!(member(entry.harness), member(resolve_entry("2.8").harness));
        assert!(std::ptr::eq(
            repository_guidance.doctrine,
            previous.doctrine
        ));
        assert_eq!((entry.default_features)(), (previous.default_features)());
        assert_eq!(entry.feature_labels, previous.feature_labels);
        assert_eq!(next_steps(entry.harness), next_steps(&v2_4::V2_4));
        assert_ne!(next_steps(entry.harness), next_steps(&v2_3::V2_3));
        assert_ne!(next_steps(entry.harness), next_steps(&v1::V1));
    }

    /// 3.3 changes only the unknown/default-agent composition flag; text
    /// surfaces, specialists, feature defaults and every instruction body stay
    /// those of 3.2 (intent-hq/intent#5835). Pinned to 3.3 on purpose: it
    /// describes that release, not whichever version is current.
    #[test]
    fn registry_v3_3_only_flips_single_workspace_fallback() {
        let current = resolve_entry("3.3");
        let previous = resolve_entry("3.2");
        assert_eq!(current.version, "3.3");
        assert!(std::ptr::eq(
            data_ptr(current.harness),
            data_ptr(previous.harness)
        ));
        assert_eq!(current.doctrine.specialists, previous.doctrine.specialists);
        assert_eq!((current.default_features)(), (previous.default_features)());
        assert_eq!(current.feature_labels, previous.feature_labels);
        let (a, b) = (
            current.doctrine.instructions,
            previous.doctrine.instructions,
        );
        assert!(a.single_workspace_fallback);
        assert!(!b.single_workspace_fallback);
        assert_eq!(a.assistant, b.assistant);
        assert_eq!(a.common, b.common);
        assert_eq!(a.workspace, b.workspace);
        assert_eq!(a.workspace_agent, b.workspace_agent);
        let introduced = REGISTRY
            .iter()
            .position(|e| e.version == "3.3")
            .expect("3.3 registry row");
        for entry in &REGISTRY[..introduced] {
            assert!(
                !entry.doctrine.instructions.single_workspace_fallback,
                "{} must keep its creation-time composition",
                entry.version
            );
        }
    }

    /// A "1.0"-stamped session keeps resolving the v1 row (its original
    /// doctrine), and the v1↔v1.1 rows share text surfaces but differ in
    /// doctrine exactly where the rewrites landed.
    #[test]
    fn registry_pins_v1_sessions_to_v1_doctrine() {
        let v1_entry = resolve_entry("1.0");
        assert_eq!(v1_entry.version, "1.0");
        assert!(std::ptr::eq(
            v1_entry.doctrine.instructions,
            std::ptr::addr_of!(crate::instructions::V1)
        ));
        let v1_1_entry = resolve_entry("1.1");
        assert_eq!(v1_1_entry.version, "1.1");
        assert!(std::ptr::eq(
            v1_1_entry.doctrine.instructions,
            std::ptr::addr_of!(crate::instructions::V1_1)
        ));
        // Same Harness singleton (text surfaces unchanged) …
        assert!(std::ptr::eq(
            data_ptr(v1_entry.harness),
            data_ptr(v1_1_entry.harness)
        ));
        // … different common.md (the rewrites), identical specialist prompt
        // bodies and frontmatter modulo the picker-metadata keys the v1.1
        // copies additionally carry (role/teamAgents/icon).
        assert_ne!(
            v1_entry.doctrine.instructions.common,
            v1_1_entry.doctrine.instructions.common
        );
        assert_eq!(
            v1_entry.doctrine.specialists.len(),
            v1_1_entry.doctrine.specialists.len()
        );
        for ((id_a, content_a), (id_b, content_b)) in v1_entry
            .doctrine
            .specialists
            .iter()
            .zip(v1_1_entry.doctrine.specialists.iter())
        {
            assert_eq!(id_a, id_b);
            let (mut fm_a, body_a) = crate::specialists::parse_frontmatter(content_a);
            let (mut fm_b, body_b) = crate::specialists::parse_frontmatter(content_b);
            assert_eq!(body_a, body_b, "specialist {id_a} body diverged");
            for key in crate::specialists::PICKER_METADATA_KEYS {
                fm_a.remove(*key);
                fm_b.remove(*key);
            }
            assert_eq!(
                fm_a, fm_b,
                "specialist {id_a} frontmatter diverged beyond the picker-metadata keys"
            );
        }
    }

    #[test]
    fn registry_unknown_version_falls_back_to_latest() {
        assert!(std::ptr::eq(
            data_ptr(resolve_entry("v999").harness),
            data_ptr(latest())
        ));
        assert!(std::ptr::eq(
            data_ptr(resolve_entry("").harness),
            data_ptr(latest())
        ));
    }

    #[test]
    fn eval_stamp_needs_eval_mode_and_a_registered_version() {
        assert_eq!(eval_stamp(None, None), Ok(LATEST_VERSION));
        assert_eq!(eval_stamp(Some("1"), None), Ok(LATEST_VERSION));
        assert_eq!(eval_stamp(Some("1"), Some(" ")), Ok(LATEST_VERSION));
        for mode in [None, Some("0"), Some("true"), Some("")] {
            assert_eq!(
                eval_stamp(mode, Some("3.8")),
                Ok(LATEST_VERSION),
                "{mode:?}"
            );
            assert_eq!(
                eval_stamp(mode, Some("9.9")),
                Ok(LATEST_VERSION),
                "{mode:?}"
            );
        }
        assert_eq!(eval_stamp(Some("1"), Some("3.8")), Ok("3.8"));
        assert_eq!(
            eval_stamp(Some("1"), Some(intent_core::NEWEST_HARNESS_VERSION)),
            Ok(intent_core::NEWEST_HARNESS_VERSION)
        );
        for unknown in ["9.9", "v3.8", "3.8.0"] {
            let error = eval_stamp(Some("1"), Some(unknown)).unwrap_err();
            assert!(error.contains(unknown), "{error}");
        }
    }

    /// A staged version is registered, and the stamp of new sessions stays
    /// the current one.
    #[test]
    fn staged_version_is_registered_but_not_stamped() {
        assert_eq!(
            REGISTRY.last().map(|entry| entry.version),
            Some(intent_core::NEWEST_HARNESS_VERSION)
        );
        if let Some(staged) = intent_core::STAGED_HARNESS_VERSION {
            assert_ne!(LATEST_VERSION, staged);
            assert_eq!(resolve_entry(staged).version, staged);
        }
    }

    #[test]
    fn latest_is_current_harness_version() {
        assert_eq!(LATEST_VERSION, intent_core::CURRENT_HARNESS_VERSION);
        assert_eq!(latest_entry().version, LATEST_VERSION);
        assert_eq!(next_steps(latest()), next_steps(&v2_4::V2_4));
        assert_ne!(next_steps(latest()), next_steps(&v1::V1));
    }

    /// Every registry row is coherent: unique version keys, a doctrine whose
    /// instruction set and specialist bundle are wired, and non-empty feature
    /// labels.
    #[test]
    fn registry_rows_are_coherent() {
        let mut seen = std::collections::HashSet::new();
        for entry in REGISTRY {
            assert!(seen.insert(entry.version), "duplicate: {}", entry.version);
            assert!(!entry.doctrine.specialists.is_empty());
            assert!(!entry.doctrine.instructions.common.is_empty());
            assert!(!entry.feature_labels.is_empty());
            let _ = (entry.default_features)();
        }
    }

    /// Every version intent-core admits to repository guidance has its own
    /// registry row, so an admitted session never runs on the unknown-version
    /// fallback doctrine.
    #[test]
    fn guidance_admitted_versions_have_exact_registry_rows() {
        for version in intent_core::REPOSITORY_GUIDANCE_HARNESS_VERSIONS {
            assert!(
                REGISTRY.iter().any(|e| e.version == *version),
                "no harness registry row for admitted version {version}"
            );
        }
    }

    /// The v2 registry row selects new doctrine while v1 and v1.1 remain available.
    #[test]
    fn v2_selects_new_doctrine_without_changing_v1() {
        assert_eq!(
            resolve_entry("1.0").doctrine.instructions.common,
            v1::ENTRY.doctrine.instructions.common
        );
        assert_eq!(
            resolve_entry("2.0").doctrine.instructions.common,
            crate::instructions::V2.common
        );
        assert_eq!(
            resolve_entry("1.1").doctrine.instructions.common,
            crate::instructions::V1_1.common
        );
        assert_ne!(
            resolve_entry("1.1").doctrine.instructions.common,
            resolve_entry("2.0").doctrine.instructions.common
        );
    }

    #[test]
    fn v2_1_adds_specialist_without_changing_v2_doctrine() {
        let v2 = resolve_entry("2.0");
        let v2_1 = resolve_entry("2.1");
        assert!(std::ptr::eq(
            v2.doctrine.instructions,
            v2_1.doctrine.instructions
        ));
        assert_eq!(
            v2.doctrine.specialists,
            crate::specialists::EMBEDDED_BUNDLED_V1_1
        );
        assert_eq!(
            v2_1.doctrine.specialists,
            crate::specialists::EMBEDDED_BUNDLED_V2_1
        );
    }

    /// v2.2 swaps only the two workspace instruction bodies; the specialist
    /// bundle, text surfaces, and every other instruction body are v2.1's.
    #[test]
    fn v2_2_rewrites_only_workspace_status_guidance() {
        let v2_1 = resolve_entry("2.1");
        let v2_2 = resolve_entry("2.2");
        assert_eq!(v2_1.doctrine.specialists, v2_2.doctrine.specialists);
        let (a, b) = (v2_1.doctrine.instructions, v2_2.doctrine.instructions);
        assert_ne!(a.workspace, b.workspace);
        assert_ne!(a.workspace_agent, b.workspace_agent);
        assert_eq!(a.chat, b.chat);
        assert_eq!(a.common, b.common);
        assert_eq!(a.debug, b.debug);
        assert_eq!(a.setup_script_generator, b.setup_script_generator);
        assert_eq!(a.task_breakdown, b.task_breakdown);
        assert_eq!(a.task_debug, b.task_debug);
        assert_eq!(a.task_focused, b.task_focused);
        assert_eq!(a.task_loop, b.task_loop);
        assert_eq!(a.ralph_loop, b.ralph_loop);
        assert_eq!(a.notes_system_guide, b.notes_system_guide);
        assert_eq!(a.code_review, b.code_review);
        assert_eq!(a.code_walkthrough, b.code_walkthrough);
        assert_eq!(a.commit_message, b.commit_message);
        assert_eq!(a.pr_description, b.pr_description);
    }

    /// v2.3 keeps v2.2's doctrine (instructions + specialists) byte-for-byte
    /// and swaps only the text-surface implementation, so the diff is exactly
    /// the reworded suggested-next-steps block.
    #[test]
    fn v2_3_rewords_only_suggested_next_steps() {
        let v2_2 = resolve_entry("2.2");
        let v2_3 = resolve_entry("2.3");
        assert_eq!(v2_2.doctrine.specialists, v2_3.doctrine.specialists);
        assert!(std::ptr::eq(
            v2_2.doctrine.instructions,
            v2_3.doctrine.instructions
        ));
        assert_eq!(next_steps(v2_2.harness), next_steps(&v1::V1));
        assert_eq!(next_steps(v2_3.harness), next_steps(&v2_3::V2_3));
        for auto_commit in [false, true] {
            assert_ne!(
                v2_2.harness.suggested_next_steps_block(auto_commit),
                v2_3.harness.suggested_next_steps_block(auto_commit)
            );
        }
        assert_eq!(
            v2_2.harness.ask_questions_block(),
            v2_3.harness.ask_questions_block()
        );
        assert_eq!(
            v2_2.harness.commit_policy_clause(),
            v2_3.harness.commit_policy_clause()
        );
    }

    /// v2.4 keeps v2.3's doctrine byte-for-byte and swaps only the
    /// text-surface implementation, so the diff is exactly the extended
    /// suggested-next-steps block (markdown-link guidance).
    #[test]
    fn v2_4_extends_only_suggested_next_steps() {
        let v2_3 = resolve_entry("2.3");
        let v2_4 = resolve_entry("2.4");
        assert_eq!(v2_3.doctrine.specialists, v2_4.doctrine.specialists);
        assert!(std::ptr::eq(
            v2_3.doctrine.instructions,
            v2_4.doctrine.instructions
        ));
        assert_eq!(next_steps(v2_4.harness), next_steps(&v2_4::V2_4));
        for auto_commit in [false, true] {
            assert_ne!(
                v2_3.harness.suggested_next_steps_block(auto_commit),
                v2_4.harness.suggested_next_steps_block(auto_commit)
            );
        }
        assert!(next_steps(v2_4.harness).contains("[label](url)"));
        assert!(!next_steps(v2_3.harness).contains("[label](url)"));
        assert_eq!(
            v2_3.harness.ask_questions_block(),
            v2_4.harness.ask_questions_block()
        );
        assert_eq!(
            v2_3.harness.commit_policy_clause(),
            v2_4.harness.commit_policy_clause()
        );
    }

    #[test]
    fn v2_5_versions_only_pr_context_specialists() {
        let v2_4 = resolve_entry("2.4");
        let v2_5 = resolve_entry("2.5");
        assert!(std::ptr::eq(
            v2_4.doctrine.instructions,
            v2_5.doctrine.instructions
        ));
        assert_eq!(next_steps(v2_4.harness), next_steps(v2_5.harness));
        assert_eq!((v2_4.default_features)(), (v2_5.default_features)());
        assert_eq!(v2_4.feature_labels, v2_5.feature_labels);
        assert_eq!(
            v2_5.doctrine.specialists,
            crate::specialists::EMBEDDED_BUNDLED_V2_5
        );
        assert_eq!(
            v2_4.doctrine.specialists.len(),
            v2_5.doctrine.specialists.len()
        );
        for ((old_id, old_content), (new_id, new_content)) in v2_4
            .doctrine
            .specialists
            .iter()
            .zip(v2_5.doctrine.specialists.iter())
        {
            assert_eq!(old_id, new_id);
            if matches!(*old_id, "implementor" | "spec-writer" | "verifier") {
                assert_ne!(old_content, new_content, "{old_id} must be versioned");
            } else {
                assert_eq!(old_content, new_content, "{old_id} must not change");
            }
        }
    }
}
