//! Harness **v1**: the original post-#2457 text set, byte-pinned by
//! `crate::v1_goldens` and `agent_manager::v1_turn_envelope_goldens`. Every
//! string here was moved verbatim from `rules.rs` / `agent_manager.rs` /
//! `lib.rs` / `agent_ops.rs` (H5 byte-neutral refactor); any edit MUST fail
//! the goldens and force a deliberate new-version decision instead.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;

use intent_core::events::{AGENT_DELETED, AGENT_FAILED, AGENT_IDLE, AGENT_RETIRED};
use intent_core::TaskStatus;

use super::{ChildSettlementParams, Doctrine, Harness, HarnessEntry, TurnEnvelopeParams};
use crate::agent_ops::ready_delta::{UnblockedReason, UnblockedTask};
use crate::pr_monitor::PrMonitorSnapshot;

/// The v1 harness singleton.
pub(crate) struct V1;

/// v1's bundled doctrine: the `resources/agent-instructions/v1/` instruction
/// set and the `resources/specialists/v1/` embedded specialist bundle.
static DOCTRINE: Doctrine = Doctrine {
    instructions: &crate::instructions::V1,
    specialists: crate::specialists::EMBEDDED_BUNDLED_V1,
};

/// The v1 registry row. `version` is the stamped `"1.0"` every pre-1.1
/// session carries (and the migration-0096 backfill value); the feature
/// defaults are the `[agentFeatures]` defaults this doctrine was written
/// against (all on), used to gate legacy NULL-snapshot sessions the way a
/// live read would have when v1 was current.
pub(crate) static ENTRY: HarnessEntry = HarnessEntry {
    version: "1.0",
    harness: &V1,
    doctrine: &DOCTRINE,
    context: &super::CONTEXT_V1,
    default_features: intent_core::settings_file::AgentFeaturesSettings::default,
    feature_labels: FEATURE_LABELS,
};

/// Human-readable labels for every `agentFeatures` toggle v1 knows about.
/// Shared with later harness versions, whose feature surface is unchanged.
pub(crate) const FEATURE_LABELS: &[(&str, &str)] = &[
    ("backgroundHooks", "Background hooks (ws.hook.*)"),
    ("hostExec", "Host command execution (ws.host.exec)"),
    ("scripts", "Saved scripts (ws.script.*)"),
    ("terminalAccess", "Terminal read access (ws.terminal.*)"),
    ("browserAutomation", "Browser automation (ws.browser.*)"),
    ("desktopControl", "Desktop control (ws.desktop.*)"),
    ("richChatBlocks", "Rich chat block guidance"),
    (
        "structuredQuestions",
        "Structured questions (ws.app.question.ask)",
    ),
    ("secretRequests", "Secret requests (ws.secret.*)"),
    (
        "attentionRequests",
        "Attention requests (reportBlocker / requestDiscussion)",
    ),
    ("stateSnapshot", "Per-turn state snapshot line"),
    ("prMonitor", "Centralized PR monitoring (ws.pr.monitor)"),
    ("taskGraph", "Task-graph workflow teaching"),
];

/// The `\n\n---\n\n` separator every assembled-prompt layer is joined with.
const LAYER_SEPARATOR: &str = "\n\n---\n\n";

/// Stable prefix of the rendered unblocked section, used by the delivery
/// paths as an idempotency guard (a requeued entry whose content already
/// carries a section is never re-annotated — same contract as the
/// dequeue-wait note).
pub(crate) const UNBLOCKED_SECTION_PREFIX: &str = "Tasks now unblocked by";

/// Stable prefix of [`Harness::stale_redrive_note`], used to keep the
/// annotation idempotent when a stale entry is requeued and redriven again.
pub(crate) const STALE_REDRIVE_NOTE_PREFIX: &str =
    "[SYSTEM NOTE] This message was queued before you completed";

/// Stable prefix of [`Harness::dequeue_wait_note`], used to keep the
/// annotation idempotent when an already-annotated entry is requeued and
/// drained again. Distinct from [`STALE_REDRIVE_NOTE_PREFIX`] ("…queued
/// before you completed"), so the two checks never shadow each other.
pub(crate) const DEQUEUE_WAIT_NOTE_PREFIX: &str = "[SYSTEM NOTE] This message was queued at";

/// Stable prefix of [`Harness::preemption_attribution_note`], asserted by the
/// goldens. NOT the annotation skip condition: the guard exact-matches the
/// whole trailing note, so a body quoting this prefix still gets the note.
pub(crate) const PREEMPTION_ATTRIBUTION_NOTE_PREFIX: &str =
    "[SYSTEM NOTE] This message interrupted your previous turn.";

/// Stable prefix of [`Harness::a2a_sender_note`], asserted by the goldens
/// as the contract the FE's header-strip regex keys on. NOT the annotation
/// skip condition: the idempotency guard rebuilds the exact header from the
/// entry's stamped attribution and compares byte-for-byte, so a
/// caller-authored lookalike prefix cannot suppress the genuine header
/// (spoof resistance).
#[cfg(test)]
pub(crate) const A2A_SENDER_NOTE_PREFIX: &str = "[MESSAGE FROM AGENT";

/// Stable prefix of [`Harness::collaborator_sender_preamble`], asserted by
/// the goldens. Like [`A2A_SENDER_NOTE_PREFIX`] it is NOT the annotation
/// skip condition: the guard rebuilds the exact preamble from the bound
/// caller's principal row and compares byte-for-byte.
#[cfg(test)]
pub(crate) const COLLABORATOR_SENDER_PREAMBLE_PREFIX: &str = "Message from ";

/// Collapse control characters in a caller-visible display string to single
/// spaces and drop a string that sanitizes to empty, so a hostile name
/// cannot inject header-like lines into a single-line note.
pub(super) fn single_line_name(name: Option<&str>) -> Option<String> {
    name.map(|n| {
        n.chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect::<String>()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    })
    .filter(|n| !n.is_empty())
}

/// Cap (in chars) on the `[hook logs]` section appended to dispatch/evict
/// wakes.
pub const HOOK_WAKE_LOGS_CAP: usize = 2048;

/// `{name} ({id})` display label for a settling child, falling back to the
/// bare id when no name resolved.
fn child_label(params: &ChildSettlementParams<'_>) -> String {
    params.agent_name.map_or_else(
        || params.child_id.to_string(),
        |name| format!("{name} ({})", params.child_id),
    )
}

/// The settlement verb for a child completion event type.
fn settlement_kind(event_type: &str) -> &str {
    match event_type {
        AGENT_IDLE => "completed",
        AGENT_FAILED => "failed",
        AGENT_DELETED => "was deleted",
        AGENT_RETIRED => "retired",
        other => other,
    }
}

/// The monorepo#1016 stall tail shared by the completion wake and the group
/// child line.
fn stall_suffix_text(task_title: &str, task_status: &str) -> String {
    format!(
        " No completion report and assigned task \"{task_title}\" is still {task_status} — the \
         agent may have stalled rather than finished (monorepo#1016). Consider \
         ws.agent.wakeOrCreate to resume it."
    )
}

/// The relationship label for a watch-delivered wake
/// (intent-hq/monorepo#3906): "Child agent" only when the settling agent is
/// a genuine child of the recipient; any other watched agent (a top-level
/// peer, a non-child send target) is a "Watched agent".
fn relationship_label(child_of_recipient: bool) -> &'static str {
    if child_of_recipient {
        "Child agent"
    } else {
        "Watched agent"
    }
}

/// The kind-flavored attention verb (`requests a discussion` / `reports a
/// blocker`) shared by the parent and watcher attention wakes.
fn attention_verb(kind: &str) -> &str {
    if kind == "blocker" {
        "reports a blocker"
    } else {
        "requests a discussion"
    }
}

/// One line per open PR that newly edits this PR's files (most shared files
/// first, at most [`super::review_wake::OVERLAPS_SHOWN`], then a count).
/// Only PRs new against a known set report: an ending overlap is quiet.
fn diff_overlapping_prs(old: &PrMonitorSnapshot, new: &PrMonitorSnapshot) -> Vec<String> {
    let (Some(before), Some(after)) = (&old.overlapping_prs, &new.overlapping_prs) else {
        return Vec::new();
    };
    let added: Vec<_> = after
        .iter()
        .filter(|o| !before.iter().any(|b| b.number == o.number))
        .collect();
    let shown = super::review_wake::OVERLAPS_SHOWN;
    let mut lines: Vec<String> = added
        .iter()
        .take(shown)
        .map(|o| {
            let queue = if o.is_in_merge_queue == Some(true) {
                match o.merge_queue_position.filter(|&p| p > 0) {
                    Some(pos) => format!(" (in merge queue at position {pos})"),
                    None => " (in merge queue)".to_string(),
                }
            } else {
                String::new()
            };
            format!(
                "new overlapping open PR #{}{queue} also edits {} file{} this PR edits — rebase \
                 onto it, coordinate, or wait before enqueueing",
                o.number,
                o.shared_files,
                if o.shared_files == 1 { "" } else { "s" }
            )
        })
        .collect();
    if added.len() > shown {
        lines.push(format!(
            "+{} more new overlapping open PRs",
            added.len() - shown
        ));
    }
    lines
}

/// Per-reviewer review changes (intentd#2605: a repeated `changes
/// requested` left the decision and counts unchanged, so no wake fired).
/// Reported only when BOTH snapshots carry `latestReviews`, so a baseline
/// persisted before the field existed is adopted silently. Two lines:
/// a reviewer's latest review identity moved ("new review"), and an
/// approve / changes-requested review is now known to be on an older
/// commit and was not already reported so ("older commit"; a baseline whose
/// head was unknown counts as not yet reported).
fn diff_latest_reviews(old: &PrMonitorSnapshot, new: &PrMonitorSnapshot) -> Vec<String> {
    let (Some(before), Some(after)) = (
        old.requirements.approvals.latest_reviews.as_ref(),
        new.requirements.approvals.latest_reviews.as_ref(),
    ) else {
        return Vec::new();
    };
    let short = |sha: &str| -> String { sha.chars().take(8).collect() };
    let head = new.head_sha.as_deref().filter(|h| !h.is_empty());
    let mut changes = Vec::new();
    // Oldest first, so a wake reads chronologically.
    for review in after.iter().rev() {
        let prior = before.iter().find(|b| b.reviewer == review.reviewer);
        let state = review.state.replace('_', " ");
        if prior.is_none_or(|p| p.identity() != review.identity()) {
            let place = match (review.commit_sha.as_deref(), review.on_current_head) {
                (Some(commit), Some(true)) => format!(" on {} (current head)", short(commit)),
                (Some(commit), Some(false)) => format!(
                    " on {} (older commit; head is {})",
                    short(commit),
                    head.map_or_else(|| "unknown".to_string(), short)
                ),
                (Some(commit), None) => format!(" on {}", short(commit)),
                (None, _) => String::new(),
            };
            changes.push(format!(
                "new review from {}: {state}{place}",
                review.reviewer
            ));
        } else if matches!(review.state.as_str(), "approved" | "changes_requested")
            && review.on_current_head == Some(false)
            && prior.is_some_and(|p| p.on_current_head != Some(false))
        {
            if let (Some(commit), Some(head)) = (review.commit_sha.as_deref(), head) {
                changes.push(format!(
                    "{}'s latest review ({state}) is on an older commit {}; head is {}",
                    review.reviewer,
                    short(commit),
                    short(head)
                ));
            }
        }
    }
    changes
}

fn describe_opt<T: std::fmt::Display>(v: Option<T>) -> String {
    v.map_or_else(|| "unknown".to_string(), |v| v.to_string())
}

fn signed(delta: i64) -> String {
    if delta > 0 {
        format!("+{delta}")
    } else {
        delta.to_string()
    }
}

fn plural(n: i64) -> &'static str {
    if n == 1 {
        ""
    } else {
        "s"
    }
}

/// Per-check state transitions between two snapshots: added, removed, and
/// state-changed checks, plus a required-flag flip when both sides know that
/// name's required flag, independently of uncertainty for other check names.
///
/// Normal success transitions are suppressed: a check going `pending` →
/// `passed` or `skipped`, or appearing already green or skipped, is expected progress rather than a
/// reportable change — the suite-completion summary in
/// [`V1::pr_diff_lines`] covers the "everything finished" moment. A
/// `failed` → `passed` recovery IS reported, since it resolves a previously
/// reported failure.
fn diff_checks(old: &PrMonitorSnapshot, new: &PrMonitorSnapshot) -> Vec<String> {
    if (old.checks_seed_pending && old.head_sha == new.head_sha) || new.checks_unobserved {
        return Vec::new();
    }
    let (o, n) = (&old.requirements.checks, &new.requirements.checks);
    let old_required = old.known_required_checks();
    let new_required = new.known_required_checks();
    let by_name = |items: &[crate::pr_ops::MergeRequirementCheck]| {
        items
            .iter()
            .map(|c| (c.name.clone(), c.clone()))
            .collect::<HashMap<_, _>>()
    };
    let before = by_name(&o.items);
    let mut changes = Vec::new();
    for check in &n.items {
        match before.get(&check.name) {
            None => {
                if !matches!(check.status.as_str(), "passed" | "skipped") {
                    changes.push(format!("check started: {} ({})", check.name, check.status));
                }
            }
            Some(prev) => {
                if prev.status != check.status
                    && !(matches!(check.status.as_str(), "passed" | "skipped")
                        && prev.status == "pending")
                {
                    changes.push(format!(
                        "check {}: {} → {}",
                        check.name, prev.status, check.status
                    ));
                }
                if prev.status == "failed"
                    && check.status == "failed"
                    && crate::pr_ops::is_new_check_run(
                        old.check_run_link(prev),
                        new.check_run_link(check),
                    )
                {
                    changes.push(format!(
                        "check {} is still failing on a new run",
                        check.name
                    ));
                }
                if old_required.contains(&check.name)
                    && new_required.contains(&check.name)
                    && prev.required != check.required
                {
                    changes.push(format!(
                        "check {} is {} required to merge",
                        check.name,
                        if check.required { "now" } else { "no longer" }
                    ));
                }
            }
        }
    }
    let after: HashSet<&str> = n.items.iter().map(|c| c.name.as_str()).collect();
    for check in &o.items {
        if !after.contains(check.name.as_str()) {
            changes.push(format!("check removed: {}", check.name));
        }
    }
    changes
}

/// Fallback phrasing for the workspace-naming nudge when the provider's MCP
/// tool naming convention is unknown (or its workspace-MCP wiring hasn't
/// landed yet).
pub(crate) const GENERIC_NAMING_TOOL_REFERENCE: &str =
    "the `set_workspace_title` tool from the workspace MCP server";
pub(crate) const GENERIC_AGENT_NAMING_TOOL_REFERENCE: &str =
    "the `workspace_api` tool from the workspace MCP server";

impl Harness for V1 {
    fn join_prompt_layers(&self, parts: &[String]) -> String {
        parts.join(LAYER_SEPARATOR)
    }

    fn user_rules_wrapper(&self, content: &str, source: &str) -> String {
        format!(
            "## User Rules & Guidelines\n\nThe following rules and guidelines have been configured for this project. Please follow these conventions and best practices:\n\n```\n{content}\n```\n\nThese rules are loaded from: {source}"
        )
    }

    fn rtk_instruction_line(&self, subcommands: &[String]) -> String {
        format!(
            "Prefix these commands with rtk for compressed, LLM-friendly output: {}",
            subcommands.join(", ")
        )
    }

    fn specialist_role_section(&self, behavior_prompt: &str) -> String {
        format!(
            "# Your Specialist Role\n\n<specialist_role>\n{behavior_prompt}\n</specialist_role>\n\n\
             The instructions in <specialist_role> define your primary function. \
             Prioritize them above general guidance."
        )
    }

    fn commit_policy_clause(&self) -> String {
        "## Commit Policy\n\n\
         Commit through `ws.git.commit` — never run `git commit` yourself \
         unless the user explicitly asks for a git workflow that \
         `ws.git.commit` cannot express (e.g. multiple scoped commits on a \
         branch). You may commit when it makes sense for the work; the system \
         may also automatically commit any remaining changes when your turn \
         ends."
            .to_string()
    }

    fn role_reminder_footer(&self, name: &str, reminder: Option<&str>) -> String {
        let reminder = reminder.unwrap_or("Follow the instructions in <specialist_role> above.");
        format!("## Role Reminder\n\nYou are a {name}. {reminder}")
    }

    fn ask_questions_block(&self) -> String {
        "## Asking the User Questions\n\n\
         When requirements are ambiguous or a decision needs user input, ask \
         structured clarifying questions with `ws.app.question.ask` via the \
         `workspace_api` tool instead of burying questions in prose. Call it once \
         per question with 2-4 options; do not add an \"Other\" option — a \
         free-form answer is always offered automatically. Ask all your \
         questions, then end the turn: questions are presented when your turn \
         ends, and the answers arrive in the next user message."
            .to_string()
    }

    fn suggested_next_steps_block(&self, effective_auto_commit: bool) -> String {
        let example_second_line = if effective_auto_commit {
            "Check the changes in the diff view."
        } else {
            "Review changes before committing."
        };
        let auto_commit_clause = if effective_auto_commit {
            " Auto-commit is enabled; do not include prompts about committing or reviewing changes before committing."
        } else {
            ""
        };
        format!(
            "## Suggested Next Steps\n\n\
             At the end of your response, offer the user clear next actions as a \
             `<!-- suggested-prompts ... -->` HTML comment block:\n\n\
             ```\n\
             <!-- suggested-prompts\n\
             Run the tests to verify the implementation.\n\
             {example_second_line}\n\
             -->\n\
             ```\n\n\
             Write 2–4 prompts, each a short directive sentence phrased as \
             something the user might say next.{auto_commit_clause}"
        )
    }

    fn first_turn_prepend_block(&self, prompt: &str) -> String {
        format!("<system>\n{prompt}\n</system>")
    }

    fn snapshot_line(&self, json: &str) -> String {
        format!("current ws.agent.snapshot() => {json}")
    }

    fn naming_tool_reference(&self, provider_id: &str) -> &'static str {
        // Providers affix the MCP server name differently: auggie exposes
        // `<tool>_<server>` (trailing suffix), opencode exposes
        // `<server>_<tool>` (leading prefix; confirmed against captured
        // opencode 1.18.3 traffic). Every other provider gets the generic
        // fallback phrasing.
        match provider_id {
            "auggie" => "the `set_workspace_title_workspace-mcp` tool",
            "opencode" => "the `workspace-mcp_set_workspace_title` tool",
            _ => GENERIC_NAMING_TOOL_REFERENCE,
        }
    }

    fn agent_naming_tool_reference(&self, provider_id: &str) -> &'static str {
        match provider_id {
            "auggie" => "the `workspace_api_workspace-mcp` tool",
            "opencode" => "the `workspace-mcp_workspace_api` tool",
            _ => GENERIC_AGENT_NAMING_TOOL_REFERENCE,
        }
    }

    fn naming_nudge(
        &self,
        agent_tool_reference: Option<&str>,
        workspace_tool_reference: Option<&str>,
    ) -> String {
        let mut instructions = Vec::new();
        if let Some(tool_reference) = agent_tool_reference {
            instructions.push(format!(
                "This agent still has a generated name. Early in your first turn, call \
                 `ws.workspace.setAgentName` through {tool_reference} with a short 1–5 word \
                 task-specific name. Do this independently of workspace title naming and in \
                 parallel with information-gathering."
            ));
        }
        if let Some(tool_reference) = workspace_tool_reference {
            instructions.push(format!(
                "This workspace needs a title. As your first action, call {tool_reference} with a short 3\u{2013}5 word sentence-case title describing the task. This can be called in parallel with information-gathering."
            ));
        }
        format!("<system>\n{}\n</system>", instructions.join("\n"))
    }

    fn role_reminder_prefix(&self, name: &str, reminder: &str) -> String {
        format!("[Role Reminder: You are a {name}. {reminder}]")
    }

    fn setup_in_progress_notice(&self, terminal_name: &str) -> String {
        format!(
            "[System: workspace setup is still running — the setup script is executing in the \
             \"{terminal_name}\" terminal. Worktree contents (submodules, tooling, generated \
             files) are provisional while ws.workspace.details().setupStatus.state is \
             \"pending\" or \"running\". Do not diagnose missing files or tools as bugs yet: \
             wait with a self-checking background hook (ws.hook.schedule) that reads \
             ws.workspace.details().setupStatus and dispatches as soon as state is anything \
             other than \"pending\" or \"running\" (\"completed\", \"failed\", \"skipped\", or \
             \"unknown\"), then re-check the worktree.]"
        )
    }

    fn setup_failed_notice(&self, exit_code: Option<u32>, terminal_name: &str) -> String {
        let outcome = match exit_code {
            Some(code) => format!("the setup script exited with code {code}"),
            None => "the setup script failed before it exited (no exit code)".to_string(),
        };
        format!(
            "[System: workspace setup failed — {outcome}. Its output is in the \
             \"{terminal_name}\" terminal (ws.terminal.list / ws.terminal.readOutput). The \
             worktree may be missing submodules or tooling: read that output before \
             diagnosing missing files, and tell the user setup needs attention.]"
        )
    }

    fn compose_turn_prompt(&self, params: &TurnEnvelopeParams<'_>) -> String {
        // Inside-out layering, `\n\n` joins: body ← role reminder ← naming
        // nudge ← Context block ← setup notice ← snapshot line ←
        // FirstTurnPrepend.
        let prompt_text = match params.role_reminder {
            Some(r) => format!("{r}\n\n{}", params.body),
            None => params.body.to_string(),
        };
        let prompt_text = match params.naming_nudge {
            Some(sys) => format!("{sys}\n\n{prompt_text}"),
            None => prompt_text,
        };
        let prompt_text = match params.stdin_context {
            Some(ctx) => format!("Context:\n{ctx}\n\n---\n\n{prompt_text}"),
            None => prompt_text,
        };
        let prompt_text = match params.setup_notice {
            Some(notice) => format!("{notice}\n\n{prompt_text}"),
            None => prompt_text,
        };
        let prompt_text = match params.snapshot_line {
            Some(line) => format!("{line}\n\n{prompt_text}"),
            None => prompt_text,
        };
        match params.first_turn_prepend {
            Some(sys) => format!("{sys}\n\n{prompt_text}"),
            None => prompt_text,
        }
    }

    fn stale_redrive_note(&self, report_timestamp: &str) -> String {
        format!(
            "[SYSTEM NOTE] This message was queued before you completed; your completion report \
             was already delivered to your parent at {report_timestamp}. Only call reportToParent \
             again if this message materially changes the outcome — do not re-send the same report."
        )
    }

    fn dequeue_wait_note(&self, queued_at: &str, waited: &str) -> String {
        format!(
            "[SYSTEM NOTE] This message was queued at {queued_at} and waited {waited} before delivery."
        )
    }

    fn a2a_sender_note(&self, name: Option<&str>, agent_id: &str) -> String {
        // The header MUST stay single-line (the FE strips it with a
        // single-line regex, and the exact-match idempotency guard keys on
        // it): collapse newlines/control chars in the display name to
        // single spaces so a hostile agent name cannot inject header-like
        // lines, and drop a name that sanitizes to empty.
        match single_line_name(name) {
            Some(name) => format!("[MESSAGE FROM AGENT {name} ({agent_id})]"),
            None => format!("[MESSAGE FROM AGENT ({agent_id})]"),
        }
    }

    fn preemption_attribution_note(&self) -> String {
        format!(
            "{PREEMPTION_ATTRIBUTION_NOTE_PREFIX} Any \"interrupted by user\" text, or tool-use \
             rejection telling you to stop and wait for the user, just before this message was \
             caused by this message's delivery, not by the user. Do not wait for the user because \
             of it: act on this message, and re-run an interrupted tool call if it is still needed."
        )
    }

    fn collaborator_sender_preamble(
        &self,
        login: Option<&str>,
        display_name: Option<&str>,
        principal_id: &str,
    ) -> String {
        // Single-line for the same reasons as `a2a_sender_note`: the
        // exact-match idempotency guard keys on it and a client may strip
        // it with a single-line pattern.
        let who = match (single_line_name(login), single_line_name(display_name)) {
            (Some(login), Some(name)) => format!("@{login} ({name})"),
            (Some(login), None) => format!("@{login}"),
            (None, Some(name)) => name,
            (None, None) => format!("principal {principal_id}"),
        };
        format!(
            "Message from {who}, a collaborator (guest) of this workspace — not the workspace owner."
        )
    }

    fn wait_duration(&self, secs: i64) -> String {
        let secs = secs.max(0);
        let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
        if h > 0 {
            format!("{h}h {m}m")
        } else if m > 0 {
            format!("{m}m {s}s")
        } else {
            format!("{s}s")
        }
    }

    fn idle_timeout_warning(&self, window: &str) -> String {
        format!(
            "[SYSTEM WARNING] Your turn exceeded the inactivity timeout ({window}s of silence) \
             and was interrupted. If you were waiting on something external, schedule a \
             `ws.hook.schedule` background hook to watch the condition and end your turn instead \
             of blocking — the hook's wake message resumes you. Assess where you left off and \
             continue the work."
        )
    }

    fn truncation_redrive_nudge(&self) -> String {
        "[SYSTEM NOTE] Automatic redrive (monorepo#2863): your last turn appears truncated — \
         it ended after a sustained period of silence without completing your assigned task. \
         Assess where you left off and continue the work."
            .to_string()
    }

    fn empty_wake_redrive_nudge(&self) -> String {
        "[SYSTEM NOTE] Automatic recovery (monorepo#3262): your previous turn ended \
         unexpectedly mid-response, and the follow-up wake produced no output. Assess where \
         you left off and continue the work; if the work is already complete, say so \
         explicitly."
            .to_string()
    }

    fn empty_wake_attention_reason(&self) -> String {
        "Turn ended unexpectedly: the last turn stopped mid-response and the automatic \
         recovery wake produced no output. The agent is idle and needs a fresh message to \
         continue."
            .to_string()
    }

    fn note_reference_notice(
        &self,
        title: &str,
        id: &str,
        image_urls: &[String],
        omitted: usize,
    ) -> String {
        let (title, id) = (notice_field(title), notice_field(id));
        let mut notice = format!(
            "[Note in context: \"{title}\" (ID: {id}). Its content is NOT inlined in this \
             message; read it with ws.note.read(\"{id}\")."
        );
        if !image_urls.is_empty() {
            let total = image_urls.len() + omitted;
            let _ = write!(
                notice,
                " It embeds {total} image(s), also NOT inlined; view one with \
                 ws.note.readAsset(\"<url>\"):"
            );
            for url in image_urls {
                let _ = write!(notice, "\n- {url}");
            }
            if omitted > 0 {
                let _ = write!(
                    notice,
                    "\n- …and {omitted} more (listed in the note content)"
                );
            }
        }
        notice.push(']');
        notice
    }

    fn attachment_reference_notice(
        &self,
        name: &str,
        mime: Option<&str>,
        size: Option<u64>,
        id: &str,
    ) -> String {
        let mime_note = mime.map(|m| format!(", type {m}")).unwrap_or_default();
        let size_note = size.map(|s| format!(", {s} bytes")).unwrap_or_default();
        format!(
            "[Attachment: \"{name}\"{mime_note}{size_note} — attachmentId: {id}. The \
             file is NOT inlined in this message. Call \
             ws.file.getAttachment(\"{id}\") to copy it into your working directory, \
             then read it from the returned path.]"
        )
    }

    fn context_size_requeue_marker(&self, original_chars: usize) -> String {
        format!(
            "[Queued message of {original_chars} chars was dropped: the turn failed because \
             the message was too large for the model (HTTP 413). The original content is not \
             retained in the queue; re-obtain it from its source (e.g. ws.script.output / \
             ws.host.exec) in bounded form.]"
        )
    }

    fn completion_wake(&self, params: &ChildSettlementParams<'_>, watch_retired: bool) -> String {
        let kind = settlement_kind(params.event_type);
        let label = child_label(params);
        let relationship = relationship_label(params.child_of_recipient);
        let mut msg = format!("[WORKSPACE EVENTS] {relationship} {label} {kind}.");
        let mut report_rendered = false;
        if let Some(report) = params.completion_report {
            // monorepo#4026: when the caller proved this exact report was
            // already delivered by a report-time wake, reference it instead
            // of repeating it verbatim. Counts as a rendered report for the
            // stall-suffix guard below — the report exists, it is just not
            // repeated.
            if params.report_already_delivered {
                msg.push_str(
                    " Its completion report was already delivered in a previous message \
                     (unchanged since).",
                );
            } else {
                let _ = write!(msg, " Report: {report}");
            }
            report_rendered = true;
        } else if let Some(summary) = params.last_response_summary {
            let _ = write!(msg, " Summary: {summary}");
        }
        if let Some(err) = params.error {
            let _ = write!(msg, " Error: {err}");
        }
        // monorepo#1898: the stall suspicion and the report can come from
        // different session reads, so the tail is derived from what was
        // actually rendered — a wake carrying a `Report:` clause never gets
        // the contradictory "No completion report … may have stalled" suffix.
        if let Some((title, status)) = params.stall {
            if !report_rendered {
                msg.push_str(&stall_suffix_text(title, status));
            }
        }
        if watch_retired {
            // A deleted agent fails closed in `agent.watch` (rejected as
            // unknown) and has no next completion, so the deleted-kind wake
            // must not carry the re-arm pointer — say the agent cannot be
            // re-watched instead. A retired agent is inert the same way
            // (`agent.watch` rejects it), so its wake drops the re-arm
            // pointer too.
            if params.event_type == AGENT_DELETED {
                msg.push_str(
                    " NOTE: this wake consumed your one-shot watch on this agent — the watch is \
                     now retired. The agent was deleted, so it cannot be re-watched.",
                );
            } else if params.event_type == AGENT_RETIRED {
                msg.push_str(
                    " NOTE: this wake consumed your one-shot watch on this agent — the watch is \
                     now retired. The agent retired and cannot be re-watched or woken again.",
                );
            } else {
                let _ = write!(msg, " NOTE: this wake consumed your one-shot watch on this agent — the watch is now \
                     retired. Call ws.agent.watch(\"{}\") again to be woken at its next completion.",
                    params.child_id);
            }
        }
        msg
    }

    fn group_child_line(&self, params: &ChildSettlementParams<'_>) -> String {
        let kind = settlement_kind(params.event_type);
        let label = child_label(params);
        let mut line = format!("- {label} {kind}.");
        let mut report_rendered = false;
        if let Some(report) = params.completion_report {
            let _ = write!(line, " Report: {report}");
            report_rendered = true;
        } else if let Some(summary) = params.last_response_summary {
            let _ = write!(line, " Summary: {summary}");
        }
        if let Some(err) = params.error {
            let _ = write!(line, " Error: {err}");
        }
        // Pending attention request (agent:attention-requested): the child's
        // immediate parent wake already fired at raise time (the alert); the
        // aggregated line carries the kind-flavored attention text as the
        // record.
        if let Some((kind, reason)) = params.attention {
            let verb = if kind == "blocker" {
                "Reported a blocker"
            } else {
                "Requested a discussion"
            };
            let _ = write!(line, " {verb}: {reason}");
        }
        // monorepo#1898: same consistency guard as `completion_wake` — never
        // append the "No completion report" tail to a line that already
        // rendered a `Report:` clause.
        if let Some((title, status)) = params.stall {
            if !report_rendered {
                line.push_str(&stall_suffix_text(title, status));
            }
        }
        line
    }

    fn group_settlement_wake(&self, total: usize, partial: bool, child_lines: &[String]) -> String {
        let status = if partial { "partial" } else { "completed" };
        let mut msg = format!(
            "[WORKSPACE EVENTS] All {total} delegated child agent(s) settled (completionStatus: {status})."
        );
        for line in child_lines {
            msg.push('\n');
            msg.push_str(line);
        }
        msg
    }

    fn report_to_parent_wake(
        &self,
        agent_name: &str,
        agent_id: &str,
        report: &str,
        watch_consumed: bool,
    ) -> String {
        let mut wake_text = format!(
            "[WORKSPACE EVENTS] Child agent {agent_name} ({agent_id}) reported. Report: {report}"
        );
        if watch_consumed {
            let _ = write!(
                wake_text,
                " NOTE: this report consumed your one-shot watch on this agent — it will NOT \
                 fire again on completion (failure/deletion still deliver). Call \
                 ws.agent.watch(\"{agent_id}\") again to be woken at its next completion."
            );
        }
        wake_text
    }

    fn attention_parent_wake(
        &self,
        agent_name: &str,
        agent_id: &str,
        kind: &str,
        reason: &str,
    ) -> String {
        format!(
            "[WORKSPACE EVENTS] Child agent {agent_name} ({agent_id}) {}: {reason}",
            attention_verb(kind)
        )
    }

    fn attention_watcher_wake(
        &self,
        agent_name: &str,
        agent_id: &str,
        kind: &str,
        reason: &str,
        grouped_watch: bool,
    ) -> String {
        let completion_promise = if grouped_watch {
            "you will be woken when its delegation group settles"
        } else {
            "you will still be woken at its completion"
        };
        format!(
            "[WORKSPACE EVENTS] Watched agent {agent_name} ({agent_id}) {}: {reason} (Your watch \
             on this agent remains armed; {completion_promise}.)",
            attention_verb(kind)
        )
    }

    fn event_subscription_wake(&self, event_count: usize, event_types: &[&str]) -> String {
        format!(
            "[WORKSPACE EVENTS] {} event(s) matched your subscription: {}.",
            event_count,
            event_types.join(", ")
        )
    }

    fn unblocked_section(&self, delta: &[UnblockedTask], multiple_triggers: bool) -> String {
        let noun = if multiple_triggers {
            "these completions"
        } else {
            "this completion"
        };
        let items = delta
            .iter()
            .map(|t| {
                let reason = match t.reason {
                    UnblockedReason::DepsSatisfied => "deps satisfied",
                    UnblockedReason::ConflictCleared => "conflict cleared",
                };
                let attention = match t.attention {
                    Some(TaskStatus::Waiting) => "; currently waiting — needs attention",
                    Some(TaskStatus::DiscussionNeeded) => {
                        "; currently discussion_needed — needs attention"
                    }
                    Some(TaskStatus::Blocked) => "; currently blocked — needs attention",
                    Some(TaskStatus::ReviewRequired) => {
                        "; currently review_required — needs attention"
                    }
                    _ => "",
                };
                format!(
                    "[{}](intent://local/task/{}) ({}{})",
                    t.title, t.note_id, reason, attention
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!("{UNBLOCKED_SECTION_PREFIX} {noun}: {items}.")
    }

    fn hook_wake_logs_section(&self, message: &str, logs: Option<&str>) -> String {
        let Some(logs) = logs.filter(|l| !l.is_empty()) else {
            return message.to_string();
        };
        if logs.chars().count() <= HOOK_WAKE_LOGS_CAP {
            return format!("{message}\n\n[hook logs]\n{logs}");
        }
        let start = logs
            .char_indices()
            .rev()
            .nth(HOOK_WAKE_LOGS_CAP - 1)
            .map_or(0, |(i, _)| i);
        format!(
            "{message}\n\n[hook logs]\n[earlier log lines truncated]\n{}",
            &logs[start..]
        )
    }

    fn hook_state_dropped_warning(&self, state_bytes: usize, cap_bytes: usize) -> String {
        format!(
            "[hook state dropped: {state_bytes} bytes exceeds the {cap_bytes}-byte cap; \
             previous state kept]"
        )
    }

    fn hook_wake_message_truncated_marker(
        &self,
        omitted_chars: usize,
        total_chars: usize,
        cap_chars: usize,
    ) -> String {
        format!(
            "\n[hook message truncated: {omitted_chars} of {total_chars} chars omitted past the \
             {cap_chars}-char cap — have the hook dispatch a summary and read the full data \
             directly]"
        )
    }

    fn hook_exec_failures_warning(&self, lines: &[&str], total: usize) -> String {
        let omitted = total.saturating_sub(lines.len());
        let more = if omitted > 0 {
            format!("; …and {omitted} more not shown")
        } else {
            String::new()
        };
        format!(
            "last run: {} host exec call{} failed (the run itself completed): {}{}",
            total,
            plural(i64::try_from(total).unwrap_or(i64::MAX)),
            lines.join("; "),
            more
        )
    }

    fn hook_wake_framing(
        &self,
        hook_name: &str,
        message: &str,
        state_note: Option<&str>,
    ) -> String {
        let mut content = format!("[Background hook \"{hook_name}\"] {message}");
        if let Some(note) = state_note {
            content.push_str("\n\n");
            content.push_str(note);
        }
        content
    }

    fn hook_dispatch_active_note(&self, expires_at: Option<&str>) -> String {
        format!(
            "[This hook remains active until {} — cancel via ws.hook.cancel \
             when no longer needed.]",
            expires_at.unwrap_or("its TTL elapses")
        )
    }

    fn hook_dispatch_retired_note(&self, hook_id: &str) -> String {
        format!(
            "[This hook is now retired and will not run again — recover its \
             script via ws.hook.get(\"{hook_id}\") and reschedule via \
             ws.hook.schedule if still needed.]"
        )
    }

    fn hook_evicted_state_note(&self, hook_id: &str) -> String {
        format!(
            "[This hook will not run again. Recover its script via \
             ws.hook.get(\"{hook_id}\") and schedule a new hook via \
             ws.hook.schedule if the condition is still worth watching.]"
        )
    }

    fn hook_evicted_failed_run_notice(&self, hook_name: &str, error: &str) -> String {
        format!("Your background hook \"{hook_name}\" was evicted after a failed run: {error}")
    }

    fn hook_evicted_internal_error_notice(&self, hook_name: &str, error: &str) -> String {
        format!("Your background hook \"{hook_name}\" was evicted after an internal error: {error}")
    }

    fn hook_expired_notice(
        &self,
        hook_name: &str,
        hook_id: &str,
        perpetual: bool,
        run_count: i64,
        dispatch_count: i64,
    ) -> String {
        let tally = if perpetual {
            format!(
                "{} run{}, {} dispatch{}",
                run_count,
                plural(run_count),
                dispatch_count,
                if dispatch_count == 1 { "" } else { "es" }
            )
        } else {
            format!(
                "{} run{} completed without a dispatch",
                run_count,
                plural(run_count)
            )
        };
        format!(
            "Your background hook \"{hook_name}\" expired after reaching its TTL ({tally}). \
             Schedule a new hook via ws.hook.schedule if the condition is still worth \
             watching — the original script is retrievable via ws.hook.get(\"{hook_id}\")."
        )
    }

    fn hook_run_at_fired_notice(&self, hook_name: &str, hook_id: &str, run_at: &str) -> String {
        format!(
            "Your one-shot timer hook \"{hook_name}\" (scheduled for {run_at}) fired and is \
             now retired. Schedule a new hook via ws.hook.schedule if you need another timer \
             — the original script is retrievable via ws.hook.get(\"{hook_id}\")."
        )
    }

    fn hook_cancelled_from_app_notice(&self) -> String {
        "This hook was cancelled from the app.".to_string()
    }

    fn hook_cancelled_workspace_archived_notice(&self) -> String {
        "This hook was cancelled because its workspace was archived.".to_string()
    }

    fn pr_monitor_label(&self, owner: &str, name: &str, number: i64) -> String {
        format!("{owner}/{name}#{number}")
    }

    fn pr_checklist(&self, s: &PrMonitorSnapshot) -> String {
        let mut requirements =
            serde_json::to_value(&s.requirements).expect("serialize requirements");
        // A carried-forward list is bookkeeping, not this read's observation:
        // render the row as unknown rather than as fresh data.
        if s.latest_reviews_carried {
            if let Some(approvals) = requirements
                .get_mut("approvals")
                .and_then(serde_json::Value::as_object_mut)
            {
                approvals.remove("latestReviews");
            }
        }
        if let Some(overlaps) = &s.overlapping_prs {
            requirements["overlappingPrs"] = serde_json::json!(overlaps);
        }
        super::review_wake::checklist(
            &requirements,
            s.head_sha.as_deref(),
            crate::pr_monitor::requirements_ready(&s.requirements),
        )
    }

    fn pr_diff_lines(&self, old: &PrMonitorSnapshot, new: &PrMonitorSnapshot) -> Vec<String> {
        let mut changes = Vec::new();
        let (o, n) = (&old.requirements, &new.requirements);

        if o.state != n.state {
            changes.push(format!("state: {} → {}", o.state, n.state));
        }
        if o.is_draft != n.is_draft {
            changes.push(if n.is_draft {
                "marked as draft".to_string()
            } else {
                "marked ready for review".to_string()
            });
        }
        if old.head_sha != new.head_sha {
            let sha = new.head_sha.as_deref().unwrap_or("unknown");
            let short: String = sha.chars().take(8).collect();
            changes.push(format!("new commits pushed (head is now {short})"));
        }

        // Review decision + approval counts.
        if o.approvals.decision != n.approvals.decision {
            changes.push(format!(
                "review decision: {} → {}",
                o.approvals.decision, n.approvals.decision
            ));
        }
        if o.approvals.have != n.approvals.have {
            let verb = if n.approvals.have > o.approvals.have {
                "new approval"
            } else {
                "approval withdrawn"
            };
            changes.push(format!(
                "{verb} ({} → {} approving)",
                o.approvals.have, n.approvals.have
            ));
        }
        if o.approvals.changes_requested != n.approvals.changes_requested {
            changes.push(format!(
                "changes-requested reviews: {} → {}",
                o.approvals.changes_requested, n.approvals.changes_requested
            ));
        }
        if o.approvals.needed != n.approvals.needed {
            changes.push(format!(
                "required approvals: {} → {}",
                describe_opt(o.approvals.needed),
                describe_opt(n.approvals.needed)
            ));
        }
        changes.extend(diff_latest_reviews(old, new));

        // Comments + threads.
        if old.conversation_count != new.conversation_count {
            let delta = new.conversation_count - old.conversation_count;
            changes.push(format!(
                "{} conversation comment{} ({} total)",
                signed(delta),
                plural(delta.abs()),
                new.conversation_count
            ));
        }
        if old.review_comment_count != new.review_comment_count {
            let delta = new.review_comment_count - old.review_comment_count;
            changes.push(format!(
                "{} review comment{} ({} total)",
                signed(delta),
                plural(delta.abs()),
                new.review_comment_count
            ));
        }
        // Counts compare last known values: an unreadable thread read is
        // silent, and a recovery reports only a count that differs from the
        // last one seen (never a fabricated `n → 0` / `0 → n` delta). Only a
        // count never known before reports as "readable again".
        match (
            old.unresolved_threads_known(),
            new.unresolved_threads_known(),
        ) {
            (Some(before), Some(after)) if before != after => {
                let verb = if after < before {
                    "thread(s) resolved"
                } else {
                    "thread(s) unresolved/opened"
                };
                changes.push(format!("{verb}: {before} → {after} unresolved"));
            }
            (None, Some(after)) => {
                changes.push(format!("review threads readable again: {after} unresolved"));
            }
            _ => {}
        }

        changes.extend(diff_checks(old, new));

        // Suite completion: the last pending check finishing is reported as
        // ONE aggregate line (individual success lines are suppressed above).
        if (!old.checks_seed_pending || old.head_sha != new.head_sha)
            && !new.checks_unobserved
            && (o.checks.pending > 0 || old.checks_unobserved)
            && n.checks.pending == 0
            && n.checks.total > 0
        {
            changes.push(super::review_wake::checks_completed(
                n.checks.total,
                n.checks.passed,
                n.checks.failed,
                &n.checks.names_with("skipped"),
            ));
        }

        // CI never started on the head (intentd#2531): reported once per
        // head, keyed on the flagged SHA. Its clearing is silent — arriving
        // checks, a new head or conflicts report themselves.
        if let Some(stall) = &n.checks_not_started {
            let flagged_before = o
                .checks_not_started
                .as_ref()
                .is_some_and(|s| s.head_sha == stall.head_sha)
                || [old, new].iter().any(|s| {
                    s.checks_not_started_delivered.as_deref() == Some(stall.head_sha.as_str())
                });
            if !flagged_before {
                let short: String = stall.head_sha.chars().take(8).collect();
                changes.push(format!(
                    "no checks reported for head {short} after {}+ min — CI may never have \
                     started; push again (e.g. an empty commit) or rebase to trigger it \
                     (expected only if the required checks are path-filtered or run only in \
                     the merge queue)",
                    stall.threshold_minutes
                ));
            }
        }

        // Mergeability + residual signals. `unknown` is a transient GitHub
        // state ("still recomputing", e.g. while a merge-queue group is
        // processed), never an actionable signal — and the recomputation
        // also resets the derived conflict/blocked signals, so while
        // the NEW snapshot's mergeability is unknown their clearing
        // direction is suppressed alongside the raw `mergeable`/`merge
        // state` transitions (the appearing direction always reports). A
        // blip either reverts (net silent against the emit baseline) or
        // settles at a known value, which reports as a single old → new line
        // only when it differs from the last known one, even after an
        // unrelated wake moved the emit baseline onto the unknown read.
        // The derived signals likewise compare the last known verdict, so
        // settling back at it after such a wake is silent too.
        let merge_state_known =
            crate::pr_monitor::known_merge_state(n.merge_state_status.as_deref()).is_some();
        let recomputing = new.merge_recomputing();
        let has_conflicts = new.has_conflicts_known();
        if old.has_conflicts_known() != has_conflicts && (has_conflicts || !recomputing) {
            changes.push(if has_conflicts {
                "merge conflicts appeared".to_string()
            } else {
                "merge conflicts resolved".to_string()
            });
        }
        // Ancestry is visible in the checklist, but neither distance nor
        // availability changes warrant a wake or reset the debounce window.
        // Only a known true→false forge verdict clears this requirement.
        // In particular, an old persisted baseline has None, not false.
        // Verdicts compare last known values: GitHub reports the verdict
        // unknown while it recomputes after the base moves, and that blip
        // (or its settling back) is not news (intent-hq/intent#8843).
        let update_change = match (
            old.branch_update_required_known(),
            new.branch_update_required_known(),
        ) {
            (Some(false), Some(true)) => Some("forge now requires a branch update before merging"),
            (Some(true), Some(false)) => {
                Some("forge no longer requires a branch update before merging")
            }
            (None, Some(true)) => {
                Some("forge branch-update requirement available: required before merging")
            }
            (None, Some(false)) => Some("forge branch-update requirement available: not required"),
            _ => None,
        };
        if let Some(line) = update_change {
            changes.push(line.to_string());
        }
        if o.is_in_merge_queue != n.is_in_merge_queue {
            changes.push(if n.is_in_merge_queue == Some(true) {
                "entered the merge queue".to_string()
            } else {
                "left the merge queue".to_string()
            });
        }
        // Keyed on the event identity (`at`), not the queued flag: an
        // enter→eject pair that nets out on `isInMergeQueue` still yields
        // this reportable line.
        let ejection_at = |r: &crate::pr_ops::MergeRequirements| {
            r.merge_queue_ejection.as_ref().map(|e| e.at.clone())
        };
        if ejection_at(o) != ejection_at(n) {
            if let Some(e) = &n.merge_queue_ejection {
                changes.push(match &e.reason {
                    Some(reason) => format!(
                        "removed from the merge queue ({})",
                        reason.replace('_', " ")
                    ),
                    None => "removed from the merge queue".to_string(),
                });
            }
        }
        // The queue entry's state is otherwise informational (position,
        // size, estimate), but `unmergeable` strands the PR. GitHub raises
        // it for two causes. Usually the entry's merge-group CI failed: the
        // flag comes minutes after the failure, before the ejection (four
        // intentd wakes on 2026-11-08, each read as a conflict with a clean
        // merge-tree). Then the wake names the failed check so the agent
        // diagnoses it. Otherwise the PR conflicts with an entry ahead, or
        // the flag is stale (intentd#2937 re-enqueued unchanged and merged),
        // so the advice checks the conflict before fixing anything; its
        // branch is locked while queued (intentd#2897 sat ~55 min). A
        // failed check found after a conflict line reports again. Recovery
        // reports only while the entry is still read with a known state;
        // leaving the queue reports itself.
        let queued_entry = |r: &crate::pr_ops::MergeRequirements| {
            r.merge_queue
                .clone()
                .filter(|_| r.is_in_merge_queue == Some(true))
        };
        let (before, after) = (queued_entry(o), queued_entry(n));
        let state = |e: &Option<intent_sourcecontrol::MergeQueueEntry>| {
            e.as_ref().and_then(|e| e.state.clone())
        };
        let failed = |e: &Option<intent_sourcecontrol::MergeQueueEntry>| {
            e.as_ref().and_then(|e| e.failed_check.clone())
        };
        match (state(&before).as_deref(), state(&after).as_deref()) {
            (was, Some("unmergeable")) => match failed(&after) {
                Some(check) if was != Some("unmergeable") || failed(&before).is_none() => {
                    changes.push(format!(
                        "merge queue entry is UNMERGEABLE because its merge-group CI failed, \
                         not because of a conflict: {}. Read that job's log and diagnose it \
                         first. The queue ejects the entry once its required checks finish; \
                         its branch is locked while queued, so to push a fix sooner remove it \
                         from the queue (GraphQL dequeuePullRequest). If the failure is \
                         infrastructure (a lost runner, a timeout, a flake), enqueue the same \
                         commit again; otherwise fix the branch, then enqueue it again",
                        super::review_wake::merge_group_failure(&check)
                    ));
                }
                None if was != Some("unmergeable") => {
                    changes.push(
                        "merge queue entry is UNMERGEABLE: the PR conflicts with an entry ahead \
                         of it and will not merge. Its branch is locked while queued, so a push \
                         is rejected — remove it from the queue first (GraphQL \
                         dequeuePullRequest), then git fetch origin and check the conflict is \
                         real: git merge-tree --write-tree <entry ahead's merge-group branch \
                         origin/gh-readonly-queue/<base>/pr-<ahead>-<sha>, or origin/<base> when \
                         none is ahead> <this head>. If that is clean the flag was stale: \
                         enqueue the same commit again; otherwise fix the branch, then enqueue \
                         it again"
                            .to_string(),
                    );
                }
                _ => {}
            },
            (Some("unmergeable"), Some(now)) => {
                changes.push(format!(
                    "merge queue entry is no longer unmergeable (now {})",
                    now.replace('_', " ")
                ));
            }
            _ => {}
        }
        if n.mergeable.is_some() && old.mergeable_known() != n.mergeable {
            changes.push(format!(
                "mergeable: {} → {}",
                describe_opt(old.mergeable_known()),
                describe_opt(n.mergeable)
            ));
        }
        if merge_state_known && old.merge_state_status_known() != n.merge_state_status.as_deref() {
            changes.push(format!(
                "merge state: {} → {}",
                old.merge_state_status_known()
                    .or(o.merge_state_status.as_deref())
                    .unwrap_or("unknown"),
                n.merge_state_status.as_deref().unwrap_or("unknown")
            ));
        }
        let blocked = new.merge_blocked_reason_known();
        if old.merge_blocked_reason_known() != blocked && (blocked.is_some() || !recomputing) {
            changes.push(match blocked {
                Some(reason) => format!("merge blocked: {reason}"),
                None => "merge is no longer blocked".to_string(),
            });
        }
        changes.extend(diff_overlapping_prs(old, new));
        changes
    }

    fn pr_change_wake(
        &self,
        label: &str,
        changes: &[String],
        snapshot: &PrMonitorSnapshot,
    ) -> String {
        super::review_wake::changed(
            "PR",
            label,
            changes,
            &snapshot.title,
            &snapshot.url,
            &self.pr_checklist(snapshot),
        )
    }

    fn pr_terminal_wake(
        &self,
        label: &str,
        changes: &[String],
        snapshot: &PrMonitorSnapshot,
    ) -> String {
        super::review_wake::terminal(
            "PR",
            label,
            changes,
            &snapshot.title,
            &snapshot.url,
            snapshot.requirements.state == "merged",
        )
    }

    fn pr_monitor_cancelled_from_app_notice(&self, label: &str) -> String {
        format!(
            "[PR monitor {label}] This monitor was cancelled from the app — it will not \
             report again."
        )
    }

    fn pr_monitor_cancelled_workspace_archived_notice(&self, label: &str) -> String {
        format!(
            "[PR monitor {label}] This monitor was cancelled because its workspace was \
             archived — it will not report again."
        )
    }

    fn pr_monitor_transferred_to_parent_notice(&self, label: &str, parent_id: &str) -> String {
        format!(
            "[PR monitor {label}] Your parent agent ({parent_id}) took over this monitor \
             because your work had settled — it now receives the PR's wakes and this \
             monitor will not report to you again. Do not re-register a monitor on this \
             PR (ws.pr.monitor would be refused while your parent holds it); no other \
             action is needed."
        )
    }

    fn workspace_archived_watches_cancelled_notice(
        &self,
        hooks: &[(&str, &str)],
        monitors: &[&str],
    ) -> String {
        let items: Vec<String> = hooks
            .iter()
            .map(|(name, id)| format!("hook \"{name}\" ({id})"))
            .chain(monitors.iter().map(|label| format!("PR monitor {label}")))
            .collect();
        let cancelled = if items.len() == 1 {
            "this background watch was cancelled and was NOT resumed"
        } else {
            "these background watches were cancelled and were NOT resumed"
        };
        let mut re_arm = Vec::new();
        if !hooks.is_empty() {
            re_arm.push("ws.hook.get(hookId) recovers a hook's script for ws.hook.schedule");
        }
        if !monitors.is_empty() {
            re_arm.push("ws.pr.monitor re-registers a PR");
        }
        format!(
            "[SYSTEM NOTICE] This workspace was archived and has since been unarchived. \
             While it was archived, {cancelled}: {}. If a condition still matters, \
             re-arm it: {}.",
            items.join(", "),
            re_arm.join("; ")
        )
    }

    fn delegation_first_message(&self, body: Option<&str>, title: &str, note_id: &str) -> String {
        // Build the preamble from adjacent string literals (via `concat!`)
        // so no source-level indentation leaks into the emitted bytes. Every
        // `\n` is explicit; the resulting string is byte-for-byte the
        // reference `DelegateTaskTool` preamble
        // (`agent-interaction-tools.ts`).
        let preamble = format!(
            concat!(
                "**Your Task Note:** \"{title}\" (ID: {note_id})\n",
                "This note is your workspace for this task. Update it with your progress, findings, and deliverables.\n",
                "\n",
                "**SCOPE: Complete THIS task only.** When done, mark it complete and end your session. Do not pick up other tasks.",
            ),
            title = title,
            note_id = note_id,
        );
        match body {
            Some(body) if !body.is_empty() => {
                format!("{body}\n\n---\n{preamble}")
            }
            _ => preamble,
        }
    }

    fn questions_dismissed_notice(&self, count: usize) -> String {
        let noun = match count {
            0 => "questions".to_string(),
            1 => "1 question".to_string(),
            n => format!("{n} questions"),
        };
        format!(
            "User dismissed your {noun} without answering. This is an informative \
             notice only — do not re-ask and do not proceed with any work; end \
             your turn and wait for the user's next message."
        )
    }

    fn proposal_applied_notice(&self, title: &str, detail: Option<&str>) -> String {
        let mut notice = format!("User applied the proposal '{title}'.");
        if let Some(detail) = detail {
            notice.push(' ');
            notice.push_str(detail);
        }
        notice
    }

    fn proposal_dismissed_notice(&self, title: &str) -> String {
        format!(
            "User dismissed the proposal '{title}' without applying it. This is \
             an informative notice only — do not re-propose it; continue with \
             your other work or end your turn."
        )
    }
}

/// A user-controlled value (note title / id) made safe to quote inside a
/// bracketed prompt notice: control characters (newlines included) become
/// spaces, `"` becomes `'`, and `[` / `]` become `(` / `)`, so the value
/// cannot close the notice or forge a separate system note.
fn notice_field(value: &str) -> String {
    value
        .chars()
        .map(|c| match c {
            c if c.is_control() => ' ',
            '"' => '\'',
            '[' => '(',
            ']' => ')',
            c => c,
        })
        .collect()
}
