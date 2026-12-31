//! Bundled built-in agent-type instructions and their composition (§18.1).
//!
//! PARITY NOTE: faithful port of
//! `~/src/intent/src/features/agent/instructions/index.ts`
//! (`getInstructionById` / `getInstructionWithCommon`, the `UTILITY_AGENTS` and
//! `NON_INTERACTIVE_BACKGROUND_AGENTS` sets, and the `fix`/`review`/`walkthrough`
//! aliases). The bundled bodies are the verbatim `instructions/*.ts` template
//! literals, extracted to `resources/agent-instructions/*.md` and compiled in via
//! [`include_str!`] (no file I/O, no env override needed — they ship with the
//! binary, mirroring the TS "bundled with code" rationale). Two intentd-only
//! addenda: `common.md` gains a "Raising Attention" section covering the
//! `ws.agent.requestDiscussion` / `ws.agent.reportBlocker` bindings, and a
//! "Waiting on External Conditions" section covering the `ws.hook.*` background
//! hooks — neither exists in the TS reference.
//!
//! The base-system-prompt bundled default (`getBaseInstruction`) is intentionally
//! **not** ported here — it is a separate prompt slot (§18.1 layer 1).
//!
//! Consequence for the spawn default: [`crate::agent_manager`]'s
//! `DEFAULT_AGENT_TYPE = "interactive"` is an unknown instruction id, so
//! `get_instruction_by_id` takes the `fallbackToWorkspace` branch and
//! [`get_instruction_with_common`] composes `common + workspace + workspace` (the
//! workspace body appears as both the prepended workspace layer and the resolved
//! "specific" instruction) — exactly as the reference does for unknown types.
//! Harness 3.3+ sets drop the duplicate (`common + workspace`); sessions stamped
//! earlier keep the duplicated composition (intent-hq/intent#5835).

use intent_core::settings_file::AgentFeaturesSettings;
use std::borrow::Cow;

macro_rules! instr {
    ($ver:literal, $name:literal) => {
        include_str!(concat!(
            "../resources/agent-instructions/",
            $ver,
            "/",
            $name,
            ".md"
        ))
    };
}

const CHAT: &str = instr!("v1", "chat");
const COMMON: &str = instr!("v1", "common");
const V2_COMMON: &str = instr!("v2", "common");
const DEBUG: &str = instr!("v1", "debug");
const WORKSPACE: &str = instr!("v1", "workspace");
const TASK_BREAKDOWN: &str = instr!("v1", "task-breakdown");
const TASK_DEBUG: &str = instr!("v1", "task-debug");
const TASK_FOCUSED: &str = instr!("v1", "task-focused");
const TASK_LOOP: &str = instr!("v1", "task-loop");
const RALPH_LOOP: &str = instr!("v1", "ralph-loop");
const WORKSPACE_AGENT: &str = instr!("v1", "workspace-agent");
const NOTES_SYSTEM_GUIDE: &str = instr!("v1", "notes-system-guide");
const CODE_REVIEW: &str = instr!("v1", "code-review");
const CODE_WALKTHROUGH: &str = instr!("v1", "code-walkthrough");
const COMMIT_MESSAGE: &str = instr!("v1", "commit-message");
const PR_DESCRIPTION: &str = instr!("v1", "pr-description");

// `setup-script-generator` selects its body by host platform at build time,
// mirroring the reference's `process.platform === 'win32'` runtime switch.
#[cfg(windows)]
const SETUP_SCRIPT_GENERATOR: &str = instr!("v1", "setup-script-generator.powershell");
#[cfg(not(windows))]
const SETUP_SCRIPT_GENERATOR: &str = instr!("v1", "setup-script-generator.bash");

#[cfg(windows)]
const SETUP_SCRIPT_GENERATOR_V1_1: &str = instr!("v1.1", "setup-script-generator.powershell");
#[cfg(not(windows))]
const SETUP_SCRIPT_GENERATOR_V1_1: &str = instr!("v1.1", "setup-script-generator.bash");

/// One harness version's bundled instruction set: every body the
/// [`get_instruction_with_common_for`] composition can resolve. Each version
/// keeps its markdown under `resources/agent-instructions/<ver>/` and exposes
/// a static like [`V1`]; the version's `harness::HarnessEntry` doctrine points
/// at it, so prompt assembly resolves the SESSION's pinned set instead of the
/// live latest. Adding a version = a new directory + a new static + a
/// registry entry (H2, intent-hq/monorepo#2459).
pub(crate) struct InstructionSet {
    pub assistant: Option<&'static str>,
    pub chat: &'static str,
    pub common: &'static str,
    pub debug: &'static str,
    pub workspace: &'static str,
    pub setup_script_generator: &'static str,
    pub task_breakdown: &'static str,
    pub task_debug: &'static str,
    pub task_focused: &'static str,
    pub task_loop: &'static str,
    pub ralph_loop: &'static str,
    pub workspace_agent: &'static str,
    pub notes_system_guide: &'static str,
    pub code_review: &'static str,
    pub code_walkthrough: &'static str,
    pub commit_message: &'static str,
    pub pr_description: &'static str,
    /// When true, an unknown agent type (including the `interactive` spawn
    /// default) gets the workspace body once, not as both the workspace layer
    /// and the fallback specific body. Harness 3.3+ (intent-hq/intent#5835).
    pub single_workspace_fallback: bool,
    /// The plain-folder doctrine that replaces the git and forge guidance in
    /// a plain-folder workspace (`Workspace.plainFolder`, §5.1). `Some` only
    /// on the latest harness set: older stamped sessions keep their exact
    /// text, and `None` leaves every prompt untouched.
    pub plain_folder: Option<&'static PlainFolderDoctrine>,
    /// What a delegated or background agent's prompt leaves out. `None` on
    /// older sets, whose sessions keep their exact text.
    pub delegated: Option<&'static DelegatedDoctrine>,
}

/// The prompt of an agent that works for another agent: guidance about the
/// user's chat and the workspace card belongs to the lead agent only.
pub(crate) struct DelegatedDoctrine {
    /// `## ` sections left out of the bundled bodies.
    pub omitted_sections: &'static [&'static str],
    /// Added after `common`: who reads the result, and the link syntax that
    /// still applies to notes.
    pub note: &'static str,
}

static DELEGATED_V3_25: DelegatedDoctrine = DelegatedDoctrine {
    omitted_sections: &[
        "Follow-up Workspaces",
        "Open workspace files in the app",
        "Link other workspaces",
        "Link other agents",
        "Show media",
        "Response Organization",
        "Rich Chat Rendering",
        "Workspace Status Message",
        "Workspace Title",
    ],
    note: instr!("v3.25", "delegated"),
};

/// The plain-folder replacements for one harness set's git and forge text.
pub(crate) struct PlainFolderDoctrine {
    /// Appended to `common`: no version control or undo, confirm before
    /// deleting or bulk-rewriting files, no `git init` unless asked.
    pub note: &'static str,
    /// Replaces the harness `## Suggested Next Steps` footer: examples
    /// without merges, pull requests, commits or branches, and no
    /// auto-commit clause.
    pub suggested_next_steps: &'static str,
    /// Exact `(from, to)` rewrites applied to the composed bundled bodies:
    /// the git and pull-request examples outside the removed `common`
    /// sections (unit tests pin every `from` to the set's bodies).
    pub rewrites: &'static [(&'static str, &'static str)],
}

/// Harness v3.5's plain-folder doctrine.
static PLAIN_FOLDER_V3_5: PlainFolderDoctrine = PlainFolderDoctrine {
    note: instr!("v3.5", "plain-folder"),
    suggested_next_steps: instr!("v3.5", "plain-folder-next-steps"),
    rewrites: &[
        (
            "- The sidebar PR dropdown is in a PR, with a sandbox scene to review.",
            "- The quarterly report draft is ready for your review.",
        ),
        (
            "- Blocked: needs GitHub auth before the PR can be opened.",
            "- Blocked: needs the budget figures before the summary can be finished.",
        ),
        (
            "- PR #123 for dark mode is open and waiting for review.",
            "- The travel itinerary is drafted and waiting for your review.",
        ),
        (
            "- ❌ Sidebar PR dropdown implemented plus a /sandbox/sidebar-pr-dropdown scene with 18 edge cases (matrix, live, live-many states). Screenshots reviewed; two bugs found and fixed (PR number digit grouping, unbounded menu height). Tests, svelte-check, lint, i18n checks pass.",
            "- ❌ Report draft written plus 3 appendices and 18 charts (revenue, costs, headcount). Sources checked; two typos fixed in tables 4 and 7. Spelling, link and formatting checks pass.",
        ),
        (
            "- ✅ The sidebar PR dropdown is in a PR and we made a sandbox to review.",
            "- ✅ The report draft is ready, with charts to review.",
        ),
        (
            "- **Cross-component example**: a contract task, then backend-implement+merge and frontend-implement-against-contract both `dependsOn` it and run in parallel, then a small frontend rebase+merge task `dependsOn` both. Only the final merge is serialized, not all the frontend work.",
            "- **Two-part example**: a contract task, then one task per side that works against the contract, both `dependsOn` it and run in parallel, then a small integration task `dependsOn` both. Only the final integration is serialized, not all the work.",
        ),
    ],
};

/// The v1 instruction set (`resources/agent-instructions/v1/`): today's text,
/// byte-identical to the pre-versioned layout (pinned by
/// `v1_goldens::golden_bundled_doctrine_hashes`).
pub(crate) static V1: InstructionSet = InstructionSet {
    assistant: None,
    chat: CHAT,
    common: COMMON,
    debug: DEBUG,
    workspace: WORKSPACE,
    setup_script_generator: SETUP_SCRIPT_GENERATOR,
    task_breakdown: TASK_BREAKDOWN,
    task_debug: TASK_DEBUG,
    task_focused: TASK_FOCUSED,
    task_loop: TASK_LOOP,
    ralph_loop: RALPH_LOOP,
    workspace_agent: WORKSPACE_AGENT,
    notes_system_guide: NOTES_SYSTEM_GUIDE,
    code_review: CODE_REVIEW,
    code_walkthrough: CODE_WALKTHROUGH,
    commit_message: COMMIT_MESSAGE,
    pr_description: PR_DESCRIPTION,
    single_workspace_fallback: false,
    plain_folder: None,
    delegated: None,
};

/// The v1.1 instruction set (`resources/agent-instructions/v1.1/`): a
/// copy-then-edit of v1 carrying the feature-section rewrites in `common.md`
/// (the "Task relations during delegation", "Waiting on External Conditions",
/// and "Rich Chat Rendering" sections were compressed to doctrine-only text —
/// mechanics live in the ws.* docs). Every other body is a byte-identical
/// copy of its v1 counterpart (pinned by `v1_1_goldens`).
pub(crate) static V1_1: InstructionSet = InstructionSet {
    assistant: None,
    chat: instr!("v1.1", "chat"),
    common: instr!("v1.1", "common"),
    debug: instr!("v1.1", "debug"),
    workspace: instr!("v1.1", "workspace"),
    setup_script_generator: SETUP_SCRIPT_GENERATOR_V1_1,
    task_breakdown: instr!("v1.1", "task-breakdown"),
    task_debug: instr!("v1.1", "task-debug"),
    task_focused: instr!("v1.1", "task-focused"),
    task_loop: instr!("v1.1", "task-loop"),
    ralph_loop: instr!("v1.1", "ralph-loop"),
    workspace_agent: instr!("v1.1", "workspace-agent"),
    notes_system_guide: instr!("v1.1", "notes-system-guide"),
    code_review: instr!("v1.1", "code-review"),
    code_walkthrough: instr!("v1.1", "code-walkthrough"),
    commit_message: instr!("v1.1", "commit-message"),
    pr_description: instr!("v1.1", "pr-description"),
    single_workspace_fallback: false,
    plain_folder: None,
    delegated: None,
};

/// Harness v2 keeps every v1.1 instruction body except the common guidance,
/// which adds scoped sibling-workspace handoffs.
pub(crate) static V2: InstructionSet = InstructionSet {
    common: V2_COMMON,
    ..V1_1
};

/// Harness v2.2 keeps every v2 instruction body except `workspace.md` and
/// `workspace-agent.md`, which rewrite the workspace status-message guidance
/// to demand one short plain sentence (with good and too-dense examples)
/// instead of the earlier 1–2 sentence summaries.
pub(crate) static V2_2: InstructionSet = InstructionSet {
    workspace: instr!("v2.2", "workspace"),
    workspace_agent: instr!("v2.2", "workspace-agent"),
    ..V2
};

/// Harness v2.6 adds self-contained plain-language communication guidance.
pub(crate) static V2_6: InstructionSet = InstructionSet {
    common: instr!("v2.6", "common"),
    ..V2_2
};

/// Harness v2.8 reserves discussion requests for stalled assigned work.
pub(crate) static V2_8: InstructionSet = InstructionSet {
    common: instr!("v2.8", "common"),
    ..V2_6
};

/// Harness v2.10 teaches app file links independently of rich chat blocks.
pub(crate) static V2_10: InstructionSet = InstructionSet {
    common: instr!("v2.10", "common"),
    ..V2_8
};

pub(crate) static V3_1: InstructionSet = InstructionSet {
    assistant: Some(instr!("v3.1", "assistant")),
    ..V2_10
};

/// Harness v3.3 keeps every v3.1 body; unknown/default agent types now carry
/// the workspace body once instead of twice (intent-hq/intent#5835).
pub(crate) static V3_3: InstructionSet = InstructionSet {
    single_workspace_fallback: true,
    ..V3_1
};

/// Harness v3.4 keeps every v3.3 body except the common guidance, which
/// teaches linking other workspaces by title instead of their internal IDs.
pub(crate) static V3_4: InstructionSet = InstructionSet {
    common: instr!("v3.4", "common"),
    ..V3_3
};

/// Harness v3.5 adds development-only persistent inline visual guidance.
/// It is also the first set that gates plain-folder workspaces: the git and
/// forge guidance of `common` is replaced by the plain-folder note.
pub(crate) static V3_5: InstructionSet = InstructionSet {
    common: instr!("v3.5", "common"),
    plain_folder: Some(&PLAIN_FOLDER_V3_5),
    delegated: None,
    ..V3_4
};

/// Harness v3.6 keeps every v3.5 body except the common guidance, which adds
/// a "Long-running Processes" section steering dev servers, watchers and long
/// builds to Intent scripts instead of provider-native background shells.
pub(crate) static V3_6: InstructionSet = InstructionSet {
    common: instr!("v3.6", "common"),
    ..V3_5
};

/// Harness v3.7 keeps every v3.6 body except the common guidance, which adds
/// a one-sentence "Scratch Files" section steering scratch files to the
/// agent's private `$TMPDIR` (`intent_core::agent_tmp`) instead of fixed,
/// shared `/tmp/<name>` paths. Its own section, so plain-folder composition
/// (which drops "GitHub & Git Operations") keeps it.
pub(crate) static V3_7: InstructionSet = InstructionSet {
    common: instr!("v3.7", "common"),
    ..V3_6
};

/// Harness v3.8 keeps the private scratch-file guidance and defaults delegation
/// to general agents unless a specialist is explicitly selected.
pub(crate) static V3_8: InstructionSet = InstructionSet {
    common: instr!("v3.8", "common"),
    ..V3_7
};

/// Harness v3.10 cuts per-agent context: `common` drops the development-only
/// inline-visuals doctrine and the Note Editing, Waiting on External
/// Conditions and Long-running Processes prose (now rows of the generated
/// ws.* routing table), and `workspace` names the real `ws.*` methods instead
/// of retired discrete MCP tools. Both bodies are tightened without new rules.
pub(crate) static V3_10: InstructionSet = InstructionSet {
    common: instr!("v3.10", "common"),
    workspace: instr!("v3.10", "workspace"),
    ..V3_8
};

/// Released inline visuals: only common guidance changes from 3.9's
/// instruction set. The separate 3.10 context experiment stays opt-in.
pub(crate) static V3_11: InstructionSet = InstructionSet {
    common: instr!("v3.11", "common"),
    ..V3_8
};

/// Harness 3.12 releases 3.10's trimmed doctrine with 3.11's released
/// inline-visuals guidance appended to Rich Chat Rendering (verbatim).
pub(crate) static V3_12: InstructionSet = InstructionSet {
    common: instr!("v3.12", "common"),
    ..V3_10
};

/// Harness 3.13 keeps 3.12's bodies except the workspace layer, whose
/// Workspace Title rule now lets an agent rename a titled workspace when the
/// user explicitly asks, via `ws.workspace.setTitle(title, { userRequested:
/// true })`.
pub(crate) static V3_13: InstructionSet = InstructionSet {
    workspace: instr!("v3.13", "workspace"),
    ..V3_12
};

/// Harness 3.20 keeps 3.13's bodies except `common`, which adds guidance to
/// link other agents by name (`intent://local/<workspaceId>/agent/<agentId>`)
/// instead of bare agent IDs.
pub(crate) static V3_20: InstructionSet = InstructionSet {
    common: instr!("v3.20", "common"),
    ..V3_13
};

/// Harness 3.22 keeps 3.20's bodies except `common`, which adds the
/// "Isolated sub-agents" guidance: ask for `isolated: true` instead of making
/// worktrees when parallel sub-agents would collide.
pub(crate) static V3_22: InstructionSet = InstructionSet {
    common: instr!("v3.22", "common"),
    ..V3_20
};

/// Harness 3.25 keeps 3.22's bodies and leaves the user-chat and
/// workspace-card sections out of delegated agents' prompts.
pub(crate) static V3_25: InstructionSet = InstructionSet {
    delegated: Some(&DELEGATED_V3_25),
    ..V3_22
};

/// Utility agents that don't get the workspace instruction layer (port of
/// `UTILITY_AGENTS`).
fn is_utility_agent(agent_type: &str) -> bool {
    matches!(
        agent_type,
        "code-review" | "code-walkthrough" | "commit-message" | "pr-description"
    )
}

/// Truly non-interactive background agents that get **no** common layer (port of
/// `NON_INTERACTIVE_BACKGROUND_AGENTS`).
fn is_non_interactive_background(agent_type: &str) -> bool {
    matches!(
        agent_type,
        "commit-message" | "pr-description" | "code-review" | "code-walkthrough"
    )
}

/// Resolve a bundled instruction body by id from `set` (port of
/// `getInstructionById`, including the `fix`/`review`/`walkthrough` aliases).
/// Unknown ids return `Some(set.workspace)` when `fallback_to_workspace`,
/// else `None` (the reference throws in that case).
fn get_instruction_by_id(
    set: &'static InstructionSet,
    id: &str,
    fallback_to_workspace: bool,
) -> Option<&'static str> {
    let found = match id {
        "chat" => set.chat,
        "common" => set.common,
        "debug" | "fix" => set.debug,
        "workspace" => set.workspace,
        "setup-script-generator" => set.setup_script_generator,
        "task-breakdown" => set.task_breakdown,
        "task-debug" => set.task_debug,
        "task-focused" => set.task_focused,
        "task-loop" => set.task_loop,
        "ralph-loop" => set.ralph_loop,
        "workspace-agent" => set.workspace_agent,
        "notes-system-guide" => set.notes_system_guide,
        "code-review" | "review" => set.code_review,
        "code-walkthrough" | "walkthrough" => set.code_walkthrough,
        "commit-message" => set.commit_message,
        "pr-description" => set.pr_description,
        // Aliases for common agent types.
        _ => {
            return if fallback_to_workspace {
                Some(set.workspace)
            } else {
                None
            };
        }
    };
    Some(found)
}

/// Remove one `## <heading>` markdown section: the heading line through the
/// text just before the next `## ` heading (or end of string). No-op when the
/// heading is absent.
fn remove_section(text: &str, heading: &str) -> String {
    let marker = format!("## {heading}");
    let Some(start) = text.find(&marker) else {
        return text.to_string();
    };
    let after = start + marker.len();
    match text[after..].find("\n## ") {
        Some(i) => {
            // Keep the newline so the next heading still starts on its own line;
            // the blank line before the removed heading becomes its separator.
            let end = after + i + 1;
            format!("{}{}", &text[..start], &text[end..])
        }
        None => {
            // Section runs to end of string: trim the now-dangling blank lines
            // so the body keeps the bundled no-trailing-newline convention.
            text[..start].trim_end_matches('\n').to_string()
        }
    }
}

/// The `ws.host.exec` fallback sentence of the "Cross-repo PRs" bullet in
/// the v1 common.md's "Waiting on External Conditions" section: its `gh api`
/// recipe only works when `agentFeatures.hostExec` is on, so it is scrubbed
/// when the toggle is off — the bullet itself survives, since its primary
/// `ws.pr.snapshot({ repo })` path needs no host exec (a unit test guards
/// that this text still matches the v1 bundled body verbatim). The v1.1
/// rewrite dropped this sentence from the body entirely, so the scrub is an
/// inherent no-op there (guarded by a unit test).
const WAITING_HOST_EXEC_SENTENCE: &str = " For fields the snapshot does not carry, run `gh api repos/{owner}/{repo}/pulls/{n}` via `ws.host.exec` instead.";

/// The `ws.pr.monitor` clause of the v1.1 "prefer existing primitives"
/// bullet in "Waiting on External Conditions", scrubbed when
/// `agentFeatures.prMonitor` is off (the v1 body never mentioned the
/// monitor, so this marker is v1.1-pinned; a unit test guards it verbatim).
const WAITING_PR_MONITOR_CLAUSE_V1_1: &str = ", `ws.pr.monitor` (PRs)";

/// Start/end markers of common.md's "Task relations during delegation"
/// subsection — the advisory task-graph teaching (intent-hq/monorepo#2457,
/// reworked from the intentd#1116/#1147 batch-delegation doctrine) — removed
/// when `agentFeatures.taskGraph` is off (intent-hq/monorepo#2445). It is an
/// H3 inside "## Delegating Tasks" followed by plain section text, so
/// [`remove_section`]'s H2 scan cannot express it; instead the text from the
/// heading through the blank line before the "Keep delegated tasks visible"
/// paragraph is cut by marker. The v1.1 rewrite kept both marker lines
/// verbatim, so one pair serves both sets (unit tests guard the markers
/// against each bundled body).
const COMMON_TASK_RELATIONS_START: &str = "### Task relations during delegation";
const COMMON_TASK_RELATIONS_END: &str = "Keep delegated tasks visible in the note";

/// Remove the text between `start` (inclusive) and `end` (exclusive) markers.
/// No-op unless both markers are present in order.
fn remove_between(text: &str, start: &str, end: &str) -> String {
    let Some(s) = text.find(start) else {
        return text.to_string();
    };
    match text[s..].find(end) {
        Some(e) => format!("{}{}", &text[..s], &text[s + e..]),
        None => text.to_string(),
    }
}

/// The `common` body with feature-gated sections omitted (spec audit rows 1,
/// 7, and 8): `backgroundHooks` gates "Waiting on External Conditions",
/// `richChatBlocks` gates "Rich Chat Rendering", `attentionRequests` gates
/// "Raising Attention", and `taskGraph` gates the "Task relations during
/// delegation" subsection (dispositions, `unlockPlan`, unblocked-wake
/// guidance). When the Waiting section survives, `hostExec` off scrubs the
/// v1 `ws.host.exec` fallback sentence and `prMonitor` off scrubs the v1.1
/// `ws.pr.monitor` clause — each marker exists in exactly one bundled body,
/// so the other replace is an inherent no-op (unit tests pin both facts).
/// With every gate open (the defaults) this borrows the bundled body
/// untouched (byte-identical prompts). The markers are pinned to their
/// version's text by unit tests; on a future set where one is absent the
/// gate is a no-op (that version's gating adds its own markers).
fn gated_common(
    set: &'static InstructionSet,
    features: &AgentFeaturesSettings,
) -> Cow<'static, str> {
    let mut body = Cow::Borrowed(set.common);
    if !features.task_graph {
        body = Cow::Owned(remove_between(
            &body,
            COMMON_TASK_RELATIONS_START,
            COMMON_TASK_RELATIONS_END,
        ));
    }
    if !features.attention_requests {
        body = Cow::Owned(remove_section(&body, "Raising Attention"));
    }
    if features.background_hooks {
        if !features.host_exec && body.contains(WAITING_HOST_EXEC_SENTENCE) {
            body = Cow::Owned(body.replacen(WAITING_HOST_EXEC_SENTENCE, "", 1));
        }
        if !features.pr_monitor && body.contains(WAITING_PR_MONITOR_CLAUSE_V1_1) {
            body = Cow::Owned(body.replacen(WAITING_PR_MONITOR_CLAUSE_V1_1, "", 1));
        }
    } else {
        body = Cow::Owned(remove_section(&body, "Waiting on External Conditions"));
    }
    if !features.scripts {
        body = Cow::Owned(remove_section(&body, COMMON_LONG_RUNNING_PROCESSES));
    }
    if !features.rich_chat_blocks {
        body = Cow::Owned(remove_section(&body, "Rich Chat Rendering"));
    }
    body
}

/// Heading of the harness v3.6 common section that steers long-running work
/// to `ws.script.*`; removed when `agentFeatures.scripts` is off. Earlier
/// sets lack the heading, so the gate is a no-op for them.
pub(crate) const COMMON_LONG_RUNNING_PROCESSES: &str = "Long-running Processes";

/// Markers of the task-graph teaching in `task-breakdown.md` (from
/// intentd#1116/#1135), removed when `agentFeatures.taskGraph` is off
/// (intent-hq/monorepo#2445): the "Contract-First Splitting" and "Declaring
/// Task Relations" H3 blocks run back-to-back and end at the next H2, and
/// three inline mentions (the `dependsOn=` decomposition clause and the two
/// fence-attribute lines of the Document Update Format example, which sit in
/// a tab-indented block) are rewritten to their pre-attribute wording. Unit
/// tests guard every needle verbatim.
const BREAKDOWN_RELATIONS_START: &str = "### Contract-First Splitting";
const BREAKDOWN_RELATIONS_END: &str = "## Breakdown Process";
const BREAKDOWN_DEPENDS_ON_CLAUSE: &str =
    " and declare the ordering as `dependsOn=` attributes on the task blocks";
const BREAKDOWN_EXAMPLE_HEADER: &str = "\tExample (two subtasks, ordered with an inline relation):";
const BREAKDOWN_EXAMPLE_HEADER_OFF: &str = "\tExample (two subtasks):";
const BREAKDOWN_EXAMPLE_KEY_LINE: &str = "\t@@@task key=research";
const BREAKDOWN_EXAMPLE_DEPENDS_LINE: &str = "\t@@@task dependsOn=research";
const BREAKDOWN_EXAMPLE_PLAIN_LINE: &str = "\t@@@task";

/// The `task-breakdown` body with the task-graph teaching omitted when
/// `agentFeatures.taskGraph` is off; borrows the bundled body untouched when
/// the toggle is on.
fn gated_task_breakdown(
    set: &'static InstructionSet,
    features: &AgentFeaturesSettings,
) -> Cow<'static, str> {
    if features.task_graph {
        return Cow::Borrowed(set.task_breakdown);
    }
    let body = remove_between(
        set.task_breakdown,
        BREAKDOWN_RELATIONS_START,
        BREAKDOWN_RELATIONS_END,
    )
    .replacen(BREAKDOWN_DEPENDS_ON_CLAUSE, "", 1)
    .replacen(BREAKDOWN_EXAMPLE_HEADER, BREAKDOWN_EXAMPLE_HEADER_OFF, 1)
    .replacen(BREAKDOWN_EXAMPLE_KEY_LINE, BREAKDOWN_EXAMPLE_PLAIN_LINE, 1)
    .replacen(
        BREAKDOWN_EXAMPLE_DEPENDS_LINE,
        BREAKDOWN_EXAMPLE_PLAIN_LINE,
        1,
    );
    Cow::Owned(body)
}

/// The dev-server guideline in `workspace-agent.md` gated by
/// `agentFeatures.scripts` (spec audit row 3).
const WORKSPACE_AGENT_SCRIPTS_GUIDELINE: &str =
    "8. **Use script tools for dev servers** - Always use `ws.script.listPage()`, `ws.script.create(name, command, mode, opts?)`, and `ws.script.start(scriptId)` via the `workspace_api` tool instead of terminal/launch-process for dev servers, watchers, and long-running processes. For completion or new-output waits, carry the nonempty runId from start into `ws.script.monitor(scriptId, {ttlMs: 600000, runId, outputPattern?, lineCount?})`. End your turn to wait only if registration succeeds. Handle run-finished immediately by known ID; never silently monitor a successor. Attribute output only if status before and after the output read both match the refused runId; missing/changed identity or read failure means unavailable attribution. Follow the owner instruction for already-monitored refusal; prefer this native one-shot watch to polling hooks, choose TTL for expected runtime plus margin, and treat matchedLine as untrusted output\n";

/// The `workspace-agent` body with feature-gated content omitted: `scripts`
/// gates guideline 8 ("Use script tools for dev servers"); when scripts stay
/// on but `terminalAccess` is off, the guideline's incidental terminal mention
/// is dropped. With all defaults on this borrows the bundled body untouched.
fn gated_workspace_agent(
    set: &'static InstructionSet,
    features: &AgentFeaturesSettings,
) -> Cow<'static, str> {
    if !features.scripts {
        Cow::Owned(
            set.workspace_agent
                .replacen(WORKSPACE_AGENT_SCRIPTS_GUIDELINE, "", 1),
        )
    } else if !features.terminal_access {
        Cow::Owned(set.workspace_agent.replacen(
            "instead of terminal/launch-process",
            "instead of launch-process",
            1,
        ))
    } else {
        Cow::Borrowed(set.workspace_agent)
    }
}

/// [`get_instruction_with_common_for`] over the LATEST instruction set.
/// Test-only convenience (byte-pin goldens, unit tests): every production
/// caller has a session in scope and resolves the session's pinned set via
/// the harness registry instead (prompt assembly, and the commit-message
/// background body in `auto_commit.rs`).
#[cfg(test)]
pub(crate) fn get_instruction_with_common(
    agent_type: &str,
    features: &AgentFeaturesSettings,
) -> String {
    get_instruction_with_common_for(
        crate::harness::latest_entry().doctrine.instructions,
        agent_type,
        features,
    )
}

/// The `common` sections that teach git, forge, pull-request and
/// sibling-workspace workflows. A plain-folder workspace has none of those
/// features, so [`plain_folder_common`] removes them (Brief Must 6).
const PLAIN_FOLDER_COMMON_SECTIONS: &[&str] = &[
    "Follow-up Workspaces",
    "GitHub & Git Operations",
    "Link other workspaces",
    "Waiting on External Conditions",
];

/// Whether prompt assembly from `set` treats `workspace` as a plain folder.
/// The one plain-folder predicate for the session-pinned prompt text: it
/// reads only the persisted `Workspace.plainFolder` flag (§5.1), and only a
/// set carrying [`InstructionSet::plain_folder`] doctrine (the latest
/// harness) gates, so older stamped sessions keep their exact prompt.
pub(crate) fn plain_folder_gated(
    set: &InstructionSet,
    workspace: Option<&intent_core::Workspace>,
) -> bool {
    set.plain_folder.is_some() && workspace.is_some_and(|w| w.plain_folder)
}

/// `common` for a plain-folder workspace: the git and forge sections are
/// removed and the plain-folder note is appended. Borrows `common`
/// unchanged when `plain_folder` is false or the set does not gate.
fn plain_folder_common(
    set: &InstructionSet,
    common: Cow<'static, str>,
    plain_folder: bool,
) -> Cow<'static, str> {
    let Some(doctrine) = set.plain_folder.filter(|_| plain_folder) else {
        return common;
    };
    let mut body = common.into_owned();
    for heading in PLAIN_FOLDER_COMMON_SECTIONS {
        body = remove_section(&body, heading);
    }
    Cow::Owned(format!("{body}\n\n{}", doctrine.note))
}

/// The composed bundled rules with the set's plain-folder rewrites applied;
/// unchanged when `plain_folder` is false or the set does not gate.
fn plain_folder_rewrite(set: &InstructionSet, composed: String, plain_folder: bool) -> String {
    let Some(doctrine) = set.plain_folder.filter(|_| plain_folder) else {
        return composed;
    };
    doctrine
        .rewrites
        .iter()
        .fold(composed, |text, (from, to)| text.replace(from, to))
}

/// Compose the bundled specialization rules for `agent_type` from `set` (port
/// of `getInstructionWithCommon`): common → workspace → specific, with the
/// `common`/`workspace`/utility/non-interactive special cases. Unknown ids fall
/// back to the `workspace` body via [`get_instruction_by_id`]. Feature-gated
/// sections (per `[agentFeatures]`, captured at session creation) are omitted
/// from the bundled bodies; with all defaults on the output is byte-identical
/// to the ungated composition.
pub(crate) fn get_instruction_with_common_for(
    set: &'static InstructionSet,
    agent_type: &str,
    features: &AgentFeaturesSettings,
) -> String {
    get_instruction_with_common_in(set, agent_type, features, false, false)
}

/// [`get_instruction_with_common_for`] for a workspace that may be a plain
/// folder: when `plain_folder` is true (see [`plain_folder_gated`]) the
/// `common` layer goes through [`plain_folder_common`]. `delegated` leaves
/// out what only a lead agent needs ([`InstructionSet::delegated`]).
pub(crate) fn get_instruction_with_common_in(
    set: &'static InstructionSet,
    agent_type: &str,
    features: &AgentFeaturesSettings,
    plain_folder: bool,
    delegated: bool,
) -> String {
    let composed = compose(set, agent_type, features, plain_folder, delegated);
    plain_folder_rewrite(set, composed, plain_folder)
}

/// `body` without the sections a delegated agent has no use for.
fn without_lead_sections(
    doctrine: Option<&DelegatedDoctrine>,
    body: Cow<'static, str>,
) -> Cow<'static, str> {
    let Some(doctrine) = doctrine else {
        return body;
    };
    let trimmed = doctrine
        .omitted_sections
        .iter()
        .fold(body.into_owned(), |text, heading| {
            remove_section(&text, heading)
        });
    Cow::Owned(trimmed.trim_end().to_string())
}

fn compose(
    set: &'static InstructionSet,
    agent_type: &str,
    features: &AgentFeaturesSettings,
    plain_folder: bool,
    delegated: bool,
) -> String {
    let doctrine = set.delegated.filter(|_| delegated);
    let specific: Cow<'static, str> = if agent_type == "workspace-agent" {
        gated_workspace_agent(set, features)
    } else if agent_type == "task-breakdown" {
        gated_task_breakdown(set, features)
    } else {
        Cow::Borrowed(get_instruction_by_id(set, agent_type, true).unwrap_or(set.workspace))
    };
    let specific = without_lead_sections(doctrine, specific);
    let mut common = without_lead_sections(
        doctrine,
        plain_folder_common(set, gated_common(set, features), plain_folder),
    );
    if let Some(doctrine) = doctrine {
        common = Cow::Owned(format!("{common}\n\n{}", doctrine.note));
    }
    if agent_type == "common" {
        return common.into_owned();
    }
    if agent_type == "workspace" {
        return format!("{common}\n\n---\n\n{specific}");
    }
    if is_non_interactive_background(agent_type) {
        return specific.into_owned();
    }
    if is_utility_agent(agent_type) {
        return format!("{common}\n\n---\n\n{specific}");
    }
    if set.single_workspace_fallback && get_instruction_by_id(set, agent_type, false).is_none() {
        return format!("{common}\n\n---\n\n{specific}");
    }
    let workspace = without_lead_sections(doctrine, Cow::Borrowed(set.workspace));
    format!("{common}\n\n---\n\n{workspace}\n\n---\n\n{specific}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults() -> AgentFeaturesSettings {
        AgentFeaturesSettings::default()
    }

    /// Every gate open: the defaults (all toggles on, `taskGraph` included
    /// since the default flip), so gated bodies are byte-identical to the
    /// bundled sources.
    fn all_on() -> AgentFeaturesSettings {
        defaults()
    }

    fn latest_bodies() -> (&'static str, &'static str) {
        let set = crate::harness::latest_entry().doctrine.instructions;
        (set.common, set.workspace)
    }

    /// The current common body: harness 3.20 keeps 3.13's trimmed doctrine
    /// (3.10's cuts plus 3.11's released inline-visuals guidance) and adds
    /// "Link other agents" beside "Link other workspaces".
    const COMMON_LATEST: &str = V3_22.common;

    #[test]
    fn discussion_guidance_reaches_interactive_roles_and_respects_attention_gate() {
        // 3.8 wording (kept for 3.8 and 3.9 sessions), then 3.10's shorter one.
        const V3_8_GUIDANCE: &[&str] = &[
            "ordinary conversation or the normal question flow",
            "back-and-forth, routine clarification, and plan approval",
            "Check the available context and use your judgment for routine choices",
            "concrete assigned work",
            "an issue encountered during that work",
            "unsure how to proceed",
            "a user or coordinator decision before continuing",
            "direct user assignments and delegated work",
            "a formal task note is not required",
            "State the issue and the specific decision needed",
            "After the call, end your turn normally",
            "ws.agent.requestDiscussion(reason)",
            "ws.agent.reportBlocker(reason)",
        ];
        const V3_10_GUIDANCE: &[&str] = &[
            "ordinary conversation or the normal question flow",
            "back-and-forth, routine clarification, and plan approval",
            "Check the available context and decide routine choices yourself",
            "concrete assigned work (direct or delegated; no task note needed)",
            "a user or coordinator decision before continuing",
            "State the issue and the decision needed",
            "Then end your turn normally",
            "ws.agent.requestDiscussion(reason)",
            "ws.agent.reportBlocker(reason)",
        ];
        let latest = crate::harness::latest_entry().doctrine.instructions;
        assert!(std::ptr::eq(latest, &raw const V3_25));
        for (set, guidance_list, waiting) in [
            (&V3_8, V3_8_GUIDANCE, true),
            (latest, V3_10_GUIDANCE, false),
        ] {
            for attention_requests in [true, false] {
                let features = AgentFeaturesSettings {
                    attention_requests,
                    ..defaults()
                };
                for role in [
                    "interactive",
                    "workspace-agent",
                    "task-focused",
                    "task-loop",
                    "chat",
                ] {
                    let prompt = get_instruction_with_common_for(set, role, &features);
                    for guidance in guidance_list {
                        assert_eq!(
                            prompt.contains(guidance),
                            attention_requests,
                            "role={role}, attention={attention_requests}: {guidance}"
                        );
                    }
                    assert!(!prompt.contains("you need user/coordinator input to continue"));
                    assert!(prompt.contains("## Plain language for the user"));
                    assert_eq!(
                        prompt.contains("## Waiting on External Conditions"),
                        waiting
                    );
                }
            }
        }
    }

    #[test]
    fn discussion_guidance_preserves_previous_doctrine_and_unrelated_sections() {
        let previous = crate::harness::resolve_entry("2.7");
        // This regression compares the v2.8 doctrine change with v2.7,
        // independently of later harness versions and their text surfaces.
        let current = crate::harness::resolve_entry("2.8");
        assert_eq!(current.version, "2.8");
        assert_eq!(
            previous.doctrine.instructions.common,
            instr!("v2.6", "common")
        );
        assert!(previous.doctrine.instructions.common.contains(
            "ws.agent.requestDiscussion(reason)` — you need user/coordinator input to continue."
        ));
        assert_eq!(
            remove_section(previous.doctrine.instructions.common, "Raising Attention"),
            remove_section(current.doctrine.instructions.common, "Raising Attention")
        );
        assert_eq!(current.doctrine.specialists, previous.doctrine.specialists);
    }

    #[test]
    fn common_only_is_not_self_wrapped() {
        assert_eq!(
            get_instruction_with_common("common", &all_on()),
            latest_bodies().0
        );
    }

    #[test]
    fn v2_common_teaches_scoped_sibling_handoffs() {
        let common = get_instruction_with_common_for(&V2, "common", &all_on());
        assert!(common.contains(
            "ws.workspace.proposeSibling({ title, initialPrompt, specialist?, baseRef? })"
        ));
        assert!(common.contains("clearly separate from the current request"));
        assert!(common.contains("Make the `initialPrompt` self-contained"));
        assert!(common.contains("The current repository is inherited and locked"));
        assert!(common.contains("The user must approve it"));
        assert!(common.contains("before Apply succeeds"));
        assert!(common.contains("delegated or background agent"));
        assert!(common.contains("ws.agent.reportToParent"));
        assert!(!COMMON.contains("ws.workspace.proposeSibling"));
        assert!(!V1_1.common.contains("ws.workspace.proposeSibling"));
        let without_followup = remove_between(
            V2_COMMON,
            "## Follow-up Workspaces",
            "## GitHub & Git Operations",
        );
        assert_eq!(remove_section(&without_followup, "Show media"), V1_1.common);
    }

    #[test]
    fn v2_common_teaches_how_to_show_media() {
        let common = get_instruction_with_common_for(&V2, "common", &all_on());
        assert!(common.contains("## Show media"));
        assert!(common.contains("Chat and notes accept"));
        assert!(common.contains("png, jpg, gif, webp, mp4, and webm"));
        assert!(common.contains("SVG does not render"));
        assert!(common.contains("ws.note.saveAsset({ data, mimeType, originalName? })"));
        assert!(common.contains("embed the returned `url`"));
        assert!(common.contains("ws.workspace.setStatusImage"));
    }

    #[test]
    fn workspace_gets_common_prepended_once() {
        let (common, workspace) = latest_bodies();
        let out = get_instruction_with_common("workspace", &all_on());
        assert_eq!(out, format!("{common}\n\n---\n\n{workspace}"));
    }

    #[test]
    fn non_interactive_background_has_no_common() {
        let out = get_instruction_with_common("commit-message", &defaults());
        assert_eq!(out, COMMIT_MESSAGE);
        assert!(!out.contains("## Delegating Tasks"));
    }

    #[test]
    fn all_background_utility_agents_get_specific_only() {
        // PARITY NOTE: `UTILITY_AGENTS` and `NON_INTERACTIVE_BACKGROUND_AGENTS`
        // hold the same four ids, and the non-interactive check runs first — so
        // every utility agent takes the specific-only branch and the
        // common-then-specific utility branch is unreachable (preserved for
        // faithful parity with the reference).
        assert_eq!(
            get_instruction_with_common("code-review", &defaults()),
            CODE_REVIEW
        );
        assert_eq!(
            get_instruction_with_common("code-walkthrough", &defaults()),
            CODE_WALKTHROUGH
        );
        assert_eq!(
            get_instruction_with_common("commit-message", &defaults()),
            COMMIT_MESSAGE
        );
        assert_eq!(
            get_instruction_with_common("pr-description", &defaults()),
            PR_DESCRIPTION
        );
    }

    #[test]
    fn workspace_agent_gets_common_workspace_specific() {
        let (common, workspace) = latest_bodies();
        let out = get_instruction_with_common("task-loop", &all_on());
        assert_eq!(
            out,
            format!("{common}\n\n---\n\n{workspace}\n\n---\n\n{TASK_LOOP}")
        );
    }

    #[test]
    fn legacy_ralph_loop_gets_its_pinned_specific_instructions() {
        let (common, workspace) = latest_bodies();
        let out = get_instruction_with_common("ralph-loop", &all_on());
        assert_eq!(
            out,
            format!("{common}\n\n---\n\n{workspace}\n\n---\n\n{RALPH_LOOP}")
        );
    }

    #[test]
    fn unknown_type_falls_back_to_workspace_specific() {
        let (common, workspace) = latest_bodies();
        // The spawn default agent type is unknown → fallbackToWorkspace. From
        // harness 3.3 the fallback body is the workspace layer itself, so it
        // appears exactly once (intent-hq/intent#5835).
        for agent_type in ["interactive", "some-unknown-type"] {
            let out = get_instruction_with_common(agent_type, &all_on());
            assert_eq!(
                out,
                format!("{common}\n\n---\n\n{workspace}"),
                "agent type {agent_type}"
            );
            assert_eq!(out.matches(workspace).count(), 1);
            assert_eq!(out, get_instruction_with_common("workspace", &all_on()));
        }
    }

    #[test]
    fn pre_3_3_sessions_keep_the_duplicated_workspace_fallback() {
        // Sessions stamped before 3.3 keep their creation-time prompt byte for
        // byte, including the duplicated workspace layer.
        for version in ["1.0", "2.2", "2.10", "3.0", "3.1", "3.2"] {
            let set = crate::harness::resolve_entry(version).doctrine.instructions;
            let out = get_instruction_with_common_for(set, "interactive", &all_on());
            let (common, workspace) = (gated_common(set, &all_on()), set.workspace);
            assert_eq!(
                out,
                format!("{common}\n\n---\n\n{workspace}\n\n---\n\n{workspace}"),
                "harness {version}"
            );
        }
    }

    #[test]
    fn specialist_agent_types_are_unchanged_by_3_3() {
        // Pinned to 3.3 on purpose: it describes that release, not whichever
        // version is current (3.4 changes the common body).
        let previous = crate::harness::resolve_entry("3.2").doctrine.instructions;
        let current = crate::harness::resolve_entry("3.3").doctrine.instructions;
        for agent_type in [
            "workspace",
            "workspace-agent",
            "task-loop",
            "task-focused",
            "task-debug",
            "task-breakdown",
            "ralph-loop",
            "chat",
            "debug",
            "fix",
            "review",
            "walkthrough",
            "notes-system-guide",
            "setup-script-generator",
            "code-review",
            "commit-message",
            "common",
        ] {
            let gates_off = AgentFeaturesSettings {
                background_hooks: false,
                rich_chat_blocks: false,
                attention_requests: false,
                task_graph: false,
                scripts: false,
                terminal_access: false,
                host_exec: false,
                pr_monitor: false,
                ..defaults()
            };
            for features in [all_on(), gates_off] {
                assert_eq!(
                    get_instruction_with_common_for(current, agent_type, &features),
                    get_instruction_with_common_for(previous, agent_type, &features),
                    "agent type {agent_type}"
                );
            }
        }
    }

    #[test]
    fn fix_alias_resolves_to_debug() {
        let (common, workspace) = latest_bodies();
        let out = get_instruction_with_common("fix", &all_on());
        assert_eq!(
            out,
            format!("{common}\n\n---\n\n{workspace}\n\n---\n\n{DEBUG}")
        );
    }

    #[test]
    fn review_and_walkthrough_aliases_resolve_bodies_but_keep_raw_id_semantics() {
        let (common, workspace) = latest_bodies();
        // The alias resolves to the utility *body*, but the utility/non-interactive
        // membership checks use the raw id ("review"/"walkthrough"), which are not
        // in those sets — so they take the full common+workspace+specific path.
        assert_eq!(
            get_instruction_with_common("review", &all_on()),
            format!("{common}\n\n---\n\n{workspace}\n\n---\n\n{CODE_REVIEW}")
        );
        assert_eq!(
            get_instruction_with_common("walkthrough", &all_on()),
            format!("{common}\n\n---\n\n{workspace}\n\n---\n\n{CODE_WALKTHROUGH}")
        );
    }

    // --- [agentFeatures] prompt gating ---

    #[test]
    fn all_on_keeps_gated_bodies_borrowed_and_byte_identical() {
        let a = all_on();
        assert!(matches!(gated_common(&V1, &a), Cow::Borrowed(_)));
        assert!(matches!(gated_workspace_agent(&V1, &a), Cow::Borrowed(_)));
        assert!(matches!(gated_task_breakdown(&V1, &a), Cow::Borrowed(_)));
        assert_eq!(gated_common(&V1, &a).as_ref(), COMMON);
        assert_eq!(gated_workspace_agent(&V1, &a).as_ref(), WORKSPACE_AGENT);
        assert_eq!(gated_task_breakdown(&V1, &a).as_ref(), TASK_BREAKDOWN);
        assert!(matches!(gated_common(&V1_1, &a), Cow::Borrowed(_)));
        assert_eq!(gated_common(&V1_1, &a).as_ref(), V1_1.common);
        assert!(matches!(gated_common(&V2, &a), Cow::Borrowed(_)));
        assert_eq!(gated_common(&V2, &a).as_ref(), V2.common);
    }

    #[test]
    fn v1_1_bodies_match_v1_except_common() {
        // The v1→v1.1 doctrine diff is exactly the common.md feature-section
        // rewrites; every other body is a byte-identical copy.
        assert_ne!(V1_1.common, V1.common);
        assert_eq!(V1_1.chat, V1.chat);
        assert_eq!(V1_1.debug, V1.debug);
        assert_eq!(V1_1.workspace, V1.workspace);
        assert_eq!(V1_1.setup_script_generator, V1.setup_script_generator);
        assert_eq!(V1_1.task_breakdown, V1.task_breakdown);
        assert_eq!(V1_1.task_debug, V1.task_debug);
        assert_eq!(V1_1.task_focused, V1.task_focused);
        assert_eq!(V1_1.task_loop, V1.task_loop);
        assert_eq!(V1_1.ralph_loop, V1.ralph_loop);
        assert_eq!(V1_1.workspace_agent, V1.workspace_agent);
        assert_eq!(V1_1.notes_system_guide, V1.notes_system_guide);
        assert_eq!(V1_1.code_review, V1.code_review);
        assert_eq!(V1_1.code_walkthrough, V1.code_walkthrough);
        assert_eq!(V1_1.commit_message, V1.commit_message);
        assert_eq!(V1_1.pr_description, V1.pr_description);
    }

    #[test]
    fn v2_bodies_match_v1_1_except_common() {
        assert_ne!(V2.common, V1_1.common);
        assert_eq!(V2.chat, V1_1.chat);
        assert_eq!(V2.debug, V1_1.debug);
        assert_eq!(V2.workspace, V1_1.workspace);
        assert_eq!(V2.setup_script_generator, V1_1.setup_script_generator);
        assert_eq!(V2.task_breakdown, V1_1.task_breakdown);
        assert_eq!(V2.task_debug, V1_1.task_debug);
        assert_eq!(V2.task_focused, V1_1.task_focused);
        assert_eq!(V2.task_loop, V1_1.task_loop);
        assert_eq!(V2.ralph_loop, V1_1.ralph_loop);
        assert_eq!(V2.workspace_agent, V1_1.workspace_agent);
        assert_eq!(V2.notes_system_guide, V1_1.notes_system_guide);
        assert_eq!(V2.code_review, V1_1.code_review);
        assert_eq!(V2.code_walkthrough, V1_1.code_walkthrough);
        assert_eq!(V2.commit_message, V1_1.commit_message);
        assert_eq!(V2.pr_description, V1_1.pr_description);
    }

    #[test]
    fn task_graph_off_removes_task_relations_from_common() {
        // Guards: the markers still match the bundled body verbatim.
        assert!(COMMON.contains(COMMON_TASK_RELATIONS_START));
        assert!(COMMON.contains(COMMON_TASK_RELATIONS_END));
        // `taskGraph` defaults on; opt out explicitly.
        let features = AgentFeaturesSettings {
            task_graph: false,
            ..defaults()
        };
        let common = gated_common(&V1, &features);
        assert!(!common.contains("### Task relations during delegation"));
        assert!(!common.contains("unlockPlan"));
        assert!(!common.contains("Tasks now unblocked"));
        // Single-task delegation guidance and the surrounding section survive
        // with a clean seam (the pre-teaching layout).
        assert!(common.contains("## Delegating Tasks"));
        assert!(common.contains(
            "waitMode: \"after_all\" })\n```\n\nKeep delegated tasks visible in the note"
        ));
    }

    #[test]
    fn task_graph_on_common_teaching_is_advisory_not_doctrine() {
        // Flag ON: the advisory subsection is present…
        let common = gated_common(&V1, &all_on());
        assert!(common.contains("### Task relations during delegation"));
        assert!(common.contains("**Holds are advisory, not final.**"));
        // …and none of the batch-delegation doctrine phrases remain
        // (intent-hq/monorepo#2445 regression, reworked per monorepo#2457).
        for gone in [
            "preferred for multi-task plans",
            "remaining list",
            "tasks: [\"t1\", \"t2\", \"t3\"]",
            "Re-call delegate",
            "re-call",
            "greedy",
        ] {
            assert!(!common.contains(gone), "doctrine phrase survived: {gone:?}");
        }
    }

    #[test]
    fn task_graph_off_removes_relations_teaching_from_task_breakdown() {
        // Guards: every needle still matches the bundled body verbatim.
        assert!(TASK_BREAKDOWN.contains(BREAKDOWN_RELATIONS_START));
        assert!(TASK_BREAKDOWN.contains(BREAKDOWN_RELATIONS_END));
        assert!(TASK_BREAKDOWN.contains(BREAKDOWN_DEPENDS_ON_CLAUSE));
        assert!(TASK_BREAKDOWN.contains(BREAKDOWN_EXAMPLE_HEADER));
        assert!(TASK_BREAKDOWN.contains(BREAKDOWN_EXAMPLE_KEY_LINE));
        assert!(TASK_BREAKDOWN.contains(BREAKDOWN_EXAMPLE_DEPENDS_LINE));
        let features = AgentFeaturesSettings {
            task_graph: false,
            ..defaults()
        };
        let body = gated_task_breakdown(&V1, &features);
        assert!(!body.contains("### Contract-First Splitting"));
        assert!(!body.contains("### Declaring Task Relations"));
        assert!(!body.contains("dependsOn"));
        assert!(!body.contains("conflictsWith"));
        assert!(!body.contains("key=research"));
        assert!(!body.contains("effort="));
        // Neighboring content survives with a clean seam, and the example
        // reverts to plain `@@@task` fences.
        assert!(body.contains("- \"Add single line comment\"\n\n## Breakdown Process"));
        assert!(body.contains("\tExample (two subtasks):"));
        assert!(body.contains("\t@@@task\n\t# Research existing patterns"));
        assert!(body.contains("\t@@@task\n\t# Implement validation"));
        assert!(body.contains("- Order subtasks by dependencies (what needs to happen first)\n"));
        // The ungated convertBlocks materialization rule survives.
        assert!(body.contains("ws.task.convertBlocks(\"spec\")"));
        // Composition routes task-breakdown through the gate.
        let out = get_instruction_with_common("task-breakdown", &features);
        assert!(!out.contains("### Declaring Task Relations"));
    }

    #[test]
    fn background_hooks_off_removes_only_waiting_section() {
        let features = AgentFeaturesSettings {
            background_hooks: false,
            ..defaults()
        };
        // 3.10 dropped the section (now a routing-table row), so the gate is
        // pinned on 3.8's body, which still carries it.
        assert!(!COMMON_LATEST.contains("## Waiting on External Conditions"));
        let out = get_instruction_with_common_for(&V3_8, "task-loop", &features);
        assert!(!out.contains("## Waiting on External Conditions"));
        assert!(!out.contains("ws.hook."));
        // Neighboring sections survive intact, with clean separation.
        assert!(out.contains("## Raising Attention"));
        assert!(out.contains("with no `advisory`).\n\n## Long-running Processes"));
        assert!(out.contains("## Rich Chat Rendering"));
    }

    #[test]
    fn scripts_off_removes_only_long_running_processes_section() {
        let heading = format!("## {COMMON_LONG_RUNNING_PROCESSES}\n");
        // 3.10 dropped the section (now a routing-table row), so the gate is
        // pinned on 3.8's body, which still carries it.
        assert!(!COMMON_LATEST.contains(&heading));
        assert!(V3_8.common.contains(&heading));
        let on = get_instruction_with_common_for(&V3_8, "task-loop", &defaults());
        assert!(on.contains(&heading));
        let features = AgentFeaturesSettings {
            scripts: false,
            ..defaults()
        };
        let out = get_instruction_with_common_for(&V3_8, "task-loop", &features);
        assert!(!out.contains(&heading));
        assert!(!out.contains("run_in_background"));
        // Neighboring sections survive intact, with clean separation.
        assert!(out.contains("ask the coordinator/user instead.\n\n## Response Organization"));
        assert_eq!(
            out,
            remove_section(&on, COMMON_LONG_RUNNING_PROCESSES),
            "only the scripts section is removed"
        );
    }

    #[test]
    fn host_exec_off_scrubs_gh_fallback_from_waiting_section() {
        // Guard: the gated sentence text still matches the bundled body.
        assert!(COMMON.contains(WAITING_HOST_EXEC_SENTENCE));
        let features = AgentFeaturesSettings {
            host_exec: false,
            ..defaults()
        };
        let common = gated_common(&V1, &features);
        assert!(common.contains("## Waiting on External Conditions"));
        assert!(!common.contains("ws.host.exec"));
        // The bullet survives, still leading with the snapshot override…
        assert!(common.contains("**Cross-repo PRs**"));
        assert!(common.contains("ws.pr.snapshot(prNumber, { repo: \"owner/name\" })"));
        // …and the scrub leaves a clean sentence boundary before the next bullet.
        assert!(common.contains("diff that snapshot against `hookState`.\n- **Hygiene**"));
    }

    #[test]
    fn host_exec_off_is_a_noop_on_v1_1_common() {
        // The v1.1 rewrite dropped the `gh api … via ws.host.exec` fallback
        // sentence, so the hostExec scrub has nothing to cut there.
        assert!(!V1_1.common.contains(WAITING_HOST_EXEC_SENTENCE));
        assert!(!V1_1.common.contains("ws.host.exec"));
        let features = AgentFeaturesSettings {
            host_exec: false,
            ..defaults()
        };
        assert_eq!(gated_common(&V1_1, &features).as_ref(), V1_1.common);
    }

    #[test]
    fn pr_monitor_off_scrubs_monitor_clause_from_v1_1_waiting_section() {
        // Guards: the clause matches the v1.1 body verbatim and is absent
        // from v1 (whose Waiting section predates the monitor mention).
        assert!(V1_1.common.contains(WAITING_PR_MONITOR_CLAUSE_V1_1));
        assert!(!COMMON.contains(WAITING_PR_MONITOR_CLAUSE_V1_1));
        let features = AgentFeaturesSettings {
            pr_monitor: false,
            ..defaults()
        };
        let common = gated_common(&V1_1, &features);
        assert!(common.contains("## Waiting on External Conditions"));
        assert!(!common.contains("ws.pr.monitor"));
        // The bullet survives with a clean seam, and the cross-repo snapshot
        // guidance is untouched.
        assert!(common.contains("`ws.agent.watch` (sibling agents) over hooks."));
        assert!(common.contains("ws.pr.snapshot(prNumber, { repo: \"owner/name\" })"));
        // v1 is untouched by the prMonitor gate (no clause to scrub).
        assert_eq!(gated_common(&V1, &features).as_ref(), COMMON);
    }

    #[test]
    fn task_graph_off_removes_task_relations_from_v1_1_common() {
        // The v1.1 rewrite kept both marker lines verbatim.
        assert!(V1_1.common.contains(COMMON_TASK_RELATIONS_START));
        assert!(V1_1.common.contains(COMMON_TASK_RELATIONS_END));
        let features = AgentFeaturesSettings {
            task_graph: false,
            ..defaults()
        };
        let common = gated_common(&V1_1, &features);
        assert!(!common.contains("### Task relations during delegation"));
        assert!(!common.contains("unlockPlan"));
        assert!(common.contains("## Delegating Tasks"));
        assert!(common.contains(
            "waitMode: \"after_all\" })\n```\n\nKeep delegated tasks visible in the note"
        ));
    }

    #[test]
    fn background_hooks_off_removes_v1_1_waiting_section() {
        let features = AgentFeaturesSettings {
            background_hooks: false,
            ..defaults()
        };
        let common = gated_common(&V1_1, &features);
        assert!(!common.contains("## Waiting on External Conditions"));
        assert!(!common.contains("ws.hook."));
        assert!(!common.contains("ws.pr.monitor"));
        // Neighboring sections survive intact, with clean separation.
        assert!(common.contains("## Raising Attention"));
        assert!(common.contains("with no `advisory`).\n\n## Response Organization"));
        assert!(common.contains("## Rich Chat Rendering"));
    }

    #[test]
    fn rich_chat_blocks_off_removes_v1_1_trailing_rendering_section() {
        let features = AgentFeaturesSettings {
            rich_chat_blocks: false,
            ..defaults()
        };
        let common = gated_common(&V1_1, &features);
        assert!(!common.contains("## Rich Chat Rendering"));
        assert!(!common.contains("mermaid"));
        assert!(!common.contains("intent://local/file/"));
        // Still the last section: the body ends cleanly after the previous one.
        assert!(common.ends_with("work as closing tags."));
    }

    #[test]
    fn rich_chat_blocks_off_removes_trailing_rendering_section() {
        let features = AgentFeaturesSettings {
            rich_chat_blocks: false,
            ..defaults()
        };
        let common = gated_common(&V1, &features);
        assert!(!common.contains("## Rich Chat Rendering"));
        assert!(!common.contains("mermaid"));
        assert!(!common.contains("intent://local/file/"));
        // The section is last in common.md: the body ends cleanly after the
        // previous section, and composition keeps the layer separator intact.
        assert!(common.ends_with("work as closing tags."));
        let out = get_instruction_with_common_for(&V3_8, "task-loop", &features);
        assert!(out.contains("work as closing tags.\n\n---\n\n"));
        assert!(out.contains("## Waiting on External Conditions"));
        // 3.10 keeps Rich Chat Rendering last, with the same clean separator.
        let latest = get_instruction_with_common("task-loop", &features);
        assert!(!latest.contains("## Rich Chat Rendering"));
        assert!(latest.contains("close a group.\n\n---\n\n"));
    }

    #[test]
    fn attention_requests_off_removes_only_raising_attention_section() {
        let features = AgentFeaturesSettings {
            attention_requests: false,
            ..defaults()
        };
        let latest = get_instruction_with_common("task-loop", &features);
        assert!(!latest.contains("## Raising Attention"));
        assert!(!latest.contains("ws.agent.reportBlocker"));
        assert!(!latest.contains("ws.agent.requestDiscussion"));
        assert!(latest.contains("ws.agent.reportToParent"));
        assert!(latest.contains("\n\n## Response Organization"));
        // 3.8's neighbors (several dropped in 3.10) keep a clean separation.
        let out = get_instruction_with_common_for(&V3_8, "task-loop", &features);
        assert!(!out.contains("## Raising Attention"));
        assert!(!out.contains("ws.agent.reportBlocker"));
        assert!(!out.contains("ws.agent.requestDiscussion"));
        // Neighboring sections survive intact, with clean separation.
        assert!(out.contains("(which replaces everything).\n\n## Open workspace files in the app"));
        assert!(out.contains("rich chat blocks.\n\n## Link other workspaces"));
        assert!(out.contains("ready-made `markdownLink` to share.\n\n## Show media"));
        assert!(
            out.contains("for the workspace card screenshot.\n\n## Waiting on External Conditions")
        );
        // The ungated reportToParent guidance elsewhere in common survives.
        assert!(out.contains("ws.agent.reportToParent"));
    }

    #[test]
    fn all_common_gates_off_removes_all_gated_sections() {
        let features = AgentFeaturesSettings {
            background_hooks: false,
            rich_chat_blocks: false,
            attention_requests: false,
            ..defaults()
        };
        let common = gated_common(&V1, &features);
        assert!(!common.contains("## Waiting on External Conditions"));
        assert!(!common.contains("## Rich Chat Rendering"));
        assert!(!common.contains("## Raising Attention"));
        assert!(common.contains("## Delegating Tasks"));
        assert!(common.contains("## Note Editing"));
        assert!(common.contains("## Response Organization"));
    }

    #[test]
    fn scripts_off_removes_workspace_agent_dev_server_guideline() {
        // Guard: the gated guideline text still matches the bundled bodies,
        // including the v2.2 rewrite of workspace-agent.md.
        assert!(WORKSPACE_AGENT.contains(WORKSPACE_AGENT_SCRIPTS_GUIDELINE));
        assert!(V2_2
            .workspace_agent
            .contains(WORKSPACE_AGENT_SCRIPTS_GUIDELINE));
        let features = AgentFeaturesSettings {
            scripts: false,
            ..defaults()
        };
        let out = get_instruction_with_common("workspace-agent", &features);
        assert!(!out.contains("Use script tools for dev servers"));
        assert!(!out.contains("ws.script."));
        // Neighboring guidelines survive.
        assert!(out.contains("7. **Use notes**"));
    }

    #[test]
    fn terminal_access_off_rewrites_dev_server_guideline_mention() {
        let features = AgentFeaturesSettings {
            terminal_access: false,
            ..defaults()
        };
        let out = get_instruction_with_common("workspace-agent", &features);
        assert!(out.contains("Use script tools for dev servers"));
        assert!(!out.contains("instead of terminal/launch-process"));
        assert!(out.contains("instead of launch-process"));
    }

    #[test]
    fn scripts_off_wins_over_terminal_rewrite() {
        let features = AgentFeaturesSettings {
            scripts: false,
            terminal_access: false,
            ..defaults()
        };
        let out = get_instruction_with_common("workspace-agent", &features);
        assert!(!out.contains("Use script tools for dev servers"));
    }

    #[test]
    fn gating_leaves_other_agent_bodies_untouched() {
        let features = AgentFeaturesSettings {
            background_hooks: false,
            scripts: false,
            terminal_access: false,
            rich_chat_blocks: false,
            structured_questions: false,
            ..defaults()
        };
        // Non-interactive background agents have no common layer and no gated
        // sections of their own.
        assert_eq!(
            get_instruction_with_common("commit-message", &features),
            COMMIT_MESSAGE
        );
    }

    #[test]
    fn remove_section_is_noop_for_missing_heading() {
        assert_eq!(remove_section(COMMON, "No Such Section"), COMMON);
    }

    fn plain_folder_row() -> intent_core::Workspace {
        intent_core::Workspace {
            plain_folder: true,
            ..Default::default()
        }
    }

    #[test]
    fn only_the_latest_set_gates_plain_folders() {
        let latest = crate::harness::latest_entry().doctrine.instructions;
        let plain = plain_folder_row();
        assert!(plain_folder_gated(latest, Some(&plain)));
        assert!(!plain_folder_gated(
            latest,
            Some(&intent_core::Workspace::default())
        ));
        assert!(!plain_folder_gated(latest, None));
        for version in ["1.0", "2.10", "3.2", "3.3", "3.4"] {
            assert_eq!(crate::harness::resolve_entry(version).version, version);
            let set = crate::harness::resolve_entry(version).doctrine.instructions;
            assert!(set.plain_folder.is_none(), "harness {version}");
            assert!(!plain_folder_gated(set, Some(&plain)), "harness {version}");
            // Even a forced flag cannot change an older set's text.
            assert_eq!(
                get_instruction_with_common_in(set, "interactive", &all_on(), true, false),
                get_instruction_with_common_for(set, "interactive", &all_on()),
                "harness {version}"
            );
        }
    }

    #[test]
    fn plain_folder_common_swaps_git_sections_for_the_note() {
        let set = crate::harness::latest_entry().doctrine.instructions;
        let note = set
            .plain_folder
            .expect("latest set gates plain folders")
            .note;
        {
            let features = all_on();
            let git = get_instruction_with_common_in(set, "common", &features, false, false);
            assert_eq!(git, gated_common(set, &features).as_ref());
            let plain = get_instruction_with_common_in(set, "common", &features, true, false);
            for heading in PLAIN_FOLDER_COMMON_SECTIONS {
                // Every removed heading exists in the git body (no stale
                // marker), except the section 3.10 dropped; 3.8 still has it.
                if *heading == "Waiting on External Conditions" {
                    assert!(!git.contains(&format!("## {heading}")), "{heading}");
                    assert!(V3_8.common.contains(&format!("## {heading}\n")));
                } else {
                    assert!(git.contains(&format!("## {heading}\n")), "{heading}");
                }
                assert!(!plain.contains(&format!("## {heading}")), "{heading}");
            }
            assert!(plain.ends_with(note));
            assert!(plain.contains("## Plain folder workspace"));
            for absent in ["ws.git", "ws.pr", "ws.mr", "proposeSibling", "gh pr"] {
                assert!(!plain.contains(absent), "{absent}");
            }
            // Unrelated sections survive untouched.
            for kept in [
                "## Plain language for the user",
                "## Delegating Tasks",
                "## Browser tabs",
                "## Raising Attention",
                "## Show media",
            ] {
                assert!(plain.contains(kept), "{kept}");
            }
        }
        // Background one-shots carry no common layer, so nothing changes.
        assert_eq!(
            get_instruction_with_common_in(set, "commit-message", &all_on(), true, false),
            get_instruction_with_common_for(set, "commit-message", &all_on())
        );
    }

    /// Every plain-folder rewrite matches the latest set's bodies verbatim
    /// (no stale marker) and leaves no `from` text behind in a plain-folder
    /// composition.
    #[test]
    fn plain_folder_rewrites_match_the_latest_bodies() {
        let set = crate::harness::latest_entry().doctrine.instructions;
        let doctrine = set.plain_folder.expect("latest set gates plain folders");
        let bodies = [
            set.common,
            set.workspace,
            set.workspace_agent,
            set.task_breakdown,
        ];
        for (from, to) in doctrine.rewrites {
            assert!(
                bodies.iter().any(|b| b.contains(from)),
                "stale rewrite: {from}"
            );
            assert_ne!(from, to);
        }
        for agent_type in [
            "interactive",
            "workspace",
            "workspace-agent",
            "task-breakdown",
        ] {
            let git = get_instruction_with_common_for(set, agent_type, &all_on());
            let plain = get_instruction_with_common_in(set, agent_type, &all_on(), true, false);
            for (from, to) in doctrine.rewrites {
                assert!(!plain.contains(from), "{agent_type}: {from}");
                if git.contains(from) {
                    assert!(plain.contains(to), "{agent_type}: {to}");
                }
            }
        }
    }
}
