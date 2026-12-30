//! Canonical condensed-timeline message classification and projection.
//!
//! Pure, zero-I/O logic shared by `intent-store` (write-time indexing and lazy
//! per-agent backfill into `agent_message_timeline_meta`) and `intent-services`
//! (`agent.getCondensedTimeline`, `agent.getCondensedGroup`, and condensed
//! `chat.subscribe`).
//!
//! Classification rules are pinned against the shared v1 fixture contract in
//! `docs/protocol/fixtures/condensed-timeline/v1/cases.json`.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::caller::is_human_authored_metadata;
use crate::AgentId;

/// Current canonical classifier version stored on `agent_message_timeline_meta`.
/// Bumping this triggers lazy per-agent re-classification on the next condensed read.
pub const TIMELINE_CLASSIFIER_VERSION: i32 = 2;

/// Maximum UTF-8 characters kept in `agent_message_timeline_meta.sender_label`.
pub const TIMELINE_SENDER_LABEL_MAX_CHARS: usize = 80;

/// Maximum UTF-8 characters kept in `agent_message_timeline_meta.preview_text`.
pub const TIMELINE_PREVIEW_TEXT_MAX_CHARS: usize = 160;

/// Maximum `recentSenders` entries emitted on a collapsed `updates` stub.
pub const TIMELINE_MAX_RECENT_SENDERS: usize = 5;

/// Maximum reply length eligible for the `noChange` bookkeeping heuristic.
const NO_CHANGE_MAX_CHARS: usize = 300;

/// Compact per-message classification bitmask stored in `agent_message_timeline_meta.flags`.
pub mod timeline_flags {
    pub const HAS_ANSWER: u32 = 1 << 0;
    pub const WRITTEN: u32 = 1 << 1;
    pub const NO_CHANGE: u32 = 1 << 2;
    pub const STANDOUT: u32 = 1 << 3;
    pub const HAS_CHIPS: u32 = 1 << 4;
    pub const HAS_FAILURE: u32 = 1 << 5;
    pub const IS_BOOKKEEPING: u32 = 1 << 6;
    pub const IS_TEXT_ONLY: u32 = 1 << 7;
    pub const IS_FAILURE_ECHO: u32 = 1 << 8;
    pub const IS_INTERRUPTED: u32 = 1 << 9;
    pub const HAS_ANSWER_REASONING_AS_TEXT: u32 = 1 << 10;
    pub const WRITTEN_REASONING_AS_TEXT: u32 = 1 << 11;
    pub const NO_CHANGE_REASONING_AS_TEXT: u32 = 1 << 12;
    pub const STANDOUT_REASONING_AS_TEXT: u32 = 1 << 13;
    pub const HAS_CHIPS_REASONING_AS_TEXT: u32 = 1 << 14;
}

/// Canonical role code stored in `agent_message_timeline_meta.role`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(i32)]
pub enum TimelineRole {
    User = 0,
    Assistant = 1,
    Tool = 2,
    System = 3,
}

impl TimelineRole {
    #[must_use]
    pub fn from_db_str(role: &str) -> Self {
        if role.eq_ignore_ascii_case("user") {
            Self::User
        } else if role.eq_ignore_ascii_case("assistant") {
            Self::Assistant
        } else if role.eq_ignore_ascii_case("tool") {
            Self::Tool
        } else {
            Self::System
        }
    }

    #[must_use]
    pub const fn as_i32(self) -> i32 {
        self as i32
    }

    #[must_use]
    pub const fn from_i32(value: i32) -> Self {
        match value {
            0 => Self::User,
            1 => Self::Assistant,
            2 => Self::Tool,
            _ => Self::System,
        }
    }
}

/// Canonical entry kind stored in `agent_message_timeline_meta.entry_kind`.
///
/// Values `1` (`Request`) and `2` (`ParentRequest` — parent-agent messages and
/// an agent's initial `seq == 0` message from another agent) are indexed by the
/// partial index `idx_agent_message_timeline_requests` (`WHERE entry_kind IN (1, 2)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(i32)]
pub enum TimelineEntryKind {
    Request = 1,
    ParentRequest = 2,
    AutoWorkspace = 3,
    AutoAgent = 4,
    AutoChief = 5,
    AutoHook = 6,
    AutoPr = 7,
    AutoScript = 8,
    AutoArchive = 9,
    AutoSystem = 10,
    Assistant = 11,
    Tool = 12,
    NoticeTurnFailure = 13,
    NoticeBlocker = 14,
    NoticeDiscussion = 15,
    NoticeInterruption = 16,
    NoticeModelChanged = 17,
    NoticeGoalCommand = 18,
    NoticeContextCompaction = 19,
    NoticeOther = 20,
}

impl TimelineEntryKind {
    #[must_use]
    pub const fn as_i32(self) -> i32 {
        self as i32
    }

    #[must_use]
    pub const fn from_i32(value: i32) -> Self {
        match value {
            1 => Self::Request,
            2 => Self::ParentRequest,
            3 => Self::AutoWorkspace,
            4 => Self::AutoAgent,
            5 => Self::AutoChief,
            6 => Self::AutoHook,
            7 => Self::AutoPr,
            8 => Self::AutoScript,
            9 => Self::AutoArchive,
            10 => Self::AutoSystem,
            11 => Self::Assistant,
            12 => Self::Tool,
            13 => Self::NoticeTurnFailure,
            14 => Self::NoticeBlocker,
            15 => Self::NoticeDiscussion,
            16 => Self::NoticeInterruption,
            17 => Self::NoticeModelChanged,
            18 => Self::NoticeGoalCommand,
            19 => Self::NoticeContextCompaction,
            _ => Self::NoticeOther,
        }
    }

    #[must_use]
    pub const fn is_request(self) -> bool {
        matches!(self, Self::Request | Self::ParentRequest)
    }

    #[must_use]
    pub const fn is_automatic(self) -> bool {
        matches!(
            self,
            Self::AutoWorkspace
                | Self::AutoAgent
                | Self::AutoChief
                | Self::AutoHook
                | Self::AutoPr
                | Self::AutoScript
                | Self::AutoArchive
                | Self::AutoSystem
        )
    }

    #[must_use]
    pub const fn sender_kind(self) -> Option<TimelineSenderKind> {
        match self {
            Self::AutoWorkspace => Some(TimelineSenderKind::Workspace),
            Self::AutoAgent => Some(TimelineSenderKind::Agent),
            Self::AutoChief => Some(TimelineSenderKind::Chief),
            Self::AutoHook => Some(TimelineSenderKind::Hook),
            Self::AutoPr => Some(TimelineSenderKind::Pr),
            Self::AutoScript => Some(TimelineSenderKind::Script),
            Self::AutoArchive => Some(TimelineSenderKind::Archive),
            Self::AutoSystem => Some(TimelineSenderKind::System),
            _ => None,
        }
    }

    #[must_use]
    pub const fn notice_kind_str(self) -> &'static str {
        match self {
            Self::NoticeTurnFailure => "turn-failure",
            Self::NoticeBlocker => "blocker-report",
            Self::NoticeDiscussion => "discussion-request",
            Self::NoticeInterruption => "interruption",
            Self::NoticeModelChanged => "model-changed",
            Self::NoticeGoalCommand => "goal-command",
            Self::NoticeContextCompaction => "context-compaction",
            _ => "other",
        }
    }
}

/// Structured sender category for collapsed `updates` stubs and group headers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[repr(i32)]
pub enum TimelineSenderKind {
    Workspace = 1,
    Agent = 2,
    Chief = 3,
    Hook = 4,
    Pr = 5,
    Script = 6,
    Archive = 7,
    System = 8,
}

impl TimelineSenderKind {
    #[must_use]
    pub const fn as_i32(self) -> i32 {
        self as i32
    }

    #[must_use]
    pub const fn from_i32(value: i32) -> Option<Self> {
        match value {
            1 => Some(Self::Workspace),
            2 => Some(Self::Agent),
            3 => Some(Self::Chief),
            4 => Some(Self::Hook),
            5 => Some(Self::Pr),
            6 => Some(Self::Script),
            7 => Some(Self::Archive),
            8 => Some(Self::System),
            _ => None,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Workspace => "workspace",
            Self::Agent => "agent",
            Self::Chief => "chief",
            Self::Hook => "hook",
            Self::Pr => "pr",
            Self::Script => "script",
            Self::Archive => "archive",
            Self::System => "system",
        }
    }
}

/// Compact persisted row in `agent_message_timeline_meta`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentMessageTimelineMeta {
    pub agent_id: AgentId,
    pub seq: i64,
    pub message_id: String,
    pub classifier_version: i32,
    pub role: TimelineRole,
    pub entry_kind: TimelineEntryKind,
    pub flags: u32,
    pub from_agent_id: Option<String>,
    pub sender_kind: Option<TimelineSenderKind>,
    pub sender_label: Option<String>,
    pub preview_text: Option<String>,
    pub created_at: String,
    pub tool_count: i32,
    pub thinking_count: i32,
    pub duration_ms: Option<i64>,
}

impl AgentMessageTimelineMeta {
    #[must_use]
    pub const fn has_flag(&self, flag: u32) -> bool {
        (self.flags & flag) != 0
    }

    #[must_use]
    pub const fn has_answer(&self, reasoning_as_text: bool) -> bool {
        if reasoning_as_text {
            self.has_flag(timeline_flags::HAS_ANSWER_REASONING_AS_TEXT)
        } else {
            self.has_flag(timeline_flags::HAS_ANSWER)
        }
    }

    #[must_use]
    pub const fn is_written(&self, reasoning_as_text: bool) -> bool {
        if reasoning_as_text {
            self.has_flag(timeline_flags::WRITTEN_REASONING_AS_TEXT)
        } else {
            self.has_flag(timeline_flags::WRITTEN)
        }
    }

    #[must_use]
    pub const fn is_no_change(&self, reasoning_as_text: bool) -> bool {
        if reasoning_as_text {
            self.has_flag(timeline_flags::NO_CHANGE_REASONING_AS_TEXT)
        } else {
            self.has_flag(timeline_flags::NO_CHANGE)
        }
    }

    #[must_use]
    pub const fn is_standout(&self, reasoning_as_text: bool) -> bool {
        if reasoning_as_text {
            self.has_flag(timeline_flags::STANDOUT_REASONING_AS_TEXT)
        } else {
            self.has_flag(timeline_flags::STANDOUT)
        }
    }

    #[must_use]
    pub const fn has_chips(&self, reasoning_as_text: bool) -> bool {
        if reasoning_as_text {
            self.has_flag(timeline_flags::HAS_CHIPS_REASONING_AS_TEXT)
        } else {
            self.has_flag(timeline_flags::HAS_CHIPS)
        }
    }
}

/// Session-level inputs owned canonically by `intentd` when projecting a timeline.
#[derive(Debug, Clone, Default)]
pub struct TimelineSessionContext {
    pub parent_agent_id: Option<String>,
    pub provider: String,
    pub promoted_message_ids: HashSet<String>,
    pub streaming: bool,
    /// True when newer rows exist below the projected slice within the trailing request scope.
    pub has_newer_rows_in_trailing_scope: bool,
}

impl TimelineSessionContext {
    #[must_use]
    pub fn reasoning_as_text(&self) -> bool {
        provider_base_id(&self.provider) == "claude-code"
    }
}

/// Extract base provider ID matching `cloudlands-fe`'s `providerRefBaseId`.
#[must_use]
pub fn provider_base_id(provider: &str) -> &str {
    let trimmed = provider.trim();
    match trimmed.split_once(':') {
        Some((base, _)) => base,
        None => trimmed,
    }
}

/// Structured sender rollup entry on a collapsed `updates` stub.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedUpdateSender {
    pub kind: TimelineSenderKind,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub count: usize,
}

/// Why an update section's reply was lifted out of its `updates` stub.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SurfacedReason {
    Closing,
    Standout,
}

/// Sender descriptor on a `CondensedUpdateHeader` or `liveSection`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedUpdateSenderRef {
    pub kind: TimelineSenderKind,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
}

/// Compact header for one update section inside a collapsed `updates` group
/// (matches wire `CondensedUpdateHeader`).
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedUpdateHeader {
    pub id: String,
    pub input_message_id: String,
    pub start_seq: i64,
    pub end_seq: i64,
    pub kind: TimelineSenderKind,
    pub sender: ProjectedUpdateSenderRef,
    pub preview: Option<String>,
    pub timestamp: String,
    pub has_failure: bool,
    pub has_reply: bool,
    pub reply_surfaced: bool,
    pub is_bookkeeping: bool,
    pub message_count: usize,
}

/// Resolve the canonical sender identity for an automatic update meta row.
#[must_use]
pub fn resolve_update_sender(meta: &AgentMessageTimelineMeta) -> ProjectedUpdateSenderRef {
    let kind = meta
        .sender_kind
        .or_else(|| meta.entry_kind.sender_kind())
        .unwrap_or(TimelineSenderKind::System);
    let label = meta
        .sender_label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(match kind {
            TimelineSenderKind::Workspace => "Events",
            TimelineSenderKind::Agent | TimelineSenderKind::Chief => "Agent",
            TimelineSenderKind::Hook => "Hook",
            TimelineSenderKind::Pr => "PR",
            TimelineSenderKind::Script => "Script",
            TimelineSenderKind::Archive => "Archive",
            TimelineSenderKind::System => "System",
        })
        .to_string();
    ProjectedUpdateSenderRef {
        kind,
        label,
        agent_id: meta.from_agent_id.clone(),
    }
}

/// Single failure entry inside a collapsed `turn-failure` run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedFailureRecord {
    pub message_id: String,
    pub seq: i64,
    pub reason: String,
    pub timestamp: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub echo_message_id: Option<String>,
}

/// Summary of one collapsed `turn-failure` run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedFailureRun {
    pub recorded_failure_count: usize,
    pub folded_echo_count: usize,
    pub latest_reason: String,
    pub latest_timestamp: String,
    pub record_message_ids: Vec<String>,
    pub record_seqs: Vec<i64>,
    pub echo_message_ids: Vec<String>,
    pub records: Vec<ProjectedFailureRecord>,
}

/// Parameters for `agent.getCondensedTimeline` (PROTOCOL §5.5).
#[derive(Debug, Clone, Default)]
pub struct CondensedTimelineRequest {
    pub agent_id: AgentId,
    pub workspace_id: Option<crate::WorkspaceId>,
    pub limit: Option<i64>,
    pub next_token: Option<String>,
    pub around_message_id: Option<String>,
    pub around_seq: Option<i64>,
    pub include_in_progress: bool,
}

/// Detail level for `agent.getCondensedGroup` (PROTOCOL §5.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CondensedGroupDetail {
    #[default]
    Headers,
    Messages,
}

/// Parameters for `agent.getCondensedGroup` (PROTOCOL §5.5).
#[derive(Debug, Clone)]
pub struct CondensedGroupRequest {
    pub agent_id: AgentId,
    pub start_seq: i64,
    pub end_seq: i64,
    pub detail: CondensedGroupDetail,
    pub limit: Option<i64>,
    pub next_token: Option<String>,
    pub around_message_id: Option<String>,
    pub include_bookkeeping: bool,
    pub workspace_id: Option<crate::WorkspaceId>,
}

/// One projected visual condensed timeline item before full message hydration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectedTimelineItem {
    Request {
        id: String,
        start_seq: i64,
        end_seq: i64,
        message_id: String,
        from_agent: bool,
    },
    Reply {
        id: String,
        start_seq: i64,
        end_seq: i64,
        input_message_id: Option<String>,
        input_seq: Option<i64>,
        message_ids: Vec<String>,
        message_seqs: Vec<i64>,
        surfaced_from: Option<String>,
        surfaced_reason: Option<SurfacedReason>,
        tool_count: i32,
        thinking_count: i32,
        duration_ms: Option<i64>,
    },
    Updates {
        id: String,
        start_seq: i64,
        end_seq: i64,
        total_section_count: usize,
        visible_update_count: usize,
        failure_count: usize,
        pending_input_message_id: Option<String>,
        recent_senders: Vec<ProjectedUpdateSender>,
        other_sender_count: usize,
        first_timestamp: String,
        last_timestamp: String,
        surfaced_section_ids: Vec<String>,
        sections: Vec<ProjectedUpdateHeader>,
    },
    Notice {
        id: String,
        start_seq: i64,
        end_seq: i64,
        message_id: String,
        notice_kind: &'static str,
        failure_run: Option<ProjectedFailureRun>,
    },
}

/// Classify a single persisted message into its compact `agent_message_timeline_meta` row.
///
/// `content` is the message's `contentBlocks` JSON value (array of blocks, or legacy string).
/// `metadata` is the optional row-level `metadata` JSON value.
/// `parent_agent_id` is `agent_session.parent_agent_id` when known.
#[expect(clippy::too_many_arguments)]
#[must_use]
pub fn classify_message_for_timeline(
    agent_id: &AgentId,
    seq: i64,
    message_id: &str,
    role_str: &str,
    content: &Value,
    metadata: Option<&Value>,
    created_at: &str,
    parent_agent_id: Option<&str>,
) -> AgentMessageTimelineMeta {
    let role = TimelineRole::from_db_str(role_str);
    let mut flags: u32 = 0;
    let mut from_agent_id: Option<String> = None;
    let mut sender_kind: Option<TimelineSenderKind> = None;
    let mut sender_label: Option<String> = None;
    let mut preview_text: Option<String> = None;
    let mut tool_count: i32 = 0;
    let mut thinking_count: i32 = 0;
    let mut duration_ms: Option<i64> = None;

    let entry_kind = match role {
        TimelineRole::User => {
            let candidates = metadata_candidates(metadata, content);
            let raw_text = extract_all_text(content);
            let auto_kind = classify_automatic_input(&candidates, &raw_text);
            from_agent_id = extract_from_agent_id(&candidates);

            if let Some(kind) = auto_kind {
                let is_parent = parent_agent_id.is_some_and(|pid| {
                    matches!(
                        kind,
                        TimelineEntryKind::AutoAgent | TimelineEntryKind::AutoChief
                    ) && from_agent_id.as_deref() == Some(pid)
                });
                let is_agent_sender = matches!(
                    kind,
                    TimelineEntryKind::AutoAgent | TimelineEntryKind::AutoChief
                ) || (kind == TimelineEntryKind::AutoSystem
                    && candidates.iter().any(|c| {
                        let Some(obj) = c.as_object() else {
                            return false;
                        };
                        obj.get("type").and_then(Value::as_str) == Some("lineage_message")
                            && obj
                                .get("fromWorkspaceId")
                                .and_then(Value::as_str)
                                .is_some_and(|w| !w.trim().is_empty())
                    }));
                let is_initial_agent_request =
                    seq == 0 && is_agent_sender && from_agent_id.is_some();
                if is_parent || is_initial_agent_request {
                    TimelineEntryKind::ParentRequest
                } else {
                    if has_automatic_message_failure(&candidates) {
                        flags |= timeline_flags::HAS_FAILURE;
                    }
                    if kind == TimelineEntryKind::AutoWorkspace
                        && is_bookkeeping_event_wake(&candidates, &raw_text)
                    {
                        flags |= timeline_flags::IS_BOOKKEEPING;
                    }
                    sender_kind = kind.sender_kind();
                    if candidates
                        .iter()
                        .any(|c| is_qualified_monitor_metadata(Some(c)))
                    {
                        // Never cache private qualified-monitor repo names, PR numbers,
                        // or body previews in the shared timeline metadata index.
                        sender_label = None;
                        preview_text = None;
                    } else {
                        let (label, resolved_agent_id, preview) =
                            extract_update_presentation(kind, &candidates, &raw_text);
                        if from_agent_id.is_none() {
                            from_agent_id = resolved_agent_id;
                        }
                        sender_label =
                            label.map(|s| truncate_chars(&s, TIMELINE_SENDER_LABEL_MAX_CHARS));
                        preview_text =
                            preview.map(|s| truncate_chars(&s, TIMELINE_PREVIEW_TEXT_MAX_CHARS));
                    }
                    kind
                }
            } else {
                TimelineEntryKind::Request
            }
        }
        TimelineRole::Assistant => {
            if metadata
                .and_then(Value::as_object)
                .and_then(|o| o.get("interrupted"))
                .and_then(Value::as_bool)
                == Some(true)
            {
                flags |= timeline_flags::IS_INTERRUPTED;
            }
            if is_text_only_content(content).is_some() {
                flags |= timeline_flags::IS_TEXT_ONLY;
            }
            let counts = count_work_blocks(content);
            tool_count = counts.0;
            thinking_count = counts.1;
            duration_ms = extract_duration_ms(metadata);

            let default_cls = classify_assistant_content(content, false);
            if default_cls.has_answer {
                flags |= timeline_flags::HAS_ANSWER;
            }
            if default_cls.written {
                flags |= timeline_flags::WRITTEN;
            }
            if default_cls.no_change {
                flags |= timeline_flags::NO_CHANGE;
            }
            if default_cls.standout {
                flags |= timeline_flags::STANDOUT;
            }
            if default_cls.chips {
                flags |= timeline_flags::HAS_CHIPS;
            }
            if !default_cls.answer_text.is_empty() {
                preview_text = first_readable_line(&default_cls.answer_text)
                    .map(|s| truncate_chars(&s, TIMELINE_PREVIEW_TEXT_MAX_CHARS));
            }

            let rat_cls = classify_assistant_content(content, true);
            if rat_cls.has_answer {
                flags |= timeline_flags::HAS_ANSWER_REASONING_AS_TEXT;
            }
            if rat_cls.written {
                flags |= timeline_flags::WRITTEN_REASONING_AS_TEXT;
            }
            if rat_cls.no_change {
                flags |= timeline_flags::NO_CHANGE_REASONING_AS_TEXT;
            }
            if rat_cls.standout {
                flags |= timeline_flags::STANDOUT_REASONING_AS_TEXT;
            }
            if rat_cls.chips {
                flags |= timeline_flags::HAS_CHIPS_REASONING_AS_TEXT;
            }

            TimelineEntryKind::Assistant
        }
        TimelineRole::Tool => TimelineEntryKind::Tool,
        TimelineRole::System => {
            let notice_kind = classify_system_notice_kind(content, metadata);
            if notice_kind == TimelineEntryKind::NoticeTurnFailure {
                let reason = extract_all_text(content);
                if !reason.is_empty() {
                    preview_text = Some(truncate_chars(&reason, TIMELINE_PREVIEW_TEXT_MAX_CHARS));
                }
            }
            notice_kind
        }
    };

    AgentMessageTimelineMeta {
        agent_id: agent_id.clone(),
        seq,
        message_id: message_id.to_string(),
        classifier_version: TIMELINE_CLASSIFIER_VERSION,
        role,
        entry_kind,
        flags,
        from_agent_id,
        sender_kind,
        sender_label,
        preview_text,
        created_at: created_at.to_string(),
        tool_count,
        thinking_count,
        duration_ms,
    }
}

/// Whether `prev_content` (from an `assistant` message at `seq - 1`) is a
/// text-only provider failure echo of `notice_content` (a `system` `turn-failure`
/// notice at `seq`).
///
/// Mirrors `isFailureEcho` in `packages/cloudlands-fe/src/features/agent/utils/failure-summary.ts`.
#[must_use]
pub fn is_failure_echo_of(prev_role: &str, prev_content: &Value, notice_content: &Value) -> bool {
    if !prev_role.eq_ignore_ascii_case("assistant") {
        return false;
    }
    if classify_system_notice_kind(notice_content, None) != TimelineEntryKind::NoticeTurnFailure {
        return false;
    }
    let Some(echo_text) = is_text_only_content(prev_content) else {
        return false;
    };
    let notice_reason = extract_all_text(notice_content);
    !echo_text.is_empty() && notice_reason.contains(&echo_text)
}

/// Project a chronologically ordered slice of `AgentMessageTimelineMeta` rows
/// into condensed visual timeline items.
///
/// Implements the exact 3-stage pipeline:
/// 1. Failure echo filtering + contiguous `turn-failure` run collapsing.
/// 2. Request/reply/updates/notice timeline projection (`fromParent`,
///    `promotedMessageIds`, `unansweredHuman` breakout).
/// 3. Update reply surfacing (`surfaceUpdateReplies`: `standout` mid-request +
///    scope-level `closing` answer skipping `noChange` notes).
#[must_use]
pub fn project_condensed_timeline(
    metas: &[AgentMessageTimelineMeta],
    ctx: &TimelineSessionContext,
) -> Vec<ProjectedTimelineItem> {
    let reasoning_as_text = ctx.reasoning_as_text();

    // Stage 1: Collapse adjacent failure echoes and contiguous turn-failure notices.
    let mut failure_runs_by_anchor: HashMap<String, (i64, i64, ProjectedFailureRun)> =
        HashMap::new();
    let mut collapsed_ids: HashSet<String> = HashSet::new();

    let mut prev_seq: Option<i64> = None;
    let mut active_anchor: Option<String> = None;
    let mut pending_echo: Option<(i64, String)> = None;

    for (idx, meta) in metas.iter().enumerate() {
        let is_contiguous = prev_seq.is_some_and(|p| meta.seq == p + 1);
        let followed_by_turn_failure = metas.get(idx + 1).is_some_and(|next| {
            next.seq == meta.seq + 1 && next.entry_kind == TimelineEntryKind::NoticeTurnFailure
        });
        if meta.has_flag(timeline_flags::IS_FAILURE_ECHO) && followed_by_turn_failure {
            if !is_contiguous {
                active_anchor = None;
            }
            collapsed_ids.insert(meta.message_id.clone());
            pending_echo = Some((meta.seq, meta.message_id.clone()));
            prev_seq = Some(meta.seq);
            continue;
        }

        let echo = pending_echo.take();
        if meta.entry_kind == TimelineEntryKind::NoticeTurnFailure {
            let reason = meta.preview_text.clone().unwrap_or_default();
            if active_anchor.is_none() || !is_contiguous {
                let start_seq = echo.as_ref().map_or(meta.seq, |(s, _)| *s);
                let echo_id_opt = echo.as_ref().map(|(_, eid)| eid.clone());
                let mut echo_ids = Vec::new();
                if let Some((_, eid)) = echo {
                    echo_ids.push(eid);
                }
                let run = ProjectedFailureRun {
                    recorded_failure_count: 1,
                    folded_echo_count: echo_ids.len(),
                    latest_reason: reason.clone(),
                    latest_timestamp: meta.created_at.clone(),
                    record_message_ids: vec![meta.message_id.clone()],
                    record_seqs: vec![meta.seq],
                    echo_message_ids: echo_ids,
                    records: vec![ProjectedFailureRecord {
                        message_id: meta.message_id.clone(),
                        seq: meta.seq,
                        reason,
                        timestamp: meta.created_at.clone(),
                        echo_message_id: echo_id_opt,
                    }],
                };
                failure_runs_by_anchor.insert(meta.message_id.clone(), (start_seq, meta.seq, run));
                active_anchor = Some(meta.message_id.clone());
            } else if let Some(anchor) = active_anchor.as_ref() {
                collapsed_ids.insert(meta.message_id.clone());
                if let Some((_, end_seq, run)) = failure_runs_by_anchor.get_mut(anchor) {
                    *end_seq = meta.seq;
                    run.recorded_failure_count += 1;
                    run.latest_reason.clone_from(&reason);
                    run.latest_timestamp.clone_from(&meta.created_at);
                    run.record_message_ids.push(meta.message_id.clone());
                    run.record_seqs.push(meta.seq);
                    let echo_id_opt = echo.as_ref().map(|(_, eid)| eid.clone());
                    if let Some((_, eid)) = echo {
                        run.folded_echo_count += 1;
                        run.echo_message_ids.push(eid);
                    }
                    run.records.push(ProjectedFailureRecord {
                        message_id: meta.message_id.clone(),
                        seq: meta.seq,
                        reason,
                        timestamp: meta.created_at.clone(),
                        echo_message_id: echo_id_opt,
                    });
                }
            }
        } else {
            active_anchor = None;
        }
        prev_seq = Some(meta.seq);
    }

    // Stage 2: Timeline projection over non-collapsed rows.
    let mut raw_entries: Vec<RawEntry<'_>> = Vec::new();
    let mut open_reply_idx: Option<usize> = None;
    let mut open_updates_idx: Option<usize> = None;
    let mut open_section_active = false;
    let mut current_input: Option<&AgentMessageTimelineMeta> = None;
    let mut unanswered_human: Option<&AgentMessageTimelineMeta> = None;

    for meta in metas {
        if collapsed_ids.contains(&meta.message_id) {
            continue;
        }

        let promoted = ctx.promoted_message_ids.contains(&meta.message_id);
        let from_agent_request = meta.entry_kind == TimelineEntryKind::ParentRequest
            || (meta.from_agent_id.is_some()
                && matches!(
                    meta.entry_kind,
                    TimelineEntryKind::AutoAgent | TimelineEntryKind::AutoChief
                )
                && (meta.seq == 0
                    || (ctx.parent_agent_id.is_some()
                        && meta.from_agent_id.as_deref() == ctx.parent_agent_id.as_deref())));
        let automatic = meta.entry_kind.is_automatic() && !from_agent_request;

        if promoted {
            open_reply_idx = None;
            open_updates_idx = None;
            open_section_active = false;
            current_input = None;
            unanswered_human = None;
        }

        if automatic && !promoted {
            open_reply_idx = None;
            current_input = unanswered_human;
            let u_idx = if let Some(idx) = open_updates_idx {
                idx
            } else {
                let idx = raw_entries.len();
                raw_entries.push(RawEntry::Updates {
                    id: format!("updates-{}", meta.message_id),
                    sections: Vec::new(),
                    pending_input: unanswered_human,
                });
                open_updates_idx = Some(idx);
                idx
            };
            if let RawEntry::Updates { sections, .. } = &mut raw_entries[u_idx] {
                sections.push(RawUpdateSection {
                    id: format!("update-{}", meta.message_id),
                    input: meta,
                    messages: Vec::new(),
                });
            }
            open_section_active = true;
        } else if meta.role == TimelineRole::User && !automatic {
            open_reply_idx = None;
            open_updates_idx = None;
            open_section_active = false;
            current_input = Some(meta);
            unanswered_human = Some(meta);
            raw_entries.push(RawEntry::Request {
                id: format!("request-{}", meta.message_id),
                meta,
                from_agent: from_agent_request,
            });
        } else if matches!(meta.role, TimelineRole::Assistant | TimelineRole::Tool) {
            let has_answer =
                meta.role == TimelineRole::Assistant && meta.has_answer(reasoning_as_text);
            if unanswered_human.is_some() && open_section_active && has_answer {
                open_section_active = false;
                open_updates_idx = None;
                current_input = unanswered_human;
            }
            if unanswered_human.is_some() && has_answer {
                unanswered_human = None;
            }
            if open_section_active {
                if let Some(u_idx) = open_updates_idx {
                    if let RawEntry::Updates { sections, .. } = &mut raw_entries[u_idx] {
                        if let Some(sec) = sections.last_mut() {
                            sec.messages.push(meta);
                        }
                    }
                }
            } else {
                let r_idx = if let Some(idx) = open_reply_idx {
                    idx
                } else {
                    let idx = raw_entries.len();
                    raw_entries.push(RawEntry::Reply {
                        id: format!("reply-{}", meta.message_id),
                        input: current_input.take(),
                        messages: Vec::new(),
                    });
                    open_reply_idx = Some(idx);
                    idx
                };
                if let RawEntry::Reply { messages, .. } = &mut raw_entries[r_idx] {
                    messages.push(meta);
                }
            }
        } else {
            open_reply_idx = None;
            open_updates_idx = None;
            open_section_active = false;
            current_input = None;
            unanswered_human = None;
            raw_entries.push(RawEntry::Notice {
                id: format!("notice-{}", meta.message_id),
                meta,
            });
        }
    }

    // Stage 3: Surface standout and scope-closing update replies.
    let live_section_id: Option<String> = if ctx.streaming {
        match raw_entries.last() {
            Some(RawEntry::Updates {
                sections,
                pending_input: None,
                ..
            }) => sections.last().map(|s| s.id.clone()),
            _ => None,
        }
    } else {
        None
    };

    let mut surfaced_reasons: HashMap<String, SurfacedReason> = HashMap::new();
    let mut scope: Vec<(ReplyClass, Option<String>)> = Vec::new();

    let close_scope = |scope: &mut Vec<(ReplyClass, Option<String>)>,
                       surfaced: &mut HashMap<String, SurfacedReason>| {
        let written: Vec<&(ReplyClass, Option<String>)> =
            scope.iter().filter(|(cls, _)| cls.written).collect();
        let mut closing = written.last().copied();
        if closing.is_some_and(|(cls, _)| cls.no_change) {
            closing = written
                .iter()
                .rev()
                .copied()
                .find(|(cls, _)| !cls.no_change);
        }
        if let Some((_, Some(section_id))) = closing {
            surfaced
                .entry(section_id.clone())
                .or_insert(SurfacedReason::Closing);
        }
        scope.clear();
    };

    for entry in &raw_entries {
        match entry {
            RawEntry::Request { .. } => close_scope(&mut scope, &mut surfaced_reasons),
            RawEntry::Reply { messages, .. } => {
                if !messages.is_empty() {
                    scope.push((classify_reply_slice(messages, reasoning_as_text), None));
                }
            }
            RawEntry::Updates { sections, .. } => {
                for sec in sections {
                    if live_section_id.as_deref() == Some(sec.id.as_str())
                        || sec.messages.is_empty()
                    {
                        continue;
                    }
                    let cls = classify_reply_slice(&sec.messages, reasoning_as_text);
                    if cls.standout {
                        surfaced_reasons.insert(sec.id.clone(), SurfacedReason::Standout);
                    }
                    scope.push((cls, Some(sec.id.clone())));
                }
            }
            RawEntry::Notice { .. } => {}
        }
    }
    if !ctx.has_newer_rows_in_trailing_scope {
        close_scope(&mut scope, &mut surfaced_reasons);
    }

    // Stage 4: Materialize final ProjectedTimelineItem list.
    let mut out = Vec::with_capacity(raw_entries.len());
    for entry in raw_entries {
        match entry {
            RawEntry::Request {
                id,
                meta,
                from_agent,
            } => out.push(ProjectedTimelineItem::Request {
                id,
                start_seq: meta.seq,
                end_seq: meta.seq,
                message_id: meta.message_id.clone(),
                from_agent,
            }),
            RawEntry::Reply {
                id,
                input,
                messages,
            } => {
                if messages.is_empty() {
                    continue;
                }
                let start_seq = messages.first().map_or(0, |m| m.seq);
                let end_seq = messages.last().map_or(start_seq, |m| m.seq);
                let (tool_count, thinking_count, duration_ms) = aggregate_reply_work(&messages);
                out.push(ProjectedTimelineItem::Reply {
                    id,
                    start_seq,
                    end_seq,
                    input_message_id: input.map(|m| m.message_id.clone()),
                    input_seq: input.map(|m| m.seq),
                    message_ids: messages.iter().map(|m| m.message_id.clone()).collect(),
                    message_seqs: messages.iter().map(|m| m.seq).collect(),
                    surfaced_from: None,
                    surfaced_reason: None,
                    tool_count,
                    thinking_count,
                    duration_ms,
                });
            }
            RawEntry::Updates {
                id,
                sections,
                pending_input,
            } => {
                if sections.is_empty() {
                    continue;
                }
                let start_seq = sections[0].input.seq;
                let end_seq = sections
                    .last()
                    .and_then(|s| s.messages.last().map(|m| m.seq).or(Some(s.input.seq)))
                    .unwrap_or(start_seq);
                let first_timestamp = sections[0].input.created_at.clone();
                let last_timestamp = sections
                    .last()
                    .and_then(|s| {
                        s.messages
                            .last()
                            .map(|m| m.created_at.clone())
                            .or_else(|| Some(s.input.created_at.clone()))
                    })
                    .unwrap_or_else(|| first_timestamp.clone());

                let total_section_count = sections.len();
                let mut visible_update_count = 0usize;
                let mut failure_count = 0usize;
                let mut surfaced_section_ids = Vec::new();
                let mut lifted_replies = Vec::new();
                let mut visible_sections: Vec<&RawUpdateSection<'_>> = Vec::new();
                let mut section_headers: Vec<ProjectedUpdateHeader> =
                    Vec::with_capacity(sections.len());

                for sec in &sections {
                    let surfaced_reason = surfaced_reasons.get(&sec.id).copied();
                    let is_surfaced = surfaced_reason.is_some();
                    let failed = sec.input.has_flag(timeline_flags::HAS_FAILURE);
                    let bookkeeping = sec.input.has_flag(timeline_flags::IS_BOOKKEEPING);
                    let visible = is_surfaced || !sec.messages.is_empty() || !bookkeeping || failed;
                    let sender = resolve_update_sender(sec.input);
                    let sec_end_seq = sec.messages.last().map_or(sec.input.seq, |m| m.seq);
                    section_headers.push(ProjectedUpdateHeader {
                        id: sec.id.clone(),
                        input_message_id: sec.input.message_id.clone(),
                        start_seq: sec.input.seq,
                        end_seq: sec_end_seq,
                        kind: sender.kind,
                        sender,
                        preview: sec.input.preview_text.clone(),
                        timestamp: sec.input.created_at.clone(),
                        has_failure: failed,
                        has_reply: !sec.messages.is_empty(),
                        reply_surfaced: is_surfaced,
                        is_bookkeeping: !visible,
                        message_count: 1 + sec.messages.len(),
                    });
                    if visible {
                        visible_update_count += 1;
                        if failed {
                            failure_count += 1;
                        }
                        visible_sections.push(sec);
                    }
                    if let Some(reason) = surfaced_reason {
                        surfaced_section_ids.push(sec.id.clone());
                        if !sec.messages.is_empty() {
                            let s_start = sec.messages[0].seq;
                            let s_end = sec.messages.last().map_or(s_start, |m| m.seq);
                            let (tool_count, thinking_count, duration_ms) =
                                aggregate_reply_work(&sec.messages);
                            lifted_replies.push(ProjectedTimelineItem::Reply {
                                id: format!("surfaced-{}", sec.id),
                                start_seq: s_start,
                                end_seq: s_end,
                                input_message_id: Some(sec.input.message_id.clone()),
                                input_seq: Some(sec.input.seq),
                                message_ids: sec
                                    .messages
                                    .iter()
                                    .map(|m| m.message_id.clone())
                                    .collect(),
                                message_seqs: sec.messages.iter().map(|m| m.seq).collect(),
                                surfaced_from: Some(sec.id.clone()),
                                surfaced_reason: Some(reason),
                                tool_count,
                                thinking_count,
                                duration_ms,
                            });
                        }
                    }
                }

                let (recent_senders, other_sender_count) =
                    summarize_recent_senders_from_sections(&visible_sections, |s| s.input);

                out.push(ProjectedTimelineItem::Updates {
                    id,
                    start_seq,
                    end_seq,
                    total_section_count,
                    visible_update_count,
                    failure_count,
                    pending_input_message_id: pending_input.map(|m| m.message_id.clone()),
                    recent_senders,
                    other_sender_count,
                    first_timestamp,
                    last_timestamp,
                    surfaced_section_ids,
                    sections: section_headers,
                });
                out.extend(lifted_replies);
            }
            RawEntry::Notice { id, meta } => {
                let (start_seq, end_seq, failure_run) =
                    if let Some((s, e, run)) = failure_runs_by_anchor.remove(&meta.message_id) {
                        (s, e, Some(run))
                    } else {
                        (meta.seq, meta.seq, None)
                    };
                out.push(ProjectedTimelineItem::Notice {
                    id,
                    start_seq,
                    end_seq,
                    message_id: meta.message_id.clone(),
                    notice_kind: meta.entry_kind.notice_kind_str(),
                    failure_run,
                });
            }
        }
    }

    out
}

#[derive(Debug)]
struct RawUpdateSection<'a> {
    id: String,
    input: &'a AgentMessageTimelineMeta,
    messages: Vec<&'a AgentMessageTimelineMeta>,
}

#[derive(Debug)]
enum RawEntry<'a> {
    Request {
        id: String,
        meta: &'a AgentMessageTimelineMeta,
        from_agent: bool,
    },
    Reply {
        id: String,
        input: Option<&'a AgentMessageTimelineMeta>,
        messages: Vec<&'a AgentMessageTimelineMeta>,
    },
    Updates {
        id: String,
        sections: Vec<RawUpdateSection<'a>>,
        pending_input: Option<&'a AgentMessageTimelineMeta>,
    },
    Notice {
        id: String,
        meta: &'a AgentMessageTimelineMeta,
    },
}

#[derive(Debug, Clone, Copy)]
struct ReplyClass {
    written: bool,
    no_change: bool,
    standout: bool,
}

fn classify_reply_slice(
    messages: &[&AgentMessageTimelineMeta],
    reasoning_as_text: bool,
) -> ReplyClass {
    let mut rich_or_standout = false;
    let mut last_written_no_change = false;
    let mut written = false;
    for m in messages {
        if m.role != TimelineRole::Assistant {
            continue;
        }
        if m.is_standout(reasoning_as_text) {
            rich_or_standout = true;
        }
        if m.is_written(reasoning_as_text) {
            written = true;
            last_written_no_change = m.is_no_change(reasoning_as_text);
        }
    }
    ReplyClass {
        written,
        no_change: written && !rich_or_standout && last_written_no_change,
        standout: rich_or_standout,
    }
}

fn aggregate_reply_work(messages: &[&AgentMessageTimelineMeta]) -> (i32, i32, Option<i64>) {
    let mut tool_count = 0i32;
    let mut thinking_count = 0i32;
    let mut total_duration = 0i64;
    let mut any_duration = false;
    for m in messages {
        tool_count = tool_count.saturating_add(m.tool_count);
        thinking_count = thinking_count.saturating_add(m.thinking_count);
        if let Some(ms) = m.duration_ms {
            total_duration = total_duration.saturating_add(ms);
            any_duration = true;
        }
    }
    (
        tool_count,
        thinking_count,
        any_duration.then_some(total_duration),
    )
}

fn summarize_recent_senders(
    visible_sections: &[&AgentMessageTimelineMeta],
) -> (Vec<ProjectedUpdateSender>, usize) {
    let mut ordered: Vec<ProjectedUpdateSender> = Vec::new();
    let mut index_by_key: HashMap<(TimelineSenderKind, String), usize> = HashMap::new();

    for meta in visible_sections.iter().rev() {
        let sender = resolve_update_sender(meta);
        let key = (sender.kind, sender.label.clone());
        if let Some(&idx) = index_by_key.get(&key) {
            ordered[idx].count += 1;
            if ordered[idx].agent_id.is_none() {
                ordered[idx].agent_id = sender.agent_id;
            }
        } else {
            let idx = ordered.len();
            index_by_key.insert(key, idx);
            ordered.push(ProjectedUpdateSender {
                kind: sender.kind,
                label: sender.label,
                agent_id: sender.agent_id,
                count: 1,
            });
        }
    }

    let other_sender_count = ordered.len().saturating_sub(TIMELINE_MAX_RECENT_SENDERS);
    ordered.truncate(TIMELINE_MAX_RECENT_SENDERS);
    (ordered, other_sender_count)
}

fn summarize_recent_senders_from_sections<'a, T, F>(
    sections: &[T],
    input_of: F,
) -> (Vec<ProjectedUpdateSender>, usize)
where
    F: Fn(&T) -> &'a AgentMessageTimelineMeta,
{
    let inputs: Vec<&AgentMessageTimelineMeta> = sections.iter().map(input_of).collect();
    summarize_recent_senders(&inputs)
}

// --- Internal classification helpers ---

fn metadata_candidates<'a>(metadata: Option<&'a Value>, content: &'a Value) -> Vec<&'a Value> {
    let mut out = Vec::new();
    if let Some(m) = metadata {
        out.push(m);
    }
    if let Some(blocks) = content.as_array() {
        for block in blocks {
            if block.get("type").and_then(Value::as_str) == Some("text") {
                if let Some(mm) = block.get("messageMetadata") {
                    out.push(mm);
                }
            }
        }
    }
    out
}

fn is_explicit_human_metadata(metadata: &Value) -> bool {
    let Some(obj) = metadata.as_object() else {
        return false;
    };
    if !is_human_authored_metadata(Some(metadata)) {
        return false;
    }
    obj.get("type").and_then(Value::as_str) == Some("question_answers")
        || obj
            .get("fromPrincipalId")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
}

fn metadata_automatic_kind(metadata: &Value) -> Option<TimelineEntryKind> {
    let md_type = metadata.as_object()?.get("type")?.as_str()?;
    match md_type {
        "event_notification" => Some(TimelineEntryKind::AutoWorkspace),
        "agent_message" => Some(TimelineEntryKind::AutoAgent),
        "chief_message" => Some(TimelineEntryKind::AutoChief),
        "hook_wake" => Some(TimelineEntryKind::AutoHook),
        "pr_monitor_wake" => Some(TimelineEntryKind::AutoPr),
        "script_monitor_wake" => Some(TimelineEntryKind::AutoScript),
        "workspace_archive_wake" => Some(TimelineEntryKind::AutoArchive),
        _ => None,
    }
}

fn classify_automatic_input(candidates: &[&Value], text: &str) -> Option<TimelineEntryKind> {
    if candidates.iter().any(|m| is_explicit_human_metadata(m)) {
        return None;
    }
    for metadata in candidates {
        if let Some(kind) = metadata_automatic_kind(metadata) {
            return Some(kind);
        }
        if !is_human_authored_metadata(Some(metadata)) {
            return Some(TimelineEntryKind::AutoSystem);
        }
    }
    let trimmed = text.trim_start();
    if trimmed.starts_with("[WORKSPACE EVENTS]") {
        return Some(TimelineEntryKind::AutoWorkspace);
    }
    if trimmed.starts_with("[Background hook ") || trimmed.starts_with("[This hook ") {
        return Some(TimelineEntryKind::AutoHook);
    }
    if trimmed.starts_with("[PR monitor") {
        return Some(TimelineEntryKind::AutoPr);
    }
    None
}

fn extract_from_agent_id(candidates: &[&Value]) -> Option<String> {
    for metadata in candidates {
        if let Some(id) = metadata
            .as_object()
            .and_then(|o| o.get("fromAgentId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(id.to_string());
        }
    }
    None
}

fn matches_failure_state(state: &str) -> bool {
    const PREFIXES: &[&str] = &[
        "failed",
        "failure",
        "error",
        "bailed",
        "bailout",
        "evicted",
        "cancelled",
        "canceled",
        "expired",
        "timeout",
        "timed_out",
        "timed-out",
        "timed out",
        "timedout",
    ];
    let lower = state.trim().to_ascii_lowercase();
    PREFIXES.iter().any(|prefix| {
        if let Some(rest) = lower.strip_prefix(prefix) {
            rest.is_empty()
                || rest.starts_with('_')
                || rest.starts_with('-')
                || rest.starts_with(':')
        } else {
            false
        }
    })
}

fn has_failure_fields(value: &Value) -> bool {
    let Some(obj) = value.as_object() else {
        return false;
    };
    if let Some(code) = obj.get("exitCode").and_then(Value::as_f64) {
        if code.is_finite() && code != 0.0 {
            return true;
        }
    }
    for key in ["reason", "status", "outcome"] {
        if let Some(s) = obj.get(key).and_then(Value::as_str) {
            if matches_failure_state(s) {
                return true;
            }
        }
    }
    if let Some(err) = obj.get("error") {
        match err {
            Value::Bool(true) | Value::Object(_) => return true,
            Value::String(s) if !s.trim().is_empty() => return true,
            _ => {}
        }
    }
    false
}

fn has_automatic_message_failure(candidates: &[&Value]) -> bool {
    for metadata in candidates {
        if has_failure_fields(metadata) {
            return true;
        }
        if let Some(result) = metadata.as_object().and_then(|o| o.get("result")) {
            if has_failure_fields(result) {
                return true;
            }
        }
        if let Some(events) = metadata
            .as_object()
            .and_then(|o| o.get("events"))
            .and_then(Value::as_array)
        {
            for event in events {
                let Some(eobj) = event.as_object() else {
                    continue;
                };
                if let Some(etype) = eobj.get("type").and_then(Value::as_str) {
                    if let Some((_, suffix)) = etype.rsplit_once(':') {
                        if matches_failure_state(suffix) {
                            return true;
                        }
                    }
                }
                if let Some(data) = eobj.get("data") {
                    if has_failure_fields(data) {
                        return true;
                    }
                }
            }
        }
    }
    false
}

fn is_bookkeeping_event_wake(candidates: &[&Value], text: &str) -> bool {
    let event_candidates: Vec<&serde_json::Map<String, Value>> = candidates
        .iter()
        .filter_map(|v| v.as_object())
        .filter(|o| o.get("type").and_then(Value::as_str) == Some("event_notification"))
        .collect();

    let preferred = event_candidates
        .iter()
        .copied()
        .find(|o| {
            o.get("events")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty())
        })
        .or_else(|| event_candidates.first().copied());

    if let Some(md) = preferred {
        let events = md.get("events").and_then(Value::as_array);
        let types: Vec<&str> = if let Some(ev) = events.filter(|a| !a.is_empty()) {
            let mut t = Vec::with_capacity(ev.len());
            for e in ev {
                let Some(obj) = e.as_object() else {
                    return false;
                };
                let Some(et) = obj.get("type").and_then(Value::as_str) else {
                    return false;
                };
                t.push(et);
            }
            t
        } else if let Some(arr) = md.get("eventTypes").and_then(Value::as_array) {
            arr.iter().filter_map(Value::as_str).collect()
        } else {
            Vec::new()
        };

        if types.is_empty() || types.iter().any(|t| !t.starts_with("agent:")) {
            return false;
        }
        if !types
            .iter()
            .all(|t| *t == "agent:idle" || *t == "agent:completed")
        {
            return false;
        }
        if contains_report_header(text) {
            return false;
        }
        if let Some(ev) = events {
            for e in ev {
                if let Some(data) = e.get("data") {
                    if has_failure_fields(data) {
                        return false;
                    }
                    if let Some(dobj) = data.as_object() {
                        for key in ["completionReport", "report", "lastResponseSummary"] {
                            if dobj
                                .get(key)
                                .and_then(Value::as_str)
                                .is_some_and(|s| !s.trim().is_empty())
                            {
                                return false;
                            }
                        }
                    }
                }
            }
        }
        return true;
    }

    // Legacy text fallback: `[WORKSPACE EVENTS] Child agent <name> (agent-...) completed.`
    let trimmed = text.trim();
    if let Some(rest) = trimmed.strip_prefix("[WORKSPACE EVENTS]") {
        let rest = rest.trim_start();
        if rest.to_ascii_lowercase().starts_with("child agent ") {
            if let Some(idx) = rest.to_ascii_lowercase().find(" completed.") {
                let tail = rest[idx + " completed.".len()..].trim();
                return tail.is_empty()
                    || tail.starts_with("NOTE: this wake consumed your one-shot watch")
                    || tail.starts_with("[SYSTEM NOTE] This message was queued at");
            }
        }
    }
    false
}

fn contains_report_header(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let needle = b"report:";
    let mut start = 0;
    while let Some(pos) = lower[start..].find("report:") {
        let abs = start + pos;
        let boundary_before = abs == 0 || !bytes[abs - 1].is_ascii_alphanumeric();
        if boundary_before {
            let after = &lower[abs + needle.len()..];
            if after.trim_start().chars().next().is_some() {
                return true;
            }
        }
        start = abs + needle.len();
    }
    false
}

fn looks_like_agent_id(value: &str) -> bool {
    let trimmed = value.trim();
    if let Some(rest) = trimmed.strip_prefix("agent-") {
        rest.len() >= 8 && rest.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
    } else {
        false
    }
}

fn extract_update_presentation(
    kind: TimelineEntryKind,
    candidates: &[&Value],
    raw_text: &str,
) -> (Option<String>, Option<String>, Option<String>) {
    let first_str = |key: &str| -> Option<String> {
        candidates
            .iter()
            .filter_map(|v| v.as_object()?.get(key)?.as_str())
            .map(str::trim)
            .find(|s| !s.is_empty())
            .map(ToString::to_string)
    };
    let preview = first_readable_line(raw_text);

    match kind {
        TimelineEntryKind::AutoHook => (
            first_str("hookName").or_else(|| first_str("name")),
            None,
            preview,
        ),
        TimelineEntryKind::AutoScript => {
            let label = first_str("scriptName").or_else(|| first_str("name"));
            (label, None, preview)
        }
        TimelineEntryKind::AutoPr => {
            let pr_num = candidates
                .iter()
                .find_map(|v| v.as_object()?.get("prNumber")?.as_u64());
            let repo = first_str("repo");
            let label = match (repo.as_deref(), pr_num) {
                (Some(r), Some(n)) => Some(format!("{r} #{n}")),
                (None, Some(n)) => Some(format!("PR #{n}")),
                (Some(r), None) => Some(r.to_string()),
                (None, None) => None,
            };
            (label, None, preview)
        }
        TimelineEntryKind::AutoAgent | TimelineEntryKind::AutoChief => {
            let label = first_str("fromAgentName")
                .or_else(|| first_str("agentName"))
                .or_else(|| first_str("name"))
                .filter(|s| !looks_like_agent_id(s));
            (label, extract_from_agent_id(candidates), preview)
        }
        TimelineEntryKind::AutoWorkspace => {
            let mut names: Vec<String> = Vec::new();
            let mut agent_ids: Vec<String> = Vec::new();
            for metadata in candidates {
                if let Some(events) = metadata
                    .as_object()
                    .and_then(|o| o.get("events"))
                    .and_then(Value::as_array)
                {
                    for ev in events {
                        if let Some(data) = ev.get("data").and_then(Value::as_object) {
                            if let Some(name) = data
                                .get("agentName")
                                .or_else(|| data.get("name"))
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty() && !looks_like_agent_id(s))
                            {
                                if !names.iter().any(|n| n == name) {
                                    names.push(name.to_string());
                                }
                            }
                            if let Some(aid) = data
                                .get("agentId")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                            {
                                if !agent_ids.iter().any(|a| a == aid) {
                                    agent_ids.push(aid.to_string());
                                }
                            }
                        }
                    }
                }
            }
            let label = if names.is_empty() {
                Some("Events".to_string())
            } else {
                Some(names.join(", "))
            };
            let resolved_agent_id = if agent_ids.len() == 1 {
                agent_ids.into_iter().next()
            } else {
                None
            };
            (label, resolved_agent_id, preview)
        }
        _ => (first_str("name"), None, preview),
    }
}

fn classify_system_notice_kind(content: &Value, metadata: Option<&Value>) -> TimelineEntryKind {
    if let Some(kind) = content
        .as_array()
        .and_then(|arr| arr.first())
        .and_then(Value::as_object)
        .and_then(|b| b.get("meta").or_else(|| b.get("metadata")))
        .and_then(Value::as_object)
        .and_then(|m| m.get("kind"))
        .and_then(Value::as_str)
    {
        match kind {
            "turn-failure" => return TimelineEntryKind::NoticeTurnFailure,
            "blocker-report" => return TimelineEntryKind::NoticeBlocker,
            "discussion-request" => return TimelineEntryKind::NoticeDiscussion,
            "interruption" => return TimelineEntryKind::NoticeInterruption,
            _ => {}
        }
    }
    if let Some(md_type) = metadata
        .and_then(Value::as_object)
        .and_then(|m| m.get("type"))
        .and_then(Value::as_str)
    {
        match md_type {
            "model_changed" | "provider_auto_selected" | "provider_failover" => {
                return TimelineEntryKind::NoticeModelChanged;
            }
            "goal_command" => return TimelineEntryKind::NoticeGoalCommand,
            "context_compaction" => return TimelineEntryKind::NoticeContextCompaction,
            _ => {}
        }
    }
    TimelineEntryKind::NoticeOther
}

fn is_text_only_content(content: &Value) -> Option<String> {
    let blocks = content.as_array()?;
    if blocks.is_empty() {
        return None;
    }
    let mut joined = String::new();
    for block in blocks {
        if block.get("type").and_then(Value::as_str) != Some("text") {
            return None;
        }
        if let Some(text) = block
            .get("text")
            .or_else(|| block.get("content"))
            .and_then(Value::as_str)
        {
            joined.push_str(text);
        }
    }
    let trimmed = joined.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn extract_all_text(content: &Value) -> String {
    match content {
        Value::String(s) => s.trim().to_string(),
        Value::Array(blocks) => {
            let mut parts = Vec::new();
            for block in blocks {
                if let Some(text) = block
                    .get("text")
                    .or_else(|| block.get("content"))
                    .and_then(Value::as_str)
                {
                    if !text.is_empty() {
                        parts.push(text);
                    }
                }
            }
            parts.join("\n").trim().to_string()
        }
        _ => String::new(),
    }
}

fn count_work_blocks(content: &Value) -> (i32, i32) {
    let Some(blocks) = content.as_array() else {
        return (0, 0);
    };
    let mut tools = 0i32;
    let mut thinking = 0i32;
    for block in blocks {
        match block.get("type").and_then(Value::as_str) {
            Some("tool_use") => tools = tools.saturating_add(1),
            Some("thinking") => {
                let text = block
                    .get("text")
                    .or_else(|| block.get("content"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if !text.trim().is_empty() {
                    thinking = thinking.saturating_add(1);
                }
            }
            _ => {}
        }
    }
    (tools, thinking)
}

fn extract_duration_ms(metadata: Option<&Value>) -> Option<i64> {
    let obj = metadata?.as_object()?;
    if let Some(ms) = obj.get("duration_ms").and_then(Value::as_i64) {
        return Some(ms.max(0));
    }
    if let (Some(start), Some(end)) = (
        obj.get("turnStartedAt").and_then(Value::as_str),
        obj.get("turnEndedAt").and_then(Value::as_str),
    ) {
        let s = time::OffsetDateTime::parse(start, &time::format_description::well_known::Rfc3339)
            .ok()?;
        let e = time::OffsetDateTime::parse(end, &time::format_description::well_known::Rfc3339)
            .ok()?;
        let diff_ms = (e - s).whole_milliseconds();
        return i64::try_from(diff_ms.max(0)).ok();
    }
    None
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "internal classification flags before bitmask packing"
)]
struct AssistantClassification {
    has_answer: bool,
    written: bool,
    no_change: bool,
    standout: bool,
    chips: bool,
    answer_text: String,
}

fn is_rich_answer_type(block_type: &str) -> bool {
    matches!(
        block_type,
        "image" | "video" | "audio" | "file" | "nav-link"
    )
}

fn is_useful_answer_block(block: &Value, block_type: &str) -> bool {
    match block_type {
        "text" | "code" => block
            .get("text")
            .or_else(|| block.get("content"))
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty()),
        "image" => {
            block
                .get("data")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
                || block.get("dataTruncated").and_then(Value::as_bool) == Some(true)
        }
        "audio" => {
            block
                .get("data")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
                || block
                    .get("transcript")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
        }
        "video" => {
            block.get("source").is_some_and(|v| !v.is_null())
                || block
                    .get("data")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
        }
        "file" => {
            block
                .get("data")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
                || block
                    .get("attachmentId")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
                || block
                    .get("fileName")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
        }
        "nav-link" => true,
        _ => false,
    }
}

fn effective_block_type(block: &Value, reasoning_as_text: bool) -> &str {
    let raw = block.get("type").and_then(Value::as_str).unwrap_or("");
    if reasoning_as_text && raw == "thinking" {
        "text"
    } else {
        raw
    }
}

fn classify_assistant_content(content: &Value, reasoning_as_text: bool) -> AssistantClassification {
    let blocks = if let Some(b) = content.as_array() {
        b.as_slice()
    } else {
        if let Some(s) = content.as_str() {
            let (cleaned, chips) = strip_suggested_prompts(s);
            let trimmed = cleaned.trim().to_string();
            let rich = contains_markdown_media(&trimmed);
            let written = rich || !trimmed.is_empty();
            let question = written && asks_user(&trimmed);
            let no_change = written
                && !rich
                && !question
                && !chips
                && trimmed.chars().count() < NO_CHANGE_MAX_CHARS
                && (matches_no_change(&trimmed) || matches_bookkeeping_opener(&trimmed));
            return AssistantClassification {
                has_answer: written,
                written,
                no_change,
                standout: rich || question,
                chips,
                answer_text: trimmed,
            };
        }
        return AssistantClassification {
            has_answer: false,
            written: false,
            no_change: false,
            standout: false,
            chips: false,
            answer_text: String::new(),
        };
    };

    // Match `getAnswerBoundary` + `selectTurnAnswer` in `answer-selection.ts`.
    let mut latest_tool_index: isize = -1;
    let mut last_tool_index: isize = -1;
    let mut has_answer = false;
    let mut any_chips = false;

    for (idx, block) in blocks.iter().enumerate() {
        let btype = effective_block_type(block, reasoning_as_text);
        let idx_i = isize::try_from(idx).unwrap_or(isize::MAX);
        if btype == "tool_use" {
            latest_tool_index = idx_i;
        } else if is_useful_answer_block(block, btype) {
            if btype == "text" {
                let text = block
                    .get("text")
                    .or_else(|| block.get("content"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let (cleaned, chips) = strip_suggested_prompts(text);
                if chips {
                    any_chips = true;
                }
                if !cleaned.trim().is_empty() {
                    has_answer = true;
                    last_tool_index = latest_tool_index;
                }
            } else {
                has_answer = true;
                last_tool_index = latest_tool_index;
            }
        }
    }

    let boundary_tool_index = if has_answer {
        last_tool_index
    } else {
        latest_tool_index
    };

    let mut texts: Vec<String> = Vec::new();
    let mut rich = false;

    for (idx, block) in blocks.iter().enumerate() {
        let btype = effective_block_type(block, reasoning_as_text);
        let idx_i = isize::try_from(idx).unwrap_or(isize::MAX);
        let visible_output = !matches!(
            btype,
            "text" | "thinking" | "tool_use" | "tool_result" | "plan"
        );
        let in_answer = visible_output
            || (idx_i > boundary_tool_index
                && !matches!(btype, "tool_use" | "tool_result" | "thinking" | "plan"));
        if !in_answer {
            continue;
        }
        if is_rich_answer_type(btype) {
            rich = true;
        } else if btype == "text" {
            let text = block
                .get("text")
                .or_else(|| block.get("content"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let (cleaned, chips) = strip_suggested_prompts(text);
            if chips {
                any_chips = true;
            }
            if !cleaned.trim().is_empty() {
                texts.push(cleaned.trim().to_string());
            }
        }
    }

    let answer_text = texts.join("\n\n").trim().to_string();
    if contains_markdown_media(&answer_text) {
        rich = true;
    }
    let written = rich || !answer_text.is_empty();
    let question = written && asks_user(&answer_text);
    let no_change = written
        && !rich
        && !question
        && !any_chips
        && answer_text.chars().count() < NO_CHANGE_MAX_CHARS
        && (matches_no_change(&answer_text) || matches_bookkeeping_opener(&answer_text));

    AssistantClassification {
        has_answer,
        written,
        no_change,
        standout: rich || question,
        chips: any_chips,
        answer_text,
    }
}

/// Strip well-formed `<!-- suggested-prompts ... -->` (or XML-escaped) blocks
/// outside fenced code regions and report whether any non-empty prompt line existed.
fn strip_suggested_prompts(input: &str) -> (String, bool) {
    if !input.contains("suggested-prompts") {
        return (input.to_string(), false);
    }
    let normalized = input.replace("\r\n", "\n");
    let mut out_lines: Vec<&str> = Vec::new();
    let mut in_fence = false;
    let mut in_block_escaped: Option<bool> = None;
    let mut block_has_prompt = false;
    let mut any_chips = false;
    let mut block_buf: Vec<&str> = Vec::new();

    for line in normalized.split('\n') {
        let trimmed = line.trim();
        if in_block_escaped.is_none() && (trimmed.starts_with("```") || trimmed.starts_with("~~~"))
        {
            in_fence = !in_fence;
            out_lines.push(line);
            continue;
        }
        if in_fence {
            out_lines.push(line);
            continue;
        }
        if let Some(escaped) = in_block_escaped {
            let closer = if escaped { "--&gt;" } else { "-->" };
            if let Some(before_close) = trimmed.strip_suffix(closer) {
                if !before_close.trim().is_empty() {
                    block_has_prompt = true;
                }
                if block_has_prompt {
                    any_chips = true;
                }
                in_block_escaped = None;
                block_has_prompt = false;
                block_buf.clear();
            } else {
                if !trimmed.is_empty() {
                    block_has_prompt = true;
                }
                block_buf.push(line);
            }
            continue;
        }
        if trimmed == "<!-- suggested-prompts" || trimmed.starts_with("<!-- suggested-prompts ") {
            in_block_escaped = Some(false);
            block_has_prompt = false;
            block_buf.clear();
            block_buf.push(line);
        } else if trimmed == "&lt;!-- suggested-prompts"
            || trimmed.starts_with("&lt;!-- suggested-prompts ")
        {
            in_block_escaped = Some(true);
            block_has_prompt = false;
            block_buf.clear();
            block_buf.push(line);
        } else {
            out_lines.push(line);
        }
    }
    // Unclosed block is preserved verbatim.
    if in_block_escaped.is_some() {
        out_lines.extend(block_buf);
    }
    (out_lines.join("\n"), any_chips)
}

fn is_qualified_monitor_metadata(metadata: Option<&Value>) -> bool {
    metadata.is_some_and(|m| {
        m.get("type").and_then(Value::as_str) == Some("pr_monitor_wake")
            && (m.get("resource").is_some() || m.get("availability").is_some())
    })
}

fn contains_markdown_media(text: &str) -> bool {
    if text.contains("](intent://local/file/") {
        return true;
    }
    let bytes = text.as_bytes();
    let mut i = 0;
    while i + 4 < bytes.len() {
        if bytes[i] == b'!' && bytes[i + 1] == b'[' {
            if let Some(close_bracket) = text[i + 2..].find("](") {
                let alt = &text[i + 2..i + 2 + close_bracket];
                if !alt.contains(']') && !alt.contains('\n') {
                    let target_start = i + 2 + close_bracket + 2;
                    if let Some(close_paren) = text[target_start..].find(')') {
                        let target = &text[target_start..target_start + close_paren];
                        if !target.is_empty() && !target.bytes().any(|b| b.is_ascii_whitespace()) {
                            return true;
                        }
                    }
                }
            }
        }
        i += 1;
    }
    false
}

fn strip_code_for_question_check(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut in_fence = false;
    for line in text.split('\n') {
        if line.trim_start().starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence {
            continue;
        }
        let mut in_inline = false;
        for ch in line.chars() {
            if ch == '`' {
                in_inline = !in_inline;
            } else if !in_inline {
                out.push(ch);
            }
        }
        out.push('\n');
    }
    out
}

fn contains_word_phrase(haystack_lower: &str, phrase: &str) -> bool {
    let bytes = haystack_lower.as_bytes();
    let pbytes = phrase.as_bytes();
    let mut start = 0;
    while let Some(pos) = haystack_lower[start..].find(phrase) {
        let abs = start + pos;
        let end = abs + pbytes.len();
        let before_ok = abs == 0 || !bytes[abs - 1].is_ascii_alphanumeric();
        let after_ok = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
        if before_ok && after_ok {
            return true;
        }
        start = abs + 1;
    }
    false
}

fn asks_user(text: &str) -> bool {
    const ADDRESSES_USER: &[&str] = &[
        "you",
        "your",
        "should i",
        "shall i",
        "want me",
        "prefer",
        "which",
        "okay to",
        "ok to",
        "approve",
        "permission",
    ];
    let prose = strip_code_for_question_check(text);
    prose.split('\n').any(|line| {
        let trimmed = line.trim().trim_end_matches(['*', '_', ')', ']']).trim();
        if !trimmed.ends_with('?') {
            return false;
        }
        let lower = trimmed.to_ascii_lowercase();
        ADDRESSES_USER
            .iter()
            .any(|phrase| contains_word_phrase(&lower, phrase))
    })
}

fn matches_no_change(text: &str) -> bool {
    const DIRECT: &[&str] = &[
        "no change",
        "nothing changed",
        "superseded",
        "predates",
        "duplicate",
        "waiting on",
        "waiting for",
    ];
    const PREFIX_SUFFIX_PAIRS: &[(&str, &[&str])] = &[
        (
            "still ",
            &[
                "running",
                "waiting",
                "in progress",
                "pending",
                "active",
                "green",
                "open",
            ],
        ),
        (
            "already ",
            &[
                "covered",
                "handled",
                "verified",
                "restored",
                "included",
                "published",
                "fixed",
                "done",
                "recorded",
                "merged",
                "in place",
            ],
        ),
        ("delayed ", &["notice", "update", "notification"]),
        ("earlier ", &["run", "notice", "result", "failure", "check"]),
        ("monitor ", &["continues", "remains", "is still"]),
        ("monitoring ", &["continues", "remains", "is still"]),
        (
            "remain ",
            &["green", "active", "open", "mergeable", "running"],
        ),
        (
            "remains ",
            &["green", "active", "open", "mergeable", "running"],
        ),
        (
            "stay ",
            &["green", "active", "open", "mergeable", "running"],
        ),
        (
            "stays ",
            &["green", "active", "open", "mergeable", "running"],
        ),
        ("nothing ", &["needs", "for you", "to do", "new"]),
        ("no ", &["further", "new", "action"]),
        ("stale ", &["notice", "wake", "event"]),
    ];
    let lower = text.to_ascii_lowercase();
    if DIRECT.iter().any(|p| lower.contains(p)) {
        return true;
    }
    for (prefix, suffixes) in PREFIX_SUFFIX_PAIRS {
        let mut search = 0;
        while let Some(pos) = lower[search..].find(prefix) {
            let rest = &lower[search + pos + prefix.len()..];
            if suffixes.iter().any(|s| rest.starts_with(s)) {
                return true;
            }
            search += pos + 1;
        }
    }
    false
}

fn matches_bookkeeping_opener(text: &str) -> bool {
    const OPENERS: &[&str] = &[
        "waiting",
        "still waiting",
        "noted",
        "ok",
        "okay",
        "got it",
        "acknowledged",
        "watching",
        "no action",
        "nothing to do",
        "continuing",
        "standing by",
    ];
    let lower = text.trim_start().to_ascii_lowercase();
    OPENERS.iter().any(|opener| {
        if let Some(rest) = lower.strip_prefix(opener) {
            rest.is_empty() || !rest.as_bytes()[0].is_ascii_alphanumeric()
        } else {
            false
        }
    })
}

fn first_readable_line(text: &str) -> Option<String> {
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(ToString::to_string)
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    text.chars().take(max_chars).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn agent() -> AgentId {
        AgentId("agent-1".to_string())
    }

    type TestRawMessage<'a> = (&'a str, i64, &'a str, &'a str, Value, Option<Value>);

    fn classify_all(
        raw: &[TestRawMessage<'_>],
        parent_agent_id: Option<&str>,
    ) -> Vec<AgentMessageTimelineMeta> {
        let aid = agent();
        let mut metas: Vec<AgentMessageTimelineMeta> = Vec::with_capacity(raw.len());
        for (idx, (id, seq, role, ts, content, metadata)) in raw.iter().enumerate() {
            let meta = classify_message_for_timeline(
                &aid,
                *seq,
                id,
                role,
                content,
                metadata.as_ref(),
                ts,
                parent_agent_id,
            );
            if meta.entry_kind == TimelineEntryKind::NoticeTurnFailure && idx > 0 {
                let (_, prev_seq, prev_role, _, prev_content, _) = &raw[idx - 1];
                if *prev_seq + 1 == *seq && is_failure_echo_of(prev_role, prev_content, content) {
                    metas[idx - 1].flags |= timeline_flags::IS_FAILURE_ECHO;
                }
            }
            metas.push(meta);
        }
        metas
    }

    #[test]
    fn unanswered_human_tool_only_stays_grouped() {
        let metas = classify_all(
            &[
                (
                    "m0",
                    0,
                    "user",
                    "2026-12-10T10:00:00Z",
                    json!([{"type":"text","text":"Check CI status"}]),
                    None,
                ),
                (
                    "m1",
                    1,
                    "user",
                    "2026-12-10T10:00:10Z",
                    json!([{"type":"text","text":"Hook fired"}]),
                    Some(
                        json!({"type":"hook_wake","hookId":"h1","hookName":"CI Poll","reason":"dispatched"}),
                    ),
                ),
                (
                    "m2",
                    2,
                    "assistant",
                    "2026-12-10T10:00:12Z",
                    json!([{"type":"tool_use","id":"tu-1","name":"run_command","input":{"cmd":"gh pr checks"}}]),
                    None,
                ),
                (
                    "m3",
                    3,
                    "assistant",
                    "2026-12-10T10:00:15Z",
                    json!([{"type":"text","text":"CI is green."}]),
                    None,
                ),
            ],
            None,
        );
        let items = project_condensed_timeline(
            &metas,
            &TimelineSessionContext {
                provider: "codex".to_string(),
                ..Default::default()
            },
        );
        assert_eq!(items.len(), 3);
        assert!(matches!(
            items[0],
            ProjectedTimelineItem::Request {
                start_seq: 0,
                end_seq: 0,
                from_agent: false,
                ..
            }
        ));
        match &items[1] {
            ProjectedTimelineItem::Updates {
                start_seq,
                end_seq,
                total_section_count,
                visible_update_count,
                pending_input_message_id,
                ..
            } => {
                assert_eq!((*start_seq, *end_seq), (1, 2));
                assert_eq!((*total_section_count, *visible_update_count), (1, 1));
                assert_eq!(pending_input_message_id.as_deref(), Some("m0"));
            }
            other => panic!("expected updates, got {other:?}"),
        }
        match &items[2] {
            ProjectedTimelineItem::Reply {
                start_seq,
                end_seq,
                input_message_id,
                message_ids,
                ..
            } => {
                assert_eq!((*start_seq, *end_seq), (3, 3));
                assert_eq!(input_message_id.as_deref(), Some("m0"));
                assert_eq!(message_ids, &["m3"]);
            }
            other => panic!("expected reply, got {other:?}"),
        }
    }

    #[test]
    fn parent_agent_messages_are_requests() {
        let metas = classify_all(
            &[
                (
                    "m0",
                    0,
                    "user",
                    "2026-12-10T10:01:00Z",
                    json!([{"type":"text","text":"Investigate."}]),
                    Some(
                        json!({"type":"agent_message","fromAgentId":"agent-parent","fromAgentName":"Coordinator"}),
                    ),
                ),
                (
                    "m1",
                    1,
                    "user",
                    "2026-12-10T10:01:05Z",
                    json!([{"type":"text","text":"FYI."}]),
                    Some(
                        json!({"type":"agent_message","fromAgentId":"agent-peer","fromAgentName":"Peer Reviewer"}),
                    ),
                ),
            ],
            Some("agent-parent"),
        );
        let items = project_condensed_timeline(
            &metas,
            &TimelineSessionContext {
                parent_agent_id: Some("agent-parent".to_string()),
                provider: "codex".to_string(),
                ..Default::default()
            },
        );
        assert_eq!(items.len(), 2);
        assert!(matches!(
            items[0],
            ProjectedTimelineItem::Request {
                from_agent: true,
                ..
            }
        ));
        match &items[1] {
            ProjectedTimelineItem::Updates { recent_senders, .. } => {
                assert_eq!(recent_senders[0].label, "Peer Reviewer");
                assert_eq!(recent_senders[0].agent_id.as_deref(), Some("agent-peer"));
            }
            other => panic!("expected updates, got {other:?}"),
        }
    }

    #[test]
    fn initial_agent_message_is_request_without_parent_and_later_ones_stay_updates() {
        let metas = classify_all(
            &[
                (
                    "m0",
                    0,
                    "user",
                    "2026-12-10T10:01:00Z",
                    json!([{"type":"text","text":"Implement Engine v1.1."}]),
                    Some(
                        json!({"type":"agent_message","fromAgentId":"agent-sponsor","fromAgentName":"Spec PM"}),
                    ),
                ),
                (
                    "m1",
                    1,
                    "assistant",
                    "2026-12-10T10:01:03Z",
                    json!([{"type":"text","text":"Starting on Engine v1.1."}]),
                    None,
                ),
                (
                    "m2",
                    2,
                    "user",
                    "2026-12-10T10:01:10Z",
                    json!([{"type":"text","text":"Follow-up from sponsor."}]),
                    Some(
                        json!({"type":"agent_message","fromAgentId":"agent-sponsor","fromAgentName":"Spec PM"}),
                    ),
                ),
            ],
            None,
        );
        assert_eq!(metas[0].entry_kind, TimelineEntryKind::ParentRequest);
        assert_eq!(metas[2].entry_kind, TimelineEntryKind::AutoAgent);

        let items = project_condensed_timeline(
            &metas,
            &TimelineSessionContext {
                parent_agent_id: None,
                provider: "codex".to_string(),
                ..Default::default()
            },
        );
        assert_eq!(items.len(), 3);
        assert!(matches!(
            &items[0],
            ProjectedTimelineItem::Request {
                message_id,
                from_agent: true,
                ..
            } if message_id == "m0"
        ));
        assert!(matches!(
            &items[1],
            ProjectedTimelineItem::Reply {
                input_message_id: Some(input_id),
                ..
            } if input_id == "m0"
        ));
        assert!(matches!(
            &items[2],
            ProjectedTimelineItem::Updates {
                visible_update_count: 1,
                ..
            }
        ));

        for (kind_type, extra_ws, expect_request) in [
            ("chief_message", None, true),
            ("lineage_message", Some("ws-parent"), true),
            ("lineage_message", None, false),
            ("hook_wake", None, false),
        ] {
            let mut md = json!({
                "type": kind_type,
                "fromAgentId": "agent-sender",
                "fromAgentName": "Sender",
            });
            if let Some(ws) = extra_ws {
                md.as_object_mut()
                    .unwrap()
                    .insert("fromWorkspaceId".to_string(), json!(ws));
            }
            let single = classify_message_for_timeline(
                &AgentId::from("agent-top"),
                0,
                "m0",
                "user",
                &json!([{"type":"text","text":"Initial message"}]),
                Some(&md),
                "2026-12-10T10:01:00Z",
                None,
            );
            assert_eq!(
                single.entry_kind == TimelineEntryKind::ParentRequest,
                expect_request,
                "seq=0 {kind_type} (ws={extra_ws:?}) request classification"
            );
        }

        // An agent_message without fromAgentId stays AutoAgent even at seq == 0.
        let anonymous = classify_message_for_timeline(
            &AgentId::from("agent-top"),
            0,
            "m0",
            "user",
            &json!([{"type":"text","text":"No sender id"}]),
            Some(&json!({"type": "agent_message"})),
            "2026-12-10T10:01:00Z",
            None,
        );
        assert_eq!(anonymous.entry_kind, TimelineEntryKind::AutoAgent);
    }

    #[test]
    fn closing_answer_skips_no_change_note_and_all_no_change_surfaces_nothing() {
        let metas = classify_all(
            &[
                (
                    "m0",
                    0,
                    "user",
                    "2026-12-10T10:03:00Z",
                    json!([{"type":"text","text":"Monitor PR"}]),
                    None,
                ),
                (
                    "m1",
                    1,
                    "assistant",
                    "2026-12-10T10:03:02Z",
                    json!([{"type":"text","text":"Watching PR now."}]),
                    None,
                ),
                (
                    "m2",
                    2,
                    "user",
                    "2026-12-10T10:04:00Z",
                    json!([{"type":"text","text":"Checks passed."}]),
                    Some(
                        json!({"type":"pr_monitor_wake","repo":"intent-hq/cloudlands-fe","prNumber":5616,"reason":"checks-passed"}),
                    ),
                ),
                (
                    "m3",
                    3,
                    "assistant",
                    "2026-12-10T10:04:05Z",
                    json!([{"type":"text","text":"All CI checks passed on PR #5616 and it is ready to merge."}]),
                    None,
                ),
                (
                    "m4",
                    4,
                    "user",
                    "2026-12-10T10:05:00Z",
                    json!([{"type":"text","text":"Tick"}]),
                    Some(
                        json!({"type":"hook_wake","hookId":"h1","hookName":"Status Poll","reason":"dispatched"}),
                    ),
                ),
                (
                    "m5",
                    5,
                    "assistant",
                    "2026-12-10T10:05:02Z",
                    json!([{"type":"text","text":"Still waiting on merge permission; no change."}]),
                    None,
                ),
            ],
            None,
        );
        let items = project_condensed_timeline(
            &metas,
            &TimelineSessionContext {
                provider: "codex".to_string(),
                ..Default::default()
            },
        );
        assert_eq!(items.len(), 4);
        match &items[3] {
            ProjectedTimelineItem::Reply {
                surfaced_from,
                surfaced_reason,
                message_ids,
                ..
            } => {
                assert_eq!(surfaced_from.as_deref(), Some("update-m2"));
                assert_eq!(*surfaced_reason, Some(SurfacedReason::Closing));
                assert_eq!(message_ids, &["m3"]);
            }
            other => panic!("expected surfaced reply, got {other:?}"),
        }

        // Now test all no-change
        let all_nc = classify_all(
            &[
                (
                    "m0",
                    0,
                    "user",
                    "2026-12-10T10:06:00Z",
                    json!([{"type":"text","text":"Watch"}]),
                    None,
                ),
                (
                    "m1",
                    1,
                    "assistant",
                    "2026-12-10T10:06:02Z",
                    json!([{"type":"text","text":"Watching now."}]),
                    None,
                ),
                (
                    "m2",
                    2,
                    "user",
                    "2026-12-10T10:07:00Z",
                    json!([{"type":"text","text":"Tick 1"}]),
                    Some(json!({"type":"hook_wake","hookName":"Watch","reason":"dispatched"})),
                ),
                (
                    "m3",
                    3,
                    "assistant",
                    "2026-12-10T10:07:02Z",
                    json!([{"type":"text","text":"Still running, waiting on CI."}]),
                    None,
                ),
            ],
            None,
        );
        let items_nc = project_condensed_timeline(
            &all_nc,
            &TimelineSessionContext {
                provider: "codex".to_string(),
                ..Default::default()
            },
        );
        assert_eq!(items_nc.len(), 3);
        assert!(
            matches!(items_nc[2], ProjectedTimelineItem::Updates { ref surfaced_section_ids, .. } if surfaced_section_ids.is_empty())
        );
    }

    #[test]
    fn standout_bookkeeping_failures_and_echo_folding() {
        let metas = classify_all(
            &[
                (
                    "m0",
                    0,
                    "user",
                    "2026-12-10T10:30:00Z",
                    json!([{"type":"text","text":"Deploy"}]),
                    None,
                ),
                (
                    "m1",
                    1,
                    "assistant",
                    "2026-12-10T10:30:05Z",
                    json!([{"type":"text","text":"Rate limit exceeded"}]),
                    None,
                ),
                (
                    "m2",
                    2,
                    "system",
                    "2026-12-10T10:30:06Z",
                    json!([{"type":"text","text":"Provider error: Rate limit exceeded","meta":{"kind":"turn-failure"}}]),
                    None,
                ),
                (
                    "m3",
                    3,
                    "assistant",
                    "2026-12-10T10:30:10Z",
                    json!([{"type":"text","text":"Connection reset"}]),
                    None,
                ),
                (
                    "m4",
                    4,
                    "system",
                    "2026-12-10T10:30:11Z",
                    json!([{"type":"text","text":"Transport error: Connection reset","meta":{"kind":"turn-failure"}}]),
                    None,
                ),
            ],
            None,
        );
        let items = project_condensed_timeline(&metas, &TimelineSessionContext::default());
        assert_eq!(items.len(), 2);
        match &items[1] {
            ProjectedTimelineItem::Notice {
                start_seq,
                end_seq,
                message_id,
                notice_kind,
                failure_run,
                ..
            } => {
                assert_eq!((*start_seq, *end_seq), (1, 4));
                assert_eq!(message_id, "m2");
                assert_eq!(*notice_kind, "turn-failure");
                let run = failure_run.as_ref().expect("failure run");
                assert_eq!(run.recorded_failure_count, 2);
                assert_eq!(run.folded_echo_count, 2);
                assert_eq!(run.record_message_ids, vec!["m2", "m4"]);
                assert_eq!(run.echo_message_ids, vec!["m1", "m3"]);
            }
            other => panic!("expected notice, got {other:?}"),
        }
    }

    #[test]
    fn reasoning_as_text_differs_between_claude_code_and_codex() {
        let metas = classify_all(
            &[
                (
                    "m0",
                    0,
                    "user",
                    "2026-12-10T10:35:00Z",
                    json!([{"type":"text","text":"Summary"}]),
                    None,
                ),
                (
                    "m1",
                    1,
                    "assistant",
                    "2026-12-10T10:35:02Z",
                    json!([{"type":"text","text":"Starting."}]),
                    None,
                ),
                (
                    "m2",
                    2,
                    "user",
                    "2026-12-10T10:35:10Z",
                    json!([{"type":"text","text":"Ready"}]),
                    Some(json!({"type":"hook_wake","hookName":"Digest","reason":"dispatched"})),
                ),
                (
                    "m3",
                    3,
                    "assistant",
                    "2026-12-10T10:35:12Z",
                    json!([{"type":"thinking","text":"All three crates compiled cleanly."}]),
                    None,
                ),
            ],
            None,
        );
        let claude_items = project_condensed_timeline(
            &metas,
            &TimelineSessionContext {
                provider: "claude-code".to_string(),
                ..Default::default()
            },
        );
        assert_eq!(claude_items.len(), 4);

        let codex_items = project_condensed_timeline(
            &metas,
            &TimelineSessionContext {
                provider: "codex".to_string(),
                ..Default::default()
            },
        );
        assert_eq!(codex_items.len(), 3);
    }

    #[test]
    fn promoted_message_splits_runs() {
        let metas = classify_all(
            &[
                (
                    "m0",
                    0,
                    "user",
                    "2026-12-10T10:02:00Z",
                    json!([{"type":"text","text":"Set up deploy"}]),
                    None,
                ),
                (
                    "m1",
                    1,
                    "assistant",
                    "2026-12-10T10:02:02Z",
                    json!([{"type":"text","text":"Checking options."}]),
                    None,
                ),
                (
                    "m2",
                    2,
                    "user",
                    "2026-12-10T10:02:10Z",
                    json!([{"type":"text","text":"Hook 1"}]),
                    Some(
                        json!({"type":"hook_wake","hookId":"h1","hookName":"Build","reason":"dispatched"}),
                    ),
                ),
                (
                    "m3",
                    3,
                    "assistant",
                    "2026-12-10T10:02:12Z",
                    json!([{"type":"text","text":"Which environment should I deploy to?"}]),
                    None,
                ),
                (
                    "m4",
                    4,
                    "user",
                    "2026-12-10T10:02:20Z",
                    json!([{"type":"text","text":"Hook 2"}]),
                    Some(
                        json!({"type":"hook_wake","hookId":"h2","hookName":"Monitor","reason":"dispatched"}),
                    ),
                ),
            ],
            None,
        );
        let items = project_condensed_timeline(
            &metas,
            &TimelineSessionContext {
                provider: "codex".to_string(),
                promoted_message_ids: HashSet::from(["m3".to_string()]),
                ..Default::default()
            },
        );
        assert_eq!(items.len(), 5);
        assert!(matches!(
            items[0],
            ProjectedTimelineItem::Request { start_seq: 0, .. }
        ));
        assert!(matches!(
            items[1],
            ProjectedTimelineItem::Reply { start_seq: 1, .. }
        ));
        assert!(matches!(
            items[2],
            ProjectedTimelineItem::Updates {
                start_seq: 2,
                end_seq: 2,
                ..
            }
        ));
        assert!(matches!(
            items[3],
            ProjectedTimelineItem::Reply {
                start_seq: 3,
                end_seq: 3,
                ..
            }
        ));
        assert!(matches!(
            items[4],
            ProjectedTimelineItem::Updates {
                start_seq: 4,
                end_seq: 4,
                ..
            }
        ));
    }

    #[test]
    fn standout_rich_and_question_surface_mid_request() {
        let metas = classify_all(
            &[
                (
                    "m0",
                    0,
                    "user",
                    "2026-12-10T10:10:00Z",
                    json!([{"type":"text","text":"Run visual verification"}]),
                    None,
                ),
                (
                    "m1",
                    1,
                    "assistant",
                    "2026-12-10T10:10:02Z",
                    json!([{"type":"text","text":"Starting the verification run."}]),
                    None,
                ),
                (
                    "m2",
                    2,
                    "user",
                    "2026-12-10T10:11:00Z",
                    json!([{"type":"text","text":"Capture ready"}]),
                    Some(
                        json!({"type":"hook_wake","hookId":"h1","hookName":"Screenshot","reason":"dispatched"}),
                    ),
                ),
                (
                    "m3",
                    3,
                    "assistant",
                    "2026-12-10T10:11:02Z",
                    json!([{"type":"image","mediaType":"image/png","data":"iVBORw0KGgo="}]),
                    None,
                ),
                (
                    "m4",
                    4,
                    "user",
                    "2026-12-10T10:12:00Z",
                    json!([{"type":"text","text":"Need decision"}]),
                    Some(
                        json!({"type":"hook_wake","hookId":"h2","hookName":"Deploy Gate","reason":"dispatched"}),
                    ),
                ),
                (
                    "m5",
                    5,
                    "assistant",
                    "2026-12-10T10:12:02Z",
                    json!([{"type":"text","text":"Should I promote this build to beta?"}]),
                    None,
                ),
                (
                    "m6",
                    6,
                    "user",
                    "2026-12-10T10:13:00Z",
                    json!([{"type":"text","text":"Ready for merge"}]),
                    Some(
                        json!({"type":"hook_wake","hookId":"h3","hookName":"Merge Check","reason":"dispatched"}),
                    ),
                ),
                (
                    "m7",
                    7,
                    "assistant",
                    "2026-12-10T10:13:02Z",
                    json!([{"type":"text","text":"Still waiting on approval.\n<!-- suggested-prompts\nMerge the PR now.\n-->"}]),
                    None,
                ),
            ],
            None,
        );
        let items = project_condensed_timeline(
            &metas,
            &TimelineSessionContext {
                provider: "codex".to_string(),
                ..Default::default()
            },
        );
        assert_eq!(items.len(), 6);
        match &items[2] {
            ProjectedTimelineItem::Updates {
                surfaced_section_ids,
                ..
            } => {
                assert_eq!(
                    surfaced_section_ids,
                    &["update-m2", "update-m4", "update-m6"]
                );
            }
            other => panic!("expected updates, got {other:?}"),
        }
        assert!(matches!(
            items[3],
            ProjectedTimelineItem::Reply {
                surfaced_reason: Some(SurfacedReason::Standout),
                ..
            }
        ));
        assert!(matches!(
            items[4],
            ProjectedTimelineItem::Reply {
                surfaced_reason: Some(SurfacedReason::Standout),
                ..
            }
        ));
        assert!(matches!(
            items[5],
            ProjectedTimelineItem::Reply {
                surfaced_reason: Some(SurfacedReason::Closing),
                ..
            }
        ));
    }

    #[test]
    fn bookkeeping_wakes_and_structured_failures_and_senders() {
        let metas = classify_all(
            &[
                (
                    "m0",
                    0,
                    "user",
                    "2026-12-10T10:20:00Z",
                    json!([{"type":"text","text":"Agent idle"}]),
                    Some(
                        json!({"type":"event_notification","eventCount":1,"eventTypes":["agent:idle"]}),
                    ),
                ),
                (
                    "m1",
                    1,
                    "user",
                    "2026-12-10T10:21:00Z",
                    json!([{"type":"text","text":"Script exited"}]),
                    Some(
                        json!({"type":"script_monitor_wake","scriptName":"make test","exitCode":1,"reason":"finished","outcome":"failed"}),
                    ),
                ),
                (
                    "m2",
                    2,
                    "user",
                    "2026-12-10T10:22:00Z",
                    json!([{"type":"text","text":"PR checks failed"}]),
                    Some(
                        json!({"type":"pr_monitor_wake","repo":"intent-hq/cloudlands-fe","prNumber":5616,"reason":"failed"}),
                    ),
                ),
            ],
            None,
        );
        let items = project_condensed_timeline(&metas, &TimelineSessionContext::default());
        assert_eq!(items.len(), 1);
        match &items[0] {
            ProjectedTimelineItem::Updates {
                total_section_count,
                visible_update_count,
                failure_count,
                recent_senders,
                ..
            } => {
                assert_eq!(*total_section_count, 3);
                assert_eq!(*visible_update_count, 2);
                assert_eq!(*failure_count, 2);
                assert_eq!(recent_senders.len(), 2);
                assert_eq!(recent_senders[0].kind, TimelineSenderKind::Pr);
                assert_eq!(recent_senders[0].label, "intent-hq/cloudlands-fe #5616");
                assert_eq!(recent_senders[1].kind, TimelineSenderKind::Script);
                assert_eq!(recent_senders[1].label, "make test");
            }
            other => panic!("expected updates, got {other:?}"),
        }
    }

    #[test]
    fn explicit_human_metadata_and_direct_reply_suppresses_closing_lift() {
        let explicit = classify_all(
            &[(
                "m0",
                0,
                "user",
                "2026-12-10T10:40:00Z",
                json!([{"type":"text","text":"Use OAuth","messageMetadata":{"type":"hook_wake","hookName":"Stale"}}]),
                Some(json!({"type":"question_answers","fromPrincipalId":"principal-1"})),
            )],
            None,
        );
        let explicit_items =
            project_condensed_timeline(&explicit, &TimelineSessionContext::default());
        assert_eq!(explicit_items.len(), 1);
        assert!(matches!(
            explicit_items[0],
            ProjectedTimelineItem::Request {
                from_agent: false,
                ..
            }
        ));

        let direct_after = classify_all(
            &[
                (
                    "m0",
                    0,
                    "user",
                    "2026-12-10T10:45:00Z",
                    json!([{"type":"text","text":"Verify release"}]),
                    None,
                ),
                (
                    "m1",
                    1,
                    "assistant",
                    "2026-12-10T10:45:02Z",
                    json!([{"type":"text","text":"On it."}]),
                    None,
                ),
                (
                    "m2",
                    2,
                    "user",
                    "2026-12-10T10:46:00Z",
                    json!([{"type":"text","text":"Smoke test done"}]),
                    Some(json!({"type":"hook_wake","hookName":"Smoke Test","reason":"dispatched"})),
                ),
                (
                    "m3",
                    3,
                    "assistant",
                    "2026-12-10T10:46:02Z",
                    json!([{"type":"text","text":"Smoke test passed on staging."}]),
                    None,
                ),
                (
                    "m4",
                    4,
                    "system",
                    "2026-12-10T10:46:10Z",
                    json!([{"type":"text","text":"Switched model"}]),
                    Some(json!({"type":"model_changed"})),
                ),
                (
                    "m5",
                    5,
                    "assistant",
                    "2026-12-10T10:46:15Z",
                    json!([{"type":"text","text":"Release verification is complete."}]),
                    None,
                ),
            ],
            None,
        );
        let direct_items =
            project_condensed_timeline(&direct_after, &TimelineSessionContext::default());
        assert_eq!(direct_items.len(), 5);
        assert!(matches!(
            direct_items[2],
            ProjectedTimelineItem::Updates { ref surfaced_section_ids, .. } if surfaced_section_ids.is_empty()
        ));
        assert!(matches!(
            direct_items[3],
            ProjectedTimelineItem::Notice {
                notice_kind: "model-changed",
                ..
            }
        ));
        assert!(matches!(
            direct_items[4],
            ProjectedTimelineItem::Reply { start_seq: 5, .. }
        ));
    }

    #[test]
    fn qualified_monitor_wake_suppresses_sender_label_and_preview() {
        let meta = classify_message_for_timeline(
            &AgentId::from("a1"),
            1,
            "m-qm",
            "user",
            &json!([{"type":"text","text":"Private secret PR body"}]),
            Some(&json!({
                "type": "pr_monitor_wake",
                "repo": "private-org/secret-repo",
                "prNumber": 999,
                "resource": { "kind": "pull_request", "number": 999 },
                "availability": "authorized"
            })),
            "2026-12-12T00:00:00Z",
            None,
        );
        assert_eq!(meta.entry_kind, TimelineEntryKind::AutoPr);
        assert_eq!(meta.sender_label, None);
        assert_eq!(meta.preview_text, None);
    }

    #[test]
    fn orphan_failure_echo_without_adjacent_notice_is_not_dropped() {
        let mut metas = classify_all(
            &[
                (
                    "u0",
                    0,
                    "user",
                    "2026-12-12T00:00:00Z",
                    json!([{"type":"text","text":"Run check"}]),
                    None,
                ),
                (
                    "a1",
                    1,
                    "assistant",
                    "2026-12-12T00:00:01Z",
                    json!([{"type":"text","text":"Assistant response"}]),
                    None,
                ),
            ],
            None,
        );
        metas[1].flags |= timeline_flags::IS_FAILURE_ECHO;
        let items = project_condensed_timeline(&metas, &TimelineSessionContext::default());
        assert_eq!(items.len(), 2);
        assert!(matches!(
            items[1],
            ProjectedTimelineItem::Reply { start_seq: 1, .. }
        ));
    }

    #[test]
    fn contains_markdown_media_rejects_brackets_across_text_to_normal_link() {
        assert!(!contains_markdown_media(
            "Check ![foo] and then [link](https://example.com)"
        ));
        assert!(contains_markdown_media(
            "See ![chart](https://example.com/chart.png)"
        ));
    }
}
