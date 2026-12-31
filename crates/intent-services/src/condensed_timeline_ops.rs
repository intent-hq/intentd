//! Daemon-side condensed timeline pagination (`agent.getCondensedTimeline` and
//! `agent.getCondensedGroup`, PROTOCOL §5.5).
//!
//! Paginates an agent's transcript by visual condensed timeline items
//! (`request`, `reply`, `updates`, `notice`) using compact
//! `agent_message_timeline_meta` rows so collapsed update runs never hydrate
//! `agent_message.content` or `agent_message_payload`.

use std::collections::{BTreeSet, HashMap, HashSet};

use base64::Engine as _;
use intent_core::condensed_timeline::{
    project_condensed_timeline, timeline_flags, AgentMessageTimelineMeta, CondensedGroupDetail,
    CondensedGroupRequest, CondensedTimelineRequest, ProjectedFailureRun, ProjectedTimelineItem,
    ProjectedUpdateHeader, SurfacedReason, TimelineRole, TimelineSessionContext,
    TIMELINE_CLASSIFIER_VERSION,
};
use intent_core::{
    AgentId, AgentMessage, AgentSession, Error, Result, WorkspaceApi, SLIM_PAGE_BUDGET_BYTES,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::agent_ops::{apply_slim_projection, fit_slim_row, project_served_message};
use crate::pagination::{budget_page, serialized_size, BudgetAnchor};
use crate::Services;

/// Default visible item limit for `agent.getCondensedTimeline`.
const DEFAULT_TIMELINE_LIMIT: usize = 20;
/// Maximum visible item limit for `agent.getCondensedTimeline`.
const MAX_TIMELINE_LIMIT: usize = 100;
/// Default section/message limit for `agent.getCondensedGroup`.
const DEFAULT_GROUP_LIMIT: usize = 50;
/// Maximum section/message limit for `agent.getCondensedGroup`.
const MAX_GROUP_LIMIT: usize = 200;
/// Safety cap on raw rows projected per request scope before chunking (`chunked: true`).
const SCOPE_ROW_SAFETY_CAP: i64 = 20_000;
/// Maximum inline failure records included in `failureRun.records` (newest N).
const MAX_INLINE_FAILURE_RECORDS: usize = 20;
/// Approximate JSON framing overhead reserved per serialized timeline item.
const ITEM_FRAMING_OVERHEAD_BYTES: usize = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum CursorDir {
    Backward,
    Forward,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TimelineCursor {
    v: u8,
    op: String,
    agent_id: String,
    dir: CursorDir,
    seq: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GroupHeadersCursor {
    v: u8,
    op: String,
    agent_id: String,
    start_seq: i64,
    end_seq: i64,
    dir: CursorDir,
    idx: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GroupMessagesCursor {
    v: u8,
    op: String,
    agent_id: String,
    start_seq: i64,
    end_seq: i64,
    seq: i64,
}

fn encode_cursor<T: Serialize>(cursor: &T) -> String {
    base64::engine::general_purpose::STANDARD_NO_PAD
        .encode(serde_json::to_vec(cursor).expect("cursor is serializable"))
}

fn decode_cursor<T: for<'de> Deserialize<'de>>(token: &str) -> Result<T> {
    let bytes = base64::engine::general_purpose::STANDARD_NO_PAD
        .decode(token)
        .map_err(|_| Error::InvalidParams("invalid condensed timeline cursor".to_string()))?;
    serde_json::from_slice(&bytes)
        .map_err(|_| Error::InvalidParams("invalid condensed timeline cursor".to_string()))
}

fn encode_timeline_cursor(agent_id: &AgentId, dir: CursorDir, seq: i64) -> String {
    encode_cursor(&TimelineCursor {
        v: 1,
        op: "timeline".to_string(),
        agent_id: agent_id.0.clone(),
        dir,
        seq,
    })
}

fn decode_timeline_cursor(token: &str, agent_id: &AgentId) -> Result<(CursorDir, i64)> {
    let c: TimelineCursor = decode_cursor(token)?;
    if c.v != 1 || c.op != "timeline" || c.agent_id != agent_id.0 || c.seq < 0 {
        return Err(Error::InvalidParams(
            "invalid condensed timeline cursor".to_string(),
        ));
    }
    Ok((c.dir, c.seq))
}

fn encode_group_headers_cursor(
    agent_id: &AgentId,
    start_seq: i64,
    end_seq: i64,
    dir: CursorDir,
    idx: usize,
) -> String {
    encode_cursor(&GroupHeadersCursor {
        v: 1,
        op: "group_headers".to_string(),
        agent_id: agent_id.0.clone(),
        start_seq,
        end_seq,
        dir,
        idx,
    })
}

fn decode_group_headers_cursor(
    token: &str,
    agent_id: &AgentId,
    start_seq: i64,
    end_seq: i64,
) -> Result<(CursorDir, usize)> {
    let c: GroupHeadersCursor = decode_cursor(token)?;
    if c.v != 1
        || c.op != "group_headers"
        || c.agent_id != agent_id.0
        || c.start_seq != start_seq
        || c.end_seq != end_seq
    {
        return Err(Error::InvalidParams(
            "invalid condensed group cursor".to_string(),
        ));
    }
    Ok((c.dir, c.idx))
}

fn encode_group_messages_cursor(
    agent_id: &AgentId,
    start_seq: i64,
    end_seq: i64,
    seq: i64,
) -> String {
    encode_cursor(&GroupMessagesCursor {
        v: 1,
        op: "group_messages".to_string(),
        agent_id: agent_id.0.clone(),
        start_seq,
        end_seq,
        seq,
    })
}

fn decode_group_messages_cursor(
    token: &str,
    agent_id: &AgentId,
    start_seq: i64,
    end_seq: i64,
) -> Result<i64> {
    let c: GroupMessagesCursor = decode_cursor(token)?;
    if c.v != 1
        || c.op != "group_messages"
        || c.agent_id != agent_id.0
        || c.start_seq != start_seq
        || c.end_seq != end_seq
        || c.seq < start_seq
    {
        return Err(Error::InvalidParams(
            "invalid condensed group cursor".to_string(),
        ));
    }
    Ok(c.seq)
}

fn clamp_timeline_limit(limit: Option<i64>) -> usize {
    match limit {
        None => DEFAULT_TIMELINE_LIMIT,
        Some(l) => usize::try_from(l.clamp(1, i64::try_from(MAX_TIMELINE_LIMIT).unwrap_or(100)))
            .unwrap_or(MAX_TIMELINE_LIMIT),
    }
}

fn clamp_group_limit(limit: Option<i64>) -> usize {
    match limit {
        None => DEFAULT_GROUP_LIMIT,
        Some(l) => usize::try_from(l.clamp(1, i64::try_from(MAX_GROUP_LIMIT).unwrap_or(200)))
            .unwrap_or(MAX_GROUP_LIMIT),
    }
}

/// Contiguous omitted range (`omittedActivity` or `omittedMessages`) on a `reply`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OmittedSeqRange {
    pub(crate) start_seq: i64,
    pub(crate) end_seq: i64,
    pub(crate) message_count: usize,
}

/// Indivisible pagination & byte-budget unit: either a single `request`/`reply`/`notice`,
/// or an `updates` stub paired with all of its immediately following surfaced replies.
#[derive(Debug, Clone)]
struct AtomicUnit {
    start_seq: i64,
    end_seq: i64,
    /// Pure-bookkeeping `updates` stubs (`visibleUpdateCount == 0`) do not consume `limit`.
    consumes_limit: bool,
    /// True when the source request scope was split at `SCOPE_ROW_SAFETY_CAP`.
    chunked: bool,
    items: Vec<ProjectedTimelineItem>,
}

/// Materialized JSON representation of one `AtomicUnit` after slim hydration and per-unit bounding.
#[derive(Debug, Clone)]
struct HydratedUnit {
    start_seq: i64,
    end_seq: i64,
    items: Vec<Value>,
}

impl HydratedUnit {
    fn byte_size(&self) -> usize {
        self.items.iter().map(serialized_size).sum()
    }
}

fn group_into_atomic_units(items: Vec<ProjectedTimelineItem>, chunked: bool) -> Vec<AtomicUnit> {
    let mut units: Vec<AtomicUnit> = Vec::with_capacity(items.len());
    let mut iter = items.into_iter().peekable();
    while let Some(item) = iter.next() {
        match item {
            ProjectedTimelineItem::Updates {
                start_seq,
                end_seq,
                visible_update_count,
                ..
            } => {
                let mut group = vec![item];
                while let Some(ProjectedTimelineItem::Reply {
                    surfaced_from: Some(_),
                    ..
                }) = iter.peek()
                {
                    if let Some(surfaced) = iter.next() {
                        group.push(surfaced);
                    }
                }
                let consumes_limit = visible_update_count > 0 || group.len() > 1;
                units.push(AtomicUnit {
                    start_seq,
                    end_seq,
                    consumes_limit,
                    chunked,
                    items: group,
                });
            }
            other => {
                let (start_seq, end_seq) = item_seq_span(&other);
                units.push(AtomicUnit {
                    start_seq,
                    end_seq,
                    consumes_limit: true,
                    chunked: false,
                    items: vec![other],
                });
            }
        }
    }
    units
}

fn item_seq_span(item: &ProjectedTimelineItem) -> (i64, i64) {
    match item {
        ProjectedTimelineItem::Request {
            start_seq, end_seq, ..
        }
        | ProjectedTimelineItem::Reply {
            start_seq, end_seq, ..
        }
        | ProjectedTimelineItem::Updates {
            start_seq, end_seq, ..
        }
        | ProjectedTimelineItem::Notice {
            start_seq, end_seq, ..
        } => (*start_seq, *end_seq),
    }
}

fn build_session_context(session: &AgentSession, streaming: bool) -> TimelineSessionContext {
    let mut promoted_message_ids: HashSet<String> = HashSet::new();
    if let Some(qid) = session.pending_questions_message_id() {
        if session.dismissed_questions_message_id() != Some(qid) {
            promoted_message_ids.insert(qid.to_string());
        }
    }
    for prop in session.pending_proposals() {
        promoted_message_ids.insert(prop.message_id);
    }
    TimelineSessionContext {
        parent_agent_id: session.parent_agent_id.as_ref().map(|id| id.0.clone()),
        provider: session.provider.clone().unwrap_or_default(),
        promoted_message_ids,
        streaming,
        has_newer_rows_in_trailing_scope: false,
    }
}

/// Pure two-stage aggregate byte bounding for a single `reply` item (direct or surfaced).
///
/// Stage 1 folds intermediate tool-only / non-authored activity rows into `omittedActivity`.
/// Stage 2 omits earliest retained authored/persistent-output rows into `omittedMessages`
/// covering `[reply_start_seq, first_retained_seq - 1]` (strictly disjoint from any
/// remaining `omittedActivity`), always keeping at least the final message inline when
/// `allow_empty_retained` is `false` (direct replies).
pub(crate) fn bound_reply_messages<F>(
    reply_start_seq: i64,
    reply_end_seq: i64,
    all_seqs: &[i64],
    is_tool_only_by_seq: &HashMap<i64, bool>,
    size_by_seq: F,
    max_bytes: usize,
    allow_empty_retained: bool,
) -> (Vec<i64>, Option<OmittedSeqRange>, Option<OmittedSeqRange>)
where
    F: Fn(i64) -> usize,
{
    if all_seqs.is_empty() {
        return (Vec::new(), None, None);
    }
    let total_size = |seqs: &[i64]| -> usize {
        seqs.iter()
            .map(|&s| size_by_seq(s))
            .fold(0usize, usize::saturating_add)
    };
    if total_size(all_seqs) <= max_bytes {
        return (all_seqs.to_vec(), None, None);
    }

    // Stage 1: fold earlier/intermediate tool-only rows (never dropping the final message).
    let last_seq = *all_seqs.last().expect("non-empty");
    let mut retained: Vec<i64> = Vec::with_capacity(all_seqs.len());
    let mut omitted_tool_seqs: Vec<i64> = Vec::new();
    for &seq in all_seqs {
        let tool_only = seq != last_seq && is_tool_only_by_seq.get(&seq).copied().unwrap_or(false);
        if tool_only {
            omitted_tool_seqs.push(seq);
        } else {
            retained.push(seq);
        }
    }

    let mut omitted_activity: Option<OmittedSeqRange> = if omitted_tool_seqs.is_empty() {
        None
    } else {
        Some(OmittedSeqRange {
            start_seq: omitted_tool_seqs[0],
            end_seq: *omitted_tool_seqs.last().expect("non-empty"),
            message_count: omitted_tool_seqs.len(),
        })
    };

    if total_size(&retained) <= max_bytes {
        return (retained, omitted_activity, None);
    }

    // Stage 2: drop earliest retained messages until the remaining suffix fits within
    // `max_bytes`, keeping at least the final message unless `allow_empty_retained` is true.
    let min_keep = usize::from(!allow_empty_retained);
    let mut drop_count = 0usize;
    while retained.len().saturating_sub(drop_count) > min_keep
        && total_size(&retained[drop_count..]) > max_bytes
    {
        drop_count += 1;
    }

    if drop_count == 0 {
        return (retained, omitted_activity, None);
    }

    let kept = retained.split_off(drop_count);
    let (omitted_end_seq, omitted_count) = if let Some(&first_kept_seq) = kept.first() {
        let count = all_seqs.iter().filter(|&&s| s < first_kept_seq).count();
        let end = all_seqs
            .iter()
            .rev()
            .copied()
            .find(|&s| s < first_kept_seq)
            .unwrap_or(reply_start_seq);
        (end, count)
    } else {
        (reply_end_seq, all_seqs.len())
    };

    let omitted_messages = Some(OmittedSeqRange {
        start_seq: reply_start_seq,
        end_seq: omitted_end_seq,
        message_count: omitted_count,
    });

    // Subsumption rule: `omittedMessages` covers `[reply_start_seq, first_kept_seq - 1]`,
    // so drop any `omittedActivity` rows inside that prefix to guarantee strict disjointness.
    if kept.len() <= 1 {
        omitted_activity = None;
    } else if let Some(&first_kept_seq) = kept.first() {
        let remaining_tools: Vec<i64> = omitted_tool_seqs
            .into_iter()
            .filter(|&s| s > first_kept_seq)
            .collect();
        omitted_activity = if remaining_tools.is_empty() {
            None
        } else {
            Some(OmittedSeqRange {
                start_seq: remaining_tools[0],
                end_seq: *remaining_tools.last().expect("non-empty"),
                message_count: remaining_tools.len(),
            })
        };
    }

    (kept, omitted_activity, omitted_messages)
}

fn is_meta_tool_only(meta: &AgentMessageTimelineMeta, reasoning_as_text: bool) -> bool {
    if meta.role == TimelineRole::Tool {
        return true;
    }
    if meta.role != TimelineRole::Assistant {
        return false;
    }
    !meta.is_written(reasoning_as_text) && !meta.is_standout(reasoning_as_text)
}

fn serialize_failure_run(run: &ProjectedFailureRun) -> Value {
    let total = run.records.len();
    let truncated = total > MAX_INLINE_FAILURE_RECORDS;
    let slice = if truncated {
        &run.records[total - MAX_INLINE_FAILURE_RECORDS..]
    } else {
        &run.records[..]
    };
    json!({
        "recordedFailureCount": run.recorded_failure_count,
        "foldedEchoCount": run.folded_echo_count,
        "latestReason": run.latest_reason,
        "latestTimestamp": run.latest_timestamp,
        "records": slice,
        "recordsTruncated": truncated,
    })
}

#[expect(clippy::too_many_arguments)]
fn serialize_reply_item(
    id: &str,
    start_seq: i64,
    end_seq: i64,
    input_message_id: Option<&str>,
    input_seq: Option<i64>,
    messages: &[Value],
    is_streaming: bool,
    surfaced_from: Option<&str>,
    surfaced_reason: Option<SurfacedReason>,
    surfaced_trigger: Option<&ProjectedUpdateHeader>,
    tool_count: i32,
    thinking_count: i32,
    duration_ms: Option<i64>,
    total_message_count: usize,
    omitted_activity: Option<&OmittedSeqRange>,
    omitted_messages: Option<&OmittedSeqRange>,
) -> Value {
    let mut work_summary = json!({
        "toolCount": tool_count,
        "thinkingCount": thinking_count,
        "messageCount": total_message_count,
    });
    if let Some(ms) = duration_ms {
        work_summary
            .as_object_mut()
            .expect("object")
            .insert("durationMs".to_string(), json!(ms));
    }
    let mut obj = serde_json::Map::new();
    obj.insert("kind".to_string(), json!("reply"));
    obj.insert("id".to_string(), json!(id));
    obj.insert("startSeq".to_string(), json!(start_seq));
    obj.insert("endSeq".to_string(), json!(end_seq));
    if let Some(mid) = input_message_id {
        obj.insert("inputMessageId".to_string(), json!(mid));
    }
    if let Some(seq) = input_seq {
        obj.insert("inputSeq".to_string(), json!(seq));
    }
    obj.insert("messages".to_string(), Value::Array(messages.to_vec()));
    if is_streaming {
        obj.insert("isStreaming".to_string(), json!(true));
    }
    if let Some(sf) = surfaced_from {
        obj.insert("surfacedFrom".to_string(), json!(sf));
    }
    if let Some(sr) = surfaced_reason {
        obj.insert("surfacedReason".to_string(), json!(sr));
    }
    if let Some(trigger) = surfaced_trigger {
        obj.insert("surfacedTrigger".to_string(), json!(trigger));
    }
    obj.insert("workSummary".to_string(), work_summary);
    if let Some(oa) = omitted_activity {
        obj.insert("omittedActivity".to_string(), json!(oa));
    }
    if let Some(om) = omitted_messages {
        obj.insert("omittedMessages".to_string(), json!(om));
    }
    Value::Object(obj)
}

#[expect(clippy::too_many_arguments)]
fn serialize_updates_item(
    id: &str,
    start_seq: i64,
    end_seq: i64,
    total_section_count: usize,
    visible_update_count: usize,
    failure_count: usize,
    pending_input_message_id: Option<&str>,
    recent_senders: &[intent_core::condensed_timeline::ProjectedUpdateSender],
    other_sender_count: usize,
    first_timestamp: &str,
    last_timestamp: &str,
    surfaced_section_ids: &[String],
    surfaced_truncated: bool,
    single_section: Option<&ProjectedUpdateHeader>,
    live_section: Option<&Value>,
    chunked: bool,
) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("kind".to_string(), json!("updates"));
    obj.insert("id".to_string(), json!(id));
    obj.insert("startSeq".to_string(), json!(start_seq));
    obj.insert("endSeq".to_string(), json!(end_seq));
    obj.insert("totalSectionCount".to_string(), json!(total_section_count));
    obj.insert(
        "visibleUpdateCount".to_string(),
        json!(visible_update_count),
    );
    obj.insert("failureCount".to_string(), json!(failure_count));
    obj.insert("recentSenders".to_string(), json!(recent_senders));
    obj.insert("otherSenderCount".to_string(), json!(other_sender_count));
    obj.insert("firstTimestamp".to_string(), json!(first_timestamp));
    obj.insert("lastTimestamp".to_string(), json!(last_timestamp));
    if let Some(pid) = pending_input_message_id {
        obj.insert("pendingInputMessageId".to_string(), json!(pid));
    }
    if !surfaced_section_ids.is_empty() {
        obj.insert(
            "surfacedSectionIds".to_string(),
            json!(surfaced_section_ids),
        );
    }
    if surfaced_truncated {
        obj.insert("surfacedTruncated".to_string(), json!(true));
    }
    if let Some(single) = single_section {
        obj.insert("singleSection".to_string(), json!(single));
    }
    if let Some(live) = live_section {
        obj.insert("liveSection".to_string(), live.clone());
    }
    if chunked {
        obj.insert("chunked".to_string(), json!(true));
    }
    Value::Object(obj)
}

fn find_seek_target(
    target_seq: i64,
    target_meta: &AgentMessageTimelineMeta,
    units: &[AtomicUnit],
) -> Option<Value> {
    for unit in units {
        if target_seq < unit.start_seq || target_seq > unit.end_seq {
            continue;
        }
        // Check surfaced replies first if target_seq lies inside a surfaced reply.
        if let Some(ProjectedTimelineItem::Updates { sections, .. }) = unit.items.first() {
            let matching_sec = sections
                .iter()
                .find(|s| target_seq >= s.start_seq && target_seq <= s.end_seq);
            for item in unit.items.iter().skip(1) {
                if let ProjectedTimelineItem::Reply {
                    id,
                    start_seq,
                    end_seq,
                    surfaced_from,
                    ..
                } = item
                {
                    if target_seq >= *start_seq && target_seq <= *end_seq {
                        let sec = matching_sec.or_else(|| {
                            surfaced_from
                                .as_deref()
                                .and_then(|sf| sections.iter().find(|s| s.id == sf))
                        });
                        let mut target = json!({
                            "messageId": target_meta.message_id,
                            "seq": target_seq,
                            "itemId": id,
                            "itemKind": "reply",
                        });
                        if let Some(sec) = sec {
                            let obj = target.as_object_mut().expect("object");
                            obj.insert("sectionId".to_string(), json!(sec.id));
                            obj.insert("sectionStartSeq".to_string(), json!(sec.start_seq));
                            obj.insert("sectionEndSeq".to_string(), json!(sec.end_seq));
                        }
                        return Some(target);
                    }
                }
            }
            if let Some(ProjectedTimelineItem::Updates { id, .. }) = unit.items.first() {
                let mut target = json!({
                    "messageId": target_meta.message_id,
                    "seq": target_seq,
                    "itemId": id,
                    "itemKind": "updates",
                });
                if let Some(sec) = matching_sec {
                    let obj = target.as_object_mut().expect("object");
                    obj.insert("sectionId".to_string(), json!(sec.id));
                    obj.insert("sectionStartSeq".to_string(), json!(sec.start_seq));
                    obj.insert("sectionEndSeq".to_string(), json!(sec.end_seq));
                }
                return Some(target);
            }
        } else if let Some(item) = unit.items.first() {
            return match item {
                ProjectedTimelineItem::Request { id, .. } => Some(json!({
                    "messageId": target_meta.message_id,
                    "seq": target_seq,
                    "itemId": id,
                    "itemKind": "request",
                })),
                ProjectedTimelineItem::Reply { id, .. } => Some(json!({
                    "messageId": target_meta.message_id,
                    "seq": target_seq,
                    "itemId": id,
                    "itemKind": "reply",
                })),
                ProjectedTimelineItem::Notice {
                    id,
                    message_id,
                    failure_run,
                    ..
                } => {
                    let mut target = json!({
                        "messageId": target_meta.message_id,
                        "seq": target_seq,
                        "itemId": id,
                        "itemKind": "notice",
                    });
                    if target_meta.has_flag(timeline_flags::IS_FAILURE_ECHO) {
                        let paired_failure = failure_run
                            .as_ref()
                            .and_then(|run| {
                                run.records
                                    .iter()
                                    .find(|r| {
                                        r.echo_message_id.as_deref()
                                            == Some(target_meta.message_id.as_str())
                                    })
                                    .map(|r| r.message_id.as_str())
                            })
                            .unwrap_or(message_id.as_str());
                        target
                            .as_object_mut()
                            .expect("object")
                            .insert("foldedEchoOfMessageId".to_string(), json!(paired_failure));
                    }
                    Some(target)
                }
                ProjectedTimelineItem::Updates { .. } => None,
            };
        }
    }
    None
}

impl Services {
    /// Load and project one request scope `[scope_start, scope_end]` (splitting into
    /// `SCOPE_ROW_SAFETY_CAP`-row chunks if the scope exceeds 20,000 rows).
    async fn project_scope(
        &self,
        agent_id: &AgentId,
        scope_start: i64,
        scope_end: i64,
        max_seq: i64,
        base_ctx: &TimelineSessionContext,
    ) -> Result<(Vec<AtomicUnit>, Vec<AgentMessageTimelineMeta>)> {
        if scope_end < scope_start {
            return Ok((Vec::new(), Vec::new()));
        }
        let is_tail_scope = scope_end == max_seq;
        let span = scope_end - scope_start + 1;
        if span <= SCOPE_ROW_SAFETY_CAP {
            let metas = self
                .store
                .get_agent_timeline_meta_range(agent_id, scope_start, scope_end)
                .await?;
            let mut scope_ctx = base_ctx.clone();
            scope_ctx.streaming = base_ctx.streaming && is_tail_scope;
            let projected = project_condensed_timeline(&metas, &scope_ctx);
            return Ok((group_into_atomic_units(projected, false), metas));
        }

        // Chunked projection for pathological scopes (> 20,000 rows).
        let mut units = Vec::new();
        let mut all_metas = Vec::new();
        let mut chunk_start = scope_start;
        while chunk_start <= scope_end {
            let chunk_end = (chunk_start + SCOPE_ROW_SAFETY_CAP - 1).min(scope_end);
            let metas = self
                .store
                .get_agent_timeline_meta_range(agent_id, chunk_start, chunk_end)
                .await?;
            let mut ctx = base_ctx.clone();
            ctx.has_newer_rows_in_trailing_scope = chunk_end < scope_end;
            ctx.streaming = base_ctx.streaming && is_tail_scope && chunk_end == scope_end;
            let projected = project_condensed_timeline(&metas, &ctx);
            units.extend(group_into_atomic_units(projected, true));
            all_metas.extend(metas);
            chunk_start = chunk_end + 1;
        }
        Ok((units, all_metas))
    }

    /// Resolve the enclosing request scope `[scope_start, scope_end]` containing `seq`.
    async fn enclosing_scope_bounds(
        &self,
        agent_id: &AgentId,
        seq: i64,
        min_seq: i64,
        max_seq: i64,
    ) -> Result<(i64, i64)> {
        let prev_reqs = self
            .store
            .find_agent_timeline_request_seqs_before(agent_id, seq + 1, 1)
            .await?;
        let scope_start = prev_reqs.first().copied().unwrap_or(min_seq);
        let next_req = self
            .store
            .find_agent_timeline_next_request_seq(agent_id, seq + 1)
            .await?;
        let scope_end = next_req.map_or(max_seq, |n| (n - 1).min(max_seq));
        Ok((scope_start, scope_end))
    }

    /// Slim-project a batch of as-stored messages through the exact `agent.getConversation`
    /// serve pipeline (monitor history redaction, synthetic block IDs, author resolution,
    /// write-time thumbnails, slim bounding, and single-row cap).
    async fn slim_project_messages(
        &self,
        session: &AgentSession,
        raw: Vec<AgentMessage>,
    ) -> Result<Vec<AgentMessage>> {
        if raw.is_empty() {
            return Ok(Vec::new());
        }
        let raw = crate::repository_native_wire::monitor::history(
            self,
            &session.workspace_id,
            &session.id,
            raw,
        )
        .await?;
        let mut page: Vec<AgentMessage> = raw.into_iter().map(project_served_message).collect();
        crate::principal_ops::MessageAuthorResolver::new(self, &session.workspace_id)
            .attach_typed(&mut page)
            .await;
        let ids: Vec<String> = page.iter().map(|m| m.id.clone()).collect();
        let thumbnails = self
            .store
            .get_agent_message_thumbnails(&session.id, &ids)
            .await?;
        let page = page
            .into_iter()
            .map(|m| {
                let thumbs = thumbnails.get(&m.id);
                let mut projected = apply_slim_projection(m, thumbs);
                fit_slim_row(&mut projected, SLIM_PAGE_BUDGET_BYTES);
                projected
            })
            .collect();
        Ok(page)
    }

    /// Hydrate and bound a slice of `AtomicUnit`s into wire-ready JSON items,
    /// guaranteeing every individual `HydratedUnit` fits within `SLIM_PAGE_BUDGET_BYTES`.
    async fn hydrate_and_bound_units(
        &self,
        session: &AgentSession,
        units: &[AtomicUnit],
        metas_by_seq: &HashMap<i64, AgentMessageTimelineMeta>,
        reasoning_as_text: bool,
        unit_budget_bytes: usize,
    ) -> Result<Vec<HydratedUnit>> {
        // 1. Collect only the seqs we actually need to hydrate (zero reads for collapsed wakes!).
        // For huge direct/surfaced replies (> 64 rows), pre-fold intermediate tool-only rows
        // from metadata before touching the database so we never fetch hundreds of tool rows
        // just to fold them into `omittedActivity`.
        let mut seqs_to_fetch: BTreeSet<i64> = BTreeSet::new();
        let mut prefolded_reply_seqs: HashMap<String, (Vec<i64>, Vec<i64>)> = HashMap::new();

        for unit in units {
            for item in &unit.items {
                match item {
                    ProjectedTimelineItem::Request { start_seq, .. } => {
                        seqs_to_fetch.insert(*start_seq);
                    }
                    ProjectedTimelineItem::Notice {
                        message_id,
                        start_seq,
                        failure_run,
                        ..
                    } => {
                        let anchor_seq = failure_run
                            .as_ref()
                            .and_then(|r| r.record_seqs.first().copied())
                            .or_else(|| {
                                metas_by_seq
                                    .values()
                                    .find(|m| m.message_id == *message_id)
                                    .map(|m| m.seq)
                            })
                            .unwrap_or(*start_seq);
                        seqs_to_fetch.insert(anchor_seq);
                    }
                    ProjectedTimelineItem::Reply {
                        id, message_seqs, ..
                    } => {
                        if message_seqs.len() > 64 {
                            let last_seq = *message_seqs.last().expect("non-empty");
                            let mut kept = Vec::new();
                            let mut folded = Vec::new();
                            for &seq in message_seqs {
                                let tool_only = seq != last_seq
                                    && metas_by_seq
                                        .get(&seq)
                                        .is_some_and(|m| is_meta_tool_only(m, reasoning_as_text));
                                if tool_only {
                                    folded.push(seq);
                                } else {
                                    kept.push(seq);
                                }
                            }
                            for &s in &kept {
                                seqs_to_fetch.insert(s);
                            }
                            prefolded_reply_seqs.insert(id.clone(), (kept, folded));
                        } else {
                            for &s in message_seqs {
                                seqs_to_fetch.insert(s);
                            }
                        }
                    }
                    ProjectedTimelineItem::Updates { .. } => {}
                }
            }
        }

        let seq_vec: Vec<i64> = seqs_to_fetch.into_iter().collect();
        let raw_msgs = self
            .store
            .get_agent_messages_by_seqs_as_stored(&session.id, &seq_vec)
            .await?;
        let slim_msgs = self.slim_project_messages(session, raw_msgs).await?;
        let mut msg_by_seq: HashMap<i64, AgentMessage> =
            slim_msgs.into_iter().map(|m| (m.seq, m)).collect();

        let is_tool_only_map: HashMap<i64, bool> = metas_by_seq
            .iter()
            .map(|(&seq, m)| (seq, is_meta_tool_only(m, reasoning_as_text)))
            .collect();

        // 2. Materialize and bound each AtomicUnit.
        let mut out = Vec::with_capacity(units.len());
        for unit in units {
            let hydrated = materialize_and_bound_unit(
                unit,
                &mut msg_by_seq,
                metas_by_seq,
                &is_tool_only_map,
                &prefolded_reply_seqs,
                unit_budget_bytes,
            );
            out.push(hydrated);
        }
        Ok(out)
    }

    /// `agent.getCondensedTimeline` (PROTOCOL §5.5).
    pub(crate) async fn agent_get_condensed_timeline_op(
        &self,
        req: CondensedTimelineRequest,
    ) -> Result<Value> {
        // Mutual exclusivity validation.
        let selector_count = usize::from(req.next_token.is_some())
            + usize::from(req.around_message_id.is_some())
            + usize::from(req.around_seq.is_some());
        if selector_count > 1 {
            return Err(Error::InvalidParams(
                "nextToken, aroundMessageId, and aroundSeq are mutually exclusive".to_string(),
            ));
        }

        let session = self.store.get_agent_session_summary(&req.agent_id).await?;
        if let Some(ws) = req.workspace_id.as_ref() {
            if session.workspace_id != *ws {
                return Err(Error::NotFound(format!("agent session {}", req.agent_id)));
            }
        }

        let is_busy = self.agent_is_busy(session.id.clone());
        let (turn_in_flight, last_stream_activity_at) =
            self.live_turn_liveness_for(&session, is_busy);
        let limit = clamp_timeline_limit(req.limit);

        let total_messages = self.store.count_agent_messages(&req.agent_id).await?.max(0);
        let is_seek_or_forward = req.around_message_id.is_some()
            || req.around_seq.is_some()
            || req.next_token.as_deref().is_some_and(|t| {
                matches!(
                    decode_timeline_cursor(t, &req.agent_id),
                    Ok((CursorDir::Forward, _))
                )
            });

        // Validate cursor eagerly even on empty conversations.
        let parsed_cursor = if let Some(ref token) = req.next_token {
            Some(decode_timeline_cursor(token, &req.agent_id)?)
        } else {
            None
        };

        if total_messages == 0 {
            if let Some(mid) = req.around_message_id {
                return Err(Error::InvalidParams(format!("unknown message id: {mid}")));
            }
            let mut result = json!({
                "agentId": req.agent_id,
                "classifierVersion": TIMELINE_CLASSIFIER_VERSION,
                "items": [],
                "totalMessages": 0,
                "hasOlder": false,
                "nextToken": Value::Null,
                "turnInFlight": turn_in_flight,
                "lastStreamActivityAt": last_stream_activity_at,
            });
            if is_seek_or_forward {
                result
                    .as_object_mut()
                    .expect("object")
                    .insert("prevToken".to_string(), Value::Null);
            }
            return Ok(result);
        }

        self.store.ensure_agent_timeline_meta(&req.agent_id).await?;
        let Some((min_seq, max_seq)) = self.store.get_agent_timeline_bounds(&req.agent_id).await?
        else {
            if let Some(mid) = req.around_message_id {
                return Err(Error::InvalidParams(format!("unknown message id: {mid}")));
            }
            let mut result = json!({
                "agentId": req.agent_id,
                "classifierVersion": TIMELINE_CLASSIFIER_VERSION,
                "items": [],
                "totalMessages": total_messages,
                "hasOlder": false,
                "nextToken": Value::Null,
                "turnInFlight": turn_in_flight,
                "lastStreamActivityAt": last_stream_activity_at,
            });
            if is_seek_or_forward {
                result
                    .as_object_mut()
                    .expect("object")
                    .insert("prevToken".to_string(), Value::Null);
            }
            return Ok(result);
        };

        let ctx = build_session_context(&session, turn_in_flight);
        let reasoning_as_text = ctx.reasoning_as_text();

        // Collect selected AtomicUnits + meta map for hydration.
        let mut selected_units: Vec<AtomicUnit> = Vec::new();
        let mut metas_by_seq: HashMap<i64, AgentMessageTimelineMeta> = HashMap::new();
        let mut seek_target_json: Option<Value> = None;
        let anchor: BudgetAnchor;
        let mut has_older_units = false;
        let mut has_newer_units: bool;
        let mut emit_prev_token = false;

        if req.around_message_id.is_some() || req.around_seq.is_some() {
            // --- Seek mode ---
            emit_prev_token = true;
            let target_seq = if let Some(mid) = req.around_message_id.as_deref() {
                self.store
                    .get_agent_message_seq_by_id(&req.agent_id, mid)
                    .await?
                    .ok_or_else(|| Error::InvalidParams(format!("unknown message id: {mid}")))?
            } else {
                req.around_seq
                    .expect("around_seq present")
                    .clamp(min_seq, max_seq)
            };

            let (scope_start, scope_end) = self
                .enclosing_scope_bounds(&req.agent_id, target_seq, min_seq, max_seq)
                .await?;
            let (mut center_units, center_metas) = self
                .project_scope(&req.agent_id, scope_start, scope_end, max_seq, &ctx)
                .await?;
            for m in center_metas {
                metas_by_seq.insert(m.seq, m);
            }
            if let Some(target_meta) = metas_by_seq.get(&target_seq) {
                seek_target_json = find_seek_target(target_seq, target_meta, &center_units);
            }

            let half_before = limit / 2;
            let half_after = limit.saturating_sub(1).saturating_sub(half_before);

            // Split center_units safely around target_idx (guarding empty scopes).
            let (older_in_scope, target_unit, newer_in_scope) = if center_units.is_empty() {
                (Vec::new(), None, Vec::new())
            } else {
                let target_idx = center_units
                    .iter()
                    .position(|u| target_seq >= u.start_seq && target_seq <= u.end_seq)
                    .unwrap_or_else(|| center_units.len().saturating_sub(1));
                let split_at = (target_idx + 1).min(center_units.len());
                let newer = center_units.split_off(split_at);
                let target = center_units.pop();
                (center_units, target, newer)
            };

            // Gather up to `half_before` visible older units + up to `half_after` visible newer units,
            // borrowing leftover capacity from the other direction when one end is exhausted.
            let (mut older_picked, older_exhausted) = self
                .collect_older_units(
                    &req.agent_id,
                    older_in_scope,
                    scope_start,
                    min_seq,
                    max_seq,
                    half_before,
                    &ctx,
                    &mut metas_by_seq,
                )
                .await?;
            let older_visible = older_picked.iter().filter(|u| u.consumes_limit).count();
            let extra_for_newer = half_before.saturating_sub(older_visible);

            let (mut newer_picked, newer_exhausted) = self
                .collect_newer_units(
                    &req.agent_id,
                    newer_in_scope,
                    scope_end,
                    min_seq,
                    max_seq,
                    half_after + extra_for_newer,
                    &ctx,
                    &mut metas_by_seq,
                )
                .await?;
            let newer_visible = newer_picked.iter().filter(|u| u.consumes_limit).count();
            let extra_for_older = (half_after + extra_for_newer).saturating_sub(newer_visible);

            if extra_for_older > 0 && !older_exhausted {
                let oldest_start = older_picked
                    .first()
                    .or(target_unit.as_ref())
                    .map_or(scope_start, |u| u.start_seq);
                let (mut more_older, still_exhausted) = self
                    .collect_older_units_strictly_before(
                        &req.agent_id,
                        oldest_start,
                        min_seq,
                        max_seq,
                        extra_for_older,
                        &ctx,
                        &mut metas_by_seq,
                    )
                    .await?;
                more_older.append(&mut older_picked);
                older_picked = more_older;
                has_older_units = !still_exhausted;
            } else {
                has_older_units = !older_exhausted;
            }
            has_newer_units = !newer_exhausted;

            let anchor_idx = older_picked.len();
            selected_units.append(&mut older_picked);
            if let Some(t) = target_unit {
                selected_units.push(t);
            }
            selected_units.append(&mut newer_picked);
            anchor = BudgetAnchor::Target(anchor_idx.min(selected_units.len().saturating_sub(1)));
        } else if let Some((CursorDir::Forward, from_seq)) = parsed_cursor {
            // --- Forward continuation mode ---
            emit_prev_token = true;
            anchor = BudgetAnchor::Oldest;
            if from_seq <= max_seq {
                let (scope_start, scope_end) = self
                    .enclosing_scope_bounds(&req.agent_id, from_seq, min_seq, max_seq)
                    .await?;
                let (scope_units, scope_metas) = self
                    .project_scope(&req.agent_id, scope_start, scope_end, max_seq, &ctx)
                    .await?;
                for m in scope_metas {
                    metas_by_seq.insert(m.seq, m);
                }
                let initial_newer: Vec<AtomicUnit> = scope_units
                    .into_iter()
                    .filter(|u| u.start_seq >= from_seq)
                    .collect();
                let (picked, exhausted) = self
                    .collect_newer_units(
                        &req.agent_id,
                        initial_newer,
                        scope_end,
                        min_seq,
                        max_seq,
                        limit,
                        &ctx,
                        &mut metas_by_seq,
                    )
                    .await?;
                selected_units = picked;
                has_newer_units = !exhausted;
                has_older_units = selected_units
                    .first()
                    .is_some_and(|u| u.start_seq > min_seq);
            } else {
                has_older_units = true;
                has_newer_units = false;
            }
        } else {
            // --- Backward mode (default initial page or Backward nextToken) ---
            anchor = BudgetAnchor::Newest;
            let before_seq = parsed_cursor.map_or(max_seq + 1, |(_, s)| s);
            if before_seq > min_seq {
                let (picked, exhausted) = self
                    .collect_older_units_strictly_before(
                        &req.agent_id,
                        before_seq,
                        min_seq,
                        max_seq,
                        limit,
                        &ctx,
                        &mut metas_by_seq,
                    )
                    .await?;
                selected_units = picked;
                has_older_units = !exhausted;
            }
            has_newer_units = selected_units.last().is_some_and(|u| u.end_seq < max_seq);
        }

        // Hydrate & bound every atomic unit so each individual unit <= SLIM_PAGE_BUDGET_BYTES.
        let mut hydrated_units = self
            .hydrate_and_bound_units(
                &session,
                &selected_units,
                &metas_by_seq,
                reasoning_as_text,
                SLIM_PAGE_BUDGET_BYTES,
            )
            .await?;

        // Enforce page-level SLIM_PAGE_BUDGET_BYTES across indivisible atomic units.
        let unit_sizes: Vec<usize> = hydrated_units.iter().map(HydratedUnit::byte_size).collect();
        let (lo, hi) = budget_page(&unit_sizes, anchor, SLIM_PAGE_BUDGET_BYTES);
        if lo > 0 {
            has_older_units = true;
        }
        if hi < hydrated_units.len() {
            has_newer_units = true;
        }
        if (lo, hi) != (0, hydrated_units.len()) {
            hydrated_units.truncate(hi);
            hydrated_units.drain(..lo);
            selected_units.truncate(hi);
            selected_units.drain(..lo);
        }

        let reaches_tail =
            !has_newer_units && selected_units.last().is_none_or(|u| u.end_seq >= max_seq);

        // Optional in-progress live-turn overlay on tail pages.
        if req.include_in_progress && turn_in_flight && reaches_tail {
            let protect_rel = match anchor {
                BudgetAnchor::Newest => None,
                BudgetAnchor::Oldest => Some(0),
                BudgetAnchor::Target(idx) => Some(idx.saturating_sub(lo)),
            };
            let existing_total: usize = hydrated_units
                .iter()
                .map(HydratedUnit::byte_size)
                .fold(0usize, usize::saturating_add);
            // On Oldest/Target(0) anchors we cannot evict older units to make room for a new
            // appended live unit; bound the overlay to the remaining page budget when anchored
            // at the start, or allow Newest-anchor eviction otherwise.
            let live_page_room = if protect_rel == Some(0) {
                SLIM_PAGE_BUDGET_BYTES.saturating_sub(existing_total)
            } else {
                SLIM_PAGE_BUDGET_BYTES
            };
            if self.overlay_live_turn_on_hydrated_units(
                &req.agent_id,
                max_seq,
                &metas_by_seq,
                &selected_units,
                &mut hydrated_units,
                live_page_room,
            ) {
                // Re-enforce SLIM_PAGE_BUDGET_BYTES after live overlay, protecting anchor.
                let sizes: Vec<usize> =
                    hydrated_units.iter().map(HydratedUnit::byte_size).collect();
                let (evict_lo, _) =
                    budget_page(&sizes, BudgetAnchor::Newest, SLIM_PAGE_BUDGET_BYTES);
                let evict_lo = protect_rel.map_or(evict_lo, |p| evict_lo.min(p));
                if evict_lo > 0 {
                    hydrated_units.drain(..evict_lo);
                    has_older_units = true;
                }
            }
        }

        // Mint cursors at the final unit boundaries.
        let next_token = if has_older_units {
            hydrated_units
                .first()
                .map(|u| encode_timeline_cursor(&req.agent_id, CursorDir::Backward, u.start_seq))
        } else {
            None
        };
        let prev_token = if emit_prev_token {
            Some(if has_newer_units {
                hydrated_units.last().map(|u| {
                    encode_timeline_cursor(&req.agent_id, CursorDir::Forward, u.end_seq + 1)
                })
            } else {
                None
            })
        } else {
            None
        };

        let items: Vec<Value> = hydrated_units.into_iter().flat_map(|u| u.items).collect();

        let mut result = json!({
            "agentId": req.agent_id,
            "classifierVersion": TIMELINE_CLASSIFIER_VERSION,
            "items": items,
            "totalMessages": total_messages,
            "hasOlder": next_token.is_some(),
            "nextToken": next_token,
            "turnInFlight": turn_in_flight,
            "lastStreamActivityAt": last_stream_activity_at,
        });
        let obj = result.as_object_mut().expect("object");
        if let Some(prev) = prev_token {
            obj.insert("prevToken".to_string(), json!(prev));
        }
        if let Some(st) = seek_target_json {
            obj.insert("seekTarget".to_string(), st);
        }
        Ok(result)
    }

    #[expect(clippy::too_many_arguments)]
    async fn collect_older_units_strictly_before(
        &self,
        agent_id: &AgentId,
        before_seq: i64,
        min_seq: i64,
        max_seq: i64,
        visible_limit: usize,
        ctx: &TimelineSessionContext,
        metas_by_seq: &mut HashMap<i64, AgentMessageTimelineMeta>,
    ) -> Result<(Vec<AtomicUnit>, bool)> {
        if before_seq <= min_seq || visible_limit == 0 {
            return Ok((Vec::new(), before_seq <= min_seq));
        }
        let target_seq = (before_seq - 1).min(max_seq);
        let (scope_start, scope_end) = self
            .enclosing_scope_bounds(agent_id, target_seq, min_seq, max_seq)
            .await?;
        let (scope_units, scope_metas) = self
            .project_scope(agent_id, scope_start, scope_end, max_seq, ctx)
            .await?;
        for m in scope_metas {
            metas_by_seq.insert(m.seq, m);
        }
        let initial_older: Vec<AtomicUnit> = scope_units
            .into_iter()
            .filter(|u| u.end_seq < before_seq)
            .collect();
        self.collect_older_units(
            agent_id,
            initial_older,
            scope_start,
            min_seq,
            max_seq,
            visible_limit,
            ctx,
            metas_by_seq,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    async fn collect_older_units(
        &self,
        agent_id: &AgentId,
        mut pending_older: Vec<AtomicUnit>,
        mut current_scope_start: i64,
        min_seq: i64,
        max_seq: i64,
        visible_limit: usize,
        ctx: &TimelineSessionContext,
        metas_by_seq: &mut HashMap<i64, AgentMessageTimelineMeta>,
    ) -> Result<(Vec<AtomicUnit>, bool)> {
        let mut collected_rev: Vec<AtomicUnit> = Vec::new();
        let mut visible_count = 0usize;

        loop {
            while let Some(unit) = pending_older.pop() {
                if unit.consumes_limit {
                    if visible_count >= visible_limit {
                        // Put back into pending so we accurately report !exhausted.
                        pending_older.push(unit);
                        collected_rev.reverse();
                        return Ok((collected_rev, false));
                    }
                    visible_count += 1;
                }
                collected_rev.push(unit);
            }

            if current_scope_start <= min_seq {
                collected_rev.reverse();
                return Ok((collected_rev, true));
            }

            if visible_count >= visible_limit {
                // `current_scope_start > min_seq` was just established above and `min_seq`
                // comes from `agent_message_timeline_meta`, so older rows exist in O(1).
                collected_rev.reverse();
                return Ok((collected_rev, false));
            }

            let prev_end = current_scope_start - 1;
            let (prev_start, _) = self
                .enclosing_scope_bounds(agent_id, prev_end, min_seq, max_seq)
                .await?;
            let (units, metas) = self
                .project_scope(agent_id, prev_start, prev_end, max_seq, ctx)
                .await?;
            for m in metas {
                metas_by_seq.insert(m.seq, m);
            }
            pending_older = units;
            current_scope_start = prev_start;
        }
    }

    #[expect(clippy::too_many_arguments)]
    async fn collect_newer_units(
        &self,
        agent_id: &AgentId,
        pending_newer: Vec<AtomicUnit>,
        mut current_scope_end: i64,
        min_seq: i64,
        max_seq: i64,
        visible_limit: usize,
        ctx: &TimelineSessionContext,
        metas_by_seq: &mut HashMap<i64, AgentMessageTimelineMeta>,
    ) -> Result<(Vec<AtomicUnit>, bool)> {
        let mut collected: Vec<AtomicUnit> = Vec::new();
        let mut visible_count = 0usize;
        let mut queue: std::collections::VecDeque<AtomicUnit> = pending_newer.into();

        loop {
            while let Some(unit) = queue.pop_front() {
                if unit.consumes_limit {
                    if visible_count >= visible_limit {
                        queue.push_front(unit);
                        return Ok((collected, false));
                    }
                    visible_count += 1;
                }
                collected.push(unit);
            }

            if current_scope_end >= max_seq {
                return Ok((collected, true));
            }

            if visible_count >= visible_limit {
                return Ok((collected, false));
            }

            let next_start = current_scope_end + 1;
            let (_, next_end) = self
                .enclosing_scope_bounds(agent_id, next_start, min_seq, max_seq)
                .await?;
            let (units, metas) = self
                .project_scope(agent_id, next_start, next_end, max_seq, ctx)
                .await?;
            for m in metas {
                metas_by_seq.insert(m.seq, m);
            }
            queue = units.into();
            current_scope_end = next_end;
        }
    }

    /// `agent.getCondensedGroup` (PROTOCOL §5.5).
    pub(crate) async fn agent_get_condensed_group_op(
        &self,
        req: CondensedGroupRequest,
    ) -> Result<Value> {
        if req.start_seq < 0 || req.end_seq < req.start_seq {
            return Err(Error::InvalidParams(
                "startSeq must be non-negative and endSeq must be >= startSeq".to_string(),
            ));
        }
        if req.around_message_id.is_some() && req.next_token.is_some() {
            return Err(Error::InvalidParams(
                "aroundMessageId and nextToken are mutually exclusive".to_string(),
            ));
        }
        if req.around_message_id.is_some() && req.detail == CondensedGroupDetail::Messages {
            return Err(Error::InvalidParams(
                "aroundMessageId is only valid for detail: \"headers\"".to_string(),
            ));
        }

        let session = self.store.get_agent_session_summary(&req.agent_id).await?;
        if let Some(ws) = req.workspace_id.as_ref() {
            if session.workspace_id != *ws {
                return Err(Error::NotFound(format!("agent session {}", req.agent_id)));
            }
        }
        let limit = clamp_group_limit(req.limit);

        match req.detail {
            CondensedGroupDetail::Headers => {
                self.agent_get_condensed_group_headers(&session, req, limit)
                    .await
            }
            CondensedGroupDetail::Messages => {
                self.agent_get_condensed_group_messages(&session, req, limit)
                    .await
            }
        }
    }

    async fn agent_get_condensed_group_headers(
        &self,
        session: &AgentSession,
        req: CondensedGroupRequest,
        limit: usize,
    ) -> Result<Value> {
        // Validate cursor before touching the store.
        let cursor = if let Some(ref tok) = req.next_token {
            Some(decode_group_headers_cursor(
                tok,
                &req.agent_id,
                req.start_seq,
                req.end_seq,
            )?)
        } else {
            None
        };

        self.store.ensure_agent_timeline_meta(&req.agent_id).await?;
        let Some((min_seq, max_seq)) = self.store.get_agent_timeline_bounds(&req.agent_id).await?
        else {
            if let Some(mid) = req.around_message_id {
                return Err(Error::InvalidParams(format!(
                    "message {mid} not found in range [{}, {}]",
                    req.start_seq, req.end_seq
                )));
            }
            return Ok(json!({
                "agentId": req.agent_id,
                "startSeq": req.start_seq,
                "endSeq": req.end_seq,
                "sections": [],
                "totalSections": 0,
                "nextToken": Value::Null,
            }));
        };

        // Project the enclosing request scope so `replySurfaced` matches the parent stub.
        let (scope_start, scope_end) = self
            .enclosing_scope_bounds(
                &req.agent_id,
                req.start_seq.clamp(min_seq, max_seq),
                min_seq,
                max_seq,
            )
            .await?;
        let is_busy = self.agent_is_busy(session.id.clone());
        let (turn_in_flight, _) = self.live_turn_liveness_for(session, is_busy);
        let ctx = build_session_context(session, turn_in_flight);
        let (units, _) = self
            .project_scope(&req.agent_id, scope_start, scope_end, max_seq, &ctx)
            .await?;

        let mut all_sections: Vec<ProjectedUpdateHeader> = Vec::new();
        for unit in units {
            if let Some(ProjectedTimelineItem::Updates { sections, .. }) = unit.items.first() {
                for sec in sections {
                    if sec.start_seq >= req.start_seq && sec.end_seq <= req.end_seq {
                        all_sections.push(sec.clone());
                    }
                }
            }
        }

        // If `aroundMessageId` was given, locate it before bookkeeping filtering so even
        // a seeked bookkeeping message resolves, or reject `-32602` if absent in range.
        let seek_seq = if let Some(ref mid) = req.around_message_id {
            let seq = self
                .store
                .get_agent_message_seq_by_id(&req.agent_id, mid)
                .await?
                .filter(|&s| s >= req.start_seq && s <= req.end_seq)
                .ok_or_else(|| {
                    Error::InvalidParams(format!(
                        "message {mid} not found in range [{}, {}]",
                        req.start_seq, req.end_seq
                    ))
                })?;
            Some(seq)
        } else {
            None
        };

        let sections: Vec<ProjectedUpdateHeader> = all_sections
            .into_iter()
            .filter(|sec| {
                req.include_bookkeeping
                    || !sec.is_bookkeeping
                    || seek_seq.is_some_and(|s| s >= sec.start_seq && s <= sec.end_seq)
            })
            .collect();

        let total_sections = sections.len();
        if total_sections == 0 {
            let mut res = json!({
                "agentId": req.agent_id,
                "startSeq": req.start_seq,
                "endSeq": req.end_seq,
                "sections": [],
                "totalSections": 0,
                "nextToken": Value::Null,
            });
            if seek_seq.is_some() || matches!(cursor, Some((CursorDir::Forward, _))) {
                res.as_object_mut()
                    .expect("object")
                    .insert("prevToken".to_string(), Value::Null);
            }
            return Ok(res);
        }

        let (mut start_idx, mut end_idx, anchor, emit_prev) = if let Some(target_seq) = seek_seq {
            let target_idx = sections
                .iter()
                .position(|s| target_seq >= s.start_seq && target_seq <= s.end_seq)
                .unwrap_or(total_sections - 1);
            let half = limit / 2;
            let mut s = target_idx.saturating_sub(half);
            let e = (s + limit).min(total_sections);
            if e - s < limit {
                s = e.saturating_sub(limit);
            }
            (s, e, BudgetAnchor::Target(target_idx - s), true)
        } else if let Some((CursorDir::Forward, idx)) = cursor {
            let s = idx.min(total_sections);
            let e = (s + limit).min(total_sections);
            (s, e, BudgetAnchor::Oldest, true)
        } else {
            let upper = cursor.map_or(total_sections, |(_, idx)| idx.min(total_sections));
            let s = upper.saturating_sub(limit);
            (s, upper, BudgetAnchor::Newest, false)
        };

        let mut slice: Vec<Value> = sections[start_idx..end_idx]
            .iter()
            .map(|s| json!(s))
            .collect();
        let sizes: Vec<usize> = slice.iter().map(serialized_size).collect();
        let (lo, hi) = budget_page(&sizes, anchor, SLIM_PAGE_BUDGET_BYTES);
        if (lo, hi) != (0, slice.len()) {
            slice.truncate(hi);
            slice.drain(..lo);
            start_idx += lo;
            end_idx = start_idx + slice.len();
        }

        let next_token = (start_idx > 0).then(|| {
            encode_group_headers_cursor(
                &req.agent_id,
                req.start_seq,
                req.end_seq,
                CursorDir::Backward,
                start_idx,
            )
        });
        let mut res = json!({
            "agentId": req.agent_id,
            "startSeq": req.start_seq,
            "endSeq": req.end_seq,
            "sections": slice,
            "totalSections": total_sections,
            "nextToken": next_token,
        });
        if emit_prev {
            let prev_token = (end_idx < total_sections).then(|| {
                encode_group_headers_cursor(
                    &req.agent_id,
                    req.start_seq,
                    req.end_seq,
                    CursorDir::Forward,
                    end_idx,
                )
            });
            res.as_object_mut()
                .expect("object")
                .insert("prevToken".to_string(), json!(prev_token));
        }
        Ok(res)
    }

    async fn agent_get_condensed_group_messages(
        &self,
        session: &AgentSession,
        req: CondensedGroupRequest,
        limit: usize,
    ) -> Result<Value> {
        let cursor_start_seq = if let Some(ref tok) = req.next_token {
            decode_group_messages_cursor(tok, &req.agent_id, req.start_seq, req.end_seq)?
        } else {
            req.start_seq
        };

        if cursor_start_seq > req.end_seq {
            return Ok(json!({
                "agentId": req.agent_id,
                "startSeq": req.start_seq,
                "endSeq": req.end_seq,
                "messages": [],
                "nextToken": Value::Null,
                "truncated": false,
            }));
        }

        // Fetch `limit + 1` rows strictly within `[cursor_start_seq, req.end_seq]` to detect `truncated`.
        let fetch_limit = i64::try_from(limit + 1).unwrap_or(i64::MAX);
        let mut raw = self
            .store
            .get_agent_messages_seq_range_as_stored(
                &req.agent_id,
                cursor_start_seq,
                req.end_seq,
                fetch_limit,
            )
            .await?;

        let mut has_more = raw.len() > limit;
        if has_more {
            raw.truncate(limit);
        }

        let mut slim = self.slim_project_messages(session, raw).await?;
        let sizes: Vec<usize> = slim
            .iter()
            .map(|m| serialized_size(&serde_json::to_value(m).expect("message serialize")))
            .collect();
        let (lo, hi) = budget_page(&sizes, BudgetAnchor::Oldest, SLIM_PAGE_BUDGET_BYTES);
        if hi < slim.len() {
            has_more = true;
            slim.truncate(hi);
        }
        if lo > 0 {
            slim.drain(..lo);
        }

        let next_token = if has_more {
            slim.last().map(|last| {
                encode_group_messages_cursor(
                    &req.agent_id,
                    req.start_seq,
                    req.end_seq,
                    last.seq + 1,
                )
            })
        } else {
            None
        };

        Ok(json!({
            "agentId": req.agent_id,
            "startSeq": req.start_seq,
            "endSeq": req.end_seq,
            "messages": slim,
            "nextToken": next_token,
            "truncated": next_token.is_some(),
        }))
    }

    /// Re-project the tail request scope for `chat.subscribe { timeline: "condensed" }`
    /// settlement reconciliation (`kind: "timeline_delta"`) or `sinceSeq` resume (§7.1).
    ///
    /// Returns:
    /// - `{ frameKind: "timeline_delta", timelineDelta: { replaceFromSeq, items, hasOlder, nextToken, totalMessages, turnInFlight }, lastStreamActivityAt }`
    ///   when the tail scope fits within `SLIM_PAGE_BUDGET_BYTES` (and covers `since_seq` when supplied), or
    /// - `{ frameKind: "snapshot", snapshot: <full bounded condensed snapshot with resumed: false> }`
    ///   when the tail scope exceeds `SLIM_PAGE_BUDGET_BYTES`, hits `SCOPE_ROW_SAFETY_CAP`,
    ///   or `since_seq` lies outside the current tail scope.
    pub(crate) async fn agent_get_condensed_tail_delta_op(
        &self,
        agent_id: AgentId,
        since_seq: Option<i64>,
        limit: usize,
    ) -> Result<Value> {
        let session = self.store.get_agent_session_summary(&agent_id).await?;
        let is_busy = self.agent_is_busy(session.id.clone());
        let (turn_in_flight, last_stream_activity_at) =
            self.live_turn_liveness_for(&session, is_busy);
        let total_messages = self.store.count_agent_messages(&agent_id).await?.max(0);

        if total_messages == 0 {
            if since_seq.is_some() {
                return Ok(json!({
                    "frameKind": "snapshot",
                    "snapshot": {
                        "agentId": agent_id,
                        "timeline": "condensed",
                        "classifierVersion": TIMELINE_CLASSIFIER_VERSION,
                        "resumed": false,
                        "items": [],
                        "totalMessages": 0,
                        "hasOlder": false,
                        "nextToken": Value::Null,
                        "turnInFlight": turn_in_flight,
                        "lastStreamActivityAt": last_stream_activity_at,
                    },
                }));
            }
            return Ok(json!({
                "frameKind": "timeline_delta",
                "timelineDelta": {
                    "replaceFromSeq": 0,
                    "items": [],
                    "hasOlder": false,
                    "nextToken": Value::Null,
                    "totalMessages": 0,
                    "turnInFlight": turn_in_flight,
                },
                "lastStreamActivityAt": last_stream_activity_at,
            }));
        }

        self.store.ensure_agent_timeline_meta(&agent_id).await?;
        let Some((min_seq, max_seq)) = self.store.get_agent_timeline_bounds(&agent_id).await?
        else {
            return Ok(json!({
                "frameKind": "timeline_delta",
                "timelineDelta": {
                    "replaceFromSeq": 0,
                    "items": [],
                    "hasOlder": false,
                    "nextToken": Value::Null,
                    "totalMessages": total_messages,
                    "turnInFlight": turn_in_flight,
                },
                "lastStreamActivityAt": last_stream_activity_at,
            }));
        };

        let (scope_start, scope_end) = self
            .enclosing_scope_bounds(&agent_id, max_seq, min_seq, max_seq)
            .await?;

        let out_of_scope_resume = since_seq.is_some_and(|s| s < scope_start || s > max_seq);
        let exceeds_row_cap = scope_end - scope_start + 1 > SCOPE_ROW_SAFETY_CAP;

        if !out_of_scope_resume && !exceeds_row_cap {
            let ctx = build_session_context(&session, turn_in_flight);
            let reasoning_as_text = ctx.reasoning_as_text();
            let (units, metas) = self
                .project_scope(&agent_id, scope_start, scope_end, max_seq, &ctx)
                .await?;
            let metas_by_seq: HashMap<i64, AgentMessageTimelineMeta> =
                metas.into_iter().map(|m| (m.seq, m)).collect();
            let mut hydrated_units = self
                .hydrate_and_bound_units(
                    &session,
                    &units,
                    &metas_by_seq,
                    reasoning_as_text,
                    SLIM_PAGE_BUDGET_BYTES,
                )
                .await?;
            if turn_in_flight {
                self.overlay_live_turn_on_hydrated_units(
                    &agent_id,
                    max_seq,
                    &metas_by_seq,
                    &units,
                    &mut hydrated_units,
                    SLIM_PAGE_BUDGET_BYTES,
                );
            }
            let total_bytes: usize = hydrated_units
                .iter()
                .map(HydratedUnit::byte_size)
                .fold(0usize, usize::saturating_add);
            if total_bytes <= SLIM_PAGE_BUDGET_BYTES {
                let has_older = scope_start > min_seq;
                let next_token = has_older
                    .then(|| encode_timeline_cursor(&agent_id, CursorDir::Backward, scope_start));
                let items: Vec<Value> = hydrated_units.into_iter().flat_map(|u| u.items).collect();
                return Ok(json!({
                    "frameKind": "timeline_delta",
                    "timelineDelta": {
                        "replaceFromSeq": scope_start,
                        "items": items,
                        "hasOlder": has_older,
                        "nextToken": next_token,
                        "totalMessages": total_messages,
                        "turnInFlight": turn_in_flight,
                    },
                    "lastStreamActivityAt": last_stream_activity_at,
                }));
            }
        }

        // Oversized tail scope, 20k-row cap hit, or out-of-scope `sinceSeq`:
        // emit a bounded replacement `kind: "snapshot"` (`resumed: false`) anchored on Newest.
        let clamped = i64::try_from(limit.clamp(1, MAX_TIMELINE_LIMIT)).unwrap_or(20);
        let mut snapshot = self
            .agent_get_condensed_timeline_op(CondensedTimelineRequest {
                agent_id,
                workspace_id: None,
                limit: Some(clamped),
                next_token: None,
                around_message_id: None,
                around_seq: None,
                include_in_progress: true,
            })
            .await?;
        if let Some(obj) = snapshot.as_object_mut() {
            obj.insert("timeline".to_string(), json!("condensed"));
            obj.insert("resumed".to_string(), json!(false));
        }
        Ok(json!({
            "frameKind": "snapshot",
            "snapshot": snapshot,
        }))
    }

    /// Overlay the active in-flight live turn (if present and not yet persisted)
    /// onto hydrated tail units, either attaching `liveSection` to a trailing
    /// `updates` stub or appending a streaming `reply` unit, while respecting
    /// `SLIM_PAGE_BUDGET_BYTES` (and `max_additional_bytes` for protected anchors).
    fn overlay_live_turn_on_hydrated_units(
        &self,
        agent_id: &AgentId,
        max_seq: i64,
        metas_by_seq: &HashMap<i64, AgentMessageTimelineMeta>,
        selected_units: &[AtomicUnit],
        hydrated_units: &mut Vec<HydratedUnit>,
        max_additional_bytes: usize,
    ) -> bool {
        let Some(live) = self.live_turn(agent_id) else {
            return false;
        };
        let already_persisted = metas_by_seq
            .values()
            .any(|m| m.message_id == live.message_id);
        if already_persisted {
            return false;
        }

        // Check whether the live turn attaches to a trailing `updates` stub.
        let attach_target = selected_units.last().and_then(|last_unit| {
            if let Some(ProjectedTimelineItem::Updates {
                sections,
                pending_input_message_id: None,
                ..
            }) = last_unit.items.first()
            {
                sections.last()
            } else {
                None
            }
        });

        let framing_headroom = ITEM_FRAMING_OVERHEAD_BYTES.saturating_mul(2);
        let row_budget = if attach_target.is_some() {
            let existing_unit_bytes = hydrated_units.last().map_or(0, HydratedUnit::byte_size);
            let unit_room = SLIM_PAGE_BUDGET_BYTES.saturating_sub(existing_unit_bytes);
            unit_room
                .min(max_additional_bytes)
                .saturating_sub(framing_headroom)
        } else {
            max_additional_bytes
                .min(SLIM_PAGE_BUDGET_BYTES)
                .saturating_sub(framing_headroom)
        };

        // If a protected anchor left no room at all for the live overlay, omit it rather
        // than exceeding `SLIM_PAGE_BUDGET_BYTES`.
        if row_budget < 256 && max_additional_bytes < SLIM_PAGE_BUDGET_BYTES {
            return false;
        }

        let row = AgentMessage {
            id: live.message_id.clone(),
            agent_id: agent_id.clone(),
            seq: max_seq + 1,
            role: "assistant".to_string(),
            content: Value::Array(live.blocks),
            metadata: None,
            app_message_id: None,
            author: None,
            created_at: live.last_activity_at.clone(),
        };
        let mut row = apply_slim_projection(project_served_message(row), None);
        fit_slim_row(&mut row, row_budget.max(256));
        let mut row_val = serde_json::to_value(row).expect("in-progress row serialize");
        if let Some(obj) = row_val.as_object_mut() {
            obj.insert("inProgress".to_string(), json!(true));
        }

        let attached_to_updates = if let Some(last_sec) = attach_target {
            if let Some(last_hydrated) = hydrated_units.last_mut() {
                if let Some(updates_obj) = last_hydrated
                    .items
                    .first_mut()
                    .and_then(Value::as_object_mut)
                {
                    updates_obj.insert(
                        "liveSection".to_string(),
                        json!({
                            "id": last_sec.id,
                            "inputMessageId": last_sec.input_message_id,
                            "startSeq": last_sec.start_seq,
                            "endSeq": max_seq + 1,
                            "sender": last_sec.sender,
                            "message": row_val,
                        }),
                    );
                    // Enforce `SLIM_PAGE_BUDGET_BYTES` on the combined updates+liveSection unit.
                    let cur_unit_bytes = last_hydrated.byte_size();
                    if cur_unit_bytes > SLIM_PAGE_BUDGET_BYTES {
                        let overflow = cur_unit_bytes - SLIM_PAGE_BUDGET_BYTES;
                        if let Some(live_msg) = last_hydrated
                            .items
                            .first_mut()
                            .and_then(|u| u.get_mut("liveSection"))
                            .and_then(|ls| ls.get_mut("message"))
                        {
                            let msg_bytes = serialized_size(live_msg);
                            let target = msg_bytes.saturating_sub(overflow);
                            if let Some(blocks) = live_msg
                                .get_mut("contentBlocks")
                                .and_then(Value::as_array_mut)
                            {
                                crate::tool_block::fit_oversized_slim_row(
                                    blocks, msg_bytes, target,
                                );
                            }
                        }
                    }
                    true
                } else {
                    false
                }
            } else {
                false
            }
        } else {
            false
        };

        if !attached_to_updates {
            let input_meta = selected_units.last().and_then(|u| match u.items.last() {
                Some(ProjectedTimelineItem::Request {
                    message_id,
                    start_seq,
                    ..
                }) => Some((message_id.as_str(), *start_seq)),
                _ => None,
            });
            let mut reply_val = serialize_reply_item(
                &format!("reply-{}", live.message_id),
                max_seq + 1,
                max_seq + 1,
                input_meta.map(|(id, _)| id),
                input_meta.map(|(_, s)| s),
                &[row_val],
                true,
                None,
                None,
                None,
                0,
                0,
                None,
                1,
                None,
                None,
            );
            let reply_bytes = serialized_size(&reply_val);
            let cap = max_additional_bytes.min(SLIM_PAGE_BUDGET_BYTES);
            if reply_bytes > cap {
                if max_additional_bytes < SLIM_PAGE_BUDGET_BYTES {
                    return false;
                }
                let overflow = reply_bytes - cap;
                if let Some(last_msg) = reply_val
                    .get_mut("messages")
                    .and_then(Value::as_array_mut)
                    .and_then(|m| m.last_mut())
                {
                    let msg_bytes = serialized_size(last_msg);
                    let target = msg_bytes.saturating_sub(overflow);
                    if let Some(blocks) = last_msg
                        .get_mut("contentBlocks")
                        .and_then(Value::as_array_mut)
                    {
                        crate::tool_block::fit_oversized_slim_row(blocks, msg_bytes, target);
                    }
                }
            }
            hydrated_units.push(HydratedUnit {
                start_seq: max_seq + 1,
                end_seq: max_seq + 1,
                items: vec![reply_val],
            });
        }
        true
    }
}

fn materialize_and_bound_unit(
    unit: &AtomicUnit,
    msg_by_seq: &mut HashMap<i64, AgentMessage>,
    metas_by_seq: &HashMap<i64, AgentMessageTimelineMeta>,
    is_tool_only_map: &HashMap<i64, bool>,
    prefolded_reply_seqs: &HashMap<String, (Vec<i64>, Vec<i64>)>,
    unit_budget_bytes: usize,
) -> HydratedUnit {
    if unit.items.len() == 1 {
        let item = &unit.items[0];
        let val = match item {
            ProjectedTimelineItem::Request {
                id,
                start_seq,
                end_seq,
                from_agent,
                ..
            } => {
                let msg = msg_by_seq.get(start_seq).map_or(Value::Null, |m| {
                    serde_json::to_value(m).expect("request serialize")
                });
                let mut obj = json!({
                    "kind": "request",
                    "id": id,
                    "startSeq": start_seq,
                    "endSeq": end_seq,
                    "message": msg,
                });
                if *from_agent {
                    obj.as_object_mut()
                        .expect("object")
                        .insert("fromAgent".to_string(), json!(true));
                }
                obj
            }
            ProjectedTimelineItem::Notice {
                id,
                start_seq,
                end_seq,
                message_id,
                notice_kind,
                failure_run,
            } => {
                let anchor_seq = failure_run
                    .as_ref()
                    .and_then(|r| r.record_seqs.first().copied())
                    .or_else(|| {
                        metas_by_seq
                            .values()
                            .find(|m| m.message_id == *message_id)
                            .map(|m| m.seq)
                    })
                    .unwrap_or(*start_seq);
                let msg = msg_by_seq.get(&anchor_seq).map_or(Value::Null, |m| {
                    serde_json::to_value(m).expect("notice serialize")
                });
                let mut obj = json!({
                    "kind": "notice",
                    "id": id,
                    "startSeq": start_seq,
                    "endSeq": end_seq,
                    "noticeKind": notice_kind,
                    "message": msg,
                });
                if let Some(run) = failure_run {
                    obj.as_object_mut()
                        .expect("object")
                        .insert("failureRun".to_string(), serialize_failure_run(run));
                }
                obj
            }
            ProjectedTimelineItem::Reply {
                id,
                start_seq,
                end_seq,
                input_message_id,
                input_seq,
                message_seqs,
                tool_count,
                thinking_count,
                duration_ms,
                ..
            } => build_bounded_reply_json(
                id,
                *start_seq,
                *end_seq,
                input_message_id.as_deref(),
                *input_seq,
                message_seqs,
                None,
                None,
                None,
                *tool_count,
                *thinking_count,
                *duration_ms,
                msg_by_seq,
                is_tool_only_map,
                prefolded_reply_seqs,
                unit_budget_bytes.saturating_sub(ITEM_FRAMING_OVERHEAD_BYTES),
                false,
            ),
            ProjectedTimelineItem::Updates {
                id,
                start_seq,
                end_seq,
                total_section_count,
                visible_update_count,
                failure_count,
                pending_input_message_id,
                recent_senders,
                other_sender_count,
                first_timestamp,
                last_timestamp,
                surfaced_section_ids,
                sections,
            } => {
                let single_section = if *visible_update_count == 1 {
                    sections.iter().find(|s| !s.is_bookkeeping)
                } else {
                    None
                };
                serialize_updates_item(
                    id,
                    *start_seq,
                    *end_seq,
                    *total_section_count,
                    *visible_update_count,
                    *failure_count,
                    pending_input_message_id.as_deref(),
                    recent_senders,
                    *other_sender_count,
                    first_timestamp,
                    last_timestamp,
                    surfaced_section_ids,
                    false,
                    single_section,
                    None,
                    unit.chunked,
                )
            }
        };
        return HydratedUnit {
            start_seq: unit.start_seq,
            end_seq: unit.end_seq,
            items: vec![val],
        };
    }

    // Multi-item unit: `Updates` stub + immediately following surfaced `Reply` items.
    let Some(ProjectedTimelineItem::Updates {
        id,
        start_seq,
        end_seq,
        total_section_count,
        visible_update_count,
        failure_count,
        pending_input_message_id,
        recent_senders,
        other_sender_count,
        first_timestamp,
        last_timestamp,
        surfaced_section_ids,
        sections,
    }) = unit.items.first()
    else {
        return HydratedUnit {
            start_seq: unit.start_seq,
            end_seq: unit.end_seq,
            items: Vec::new(),
        };
    };

    let section_by_id: HashMap<&str, &ProjectedUpdateHeader> =
        sections.iter().map(|s| (s.id.as_str(), s)).collect();
    let single_section = if *visible_update_count == 1 {
        sections.iter().find(|s| !s.is_bookkeeping)
    } else {
        None
    };

    let stub_val = serialize_updates_item(
        id,
        *start_seq,
        *end_seq,
        *total_section_count,
        *visible_update_count,
        *failure_count,
        pending_input_message_id.as_deref(),
        recent_senders,
        *other_sender_count,
        first_timestamp,
        last_timestamp,
        surfaced_section_ids,
        false,
        single_section,
        None,
        unit.chunked,
    );
    let stub_bytes = serialized_size(&stub_val);

    // First pass: bound each surfaced reply individually against the remaining budget.
    let per_reply_cap = unit_budget_bytes
        .saturating_sub(stub_bytes)
        .saturating_sub(ITEM_FRAMING_OVERHEAD_BYTES);
    let mut surfaced_vals: Vec<Value> = Vec::with_capacity(unit.items.len() - 1);
    for item in unit.items.iter().skip(1) {
        if let ProjectedTimelineItem::Reply {
            id: rid,
            start_seq: rs,
            end_seq: re,
            input_message_id,
            input_seq,
            message_seqs,
            surfaced_from,
            surfaced_reason,
            tool_count,
            thinking_count,
            duration_ms,
            ..
        } = item
        {
            let trigger = surfaced_from
                .as_deref()
                .and_then(|sf| section_by_id.get(sf).copied());
            surfaced_vals.push(build_bounded_reply_json(
                rid,
                *rs,
                *re,
                input_message_id.as_deref(),
                *input_seq,
                message_seqs,
                surfaced_from.as_deref(),
                *surfaced_reason,
                trigger,
                *tool_count,
                *thinking_count,
                *duration_ms,
                msg_by_seq,
                is_tool_only_map,
                prefolded_reply_seqs,
                per_reply_cap,
                false,
            ));
        }
    }

    let total_unit_bytes = |stub: &Value, replies: &[Value]| -> usize {
        serialized_size(stub)
            + replies
                .iter()
                .map(serialized_size)
                .fold(0usize, usize::saturating_add)
    };

    // Second pass: if `updates` + all surfaced replies exceed `unit_budget_bytes`,
    // defer inline `messages` on the oldest surfaced replies first (`messages: []`,
    // `omittedMessages: { startSeq, endSeq, messageCount }`), keeping the newest
    // surfaced reply's closing message inline.
    if total_unit_bytes(&stub_val, &surfaced_vals) > unit_budget_bytes {
        let last_idx = surfaced_vals.len().saturating_sub(1);
        for idx in 0..last_idx {
            if total_unit_bytes(&stub_val, &surfaced_vals) <= unit_budget_bytes {
                break;
            }
            if let ProjectedTimelineItem::Reply {
                id: rid,
                start_seq: rs,
                end_seq: re,
                input_message_id,
                input_seq,
                message_seqs,
                surfaced_from,
                surfaced_reason,
                tool_count,
                thinking_count,
                duration_ms,
                ..
            } = &unit.items[idx + 1]
            {
                let trigger = surfaced_from
                    .as_deref()
                    .and_then(|sf| section_by_id.get(sf).copied());
                let omitted = OmittedSeqRange {
                    start_seq: *rs,
                    end_seq: *re,
                    message_count: message_seqs.len(),
                };
                surfaced_vals[idx] = serialize_reply_item(
                    rid,
                    *rs,
                    *re,
                    input_message_id.as_deref(),
                    *input_seq,
                    &[],
                    false,
                    surfaced_from.as_deref(),
                    *surfaced_reason,
                    trigger,
                    *tool_count,
                    *thinking_count,
                    *duration_ms,
                    message_seqs.len(),
                    None,
                    Some(&omitted),
                );
            }
        }
    }

    // Third pass (pathological hundreds-of-standouts scope): if even compacted surfaced shells
    // exceed `unit_budget_bytes`, fold oldest surfaced shells back into the `updates` stub,
    // trim `surfacedSectionIds`, and set `surfacedTruncated: true`.
    let mut final_stub = stub_val;
    let mut retained_section_ids = surfaced_section_ids.clone();
    while surfaced_vals.len() > 1
        && total_unit_bytes(&final_stub, &surfaced_vals) > unit_budget_bytes
    {
        surfaced_vals.remove(0);
        if !retained_section_ids.is_empty() {
            retained_section_ids.remove(0);
        }
        final_stub = serialize_updates_item(
            id,
            *start_seq,
            *end_seq,
            *total_section_count,
            *visible_update_count,
            *failure_count,
            pending_input_message_id.as_deref(),
            recent_senders,
            *other_sender_count,
            first_timestamp,
            last_timestamp,
            &retained_section_ids,
            true,
            single_section,
            None,
            unit.chunked,
        );
    }

    // Finally, if the single remaining newest surfaced reply still exceeds remaining room,
    // first re-bound it against the exact remaining room (so multi-message replies drop
    // earlier messages into `omittedMessages` cleanly), then cut the final message's blocks
    // by the exact serialized overflow if wrapper framing still pushes it over budget.
    if total_unit_bytes(&final_stub, &surfaced_vals) > unit_budget_bytes {
        let stub_sz = serialized_size(&final_stub);
        let wrapper_room = unit_budget_bytes.saturating_sub(stub_sz);
        if let (
            Some(last_reply_slot),
            Some(ProjectedTimelineItem::Reply {
                id: rid,
                start_seq: rs,
                end_seq: re,
                input_message_id,
                input_seq,
                message_seqs,
                surfaced_from,
                surfaced_reason,
                tool_count,
                thinking_count,
                duration_ms,
                ..
            }),
        ) = (surfaced_vals.last_mut(), unit.items.last())
        {
            let trigger = surfaced_from
                .as_deref()
                .and_then(|sf| section_by_id.get(sf).copied());
            let empty_shell = serialize_reply_item(
                rid,
                *rs,
                *re,
                input_message_id.as_deref(),
                *input_seq,
                &[],
                false,
                surfaced_from.as_deref(),
                *surfaced_reason,
                trigger,
                *tool_count,
                *thinking_count,
                *duration_ms,
                message_seqs.len(),
                None,
                None,
            );
            let exact_msg_room = wrapper_room
                .saturating_sub(serialized_size(&empty_shell))
                .saturating_sub(128);
            *last_reply_slot = build_bounded_reply_json(
                rid,
                *rs,
                *re,
                input_message_id.as_deref(),
                *input_seq,
                message_seqs,
                surfaced_from.as_deref(),
                *surfaced_reason,
                trigger,
                *tool_count,
                *thinking_count,
                *duration_ms,
                msg_by_seq,
                is_tool_only_map,
                prefolded_reply_seqs,
                exact_msg_room,
                false,
            );
        }
        let cur_total = total_unit_bytes(&final_stub, &surfaced_vals);
        if cur_total > unit_budget_bytes {
            let overflow = cur_total - unit_budget_bytes;
            if let Some(last_reply) = surfaced_vals.last_mut() {
                if let Some(msgs) = last_reply.get_mut("messages").and_then(Value::as_array_mut) {
                    if let Some(last_msg) = msgs.last_mut() {
                        let msg_bytes = serialized_size(last_msg);
                        let target = msg_bytes.saturating_sub(overflow);
                        if let Some(blocks) = last_msg
                            .get_mut("contentBlocks")
                            .and_then(Value::as_array_mut)
                        {
                            crate::tool_block::fit_oversized_slim_row(blocks, msg_bytes, target);
                        }
                    }
                }
            }
        }
    }

    let mut items = Vec::with_capacity(1 + surfaced_vals.len());
    items.push(final_stub);
    items.extend(surfaced_vals);
    HydratedUnit {
        start_seq: unit.start_seq,
        end_seq: unit.end_seq,
        items,
    }
}

#[expect(clippy::too_many_arguments)]
fn build_bounded_reply_json(
    id: &str,
    start_seq: i64,
    end_seq: i64,
    input_message_id: Option<&str>,
    input_seq: Option<i64>,
    message_seqs: &[i64],
    surfaced_from: Option<&str>,
    surfaced_reason: Option<SurfacedReason>,
    surfaced_trigger: Option<&ProjectedUpdateHeader>,
    tool_count: i32,
    thinking_count: i32,
    duration_ms: Option<i64>,
    msg_by_seq: &HashMap<i64, AgentMessage>,
    is_tool_only_map: &HashMap<i64, bool>,
    prefolded_reply_seqs: &HashMap<String, (Vec<i64>, Vec<i64>)>,
    max_bytes: usize,
    allow_empty_retained: bool,
) -> Value {
    let serialized_msgs: HashMap<i64, (Value, usize)> = message_seqs
        .iter()
        .filter_map(|&seq| {
            let m = msg_by_seq.get(&seq)?;
            let v = serde_json::to_value(m).expect("reply message serialize");
            let sz = serialized_size(&v);
            Some((seq, (v, sz)))
        })
        .collect();

    let (candidate_seqs, pre_folded_seqs): (&[i64], &[i64]) =
        if let Some((kept, folded)) = prefolded_reply_seqs.get(id) {
            (kept.as_slice(), folded.as_slice())
        } else {
            (message_seqs, &[])
        };

    let (kept_seqs, stage_activity, stage_prefix_omitted) = bound_reply_messages(
        start_seq,
        end_seq,
        candidate_seqs,
        is_tool_only_map,
        |seq| serialized_msgs.get(&seq).map_or(0, |(_, sz)| *sz),
        max_bytes,
        allow_empty_retained,
    );

    // Recompute `omittedMessages` over the FULL `message_seqs` (including any pre-folded
    // tool-only rows) so `messageCount` and `endSeq` never undercount or leave gaps.
    let omitted_messages = if stage_prefix_omitted.is_some() {
        let (omitted_end_seq, omitted_count) = if let Some(&first_kept_seq) = kept_seqs.first() {
            let count = message_seqs.iter().filter(|&&s| s < first_kept_seq).count();
            let end = message_seqs
                .iter()
                .rev()
                .copied()
                .find(|&s| s < first_kept_seq)
                .unwrap_or(start_seq);
            (end, count)
        } else {
            (end_seq, message_seqs.len())
        };
        Some(OmittedSeqRange {
            start_seq,
            end_seq: omitted_end_seq,
            message_count: omitted_count,
        })
    } else {
        None
    };

    // Rebuild `omittedActivity` from pre-folded + Stage-1 omitted tool-only rows.
    // Subsumption against `om.end_seq` applies ONLY when Stage 2 actually emitted
    // `omittedMessages`; when `omittedMessages` is `None`, all pre-folded tool-only
    // rows must remain represented in `omittedActivity` even if only 1 authored row
    // is retained inline.
    let omitted_activity = if pre_folded_seqs.is_empty() {
        stage_activity
    } else if let Some(ref om) = omitted_messages {
        if kept_seqs.len() <= 1 {
            None
        } else {
            let kept_set: HashSet<i64> = kept_seqs.iter().copied().collect();
            let mut tool_seqs: Vec<i64> = pre_folded_seqs
                .iter()
                .copied()
                .filter(|&s| s > om.end_seq)
                .collect();
            if stage_activity.is_some() {
                for &s in candidate_seqs {
                    if s > om.end_seq
                        && !kept_set.contains(&s)
                        && is_tool_only_map.get(&s).copied().unwrap_or(false)
                    {
                        tool_seqs.push(s);
                    }
                }
            }
            tool_seqs.sort_unstable();
            tool_seqs.dedup();
            (!tool_seqs.is_empty()).then(|| OmittedSeqRange {
                start_seq: tool_seqs[0],
                end_seq: *tool_seqs.last().expect("non-empty"),
                message_count: tool_seqs.len(),
            })
        }
    } else {
        let mut tool_seqs: Vec<i64> = pre_folded_seqs.to_vec();
        if stage_activity.is_some() {
            let kept_set: HashSet<i64> = kept_seqs.iter().copied().collect();
            for &s in candidate_seqs {
                if !kept_set.contains(&s) && is_tool_only_map.get(&s).copied().unwrap_or(false) {
                    tool_seqs.push(s);
                }
            }
        }
        tool_seqs.sort_unstable();
        tool_seqs.dedup();
        (!tool_seqs.is_empty()).then(|| OmittedSeqRange {
            start_seq: tool_seqs[0],
            end_seq: *tool_seqs.last().expect("non-empty"),
            message_count: tool_seqs.len(),
        })
    };

    let mut retained_vals: Vec<Value> = kept_seqs
        .iter()
        .filter_map(|seq| serialized_msgs.get(seq).map(|(v, _)| v.clone()))
        .collect();

    // If a single remaining message alone still exceeds `max_bytes`, cut its blocks to fit.
    if retained_vals.len() == 1 {
        let cur_sz = serialized_size(&retained_vals[0]);
        if cur_sz > max_bytes {
            if let Some(blocks) = retained_vals[0]
                .get_mut("contentBlocks")
                .and_then(Value::as_array_mut)
            {
                crate::tool_block::fit_oversized_slim_row(blocks, cur_sz, max_bytes);
            }
        }
    }

    serialize_reply_item(
        id,
        start_seq,
        end_seq,
        input_message_id,
        input_seq,
        &retained_vals,
        false,
        surfaced_from,
        surfaced_reason,
        surfaced_trigger,
        tool_count,
        thinking_count,
        duration_ms,
        message_seqs.len(),
        omitted_activity.as_ref(),
        omitted_messages.as_ref(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_core::{AgentSession, Workspace, WorkspaceId};
    use intent_store::Store;

    #[test]
    fn bound_reply_messages_folds_authored_prefix_when_individually_under_budget() {
        // Matches contract case `oversized-authored-reply-omits-prefix`:
        // m1 (300 KB), m2 (20 KB tool-only), m3 (300 KB), m4 (260 KB) under 480 KB budget.
        let seqs = [1, 2, 3, 4];
        let tool_only = HashMap::from([(1, false), (2, true), (3, false), (4, false)]);
        let sizes = HashMap::from([(1, 300_000), (2, 20_000), (3, 300_000), (4, 260_000)]);
        let (kept, oa, om) =
            bound_reply_messages(1, 4, &seqs, &tool_only, |s| sizes[&s], 480_000, false);
        assert_eq!(kept, vec![4]);
        assert_eq!(oa, None, "omittedMessages subsumes earlier tool-only row");
        assert_eq!(
            om,
            Some(OmittedSeqRange {
                start_seq: 1,
                end_seq: 3,
                message_count: 3,
            })
        );
    }

    #[test]
    fn bound_reply_messages_folds_tool_only_first_without_omitting_authored() {
        let seqs = [1, 2, 3, 4];
        let tool_only = HashMap::from([(1, false), (2, true), (3, true), (4, false)]);
        let sizes = HashMap::from([(1, 100_000), (2, 200_000), (3, 200_000), (4, 100_000)]);
        let (kept, oa, om) =
            bound_reply_messages(1, 4, &seqs, &tool_only, |s| sizes[&s], 480_000, false);
        assert_eq!(kept, vec![1, 4]);
        assert_eq!(
            oa,
            Some(OmittedSeqRange {
                start_seq: 2,
                end_seq: 3,
                message_count: 2,
            })
        );
        assert_eq!(om, None);
    }

    async fn setup_test_services() -> (Services, WorkspaceId, AgentId, tempfile::TempDir) {
        let dir = crate::test_support::test_tempdir("intentd-condensed-");
        let db_path = dir.path().join("test.db");
        let store = Store::open(&db_path).await.expect("open store");
        let ws_id = WorkspaceId("ws-condensed".to_string());
        store
            .insert_workspace(&Workspace {
                id: ws_id.clone(),
                title: "Condensed".to_string(),
                branch: "main".to_string(),
                created_at: "2026-12-10T10:00:00Z".to_string(),
                updated_at: "2026-12-10T10:00:00Z".to_string(),
                ..Default::default()
            })
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-condensed-1".to_string());
        store
            .insert_agent_session(&AgentSession {
                id: agent_id.clone(),
                workspace_id: ws_id.clone(),
                name: "Coordinator".to_string(),
                provider: Some("codex".to_string()),
                created_at: "2026-12-10T10:00:00Z".to_string(),
                updated_at: "2026-12-10T10:00:00Z".to_string(),
                ..Default::default()
            })
            .await
            .expect("insert agent");
        let services = Services::new_isolated(store);
        (services, ws_id, agent_id, dir)
    }

    #[tokio::test]
    async fn condensed_timeline_collapses_600_wakes_in_one_page_and_paginates_cleanly() {
        let (services, ws_id, agent_id, _dir) = setup_test_services().await;

        // Scope 1: seq 0..1 (request + direct reply)
        services
            .store
            .append_agent_message(
                &agent_id,
                "user",
                &json!([{"type": "text", "text": "Start monitoring CI"}]),
                "2026-12-10T10:00:00Z",
            )
            .await
            .unwrap();
        services
            .store
            .append_agent_message(
                &agent_id,
                "assistant",
                &json!([{"type": "text", "text": "Monitoring started."}]),
                "2026-12-10T10:00:02Z",
            )
            .await
            .unwrap();

        // 300 hook wakes + 300 no-change assistant replies (600 raw rows = 1 updates stub)
        for i in 0..300 {
            services
                .store
                .append_agent_message_with_metadata(
                    &agent_id,
                    "user",
                    &json!([{"type": "text", "text": format!("Tick {i}")}]),
                    Some(&json!({"type": "hook_wake", "hookId": "h1", "hookName": "CI Poll", "reason": "dispatched"})),
                    "2026-12-10T10:01:00Z",
                )
                .await
                .unwrap();
            services
                .store
                .append_agent_message(
                    &agent_id,
                    "assistant",
                    &json!([{"type": "text", "text": "Still running, waiting on CI."}]),
                    "2026-12-10T10:01:02Z",
                )
                .await
                .unwrap();
        }
        // Final substantive wake + closing answer (seq 602..603)
        services
            .store
            .append_agent_message_with_metadata(
                &agent_id,
                "user",
                &json!([{"type": "text", "text": "CI finished"}]),
                Some(&json!({"type": "pr_monitor_wake", "repo": "intent-hq/intent", "prNumber": 11222, "reason": "checks-passed"})),
                "2026-12-10T10:10:00Z",
            )
            .await
            .unwrap();
        services
            .store
            .append_agent_message(
                &agent_id,
                "assistant",
                &json!([{"type": "text", "text": "All CI checks passed on PR #11222 and it is ready to merge."}]),
                "2026-12-10T10:10:03Z",
            )
            .await
            .unwrap();

        // Page 1 with limit=2 returns [reply-direct, updates(301 sections), surfaced-closing] or
        // with limit=1 returns ONLY the indivisible updates+surfaced unit!
        let page1 = services
            .agent_get_condensed_timeline_op(CondensedTimelineRequest {
                agent_id: agent_id.clone(),
                workspace_id: Some(ws_id.clone()),
                limit: Some(1),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            page1["classifierVersion"],
            json!(TIMELINE_CLASSIFIER_VERSION)
        );
        assert_eq!(page1["totalMessages"], json!(604));
        assert_eq!(page1["hasOlder"], json!(true));
        assert!(page1.get("prevToken").is_none());
        let items1 = page1["items"].as_array().unwrap();
        assert_eq!(
            items1.len(),
            2,
            "updates stub + closing surfaced reply stay indivisible"
        );
        assert_eq!(items1[0]["kind"], json!("updates"));
        assert_eq!(items1[0]["startSeq"], json!(2));
        assert_eq!(items1[0]["endSeq"], json!(603));
        assert_eq!(items1[0]["visibleUpdateCount"], json!(301));
        assert_eq!(items1[1]["kind"], json!("reply"));
        assert_eq!(items1[1]["surfacedReason"], json!("closing"));
        assert_eq!(items1[1]["startSeq"], json!(603));

        // Page 2 follows nextToken and returns [request(0), reply(1)] with exact scope fidelity.
        let token1 = page1["nextToken"].as_str().unwrap().to_string();
        let page2 = services
            .agent_get_condensed_timeline_op(CondensedTimelineRequest {
                agent_id: agent_id.clone(),
                workspace_id: Some(ws_id.clone()),
                limit: Some(10),
                next_token: Some(token1),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page2["hasOlder"], json!(false));
        assert_eq!(page2["nextToken"], Value::Null);
        let items2 = page2["items"].as_array().unwrap();
        assert_eq!(items2.len(), 2);
        assert_eq!(items2[0]["kind"], json!("request"));
        assert_eq!(items2[0]["startSeq"], json!(0));
        assert_eq!(items2[1]["kind"], json!("reply"));
        assert_eq!(items2[1]["startSeq"], json!(1));

        // Seek into a middle wake (seq 100) returns seekTarget with sectionId and prevToken.
        let seek = services
            .agent_get_condensed_timeline_op(CondensedTimelineRequest {
                agent_id: agent_id.clone(),
                workspace_id: Some(ws_id.clone()),
                limit: Some(1),
                around_seq: Some(100),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(seek["seekTarget"]["itemKind"], json!("updates"));
        assert_eq!(seek["seekTarget"]["seq"], json!(100));
        assert_eq!(seek["seekTarget"]["sectionStartSeq"], json!(100));
        assert_eq!(seek["seekTarget"]["sectionEndSeq"], json!(101));
        assert!(seek.get("prevToken").is_some());

        // Group expansion: headers mode returns newest 50 of 301 sections without body hydration.
        let headers = services
            .agent_get_condensed_group_op(CondensedGroupRequest {
                agent_id: agent_id.clone(),
                start_seq: 2,
                end_seq: 603,
                detail: CondensedGroupDetail::Headers,
                limit: Some(50),
                next_token: None,
                around_message_id: None,
                include_bookkeeping: false,
                workspace_id: Some(ws_id.clone()),
            })
            .await
            .unwrap();
        assert_eq!(headers["totalSections"], json!(301));
        assert_eq!(headers["sections"].as_array().unwrap().len(), 50);
        assert!(headers["nextToken"].as_str().is_some());
        assert_eq!(
            headers["sections"].as_array().unwrap().last().unwrap()["replySurfaced"],
            json!(true)
        );

        // Group expansion: messages mode stays strictly within [100, 101].
        let msgs = services
            .agent_get_condensed_group_op(CondensedGroupRequest {
                agent_id: agent_id.clone(),
                start_seq: 100,
                end_seq: 101,
                detail: CondensedGroupDetail::Messages,
                limit: Some(50),
                next_token: None,
                around_message_id: None,
                include_bookkeeping: false,
                workspace_id: Some(ws_id),
            })
            .await
            .unwrap();
        let m_arr = msgs["messages"].as_array().unwrap();
        assert_eq!(m_arr.len(), 2);
        assert_eq!(m_arr[0]["seq"], json!(100));
        assert_eq!(m_arr[1]["seq"], json!(101));
        assert_eq!(msgs["truncated"], json!(false));
        assert_eq!(msgs["nextToken"], Value::Null);
    }

    #[tokio::test]
    async fn condensed_timeline_seek_into_folded_failure_echo_and_cursor_validation() {
        let (services, ws_id, agent_id, _dir) = setup_test_services().await;
        services
            .store
            .append_agent_message(
                &agent_id,
                "user",
                &json!([{"type": "text", "text": "Run deploy"}]),
                "2026-12-10T10:00:00Z",
            )
            .await
            .unwrap();
        let echo = services
            .store
            .append_agent_message(
                &agent_id,
                "assistant",
                &json!([{"type": "text", "text": "Rate limit exceeded"}]),
                "2026-12-10T10:00:02Z",
            )
            .await
            .unwrap();
        let failure = services
            .store
            .append_agent_message(
                &agent_id,
                "system",
                &json!([{"type": "text", "text": "Provider error: Rate limit exceeded", "meta": {"kind": "turn-failure"}}]),
                "2026-12-10T10:00:03Z",
            )
            .await
            .unwrap();

        let seek = services
            .agent_get_condensed_timeline_op(CondensedTimelineRequest {
                agent_id: agent_id.clone(),
                workspace_id: Some(ws_id.clone()),
                limit: Some(10),
                around_message_id: Some(echo.id.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(seek["seekTarget"]["itemKind"], json!("notice"));
        assert_eq!(
            seek["seekTarget"]["foldedEchoOfMessageId"],
            json!(failure.id)
        );

        // Malformed cursor returns InvalidParams.
        let err = services
            .agent_get_condensed_timeline_op(CondensedTimelineRequest {
                agent_id: agent_id.clone(),
                workspace_id: Some(ws_id.clone()),
                next_token: Some("not-base64!!!".to_string()),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidParams(_)));

        // Group messages rejects aroundMessageId.
        let err2 = services
            .agent_get_condensed_group_op(CondensedGroupRequest {
                agent_id: agent_id.clone(),
                start_seq: 0,
                end_seq: 2,
                detail: CondensedGroupDetail::Messages,
                limit: Some(10),
                next_token: None,
                around_message_id: Some(echo.id),
                include_bookkeeping: false,
                workspace_id: Some(ws_id),
            })
            .await
            .unwrap_err();
        assert!(matches!(err2, Error::InvalidParams(_)));

        // Tail delta settlement covers the tail request scope [0..2] with exact older boundary.
        let tail = services
            .agent_get_condensed_tail_delta_op(agent_id.clone(), None, 20)
            .await
            .unwrap();
        assert_eq!(tail["frameKind"], json!("timeline_delta"));
        assert_eq!(tail["timelineDelta"]["replaceFromSeq"], json!(0));
        assert_eq!(tail["timelineDelta"]["hasOlder"], json!(false));
        assert_eq!(tail["timelineDelta"]["nextToken"], Value::Null);
        assert_eq!(tail["timelineDelta"]["totalMessages"], json!(3));

        // Add a second request scope starting at seq 3: tail delta starts at 3 with hasOlder=true.
        services
            .store
            .append_agent_message(
                &agent_id,
                "user",
                &json!([{"type": "text", "text": "Second request"}]),
                "2026-12-10T10:05:00Z",
            )
            .await
            .unwrap();
        let tail2 = services
            .agent_get_condensed_tail_delta_op(agent_id.clone(), Some(3), 20)
            .await
            .unwrap();
        assert_eq!(tail2["frameKind"], json!("timeline_delta"));
        assert_eq!(tail2["timelineDelta"]["replaceFromSeq"], json!(3));
        assert_eq!(tail2["timelineDelta"]["hasOlder"], json!(true));
        assert!(tail2["timelineDelta"]["nextToken"].as_str().is_some());

        // Out-of-scope sinceSeq (0 < scope_start 3) falls back to full bounded reset snapshot.
        let stale_resume = services
            .agent_get_condensed_tail_delta_op(agent_id, Some(0), 20)
            .await
            .unwrap();
        assert_eq!(stale_resume["frameKind"], json!("snapshot"));
        assert_eq!(stale_resume["snapshot"]["resumed"], json!(false));
        assert_eq!(stale_resume["snapshot"]["timeline"], json!("condensed"));
    }

    #[test]
    fn canonical_v1_contract_fixtures_pass() {
        use intent_core::condensed_timeline::{
            classify_message_for_timeline, is_failure_echo_of, TimelineEntryKind,
        };

        const CASES_JSON: &str = include_str!("../tests/fixtures/condensed-timeline/v1/cases.json");
        let doc: Value = serde_json::from_str(CASES_JSON).expect("parse v1 cases.json");
        let cases = doc["cases"].as_array().expect("cases array");
        assert_eq!(cases.len(), 16, "all 16 v1 contract cases loaded");

        for case in cases {
            let case_id = case["id"].as_str().expect("case id");
            let session = &case["input"]["session"];
            let agent_id = AgentId(session["agentId"].as_str().expect("agentId").to_string());
            let parent_agent_id = session["parentAgentId"].as_str().map(ToString::to_string);
            let provider = session["provider"].as_str().expect("provider").to_string();
            let promoted_message_ids: HashSet<String> = session["promotedMessageIds"]
                .as_array()
                .expect("promotedMessageIds")
                .iter()
                .map(|v| v.as_str().expect("promoted id").to_string())
                .collect();
            let streaming = session
                .get("streaming")
                .and_then(Value::as_bool)
                .unwrap_or(false);

            let raw_msgs = case["input"]["messages"].as_array().expect("messages");
            let mut metas: Vec<AgentMessageTimelineMeta> = Vec::with_capacity(raw_msgs.len());
            for (idx, m) in raw_msgs.iter().enumerate() {
                let id = m["id"].as_str().expect("msg id");
                let seq = m["seq"].as_i64().expect("seq");
                let role = m["role"].as_str().expect("role");
                let ts = m["timestamp"].as_str().expect("timestamp");
                let content = &m["contentBlocks"];
                let metadata = m.get("metadata");
                let meta = classify_message_for_timeline(
                    &agent_id,
                    seq,
                    id,
                    role,
                    content,
                    metadata,
                    ts,
                    parent_agent_id.as_deref(),
                );
                if meta.entry_kind == TimelineEntryKind::NoticeTurnFailure && idx > 0 {
                    let prev = &raw_msgs[idx - 1];
                    if prev["seq"].as_i64() == Some(seq - 1)
                        && is_failure_echo_of(
                            prev["role"].as_str().unwrap_or(""),
                            &prev["contentBlocks"],
                            content,
                        )
                    {
                        metas[idx - 1].flags |= timeline_flags::IS_FAILURE_ECHO;
                    }
                }
                metas.push(meta);
            }

            let ctx = TimelineSessionContext {
                parent_agent_id,
                provider,
                promoted_message_ids,
                streaming,
                has_newer_rows_in_trailing_scope: false,
            };
            let reasoning_as_text = ctx.reasoning_as_text();
            let projected = project_condensed_timeline(&metas, &ctx);

            let Some(budget) = case["input"].get("budget") else {
                // Pure classification/projection case: assert exact item parity.
                let actual: Vec<Value> = projected.iter().map(projected_to_fixture_json).collect();
                assert_eq!(
                    Value::Array(actual),
                    case["expect"]["items"],
                    "fixture case `{case_id}` mismatch"
                );
                continue;
            };

            let max_bytes =
                usize::try_from(budget["maxBytes"].as_u64().expect("maxBytes")).expect("usize");
            let mode = budget["mode"].as_str().expect("budget mode");
            let sim_bytes = budget["simulatedMessageBytes"]
                .as_object()
                .expect("simulatedMessageBytes");
            let mut size_by_seq: HashMap<i64, usize> = HashMap::new();
            let mut tool_only_by_seq: HashMap<i64, bool> = HashMap::new();
            let mut id_by_seq: HashMap<i64, String> = HashMap::new();
            for m in &metas {
                let sz = sim_bytes
                    .get(&m.message_id)
                    .and_then(Value::as_u64)
                    .map_or(256, |n| usize::try_from(n).expect("usize"));
                size_by_seq.insert(m.seq, sz);
                tool_only_by_seq.insert(m.seq, is_meta_tool_only(m, reasoning_as_text));
                id_by_seq.insert(m.seq, m.message_id.clone());
            }

            if mode == "page" {
                // Apply two-stage reply bounding with simulated sizes.
                let mut actual = Vec::new();
                for item in &projected {
                    if let ProjectedTimelineItem::Reply {
                        id,
                        start_seq,
                        end_seq,
                        input_message_id,
                        message_seqs,
                        surfaced_from,
                        surfaced_reason,
                        ..
                    } = item
                    {
                        let (kept, oa, om) = bound_reply_messages(
                            *start_seq,
                            *end_seq,
                            message_seqs,
                            &tool_only_by_seq,
                            |s| size_by_seq.get(&s).copied().unwrap_or(0),
                            max_bytes,
                            false,
                        );
                        let mut val = json!({
                            "kind": "reply",
                            "id": id,
                            "startSeq": start_seq,
                            "endSeq": end_seq,
                            "inputMessageId": input_message_id,
                            "messageIds": kept.iter().map(|s| id_by_seq[s].clone()).collect::<Vec<_>>(),
                        });
                        let obj = val.as_object_mut().unwrap();
                        if let Some(sf) = surfaced_from {
                            obj.insert("surfacedFrom".to_string(), json!(sf));
                        }
                        if let Some(sr) = surfaced_reason {
                            obj.insert("surfacedReason".to_string(), json!(sr));
                        }
                        if let Some(oa) = oa {
                            obj.insert("omittedActivity".to_string(), json!(oa));
                        }
                        if let Some(om) = om {
                            obj.insert("omittedMessages".to_string(), json!(om));
                        }
                        actual.push(val);
                    } else {
                        actual.push(projected_to_fixture_json(item));
                    }
                }
                assert_eq!(
                    Value::Array(actual),
                    case["expect"]["items"],
                    "budget page fixture `{case_id}` mismatch"
                );
            } else {
                // timeline_delta mode: test per-unit bounding + oversized reset vs cursor reconciliation.
                let replace_from = budget["replaceFromSeq"].as_i64().expect("replaceFromSeq");
                let units = group_into_atomic_units(projected, false);
                let suffix_units: Vec<&AtomicUnit> = units
                    .iter()
                    .filter(|u| u.start_seq >= replace_from)
                    .collect();

                // Simulate per-unit bounding (deferring older surfaced replies when a multi-surfaced
                // updates unit exceeds max_bytes).
                let mut bounded_units: Vec<(i64, usize, Vec<Value>)> = Vec::new();
                for unit in &suffix_units {
                    if unit.items.len() > 1 {
                        let stub_json = projected_to_fixture_json(&unit.items[0]);
                        let mut reply_jsons: Vec<(usize, Value)> = Vec::new();
                        for item in unit.items.iter().skip(1) {
                            let bytes: usize = match item {
                                ProjectedTimelineItem::Reply { message_seqs, .. } => message_seqs
                                    .iter()
                                    .map(|s| size_by_seq.get(s).copied().unwrap_or(0))
                                    .sum(),
                                _ => 0,
                            };
                            reply_jsons.push((bytes, projected_to_fixture_json(item)));
                        }
                        let mut total_bytes: usize =
                            reply_jsons.iter().map(|(b, _)| *b).sum::<usize>() + 512;
                        let last_idx = reply_jsons.len().saturating_sub(1);
                        for (idx, (bytes, val)) in reply_jsons.iter_mut().enumerate().take(last_idx)
                        {
                            if total_bytes <= max_bytes {
                                break;
                            }
                            if let ProjectedTimelineItem::Reply {
                                start_seq,
                                end_seq,
                                message_seqs,
                                ..
                            } = &unit.items[idx + 1]
                            {
                                total_bytes = total_bytes.saturating_sub(*bytes);
                                *bytes = 256;
                                let obj = val.as_object_mut().unwrap();
                                obj.insert("messageIds".to_string(), json!([]));
                                obj.insert(
                                    "omittedMessages".to_string(),
                                    json!({
                                        "startSeq": start_seq,
                                        "endSeq": end_seq,
                                        "messageCount": message_seqs.len(),
                                    }),
                                );
                            }
                        }
                        let mut u_items = vec![stub_json];
                        u_items.extend(reply_jsons.into_iter().map(|(_, v)| v));
                        bounded_units.push((unit.start_seq, total_bytes, u_items));
                    } else {
                        let bytes: usize = match &unit.items[0] {
                            ProjectedTimelineItem::Request { start_seq, .. } => {
                                size_by_seq.get(start_seq).copied().unwrap_or(0)
                            }
                            ProjectedTimelineItem::Reply { message_seqs, .. } => message_seqs
                                .iter()
                                .map(|s| size_by_seq.get(s).copied().unwrap_or(0))
                                .sum(),
                            _ => 512,
                        };
                        bounded_units.push((
                            unit.start_seq,
                            bytes,
                            vec![projected_to_fixture_json(&unit.items[0])],
                        ));
                    }
                }

                let unit_sizes: Vec<usize> = bounded_units.iter().map(|(_, b, _)| *b).collect();
                let (lo, hi) = budget_page(&unit_sizes, BudgetAnchor::Newest, max_bytes);
                let overflowed = lo > 0 || hi < bounded_units.len();
                let kept_units = &bounded_units[lo..hi];
                let first_kept_seq = kept_units[0].0;
                let has_older = units.iter().any(|u| u.end_seq < first_kept_seq);
                let actual_items: Vec<Value> = kept_units
                    .iter()
                    .flat_map(|(_, _, items)| items.iter().cloned())
                    .collect();

                assert_eq!(
                    Value::Array(actual_items),
                    case["expect"]["items"],
                    "timeline_delta fixture `{case_id}` items mismatch"
                );
                let delivery = &case["expect"]["delivery"];
                if overflowed {
                    assert_eq!(delivery["frameKind"], json!("snapshot"), "{case_id}");
                    assert_eq!(delivery["resumed"], json!(false), "{case_id}");
                    assert_eq!(delivery["hasOlder"], json!(has_older), "{case_id}");
                } else {
                    assert_eq!(delivery["frameKind"], json!("timeline_delta"), "{case_id}");
                    assert_eq!(delivery["replaceFromSeq"], json!(replace_from), "{case_id}");
                    assert_eq!(delivery["hasOlder"], json!(has_older), "{case_id}");
                    if let Some(older_expected) = case["expect"].get("olderPageItems") {
                        let boundary = delivery["nextCursorBeforeSeq"].as_i64().unwrap();
                        assert_eq!(boundary, replace_from, "{case_id}");
                        let older_actual: Vec<Value> = units
                            .iter()
                            .filter(|u| u.end_seq < boundary)
                            .flat_map(|u| u.items.iter().map(projected_to_fixture_json))
                            .collect();
                        assert_eq!(
                            Value::Array(older_actual),
                            *older_expected,
                            "olderPageItems mismatch for `{case_id}`"
                        );
                    }
                }
            }
        }
    }

    fn projected_to_fixture_json(item: &ProjectedTimelineItem) -> Value {
        match item {
            ProjectedTimelineItem::Request {
                id,
                start_seq,
                end_seq,
                message_id,
                from_agent,
            } => json!({
                "kind": "request",
                "id": id,
                "startSeq": start_seq,
                "endSeq": end_seq,
                "messageId": message_id,
                "fromAgent": from_agent,
            }),
            ProjectedTimelineItem::Reply {
                id,
                start_seq,
                end_seq,
                input_message_id,
                message_ids,
                surfaced_from,
                surfaced_reason,
                ..
            } => {
                let mut v = json!({
                    "kind": "reply",
                    "id": id,
                    "startSeq": start_seq,
                    "endSeq": end_seq,
                    "inputMessageId": input_message_id,
                    "messageIds": message_ids,
                });
                if let Some(sf) = surfaced_from {
                    v.as_object_mut()
                        .unwrap()
                        .insert("surfacedFrom".to_string(), json!(sf));
                }
                if let Some(sr) = surfaced_reason {
                    v.as_object_mut()
                        .unwrap()
                        .insert("surfacedReason".to_string(), json!(sr));
                }
                v
            }
            ProjectedTimelineItem::Updates {
                id,
                start_seq,
                end_seq,
                total_section_count,
                visible_update_count,
                failure_count,
                pending_input_message_id,
                recent_senders,
                surfaced_section_ids,
                ..
            } => {
                let mut v = json!({
                    "kind": "updates",
                    "id": id,
                    "startSeq": start_seq,
                    "endSeq": end_seq,
                    "totalSectionCount": total_section_count,
                    "visibleUpdateCount": visible_update_count,
                    "failureCount": failure_count,
                    "recentSenders": recent_senders,
                    "surfacedSectionIds": surfaced_section_ids,
                });
                if let Some(pid) = pending_input_message_id {
                    v.as_object_mut()
                        .unwrap()
                        .insert("pendingInputMessageId".to_string(), json!(pid));
                }
                v
            }
            ProjectedTimelineItem::Notice {
                id,
                start_seq,
                end_seq,
                message_id,
                notice_kind,
                failure_run,
            } => {
                let mut v = json!({
                    "kind": "notice",
                    "id": id,
                    "startSeq": start_seq,
                    "endSeq": end_seq,
                    "messageId": message_id,
                    "noticeKind": notice_kind,
                });
                if let Some(run) = failure_run {
                    v.as_object_mut().unwrap().insert(
                        "failureRun".to_string(),
                        json!({
                            "recordedFailureCount": run.recorded_failure_count,
                            "foldedEchoCount": run.folded_echo_count,
                            "latestReason": run.latest_reason,
                            "recordMessageIds": run.record_message_ids,
                            "echoMessageIds": run.echo_message_ids,
                        }),
                    );
                }
                v
            }
        }
    }

    #[test]
    fn build_bounded_reply_json_preserves_prefolded_activity_with_and_without_omitted_messages() {
        let agent = AgentId::from("a1");
        let make_msg = |seq: i64, text: &str| AgentMessage {
            id: format!("m-{seq}"),
            agent_id: agent.clone(),
            seq,
            role: "assistant".to_string(),
            content: json!([{ "type": "text", "text": text }]),
            metadata: None,
            app_message_id: None,
            author: None,
            created_at: "2026-12-12T00:00:00Z".to_string(),
        };

        // Case A: 70 prefolded tool-only rows (1..=70) + 1 authored final answer (71) fitting under budget.
        let all_seqs_a: Vec<i64> = (1..=71).collect();
        let mut msg_by_seq_a = HashMap::new();
        msg_by_seq_a.insert(71, make_msg(71, "Final answer"));
        let mut is_tool_a = HashMap::new();
        for s in 1..=70 {
            is_tool_a.insert(s, true);
        }
        is_tool_a.insert(71, false);
        let mut prefolded_a = HashMap::new();
        prefolded_a.insert("reply-a".to_string(), (vec![71], (1..=70).collect()));

        let res_a = build_bounded_reply_json(
            "reply-a",
            1,
            71,
            None,
            None,
            &all_seqs_a,
            None,
            None,
            None,
            70,
            0,
            None,
            &msg_by_seq_a,
            &is_tool_a,
            &prefolded_a,
            10_000,
            false,
        );
        assert!(res_a.get("omittedMessages").is_none());
        assert_eq!(res_a["omittedActivity"]["startSeq"], 1);
        assert_eq!(res_a["omittedActivity"]["endSeq"], 70);
        assert_eq!(res_a["omittedActivity"]["messageCount"], 70);
        assert_eq!(res_a["messages"].as_array().unwrap().len(), 1);

        // Case B: Authored rows at 1, 31, 60, 65 with prefolded tool-only rows elsewhere;
        // budget keeps only 60 and 65 -> omittedMessages covers 1..=59 (59 rows) and
        // omittedActivity retains post-prefix tool rows 61..=64 (4 rows).
        let all_seqs_b: Vec<i64> = (1..=65).collect();
        let big = "x".repeat(4_000);
        let small = "y".repeat(500);
        let mut msg_by_seq_b = HashMap::new();
        msg_by_seq_b.insert(1, make_msg(1, &big));
        msg_by_seq_b.insert(31, make_msg(31, &big));
        msg_by_seq_b.insert(60, make_msg(60, &small));
        msg_by_seq_b.insert(65, make_msg(65, &small));
        let authored = [1_i64, 31, 60, 65];
        let mut is_tool_b = HashMap::new();
        let mut folded_b = Vec::new();
        for s in 1..=65 {
            let is_t = !authored.contains(&s);
            is_tool_b.insert(s, is_t);
            if is_t {
                folded_b.push(s);
            }
        }
        let mut prefolded_b = HashMap::new();
        prefolded_b.insert("reply-b".to_string(), (authored.to_vec(), folded_b));

        let res_b = build_bounded_reply_json(
            "reply-b",
            1,
            65,
            None,
            None,
            &all_seqs_b,
            None,
            None,
            None,
            61,
            0,
            None,
            &msg_by_seq_b,
            &is_tool_b,
            &prefolded_b,
            2_500,
            false,
        );
        assert_eq!(res_b["omittedMessages"]["startSeq"], 1);
        assert_eq!(res_b["omittedMessages"]["endSeq"], 59);
        assert_eq!(res_b["omittedMessages"]["messageCount"], 59);
        assert_eq!(res_b["omittedActivity"]["startSeq"], 61);
        assert_eq!(res_b["omittedActivity"]["endSeq"], 64);
        assert_eq!(res_b["omittedActivity"]["messageCount"], 4);
        assert_eq!(res_b["messages"].as_array().unwrap().len(), 2);

        // Case C: 68 leading tool-only rows (1..=68) + 2 retained authored rows (69, 71)
        // with tool-only row 70 between them, fitting under budget (no stage-2 omission):
        // omittedMessages is None and omittedActivity preserves all 69 folded tool rows (1..=70).
        let all_seqs_c: Vec<i64> = (1..=71).collect();
        let mut msg_by_seq_c = HashMap::new();
        msg_by_seq_c.insert(69, make_msg(69, "First authored"));
        msg_by_seq_c.insert(71, make_msg(71, "Second authored"));
        let authored_c = [69_i64, 71];
        let mut is_tool_c = HashMap::new();
        let mut folded_c = Vec::new();
        for s in 1..=71 {
            let is_t = !authored_c.contains(&s);
            is_tool_c.insert(s, is_t);
            if is_t {
                folded_c.push(s);
            }
        }
        let mut prefolded_c = HashMap::new();
        prefolded_c.insert("reply-c".to_string(), (authored_c.to_vec(), folded_c));

        let res_c = build_bounded_reply_json(
            "reply-c",
            1,
            71,
            None,
            None,
            &all_seqs_c,
            None,
            None,
            None,
            69,
            0,
            None,
            &msg_by_seq_c,
            &is_tool_c,
            &prefolded_c,
            10_000,
            false,
        );
        assert!(res_c.get("omittedMessages").is_none());
        assert_eq!(res_c["omittedActivity"]["startSeq"], 1);
        assert_eq!(res_c["omittedActivity"]["endSeq"], 70);
        assert_eq!(res_c["omittedActivity"]["messageCount"], 69);
        assert_eq!(res_c["messages"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn condensed_timeline_shows_initial_agent_message_as_request_for_top_level_agent() {
        let (services, ws_id, agent_id, _dir) = setup_test_services().await;

        let m0 = services
            .store
            .append_agent_message_with_metadata(
                &agent_id,
                "user",
                &json!([{"type": "text", "text": "Implement Engine v1.1"}]),
                Some(&json!({
                    "type": "agent_message",
                    "fromAgentId": "agent-spec-pm",
                    "fromAgentName": "Spec PM",
                })),
                "2026-12-10T10:00:00Z",
            )
            .await
            .unwrap();
        services
            .store
            .append_agent_message(
                &agent_id,
                "assistant",
                &json!([{"type": "text", "text": "Starting Engine v1.1 implementation."}]),
                "2026-12-10T10:00:02Z",
            )
            .await
            .unwrap();
        services
            .store
            .append_agent_message_with_metadata(
                &agent_id,
                "user",
                &json!([{"type": "text", "text": "Later peer ping"}]),
                Some(&json!({
                    "type": "agent_message",
                    "fromAgentId": "agent-spec-pm",
                    "fromAgentName": "Spec PM",
                })),
                "2026-12-10T10:01:00Z",
            )
            .await
            .unwrap();

        let page = services
            .agent_get_condensed_timeline_op(CondensedTimelineRequest {
                agent_id: agent_id.clone(),
                workspace_id: Some(ws_id),
                limit: Some(10),
                ..Default::default()
            })
            .await
            .unwrap();

        let items = page["items"].as_array().unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0]["kind"], json!("request"));
        assert_eq!(items[0]["fromAgent"], json!(true));
        assert_eq!(items[0]["message"]["id"], json!(m0.id));
        assert_eq!(items[1]["kind"], json!("reply"));
        assert_eq!(items[1]["inputMessageId"], json!(m0.id));
        assert_eq!(items[2]["kind"], json!("updates"));
        assert_eq!(items[2]["visibleUpdateCount"], json!(1));
    }
}
