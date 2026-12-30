//! Agent repository: session CRUD + append-only message log (§9.1 / §9.2).
//!
//! The `agent_session` row holds the mutable session state; `agent_message` is
//! insert-only (no update/delete path) with a monotonic per-agent `seq`. Two
//! invariants are enforced here rather than by the schema (§9.5): `acp_session_id`
//! is **write-once** (set by the provider's `session:created`, never overwritten)
//! and `provider` is **immutable** once set on first real use. `stats` (§19.2) is
//! a derived snapshot and is never persisted — sessions load with `stats: None`.

use intent_core::{
    AgentDelegatedCounts, AgentId, AgentListRowScope, AgentMessage, AgentParentDelegatedCounts,
    AgentScopeCounts, AgentSession, AgentStatus, Error, NoteId, Result, TokenUsageTotals,
    UsageCost, WorkspaceId, PENDING_QUESTIONS_MESSAGE_ID_KEY,
};
use sqlx::sqlite::SqliteRow;
use sqlx::Row;
use uuid::Uuid;

use crate::event_repo::{SqliteEventTx, TxEvents};
use crate::keyed_job_repo::{KeyedKind, KeyedKindSql};
use crate::{enum_from_db, enum_to_db, AgentSessionSummary, FullAgentSessionRow, Store};

/// The job kind for interrupted-agent startup resumes (`agent.resume`, key:
/// agent id).
pub const AGENT_RESUME_JOB_KIND: &str = "agent.resume";

/// Reconcile for `agent.resume`: startup seeding creates rows when
/// resume-on-start is enabled (`insert_missing` is empty); orphan rows whose
/// `interrupted_agent` row is gone or no longer pending are deleted.
pub const AGENT_RESUME_KEYED_KIND: KeyedKind = KeyedKind {
    kind: AGENT_RESUME_JOB_KIND,
    sqlite: KeyedKindSql {
        insert_missing: "",
        delete_orphans: "DELETE FROM job WHERE kind = 'agent.resume' \
            AND NOT EXISTS (SELECT 1 FROM interrupted_agent WHERE agent_id = job.job_key AND resolution = 'pending')",
    },
    postgres: KeyedKindSql {
        insert_missing: "",
        delete_orphans: "DELETE FROM job WHERE tenant_id = $1 AND kind = 'agent.resume' \
            AND NOT EXISTS (SELECT 1 FROM interrupted_agent WHERE tenant_id = $1 AND agent_id = job.job_key AND resolution = 'pending')",
    },
};

/// Where an attention request raised at a given time stands
/// ([`Store::surface_attention_request`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttentionRequestState {
    /// No request is pending: it was cleared.
    Cleared,
    /// A newer request replaced it.
    Superseded,
    /// It is the pending request.
    Current,
}

impl AttentionRequestState {
    pub(crate) fn of(kind: Option<&str>, stored: Option<&str>, raised_at: &str) -> Self {
        match kind {
            None => Self::Cleared,
            Some(_) if stored == Some(raised_at) => Self::Current,
            Some(_) => Self::Superseded,
        }
    }
}

/// One read-modify-write of an agent session's metadata
/// ([`Store::edit_agent_session_metadata`]): the top-level keys to set with
/// their JSON values, in write order, and the events announcing it.
#[derive(Debug, Clone, Default)]
pub struct MetadataEdit {
    pub writes: Vec<(String, serde_json::Value)>,
    pub events: Vec<crate::NewEvent>,
}

mod review_context_enrollment;
pub use review_context_enrollment::{
    ReviewContextEnrollment, ReviewContextEnrollmentIntent, ReviewContextOwnerKey,
};

pub(crate) mod prepared_monitor_message;
pub use prepared_monitor_message::PreparedMonitorMessage;
pub(crate) mod monitor_message_provenance;
pub use monitor_message_provenance::MonitorMessageProvenance;

/// Narrow projection of an in-flight `agent_session` row for daemon-startup
/// stale-session healing (`heal_stale_agent_sessions`). Avoids joining
/// `agent_session_prompt` and hydrating 41 unused columns on startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaleInFlightAgentSession {
    pub id: AgentId,
    pub workspace_id: WorkspaceId,
    pub status: AgentStatus,
}

/// Last confirmed turn selection and the provider default to restore after a
/// resume. A missing record is an unobserved baseline; `effort: None` is Auto.
/// Kept outside [`AgentSession`] projections so picker updates cannot overwrite it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AgentTurnEffort {
    /// Canonical adapter spelling; None represents Auto, not explicit "none".
    pub effort: Option<String>,
    /// Known default or adapter default sentinel; empty when unknown.
    pub default_value: String,
    /// Provider and spawn model that supplied the default.
    pub provider: String,
    pub model: Option<String>,
}

pub(crate) const SESSION_COLUMNS: &str = "id, workspace_id, backend_session_id, acp_session_id, name, \
    name_explicitly_set, model, provider, status, is_active, system_prompt, created_at, updated_at, \
    parent_agent_id, specialist, task_note_id, skip_auto_commit, completion_report, \
    completion_report_timestamp, attention_request_kind, attention_request_reason, \
    attention_request_timestamp, delegation_depth, initial_message, context_references, image_blocks, \
    file_blocks, is_background, metadata, stop_reason, \
    stop_reason_timestamp, stop_reason_error_code, stop_reason_provider_id, \
    reasoning_effort, effort_levels, task_graph_enabled, harness_version, \
    harness_features, retired_at, notifications_muted, pinned, permission_policy, auto_approve_proposed_workspaces, goal, goal_set_by";

/// The `FROM` clause for a full [`SESSION_COLUMNS`] read in `SQLite`. The
/// stored prompt (~70 KB per agent on a busy host) lives in
/// `agent_session_prompt` (0205), not the `agent_session` row: `SQLite` keeps
/// a row's columns in one record, so a prompt mid-row put every later column
/// behind ~17 overflow pages and every summary read walked them. The side
/// table has no column named like an `agent_session` column except
/// `system_prompt`, so unqualified `WHERE` / `ORDER BY` names stay
/// unambiguous.
pub(crate) const SESSION_FROM: &str =
    "agent_session LEFT JOIN agent_session_prompt ON agent_session_prompt.agent_id = agent_session.id";

/// The `agent_session` columns a `SQLite` insert writes:
/// [`SESSION_COLUMNS`] without `system_prompt`, which goes to
/// `agent_session_prompt` ([`write_session_prompt`]). Bound by
/// [`bind_session_insert`].
fn session_insert_columns() -> String {
    let columns = SESSION_COLUMNS.replacen(" system_prompt,", "", 1);
    debug_assert_ne!(columns, SESSION_COLUMNS);
    columns
}

/// The `INSERT INTO agent_session` statement for [`bind_session_insert`].
fn session_insert_sql() -> String {
    let columns = session_insert_columns();
    let placeholders = vec!["?"; columns.split(',').count()].join(",");
    format!("INSERT INTO agent_session ({columns}) VALUES ({placeholders})")
}

/// Store a full-row write's `system_prompt` in `agent_session_prompt`, with
/// the semantics the column had in `agent_session`: an unchanged prompt is
/// left alone (keeping its `prompt_breakdown`, and skipping a ~70 KB
/// rewrite on every status write), a changed one clears the breakdown, and
/// `None` drops the stored prompt and its breakdown. Run it in the same
/// transaction as the `agent_session` write, after the row exists.
async fn write_session_prompt(
    conn: &mut sqlx::SqliteConnection,
    agent_id: &str,
    system_prompt: Option<&str>,
) -> Result<()> {
    let query = match system_prompt {
        Some(prompt) => sqlx::query(
            "INSERT INTO agent_session_prompt (agent_id, system_prompt) VALUES (?, ?) \
             ON CONFLICT(agent_id) DO UPDATE SET system_prompt = excluded.system_prompt, \
             prompt_breakdown = NULL \
             WHERE system_prompt IS NOT excluded.system_prompt",
        )
        .bind(agent_id)
        .bind(prompt),
        None => sqlx::query(
            "DELETE FROM agent_session_prompt WHERE agent_id = ? AND system_prompt IS NOT NULL",
        )
        .bind(agent_id),
    };
    query
        .execute(conn)
        .await
        .map_err(|e| Error::Internal(format!("write agent session prompt failed: {e}")))?;
    Ok(())
}

/// Session metadata needed by the `AgentLite` summary projection.
/// `system_prompt`, `image_blocks`, and `initial_message` are intentionally
/// omitted: `AgentLite::from_session` strips them from the wire, and loading
/// them made `agent.list` scale with the stored prompt/base64-image/spawn
/// -message bytes.
pub(crate) const SESSION_SUMMARY_COLUMNS: &str = "id, workspace_id, backend_session_id, acp_session_id, name, \
    name_explicitly_set, model, provider, status, is_active, created_at, updated_at, parent_agent_id, \
    specialist, task_note_id, skip_auto_commit, completion_report, completion_report_timestamp, \
    attention_request_kind, attention_request_reason, attention_request_timestamp, delegation_depth, \
    context_references, file_blocks, is_background, metadata, \
    stop_reason, stop_reason_timestamp, stop_reason_error_code, stop_reason_provider_id, reasoning_effort, \
    effort_levels, harness_version, harness_features, retired_at, notifications_muted, pinned, permission_policy, auto_approve_proposed_workspaces, goal, goal_set_by";

/// Top-level `metadata` keys holding prompt copies: the behavior prompt, the
/// specialist's generated prompt and the spawn message. They are most of a
/// session row's `metadata` bytes (~7 KB per agent on a busy host), and no
/// `workspace.list` card reads them, so the batch summary read behind the list
/// leaves them out.
pub(crate) const LIST_CARD_DROPPED_METADATA_KEYS: [&str; 3] = [
    "behaviorPrompt",
    "specialistGeneratedBehaviorPrompt",
    "initialMessage",
];

/// [`SESSION_SUMMARY_COLUMNS`] with [`LIST_CARD_DROPPED_METADATA_KEYS`]
/// removed from `metadata` in SQL, so the bytes are never transferred or
/// parsed. Malformed JSON passes through unchanged and still fails the row
/// decode.
fn list_card_summary_columns() -> String {
    let paths = LIST_CARD_DROPPED_METADATA_KEYS
        .iter()
        .map(|key| format!("'$.{key}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let columns = SESSION_SUMMARY_COLUMNS.replacen(
        " metadata,",
        &format!(
            " CASE WHEN json_valid(metadata) THEN json_remove(metadata, {paths}) \
             ELSE metadata END AS metadata,"
        ),
        1,
    );
    debug_assert_ne!(columns, SESSION_SUMMARY_COLUMNS);
    columns
}

/// The Rust-side form of [`list_card_summary_columns`] for backends that
/// decode `metadata` first.
#[cfg(feature = "postgres")]
pub(crate) fn drop_list_card_metadata_keys(metadata: &mut Option<serde_json::Value>) {
    if let Some(serde_json::Value::Object(map)) = metadata {
        for key in LIST_CARD_DROPPED_METADATA_KEYS {
            map.remove(key);
        }
    }
}

/// Aggregate SQL behind [`Store::get_agent_session_message_stats`], extracted
/// so tests can run `EXPLAIN QUERY PLAN` on the exact production statement
/// (intent-hq/monorepo#3587 regression guard: this hot read must never scan
/// `agent_message` — it reads the trigger-maintained counters from 0103).
pub(crate) const SESSION_MESSAGE_STATS_SQL: &str = "SELECT s.id AS agent_id, \
    s.message_count, s.assistant_message_count, s.conversation_bytes \
    FROM agent_session s \
    WHERE s.workspace_id = ?";

/// Bounded probe behind [`Store::agent_has_assistant_message`], extracted so
/// tests can run `EXPLAIN QUERY PLAN` on the exact production statement. It
/// must stay a seek of `idx_agent_message_agent_role_seq` (0064): the
/// per-turn first-turn naming check runs it on every turn, and the
/// full-transcript read it replaced held read-pool connections for seconds
/// on long-lived agents. An empty row (`[]`: any turn that ended before any
/// output, such as a failed start, `max_tokens`, a refusal or a cancel before
/// the first token) is not an answer; the seek reads past only those. A turn
/// with only whitespace still counts.
pub(crate) const AGENT_HAS_ASSISTANT_MESSAGE_SQL: &str = "SELECT EXISTS(\
    SELECT 1 FROM agent_message WHERE agent_id = ? AND role = 'assistant' AND content <> '[]')";

/// Bounded probe behind [`Store::agent_has_assistant_after_last_user`]:
/// whether any `assistant` row follows the agent's latest `user` row. Both
/// lookups seek `idx_agent_message_agent_role_seq` (0064) — the inner one
/// reads the highest `user` seq, the outer one tests for a later
/// `assistant` seq — so the cost does not grow with the transcript. With no
/// `user` row the inner `MAX` is NULL and the probe is false. Extracted so
/// tests can run `EXPLAIN QUERY PLAN` on the exact production statement.
pub(crate) const AGENT_HAS_ASSISTANT_AFTER_LAST_USER_SQL: &str = "SELECT EXISTS(\
    SELECT 1 FROM agent_message WHERE agent_id = ?1 AND role = 'assistant' AND seq > (\
    SELECT MAX(seq) FROM agent_message WHERE agent_id = ?1 AND role = 'user'))";

/// Two-phase search SQL behind [`Store::search_agent_messages_fts`],
/// extracted so the monorepo#4127 plan-shape guard
/// (`search_messages_fts_ranking_pass_avoids_fat_tables`) runs
/// `EXPLAIN QUERY PLAN` on the exact production statement (see
/// [`SESSION_MESSAGE_STATS_SQL`] for the precedent). The three flags splice
/// in the optional scope filters, which bind after the MATCH expression in
/// this order: workspace, agent, role.
pub(crate) fn search_messages_fts_sql(
    workspace_filter: bool,
    agent_filter: bool,
    role_filter: bool,
) -> String {
    let mut filters = String::new();
    if workspace_filter {
        filters.push_str(" AND c.workspace_id = ?");
    }
    if agent_filter {
        filters.push_str(" AND c.agent_id = ?");
    }
    if role_filter {
        filters.push_str(" AND c.role = ?");
    }
    format!(
        "SELECT m.id AS message_id, m.agent_id, m.role, m.content, m.metadata, m.created_at, \
                s.workspace_id, s.name AS agent_name, top.adjusted_rank \
         FROM ( \
             SELECT c.search_id, c.message_id, \
                    bm25(agent_message_fts) \
                      - (CASE WHEN c.workspace_id = ? THEN ? ELSE 0.0 END) \
                      + (CASE WHEN w.archived <> 0 THEN ? ELSE 0.0 END) AS adjusted_rank \
             FROM agent_message_fts \
             JOIN agent_message_search_ctx c ON c.search_id = agent_message_fts.rowid \
             JOIN workspace w ON w.id = c.workspace_id \
             WHERE agent_message_fts MATCH ?{filters} \
             ORDER BY adjusted_rank ASC, c.search_id DESC \
             LIMIT ? \
         ) top \
         JOIN agent_message m ON m.id = top.message_id \
         JOIN agent_session s ON s.id = m.agent_id \
         ORDER BY top.adjusted_rank ASC, m.created_at DESC, m.id ASC"
    )
}

/// Single-session projection SQL behind
/// [`Store::get_agent_session_message_projection`] (see
/// [`SESSION_MESSAGE_STATS_SQL`] for why it is extracted).
pub(crate) const SESSION_MESSAGE_PROJECTION_SQL: &str =
    "SELECT s.last_assistant_preview, s.last_user_preview, s.last_message_role, \
    s.last_message_id, s.last_tool_use_preview, s.message_count \
    FROM agent_session s WHERE s.id = ?";

/// Workspace-wide projection SQL behind
/// [`Store::get_agent_session_message_projections`] (see
/// [`SESSION_MESSAGE_STATS_SQL`] for why it is extracted). `retired_filter`
/// is one of the compile-time fragments the three projection variants pass
/// (`""`, `" AND s.retired_at IS NULL"`, `" AND s.retired_at IS NOT NULL"`)
/// — never caller input.
pub(crate) fn session_message_projections_sql(retired_filter: &str) -> String {
    format!(
        "SELECT s.id AS agent_id, s.message_count, \
        s.last_assistant_preview, s.last_user_preview, s.last_message_role, \
        s.last_message_id, s.last_tool_use_preview \
        FROM agent_session s \
        WHERE s.workspace_id = ?{retired_filter}"
    )
}

/// SQL predicate fragment (leading ` AND`, unqualified column names so it
/// applies to both the summary read and the projection read — both select
/// `FROM agent_session s`, the alias the orphan fragment's correlated
/// subquery names) selecting one `agent.list { scope }` bin (§5.5), plus
/// the extra bind it needs (`parent_agent_id = ?` for a parent-narrowed
/// `delegated` read). The three bins partition the non-retired rows:
/// `parent_agent_id IS NULL` splits on `is_background` (`= 0` / `<> 0`,
/// always written as 0/1), `parent_agent_id IS NOT NULL` is `delegated`.
/// The `orphanedOnly` sub-filter is [`ORPHANED_DELEGATED_PREDICATE`] — the
/// same parent-liveness rule [`delegated_counts_sql`] joins on, on top of
/// the delegated predicate. Every fragment carries `retired_at IS NULL` —
/// retired sessions are their own bin. Compile-time fragments only, never
/// caller input.
pub(crate) fn scope_predicate(scope: &AgentListRowScope) -> (&'static str, Option<&str>) {
    match scope {
        AgentListRowScope::TopLevel => (
            " AND parent_agent_id IS NULL AND is_background = 0 AND retired_at IS NULL",
            None,
        ),
        AgentListRowScope::Delegated {
            parent_agent_id: None,
            orphaned_only: false,
        } => (
            " AND parent_agent_id IS NOT NULL AND retired_at IS NULL",
            None,
        ),
        AgentListRowScope::Delegated {
            parent_agent_id: None,
            orphaned_only: true,
        } => (ORPHANED_DELEGATED_PREDICATE, None),
        AgentListRowScope::Delegated {
            parent_agent_id: Some(parent),
            ..
        } => (
            " AND parent_agent_id = ? AND retired_at IS NULL",
            Some(parent.as_str()),
        ),
        AgentListRowScope::Background => (
            " AND parent_agent_id IS NULL AND is_background <> 0 AND retired_at IS NULL",
            None,
        ),
    }
}

/// The `orphanedOnly` variant of the `delegated` scope fragment (§5.5,
/// within 10.6): the delegated predicate plus the orphan rule as a
/// correlated predicate over the outer `agent_session s` row — no
/// non-retired `agent_session` row of the SAME workspace has the child's
/// `parent_agent_id` as its id (the parent was deleted, soft-retired, or
/// never was a session of this workspace). Decided by the DIRECT parent's
/// liveness only — a child of a live background parent or of an orphan is
/// not an orphan. The subquery is a primary-key probe on `p.id`, so it adds
/// one index lookup per candidate row (plan-shape test below). The same
/// rule, spelled as a LEFT JOIN, is what [`delegated_counts_sql`]
/// aggregates into `delegatedCounts.orphaned`.
pub(crate) const ORPHANED_DELEGATED_PREDICATE: &str =
    " AND parent_agent_id IS NOT NULL AND retired_at IS NULL \
    AND NOT EXISTS (\
    SELECT 1 FROM agent_session p \
    WHERE p.id = s.parent_agent_id AND p.workspace_id = s.workspace_id \
    AND p.retired_at IS NULL)";

const UNSEEN_TOP_LEVEL_SESSIONS_SQL: &str = "SELECT id, last_message_id FROM agent_session \
    WHERE workspace_id = ? \
      AND parent_agent_id IS NULL \
      AND is_background = 0 \
      AND status <> 'deleted' \
      AND last_message_id IS NOT NULL \
      AND (json_extract(metadata, '$.lastSeenMessageId') IS NULL \
           OR json_extract(metadata, '$.lastSeenMessageId') <> last_message_id) \
    ORDER BY created_at";

fn legacy_question_tail_candidates_sql(workspace_count: usize) -> String {
    let placeholders = vec!["?"; workspace_count].join(",");
    format!(
        "SELECT s.id AS agent_id, m.id AS message_id, m.role, m.content \
         FROM agent_session s \
         JOIN agent_message m ON m.id = (\
             SELECT tail.id FROM agent_message tail \
             WHERE tail.agent_id = s.id AND tail.role != 'system' \
             ORDER BY tail.seq DESC LIMIT 1\
         ) \
         WHERE s.workspace_id IN ({placeholders}) \
           AND s.parent_agent_id IS NULL AND s.is_background = 0 \
           AND s.status != 'deleted' AND s.retired_at IS NULL \
           AND s.notifications_muted = 0 \
           AND (json_type(s.metadata, '$.pendingQuestionsMessageId') IS NULL \
                OR json_type(s.metadata, '$.pendingQuestionsMessageId') != 'text')"
    )
}

fn compact_tool_payloads_scan_sql() -> String {
    format!(
        "SELECT p.rowid AS rid, p.message_id, p.agent_id, p.block_ordinal, p.kind, \
                p.encoding, p.body \
         FROM agent_message_payload p INDEXED BY idx_agent_message_payload_compactable \
         JOIN agent_message m ON m.id = p.message_id \
         WHERE p.kind IN ('{}', '{}') \
           AND p.kind = ? \
           AND p.rowid > ? \
           AND m.created_at < ? \
         ORDER BY p.rowid ASC LIMIT ?",
        crate::message_payload::KIND_TOOL_USE_INPUT,
        crate::message_payload::KIND_TOOL_RESULT_OUTPUT,
    )
}

/// SQL behind [`Store::list_scoped_agent_session_summaries`], extracted so
/// the plan-shape test runs `EXPLAIN` on the exact production statement.
/// The `s` alias is what the orphan fragment's correlated subquery names.
pub(crate) fn scoped_session_summaries_sql(scope: &AgentListRowScope) -> String {
    let (predicate, _) = scope_predicate(scope);
    format!(
        "SELECT {SESSION_SUMMARY_COLUMNS} FROM agent_session s \
         WHERE workspace_id = ?{predicate} ORDER BY created_at"
    )
}

/// SQL behind [`Store::count_agent_sessions_by_scope`] — ONE statement over
/// the workspace's non-retired rows yielding all three `scopeCounts` (§5.5).
/// The three conditional sums use the same predicates as
/// [`scope_predicate`], so `topLevel + delegated + background` always equals
/// the row count of the default `agent.list` read.
pub(crate) fn scope_counts_sql() -> &'static str {
    "SELECT \
        COALESCE(SUM(parent_agent_id IS NULL AND is_background = 0), 0) AS top_level, \
        COALESCE(SUM(parent_agent_id IS NOT NULL), 0) AS delegated, \
        COALESCE(SUM(parent_agent_id IS NULL AND is_background <> 0), 0) AS background \
     FROM agent_session WHERE workspace_id = ? AND retired_at IS NULL"
}

/// SQL behind [`Store::count_delegated_agent_sessions_by_parent`] — ONE
/// grouped statement over the workspace's non-retired delegated rows (the
/// `delegated` predicate of [`scope_predicate`]) yielding `delegatedCounts`
/// (§5.5): one row per direct parent with the child count, the subset
/// whose persisted status is running, and whether that parent is NOT a
/// non-retired session of the same workspace (`orphaned`, the rule
/// [`ORPHANED_DELEGATED_PREDICATE`] spells for the rows read — here a LEFT JOIN
/// on the parent row keeping `p.id IS NULL`; every child of one parent
/// shares its liveness, so the flag is constant per group and the caller
/// sums the flagged groups into `delegatedCounts.orphaned`). The running
/// set is derived from [`AgentStatus::is_running_turn`] over
/// [`AgentStatus::ALL`] (the serde names, which is how the column is
/// written), so the aggregate cannot drift from the daemon's rule. Same
/// `idx_agent_workspace` search as [`scope_counts_sql`] (the join is one
/// primary-key probe per candidate child row, no extra statement), so
/// `SUM(total)` over the result always equals `scopeCounts.delegated`.
fn running_turn_statuses_sql() -> String {
    AgentStatus::ALL
        .iter()
        .filter(|s| s.is_running_turn())
        .map(|s| {
            format!(
                "'{}'",
                enum_to_db(s).expect("AgentStatus encodes as a string")
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Outcome of an atomic idle-only retirement compare-and-set
/// ([`Store::set_agent_session_retired_at_if_idle`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetireIfIdleOutcome {
    /// The session was unretired and not running a turn; `retired_at` was set.
    Retired,
    /// The session was already retired (`retired_at IS NOT NULL`).
    AlreadyRetired,
    /// The session is currently running a turn (`status` in `AgentStatus::is_running_turn`).
    RunningTurn,
    /// No session with that id exists in `workspace_id`.
    NotFound,
}

pub(crate) fn delegated_counts_sql() -> String {
    let running = running_turn_statuses_sql();
    format!(
        "SELECT \
            c.parent_agent_id, \
            COUNT(*) AS total, \
            COALESCE(SUM(c.status IN ({running})), 0) AS running, \
            MAX(p.id IS NULL) AS orphaned \
         FROM agent_session c \
         LEFT JOIN agent_session p \
            ON p.id = c.parent_agent_id AND p.workspace_id = c.workspace_id \
            AND p.retired_at IS NULL \
         WHERE c.workspace_id = ? AND c.retired_at IS NULL AND c.parent_agent_id IS NOT NULL \
         GROUP BY c.parent_agent_id"
    )
}

/// SQL predicate selecting an **unread top-level session** row (§5.1): a
/// non-deleted, non-background, non-retired, non-muted `agent_session` with
/// no parent whose newest user/assistant message is an assistant message the
/// per-agent seen marker (`metadata.lastSeenMessageId`, v4.5) has not caught
/// up with. Shared by the single-workspace EXISTS probe, the batch list-path
/// derivation, and the guarded workspace-attention clear so the three can
/// never drift. Soft-retired sessions (`retired_at` set) are excluded: they
/// are hidden from `agent.list`, so an unread one could never be focused to
/// clear the flag; clearing `retired_at` (restore) makes the session count
/// again. Muted sessions (`notifications_muted`, 0123) are excluded too: the
/// mute silences every workspace-level surface the derivation feeds, and
/// unmuting makes the row count again on the next read.
///
/// The seen marker is read with `->>` (NOT `json_extract()`) and the three
/// consumers force [`UNREAD_TOP_LEVEL_SESSION_INDEX`] via `INDEXED BY`, so
/// each statement is answered entirely from the 0114/0122/0124 partial covering
/// index instead of fetching every candidate row's metadata JSON from the
/// main table B-tree — on a ~1GB dogfood DB that difference is ~5.6MB of
/// scattered page reads vs ~86KB, and cold-cache it pushed the
/// `workspace.list` dispatch past its 1s budget (intent-hq/monorepo#4190).
/// `json_extract()` would silently break the covering property: it carries
/// the `SQLITE_RESULT_SUBTYPE` property, which makes `SQLite` refuse
/// index-expression substitution (values here are plain strings/NULL, so
/// `->>` is semantically identical). Every term other than the seen-marker
/// comparison must be spelled exactly as in the index WHERE clause so
/// `SQLite` marks it satisfied by the partial index rather than re-reading
/// it from the main table. A plan-shape test guards this.
pub(crate) const UNREAD_TOP_LEVEL_SESSION_PREDICATE: &str = "parent_agent_id IS NULL \
    AND is_background = 0 \
    AND status <> 'deleted' \
    AND last_message_id IS NOT NULL \
    AND last_message_role = 'assistant' \
    AND retired_at IS NULL \
    AND notifications_muted = 0 \
    AND (metadata ->> '$.lastSeenMessageId' IS NULL \
         OR metadata ->> '$.lastSeenMessageId' <> last_message_id)";

/// The 0114 partial covering index (recreated by 0122 with `retired_at IS
/// NULL` and by 0124 with `notifications_muted = 0` in its WHERE clause) answering
/// [`UNREAD_TOP_LEVEL_SESSION_PREDICATE`] statements. Named explicitly (via
/// `INDEXED BY`) by all three consumers because the planner's stat1
/// estimates otherwise prefer `idx_agent_parent` (`parent_agent_id IS NULL`
/// is costed like a ~4-row equality match) — same precedent as the
/// `idx_agent_parent` `INDEXED BY` uses below. `INDEXED BY` fails loudly if
/// the index is dropped or the predicate stops matching its WHERE clause.
pub(crate) const UNREAD_TOP_LEVEL_SESSION_INDEX: &str = "idx_agent_session_unread_top_level";

/// SQL behind [`Store::workspace_has_unread_top_level_session`], extracted so
/// the monorepo#4190 plan-shape guard runs `EXPLAIN` on the exact production
/// statement (see [`SESSION_MESSAGE_STATS_SQL`] for the precedent).
pub(crate) fn unread_workspace_probe_sql() -> String {
    format!(
        "SELECT EXISTS(\
            SELECT 1 FROM agent_session INDEXED BY {UNREAD_TOP_LEVEL_SESSION_INDEX} \
            WHERE workspace_id = ? AND {UNREAD_TOP_LEVEL_SESSION_PREDICATE}\
        ) AS unread"
    )
}

/// SQL behind [`Store::workspaces_with_unread_top_level_sessions`], extracted
/// for the same monorepo#4190 plan-shape guard.
pub(crate) fn unread_workspaces_batch_sql() -> String {
    format!(
        "SELECT DISTINCT workspace_id \
         FROM agent_session INDEXED BY {UNREAD_TOP_LEVEL_SESSION_INDEX} \
         WHERE {UNREAD_TOP_LEVEL_SESSION_PREDICATE}"
    )
}

/// One agent session's usage inputs for the workspace token-usage tally
/// (§5.23): `(agent_id, model, snapshot, baseline, message_usage, cells, name)`,
/// where `name` is the raw session display name.
/// `message_usage` is non-empty only for sessions whose decoded snapshot and
/// baseline carry no token report (the per-message fallback path — see
/// [`Store::get_workspace_agent_usage_data`]), and carries only the usage
/// metadata of usage-bearing messages — never message bodies.
pub(crate) type AgentUsageRow = (
    String,
    Option<String>,
    Option<TokenUsageTotals>,
    Option<TokenUsageTotals>,
    Vec<serde_json::Value>,
    Vec<AgentUsageCellRow>,
    String,
);

/// Indexed aggregate counts for delegated children of one parent agent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChildAgentCounts {
    /// Non-terminal children with a live runtime turn (`is_active = 1`).
    pub active: u64,
    /// All non-terminal children, including idle and background-waiting agents.
    pub unsettled: u64,
    /// Children whose persisted status is pending, active, processing, or waiting.
    pub running: u64,
}

/// One persisted agent × model cell. Reported totals are maintained at usage
/// write time; message counts are maintained with transcript writes.
#[derive(Debug, Clone, PartialEq)]
pub struct AgentUsageCellRow {
    pub model: String,
    pub reported_totals: TokenUsageTotals,
    pub human_messages: u64,
    pub agent_messages: u64,
    pub message_usage: Vec<serde_json::Value>,
}

/// Trusted origin persisted separately from opaque caller metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsageMessageOrigin {
    Human,
    Agent,
    Excluded,
}

impl UsageMessageOrigin {
    pub(crate) fn as_db(self) -> &'static str {
        match self {
            Self::Human => "human",
            Self::Agent => "agent",
            Self::Excluded => "excluded",
        }
    }
}

pub(crate) fn inferred_import_origin(
    role: &str,
    metadata: Option<&serde_json::Value>,
) -> UsageMessageOrigin {
    match role {
        "assistant" => UsageMessageOrigin::Agent,
        "user"
            if metadata
                .and_then(|value| value.get("fromAgentId"))
                .and_then(serde_json::Value::as_str)
                .is_some_and(|id| !id.is_empty()) =>
        {
            UsageMessageOrigin::Agent
        }
        "user" => UsageMessageOrigin::Human,
        _ => UsageMessageOrigin::Excluded,
    }
}

/// SQL scalar expression projecting an `agent_message` row's usage object into
/// the `{"usage": {...}}` shape the tally's per-message fallback consumes.
/// Mirrors intent-services' `extract_message_usage` precedence: top-level
/// `usage` whenever that key is *present*, else `_meta.usage` — `json_type` is
/// SQL-NULL only for an absent path, not for a JSON `null`, so an explicit
/// `"usage": null` shadows `_meta.usage` here exactly as it does in Rust.
/// Only evaluated on rows passing [`MESSAGE_USAGE_PRESENT_SQL`], which
/// guarantees the selected value is a JSON object.
const MESSAGE_USAGE_JSON_SQL: &str = "json_object('usage', \
    CASE WHEN json_type(content, '$.usage') IS NOT NULL \
        THEN content -> '$.usage' ELSE content -> '$._meta.usage' END)";

/// Row filter pairing with [`MESSAGE_USAGE_JSON_SQL`]: keeps only messages
/// whose selected usage value is a JSON **object**, so the fallback read
/// materializes usage-bearing messages rather than whole transcripts. Dropping
/// non-object values is tally-preserving — `extract_message_usage`'s
/// `usage.get(key)` yields nothing on a non-object, contributing all-zero
/// counters — and it keeps `->` from ever selecting a value the projection
/// cannot represent. `_meta` is ACP provider passthrough, so a non-object
/// `usage` there is reachable even though `content` itself is always valid
/// JSON from the store's serde-encoded write paths; the `json_valid` guard
/// covers pre-existing rows that are not.
///
/// Must stay equivalent to the `WHERE` clause of the partial index
/// `idx_agent_message_usage` (migration 0081) — `SQLite` only satisfies the
/// filter from that index when the predicates match, and without the index
/// the filter would load and JSON-parse every message body in the session.
const MESSAGE_USAGE_PRESENT_SQL: &str = "CASE WHEN json_valid(content) THEN \
    (CASE WHEN json_type(content, '$.usage') IS NOT NULL \
        THEN json_type(content, '$.usage') = 'object' \
        ELSE json_type(content, '$._meta.usage') = 'object' END) ELSE 0 END";

fn fallback_message_usage_sql() -> String {
    format!(
        "SELECT m.agent_id, COALESCE(NULLIF(m.usage_model,''), NULLIF(s.model,''), 'unknown') AS model, \
         {MESSAGE_USAGE_JSON_SQL} AS usage_json FROM agent_message m \
         JOIN agent_session s ON s.id=m.agent_id \
         WHERE m.agent_id IN (SELECT value FROM json_each(?)) \
         AND {MESSAGE_USAGE_PRESENT_SQL} ORDER BY m.agent_id, m.seq"
    )
}

/// Read the per-session usage rows for one workspace over an explicit
/// connection, so [`Store::get_workspace_agent_usage_data`] (read pool) and
/// the transactional recompute in `workspace_repo.rs` (write transaction,
/// monorepo#738) share one implementation. Per-message usage is read only when
/// neither the decoded snapshot nor the baseline carries a token report
/// ([`intent_core::token_usage_reported`], which also treats the all-zero
/// counters of a cost-only persist as "no report", keeping this in lockstep
/// with `agent_token_tally`'s fallback rule); a malformed snapshot/baseline
/// decodes to `None` and stays on the fallback too.
///
/// That fallback read is bounded (monorepo#1571): `SQLite` projects each
/// message's usage object ([`MESSAGE_USAGE_JSON_SQL`]) and drops rows carrying
/// none ([`MESSAGE_USAGE_PRESENT_SQL`], satisfied from the partial index
/// `idx_agent_message_usage`), so the bytes crossing the store boundary — and
/// the rows serde parses on this side — are O(usage-bearing messages) rather
/// than O(transcript); no message body is materialized. A presence-only
/// hydration guard (`snapshot.is_none() && baseline.is_none()`) would instead
/// have zeroed a cost-only session's counters, since such a session is still
/// on the tally's per-message fallback and needs its per-message usage.
pub(crate) async fn fetch_agent_usage_rows(
    conn: &mut sqlx::SqliteConnection,
    workspace_id: &WorkspaceId,
) -> Result<Vec<AgentUsageRow>> {
    let session_sql = "SELECT id, name, COALESCE(NULLIF(resolved_model,''), model) AS model, token_usage, token_usage_baseline \
        FROM agent_session WHERE workspace_id = ? ORDER BY id";
    let session_rows = sqlx::query(session_sql)
        .bind(&workspace_id.0)
        .fetch_all(&mut *conn)
        .await
        .map_err(|e| Error::Internal(format!("get agent sessions for usage failed: {e}")))?;

    let mut result = Vec::new();
    for session_row in session_rows {
        let agent_id: String = session_row.get("id");
        // Read backstop (0113): never leak a legacy compound id into the
        // usage rollup's model key.
        let (model, _) = normalize_compound_model(session_row.get("model"), None);
        // Best-effort decode (mirrors the content parse below): a malformed
        // snapshot degrades to None so the tally falls back to message sums.
        let snapshot: Option<TokenUsageTotals> = session_row
            .get::<Option<String>, _>("token_usage")
            .and_then(|s| serde_json::from_str(&s).ok());
        // Same best-effort decode for the recreate baseline (monorepo#737).
        let baseline: Option<TokenUsageTotals> = session_row
            .get::<Option<String>, _>("token_usage_baseline")
            .and_then(|s| serde_json::from_str(&s).ok());

        // Display name for `TokenUsage::agent_names` (§5.23); the services
        // helper owns trimming and the empty-name rule.
        let name = session_row
            .get::<Option<String>, _>("name")
            .unwrap_or_default();

        result.push((
            agent_id,
            model,
            snapshot,
            baseline,
            Vec::new(),
            Vec::new(),
            name,
        ));
    }

    let mut by_agent = std::collections::HashMap::new();
    for (idx, row) in result.iter().enumerate() {
        by_agent.insert(row.0.clone(), idx);
    }
    let cell_rows = sqlx::query(
        "SELECT c.agent_id, c.model, c.input_tokens, c.output_tokens, \
         c.cache_read_tokens, c.cache_creation_tokens, c.thought_tokens, \
         c.costs_json, c.human_messages, c.agent_messages \
         FROM agent_usage_cell c JOIN agent_session s ON s.id=c.agent_id \
         WHERE s.workspace_id=? ORDER BY c.agent_id, c.model",
    )
    .bind(&workspace_id.0)
    .fetch_all(&mut *conn)
    .await
    .map_err(|e| Error::Internal(format!("get usage cells failed: {e}")))?;
    for cell in cell_rows {
        let agent_id: String = cell.get("agent_id");
        let Some(&idx) = by_agent.get(&agent_id) else {
            continue;
        };
        let costs: std::collections::BTreeMap<String, f64> = cell
            .get::<String, _>("costs_json")
            .parse::<serde_json::Value>()
            .ok()
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();
        let cost = costs
            .into_iter()
            .max_by(|a, b| {
                a.1.partial_cmp(&b.1)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| b.0.cmp(&a.0))
            })
            .map(|(currency, amount)| UsageCost { amount, currency });
        result[idx].5.push(AgentUsageCellRow {
            model: cell.get("model"),
            reported_totals: TokenUsageTotals {
                input_tokens: cell.get::<i64, _>("input_tokens").cast_unsigned(),
                output_tokens: cell.get::<i64, _>("output_tokens").cast_unsigned(),
                cache_read_tokens: cell.get::<i64, _>("cache_read_tokens").cast_unsigned(),
                cache_creation_tokens: cell.get::<i64, _>("cache_creation_tokens").cast_unsigned(),
                thought_tokens: cell.get::<i64, _>("thought_tokens").cast_unsigned(),
                cost,
            },
            human_messages: cell.get::<i64, _>("human_messages").cast_unsigned(),
            agent_messages: cell.get::<i64, _>("agent_messages").cast_unsigned(),
            message_usage: Vec::new(),
        });
    }

    // One workspace-batched, partial-index-backed projection replaces the old
    // per-session fallback loop. The JSON array keeps this to one indexed
    // statement without SQLite's bind-count ceiling, while excluding reported
    // sessions before SQLite projects or returns any message row.
    let fallback_agent_ids: Vec<&str> = result
        .iter()
        .filter(|row| !intent_core::token_usage_reported(row.3.as_ref(), row.2.as_ref()))
        .map(|row| row.0.as_str())
        .collect();
    let message_rows = if fallback_agent_ids.is_empty() {
        Vec::new()
    } else {
        let agent_ids_json = serde_json::to_string(&fallback_agent_ids)
            .map_err(|e| Error::Internal(format!("encode fallback agent ids failed: {e}")))?;
        sqlx::query(sqlx::AssertSqlSafe(fallback_message_usage_sql()))
            .bind(agent_ids_json)
            .fetch_all(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("get workspace message usage failed: {e}")))?
    };
    for row in message_rows {
        let agent_id: String = row.get("agent_id");
        let Some(&idx) = by_agent.get(&agent_id) else {
            continue;
        };
        let Some(value): Option<serde_json::Value> = row
            .get::<Option<String>, _>("usage_json")
            .and_then(|s| serde_json::from_str(&s).ok())
        else {
            continue;
        };
        result[idx].4.push(value.clone());
        let model: String = row.get("model");
        if let Some(cell) = result[idx].5.iter_mut().find(|c| c.model == model) {
            cell.message_usage.push(value);
        } else {
            result[idx].5.push(AgentUsageCellRow {
                model,
                reported_totals: TokenUsageTotals::default(),
                human_messages: 0,
                agent_messages: 0,
                message_usage: vec![value],
            });
        }
    }
    Ok(result)
}

/// Consume downward cumulative-report corrections from existing contributions,
/// never from a newly inserted cell. Prefer the reporting model; if it cannot
/// cover the correction (e.g. a switch before its first report), consume the
/// remainder in stable model order. No provenance is moved between models or
/// currencies. Only corrections pay this O(model cells) cost.
async fn subtract_usage_cell_corrections(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    agent_id: &AgentId,
    model: &str,
    deltas: [i64; 5],
    mut cost_corrections: std::collections::BTreeMap<String, f64>,
) -> Result<()> {
    let mut remaining = deltas.map(|delta| delta.saturating_neg().max(0));
    if remaining == [0; 5] && cost_corrections.is_empty() {
        return Ok(());
    }
    let rows = sqlx::query(
        "SELECT model, input_tokens, output_tokens, cache_read_tokens, \
         cache_creation_tokens, thought_tokens, costs_json FROM agent_usage_cell \
         WHERE agent_id=? ORDER BY (model=?) DESC, model",
    )
    .bind(&agent_id.0)
    .bind(model)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| Error::Internal(format!("read usage corrections failed: {e}")))?;
    for row in rows {
        let mut counters = [
            row.get::<i64, _>("input_tokens"),
            row.get("output_tokens"),
            row.get("cache_read_tokens"),
            row.get("cache_creation_tokens"),
            row.get("thought_tokens"),
        ];
        let mut changed = false;
        for (counter, remainder) in counters.iter_mut().zip(&mut remaining) {
            let correction = (*counter).max(0).min(*remainder);
            *counter -= correction;
            *remainder -= correction;
            changed |= correction != 0;
        }
        let mut costs: std::collections::BTreeMap<String, f64> =
            serde_json::from_str(&row.get::<String, _>("costs_json")).unwrap_or_default();
        for (currency, remainder) in &mut cost_corrections {
            if let Some(amount) = costs.get_mut(currency) {
                let correction = amount.max(0.0).min(*remainder);
                *amount -= correction;
                *remainder -= correction;
                changed |= correction != 0.0;
            }
        }
        if changed {
            costs.retain(|_, amount| *amount > 0.0);
            let costs_json = serde_json::to_string(&costs)
                .map_err(|e| Error::Internal(format!("encode usage corrections failed: {e}")))?;
            sqlx::query(
                "UPDATE agent_usage_cell SET input_tokens=?, output_tokens=?, \
                 cache_read_tokens=?, cache_creation_tokens=?, thought_tokens=?, costs_json=? \
                 WHERE agent_id=? AND model=?",
            )
            .bind(counters[0])
            .bind(counters[1])
            .bind(counters[2])
            .bind(counters[3])
            .bind(counters[4])
            .bind(costs_json)
            .bind(&agent_id.0)
            .bind(row.get::<String, _>("model"))
            .execute(&mut **tx)
            .await
            .map_err(|e| Error::Internal(format!("subtract usage corrections failed: {e}")))?;
        }
        if remaining == [0; 5] && cost_corrections.values().all(|amount| *amount == 0.0) {
            break;
        }
    }
    Ok(())
}

/// Interrupted agent record (INT-41). Returned by
/// [`Store::list_interrupted_agents`], joined with `agent_session` and workspace.
#[derive(Debug, Clone)]
pub struct InterruptedAgent {
    pub agent_id: AgentId,
    pub workspace_id: WorkspaceId,
    pub prev_status: String,
    pub interrupted_at: String,
    pub agent_name: Option<String>,
    pub workspace_name: Option<String>,
    /// Machine-readable interruption reason (the `InterruptReason` wire string,
    /// e.g. `system_suspend`), or `None` for rows enrolled without one (the
    /// daemon-restart / heal paths). The wake-resume orchestrator resumes ONLY
    /// `system_suspend` rows.
    pub reason: Option<String>,
}

/// The heavy field of a `tool_use` / `tool_result` content block whose full
/// body the retention sweep has compacted away. Returned by
/// [`Store::get_agent_message_by_id_with_pruned`]; the side-table `kind` strings behind it
/// stay inside this crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PrunedToolField {
    /// `tool_use.input`.
    ToolUseInput,
    /// `tool_result.output`.
    ToolResultOutput,
}

/// One retention-pruned heavy body of a message: the content-array index of
/// the owning block plus which field was pruned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrunedToolPayload {
    pub block_ordinal: i64,
    pub field: PrunedToolField,
}

/// Per-session message inputs for the `AgentLite` projection (monorepo#958):
/// everything the projection needs without hydrating the full transcript.
/// The last-rows fields carry only the capped `text`-block strings of each
/// session's highest-`seq` `user` / `assistant` row, served from the
/// persisted `agent_session.last_assistant_preview` / `last_user_preview`
/// columns maintained at message-write time (0066) — message bodies and
/// `metadata` are never fetched or decoded on the read path — and are `None`
/// when the session has no such message, or when the persisted column is
/// NULL/corrupt (degrade-only: no repair is attempted; the column converges
/// naturally the next time a message is appended). An existing message with
/// no text blocks yields `Some(vec![])`. Returned by
/// [`Store::get_agent_session_message_projections`] (workspace-wide) and
/// [`Store::get_agent_session_message_projection`] (single session).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionMessageProjection {
    pub message_count: u64,
    pub last_assistant_text_blocks: Option<Vec<String>>,
    pub last_user_text_blocks: Option<Vec<String>>,
    /// Role (`"user"` / `"assistant"`) of the session's newest
    /// user/assistant message, served from the persisted
    /// `agent_session.last_message_role` column (0070) maintained at
    /// message-write time. Other roles (system/tool) are transparent.
    /// `None` when the session has no user/assistant message — the wire
    /// field is omitted.
    pub last_message_role: Option<String>,
    /// Row id of the session's newest user/assistant message, served from
    /// the persisted `agent_session.last_message_id` column (0088)
    /// maintained at message-write time alongside `last_message_role`.
    /// Other roles (system/tool) are transparent. `None` when the session
    /// has no user/assistant message — the wire field is omitted.
    pub last_message_id: Option<String>,
    /// Preview of the newest user/assistant message's LAST `tool_use` block
    /// (`{ name, input?, inputTruncated?, inputBytes? }`, the
    /// [`intent_core::last_tool_use_preview`] shape), served from the
    /// persisted `agent_session.last_tool_use_preview` column (0098)
    /// maintained at message-write time. `None` when that message carries no
    /// `tool_use` block, the session has no user/assistant message, or the
    /// column is corrupt (degrade-only, like the 0066 previews) — the wire
    /// field is omitted.
    pub last_tool_use: Option<serde_json::Value>,
}

/// Per-block character cap applied inside `SQLite` when extracting projection
/// text (monorepo#1010 P1b). Assistant blocks keep their TAIL — the
/// `AgentLite` preview is the last non-empty line and the `<agent_digest>`
/// span is appended at the end — while user blocks keep their HEAD
/// (`lastUserMessage` reads from the start). Sized so the digest and
/// suggested-prompts markers plus the final response line survive intact for
/// any realistic message.
pub const PROJECTION_TEXT_BLOCK_CAP: u32 = 4096;

/// Session `metadata` key holding the token of a manual model/provider choice
/// no turn has started on yet (PROTOCOL §5.54 shared quota state). Written
/// with the selection by [`Store::set_agent_session_model_choice`] and
/// removed by [`Store::take_agent_session_manual_choice`]. Internal: never
/// projected to clients.
pub const MANUAL_CHOICE_METADATA_KEY: &str = "manualChoice";

/// Session `metadata` key holding the provider return state (PROTOCOL
/// §5.54 Backup failover). Written only by the single-key writers; internal:
/// never projected to clients.
pub const PROVIDER_RETURN_METADATA_KEY: &str = "providerReturn";

/// Session `metadata` key holding the id of the person behind the agent:
/// the principal that created it, or for a sub-agent its parent's. Written
/// only at creation, by the daemon; internal: never projected to clients.
/// `cloud.startedBy` of a sandbox an agent starts names this person.
pub const CREATED_BY_PRINCIPAL_METADATA_KEY: &str = "createdByPrincipalId";

/// Session metadata flag armed when a pre-upgrade Antigravity session
/// (existing `acp_session_id`, stored `system_prompt` lacking
/// `# Workspace API Reference`) spawns under `truncates_tool_descriptions: true`,
/// so its first turn after `session/load` receives the reference once.
/// Internal bookkeeping: never projected to clients.
pub const ANTIGRAVITY_WORKSPACE_API_REF_PENDING_METADATA_KEY: &str =
    "antigravityWorkspaceApiRefPending";

/// Daemon-owned `metadata` keys: each has dedicated single-key writers, and
/// whole-document writes ([`Store::update_agent_session`],
/// [`Store::update_agent_session_metadata`]) never set or clear them, so a
/// caller's stale snapshot cannot erase a newer value or bring back an old
/// one (PROTOCOL §5.54 shared quota state, §5.56 secret-request
/// resolutions, workspace proposals). The manual-choice token stays first:
/// the writers keep it only while their `keep_choice` condition holds.
/// `tests/daemon_owned_metadata_key_lint.rs` fails when a key written with
/// [`Store::set_agent_session_metadata_key_json`] is missing here.
pub const DAEMON_OWNED_METADATA_KEYS: [&str; 10] = [
    MANUAL_CHOICE_METADATA_KEY,
    PROVIDER_RETURN_METADATA_KEY,
    intent_core::remote_launch::REMOTE_PLACEMENT_METADATA_KEY,
    CREATED_BY_PRINCIPAL_METADATA_KEY,
    ANTIGRAVITY_WORKSPACE_API_REF_PENDING_METADATA_KEY,
    intent_core::SECRET_REQUEST_RESOLUTIONS_KEY,
    intent_core::PENDING_PROPOSALS_KEY,
    intent_core::PROPOSAL_RESOLUTIONS_KEY,
    intent_core::PROPOSAL_CREATED_WORKSPACES_KEY,
    intent_core::LAST_SENDER_MACHINE_HINT_KEY,
];

/// The two binds a whole-document `metadata` write needs (see
/// [`daemon_owned_preserving_metadata`]): the caller's document without the
/// daemon-owned keys, as written when the stored row has none of them; and
/// the same as an object (a non-object document kept under
/// `priorNonObjectMetadata`, the convention of the single-key writers), into
/// which the stored daemon-owned keys are merged. Returned as
/// `(raw, object)`.
fn whole_metadata_binds(
    value: Option<&serde_json::Value>,
) -> Result<(Option<String>, Option<String>)> {
    let stripped = value.map(|v| match v {
        serde_json::Value::Object(map) => {
            let mut map = map.clone();
            for key in DAEMON_OWNED_METADATA_KEYS {
                map.remove(key);
            }
            serde_json::Value::Object(map)
        }
        other => other.clone(),
    });
    let object = match &stripped {
        None => serde_json::json!({}),
        Some(v @ serde_json::Value::Object(_)) => v.clone(),
        Some(other) => serde_json::json!({ "priorNonObjectMetadata": other }),
    };
    Ok((
        encode_metadata(stripped.as_ref())?,
        encode_metadata(Some(&object))?,
    ))
}

/// SQL for a whole-document `metadata` write. `object_doc` and `raw_doc`
/// are expressions over the two [`whole_metadata_binds`] values (`object_doc`
/// comes first in the statement). When the stored row carries a
/// daemon-owned key, the stored values are merged into `object_doc` (the
/// manual-choice token only while `keep_choice_if` holds); otherwise
/// `raw_doc` is written as is.
fn daemon_owned_preserving_metadata(
    object_doc: &str,
    raw_doc: &str,
    keep_choice_if: &str,
) -> String {
    let [choice, rest @ ..] = DAEMON_OWNED_METADATA_KEYS;
    let present = DAEMON_OWNED_METADATA_KEYS
        .iter()
        .map(|key| format!("json_type(metadata, '$.{key}') IS NOT NULL"))
        .collect::<Vec<_>>()
        .join(" OR ");
    let kept = rest.iter().fold(String::new(), |mut sql, key| {
        use std::fmt::Write as _;
        let _ = write!(sql, ", '{key}', json(metadata -> '$.{key}')");
        sql
    });
    format!(
        "CASE WHEN metadata IS NOT NULL AND json_valid(metadata) \
              AND json_type(metadata) = 'object' AND ({present}) \
             THEN json_patch({object_doc}, json_object(\
                 '{choice}', CASE WHEN ({keep_choice_if}) \
                                  THEN json(metadata -> '$.{choice}') END{kept})) \
         ELSE {raw_doc} END"
    )
}

/// Applied at message-write time to maintain the persisted
/// `agent_session.last_assistant_preview` / `last_user_preview` columns
/// (0066): `None` when `content` is not a JSON array; otherwise the
/// `type: "text"` blocks with a string `text`, in block order, each capped at
/// [`PROJECTION_TEXT_BLOCK_CAP`] characters — assistant blocks keep their
/// TAIL, any other role its HEAD (counted in `char`s, not bytes).
fn preview_text_blocks(role: &str, content: &serde_json::Value) -> Option<Vec<String>> {
    let cap = PROJECTION_TEXT_BLOCK_CAP as usize;
    let blocks = content.as_array()?;
    Some(
        blocks
            .iter()
            .filter_map(|block| {
                let obj = block.as_object()?;
                if obj.get("type")?.as_str()? != "text" {
                    return None;
                }
                let text = obj.get("text")?.as_str()?;
                Some(if role == "assistant" {
                    let len = text.chars().count();
                    if len <= cap {
                        text.to_string()
                    } else {
                        text.chars().skip(len - cap).collect()
                    }
                } else {
                    text.chars().take(cap).collect()
                })
            })
            .collect(),
    )
}

/// TEXT column value for a preview: the JSON-encoded block array in the
/// projection form the read path serves. A winner whose content is not a
/// JSON array encodes as `"[]"` — the projection maps such winners to zero
/// text blocks. NULL is reserved for "no message of this role".
pub(crate) fn preview_col_value(role: &str, content: &serde_json::Value) -> Result<String> {
    let blocks = preview_text_blocks(role, content).unwrap_or_default();
    serde_json::to_string(&blocks)
        .map_err(|e| Error::Internal(format!("encode message preview failed: {e}")))
}

/// TEXT column value for the `last_tool_use_preview` column (0098): the
/// JSON-encoded [`intent_core::last_tool_use_preview`] of the message
/// content, `None` (NULL) when the content carries no `tool_use` block —
/// a user/assistant append always overwrites the column (it IS the newest
/// user/assistant message), so NULL actively clears a stale preview.
pub(crate) fn last_tool_use_col_value(content: &serde_json::Value) -> Result<Option<String>> {
    intent_core::last_tool_use_preview(content)
        .map(|preview| {
            serde_json::to_string(&preview)
                .map_err(|e| Error::Internal(format!("encode last tool use preview failed: {e}")))
        })
        .transpose()
}

/// Decode the persisted `last_tool_use_preview` column (0098): NULL stays
/// `None`; a corrupt value degrades to `None` (with a warning) like
/// [`decode_preview_col`] — no repair is attempted; the column converges the
/// next time a user/assistant message is appended.
pub(crate) fn decode_last_tool_use_col(raw: Option<String>) -> Option<serde_json::Value> {
    let raw = raw?;
    match serde_json::from_str(&raw) {
        Ok(preview) => Some(preview),
        Err(e) => {
            tracing::warn!(
                error = %e,
                "corrupt agent_session last_tool_use_preview column; degrading to None"
            );
            None
        }
    }
}

/// Decode a persisted preview column back into the projection's block vec:
/// NULL stays `None`, non-NULL is the JSON string array written by
/// [`preview_col_value`] or the 0066 backfill. A corrupt value degrades to
/// `None` (with a warning) instead of failing the whole projection read — no
/// repair is attempted; the column converges naturally the next time a
/// message of that role is appended.
pub(crate) fn decode_preview_col(raw: Option<String>) -> Option<Vec<String>> {
    let raw = raw?;
    match serde_json::from_str(&raw) {
        Ok(blocks) => Some(blocks),
        Err(e) => {
            tracing::warn!(
                error = %e,
                "corrupt agent_session preview column; degrading to None"
            );
            None
        }
    }
}

/// Preview column values `(last_assistant_preview, last_user_preview,
/// last_message_role, last_tool_use_preview)` for a whole message batch
/// written in seq order: the
/// projection of the LAST message of each role wins (a non-array winner
/// stores `"[]"`, the projection form), `None` when the batch has no message
/// of that role — matching the newest-row window query.
/// `last_message_role` is the role of the batch's LAST user/assistant
/// message (0070); other roles are transparent, as they are for
/// `last_tool_use_preview` (0098, derived from that same newest
/// user/assistant message's content). The batch insert loops track
/// `last_message_id` (0088) inline with the same newest-user/assistant
/// definition (ids are minted in-loop) — keep the two in sync if the
/// transparent-role set ever changes.
pub(crate) type OwnedBatchMessage = (String, serde_json::Value, Option<serde_json::Value>, String);
pub(crate) type BatchPreviewColValues = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);
pub(crate) fn batch_preview_col_values(
    messages: &[OwnedBatchMessage],
) -> Result<BatchPreviewColValues> {
    let mut assistant_preview = None;
    let mut user_preview = None;
    let mut last_message_role = None;
    let mut last_tool_use = None;
    for (role, content, _, _) in messages {
        match role.as_str() {
            "assistant" => {
                assistant_preview = Some(preview_col_value(role, content)?);
                last_message_role = Some(role.clone());
                last_tool_use = last_tool_use_col_value(content)?;
            }
            "user" => {
                user_preview = Some(preview_col_value(role, content)?);
                last_message_role = Some(role.clone());
                last_tool_use = last_tool_use_col_value(content)?;
            }
            _ => {}
        }
    }
    Ok((
        assistant_preview,
        user_preview,
        last_message_role,
        last_tool_use,
    ))
}

/// Encode an optional JSON payload column (`context_references` /
/// `image_blocks`) as its TEXT form, `None` staying NULL.
pub(crate) fn json_col_to_db(v: Option<&serde_json::Value>) -> Result<Option<String>> {
    v.map(|value| {
        serde_json::to_string(value)
            .map_err(|e| Error::Internal(format!("encode session json column failed: {e}")))
    })
    .transpose()
}

/// Decode an optional JSON payload column back into its `serde_json::Value`.
pub(crate) fn json_col_from_db(
    raw: Option<String>,
    name: &str,
) -> Result<Option<serde_json::Value>> {
    raw.map(|s| {
        serde_json::from_str(&s)
            .map_err(|e| Error::Internal(format!("decode session column {name} failed: {e}")))
    })
    .transpose()
}

/// Encode the conversation goal attribution (0200) as its JSON TEXT form,
/// `None` staying NULL.
pub(crate) fn goal_set_by_to_db(
    set_by: Option<&intent_core::conversation_goal::GoalSetBy>,
) -> Result<Option<String>> {
    set_by
        .map(|v| {
            serde_json::to_string(v)
                .map_err(|e| Error::Internal(format!("encode goal_set_by failed: {e}")))
        })
        .transpose()
}

/// Decode the conversation goal attribution column.
///
/// The attribution is display-only and can arrive from a transfer archive, so
/// a value that does not decode (wrong shape, or a future field rename) reads
/// as no attribution instead of failing the whole session read.
pub(crate) fn goal_set_by_from_db(
    raw: Option<String>,
) -> Option<intent_core::conversation_goal::GoalSetBy> {
    raw.and_then(|s| match serde_json::from_str(&s) {
        Ok(v) => Some(v),
        Err(e) => {
            tracing::warn!(error = %e, "ignoring undecodable session column goal_set_by");
            None
        }
    })
}

/// Encode the `effort_levels` string array as its JSON TEXT form, `None`
/// staying NULL. `serde_json` string-array encoding is deterministic, so the
/// encoded form doubles as the change-detection comparand in
/// [`Store::set_agent_effort_levels`].
pub(crate) fn effort_levels_to_db(levels: Option<&Vec<String>>) -> Result<Option<String>> {
    levels
        .map(|v| {
            serde_json::to_string(v)
                .map_err(|e| Error::Internal(format!("encode effort_levels failed: {e}")))
        })
        .transpose()
}

/// Decode the `effort_levels` JSON TEXT column back into its string array.
pub(crate) fn effort_levels_from_db(raw: Option<String>) -> Result<Option<Vec<String>>> {
    raw.map(|s| {
        serde_json::from_str(&s)
            .map_err(|e| Error::Internal(format!("decode effort_levels failed: {e}")))
    })
    .transpose()
}

/// Bind the `agent_session` insert value list onto `query`, in
/// [`session_insert_columns`] order (`system_prompt` is written separately
/// by [`write_session_prompt`]). Shared by [`Store::insert_agent_session`] and
/// [`Store::insert_agent_session_with_messages`] so the column/bind pairing
/// lives in one place. The harness stamp (`harness_version` /
/// `harness_features`) binds from the session struct itself.
fn bind_session_insert<'q>(
    query: sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>,
    s: &'q AgentSession,
    task_graph_enabled: bool,
) -> Result<sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>> {
    Ok(query
        .bind(&s.id.0)
        .bind(&s.workspace_id.0)
        .bind(s.backend_session_id.as_ref().map(|b| b.0.clone()))
        .bind(&s.acp_session_id)
        .bind(&s.name)
        .bind(i64::from(s.name_explicitly_set))
        .bind(&s.model)
        .bind(&s.provider)
        .bind(enum_to_db(&s.status)?)
        .bind(i64::from(s.is_active))
        .bind(&s.created_at)
        .bind(&s.updated_at)
        .bind(s.parent_agent_id.as_ref().map(|b| b.0.clone()))
        .bind(&s.specialist)
        .bind(s.task_note_id.as_ref().map(|n| n.0.clone()))
        .bind(i64::from(s.skip_auto_commit))
        .bind(&s.completion_report)
        .bind(&s.completion_report_timestamp)
        .bind(&s.attention_request_kind)
        .bind(&s.attention_request_reason)
        .bind(&s.attention_request_timestamp)
        .bind(s.delegation_depth)
        .bind(&s.initial_message)
        .bind(json_col_to_db(s.context_references.as_ref())?)
        .bind(json_col_to_db(s.image_blocks.as_ref())?)
        .bind(json_col_to_db(s.file_blocks.as_ref())?)
        .bind(i64::from(s.is_background))
        .bind(encode_metadata(s.metadata.as_ref())?)
        .bind(&s.stop_reason)
        .bind(&s.stop_reason_timestamp)
        .bind(&s.stop_reason_error_code)
        .bind(&s.stop_reason_provider_id)
        .bind(&s.reasoning_effort)
        .bind(effort_levels_to_db(s.effort_levels.as_ref())?)
        .bind(i64::from(task_graph_enabled))
        .bind(&s.harness_version)
        .bind(json_col_to_db(s.harness_features.as_ref())?)
        .bind(&s.retired_at)
        .bind(i64::from(s.notifications_muted))
        .bind(i64::from(s.pinned))
        .bind(&s.permission_policy)
        .bind(i64::from(s.auto_approve_proposed_workspaces))
        .bind(&s.goal)
        .bind(goal_set_by_to_db(s.goal_set_by.as_ref())?))
}

/// Per-session boolean user preferences. Each is written only by its narrow
/// writer or an explicit patch in [`Store::update_agent_session_with_preferences`],
/// never by the ordinary full-row update.
#[derive(Clone, Copy)]
enum SessionPreference {
    NotificationsMuted,
    Pinned,
    AutoApproveProposedWorkspaces,
}

impl SessionPreference {
    /// Conditional single-column UPDATE binding `(value, id, workspace_id, value)`.
    const fn update_sql(self) -> &'static str {
        match self {
            Self::NotificationsMuted => {
                "UPDATE agent_session SET notifications_muted=? \
                 WHERE id=? AND workspace_id=? AND notifications_muted != ?"
            }
            Self::Pinned => {
                "UPDATE agent_session SET pinned=? \
                 WHERE id=? AND workspace_id=? AND pinned != ?"
            }
            Self::AutoApproveProposedWorkspaces => {
                "UPDATE agent_session SET auto_approve_proposed_workspaces=? \
                 WHERE id=? AND workspace_id=? AND auto_approve_proposed_workspaces != ?"
            }
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::NotificationsMuted => "set notifications muted",
            Self::Pinned => "set pinned",
            Self::AutoApproveProposedWorkspaces => "set auto approve proposed workspaces",
        }
    }
}

impl Store {
    /// Insert an agent-session row. `messages`/`stats` are not persisted here;
    /// append messages via [`Store::append_agent_message`].
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if encoding session fields or the insert fails, including when a server-minted agent id collides with an existing session.
    pub async fn insert_agent_session(&self, s: &impl FullAgentSessionRow) -> Result<()> {
        dispatch!(self, backend => backend.insert_agent_session(s).await)
    }

    /// Insert a session with the daemon-owned task-graph feature snapshot that
    /// governs delivery-time teaching for the lifetime of this session.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if encoding session fields or the insert fails, including when a server-minted agent id collides with an existing session.
    pub async fn insert_agent_session_with_task_graph(
        &self,
        s: &impl FullAgentSessionRow,
        task_graph_enabled: bool,
    ) -> Result<()> {
        dispatch!(self, backend => backend.insert_agent_session_with_task_graph(s, task_graph_enabled).await)
    }

    /// Atomically insert a session and optionally remember its manual specialist.
    ///
    /// # Errors
    /// Returns an error if either write fails; neither write is committed.
    pub async fn insert_agent_session_with_preferences(
        &self,
        s: &impl FullAgentSessionRow,
        task_graph_enabled: bool,
        remember_specialist: bool,
    ) -> Result<()> {
        dispatch!(self, backend => backend.insert_agent_session_with_preferences(s, task_graph_enabled, remember_specialist).await)
    }

    /// Insert an agent-session row together with its full message log in ONE
    /// write transaction: either the session and every message commit, or
    /// nothing does. Messages get minted `UUIDv7` ids and 0-based monotonic
    /// `seq` values in slice order. Built for the legacy-transcript importer,
    /// whose idempotency check is session-id presence — a partially-persisted
    /// transcript would otherwise be skipped forever on re-runs. The session's
    /// last-message preview columns (0066), `last_message_role` (0070), and
    /// `last_message_id` (0088) are computed from the batch inside
    /// the same transaction. Uses
    /// whole-transaction retry to absorb `SQLITE_BUSY` (code 5) during lock
    /// upgrade (STAB-7).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn insert_agent_session_with_messages(
        &self,
        s: &impl FullAgentSessionRow,
        messages: &[ReplaceMessage<'_>],
    ) -> Result<()> {
        dispatch!(self, backend => backend.insert_agent_session_with_messages(s, messages).await)
    }

    /// Fetch a session by id (with its message log), or `NotFound`.
    ///
    /// This reads and hydrates EVERY `agent_message` row (tool payload bodies
    /// included), so its cost grows with the conversation. Paths that only
    /// need session columns use [`Store::get_agent_session_without_messages`]
    /// (every column) or [`Store::get_agent_session_summary`] (no heavy
    /// columns) instead.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist; `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_with_transcript(&self, id: &AgentId) -> Result<AgentSession> {
        dispatch!(self, backend => backend.get_agent_session_with_transcript(id).await)
    }

    /// Every persisted session column (the heavy `system_prompt`,
    /// `image_blocks` and `initial_message` included) WITHOUT the message
    /// log (`messages` stays empty), or `NotFound` — the bounded
    /// `agent.getSession` read, which serves a budgeted transcript page
    /// instead of hydrating the whole log, and the per-turn session lookup
    /// (`require_agent_session`), which needs `system_prompt` but never the
    /// transcript.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist; `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_without_messages(&self, id: &AgentId) -> Result<AgentSession> {
        dispatch!(self, backend => backend.get_agent_session_without_messages(id).await)
    }

    /// Metadata-only session lookup: the session row WITHOUT its message log
    /// (`messages` stays empty), or `NotFound` — the single-session shape of
    /// [`Store::list_agent_session_summaries`]. Used by paths that never read
    /// message bodies (`agent.get` `AgentLite` projection, workspace scope
    /// checks — monorepo#958), skipping the full transcript hydration that
    /// `get_agent_session_with_transcript` performs.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist; `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_summary(&self, id: &AgentId) -> Result<AgentSessionSummary> {
        dispatch!(self, backend => backend.get_agent_session_summary(id).await)
    }

    /// Batched status projection: the persisted [`AgentStatus`] of every id
    /// in `ids`, in ONE `IN`-list query (the `agent.getSubscriptions`
    /// `agentStatuses` map — intent-hq/monorepo#3018). Replaces a per-agent
    /// `get_agent_session_with_transcript` loop that hydrated each agent's full message log
    /// just to read `status`, so the caller stays at one statement and zero
    /// transcript bytes regardless of how many agents are present. Ids
    /// without a session row are simply absent from the result, and a row
    /// whose stored `status` fails to decode (e.g. a daemon downgrade after
    /// a newer build persisted a new variant) is skipped with a WARN — both
    /// best-effort, matching the old loop's skip-on-error behavior; order is
    /// unspecified. The id list is chunked well under `SQLite`'s 32766
    /// bind-variable cap (same defense as `bulk_upsert_scripts`), so an
    /// implausibly large `ids` costs extra statements instead of erroring.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_statuses(&self, ids: &[AgentId]) -> Result<Vec<(AgentId, AgentStatus)>> {
        dispatch!(self, backend => backend.get_agent_statuses(ids).await)
    }

    /// Read the daemon-owned task-graph snapshot captured when this agent was
    /// created. Prefers the whole-harness `harness_features` snapshot's
    /// `taskGraph` value (0096) and falls back to the legacy
    /// `task_graph_enabled` column (0095) for pre-snapshot rows — behavior
    /// identical for every row written before the fold.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist; `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_task_graph_enabled(&self, id: &AgentId) -> Result<bool> {
        dispatch!(self, backend => backend.get_agent_session_task_graph_enabled(id).await)
    }

    /// Lazy legacy freeze (intent-hq/monorepo#2459): persist `snapshot` as the
    /// session's `harness_features` ONLY if the column is still NULL — the
    /// one-time materialization a legacy (pre-0096) row gets at its first
    /// activation. The `IS NULL` guard makes the write idempotent at the DB
    /// level (a second activation, or a concurrent one, never rewrites), and
    /// `updated_at` is deliberately untouched so the freeze is invisible to
    /// list ordering. Returns the persisted value after the conditional write
    /// (a lost race returns the winner's snapshot). `NotFound` if the session
    /// is absent.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist; `Error::Internal` if the database operation fails.
    pub async fn materialize_agent_session_harness_features(
        &self,
        id: &AgentId,
        snapshot: &serde_json::Value,
    ) -> Result<Option<serde_json::Value>> {
        dispatch!(self, backend => backend.materialize_agent_session_harness_features(id, snapshot).await)
    }

    /// Lightweight status-only lookup used by hot paths that just need the
    /// session's lifecycle status (e.g. the STAB-52 queue-drain gate). Selects
    /// a single column and skips the full message-log fetch that
    /// `get_agent_session_with_transcript` performs. `NotFound` if the session is absent,
    /// matching `get_agent_session_with_transcript`.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist; `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_status(&self, id: &AgentId) -> Result<AgentStatus> {
        dispatch!(self, backend => backend.get_agent_session_status(id).await)
    }

    /// Lightweight timestamp-only lookup for daemon-global active-agent probes.
    /// Selects no session metadata or transcript content.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist; `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_updated_at(&self, id: &AgentId) -> Result<String> {
        dispatch!(self, backend => backend.get_agent_session_updated_at(id).await)
    }

    /// Batched `updated_at` projection: the timestamp of every id in `ids`
    /// in ONE `IN`-list statement (the `agent.listActive` busy-set read —
    /// intent-hq/intent#5626). Replaces a per-agent
    /// [`Self::get_agent_session_updated_at`] loop so the caller stays at a
    /// fixed statement count regardless of how many agents are busy. Ids
    /// without a session row are simply absent from the map (the caller's
    /// missing-row skip); an empty `ids` issues no statement. The id list is
    /// chunked well under `SQLite`'s 32766 bind-variable cap (same defense as
    /// [`Self::get_agent_statuses`]).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_updated_at_batch(
        &self,
        ids: &[AgentId],
    ) -> Result<std::collections::HashMap<AgentId, String>> {
        dispatch!(self, backend => backend.get_agent_session_updated_at_batch(ids).await)
    }

    /// Lightweight name-only lookup used by hot paths that just need the
    /// session's display name (e.g. note-version author stamping). Skips the
    /// full message-log fetch that `get_agent_session_with_transcript` performs.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_name(&self, id: &AgentId) -> Result<Option<String>> {
        dispatch!(self, backend => backend.get_agent_session_name(id).await)
    }

    /// List a workspace's sessions (each with its message log), oldest first.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_agent_sessions_with_transcripts(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<AgentSession>> {
        dispatch!(self, backend => backend.list_agent_sessions_with_transcripts(workspace_id).await)
    }

    /// List a workspace's sessions WITHOUT message logs, oldest first. Used by hot
    /// paths (`derive_last_activity`, `enrich_workspace_aggregates`) that only need
    /// session metadata (name, status, `updated_at`, etc.) and never read the message
    /// bodies (finding F1: eliminates full agent-message-log hydration from
    /// `workspace.list` / `workspace.get` emit). Reuses the `list_all_agent_sessions`
    /// row-mapping pattern (§9.1).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_agent_session_summaries(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<AgentSessionSummary>> {
        dispatch!(self, backend => backend.list_agent_session_summaries(workspace_id).await)
    }

    /// Message-free session summaries for all requested workspaces in one
    /// statement, grouped by workspace while preserving per-workspace creation
    /// order — the `workspace.list` card read. `metadata` omits
    /// [`LIST_CARD_DROPPED_METADATA_KEYS`]; every other key is kept.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` when the batch query or row projection fails.
    pub async fn list_agent_session_summaries_by_workspace(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<std::collections::HashMap<WorkspaceId, Vec<AgentSessionSummary>>> {
        dispatch!(self, backend => backend.list_agent_session_summaries_by_workspace(workspace_ids).await)
    }

    /// [`Store::list_agent_session_summaries`] restricted to ACTIVE (not
    /// soft-retired) sessions — the default `agent.list` read. The filter
    /// runs in SQL (`retired_at IS NULL`), keeping the handler cost
    /// O(rows returned) per the RPC cost contract.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_active_agent_session_summaries(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<AgentSessionSummary>> {
        dispatch!(self, backend => backend.list_active_agent_session_summaries(workspace_id).await)
    }

    /// [`Store::list_agent_session_summaries`] restricted to soft-RETIRED
    /// sessions — the `agent.list { retiredOnly: true }` read (§5.5). The
    /// filter runs in SQL (`retired_at IS NOT NULL`), keeping the handler
    /// cost O(rows returned) per the RPC cost contract.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_retired_agent_session_summaries(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<AgentSessionSummary>> {
        dispatch!(self, backend => backend.list_retired_agent_session_summaries(workspace_id).await)
    }

    /// Number of soft-retired sessions in a workspace — the `retiredCount`
    /// field served on every `agent.list` response variant (§5.5). One SQL
    /// COUNT answered entirely from the partial covering index
    /// `idx_agent_workspace_retired` (0104) — an index-only scan over exactly
    /// the retired entries, O(retired rows) and O(1) for the common empty
    /// bin, never visiting the workspace's active session rows (RPC cost
    /// contract; same covering-aggregate shape as 0101). No rows are
    /// hydrated.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_retired_agent_sessions(&self, workspace_id: &WorkspaceId) -> Result<u64> {
        dispatch!(self, backend => backend.count_retired_agent_sessions(workspace_id).await)
    }

    /// [`Store::list_agent_session_summaries`] restricted to ONE
    /// `agent.list { scope }` bin of the non-retired sessions (§5.5) — see
    /// [`scope_predicate`]. The filter runs in SQL over the same summary
    /// projection as the retired reads, so the handler cost stays O(rows
    /// returned) per the RPC cost contract; the row visit is an
    /// `idx_agent_workspace` (or, parent-narrowed, `idx_agent_parent`) index
    /// search, never a table scan (plan-shape test below).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_scoped_agent_session_summaries(
        &self,
        workspace_id: &WorkspaceId,
        scope: &AgentListRowScope,
    ) -> Result<Vec<AgentSessionSummary>> {
        dispatch!(self, backend => backend.list_scoped_agent_session_summaries(workspace_id, scope).await)
    }

    /// Per-bin counts of the workspace's non-retired sessions — the
    /// `scopeCounts` field served on every `agent.list` response variant
    /// (§5.5). One grouped statement ([`scope_counts_sql`]) over the
    /// workspace's `idx_agent_workspace` entries — O(workspace sessions),
    /// the same order as the default rows read it accompanies. No rows are
    /// hydrated.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_agent_sessions_by_scope(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<AgentScopeCounts> {
        dispatch!(self, backend => backend.count_agent_sessions_by_scope(workspace_id).await)
    }

    /// Per-parent counts of the workspace's non-retired delegated sessions —
    /// the `delegatedCounts` field served on every `agent.list` response
    /// variant (§5.5), including its `orphaned` sub-aggregate (the groups
    /// whose parent is not a non-retired session of this workspace). One
    /// grouped statement ([`delegated_counts_sql`]) over the workspace's
    /// `idx_agent_workspace` entries — O(delegated rows), the same order as
    /// the default rows read it accompanies. No rows are hydrated. A parent
    /// with no non-retired children has no entry; keys are the raw
    /// `parent_agent_id` values, so a cross-workspace parent still appears
    /// (and its children count as orphaned).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_delegated_agent_sessions_by_parent(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<AgentDelegatedCounts> {
        dispatch!(self, backend => backend.count_delegated_agent_sessions_by_parent(workspace_id).await)
    }

    /// Get message count, whether any assistant message exists, and the total
    /// persisted conversation size in bytes for each session in a workspace,
    /// without hydrating message bodies (finding F1/F3: lightweight
    /// alternative to full message-log fetch for `agent.diagnostics`). One
    /// statement over `agent_session` alone: the counts and byte total are
    /// the trigger-maintained 0103 counter columns, so the read never touches
    /// `agent_message` — the previous live aggregate scanned every message
    /// row per call and grew past 3s on message-heavy workspaces
    /// (intent-hq/monorepo#3587). `conversation_bytes` still means raw stored
    /// content bytes (`OCTET_LENGTH`, summed at write time by the triggers) so
    /// coordinators can see session-size pressure before turns start dying
    /// under context bloat (intent-hq/monorepo#2669). Returns a map keyed
    /// by `agent_id` with `(message_count, has_assistant, conversation_bytes)`
    /// tuples.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_message_stats(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<std::collections::HashMap<String, (u64, bool, u64)>> {
        dispatch!(self, backend => backend.get_agent_session_message_stats(workspace_id).await)
    }

    /// Per-session `AgentLite` projection inputs for every session in a
    /// workspace, in one bounded statement (monorepo#958, 0066): the
    /// trigger-maintained `message_count` counter (0103,
    /// intent-hq/monorepo#3587 — zero-message sessions carry 0) plus the
    /// persisted `last_assistant_preview` / `last_user_preview` columns
    /// maintained at message-write time — read cost no longer scales with
    /// transcript or message size, and `agent_message` is never touched on
    /// this path. A NULL or corrupt column degrades to `None`
    /// ([`decode_preview_col`]) rather than being repaired; it converges the
    /// next time a message is appended. Returns a map keyed by `agent_id`
    /// with one entry per session in the workspace.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_message_projections(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<std::collections::HashMap<String, SessionMessageProjection>> {
        dispatch!(self, backend => backend.get_agent_session_message_projections(workspace_id).await)
    }

    /// [`Store::get_agent_session_message_projections`] restricted to ACTIVE
    /// (not soft-retired) sessions — the variant the default `agent.list`
    /// projection cache loads, so its aggregate cost scales with the rows
    /// that read returns rather than with every retired session ever kept
    /// (RPC cost contract). The filter runs in SQL (`retired_at IS NULL`).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_active_agent_session_message_projections(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<std::collections::HashMap<String, SessionMessageProjection>> {
        dispatch!(self, backend => backend.get_active_agent_session_message_projections(workspace_id).await)
    }

    /// [`Store::get_agent_session_message_projections`] restricted to
    /// soft-RETIRED sessions — the variant the `agent.list
    /// { retiredOnly: true }` read loads, so its aggregate cost scales with
    /// the retired rows that read returns rather than with every active
    /// session in the workspace (RPC cost contract). The filter runs in SQL
    /// (`s.retired_at IS NOT NULL`), served from the partial covering index
    /// `idx_agent_workspace_retired` (0104).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_retired_agent_session_message_projections(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<std::collections::HashMap<String, SessionMessageProjection>> {
        dispatch!(self, backend => backend.get_retired_agent_session_message_projections(workspace_id).await)
    }

    /// [`Store::get_agent_session_message_projections`] restricted to ONE
    /// `agent.list { scope }` bin (§5.5) — the variant the scoped read
    /// loads, so its aggregate cost scales with the rows that read returns
    /// rather than with every active session in the workspace (RPC cost
    /// contract). The filter is [`scope_predicate`], run in SQL.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_scoped_agent_session_message_projections(
        &self,
        workspace_id: &WorkspaceId,
        scope: &AgentListRowScope,
    ) -> Result<std::collections::HashMap<String, SessionMessageProjection>> {
        dispatch!(self, backend => backend.get_scoped_agent_session_message_projections(workspace_id, scope).await)
    }

    /// Bounded `AgentLite` projection inputs for a single session
    /// (monorepo#981): the per-session variant of
    /// [`Store::get_agent_session_message_projections`] — one row reading the
    /// persisted preview columns (0066) plus the trigger-maintained
    /// `message_count` counter (0103). A session with no messages (or an
    /// unknown agent id) returns the zero projection.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_message_projection(
        &self,
        agent_id: &AgentId,
    ) -> Result<SessionMessageProjection> {
        dispatch!(self, backend => backend.get_agent_session_message_projection(agent_id).await)
    }

    /// Get the `agent_message` watermark for a workspace: the count of messages
    /// across all agents. This is used by the token-usage scan job to skip
    /// workspaces that have not changed since the last scan (finding F2).
    /// Returns 0 for workspaces with no agents or no messages.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_workspace_message_watermark(&self, workspace_id: &WorkspaceId) -> Result<u64> {
        dispatch!(self, backend => backend.get_workspace_message_watermark(workspace_id).await)
    }

    /// Whether the workspace has any **unread top-level session**: a
    /// non-deleted, non-background session with no parent whose newest
    /// user/assistant message is an assistant message the user has not seen
    /// (`last_message_id` set, `last_message_role = 'assistant'`, and the
    /// session-metadata seen marker `lastSeenMessageId` absent or different).
    /// The daemon-side workspace `unread` derivation (§5.1) — one bounded
    /// EXISTS over the persisted `agent_session` columns (0070/0088 previews
    /// plus the v4.5 seen marker); message bodies are never touched.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn workspace_has_unread_top_level_session(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.workspace_has_unread_top_level_session(workspace_id).await)
    }

    /// The set of workspace ids that currently have an unread top-level
    /// session — the batch form of
    /// [`Store::workspace_has_unread_top_level_session`] for the
    /// `workspace.list` / seq-0 snapshot paths: ONE indexed statement for the
    /// whole list instead of a per-row EXISTS probe, keeping the hot RPC's
    /// statement count independent of the workspace count (AGENTS.md RPC
    /// cost contract). Same predicate as the single-workspace probe; message
    /// bodies are never touched.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn workspaces_with_unread_top_level_sessions(
        &self,
    ) -> Result<std::collections::HashSet<String>> {
        dispatch!(self, backend => backend.workspaces_with_unread_top_level_sessions().await)
    }

    /// The requested workspace ids that currently have an unread top-level
    /// session. This scoped batch form keeps list-shaped callers from scanning
    /// unrelated workspaces while retaining one statement for the full batch.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` when the batch query or row projection fails.
    pub async fn workspaces_with_unread_top_level_sessions_by_workspace(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<std::collections::HashSet<WorkspaceId>> {
        dispatch!(self, backend => backend.workspaces_with_unread_top_level_sessions_by_workspace(workspace_ids).await)
    }

    /// Legacy top-level sessions whose pending-question marker was never
    /// written, paired with their newest non-system message. List enrichment
    /// uses this one-statement projection to preserve the pre-upgrade question
    /// hold fallback without issuing a tail query per session. Soft-retired
    /// and muted sessions are excluded (a retired agent's stale question must
    /// not hold the workspace at `needs_attention`, and a muted agent feeds no
    /// workspace-level attention rung).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` when the query or JSON projection fails.
    pub async fn list_legacy_question_tail_candidates_by_workspace(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<Vec<(AgentId, String, String, serde_json::Value)>> {
        dispatch!(self, backend => backend.list_legacy_question_tail_candidates_by_workspace(workspace_ids).await)
    }

    /// The workspace's top-level (no parent, non-background, non-deleted)
    /// sessions whose seen marker trails their newest user/assistant message:
    /// `(agent_id, last_message_id)` pairs where `last_message_id` is set and
    /// the session-metadata `lastSeenMessageId` is absent or different — any
    /// role, so `workspace.markSeen` advances markers on user-last sessions
    /// too (harmless for the unread derivation, which only counts
    /// assistant-last). Bounded: persisted columns only, no message bodies.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_top_level_sessions_with_unseen_last_message(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<(String, String)>> {
        dispatch!(self, backend => backend.list_top_level_sessions_with_unseen_last_message(workspace_id).await)
    }

    /// Upsert one session's cumulative end-of-turn token-usage snapshot
    /// (§5.23): the JSON-encoded [`TokenUsageTotals`] REPLACES any previous
    /// snapshot (ACP end-of-turn counts are cumulative per session, never
    /// summed). Scoped to `workspace_id` (defense-in-depth — matches the
    /// pattern of the other `agent_session` update helpers). `NotFound` if
    /// the session row is absent or the workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_session_token_usage(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        snapshot: &TokenUsageTotals,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_agent_session_token_usage(workspace_id, id, snapshot).await)
    }

    /// Guarded write of a session's *resolved* display model (D13/D14): the
    /// display identity resolved against the provider's
    /// `configOptions[id="model"]` option list at session open — for an
    /// explicit pick (D14) and for a placeholder/NULL model whose effective
    /// model the provider reported (D13). This never touches `model` — the
    /// stored id (or placeholder) keeps driving provider configuration
    /// (spawn flags / `session/set_config_option`); the resolution is used
    /// ONLY for usage-stats attribution. `resolved` is written as given,
    /// `None` included — an id that no longer resolves must overwrite (not
    /// orphan) a previously persisted resolution, or a stale display name
    /// would keep mis-attributing stats. Writes only while `model` still
    /// equals `expected_model` (the value read before the ACP call — `None`
    /// matches NULL), so a resolution is never attached to a model a
    /// concurrent `agent.setModel` changed. Returns whether the write
    /// landed. Scoped to `workspace_id` (defense-in-depth).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn set_agent_session_resolved_model(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected_model: Option<&str>,
        resolved: Option<&str>,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_agent_session_resolved_model(workspace_id, id, expected_model, resolved).await)
    }

    /// Clear a session's resolved display model (D14). Called by
    /// `agent.setModel` when the stored model changes so a stale resolution
    /// never mis-attributes stats; the next session open re-resolves against
    /// the new model. Idempotent: an absent row or an already-NULL column is
    /// a no-op, not an error — the caller just updated the session, so
    /// nothing actionable hides behind a zero row count.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn clear_agent_session_resolved_model(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
    ) -> Result<()> {
        dispatch!(self, backend => backend.clear_agent_session_resolved_model(workspace_id, id).await)
    }

    /// Read the model/provider identity of the agent's last committed turn
    /// (model-change transcript notice): `(last_turn_model, last_turn_provider)`.
    /// Both are NULL until the agent's first turn commits its identity via
    /// [`Store::set_agent_session_last_turn_model`]. Scoped to `workspace_id`
    /// (defense-in-depth). `NotFound` if the session row is absent or the
    /// workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_last_turn_model(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
    ) -> Result<(Option<String>, Option<String>)> {
        dispatch!(self, backend => backend.get_agent_session_last_turn_model(workspace_id, id).await)
    }

    /// Persist the model/provider identity the CURRENT turn runs under
    /// (model-change transcript notice). Written at turn start once the
    /// turn's spawn identity is resolved — NOT on `agent.setModel` — so
    /// picker toggles reverted before any message never commit a "last
    /// turn" identity. `model` is the spawn-resolved model id (`None` for
    /// the provider default). Scoped to `workspace_id` (defense-in-depth);
    /// an absent row is a no-op (the caller just read the session).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn set_agent_session_last_turn_model(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        model: Option<&str>,
        provider: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_agent_session_last_turn_model(workspace_id, id, model, provider).await)
    }

    /// Read the last confirmed effort and known provider default. SQL NULL
    /// means no observed turn, distinct from an observed Auto selection.
    ///
    /// # Errors
    /// Returns `Error::NotFound` for an absent/foreign session, or `Error::Internal` on a store error.
    pub async fn get_agent_session_last_turn_effort(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
    ) -> Result<Option<AgentTurnEffort>> {
        dispatch!(self, backend => backend.get_agent_session_last_turn_effort(workspace_id, id).await)
    }

    /// Commit only effort known to have been applied at the turn boundary.
    ///
    /// # Errors
    /// Returns `Error::Internal` on a store or serialization error.
    pub async fn set_agent_session_last_turn_effort(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        effort: &AgentTurnEffort,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_agent_session_last_turn_effort(workspace_id, id, effort).await)
    }

    /// Metadata of the agent's newest `limit` identity-change system rows
    /// (the same row set as [`Store::latest_agent_identity_notice`]),
    /// newest first. The quota failover suppression walks a chain of
    /// consecutive `provider_failover` hops back to the last committed turn
    /// identity (PROTOCOL §5.54). Unparseable metadata rows are skipped.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn recent_agent_identity_notices(
        &self,
        agent_id: &AgentId,
        limit: u32,
    ) -> Result<Vec<serde_json::Value>> {
        dispatch!(self, backend => backend.recent_agent_identity_notices(agent_id, limit).await)
    }

    /// Metadata of the agent's newest `role: "system"` transcript row that
    /// records a spawn-identity change — a `model_changed`, a
    /// `provider_rehomed`, a `provider_failover` or a `provider_returned`
    /// notice — or `None` when the transcript carries none of them. The model-change notice path reads it to tell a re-home's
    /// deferred last-turn commit (the newest such row is the
    /// `provider_rehomed` notice for this very provider hop) from an
    /// ordinary switch, durably across spawn retries, later turns and
    /// daemon restarts (intent-hq/intent#5737). Newest-first over the
    /// `(agent_id, role, seq DESC)` index; system rows are rare, so the
    /// scan is short. Unparseable metadata reads as `None`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn latest_agent_identity_notice(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<serde_json::Value>> {
        dispatch!(self, backend => backend.latest_agent_identity_notice(agent_id).await)
    }

    /// Read one session's `model`, `resolved_model` (D14 display identity of
    /// an explicit pick, if any), `provider`, and its persisted cumulative
    /// end-of-turn `token_usage` snapshot (§5.23) in a single row read. This
    /// is the pre-turn state the global usage-stats recorder diffs the new
    /// snapshot against, so it MUST be read BEFORE
    /// [`set_agent_session_token_usage`](Store::set_agent_session_token_usage)
    /// replaces the snapshot. The snapshot is scoped to the CURRENT ACP
    /// session (a recreate folds it into `token_usage_baseline` and clears
    /// it), which is exactly the baseline a per-turn delta needs. The
    /// `provider` rides along as the stats model-key fallback for
    /// placeholder/absent models (D13). Scoped to `workspace_id`
    /// (defense-in-depth). `NotFound` if the session row is absent or the
    /// workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_token_usage(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
    ) -> Result<(
        Option<String>,
        Option<String>,
        Option<String>,
        Option<TokenUsageTotals>,
    )> {
        dispatch!(self, backend => backend.get_agent_session_token_usage(workspace_id, id).await)
    }

    /// Get lightweight usage data for all agents in a workspace: for each agent,
    /// returns the `agent_id`, model, the persisted end-of-turn `token_usage`
    /// snapshot (if any), the persisted `token_usage_baseline` folded from
    /// prior ACP sessions (if any, monorepo#737), and per-message usage
    /// metadata (for tallying without full `AgentSession` hydration; finding F2).
    /// Messages are read ONLY for sessions whose decoded snapshot and baseline
    /// carry no token report — the tally falls back to message sums for those
    /// alone (see `agent_token_tally`), so report-backed sessions return an
    /// empty list (monorepo#738) — and that read is bounded: `SQLite` projects
    /// each message's usage metadata and drops rows carrying none, so message
    /// bodies never cross the boundary (monorepo#1571). A malformed
    /// snapshot/baseline decodes to `None` and therefore stays on the fallback.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_workspace_agent_usage_data(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<AgentUsageRow>> {
        dispatch!(self, backend => backend.get_workspace_agent_usage_data(workspace_id).await)
    }

    /// List every persisted session across workspaces, oldest first. Backs the
    /// daemon-startup stale-session heal: a session left non-terminal across a
    /// crash has no live worker after restart, so the heal sweeps the whole
    /// table once before serving. Sessions are returned WITHOUT their message
    /// logs (the heal does not need them) to keep the sweep O(rows).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_all_agent_sessions(&self) -> Result<Vec<AgentSession>> {
        dispatch!(self, backend => backend.list_all_agent_sessions().await)
    }

    /// Narrow startup scan for stale in-flight sessions (`Active`,
    /// `Processing`, `Waiting`), reading only `(id, workspace_id, status)` from
    /// `agent_session` without joining `agent_session_prompt`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_stale_in_flight_agent_sessions(
        &self,
    ) -> Result<Vec<StaleInFlightAgentSession>> {
        dispatch!(self, backend => backend.list_stale_in_flight_agent_sessions().await)
    }

    /// Update mutable session state, enforcing the `acp_session_id` write-once
    /// and `provider` immutability invariants (§9.5). Scoped to `workspace_id`
    /// as a defense-in-depth guard so a caller bound to workspace B cannot
    /// mutate an `agent_session` row that belongs to workspace A (mirrors the
    /// post-0022 `note_repo` pattern). `NotFound` if absent or the workspace
    /// does not match.
    ///
    /// Provider immutability is enforced only after the first real use (once
    /// `acp_session_id` is set), catching accidental provider drift from
    /// general session writers. The one intentional provider change — a
    /// cross-provider `agent.setModel` — goes through the narrow
    /// [`Store::set_agent_session_model`] instead (monorepo#882).
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn update_agent_session(
        &self,
        workspace_id: &WorkspaceId,
        s: &impl FullAgentSessionRow,
    ) -> Result<()> {
        dispatch!(self, backend => backend.update_agent_session(workspace_id, s).await)
    }

    /// Atomically update a session, optional manual specialist memory, and
    /// explicitly requested notification-mute / sidebar-pin patches. Ordinary
    /// row writes omit the patches so stale session snapshots cannot revert
    /// the user's toggles.
    /// `explicit_effort` marks the row's `reasoning_effort` as an explicit
    /// choice: the same UPDATE clears the Auto-pin mark
    /// (`reasoning_effort_auto`) even when the value is unchanged, so no
    /// concurrent `agent.setModel` can slip between the value and the mark.
    /// Otherwise an unchanged value keeps the mark and a changed one clears
    /// it.
    ///
    /// # Errors
    /// Returns an error if validation or either write fails.
    pub async fn update_agent_session_with_preferences(
        &self,
        workspace_id: &WorkspaceId,
        s: &impl FullAgentSessionRow,
        remember_specialist: bool,
        notifications_muted: Option<bool>,
        pinned: Option<bool>,
        explicit_effort: bool,
    ) -> Result<()> {
        dispatch!(self, backend => backend.update_agent_session_with_preferences(workspace_id, s, remember_specialist, notifications_muted, pinned, explicit_effort).await)
    }

    /// Set the session's `notifications_muted` flag (0123) — the store side
    /// of `agent.update { notificationsMuted }`. Returns `true` when the
    /// stored value actually changed; an already-matching flag is a no-op.
    /// Notification preferences never advance the activity timestamp. Both this
    /// narrow writer and explicit patches in mixed updates preserve the toggle:
    /// the ordinary full-row
    /// [`Store::update_agent_session`] deliberately excludes it so a concurrent
    /// `agent.update` on unrelated fields, or a
    /// long-lived in-memory session persisted at turn end, can never revert
    /// the user's toggle. Scoped to `workspace_id` (defense-in-depth).
    /// `NotFound` if the session is absent or the workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_notifications_muted(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        muted: bool,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_agent_notifications_muted(workspace_id, id, muted).await)
    }

    /// Set the session's sidebar `pinned` flag (0180) — the store side of
    /// `agent.update { pinned }`. Same contract as
    /// [`Store::set_agent_notifications_muted`]: returns `true` when the
    /// stored value changed, never advances the activity timestamp, and is
    /// (with explicit patches in mixed updates) the only writer of the column.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_pinned(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        pinned: bool,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_agent_pinned(workspace_id, id, pinned).await)
    }

    /// Set the session's permission policy override (0190) — the store side
    /// of `agent.update { permissionPolicy }`. `None` clears the override.
    /// Same contract as [`Store::set_agent_pinned`]: returns `true` when the
    /// stored value changed, never advances the activity timestamp, and is
    /// the only writer of the column.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_permission_policy(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        policy: Option<&str>,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_agent_permission_policy(workspace_id, id, policy).await)
    }

    /// Set the session's `auto_approve_proposed_workspaces` preference (0229).
    /// Same contract as [`Store::set_agent_pinned`]: returns `true` when the
    /// stored value changed, never advances the activity timestamp, and is
    /// the only writer of the column.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_auto_approve_proposed_workspaces(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        enabled: bool,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_agent_auto_approve_proposed_workspaces(workspace_id, id, enabled).await)
    }

    /// Compare-and-set the session's conversation goal (0199) and its
    /// attribution (0200) — the store side of `/goal` and `agent.setGoal`
    /// (PROTOCOL §5.5 "Conversation goal"). Writes `goal` (`None` clears it)
    /// and `goal_set_by` (`set_by`, NULL when `None`) in one statement only while the stored value
    /// still equals `expected` and differs from `goal`, so two concurrent
    /// writers can never both report the action they computed from the same
    /// old value. Returns `true` when the row changed; `false` when the
    /// session exists but the stored goal was not `expected` (a concurrent
    /// write won; re-read and retry) or already equals `goal`. Same
    /// preference contract as [`Store::set_agent_pinned`]: never advances the
    /// activity timestamp, and full-row session writes never touch the
    /// column.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_goal(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected: Option<&str>,
        goal: Option<&str>,
        set_by: Option<&intent_core::conversation_goal::GoalSetBy>,
    ) -> Result<bool> {
        let set_by = goal_set_by_to_db(set_by)?;
        dispatch!(self, backend => backend.set_agent_goal(workspace_id, id, expected, goal, set_by.as_deref()).await)
    }

    /// Persist a model switch (`agent.setModel`): a narrow write of `model`,
    /// `provider`, and `updated_at` only. This is the ONE writer allowed to
    /// change `provider` after first real use — an intentional cross-provider
    /// model switch must reconcile `provider` to the explicit providerId so
    /// the next spawn tears down the old child and runs the new provider's
    /// binary (monorepo#882). Accidental provider drift from every other
    /// writer is still rejected by [`Store::update_agent_session`]'s
    /// immutability guard. Scoped to `workspace_id` (defense-in-depth).
    /// `NotFound` if the session is absent or the workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_session_model(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        model: &str,
        provider: Option<&str>,
        updated_at: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_agent_session_model(workspace_id, id, model, provider, updated_at).await)
    }

    /// [`Store::set_agent_session_model`] that also records whether the
    /// write is a manual choice (PROTOCOL §5.54 shared quota state): `Some`
    /// stores `manual_choice` (a fresh unique token) under
    /// [`MANUAL_CHOICE_METADATA_KEY`] in the SAME statement as the model and
    /// provider, `None` removes the key. A reader therefore always sees the
    /// token of exactly the write that set the selection it read.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_session_model_choice(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        model: &str,
        provider: Option<&str>,
        manual_choice: Option<&str>,
        updated_at: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_agent_session_model_choice(workspace_id, id, model, provider, manual_choice, updated_at).await)
    }

    /// Re-home a session onto another provider at turn start
    /// (intent-hq/intent#5737): a narrow write of `provider`, `model`,
    /// `reasoning_effort` (cleared — the old provider's effort vocabulary
    /// does not carry over) and `updated_at` only. The daemon-initiated
    /// sibling of [`Store::set_agent_session_model`] for a session whose
    /// provider was disabled in settings: like that writer it is allowed to
    /// change `provider` after first real use (the case
    /// [`Store::update_agent_session`]'s immutability guard rejects), and
    /// unlike it the model may be `None` (the target provider's CLI default).
    /// Compare-and-set on the `provider` column: the write lands only while
    /// the row still carries `expected_provider` (the value the caller read
    /// and found disabled; `None` matches a NULL column), so a concurrent
    /// `agent.setModel` that moved the session elsewhere between the
    /// caller's read and this write is never overwritten — the call then
    /// returns `Ok(false)` and mutates nothing. Scoped to `workspace_id`
    /// (defense-in-depth). `NotFound` if the session is absent or the
    /// workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn rehome_agent_session_provider(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected_provider: Option<&str>,
        provider: &str,
        model: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.rehome_agent_session_provider(workspace_id, id, expected_provider, provider, model, updated_at).await)
    }

    /// Move a session onto a backup provider profile after a quota failure
    /// (PROTOCOL §5.54 Backup failover): a narrow write of `provider` and
    /// `updated_at`, plus — when `metadata_key` is `Some((key, json))` —
    /// that one `metadata` key, in the same statement. The model id and reasoning effort carry over
    /// unchanged — a backup is a profile of the same base provider, so the
    /// write is what `agent.setModel` with the same model would persist.
    /// Like [`Store::rehome_agent_session_provider`] it may change `provider`
    /// after first real use, and it is a compare-and-set on the `provider`
    /// and `model` columns: a concurrent `agent.setModel` that moved the
    /// session — to another provider, or to another model on the same one —
    /// between the caller's read and this write is never overwritten
    /// (`Ok(false)`, nothing mutated), so the notice and `agent:updated`
    /// never name a stale model. With `yield_to_manual_choice` the write
    /// also requires that no manual choice token
    /// ([`MANUAL_CHOICE_METADATA_KEY`]) is pending: an automatic move made
    /// ahead of a turn never overrides a choice the user just saved, even
    /// one of the same model and provider. Scoped to `workspace_id`.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    #[expect(clippy::too_many_arguments)]
    pub async fn failover_agent_session_provider(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected_provider: &str,
        expected_model: Option<&str>,
        provider: &str,
        metadata_key: Option<(&str, &str)>,
        yield_to_manual_choice: bool,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.failover_agent_session_provider(workspace_id, id, expected_provider, expected_model, provider, metadata_key, yield_to_manual_choice, updated_at).await)
    }

    /// Remove the pending manual choice token ([`MANUAL_CHOICE_METADATA_KEY`])
    /// only while it is still `token` (compare-and-clear): a newer manual
    /// choice, which wrote a different token, is never cleared by a reader
    /// that saw an older one. `Ok(false)` when the token differs or the
    /// session is absent. `updated_at` is not touched (internal bookkeeping).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn take_agent_session_manual_choice(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        token: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.take_agent_session_manual_choice(workspace_id, id, token).await)
    }

    /// Set one JSON `metadata` key only while the session still carries
    /// `expected_provider` and `expected_model` (compare-and-set): daemon
    /// bookkeeping tied to an identity it observed never lands after a
    /// concurrent `agent.setModel` moved the session. `Ok(false)` on a
    /// mismatch; `NotFound` when the session is absent. `key` must be a
    /// trusted constant. With `yield_to_manual_choice` the write also does
    /// not land while a manual choice token ([`MANUAL_CHOICE_METADATA_KEY`])
    /// is pending: the caller's read predates that choice, whose selection
    /// can equal the one it read.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    #[expect(clippy::too_many_arguments)]
    pub async fn set_agent_session_metadata_key_json_if_identity(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected_provider: &str,
        expected_model: Option<&str>,
        key: &str,
        value: &str,
        yield_to_manual_choice: bool,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_agent_session_metadata_key_json_if_identity(workspace_id, id, expected_provider, expected_model, key, value, yield_to_manual_choice, updated_at).await)
    }

    /// Pin the provider of a legacy session — one whose `provider` column is
    /// NULL or blank — at turn start. Every create pins its provider, so a
    /// NULL column only survives on rows written before that rule; pinning it
    /// stops the session from following later `model.defaultProvider`
    /// changes. A narrow write of `provider` and `updated_at` only, and a
    /// compare-and-set on the column still being NULL/blank: a concurrent
    /// `agent.setModel` that pinned a provider first wins and the call
    /// returns `Ok(false)` without mutating anything. Scoped to
    /// `workspace_id` (defense-in-depth).
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn pin_agent_session_provider_if_null(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        provider: &str,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.pin_agent_session_provider_if_null(workspace_id, id, provider, updated_at).await)
    }

    /// Fill a session's `model` / `reasoning_effort` from the identity a turn
    /// actually ran under, only where the column is still NULL or blank (a
    /// legacy row, or a create that could not resolve them up front — a cold
    /// catalog cache, or an effort left to the provider). Values already set
    /// are never overwritten, so an `agent.setModel` / effort change racing
    /// the commit wins. `None` arguments leave their column alone. A filled
    /// effort is the provider's level for an Auto session, so it sets
    /// `reasoning_effort_auto` (reset on the next real model change by
    /// [`Store::set_agent_session_model`]). Returns whether any column
    /// changed. Scoped to `workspace_id`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn fill_agent_session_identity_if_null(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        model: Option<&str>,
        reasoning_effort: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.fill_agent_session_identity_if_null(workspace_id, id, model, reasoning_effort, updated_at).await)
    }

    /// Fill a NULL/blank `reasoning_effort` with the level the provider
    /// confirmed for a turn, marked Auto-pinned (`reasoning_effort_auto`),
    /// only while the row still carries the provider and model that turn
    /// started with (`expected_*`, `None` matching NULL). A concurrent
    /// `agent.setModel` / provider change that landed first therefore never
    /// inherits the old identity's level. Returns whether the fill landed.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn fill_agent_session_effort_if_identity(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        effort: &str,
        expected_provider: Option<&str>,
        expected_model: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.fill_agent_session_effort_if_identity(workspace_id, id, effort, expected_provider, expected_model, updated_at).await)
    }

    /// Persist the assembled system prompt (the spawn path): a narrow write
    /// of `system_prompt` only. The spawn path previously persisted its
    /// long-held session snapshot through the full-row
    /// [`Store::update_agent_session`], silently reverting a concurrent
    /// `agent.setModel` that landed between the spawn's session read and the
    /// prompt persist — the lost update behind the flaky respawn e2e
    /// (monorepo#1936). Unlike sibling narrow writers, this deliberately does
    /// NOT bump `updated_at`: that timestamp belongs to the concurrent
    /// `agent.setModel` write this call must not stomp. Scoped to
    /// `workspace_id` (defense-in-depth). `NotFound` if the session is absent
    /// or the workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_session_system_prompt(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        system_prompt: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_agent_session_system_prompt(workspace_id, id, system_prompt).await)
    }

    /// [`Store::set_agent_session_system_prompt`] that stores the prompt's
    /// per-section breakdown in the same write. `None` clears any stored
    /// breakdown, so one never outlives the prompt it describes.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the breakdown cannot be serialized or the database operation fails.
    pub async fn set_agent_session_system_prompt_with_breakdown(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        system_prompt: &str,
        breakdown: Option<&intent_core::prompt_breakdown::PromptBreakdown>,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_agent_session_system_prompt_with_breakdown(workspace_id, id, system_prompt, breakdown).await)
    }

    /// The stored prompt breakdown of a session, provided the stored
    /// `system_prompt` is still `system_prompt` (the prompt the caller read
    /// with the session row). One statement checks both, so a respawn
    /// landing between the caller's session read and this read never pairs
    /// an old prompt with a new breakdown. `None` when none was recorded,
    /// the prompt moved on, or the stored JSON no longer parses (a breakdown
    /// is display data and never fails a session read).
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist; `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_prompt_breakdown(
        &self,
        id: &AgentId,
        system_prompt: Option<&str>,
    ) -> Result<Option<intent_core::prompt_breakdown::PromptBreakdown>> {
        dispatch!(self, backend => backend.get_agent_session_prompt_breakdown(id, system_prompt).await)
    }

    /// Persist a metadata change: a narrow write of `metadata` and
    /// `updated_at` only. Callers that load a session via the summary
    /// projection (no `system_prompt` / `image_blocks` / `initial_message` —
    /// see [`SESSION_SUMMARY_COLUMNS`]) must
    /// use this instead of [`Store::update_agent_session`], whose full-row
    /// write would clear every column absent from the summary. Scoped to
    /// `workspace_id` (defense-in-depth). `NotFound` if the session is absent
    /// or the workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn update_agent_session_metadata(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        metadata: Option<&serde_json::Value>,
        updated_at: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.update_agent_session_metadata(workspace_id, id, metadata, updated_at).await)
    }

    /// Atomically set ONE key in `agent_session.metadata` in SQL (`json_set`),
    /// preserving every sibling key — unlike
    /// [`Store::update_agent_session_metadata`], whose whole-column replacement
    /// loses keys written concurrently by another metadata writer (e.g.
    /// `agent.dismissQuestions` racing `agent.markSeen`). A NULL column starts
    /// from `{}`; a non-object value (should one ever land there) is preserved
    /// under `priorNonObjectMetadata` (monorepo#751 review), matching the
    /// service-side defensive shape. `key` must be a trusted compile-time
    /// constant (it is spliced into the JSON path). `expected` is a three-way
    /// compare-and-set guard on the key's CURRENT value (same encoding as
    /// `stop_reason` on [`Store::set_agent_session_status`]): `None` writes
    /// unconditionally, `Some(None)` writes only when the key is absent,
    /// `Some(Some(v))` only when it currently equals `v`. Returns `Ok(false)`
    /// when the guard failed (the session exists but the key's value moved —
    /// callers re-read and retry); `NotFound` when the session is absent or
    /// the workspace does not match. `updated_at` is refreshed on a successful
    /// write only, and only when `Some`: `None` leaves the column untouched
    /// (same UPDATE, same guard) for writes that are bookkeeping rather than
    /// activity — the `agent.markSeen` seen marker, whose bump would move the
    /// derived workspace `lastActivity` (intent-hq/intent#1466).
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_session_metadata_key(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        key: &str,
        value: &str,
        expected: Option<Option<&str>>,
        updated_at: Option<&str>,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_agent_session_metadata_key(workspace_id, id, key, value, expected, updated_at).await)
    }

    /// Conditionally overwrite `key` with string `value` only if `key` is
    /// currently stored as a non-null, non-string JSON value (e.g. a malformed
    /// numeric/boolean/object marker). Returns `Ok(false)` if another writer
    /// already repaired or removed the key, so concurrent callers re-read and
    /// apply normal guarded CAS logic instead of overwriting a valid value.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_session_metadata_key_if_non_string(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        key: &str,
        value: &str,
        updated_at: Option<&str>,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_agent_session_metadata_key_if_non_string(workspace_id, id, key, value, updated_at).await)
    }

    /// Atomically read and remove one string-valued session metadata key:
    /// `Ok(Some(value))` for exactly one caller per stored value (the removal
    /// is CAS-guarded on the value just read, so two racing takers never both
    /// get it), `Ok(None)` when the key is absent, not a string, or was taken
    /// concurrently, or the session does not exist. `updated_at` is left
    /// untouched (bookkeeping, not activity). `key` must be a trusted
    /// compile-time constant.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn take_agent_session_metadata_key(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        key: &str,
    ) -> Result<Option<String>> {
        dispatch!(self, backend => backend.take_agent_session_metadata_key(workspace_id, id, key).await)
    }

    /// [`Store::set_agent_session_metadata_key`] for a JSON-typed value:
    /// `value` is a serialized JSON document (array/object/scalar) stored
    /// through `SQLite`'s `json(?)` so it lands as real JSON under the key —
    /// the string-binding sibling would store it as a JSON string literal.
    /// Unconditional (no CAS guard): callers serialize competing writers with
    /// a per-agent lock instead. Same NULL / non-object-column defenses and
    /// `NotFound` semantics; `key` must be a trusted compile-time constant.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the
    /// workspace; `Error::Internal` if the database operation fails (including
    /// a malformed `value` rejected by `json(?)`).
    pub async fn set_agent_session_metadata_key_json(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        key: &str,
        value: &str,
        updated_at: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_agent_session_metadata_key_json(workspace_id, id, key, value, updated_at).await)
    }

    /// CAS-set one session metadata key unless a later user row already
    /// answers `question_message_id`. The answer observation and marker write
    /// share one SQL statement, so a delayed marker set cannot resurrect a
    /// question after its tagged answer has committed.
    ///
    /// # Errors
    ///
    /// Returns an error when the update or session-existence query fails, or
    /// when the scoped agent session does not exist.
    pub async fn set_pending_questions_marker_if_unanswered(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected: Option<Option<&str>>,
        question: &AgentMessage,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_pending_questions_marker_if_unanswered(workspace_id, id, expected, question, updated_at, None).await)
    }

    /// [`Store::set_pending_questions_marker_if_unanswered`], appending the
    /// events `events` builds from whether the marker was written in the
    /// same transaction ([`TxEvents`]).
    ///
    /// # Errors
    ///
    /// As [`Store::set_pending_questions_marker_if_unanswered`], and the
    /// error of building or appending the events (nothing is written then).
    pub async fn set_pending_questions_marker_if_unanswered_with_events(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected: Option<Option<&str>>,
        question: &AgentMessage,
        updated_at: &str,
        events: TxEvents<'_, bool>,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_pending_questions_marker_if_unanswered(workspace_id, id, expected, question, updated_at, Some(&events)).await)
    }

    /// Read-modify-write of an agent session's metadata in one write
    /// transaction (under the tenant writer lock on Postgres): `edit` gets
    /// the stored metadata (`None` when the column is NULL) and returns the
    /// top-level keys to set and the events announcing them, or `None` to
    /// write nothing. The keys are set as
    /// [`Store::set_agent_session_metadata_key_json`] sets one (sibling keys
    /// kept; a non-object document is wrapped), and `updated_at` is stamped.
    /// With `after_commit`, the events are appended in the same transaction
    /// and handed to it once committed ([`TxEvents`]); without, they are
    /// only returned, for the caller to publish.
    ///
    /// Two processes editing one session's metadata therefore never lose
    /// each other's change (each `edit` sees the other's committed write),
    /// and their events' seq order is their commit order. `edit` runs inside
    /// the transaction: it must not wait or touch the store, and an error
    /// from it rolls back. Returns the edit made, `None` when `edit`
    /// declined.
    ///
    /// # Errors
    ///
    /// `Error::NotFound` if the agent session does not exist in the
    /// workspace; `edit`'s error; `Error::Internal` if the stored metadata
    /// is malformed JSON or the database operation fails.
    pub async fn edit_agent_session_metadata(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        updated_at: &str,
        edit: &(dyn Fn(Option<&serde_json::Value>) -> Result<Option<MetadataEdit>> + Send + Sync),
        after_commit: Option<std::sync::Arc<dyn crate::CommittedEvents>>,
    ) -> Result<Option<MetadataEdit>> {
        let build = |edit: &Option<MetadataEdit>| {
            Ok(edit.as_ref().map(|e| e.events.clone()).unwrap_or_default())
        };
        let events = after_commit.map(|after| TxEvents::new(&build, after));
        dispatch!(self, backend => backend.edit_agent_session_metadata(workspace_id, id, updated_at, edit, events.as_ref()).await)
    }

    /// Persist the runtime `status` + `is_active` transition for `agent_session`
    /// without touching the write-once `acp_session_id` / immutable `provider`
    /// (the broader [`Store::update_agent_session`] enforces those invariants).
    /// Drives the `pending → active → idle` lifecycle so a hydrated/reloaded
    /// chat reflects the live state (PROTOCOL §6.5 `agent:status-changed`).
    /// Scoped to `workspace_id` (defense-in-depth). `updated_at` is refreshed to
    /// the supplied timestamp. `NotFound` if the session is absent or the
    /// workspace does not match.
    ///
    /// `stop_reason`: `None` leaves the column untouched; `Some(None)` clears it
    /// to NULL; `Some(Some(reason))` sets the new value. This three-way encoding
    /// allows callers to set, clear, or leave unchanged across a status update.
    /// `stop_reason_timestamp` is coupled to `stop_reason`: setting a reason
    /// stamps the column with `updated_at`, clearing the reason clears it, and
    /// leaving the reason untouched leaves the timestamp untouched.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_session_status(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        status: AgentStatus,
        is_active: bool,
        updated_at: &str,
        stop_reason: Option<Option<String>>,
    ) -> Result<()> {
        self.set_agent_session_status_with_error_classification(
            workspace_id,
            id,
            status,
            is_active,
            updated_at,
            stop_reason,
            None,
            None,
        )
        .await
    }

    /// Variant of [`Self::set_agent_session_status`] that also stamps the
    /// structured terminal-failure classification (`stop_reason_error_code`,
    /// `stop_reason_provider_id`) alongside `stop_reason`.
    ///
    /// Coupling matches `stop_reason_timestamp`: `stop_reason = None` leaves
    /// all four columns untouched; `Some(None)` clears all four to `NULL`;
    /// `Some(Some(reason))` writes `error_code` (and `provider_id` only when
    /// `error_code` is `Some`), clearing both to `NULL` on unclassified errors.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    #[expect(clippy::too_many_arguments)]
    pub async fn set_agent_session_status_with_error_classification(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        status: AgentStatus,
        is_active: bool,
        updated_at: &str,
        stop_reason: Option<Option<String>>,
        error_code: Option<&str>,
        provider_id: Option<&str>,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_agent_session_status_with_error_classification(
            workspace_id,
            id,
            status,
            is_active,
            updated_at,
            stop_reason,
            error_code,
            provider_id,
        ).await)
    }

    /// Refresh `updated_at` to the current timestamp whenever a message is
    /// appended to an agent session (STAB-19 fix). The FE agent-card timestamp
    /// is derived from `agent_session.updated_at`, so bumping it on every message
    /// (both user and agent messages, including the dequeued-message path) ensures
    /// the UI reflects real activity, not just status transitions. Scoped to
    /// `workspace_id` (defense-in-depth guard — matches the pattern of
    /// `set_agent_session_status` and `update_agent_session`). `NotFound` if
    /// the session is absent or the workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn refresh_agent_session_timestamp(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        updated_at: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.refresh_agent_session_timestamp(workspace_id, id, updated_at).await)
    }

    /// Read `agent_session.retired_at` alone — the cheap inertness probe for
    /// paths that must not start a turn on a retired session (queue drain,
    /// retry) without hydrating a whole session row.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist; `Error::Internal` if the database operation fails.
    pub async fn get_agent_session_retired_at(&self, id: &AgentId) -> Result<Option<String>> {
        dispatch!(self, backend => backend.get_agent_session_retired_at(id).await)
    }

    /// Set or clear `agent_session.retired_at` (soft retire / restore).
    /// `Some(ts)` marks the session retired at `ts`; `None` restores it to
    /// active. `updated_at` is refreshed to the same instant so the FE card
    /// timestamp reflects the transition. Scoped to `workspace_id`
    /// (defense-in-depth guard — matches `refresh_agent_session_timestamp`).
    /// `NotFound` if the session is absent or the workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_session_retired_at(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        retired_at: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_agent_session_retired_at(workspace_id, id, retired_at, updated_at).await)
    }

    /// Atomically set `agent_session.retired_at` ONLY when the row is currently
    /// unretired (`retired_at IS NULL`) and its persisted `status` is NOT a
    /// running-turn status ([`AgentStatus::is_running_turn`]).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn set_agent_session_retired_at_if_idle(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        retired_at: &str,
        updated_at: &str,
    ) -> Result<RetireIfIdleOutcome> {
        dispatch!(self, backend => backend.set_agent_session_retired_at_if_idle(workspace_id, id, retired_at, updated_at).await)
    }

    /// Clear `completion_report` + `completion_report_timestamp` when a new turn
    /// begins for a delegated agent that previously called `report_to_parent`.
    /// Returns `true` if a report was present and cleared, `false` if no report
    /// was set (the common case — no write, no event). Scoped to `workspace_id`
    /// (defense-in-depth). `updated_at` is refreshed to the supplied timestamp.
    /// `NotFound` if the session is absent or the workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn clear_completion_report(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.clear_completion_report(workspace_id, id, updated_at).await)
    }

    /// Persist a pending attention request (`attention_request_kind` /
    /// `..._reason` / `..._timestamp`): a narrow write of the three attention
    /// columns plus `updated_at` (refreshed to `timestamp`). Together with
    /// [`Store::clear_attention_request`] this is the ONLY writer of the
    /// attention columns after insert — the full-row
    /// [`Store::update_agent_session`] deliberately excludes them so a stale
    /// in-memory session persisted mid-race can neither resurrect a cleared
    /// request nor clobber a fresh one. Scoped to `workspace_id`
    /// (defense-in-depth). `NotFound` if the session is absent or the
    /// workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_attention_request(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        kind: &str,
        reason: &str,
        timestamp: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_attention_request(workspace_id, id, kind, reason, timestamp).await)
    }

    /// Clear the pending attention request (`attention_request_kind` /
    /// `..._reason` / `..._timestamp`) when the agent next receives a message.
    /// Returns `true` if a request was present and cleared, `false` if none
    /// was set (the common case — no write, no event). Scoped to
    /// `workspace_id` (defense-in-depth); `updated_at` is refreshed to the
    /// supplied timestamp. `NotFound` if the session is absent or the
    /// workspace does not match. Mirrors [`Store::clear_completion_report`].
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn clear_attention_request(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.clear_attention_request(workspace_id, id, updated_at, None).await)
    }

    /// [`Store::clear_attention_request`], appending the events `events`
    /// builds from whether a request was cleared in the same transaction
    /// ([`TxEvents`]).
    ///
    /// # Errors
    ///
    /// As [`Store::clear_attention_request`], and the error of building or
    /// appending the events (nothing is cleared then).
    pub async fn clear_attention_request_with_events(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        updated_at: &str,
        events: TxEvents<'_, bool>,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.clear_attention_request(workspace_id, id, updated_at, Some(&events)).await)
    }

    /// Clear only the blocker observed by the resolver. A replacement request
    /// (including a discussion) survives this conditional write.
    ///
    /// # Errors
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn clear_blocker_request_if_matches(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        reason: &str,
        timestamp: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.clear_blocker_request_if_matches(workspace_id, id, reason, timestamp, updated_at, None).await)
    }

    /// [`Store::clear_blocker_request_if_matches`], appending the events
    /// `events` builds from whether the blocker was cleared in the same
    /// transaction ([`TxEvents`]).
    ///
    /// # Errors
    ///
    /// As [`Store::clear_blocker_request_if_matches`], and the error of
    /// building or appending the events (nothing is cleared then).
    pub async fn clear_blocker_request_if_matches_with_events(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        reason: &str,
        timestamp: Option<&str>,
        updated_at: &str,
        events: TxEvents<'_, bool>,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.clear_blocker_request_if_matches(workspace_id, id, reason, timestamp, updated_at, Some(&events)).await)
    }

    /// Surface the attention request raised at `timestamp`: one write
    /// transaction reads the session's pending request (under the tenant
    /// writer lock on Postgres) and appends the events `events` builds from
    /// its [`AttentionRequestState`], so a clear or a newer raise in any
    /// process commits wholly before or after them. Returns that state.
    ///
    /// # Errors
    ///
    /// `Error::NotFound` if the agent session does not exist in the
    /// workspace; the error of building or appending the events;
    /// `Error::Internal` if the database operation fails.
    pub async fn surface_attention_request(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        timestamp: &str,
        events: TxEvents<'_, AttentionRequestState>,
    ) -> Result<AttentionRequestState> {
        dispatch!(self, backend => backend.surface_attention_request(workspace_id, id, timestamp, &events).await)
    }

    /// Replace the session's `effort_levels` wholesale (PROTOCOL §5.5,
    /// Option C): the levels the provider's `thought_level` option advertised
    /// at session open, `None` when it advertised none. Returns `true` when
    /// the stored value actually changed — the write is guarded by an
    /// `IS NOT` comparison against the deterministic JSON encoding, so an
    /// unchanged set is a no-op (no write, no `updated_at` bump, no event
    /// from the caller). The ONLY post-insert mutator of the column (the
    /// full-row [`Store::update_agent_session`] deliberately excludes it).
    /// `NotFound` if the session is absent or the workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_agent_effort_levels(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        levels: Option<&[String]>,
        updated_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_agent_effort_levels(workspace_id, id, levels, updated_at).await)
    }

    /// Reset all `is_active=1` rows to `is_active=0` unconditionally (Wave B
    /// post-restart recovery). ACP sessions are process-local and cannot survive
    /// a daemon restart, so any `is_active=1` flag after boot is stale. Called
    /// early in startup (before listeners) to ensure no races with live turn
    /// spawns. Returns the count of rows reset.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn reset_all_active_flags(&self) -> Result<usize> {
        dispatch!(self, backend => backend.reset_all_active_flags().await)
    }

    /// Set `acp_session_id` write-once (the provider `session:created` path).
    /// Scoped to `workspace_id` (defense-in-depth). Errors if it is already set
    /// to a different value (§9.5). `NotFound` if the session is absent or the
    /// workspace does not match.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist in the workspace; `Error::Internal` if the database operation fails.
    pub async fn set_acp_session_id(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        acp_session_id: &str,
    ) -> Result<()> {
        dispatch!(self, backend => backend.set_acp_session_id(workspace_id, id, acp_session_id).await)
    }

    /// Compare-and-swap `acp_session_id` on the resume-impossible fallback: swap
    /// the stored id for `new_acp_session_id` ONLY when it currently equals
    /// `expected_old` (the id we just failed to `session/load`). If it has since
    /// diverged — e.g. a concurrent recreate already swapped it — the stored
    /// value is left untouched and returned, so the canonical id is never
    /// clobbered. Scoped to `workspace_id` (defense-in-depth). Returns the
    /// canonical id after the operation. Unlike [`Store::set_acp_session_id`]
    /// (strict write-once for the first set), this is the ONLY relaxation,
    /// scoped to the fallback (§6.5). `NotFound` if the session is absent or
    /// the workspace does not match.
    ///
    /// Both branches that write a new id also fold the current cumulative
    /// `token_usage` snapshot into `token_usage_baseline` and clear the
    /// snapshot, atomically with the id swap (see [`Store::write_acp_session_id`],
    /// monorepo#737): the recreated ACP session restarts its cumulative counts
    /// from zero, so the old session's totals must be banked first. The
    /// CAS-loss (diverged) branch writes nothing and therefore never folds;
    /// the CAS predicate is re-checked inside the write transaction, so a
    /// swap that races between this read and the write also loses cleanly.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the agent session does not exist or belongs to a different workspace; `Error::Internal` if the transactional read or write fails.
    pub async fn replace_acp_session_id(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected_old: &str,
        new_acp_session_id: &str,
    ) -> Result<String> {
        dispatch!(self, backend => backend.replace_acp_session_id(workspace_id, id, expected_old, new_acp_session_id).await)
    }

    /// Delete an agent session and its message log (the `agent_message` rows
    /// cascade). Scoped to `workspace_id` (defense-in-depth). Returns whether a
    /// row was removed (`agent.delete`, §5.5).
    ///
    /// A large history makes the single cascading `DELETE FROM agent_session`
    /// hold the write lock for the whole sweep (intent-hq/intent#3827), so the
    /// heavy children are pre-deleted in bounded batches first: payload rows
    /// (including pre-staged orphans, 0109) then `agent_message` rows, each
    /// batch its own short write transaction with a yield in between so other
    /// writers interleave. The final `agent_session` delete then cascades only
    /// the (small) remainder written concurrently mid-sweep. A crash mid-sweep
    /// leaves a consistent DB: the session row still exists with a truncated
    /// log, and a retried delete drains the remainder.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn delete_agent_session(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.delete_agent_session(workspace_id, id).await)
    }
}

impl crate::SqliteStore {
    pub async fn insert_agent_session(&self, s: &impl FullAgentSessionRow) -> Result<()> {
        self.insert_agent_session_with_task_graph(s, false).await
    }

    pub async fn insert_agent_session_with_task_graph(
        &self,
        s: &impl FullAgentSessionRow,
        task_graph_enabled: bool,
    ) -> Result<()> {
        self.insert_agent_session_with_preferences(s, task_graph_enabled, false)
            .await
    }

    pub async fn insert_agent_session_with_preferences(
        &self,
        s: &impl FullAgentSessionRow,
        task_graph_enabled: bool,
        remember_specialist: bool,
    ) -> Result<()> {
        let s = s.full_row();
        let mut lifecycle = self.repository_lifecycle_write().await?;
        lifecycle.begin(&[crate::RepositoryLifecycleKey::Agent(s.id.clone())])?;
        // One transaction: the session row and its stored prompt
        // (`agent_session_prompt`) land together.
        let mut tx = self
            .write_pool()
            .begin()
            .await
            .map_err(|e| Error::Internal(format!("begin agent create: {e}")))?;
        let sql = session_insert_sql();
        bind_session_insert(
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str())),
            s,
            task_graph_enabled,
        )?
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            if e.as_database_error()
                .is_some_and(sqlx::error::DatabaseError::is_unique_violation)
            {
                // Agent ids are server-minted (`agent-{uuid}`), so a
                // UNIQUE(id) violation is a server-side anomaly, not a
                // client params error.
                Error::Internal(format!(
                    "server-minted agent id {} collided with an existing session",
                    s.id
                ))
            } else {
                Error::Internal(format!("insert agent session failed: {e}"))
            }
        })?;
        write_session_prompt(&mut tx, &s.id.0, s.system_prompt.as_deref()).await?;
        if remember_specialist {
            crate::settings_repo::remember_agent_specialist(&mut tx, s).await?;
        }
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("commit agent create: {e}")))?;
        lifecycle.settle_after_retirement().await?;
        Ok(())
    }

    pub async fn insert_agent_session_with_messages(
        &self,
        s: &impl FullAgentSessionRow,
        messages: &[ReplaceMessage<'_>],
    ) -> Result<()> {
        let s = s.full_row();
        let pool = self.write_pool();
        // Clone messages into owned data for the retry closure.
        let owned_messages: Vec<OwnedBatchMessage> = messages
            .iter()
            .map(|m| {
                (
                    m.role.to_string(),
                    m.content.clone(),
                    m.metadata.cloned(),
                    m.created_at.to_string(),
                )
            })
            .collect();
        // Payload extraction + thumbnail generation (CPU-bound work) runs
        // BEFORE the write transaction opens — never inside it or the retry
        // closure.
        let prepared = batch_content_cols_and_payload_rows(&owned_messages).await?;

        let mut lifecycle = self.repository_lifecycle_write().await?;
        lifecycle.begin(&[crate::RepositoryLifecycleKey::Agent(s.id.clone())])?;
        let result = crate::with_write_txn_retry(|| async {
            let mut tx = pool.begin().await.map_err(|e| {
                Error::Internal(format!("insert session with messages begin failed: {e}"))
            })?;
            let session_sql = session_insert_sql();
            bind_session_insert(
                sqlx::query(sqlx::AssertSqlSafe(session_sql.as_str())),
                s,
                false,
            )?
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("insert agent session failed: {e}")))?;
            write_session_prompt(&mut tx, &s.id.0, s.system_prompt.as_deref()).await?;
            let (import_model, _) = normalize_compound_model(s.model.clone(), s.provider.clone());
            let import_model = import_model.unwrap_or_else(|| "unknown".to_string());
            let insert_sql = format!(
                "INSERT INTO agent_message ({MESSAGE_INSERT_COLUMNS}, usage_model, usage_origin) \
                 VALUES (?,?,?,?,?,?,?,?,?)"
            );
            let mut human_messages = 0_i64;
            let mut agent_messages = 0_i64;
            let mut last_message_id: Option<String> = None;
            for (idx, (role, msg_content, metadata, created_at)) in
                owned_messages.iter().enumerate()
            {
                let seq = i64::try_from(idx).unwrap_or(i64::MAX);
                let PreparedContent {
                    content_json,
                    payload_rows,
                    ..
                } = &prepared[idx];
                let metadata_json = match metadata {
                    Some(md) => Some(serde_json::to_string(md).map_err(|e| {
                        Error::Internal(format!("encode message metadata failed: {e}"))
                    })?),
                    None => None,
                };
                let id = Uuid::now_v7().to_string();
                if role == "user" || role == "assistant" {
                    last_message_id = Some(id.clone());
                }
                let origin = inferred_import_origin(role, metadata.as_ref());
                match origin {
                    UsageMessageOrigin::Human => human_messages += 1,
                    UsageMessageOrigin::Agent => agent_messages += 1,
                    UsageMessageOrigin::Excluded => {}
                }
                sqlx::query(sqlx::AssertSqlSafe(insert_sql.as_str()))
                    .bind(&id)
                    .bind(&s.id.0)
                    .bind(seq)
                    .bind(role)
                    .bind(content_json)
                    .bind(metadata_json.as_deref())
                    .bind(created_at)
                    .bind(&import_model)
                    .bind(origin.as_db())
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| Error::Internal(format!("append agent message failed: {e}")))?;
                insert_payload_rows(&mut tx, &id, &s.id.0, payload_rows).await?;
                let timeline_meta = intent_core::condensed_timeline::classify_message_for_timeline(
                    &s.id,
                    seq,
                    &id,
                    role,
                    msg_content,
                    metadata.as_ref(),
                    created_at,
                    s.parent_agent_id.as_ref().map(|p| p.0.as_str()),
                );
                crate::timeline_meta_repo::upsert_timeline_meta_sqlite_tx(
                    &mut tx,
                    &timeline_meta,
                    msg_content,
                )
                .await?;
            }
            if human_messages != 0 || agent_messages != 0 {
                sqlx::query(
                    "INSERT INTO agent_usage_cell \
                     (agent_id, model, human_messages, agent_messages) VALUES (?, ?, ?, ?) \
                     ON CONFLICT(agent_id, model) DO UPDATE SET \
                     human_messages=excluded.human_messages, \
                     agent_messages=excluded.agent_messages",
                )
                .bind(&s.id.0)
                .bind(&import_model)
                .bind(human_messages)
                .bind(agent_messages)
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    Error::Internal(format!("materialize imported usage counts failed: {e}"))
                })?;
            }
            let (assistant_preview, user_preview, last_message_role, last_tool_use) =
                batch_preview_col_values(&owned_messages)?;
            sqlx::query(
                "UPDATE agent_session SET last_assistant_preview = ?, last_user_preview = ?, \
                 last_message_role = ?, last_message_id = ?, last_tool_use_preview = ? \
                 WHERE id = ?",
            )
            .bind(assistant_preview.as_deref())
            .bind(user_preview.as_deref())
            .bind(last_message_role.as_deref())
            .bind(last_message_id.as_deref())
            .bind(last_tool_use.as_deref())
            .bind(&s.id.0)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("update session message previews failed: {e}")))?;
            tx.commit().await.map_err(|e| {
                Error::Internal(format!("insert session with messages commit failed: {e}"))
            })?;
            Ok(())
        })
        .await;
        lifecycle.finish(result).await
    }

    pub async fn get_agent_session_with_transcript(&self, id: &AgentId) -> Result<AgentSession> {
        let sql = format!("SELECT {SESSION_COLUMNS} FROM {SESSION_FROM} WHERE id = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get agent session failed: {e}")))?;
        match row {
            Some(r) => {
                let mut session = map_session_row(&r)?;
                session.messages = self.get_agent_messages(id, None).await?;
                Ok(session)
            }
            None => Err(Error::NotFound(format!("agent session {id}"))),
        }
    }

    pub async fn get_agent_session_without_messages(&self, id: &AgentId) -> Result<AgentSession> {
        let sql = format!("SELECT {SESSION_COLUMNS} FROM {SESSION_FROM} WHERE id = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get agent session failed: {e}")))?;
        match row {
            Some(r) => map_session_row(&r),
            None => Err(Error::NotFound(format!("agent session {id}"))),
        }
    }

    pub async fn get_agent_session_summary(&self, id: &AgentId) -> Result<AgentSessionSummary> {
        let sql = format!("SELECT {SESSION_SUMMARY_COLUMNS} FROM agent_session WHERE id = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get agent session summary failed: {e}")))?;
        match row {
            Some(r) => map_session_summary_row(&r),
            None => Err(Error::NotFound(format!("agent session {id}"))),
        }
    }

    pub async fn get_agent_statuses(&self, ids: &[AgentId]) -> Result<Vec<(AgentId, AgentStatus)>> {
        const IDS_PER_STATEMENT: usize = 32_000;
        let mut out = Vec::with_capacity(ids.len());
        for chunk in ids.chunks(IDS_PER_STATEMENT) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!("SELECT id, status FROM agent_session WHERE id IN ({placeholders})");
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
            for id in chunk {
                query = query.bind(&id.0);
            }
            let rows = query
                .fetch_all(self.read_pool())
                .await
                .map_err(|e| Error::Internal(format!("get agent statuses failed: {e}")))?;
            for row in &rows {
                let id: String = row.get("id");
                match enum_from_db::<AgentStatus>(&row.get::<String, _>("status")) {
                    Ok(status) => out.push((AgentId(id), status)),
                    Err(e) => {
                        tracing::warn!(
                            agent = %id,
                            error = %e,
                            "decode agent status failed; omitting agent from status batch"
                        );
                    }
                }
            }
        }
        Ok(out)
    }

    pub async fn get_agent_session_task_graph_enabled(&self, id: &AgentId) -> Result<bool> {
        sqlx::query_scalar::<_, i64>(
            "SELECT COALESCE(harness_features ->> '$.taskGraph', task_graph_enabled) \
             FROM agent_session WHERE id = ?",
        )
        .bind(&id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get agent taskGraph snapshot failed: {e}")))?
        .map(|value| value != 0)
        .ok_or_else(|| Error::NotFound(format!("agent session {id}")))
    }

    pub async fn materialize_agent_session_harness_features(
        &self,
        id: &AgentId,
        snapshot: &serde_json::Value,
    ) -> Result<Option<serde_json::Value>> {
        let encoded = serde_json::to_string(snapshot)
            .map_err(|e| Error::Internal(format!("encode agentFeatures snapshot failed: {e}")))?;
        sqlx::query(
            "UPDATE agent_session SET harness_features = ? \
             WHERE id = ? AND harness_features IS NULL",
        )
        .bind(&encoded)
        .bind(&id.0)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("materialize harness_features failed: {e}")))?;
        let raw = sqlx::query_scalar::<_, Option<String>>(
            "SELECT harness_features FROM agent_session WHERE id = ?",
        )
        .bind(&id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("read back harness_features failed: {e}")))?
        .ok_or_else(|| Error::NotFound(format!("agent session {id}")))?;
        json_col_from_db(raw, "harness_features")
    }

    pub async fn get_agent_session_status(&self, id: &AgentId) -> Result<AgentStatus> {
        let row = sqlx::query("SELECT status FROM agent_session WHERE id = ?")
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get agent session status failed: {e}")))?;
        match row {
            Some(r) => enum_from_db::<AgentStatus>(&r.get::<String, _>("status")),
            None => Err(Error::NotFound(format!("agent session {id}"))),
        }
    }

    pub async fn get_agent_session_updated_at(&self, id: &AgentId) -> Result<String> {
        let row = sqlx::query("SELECT updated_at FROM agent_session WHERE id = ?")
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get agent session updated_at failed: {e}")))?;
        match row {
            Some(r) => Ok(r.get("updated_at")),
            None => Err(Error::NotFound(format!("agent session {id}"))),
        }
    }

    pub async fn get_agent_session_updated_at_batch(
        &self,
        ids: &[AgentId],
    ) -> Result<std::collections::HashMap<AgentId, String>> {
        const IDS_PER_STATEMENT: usize = 32_000;
        let mut out = std::collections::HashMap::with_capacity(ids.len());
        for chunk in ids.chunks(IDS_PER_STATEMENT) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql =
                format!("SELECT id, updated_at FROM agent_session WHERE id IN ({placeholders})");
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
            for id in chunk {
                query = query.bind(&id.0);
            }
            let rows = query.fetch_all(self.read_pool()).await.map_err(|e| {
                Error::Internal(format!("get agent session updated_at batch failed: {e}"))
            })?;
            for row in &rows {
                out.insert(AgentId(row.get::<String, _>("id")), row.get("updated_at"));
            }
        }
        Ok(out)
    }

    pub async fn get_agent_session_name(&self, id: &AgentId) -> Result<Option<String>> {
        let row = sqlx::query("SELECT name FROM agent_session WHERE id = ?")
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get agent session name failed: {e}")))?;
        Ok(row.map(|r| r.get::<String, _>("name")))
    }

    pub async fn list_agent_sessions_with_transcripts(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<AgentSession>> {
        let sql = format!(
            "SELECT {SESSION_COLUMNS} FROM {SESSION_FROM} WHERE workspace_id = ? ORDER BY created_at"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list agent sessions failed: {e}")))?;
        let mut sessions = Vec::with_capacity(rows.len());
        for r in &rows {
            let mut session = map_session_row(r)?;
            session.messages = self.get_agent_messages(&session.id, None).await?;
            sessions.push(session);
        }
        Ok(sessions)
    }

    pub async fn list_agent_session_summaries(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<AgentSessionSummary>> {
        let sql = format!(
            "SELECT {SESSION_SUMMARY_COLUMNS} FROM agent_session WHERE workspace_id = ? ORDER BY created_at"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list agent session summaries failed: {e}")))?;
        rows.iter().map(map_session_summary_row).collect()
    }

    pub async fn list_agent_session_summaries_by_workspace(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<std::collections::HashMap<WorkspaceId, Vec<AgentSessionSummary>>> {
        if workspace_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let placeholders = vec!["?"; workspace_ids.len()].join(",");
        let columns = list_card_summary_columns();
        let sql = format!(
            "SELECT {columns} FROM agent_session \
             WHERE workspace_id IN ({placeholders}) ORDER BY workspace_id, created_at"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
        for id in workspace_ids {
            query = query.bind(&id.0);
        }
        let rows = query.fetch_all(self.read_pool()).await.map_err(|e| {
            Error::Internal(format!("batch list agent session summaries failed: {e}"))
        })?;
        let mut out = std::collections::HashMap::new();
        for row in &rows {
            let session = map_session_summary_row(row)?;
            out.entry(session.workspace_id.clone())
                .or_insert_with(Vec::new)
                .push(session);
        }
        Ok(out)
    }

    pub async fn list_active_agent_session_summaries(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<AgentSessionSummary>> {
        let sql = format!(
            "SELECT {SESSION_SUMMARY_COLUMNS} FROM agent_session \
             WHERE workspace_id = ? AND retired_at IS NULL ORDER BY created_at"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| {
                Error::Internal(format!("list active agent session summaries failed: {e}"))
            })?;
        rows.iter().map(map_session_summary_row).collect()
    }

    pub async fn list_retired_agent_session_summaries(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<AgentSessionSummary>> {
        let sql = format!(
            "SELECT {SESSION_SUMMARY_COLUMNS} FROM agent_session \
             WHERE workspace_id = ? AND retired_at IS NOT NULL ORDER BY created_at"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| {
                Error::Internal(format!("list retired agent session summaries failed: {e}"))
            })?;
        rows.iter().map(map_session_summary_row).collect()
    }

    pub async fn count_retired_agent_sessions(&self, workspace_id: &WorkspaceId) -> Result<u64> {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM agent_session \
             WHERE workspace_id = ? AND retired_at IS NOT NULL",
        )
        .bind(&workspace_id.0)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("count retired agent sessions failed: {e}")))?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    pub async fn list_scoped_agent_session_summaries(
        &self,
        workspace_id: &WorkspaceId,
        scope: &AgentListRowScope,
    ) -> Result<Vec<AgentSessionSummary>> {
        let sql = scoped_session_summaries_sql(scope);
        let (_, extra_bind) = scope_predicate(scope);
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).bind(&workspace_id.0);
        if let Some(bind) = extra_bind {
            query = query.bind(bind);
        }
        let rows = query.fetch_all(self.read_pool()).await.map_err(|e| {
            Error::Internal(format!("list scoped agent session summaries failed: {e}"))
        })?;
        rows.iter().map(map_session_summary_row).collect()
    }

    pub async fn count_agent_sessions_by_scope(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<AgentScopeCounts> {
        let row = sqlx::query(scope_counts_sql())
            .bind(&workspace_id.0)
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("count agent sessions by scope failed: {e}")))?;
        let count = |col: &str| -> u64 { u64::try_from(row.get::<i64, _>(col)).unwrap_or(0) };
        Ok(AgentScopeCounts {
            top_level: count("top_level"),
            delegated: count("delegated"),
            background: count("background"),
        })
    }

    pub async fn count_delegated_agent_sessions_by_parent(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<AgentDelegatedCounts> {
        let sql = delegated_counts_sql();
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| {
                Error::Internal(format!(
                    "count delegated agent sessions by parent failed: {e}"
                ))
            })?;
        let mut counts = AgentDelegatedCounts::default();
        for row in &rows {
            let count = |col: &str| -> u64 { u64::try_from(row.get::<i64, _>(col)).unwrap_or(0) };
            let parent = AgentId::from(row.get::<String, _>("parent_agent_id"));
            let entry = AgentParentDelegatedCounts {
                total: count("total"),
                running: count("running"),
            };
            counts.running += entry.running;
            if row.get::<i64, _>("orphaned") != 0 {
                counts.orphaned.total += entry.total;
                counts.orphaned.running += entry.running;
            }
            counts.by_parent.insert(parent, entry);
        }
        Ok(counts)
    }

    pub async fn get_agent_session_message_stats(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<std::collections::HashMap<String, (u64, bool, u64)>> {
        let rows = sqlx::query(SESSION_MESSAGE_STATS_SQL)
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get agent session message stats failed: {e}")))?;
        let mut stats = std::collections::HashMap::with_capacity(rows.len());
        for row in rows {
            let agent_id: String = row.get("agent_id");
            let message_count: i64 = row.get("message_count");
            let assistant_count: i64 = row.get("assistant_message_count");
            let conversation_bytes: i64 = row.get("conversation_bytes");
            stats.insert(
                agent_id,
                (
                    message_count.max(0).cast_unsigned(),
                    assistant_count > 0,
                    conversation_bytes.max(0).cast_unsigned(),
                ),
            );
        }
        Ok(stats)
    }

    pub async fn get_agent_session_message_projections(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<std::collections::HashMap<String, SessionMessageProjection>> {
        self.session_message_projections(workspace_id, "", None)
            .await
    }

    pub async fn get_active_agent_session_message_projections(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<std::collections::HashMap<String, SessionMessageProjection>> {
        self.session_message_projections(workspace_id, " AND s.retired_at IS NULL", None)
            .await
    }

    pub async fn get_retired_agent_session_message_projections(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<std::collections::HashMap<String, SessionMessageProjection>> {
        self.session_message_projections(workspace_id, " AND s.retired_at IS NOT NULL", None)
            .await
    }

    pub async fn get_scoped_agent_session_message_projections(
        &self,
        workspace_id: &WorkspaceId,
        scope: &AgentListRowScope,
    ) -> Result<std::collections::HashMap<String, SessionMessageProjection>> {
        let (predicate, extra_bind) = scope_predicate(scope);
        self.session_message_projections(workspace_id, predicate, extra_bind)
            .await
    }

    /// Shared body of the workspace projection reads; `filter` is one of the
    /// compile-time SQL fragments above (never caller input) and
    /// `extra_bind` its optional second positional bind.
    async fn session_message_projections(
        &self,
        workspace_id: &WorkspaceId,
        filter: &str,
        extra_bind: Option<&str>,
    ) -> Result<std::collections::HashMap<String, SessionMessageProjection>> {
        let sql = session_message_projections_sql(filter);
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).bind(&workspace_id.0);
        if let Some(bind) = extra_bind {
            query = query.bind(bind);
        }
        let rows = query
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("session message projections failed: {e}")))?;
        let mut projections = std::collections::HashMap::with_capacity(rows.len());
        for row in &rows {
            let agent_id: String = row.get("agent_id");
            let message_count: i64 = row.get("message_count");
            projections.insert(
                agent_id,
                SessionMessageProjection {
                    message_count: message_count.max(0).cast_unsigned(),
                    last_assistant_text_blocks: decode_preview_col(
                        row.get("last_assistant_preview"),
                    ),
                    last_user_text_blocks: decode_preview_col(row.get("last_user_preview")),
                    last_message_role: row.get("last_message_role"),
                    last_message_id: row.get("last_message_id"),
                    last_tool_use: decode_last_tool_use_col(row.get("last_tool_use_preview")),
                },
            );
        }
        Ok(projections)
    }

    pub async fn get_agent_session_message_projection(
        &self,
        agent_id: &AgentId,
    ) -> Result<SessionMessageProjection> {
        let Some(row) = sqlx::query(SESSION_MESSAGE_PROJECTION_SQL)
            .bind(&agent_id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("session message projection failed: {e}")))?
        else {
            return Ok(SessionMessageProjection::default());
        };
        let message_count: i64 = row.get("message_count");
        Ok(SessionMessageProjection {
            message_count: message_count.max(0).cast_unsigned(),
            last_assistant_text_blocks: decode_preview_col(row.get("last_assistant_preview")),
            last_user_text_blocks: decode_preview_col(row.get("last_user_preview")),
            last_message_role: row.get("last_message_role"),
            last_message_id: row.get("last_message_id"),
            last_tool_use: decode_last_tool_use_col(row.get("last_tool_use_preview")),
        })
    }

    pub async fn get_workspace_message_watermark(&self, workspace_id: &WorkspaceId) -> Result<u64> {
        let sql = r"
            SELECT COUNT(*) as count
            FROM agent_message
            WHERE agent_id IN (
                SELECT id FROM agent_session WHERE workspace_id = ?
            )
        ";
        let row = sqlx::query(sql)
            .bind(&workspace_id.0)
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get workspace message watermark failed: {e}")))?;
        let count: i64 = row.get("count");
        Ok(count.cast_unsigned())
    }

    pub async fn workspace_has_unread_top_level_session(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<bool> {
        let sql = unread_workspace_probe_sql();
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&workspace_id.0)
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("workspace unread probe failed: {e}")))?;
        Ok(col::<i64>(&row, "unread")? != 0)
    }

    pub async fn workspaces_with_unread_top_level_sessions(
        &self,
    ) -> Result<std::collections::HashSet<String>> {
        let sql = unread_workspaces_batch_sql();
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("batch workspace unread probe failed: {e}")))?;
        rows.iter()
            .map(|r| col::<String>(r, "workspace_id"))
            .collect()
    }

    pub async fn workspaces_with_unread_top_level_sessions_by_workspace(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<std::collections::HashSet<WorkspaceId>> {
        if workspace_ids.is_empty() {
            return Ok(std::collections::HashSet::new());
        }
        let placeholders = vec!["?"; workspace_ids.len()].join(",");
        let sql = format!(
            "SELECT DISTINCT workspace_id \
             FROM agent_session INDEXED BY {UNREAD_TOP_LEVEL_SESSION_INDEX} \
             WHERE workspace_id IN ({placeholders}) AND {UNREAD_TOP_LEVEL_SESSION_PREDICATE}"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
        for id in workspace_ids {
            query = query.bind(&id.0);
        }
        let rows = query.fetch_all(self.read_pool()).await.map_err(|e| {
            Error::Internal(format!("scoped batch workspace unread probe failed: {e}"))
        })?;
        rows.iter()
            .map(|row| Ok(WorkspaceId(col(row, "workspace_id")?)))
            .collect()
    }

    pub async fn list_legacy_question_tail_candidates_by_workspace(
        &self,
        workspace_ids: &[WorkspaceId],
    ) -> Result<Vec<(AgentId, String, String, serde_json::Value)>> {
        if workspace_ids.is_empty() {
            return Ok(Vec::new());
        }
        let sql = legacy_question_tail_candidates_sql(workspace_ids.len());
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
        for id in workspace_ids {
            query = query.bind(&id.0);
        }
        let rows = query
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("batch legacy question tail read failed: {e}")))?;
        rows.iter()
            .map(|row| {
                let raw: String = col(row, "content")?;
                let content = serde_json::from_str(&raw).map_err(|e| {
                    Error::Internal(format!("decode legacy question tail content failed: {e}"))
                })?;
                Ok((
                    AgentId(col(row, "agent_id")?),
                    col(row, "message_id")?,
                    col(row, "role")?,
                    content,
                ))
            })
            .collect()
    }

    pub async fn list_top_level_sessions_with_unseen_last_message(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<(String, String)>> {
        // Deliberately NOT `UNREAD_TOP_LEVEL_SESSION_PREDICATE` / the partial
        // covering index: this query drops the `last_message_role =
        // 'assistant'` term (markSeen must advance user-last sessions too),
        // so `idx_agent_session_unread_top_level`'s WHERE does not cover its
        // rows — an `INDEXED BY` here would fail to plan. Per-workspace and
        // rare (markSeen), so the plain `json_extract` spelling is fine.
        let rows = sqlx::query(UNSEEN_TOP_LEVEL_SESSIONS_SQL)
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list unseen top-level sessions failed: {e}")))?;
        rows.iter()
            .map(|r| {
                Ok((
                    col::<String>(r, "id")?,
                    col::<String>(r, "last_message_id")?,
                ))
            })
            .collect()
    }

    pub async fn set_agent_session_token_usage(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        snapshot: &TokenUsageTotals,
    ) -> Result<()> {
        let json = serde_json::to_string(snapshot)
            .map_err(|e| Error::Internal(format!("encode session token_usage failed: {e}")))?;
        let pool = self.write_pool();
        crate::with_write_txn_retry(|| async {
            let mut tx = pool
                .begin()
                .await
                .map_err(|e| Error::Internal(format!("set token usage begin failed: {e}")))?;
            let row = sqlx::query(
            "SELECT COALESCE(NULLIF(resolved_model,''), NULLIF(model,''), 'unknown') AS model, \
                    token_usage, token_usage_baseline \
                 FROM agent_session WHERE id=? AND workspace_id=?",
            )
            .bind(&id.0)
            .bind(&workspace_id.0)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("read prior token usage failed: {e}")))?
            .ok_or_else(|| Error::NotFound(format!("agent session {id}")))?;
            let model: String = row.get("model");
            let previous = row
                .get::<Option<String>, _>("token_usage")
                .and_then(|raw| serde_json::from_str::<TokenUsageTotals>(&raw).ok())
                .unwrap_or_default();
            let baseline = row
                .get::<Option<String>, _>("token_usage_baseline")
                .and_then(|raw| serde_json::from_str::<TokenUsageTotals>(&raw).ok());
            let has_materialized_totals = sqlx::query_scalar::<_, i64>(
                "SELECT EXISTS(SELECT 1 FROM agent_usage_cell WHERE agent_id=? AND \
                 (input_tokens<>0 OR output_tokens<>0 OR cache_read_tokens<>0 OR \
                  cache_creation_tokens<>0 OR thought_tokens<>0 OR costs_json<>'{}'))",
            )
            .bind(&id.0)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("read materialized usage state failed: {e}")))?
                != 0;
            if !has_materialized_totals
                && (baseline.is_some() || previous != TokenUsageTotals::default())
            {
                let mut seed_costs = std::collections::BTreeMap::<String, f64>::new();
                for cost in [
                    baseline.as_ref().and_then(|t| t.cost.as_ref()),
                    previous.cost.as_ref(),
                ]
                .into_iter()
                .flatten()
                {
                    *seed_costs.entry(cost.currency.clone()).or_default() += cost.amount;
                }
                let seed_costs_json = serde_json::to_string(&seed_costs).map_err(|e| {
                    Error::Internal(format!("encode legacy usage costs failed: {e}"))
                })?;
                let baseline = baseline.clone().unwrap_or_default();
                let to_i64 = |value: u64| i64::try_from(value).unwrap_or(i64::MAX);
                sqlx::query(
                    "INSERT INTO agent_usage_cell (agent_id, model, input_tokens, output_tokens, \
                     cache_read_tokens, cache_creation_tokens, thought_tokens, costs_json) \
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(agent_id, model) DO UPDATE SET \
                     input_tokens=input_tokens+excluded.input_tokens, \
                     output_tokens=output_tokens+excluded.output_tokens, \
                     cache_read_tokens=cache_read_tokens+excluded.cache_read_tokens, \
                     cache_creation_tokens=cache_creation_tokens+excluded.cache_creation_tokens, \
                     thought_tokens=thought_tokens+excluded.thought_tokens, \
                     costs_json=excluded.costs_json",
                )
                .bind(&id.0)
                .bind(&model)
                .bind(to_i64(
                    baseline.input_tokens.saturating_add(previous.input_tokens),
                ))
                .bind(to_i64(
                    baseline
                        .output_tokens
                        .saturating_add(previous.output_tokens),
                ))
                .bind(to_i64(
                    baseline
                        .cache_read_tokens
                        .saturating_add(previous.cache_read_tokens),
                ))
                .bind(to_i64(
                    baseline
                        .cache_creation_tokens
                        .saturating_add(previous.cache_creation_tokens),
                ))
                .bind(to_i64(
                    baseline
                        .thought_tokens
                        .saturating_add(previous.thought_tokens),
                ))
                .bind(seed_costs_json)
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("seed legacy usage cell failed: {e}")))?;
            }
            let delta = |new: u64, old: u64| {
                if new >= old {
                    i64::try_from(new - old).unwrap_or(i64::MAX)
                } else {
                    -i64::try_from(old - new).unwrap_or(i64::MAX)
                }
            };
            let deltas = [
                delta(snapshot.input_tokens, previous.input_tokens),
                delta(snapshot.output_tokens, previous.output_tokens),
                delta(snapshot.cache_read_tokens, previous.cache_read_tokens),
                delta(
                    snapshot.cache_creation_tokens,
                    previous.cache_creation_tokens,
                ),
                delta(snapshot.thought_tokens, previous.thought_tokens),
            ];
            let cost_delta = match (previous.cost.as_ref(), snapshot.cost.as_ref()) {
                (Some(old), Some(new)) if old.currency == new.currency => new.amount - old.amount,
                (_, Some(new)) => new.amount,
                _ => 0.0,
            };
            let mut cost_corrections = std::collections::BTreeMap::new();
            if let (Some(old), Some(new)) = (previous.cost.as_ref(), snapshot.cost.as_ref()) {
                if old.currency != new.currency {
                    cost_corrections.insert(old.currency.clone(), old.amount.max(0.0));
                } else if cost_delta < 0.0 {
                    cost_corrections.insert(old.currency.clone(), -cost_delta);
                }
            }
            subtract_usage_cell_corrections(&mut tx, id, &model, deltas, cost_corrections).await?;
            let costs_raw =
                sqlx::query("SELECT costs_json FROM agent_usage_cell WHERE agent_id=? AND model=?")
                    .bind(&id.0)
                    .bind(&model)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|e| Error::Internal(format!("read usage-cell costs failed: {e}")))?
                    .and_then(|r| r.get::<Option<String>, _>("costs_json"));
            let mut costs: std::collections::BTreeMap<String, f64> = costs_raw
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or_default();
            if let Some(new) = snapshot.cost.as_ref().filter(|_| cost_delta > 0.0) {
                let total = costs.entry(new.currency.clone()).or_default();
                *total = (*total + cost_delta).max(0.0);
            }
            costs.retain(|_, amount| *amount > 0.0);
            let costs_json = serde_json::to_string(&costs)
                .map_err(|e| Error::Internal(format!("encode usage-cell costs failed: {e}")))?;
            // Corrections were consumed above in this transaction. INSERT and
            // ON CONFLICT now receive the same non-negative increments.
            let [input_delta, output_delta, cache_read_delta, cache_creation_delta, thought_delta] =
                deltas.map(|value| value.max(0));
            sqlx::query(
                "INSERT INTO agent_usage_cell (agent_id, model, input_tokens, output_tokens, \
                 cache_read_tokens, cache_creation_tokens, thought_tokens, costs_json) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(agent_id, model) DO UPDATE SET \
                 input_tokens=MAX(0,input_tokens+?), output_tokens=MAX(0,output_tokens+?), \
                 cache_read_tokens=MAX(0,cache_read_tokens+?), \
                 cache_creation_tokens=MAX(0,cache_creation_tokens+?), \
                 thought_tokens=MAX(0,thought_tokens+?), costs_json=excluded.costs_json",
            )
            .bind(&id.0)
            .bind(&model)
            .bind(input_delta)
            .bind(output_delta)
            .bind(cache_read_delta)
            .bind(cache_creation_delta)
            .bind(thought_delta)
            .bind(costs_json)
            .bind(input_delta)
            .bind(output_delta)
            .bind(cache_read_delta)
            .bind(cache_creation_delta)
            .bind(thought_delta)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("update token usage cell failed: {e}")))?;
            sqlx::query("UPDATE agent_session SET token_usage=? WHERE id=? AND workspace_id=?")
                .bind(&json)
                .bind(&id.0)
                .bind(&workspace_id.0)
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    Error::Internal(format!("set agent session token usage failed: {e}"))
                })?;
            tx.commit()
                .await
                .map_err(|e| Error::Internal(format!("set token usage commit failed: {e}")))?;
            Ok(())
        })
        .await
    }

    pub async fn set_agent_session_resolved_model(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected_model: Option<&str>,
        resolved: Option<&str>,
    ) -> Result<bool> {
        // The CAS compares against the NORMALIZED stored model (0113 read
        // backstop, same split rule as `normalize_compound_model`): callers
        // hold the model surfaced by reads — always split — so a legacy
        // compound row must still match. Colon-free ids are untouched by the
        // expression (`ltrim(x, ':')` only strips LEADING colons).
        const NORMALIZED_MODEL_SQL: &str = "CASE \
             WHEN instr(ltrim(model, ':'), ':') > 0 \
             THEN nullif(substr(ltrim(model, ':'), instr(ltrim(model, ':'), ':') + 1), '') \
             ELSE nullif(ltrim(model, ':'), '') END";
        let pool = self.write_pool();
        crate::with_write_txn_retry(|| async {
            let mut tx = pool.begin().await.map_err(|e| {
                Error::Internal(format!(
                    "set agent session resolved model begin failed: {e}"
                ))
            })?;
            let res = match expected_model {
                Some(expected) => {
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "UPDATE agent_session SET resolved_model=? \
                         WHERE id=? AND workspace_id=? AND {NORMALIZED_MODEL_SQL} = ?"
                    )))
                    .bind(resolved)
                    .bind(&id.0)
                    .bind(&workspace_id.0)
                    .bind(expected)
                    .execute(&mut *tx)
                    .await
                }
                None => {
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "UPDATE agent_session SET resolved_model=? \
                         WHERE id=? AND workspace_id=? AND {NORMALIZED_MODEL_SQL} IS NULL"
                    )))
                    .bind(resolved)
                    .bind(&id.0)
                    .bind(&workspace_id.0)
                    .execute(&mut *tx)
                    .await
                }
            }
            .map_err(|e| {
                Error::Internal(format!("set agent session resolved model failed: {e}"))
            })?;
            let landed = res.rows_affected() > 0;

            // A turn's user row is persisted before lazy session open resolves
            // the provider's display model. Move only that current last row and
            // its trusted count, leaving historical model provenance unchanged.
            if let Some(resolved) = landed
                .then_some(resolved)
                .flatten()
                .filter(|model| !model.is_empty())
            {
                let prompt = sqlx::query(
                    "SELECT m.id, m.usage_model, m.usage_origin FROM agent_message m \
                     JOIN agent_session s ON s.id=m.agent_id \
                     WHERE m.agent_id=? AND m.id=s.last_message_id AND m.role='user' \
                     AND m.usage_origin IN ('human','agent')",
                )
                .bind(&id.0)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("read prompt provenance failed: {e}")))?;
                if let Some(prompt) = prompt {
                    let old_model: String = prompt.get("usage_model");
                    if old_model != resolved {
                        let origin: String = prompt.get("usage_origin");
                        let (human, agent) = if origin == "human" {
                            (1_i64, 0_i64)
                        } else {
                            (0_i64, 1_i64)
                        };
                        sqlx::query("UPDATE agent_message SET usage_model=? WHERE id=?")
                            .bind(resolved)
                            .bind(prompt.get::<String, _>("id"))
                            .execute(&mut *tx)
                            .await
                            .map_err(|e| {
                                Error::Internal(format!("update prompt provenance failed: {e}"))
                            })?;
                        sqlx::query(
                            "UPDATE agent_usage_cell SET \
                             human_messages=MAX(0,human_messages-?), \
                             agent_messages=MAX(0,agent_messages-?) \
                             WHERE agent_id=? AND model=?",
                        )
                        .bind(human)
                        .bind(agent)
                        .bind(&id.0)
                        .bind(&old_model)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| {
                            Error::Internal(format!("decrement prompt usage cell failed: {e}"))
                        })?;
                        sqlx::query(
                            "INSERT INTO agent_usage_cell \
                             (agent_id, model, human_messages, agent_messages) VALUES (?, ?, ?, ?) \
                             ON CONFLICT(agent_id, model) DO UPDATE SET \
                             human_messages=human_messages+excluded.human_messages, \
                             agent_messages=agent_messages+excluded.agent_messages",
                        )
                        .bind(&id.0)
                        .bind(resolved)
                        .bind(human)
                        .bind(agent)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| {
                            Error::Internal(format!("increment prompt usage cell failed: {e}"))
                        })?;
                        sqlx::query(
                            "DELETE FROM agent_usage_cell WHERE agent_id=? AND model=? \
                             AND input_tokens=0 AND output_tokens=0 AND cache_read_tokens=0 \
                             AND cache_creation_tokens=0 AND thought_tokens=0 \
                             AND costs_json='{}' AND human_messages=0 AND agent_messages=0",
                        )
                        .bind(&id.0)
                        .bind(&old_model)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| {
                            Error::Internal(format!("prune empty prompt usage cell failed: {e}"))
                        })?;
                    }
                }
            }
            tx.commit().await.map_err(|e| {
                Error::Internal(format!(
                    "set agent session resolved model commit failed: {e}"
                ))
            })?;
            Ok(landed)
        })
        .await
    }

    pub async fn clear_agent_session_resolved_model(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
    ) -> Result<()> {
        sqlx::query("UPDATE agent_session SET resolved_model=NULL WHERE id=? AND workspace_id=?")
            .bind(&id.0)
            .bind(&workspace_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| {
                Error::Internal(format!("clear agent session resolved model failed: {e}"))
            })?;
        Ok(())
    }

    pub async fn get_agent_session_last_turn_model(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
    ) -> Result<(Option<String>, Option<String>)> {
        let row = sqlx::query(
            "SELECT last_turn_model, last_turn_provider FROM agent_session \
             WHERE id=? AND workspace_id=?",
        )
        .bind(&id.0)
        .bind(&workspace_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get agent session last turn model failed: {e}")))?;
        let Some(row) = row else {
            return Err(Error::NotFound(format!("agent session {id}")));
        };
        let (model, provider) = normalize_compound_model(
            row.get::<Option<String>, _>("last_turn_model"),
            row.get::<Option<String>, _>("last_turn_provider"),
        );
        Ok((model, provider))
    }

    pub async fn set_agent_session_last_turn_model(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        model: Option<&str>,
        provider: &str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE agent_session SET last_turn_model=?, last_turn_provider=? \
             WHERE id=? AND workspace_id=?",
        )
        .bind(model)
        .bind(provider)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set agent session last turn model failed: {e}")))?;
        Ok(())
    }

    pub async fn get_agent_session_last_turn_effort(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
    ) -> Result<Option<AgentTurnEffort>> {
        let row =
            sqlx::query("SELECT last_turn_effort FROM agent_session WHERE id=? AND workspace_id=?")
                .bind(&id.0)
                .bind(&workspace_id.0)
                .fetch_optional(self.read_pool())
                .await
                .map_err(|e| Error::Internal(format!("read last-turn effort failed: {e}")))?
                .ok_or_else(|| Error::NotFound(format!("agent session {id}")))?;
        row.get::<Option<String>, _>("last_turn_effort")
            .map(|json| {
                serde_json::from_str(&json)
                    .map_err(|e| Error::Internal(format!("decode last-turn effort failed: {e}")))
            })
            .transpose()
    }

    pub async fn set_agent_session_last_turn_effort(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        effort: &AgentTurnEffort,
    ) -> Result<()> {
        let json = serde_json::to_string(effort)
            .map_err(|e| Error::Internal(format!("encode last-turn effort failed: {e}")))?;
        sqlx::query("UPDATE agent_session SET last_turn_effort=? WHERE id=? AND workspace_id=?")
            .bind(json)
            .bind(&id.0)
            .bind(&workspace_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("commit last-turn effort failed: {e}")))?;
        Ok(())
    }

    pub async fn recent_agent_identity_notices(
        &self,
        agent_id: &AgentId,
        limit: u32,
    ) -> Result<Vec<serde_json::Value>> {
        let rows = sqlx::query_scalar::<_, Option<String>>(
            "SELECT metadata FROM agent_message \
             WHERE agent_id=? AND role='system' \
               AND json_extract(metadata, '$.type') \
                   IN ('model_changed', 'provider_rehomed', 'provider_failover', 'provider_returned') \
             ORDER BY seq DESC LIMIT ?",
        )
        .bind(&agent_id.0)
        .bind(i64::from(limit))
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("recent agent identity notices failed: {e}")))?;
        Ok(rows
            .into_iter()
            .flatten()
            .filter_map(|m| serde_json::from_str::<serde_json::Value>(&m).ok())
            .collect())
    }

    pub async fn latest_agent_identity_notice(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<serde_json::Value>> {
        let raw = sqlx::query_scalar::<_, Option<String>>(
            "SELECT metadata FROM agent_message \
             WHERE agent_id=? AND role='system' \
               AND json_extract(metadata, '$.type') \
                   IN ('model_changed', 'provider_rehomed', 'provider_failover', 'provider_returned') \
             ORDER BY seq DESC LIMIT 1",
        )
        .bind(&agent_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("latest agent identity notice failed: {e}")))?;
        Ok(raw
            .flatten()
            .and_then(|m| serde_json::from_str::<serde_json::Value>(&m).ok()))
    }

    pub async fn get_agent_session_token_usage(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
    ) -> Result<(
        Option<String>,
        Option<String>,
        Option<String>,
        Option<TokenUsageTotals>,
    )> {
        let row = sqlx::query(
            "SELECT model, resolved_model, provider, token_usage FROM agent_session \
             WHERE id=? AND workspace_id=?",
        )
        .bind(&id.0)
        .bind(&workspace_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get agent session token usage failed: {e}")))?;
        let Some(row) = row else {
            return Err(Error::NotFound(format!("agent session {id}")));
        };
        // Read backstop (0113): a legacy compound model id must not select
        // the stale provider's token-accounting semantics or leak into the
        // stats model key. `resolved_model` is a display label, untouched.
        let (model, provider) = normalize_compound_model(
            row.get::<Option<String>, _>("model"),
            row.get::<Option<String>, _>("provider"),
        );
        let resolved_model = row.get::<Option<String>, _>("resolved_model");
        let snapshot = row
            .get::<Option<String>, _>("token_usage")
            .map(|json| {
                serde_json::from_str(&json)
                    .map_err(|e| Error::Internal(format!("decode session token_usage failed: {e}")))
            })
            .transpose()?;
        Ok((model, resolved_model, provider, snapshot))
    }

    pub async fn get_workspace_agent_usage_data(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<AgentUsageRow>> {
        let mut conn = self
            .read_pool()
            .acquire()
            .await
            .map_err(|e| Error::Internal(format!("acquire read connection failed: {e}")))?;
        fetch_agent_usage_rows(&mut conn, workspace_id).await
    }

    pub async fn list_all_agent_sessions(&self) -> Result<Vec<AgentSession>> {
        let sql = format!("SELECT {SESSION_COLUMNS} FROM {SESSION_FROM} ORDER BY created_at");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list all agent sessions failed: {e}")))?;
        rows.iter().map(map_session_row).collect()
    }

    pub async fn list_stale_in_flight_agent_sessions(
        &self,
    ) -> Result<Vec<StaleInFlightAgentSession>> {
        let statuses = [
            AgentStatus::Active,
            AgentStatus::Processing,
            AgentStatus::Waiting,
        ]
        .iter()
        .map(enum_to_db)
        .collect::<Result<Vec<_>>>()?;
        let rows = sqlx::query(
            "SELECT id, workspace_id, status FROM agent_session \
             WHERE status IN (?1, ?2, ?3) ORDER BY created_at",
        )
        .bind(&statuses[0])
        .bind(&statuses[1])
        .bind(&statuses[2])
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("list stale in-flight agent sessions failed: {e}")))?;
        rows.iter()
            .map(|row| {
                let status_str: String = col(row, "status")?;
                Ok(StaleInFlightAgentSession {
                    id: AgentId(col(row, "id")?),
                    workspace_id: WorkspaceId(col(row, "workspace_id")?),
                    status: enum_from_db(&status_str)?,
                })
            })
            .collect()
    }

    pub async fn update_agent_session(
        &self,
        workspace_id: &WorkspaceId,
        s: &impl FullAgentSessionRow,
    ) -> Result<()> {
        self.update_agent_session_with_preferences(workspace_id, s, false, None, None, false)
            .await
    }

    pub async fn update_agent_session_with_preferences(
        &self,
        workspace_id: &WorkspaceId,
        s: &impl FullAgentSessionRow,
        remember_specialist: bool,
        notifications_muted: Option<bool>,
        pinned: Option<bool>,
        explicit_effort: bool,
    ) -> Result<()> {
        let s = s.full_row();
        let mut lifecycle = self.repository_lifecycle_write().await?;
        // Lightweight invariant check: read only workspace_id, model,
        // provider, acp_session_id (finding F3: no message fetch). Workspace
        // mismatch → NotFound, provider immutable, acp_session_id write-once
        // (§9.5).
        let row = sqlx::query(
            "SELECT workspace_id, model, provider, acp_session_id, backend_session_id, parent_agent_id, status FROM agent_session WHERE id = ?",
        )
        .bind(&s.id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("update agent session invariant check failed: {e}")))?
        .ok_or_else(|| Error::NotFound(format!("agent session {}", s.id)))?;

        let current_workspace_id = WorkspaceId(row.get::<String, _>("workspace_id"));
        if current_workspace_id != *workspace_id {
            return Err(Error::NotFound(format!("agent session {}", s.id)));
        }
        // Compare against the NORMALIZED stored identity (0113 read
        // backstop): a caller that read-modify-updates a legacy compound row
        // holds the split provider, and that round trip must not trip the
        // immutability guard.
        let (_, current_provider) = normalize_compound_model(
            row.get::<Option<String>, _>("model"),
            row.get::<Option<String>, _>("provider"),
        );
        let current_acp_session_id = row.get::<Option<String>, _>("acp_session_id");
        // Provider is immutable only after first real use (once acp_session_id
        // is set). This allows cross-provider model switches before the first
        // turn spawns a provider process.
        if current_acp_session_id.is_some() && s.provider != current_provider {
            return Err(Error::Internal(
                "agent provider is immutable once set (first real use)".to_string(),
            ));
        }
        // Also reject provider changes in the same update that sets acp_session_id.
        if current_acp_session_id.is_none()
            && s.acp_session_id.is_some()
            && s.provider != current_provider
        {
            return Err(Error::Internal(
                "agent provider is immutable once set (first real use)".to_string(),
            ));
        }
        if current_acp_session_id.is_some() && s.acp_session_id != current_acp_session_id {
            return Err(Error::Internal("acpSessionId is write-once".to_string()));
        }
        // The attention_request_* columns are deliberately ABSENT from this
        // full-row UPDATE: a long-lived in-memory `AgentSession` persisted
        // here mid-race must not resurrect a request that
        // `clear_attention_request` already NULLed (or clobber one that
        // `set_attention_request` just wrote). `effort_levels` is excluded on
        // the same grounds: `set_agent_effort_levels` (called at session
        // open) is its only post-insert mutator, so a stale in-memory session
        // persisted here cannot wipe freshly discovered levels.
        // The narrow attention writers (raise, turn-begin clear and conditional
        // blocker recovery) are the only post-insert mutators of those columns.
        // `notifications_muted` (0123) is excluded for the same reason: it is
        // a user toggle changed only by explicit scoped patches, so a
        // concurrent or long-lived in-memory session persisted here without
        // such a patch can never revert the user's mute. `pinned` (0180) is
        // the same kind of user toggle and is excluded on the same grounds,
        // as are `permission_policy` (0190) and the conversation `goal`
        // (0199) with its `goal_set_by` (0200), written only by
        // `Store::set_agent_goal`.
        // The creation-only Assistant marker is monotonic: once absent or
        // invalidated, a stale full-row write cannot resurrect it. Evaluate
        // the stored value in this UPDATE, not in the earlier invariant read.
        let binding_changed = row.get::<Option<String>, _>("model") != s.model
            || row.get::<Option<String>, _>("provider") != s.provider
            || current_acp_session_id != s.acp_session_id
            || row
                .get::<Option<String>, _>("backend_session_id")
                .as_deref()
                != s.backend_session_id.as_ref().map(AgentId::as_str)
            || row.get::<Option<String>, _>("parent_agent_id").as_deref()
                != s.parent_agent_id.as_ref().map(AgentId::as_str)
            || (row.get::<String, _>("status") == "deleted") != (s.status == AgentStatus::Deleted);
        if binding_changed {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::Agent(s.id.clone())])?;
        }
        let (metadata_raw, metadata_object) = whole_metadata_binds(s.metadata.as_ref())?;
        // One transaction: the row and its stored prompt
        // (`agent_session_prompt`) change together.
        let mut tx = self
            .write_pool()
            .begin()
            .await
            .map_err(|e| Error::Internal(format!("begin agent update: {e}")))?;
        // The daemon-owned keys (the manual-choice token and the return
        // state, PROTOCOL §5.54) are owned by their dedicated writers: this
        // whole-document write keeps the stored values and never takes them
        // from `s`. The token is dropped when this write changes the
        // selection (it named the old one). SQLite evaluates every SET
        // expression on the old row, so `model` and `provider` here are the
        // stored values.
        let chief = |doc: &str| {
            format!(
                "CASE WHEN json_extract(metadata, '$.chiefPromptVersion') IS NULL \
                 THEN json_remove({doc}, '$.chiefPromptVersion') ELSE {doc} END"
            )
        };
        let metadata_sql = daemon_owned_preserving_metadata(
            &chief("?"),
            &chief("?"),
            "model IS ? AND provider IS ?",
        );
        let sql = format!(
            "UPDATE agent_session SET backend_session_id=?, acp_session_id=?, name=?, \
             name_explicitly_set=?, model=?, provider=?, status=?, is_active=?, \
             updated_at=?, parent_agent_id=?, specialist=?, task_note_id=?, skip_auto_commit=?, \
             completion_report=?, completion_report_timestamp=?, delegation_depth=?, \
             initial_message=?, context_references=?, image_blocks=?, file_blocks=?, \
             is_background=?, metadata={metadata_sql}, \
             stop_reason=?, stop_reason_timestamp=?, \
             stop_reason_error_code=?, stop_reason_provider_id=?, \
             reasoning_effort_auto=CASE WHEN ? THEN 0 WHEN reasoning_effort IS ? \
                 THEN reasoning_effort_auto ELSE 0 END, \
             reasoning_effort=? \
             WHERE id=? AND workspace_id=?"
        );
        let query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(s.backend_session_id.as_ref().map(|b| b.0.clone()))
            .bind(&s.acp_session_id)
            .bind(&s.name)
            .bind(i64::from(s.name_explicitly_set))
            .bind(&s.model)
            .bind(&s.provider)
            .bind(enum_to_db(&s.status)?)
            .bind(i64::from(s.is_active))
            .bind(&s.updated_at)
            .bind(s.parent_agent_id.as_ref().map(|b| b.0.clone()))
            .bind(&s.specialist)
            .bind(s.task_note_id.as_ref().map(|n| n.0.clone()))
            .bind(i64::from(s.skip_auto_commit))
            .bind(&s.completion_report)
            .bind(&s.completion_report_timestamp)
            .bind(s.delegation_depth)
            .bind(&s.initial_message)
            .bind(json_col_to_db(s.context_references.as_ref())?)
            .bind(json_col_to_db(s.image_blocks.as_ref())?)
            .bind(json_col_to_db(s.file_blocks.as_ref())?)
            .bind(i64::from(s.is_background))
            // The object document (twice, in `chief`), keep_choice_if (stored
            // selection unchanged), then the raw document (twice).
            .bind(&metadata_object)
            .bind(&metadata_object)
            .bind(&s.model)
            .bind(&s.provider)
            .bind(&metadata_raw)
            .bind(&metadata_raw)
            .bind(&s.stop_reason)
            .bind(&s.stop_reason_timestamp)
            .bind(&s.stop_reason_error_code)
            .bind(&s.stop_reason_provider_id)
            // An explicit effort write, or any effort change, clears the daemon's
            // Auto-pin flag; an unrelated rewrite of the same value keeps it.
            .bind(explicit_effort)
            .bind(&s.reasoning_effort)
            .bind(&s.reasoning_effort)
            .bind(&s.id.0)
            .bind(&workspace_id.0);
        let rows = query
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("update agent session failed: {e}")))?
            .rows_affected();
        if rows == 0 {
            return Err(Error::NotFound(format!("agent session {}", s.id)));
        }
        // The breakdown survives only an unchanged prompt.
        write_session_prompt(&mut tx, &s.id.0, s.system_prompt.as_deref()).await?;
        for (column, value) in [
            (SessionPreference::NotificationsMuted, notifications_muted),
            (SessionPreference::Pinned, pinned),
        ] {
            if let Some(value) = value {
                sqlx::query(column.update_sql())
                    .bind(i64::from(value))
                    .bind(&s.id.0)
                    .bind(&workspace_id.0)
                    .bind(i64::from(value))
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| Error::Internal(format!("{} failed: {e}", column.label())))?;
            }
        }
        if remember_specialist {
            crate::settings_repo::remember_agent_specialist(&mut tx, s).await?;
        }
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("commit agent update: {e}")))?;
        lifecycle.settle_after_retirement().await?;
        Ok(())
    }

    pub async fn set_agent_notifications_muted(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        muted: bool,
    ) -> Result<bool> {
        self.set_agent_session_preference(
            workspace_id,
            id,
            SessionPreference::NotificationsMuted,
            muted,
        )
        .await
    }

    pub async fn set_agent_pinned(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        pinned: bool,
    ) -> Result<bool> {
        self.set_agent_session_preference(workspace_id, id, SessionPreference::Pinned, pinned)
            .await
    }

    pub async fn set_agent_auto_approve_proposed_workspaces(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        enabled: bool,
    ) -> Result<bool> {
        self.set_agent_session_preference(
            workspace_id,
            id,
            SessionPreference::AutoApproveProposedWorkspaces,
            enabled,
        )
        .await
    }

    pub async fn set_agent_permission_policy(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        policy: Option<&str>,
    ) -> Result<bool> {
        let rows = sqlx::query(
            "UPDATE agent_session SET permission_policy=? \
             WHERE id=? AND workspace_id=? AND permission_policy IS NOT ?",
        )
        .bind(policy)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(policy)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set permission policy failed: {e}")))?
        .rows_affected();
        if rows > 0 {
            return Ok(true);
        }
        let exists = sqlx::query_scalar::<_, String>(
            "SELECT id FROM agent_session WHERE id=? AND workspace_id=?",
        )
        .bind(&id.0)
        .bind(&workspace_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("verify agent session failed: {e}")))?;
        if exists.is_none() {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        Ok(false)
    }

    pub async fn set_agent_goal(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected: Option<&str>,
        goal: Option<&str>,
        set_by: Option<&str>,
    ) -> Result<bool> {
        let rows = sqlx::query(
            "UPDATE agent_session SET goal=?, goal_set_by=? \
             WHERE id=? AND workspace_id=? AND goal IS ? AND goal IS NOT ?",
        )
        .bind(goal)
        .bind(set_by)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(expected)
        .bind(goal)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set conversation goal failed: {e}")))?
        .rows_affected();
        if rows > 0 {
            return Ok(true);
        }
        let exists = sqlx::query_scalar::<_, String>(
            "SELECT id FROM agent_session WHERE id=? AND workspace_id=?",
        )
        .bind(&id.0)
        .bind(&workspace_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("verify agent session failed: {e}")))?;
        if exists.is_none() {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        Ok(false)
    }

    /// Narrow writer shared by the per-session user-preference flags.
    async fn set_agent_session_preference(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        preference: SessionPreference,
        value: bool,
    ) -> Result<bool> {
        let rows = sqlx::query(preference.update_sql())
            .bind(i64::from(value))
            .bind(&id.0)
            .bind(&workspace_id.0)
            .bind(i64::from(value))
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("{} failed: {e}", preference.label())))?
            .rows_affected();
        if rows == 0 {
            let exists = sqlx::query_scalar::<_, String>(
                "SELECT id FROM agent_session WHERE id=? AND workspace_id=?",
            )
            .bind(&id.0)
            .bind(&workspace_id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("verify agent session failed: {e}")))?;
            if exists.is_none() {
                return Err(Error::NotFound(format!("agent session {id}")));
            }
            // Session exists with the identical flag — the common case.
            return Ok(false);
        }
        Ok(true)
    }

    pub async fn set_agent_session_model(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        model: &str,
        provider: Option<&str>,
        updated_at: &str,
    ) -> Result<()> {
        self.set_agent_session_model_choice(workspace_id, id, model, provider, None, updated_at)
            .await
    }

    pub async fn set_agent_session_model_choice(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        model: &str,
        provider: Option<&str>,
        manual_choice: Option<&str>,
        updated_at: &str,
    ) -> Result<()> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let current = self.get_agent_session_summary(id).await?;
        if current.workspace_id == *workspace_id
            && (current.model.as_deref() != Some(model) || current.provider.as_deref() != provider)
        {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::Agent(id.clone())])?;
        }
        // A level the daemon pinned from Auto (`reasoning_effort_auto`)
        // belongs to the old model's default: a real model change resets it
        // to Auto, so the new model's default applies (and is re-pinned at
        // the next confirmed turn). A level someone chose is kept.
        let rows = sqlx::query(
            "UPDATE agent_session SET \
               reasoning_effort = CASE WHEN reasoning_effort_auto = 1 AND model IS NOT ?1 \
                                       THEN NULL ELSE reasoning_effort END, \
               reasoning_effort_auto = CASE WHEN reasoning_effort_auto = 1 AND model IS NOT ?1 \
                                            THEN 0 ELSE reasoning_effort_auto END, \
               model=?1, provider=?2, updated_at=?3, \
               metadata = CASE \
                   WHEN ?6 IS NOT NULL THEN json_set(\
                       CASE \
                           WHEN metadata IS NULL THEN '{}' \
                           WHEN json_type(metadata) = 'object' THEN metadata \
                           ELSE json_object('priorNonObjectMetadata', json(metadata)) \
                       END, \
                       '$.' || ?7, ?6) \
                   WHEN metadata IS NOT NULL AND json_valid(metadata) \
                        AND json_type(metadata) = 'object' \
                        AND json_type(metadata, '$.' || ?7) IS NOT NULL \
                       THEN json_remove(metadata, '$.' || ?7) \
                   ELSE metadata \
               END \
             WHERE id=?4 AND workspace_id=?5",
        )
        .bind(model)
        .bind(provider)
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(manual_choice)
        .bind(MANUAL_CHOICE_METADATA_KEY)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set agent session model failed: {e}")))?
        .rows_affected();
        if rows == 0 {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        lifecycle.settle_after_retirement().await?;
        Ok(())
    }

    pub async fn rehome_agent_session_provider(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected_provider: Option<&str>,
        provider: &str,
        model: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let current = self.get_agent_session_summary(id).await?;
        if current.workspace_id == *workspace_id
            && current.provider.as_deref() == expected_provider
            && (current.provider.as_deref() != Some(provider) || current.model.as_deref() != model)
        {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::Agent(id.clone())])?;
        }
        let rows = sqlx::query(
            "UPDATE agent_session SET provider=?, model=?, reasoning_effort=NULL, \
             reasoning_effort_auto=0, updated_at=? \
             WHERE id=? AND workspace_id=? AND provider IS ?",
        )
        .bind(provider)
        .bind(model)
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(expected_provider)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("rehome agent session provider failed: {e}")))?
        .rows_affected();
        if rows > 0 {
            lifecycle.settle_after_retirement().await?;
            return Ok(true);
        }
        let exists = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM agent_session WHERE id=? AND workspace_id=?",
        )
        .bind(&id.0)
        .bind(&workspace_id.0)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("rehome agent session provider failed: {e}")))?;
        if exists == 0 {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        lifecycle.settle_after_retirement().await?;
        Ok(false)
    }

    #[expect(clippy::too_many_arguments)]
    pub async fn failover_agent_session_provider(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected_provider: &str,
        expected_model: Option<&str>,
        provider: &str,
        metadata_key: Option<(&str, &str)>,
        yield_to_manual_choice: bool,
        updated_at: &str,
    ) -> Result<bool> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let current = self.get_agent_session_summary(id).await?;
        if current.workspace_id == *workspace_id
            && current.provider.as_deref() == Some(expected_provider)
            && current.model.as_deref() == expected_model
            && expected_provider != provider
        {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::Agent(id.clone())])?;
        }
        // The optional metadata key (a JSON value) lands in the SAME
        // statement, so the provider move and its bookkeeping are atomic:
        // a concurrent writer can never observe one without the other.
        let (key, value) = metadata_key.unzip();
        // Landing also drops a pending manual-choice token: the selection it
        // was written with is no longer the session's.
        let rows = sqlx::query(
            "UPDATE agent_session SET provider=?1, \
             metadata = CASE \
                 WHEN ?2 IS NULL THEN CASE \
                     WHEN metadata IS NOT NULL AND json_valid(metadata) \
                          AND json_type(metadata) = 'object' \
                          AND json_type(metadata, '$.' || ?10) IS NOT NULL \
                         THEN json_remove(metadata, '$.' || ?10) \
                     ELSE metadata END \
                 ELSE json_set(json_remove(\
                     CASE \
                         WHEN metadata IS NULL THEN '{}' \
                         WHEN json_type(metadata) = 'object' THEN metadata \
                         ELSE json_object('priorNonObjectMetadata', json(metadata)) \
                     END, '$.' || ?10), \
                     '$.' || ?2, json(?3)) END, \
             updated_at=?4 \
             WHERE id=?5 AND workspace_id=?6 AND provider=?7 AND model IS ?8 \
               AND (?9 = 0 OR metadata IS NULL OR NOT json_valid(metadata) \
                    OR json_type(metadata) != 'object' \
                    OR json_type(metadata, '$.' || ?10) IS NULL)",
        )
        .bind(provider)
        .bind(key)
        .bind(value)
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(expected_provider)
        .bind(expected_model)
        .bind(i64::from(yield_to_manual_choice))
        .bind(MANUAL_CHOICE_METADATA_KEY)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("failover agent session provider failed: {e}")))?
        .rows_affected();
        if rows > 0 {
            lifecycle.settle_after_retirement().await?;
            return Ok(true);
        }
        let exists = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM agent_session WHERE id=? AND workspace_id=?",
        )
        .bind(&id.0)
        .bind(&workspace_id.0)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("failover agent session provider failed: {e}")))?;
        if exists == 0 {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        lifecycle.settle_after_retirement().await?;
        Ok(false)
    }

    pub async fn take_agent_session_manual_choice(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        token: &str,
    ) -> Result<bool> {
        let rows = sqlx::query(
            "UPDATE agent_session SET metadata = json_remove(metadata, '$.' || ?1) \
             WHERE id = ?2 AND workspace_id = ?3 AND metadata IS NOT NULL \
               AND json_valid(metadata) AND json_type(metadata) = 'object' \
               AND json_extract(metadata, '$.' || ?1) = ?4",
        )
        .bind(MANUAL_CHOICE_METADATA_KEY)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(token)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("take manual choice failed: {e}")))?
        .rows_affected();
        Ok(rows > 0)
    }

    #[expect(clippy::too_many_arguments)]
    pub async fn set_agent_session_metadata_key_json_if_identity(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected_provider: &str,
        expected_model: Option<&str>,
        key: &str,
        value: &str,
        yield_to_manual_choice: bool,
        updated_at: &str,
    ) -> Result<bool> {
        let rows = sqlx::query(
            "UPDATE agent_session SET \
             metadata = json_set(\
                 CASE \
                     WHEN metadata IS NULL THEN '{}' \
                     WHEN json_type(metadata) = 'object' THEN metadata \
                     ELSE json_object('priorNonObjectMetadata', json(metadata)) \
                 END, \
                 '$.' || ?, json(?)), \
             updated_at = ? \
             WHERE id = ? AND workspace_id = ? AND provider = ? AND model IS ? \
               AND (? = 0 OR metadata IS NULL OR NOT json_valid(metadata) \
                    OR json_type(metadata) != 'object' \
                    OR json_type(metadata, '$.' || ?) IS NULL)",
        )
        .bind(key)
        .bind(value)
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(expected_provider)
        .bind(expected_model)
        .bind(i64::from(yield_to_manual_choice))
        .bind(MANUAL_CHOICE_METADATA_KEY)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("guarded session metadata write failed: {e}")))?
        .rows_affected();
        if rows > 0 {
            return Ok(true);
        }
        let exists = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM agent_session WHERE id=? AND workspace_id=?",
        )
        .bind(&id.0)
        .bind(&workspace_id.0)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("guarded session metadata write failed: {e}")))?;
        if exists == 0 {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        Ok(false)
    }

    pub async fn pin_agent_session_provider_if_null(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        provider: &str,
        updated_at: &str,
    ) -> Result<bool> {
        // No lifecycle invalidation: the pinned provider is the one the
        // session already resolves to (its last turn's, else the current
        // default), so its repository bindings stay valid.
        let lifecycle = self.repository_lifecycle_write().await?;
        let current = self.get_agent_session_summary(id).await?;
        let rows = sqlx::query(
            "UPDATE agent_session SET provider=?, updated_at=? \
             WHERE id=? AND workspace_id=? AND (provider IS NULL OR provider='')",
        )
        .bind(provider)
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("pin agent session provider failed: {e}")))?
        .rows_affected();
        lifecycle.settle_after_retirement().await?;
        if rows == 0 && current.workspace_id != *workspace_id {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        Ok(rows > 0)
    }

    pub async fn fill_agent_session_identity_if_null(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        model: Option<&str>,
        reasoning_effort: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        let model = model.filter(|m| !m.trim().is_empty());
        let reasoning_effort = reasoning_effort.filter(|e| !e.trim().is_empty());
        if model.is_none() && reasoning_effort.is_none() {
            return Ok(false);
        }
        // No lifecycle invalidation: the filled values are the ones the
        // running provider already reports, so nothing the session's
        // repository bindings depend on changes.
        let lifecycle = self.repository_lifecycle_write().await?;
        let rows = sqlx::query(
            "UPDATE agent_session SET \
               model = CASE WHEN (model IS NULL OR model='') AND ?1 IS NOT NULL \
                            THEN ?1 ELSE model END, \
               reasoning_effort_auto = CASE WHEN (reasoning_effort IS NULL OR reasoning_effort='') \
                                        AND ?2 IS NOT NULL THEN 1 ELSE reasoning_effort_auto END, \
               reasoning_effort = CASE WHEN (reasoning_effort IS NULL OR reasoning_effort='') \
                                        AND ?2 IS NOT NULL THEN ?2 ELSE reasoning_effort END, \
               updated_at = ?3 \
             WHERE id=?4 AND workspace_id=?5 AND ( \
               ((model IS NULL OR model='') AND ?1 IS NOT NULL) OR \
               ((reasoning_effort IS NULL OR reasoning_effort='') AND ?2 IS NOT NULL))",
        )
        .bind(model)
        .bind(reasoning_effort)
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("fill agent session identity failed: {e}")))?
        .rows_affected();
        lifecycle.settle_after_retirement().await?;
        Ok(rows > 0)
    }

    pub async fn fill_agent_session_effort_if_identity(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        effort: &str,
        expected_provider: Option<&str>,
        expected_model: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        if effort.trim().is_empty() {
            return Ok(false);
        }
        let lifecycle = self.repository_lifecycle_write().await?;
        let rows = sqlx::query(
            "UPDATE agent_session SET reasoning_effort=?, reasoning_effort_auto=1, updated_at=? \
             WHERE id=? AND workspace_id=? \
               AND (reasoning_effort IS NULL OR TRIM(reasoning_effort)='') \
               AND provider IS ? AND model IS ?",
        )
        .bind(effort)
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(expected_provider)
        .bind(expected_model)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("fill agent session effort failed: {e}")))?
        .rows_affected();
        lifecycle.settle_after_retirement().await?;
        Ok(rows > 0)
    }

    pub async fn set_agent_session_system_prompt(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        system_prompt: &str,
    ) -> Result<()> {
        self.set_agent_session_system_prompt_with_breakdown(workspace_id, id, system_prompt, None)
            .await
    }

    pub async fn set_agent_session_system_prompt_with_breakdown(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        system_prompt: &str,
        breakdown: Option<&intent_core::prompt_breakdown::PromptBreakdown>,
    ) -> Result<()> {
        let breakdown = breakdown
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| Error::Internal(format!("serialize prompt breakdown failed: {e}")))?;
        // `WHERE` before `ON CONFLICT` keeps the upsert unambiguous to the
        // parser; no session row in `workspace_id` inserts nothing.
        let rows = sqlx::query(
            "INSERT INTO agent_session_prompt (agent_id, system_prompt, prompt_breakdown) \
             SELECT ?3, ?1, ?2 FROM agent_session WHERE id=?3 AND workspace_id=?4 \
             ON CONFLICT(agent_id) DO UPDATE SET system_prompt=excluded.system_prompt, \
             prompt_breakdown=excluded.prompt_breakdown",
        )
        .bind(system_prompt)
        .bind(breakdown)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set agent session system prompt failed: {e}")))?
        .rows_affected();
        if rows == 0 {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        Ok(())
    }

    pub async fn get_agent_session_prompt_breakdown(
        &self,
        id: &AgentId,
        system_prompt: Option<&str>,
    ) -> Result<Option<intent_core::prompt_breakdown::PromptBreakdown>> {
        let row: Option<(Option<String>,)> = sqlx::query_as(
            "SELECT CASE WHEN agent_session_prompt.system_prompt IS ? \
             THEN agent_session_prompt.prompt_breakdown END \
             FROM agent_session LEFT JOIN agent_session_prompt \
             ON agent_session_prompt.agent_id = agent_session.id WHERE id=?",
        )
        .bind(system_prompt)
        .bind(&id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get prompt breakdown failed: {e}")))?;
        let Some((stored,)) = row else {
            return Err(Error::NotFound(format!("agent session {id}")));
        };
        Ok(stored.and_then(|json| match serde_json::from_str(&json) {
            Ok(breakdown) => Some(breakdown),
            Err(e) => {
                tracing::warn!(agent = %id, error = %e, "stored prompt breakdown does not parse");
                None
            }
        }))
    }

    pub async fn update_agent_session_metadata(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        metadata: Option<&serde_json::Value>,
        updated_at: &str,
    ) -> Result<()> {
        // The daemon-owned keys are kept as stored (see
        // `daemon_owned_preserving_metadata`): a caller's snapshot never
        // erases or restores them.
        let sql = format!(
            "UPDATE agent_session SET metadata={}, updated_at=? WHERE id=? AND workspace_id=?",
            daemon_owned_preserving_metadata("?", "?", "1")
        );
        let (metadata_raw, metadata_object) = whole_metadata_binds(metadata)?;
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&metadata_object)
            .bind(&metadata_raw)
            .bind(updated_at)
            .bind(&id.0)
            .bind(&workspace_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("update agent session metadata failed: {e}")))?
            .rows_affected();
        if rows == 0 {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        Ok(())
    }

    #[expect(
        clippy::option_option,
        reason = "same signature as the public Store method"
    )]
    pub async fn set_agent_session_metadata_key(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        key: &str,
        value: &str,
        expected: Option<Option<&str>>,
        updated_at: Option<&str>,
    ) -> Result<bool> {
        let guarded = expected.is_some();
        let expected_value = expected.flatten();
        let rows = sqlx::query(
            "UPDATE agent_session SET \
             metadata = json_set(\
                 CASE \
                     WHEN metadata IS NULL THEN '{}' \
                     WHEN json_type(metadata) = 'object' THEN metadata \
                     ELSE json_object('priorNonObjectMetadata', json(metadata)) \
                 END, \
                 '$.' || ?, ?), \
             updated_at = COALESCE(?, updated_at) \
             WHERE id = ? AND workspace_id = ? \
               AND (? = 0 OR json_extract(metadata, '$.' || ?) IS ?)",
        )
        .bind(key)
        .bind(value)
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(i64::from(guarded))
        .bind(key)
        .bind(expected_value)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set agent session metadata key failed: {e}")))?
        .rows_affected();
        if rows == 0 {
            if guarded {
                // Distinguish a CAS-guard miss (session exists, marker moved)
                // from a missing / workspace-mismatched session.
                let exists =
                    sqlx::query("SELECT 1 FROM agent_session WHERE id = ? AND workspace_id = ?")
                        .bind(&id.0)
                        .bind(&workspace_id.0)
                        .fetch_optional(self.read_pool())
                        .await
                        .map_err(|e| {
                            Error::Internal(format!("agent session existence check failed: {e}"))
                        })?;
                if exists.is_some() {
                    return Ok(false);
                }
            }
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        Ok(true)
    }

    pub async fn set_agent_session_metadata_key_if_non_string(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        key: &str,
        value: &str,
        updated_at: Option<&str>,
    ) -> Result<bool> {
        let rows = sqlx::query(
            "UPDATE agent_session SET \
             metadata = json_set(\
                 CASE \
                     WHEN metadata IS NULL THEN '{}' \
                     WHEN json_type(metadata) = 'object' THEN metadata \
                     ELSE json_object('priorNonObjectMetadata', json(metadata)) \
                 END, \
                 '$.' || ?, ?), \
             updated_at = COALESCE(?, updated_at) \
             WHERE id = ? AND workspace_id = ? \
               AND json_valid(metadata) \
               AND json_type(metadata, '$.' || ?) IS NOT NULL \
               AND json_type(metadata, '$.' || ?) NOT IN ('text', 'null')",
        )
        .bind(key)
        .bind(value)
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(key)
        .bind(key)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("repair agent session metadata key failed: {e}")))?
        .rows_affected();
        if rows == 0 {
            let exists =
                sqlx::query("SELECT 1 FROM agent_session WHERE id = ? AND workspace_id = ?")
                    .bind(&id.0)
                    .bind(&workspace_id.0)
                    .fetch_optional(self.read_pool())
                    .await
                    .map_err(|e| {
                        Error::Internal(format!("agent session existence check failed: {e}"))
                    })?;
            if exists.is_some() {
                return Ok(false);
            }
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        Ok(true)
    }

    pub async fn take_agent_session_metadata_key(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        key: &str,
    ) -> Result<Option<String>> {
        let value: Option<String> = sqlx::query_scalar(
            "SELECT json_extract(metadata, '$.' || ?) FROM agent_session \
             WHERE id = ? AND workspace_id = ? AND json_valid(metadata) \
               AND json_type(metadata, '$.' || ?) = 'text'",
        )
        .bind(key)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(key)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("read agent session metadata key failed: {e}")))?
        .flatten();
        let Some(value) = value else {
            return Ok(None);
        };
        let rows = sqlx::query(
            "UPDATE agent_session SET metadata = json_remove(metadata, '$.' || ?) \
             WHERE id = ? AND workspace_id = ? AND json_valid(metadata) \
               AND json_extract(metadata, '$.' || ?) = ?",
        )
        .bind(key)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(key)
        .bind(&value)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("take agent session metadata key failed: {e}")))?
        .rows_affected();
        Ok((rows > 0).then_some(value))
    }

    pub async fn set_agent_session_metadata_key_json(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        key: &str,
        value: &str,
        updated_at: &str,
    ) -> Result<()> {
        // The scoped single-key update is idempotent. Retry only this write;
        // proposal notices and events remain outside the retry boundary.
        crate::with_write_txn_retry(|| async {
            let rows = sqlx::query(
                "UPDATE agent_session SET \
                 metadata = json_set(\
                     CASE \
                         WHEN metadata IS NULL THEN '{}' \
                         WHEN json_type(metadata) = 'object' THEN metadata \
                         ELSE json_object('priorNonObjectMetadata', json(metadata)) \
                     END, \
                     '$.' || ?, json(?)), \
                 updated_at = ? \
                 WHERE id = ? AND workspace_id = ?",
            )
            .bind(key)
            .bind(value)
            .bind(updated_at)
            .bind(&id.0)
            .bind(&workspace_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| {
                Error::Internal(format!("set agent session metadata key json failed: {e}"))
            })?
            .rows_affected();
            if rows == 0 {
                return Err(Error::NotFound(format!("agent session {id}")));
            }
            Ok(())
        })
        .await
    }

    #[expect(
        clippy::option_option,
        reason = "same signature as the public Store method"
    )]
    pub async fn set_pending_questions_marker_if_unanswered(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected: Option<Option<&str>>,
        question: &AgentMessage,
        updated_at: &str,
        events: Option<&TxEvents<'_, bool>>,
    ) -> Result<bool> {
        let guarded = expected.is_some();
        let expected_value = expected.flatten();
        let mut tx = SqliteEventTx::begin(self).await?;
        let body = async {
            let rows = sqlx::query(
                "UPDATE agent_session SET \
                 metadata = json_set(\
                     CASE \
                         WHEN metadata IS NULL THEN '{}' \
                         WHEN json_type(metadata) = 'object' THEN metadata \
                         ELSE json_object('priorNonObjectMetadata', json(metadata)) \
                     END, \
                     '$.' || ?, ?), \
                 updated_at = ? \
                 WHERE id = ? AND workspace_id = ? \
                   AND (? = 0 OR json_extract(metadata, '$.' || ?) IS ?) \
                   AND NOT EXISTS (\
                       SELECT 1 FROM agent_message \
                       WHERE agent_id = ? AND seq > ? AND role = 'user' \
                         AND json_extract(metadata, '$.type') = 'question_answers' \
                         AND json_extract(metadata, '$.answeredQuestionsMessageId') = ?\
                   )",
            )
            .bind(PENDING_QUESTIONS_MESSAGE_ID_KEY)
            .bind(&question.id)
            .bind(updated_at)
            .bind(&id.0)
            .bind(&workspace_id.0)
            .bind(i64::from(guarded))
            .bind(PENDING_QUESTIONS_MESSAGE_ID_KEY)
            .bind(expected_value)
            .bind(&id.0)
            .bind(question.seq)
            .bind(&question.id)
            .execute(tx.conn())
            .await
            .map_err(|e| {
                Error::Internal(format!(
                    "set unanswered question session metadata key failed: {e}"
                ))
            })?
            .rows_affected();
            if rows == 0 {
                let exists =
                    sqlx::query("SELECT 1 FROM agent_session WHERE id = ? AND workspace_id = ?")
                        .bind(&id.0)
                        .bind(&workspace_id.0)
                        .fetch_optional(tx.conn())
                        .await
                        .map_err(|e| {
                            Error::Internal(format!("agent session existence check failed: {e}"))
                        })?;
                if exists.is_some() {
                    return Ok(false);
                }
                return Err(Error::NotFound(format!("agent session {id}")));
            }
            Ok(true)
        }
        .await;
        tx.commit_with_events(body, events, || {}).await
    }

    pub async fn edit_agent_session_metadata(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        updated_at: &str,
        edit: &(dyn Fn(Option<&serde_json::Value>) -> Result<Option<MetadataEdit>> + Send + Sync),
        events: Option<&TxEvents<'_, Option<MetadataEdit>>>,
    ) -> Result<Option<MetadataEdit>> {
        crate::with_write_txn_retry(|| async {
            let mut tx = SqliteEventTx::begin(self).await?;
            let body = async {
                let stored: Option<Option<String>> = sqlx::query_scalar(
                    "SELECT metadata FROM agent_session WHERE id = ? AND workspace_id = ?",
                )
                .bind(&id.0)
                .bind(&workspace_id.0)
                .fetch_optional(tx.conn())
                .await
                .map_err(|e| Error::Internal(format!("read agent session metadata failed: {e}")))?;
                let Some(stored) = stored else {
                    return Err(Error::NotFound(format!("agent session {id}")));
                };
                let current = stored
                    .as_deref()
                    .map(serde_json::from_str::<serde_json::Value>)
                    .transpose()
                    .map_err(|e| {
                        Error::Internal(format!("agent session metadata is malformed JSON: {e}"))
                    })?;
                let Some(edit) = edit(current.as_ref())? else {
                    return Ok(None);
                };
                for (key, value) in &edit.writes {
                    let value = serde_json::to_string(value).map_err(|e| {
                        Error::Internal(format!("encode agent session metadata failed: {e}"))
                    })?;
                    sqlx::query(
                        "UPDATE agent_session SET \
                         metadata = json_set(\
                             CASE \
                                 WHEN metadata IS NULL THEN '{}' \
                                 WHEN json_type(metadata) = 'object' THEN metadata \
                                 ELSE json_object('priorNonObjectMetadata', json(metadata)) \
                             END, \
                             '$.' || ?, json(?)), \
                         updated_at = ? \
                         WHERE id = ? AND workspace_id = ?",
                    )
                    .bind(key)
                    .bind(value)
                    .bind(updated_at)
                    .bind(&id.0)
                    .bind(&workspace_id.0)
                    .execute(tx.conn())
                    .await
                    .map_err(|e| {
                        Error::Internal(format!("edit agent session metadata failed: {e}"))
                    })?;
                }
                Ok(Some(edit))
            }
            .await;
            tx.commit_with_events(body, events, || {}).await
        })
        .await
    }

    #[expect(
        clippy::option_option,
        reason = "same signature as the public Store method"
    )]
    #[expect(clippy::too_many_arguments)]
    pub async fn set_agent_session_status_with_error_classification(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        status: AgentStatus,
        is_active: bool,
        updated_at: &str,
        stop_reason: Option<Option<String>>,
        error_code: Option<&str>,
        provider_id: Option<&str>,
    ) -> Result<()> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let current = self.get_agent_session_summary(id).await?;
        if current.workspace_id == *workspace_id
            && (current.status == AgentStatus::Deleted) != (status == AgentStatus::Deleted)
        {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::Agent(id.clone())])?;
        }
        let rows = match stop_reason {
            None => {
                // Leave stop_reason (and its timestamp/classification) untouched.
                sqlx::query(
                    "UPDATE agent_session SET status=?, is_active=?, updated_at=? \
                     WHERE id=? AND workspace_id=?",
                )
                .bind(enum_to_db(&status)?)
                .bind(i64::from(is_active))
                .bind(updated_at)
                .bind(&id.0)
                .bind(&workspace_id.0)
                .execute(self.write_pool())
                .await
                .map_err(|e| Error::Internal(format!("set agent session status failed: {e}")))?
                .rows_affected()
            }
            Some(reason) => {
                // Set or clear stop_reason: Some(None) → NULL, Some(Some(x)) → x.
                // Timestamp and classification are coupled to stop_reason: set
                // with a classified reason, cleared to NULL on clear or
                // unclassified error.
                let stop_reason_timestamp = reason.is_some().then_some(updated_at);
                let stop_reason_error_code = reason.is_some().then_some(error_code).flatten();
                let stop_reason_provider_id = stop_reason_error_code.and(provider_id);
                sqlx::query(
                    "UPDATE agent_session SET status=?, is_active=?, updated_at=?, \
                     stop_reason=?, stop_reason_timestamp=?, \
                     stop_reason_error_code=?, stop_reason_provider_id=? \
                     WHERE id=? AND workspace_id=?",
                )
                .bind(enum_to_db(&status)?)
                .bind(i64::from(is_active))
                .bind(updated_at)
                .bind(reason)
                .bind(stop_reason_timestamp)
                .bind(stop_reason_error_code)
                .bind(stop_reason_provider_id)
                .bind(&id.0)
                .bind(&workspace_id.0)
                .execute(self.write_pool())
                .await
                .map_err(|e| Error::Internal(format!("set agent session status failed: {e}")))?
                .rows_affected()
            }
        };
        if rows == 0 {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        lifecycle.settle_after_retirement().await?;
        Ok(())
    }

    pub async fn refresh_agent_session_timestamp(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        updated_at: &str,
    ) -> Result<()> {
        let rows =
            sqlx::query("UPDATE agent_session SET updated_at=? WHERE id=? AND workspace_id=?")
                .bind(updated_at)
                .bind(&id.0)
                .bind(&workspace_id.0)
                .execute(self.write_pool())
                .await
                .map_err(|e| {
                    Error::Internal(format!("refresh agent session timestamp failed: {e}"))
                })?
                .rows_affected();
        if rows == 0 {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        Ok(())
    }

    pub async fn get_agent_session_retired_at(&self, id: &AgentId) -> Result<Option<String>> {
        let row = sqlx::query("SELECT retired_at FROM agent_session WHERE id = ?")
            .bind(&id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get agent session retired_at failed: {e}")))?
            .ok_or_else(|| Error::NotFound(format!("agent session {id}")))?;
        Ok(row.get::<Option<String>, _>("retired_at"))
    }

    pub async fn set_agent_session_retired_at(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        retired_at: Option<&str>,
        updated_at: &str,
    ) -> Result<bool> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let current: Option<Option<String>> = sqlx::query_scalar(
            "SELECT retired_at FROM agent_session WHERE id=? AND workspace_id=?",
        )
        .bind(&id.0)
        .bind(&workspace_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("read agent retirement binding failed: {e}")))?;
        if current.is_some_and(|current| current.is_some() != retired_at.is_some()) {
            lifecycle.begin(&[crate::RepositoryLifecycleKey::Agent(id.clone())])?;
        }
        // Compare-and-set: the write only lands when it is a real state
        // transition (set requires currently-NULL, clear requires
        // currently-set), so two concurrent retire/restore requests cannot
        // both observe the transition and double-emit the lifecycle event.
        let guard = if retired_at.is_some() {
            "retired_at IS NULL"
        } else {
            "retired_at IS NOT NULL"
        };
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE agent_session SET retired_at=?, updated_at=? \
             WHERE id=? AND workspace_id=? AND {guard}"
        )))
        .bind(retired_at)
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set agent session retired_at failed: {e}")))?
        .rows_affected();
        lifecycle.settle_after_retirement().await?;
        Ok(rows > 0)
    }

    pub async fn set_agent_session_retired_at_if_idle(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        retired_at: &str,
        updated_at: &str,
    ) -> Result<RetireIfIdleOutcome> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let current: Option<(Option<String>, String)> = sqlx::query_as(
            "SELECT retired_at, status FROM agent_session WHERE id=? AND workspace_id=?",
        )
        .bind(&id.0)
        .bind(&workspace_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("read agent retirement state failed: {e}")))?;
        let Some((current_retired_at, current_status)) = current else {
            return Ok(RetireIfIdleOutcome::NotFound);
        };
        if current_retired_at.is_some() {
            return Ok(RetireIfIdleOutcome::AlreadyRetired);
        }
        let parsed_status: AgentStatus = enum_from_db(&current_status)?;
        if parsed_status.is_running_turn() {
            return Ok(RetireIfIdleOutcome::RunningTurn);
        }
        lifecycle.begin(&[crate::RepositoryLifecycleKey::Agent(id.clone())])?;
        let running = running_turn_statuses_sql();
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE agent_session SET retired_at=?, updated_at=? \
             WHERE id=? AND workspace_id=? AND retired_at IS NULL \
             AND status NOT IN ({running})"
        )))
        .bind(retired_at)
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set agent session retired_at_if_idle failed: {e}")))?
        .rows_affected();
        lifecycle.settle_after_retirement().await?;
        if rows > 0 {
            return Ok(RetireIfIdleOutcome::Retired);
        }
        let after: Option<(Option<String>, String)> = sqlx::query_as(
            "SELECT retired_at, status FROM agent_session WHERE id=? AND workspace_id=?",
        )
        .bind(&id.0)
        .bind(&workspace_id.0)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("re-read agent retirement state failed: {e}")))?;
        match after {
            None => Ok(RetireIfIdleOutcome::NotFound),
            Some((Some(_), _)) => Ok(RetireIfIdleOutcome::AlreadyRetired),
            Some((None, _)) => Ok(RetireIfIdleOutcome::RunningTurn),
        }
    }

    pub async fn clear_completion_report(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        updated_at: &str,
    ) -> Result<bool> {
        // Conditional UPDATE: only modify rows where completion_report IS NOT NULL.
        // This avoids the expensive get_agent_session_with_transcript call (which loads the full
        // message log) at the start of every turn. rows_affected tells us whether
        // a report was present and cleared.
        let rows = sqlx::query(
            "UPDATE agent_session SET completion_report=NULL, \
             completion_report_timestamp=NULL, updated_at=? \
             WHERE id=? AND workspace_id=? AND completion_report IS NOT NULL",
        )
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("clear completion report failed: {e}")))?
        .rows_affected();
        // rows_affected > 0 means a report was cleared; 0 means either no session
        // found, workspace mismatch, or no report was set. Distinguish the error
        // case (session not found / workspace mismatch) with a lightweight lookup.
        if rows == 0 {
            // Verify the session exists and workspace matches. Only SELECT id to
            // avoid loading the full message log.
            let exists = sqlx::query_scalar::<_, String>(
                "SELECT id FROM agent_session WHERE id=? AND workspace_id=?",
            )
            .bind(&id.0)
            .bind(&workspace_id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("verify agent session failed: {e}")))?;
            if exists.is_none() {
                return Err(Error::NotFound(format!("agent session {id}")));
            }
            // Session exists but no report was set — the common case.
            return Ok(false);
        }
        Ok(true)
    }

    pub async fn set_attention_request(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        kind: &str,
        reason: &str,
        timestamp: &str,
    ) -> Result<()> {
        let rows = sqlx::query(
            "UPDATE agent_session SET attention_request_kind=?, \
             attention_request_reason=?, attention_request_timestamp=?, updated_at=? \
             WHERE id=? AND workspace_id=?",
        )
        .bind(kind)
        .bind(reason)
        .bind(timestamp)
        .bind(timestamp)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set attention request failed: {e}")))?
        .rows_affected();
        if rows == 0 {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        Ok(())
    }

    pub async fn clear_attention_request(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        updated_at: &str,
        events: Option<&TxEvents<'_, bool>>,
    ) -> Result<bool> {
        let mut tx = SqliteEventTx::begin(self).await?;
        let body = async {
            let rows = sqlx::query(
                "UPDATE agent_session SET attention_request_kind=NULL, \
                 attention_request_reason=NULL, attention_request_timestamp=NULL, updated_at=? \
                 WHERE id=? AND workspace_id=? AND attention_request_kind IS NOT NULL",
            )
            .bind(updated_at)
            .bind(&id.0)
            .bind(&workspace_id.0)
            .execute(tx.conn())
            .await
            .map_err(|e| Error::Internal(format!("clear attention request failed: {e}")))?
            .rows_affected();
            if rows == 0 {
                let exists = sqlx::query_scalar::<_, String>(
                    "SELECT id FROM agent_session WHERE id=? AND workspace_id=?",
                )
                .bind(&id.0)
                .bind(&workspace_id.0)
                .fetch_optional(tx.conn())
                .await
                .map_err(|e| Error::Internal(format!("verify agent session failed: {e}")))?;
                if exists.is_none() {
                    return Err(Error::NotFound(format!("agent session {id}")));
                }
                // Session exists but no request was pending — the common case.
                return Ok(false);
            }
            Ok(true)
        }
        .await;
        tx.commit_with_events(body, events, || {}).await
    }

    pub async fn clear_blocker_request_if_matches(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        reason: &str,
        timestamp: Option<&str>,
        updated_at: &str,
        events: Option<&TxEvents<'_, bool>>,
    ) -> Result<bool> {
        let mut tx = SqliteEventTx::begin(self).await?;
        let body = async {
            let rows = sqlx::query(
                "UPDATE agent_session SET attention_request_kind=NULL, \
                 attention_request_reason=NULL, attention_request_timestamp=NULL, updated_at=? \
                 WHERE id=? AND workspace_id=? AND attention_request_kind='blocker' \
                 AND attention_request_reason=? AND attention_request_timestamp IS ?",
            )
            .bind(updated_at)
            .bind(&id.0)
            .bind(&workspace_id.0)
            .bind(reason)
            .bind(timestamp)
            .execute(tx.conn())
            .await
            .map_err(|e| Error::Internal(format!("resolve blocker failed: {e}")))?
            .rows_affected();
            Ok(rows != 0)
        }
        .await;
        tx.commit_with_events(body, events, || {}).await
    }

    pub async fn surface_attention_request(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        timestamp: &str,
        events: &TxEvents<'_, AttentionRequestState>,
    ) -> Result<AttentionRequestState> {
        let mut tx = SqliteEventTx::begin(self).await?;
        let body = async {
            let row: Option<(Option<String>, Option<String>)> = sqlx::query_as(
                "SELECT attention_request_kind, attention_request_timestamp FROM agent_session \
                 WHERE id=? AND workspace_id=?",
            )
            .bind(&id.0)
            .bind(&workspace_id.0)
            .fetch_optional(tx.conn())
            .await
            .map_err(|e| Error::Internal(format!("read attention request failed: {e}")))?;
            let (kind, stored) =
                row.ok_or_else(|| Error::NotFound(format!("agent session {id}")))?;
            Ok(AttentionRequestState::of(
                kind.as_deref(),
                stored.as_deref(),
                timestamp,
            ))
        }
        .await;
        tx.commit_with_events(body, Some(events), || {}).await
    }

    pub async fn set_agent_effort_levels(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        levels: Option<&[String]>,
        updated_at: &str,
    ) -> Result<bool> {
        let encoded = effort_levels_to_db(levels.map(<[String]>::to_vec).as_ref())?;
        let rows = sqlx::query(
            "UPDATE agent_session SET effort_levels=?, updated_at=? \
             WHERE id=? AND workspace_id=? AND effort_levels IS NOT ?",
        )
        .bind(&encoded)
        .bind(updated_at)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .bind(&encoded)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("set effort levels failed: {e}")))?
        .rows_affected();
        if rows == 0 {
            let exists = sqlx::query_scalar::<_, String>(
                "SELECT id FROM agent_session WHERE id=? AND workspace_id=?",
            )
            .bind(&id.0)
            .bind(&workspace_id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("verify agent session failed: {e}")))?;
            if exists.is_none() {
                return Err(Error::NotFound(format!("agent session {id}")));
            }
            // Session exists with the identical set — the common case.
            return Ok(false);
        }
        Ok(true)
    }

    pub async fn reset_all_active_flags(&self) -> Result<usize> {
        let rows = sqlx::query("UPDATE agent_session SET is_active=0 WHERE is_active=1")
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("reset active flags failed: {e}")))?
            .rows_affected();
        Ok(usize::try_from(rows).unwrap_or(usize::MAX))
    }

    pub async fn set_acp_session_id(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        acp_session_id: &str,
    ) -> Result<()> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let current = self.get_agent_session_summary(id).await?;
        if current.workspace_id != *workspace_id {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        match current.acp_session_id.as_deref() {
            Some(existing) if existing == acp_session_id => return Ok(()),
            Some(_) => return Err(Error::Internal("acpSessionId is write-once".to_string())),
            None => {}
        }
        lifecycle.begin(&[crate::RepositoryLifecycleKey::Agent(id.clone())])?;
        sqlx::query("UPDATE agent_session SET acp_session_id=? WHERE id=? AND workspace_id=?")
            .bind(acp_session_id)
            .bind(&id.0)
            .bind(&workspace_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("set acp session id failed: {e}")))?;
        lifecycle.settle_after_retirement().await?;
        Ok(())
    }

    pub async fn replace_acp_session_id(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected_old: &str,
        new_acp_session_id: &str,
    ) -> Result<String> {
        let current = self.get_agent_session_summary(id).await?;
        if current.workspace_id != *workspace_id {
            return Err(Error::NotFound(format!("agent session {id}")));
        }
        match current.acp_session_id.as_deref() {
            // The id we failed to load is still canonical → swap in the fresh one.
            Some(existing) if existing == expected_old => {
                self.write_acp_session_id(workspace_id, id, Some(expected_old), new_acp_session_id)
                    .await
            }
            // Diverged (a concurrent recreate already swapped) → reuse the stored
            // canonical value instead of clobbering it.
            Some(existing) => Ok(existing.to_string()),
            // Nothing stored to clobber → set the fresh id.
            None => {
                self.write_acp_session_id(workspace_id, id, None, new_acp_session_id)
                    .await
            }
        }
    }

    /// CAS-guarded `acp_session_id` write helper shared by the writing
    /// branches of [`Store::replace_acp_session_id`]. Re-reads the stored id
    /// inside the write transaction and compares it (NULL-safe) against
    /// `expected_old` so the caller's read → write window cannot clobber a
    /// concurrent swap; on a mismatch it writes nothing and returns the
    /// stored canonical id. Returns the id that is canonical after the call.
    ///
    /// In the same transaction as the id write it folds the session's current
    /// `token_usage` snapshot into `token_usage_baseline` (component-wise
    /// saturating sum, NULL treated as zero) and clears the snapshot
    /// (monorepo#737). Malformed
    /// stored JSON decodes to `None` (mirroring
    /// [`Store::get_workspace_agent_usage_data`]) and is treated as zero. The
    /// write-once first set ([`Store::set_acp_session_id`]) does NOT share this
    /// helper and never touches the baseline.
    ///
    /// Uses raw `BEGIN IMMEDIATE` (same pattern as
    /// `Store::update_workspace_token_usage` / `insert_events`, monorepo#783):
    /// IMMEDIATE mode acquires the RESERVED (write) lock upfront — readers may
    /// still proceed, especially in WAL mode — avoiding the
    /// DEFERRED-mode lock-upgrade race (read → write inside one transaction)
    /// that intermittently fails with `SQLITE_BUSY` (code 5). With
    /// `max_connections=1` on the write pool, concurrent writers serialize at
    /// `pool.acquire()` instead. The CAS-loss early return happens before any
    /// write statement, so the guard's COMMIT closes a read-only transaction —
    /// there is no partial write to undo and the connection never returns to
    /// the pool with a transaction open.
    async fn write_acp_session_id(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected_old: Option<&str>,
        acp_session_id: &str,
    ) -> Result<String> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let mut conn =
            self.write_pool().acquire().await.map_err(|e| {
                Error::Internal(format!("replace acp session id acquire failed: {e}"))
            })?;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .map_err(|e| Error::Internal(format!("replace acp session id begin failed: {e}")))?;

        let body_result = Self::write_acp_session_id_in_transaction(
            &mut conn,
            workspace_id,
            id,
            expected_old,
            acp_session_id,
            || lifecycle.begin(&[crate::RepositoryLifecycleKey::Agent(id.clone())]),
        )
        .await
        .map(|outcome| outcome.canonical);

        let result = crate::commit_with_rollback_guard(
            conn,
            body_result,
            "replace acp session id commit failed",
        )
        .await;
        lifecycle.finish(result).await
    }

    /// Shared transaction body; the caller owns serialization and commit/rollback.
    /// The hook runs only before an actual changing, existing-row write. Legacy
    /// callers retain their canonical fallback; strict callers inspect the count.
    pub(crate) async fn write_acp_session_id_in_transaction(
        conn: &mut sqlx::SqliteConnection,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        expected_old: Option<&str>,
        acp_session_id: &str,
        before_write: impl FnOnce() -> Result<()>,
    ) -> Result<crate::repository_lifecycle::initialization::AcpSessionWriteOutcome> {
        use crate::repository_lifecycle::initialization::AcpSessionWriteOutcome;
        let row = sqlx::query(
            "SELECT acp_session_id, token_usage, token_usage_baseline FROM agent_session \
             WHERE id=? AND workspace_id=?",
        )
        .bind(&id.0)
        .bind(&workspace_id.0)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|e| Error::Internal(format!("replace acp session id read failed: {e}")))?;
        let stored_id = row
            .as_ref()
            .and_then(|r| r.get::<Option<String>, _>("acp_session_id"));
        if stored_id.as_deref() != expected_old {
            // The stored id changed between the caller's CAS read and this
            // transaction: treat it as a CAS loss and keep the canonical
            // value (falling back to the fresh id only if the row
            // vanished). Nothing has been written, so committing below is
            // a no-op close of a read-only transaction.
            return Ok(AcpSessionWriteOutcome {
                canonical: stored_id.unwrap_or_else(|| acp_session_id.to_string()),
                rows_affected: 0,
                statement_dispatched: false,
            });
        }
        let row_exists = row.is_some();
        let (snapshot, baseline): (Option<TokenUsageTotals>, Option<TokenUsageTotals>) = row
            .map_or((None, None), |r| {
                (
                    r.get::<Option<String>, _>("token_usage")
                        .and_then(|s| serde_json::from_str(&s).ok()),
                    r.get::<Option<String>, _>("token_usage_baseline")
                        .and_then(|s| serde_json::from_str(&s).ok()),
                )
            });
        let folded = match (&baseline, &snapshot) {
            (None, None) => None,
            (b, s) => {
                let b = b.clone().unwrap_or_default();
                let s = s.clone().unwrap_or_default();
                Some(TokenUsageTotals {
                    input_tokens: b.input_tokens.saturating_add(s.input_tokens),
                    output_tokens: b.output_tokens.saturating_add(s.output_tokens),
                    cache_read_tokens: b.cache_read_tokens.saturating_add(s.cache_read_tokens),
                    cache_creation_tokens: b
                        .cache_creation_tokens
                        .saturating_add(s.cache_creation_tokens),
                    thought_tokens: b.thought_tokens.saturating_add(s.thought_tokens),
                    // Cost is cumulative per ACP session exactly like the
                    // counters, so the fold banks it the same way (§5.23).
                    cost: UsageCost::merge(b.cost.as_ref(), s.cost.as_ref()),
                })
            }
        };
        let folded_json = folded
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| Error::Internal(format!("encode token_usage_baseline failed: {e}")))?;
        if expected_old != Some(acp_session_id) && row_exists {
            before_write()?;
        }
        let rows_affected = sqlx::query(
            "UPDATE agent_session SET acp_session_id=?, token_usage_baseline=?, \
             token_usage=NULL WHERE id=? AND workspace_id=?",
        )
        .bind(acp_session_id)
        .bind(folded_json)
        .bind(&id.0)
        .bind(&workspace_id.0)
        .execute(&mut *conn)
        .await
        .map_err(|e| Error::Internal(format!("replace acp session id failed: {e}")))?
        .rows_affected();
        Ok(AcpSessionWriteOutcome {
            canonical: acp_session_id.to_string(),
            rows_affected,
            statement_dispatched: true,
        })
    }

    pub async fn delete_agent_session(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
    ) -> Result<bool> {
        self.delete_agent_session_inner(workspace_id, id, true)
            .await
    }

    /// Only for workspace deletion after its recovery and desktop sweeps have
    /// completed, with workspace writers stopped. Keep ownership checks and
    /// all other child sweeps identical to standalone agent deletion.
    pub(super) async fn delete_workspace_agent_session(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
    ) -> Result<bool> {
        self.delete_agent_session_inner(workspace_id, id, false)
            .await
    }

    async fn delete_agent_session_inner(
        &self,
        workspace_id: &WorkspaceId,
        id: &AgentId,
        cleanup_scope: bool,
    ) -> Result<bool> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        // Confirm the session exists under THIS workspace before touching any
        // children — the pre-delete statements are keyed by agent id alone, so
        // a mismatched workspace id must remain a no-op exactly like before.
        // Not retried: this runs under lifecycle serialization, and a failure
        // here has no side effects. The sweep steps after
        // `release_serialization` run in the busy-retry window instead, so a
        // saturated writer cannot fail the delete half-way (intent-hq/intent#7705).
        let exists: Option<i64> =
            sqlx::query_scalar("SELECT 1 FROM agent_session WHERE id = ? AND workspace_id = ?")
                .bind(&id.0)
                .bind(&workspace_id.0)
                .fetch_optional(self.write_pool())
                .await
                .map_err(|e| Error::Internal(format!("delete agent session check failed: {e}")))?;
        if exists.is_none() {
            return Ok(false);
        }
        lifecycle.begin(&[crate::RepositoryLifecycleKey::Agent(id.clone())])?;
        lifecycle.release_serialization();
        delete_in_bounded_batches(
            self.write_pool(),
            DELETE_PAYLOAD_BATCH_SQL,
            &id.0,
            DELETE_CASCADE_BATCH,
        )
        .await?;
        delete_in_bounded_batches(
            self.write_pool(),
            DELETE_MESSAGE_BATCH_SQL,
            &id.0,
            DELETE_CASCADE_BATCH,
        )
        .await?;
        // Retired hooks/monitors and queued messages can also accumulate.
        // Drain them before the session cascade, including delivery markers
        // referencing either endpoint of a parent/child pair.
        for sql in delete_agent_metadata_batch_statements() {
            delete_in_bounded_batches(self.write_pool(), &sql, &id.0, DELETE_CASCADE_BATCH).await?;
        }
        // Recovery history has no FK cascade. There is at most one row per
        // agent; require both owners so inconsistent metadata is not erased.
        if cleanup_scope {
            crate::with_write_txn_retry(|| async {
                sqlx::query("DELETE FROM interrupted_agent WHERE agent_id = ? AND workspace_id = ?")
                    .bind(&id.0)
                    .bind(&workspace_id.0)
                    .execute(self.write_pool())
                    .await
                    .map_err(|e| {
                        Error::Internal(format!("delete agent recovery history failed: {e}"))
                    })
            })
            .await?;
        }
        if !cleanup_scope {
            // Workspace teardown already removed private desktop state before
            // any session deletion, with runtime writers stopped. Keep this
            // path batch-aware instead of opening a scope transaction per agent.
            let result = crate::with_write_txn_retry(|| async {
                sqlx::query(DELETE_AGENT_SESSION_SQL)
                    .bind(&id.0)
                    .bind(&workspace_id.0)
                    .execute(self.write_pool())
                    .await
                    .map_err(|e| Error::Internal(format!("delete agent session failed: {e}")))
            })
            .await?;
            lifecycle.settle_after_retirement().await?;
            return Ok(result.rows_affected() > 0);
        }
        // The private desktop scope and the session row go in one transaction;
        // a busy or saturated writer retries the whole transaction (#7705).
        let result = crate::with_write_txn_retry(|| async {
            let mut tx = self
                .write_pool()
                .begin()
                .await
                .map_err(|e| Error::Internal(format!("delete agent transaction: {e}")))?;
            crate::desktop_repo::delete_desktop_scope(&mut tx, workspace_id, Some(id)).await?;
            let result = sqlx::query(DELETE_AGENT_SESSION_SQL)
                .bind(&id.0)
                .bind(&workspace_id.0)
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("delete agent session failed: {e}")))?;
            tx.commit()
                .await
                .map_err(|e| Error::Internal(format!("delete agent commit: {e}")))?;
            Ok(result)
        })
        .await?;
        lifecycle.settle_after_retirement().await?;
        Ok(result.rows_affected() > 0)
    }
}

pub(crate) const DELETE_AGENT_SESSION_SQL: &str =
    "DELETE FROM agent_session WHERE id = ? AND workspace_id = ?";

/// Shared with query-plan regressions for explicit batches and hidden FK work.
pub(crate) fn delete_agent_metadata_batch_statements() -> impl Iterator<Item = String> {
    [
        ("agent_queue", "agent_id = ?1"),
        ("hook", "agent_id = ?1"),
        ("pr_monitor", "agent_id = ?1"),
        (
            "completion_wake_delivery",
            "parent_agent_id = ?1 OR child_agent_id = ?1",
        ),
        (
            "advisory_wake_delivery",
            "parent_agent_id = ?1 OR child_agent_id = ?1",
        ),
    ]
    .into_iter()
    .map(|(table, predicate)| {
        format!(
            "DELETE FROM {table} WHERE rowid IN \
                 (SELECT rowid FROM {table} WHERE {predicate} LIMIT ?2)"
        )
    })
}

/// Max child rows removed per statement in session/workspace delete sweeps.
pub(crate) const DELETE_CASCADE_BATCH: i64 = 500;

/// One batch of a session's payload rows (envelope-owned AND pre-staged
/// orphans — both carry `agent_id`). Seeks via `idx_agent_message_payload_agent`
/// (0109); the rowid subquery stands in for `DELETE ... LIMIT`, which the
/// bundled `SQLite` build does not enable.
const DELETE_PAYLOAD_BATCH_SQL: &str = "DELETE FROM agent_message_payload WHERE rowid IN \
     (SELECT rowid FROM agent_message_payload WHERE agent_id = ? LIMIT ?)";

/// One batch of a session's `agent_message` rows. Seeks via an
/// `agent_id`-prefixed index (the planner picks `idx_agent_message_agent_role_seq`,
/// 0064); the per-row AFTER DELETE triggers (FTS 0074, payload 0109) keep the
/// side tables aligned.
const DELETE_MESSAGE_BATCH_SQL: &str = "DELETE FROM agent_message WHERE rowid IN \
     (SELECT rowid FROM agent_message WHERE agent_id = ? LIMIT ?)";

/// Run `sql` (one bounded cleanup batch, binding the scope id then `batch`)
/// until it removes fewer rows than the batch size. Each execution is its own
/// implicit write transaction, and the yield between batches lets other
/// writers queued on the pool interleave. Returns the number of non-empty
/// batches executed.
///
/// Each batch runs in the busy-retry window ([`crate::with_write_txn_retry`]),
/// so a write-pool acquire timeout or `SQLITE_BUSY` while another writer holds
/// the single connection is waited out instead of failing the whole sweep
/// (intent-hq/intent#7705). A retry is safe: a timed-out acquire ran nothing,
/// a busy statement rolled back, and a batch only removes up to `batch`
/// matching rows.
pub(crate) async fn delete_in_bounded_batches(
    pool: &crate::StorePool,
    sql: &str,
    scope_id: &str,
    batch: i64,
) -> Result<u64> {
    let mut batches = 0u64;
    loop {
        let removed = crate::with_write_txn_retry(|| async {
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(scope_id)
                .bind(batch)
                .execute(pool)
                .await
                .map_err(|e| Error::Internal(format!("batched cascade delete failed: {e}")))
        })
        .await?
        .rows_affected();
        if removed > 0 {
            batches += 1;
        }
        if removed < batch.unsigned_abs() {
            return Ok(batches);
        }
        tokio::task::yield_now().await;
    }
}

fn map_session_row(row: &SqliteRow) -> Result<AgentSession> {
    map_session_row_with_heavy_cols(
        row,
        col(row, "system_prompt")?,
        json_col_from_db(col(row, "image_blocks")?, "image_blocks")?,
        col(row, "initial_message")?,
    )
}

pub(crate) fn map_session_summary_row(row: &SqliteRow) -> Result<AgentSessionSummary> {
    map_session_row_with_heavy_cols(row, None, None, None).map(AgentSessionSummary::from_session)
}

fn map_session_row_with_heavy_cols(
    row: &SqliteRow,
    system_prompt: Option<String>,
    image_blocks: Option<serde_json::Value>,
    initial_message: Option<String>,
) -> Result<AgentSession> {
    let backend: Option<String> = col(row, "backend_session_id")?;
    let parent: Option<String> = col(row, "parent_agent_id")?;
    let task_note: Option<String> = col(row, "task_note_id")?;
    let metadata_raw: Option<String> = col(row, "metadata")?;
    let metadata = match metadata_raw {
        Some(raw) if !raw.is_empty() => Some(
            serde_json::from_str::<serde_json::Value>(&raw).map_err(|e| {
                Error::Internal(format!("decode agent session metadata failed: {e}"))
            })?,
        ),
        _ => None,
    };
    let (model, provider) = normalize_compound_model(col(row, "model")?, col(row, "provider")?);
    // agent-session-literal: allow — the row mapper must read every persisted column; a new field has to fail to compile here until it is mapped
    Ok(AgentSession {
        id: AgentId(col(row, "id")?),
        workspace_id: WorkspaceId(col(row, "workspace_id")?),
        parent_agent_id: parent.map(AgentId),
        backend_session_id: backend.map(AgentId),
        acp_session_id: col(row, "acp_session_id")?,
        name: col(row, "name")?,
        name_explicitly_set: col::<i64>(row, "name_explicitly_set")? != 0,
        model,
        reasoning_effort: col(row, "reasoning_effort")?,
        effort_levels: effort_levels_from_db(col(row, "effort_levels")?)?,
        provider,
        specialist: col(row, "specialist")?,
        status: enum_from_db::<AgentStatus>(&col::<String>(row, "status")?)?,
        is_active: col::<i64>(row, "is_active")? != 0,
        system_prompt,
        // Loaded separately by the caller; derived `stats` is never persisted.
        messages: Vec::new(),
        stats: None,
        task_note_id: task_note.map(NoteId::from),
        skip_auto_commit: col::<i64>(row, "skip_auto_commit")? != 0,
        completion_report: col(row, "completion_report")?,
        completion_report_timestamp: col(row, "completion_report_timestamp")?,
        attention_request_kind: col(row, "attention_request_kind")?,
        attention_request_reason: col(row, "attention_request_reason")?,
        attention_request_timestamp: col(row, "attention_request_timestamp")?,
        delegation_depth: col(row, "delegation_depth")?,
        initial_message,
        context_references: json_col_from_db(
            col(row, "context_references")?,
            "context_references",
        )?,
        image_blocks,
        file_blocks: json_col_from_db(col(row, "file_blocks")?, "file_blocks")?,
        is_background: col::<i64>(row, "is_background")? != 0,
        metadata,
        stop_reason: col(row, "stop_reason")?,
        stop_reason_timestamp: col(row, "stop_reason_timestamp")?,
        stop_reason_error_code: col(row, "stop_reason_error_code")?,
        stop_reason_provider_id: col(row, "stop_reason_provider_id")?,
        // Derived on emit by the service layer (monorepo#940); never persisted.
        session_corrupted: false,
        pending_delete_at: None,
        retired_at: col(row, "retired_at")?,
        notifications_muted: col::<i64>(row, "notifications_muted")? != 0,
        pinned: col::<i64>(row, "pinned")? != 0,
        permission_policy: col(row, "permission_policy")?,
        auto_approve_proposed_workspaces: col::<i64>(row, "auto_approve_proposed_workspaces")? != 0,
        goal: col(row, "goal")?,
        goal_set_by: goal_set_by_from_db(col(row, "goal_set_by")?),
        harness_version: col(row, "harness_version")?,
        harness_features: json_col_from_db(col(row, "harness_features")?, "harness_features")?,
        created_at: col(row, "created_at")?,
        updated_at: col(row, "updated_at")?,
    })
}

/// Lenient read-time backstop for legacy compound `provider:model` ids
/// (migration 0113's split, applied on read so a row the migration has not
/// touched — e.g. one written by an older daemon after this build's
/// migrations ran — still never surfaces a compound id). Split on the FIRST
/// ':' with the old prefix-wins precedence: a non-empty prefix overwrites
/// `provider`, the remainder becomes the model. Malformed leading colons
/// carry no provider information and are stripped; an empty remainder
/// normalizes to `None`. Colon-free ids (incl. effort-lookalikes such as
/// `opus[1m]`) pass through untouched. Read-only: nothing is written back.
///
/// Non-idempotence caveat: a theoretical MULTI-colon id (`a:b:c`) is not a
/// fixed point of this split — migration 0113 stores it as
/// (provider `a`, model `b:c`), and this backstop then re-splits the stored
/// model to (provider `b`, model `c`), discarding the migrated provider. No
/// real model id contains a ':' (the wire rejects compound ids), so this is
/// accepted rather than special-cased.
#[must_use]
pub fn normalize_compound_model(
    model: Option<String>,
    provider: Option<String>,
) -> (Option<String>, Option<String>) {
    let Some(raw) = model else {
        return (None, provider);
    };
    if !raw.contains(':') {
        return (Some(raw), provider);
    }
    let trimmed = raw.trim_start_matches(':');
    if let Some((prefix, rest)) = trimmed.split_once(':') {
        let model = (!rest.is_empty()).then(|| rest.to_string());
        (model, Some(prefix.to_string()))
    } else {
        let model = (!trimmed.is_empty()).then(|| trimmed.to_string());
        (model, provider)
    }
}

/// Encode `agent_session.metadata` for persistence: `None` → SQL `NULL`,
/// `Some(value)` → the JSON-serialized string. Kept local to this module so
/// `insert_agent_session` and `update_agent_session` share the same shape.
pub(crate) fn encode_metadata(value: Option<&serde_json::Value>) -> Result<Option<String>> {
    match value {
        None => Ok(None),
        Some(v) => Ok(Some(serde_json::to_string(v).map_err(|e| {
            Error::Internal(format!("encode agent session metadata failed: {e}"))
        })?)),
    }
}

const MESSAGE_COLUMNS: &str = "id, agent_id, seq, role, content, metadata, created_at";

/// Insert-side alias of [`MESSAGE_COLUMNS`]. The 0097 `thumbnails` column is
/// no longer written — write-time thumbnail maps land in the 0108
/// `agent_message_payload` side table instead (reads fall back to the legacy
/// column for pre-0108 rows; see [`Store::get_agent_message_thumbnails`]).
const MESSAGE_INSERT_COLUMNS: &str = MESSAGE_COLUMNS;

/// Build the write-time thumbnail side-table row for `content` (0097 map,
/// 0108 storage), or `None` when the message needs none. Generation failure
/// inside is non-fatal (logged per block); a serialization failure of the
/// map itself is also non-fatal — thumbnails are an optimization, never
/// worth failing the message write.
///
/// Generation decodes + downscales + re-encodes the image (hundreds of ms of
/// CPU for a multi-MB screenshot), so callers MUST await this BEFORE opening
/// the write transaction / entering the `with_write_txn_retry` closure — never
/// inside — and the work itself runs on a blocking thread, off the tokio
/// worker. The same hop stamps the intrinsic `width`/`height` onto the
/// message's base64 `image` blocks (v10.7 sidecar; header-only decode) and
/// returns the stamped content — `None` when no block needed stamping — so
/// the thumbnail map and the persisted blocks come from one clone. The cheap
/// `needs_dimensions` / `needs_thumbnails` pre-checks keep the common
/// no-image message free of the clone + thread hop.
async fn image_dimensions_and_thumbnails(
    content: &serde_json::Value,
) -> (
    Option<serde_json::Value>,
    Option<crate::message_payload::PayloadRow>,
) {
    if !crate::message_thumbnails::needs_dimensions(content)
        && !crate::message_thumbnails::needs_thumbnails(content)
    {
        return (None, None);
    }
    let mut owned = content.clone();
    let (stamped, map) = match tokio::task::spawn_blocking(move || {
        let stamped = crate::message_thumbnails::stamp_image_dimensions(&mut owned);
        let map = if crate::message_thumbnails::needs_thumbnails(&owned) {
            crate::message_thumbnails::generate_message_thumbnails(&owned)
        } else {
            None
        };
        (stamped.then_some(owned), map)
    })
    .await
    {
        Ok(out) => out,
        Err(e) => {
            tracing::warn!(
                error = %e,
                "image dimension/thumbnail task failed; persisting blocks as-is"
            );
            return (None, None);
        }
    };
    let Some(map) = map else {
        return (stamped, None);
    };
    let row = match serde_json::to_vec(&map) {
        Ok(json) => {
            let (encoding, body) = crate::message_payload::encode_body(&json);
            Some(crate::message_payload::PayloadRow {
                block_ordinal: crate::message_payload::THUMBNAILS_ORDINAL,
                kind: crate::message_payload::KIND_THUMBNAILS,
                encoding,
                body,
            })
        }
        Err(e) => {
            tracing::warn!(error = %e, "encode message thumbnails failed; persisting none");
            None
        }
    };
    (stamped, row)
}

/// One message content prepared for persistence by
/// [`content_col_and_payload_rows`].
pub(crate) struct PreparedContent {
    /// The `content` column value.
    pub(crate) content_json: String,
    /// The `agent_message_payload` rows to insert alongside.
    pub(crate) payload_rows: Vec<crate::message_payload::PayloadRow>,
    /// The caller's content with intrinsic `width`/`height` stamped on its
    /// image blocks — what the column actually holds — or `None` when no
    /// block needed stamping (the caller's value is what was persisted).
    pub(crate) stamped: Option<serde_json::Value>,
}

/// Prepare one message content for persistence: the `content` column value
/// (image blocks stamped with `width`/`height`; slim when any heavy body
/// crossed the 0108 extraction threshold) plus the `agent_message_payload`
/// rows to insert alongside — extracted bodies and the write-time thumbnails
/// map. Extraction + compression of a multi-MB body is CPU-bound, so like
/// thumbnail generation it runs on a blocking thread and MUST be awaited
/// BEFORE the write transaction opens; the cheap `needs_extraction` pre-check
/// keeps the common all-small message free of the clone + thread hop, and
/// the blocking task consumes the one clone it is handed (`extract_payloads`
/// takes the value) — no second multi-MB copy.
pub(crate) async fn content_col_and_payload_rows(
    content: &serde_json::Value,
) -> Result<PreparedContent> {
    let (stamped, thumbnails_row) = image_dimensions_and_thumbnails(content).await;
    let content = stamped.as_ref().unwrap_or(content);
    let extracted = if crate::message_payload::needs_extraction(content) {
        let owned = content.clone();
        Some(
            tokio::task::spawn_blocking(move || crate::message_payload::extract_payloads(owned))
                .await
                .map_err(|e| Error::Internal(format!("payload extraction task failed: {e}")))??,
        )
    } else {
        None
    };
    let (to_encode, mut rows) = match extracted {
        Some((slim, rows)) => (std::borrow::Cow::Owned(slim), rows),
        None => (std::borrow::Cow::Borrowed(content), Vec::new()),
    };
    let content_json = serde_json::to_string(to_encode.as_ref())
        .map_err(|e| Error::Internal(format!("encode message content failed: {e}")))?;
    if let Some(row) = thumbnails_row {
        rows.push(row);
    }
    Ok(PreparedContent {
        content_json,
        payload_rows: rows,
        stamped,
    })
}

/// [`content_col_and_payload_rows`] for a whole batch, positionally aligned
/// with `messages`. Awaited before the batch write transaction opens, so a
/// `SQLITE_BUSY` retry re-runs only the SQL, never the extraction/image work.
pub(crate) async fn batch_content_cols_and_payload_rows(
    messages: &[OwnedBatchMessage],
) -> Result<Vec<PreparedContent>> {
    let mut out = Vec::with_capacity(messages.len());
    for (_, content, _, _) in messages {
        out.push(content_col_and_payload_rows(content).await?);
    }
    Ok(out)
}

/// Upsert SQL for one `agent_message_payload` row. `ON CONFLICT DO UPDATE`
/// (not plain INSERT) so a pre-staged row (0109, intent-hq/intent#3884
/// part 2) is overwritten rather than a constraint violation: mid-turn
/// re-staging of a re-patched block, and a finalizing append whose content
/// still carries a heavy body that was also staged, both land on an existing
/// key. The 0109 stats UPDATE trigger keeps `conversation_bytes` balanced
/// across the overwrite. One-shot appends never conflict (fresh message id,
/// orphans reaped at owned daemon startup), so this is a no-op for them.
const PAYLOAD_UPSERT_SQL: &str = "INSERT INTO agent_message_payload \
     (message_id, agent_id, block_ordinal, kind, encoding, body) \
     VALUES (?,?,?,?,?,?) \
     ON CONFLICT(message_id, block_ordinal, kind) \
     DO UPDATE SET encoding = excluded.encoding, body = excluded.body";

/// One full-body side row prepared by [`Store::compact_tool_payloads_before`]:
/// the key of the row to delete plus the `*_replay` row replacing it.
struct CompactedPayloadRow {
    message_id: String,
    agent_id: String,
    block_ordinal: i64,
    kind: String,
    replay_kind: &'static str,
    replay_encoding: &'static str,
    replay_body: Vec<u8>,
}

/// Insert (upsert, see [`PAYLOAD_UPSERT_SQL`]) one message's prepared
/// `agent_message_payload` rows inside the caller's write transaction.
async fn insert_payload_rows(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    message_id: &str,
    agent_id: &str,
    rows: &[crate::message_payload::PayloadRow],
) -> Result<()> {
    for row in rows {
        sqlx::query(PAYLOAD_UPSERT_SQL)
            .bind(message_id)
            .bind(agent_id)
            .bind(row.block_ordinal)
            .bind(row.kind)
            .bind(row.encoding)
            .bind(&row.body)
            .execute(&mut **tx)
            .await
            .map_err(|e| Error::Internal(format!("insert message payload failed: {e}")))?;
    }
    Ok(())
}

/// SQL scalar expression extracting the searchable plain text of an
/// `agent_message` row (aliased `m`) for the `agent_message_fts` index
/// (0074). Mirrors the search-side `message_text` extraction
/// (intent-services `search_ops`) so index and preview agree: a bare JSON
/// string is used as-is, an array of content blocks contributes each block's
/// string `text` field joined by single spaces (order pinned to the array
/// index via aggregate `ORDER BY`, `SQLite` 3.44+), and any other shape falls
/// back to its compact JSON encoding. The `json_valid` guard keeps non-JSON
/// content (impossible from the store's serde-encoded write paths) from
/// erroring the statement. The 0211 migration's triggers/backfill embed the
/// same expression; keep them in sync.
const MESSAGE_FTS_TEXT_SQL: &str = "CASE \
    WHEN json_valid(m.content) = 0 THEN m.content \
    WHEN json_type(m.content) = 'text' THEN m.content ->> '$' \
    WHEN json_type(m.content) = 'array' THEN COALESCE(\
        (SELECT group_concat(m.content ->> (je.fullkey || '.text'), ' ' ORDER BY je.key) \
           FROM json_each(m.content) AS je \
          WHERE json_type(m.content, je.fullkey || '.text') = 'text'), '') \
    ELSE json(m.content) END";

/// Rebuild `agent_message_search_ctx` and `agent_message_fts` (0211) from
/// `agent_message` on `conn`, which must already be inside a write
/// transaction: clear both, give every user/assistant message of an existing
/// session a new search id, and index its text under that id. Used by the
/// offline derived-index repair (`crate::derived_index`).
pub(crate) async fn rebuild_agent_message_search(conn: &mut sqlx::SqliteConnection) -> Result<()> {
    sqlx::query("INSERT INTO agent_message_fts(agent_message_fts) VALUES('delete-all')")
        .execute(&mut *conn)
        .await
        .map_err(|e| Error::Internal(format!("fts rebuild delete-all failed: {e}")))?;
    sqlx::query("DELETE FROM agent_message_search_ctx")
        .execute(&mut *conn)
        .await
        .map_err(|e| Error::Internal(format!("search ctx rebuild clear failed: {e}")))?;
    sqlx::query(
        "INSERT INTO agent_message_search_ctx(message_id, agent_id, workspace_id, role) \
         SELECT m.id, m.agent_id, s.workspace_id, m.role \
         FROM agent_message m JOIN agent_session s ON s.id = m.agent_id \
         WHERE m.role IN ('user', 'assistant') ORDER BY m.rowid",
    )
    .execute(&mut *conn)
    .await
    .map_err(|e| Error::Internal(format!("search ctx rebuild backfill failed: {e}")))?;
    let backfill = format!(
        "INSERT INTO agent_message_fts(rowid, text) \
         SELECT c.search_id, {MESSAGE_FTS_TEXT_SQL} \
         FROM agent_message_search_ctx c JOIN agent_message m ON m.id = c.message_id"
    );
    sqlx::query(sqlx::AssertSqlSafe(backfill.as_str()))
        .execute(&mut *conn)
        .await
        .map_err(|e| Error::Internal(format!("fts rebuild backfill failed: {e}")))?;
    Ok(())
}

/// `search.messages` `preferWorkspaceId` ranking boost, in bm25 units,
/// subtracted from the bm25 rank (lower = better) of matches owned by the
/// preferred workspace. Large enough to lift a preferred-workspace match above
/// equally-relevant (and modestly better-scoring) matches elsewhere, small
/// enough that a decisively better match from another workspace still wins.
const PREFER_WORKSPACE_BOOST: f64 = 1.0;

/// `search.messages` archived-workspace ranking penalty, in bm25 units,
/// added to the bm25 rank (lower = better) of matches owned by an archived
/// workspace. Mirrors [`PREFER_WORKSPACE_BOOST`] so equally-relevant matches
/// tier as preferred workspace → other active workspaces → archived
/// workspaces, while a decisively better match from an archived workspace
/// still wins.
const ARCHIVED_WORKSPACE_PENALTY: f64 = 1.0;

/// Bounded provenance hydration for selected search hits. Screen and Edited
/// envelopes each allow 262144 UTF-16 units (up to 768 KiB UTF-8); leave
/// room for both and the owner wrapper.
/// Oversized or malformed metadata leaves the raw preview unchanged.
pub(crate) const MESSAGE_PREVIEW_METADATA_MAX_BYTES: usize = 2_097_152;

/// One `search.messages` hit from [`Store::search_agent_messages_fts`]: the
/// message/agent ids and result-row context (owning workspace, agent display
/// name, role, decoded content, timestamp) plus the adjusted bm25 rank
/// (lower = more relevant).
#[derive(Debug, Clone)]
pub struct MessageFtsMatch {
    pub metadata: Option<serde_json::Value>,
    pub message_id: String,
    pub agent_id: String,
    pub workspace_id: String,
    pub agent_name: String,
    pub role: String,
    pub content: serde_json::Value,
    pub created_at: String,
    pub rank: f64,
}

impl Store {
    /// `search.messages` backing query: bm25-ranked hits from the
    /// `agent_message_fts` index (0074), joined back to `agent_message` /
    /// `agent_session` for the ids and result-row context. `match_expr` must
    /// already be valid FTS5 query syntax (callers sanitize user input —
    /// see `intent_search::fts_match_expr`). `workspace_id` is a hard scope
    /// filter (`None` → all workspaces); `agent_id`/`role` narrow further.
    /// `prefer_workspace_id` is a soft ranking boost: matches from that
    /// workspace get [`PREFER_WORKSPACE_BOOST`] subtracted from their bm25
    /// rank (lower = better), so they outrank equally-relevant matches from
    /// other workspaces without excluding anyone. Matches owned by an
    /// archived workspace get [`ARCHIVED_WORKSPACE_PENALTY`] added to their
    /// rank regardless of `prefer_workspace_id`, tiering equally-relevant
    /// matches preferred → other active → archived — both adjustments are
    /// soft, so a decisively better bm25 match still wins. Rows order by
    /// adjusted rank, then newest-first, one row per matching message.
    /// `limit` `None` → no cap.
    ///
    /// Result `content` is served AS STORED — externalized heavy bodies
    /// (0108 `agent_message_payload`) are NOT hydrated back, so a matching
    /// message carries the write-time slim preview + `*Truncated`/`*Bytes`
    /// flags where a full body would be. Safe for today's caller (the
    /// service layer slims result content anyway, and heavy tool bodies are
    /// not in the FTS text — [`MESSAGE_FTS_TEXT_SQL`] extracts `.text`
    /// fields only); a future full-fidelity consumer must hydrate
    /// explicitly.
    ///
    /// Shape (monorepo#3529, monorepo#4127): ranking and result
    /// materialization split into two phases inside one statement, and —
    /// critically — the ranking phase never touches `agent_message` at all.
    /// The #3529 two-phase split kept `content`/`created_at` (overflow-page
    /// reads) out of the ranking pass but still joined `agent_message` (for
    /// `agent_id`) + `agent_session` per FTS candidate — one random page
    /// read into a fat multi-KB-row table per matching row, O(matches), so
    /// broad terms on a grown corpus breached the 1s budget again (#4127).
    /// The inner subquery now resolves the workspace scope filter and the
    /// prefer/archived rank adjustments from the dense `search_id`-keyed
    /// `agent_message_search_ctx` table (0112, re-keyed in 0211; short TEXT
    /// columns, many rows per page) plus the tiny `workspace` table,
    /// tiebreaks equal ranks by `search_id DESC` (insertion-order-newest),
    /// and applies the
    /// LIMIT; the outer query joins `content`, `created_at` and the session
    /// context back for just the returned rows and orders the final page by
    /// the documented `rank/created_at/id` key. The optional filters are
    /// spliced in only when present, so the common unfiltered search never
    /// evaluates per-candidate `? IS NULL` guards.
    ///
    /// Accepted trade-off: the selection-phase tiebreak is
    /// insertion-order-newest, which equals timestamp-newest only while
    /// search-id order matches `created_at` order. Two write paths break
    /// that alignment — [`Store::replace_agent_messages`] (delete +
    /// re-insert gives the transcript fresh search ids with preserved
    /// timestamps) and session import via
    /// [`Store::insert_agent_session_with_messages`] (historical timestamps
    /// land at fresh search ids). For such rows, an
    /// exact-rank tie straddling the LIMIT cutoff may select a different —
    /// equally-ranked — row than the timestamp tiebreak would (the final
    /// page's internal ordering is unaffected). Restoring exact timestamp
    /// selection would mean reading `created_at` during ranking, which is
    /// precisely the overflow-page cost this shape removes; see
    /// `search_messages_fts_rowid_tiebreak_divergence_after_import`.
    ///
    /// The statement itself is built by [`search_messages_fts_sql`] so the
    /// plan-shape regression guard EXPLAINs the exact production SQL.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn search_agent_messages_fts(
        &self,
        match_expr: &str,
        workspace_id: Option<&WorkspaceId>,
        agent_id: Option<&str>,
        role: Option<&str>,
        prefer_workspace_id: Option<&WorkspaceId>,
        limit: Option<i64>,
    ) -> Result<Vec<MessageFtsMatch>> {
        dispatch!(self, backend => backend.search_agent_messages_fts(match_expr, workspace_id, agent_id, role, prefer_workspace_id, limit).await)
    }

    /// Append a message to an agent's insert-only log, minting a `UUIDv7` id and
    /// the next monotonic `seq`, and return the persisted [`AgentMessage`].
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if allocating the next `seq`, encoding the message, or the insert transaction fails.
    pub async fn append_agent_message(
        &self,
        agent_id: &AgentId,
        role: &str,
        content: &serde_json::Value,
        created_at: &str,
    ) -> Result<AgentMessage> {
        dispatch!(self, backend => backend.append_agent_message(agent_id, role, content, created_at).await)
    }

    /// Append a message with a caller-supplied `metadata` payload
    /// (`agent.sendMessage`'s `messageMetadata`, PROTOCOL §5.5). The metadata is
    /// stored verbatim as JSON on the row and round-trips on transcript reads;
    /// callers with no per-message metadata continue to use
    /// [`Store::append_agent_message`] which stores `NULL`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if allocating the next `seq`, encoding the message, or the insert transaction fails.
    pub async fn append_agent_message_with_metadata(
        &self,
        agent_id: &AgentId,
        role: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
    ) -> Result<AgentMessage> {
        dispatch!(self, backend => backend.append_agent_message_with_metadata(agent_id, role, content, metadata, created_at).await)
    }

    /// Append a message with a caller-supplied id (the assistant turn mints its
    /// `messageId` at turn start so streaming block ids `{messageId}:{index}`
    /// match the persisted blocks — CS-0 D1), allocating the next monotonic
    /// `seq` and returning the persisted [`AgentMessage`].
    ///
    /// ## Transaction boundary
    ///
    /// The next-seq SELECT runs first in autocommit mode; the message INSERT
    /// then commits together with the matching `agent_session` last-message
    /// preview column update (0066) — plus `last_message_role` (0070) and
    /// `last_message_id` (0088) for user/assistant appends — in one write
    /// transaction — `user` and
    /// `assistant` appends are by construction the session's newest message of
    /// their role, so the columns are overwritten unconditionally (other roles
    /// keep the bare INSERT). The schema enforces `UNIQUE(agent_id, seq)`, so
    /// concurrent appends racing on the SELECT phase will cause one INSERT to
    /// fail with a constraint violation.
    ///
    /// **Crash safety**: Because `seq` is computed as `COALESCE(MAX(seq), -1) + 1`
    /// rather than a persisted counter, a crash between SELECT and INSERT does
    /// NOT create a durable gap — the next caller recomputes seq from the same
    /// MAX. Only the INSERT transaction commits data, so once it completes the
    /// message row (and its preview column) is durable. No committed message can
    /// be lost. Assistant-message append
    /// (the streaming path) is additionally protected by the `AgentManager`'s
    /// per-agent single-flight slot, serializing turns for one agent and
    /// eliminating the seq-race window on that hot path. User-message appends
    /// (sendMessage, sendQueuedMessageNow, wake delivery) can still race if fired
    /// concurrently for one agent, but the UNIQUE constraint will reject
    /// duplicates rather than silently corrupting the seq order.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if allocating the next `seq`, encoding the message/metadata, or the insert transaction fails.
    pub async fn append_agent_message_with_id(
        &self,
        agent_id: &AgentId,
        id: &str,
        role: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
    ) -> Result<AgentMessage> {
        dispatch!(self, backend => backend.append_agent_message_with_id(agent_id, id, role, content, metadata, created_at).await)
    }

    /// Append with daemon-trusted origin provenance. Opaque metadata never
    /// changes this classification.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` when provenance lookup, serialization, or the
    /// atomic message and counter write fails.
    #[expect(clippy::too_many_arguments)]
    pub async fn append_agent_message_with_provenance(
        &self,
        agent_id: &AgentId,
        id: &str,
        role: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
        origin: UsageMessageOrigin,
    ) -> Result<AgentMessage> {
        dispatch!(self, backend => backend.append_agent_message_with_provenance(agent_id, id, role, content, metadata, created_at, origin).await)
    }

    /// [`Store::append_agent_message_with_provenance`] for the holder of
    /// `claim` (a delivery claim): the write guards the claim's lease in its
    /// own transaction, so once the lease is lost (lapsed, taken over, or
    /// released) it fails with `Error::LeaseLost` and writes nothing.
    ///
    /// # Errors
    ///
    /// `Error::LeaseLost` when the claim is no longer held; otherwise as
    /// [`Store::append_agent_message_with_provenance`].
    #[expect(clippy::too_many_arguments)]
    pub async fn append_agent_message_guarded(
        &self,
        agent_id: &AgentId,
        id: &str,
        role: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
        origin: UsageMessageOrigin,
        claim: &crate::LeaseKeeper,
    ) -> Result<AgentMessage> {
        let held = claim.lease().await;
        let lease = crate::completion_watch_repo::held_claim(&held, claim)?;
        dispatch!(self, backend => backend.append_agent_message_guarded(agent_id, id, role, content, metadata, created_at, origin, lease).await)
    }

    /// Stage one completed content block's heavy payload into
    /// `agent_message_payload` BEFORE the owning `agent_message` envelope row
    /// exists (0109, intent-hq/intent#3884 part 2) — the envelope lands once,
    /// at turn end, under the `message_id` minted at turn start, via
    /// [`Store::append_agent_message_prestaged`], which adopts the staged
    /// rows. Returns the block's placeholder form (the shared slim-projection
    /// preview + `*Truncated`/`*Bytes` flags) when a body was staged — the
    /// caller MUST substitute it at `block_ordinal` in its in-memory content
    /// so the finalizing append writes only the delta — or `None` when the
    /// block carries no over-threshold heavy body (nothing staged; keep the
    /// block as-is). Re-staging the same block (a re-patched tool result)
    /// upserts the row in place. The `agent_session` row must exist (FK).
    /// Staged rows are invisible to every read path until the envelope adopts
    /// them; if the turn never finalizes they are deleted by
    /// [`Store::delete_prestaged_agent_message_payloads`] (in-process abort)
    /// or reaped at [`Store::open_for_daemon`] (daemon died mid-turn).
    ///
    /// Extraction + compression of a multi-MB body is CPU-bound and runs on a
    /// blocking thread, mirroring the one-shot append path.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if encoding the extracted body or the upsert
    /// fails (including the 0109 guard trigger, when an envelope with this id
    /// already exists under a different agent).
    pub async fn prestage_agent_message_payload(
        &self,
        agent_id: &AgentId,
        message_id: &str,
        block_ordinal: usize,
        block: &serde_json::Value,
    ) -> Result<Option<serde_json::Value>> {
        dispatch!(self, backend => backend.prestage_agent_message_payload(agent_id, message_id, block_ordinal, block).await)
    }

    /// [`Store::append_agent_message_with_id`] for a turn that pre-staged its
    /// heavy payloads via [`Store::prestage_agent_message_payload`] (0109,
    /// intent-hq/intent#3884 part 2). `content` is the turn's final content
    /// WITH the placeholder blocks returned by the prestage calls substituted
    /// in: placeholder blocks extract nothing (their rows are already staged
    /// under `id` and are adopted by the envelope INSERT), so this writes
    /// only the delta — the slim content column plus any rows not staged
    /// mid-turn (late heavy blocks, the thumbnails map). Staged rows the
    /// final content no longer references (a block re-patched below the
    /// threshold, or removed) are deleted in the same transaction — a stale
    /// row would otherwise be spliced over the inline field on hydration. A
    /// placeholder block with no staged row is logged and left as-is (the
    /// heavy body is unrecoverable; reads serve the stored preview).
    ///
    /// The returned [`AgentMessage`] echoes `content` as passed (placeholders
    /// included, image blocks stamped with their `width`/`height` like every
    /// append); full-fidelity read paths hydrate the staged bodies back,
    /// byte-identical to a one-shot append of the pre-extraction content.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if allocating the next `seq`, encoding the
    /// message/metadata, reading the staged rows, or the insert transaction
    /// fails.
    pub async fn append_agent_message_prestaged(
        &self,
        agent_id: &AgentId,
        id: &str,
        role: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
    ) -> Result<AgentMessage> {
        dispatch!(self, backend => backend.append_agent_message_prestaged(agent_id, id, role, content, metadata, created_at).await)
    }

    /// [`Store::append_agent_message_prestaged`] for the closed assistant row
    /// of a steer split (PROTOCOL §5.5 "Steered row order"). The split moved
    /// the running tool calls out of the row, so the finished blocks after
    /// them sit lower: each `(old, new)` in `payload_moves` re-keys the body
    /// staged at block ordinal `old` to `new`, in the append's transaction.
    /// A failed append (a duplicate id included) moves nothing.
    ///
    /// # Errors
    ///
    /// As [`Store::append_agent_message_prestaged`], plus a failed move.
    pub async fn append_split_agent_message(
        &self,
        agent_id: &AgentId,
        id: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
        payload_moves: &[(usize, usize)],
    ) -> Result<AgentMessage> {
        dispatch!(self, backend => backend.append_split_agent_message(agent_id, id, content, metadata, created_at, payload_moves).await)
    }

    /// Delete `message_id`'s pre-staged `agent_message_payload` rows after an
    /// in-process turn failure (the envelope will never be appended). Guarded:
    /// a no-op returning 0 when the owning `agent_message` row exists — a
    /// persisted message's payload rows are only removed by its own delete
    /// cascade. Rows staged by a turn the daemon died in (no chance to call
    /// this) are reaped at [`Store::open_for_daemon`] instead. Returns the number of
    /// rows deleted.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn delete_prestaged_agent_message_payloads(&self, message_id: &str) -> Result<u64> {
        dispatch!(self, backend => backend.delete_prestaged_agent_message_payloads(message_id).await)
    }

    /// Whether `agent_id` has at least one persisted non-empty `assistant`
    /// message — `get_agent_messages(agent_id, None)?.iter().any(|m| m.role ==
    /// "assistant")` minus the empty rows a turn that failed before any output
    /// leaves, without reading or decoding the transcript. One seek of
    /// the `(agent_id, role, seq)` index, so the cost does not grow with the
    /// conversation; it answers the per-turn "is this the first turn?" check.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn agent_has_assistant_message(&self, agent_id: &AgentId) -> Result<bool> {
        dispatch!(self, backend => backend.agent_has_assistant_message(agent_id).await)
    }

    /// Whether an `assistant` message follows `agent_id`'s latest `user`
    /// message — exactly the transcript test "the last `user` row exists and
    /// some later row is `assistant`" over `get_agent_messages(agent_id,
    /// None)`, without reading or decoding the transcript. Two seeks of the
    /// `(agent_id, role, seq)` index; it answers the quota-failover "was the
    /// cut-short turn partially answered?" check at turn start.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn agent_has_assistant_after_last_user(&self, agent_id: &AgentId) -> Result<bool> {
        dispatch!(self, backend => backend.agent_has_assistant_after_last_user(agent_id).await)
    }

    /// Read an agent's messages in chronological (`seq` ascending) order. When
    /// `limit` is set, returns the most-recent `limit` messages (still ordered
    /// oldest→newest), matching `agent.getConversation` (PROTOCOL §5.5).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_messages(
        &self,
        agent_id: &AgentId,
        limit: Option<i64>,
    ) -> Result<Vec<AgentMessage>> {
        dispatch!(self, backend => backend.get_agent_messages(agent_id, limit).await)
    }

    /// Read an agent's whole log shaped for recovery replay (`history_xml`):
    /// every externalized heavy body — full row or retention-pruned
    /// `*_replay` row alike — is spliced in as the replay-preview block
    /// contract (`intent_core::replay_preview`: the heavy field becomes the
    /// middle-truncated preview string at `replay_chars`, plus the additive
    /// `inputReplayOriginalChars` / `outputReplayOriginalChars` count), so a
    /// block renders byte-identically whether or not the sweep has already
    /// compacted it. Legacy inline-body blocks are returned as stored.
    ///
    /// Message SELECT and payload SELECT share one read snapshot like
    /// [`Store::get_agent_messages`]. Side rows are paged by rowid in
    /// small batches and each full body is decoded → stringified → truncated
    /// as soon as it is read (offloaded to `spawn_blocking` when a page exceeds
    /// the zlib threshold), so at most one page of full bodies is ever
    /// materialized at once — never the whole transcript's. Rows whose
    /// message is missing from the log (0109 staged rows) are skipped.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_messages_for_replay(
        &self,
        agent_id: &AgentId,
        replay_chars: usize,
    ) -> Result<Vec<AgentMessage>> {
        dispatch!(self, backend => backend.get_agent_messages_for_replay(agent_id, replay_chars).await)
    }

    /// Tool-payload retention sweep (`agents.toolPayloadRetentionDays`):
    /// compact every FULL-body side row (`tool_use_input` /
    /// `tool_result_output`) whose owning `agent_message.created_at` sorts
    /// before `cutoff_iso` (RFC 3339 UTC, lexicographic compare like every
    /// other `created_at` cutoff) into its `*_replay` row — body decoded,
    /// stringified and middle-truncated to `replay_chars` with the shared
    /// `intent_core::replay_preview` helpers — and delete the full row.
    /// The replay row body is the JSON object
    /// `{"text": <preview>, "originalChars": <N>}`
    /// ([`crate::message_payload::ReplayPreview`]), `encoding` none|zlib like
    /// every other row; bodies already under the cap are converted too, so
    /// every pruned block has the same shape. Returns the number of rows
    /// compacted.
    ///
    /// Work is chunked (≤ 500 rows per scan + one write transaction per
    /// chunk) so the sweep never holds the write lock for long; the CPU-bound
    /// decode/truncate of a chunk runs on a blocking thread BEFORE its
    /// transaction opens. The join on `agent_message` means 0109 staged rows
    /// (no message row yet) and thumbnails rows are never touched. Delete +
    /// insert inside one transaction keep the 0108/0109 `conversation_bytes`
    /// triggers balanced, and a re-run finds nothing left to convert
    /// (idempotent). A row whose message vanished between scan and write
    /// (concurrent replace/delete) is skipped, never re-created.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn compact_tool_payloads_before(
        &self,
        cutoff_iso: &str,
        replay_chars: usize,
    ) -> Result<u64> {
        dispatch!(self, backend => backend.compact_tool_payloads_before(cutoff_iso, replay_chars).await)
    }

    /// The newest non-`system` message of an agent's log, hydrated as a
    /// single row — the pending-questions tail anchor (PROTOCOL §5.5). Trailing
    /// `system` rows are skipped inside SQL (a backwards walk over the
    /// `UNIQUE(agent_id, seq)` index), so per-call cost is one statement and
    /// at most ONE decoded message regardless of transcript size — the
    /// service-layer alternative pages full rows (content blobs included)
    /// back until it finds a non-system row. `None` when the log is empty or
    /// all-system.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_last_non_system_message(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<AgentMessage>> {
        dispatch!(self, backend => backend.get_last_non_system_message(agent_id).await)
    }

    /// Queue IDs whose user transcript rows already committed. Shutdown
    /// recovery uses this narrow metadata projection to avoid replaying an
    /// append whose acknowledgement was lost to cancellation.
    ///
    /// # Errors
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn persisted_queue_message_ids(
        &self,
        agent_id: &AgentId,
    ) -> Result<std::collections::HashSet<String>> {
        dispatch!(self, backend => backend.persisted_queue_message_ids(agent_id).await)
    }

    /// One message of an agent's log by row id, hydrated as a single row —
    /// the pending-questions marker resolver (PROTOCOL §5.5). One statement
    /// over the primary key, at most ONE decoded message regardless of
    /// transcript size. `None` when the id is unknown or belongs to a
    /// different agent.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_message_by_id(
        &self,
        agent_id: &AgentId,
        message_id: &str,
    ) -> Result<Option<AgentMessage>> {
        dispatch!(self, backend => backend.get_agent_message_by_id(agent_id, message_id).await)
    }

    /// Hydrate only ONE stored content block (`resolve_ordinal`) of a message
    /// plus its retention-pruned metadata from a single WAL snapshot — the
    /// `agent.getMessageBlock` fast path.
    ///
    /// Unlike [`Self::get_agent_message_by_id_with_pruned`], which reads and
    /// decodes every side-table payload row for the entire message, this reads
    /// only the inline `agent_message` row and executes a single primary-key
    /// lookup on `agent_message_payload(message_id, block_ordinal)` for the
    /// requested block (0 side-table rows for text/thinking/image blocks; at
    /// most 1–2 rows for a tool block). Sibling blocks stay at their stored
    /// inline previews.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_message_for_block_with_pruned<F>(
        &self,
        agent_id: &AgentId,
        message_id: &str,
        resolve_ordinal: F,
    ) -> Result<Option<(AgentMessage, Vec<PrunedToolPayload>)>>
    where
        F: FnOnce(&AgentMessage) -> Option<usize>,
    {
        dispatch!(self, backend => backend.get_agent_message_for_block_with_pruned(agent_id, message_id, resolve_ordinal).await)
    }

    /// [`Store::get_agent_message_by_id`] plus the message's retention-pruned
    /// heavy fields, both read from ONE WAL snapshot.
    /// The pairing matters: a sweep committing between a hydrated read
    /// and a separate pruned-metadata read would report a `*_replay` row for a
    /// block whose full body was just served (stamping a full body "pruned",
    /// flags gone), and a side-row replacement between the reads could apply
    /// the metadata to another content generation. Three indexed reads inside
    /// the snapshot — the message row by primary key, the full-payload
    /// hydration by `message_id`, and the pruned-kind metadata by `message_id`
    /// (the last two only when the message exists) — at most ONE decoded
    /// message. `None` when the id is unknown or belongs to a different agent.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_message_by_id_with_pruned(
        &self,
        agent_id: &AgentId,
        message_id: &str,
    ) -> Result<Option<(AgentMessage, Vec<PrunedToolPayload>)>> {
        dispatch!(self, backend => backend.get_agent_message_by_id_with_pruned(agent_id, message_id).await)
    }

    /// Count active, unsettled, and legacy-running delegated children.
    /// Deliberately UNSCOPED by workspace — a Chief parent can delegate into
    /// another workspace (`agent.delegate` cross-workspace), and
    /// `parent_agent_id` is globally unique. One aggregate statement forced
    /// through `idx_agent_parent`, so cost is O(this agent's children), never
    /// O(workspace sessions). Retired children are inert and never count.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_child_agents(&self, parent_agent_id: &AgentId) -> Result<ChildAgentCounts> {
        dispatch!(self, backend => backend.count_child_agents(parent_agent_id).await)
    }

    /// List the summary rows (no message logs, no prompt/image payloads) of
    /// every delegated child of `parent_agent_id`. Deliberately UNSCOPED by
    /// workspace for the same reason as [`Store::count_child_agents`] —
    /// delegation can cross workspaces and `parent_agent_id` is globally
    /// unique. Forced through `idx_agent_parent`, so cost is O(this agent's
    /// children). Used by the retire guard/cascade to walk the descendant
    /// tree (§5.5).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_child_agent_summaries(
        &self,
        parent_agent_id: &AgentId,
    ) -> Result<Vec<AgentSessionSummary>> {
        dispatch!(self, backend => backend.list_child_agent_summaries(parent_agent_id).await)
    }

    /// Compatibility helper for callers that only need the legacy unsettled
    /// count. New snapshot code uses [`Store::count_child_agents`] so both
    /// counts come from one indexed aggregate statement.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_unsettled_child_agents(&self, parent_agent_id: &AgentId) -> Result<u64> {
        dispatch!(self, backend => backend.count_unsettled_child_agents(parent_agent_id).await)
    }

    /// Total number of messages logged for an agent (`agent.getConversation`
    /// `totalMessages`).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn count_agent_messages(&self, agent_id: &AgentId) -> Result<i64> {
        dispatch!(self, backend => backend.count_agent_messages(agent_id).await)
    }

    /// 0-based chronological (`seq` ascending) position of one message within
    /// an agent's log — the `aroundMessageId` seek anchor for
    /// `agent.getConversation` (PROTOCOL §5.5). Metadata-only: counts earlier
    /// rows over the `UNIQUE(agent_id, seq)` index without fetching or
    /// decoding any `content`. An unknown message id (or a row belonging to a
    /// different agent) resolves to `None`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_message_index(
        &self,
        agent_id: &AgentId,
        message_id: &str,
    ) -> Result<Option<i64>> {
        dispatch!(self, backend => backend.get_agent_message_index(agent_id, message_id).await)
    }

    /// Read one offset window of an agent's messages in chronological (`seq`
    /// ascending) order — the rows at positions `offset..offset+limit` counted
    /// from the oldest message, matching a `start..end` window from the
    /// service-layer pagination contract (`page_window`). Unlike
    /// [`Store::get_agent_messages`], which hydrates the whole log before the
    /// caller slices it, this selects and decodes only the requested page.
    /// Out-of-range windows (offset at/past the end, or an empty log) return
    /// an empty vec. Negative inputs are clamped to zero.
    ///
    /// This is the FULL-FIDELITY page read: externalized heavy bodies (0108)
    /// are hydrated back. The default-slim conversation path must use
    /// [`Store::get_agent_messages_page_as_stored`] instead — slimming a
    /// hydrated page would decompress and materialize every multi-MB body
    /// only to throw it away.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_messages_page(
        &self,
        agent_id: &AgentId,
        offset: i64,
        limit: i64,
    ) -> Result<Vec<AgentMessage>> {
        dispatch!(self, backend => backend.get_agent_messages_page(agent_id, offset, limit).await)
    }

    /// [`Store::get_agent_messages_page`] without 0108 payload hydration:
    /// content is served AS STORED, so a block whose heavy body was
    /// externalized carries the write-time slim preview +
    /// `*Truncated`/`*Bytes` flags in the body's position. That stored
    /// placeholder is byte-identical to what the serve-time slim projection
    /// produces (`intent_core::slim_heavy_body`, shared transform), which
    /// makes this the slim-projection page read: zero side-table access,
    /// zero decompression, cost O(stored page bytes) no matter how many
    /// multi-MB bodies the page's messages own. NOT for full-fidelity
    /// serving — hydrated wire shapes come from
    /// [`Store::get_agent_messages_page`].
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_messages_page_as_stored(
        &self,
        agent_id: &AgentId,
        offset: i64,
        limit: i64,
    ) -> Result<Vec<AgentMessage>> {
        dispatch!(self, backend => backend.get_agent_messages_page_as_stored(agent_id, offset, limit).await)
    }

    /// Bounded keyset read for progressive history. Admission includes the row
    /// crossing the stored-byte budget, so no fetched/enriched suffix is thrown
    /// away and even an oversized single message makes progress. At most eight
    /// rows are materialized; no payload side-table bodies are hydrated.
    /// Returns the trigger-maintained count from the same read snapshot, so an
    /// append cannot land between the count and newest-row boundary. Reading
    /// the count never scans the transcript, including on continuation batches.
    ///
    /// # Errors
    /// Returns an error if the database read or row decoding fails.
    pub async fn get_agent_history_batch(
        &self,
        agent_id: &AgentId,
        before_seq: Option<i64>,
        limit: usize,
    ) -> Result<(Vec<AgentMessage>, u64)> {
        dispatch!(self, backend => backend.get_agent_history_batch(agent_id, before_seq, limit).await)
    }

    /// Read an agent's user-role messages as lightweight index items in
    /// chronological (`seq` ascending) order — the unpaged
    /// `agent.listUserMessages` projection (PROTOCOL §5.5). Equivalent to
    /// [`Self::get_agent_user_message_index_page`] with no page bound.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation or a row decode
    /// fails.
    pub async fn get_agent_user_message_index(
        &self,
        agent_id: &AgentId,
        preview_chars: usize,
    ) -> Result<Vec<UserMessageIndexItem>> {
        dispatch!(self, backend => backend.get_agent_user_message_index(agent_id, preview_chars).await)
    }

    /// Read an agent's user-role messages as lightweight index items in
    /// chronological (`seq` ascending) order — the `agent.listUserMessages`
    /// projection (PROTOCOL §5.5). Bounded cost by construction: user rows
    /// are selected, their plain text extracted ([`MESSAGE_FTS_TEXT_SQL`],
    /// the same expression the FTS index uses), and the preview truncated to
    /// `preview_chars` characters (`SQLite` `substr` counts characters, so the
    /// cut is char-boundary safe) all inside SQL — full `content` blobs are
    /// never transferred out of the database or decoded. `metadata` is
    /// projected inside SQL down to the classification fields
    /// ([`project_user_message_index_metadata`]), so heavy keys such as an
    /// event notification's `events` payload never leave the database
    /// either (intent-hq/intent#8278).
    ///
    /// With a `page`, only the newest `page.limit` rows strictly older than
    /// `page.before_seq` (all rows when `None`) are read, still returned
    /// oldest→newest; [`UserMessageIndexPage::next_before_seq`] is the `seq`
    /// of the oldest returned row when older rows remain.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation or a row decode
    /// fails.
    pub async fn get_agent_user_message_index_page(
        &self,
        agent_id: &AgentId,
        preview_chars: usize,
        page: Option<UserMessageIndexPageRequest>,
    ) -> Result<UserMessageIndexPage> {
        dispatch!(self, backend => backend.get_agent_user_message_index_page(agent_id, preview_chars, page).await)
    }

    /// Read the persisted image-thumbnail maps (0097) for the message ids in
    /// `message_ids`, keyed by message id. Only rows with a non-NULL
    /// `thumbnails` column appear in the result — the common all-text page
    /// returns an empty map. One bounded SELECT sized by the page (slim reads
    /// only; the full-fidelity read path never calls this). Each value is the
    /// stored JSON map `{"<image ordinal>": {"data", "mimeType"}}`; a row
    /// whose stored JSON fails to decode is skipped with a WARN (slim reads
    /// then degrade to data-omitted flags, same as a legacy row).
    ///
    /// New (0108) maps live in `agent_message_payload` (`kind =
    /// 'thumbnails'`); the LEFT JOIN keeps serving the legacy 0097 column for
    /// pre-0108 rows, side-table value winning when both exist.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_agent_message_thumbnails(
        &self,
        agent_id: &AgentId,
        message_ids: &[String],
    ) -> Result<std::collections::HashMap<String, serde_json::Value>> {
        dispatch!(self, backend => backend.get_agent_message_thumbnails(agent_id, message_ids).await)
    }

    /// Atomically clear the agent's message log and reinsert `messages` under
    /// fresh 0-based monotonic `seq` values. Row ids are minted here (`UUIDv7`)
    /// so callers cannot smuggle stale ids across the swap; the returned
    /// [`AgentMessage`]s carry the new id/`seq` pairing. Used by the FE's
    /// edit-truncate transcript-mutation path (`agent.replaceMessages`,
    /// PROTOCOL §5.5). Callers are expected to reject busy sessions before
    /// invoking this (message-log mutations must not race an in-flight turn).
    /// Both `agent_session` last-message preview columns (0066),
    /// `last_message_role` (0070), and `last_message_id` (0088) are
    /// recomputed from the replacement batch inside the same transaction
    /// (NULL when the batch has no message of that role / no user/assistant
    /// message).
    /// Uses whole-transaction retry to eliminate `SQLITE_BUSY` (code 5) failures
    /// during lock upgrade under concurrent load (STAB-7).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn replace_agent_messages(
        &self,
        agent_id: &AgentId,
        messages: &[ReplaceMessage<'_>],
    ) -> Result<Vec<AgentMessage>> {
        dispatch!(self, backend => backend.replace_agent_messages(agent_id, messages).await)
    }

    /// Atomically drop every message of `agent_id` with `seq >= first_dropped_seq`
    /// and leave the rest UNTOUCHED — ids, `seq`, and every
    /// `agent_message_payload` side row (full-body, retention-pruned
    /// `*_replay`, thumbnails) of the kept rows survive as stored. Used by the
    /// `agent.editAndRegenerate` truncation, which keeps a prefix the store
    /// already holds: reminting it through [`Store::replace_agent_messages`]
    /// would re-extract the kept content from its hydrated form, and a block
    /// the sweep has already compacted hydrates to its slim placeholder (the
    /// `*_replay` row is not a full body), so re-extraction skipped it and the
    /// cascade dropped the replay preview for good — the next recovery replay
    /// then rendered the 2 KiB head instead of the marked middle-truncated
    /// body, and `agent.getMessageBlock` lost its `*Pruned` evidence.
    /// Returns the number of rows deleted. The dropped rows' side rows go with
    /// them through the 0109 cascade trigger (`conversation_bytes` stays
    /// balanced through the stats triggers), and the `agent_session`
    /// last-message preview columns are recomputed from the surviving newest
    /// user / assistant rows inside the same transaction (NULL when none is
    /// left of that role). Callers are expected to reject busy sessions before
    /// invoking this, like `replace_agent_messages`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn truncate_agent_messages_from(
        &self,
        agent_id: &AgentId,
        first_dropped_seq: i64,
    ) -> Result<usize> {
        dispatch!(self, backend => backend.truncate_agent_messages_from(agent_id, first_dropped_seq).await)
    }

    /// Record an interrupted in-flight agent. Upserts: if a pending row exists
    /// (daemon restarted before resumption), updates to the latest state. Returns
    /// `true` if inserted/updated.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the upsert fails.
    pub async fn insert_interrupted_agent(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        prev_status: &str,
        interrupted_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.insert_interrupted_agent(agent_id, workspace_id, prev_status, interrupted_at).await)
    }

    /// Like [`insert_interrupted_agent`], but tags the row with a
    /// machine-readable interruption `reason` (the `InterruptReason` wire
    /// string). The wake-resume orchestrator enumerates only `system_suspend`
    /// rows, so the sleep-induced enrollment path supplies `Some("system_suspend")`
    /// while the daemon-restart / heal paths pass `None` (untouched by
    /// auto-resume). The idempotent upsert refreshes the reason too, so a row
    /// re-enrolled under a new reason carries the latest one.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the upsert fails.
    pub async fn insert_interrupted_agent_with_reason(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        prev_status: &str,
        interrupted_at: &str,
        reason: Option<&str>,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.insert_interrupted_agent_with_reason(agent_id, workspace_id, prev_status, interrupted_at, reason).await)
    }

    /// List pending interrupted agents, joined with `agent_session` (name) and
    /// workspace (title). Sessions deleted since interruption are excluded (INNER JOIN).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn list_interrupted_agents(&self) -> Result<Vec<InterruptedAgent>> {
        dispatch!(self, backend => backend.list_interrupted_agents().await)
    }

    /// Get a single pending interrupted agent by ID. Returns None if not found or not pending.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn get_interrupted_agent(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<InterruptedAgent>> {
        dispatch!(self, backend => backend.get_interrupted_agent(agent_id).await)
    }

    /// Set the resolution (resumed|abandoned) for an interrupted agent. Returns
    /// `true` if a pending row was updated, `false` if the agent was not found or
    /// already resolved (caller should fail the operation).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn set_interrupted_resolution(
        &self,
        agent_id: &AgentId,
        resolution: &str,
        resolved_at: &str,
    ) -> Result<bool> {
        dispatch!(self, backend => backend.set_interrupted_resolution(agent_id, resolution, resolved_at).await)
    }

    /// Reset an interrupted agent row back to pending (resolution=NULL, `resolved_at=NULL`).
    /// Used when a resume attempt claimed the row but failed post-claim, to restore
    /// retryability. Returns `true` if a row was updated.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn reset_interrupted_resolution(&self, agent_id: &AgentId) -> Result<bool> {
        dispatch!(self, backend => backend.reset_interrupted_resolution(agent_id).await)
    }
}

impl crate::SqliteStore {
    pub async fn search_agent_messages_fts(
        &self,
        match_expr: &str,
        workspace_id: Option<&WorkspaceId>,
        agent_id: Option<&str>,
        role: Option<&str>,
        prefer_workspace_id: Option<&WorkspaceId>,
        limit: Option<i64>,
    ) -> Result<Vec<MessageFtsMatch>> {
        let sql =
            search_messages_fts_sql(workspace_id.is_some(), agent_id.is_some(), role.is_some());
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(prefer_workspace_id.map(|w| w.0.as_str()))
            .bind(PREFER_WORKSPACE_BOOST)
            .bind(ARCHIVED_WORKSPACE_PENALTY)
            .bind(match_expr);
        if let Some(ws) = workspace_id {
            query = query.bind(ws.0.as_str());
        }
        if let Some(agent) = agent_id {
            query = query.bind(agent);
        }
        if let Some(role) = role {
            query = query.bind(role);
        }
        let rows = query
            .bind(limit.map_or(-1, |n| n.max(0)))
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("search agent messages failed: {e}")))?;
        rows.iter()
            .map(|row| {
                let content: serde_json::Value =
                    serde_json::from_str(&col::<String>(row, "content")?).map_err(|e| {
                        Error::Internal(format!("decode message content failed: {e}"))
                    })?;
                Ok(MessageFtsMatch {
                    metadata: col::<Option<String>>(row, "metadata")?
                        .filter(|raw| raw.len() <= MESSAGE_PREVIEW_METADATA_MAX_BYTES)
                        .and_then(|raw| serde_json::from_str(&raw).ok()),
                    message_id: col(row, "message_id")?,
                    agent_id: col(row, "agent_id")?,
                    workspace_id: col(row, "workspace_id")?,
                    agent_name: col(row, "agent_name")?,
                    role: col(row, "role")?,
                    content,
                    created_at: col(row, "created_at")?,
                    rank: col(row, "adjusted_rank")?,
                })
            })
            .collect()
    }

    pub async fn append_agent_message(
        &self,
        agent_id: &AgentId,
        role: &str,
        content: &serde_json::Value,
        created_at: &str,
    ) -> Result<AgentMessage> {
        let id = Uuid::now_v7().to_string();
        self.append_agent_message_with_id(agent_id, &id, role, content, None, created_at)
            .await
    }

    pub async fn append_agent_message_with_metadata(
        &self,
        agent_id: &AgentId,
        role: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
    ) -> Result<AgentMessage> {
        let id = Uuid::now_v7().to_string();
        self.append_agent_message_with_id(agent_id, &id, role, content, metadata, created_at)
            .await
    }

    pub async fn append_agent_message_with_id(
        &self,
        agent_id: &AgentId,
        id: &str,
        role: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
    ) -> Result<AgentMessage> {
        let origin = match role {
            "assistant" => UsageMessageOrigin::Agent,
            "user" => UsageMessageOrigin::Human,
            _ => UsageMessageOrigin::Excluded,
        };
        self.append_agent_message_inner(
            agent_id, id, role, content, metadata, created_at, None, origin,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    pub async fn append_agent_message_with_provenance(
        &self,
        agent_id: &AgentId,
        id: &str,
        role: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
        origin: UsageMessageOrigin,
    ) -> Result<AgentMessage> {
        self.append_agent_message_inner(
            agent_id, id, role, content, metadata, created_at, None, origin,
        )
        .await
    }

    /// [`Self::append_agent_message_with_provenance`] for the holder of
    /// `lease`: `LeaseLost` (nothing written) unless it is still held. One
    /// process writes a `SQLite` file, so the check is the guard (see
    /// `SqliteStore::guard_lease`).
    #[expect(clippy::too_many_arguments)]
    pub async fn append_agent_message_guarded(
        &self,
        agent_id: &AgentId,
        id: &str,
        role: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
        origin: UsageMessageOrigin,
        lease: &crate::Lease,
    ) -> Result<AgentMessage> {
        self.guard_lease(lease)?;
        self.append_agent_message_inner(
            agent_id, id, role, content, metadata, created_at, None, origin,
        )
        .await
    }

    pub async fn prestage_agent_message_payload(
        &self,
        agent_id: &AgentId,
        message_id: &str,
        block_ordinal: usize,
        block: &serde_json::Value,
    ) -> Result<Option<serde_json::Value>> {
        if !crate::message_payload::block_needs_extraction(block) {
            return Ok(None);
        }
        let owned = block.clone();
        let ordinal = i64::try_from(block_ordinal).unwrap_or(i64::MAX);
        let (slim, row) = tokio::task::spawn_blocking(move || {
            crate::message_payload::extract_block_payload(owned, ordinal)
        })
        .await
        .map_err(|e| Error::Internal(format!("payload extraction task failed: {e}")))??;
        let Some(row) = row else {
            return Ok(None);
        };
        let mut lifecycle = self.repository_lifecycle_write().await?;
        let mut tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| Error::Internal(format!("prestage message payload begin failed: {e}")))?;
        lifecycle.begin(&[crate::RepositoryLifecycleKey::MonitorHistory(
            agent_id.clone(),
        )])?;
        sqlx::query(PAYLOAD_UPSERT_SQL)
            .bind(message_id)
            .bind(&agent_id.0)
            .bind(row.block_ordinal)
            .bind(row.kind)
            .bind(row.encoding)
            .bind(&row.body)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("prestage message payload failed: {e}")))?;
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("prestage message payload commit failed: {e}")))?;
        lifecycle.settle_after_retirement().await?;
        Ok(Some(slim))
    }

    pub async fn append_agent_message_prestaged(
        &self,
        agent_id: &AgentId,
        id: &str,
        role: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
    ) -> Result<AgentMessage> {
        let origin = match role {
            "assistant" => UsageMessageOrigin::Agent,
            "user" => UsageMessageOrigin::Human,
            _ => UsageMessageOrigin::Excluded,
        };
        self.append_agent_message_inner(
            agent_id,
            id,
            role,
            content,
            metadata,
            created_at,
            Some(&[]),
            origin,
        )
        .await
    }

    pub async fn append_split_agent_message(
        &self,
        agent_id: &AgentId,
        id: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
        payload_moves: &[(usize, usize)],
    ) -> Result<AgentMessage> {
        self.append_agent_message_inner(
            agent_id,
            id,
            "assistant",
            content,
            metadata,
            created_at,
            Some(payload_moves),
            UsageMessageOrigin::Agent,
        )
        .await
    }

    pub async fn delete_prestaged_agent_message_payloads(&self, message_id: &str) -> Result<u64> {
        Ok(sqlx::query(
            "DELETE FROM agent_message_payload WHERE message_id = ? \
             AND NOT EXISTS (SELECT 1 FROM agent_message WHERE id = ?)",
        )
        .bind(message_id)
        .bind(message_id)
        .execute(self.write_pool())
        .await
        .map_err(|e| Error::Internal(format!("delete prestaged payloads failed: {e}")))?
        .rows_affected())
    }

    /// Shared body of [`Store::append_agent_message_with_id`] (one-shot) and
    /// [`Store::append_agent_message_prestaged`] (`prestaged` — adopt rows
    /// staged mid-turn under `id` and reconcile stale ones, after moving the
    /// listed `(old, new)` ordinals in the same transaction).
    #[expect(clippy::too_many_arguments)]
    async fn append_agent_message_inner(
        &self,
        agent_id: &AgentId,
        id: &str,
        role: &str,
        content: &serde_json::Value,
        metadata: Option<&serde_json::Value>,
        created_at: &str,
        prestaged: Option<&[(usize, usize)]>,
        origin: UsageMessageOrigin,
    ) -> Result<AgentMessage> {
        let payload_moves = crate::message_payload::ordinal_moves(prestaged.unwrap_or_default());
        // `seq` is NOT read here: the INSERT below allocates it as
        // `MAX(seq) + 1` on the single write connection, so two concurrent
        // appends for one agent (a finishing turn and an out-of-turn notice,
        // or a user send) can never compute the same value and lose a row to
        // the `UNIQUE(agent_id, seq)` check.
        let row = sqlx::query(
            "SELECT COALESCE(NULLIF(resolved_model,''), NULLIF(model,''), 'unknown') AS model, \
                    parent_agent_id \
             FROM agent_session WHERE id = ?",
        )
        .bind(&agent_id.0)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("message provenance read failed: {e}")))?;
        let usage_model = row.get::<String, _>("model");
        let parent_agent_id = row.get::<Option<String>, _>("parent_agent_id");
        // Pre-classify as non-initial (`seq = 1`) outside the write transaction;
        // if the inserted row receives `seq == 0`, re-classify with `seq = 0` inside
        // the transaction so only the conversation's first message can qualify as an
        // initial agent request.
        let timeline_meta_template = intent_core::condensed_timeline::classify_message_for_timeline(
            agent_id,
            1,
            id,
            role,
            content,
            metadata,
            created_at,
            parent_agent_id.as_deref(),
        );
        let metadata_json = match metadata {
            Some(m) => Some(
                serde_json::to_string(m)
                    .map_err(|e| Error::Internal(format!("encode message metadata failed: {e}")))?,
            ),
            None => None,
        };
        let preview_update = match role {
            "assistant" => Some(("last_assistant_preview", preview_col_value(role, content)?)),
            "user" => Some(("last_user_preview", preview_col_value(role, content)?)),
            _ => None,
        };
        // 0098: the newest user/assistant message's lastToolUse preview —
        // NULL actively clears a stale preview when this newest message
        // carries no tool_use block. Only computed alongside a preview
        // update (system/tool rows are transparent).
        let last_tool_use = match &preview_update {
            Some(_) => last_tool_use_col_value(content)?,
            None => None,
        };
        // Awaited before any write transaction below opens: payload
        // extraction/compression, image dimension stamping and thumbnail
        // generation are CPU-bound and run on blocking threads.
        let PreparedContent {
            content_json,
            payload_rows,
            stamped,
        } = content_col_and_payload_rows(content).await?;
        // Prestaged reconciliation (0109): staged rows the final content no
        // longer references — not a placeholder block's key and not about to
        // be (re-)inserted — are stale (the block was re-patched below the
        // threshold or removed) and must go, or hydration would splice the
        // outdated body over the inline field. A placeholder without its
        // staged row degrades to the stored preview; WARN (the mid-turn
        // staging writer is this same agent's serialized turn, so the gap is
        // a caller bug or a crossed reap, never a race).
        let stale_keys: Vec<(i64, String)> = if prestaged.is_some() {
            let staged: Vec<(i64, String)> = sqlx::query(
                "SELECT block_ordinal, kind FROM agent_message_payload WHERE message_id = ?",
            )
            .bind(id)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("read prestaged payload keys failed: {e}")))?
            .iter()
            .map(|r| {
                (
                    crate::message_payload::moved_ordinal(&payload_moves, r.get("block_ordinal")),
                    r.get("kind"),
                )
            })
            .collect();
            let placeholders = crate::message_payload::placeholder_keys(content);
            for (ordinal, kind) in &placeholders {
                if !staged.iter().any(|(o, k)| o == ordinal && k == kind)
                    && !payload_rows
                        .iter()
                        .any(|r| r.block_ordinal == *ordinal && &r.kind == kind)
                {
                    tracing::warn!(
                        message_id = id,
                        block_ordinal = ordinal,
                        kind,
                        "placeholder block has no pre-staged payload row; \
                         reads will serve the stored preview"
                    );
                }
            }
            staged
                .into_iter()
                .filter(|(o, k)| {
                    !placeholders.iter().any(|(po, pk)| po == o && pk == k)
                        && !payload_rows
                            .iter()
                            .any(|r| r.block_ordinal == *o && r.kind == k)
                })
                .collect()
        } else {
            Vec::new()
        };
        let sql = format!(
            "INSERT INTO agent_message ({MESSAGE_INSERT_COLUMNS}, usage_model, usage_origin) \
             VALUES (?,?,(SELECT COALESCE(MAX(seq), -1) + 1 FROM agent_message WHERE agent_id = ?),\
             ?,?,?,?,?,?) RETURNING seq"
        );
        let pool = self.write_pool();
        // A user/assistant append is by construction the session's
        // newest message of any role, so `last_message_role` (0070),
        // `last_message_id` (0088), and `last_tool_use_preview`
        // (0098) are overwritten unconditionally alongside the
        // preview.
        let update_sql = preview_update.as_ref().map(|(column, _)| {
            format!(
                "UPDATE agent_session SET {column} = ?, last_message_role = ?, \
                 last_message_id = ?, last_tool_use_preview = ? WHERE id = ?"
            )
        });
        let seq = crate::with_write_txn_retry(|| async {
            let mut tx = pool
                .begin()
                .await
                .map_err(|e| Error::Internal(format!("append agent message begin failed: {e}")))?;
            let seq = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(id)
                .bind(&agent_id.0)
                .bind(&agent_id.0)
                .bind(role)
                .bind(&content_json)
                .bind(metadata_json.as_deref())
                .bind(created_at)
                .bind(&usage_model)
                .bind(origin.as_db())
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("append agent message failed: {e}")))?;
            let timeline_meta = if seq == 0 {
                intent_core::condensed_timeline::classify_message_for_timeline(
                    agent_id,
                    0,
                    id,
                    role,
                    content,
                    metadata,
                    created_at,
                    parent_agent_id.as_deref(),
                )
            } else {
                let mut meta = timeline_meta_template.clone();
                meta.seq = seq;
                meta
            };
            crate::timeline_meta_repo::upsert_timeline_meta_sqlite_tx(
                &mut tx,
                &timeline_meta,
                content,
            )
            .await?;
            for (old, new) in &payload_moves {
                sqlx::query(
                    "UPDATE agent_message_payload SET block_ordinal = ? \
                     WHERE message_id = ? AND block_ordinal = ?",
                )
                .bind(new)
                .bind(id)
                .bind(old)
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("move prestaged payload failed: {e}")))?;
            }
            insert_payload_rows(&mut tx, id, &agent_id.0, &payload_rows).await?;
            for (ordinal, kind) in &stale_keys {
                sqlx::query(
                    "DELETE FROM agent_message_payload \
                     WHERE message_id = ? AND block_ordinal = ? AND kind = ?",
                )
                .bind(id)
                .bind(ordinal)
                .bind(kind)
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    Error::Internal(format!("delete stale prestaged payload failed: {e}"))
                })?;
            }
            if let (Some((_, value)), Some(update_sql)) = (&preview_update, &update_sql) {
                sqlx::query(sqlx::AssertSqlSafe(update_sql.as_str()))
                    .bind(value.as_str())
                    .bind(role)
                    .bind(id)
                    .bind(last_tool_use.as_deref())
                    .bind(&agent_id.0)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| {
                        Error::Internal(format!("update session message preview failed: {e}"))
                    })?;
            }
            if matches!(
                origin,
                UsageMessageOrigin::Human | UsageMessageOrigin::Agent
            ) {
                let (human, agent) = match origin {
                    UsageMessageOrigin::Human => (1_i64, 0_i64),
                    UsageMessageOrigin::Agent => (0_i64, 1_i64),
                    UsageMessageOrigin::Excluded => (0_i64, 0_i64),
                };
                sqlx::query(
                    "INSERT INTO agent_usage_cell \
                     (agent_id, model, human_messages, agent_messages) VALUES (?, ?, ?, ?) \
                     ON CONFLICT(agent_id, model) DO UPDATE SET \
                     human_messages=human_messages+excluded.human_messages, \
                     agent_messages=agent_messages+excluded.agent_messages",
                )
                .bind(&agent_id.0)
                .bind(&usage_model)
                .bind(human)
                .bind(agent)
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("update usage message cell failed: {e}")))?;
            }
            tx.commit()
                .await
                .map_err(|e| Error::Internal(format!("append agent message commit failed: {e}")))?;
            Ok(seq)
        })
        .await?;
        Ok(AgentMessage {
            id: id.to_string(),
            agent_id: agent_id.clone(),
            seq,
            role: role.to_string(),
            content: stamped.unwrap_or_else(|| content.clone()),
            app_message_id: intent_core::lift_app_message_id(metadata),
            author: None,
            metadata: metadata.cloned(),
            created_at: created_at.to_string(),
        })
    }

    pub async fn agent_has_assistant_message(&self, agent_id: &AgentId) -> Result<bool> {
        let exists: i64 = sqlx::query_scalar(AGENT_HAS_ASSISTANT_MESSAGE_SQL)
            .bind(&agent_id.0)
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("probe assistant message failed: {e}")))?;
        Ok(exists != 0)
    }

    pub async fn agent_has_assistant_after_last_user(&self, agent_id: &AgentId) -> Result<bool> {
        let exists: i64 = sqlx::query_scalar(AGENT_HAS_ASSISTANT_AFTER_LAST_USER_SQL)
            .bind(&agent_id.0)
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("probe assistant after last user failed: {e}")))?;
        Ok(exists != 0)
    }

    pub async fn get_agent_messages(
        &self,
        agent_id: &AgentId,
        limit: Option<i64>,
    ) -> Result<Vec<AgentMessage>> {
        let sql = match limit {
            Some(_) => format!(
                "SELECT {MESSAGE_COLUMNS} FROM (SELECT {MESSAGE_COLUMNS} FROM agent_message \
                 WHERE agent_id = ? ORDER BY seq DESC LIMIT ?) ORDER BY seq ASC"
            ),
            None => format!(
                "SELECT {MESSAGE_COLUMNS} FROM agent_message WHERE agent_id = ? ORDER BY seq ASC"
            ),
        };
        let mut tx = self.begin_read_snapshot().await?;
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).bind(&agent_id.0);
        if let Some(n) = limit {
            query = query.bind(n);
        }
        let rows = query
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("get agent messages failed: {e}")))?;
        let messages: Vec<AgentMessage> =
            rows.iter().map(map_message_row).collect::<Result<_>>()?;
        let raw_payloads = Self::fetch_raw_message_payloads(&mut tx, &messages).await?;
        drop(tx);
        crate::message_payload::hydrate_messages_from_raw(messages, raw_payloads).await
    }

    /// Open a read-pool transaction serving as a CONSISTENT SNAPSHOT for a
    /// multi-statement read (WAL: the snapshot pins at the transaction's
    /// first read). Every hydrating read path pairs its `agent_message`
    /// SELECT with the payload SELECT inside one of these, so a concurrent
    /// `replace_agent_messages` / session delete between the two statements
    /// can never yield a message whose side rows have been swept out from
    /// under it. Dropped immediately after SELECTs finish so zlib decode never
    /// pins a WAL read mark.
    async fn begin_read_snapshot(&self) -> Result<sqlx::Transaction<'_, sqlx::Sqlite>> {
        self.read_pool()
            .begin()
            .await
            .map_err(|e| Error::Internal(format!("begin read snapshot failed: {e}")))
    }

    /// Fetch raw externalized heavy-body rows (`0108 agent_message_payload`)
    /// inside the caller's WAL read snapshot transaction so the caller can drop
    /// `tx` before running zlib decompression and JSON splicing.
    async fn fetch_raw_message_payloads(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        messages: &[AgentMessage],
    ) -> Result<Vec<crate::message_payload::RawPayloadRow>> {
        const IDS_PER_STATEMENT: usize = 32_000;
        if messages.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<String> = messages.iter().map(|m| m.id.clone()).collect();
        let mut raw_rows: Vec<crate::message_payload::RawPayloadRow> = Vec::new();
        for chunk in ids.chunks(IDS_PER_STATEMENT) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "SELECT message_id, block_ordinal, kind, encoding, body \
                 FROM agent_message_payload \
                 WHERE kind IN ('{}', '{}') AND message_id IN ({placeholders})",
                crate::message_payload::KIND_TOOL_USE_INPUT,
                crate::message_payload::KIND_TOOL_RESULT_OUTPUT
            );
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
            for id in chunk {
                query = query.bind(id);
            }
            let rows = query
                .fetch_all(&mut **tx)
                .await
                .map_err(|e| Error::Internal(format!("get message payloads failed: {e}")))?;
            raw_rows.reserve(rows.len());
            for row in &rows {
                raw_rows.push(crate::message_payload::RawPayloadRow {
                    message_id: col(row, "message_id")?,
                    block_ordinal: col(row, "block_ordinal")?,
                    kind: col(row, "kind")?,
                    encoding: col(row, "encoding")?,
                    body: col(row, "body")?,
                });
            }
        }
        Ok(raw_rows)
    }

    pub async fn get_agent_messages_for_replay(
        &self,
        agent_id: &AgentId,
        replay_chars: usize,
    ) -> Result<Vec<AgentMessage>> {
        const ROWS_PER_PAGE: i64 = 64;
        let sql = format!(
            "SELECT {MESSAGE_COLUMNS} FROM agent_message WHERE agent_id = ? ORDER BY seq ASC"
        );
        let mut tx = self.begin_read_snapshot().await?;
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&agent_id.0)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("get agent messages for replay failed: {e}")))?;
        let mut messages: Vec<AgentMessage> =
            rows.iter().map(map_message_row).collect::<Result<_>>()?;
        if messages.is_empty() {
            drop(tx);
            return Ok(messages);
        }
        let index_by_id: std::collections::HashMap<String, usize> = messages
            .iter()
            .enumerate()
            .map(|(i, m)| (m.id.clone(), i))
            .collect();
        let page_sql = format!(
            "SELECT rowid AS rid, message_id, block_ordinal, kind, encoding, body \
             FROM agent_message_payload \
             WHERE agent_id = ? AND rowid > ? AND kind IN ('{}', '{}', '{}', '{}') \
             ORDER BY rowid ASC LIMIT ?",
            crate::message_payload::KIND_TOOL_USE_INPUT,
            crate::message_payload::KIND_TOOL_RESULT_OUTPUT,
            crate::message_payload::KIND_TOOL_USE_INPUT_REPLAY,
            crate::message_payload::KIND_TOOL_RESULT_OUTPUT_REPLAY,
        );
        let mut after_rowid: i64 = 0;
        loop {
            let rows = sqlx::query(sqlx::AssertSqlSafe(page_sql.as_str()))
                .bind(&agent_id.0)
                .bind(after_rowid)
                .bind(ROWS_PER_PAGE)
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("get replay payloads failed: {e}")))?;
            let page_len = rows.len();
            let mut page = Vec::with_capacity(page_len);
            for row in &rows {
                after_rowid = col(row, "rid")?;
                let message_id: String = col(row, "message_id")?;
                let Some(&msg_idx) = index_by_id.get(&message_id) else {
                    continue;
                };
                page.push(crate::message_payload::RawReplayPageRow {
                    msg_idx,
                    message_id,
                    block_ordinal: col(row, "block_ordinal")?,
                    kind: col(row, "kind")?,
                    encoding: col(row, "encoding")?,
                    body: col(row, "body")?,
                });
            }
            drop(rows);
            for decoded in crate::message_payload::decode_replay_page(page, replay_chars).await? {
                crate::message_payload::splice_replay_preview(
                    &mut messages[decoded.msg_idx].content,
                    decoded.block_ordinal,
                    &decoded.kind,
                    &decoded.preview,
                    replay_chars,
                );
            }
            if i64::try_from(page_len).unwrap_or(i64::MAX) < ROWS_PER_PAGE {
                break;
            }
        }
        drop(tx);
        Ok(messages)
    }

    pub async fn compact_tool_payloads_before(
        &self,
        cutoff_iso: &str,
        replay_chars: usize,
    ) -> Result<u64> {
        const CHUNK: i64 = 500;
        let pool = self.write_pool();
        let scan_sql = compact_tool_payloads_scan_sql();
        let mut total: u64 = 0;
        for kind in [
            crate::message_payload::KIND_TOOL_USE_INPUT,
            crate::message_payload::KIND_TOOL_RESULT_OUTPUT,
        ] {
            let mut after_rowid: i64 = 0;
            loop {
                let rows = sqlx::query(sqlx::AssertSqlSafe(scan_sql.as_str()))
                    .bind(kind)
                    .bind(after_rowid)
                    .bind(cutoff_iso)
                    .bind(CHUNK)
                    .fetch_all(self.read_pool())
                    .await
                    .map_err(|e| Error::Internal(format!("scan tool payloads failed: {e}")))?;
                if rows.is_empty() {
                    break;
                }
                let page_len = rows.len();
                let mut scanned = Vec::with_capacity(page_len);
                for row in &rows {
                    after_rowid = col(row, "rid")?;
                    let message_id: String = col(row, "message_id")?;
                    let agent_id: String = col(row, "agent_id")?;
                    let block_ordinal: i64 = col(row, "block_ordinal")?;
                    let kind: String = col(row, "kind")?;
                    let encoding: String = col(row, "encoding")?;
                    let body: Vec<u8> = col(row, "body")?;
                    scanned.push((message_id, agent_id, block_ordinal, kind, encoding, body));
                }
                drop(rows);
                let converted = tokio::task::spawn_blocking(move || {
                    let mut out: Vec<CompactedPayloadRow> = Vec::with_capacity(scanned.len());
                    for (message_id, agent_id, block_ordinal, kind, encoding, body) in scanned {
                        let Some(replay_kind) = crate::message_payload::replay_kind_for(&kind)
                        else {
                            continue;
                        };
                        let encoded = crate::message_payload::decode_body(&encoding, &body)
                            .map(|v| {
                                crate::message_payload::ReplayPreview::from_body(&v, replay_chars)
                            })
                            .and_then(|p| p.encode());
                        match encoded {
                            Ok((replay_encoding, replay_body)) => out.push(CompactedPayloadRow {
                                message_id,
                                agent_id,
                                block_ordinal,
                                kind,
                                replay_kind,
                                replay_encoding,
                                replay_body,
                            }),
                            Err(e) => {
                                tracing::warn!(
                                    message = %message_id,
                                    block_ordinal,
                                    kind,
                                    error = %e,
                                    "decode tool payload failed; leaving full row in place"
                                );
                            }
                        }
                    }
                    out
                })
                .await
                .map_err(|e| Error::Internal(format!("payload compaction task failed: {e}")))?;

                let compacted = crate::with_write_txn_retry(|| async {
                    let mut lifecycle = self.repository_lifecycle_write().await?;
                    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(|e| {
                        Error::Internal(format!("compact tool payloads begin failed: {e}"))
                    })?;
                    lifecycle.begin(
                        &converted
                            .iter()
                            .map(|row| {
                                crate::RepositoryLifecycleKey::MonitorHistory(AgentId(
                                    row.agent_id.clone(),
                                ))
                            })
                            .collect::<Vec<_>>(),
                    )?;
                    let mut n: u64 = 0;
                    for row in &converted {
                        let deleted = sqlx::query(
                            "DELETE FROM agent_message_payload \
                             WHERE message_id = ? AND block_ordinal = ? AND kind = ?",
                        )
                        .bind(&row.message_id)
                        .bind(row.block_ordinal)
                        .bind(&row.kind)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| {
                            Error::Internal(format!("compact tool payloads delete failed: {e}"))
                        })?
                        .rows_affected();
                        if deleted == 0 {
                            continue;
                        }
                        sqlx::query(PAYLOAD_UPSERT_SQL)
                            .bind(&row.message_id)
                            .bind(&row.agent_id)
                            .bind(row.block_ordinal)
                            .bind(row.replay_kind)
                            .bind(row.replay_encoding)
                            .bind(&row.replay_body)
                            .execute(&mut *tx)
                            .await
                            .map_err(|e| {
                                Error::Internal(format!("compact tool payloads insert failed: {e}"))
                            })?;
                        n += 1;
                    }
                    tx.commit().await.map_err(|e| {
                        Error::Internal(format!("compact tool payloads commit failed: {e}"))
                    })?;
                    lifecycle.settle_after_retirement().await?;
                    Ok(n)
                })
                .await?;
                total += compacted;
                if i64::try_from(page_len).unwrap_or(i64::MAX) < CHUNK {
                    break;
                }
            }
        }
        Ok(total)
    }

    /// The heavy tool bodies of one message that the retention sweep has
    /// compacted ([`Store::compact_tool_payloads_before`]): every content
    /// block whose side table holds a `*_replay` row and NO full-body row of
    /// the same field. This is the store-side evidence `agent.getMessageBlock`
    /// uses to flag a pruned block — a block that merely still carries its
    /// slim `*Truncated` flags after hydration is NOT evidence (a corrupt or
    /// undecodable full row, or a body that arrived pre-flagged and was never
    /// extracted, looks the same yet was never pruned). Takes the caller's
    /// read transaction: it must share the WAL snapshot the message was
    /// hydrated from ([`Store::get_agent_message_by_id_with_pruned`]), or a
    /// sweep landing between the two reads would stamp a still-full body as
    /// pruned. One statement over the `(message_id, block_ordinal, kind)`
    /// primary key; the replay kind strings never leave this crate. Legacy
    /// messages (no side rows) yield an empty list.
    async fn pruned_tool_payloads_in(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        message_id: &str,
    ) -> Result<Vec<PrunedToolPayload>> {
        let rows = sqlx::query(
            "SELECT block_ordinal, kind FROM agent_message_payload \
             WHERE message_id = ? AND block_ordinal >= 0",
        )
        .bind(message_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| Error::Internal(format!("list tool payload kinds failed: {e}")))?;
        let present: Vec<(i64, String)> = rows
            .iter()
            .map(|r| (r.get::<i64, _>("block_ordinal"), r.get::<String, _>("kind")))
            .collect();
        let mut pruned: Vec<PrunedToolPayload> = present
            .iter()
            .filter_map(|(ordinal, kind)| {
                let (field, full_kind) = crate::message_payload::pruned_field_for(kind)?;
                let full_retained = present.iter().any(|(o, k)| o == ordinal && k == full_kind);
                (!full_retained).then_some(PrunedToolPayload {
                    block_ordinal: *ordinal,
                    field,
                })
            })
            .collect();
        pruned.sort_by_key(|p| (p.block_ordinal, p.field));
        Ok(pruned)
    }

    pub async fn get_last_non_system_message(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<AgentMessage>> {
        let sql = format!(
            "SELECT {MESSAGE_COLUMNS} FROM agent_message \
             WHERE agent_id = ? AND role != 'system' ORDER BY seq DESC LIMIT 1"
        );
        let mut tx = self.begin_read_snapshot().await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&agent_id.0)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("get last non-system message failed: {e}")))?;
        match row.as_ref().map(map_message_row).transpose()? {
            Some(msg) => {
                let messages = vec![msg];
                let raw_payloads = Self::fetch_raw_message_payloads(&mut tx, &messages).await?;
                drop(tx);
                let mut hydrated =
                    crate::message_payload::hydrate_messages_from_raw(messages, raw_payloads)
                        .await?;
                Ok(hydrated.pop())
            }
            None => Ok(None),
        }
    }

    pub async fn persisted_queue_message_ids(
        &self,
        agent_id: &AgentId,
    ) -> Result<std::collections::HashSet<String>> {
        sqlx::query_scalar::<_, String>(
            "SELECT json_extract(metadata, '$.queueInfo.queuedMessageId') FROM agent_message \
             WHERE agent_id = ? AND role = 'user' \
             AND json_type(metadata, '$.queueInfo.queuedMessageId') = 'text'",
        )
        .bind(&agent_id.0)
        .fetch_all(self.read_pool())
        .await
        .map(|ids| ids.into_iter().collect())
        .map_err(|e| Error::Internal(format!("read persisted queue message IDs failed: {e}")))
    }

    pub async fn get_agent_message_by_id(
        &self,
        agent_id: &AgentId,
        message_id: &str,
    ) -> Result<Option<AgentMessage>> {
        let mut tx = self.begin_read_snapshot().await?;
        let fetched = Self::fetch_agent_message_by_id_raw_in(&mut tx, agent_id, message_id).await?;
        drop(tx);
        match fetched {
            Some((msg, raw_payloads)) => {
                let mut hydrated =
                    crate::message_payload::hydrate_messages_from_raw(vec![msg], raw_payloads)
                        .await?;
                Ok(hydrated.pop())
            }
            None => Ok(None),
        }
    }

    pub async fn get_agent_message_for_block_with_pruned<F>(
        &self,
        agent_id: &AgentId,
        message_id: &str,
        resolve_ordinal: F,
    ) -> Result<Option<(AgentMessage, Vec<PrunedToolPayload>)>>
    where
        F: FnOnce(&AgentMessage) -> Option<usize>,
    {
        let mut tx = self.begin_read_snapshot().await?;
        let sql =
            format!("SELECT {MESSAGE_COLUMNS} FROM agent_message WHERE agent_id = ? AND id = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&agent_id.0)
            .bind(message_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("get agent message by id failed: {e}")))?;
        let Some(msg) = row.as_ref().map(map_message_row).transpose()? else {
            return Ok(None);
        };
        let Some(ordinal) = resolve_ordinal(&msg).and_then(|i| i64::try_from(i).ok()) else {
            return Ok(Some((msg, Vec::new())));
        };
        let payload_rows = sqlx::query(
            "SELECT kind, encoding, body FROM agent_message_payload \
             WHERE message_id = ? AND block_ordinal = ?",
        )
        .bind(message_id)
        .bind(ordinal)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| Error::Internal(format!("get single message block payload failed: {e}")))?;
        drop(tx);
        let mut present_kinds: Vec<String> = Vec::with_capacity(payload_rows.len());
        let mut full_rows: Vec<crate::message_payload::RawPayloadRow> = Vec::new();
        for row in &payload_rows {
            let kind: String = col(row, "kind")?;
            present_kinds.push(kind.clone());
            if kind == crate::message_payload::KIND_TOOL_USE_INPUT
                || kind == crate::message_payload::KIND_TOOL_RESULT_OUTPUT
            {
                full_rows.push(crate::message_payload::RawPayloadRow {
                    message_id: message_id.to_string(),
                    block_ordinal: ordinal,
                    kind,
                    encoding: col(row, "encoding")?,
                    body: col(row, "body")?,
                });
            }
        }
        let mut hydrated =
            crate::message_payload::hydrate_messages_from_raw(vec![msg], full_rows).await?;
        let msg = hydrated.pop().expect("single message hydrated");
        let mut pruned: Vec<PrunedToolPayload> = present_kinds
            .iter()
            .filter_map(|kind| {
                let (field, full_kind) = crate::message_payload::pruned_field_for(kind)?;
                let full_retained = present_kinds.iter().any(|k| k == full_kind);
                (!full_retained).then_some(PrunedToolPayload {
                    block_ordinal: ordinal,
                    field,
                })
            })
            .collect();
        pruned.sort_by_key(|p| (p.block_ordinal, p.field));
        Ok(Some((msg, pruned)))
    }

    pub async fn get_agent_message_by_id_with_pruned(
        &self,
        agent_id: &AgentId,
        message_id: &str,
    ) -> Result<Option<(AgentMessage, Vec<PrunedToolPayload>)>> {
        let mut tx = self.begin_read_snapshot().await?;
        let fetched = Self::fetch_agent_message_by_id_raw_in(&mut tx, agent_id, message_id).await?;
        let Some((msg, raw_payloads)) = fetched else {
            return Ok(None);
        };
        let pruned = Self::pruned_tool_payloads_in(&mut tx, message_id).await?;
        drop(tx);
        let mut hydrated =
            crate::message_payload::hydrate_messages_from_raw(vec![msg], raw_payloads).await?;
        let msg = hydrated.pop().expect("single message hydrated");
        Ok(Some((msg, pruned)))
    }

    async fn fetch_agent_message_by_id_raw_in(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        agent_id: &AgentId,
        message_id: &str,
    ) -> Result<Option<(AgentMessage, Vec<crate::message_payload::RawPayloadRow>)>> {
        let sql =
            format!("SELECT {MESSAGE_COLUMNS} FROM agent_message WHERE agent_id = ? AND id = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&agent_id.0)
            .bind(message_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| Error::Internal(format!("get agent message by id failed: {e}")))?;
        match row.as_ref().map(map_message_row).transpose()? {
            Some(msg) => {
                let raw_payloads =
                    Self::fetch_raw_message_payloads(tx, std::slice::from_ref(&msg)).await?;
                Ok(Some((msg, raw_payloads)))
            }
            None => Ok(None),
        }
    }

    pub async fn count_child_agents(&self, parent_agent_id: &AgentId) -> Result<ChildAgentCounts> {
        let terminal = [
            AgentStatus::Completed,
            AgentStatus::Error,
            AgentStatus::Deleted,
        ]
        .iter()
        .map(enum_to_db)
        .collect::<Result<Vec<_>>>()?;
        let running = [
            AgentStatus::Pending,
            AgentStatus::Active,
            AgentStatus::Processing,
            AgentStatus::Waiting,
        ]
        .iter()
        .map(enum_to_db)
        .collect::<Result<Vec<_>>>()?;
        let row = sqlx::query(
            "SELECT \
               COALESCE(SUM(CASE WHEN status NOT IN (?1, ?2, ?3) AND is_active = 1 \
                                 THEN 1 ELSE 0 END), 0) AS active, \
               COALESCE(SUM(CASE WHEN status NOT IN (?1, ?2, ?3) \
                                 THEN 1 ELSE 0 END), 0) AS unsettled, \
               COALESCE(SUM(CASE WHEN status IN (?4, ?5, ?6, ?7) \
                                 THEN 1 ELSE 0 END), 0) AS running \
             FROM agent_session INDEXED BY idx_agent_parent \
             WHERE parent_agent_id = ?8 AND retired_at IS NULL",
        )
        .bind(&terminal[0])
        .bind(&terminal[1])
        .bind(&terminal[2])
        .bind(&running[0])
        .bind(&running[1])
        .bind(&running[2])
        .bind(&running[3])
        .bind(&parent_agent_id.0)
        .fetch_one(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("count child agents failed: {e}")))?;
        Ok(ChildAgentCounts {
            active: row.get::<i64, _>("active").cast_unsigned(),
            unsettled: row.get::<i64, _>("unsettled").cast_unsigned(),
            running: row.get::<i64, _>("running").cast_unsigned(),
        })
    }

    pub async fn list_child_agent_summaries(
        &self,
        parent_agent_id: &AgentId,
    ) -> Result<Vec<AgentSessionSummary>> {
        let sql = format!(
            "SELECT {SESSION_SUMMARY_COLUMNS} FROM agent_session INDEXED BY idx_agent_parent \
             WHERE parent_agent_id = ? ORDER BY created_at"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&parent_agent_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list child agent summaries failed: {e}")))?;
        rows.iter().map(map_session_summary_row).collect()
    }

    pub async fn count_unsettled_child_agents(&self, parent_agent_id: &AgentId) -> Result<u64> {
        Ok(self.count_child_agents(parent_agent_id).await?.unsettled)
    }

    pub async fn count_agent_messages(&self, agent_id: &AgentId) -> Result<i64> {
        let n: i64 = sqlx::query("SELECT COUNT(*) AS n FROM agent_message WHERE agent_id = ?")
            .bind(&agent_id.0)
            .fetch_one(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("count agent messages failed: {e}")))?
            .get::<i64, _>("n");
        Ok(n)
    }

    pub async fn get_agent_message_index(
        &self,
        agent_id: &AgentId,
        message_id: &str,
    ) -> Result<Option<i64>> {
        let row = sqlx::query(
            "SELECT (SELECT COUNT(*) FROM agent_message p \
             WHERE p.agent_id = m.agent_id AND p.seq < m.seq) AS idx \
             FROM agent_message m WHERE m.agent_id = ? AND m.id = ?",
        )
        .bind(&agent_id.0)
        .bind(message_id)
        .fetch_optional(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("get agent message index failed: {e}")))?;
        Ok(row.map(|r| r.get::<i64, _>("idx")))
    }

    pub async fn get_agent_messages_page(
        &self,
        agent_id: &AgentId,
        offset: i64,
        limit: i64,
    ) -> Result<Vec<AgentMessage>> {
        let mut tx = self.begin_read_snapshot().await?;
        let rows = Self::select_messages_page(&mut tx, agent_id, offset, limit).await?;
        let messages: Vec<AgentMessage> =
            rows.iter().map(map_message_row).collect::<Result<_>>()?;
        let raw_payloads = Self::fetch_raw_message_payloads(&mut tx, &messages).await?;
        drop(tx);
        crate::message_payload::hydrate_messages_from_raw(messages, raw_payloads).await
    }

    pub async fn get_agent_messages_page_as_stored(
        &self,
        agent_id: &AgentId,
        offset: i64,
        limit: i64,
    ) -> Result<Vec<AgentMessage>> {
        let mut conn = self
            .read_pool()
            .acquire()
            .await
            .map_err(|e| Error::Internal(format!("acquire read connection failed: {e}")))?;
        let rows = Self::select_messages_page(&mut conn, agent_id, offset, limit).await?;
        rows.iter().map(map_message_row).collect::<Result<_>>()
    }

    pub async fn get_agent_history_batch(
        &self,
        agent_id: &AgentId,
        before_seq: Option<i64>,
        limit: usize,
    ) -> Result<(Vec<AgentMessage>, u64)> {
        let mut tx = self.begin_read_snapshot().await?;
        let total =
            sqlx::query_scalar::<_, i64>("SELECT message_count FROM agent_session WHERE id = ?")
                .bind(agent_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("read history count failed: {e}")))?
                .unwrap_or(0)
                .max(0)
                .cast_unsigned();
        let sql = format!(
            "WITH candidates AS (SELECT {MESSAGE_COLUMNS} FROM agent_message \
             WHERE agent_id = ? AND seq < ? ORDER BY seq DESC LIMIT ?), \
             bounded AS (SELECT *, SUM(length(CAST(content AS BLOB)) + \
             COALESCE(length(CAST(metadata AS BLOB)), 0)) OVER \
             (ORDER BY seq DESC ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) \
             AS preceding_bytes FROM candidates) \
             SELECT {MESSAGE_COLUMNS} FROM bounded \
             WHERE COALESCE(preceding_bytes, 0) < ? ORDER BY seq DESC"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(agent_id.as_str())
            .bind(before_seq.unwrap_or(i64::MAX))
            .bind(i64::try_from(limit.clamp(1, 8)).unwrap_or(8))
            .bind(i64::try_from(intent_core::SLIM_PAGE_BUDGET_BYTES).unwrap_or(i64::MAX))
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("read history batch failed: {e}")))?;
        let messages = rows.iter().map(map_message_row).collect::<Result<_>>()?;
        Ok((messages, total))
    }

    /// The shared page SELECT behind [`Store::get_agent_messages_page`]
    /// (hydrating, runs inside a snapshot transaction) and
    /// [`Store::get_agent_messages_page_as_stored`] (single statement, plain
    /// connection).
    async fn select_messages_page(
        conn: &mut sqlx::SqliteConnection,
        agent_id: &AgentId,
        offset: i64,
        limit: i64,
    ) -> Result<Vec<sqlx::sqlite::SqliteRow>> {
        let sql = format!(
            "SELECT {MESSAGE_COLUMNS} FROM agent_message WHERE agent_id = ? \
             ORDER BY seq ASC LIMIT ? OFFSET ?"
        );
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&agent_id.0)
            .bind(limit.max(0))
            .bind(offset.max(0))
            .fetch_all(conn)
            .await
            .map_err(|e| Error::Internal(format!("get agent messages page failed: {e}")))
    }

    pub async fn get_agent_user_message_index(
        &self,
        agent_id: &AgentId,
        preview_chars: usize,
    ) -> Result<Vec<UserMessageIndexItem>> {
        Ok(self
            .get_agent_user_message_index_page(agent_id, preview_chars, None)
            .await?
            .items)
    }

    pub async fn get_agent_user_message_index_page(
        &self,
        agent_id: &AgentId,
        preview_chars: usize,
        page: Option<UserMessageIndexPageRequest>,
    ) -> Result<UserMessageIndexPage> {
        let metadata_sql = user_message_index_metadata_sql();
        let (before_sql, order_sql) = match page {
            Some(UserMessageIndexPageRequest {
                before_seq: Some(_),
                ..
            }) => ("AND m.seq < ?", "ORDER BY m.seq DESC LIMIT ?"),
            Some(_) => ("", "ORDER BY m.seq DESC LIMIT ?"),
            None => ("", "ORDER BY m.seq ASC"),
        };
        let sql = format!(
            "SELECT m.id, m.seq, substr({MESSAGE_FTS_TEXT_SQL}, 1, ?) AS preview, \
                    {metadata_sql} AS metadata, m.created_at, \
                    (COALESCE(json_extract(m.metadata, '$.type') = 'pr_monitor_wake' \
                      AND (json_type(m.metadata, '$.resource') IS NOT NULL \
                        OR json_type(m.metadata, '$.availability') IS NOT NULL), 0) \
                     OR CASE WHEN json_valid(m.content) AND json_type(m.content) = 'array' THEN EXISTS(\
                       SELECT 1 FROM json_each(m.content) block \
                       WHERE json_extract(m.content, block.fullkey || '.messageMetadata.type') = 'pr_monitor_wake' \
                         AND (json_type(m.content, block.fullkey || '.messageMetadata.resource') IS NOT NULL \
                           OR json_type(m.content, block.fullkey || '.messageMetadata.availability') IS NOT NULL)\
                     ) ELSE 0 END) AS qualified_monitor \
             FROM agent_message m \
             WHERE m.agent_id = ? AND m.role = 'user' {before_sql} {order_sql}"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(i64::try_from(preview_chars).unwrap_or(i64::MAX))
            .bind(&agent_id.0);
        if let Some(page) = page {
            if let Some(before_seq) = page.before_seq {
                query = query.bind(before_seq);
            }
            // One extra row tells whether older history remains.
            query = query.bind(i64::try_from(page.limit).unwrap_or(i64::MAX - 1) + 1);
        }
        let rows = query
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get agent user message index failed: {e}")))?;
        let mut items = Vec::with_capacity(rows.len());
        let mut seqs = Vec::with_capacity(rows.len());
        for row in &rows {
            let metadata = match col::<Option<String>>(row, "metadata")? {
                Some(raw) => {
                    let value: serde_json::Value = serde_json::from_str(&raw).map_err(|e| {
                        Error::Internal(format!("decode message metadata failed: {e}"))
                    })?;
                    project_user_message_index_metadata(&value)
                }
                None => None,
            };
            let seq = col::<i64>(row, "seq")?;
            seqs.push(seq);
            items.push(UserMessageIndexItem {
                qualified_monitor: col(row, "qualified_monitor")?,
                seq,
                id: col(row, "id")?,
                preview: col::<Option<String>>(row, "preview")?.unwrap_or_default(),
                metadata,
                created_at: col(row, "created_at")?,
            });
        }
        let mut next_before_seq = None;
        if let Some(page) = page {
            if items.len() > page.limit {
                items.truncate(page.limit);
                seqs.truncate(page.limit);
                next_before_seq = seqs.last().copied();
            }
            items.reverse();
        }
        Ok(UserMessageIndexPage {
            items,
            next_before_seq,
        })
    }

    pub async fn get_agent_message_thumbnails(
        &self,
        agent_id: &AgentId,
        message_ids: &[String],
    ) -> Result<std::collections::HashMap<String, serde_json::Value>> {
        if message_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let placeholders = vec!["?"; message_ids.len()].join(",");
        let sql = format!(
            "SELECT m.id, m.thumbnails, p.encoding, p.body FROM agent_message m \
             LEFT JOIN agent_message_payload p \
               ON p.message_id = m.id AND p.kind = '{}' \
             WHERE m.agent_id = ? AND (m.thumbnails IS NOT NULL OR p.body IS NOT NULL) \
               AND m.id IN ({placeholders})",
            crate::message_payload::KIND_THUMBNAILS
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .persistent(false)
            .bind(&agent_id.0);
        for id in message_ids {
            query = query.bind(id);
        }
        let rows = query
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get agent message thumbnails failed: {e}")))?;
        let mut map = std::collections::HashMap::with_capacity(rows.len());
        for row in &rows {
            let id: String = col(row, "id")?;
            let encoding: Option<String> = col(row, "encoding")?;
            let decoded = if let Some(encoding) = encoding {
                let body: Vec<u8> = col(row, "body")?;
                crate::message_payload::decode_body(&encoding, &body)
            } else {
                let raw: String = col(row, "thumbnails")?;
                serde_json::from_str::<serde_json::Value>(&raw)
                    .map_err(|e| Error::Internal(e.to_string()))
            };
            match decoded {
                Ok(v) => {
                    map.insert(id, v);
                }
                Err(e) => {
                    tracing::warn!(
                        message = %id,
                        error = %e,
                        "decode message thumbnails failed; serving block with data omitted"
                    );
                }
            }
        }
        Ok(map)
    }

    pub async fn replace_agent_messages(
        &self,
        agent_id: &AgentId,
        messages: &[ReplaceMessage<'_>],
    ) -> Result<Vec<AgentMessage>> {
        type MessageIdentity = (String, String, Option<String>, String);
        type MessageProvenance = (Option<String>, Option<String>);

        let pool = self.write_pool();
        let agent_id = agent_id.clone();
        // Clone messages into owned data for retry closure
        let owned_messages: Vec<(String, serde_json::Value, Option<serde_json::Value>, String)> =
            messages
                .iter()
                .map(|m| {
                    (
                        m.role.to_string(),
                        m.content.clone(),
                        m.metadata.cloned(),
                        m.created_at.to_string(),
                    )
                })
                .collect();
        let (assistant_preview, user_preview, last_message_role, last_tool_use) =
            batch_preview_col_values(&owned_messages)?;
        // Payload extraction + thumbnail generation (CPU-bound work) runs
        // BEFORE the write transaction opens — never inside it or the retry
        // closure.
        let prepared = batch_content_cols_and_payload_rows(&owned_messages).await?;

        crate::with_write_txn_retry(|| async {
            let mut lifecycle = self.repository_lifecycle_write().await?;
            let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(|e| {
                Error::Internal(format!("replace agent messages begin failed: {e}"))
            })?;
            lifecycle.begin(&[
                crate::RepositoryLifecycleKey::MonitorHistory(agent_id.clone()),
                crate::RepositoryLifecycleKey::Agent(agent_id.clone()),
            ])?;
            // A transcript replacement cannot inherit its prior native family,
            // even when the replacement's public message bytes are identical.
            sqlx::query("DELETE FROM review_context_enrollment WHERE agent_id=?")
                .bind(&agent_id.0).execute(&mut *tx).await
                .map_err(|_| Error::Internal("private native enrollment invalidation failed".into()))?;
            // Cascade sweeps the old rows' agent_message_payload side rows;
            // the 0108 AFTER DELETE trigger resolves the session through the
            // denormalized agent_id, so conversation_bytes stays balanced.
            let session_row = sqlx::query(
                "SELECT COALESCE(NULLIF(resolved_model,''), NULLIF(model,''), 'unknown') AS model, \
                        parent_agent_id \
                 FROM agent_session WHERE id=?",
            )
            .bind(&agent_id.0)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("replace provenance read failed: {e}")))?;
            let usage_model: String = session_row.get("model");
            let parent_agent_id: Option<String> = session_row.get("parent_agent_id");
            let existing_rows = sqlx::query(
                "SELECT role, content, metadata, created_at, usage_model, usage_origin \
                 FROM agent_message WHERE agent_id=? ORDER BY seq",
            )
            .bind(&agent_id.0)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("replace provenance rows failed: {e}")))?;
            let mut existing_by_identity = std::collections::HashMap::<
                MessageIdentity,
                std::collections::VecDeque<MessageProvenance>,
            >::new();
            for old in existing_rows {
                existing_by_identity
                    .entry((
                        old.get("role"),
                        old.get("content"),
                        old.get("metadata"),
                        old.get("created_at"),
                    ))
                    .or_default()
                    .push_back((old.get("usage_model"), old.get("usage_origin")));
            }
            let mut replacement_counts =
                std::collections::HashMap::<MessageIdentity, usize>::new();
            for (idx, (role, _, metadata, created_at)) in owned_messages.iter().enumerate() {
                let metadata_json = metadata
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|e| {
                        Error::Internal(format!("encode replaced message metadata failed: {e}"))
                    })?;
                *replacement_counts
                    .entry((
                        role.clone(),
                        prepared[idx].content_json.clone(),
                        metadata_json,
                        created_at.clone(),
                    ))
                    .or_default() += 1;
            }
            let preservable_identities = existing_by_identity
                .iter()
                .filter(|(identity, rows)| replacement_counts.get(*identity) == Some(&rows.len()))
                .map(|(identity, _)| identity.clone())
                .collect::<std::collections::HashSet<_>>();
            sqlx::query("DELETE FROM agent_message WHERE agent_id = ?")
                .bind(&agent_id.0)
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    Error::Internal(format!("replace agent messages clear failed: {e}"))
                })?;
            sqlx::query(
                "UPDATE agent_usage_cell SET human_messages=0, agent_messages=0 WHERE agent_id=?",
            )
            .bind(&agent_id.0)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("reset usage message cells failed: {e}")))?;
            let mut inserted = Vec::with_capacity(owned_messages.len());
            let mut message_counts = std::collections::BTreeMap::<String, (i64, i64)>::new();
            let mut last_message_id: Option<String> = None;
            let insert_sql = format!(
                "INSERT INTO agent_message ({MESSAGE_INSERT_COLUMNS}, usage_model, usage_origin) \
                 VALUES (?,?,?,?,?,?,?,?,?)"
            );
            for (idx, (role, content, metadata, created_at)) in owned_messages.iter().enumerate() {
                let seq = i64::try_from(idx).unwrap_or(i64::MAX);
                let id = Uuid::now_v7().to_string();
                if role == "user" || role == "assistant" {
                    last_message_id = Some(id.clone());
                }
                let PreparedContent {
                    content_json,
                    payload_rows,
                    stamped,
                } = &prepared[idx];
                let metadata_json = match metadata {
                    Some(md) => Some(serde_json::to_string(md).map_err(|e| {
                        Error::Internal(format!("encode replaced message metadata failed: {e}"))
                    })?),
                    None => None,
                };
                let identity = (
                    role.clone(),
                    content_json.clone(),
                    metadata_json.clone(),
                    created_at.clone(),
                );
                // Replacement rows carry no stable message id. Preserve a
                // complete persisted identity when its multiplicity is equal
                // on both sides. Equal duplicates pair in sequence order;
                // changed multiplicity is ambiguous and receives new history.
                let preserved = preservable_identities
                    .contains(&identity)
                    .then(|| existing_by_identity.get_mut(&identity)?.pop_front())
                    .flatten();
                let row_model = preserved
                    .as_ref()
                    .and_then(|old| old.0.clone())
                    .filter(|model| !model.is_empty())
                    .unwrap_or_else(|| usage_model.clone());
                let preserved_origin = preserved.as_ref().and_then(|old| old.1.as_deref());
                let counts = message_counts.entry(row_model.clone()).or_default();
                let usage_origin = match preserved_origin {
                    Some("agent") => {
                        counts.1 += 1;
                        Some("agent")
                    }
                    Some("human") => {
                        counts.0 += 1;
                        Some("human")
                    }
                    Some("excluded") => Some("excluded"),
                    _ => match role.as_str() {
                        "user"
                            if preserved.is_some()
                                && metadata
                                    .as_ref()
                                    .and_then(|m| m.get("fromAgentId"))
                                    .and_then(serde_json::Value::as_str)
                                    .is_some_and(|id| !id.is_empty()) =>
                        {
                            counts.1 += 1;
                            Some("agent")
                        }
                        "assistant" => {
                            counts.1 += 1;
                            Some("agent")
                        }
                        "user" => {
                            counts.0 += 1;
                            Some("human")
                        }
                        _ => Some("excluded"),
                    }
                };
                sqlx::query(sqlx::AssertSqlSafe(insert_sql.as_str()))
                    .bind(&id)
                    .bind(&agent_id.0)
                    .bind(seq)
                    .bind(role)
                    .bind(content_json)
                    .bind(metadata_json.as_deref())
                    .bind(created_at)
                    .bind(&row_model)
                    .bind(usage_origin)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| {
                        Error::Internal(format!("replace agent messages insert failed: {e}"))
                    })?;
                insert_payload_rows(&mut tx, &id, &agent_id.0, payload_rows).await?;
                let timeline_meta = intent_core::condensed_timeline::classify_message_for_timeline(
                    &agent_id,
                    seq,
                    &id,
                    role,
                    content,
                    metadata.as_ref(),
                    created_at,
                    parent_agent_id.as_deref(),
                );
                crate::timeline_meta_repo::upsert_timeline_meta_sqlite_tx(
                    &mut tx,
                    &timeline_meta,
                    content,
                )
                .await?;
                inserted.push(AgentMessage {
                    id,
                    agent_id: agent_id.clone(),
                    seq,
                    role: role.clone(),
                    content: stamped.as_ref().unwrap_or(content).clone(),
                    app_message_id: intent_core::lift_app_message_id(metadata.as_ref()),
                    author: None,
                    metadata: metadata.clone(),
                    created_at: created_at.clone(),
                });
            }
            for (model, (human_messages, agent_messages)) in message_counts {
                sqlx::query(
                    "INSERT INTO agent_usage_cell (agent_id, model, human_messages, agent_messages) \
                     VALUES (?, ?, ?, ?) ON CONFLICT(agent_id, model) DO UPDATE SET \
                     human_messages=excluded.human_messages, agent_messages=excluded.agent_messages",
                )
                .bind(&agent_id.0)
                .bind(model)
                .bind(human_messages)
                .bind(agent_messages)
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("replace usage message cells failed: {e}")))?;
            }
            sqlx::query(
                "UPDATE agent_session SET last_assistant_preview = ?, last_user_preview = ?, \
                 last_message_role = ?, last_message_id = ?, last_tool_use_preview = ? \
                 WHERE id = ?",
            )
            .bind(assistant_preview.as_deref())
            .bind(user_preview.as_deref())
            .bind(last_message_role.as_deref())
            .bind(last_message_id.as_deref())
            .bind(last_tool_use.as_deref())
            .bind(&agent_id.0)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("update session message previews failed: {e}")))?;
            tx.commit().await.map_err(|e| {
                Error::Internal(format!("replace agent messages commit failed: {e}"))
            })?;
            lifecycle.settle_after_retirement().await?;
            Ok(inserted)
        })
        .await
    }

    pub async fn truncate_agent_messages_from(
        &self,
        agent_id: &AgentId,
        first_dropped_seq: i64,
    ) -> Result<usize> {
        let pool = self.write_pool();
        let newest_of_role_sql = format!(
            "SELECT {MESSAGE_COLUMNS} FROM agent_message \
             WHERE agent_id = ? AND role = ? ORDER BY seq DESC LIMIT 1"
        );
        crate::with_write_txn_retry(|| async {
            let mut lifecycle = self.repository_lifecycle_write().await?;
            let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(|e| {
                Error::Internal(format!("truncate agent messages begin failed: {e}"))
            })?;
            lifecycle.begin(&[crate::RepositoryLifecycleKey::MonitorHistory(
                agent_id.clone(),
            )])?;
            // Count only the suffix being deleted, using the same persisted
            // provenance as append/replacement. Historical token spend and
            // costs survive transcript edits, including cells reduced to zero
            // messages. This projection never hydrates message bodies.
            let counts = sqlx::query(
                "SELECT COALESCE(NULLIF(usage_model,''),'unknown') AS model, \
                 SUM(usage_origin='human') AS human, SUM(usage_origin='agent') AS agent \
                 FROM agent_message WHERE agent_id=? AND seq>=? \
                 AND usage_origin IN ('human','agent') GROUP BY model",
            )
            .bind(&agent_id.0)
            .bind(first_dropped_seq)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("read truncated usage counts failed: {e}")))?;
            for row in counts {
                sqlx::query(
                    "UPDATE agent_usage_cell SET human_messages=MAX(0,human_messages-?), \
                     agent_messages=MAX(0,agent_messages-?) WHERE agent_id=? AND model=?",
                )
                .bind(row.get::<i64, _>("human"))
                .bind(row.get::<i64, _>("agent"))
                .bind(&agent_id.0)
                .bind(row.get::<String, _>("model"))
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    Error::Internal(format!("subtract truncated usage counts failed: {e}"))
                })?;
            }
            let deleted = sqlx::query("DELETE FROM agent_message WHERE agent_id = ? AND seq >= ?")
                .bind(&agent_id.0)
                .bind(first_dropped_seq)
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("truncate agent messages failed: {e}")))?
                .rows_affected();
            // The preview columns derive only from text blocks and the
            // slim-projected `tool_use.input`, so the stored (slim) content
            // yields the same values the append path computed from the full
            // body — no payload hydration needed here.
            let mut newest: Vec<AgentMessage> = Vec::with_capacity(2);
            for role in ["assistant", "user"] {
                let row = sqlx::query(sqlx::AssertSqlSafe(newest_of_role_sql.as_str()))
                    .bind(&agent_id.0)
                    .bind(role)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|e| {
                        Error::Internal(format!("read newest {role} message failed: {e}"))
                    })?;
                if let Some(row) = row {
                    newest.push(map_message_row(&row)?);
                }
            }
            newest.sort_by_key(|m| m.seq);
            let batch: Vec<OwnedBatchMessage> = newest
                .iter()
                .map(|m| {
                    (
                        m.role.clone(),
                        m.content.clone(),
                        m.metadata.clone(),
                        m.created_at.clone(),
                    )
                })
                .collect();
            let (assistant_preview, user_preview, last_message_role, last_tool_use) =
                batch_preview_col_values(&batch)?;
            let last_message_id = newest.last().map(|m| m.id.as_str());
            sqlx::query(
                "UPDATE agent_session SET last_assistant_preview = ?, last_user_preview = ?, \
                 last_message_role = ?, last_message_id = ?, last_tool_use_preview = ? \
                 WHERE id = ?",
            )
            .bind(assistant_preview.as_deref())
            .bind(user_preview.as_deref())
            .bind(last_message_role.as_deref())
            .bind(last_message_id)
            .bind(last_tool_use.as_deref())
            .bind(&agent_id.0)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("update session message previews failed: {e}")))?;
            tx.commit().await.map_err(|e| {
                Error::Internal(format!("truncate agent messages commit failed: {e}"))
            })?;
            lifecycle.settle_after_retirement().await?;
            Ok(usize::try_from(deleted).unwrap_or(usize::MAX))
        })
        .await
    }

    pub async fn insert_interrupted_agent(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        prev_status: &str,
        interrupted_at: &str,
    ) -> Result<bool> {
        self.insert_interrupted_agent_with_reason(
            agent_id,
            workspace_id,
            prev_status,
            interrupted_at,
            None,
        )
        .await
    }

    pub async fn insert_interrupted_agent_with_reason(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        prev_status: &str,
        interrupted_at: &str,
        reason: Option<&str>,
    ) -> Result<bool> {
        let sql =
            "INSERT INTO interrupted_agent (agent_id, workspace_id, prev_status, interrupted_at, reason) \
                   VALUES (?, ?, ?, ?, ?) \
                   ON CONFLICT(agent_id) DO UPDATE SET \
                       prev_status = excluded.prev_status, \
                       interrupted_at = excluded.interrupted_at, \
                       reason = excluded.reason, \
                       resolution = 'pending', \
                       resolved_at = NULL";
        let res = sqlx::query(sql)
            .bind(&agent_id.0)
            .bind(&workspace_id.0)
            .bind(prev_status)
            .bind(interrupted_at)
            .bind(reason)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("insert interrupted_agent failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn list_interrupted_agents(&self) -> Result<Vec<InterruptedAgent>> {
        let sql = "SELECT ia.agent_id, ia.workspace_id, ia.prev_status, ia.interrupted_at, \
                          ia.reason, ag.name AS agent_name, w.title AS workspace_name \
                   FROM interrupted_agent ia \
                   INNER JOIN agent_session ag ON ia.agent_id = ag.id \
                   LEFT JOIN workspace w ON ia.workspace_id = w.id \
                   WHERE ia.resolution = 'pending'";
        sqlx::query(sql)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("list interrupted_agent failed: {e}")))?
            .iter()
            .map(|row| {
                Ok(InterruptedAgent {
                    agent_id: AgentId(col(row, "agent_id")?),
                    workspace_id: WorkspaceId(col(row, "workspace_id")?),
                    prev_status: col(row, "prev_status")?,
                    interrupted_at: col(row, "interrupted_at")?,
                    agent_name: col(row, "agent_name")?,
                    workspace_name: col(row, "workspace_name")?,
                    reason: col(row, "reason")?,
                })
            })
            .collect()
    }

    pub async fn get_interrupted_agent(
        &self,
        agent_id: &AgentId,
    ) -> Result<Option<InterruptedAgent>> {
        let sql = "SELECT ia.agent_id, ia.workspace_id, ia.prev_status, ia.interrupted_at, \
                          ia.reason, ag.name AS agent_name, w.title AS workspace_name \
                   FROM interrupted_agent ia \
                   INNER JOIN agent_session ag ON ia.agent_id = ag.id \
                   LEFT JOIN workspace w ON ia.workspace_id = w.id \
                   WHERE ia.agent_id = ? AND ia.resolution = 'pending'";
        let row = sqlx::query(sql)
            .bind(&agent_id.0)
            .fetch_optional(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("get interrupted_agent failed: {e}")))?;
        match row {
            None => Ok(None),
            Some(ref r) => Ok(Some(InterruptedAgent {
                agent_id: AgentId(col(r, "agent_id")?),
                workspace_id: WorkspaceId(col(r, "workspace_id")?),
                prev_status: col(r, "prev_status")?,
                interrupted_at: col(r, "interrupted_at")?,
                agent_name: col(r, "agent_name")?,
                workspace_name: col(r, "workspace_name")?,
                reason: col(r, "reason")?,
            })),
        }
    }

    pub async fn set_interrupted_resolution(
        &self,
        agent_id: &AgentId,
        resolution: &str,
        resolved_at: &str,
    ) -> Result<bool> {
        let sql = "UPDATE interrupted_agent SET resolution = ?, resolved_at = ? \
                   WHERE agent_id = ? AND resolution = 'pending'";
        let res = sqlx::query(sql)
            .bind(resolution)
            .bind(resolved_at)
            .bind(&agent_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("set interrupted resolution failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn reset_interrupted_resolution(&self, agent_id: &AgentId) -> Result<bool> {
        let sql = "UPDATE interrupted_agent SET resolution = 'pending', resolved_at = NULL \
                   WHERE agent_id = ?";
        let res = sqlx::query(sql)
            .bind(&agent_id.0)
            .execute(self.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("reset interrupted resolution failed: {e}")))?;
        Ok(res.rows_affected() > 0)
    }
}

/// Input row for [`Store::replace_agent_messages`]: borrowed refs to the
/// caller-supplied `role`/`content`/`metadata`/`created_at`, so the service
/// layer can build the batch without cloning the transcript twice.
pub struct ReplaceMessage<'a> {
    pub role: &'a str,
    pub content: &'a serde_json::Value,
    pub metadata: Option<&'a serde_json::Value>,
    pub created_at: &'a str,
}

/// One row of the `agent.listUserMessages` index
/// ([`Store::get_agent_user_message_index`]): the message id, a bounded
/// plain-text preview, the projected classification metadata
/// ([`project_user_message_index_metadata`], when any field survives), and
/// the creation timestamp — never the full content blob.
#[derive(Debug, Clone)]
pub struct UserMessageIndexItem {
    /// Whole-envelope classification only, never authorization. Kept internal
    /// to Store consumers; public index DTOs must not serialize this field.
    pub qualified_monitor: bool,
    /// The row's transcript `seq`: the cursor a byte-trimmed page resumes
    /// below (`agent.listUserMessages` `nextToken`).
    pub seq: i64,
    pub id: String,
    pub preview: String,
    pub metadata: Option<serde_json::Value>,
    pub created_at: String,
}

/// A page bound for [`Store::get_agent_user_message_index_page`]: the newest
/// `limit` user rows whose `seq` is strictly below `before_seq` (no bound
/// when `None`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UserMessageIndexPageRequest {
    pub limit: usize,
    pub before_seq: Option<i64>,
}

/// The result of [`Store::get_agent_user_message_index_page`]: the items
/// oldest→newest and, when a paged read left older rows unread, the `seq`
/// to pass as the next page's `before_seq`.
#[derive(Debug, Clone)]
pub struct UserMessageIndexPage {
    pub items: Vec<UserMessageIndexItem>,
    pub next_before_seq: Option<i64>,
}

/// Top-level string metadata fields `agent.listUserMessages` serves: the
/// authorship markers clients use to tell human rows from automated ones
/// (PROTOCOL §5.5).
const USER_MESSAGE_INDEX_STRING_KEYS: [&str; 4] =
    ["type", "source", "fromAgentId", "fromPrincipalId"];

/// `queueInfo` sub-fields `agent.listUserMessages` serves, with the JSON
/// type each must have: the dequeue-wait note markers clients strip from
/// previews.
const USER_MESSAGE_INDEX_QUEUE_INFO_KEYS: [(&str, IndexValueKind); 3] = [
    ("queuedAt", IndexValueKind::String),
    ("waitedMs", IndexValueKind::Number),
    ("batchId", IndexValueKind::String),
];

#[derive(Debug, Clone, Copy)]
enum IndexValueKind {
    String,
    Number,
}

impl IndexValueKind {
    fn admits(self, value: &serde_json::Value) -> bool {
        match self {
            Self::String => value.is_string(),
            Self::Number => value.is_number(),
        }
    }

    fn sql_types(self) -> &'static str {
        match self {
            Self::String => "('text')",
            Self::Number => "('integer','real')",
        }
    }
}

/// Project persisted user-row metadata down to what `agent.listUserMessages`
/// serves (PROTOCOL §5.5, intent-hq/intent#8278): the string-valued `type`,
/// `source`, `fromAgentId` and `fromPrincipalId`, plus `queueInfo` narrowed
/// to a string `queuedAt`, a numeric `waitedMs` and a string `batchId`.
/// Every other key — notably an event notification's `events` payload — is
/// dropped. `None` when nothing survives (including non-object metadata).
#[must_use]
pub fn project_user_message_index_metadata(
    metadata: &serde_json::Value,
) -> Option<serde_json::Value> {
    let source = metadata.as_object()?;
    let mut out = serde_json::Map::new();
    for key in USER_MESSAGE_INDEX_STRING_KEYS {
        if let Some(value) = source.get(key).filter(|v| v.is_string()) {
            out.insert(key.to_string(), value.clone());
        }
    }
    if let Some(queue_info) = source
        .get("queueInfo")
        .and_then(serde_json::Value::as_object)
    {
        let mut projected = serde_json::Map::new();
        for (key, kind) in USER_MESSAGE_INDEX_QUEUE_INFO_KEYS {
            if let Some(value) = queue_info.get(key).filter(|v| kind.admits(v)) {
                projected.insert(key.to_string(), value.clone());
            }
        }
        if !projected.is_empty() {
            out.insert(
                "queueInfo".to_string(),
                serde_json::Value::Object(projected),
            );
        }
    }
    (!out.is_empty()).then_some(serde_json::Value::Object(out))
}

/// SQL expression pre-trimming `m.metadata` to the same fields as
/// [`project_user_message_index_metadata`], so only the small projection
/// leaves `SQLite`. Absent fields come out as JSON `null`; the Rust
/// projection then drops them, so it stays the single source of truth.
fn user_message_index_metadata_sql() -> String {
    let field = |path: &str, types: &str| {
        format!(
            "CASE WHEN json_type(m.metadata, '{path}') IN {types} \
             THEN json_extract(m.metadata, '{path}') END"
        )
    };
    let mut args: Vec<String> = USER_MESSAGE_INDEX_STRING_KEYS
        .iter()
        .map(|key| {
            format!(
                "'{key}', {}",
                field(&format!("$.{key}"), IndexValueKind::String.sql_types())
            )
        })
        .collect();
    let queue_args: Vec<String> = USER_MESSAGE_INDEX_QUEUE_INFO_KEYS
        .iter()
        .map(|(key, kind)| {
            format!(
                "'{key}', {}",
                field(&format!("$.queueInfo.{key}"), kind.sql_types())
            )
        })
        .collect();
    args.push(format!(
        "'queueInfo', CASE WHEN json_type(m.metadata, '$.queueInfo') = 'object' \
         THEN json_object({}) END",
        queue_args.join(", ")
    ));
    format!(
        "CASE WHEN m.metadata IS NULL THEN NULL ELSE json_object({}) END",
        args.join(", ")
    )
}

pub(crate) fn map_message_row(row: &SqliteRow) -> Result<AgentMessage> {
    let content: serde_json::Value = serde_json::from_str(&col::<String>(row, "content")?)
        .map_err(|e| Error::Internal(format!("decode message content failed: {e}")))?;
    let metadata: Option<serde_json::Value> = match col::<Option<String>>(row, "metadata")? {
        Some(raw) => Some(
            serde_json::from_str(&raw)
                .map_err(|e| Error::Internal(format!("decode message metadata failed: {e}")))?,
        ),
        None => None,
    };
    Ok(AgentMessage {
        id: col(row, "id")?,
        agent_id: AgentId(col(row, "agent_id")?),
        seq: col(row, "seq")?,
        role: col(row, "role")?,
        content,
        app_message_id: intent_core::lift_app_message_id(metadata.as_ref()),
        author: None,
        metadata,
        created_at: col(row, "created_at")?,
    })
}

fn col<'r, T>(row: &'r SqliteRow, name: &str) -> Result<T>
where
    T: sqlx::Decode<'r, sqlx::Sqlite> + sqlx::Type<sqlx::Sqlite>,
{
    row.try_get::<T, _>(name)
        .map_err(|e| Error::Internal(format!("column {name}: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;
    use intent_core::AgentOrphanedDelegatedCounts;

    /// A unique temp DB path whose `.db`/`-wal`/`-shm` files are removed on
    /// drop, including on panic (mirrors `crate::tests::TempDb`, which is
    /// private to that module). Set `INTENTD_TEST_KEEP_TMP` (non-empty) to
    /// keep the files around for debugging. Derefs to the DB path, like
    /// `tempfile::TempPath`.
    struct TempDb {
        path: std::path::PathBuf,
    }

    impl TempDb {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir().join(format!("{tag}-{}.db", uuid::Uuid::new_v4()));
            Self { path }
        }
    }

    impl std::ops::Deref for TempDb {
        type Target = std::path::Path;
        fn deref(&self) -> &std::path::Path {
            &self.path
        }
    }

    impl Drop for TempDb {
        fn drop(&mut self) {
            if std::env::var_os("INTENTD_TEST_KEEP_TMP").is_some_and(|v| !v.is_empty()) {
                return;
            }
            for suffix in ["", "-wal", "-shm"] {
                let mut sidecar = self.path.clone().into_os_string();
                sidecar.push(suffix);
                let _ = std::fs::remove_file(&sidecar);
            }
        }
    }

    /// The soft-retire read paths must be answered from the partial covering
    /// index `idx_agent_workspace_retired` (0104) — never by scanning the
    /// workspace's session entries — so `retiredCount` and the `retiredOnly`
    /// reads stay O(retired rows) per the RPC cost contract (PR #1523
    /// review; same tripwire shape as the 0101 note-aggregate test).
    #[tokio::test]
    async fn retired_reads_use_partial_covering_index() {
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        for (label, sql) in [
            (
                "count",
                "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM agent_session \
                 WHERE workspace_id = ? AND retired_at IS NOT NULL"
                    .to_string(),
            ),
            (
                "rows",
                "EXPLAIN QUERY PLAN SELECT id FROM agent_session \
                 WHERE workspace_id = ? AND retired_at IS NOT NULL"
                    .to_string(),
            ),
            (
                "projections",
                format!(
                    "EXPLAIN QUERY PLAN {}",
                    session_message_projections_sql(" AND s.retired_at IS NOT NULL")
                ),
            ),
        ] {
            let details: Vec<String> = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind("ws-plan")
                .fetch_all(store.read_pool())
                .await
                .expect("explain query plan")
                .iter()
                .map(|row| row.get::<String, _>("detail"))
                .collect();
            assert!(
                details
                    .iter()
                    .any(|d| d.contains("INDEX idx_agent_workspace_retired")),
                "{label} read must use the partial retired index, plan: {details:?}"
            );
        }
    }

    /// The `agent.list { scope }` reads and the grouped `scopeCounts`
    /// aggregate (§5.5) must be answered by an index SEARCH on the workspace
    /// (or, parent-narrowed, on `idx_agent_parent`) — never a full
    /// `agent_session` SCAN — so their cost is bounded by the workspace's own
    /// sessions like the default read they replace. No dedicated covering
    /// index: the three bins split the same `idx_agent_workspace` entries
    /// the default read visits, and a covering index over
    /// `(workspace_id, retired_at, parent_agent_id, is_background)` would
    /// only trade a row fetch per session for write amplification on every
    /// session mutation. The `orphanedOnly` rows read and the
    /// `delegatedCounts` parent join add a primary-key probe on the parent
    /// row (`p`) — still a SEARCH, never a SCAN.
    #[tokio::test]
    async fn scoped_reads_use_an_index_search_not_a_scan() {
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let parent = AgentId::from("agent-00000000-0000-4000-8000-000000000001");
        let scopes = [
            (
                "delegated",
                AgentListRowScope::Delegated {
                    parent_agent_id: None,
                    orphaned_only: false,
                },
            ),
            (
                "delegated/parent",
                AgentListRowScope::Delegated {
                    parent_agent_id: Some(parent),
                    orphaned_only: false,
                },
            ),
            (
                "delegated/orphanedOnly",
                AgentListRowScope::Delegated {
                    parent_agent_id: None,
                    orphaned_only: true,
                },
            ),
            ("topLevel", AgentListRowScope::TopLevel),
            ("background", AgentListRowScope::Background),
        ];
        let mut statements: Vec<(String, String, Option<String>)> = vec![
            ("counts".to_string(), scope_counts_sql().to_string(), None),
            ("delegatedCounts".to_string(), delegated_counts_sql(), None),
        ];
        for (label, scope) in &scopes {
            let (predicate, bind) = scope_predicate(scope);
            statements.push((
                format!("rows/{label}"),
                scoped_session_summaries_sql(scope),
                bind.map(str::to_string),
            ));
            statements.push((
                format!("projections/{label}"),
                session_message_projections_sql(predicate),
                bind.map(str::to_string),
            ));
        }
        for (label, sql, bind) in statements {
            let plan_sql = format!("EXPLAIN QUERY PLAN {sql}");
            let mut plan = sqlx::query(sqlx::AssertSqlSafe(plan_sql.as_str())).bind("ws-plan");
            if let Some(bind) = &bind {
                plan = plan.bind(bind);
            }
            let details: Vec<String> = plan
                .fetch_all(store.read_pool())
                .await
                .expect("explain query plan")
                .iter()
                .map(|row| row.get::<String, _>("detail"))
                .collect();
            assert!(
                details
                    .iter()
                    .any(|d| d.contains("SEARCH") && d.contains("INDEX idx_agent_")),
                "{label} must be an index search on agent_session, plan: {details:?}"
            );
            assert!(
                !details.iter().any(|d| d.contains("SCAN")),
                "{label} must not scan agent_session, plan: {details:?}"
            );
        }
    }

    #[tokio::test]
    async fn skewed_analyze_plans_never_choose_idx_agent_parent_for_null_queries() {
        let tmp = TempDb::new("test-agent-repo-skew");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = "2026-01-01T00:00:00Z";
        let mut first_parent = None;
        let mut ws_ids = Vec::new();
        {
            let mut tx = store.write_pool().begin().await.expect("begin tx");
            for ws_idx in 0..25 {
                let ws_id = format!("ws-skew-{ws_idx}");
                sqlx::query(
                    "INSERT INTO workspace (id, title, branch, status, created_at, updated_at) \
                     VALUES (?, ?, 'main', 'active', ?, ?)",
                )
                .bind(&ws_id)
                .bind(&ws_id)
                .bind(ts)
                .bind(ts)
                .execute(&mut *tx)
                .await
                .expect("insert ws");
                ws_ids.push(ws_id.clone());

                for top_idx in 0..14 {
                    let aid = format!("top-{ws_idx}-{top_idx}");
                    let retired = if top_idx >= 10 { Some(ts) } else { None };
                    let is_bg = i64::from(top_idx == 9);
                    sqlx::query(
                        "INSERT INTO agent_session \
                         (id, workspace_id, name, status, created_at, updated_at, is_background, retired_at) \
                         VALUES (?, ?, ?, 'idle', ?, ?, ?, ?)",
                    )
                    .bind(&aid)
                    .bind(&ws_id)
                    .bind(&aid)
                    .bind(ts)
                    .bind(ts)
                    .bind(is_bg)
                    .bind(retired)
                    .execute(&mut *tx)
                    .await
                    .expect("insert top");
                }
                for parent_idx in 0..5 {
                    let parent_id = format!("top-{ws_idx}-{parent_idx}");
                    if first_parent.is_none() {
                        first_parent = Some(AgentId(parent_id.clone()));
                    }
                    for child_idx in 0..3 {
                        let cid = format!("child-{ws_idx}-{parent_idx}-{child_idx}");
                        sqlx::query(
                            "INSERT INTO agent_session \
                             (id, workspace_id, name, status, parent_agent_id, created_at, updated_at) \
                             VALUES (?, ?, ?, 'active', ?, ?, ?)",
                        )
                        .bind(&cid)
                        .bind(&ws_id)
                        .bind(&cid)
                        .bind(&parent_id)
                        .bind(ts)
                        .bind(ts)
                        .execute(&mut *tx)
                        .await
                        .expect("insert child");
                    }
                }
            }
            tx.commit().await.expect("commit seed");
        }
        sqlx::query("ANALYZE")
            .execute(store.write_pool())
            .await
            .expect("analyze");

        let single_ws_queries = [
            (
                "topLevel",
                scoped_session_summaries_sql(&AgentListRowScope::TopLevel),
                "idx_agent_workspace_active",
            ),
            (
                "background",
                scoped_session_summaries_sql(&AgentListRowScope::Background),
                "idx_agent_workspace_active",
            ),
            (
                "legacy_q_1ws",
                legacy_question_tail_candidates_sql(1),
                "idx_agent_workspace_active",
            ),
            (
                "unseen",
                UNSEEN_TOP_LEVEL_SESSIONS_SQL.to_string(),
                "idx_agent_workspace",
            ),
        ];
        for (label, sql, expected_index) in single_ws_queries {
            let plan_sql = format!("EXPLAIN QUERY PLAN {sql}");
            let details: Vec<String> = sqlx::query(sqlx::AssertSqlSafe(plan_sql.as_str()))
                .bind(&ws_ids[0])
                .fetch_all(store.read_pool())
                .await
                .expect("explain query plan")
                .iter()
                .map(|row| row.get::<String, _>("detail"))
                .collect();
            assert!(
                !details.iter().any(|d| d.contains("idx_agent_parent")),
                "{label} must never choose idx_agent_parent after ANALYZE, plan: {details:?}"
            );
            assert!(
                details
                    .iter()
                    .any(|d| d.contains("SEARCH") && d.contains(expected_index)),
                "{label} must use {expected_index}, plan: {details:?}"
            );
            assert!(
                !details.iter().any(|d| d.contains("SCAN agent_session")),
                "{label} must not scan agent_session, plan: {details:?}"
            );
        }

        let multi_legacy_sql = format!(
            "EXPLAIN QUERY PLAN {}",
            legacy_question_tail_candidates_sql(5)
        );
        let mut multi_q = sqlx::query(sqlx::AssertSqlSafe(multi_legacy_sql.as_str()));
        for ws in &ws_ids[..5] {
            multi_q = multi_q.bind(ws);
        }
        let multi_details: Vec<String> = multi_q
            .fetch_all(store.read_pool())
            .await
            .expect("explain 5-ws legacy_q")
            .iter()
            .map(|row| row.get::<String, _>("detail"))
            .collect();
        assert!(
            !multi_details.iter().any(|d| d.contains("idx_agent_parent")),
            "legacy_q (5 ws) must never choose idx_agent_parent, plan: {multi_details:?}"
        );
        assert!(
            multi_details
                .iter()
                .any(|d| d.contains("SEARCH") && d.contains("idx_agent_workspace_active")),
            "legacy_q (5 ws) must use idx_agent_workspace_active, plan: {multi_details:?}"
        );

        let parent = first_parent.expect("seeded parent");
        let counts = store
            .count_child_agents(&parent)
            .await
            .expect("count_child_agents must plan cleanly with partial idx_agent_parent");
        assert_eq!(counts.unsettled, 3);
        let children = store
            .list_child_agent_summaries(&parent)
            .await
            .expect("list_child_agent_summaries must plan cleanly with partial idx_agent_parent");
        assert_eq!(children.len(), 3);
    }

    #[tokio::test]
    async fn compact_tool_payloads_scan_uses_partial_index_across_ratios() {
        let tmp = TempDb::new("test-payload-plan");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = "2026-01-01T00:00:00Z";
        let ws_id = WorkspaceId("ws-payload-plan".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-payload-plan".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, ts, None))
            .await
            .expect("insert session");

        let total_rows = 2_000usize;
        let scan_sql = format!("EXPLAIN QUERY PLAN {}", compact_tool_payloads_scan_sql());
        for compactable_count in [20usize, 300, 1_000] {
            {
                let mut tx = store.write_pool().begin().await.expect("begin tx");
                sqlx::query("DELETE FROM agent_message_payload")
                    .execute(&mut *tx)
                    .await
                    .expect("clear payloads");
                sqlx::query("DELETE FROM agent_message")
                    .execute(&mut *tx)
                    .await
                    .expect("clear messages");
                for i in 0..total_rows {
                    let msg_id = format!("msg-{compactable_count}-{i}");
                    sqlx::query(
                        "INSERT INTO agent_message (id, agent_id, role, content, created_at, seq) \
                         VALUES (?, ?, 'assistant', '[]', ?, ?)",
                    )
                    .bind(&msg_id)
                    .bind(&agent_id.0)
                    .bind(ts)
                    .bind(i64::try_from(i).unwrap_or(0))
                    .execute(&mut *tx)
                    .await
                    .expect("insert message");
                    let kind = if i < compactable_count {
                        if i % 2 == 0 {
                            crate::message_payload::KIND_TOOL_USE_INPUT
                        } else {
                            crate::message_payload::KIND_TOOL_RESULT_OUTPUT
                        }
                    } else {
                        "tool_result_output_replay"
                    };
                    sqlx::query(
                        "INSERT INTO agent_message_payload \
                         (message_id, agent_id, block_ordinal, kind, encoding, body) \
                         VALUES (?, ?, 0, ?, 'none', X'7B7D')",
                    )
                    .bind(&msg_id)
                    .bind(&agent_id.0)
                    .bind(kind)
                    .execute(&mut *tx)
                    .await
                    .expect("insert payload");
                }
                tx.commit().await.expect("commit payloads");
            }
            sqlx::query("ANALYZE")
                .execute(store.write_pool())
                .await
                .expect("analyze");

            for kind in [
                crate::message_payload::KIND_TOOL_USE_INPUT,
                crate::message_payload::KIND_TOOL_RESULT_OUTPUT,
            ] {
                let details: Vec<String> = sqlx::query(sqlx::AssertSqlSafe(scan_sql.as_str()))
                    .bind(kind)
                    .bind(0_i64)
                    .bind("2026-02-01T00:00:00Z")
                    .bind(500_i64)
                    .fetch_all(store.read_pool())
                    .await
                    .expect("explain compact scan")
                    .iter()
                    .map(|row| row.get::<String, _>("detail"))
                    .collect();
                assert!(
                    details
                        .iter()
                        .any(|d| d.contains("idx_agent_message_payload_compactable")),
                    "ratio {compactable_count}/{total_rows} ({kind}) must use partial index, plan: {details:?}"
                );
                assert!(
                    !details
                        .iter()
                        .any(|d| d.contains("INTEGER PRIMARY KEY") || d.contains("SCAN p")),
                    "ratio {compactable_count}/{total_rows} ({kind}) must not scan payload table, plan: {details:?}"
                );
                assert!(
                    !details.iter().any(|d| d.contains("TEMP B-TREE")),
                    "ratio {compactable_count}/{total_rows} ({kind}) must not require a sort temp B-tree, plan: {details:?}"
                );
            }
        }
    }

    /// The `delegatedCounts.running` predicate is generated from
    /// `AgentStatus::is_running_turn`, so the emitted SQL carries exactly the
    /// golden running set as persisted serde names; the `orphaned` flag is
    /// the parent-liveness LEFT JOIN keeping `p.id IS NULL` — the same rule
    /// the `orphanedOnly` rows predicate spells as a correlated `NOT EXISTS`.
    #[test]
    fn delegated_counts_sql_running_set_matches_core_rule() {
        let sql = delegated_counts_sql();
        assert!(
            sql.contains("c.status IN ('pending', 'active', 'Processing')"),
            "sql: {sql}"
        );
        assert!(
            sql.contains(
                "LEFT JOIN agent_session p ON p.id = c.parent_agent_id \
                 AND p.workspace_id = c.workspace_id AND p.retired_at IS NULL"
            ),
            "sql: {sql}"
        );
        assert!(sql.contains("MAX(p.id IS NULL) AS orphaned"), "sql: {sql}");
        assert!(
            ORPHANED_DELEGATED_PREDICATE.contains(
                "NOT EXISTS (SELECT 1 FROM agent_session p WHERE p.id = s.parent_agent_id \
                 AND p.workspace_id = s.workspace_id AND p.retired_at IS NULL)"
            ),
            "predicate: {ORPHANED_DELEGATED_PREDICATE}"
        );
    }

    /// `delegatedCounts.orphaned` and the `orphanedOnly` rows read (§5.5,
    /// within 10.6) follow the DIRECT parent's liveness only: a child whose
    /// parent row was deleted, is soft-retired, or belongs to another
    /// workspace is an orphan; a child of a live standalone background parent
    /// is not; a child of an orphan is not (its parent is live); retired
    /// children are excluded; `running` is the `is_running_turn` subset of
    /// the orphans; `orphaned.total ≤ scopeCounts.delegated`; and the
    /// `orphanedOnly` rows are exactly the counted set, a subset of the
    /// whole-bin `delegated` read. Retiring a live parent turns its children
    /// into orphans on the next read; restoring it turns them back.
    #[tokio::test]
    async fn delegated_counts_orphaned_follow_direct_parent_liveness() {
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws = WorkspaceId("ws-orphaned".to_string());
        let other_ws = WorkspaceId("ws-other".to_string());
        for w in [&ws, &other_ws] {
            insert_test_workspace(&store, w).await;
        }
        let ts = "2026-01-01T00:00:00Z";
        let id = |n: u32| AgentId::from(format!("agent-00000000-0000-4000-8000-{n:012}"));
        let seed = |agent: AgentId,
                    ws: &WorkspaceId,
                    parent: Option<&AgentId>,
                    status: AgentStatus,
                    background: bool,
                    retired: bool| {
            let mut s = baseline_test_session(&agent, ws, ts, None);
            s.parent_agent_id = parent.cloned();
            s.status = status;
            s.is_background = background;
            s.retired_at = retired.then(|| ts.to_string());
            s
        };
        let (live_top, live_bg, retired_top, deleted_top, foreign_top) =
            (id(1), id(2), id(3), id(4), id(5));
        let sessions = [
            seed(
                live_top.clone(),
                &ws,
                None,
                AgentStatus::Active,
                false,
                false,
            ),
            seed(live_bg.clone(), &ws, None, AgentStatus::Idle, true, false),
            seed(
                retired_top.clone(),
                &ws,
                None,
                AgentStatus::Idle,
                false,
                true,
            ),
            // A parent that exists only in ANOTHER workspace.
            seed(
                foreign_top.clone(),
                &other_ws,
                None,
                AgentStatus::Active,
                false,
                false,
            ),
            // Not orphans: a live foreground parent, a live background parent.
            seed(
                id(10),
                &ws,
                Some(&live_top),
                AgentStatus::Active,
                false,
                false,
            ),
            seed(
                id(11),
                &ws,
                Some(&live_bg),
                AgentStatus::Pending,
                false,
                false,
            ),
            // Orphans: parent retired (running + idle), parent deleted
            // (never inserted), parent in another workspace.
            seed(
                id(20),
                &ws,
                Some(&retired_top),
                AgentStatus::Active,
                false,
                false,
            ),
            seed(
                id(21),
                &ws,
                Some(&retired_top),
                AgentStatus::Idle,
                true,
                false,
            ),
            seed(
                id(22),
                &ws,
                Some(&deleted_top),
                AgentStatus::Processing,
                false,
                false,
            ),
            seed(
                id(23),
                &ws,
                Some(&foreign_top),
                AgentStatus::Waiting,
                false,
                false,
            ),
            // A retired orphan is excluded entirely.
            seed(
                id(24),
                &ws,
                Some(&deleted_top),
                AgentStatus::Active,
                false,
                true,
            ),
            // The orphan 20's own child is NOT an orphan (its parent is live).
            seed(
                id(30),
                &ws,
                Some(&id(20)),
                AgentStatus::Active,
                false,
                false,
            ),
            // Another workspace's orphan never leaks in.
            seed(
                id(40),
                &other_ws,
                Some(&deleted_top),
                AgentStatus::Active,
                false,
                false,
            ),
        ];
        for s in &sessions {
            store.insert_agent_session(s).await.expect("insert session");
        }

        let counts = store
            .count_delegated_agent_sessions_by_parent(&ws)
            .await
            .expect("delegated counts");
        assert_eq!(
            counts.orphaned,
            AgentOrphanedDelegatedCounts {
                total: 4,
                running: 2
            },
            "orphans: 20 (active), 21 (idle), 22 (Processing), 23 (waiting); counts: {counts:?}"
        );
        // byParent is unchanged in meaning: every parent key, orphaned or not
        // (live_top, live_bg, retired_top, deleted_top, foreign_top, 20).
        assert_eq!(counts.by_parent.len(), 6);
        assert_eq!(
            counts.by_parent[&id(20)].total,
            1,
            "the orphan's child counts under it"
        );
        let scope_counts = store
            .count_agent_sessions_by_scope(&ws)
            .await
            .expect("scope counts");
        assert_eq!(scope_counts.delegated, 7);
        assert!(counts.orphaned.total <= scope_counts.delegated);

        let orphan_scope = AgentListRowScope::Delegated {
            parent_agent_id: None,
            orphaned_only: true,
        };
        let whole_bin = AgentListRowScope::Delegated {
            parent_agent_id: None,
            orphaned_only: false,
        };
        let ids = |rows: &[AgentSessionSummary]| -> std::collections::BTreeSet<String> {
            rows.iter().map(|s| s.id.0.clone()).collect()
        };
        let orphan_rows = store
            .list_scoped_agent_session_summaries(&ws, &orphan_scope)
            .await
            .expect("orphanedOnly rows");
        assert_eq!(
            ids(&orphan_rows),
            [id(20), id(21), id(22), id(23)]
                .iter()
                .map(|a| a.0.clone())
                .collect()
        );
        assert_eq!(orphan_rows.len() as u64, counts.orphaned.total);
        let bin_rows = store
            .list_scoped_agent_session_summaries(&ws, &whole_bin)
            .await
            .expect("delegated rows");
        assert!(ids(&orphan_rows).is_subset(&ids(&bin_rows)));
        assert_eq!(bin_rows.len() as u64, scope_counts.delegated);
        // The projection read narrows on the same predicate.
        let orphan_projections = store
            .get_scoped_agent_session_message_projections(&ws, &orphan_scope)
            .await
            .expect("orphanedOnly projections");
        assert_eq!(
            orphan_projections
                .keys()
                .cloned()
                .collect::<std::collections::BTreeSet<_>>(),
            ids(&orphan_rows)
        );

        // Retiring the live parent orphans its child; restoring it undoes that.
        store
            .set_agent_session_retired_at(&ws, &live_top, Some(ts), ts)
            .await
            .expect("retire live_top");
        let counts = store
            .count_delegated_agent_sessions_by_parent(&ws)
            .await
            .expect("counts after retire");
        assert_eq!(
            counts.orphaned,
            AgentOrphanedDelegatedCounts {
                total: 5,
                running: 3
            }
        );
        store
            .set_agent_session_retired_at(&ws, &live_top, None, ts)
            .await
            .expect("restore live_top");
        let counts = store
            .count_delegated_agent_sessions_by_parent(&ws)
            .await
            .expect("counts after restore");
        assert_eq!(
            counts.orphaned,
            AgentOrphanedDelegatedCounts {
                total: 4,
                running: 2
            }
        );
    }

    /// The grouped `delegatedCounts` aggregate (§5.5): one entry per DIRECT
    /// parent with its non-retired child count, `running` counting only the
    /// `pending` / `active` / legacy `Processing` statuses; retired children
    /// are excluded (a parent whose only child is retired has NO entry); a
    /// background child counts under its parent like any delegated row; a
    /// grandchild counts under its own parent, never the grandparent; the
    /// key set includes a parent that is not a session of this workspace
    /// (cross-workspace delegation); other workspaces' rows never leak in;
    /// the top-level `running` is the sum over parents; and `Σ total` equals
    /// `scopeCounts.delegated` from the same store. An empty workspace
    /// answers `{ running: 0, byParent: {}, orphaned: { total: 0, running: 0 } }`.
    #[tokio::test]
    async fn delegated_counts_group_non_retired_children_by_parent() {
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws = WorkspaceId("ws-delegated-counts".to_string());
        let other_ws = WorkspaceId("ws-other".to_string());
        let empty_ws = WorkspaceId("ws-empty".to_string());
        for w in [&ws, &other_ws, &empty_ws] {
            insert_test_workspace(&store, w).await;
        }
        let ts = "2026-01-01T00:00:00Z";
        let id = |n: u32| AgentId::from(format!("agent-00000000-0000-4000-8000-{n:012}"));
        let (top_a, top_b, childless, foreign_parent) = (id(1), id(2), id(3), id(9));
        let seed = |agent: AgentId,
                    ws: &WorkspaceId,
                    parent: Option<&AgentId>,
                    status: AgentStatus,
                    background: bool,
                    retired: bool| {
            let mut s = baseline_test_session(&agent, ws, ts, None);
            s.parent_agent_id = parent.cloned();
            s.status = status;
            s.is_background = background;
            s.retired_at = retired.then(|| ts.to_string());
            s
        };
        let sessions = [
            seed(top_a.clone(), &ws, None, AgentStatus::Active, false, false),
            seed(top_b.clone(), &ws, None, AgentStatus::Idle, false, false),
            seed(
                childless.clone(),
                &ws,
                None,
                AgentStatus::Active,
                false,
                false,
            ),
            // top_a: three live children (pending, Processing, idle-background), one retired active.
            seed(
                id(10),
                &ws,
                Some(&top_a),
                AgentStatus::Pending,
                false,
                false,
            ),
            seed(
                id(11),
                &ws,
                Some(&top_a),
                AgentStatus::Processing,
                false,
                false,
            ),
            seed(
                id(12),
                &ws,
                Some(&top_a),
                AgentStatus::RuntimeIdle,
                true,
                false,
            ),
            seed(id(13), &ws, Some(&top_a), AgentStatus::Active, false, true),
            // A grandchild under child 10 counts under 10, not top_a.
            seed(
                id(14),
                &ws,
                Some(&id(10)),
                AgentStatus::Active,
                false,
                false,
            ),
            // top_b: one live waiting child, one retired child.
            seed(
                id(20),
                &ws,
                Some(&top_b),
                AgentStatus::Waiting,
                false,
                false,
            ),
            seed(id(21), &ws, Some(&top_b), AgentStatus::Pending, false, true),
            // A parent that is not a session of this workspace.
            seed(
                id(30),
                &ws,
                Some(&foreign_parent),
                AgentStatus::Active,
                false,
                false,
            ),
            // Another workspace's delegated rows never leak in.
            seed(
                id(40),
                &other_ws,
                Some(&top_a),
                AgentStatus::Active,
                false,
                false,
            ),
        ];
        for s in &sessions {
            store.insert_agent_session(s).await.expect("insert session");
        }

        let counts = store
            .count_delegated_agent_sessions_by_parent(&ws)
            .await
            .expect("delegated counts");
        let entry = |total: u64, running: u64| AgentParentDelegatedCounts { total, running };
        assert_eq!(
            counts,
            AgentDelegatedCounts {
                running: 4,
                by_parent: [
                    (top_a.clone(), entry(3, 2)),
                    (id(10), entry(1, 1)),
                    (top_b.clone(), entry(1, 0)),
                    (foreign_parent.clone(), entry(1, 1)),
                ]
                .into_iter()
                .collect(),
                // Only the foreign parent's child has no live parent here.
                orphaned: AgentOrphanedDelegatedCounts {
                    total: 1,
                    running: 1
                },
            }
        );
        assert!(
            !counts.by_parent.contains_key(&childless),
            "a parent without children has no entry"
        );
        let scope_counts = store
            .count_agent_sessions_by_scope(&ws)
            .await
            .expect("scope counts");
        assert_eq!(
            counts.by_parent.values().map(|c| c.total).sum::<u64>(),
            scope_counts.delegated,
            "Σ byParent[*].total == scopeCounts.delegated"
        );
        assert_eq!(
            counts.by_parent.values().map(|c| c.running).sum::<u64>(),
            counts.running
        );

        // Retiring top_b's last live child drops its entry entirely.
        store
            .set_agent_session_retired_at(&ws, &id(20), Some(ts), ts)
            .await
            .expect("retire");
        let counts = store
            .count_delegated_agent_sessions_by_parent(&ws)
            .await
            .expect("delegated counts after retire");
        assert!(!counts.by_parent.contains_key(&top_b));
        assert_eq!(counts.by_parent.len(), 3);

        // Wire shape: `byParent` is always an object, empty on a workspace
        // with no delegated sessions.
        let empty = store
            .count_delegated_agent_sessions_by_parent(&empty_ws)
            .await
            .expect("empty workspace");
        assert_eq!(empty, AgentDelegatedCounts::default());
        assert_eq!(
            serde_json::to_value(&empty).unwrap(),
            serde_json::json!({ "running": 0, "byParent": {}, "orphaned": { "total": 0, "running": 0 } })
        );
    }

    /// The three unread-derivation statements (single-workspace EXISTS
    /// probe, workspace.list batch derivation, guarded settle-clear) must be
    /// answered entirely from the 0114/0122 partial covering index
    /// `idx_agent_session_unread_top_level` (intent-hq/monorepo#4190
    /// regression guard): the plan must name the index, and the bytecode
    /// must contain no `Function` opcode — a JSON function call in the
    /// program means `SQLite` declined index-expression substitution (e.g.
    /// someone reverted `->>` to `json_extract()`, whose `RESULT_SUBTYPE`
    /// property blocks substitution) and every candidate row's metadata is
    /// being fetched from the main table B-tree again — and no `Column`
    /// read from the `agent_session` table cursor: every predicate term
    /// outside the index columns (`parent_agent_id`, `is_background`,
    /// `status`, `retired_at`, `notifications_muted`) is satisfied by the partial index's WHERE
    /// clause only while it is spelled identically there, so a term added to
    /// the predicate but not the index (or vice versa) shows up as a
    /// per-row main-table fetch.
    #[tokio::test]
    async fn unread_derivation_uses_partial_covering_index() {
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let table_root: i64 =
            sqlx::query("SELECT rootpage FROM sqlite_master WHERE name = 'agent_session'")
                .fetch_one(store.read_pool())
                .await
                .expect("agent_session rootpage")
                .get("rootpage");
        // `Column` opcodes whose cursor (`p1`) was opened on the
        // `agent_session` table B-tree itself (`OpenRead p2 = rootpage`).
        let table_column_reads = |ops: &[(String, i64, i64)]| -> usize {
            let table_cursors: Vec<i64> = ops
                .iter()
                .filter(|(op, _, p2)| op == "OpenRead" && *p2 == table_root)
                .map(|(_, p1, _)| *p1)
                .collect();
            ops.iter()
                .filter(|(op, p1, _)| op == "Column" && table_cursors.contains(p1))
                .count()
        };
        for (label, sql, bind) in [
            ("probe", unread_workspace_probe_sql(), true),
            ("batch", unread_workspaces_batch_sql(), false),
            (
                "settle-clear",
                crate::workspace_repo::clear_workspace_unread_if_all_seen_sql(),
                true,
            ),
        ] {
            let plan_sql = format!("EXPLAIN QUERY PLAN {sql}");
            let bytecode_sql = format!("EXPLAIN {sql}");
            let mut plan = sqlx::query(sqlx::AssertSqlSafe(plan_sql.as_str()));
            let mut bytecode = sqlx::query(sqlx::AssertSqlSafe(bytecode_sql.as_str()));
            if bind {
                plan = plan.bind("ws-plan");
                bytecode = bytecode.bind("ws-plan");
            }
            let details: Vec<String> = plan
                .fetch_all(store.read_pool())
                .await
                .expect("explain query plan")
                .iter()
                .map(|row| row.get::<String, _>("detail"))
                .collect();
            assert!(
                details
                    .iter()
                    .any(|d| d.contains("INDEX idx_agent_session_unread_top_level")),
                "{label} must use the partial unread index, plan: {details:?}"
            );
            let ops: Vec<(String, i64, i64)> = bytecode
                .fetch_all(store.read_pool())
                .await
                .expect("explain bytecode")
                .iter()
                .map(|row| {
                    (
                        row.get::<String, _>("opcode"),
                        row.get::<i64, _>("p1"),
                        row.get::<i64, _>("p2"),
                    )
                })
                .collect();
            let opcodes: Vec<&str> = ops.iter().map(|(op, _, _)| op.as_str()).collect();
            assert!(
                !opcodes.contains(&"Function"),
                "{label} must read the seen marker from the index expression, \
                 not recompute it per row (covering property lost), opcodes: {opcodes:?}"
            );
            assert_eq!(
                table_column_reads(&ops),
                0,
                "{label} must be answered from the partial unread index alone: a \
                 `Column` read on the agent_session table cursor means a predicate \
                 term is not satisfied by the index WHERE clause (0122 added \
                 `retired_at IS NULL` and 0124 `notifications_muted = 0` to both — \
                 keep them spelled identically), \
                 opcodes: {opcodes:?}"
            );
        }

        // Positive control: the no-`Function` / no-table-`Column` assertions
        // above are the load-bearing half of this guard (a `json_extract`
        // revert still satisfies the partial index's WHERE, so EXPLAIN QUERY
        // PLAN keeps naming the index), but EXPLAIN opcode names are not a
        // stable interface. Prove both opcode checks can still fail: the same
        // batch statement with the seen marker spelled `json_extract()` MUST
        // emit a `Function` opcode (RESULT_SUBTYPE blocks index-expression
        // substitution) and read `metadata` from the table cursor. If a
        // bundled-SQLite bump ever renames the opcodes, this control fails
        // loudly instead of the guard going vacuous.
        let control_sql = unread_workspaces_batch_sql()
            .replace("metadata ->> ", "json_extract(metadata, ")
            .replace("'$.lastSeenMessageId'", "'$.lastSeenMessageId')");
        assert_ne!(control_sql, unread_workspaces_batch_sql());
        let control_bytecode_sql = format!("EXPLAIN {control_sql}");
        let ops: Vec<(String, i64, i64)> =
            sqlx::query(sqlx::AssertSqlSafe(control_bytecode_sql.as_str()))
                .fetch_all(store.read_pool())
                .await
                .expect("explain control bytecode")
                .iter()
                .map(|row| {
                    (
                        row.get::<String, _>("opcode"),
                        row.get::<i64, _>("p1"),
                        row.get::<i64, _>("p2"),
                    )
                })
                .collect();
        let opcodes: Vec<&str> = ops.iter().map(|(op, _, _)| op.as_str()).collect();
        assert!(
            opcodes.contains(&"Function"),
            "positive control lost: a json_extract-spelled statement no longer \
             emits a `Function` opcode, so the no-Function guard above is \
             vacuous — re-verify the opcode name for this SQLite version, \
             opcodes: {opcodes:?}"
        );
        assert!(
            table_column_reads(&ops) > 0,
            "positive control lost: a json_extract-spelled statement no longer \
             reads `metadata` from the agent_session table cursor, so the \
             no-table-`Column` guard above is vacuous — re-verify the opcode \
             names for this SQLite version, opcodes: {opcodes:?}"
        );
    }

    /// Seed one top-level foreground session whose newest message is an
    /// unseen assistant reply — the minimal unread-candidate row for the
    /// §5.1 derivation tests below.
    async fn seed_unread_top_level_session(
        store: &Store,
        ws_id: &WorkspaceId,
        agent_id: &AgentId,
        ts: &str,
    ) {
        let session = baseline_test_session(agent_id, ws_id, ts, None);
        store
            .insert_agent_session(&session)
            .await
            .expect("insert session");
        store
            .append_agent_message(
                agent_id,
                "assistant",
                &serde_json::json!([{"type": "text", "text": "done"}]),
                ts,
            )
            .await
            .expect("append assistant message");
    }

    /// A soft-retired session (`retired_at` set) never counts as unread: the
    /// single-workspace probe, both batch derivations, and the guarded
    /// settle-clear all ignore it (a retired agent is hidden from
    /// `agent.list`, so nothing could ever focus it to clear the flag).
    /// Restoring the session (`retired_at` cleared) makes the same row
    /// unread again — the derivation is purely a read over the column.
    #[tokio::test]
    async fn unread_derivation_excludes_retired_sessions_until_restored() {
        use intent_core::{now_iso, WorkspaceAttention};

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws = WorkspaceId("ws-unread-retired".to_string());
        insert_test_workspace(&store, &ws).await;
        let agent = AgentId("agent-unread-retired".to_string());
        seed_unread_top_level_session(&store, &ws, &agent, &ts).await;

        let assert_unread = |expected: bool, label: &'static str| {
            let store = &store;
            let ws = &ws;
            async move {
                assert_eq!(
                    store
                        .workspace_has_unread_top_level_session(ws)
                        .await
                        .expect("probe"),
                    expected,
                    "{label}: single-workspace probe"
                );
                assert_eq!(
                    store
                        .workspaces_with_unread_top_level_sessions()
                        .await
                        .expect("batch")
                        .contains(&ws.0),
                    expected,
                    "{label}: batch derivation"
                );
                assert_eq!(
                    store
                        .workspaces_with_unread_top_level_sessions_by_workspace(
                            std::slice::from_ref(ws)
                        )
                        .await
                        .expect("scoped batch")
                        .contains(ws),
                    expected,
                    "{label}: scoped batch derivation"
                );
            }
        };

        assert_unread(true, "active session").await;
        assert!(store
            .set_workspace_attention(&ws, WorkspaceAttention::Unread, None, None)
            .await
            .expect("raise unread"));
        assert!(
            !store
                .clear_workspace_unread_if_all_seen(&ws)
                .await
                .expect("settle-clear while active"),
            "settle-clear must decline while the active session is unread"
        );

        assert!(store
            .set_agent_session_retired_at(&ws, &agent, Some(&ts), &ts)
            .await
            .expect("retire"));
        assert_unread(false, "retired session").await;
        assert!(
            store
                .clear_workspace_unread_if_all_seen(&ws)
                .await
                .expect("settle-clear after retire"),
            "settle-clear must clear the flag when the only unread session is retired"
        );
        assert_eq!(
            store.get_workspace(&ws).await.expect("workspace").attention,
            WorkspaceAttention::None
        );

        assert!(store
            .set_agent_session_retired_at(&ws, &agent, None, &ts)
            .await
            .expect("restore"));
        assert_unread(true, "restored session").await;
    }

    /// The legacy question-tail fallback (list path) skips soft-retired
    /// sessions — a retired agent's stale trailing question must not hold
    /// its workspace at `needs_attention` — and picks them up again once
    /// restored.
    #[tokio::test]
    async fn legacy_question_tail_candidates_exclude_retired_sessions_until_restored() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws = WorkspaceId("ws-legacy-retired".to_string());
        insert_test_workspace(&store, &ws).await;
        let agent = AgentId("agent-legacy-retired".to_string());
        seed_unread_top_level_session(&store, &ws, &agent, &ts).await;

        let candidates = |label: &'static str| {
            let store = &store;
            let ws = &ws;
            async move {
                store
                    .list_legacy_question_tail_candidates_by_workspace(std::slice::from_ref(ws))
                    .await
                    .unwrap_or_else(|e| panic!("{label}: legacy candidates: {e}"))
                    .into_iter()
                    .map(|(id, _, role, _)| (id, role))
                    .collect::<Vec<_>>()
            }
        };

        assert_eq!(
            candidates("active session").await,
            vec![(agent.clone(), "assistant".to_string())]
        );

        assert!(store
            .set_agent_session_retired_at(&ws, &agent, Some(&ts), &ts)
            .await
            .expect("retire"));
        assert!(
            candidates("retired session").await.is_empty(),
            "a retired session is not a legacy question-tail candidate"
        );

        assert!(store
            .set_agent_session_retired_at(&ws, &agent, None, &ts)
            .await
            .expect("restore"));
        assert_eq!(
            candidates("restored session").await,
            vec![(agent.clone(), "assistant".to_string())]
        );
    }

    /// Flip the persisted `notifications_muted` flag on an existing session
    /// row (the store-level equivalent of `agent.update { notificationsMuted }`).
    async fn set_notifications_muted(
        store: &Store,
        ws: &WorkspaceId,
        agent: &AgentId,
        muted: bool,
    ) {
        store
            .set_agent_notifications_muted(ws, agent, muted)
            .await
            .expect("persist notifications_muted");
    }

    #[tokio::test]
    async fn notifications_muted_preserves_activity_timestamp() {
        let tmp = TempDb::new("test-agent-mute-timestamp");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws = WorkspaceId("ws-mute-timestamp".to_string());
        insert_test_workspace(&store, &ws).await;
        let agent = AgentId("agent-mute-timestamp".to_string());
        let old = "2020-01-01T00:00:00.000Z";
        seed_unread_top_level_session(&store, &ws, &agent, old).await;

        for (muted, changed) in [(true, true), (true, false), (false, true), (false, false)] {
            assert_eq!(
                store
                    .set_agent_notifications_muted(&ws, &agent, muted)
                    .await
                    .expect("set mute"),
                changed
            );
            let stored = store
                .get_agent_session_with_transcript(&agent)
                .await
                .expect("reload");
            assert_eq!(stored.notifications_muted, muted);
            assert_eq!(
                stored.updated_at, old,
                "mute preference is not agent activity"
            );
        }
        assert!(matches!(
            store
                .set_agent_notifications_muted(
                    &WorkspaceId("wrong-workspace".to_string()),
                    &agent,
                    true,
                )
                .await,
            Err(Error::NotFound(_))
        ));
        let stored = store
            .get_agent_session_with_transcript(&agent)
            .await
            .expect("reload");
        assert!(!stored.notifications_muted);
        assert_eq!(stored.updated_at, old);
    }

    /// `set_agent_notifications_muted` is the only writer of the column: it
    /// reports whether the flag changed (a same-value write is a no-op), and a
    /// stale full-row `update_agent_session` carrying the pre-toggle flag
    /// leaves the persisted mute untouched.
    #[tokio::test]
    async fn notifications_muted_survives_stale_full_row_update() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws = WorkspaceId("ws-muted-race".to_string());
        insert_test_workspace(&store, &ws).await;
        let agent = AgentId("agent-muted-race".to_string());
        seed_unread_top_level_session(&store, &ws, &agent, &ts).await;

        let stale = store
            .get_agent_session_with_transcript(&agent)
            .await
            .expect("load session");
        assert!(!stale.notifications_muted);

        assert!(store
            .set_agent_notifications_muted(&ws, &agent, true)
            .await
            .expect("mute"));
        assert!(
            !store
                .set_agent_notifications_muted(&ws, &agent, true)
                .await
                .expect("mute again"),
            "same-value write is a no-op"
        );

        // A concurrent writer persisting the session it loaded BEFORE the
        // toggle (still `notifications_muted: false`) must not revert it.
        store
            .update_agent_session(&ws, &stale)
            .await
            .expect("stale full-row update");
        let after = store
            .get_agent_session_with_transcript(&agent)
            .await
            .expect("reload");
        assert!(
            after.notifications_muted,
            "full-row update must not clobber notifications_muted"
        );

        assert!(store
            .set_agent_notifications_muted(&ws, &agent, false)
            .await
            .expect("unmute"));
        assert!(
            !store
                .get_agent_session_with_transcript(&agent)
                .await
                .expect("reload")
                .notifications_muted
        );
        assert!(matches!(
            store
                .set_agent_notifications_muted(&ws, &AgentId("agent-missing".to_string()), true)
                .await,
            Err(Error::NotFound(_))
        ));
    }

    /// `set_agent_pinned` (0180) follows the mute contract: it reports whether
    /// the flag changed, never advances the activity timestamp, is scoped to
    /// the workspace, and a stale full-row `update_agent_session` carrying the
    /// pre-toggle flag leaves the persisted pin untouched. An explicit patch in
    /// a mixed update writes it alongside the row.
    #[tokio::test]
    async fn pinned_is_a_preference_that_survives_stale_full_row_update() {
        let tmp = TempDb::new("test-agent-pinned");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws = WorkspaceId("ws-pinned".to_string());
        insert_test_workspace(&store, &ws).await;
        let agent = AgentId("agent-pinned".to_string());
        let old = "2020-01-01T00:00:00.000Z";
        seed_unread_top_level_session(&store, &ws, &agent, old).await;

        let stale = store
            .get_agent_session_with_transcript(&agent)
            .await
            .expect("load session");
        assert!(!stale.pinned, "new sessions are unpinned");

        for (pinned, changed) in [(true, true), (true, false)] {
            assert_eq!(
                store
                    .set_agent_pinned(&ws, &agent, pinned)
                    .await
                    .expect("set pinned"),
                changed
            );
            let stored = store
                .get_agent_session_with_transcript(&agent)
                .await
                .expect("reload");
            assert!(stored.pinned);
            assert_eq!(stored.updated_at, old, "a pin is not agent activity");
        }

        store
            .update_agent_session(&ws, &stale)
            .await
            .expect("stale full-row update");
        assert!(
            store
                .get_agent_session_with_transcript(&agent)
                .await
                .expect("reload")
                .pinned,
            "full-row update must not clobber pinned"
        );

        let mut mixed = store
            .get_agent_session_with_transcript(&agent)
            .await
            .expect("reload");
        mixed.name = "Renamed".to_string();
        mixed.pinned = false;
        store
            .update_agent_session_with_preferences(&ws, &mixed, false, None, Some(false), false)
            .await
            .expect("mixed update with pin patch");
        let after = store
            .get_agent_session_with_transcript(&agent)
            .await
            .expect("reload");
        assert!(!after.pinned, "explicit patch unpins");
        assert_eq!(after.name, "Renamed");
        assert!(!after.notifications_muted, "mute untouched by a pin patch");

        assert!(matches!(
            store
                .set_agent_pinned(&WorkspaceId("wrong-workspace".to_string()), &agent, true)
                .await,
            Err(Error::NotFound(_))
        ));
        assert!(matches!(
            store
                .set_agent_pinned(&ws, &AgentId("agent-missing".to_string()), true)
                .await,
            Err(Error::NotFound(_))
        ));
        assert!(
            !store
                .get_agent_session_with_transcript(&agent)
                .await
                .expect("reload")
                .pinned
        );
    }

    #[tokio::test]
    async fn auto_approve_proposed_workspaces_is_a_preference_that_survives_stale_full_row_update()
    {
        let tmp = TempDb::new("test-agent-auto-approve-ws");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws = WorkspaceId("ws-auto-approve".to_string());
        insert_test_workspace(&store, &ws).await;
        let agent = AgentId("agent-auto-approve".to_string());
        let old = "2020-01-01T00:00:00.000Z";
        seed_unread_top_level_session(&store, &ws, &agent, old).await;

        let stale = store
            .get_agent_session_with_transcript(&agent)
            .await
            .expect("load session");
        assert!(
            !stale.auto_approve_proposed_workspaces,
            "new sessions default to false"
        );

        for (enabled, changed) in [(true, true), (true, false), (false, true), (true, true)] {
            assert_eq!(
                store
                    .set_agent_auto_approve_proposed_workspaces(&ws, &agent, enabled)
                    .await
                    .expect("set auto approve"),
                changed
            );
            let stored = store
                .get_agent_session_with_transcript(&agent)
                .await
                .expect("reload");
            assert_eq!(stored.auto_approve_proposed_workspaces, enabled);
            assert_eq!(
                stored.updated_at, old,
                "auto_approve_proposed_workspaces is not agent activity"
            );
        }

        store
            .update_agent_session(&ws, &stale)
            .await
            .expect("stale full-row update");
        assert!(
            store
                .get_agent_session_with_transcript(&agent)
                .await
                .expect("reload")
                .auto_approve_proposed_workspaces,
            "full-row update must not clobber auto_approve_proposed_workspaces"
        );

        assert!(matches!(
            store
                .set_agent_auto_approve_proposed_workspaces(
                    &WorkspaceId("wrong-workspace".to_string()),
                    &agent,
                    false
                )
                .await,
            Err(Error::NotFound(_))
        ));
        assert!(matches!(
            store
                .set_agent_auto_approve_proposed_workspaces(
                    &ws,
                    &AgentId("agent-missing".to_string()),
                    true
                )
                .await,
            Err(Error::NotFound(_))
        ));
    }

    /// A muted session (`notifications_muted = 1`) never counts as unread:
    /// the single-workspace probe, both batch derivations, and the guarded
    /// settle-clear all ignore it. Unmuting makes the same row unread again —
    /// the derivation is purely a read over the column.
    #[tokio::test]
    async fn unread_derivation_excludes_muted_sessions_until_unmuted() {
        use intent_core::{now_iso, WorkspaceAttention};

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws = WorkspaceId("ws-unread-muted".to_string());
        insert_test_workspace(&store, &ws).await;
        let agent = AgentId("agent-unread-muted".to_string());
        seed_unread_top_level_session(&store, &ws, &agent, &ts).await;

        let assert_unread = |expected: bool, label: &'static str| {
            let store = &store;
            let ws = &ws;
            async move {
                assert_eq!(
                    store
                        .workspace_has_unread_top_level_session(ws)
                        .await
                        .expect("probe"),
                    expected,
                    "{label}: single-workspace probe"
                );
                assert_eq!(
                    store
                        .workspaces_with_unread_top_level_sessions()
                        .await
                        .expect("batch")
                        .contains(&ws.0),
                    expected,
                    "{label}: batch derivation"
                );
                assert_eq!(
                    store
                        .workspaces_with_unread_top_level_sessions_by_workspace(
                            std::slice::from_ref(ws)
                        )
                        .await
                        .expect("scoped batch")
                        .contains(ws),
                    expected,
                    "{label}: scoped batch derivation"
                );
            }
        };

        assert_unread(true, "unmuted session").await;
        assert!(store
            .set_workspace_attention(&ws, WorkspaceAttention::Unread, None, None)
            .await
            .expect("raise unread"));
        assert!(
            !store
                .clear_workspace_unread_if_all_seen(&ws)
                .await
                .expect("settle-clear while unmuted"),
            "settle-clear must decline while the unmuted session is unread"
        );

        set_notifications_muted(&store, &ws, &agent, true).await;
        assert_unread(false, "muted session").await;
        assert!(
            store
                .clear_workspace_unread_if_all_seen(&ws)
                .await
                .expect("settle-clear after mute"),
            "settle-clear must clear the flag when the only unread session is muted"
        );
        assert_eq!(
            store.get_workspace(&ws).await.expect("workspace").attention,
            WorkspaceAttention::None
        );

        set_notifications_muted(&store, &ws, &agent, false).await;
        assert_unread(true, "unmuted again").await;
    }

    /// The legacy question-tail fallback (list path) skips muted sessions —
    /// a muted agent's trailing question must not hold its workspace at
    /// `needs_attention` — and picks them up again once unmuted.
    #[tokio::test]
    async fn legacy_question_tail_candidates_exclude_muted_sessions_until_unmuted() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws = WorkspaceId("ws-legacy-muted".to_string());
        insert_test_workspace(&store, &ws).await;
        let agent = AgentId("agent-legacy-muted".to_string());
        seed_unread_top_level_session(&store, &ws, &agent, &ts).await;

        let candidates = |label: &'static str| {
            let store = &store;
            let ws = &ws;
            async move {
                store
                    .list_legacy_question_tail_candidates_by_workspace(std::slice::from_ref(ws))
                    .await
                    .unwrap_or_else(|e| panic!("{label}: legacy candidates: {e}"))
                    .into_iter()
                    .map(|(id, _, role, _)| (id, role))
                    .collect::<Vec<_>>()
            }
        };

        assert_eq!(
            candidates("unmuted session").await,
            vec![(agent.clone(), "assistant".to_string())]
        );

        set_notifications_muted(&store, &ws, &agent, true).await;
        assert!(
            candidates("muted session").await.is_empty(),
            "a muted session is not a legacy question-tail candidate"
        );

        set_notifications_muted(&store, &ws, &agent, false).await;
        assert_eq!(
            candidates("unmuted again").await,
            vec![(agent.clone(), "assistant".to_string())]
        );
    }

    /// A UNIQUE violation on the session id maps to `Internal` naming the
    /// colliding id. Agent ids are server-minted (`agent-{uuid}`), so a
    /// duplicate insert is a server-side anomaly — never a client params
    /// error — and must not surface the retired "supply a fresh id" guidance.
    #[tokio::test]
    async fn insert_agent_session_duplicate_id_is_internal_error() {
        use intent_core::{now_iso, Workspace};

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-test".to_string());
        let workspace = Workspace {
            id: ws_id.clone(),
            title: "Test".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts.clone(),
            ..Default::default()
        };
        store
            .insert_workspace(&workspace)
            .await
            .expect("insert workspace");
        let session = AgentSession {
            id: AgentId(format!("agent-{}", Uuid::new_v4())),
            workspace_id: ws_id,
            name: "First".to_string(),
            status: AgentStatus::Idle,
            created_at: ts.clone(),
            updated_at: ts,
            ..Default::default()
        };
        store.insert_agent_session(&session).await.expect("insert");
        let err = store
            .insert_agent_session(&session)
            .await
            .expect_err("duplicate id must be rejected");
        match &err {
            Error::Internal(msg) => assert!(
                msg.contains(session.id.0.as_str()) && msg.contains("collided"),
                "error must name the colliding server-minted id, got: {msg}"
            ),
            other => panic!("expected Internal, got {other:?}"),
        }
    }

    /// `set_agent_session_token_usage` replaces (never sums) the persisted
    /// snapshot, `get_workspace_agent_usage_data` surfaces it, and an unknown
    /// session id maps to `NotFound`.
    #[tokio::test]
    async fn token_usage_snapshot_roundtrip_and_replace() {
        use intent_core::{now_iso, Workspace};

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-test".to_string());
        let workspace = Workspace {
            id: ws_id.clone(),
            title: "Test".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts.clone(),
            ..Default::default()
        };
        store
            .insert_workspace(&workspace)
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let session = AgentSession {
            id: agent_id.clone(),
            workspace_id: ws_id.clone(),
            name: "Usage".to_string(),
            model: Some("opus-4.8".to_string()),
            status: AgentStatus::Idle,
            created_at: ts.clone(),
            updated_at: ts,
            ..Default::default()
        };
        store.insert_agent_session(&session).await.expect("insert");

        // No snapshot yet.
        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        assert_eq!(rows.len(), 1);
        assert!(rows[0].2.is_none(), "no snapshot before first set");

        // First snapshot, then a REPLACING second snapshot.
        let first = TokenUsageTotals {
            input_tokens: 70,
            output_tokens: 50,
            cache_read_tokens: 30,
            cache_creation_tokens: 4,
            thought_tokens: 0,
            cost: None,
        };
        store
            .set_agent_session_token_usage(&ws_id, &agent_id, &first)
            .await
            .expect("set first");
        let second = TokenUsageTotals {
            input_tokens: 100,
            output_tokens: 80,
            cache_read_tokens: 45,
            cache_creation_tokens: 6,
            thought_tokens: 0,
            cost: None,
        };
        store
            .set_agent_session_token_usage(&ws_id, &agent_id, &second)
            .await
            .expect("set second");
        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data after set");
        assert_eq!(
            rows[0].2.as_ref(),
            Some(&second),
            "latest snapshot replaces the previous one"
        );
        assert_eq!(rows[0].5.len(), 1);
        assert_eq!(rows[0].5[0].model, "opus-4.8");
        assert_eq!(rows[0].5[0].reported_totals, second);

        // Unknown session → NotFound.
        let missing = AgentId("agent-missing".to_string());
        let err = store
            .set_agent_session_token_usage(&ws_id, &missing, &first)
            .await
            .expect_err("unknown session rejected");
        assert!(matches!(err, Error::NotFound(_)), "got {err:?}");

        // Workspace mismatch → NotFound (defense-in-depth scoping).
        let other_ws = WorkspaceId("ws-other".to_string());
        let err = store
            .set_agent_session_token_usage(&other_ws, &agent_id, &first)
            .await
            .expect_err("cross-workspace write rejected");
        assert!(matches!(err, Error::NotFound(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn negative_first_usage_delta_and_cross_model_corrections_survive_reopen() {
        let tmp = TempDb::new("test-negative-usage-delta");
        let store = Store::open(&tmp).await.unwrap();
        let ts = intent_core::now_iso();
        let ws = WorkspaceId::new();
        let agent = AgentId::new();
        store
            .insert_workspace(&baseline_test_workspace(&ws, &ts))
            .await
            .unwrap();
        let mut session = baseline_test_session(&agent, &ws, &ts, None);
        session.model = Some("model-a".into());
        store.insert_agent_session(&session).await.unwrap();
        let report = |tokens, amount, currency: &str| TokenUsageTotals {
            input_tokens: tokens,
            output_tokens: tokens,
            cache_read_tokens: tokens,
            cache_creation_tokens: tokens,
            thought_tokens: tokens,
            cost: Some(UsageCost {
                amount,
                currency: currency.into(),
            }),
        };
        store
            .set_agent_session_token_usage(&ws, &agent, &report(100, 10.0, "USD"))
            .await
            .unwrap();
        store
            .set_agent_session_model(&ws, &agent, "model-b", None, &ts)
            .await
            .unwrap();

        // The first model-b delta is -20 in every counter, with no cell to
        // update. Subsequent corrections exhaust b before consuming a.
        for (tokens, amount, expected_a, expected_b) in
            [(80, 8.0, 80, 0), (110, 11.0, 80, 30), (70, 7.0, 70, 0)]
        {
            let snapshot = report(tokens, amount, "USD");
            store
                .set_agent_session_token_usage(&ws, &agent, &snapshot)
                .await
                .unwrap();
            // Repeating a cumulative report must not apply the correction twice.
            store
                .set_agent_session_token_usage(&ws, &agent, &snapshot)
                .await
                .unwrap();
            let rows = store.get_workspace_agent_usage_data(&ws).await.unwrap();
            assert_eq!(rows[0].2.as_ref(), Some(&snapshot));
            assert_eq!(rows[0].5.len(), 2, "legitimate zero cell is retained");
            for (cell, expected) in rows[0].5.iter().zip([expected_a, expected_b]) {
                let totals = &cell.reported_totals;
                assert_eq!(
                    [
                        totals.input_tokens,
                        totals.output_tokens,
                        totals.cache_read_tokens,
                        totals.cache_creation_tokens,
                        totals.thought_tokens,
                    ],
                    [expected; 5]
                );
            }
            let costs: f64 = rows[0]
                .5
                .iter()
                .filter_map(|c| c.reported_totals.cost.as_ref())
                .map(|c| {
                    assert_eq!(c.currency, "USD");
                    c.amount
                })
                .sum();
            assert!((costs - amount).abs() < f64::EPSILON);
        }
        // Correct a currency after switching models: do not leave the old
        // cumulative contribution attached to the previous model.
        store
            .set_agent_session_token_usage(&ws, &agent, &report(70, 3.0, "EUR"))
            .await
            .unwrap();
        store.close().await;
        let reopened = Store::open(&tmp).await.unwrap();
        let rows = reopened.get_workspace_agent_usage_data(&ws).await.unwrap();
        assert_eq!(rows[0].5[0].reported_totals.input_tokens, 70);
        assert_eq!(rows[0].5[0].reported_totals.cost, None);
        assert_eq!(
            rows[0].5[1].reported_totals,
            TokenUsageTotals {
                cost: Some(UsageCost {
                    amount: 3.0,
                    currency: "EUR".into()
                }),
                ..Default::default()
            }
        );
        // A real zero report clears contributions, not the row or its identity.
        reopened
            .set_agent_session_token_usage(&ws, &agent, &report(0, 0.0, "EUR"))
            .await
            .unwrap();
        let rows = reopened.get_workspace_agent_usage_data(&ws).await.unwrap();
        assert_eq!(rows[0].5.len(), 2);
        assert!(rows[0]
            .5
            .iter()
            .all(|c| c.reported_totals == TokenUsageTotals::default()));
    }

    #[tokio::test]
    async fn truncate_usage_counts_preserves_spend_and_trusted_prefix_across_reopen() {
        let tmp = TempDb::new("test-truncate-usage-counts");
        let store = Store::open(&tmp).await.unwrap();
        let ts = intent_core::now_iso();
        let ws = WorkspaceId::new();
        let agent = AgentId::new();
        store
            .insert_workspace(&baseline_test_workspace(&ws, &ts))
            .await
            .unwrap();
        let mut session = baseline_test_session(&agent, &ws, &ts, None);
        session.model = Some("model-a".into());
        store.insert_agent_session(&session).await.unwrap();
        let body = serde_json::json!([{"type":"text","text":"message"}]);
        let spoofed = serde_json::json!({"fromAgentId":"untrusted"});
        for model in ["model-a", "model-b"] {
            store
                .set_agent_session_model(&ws, &agent, model, None, &ts)
                .await
                .unwrap();
            for (suffix, role, origin) in [
                ("human", "user", UsageMessageOrigin::Human),
                ("assistant", "assistant", UsageMessageOrigin::Agent),
                ("agent", "user", UsageMessageOrigin::Agent),
                ("excluded", "user", UsageMessageOrigin::Excluded),
            ] {
                store
                    .append_agent_message_with_provenance(
                        &agent,
                        &format!("{model}-{suffix}"),
                        role,
                        &body,
                        Some(&spoofed),
                        &ts,
                        origin,
                    )
                    .await
                    .unwrap();
            }
            store
                .set_agent_session_token_usage(
                    &ws,
                    &agent,
                    &TokenUsageTotals {
                        input_tokens: if model == "model-a" { 100 } else { 150 },
                        cost: Some(UsageCost {
                            amount: if model == "model-a" { 1.0 } else { 1.5 },
                            currency: "USD".into(),
                        }),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        let before = store.get_workspace_agent_usage_data(&ws).await.unwrap();
        // Force a failure after count subtraction: both it and the deletion
        // must roll back as one transaction.
        sqlx::query("CREATE TRIGGER reject_truncate BEFORE DELETE ON agent_message BEGIN SELECT RAISE(ABORT, 'test rollback'); END")
            .execute(store.write_pool()).await.unwrap();
        assert!(store.truncate_agent_messages_from(&agent, 4).await.is_err());
        let rolled_back = store.get_workspace_agent_usage_data(&ws).await.unwrap();
        for cell in &rolled_back[0].5 {
            assert_eq!((cell.human_messages, cell.agent_messages), (1, 2));
        }
        assert_eq!(
            store.get_agent_messages(&agent, None).await.unwrap().len(),
            8
        );
        sqlx::query("DROP TRIGGER reject_truncate")
            .execute(store.write_pool())
            .await
            .unwrap();
        assert_eq!(
            store.truncate_agent_messages_from(&agent, 4).await.unwrap(),
            4
        );
        assert_eq!(
            store.truncate_agent_messages_from(&agent, 4).await.unwrap(),
            0
        );
        store.close().await;
        let reopened = Store::open(&tmp).await.unwrap();
        let rows = reopened.get_workspace_agent_usage_data(&ws).await.unwrap();
        assert_eq!(rows[0].5.len(), 2);
        assert_eq!(
            (rows[0].5[0].human_messages, rows[0].5[0].agent_messages),
            (1, 2)
        );
        assert_eq!(
            (rows[0].5[1].human_messages, rows[0].5[1].agent_messages),
            (0, 0)
        );
        for (after, before) in rows[0].5.iter().zip(&before[0].5) {
            assert_eq!(
                after.reported_totals, before.reported_totals,
                "edits keep historical spend"
            );
        }
        let kept = reopened.get_agent_messages(&agent, None).await.unwrap();
        assert_eq!(kept.len(), 4);
        assert_eq!(kept[2].id, "model-a-agent");
        assert_eq!(kept[3].id, "model-a-excluded");
        assert_eq!(
            reopened
                .truncate_agent_messages_from(&agent, 0)
                .await
                .unwrap(),
            4
        );
        let rows = reopened.get_workspace_agent_usage_data(&ws).await.unwrap();
        assert!(rows[0]
            .5
            .iter()
            .all(|c| c.human_messages == 0 && c.agent_messages == 0));
        assert_eq!(rows[0].5[0].reported_totals.input_tokens, 100);
        assert_eq!(rows[0].5[1].reported_totals.input_tokens, 50);
    }

    #[tokio::test]
    async fn next_snapshot_seeds_a_missing_legacy_usage_cell_before_its_delta() {
        let tmp = TempDb::new("test-legacy-usage-cell-seed");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = intent_core::now_iso();
        let ws_id = WorkspaceId("ws-legacy-cell".to_string());
        let agent_id = AgentId("agent-legacy-cell".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        store
            .set_agent_session_token_usage(
                &ws_id,
                &agent_id,
                &TokenUsageTotals {
                    input_tokens: 70,
                    ..Default::default()
                },
            )
            .await
            .expect("persist legacy snapshot");
        sqlx::query("DELETE FROM agent_usage_cell WHERE agent_id=?")
            .bind(&agent_id.0)
            .execute(store.write_pool())
            .await
            .expect("simulate archive without cells");
        store
            .set_agent_session_token_usage(
                &ws_id,
                &agent_id,
                &TokenUsageTotals {
                    input_tokens: 100,
                    ..Default::default()
                },
            )
            .await
            .expect("continue imported session");

        let rows = store.get_workspace_agent_usage_data(&ws_id).await.unwrap();
        assert_eq!(rows[0].2.as_ref().unwrap().input_tokens, 100);
        assert_eq!(rows[0].5.len(), 1);
        assert_eq!(rows[0].5[0].model, "opus-4.8");
        assert_eq!(rows[0].5[0].reported_totals.input_tokens, 100);
    }

    #[tokio::test]
    async fn cumulative_cost_currency_change_replaces_prior_contribution() {
        use intent_core::{now_iso, UsageCost};

        let tmp = TempDb::new("test-cost-currency-replace");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-cost-currency".to_string());
        let agent_id = AgentId("agent-cost-currency".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        for (amount, currency) in [(20.0, "USD"), (10.0, "EUR")] {
            store
                .set_agent_session_token_usage(
                    &ws_id,
                    &agent_id,
                    &TokenUsageTotals {
                        cost: Some(UsageCost {
                            amount,
                            currency: currency.to_string(),
                        }),
                        ..Default::default()
                    },
                )
                .await
                .expect("replace cumulative snapshot");
        }

        let rows = store.get_workspace_agent_usage_data(&ws_id).await.unwrap();
        assert_eq!(
            rows[0].5[0].reported_totals.cost,
            Some(UsageCost {
                amount: 10.0,
                currency: "EUR".to_string(),
            })
        );
    }

    #[tokio::test]
    async fn usage_cells_keep_trusted_origins_and_model_provenance() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-cross-filter".to_string());
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .unwrap();
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.model = Some("model-a".to_string());
        store.insert_agent_session(&session).await.unwrap();

        let body = serde_json::json!([{"type":"text","text":"message"}]);
        let spoofed = serde_json::json!({"fromAgentId":"agent-spoof"});
        store
            .append_agent_message_with_provenance(
                &agent_id,
                "human",
                "user",
                &body,
                Some(&spoofed),
                &ts,
                UsageMessageOrigin::Human,
            )
            .await
            .unwrap();
        store
            .append_agent_message_with_provenance(
                &agent_id,
                "agent",
                "user",
                &body,
                None,
                &ts,
                UsageMessageOrigin::Agent,
            )
            .await
            .unwrap();
        store
            .append_agent_message_with_provenance(
                &agent_id,
                "excluded",
                "user",
                &body,
                None,
                &ts,
                UsageMessageOrigin::Excluded,
            )
            .await
            .unwrap();
        store
            .append_agent_message(&agent_id, "assistant", &body, &ts)
            .await
            .unwrap();
        store
            .set_agent_session_token_usage(
                &ws_id,
                &agent_id,
                &TokenUsageTotals {
                    input_tokens: 100,
                    cost: Some(intent_core::UsageCost {
                        amount: 1.0,
                        currency: "USD".to_string(),
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        store
            .set_agent_session_model(&ws_id, &agent_id, "model-b", None, &now_iso())
            .await
            .unwrap();
        store
            .append_agent_message(&agent_id, "user", &body, &ts)
            .await
            .unwrap();
        store
            .set_agent_session_token_usage(
                &ws_id,
                &agent_id,
                &TokenUsageTotals {
                    input_tokens: 150,
                    cost: Some(intent_core::UsageCost {
                        amount: 1.5,
                        currency: "USD".to_string(),
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let messages = store.get_agent_messages(&agent_id, None).await.unwrap();
        let replacements = messages
            .iter()
            .map(|message| ReplaceMessage {
                role: &message.role,
                content: &message.content,
                metadata: message.metadata.as_ref(),
                created_at: &message.created_at,
            })
            .collect::<Vec<_>>();
        store
            .replace_agent_messages(&agent_id, &replacements)
            .await
            .unwrap();

        let rows = store.get_workspace_agent_usage_data(&ws_id).await.unwrap();
        assert_eq!(rows[0].5.len(), 2);
        assert_eq!(rows[0].5[0].model, "model-a");
        assert_eq!(
            (rows[0].5[0].human_messages, rows[0].5[0].agent_messages),
            (1, 2)
        );
        assert_eq!(rows[0].5[0].reported_totals.input_tokens, 100);
        assert!(
            (rows[0].5[0].reported_totals.cost.as_ref().unwrap().amount - 1.0).abs() < f64::EPSILON
        );
        assert_eq!(rows[0].5[1].model, "model-b");
        assert_eq!(
            (rows[0].5[1].human_messages, rows[0].5[1].agent_messages),
            (1, 0)
        );
        assert_eq!(rows[0].5[1].reported_totals.input_tokens, 50);
        assert!(
            (rows[0].5[1].reported_totals.cost.as_ref().unwrap().amount - 0.5).abs() < f64::EPSILON
        );
    }

    #[tokio::test]
    async fn replacement_preserves_shifted_survivor_origins_and_models() {
        let tmp = TempDb::new("test-shifted-message-provenance");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = intent_core::now_iso();
        let ws_id = WorkspaceId("ws-shifted-provenance".to_string());
        let agent_id = AgentId("agent-shifted-provenance".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .unwrap();
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.model = Some("model-a".to_string());
        store.insert_agent_session(&session).await.unwrap();

        let human = serde_json::json!([{"type":"text","text":"remove me"}]);
        let agent = serde_json::json!([{"type":"text","text":"agent survivor"}]);
        let excluded = serde_json::json!([{"type":"text","text":"excluded survivor"}]);
        for (id, content, origin) in [
            ("human", &human, UsageMessageOrigin::Human),
            ("agent", &agent, UsageMessageOrigin::Agent),
            ("excluded", &excluded, UsageMessageOrigin::Excluded),
        ] {
            store
                .append_agent_message_with_provenance(
                    &agent_id, id, "user", content, None, &ts, origin,
                )
                .await
                .unwrap();
        }
        store
            .set_agent_session_model(&ws_id, &agent_id, "model-b", None, &ts)
            .await
            .unwrap();

        let messages = store.get_agent_messages(&agent_id, None).await.unwrap();
        let replacements = messages[1..]
            .iter()
            .map(|message| ReplaceMessage {
                role: &message.role,
                content: &message.content,
                metadata: message.metadata.as_ref(),
                created_at: &message.created_at,
            })
            .collect::<Vec<_>>();
        store
            .replace_agent_messages(&agent_id, &replacements)
            .await
            .unwrap();

        let provenance = sqlx::query(
            "SELECT usage_model, usage_origin FROM agent_message WHERE agent_id=? ORDER BY seq",
        )
        .bind(&agent_id.0)
        .fetch_all(store.read_pool())
        .await
        .unwrap();
        assert_eq!(provenance[0].get::<String, _>("usage_model"), "model-a");
        assert_eq!(provenance[0].get::<String, _>("usage_origin"), "agent");
        assert_eq!(provenance[1].get::<String, _>("usage_model"), "model-a");
        assert_eq!(provenance[1].get::<String, _>("usage_origin"), "excluded");
        let rows = store.get_workspace_agent_usage_data(&ws_id).await.unwrap();
        let model_a = rows[0]
            .5
            .iter()
            .find(|cell| cell.model == "model-a")
            .unwrap();
        assert_eq!((model_a.human_messages, model_a.agent_messages), (0, 1));
    }

    #[tokio::test]
    async fn legacy_session_import_materializes_message_provenance_once() {
        let tmp = TempDb::new("test-legacy-session-provenance");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = intent_core::now_iso();
        let ws_id = WorkspaceId("ws-legacy-session".to_string());
        let agent_id = AgentId("agent-legacy-session".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .unwrap();
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.model = Some("legacy-model".to_string());
        let contents = [
            serde_json::json!([{"type":"text","text":"human"}]),
            serde_json::json!([{"type":"text","text":"assistant"}]),
            serde_json::json!([{"type":"text","text":"automatic"}]),
            serde_json::json!([{"type":"text","text":"system"}]),
        ];
        let automatic = serde_json::json!({"fromAgentId":"agent-source"});
        let messages = [
            ReplaceMessage {
                role: "user",
                content: &contents[0],
                metadata: None,
                created_at: &ts,
            },
            ReplaceMessage {
                role: "assistant",
                content: &contents[1],
                metadata: None,
                created_at: &ts,
            },
            ReplaceMessage {
                role: "user",
                content: &contents[2],
                metadata: Some(&automatic),
                created_at: &ts,
            },
            ReplaceMessage {
                role: "system",
                content: &contents[3],
                metadata: None,
                created_at: &ts,
            },
        ];
        store
            .insert_agent_session_with_messages(&session, &messages)
            .await
            .unwrap();

        for expected_humans in [1, 2] {
            let rows = store.get_workspace_agent_usage_data(&ws_id).await.unwrap();
            assert_eq!(rows[0].5.len(), 1);
            assert_eq!(rows[0].5[0].model, "legacy-model");
            assert_eq!(
                (rows[0].5[0].human_messages, rows[0].5[0].agent_messages),
                (expected_humans, 2)
            );
            if expected_humans == 1 {
                store
                    .append_agent_message(&agent_id, "user", &contents[0], &ts)
                    .await
                    .unwrap();
            }
        }
        let origins = sqlx::query_scalar::<_, String>(
            "SELECT usage_origin FROM agent_message WHERE agent_id=? ORDER BY seq",
        )
        .bind(&agent_id.0)
        .fetch_all(store.read_pool())
        .await
        .unwrap();
        assert_eq!(origins, ["human", "agent", "agent", "excluded", "human"]);
    }

    /// Minimal workspace literal for the baseline-fold tests below.
    fn baseline_test_workspace(ws_id: &WorkspaceId, ts: &str) -> intent_core::Workspace {
        use intent_core::Workspace;
        Workspace {
            id: ws_id.clone(),
            title: "Test".to_string(),
            branch: "main".to_string(),
            created_at: ts.to_string(),
            updated_at: ts.to_string(),
            ..Default::default()
        }
    }

    /// Minimal session literal for the baseline-fold tests below.
    fn baseline_test_session(
        agent_id: &AgentId,
        ws_id: &WorkspaceId,
        ts: &str,
        acp_session_id: Option<&str>,
    ) -> AgentSession {
        AgentSession {
            id: agent_id.clone(),
            workspace_id: ws_id.clone(),
            acp_session_id: acp_session_id.map(str::to_string),
            name: "Baseline".to_string(),
            model: Some("opus-4.8".to_string()),
            status: AgentStatus::Idle,
            created_at: ts.to_string(),
            updated_at: ts.to_string(),
            ..Default::default()
        }
    }

    /// Write-time thumbnails (0097): appending a message with an oversized
    /// image block persists a thumbnail map on the row, the page-scoped
    /// getter returns it keyed by message id, and text-only / under-budget
    /// rows persist NULL (absent from the getter's map). Legacy rows
    /// (thumbnails column NULL) are simply absent — the slim read then
    /// serves the block with data omitted. The same append stamps the
    /// image block's intrinsic `width`/`height` (v10.7) on the returned
    /// message and on the stored row.
    #[tokio::test]
    async fn append_persists_image_thumbnails_and_page_getter_reads_them() {
        use base64::Engine as _;
        use intent_core::now_iso;

        let tmp = TempDb::new("test-thumbnails");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-thumbs".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-thumbs".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        // A 512x384 noise PNG comfortably exceeds the slim budget.
        let img = image::RgbImage::from_fn(512, 384, |x, y| {
            let v = (x.wrapping_mul(31).wrapping_add(y.wrapping_mul(17)) % 251) as u8;
            image::Rgb([v, v.wrapping_add(97), v.wrapping_add(193)])
        });
        let mut buf = Vec::new();
        image::DynamicImage::ImageRgb8(img)
            .write_to(&mut std::io::Cursor::new(&mut buf), image::ImageFormat::Png)
            .expect("encode test png");
        let data = base64::engine::general_purpose::STANDARD.encode(&buf);

        let with_image = store
            .append_agent_message(
                &agent_id,
                "user",
                &serde_json::json!([
                    { "type": "text", "text": "see screenshot" },
                    { "type": "image", "data": data, "mimeType": "image/png" },
                ]),
                &ts,
            )
            .await
            .expect("append image message");
        assert_eq!(
            with_image.content[1]["width"], 512,
            "{}",
            with_image.content
        );
        assert_eq!(with_image.content[1]["height"], 384);
        assert!(with_image.content[0].get("width").is_none());
        let stored = store
            .get_agent_message_by_id(&agent_id, &with_image.id)
            .await
            .expect("read stored row")
            .expect("row exists");
        assert_eq!(stored.content[1]["width"], 512, "{}", stored.content);
        assert_eq!(stored.content[1]["height"], 384);
        assert_eq!(stored.content[1]["data"], data, "full data intact");
        let text_only = store
            .append_agent_message(
                &agent_id,
                "assistant",
                &serde_json::json!([{ "type": "text", "text": "looks good" }]),
                &ts,
            )
            .await
            .expect("append text message");

        let ids = vec![with_image.id.clone(), text_only.id.clone()];
        let thumbs = store
            .get_agent_message_thumbnails(&agent_id, &ids)
            .await
            .expect("read thumbnails");
        let entry = thumbs
            .get(&with_image.id)
            .expect("image row has a persisted thumbnail map");
        let thumb = entry.get("0").expect("keyed by image ordinal");
        assert!(thumb
            .get("data")
            .and_then(serde_json::Value::as_str)
            .is_some());
        assert!(
            !thumbs.contains_key(&text_only.id),
            "text-only row persists NULL and is absent from the map"
        );
        assert!(
            store
                .get_agent_message_thumbnails(&agent_id, &[])
                .await
                .expect("empty read")
                .is_empty(),
            "empty id list short-circuits"
        );
    }

    /// Legacy transfer/replace path (pre-v10.7 slim shape): a
    /// `dataIsThumbnail: true` image block WITHOUT `width`/`height` re-persisted
    /// via `replace_agent_messages` must stay dimensionless — its `data` is the
    /// downscaled thumbnail, so decoding it would record the thumbnail's size
    /// as the original's. A sibling full image block in the same replaced
    /// message is still stamped, and a slim block that already carries the
    /// original dimensions keeps them.
    #[tokio::test]
    async fn replace_leaves_legacy_thumbnail_blocks_unstamped() {
        use base64::Engine as _;
        use intent_core::now_iso;

        fn noise_png(w: u32, h: u32) -> String {
            let img = image::RgbImage::from_fn(w, h, |x, y| {
                let v = (x.wrapping_mul(31).wrapping_add(y.wrapping_mul(17)) % 251) as u8;
                image::Rgb([v, v.wrapping_add(97), v.wrapping_add(193)])
            });
            let mut buf = Vec::new();
            image::DynamicImage::ImageRgb8(img)
                .write_to(&mut std::io::Cursor::new(&mut buf), image::ImageFormat::Png)
                .expect("encode test png");
            base64::engine::general_purpose::STANDARD.encode(&buf)
        }

        let tmp = TempDb::new("test-legacy-thumb-replace");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-legacy-thumb".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-legacy-thumb".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");
        store
            .append_agent_message(
                &agent_id,
                "user",
                &serde_json::json!([{ "type": "text", "text": "placeholder" }]),
                &ts,
            )
            .await
            .expect("append placeholder");

        let thumb = noise_png(8, 8);
        let full = noise_png(16, 4);
        let legacy = serde_json::json!({
            "type": "image", "data": thumb, "mimeType": "image/png",
            "dataIsThumbnail": true, "dataTruncated": true, "dataBytes": 123_456,
        });
        let stamped_slim = serde_json::json!({
            "type": "image", "data": thumb, "mimeType": "image/png",
            "dataIsThumbnail": true, "width": 1024, "height": 768,
        });
        let content = serde_json::json!([
            legacy.clone(),
            { "type": "image", "data": full, "mimeType": "image/png" },
            stamped_slim.clone(),
        ]);
        let swapped = store
            .replace_agent_messages(
                &agent_id,
                &[ReplaceMessage {
                    role: "user",
                    content: &content,
                    metadata: None,
                    created_at: &ts,
                }],
            )
            .await
            .expect("replace");
        assert_eq!(swapped.len(), 1);
        assert_eq!(
            swapped[0].content[0], legacy,
            "legacy thumbnail block returned unstamped"
        );
        assert_eq!(swapped[0].content[1]["width"], 16);
        assert_eq!(swapped[0].content[1]["height"], 4);
        assert_eq!(swapped[0].content[2], stamped_slim);

        let stored = store
            .get_agent_message_by_id(&agent_id, &swapped[0].id)
            .await
            .expect("read stored row")
            .expect("row exists");
        assert_eq!(
            stored.content[0], legacy,
            "legacy thumbnail block persisted unstamped: {}",
            stored.content
        );
        assert_eq!(stored.content[1]["width"], 16);
        assert_eq!(stored.content[1]["height"], 4);
        assert_eq!(stored.content[2], stamped_slim);
    }

    /// 0108 heavy-payload extraction: an over-threshold `tool_result.output`
    /// / `tool_use.input` body is externalized into `agent_message_payload`
    /// (the stored `content` column carries a `null` placeholder) and every
    /// read path splices it back — callers observe pre-0108 wire shapes.
    /// Under-threshold bodies stay inline with zero side rows. The FTS index
    /// (built from `m.content`) no longer sees externalized text.
    #[tokio::test]
    async fn heavy_payload_extraction_round_trip_and_read_paths() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-payload");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-payload".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-payload".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        let big = format!("payloadtoken {}", "z".repeat(8 * 1024));
        let content = serde_json::json!([
            { "type": "tool_use", "id": "m:0", "name": "bash",
              "input": { "cmd": big.clone() }, "toolCallId": "t1" },
            { "type": "tool_result", "toolCallId": "t1", "output": big.clone() },
            { "type": "text", "text": "smalltextmarker" },
        ]);
        let msg = store
            .append_agent_message(&agent_id, "assistant", &content, &ts)
            .await
            .expect("append heavy message");
        let small = store
            .append_agent_message(
                &agent_id,
                "user",
                &serde_json::json!([
                    { "type": "tool_result", "toolCallId": "t2", "output": "tiny" },
                ]),
                &ts,
            )
            .await
            .expect("append small message");

        // Stored column is slim — each heavy body replaced by the shared
        // slim-projection preview (bounded, here a prefix of the 8 KiB body)
        // plus the serve-time flags — side table has exactly the heavy rows,
        // small message has none.
        let raw: String = sqlx::query_scalar("SELECT content FROM agent_message WHERE id = ?")
            .bind(&msg.id)
            .fetch_one(store.read_pool())
            .await
            .expect("raw content");
        assert!(
            raw.len() < serde_json::to_string(&content).expect("encode").len() / 2,
            "stored content must be bounded, not the full heavy bodies"
        );
        let stored: serde_json::Value = serde_json::from_str(&raw).expect("stored json");
        assert_eq!(stored[0]["inputTruncated"], serde_json::json!(true));
        assert_eq!(
            stored[0]["inputBytes"],
            serde_json::json!(intent_core::slim_body_size(&content[0]["input"]))
        );
        assert!(
            stored[0]["input"]["cmd"]
                .as_str()
                .is_some_and(|p| big.starts_with(p) && p.len() < big.len()),
            "stored input is the bounded slim preview"
        );
        assert_eq!(stored[1]["outputTruncated"], serde_json::json!(true));
        assert_eq!(stored[1]["outputBytes"], serde_json::json!(big.len()));
        assert!(
            stored[1]["output"]
                .as_str()
                .is_some_and(|p| big.starts_with(p) && p.len() < big.len()),
            "stored output is the bounded slim preview"
        );
        // Byte-parity with the serve-time slim projection: slimming the
        // ORIGINAL content produces exactly the stored placeholder blocks.
        {
            let mut served = content.clone();
            if let Some(blocks) = served.as_array_mut() {
                for block in blocks.iter_mut() {
                    for (field, tflag, bflag) in [
                        ("input", "inputTruncated", "inputBytes"),
                        ("output", "outputTruncated", "outputBytes"),
                    ] {
                        drop(intent_core::slim_heavy_body(
                            block,
                            field,
                            tflag,
                            bflag,
                            intent_core::SLIM_PROJECTION_BUDGET_BYTES,
                        ));
                    }
                }
            }
            assert_eq!(
                stored, served,
                "stored placeholder must equal the serve-time slim projection"
            );
        }
        let side_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM agent_message_payload WHERE message_id = ?")
                .bind(&msg.id)
                .fetch_one(store.read_pool())
                .await
                .expect("side count");
        assert_eq!(side_count, 2);
        let small_side: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM agent_message_payload WHERE message_id = ?")
                .bind(&small.id)
                .fetch_one(store.read_pool())
                .await
                .expect("small side count");
        assert_eq!(small_side, 0, "under-threshold bodies stay inline");

        // Every read path hydrates transparently.
        let all = store
            .get_agent_messages(&agent_id, None)
            .await
            .expect("get all");
        assert_eq!(all[0].content, content, "full read hydrates");
        let page = store
            .get_agent_messages_page(&agent_id, 0, 1)
            .await
            .expect("get page");
        assert_eq!(page[0].content, content, "page read hydrates");
        let by_id = store
            .get_agent_message_by_id(&agent_id, &msg.id)
            .await
            .expect("by id")
            .expect("found");
        assert_eq!(by_id.content, content, "by-id read hydrates");
        let last = store
            .get_last_non_system_message(&agent_id)
            .await
            .expect("last")
            .expect("found");
        assert_eq!(last.id, small.id);
        assert_eq!(
            last.content,
            serde_json::json!([
                { "type": "tool_result", "toolCallId": "t2", "output": "tiny" },
            ])
        );

        // FTS: heavy tool bodies remain unindexed — they never were, even
        // inline (`MESSAGE_FTS_TEXT_SQL` extracts `.text` fields only), so
        // externalization causes no search regression. Inline text still is.
        let hits = store
            .search_agent_messages_fts("payloadtoken", None, None, None, None, None)
            .await
            .expect("fts search");
        assert!(hits.is_empty(), "heavy tool bodies are not FTS-indexed");
        let hits = store
            .search_agent_messages_fts("smalltextmarker", None, None, None, None, None)
            .await
            .expect("fts search inline");
        assert_eq!(hits.len(), 1, "inline text remains searchable");
    }

    /// 0108 side rows follow the log's lifecycle: `replace_agent_messages`
    /// cascades the old rows' payloads and re-extracts from the replacement
    /// batch, and the incremental `conversation_bytes` counter (0103 + 0108
    /// triggers) never drifts from a from-scratch recount across append /
    /// replace / delete.
    #[tokio::test]
    async fn heavy_payload_replace_and_stats_stay_coherent() {
        use intent_core::now_iso;

        async fn recount(store: &Store, agent: &AgentId) -> i64 {
            let content_bytes: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(OCTET_LENGTH(content)), 0) FROM agent_message \
                 WHERE agent_id = ?",
            )
            .bind(&agent.0)
            .fetch_one(store.read_pool())
            .await
            .expect("recount content");
            let payload_bytes: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(OCTET_LENGTH(body)), 0) FROM agent_message_payload \
                 WHERE agent_id = ?",
            )
            .bind(&agent.0)
            .fetch_one(store.read_pool())
            .await
            .expect("recount payload");
            content_bytes + payload_bytes
        }
        async fn counter(store: &Store, agent: &AgentId) -> i64 {
            sqlx::query_scalar("SELECT conversation_bytes FROM agent_session WHERE id = ?")
                .bind(&agent.0)
                .fetch_one(store.read_pool())
                .await
                .expect("counter")
        }

        let tmp = TempDb::new("test-payload-replace");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-payload-replace".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-payload-replace".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        let heavy = serde_json::json!([
            { "type": "tool_result", "toolCallId": "t1",
              "output": "q".repeat(10 * 1024) },
        ]);
        store
            .append_agent_message(&agent_id, "assistant", &heavy, &ts)
            .await
            .expect("append heavy");
        assert_eq!(
            counter(&store, &agent_id).await,
            recount(&store, &agent_id).await,
            "append keeps counter in sync"
        );

        let replacement = serde_json::json!([
            { "type": "tool_use", "id": "m:0", "name": "view",
              "input": { "blob": "w".repeat(12 * 1024) }, "toolCallId": "t9" },
        ]);
        let swapped = store
            .replace_agent_messages(
                &agent_id,
                &[ReplaceMessage {
                    role: "assistant",
                    content: &replacement,
                    metadata: None,
                    created_at: &ts,
                }],
            )
            .await
            .expect("replace");
        assert_eq!(swapped.len(), 1);
        let orphans: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM agent_message_payload p \
             WHERE p.agent_id = ? AND p.message_id NOT IN \
               (SELECT id FROM agent_message WHERE agent_id = ?)",
        )
        .bind(&agent_id.0)
        .bind(&agent_id.0)
        .fetch_one(store.read_pool())
        .await
        .expect("orphan count");
        assert_eq!(orphans, 0, "replace cascades old side rows");
        assert_eq!(
            counter(&store, &agent_id).await,
            recount(&store, &agent_id).await,
            "replace keeps counter in sync"
        );
        let hydrated = store
            .get_agent_messages(&agent_id, None)
            .await
            .expect("read after replace");
        assert_eq!(hydrated[0].content, replacement, "replace round-trips");

        store
            .delete_agent_session(&ws_id, &agent_id)
            .await
            .expect("delete session");
        let remaining: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM agent_message_payload WHERE agent_id = ?")
                .bind(&agent_id.0)
                .fetch_one(store.read_pool())
                .await
                .expect("remaining side rows");
        assert_eq!(remaining, 0, "session delete cascades side rows");
    }

    /// `(kind, encoding, body)` of every side row of `message_id`, kind-sorted.
    async fn payload_rows(store: &Store, message_id: &str) -> Vec<(String, String, Vec<u8>)> {
        sqlx::query_as::<_, (String, String, Vec<u8>)>(
            "SELECT kind, encoding, body FROM agent_message_payload \
             WHERE message_id = ? ORDER BY kind",
        )
        .bind(message_id)
        .fetch_all(store.read_pool())
        .await
        .expect("payload rows")
    }

    async fn conversation_bytes_recount(store: &Store, agent: &AgentId) -> i64 {
        sqlx::query_scalar(
            "SELECT (SELECT COALESCE(SUM(OCTET_LENGTH(content)), 0) FROM agent_message \
                     WHERE agent_id = ?1) \
                  + (SELECT COALESCE(SUM(OCTET_LENGTH(body)), 0) FROM agent_message_payload \
                     WHERE agent_id = ?1)",
        )
        .bind(&agent.0)
        .fetch_one(store.read_pool())
        .await
        .expect("recount")
    }

    async fn conversation_bytes_counter(store: &Store, agent: &AgentId) -> i64 {
        sqlx::query_scalar("SELECT conversation_bytes FROM agent_session WHERE id = ?")
            .bind(&agent.0)
            .fetch_one(store.read_pool())
            .await
            .expect("counter")
    }

    /// The retention sweep compacts only full-body rows whose message sorts
    /// before the cutoff: the replay row carries the shared-helper preview
    /// (`{"text", "originalChars"}`), the full row is gone, thumbnails /
    /// newer / 0109-staged rows are untouched, `conversation_bytes` stays
    /// balanced, a re-run converts nothing, and normal hydration ignores the
    /// replay row (the pruned block serves its inline slim preview + flags).
    #[tokio::test]
    async fn compact_tool_payloads_before_converts_only_old_full_rows() {
        use intent_core::replay_preview::{safe_stringify, truncate_marked};

        let tmp = TempDb::new("test-payload-compact");
        let store = Store::open(&tmp).await.expect("create test store");
        let old_ts = "2026-01-01T00:00:00Z";
        let new_ts = "2026-06-01T00:00:00Z";
        let cutoff = "2026-03-01T00:00:00Z";
        let ws_id = WorkspaceId("ws-payload-compact".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, old_ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-payload-compact".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, old_ts, None))
            .await
            .expect("insert session");

        let old_input = serde_json::json!({ "blob": "w".repeat(12 * 1024) });
        let old_output = "q".repeat(10 * 1024);
        let old_content = serde_json::json!([
            { "type": "tool_use", "id": "m:0", "name": "view", "input": old_input,
              "toolCallId": "t1" },
            { "type": "tool_result", "toolCallId": "t1", "output": old_output },
        ]);
        let old = store
            .append_agent_message(&agent_id, "assistant", &old_content, old_ts)
            .await
            .expect("append old");
        sqlx::query(
            "INSERT INTO agent_message_payload \
             (message_id, agent_id, block_ordinal, kind, encoding, body) \
             VALUES (?, ?, -1, 'thumbnails', 'none', X'7B7D')",
        )
        .bind(&old.id)
        .bind(&agent_id.0)
        .execute(store.write_pool())
        .await
        .expect("seed thumbnails row");
        let new_content = serde_json::json!([
            { "type": "tool_result", "toolCallId": "t2", "output": "n".repeat(10 * 1024) },
        ]);
        let new = store
            .append_agent_message(&agent_id, "assistant", &new_content, new_ts)
            .await
            .expect("append new");
        let staged_block = serde_json::json!(
            { "type": "tool_result", "toolCallId": "t3", "output": "s".repeat(10 * 1024) }
        );
        store
            .prestage_agent_message_payload(&agent_id, "staged-1", 0, &staged_block)
            .await
            .expect("prestage")
            .expect("staged block is heavy");
        let staged_before = payload_rows(&store, "staged-1").await;
        let new_before = payload_rows(&store, &new.id).await;
        assert_eq!(new_before.len(), 1);
        assert_eq!(payload_rows(&store, &old.id).await.len(), 3);
        assert_eq!(
            conversation_bytes_counter(&store, &agent_id).await,
            conversation_bytes_recount(&store, &agent_id).await
        );

        let replay_chars = 2_000;
        let compacted = store
            .compact_tool_payloads_before(cutoff, replay_chars)
            .await
            .expect("compact");
        assert_eq!(compacted, 2, "both old full rows compact; nothing else");

        let old_rows = payload_rows(&store, &old.id).await;
        let kinds: Vec<&str> = old_rows.iter().map(|(k, _, _)| k.as_str()).collect();
        assert_eq!(
            kinds,
            vec![
                "thumbnails",
                "tool_result_output_replay",
                "tool_use_input_replay"
            ],
            "full rows replaced by replay rows; thumbnails untouched"
        );
        for (kind, encoding, body) in &old_rows {
            if kind == "thumbnails" {
                continue;
            }
            let decoded =
                crate::message_payload::decode_body(encoding, body).expect("decode replay body");
            let obj = decoded.as_object().expect("replay body is an object");
            assert_eq!(
                obj.len(),
                2,
                "replay body is exactly {{text, originalChars}}"
            );
            let full = if kind == "tool_use_input_replay" {
                safe_stringify(&old_content[0]["input"])
            } else {
                safe_stringify(&old_content[1]["output"])
            };
            let (text, original) = truncate_marked(&full, replay_chars);
            assert_eq!(obj["text"], serde_json::json!(text));
            assert_eq!(
                obj["originalChars"],
                serde_json::json!(original.expect("over cap"))
            );
        }
        assert_eq!(
            payload_rows(&store, &new.id).await,
            new_before,
            "newer row untouched"
        );
        assert_eq!(
            payload_rows(&store, "staged-1").await,
            staged_before,
            "staged row (no message) untouched"
        );
        assert_eq!(
            conversation_bytes_counter(&store, &agent_id).await,
            conversation_bytes_recount(&store, &agent_id).await,
            "delete + insert triggers keep the counter balanced"
        );

        let again = store
            .compact_tool_payloads_before(cutoff, replay_chars)
            .await
            .expect("compact again");
        assert_eq!(again, 0, "idempotent");
        assert_eq!(payload_rows(&store, &old.id).await, old_rows);

        let hydrated = store
            .get_agent_messages(&agent_id, None)
            .await
            .expect("hydrate");
        let stored: String = sqlx::query_scalar("SELECT content FROM agent_message WHERE id = ?")
            .bind(&old.id)
            .fetch_one(store.read_pool())
            .await
            .expect("stored content");
        let stored: serde_json::Value = serde_json::from_str(&stored).expect("stored json");
        assert_eq!(
            hydrated[0].content, stored,
            "hydration ignores replay rows: pruned block serves the stored slim preview"
        );
        assert_eq!(hydrated[0].content[1]["outputTruncated"], true);
        assert!(hydrated[0].content[1]
            .get("outputReplayOriginalChars")
            .is_none());
        assert_eq!(
            hydrated[1].content, new_content,
            "newer message still hydrates"
        );
    }

    /// `get_agent_message_by_id_with_pruned` reports, alongside the hydrated
    /// body, exactly the heavy fields the sweep compacted (a `*_replay` row
    /// with no full row of the same field) and nothing else — and the two
    /// agree: a compacted block is served as its stored preview + flags AND
    /// listed; a retained full row is served in full and NOT listed; a
    /// still-truncated block whose full row is corrupt (the sweep leaves it in
    /// place, hydration serves the stored preview + flags) is NOT listed;
    /// thumbnails rows and legacy messages yield an empty list; an unknown id
    /// or wrong agent yields `None`.
    #[tokio::test]
    async fn pruned_tool_payloads_reports_only_compacted_fields() {
        let tmp = TempDb::new("test-payload-pruned");
        let store = Store::open(&tmp).await.expect("create test store");
        let old_ts = "2026-01-01T00:00:00Z";
        let new_ts = "2026-06-01T00:00:00Z";
        let cutoff = "2026-03-01T00:00:00Z";
        let ws_id = WorkspaceId("ws-payload-pruned".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, old_ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-payload-pruned".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, old_ts, None))
            .await
            .expect("insert session");

        let heavy_result = |call: &str, ch: char| {
            serde_json::json!(
                { "type": "tool_result", "toolCallId": call, "output": ch.to_string().repeat(10 * 1024) }
            )
        };
        let old_content = serde_json::json!([
            { "type": "text", "text": "hello" },
            { "type": "tool_use", "id": "m:1", "name": "view", "toolCallId": "t1",
              "input": { "blob": "w".repeat(12 * 1024) } },
            heavy_result("t1", 'q'),
        ]);
        let old = store
            .append_agent_message(&agent_id, "assistant", &old_content, old_ts)
            .await
            .expect("append old");
        sqlx::query(
            "INSERT INTO agent_message_payload \
             (message_id, agent_id, block_ordinal, kind, encoding, body) \
             VALUES (?, ?, -1, 'thumbnails', 'none', X'7B7D')",
        )
        .bind(&old.id)
        .bind(&agent_id.0)
        .execute(store.write_pool())
        .await
        .expect("seed thumbnails row");
        let corrupt_content = serde_json::json!([heavy_result("t2", 'c')]);
        let corrupt = store
            .append_agent_message(&agent_id, "assistant", &corrupt_content, old_ts)
            .await
            .expect("append corrupt");
        sqlx::query(
            "UPDATE agent_message_payload SET encoding = 'zlib', body = X'DEADBEEF' \
             WHERE message_id = ?",
        )
        .bind(&corrupt.id)
        .execute(store.write_pool())
        .await
        .expect("corrupt full row");
        let retained_content = serde_json::json!([heavy_result("t3", 'n')]);
        let retained = store
            .append_agent_message(&agent_id, "assistant", &retained_content, new_ts)
            .await
            .expect("append retained");
        let legacy_content = serde_json::json!([{ "type": "text", "text": "no side rows" }]);
        let legacy = store
            .append_agent_message(&agent_id, "assistant", &legacy_content, old_ts)
            .await
            .expect("append legacy");

        let read = |id: &str| {
            let store = &store;
            let agent_id = &agent_id;
            let id = id.to_string();
            async move {
                store
                    .get_agent_message_by_id_with_pruned(agent_id, &id)
                    .await
                    .expect("combined read")
            }
        };

        let (before_old, before_pruned) = read(&old.id).await.expect("old exists");
        assert_eq!(
            before_old.content, old_content,
            "before the sweep the combined read hydrates the full body"
        );
        assert!(
            before_pruned.is_empty(),
            "nothing is pruned before the sweep"
        );
        for id in [&corrupt.id, &retained.id, &legacy.id] {
            let (_, pruned) = read(id).await.expect("message exists");
            assert!(pruned.is_empty(), "nothing is pruned before the sweep");
        }

        let compacted = store
            .compact_tool_payloads_before(cutoff, 2_000)
            .await
            .expect("compact");
        assert_eq!(compacted, 2, "the two decodable old full rows compact");

        let (old_msg, old_pruned) = read(&old.id).await.expect("old exists");
        assert_eq!(
            old_pruned,
            vec![
                PrunedToolPayload {
                    block_ordinal: 1,
                    field: PrunedToolField::ToolUseInput,
                },
                PrunedToolPayload {
                    block_ordinal: 2,
                    field: PrunedToolField::ToolResultOutput,
                },
            ],
            "compacted fields, by stored ordinal; the thumbnails row is ignored"
        );
        assert_eq!(old_msg.content[0], old_content[0], "text block untouched");
        assert_eq!(
            old_msg.content[1]["inputTruncated"], true,
            "the compacted input is served as the stored slim preview + flags"
        );
        assert!(old_msg.content[1]["inputBytes"].is_number());
        assert_ne!(old_msg.content[1]["input"], old_content[1]["input"]);
        assert_eq!(
            old_msg.content[2]["outputTruncated"], true,
            "the compacted output is served as the stored slim preview + flags"
        );
        assert!(old_msg.content[2]["outputBytes"].is_number());
        assert_ne!(old_msg.content[2]["output"], old_content[2]["output"]);

        let corrupt_rows = payload_rows(&store, &corrupt.id).await;
        assert_eq!(
            corrupt_rows.len(),
            1,
            "the undecodable full row is left in place"
        );
        assert_eq!(
            corrupt_rows[0].0,
            crate::message_payload::KIND_TOOL_RESULT_OUTPUT
        );
        let (corrupt_msg, corrupt_pruned) = read(&corrupt.id).await.expect("corrupt exists");
        assert!(
            corrupt_pruned.is_empty(),
            "a corrupt full row is not evidence of a prune"
        );
        assert_eq!(
            corrupt_msg.content[0]["outputTruncated"], true,
            "hydration of the corrupt row serves the stored preview + slim flags"
        );

        let (retained_msg, retained_pruned) = read(&retained.id).await.expect("retained exists");
        assert!(
            retained_pruned.is_empty(),
            "a retained full row is not pruned"
        );
        assert_eq!(
            retained_msg.content, retained_content,
            "a retained full row hydrates in full, no flags"
        );

        let (legacy_msg, legacy_pruned) = read(&legacy.id).await.expect("legacy exists");
        assert!(legacy_pruned.is_empty());
        assert_eq!(legacy_msg.content, legacy_content);

        assert!(read("no-such-message").await.is_none());
        assert!(
            store
                .get_agent_message_by_id_with_pruned(&AgentId("someone-else".to_string()), &old.id)
                .await
                .expect("wrong agent read")
                .is_none(),
            "the agent id scopes the lookup"
        );
    }

    /// The replay read emits the replay-preview block contract and is
    /// byte-identical whether a body is still a full row or already a
    /// compacted replay row; a smaller cap re-truncates a stored preview to
    /// exactly what the full body would give; under-cap bodies pass whole.
    #[tokio::test]
    async fn replay_read_is_identical_before_and_after_compaction() {
        use intent_core::replay_preview::{safe_stringify, truncate_marked};

        let tmp = TempDb::new("test-payload-replay-read");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = "2026-01-01T00:00:00Z";
        let ws_id = WorkspaceId("ws-payload-replay".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-payload-replay".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, ts, None))
            .await
            .expect("insert session");

        let input = serde_json::json!({ "path": "a.rs", "blob": "w".repeat(12 * 1024) });
        let output = format!("{}é{}", "q".repeat(5 * 1024), "z".repeat(5 * 1024));
        let content = serde_json::json!([
            { "type": "text", "text": "small text" },
            { "type": "tool_use", "id": "m:1", "name": "view", "input": input,
              "toolCallId": "t1" },
            { "type": "tool_result", "toolCallId": "t1", "output": output },
            { "type": "tool_result", "toolCallId": "t0", "output": "tiny inline output" },
        ]);
        store
            .append_agent_message(&agent_id, "assistant", &content, ts)
            .await
            .expect("append");
        store
            .append_agent_message(&agent_id, "user", &serde_json::json!("hi"), ts)
            .await
            .expect("append user");

        let cap = 2_000;
        let before = store
            .get_agent_messages_for_replay(&agent_id, cap)
            .await
            .expect("replay read before");
        assert_eq!(before.len(), 2);
        let blocks = before[0].content.as_array().expect("blocks");
        assert_eq!(blocks[0], content[0], "non-heavy block untouched");
        assert_eq!(blocks[3], content[3], "inline heavy-field block untouched");
        let input_full = safe_stringify(&content[1]["input"]);
        let (input_text, input_original) = truncate_marked(&input_full, cap);
        assert_eq!(blocks[1]["input"], serde_json::json!(input_text));
        assert_eq!(
            blocks[1]["inputReplayOriginalChars"],
            serde_json::json!(input_original.expect("over cap"))
        );
        assert!(blocks[1].get("inputTruncated").is_none());
        assert!(blocks[1].get("inputBytes").is_none());
        assert_eq!(blocks[1]["name"], "view");
        let output_full = safe_stringify(&content[2]["output"]);
        let (output_text, output_original) = truncate_marked(&output_full, cap);
        assert_eq!(blocks[2]["output"], serde_json::json!(output_text));
        assert_eq!(
            blocks[2]["outputReplayOriginalChars"],
            serde_json::json!(output_original.expect("over cap"))
        );
        assert!(blocks[2].get("outputTruncated").is_none());
        assert_eq!(before[1].content, serde_json::json!("hi"));

        let whole = store
            .get_agent_messages_for_replay(&agent_id, 100_000)
            .await
            .expect("replay read under cap");
        let whole_blocks = whole[0].content.as_array().expect("blocks");
        assert_eq!(whole_blocks[1]["input"], serde_json::json!(input_full));
        assert_eq!(
            whole_blocks[1]["inputReplayOriginalChars"],
            serde_json::json!(input_full.chars().count()),
            "under-cap body: marker is its own char count"
        );

        let compacted = store
            .compact_tool_payloads_before("2026-02-01T00:00:00Z", cap)
            .await
            .expect("compact");
        assert_eq!(compacted, 2);

        let after = store
            .get_agent_messages_for_replay(&agent_id, cap)
            .await
            .expect("replay read after");
        assert_eq!(
            after, before,
            "replay read is byte-identical across compaction"
        );

        let smaller = store
            .get_agent_messages_for_replay(&agent_id, 500)
            .await
            .expect("replay read smaller cap");
        let (small_text, small_original) = truncate_marked(&output_full, 500);
        assert_eq!(
            smaller[0].content[2]["output"],
            serde_json::json!(small_text)
        );
        assert_eq!(
            smaller[0].content[2]["outputReplayOriginalChars"],
            serde_json::json!(small_original.expect("over cap"))
        );
        let larger = store
            .get_agent_messages_for_replay(&agent_id, 100_000)
            .await
            .expect("replay read larger cap");
        assert_eq!(
            larger[0].content[2]["output"],
            serde_json::json!(output_text),
            "a stored preview is never expanded"
        );
        assert_eq!(
            larger[0].content[2]["outputReplayOriginalChars"],
            serde_json::json!(output_original.expect("over cap"))
        );
    }

    /// `truncate_agent_messages_from` (the `agent.editAndRegenerate`
    /// truncation) drops only the suffix: the kept rows keep their ids and
    /// every side row — a retention-compacted `*_replay` preview AND a still
    /// full body alike — so the replay read of a kept message is
    /// byte-identical before and after the edit, the combined
    /// `getMessageBlock` read still reports the prune, the dropped rows'
    /// side rows are cascaded, `conversation_bytes` stays balanced, and the
    /// session preview columns follow the surviving newest rows.
    #[tokio::test]
    async fn truncate_from_keeps_prefix_side_rows_across_compaction() {
        async fn recount(store: &Store, agent: &AgentId) -> i64 {
            let content_bytes: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(OCTET_LENGTH(content)), 0) FROM agent_message \
                 WHERE agent_id = ?",
            )
            .bind(&agent.0)
            .fetch_one(store.read_pool())
            .await
            .expect("recount content");
            let payload_bytes: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(OCTET_LENGTH(body)), 0) FROM agent_message_payload \
                 WHERE agent_id = ?",
            )
            .bind(&agent.0)
            .fetch_one(store.read_pool())
            .await
            .expect("recount payload");
            content_bytes + payload_bytes
        }
        async fn counter(store: &Store, agent: &AgentId) -> i64 {
            sqlx::query_scalar("SELECT conversation_bytes FROM agent_session WHERE id = ?")
                .bind(&agent.0)
                .fetch_one(store.read_pool())
                .await
                .expect("counter")
        }
        async fn kinds(store: &Store, message_id: &str) -> Vec<String> {
            sqlx::query_scalar(
                "SELECT kind FROM agent_message_payload WHERE message_id = ? ORDER BY kind",
            )
            .bind(message_id)
            .fetch_all(store.read_pool())
            .await
            .expect("kinds")
        }

        let tmp = TempDb::new("test-payload-truncate-from");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws_id = WorkspaceId("ws-payload-truncate".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, "2026-01-01T00:00:00Z"))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-payload-truncate".to_string());
        store
            .insert_agent_session(&baseline_test_session(
                &agent_id,
                &ws_id,
                "2026-01-01T00:00:00Z",
                None,
            ))
            .await
            .expect("insert session");

        let heavy = |tag: &str| {
            serde_json::json!([
                { "type": "text", "text": format!("{tag} text") },
                { "type": "tool_use", "id": format!("{tag}:1"), "name": "bash",
                  "input": { "cmd": format!("{tag}-{}", "i".repeat(12 * 1024)) },
                  "toolCallId": tag },
                { "type": "tool_result", "toolCallId": tag,
                  "output": format!("{tag}-{}", "o".repeat(20 * 1024)) },
            ])
        };
        // [u0, old(assistant, back-dated), u1, fresh(assistant), u2, a2]:
        // the edit targets u2, so `old` (compacted) and `fresh` (still full)
        // are both kept; u2 + a2 (heavy, full rows) are dropped.
        let u0 = store
            .append_agent_message(
                &agent_id,
                "user",
                &serde_json::json!([{ "type": "text", "text": "u0" }]),
                "2026-01-01T00:00:00Z",
            )
            .await
            .expect("append u0");
        let old = store
            .append_agent_message(
                &agent_id,
                "assistant",
                &heavy("old"),
                "2026-01-01T00:00:01Z",
            )
            .await
            .expect("append old");
        let u1 = store
            .append_agent_message(
                &agent_id,
                "user",
                &serde_json::json!([{ "type": "text", "text": "u1" }]),
                "2026-03-01T00:00:00Z",
            )
            .await
            .expect("append u1");
        let fresh = store
            .append_agent_message(
                &agent_id,
                "assistant",
                &heavy("fresh"),
                "2026-03-01T00:00:01Z",
            )
            .await
            .expect("append fresh");
        let u2 = store
            .append_agent_message(
                &agent_id,
                "user",
                &serde_json::json!([{ "type": "text", "text": "u2" }]),
                "2026-03-01T00:00:02Z",
            )
            .await
            .expect("append u2");
        let a2 = store
            .append_agent_message(&agent_id, "assistant", &heavy("a2"), "2026-03-01T00:00:03Z")
            .await
            .expect("append a2");

        let cap = 2_000;
        assert_eq!(
            store
                .compact_tool_payloads_before("2026-02-01T00:00:00Z", cap)
                .await
                .expect("compact"),
            2,
            "only the back-dated message is compacted"
        );
        assert_eq!(
            kinds(&store, &old.id).await,
            vec!["tool_result_output_replay", "tool_use_input_replay"]
        );
        assert_eq!(
            kinds(&store, &fresh.id).await,
            vec!["tool_result_output", "tool_use_input"]
        );
        let replay_before = store
            .get_agent_messages_for_replay(&agent_id, cap)
            .await
            .expect("replay before");
        assert_eq!(replay_before.len(), 6);
        let (_, pruned_before) = store
            .get_agent_message_by_id_with_pruned(&agent_id, &old.id)
            .await
            .expect("read old")
            .expect("old exists");
        assert_eq!(pruned_before.len(), 2);
        assert_eq!(
            counter(&store, &agent_id).await,
            recount(&store, &agent_id).await
        );

        // The edit: drop u2 and everything after it.
        let dropped = store
            .truncate_agent_messages_from(&agent_id, u2.seq)
            .await
            .expect("truncate");
        assert_eq!(dropped, 2);

        let after = store
            .get_agent_messages(&agent_id, None)
            .await
            .expect("messages after");
        assert_eq!(
            after.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            vec![
                u0.id.as_str(),
                old.id.as_str(),
                u1.id.as_str(),
                fresh.id.as_str()
            ],
            "kept rows keep their ids"
        );
        assert_eq!(
            after.iter().map(|m| m.seq).collect::<Vec<_>>(),
            vec![u0.seq, old.seq, u1.seq, fresh.seq],
            "kept rows keep their seq"
        );
        assert_eq!(
            kinds(&store, &old.id).await,
            vec!["tool_result_output_replay", "tool_use_input_replay"],
            "compacted message keeps its replay previews"
        );
        assert_eq!(
            kinds(&store, &fresh.id).await,
            vec!["tool_result_output", "tool_use_input"],
            "retained message keeps its full rows"
        );
        assert!(kinds(&store, &u2.id).await.is_empty());
        assert!(
            kinds(&store, &a2.id).await.is_empty(),
            "dropped message's side rows are cascaded"
        );
        assert_eq!(
            after[3].content,
            heavy("fresh"),
            "retained message still hydrates its full body"
        );
        assert_eq!(
            counter(&store, &agent_id).await,
            recount(&store, &agent_id).await,
            "conversation_bytes stays balanced across the truncation"
        );

        let replay_after = store
            .get_agent_messages_for_replay(&agent_id, cap)
            .await
            .expect("replay after");
        assert_eq!(
            replay_after,
            replay_before[..4].to_vec(),
            "replay of the kept prefix is byte-identical to the pre-edit replay"
        );
        let (old_after, pruned_after) = store
            .get_agent_message_by_id_with_pruned(&agent_id, &old.id)
            .await
            .expect("read old after")
            .expect("old still exists");
        assert_eq!(pruned_after, pruned_before, "prune evidence survives");
        assert_eq!(
            old_after.content[2]["outputTruncated"],
            serde_json::json!(true)
        );

        // Session preview columns follow the surviving newest rows.
        let projection = store
            .get_agent_session_message_projection(&agent_id)
            .await
            .expect("projection");
        assert_eq!(projection.message_count, 4);
        assert_eq!(
            projection.last_message_id.as_deref(),
            Some(fresh.id.as_str())
        );
        assert_eq!(projection.last_message_role.as_deref(), Some("assistant"));
        assert_eq!(
            projection.last_user_text_blocks,
            Some(vec!["u1".to_string()]),
            "last user preview follows the kept newest user row"
        );
        assert_eq!(
            projection.last_assistant_text_blocks,
            Some(vec!["fresh text".to_string()])
        );
        assert_eq!(
            projection
                .last_tool_use
                .as_ref()
                .and_then(|p| p["name"].as_str()),
            Some("bash")
        );

        // Truncating to empty clears the previews outright.
        assert_eq!(
            store
                .truncate_agent_messages_from(&agent_id, u0.seq)
                .await
                .expect("truncate to empty"),
            4
        );
        assert!(store
            .get_agent_messages(&agent_id, None)
            .await
            .expect("messages empty")
            .is_empty());
        assert_eq!(counter(&store, &agent_id).await, 0);
        let projection = store
            .get_agent_session_message_projection(&agent_id)
            .await
            .expect("projection");
        assert_eq!(projection, SessionMessageProjection::default());
    }

    /// Seed `count` small `agent_message` rows for `agent_id` in one
    /// transaction, plus one payload side row per message.
    async fn seed_messages_with_payloads(store: &Store, agent_id: &AgentId, count: i64, ts: &str) {
        let mut tx = store.write_pool().begin().await.expect("begin seed");
        for i in 0..count {
            let id = format!("m-{i}");
            sqlx::query(
                "INSERT INTO agent_message (id, agent_id, seq, role, content, created_at) \
                 VALUES (?, ?, ?, 'assistant', '[]', ?)",
            )
            .bind(&id)
            .bind(&agent_id.0)
            .bind(i)
            .bind(ts)
            .execute(&mut *tx)
            .await
            .expect("seed message");
            sqlx::query(
                "INSERT INTO agent_message_payload \
                 (message_id, agent_id, block_ordinal, kind, encoding, body) \
                 VALUES (?, ?, 0, 'tool_result_output', 'none', X'00')",
            )
            .bind(&id)
            .bind(&agent_id.0)
            .execute(&mut *tx)
            .await
            .expect("seed payload");
        }
        tx.commit().await.expect("commit seed");
    }

    async fn count_rows(store: &Store, table: &str, agent_id: &AgentId) -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {table} WHERE agent_id = ?"
        )))
        .bind(&agent_id.0)
        .fetch_one(store.read_pool())
        .await
        .expect("count rows")
    }

    /// intent-hq/intent#3827: deleting a session with a history far larger
    /// than one batch removes every child row — envelope-owned payload rows,
    /// pre-staged orphans (0109), messages, and FTS entries — and the
    /// session itself, while a wrong-workspace delete stays a complete no-op
    /// (children untouched, not just the session row).
    #[tokio::test]
    async fn delete_agent_session_chunked_sweep_removes_large_history() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-chunked-delete");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-chunked-delete".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-chunked-delete".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        // 1_100 messages + 1_100 payload rows: both sweeps need 3 batches.
        seed_messages_with_payloads(&store, &agent_id, 1_100, &ts).await;
        // Pre-staged orphans: payload rows whose envelope never landed.
        for i in 0..7 {
            sqlx::query(
                "INSERT INTO agent_message_payload \
                 (message_id, agent_id, block_ordinal, kind, encoding, body) \
                 VALUES (?, ?, 0, 'tool_use_input', 'none', X'00')",
            )
            .bind(format!("prestaged-{i}"))
            .bind(&agent_id.0)
            .execute(store.write_pool())
            .await
            .expect("seed prestaged orphan");
        }
        assert_eq!(
            count_rows(&store, "agent_message_payload", &agent_id).await,
            1_107
        );

        // Wrong workspace: no-op end to end, children included.
        let other_ws = WorkspaceId("ws-other".to_string());
        let removed = store
            .delete_agent_session(&other_ws, &agent_id)
            .await
            .expect("wrong-workspace delete");
        assert!(!removed, "wrong workspace removes nothing");
        assert_eq!(count_rows(&store, "agent_message", &agent_id).await, 1_100);
        assert_eq!(
            count_rows(&store, "agent_message_payload", &agent_id).await,
            1_107
        );

        let removed = store
            .delete_agent_session(&ws_id, &agent_id)
            .await
            .expect("delete session");
        assert!(removed, "session row removed");
        assert_eq!(count_rows(&store, "agent_message", &agent_id).await, 0);
        assert_eq!(
            count_rows(&store, "agent_message_payload", &agent_id).await,
            0
        );
        let fts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_message_fts")
            .fetch_one(store.read_pool())
            .await
            .expect("fts count");
        assert_eq!(fts, 0, "FTS rows swept via per-row delete trigger");
        let sessions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_session WHERE id = ?")
            .bind(&agent_id.0)
            .fetch_one(store.read_pool())
            .await
            .expect("session count");
        assert_eq!(sessions, 0, "session row gone");
    }

    /// Regression (intent-hq/intent#3827): the pre-sweep never deletes more
    /// than one batch of rows per statement — 1201 rows at batch size 500
    /// take exactly 3 statements — so the write lock is only ever held for
    /// one bounded batch at a time.
    #[tokio::test]
    async fn delete_in_bounded_batches_caps_rows_per_statement() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-bounded-batches");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-bounded".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-bounded".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");
        seed_messages_with_payloads(&store, &agent_id, 1_201, &ts).await;

        let batches = delete_in_bounded_batches(
            store.write_pool(),
            DELETE_PAYLOAD_BATCH_SQL,
            &agent_id.0,
            DELETE_CASCADE_BATCH,
        )
        .await
        .expect("payload sweep");
        assert_eq!(batches, 3, "1201 payload rows / 500 = 3 bounded statements");
        assert_eq!(
            count_rows(&store, "agent_message_payload", &agent_id).await,
            0
        );

        let batches = delete_in_bounded_batches(
            store.write_pool(),
            DELETE_MESSAGE_BATCH_SQL,
            &agent_id.0,
            DELETE_CASCADE_BATCH,
        )
        .await
        .expect("message sweep");
        assert_eq!(batches, 3, "1201 message rows / 500 = 3 bounded statements");
        assert_eq!(count_rows(&store, "agent_message", &agent_id).await, 0);
    }

    /// Legacy fallback: a pre-0108 row (inline heavy body, no side rows)
    /// reads back verbatim — hydration is a no-op driven purely by side-row
    /// presence — and a corrupt side row degrades that block to its stored
    /// slim preview instead of failing the read.
    #[tokio::test]
    async fn heavy_payload_legacy_inline_and_corrupt_row_fallbacks() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-payload-legacy");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-payload-legacy".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-payload-legacy".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        // Legacy row: heavy body written inline, bypassing extraction.
        let legacy_content = serde_json::json!([
            { "type": "tool_result", "toolCallId": "t1",
              "output": "L".repeat(10 * 1024) },
        ]);
        sqlx::query(
            "INSERT INTO agent_message (id, agent_id, seq, role, content, created_at) \
             VALUES ('legacy-1', ?, 0, 'assistant', ?, ?)",
        )
        .bind(&agent_id.0)
        .bind(serde_json::to_string(&legacy_content).expect("encode"))
        .bind(&ts)
        .execute(store.write_pool())
        .await
        .expect("insert legacy row");
        let all = store
            .get_agent_messages(&agent_id, None)
            .await
            .expect("read legacy");
        assert_eq!(all[0].content, legacy_content, "legacy inline reads as-is");

        // Corrupt side row: decode fails, block degrades to the stored slim
        // preview (flags intact) instead of failing the read.
        let corrupt_body = "C".repeat(10 * 1024);
        let corrupt = store
            .append_agent_message(
                &agent_id,
                "assistant",
                &serde_json::json!([
                    { "type": "tool_result", "toolCallId": "t2",
                      "output": corrupt_body.clone() },
                ]),
                &ts,
            )
            .await
            .expect("append extracted");
        sqlx::query(
            "UPDATE agent_message_payload SET encoding = 'zlib', body = X'DEAD' \
             WHERE message_id = ?",
        )
        .bind(&corrupt.id)
        .execute(store.write_pool())
        .await
        .expect("corrupt side row");
        let read = store
            .get_agent_message_by_id(&agent_id, &corrupt.id)
            .await
            .expect("read survives corrupt side row")
            .expect("found");
        assert_eq!(read.content[0]["outputTruncated"], serde_json::json!(true));
        assert!(
            read.content[0]["output"]
                .as_str()
                .is_some_and(|p| corrupt_body.starts_with(p) && p.len() < corrupt_body.len()),
            "corrupt row degrades to the stored slim preview"
        );
    }

    /// 0109 prestage + delta append (intent-hq/intent#3884 part 2): heavy
    /// blocks staged mid-turn are adopted by the finalizing envelope append —
    /// no duplicate rows, hydration byte-identical to a one-shot append, a
    /// balanced `conversation_bytes` counter — staged rows the final content
    /// no longer references are reconciled away, and an in-process abort
    /// deletes its staged rows (guarded against persisted messages).
    #[tokio::test]
    async fn prestaged_payload_append_round_trip_and_reconciliation() {
        use intent_core::now_iso;

        async fn recount(store: &Store, agent: &AgentId) -> i64 {
            let content_bytes: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(OCTET_LENGTH(content)), 0) FROM agent_message \
                 WHERE agent_id = ?",
            )
            .bind(&agent.0)
            .fetch_one(store.read_pool())
            .await
            .expect("recount content");
            let payload_bytes: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(OCTET_LENGTH(body)), 0) FROM agent_message_payload \
                 WHERE agent_id = ?",
            )
            .bind(&agent.0)
            .fetch_one(store.read_pool())
            .await
            .expect("recount payload");
            content_bytes + payload_bytes
        }
        async fn counter(store: &Store, agent: &AgentId) -> i64 {
            sqlx::query_scalar("SELECT conversation_bytes FROM agent_session WHERE id = ?")
                .bind(&agent.0)
                .fetch_one(store.read_pool())
                .await
                .expect("counter")
        }
        async fn side_count(store: &Store, message_id: &str) -> i64 {
            sqlx::query_scalar("SELECT COUNT(*) FROM agent_message_payload WHERE message_id = ?")
                .bind(message_id)
                .fetch_one(store.read_pool())
                .await
                .expect("side count")
        }

        let tmp = TempDb::new("test-payload-prestage");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-prestage".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-prestage".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        let big_in = format!("inputtoken {}", "x".repeat(8 * 1024));
        let big_out = format!("outputtoken {}", "y".repeat(8 * 1024));
        let original = serde_json::json!([
            { "type": "tool_use", "id": "m1:0", "name": "bash",
              "input": { "cmd": big_in }, "toolCallId": "t1" },
            { "type": "tool_result", "toolCallId": "t1", "output": big_out },
            { "type": "text", "text": "small" },
        ]);
        let adopted_id = "msg-prestaged-1";

        // Stage the heavy blocks as they complete mid-turn.
        let slim0 = store
            .prestage_agent_message_payload(&agent_id, adopted_id, 0, &original[0])
            .await
            .expect("prestage block 0")
            .expect("heavy tool_use stages");
        let slim1 = store
            .prestage_agent_message_payload(&agent_id, adopted_id, 1, &original[1])
            .await
            .expect("prestage block 1")
            .expect("heavy tool_result stages");
        assert!(
            store
                .prestage_agent_message_payload(&agent_id, adopted_id, 2, &original[2])
                .await
                .expect("prestage block 2")
                .is_none(),
            "under-threshold block stages nothing"
        );
        // Re-staging the same block (a re-patched result) upserts in place.
        store
            .prestage_agent_message_payload(&agent_id, adopted_id, 1, &original[1])
            .await
            .expect("re-prestage block 1")
            .expect("still stages");
        assert_eq!(side_count(&store, adopted_id).await, 2);
        // Staged rows are invisible until the envelope adopts them.
        assert!(
            store
                .get_agent_messages(&agent_id, None)
                .await
                .expect("read before finalize")
                .is_empty(),
            "no envelope yet — staged rows are invisible"
        );

        // Finalize: append the envelope with the placeholders substituted in.
        let final_content = serde_json::json!([slim0, slim1, original[2].clone()]);
        let msg = store
            .append_agent_message_prestaged(
                &agent_id,
                adopted_id,
                "assistant",
                &final_content,
                None,
                &ts,
            )
            .await
            .expect("prestaged append");
        assert_eq!(
            msg.content, final_content,
            "append echoes content as passed"
        );
        assert_eq!(
            side_count(&store, adopted_id).await,
            2,
            "envelope adopts the staged rows — no duplicates"
        );
        // Hydration restores the heavy bodies, byte-identical to a one-shot
        // append of the pre-extraction content.
        let read = store
            .get_agent_message_by_id(&agent_id, adopted_id)
            .await
            .expect("by id")
            .expect("found");
        assert_eq!(
            read.content, original,
            "hydration restores the heavy bodies"
        );
        assert_eq!(
            counter(&store, &agent_id).await,
            recount(&store, &agent_id).await,
            "prestage + adopt keeps the counter balanced"
        );
        // The 0098 session preview is computed from the PLACEHOLDER content
        // (the appended form), whose `tool_use.input` is already the capped
        // preview: the placeholder's truncation flags must propagate to the
        // column, not be recomputed away because the capped input fits the
        // budget.
        let col = read_tool_use_column(&store, &agent_id)
            .await
            .expect("tool_use column stamped");
        assert_eq!(col["name"], serde_json::json!("bash"));
        assert_eq!(
            col["inputTruncated"],
            serde_json::json!(true),
            "placeholder truncation flag survives into the session preview"
        );
        assert_eq!(col["inputBytes"], slim0["inputBytes"]);

        // Stale reconciliation: a block staged mid-turn but re-patched below
        // the threshold before finalize — the final content carries it inline,
        // so the staged row is deleted in the finalizing transaction.
        let repatched_id = "msg-prestaged-2";
        let heavy2 = serde_json::json!(
            { "type": "tool_result", "toolCallId": "t2", "output": "z".repeat(9 * 1024) }
        );
        store
            .prestage_agent_message_payload(&agent_id, repatched_id, 0, &heavy2)
            .await
            .expect("prestage msg2")
            .expect("heavy block stages");
        let repatched = serde_json::json!([
            { "type": "tool_result", "toolCallId": "t2", "output": "tiny" },
        ]);
        store
            .append_agent_message_prestaged(
                &agent_id,
                repatched_id,
                "assistant",
                &repatched,
                None,
                &ts,
            )
            .await
            .expect("append repatched");
        assert_eq!(
            side_count(&store, repatched_id).await,
            0,
            "stale staged row reconciled away"
        );
        let read2 = store
            .get_agent_message_by_id(&agent_id, repatched_id)
            .await
            .expect("by id")
            .expect("found");
        assert_eq!(
            read2.content, repatched,
            "inline re-patched block reads as-is"
        );
        assert_eq!(
            counter(&store, &agent_id).await,
            recount(&store, &agent_id).await,
            "stale reconciliation keeps the counter balanced"
        );

        // In-process abort: the envelope will never be appended — the turn
        // deletes its staged rows.
        let aborted_id = "msg-prestaged-3";
        store
            .prestage_agent_message_payload(&agent_id, aborted_id, 0, &heavy2)
            .await
            .expect("prestage msg3")
            .expect("heavy block stages");
        assert_eq!(
            store
                .delete_prestaged_agent_message_payloads(aborted_id)
                .await
                .expect("abort delete"),
            1
        );
        assert_eq!(side_count(&store, aborted_id).await, 0);
        // Guard: a persisted message's payload rows are untouched.
        assert_eq!(
            store
                .delete_prestaged_agent_message_payloads(adopted_id)
                .await
                .expect("guarded delete"),
            0,
            "persisted message's rows are only removed by its delete cascade"
        );
        assert_eq!(side_count(&store, adopted_id).await, 2);
        assert_eq!(
            counter(&store, &agent_id).await,
            recount(&store, &agent_id).await,
            "abort delete keeps the counter balanced"
        );
    }

    /// Rows pre-staged by a turn the daemon died in (envelope never appended)
    /// are reaped at the next [`Store::open_for_daemon`]; adopted rows survive and the
    /// 0109 delete trigger rebalances `conversation_bytes`.
    #[tokio::test]
    async fn prestaged_orphans_reaped_at_owned_startup() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-payload-reap");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-reap".to_string());
        let agent_id = AgentId("agent-reap".to_string());
        let heavy = serde_json::json!(
            { "type": "tool_result", "toolCallId": "t1", "output": "r".repeat(9 * 1024) }
        );
        {
            let store = Store::open_for_daemon(&tmp)
                .await
                .expect("create test store");
            store
                .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
                .await
                .expect("insert workspace");
            store
                .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
                .await
                .expect("insert session");
            // Adopted row: staged, then finalized.
            let slim = store
                .prestage_agent_message_payload(&agent_id, "msg-survivor", 0, &heavy)
                .await
                .expect("prestage survivor")
                .expect("stages");
            store
                .append_agent_message_prestaged(
                    &agent_id,
                    "msg-survivor",
                    "assistant",
                    &serde_json::json!([slim]),
                    None,
                    &ts,
                )
                .await
                .expect("finalize survivor");
            // Orphan: staged by a turn the daemon then died in.
            store
                .prestage_agent_message_payload(&agent_id, "msg-dead-turn", 0, &heavy)
                .await
                .expect("prestage orphan")
                .expect("stages");
            store.close().await;
        }

        let store = Store::open_for_daemon(&tmp).await.expect("reopen");
        let orphan_rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM agent_message_payload WHERE message_id = 'msg-dead-turn'",
        )
        .fetch_one(store.read_pool())
        .await
        .expect("orphan rows");
        assert_eq!(
            orphan_rows, 0,
            "orphaned staged rows reaped at owned daemon startup"
        );
        let survivor_rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM agent_message_payload WHERE message_id = 'msg-survivor'",
        )
        .fetch_one(store.read_pool())
        .await
        .expect("survivor rows");
        assert_eq!(survivor_rows, 1, "adopted rows survive the sweep");
        let hydrated = store
            .get_agent_message_by_id(&agent_id, "msg-survivor")
            .await
            .expect("by id")
            .expect("found");
        assert_eq!(
            hydrated.content,
            serde_json::json!([heavy]),
            "survivor hydrates after the sweep"
        );
        let counter: i64 =
            sqlx::query_scalar("SELECT conversation_bytes FROM agent_session WHERE id = ?")
                .bind(&agent_id.0)
                .fetch_one(store.read_pool())
                .await
                .expect("counter");
        let content_bytes: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(OCTET_LENGTH(content)), 0) FROM agent_message WHERE agent_id = ?",
        )
        .bind(&agent_id.0)
        .fetch_one(store.read_pool())
        .await
        .expect("content bytes");
        let payload_bytes: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(OCTET_LENGTH(body)), 0) FROM agent_message_payload \
             WHERE agent_id = ?",
        )
        .bind(&agent_id.0)
        .fetch_one(store.read_pool())
        .await
        .expect("payload bytes");
        assert_eq!(
            counter,
            content_bytes + payload_bytes,
            "reap's delete trigger rebalances conversation_bytes"
        );
    }

    /// 0108 thumbnails storage: a new oversized-image append lands its
    /// thumbnail map in `agent_message_payload` (legacy `thumbnails` column
    /// stays NULL), while a legacy row with only the 0097 column still
    /// serves through the same getter.
    #[tokio::test]
    async fn thumbnails_ride_side_table_with_legacy_column_fallback() {
        use base64::Engine as _;
        use intent_core::now_iso;

        let tmp = TempDb::new("test-payload-thumbs");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-payload-thumbs".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-payload-thumbs".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        let img = image::RgbImage::from_fn(512, 384, |x, y| {
            let v = (x.wrapping_mul(31).wrapping_add(y.wrapping_mul(17)) % 251) as u8;
            image::Rgb([v, v.wrapping_add(97), v.wrapping_add(193)])
        });
        let mut buf = Vec::new();
        image::DynamicImage::ImageRgb8(img)
            .write_to(&mut std::io::Cursor::new(&mut buf), image::ImageFormat::Png)
            .expect("encode test png");
        let data = base64::engine::general_purpose::STANDARD.encode(&buf);
        let new_row = store
            .append_agent_message(
                &agent_id,
                "user",
                &serde_json::json!([
                    { "type": "image", "data": data, "mimeType": "image/png" },
                ]),
                &ts,
            )
            .await
            .expect("append image message");

        let legacy_col: Option<String> =
            sqlx::query_scalar("SELECT thumbnails FROM agent_message WHERE id = ?")
                .bind(&new_row.id)
                .fetch_one(store.read_pool())
                .await
                .expect("legacy column");
        assert!(
            legacy_col.is_none(),
            "new writes leave the 0097 column NULL"
        );
        let side_kind: String =
            sqlx::query_scalar("SELECT kind FROM agent_message_payload WHERE message_id = ?")
                .bind(&new_row.id)
                .fetch_one(store.read_pool())
                .await
                .expect("side row");
        assert_eq!(side_kind, "thumbnails");

        // Legacy row: 0097 column only.
        sqlx::query(
            "INSERT INTO agent_message (id, agent_id, seq, role, content, created_at, thumbnails) \
             VALUES ('legacy-thumb', ?, 99, 'user', '[]', ?, ?)",
        )
        .bind(&agent_id.0)
        .bind(&ts)
        .bind(r#"{"0":{"data":"legacyb64","mimeType":"image/png"}}"#)
        .execute(store.write_pool())
        .await
        .expect("insert legacy thumb row");

        let ids = vec![new_row.id.clone(), "legacy-thumb".to_string()];
        let thumbs = store
            .get_agent_message_thumbnails(&agent_id, &ids)
            .await
            .expect("read thumbnails");
        assert!(
            thumbs.get(&new_row.id).and_then(|m| m.get("0")).is_some(),
            "side-table map served"
        );
        assert_eq!(
            thumbs["legacy-thumb"]["0"]["data"],
            serde_json::json!("legacyb64"),
            "legacy 0097 column still served"
        );

        // Full read of the image message is NOT affected by thumbnail side
        // rows (kind = 'thumbnails' is excluded from hydration).
        let read = store
            .get_agent_message_by_id(&agent_id, &new_row.id)
            .await
            .expect("read image row")
            .expect("found");
        assert_eq!(
            read.content[0]["data"].as_str().map(str::len),
            Some(data.len())
        );
    }

    /// The CAS-swap branch of `replace_acp_session_id` folds the current
    /// snapshot into `token_usage_baseline`, clears the snapshot, and swaps
    /// the id (monorepo#737); a second recreate accumulates onto the existing
    /// baseline, and a recreate with no snapshot leaves the baseline as-is.
    #[tokio::test]
    async fn replace_acp_session_id_folds_snapshot_into_baseline() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-baseline".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(
                &agent_id,
                &ws_id,
                &ts,
                Some("acp-1"),
            ))
            .await
            .expect("insert");
        let snap1 = TokenUsageTotals {
            input_tokens: 100,
            output_tokens: 40,
            cache_read_tokens: 20,
            cache_creation_tokens: 5,
            thought_tokens: 0,
            cost: None,
        };
        store
            .set_agent_session_token_usage(&ws_id, &agent_id, &snap1)
            .await
            .expect("set snapshot");

        // Recreate #1: id swaps, snapshot folds into the (previously NULL)
        // baseline, snapshot clears.
        let canonical = store
            .replace_acp_session_id(&ws_id, &agent_id, "acp-1", "acp-2")
            .await
            .expect("swap");
        assert_eq!(canonical, "acp-2");
        let sess = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(sess.acp_session_id.as_deref(), Some("acp-2"));
        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        assert!(rows[0].2.is_none(), "snapshot cleared on swap");
        assert_eq!(
            rows[0].3.as_ref(),
            Some(&snap1),
            "baseline holds old totals"
        );

        // Recreate #2 with a fresh snapshot: baseline accumulates.
        let snap2 = TokenUsageTotals {
            input_tokens: 10,
            output_tokens: 20,
            cache_read_tokens: 30,
            cache_creation_tokens: 40,
            thought_tokens: 0,
            cost: None,
        };
        store
            .set_agent_session_token_usage(&ws_id, &agent_id, &snap2)
            .await
            .expect("set second snapshot");
        let canonical = store
            .replace_acp_session_id(&ws_id, &agent_id, "acp-2", "acp-3")
            .await
            .expect("second swap");
        assert_eq!(canonical, "acp-3");
        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        assert!(rows[0].2.is_none(), "snapshot cleared again");
        assert_eq!(
            rows[0].3.as_ref(),
            Some(&TokenUsageTotals {
                input_tokens: 110,
                output_tokens: 60,
                cache_read_tokens: 50,
                cache_creation_tokens: 45,
                thought_tokens: 0,
                cost: None,
            }),
            "second recreate accumulates onto the baseline"
        );

        // Recreate #3 with NO snapshot: baseline carries over unchanged.
        let canonical = store
            .replace_acp_session_id(&ws_id, &agent_id, "acp-3", "acp-4")
            .await
            .expect("third swap");
        assert_eq!(canonical, "acp-4");
        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        assert!(rows[0].2.is_none());
        assert_eq!(
            rows[0].3.as_ref().map(|t| t.input_tokens),
            Some(110),
            "no snapshot to fold leaves the baseline unchanged"
        );
    }

    /// The CAS-loss branch (stored id diverged from `expected_old`) writes
    /// nothing: id, snapshot, and baseline are all untouched.
    #[tokio::test]
    async fn replace_acp_session_id_cas_loss_does_not_fold() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-baseline".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(
                &agent_id,
                &ws_id,
                &ts,
                Some("acp-current"),
            ))
            .await
            .expect("insert");
        let snap = TokenUsageTotals {
            input_tokens: 7,
            output_tokens: 8,
            cache_read_tokens: 9,
            cache_creation_tokens: 10,
            thought_tokens: 0,
            cost: None,
        };
        store
            .set_agent_session_token_usage(&ws_id, &agent_id, &snap)
            .await
            .expect("set snapshot");

        let canonical = store
            .replace_acp_session_id(&ws_id, &agent_id, "acp-stale", "acp-x")
            .await
            .expect("cas loss returns canonical id");
        assert_eq!(canonical, "acp-current", "stored id not clobbered");
        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        assert_eq!(rows[0].2.as_ref(), Some(&snap), "snapshot untouched");
        assert!(rows[0].3.is_none(), "baseline untouched on CAS loss");
    }

    /// The nothing-stored branch of `replace_acp_session_id` also writes the
    /// id via the folding helper, while the strict write-once first set
    /// (`set_acp_session_id`) never touches snapshot or baseline.
    #[tokio::test]
    async fn first_set_paths_and_baseline() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-baseline".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let snap = TokenUsageTotals {
            input_tokens: 3,
            output_tokens: 4,
            cache_read_tokens: 5,
            cache_creation_tokens: 6,
            thought_tokens: 0,
            cost: None,
        };

        // Write-once first set: snapshot and baseline stay untouched.
        let first_set = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(&first_set, &ws_id, &ts, None))
            .await
            .expect("insert");
        store
            .set_agent_session_token_usage(&ws_id, &first_set, &snap)
            .await
            .expect("set snapshot");
        store
            .set_acp_session_id(&ws_id, &first_set, "acp-first")
            .await
            .expect("first set");
        let sess = store
            .get_agent_session_with_transcript(&first_set)
            .await
            .expect("get");
        assert_eq!(sess.acp_session_id.as_deref(), Some("acp-first"));

        // Replace with nothing stored: sets the id and folds the snapshot.
        let replace_none = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(&replace_none, &ws_id, &ts, None))
            .await
            .expect("insert");
        store
            .set_agent_session_token_usage(&ws_id, &replace_none, &snap)
            .await
            .expect("set snapshot");
        let canonical = store
            .replace_acp_session_id(&ws_id, &replace_none, "acp-anything", "acp-new")
            .await
            .expect("replace with nothing stored");
        assert_eq!(canonical, "acp-new");

        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        let by_id = |id: &AgentId| rows.iter().find(|r| r.0 == id.0).expect("row");
        let first_row = by_id(&first_set);
        assert_eq!(
            first_row.2.as_ref(),
            Some(&snap),
            "first set keeps snapshot"
        );
        assert!(first_row.3.is_none(), "first set never touches baseline");
        let replace_row = by_id(&replace_none);
        assert!(replace_row.2.is_none(), "replace clears the snapshot");
        assert_eq!(replace_row.3.as_ref(), Some(&snap), "replace folds it");
    }

    /// Malformed stored JSON in `token_usage` / `token_usage_baseline`
    /// decodes to `None` and folds as zero: a malformed snapshot folds
    /// nothing (an existing baseline carries over), and a malformed baseline
    /// is overwritten by the folded (valid-snapshot) totals rather than
    /// preserved.
    #[tokio::test]
    async fn replace_acp_session_id_treats_malformed_json_as_zero() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-baseline".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let snap = TokenUsageTotals {
            input_tokens: 11,
            output_tokens: 22,
            cache_read_tokens: 33,
            cache_creation_tokens: 44,
            thought_tokens: 0,
            cost: None,
        };

        // Malformed snapshot + valid baseline: the fold treats the snapshot
        // as zero, so the baseline carries over unchanged (not dropped).
        let bad_snap = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(
                &bad_snap,
                &ws_id,
                &ts,
                Some("acp-1"),
            ))
            .await
            .expect("insert");
        sqlx::query(
            "UPDATE agent_session SET token_usage='not json', token_usage_baseline=? \
             WHERE id=?",
        )
        .bind(serde_json::to_string(&snap).unwrap())
        .bind(&bad_snap.0)
        .execute(store.write_pool())
        .await
        .expect("inject malformed snapshot");
        let canonical = store
            .replace_acp_session_id(&ws_id, &bad_snap, "acp-1", "acp-2")
            .await
            .expect("swap with malformed snapshot");
        assert_eq!(canonical, "acp-2");

        // Malformed baseline + valid snapshot: the fold treats the baseline
        // as zero and overwrites it with the snapshot totals.
        let bad_base = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(
                &bad_base,
                &ws_id,
                &ts,
                Some("acp-1"),
            ))
            .await
            .expect("insert");
        store
            .set_agent_session_token_usage(&ws_id, &bad_base, &snap)
            .await
            .expect("set snapshot");
        sqlx::query("UPDATE agent_session SET token_usage_baseline='{broken' WHERE id=?")
            .bind(&bad_base.0)
            .execute(store.write_pool())
            .await
            .expect("inject malformed baseline");
        let canonical = store
            .replace_acp_session_id(&ws_id, &bad_base, "acp-1", "acp-2")
            .await
            .expect("swap with malformed baseline");
        assert_eq!(canonical, "acp-2");

        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        let by_id = |id: &AgentId| rows.iter().find(|r| r.0 == id.0).expect("row");
        let bad_snap_row = by_id(&bad_snap);
        assert!(bad_snap_row.2.is_none(), "malformed snapshot cleared");
        assert_eq!(
            bad_snap_row.3.as_ref(),
            Some(&snap),
            "valid baseline carries over when the snapshot is malformed"
        );
        let bad_base_row = by_id(&bad_base);
        assert!(bad_base_row.2.is_none(), "snapshot cleared");
        assert_eq!(
            bad_base_row.3.as_ref(),
            Some(&snap),
            "malformed baseline overwritten by the folded snapshot"
        );
    }

    /// The in-transaction CAS re-check in `write_acp_session_id`: when the
    /// stored id diverges from `expected_old` between the caller's read and
    /// the write transaction, nothing is written — id, snapshot, and baseline
    /// are untouched and the stored canonical id is returned.
    #[tokio::test]
    async fn write_acp_session_id_recheck_loses_cleanly() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-baseline".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(
                &agent_id,
                &ws_id,
                &ts,
                Some("acp-winner"),
            ))
            .await
            .expect("insert");
        let snap = TokenUsageTotals {
            input_tokens: 1,
            output_tokens: 2,
            cache_read_tokens: 3,
            cache_creation_tokens: 4,
            thought_tokens: 0,
            cost: None,
        };
        store
            .set_agent_session_token_usage(&ws_id, &agent_id, &snap)
            .await
            .expect("set snapshot");

        // Simulate a caller whose CAS read saw "acp-stale" before a
        // concurrent recreate stored "acp-winner".
        let canonical = store
            .sqlite()
            .write_acp_session_id(&ws_id, &agent_id, Some("acp-stale"), "acp-loser")
            .await
            .expect("recheck loss returns canonical id");
        assert_eq!(canonical, "acp-winner", "stored id not clobbered");
        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        assert_eq!(rows[0].2.as_ref(), Some(&snap), "snapshot untouched");
        assert!(rows[0].3.is_none(), "baseline untouched on recheck loss");
    }

    /// Post-conversion to raw `BEGIN IMMEDIATE` (monorepo#783): the CAS-loss
    /// early return leaves id, snapshot, and baseline untouched AND leaves no
    /// transaction open on the sole write-pool connection — a subsequent raw
    /// `BEGIN IMMEDIATE` on the write pool succeeds (it would fail with
    /// "cannot start a transaction within a transaction" on a leaked one).
    #[tokio::test]
    async fn write_acp_session_id_cas_loss_leaves_no_open_transaction() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-baseline".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(
                &agent_id,
                &ws_id,
                &ts,
                Some("acp-current"),
            ))
            .await
            .expect("insert");
        let snap = TokenUsageTotals {
            input_tokens: 5,
            output_tokens: 6,
            cache_read_tokens: 7,
            cache_creation_tokens: 8,
            thought_tokens: 0,
            cost: None,
        };
        store
            .set_agent_session_token_usage(&ws_id, &agent_id, &snap)
            .await
            .expect("set snapshot");

        let canonical = store
            .sqlite()
            .write_acp_session_id(&ws_id, &agent_id, Some("acp-stale"), "acp-x")
            .await
            .expect("cas loss returns canonical id");
        assert_eq!(canonical, "acp-current");

        // The write pool has max_connections=1, so this acquires the SAME
        // connection the CAS-loss path used; a leaked open transaction would
        // make BEGIN IMMEDIATE fail here.
        let mut conn = store.write_pool().acquire().await.expect("acquire");
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *conn)
            .await
            .expect("no transaction left open by the CAS-loss path");
        sqlx::query("COMMIT")
            .execute(&mut *conn)
            .await
            .expect("commit probe txn");
        drop(conn);

        let sess = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(sess.acp_session_id.as_deref(), Some("acp-current"));
        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        assert_eq!(rows[0].2.as_ref(), Some(&snap), "snapshot untouched");
        assert!(rows[0].3.is_none(), "baseline untouched on CAS loss");
    }

    #[expect(clippy::similar_names)] // snap(shot)/swap future are both domain terms
    /// Stress loop for the `BEGIN IMMEDIATE` conversion (monorepo#783,
    /// mirroring the #738 verification loop shape): each iteration races
    /// `replace_acp_session_id` (fold + id swap) against a concurrent
    /// write-pool writer (the token-usage recompute) and asserts ZERO
    /// `SQLITE_BUSY` failures — IMMEDIATE mode serializes writers at
    /// `pool.acquire()` instead of racing the DEFERRED lock upgrade.
    ///
    /// Run standalone with:
    /// `cargo test -p intent-store replace_acp_session_id_racing_writer_no_busy -- --nocapture`
    #[tokio::test]
    async fn replace_acp_session_id_racing_writer_no_busy() {
        use intent_core::{now_iso, TokenUsage};

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-baseline".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(
                &agent_id,
                &ws_id,
                &ts,
                Some("acp-0"),
            ))
            .await
            .expect("insert");

        for i in 0..120u64 {
            // A fresh snapshot each round forces the swap to fold.
            let snap = TokenUsageTotals {
                input_tokens: i + 1,
                output_tokens: 1,
                cache_read_tokens: 0,
                cache_creation_tokens: 0,
                thought_tokens: 0,
                cost: None,
            };
            store
                .set_agent_session_token_usage(&ws_id, &agent_id, &snap)
                .await
                .expect("set snapshot");
            let old = format!("acp-{i}");
            let new = format!("acp-{}", i + 1);
            let swap = store.replace_acp_session_id(&ws_id, &agent_id, &old, &new);
            let recompute = store.update_workspace_token_usage(&ws_id, |_, _| {
                Some(TokenUsage {
                    totals: snap.clone(),
                    ..TokenUsage::default()
                })
            });
            let (swapped, recomputed) = tokio::join!(swap, recompute);
            let canonical = swapped.expect("swap must never hit SQLITE_BUSY");
            assert_eq!(canonical, new, "iteration {i} swaps to the fresh id");
            recomputed.expect("recompute must never hit SQLITE_BUSY");
        }

        // 120 folds of (i+1)/1 input/output accumulated into the baseline.
        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        assert!(rows[0].2.is_none(), "snapshot cleared by the last fold");
        assert_eq!(
            rows[0].3.as_ref(),
            Some(&TokenUsageTotals {
                input_tokens: (1..=120).sum(),
                output_tokens: 120,
                cache_read_tokens: 0,
                cache_creation_tokens: 0,
                thought_tokens: 0,
                cost: None,
            }),
            "every fold landed exactly once"
        );
    }

    /// Migration 0054 applies cleanly on an existing, populated DB: reverting
    /// it (drop column + forget the version) and reopening the store re-runs
    /// it against rows written under the 0053 schema.
    #[tokio::test]
    async fn token_usage_baseline_migration_applies_on_existing_db() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-baseline".to_string());
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let snap = TokenUsageTotals {
            input_tokens: 1,
            output_tokens: 2,
            cache_read_tokens: 3,
            cache_creation_tokens: 4,
            thought_tokens: 0,
            cost: None,
        };
        {
            let store = Store::open(&tmp).await.expect("create test store");
            sqlx::query("DELETE FROM _sqlx_migrations WHERE version = 54")
                .execute(store.write_pool())
                .await
                .expect("forget 0054");
            sqlx::query("ALTER TABLE agent_session DROP COLUMN token_usage_baseline")
                .execute(store.write_pool())
                .await
                .expect("drop baseline column");
            store
                .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
                .await
                .expect("insert workspace");
            store
                .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
                .await
                .expect("insert");
            sqlx::query("UPDATE agent_session SET token_usage=? WHERE id=?")
                .bind(serde_json::to_string(&snap).expect("encode legacy snapshot"))
                .bind(&agent_id.0)
                .execute(store.write_pool())
                .await
                .expect("write snapshot under legacy schema");
            store.close().await;
        }

        let store = Store::open(&tmp).await.expect("reopen applies 0054");
        let status = store.migration_status().await.expect("status");
        assert!(status.is_current(), "all migrations applied: {status:?}");
        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        assert_eq!(rows[0].2.as_ref(), Some(&snap), "snapshot survives");
        assert!(rows[0].3.is_none(), "baseline NULL for pre-existing rows");
    }

    #[tokio::test]
    async fn last_turn_effort_survives_updates_reopen_and_legacy_migration() {
        use intent_core::now_iso;
        let tmp = TempDb::new("test-agent-effort");
        let ws = WorkspaceId::from("ws-effort");
        let id = AgentId::from("agent-effort");
        let store = Store::open(&tmp).await.unwrap();
        store
            .insert_workspace(&baseline_test_workspace(&ws, &now_iso()))
            .await
            .unwrap();
        let mut session = baseline_test_session(&id, &ws, &now_iso(), None);
        session.reasoning_effort = Some("high".into());
        store.insert_agent_session(&session).await.unwrap();
        assert!(store
            .get_agent_session_last_turn_effort(&ws, &id)
            .await
            .unwrap()
            .is_none());
        let auto = AgentTurnEffort {
            effort: None,
            default_value: "medium".into(),
            provider: "mock".into(),
            model: None,
        };
        store
            .set_agent_session_last_turn_effort(&ws, &id, &auto)
            .await
            .unwrap();
        store.update_agent_session(&ws, &session).await.unwrap();
        assert_eq!(
            store
                .get_agent_session_last_turn_effort(&ws, &id)
                .await
                .unwrap(),
            Some(auto.clone())
        );
        let foreign = WorkspaceId::from("foreign");
        assert!(matches!(
            store
                .get_agent_session_last_turn_effort(&foreign, &id)
                .await,
            Err(Error::NotFound(_))
        ));
        let off = AgentTurnEffort {
            effort: Some("none".into()),
            ..auto.clone()
        };
        store
            .set_agent_session_last_turn_effort(&foreign, &id, &off)
            .await
            .unwrap();
        assert_eq!(
            store
                .get_agent_session_last_turn_effort(&ws, &id)
                .await
                .unwrap(),
            Some(auto)
        );
        store
            .set_agent_session_last_turn_effort(&ws, &id, &off)
            .await
            .unwrap();
        store.close().await;
        let store = Store::open(&tmp).await.unwrap();
        assert_eq!(
            store
                .get_agent_session_last_turn_effort(&ws, &id)
                .await
                .unwrap(),
            Some(off)
        );
        // A pre-feature row has only desired effort, never evidence of use.
        sqlx::query("ALTER TABLE agent_session DROP COLUMN last_turn_effort")
            .execute(store.write_pool())
            .await
            .unwrap();
        sqlx::query("DELETE FROM _sqlx_migrations WHERE version = 132")
            .execute(store.write_pool())
            .await
            .unwrap();
        store.close().await;
        let store = Store::open(&tmp).await.unwrap();
        assert!(store
            .get_agent_session_last_turn_effort(&ws, &id)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            store
                .get_agent_session_with_transcript(&id)
                .await
                .unwrap()
                .reasoning_effort
                .as_deref(),
            Some("high")
        );
    }

    /// `reasoning_effort` persists across insert → read (full + summary
    /// projections) and clears via `update_agent_session` (PROTOCOL §5.5,
    /// Option B: stored as-is, cleared when absent).
    #[tokio::test]
    async fn reasoning_effort_roundtrip_and_clear() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-effort".to_string());
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.reasoning_effort = Some("high".to_string());
        store.insert_agent_session(&session).await.expect("insert");

        let full = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(full.reasoning_effort.as_deref(), Some("high"));
        let summary = store
            .get_agent_session_summary(&agent_id)
            .await
            .expect("summary");
        assert_eq!(summary.reasoning_effort.as_deref(), Some("high"));

        session.reasoning_effort = None;
        store
            .update_agent_session(&ws_id, &session)
            .await
            .expect("update");
        let cleared = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(cleared.reasoning_effort, None, "cleared on update");
    }

    /// `effort_levels` (PROTOCOL §5.5, Option C) round-trips through insert →
    /// read (full + summary projections), is replaced wholesale by
    /// `set_agent_effort_levels` (change-detecting: `true` on change, `false`
    /// on the identical set), clears to NULL, survives the full-row
    /// `update_agent_session` (which deliberately excludes the column), and
    /// is `NotFound` for an absent session.
    #[tokio::test]
    async fn effort_levels_roundtrip_set_and_clear() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-effort-levels".to_string());
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let levels = vec!["low".to_string(), "medium".to_string(), "high".to_string()];
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.effort_levels = Some(levels.clone());
        store.insert_agent_session(&session).await.expect("insert");

        let full = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(full.effort_levels.as_deref(), Some(levels.as_slice()));
        let summary = store
            .get_agent_session_summary(&agent_id)
            .await
            .expect("summary");
        assert_eq!(summary.effort_levels.as_deref(), Some(levels.as_slice()));

        // The identical set is a no-op (`false`); a different set writes.
        let unchanged = store
            .set_agent_effort_levels(&ws_id, &agent_id, Some(&levels), &now_iso())
            .await
            .expect("set identical");
        assert!(!unchanged, "identical set must not report a change");
        let with_max: Vec<String> = ["low", "medium", "high", "max"].map(String::from).to_vec();
        let changed = store
            .set_agent_effort_levels(&ws_id, &agent_id, Some(&with_max), &now_iso())
            .await
            .expect("set changed");
        assert!(changed, "different set must report a change");
        let read = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(read.effort_levels.as_deref(), Some(with_max.as_slice()));

        // The full-row update excludes the column — a stale in-memory session
        // (still carrying the insert-time levels) must not clobber it.
        store
            .update_agent_session(&ws_id, &session)
            .await
            .expect("full-row update");
        let preserved = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(
            preserved.effort_levels.as_deref(),
            Some(with_max.as_slice()),
            "full-row update must not clobber effort_levels"
        );

        // `None` clears to NULL (`true` — a change), then repeats as a no-op.
        let cleared = store
            .set_agent_effort_levels(&ws_id, &agent_id, None, &now_iso())
            .await
            .expect("clear");
        assert!(cleared, "clearing a present set is a change");
        let read = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(read.effort_levels, None);
        let cleared_again = store
            .set_agent_effort_levels(&ws_id, &agent_id, None, &now_iso())
            .await
            .expect("clear again");
        assert!(!cleared_again, "clearing NULL is a no-op");

        // Absent session → NotFound.
        let missing = AgentId("agent-missing".to_string());
        let err = store
            .set_agent_effort_levels(&ws_id, &missing, Some(&levels), &now_iso())
            .await
            .expect_err("missing session");
        assert!(matches!(err, Error::NotFound(_)), "got {err:?}");
    }

    /// Migration 0080 splits legacy codex `{base}/{effort}` effort-suffixed
    /// model ids into base model + `reasoning_effort`, guarded on codex
    /// evidence (provider column, legacy `codex:` prefix, or known
    /// effort-variant base) AND a known effort suffix — slash-bearing
    /// non-codex ids stay untouched.
    #[tokio::test]
    async fn migration_0080_splits_codex_effort_suffixed_model_ids() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-0080".to_string());
        let mk_id = || AgentId(format!("agent-{}", Uuid::new_v4()));
        // (model, provider, expected model, expected effort after 0080)
        let cases: Vec<(&str, Option<&str>, &str, Option<&str>)> = vec![
            // codex provider evidence → split.
            (
                "gpt-5.3-codex/high",
                Some("codex"),
                "gpt-5.3-codex",
                Some("high"),
            ),
            // codex compound prefix evidence → split. 0080 leaves the raw
            // column at `codex:gpt-5.3-codex`; the 0113 read backstop then
            // strips the compound prefix on read.
            (
                "codex:gpt-5.3-codex/xhigh",
                None,
                "gpt-5.3-codex",
                Some("xhigh"),
            ),
            // known effort-variant base evidence → split.
            (
                "gpt-5.2-codex/medium",
                None,
                "gpt-5.2-codex",
                Some("medium"),
            ),
            // bare codex model: no slash → untouched.
            ("gpt-5.3-codex", Some("codex"), "gpt-5.3-codex", None),
            // HuggingFace-style slash id, suffix not an effort level → untouched.
            (
                "unsloth/Qwen3-32B",
                Some("unsloth"),
                "unsloth/Qwen3-32B",
                None,
            ),
            // effort-shaped suffix but no codex evidence → untouched.
            ("some-org/high", None, "some-org/high", None),
        ];
        let ids: Vec<AgentId> = cases.iter().map(|_| mk_id()).collect();
        {
            let store = Store::open(&tmp).await.expect("create test store");
            store
                .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
                .await
                .expect("insert workspace");
            for (id, (model, provider, _, _)) in ids.iter().zip(&cases) {
                let mut session = baseline_test_session(id, &ws_id, &ts, None);
                session.model = Some(model.to_string());
                session.provider = provider.map(str::to_string);
                store.insert_agent_session(&session).await.expect("insert");
            }
            // Rewind to the pre-0080 schema so the reopen re-runs the
            // migration against these rows (same pattern as the 0054 test).
            sqlx::query("DELETE FROM _sqlx_migrations WHERE version = 80")
                .execute(store.write_pool())
                .await
                .expect("forget 0080");
            sqlx::query("ALTER TABLE agent_session DROP COLUMN reasoning_effort")
                .execute(store.write_pool())
                .await
                .expect("drop reasoning_effort column");
            store.close().await;
        }

        let store = Store::open(&tmp).await.expect("reopen applies 0080");
        for (id, (model, _, expected_model, expected_effort)) in ids.iter().zip(&cases) {
            let session = store
                .get_agent_session_with_transcript(id)
                .await
                .expect("get");
            assert_eq!(
                session.model.as_deref(),
                Some(*expected_model),
                "model after 0080 for legacy {model}"
            );
            assert_eq!(
                session.reasoning_effort.as_deref(),
                *expected_effort,
                "reasoning_effort after 0080 for legacy {model}"
            );
        }
    }

    /// 0210 removes every stored and queued `senderVerified` once: a marker
    /// in a message from before the daemon reserved it could be forged.
    /// Other metadata and rows without JSON metadata are left alone.
    #[tokio::test]
    async fn migration_0210_removes_stored_sender_verified_markers() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-0210".to_string());
        let agent = AgentId("agent-0210".to_string());
        let forged =
            r#"{"type":"lineage_message","fromWorkspaceId":"ws-x","senderVerified":true,"keep":1}"#;
        {
            let store = Store::open(&tmp).await.expect("create test store");
            store
                .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
                .await
                .expect("insert workspace");
            store
                .insert_agent_session(&baseline_test_session(&agent, &ws_id, &ts, None))
                .await
                .expect("insert session");
            for _ in 0..3 {
                store
                    .append_agent_message(&agent, "user", &serde_json::json!([]), &ts)
                    .await
                    .expect("append");
            }
            for (seq, metadata) in [
                (0, Some(forged)),
                (1, Some("not json senderVerified")),
                (2, None),
            ] {
                sqlx::query("UPDATE agent_message SET metadata = ? WHERE agent_id = ? AND seq = ?")
                    .bind(metadata)
                    .bind(&agent.0)
                    .bind(seq)
                    .execute(store.write_pool())
                    .await
                    .expect("seed metadata");
            }
            let payload = format!(r#"{{"content":"hi","messageMetadata":{forged}}}"#);
            sqlx::query(
                "INSERT INTO agent_queue (id, agent_id, position, payload, created_at) \
                 VALUES ('q-0210', ?, 0, ?, ?)",
            )
            .bind(&agent.0)
            .bind(&payload)
            .bind(&ts)
            .execute(store.write_pool())
            .await
            .expect("seed queue");
            sqlx::query("DELETE FROM _sqlx_migrations WHERE version = 210")
                .execute(store.write_pool())
                .await
                .expect("forget 0210");
            store.close().await;
        }

        let store = Store::open(&tmp).await.expect("reopen applies 0210");
        let rows: Vec<(i64, Option<String>)> = sqlx::query_as(
            "SELECT seq, metadata FROM agent_message WHERE agent_id = ? ORDER BY seq",
        )
        .bind(&agent.0)
        .fetch_all(store.write_pool())
        .await
        .expect("read messages");
        let cleaned: serde_json::Value =
            serde_json::from_str(rows[0].1.as_deref().expect("metadata")).expect("json");
        assert!(cleaned.get("senderVerified").is_none(), "{cleaned}");
        assert_eq!(cleaned["keep"], 1);
        assert_eq!(cleaned["type"], "lineage_message");
        assert_eq!(rows[1].1.as_deref(), Some("not json senderVerified"));
        assert_eq!(rows[2].1, None);
        let payload: String =
            sqlx::query_scalar("SELECT payload FROM agent_queue WHERE id = 'q-0210'")
                .fetch_one(store.write_pool())
                .await
                .expect("read queue");
        let payload: serde_json::Value = serde_json::from_str(&payload).expect("json");
        assert!(
            payload["messageMetadata"].get("senderVerified").is_none(),
            "{payload}"
        );
        assert_eq!(payload["messageMetadata"]["keep"], 1);
    }

    /// [`normalize_compound_model`] splits on the first ':' with prefix-wins
    /// precedence, strips malformed leading colons without touching the
    /// provider, normalizes empty remainders to `None`, and passes colon-free
    /// ids through untouched.
    #[test]
    fn normalize_compound_model_splits_leniently() {
        // (model, provider) → (expected model, expected provider)
        type Case<'a> = (
            Option<&'a str>,
            Option<&'a str>,
            Option<&'a str>,
            Option<&'a str>,
        );
        let cases: Vec<Case> = vec![
            (None, Some("anthropic"), None, Some("anthropic")),
            (Some("claude-opus-4"), None, Some("claude-opus-4"), None),
            // Effort-lookalike bare id: no colon → untouched.
            (
                Some("opus[1m]"),
                Some("claude-code"),
                Some("opus[1m]"),
                Some("claude-code"),
            ),
            // Compound: prefix overwrites the provider.
            (
                Some("codex:gpt-5.3-codex"),
                Some("stale"),
                Some("gpt-5.3-codex"),
                Some("codex"),
            ),
            (
                Some("anthropic:claude-opus-4"),
                None,
                Some("claude-opus-4"),
                Some("anthropic"),
            ),
            // First-colon split: the remainder keeps its colons.
            (Some("a:b:c"), None, Some("b:c"), Some("a")),
            // Malformed leading colon(s): no provider information.
            (
                Some(":claude-opus-4"),
                Some("anthropic"),
                Some("claude-opus-4"),
                Some("anthropic"),
            ),
            (Some("::"), Some("anthropic"), None, Some("anthropic")),
            // Empty remainder → None.
            (Some("anthropic:"), None, None, Some("anthropic")),
        ];
        for (model, provider, expected_model, expected_provider) in cases {
            let (got_model, got_provider) =
                normalize_compound_model(model.map(str::to_string), provider.map(str::to_string));
            assert_eq!(
                (got_model.as_deref(), got_provider.as_deref()),
                (expected_model, expected_provider),
                "normalize({model:?}, {provider:?})"
            );
        }
    }

    /// Migration 0113 splits compound `provider:model` ids in `model` (and
    /// the `last_turn_model` pair) on the first ':' — prefix overwrites the
    /// provider, remainder becomes the model — strips malformed leading-colon
    /// ids without touching the provider, and leaves `reasoning_effort`,
    /// `resolved_model`, and colon-free ids untouched. Asserted against the
    /// raw columns so the read backstop cannot mask the migration.
    #[tokio::test]
    async fn migration_0113_splits_compound_session_model_ids() {
        use intent_core::now_iso;

        use uuid::Uuid;
        // (model, provider) → (expected model, expected provider) raw columns.
        type Case<'a> = (&'a str, Option<&'a str>, Option<&'a str>, Option<&'a str>);
        let tmp = TempDb::new("test-agent-repo");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-0113".to_string());
        let mk_id = || AgentId(format!("agent-{}", Uuid::new_v4()));
        let cases: Vec<Case> = vec![
            // Compound, no stored provider → prefix fills it.
            (
                "anthropic:claude-opus-4",
                None,
                Some("claude-opus-4"),
                Some("anthropic"),
            ),
            // Compound with a stale provider → prefix wins.
            (
                "codex:gpt-5.3-codex",
                Some("stale"),
                Some("gpt-5.3-codex"),
                Some("codex"),
            ),
            // Malformed leading colon: stripped, provider untouched.
            (
                ":claude-opus-4",
                Some("anthropic"),
                Some("claude-opus-4"),
                Some("anthropic"),
            ),
            // Empty remainder → NULL model.
            ("anthropic:", None, None, Some("anthropic")),
            // Effort-lookalike bare id: no colon → untouched.
            (
                "opus[1m]",
                Some("claude-code"),
                Some("opus[1m]"),
                Some("claude-code"),
            ),
            // Bare id → untouched.
            (
                "claude-opus-4",
                Some("anthropic"),
                Some("claude-opus-4"),
                Some("anthropic"),
            ),
        ];
        let ids: Vec<AgentId> = cases.iter().map(|_| mk_id()).collect();
        {
            let store = Store::open(&tmp).await.expect("create test store");
            store
                .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
                .await
                .expect("insert workspace");
            for (id, (model, provider, _, _)) in ids.iter().zip(&cases) {
                let mut session = baseline_test_session(id, &ws_id, &ts, None);
                session.model = Some(model.to_string());
                session.provider = provider.map(str::to_string);
                store.insert_agent_session(&session).await.expect("insert");
            }
            // Seed the columns insert doesn't cover on the first row: a
            // compound last-turn pair (split), an effort (untouched — 0113
            // never writes reasoning_effort), and a colon-bearing display
            // identity (untouched — resolved_model is excluded).
            sqlx::query(
                "UPDATE agent_session SET last_turn_model = 'codex:gpt-5.3-codex', \
                 last_turn_provider = 'stale', reasoning_effort = 'high', \
                 resolved_model = 'Display: Opus' WHERE id = ?",
            )
            .bind(&ids[0].0)
            .execute(store.write_pool())
            .await
            .expect("seed aux columns");
            // Rewind the ledger so the reopen re-runs 0113 against these
            // rows (same pattern as the 0080 test; 0113 is pure UPDATE, so
            // there is no DDL to rewind).
            sqlx::query("DELETE FROM _sqlx_migrations WHERE version = 113")
                .execute(store.write_pool())
                .await
                .expect("forget 0113");
            store.close().await;
        }

        let store = Store::open(&tmp).await.expect("reopen applies 0113");
        for (id, (model, _, expected_model, expected_provider)) in ids.iter().zip(&cases) {
            let row = sqlx::query("SELECT model, provider FROM agent_session WHERE id = ?")
                .bind(&id.0)
                .fetch_one(store.write_pool())
                .await
                .expect("raw row");
            assert_eq!(
                row.get::<Option<String>, _>("model").as_deref(),
                *expected_model,
                "raw model after 0113 for legacy {model}"
            );
            assert_eq!(
                row.get::<Option<String>, _>("provider").as_deref(),
                *expected_provider,
                "raw provider after 0113 for legacy {model}"
            );
        }
        let row = sqlx::query(
            "SELECT last_turn_model, last_turn_provider, reasoning_effort, resolved_model \
             FROM agent_session WHERE id = ?",
        )
        .bind(&ids[0].0)
        .fetch_one(store.write_pool())
        .await
        .expect("raw aux row");
        assert_eq!(
            row.get::<Option<String>, _>("last_turn_model").as_deref(),
            Some("gpt-5.3-codex"),
            "last_turn_model split by 0113"
        );
        assert_eq!(
            row.get::<Option<String>, _>("last_turn_provider")
                .as_deref(),
            Some("codex"),
            "last_turn_provider overwritten by the prefix"
        );
        assert_eq!(
            row.get::<Option<String>, _>("reasoning_effort").as_deref(),
            Some("high"),
            "0113 must not touch reasoning_effort"
        );
        assert_eq!(
            row.get::<Option<String>, _>("resolved_model").as_deref(),
            Some("Display: Opus"),
            "0113 must not touch resolved_model"
        );
    }

    /// The read backstop splits a compound id a row the migration never saw
    /// (e.g. written by an older daemon after this build's migrations ran):
    /// session hydration and the last-turn getter never return a compound id.
    #[tokio::test]
    async fn read_backstop_normalizes_compound_model_ids() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-backstop".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.model = Some("anthropic:claude-opus-4".to_string());
        session.provider = Some("stale".to_string());
        store.insert_agent_session(&session).await.expect("insert");

        // Full-row hydration (0113 already ran on the empty table, so only
        // the backstop can split this row).
        let read = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(read.model.as_deref(), Some("claude-opus-4"));
        assert_eq!(read.provider.as_deref(), Some("anthropic"));

        // Summary hydration goes through the same mapping.
        let listed = store
            .list_agent_sessions_with_transcripts(&ws_id)
            .await
            .expect("list")
            .into_iter()
            .find(|s| s.id == agent_id)
            .expect("listed session");
        assert_eq!(listed.model.as_deref(), Some("claude-opus-4"));
        assert_eq!(listed.provider.as_deref(), Some("anthropic"));

        // The last-turn getter applies the same backstop.
        store
            .set_agent_session_last_turn_model(
                &ws_id,
                &agent_id,
                Some("codex:gpt-5.3-codex"),
                "stale",
            )
            .await
            .expect("seed last turn");
        let (last_model, last_provider) = store
            .get_agent_session_last_turn_model(&ws_id, &agent_id)
            .await
            .expect("get last turn");
        assert_eq!(last_model.as_deref(), Some("gpt-5.3-codex"));
        assert_eq!(last_provider.as_deref(), Some("codex"));
    }

    /// The 0113 read backstop also covers the token-usage reads: neither
    /// `get_agent_session_token_usage` nor the workspace usage rollup
    /// (`get_workspace_agent_usage_data`) surfaces a compound id — the stats
    /// model/provider keys are computed from the split pair.
    #[tokio::test]
    async fn read_backstop_normalizes_usage_reads() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-usage-backstop".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.model = Some("anthropic:claude-opus-4".to_string());
        session.provider = Some("stale".to_string());
        store.insert_agent_session(&session).await.expect("insert");

        let (model, _resolved, provider, _snapshot) = store
            .get_agent_session_token_usage(&ws_id, &agent_id)
            .await
            .expect("token usage read");
        assert_eq!(model.as_deref(), Some("claude-opus-4"));
        assert_eq!(provider.as_deref(), Some("anthropic"));

        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage rollup");
        let (_, rollup_model, _, _, _, _, _) = rows
            .into_iter()
            .find(|(id, _, _, _, _, _, _)| *id == agent_id.0)
            .expect("rollup row");
        assert_eq!(rollup_model.as_deref(), Some("claude-opus-4"));
    }

    /// `update_agent_session`'s provider-immutability guard compares against
    /// the NORMALIZED stored identity: a read-modify-update round trip on a
    /// legacy compound row (whose reads surface the split provider) must not
    /// trip "provider is immutable", while an actual provider change still
    /// does.
    #[tokio::test]
    async fn update_session_immutability_guard_normalizes_compound_rows() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-guard-backstop".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, Some("acp-1"));
        session.model = Some("anthropic:claude-opus-4".to_string());
        session.provider = Some("stale".to_string());
        store.insert_agent_session(&session).await.expect("insert");

        // Round trip: reads surface the split identity; persisting it back
        // must pass the guard even though the raw row is still compound.
        let mut read = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(read.provider.as_deref(), Some("anthropic"));
        read.name = "Renamed".to_string();
        store
            .update_agent_session(&ws_id, &read)
            .await
            .expect("round-trip update must not trip the immutability guard");

        // An actual provider change is still rejected.
        read.provider = Some("codex".to_string());
        let err = store
            .update_agent_session(&ws_id, &read)
            .await
            .expect_err("provider change past first use");
        assert!(matches!(err, Error::Internal(_)));
    }

    /// The `set_agent_session_resolved_model` CAS matches the NORMALIZED
    /// stored model: a caller that read a legacy compound row holds the split
    /// model, and its guarded write must land; a genuine mismatch still
    /// fails.
    #[tokio::test]
    async fn resolved_model_cas_normalizes_compound_rows() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-cas-backstop".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.model = Some("anthropic:claude-opus-4".to_string());
        store.insert_agent_session(&session).await.expect("insert");

        // Mismatch still fails (and the raw compound form is NOT a valid
        // expected_model — callers only ever hold split reads).
        let landed = store
            .set_agent_session_resolved_model(&ws_id, &agent_id, Some("sonnet"), Some("Sonnet"))
            .await
            .expect("guarded write");
        assert!(!landed, "mismatched expected_model must not land");

        // The split model read back from the row matches the compound column.
        let landed = store
            .set_agent_session_resolved_model(
                &ws_id,
                &agent_id,
                Some("claude-opus-4"),
                Some("Opus 4"),
            )
            .await
            .expect("guarded write");
        assert!(landed, "normalized expected_model must match compound row");
        let (_, resolved, _, _) = store
            .get_agent_session_token_usage(&ws_id, &agent_id)
            .await
            .expect("read");
        assert_eq!(resolved.as_deref(), Some("Opus 4"));

        // A compound id that normalizes to an empty model matches None.
        let null_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut null_session = baseline_test_session(&null_id, &ws_id, &ts, None);
        null_session.model = Some("anthropic:".to_string());
        store
            .insert_agent_session(&null_session)
            .await
            .expect("insert");
        let landed = store
            .set_agent_session_resolved_model(&ws_id, &null_id, None, Some("Opus 4.8"))
            .await
            .expect("guarded write on empty-remainder model");
        assert!(
            landed,
            "empty remainder normalizes to NULL and matches None"
        );
    }

    #[tokio::test]
    async fn resolved_model_reattributes_current_prompt_provenance() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-resolved-prompt-provenance");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-resolved-prompt".to_string());
        let agent_id = AgentId("agent-resolved-prompt".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.model = Some("default".to_string());
        store
            .insert_agent_session(&session)
            .await
            .expect("insert session");
        let body = serde_json::json!([{"type":"text","text":"initial prompt"}]);
        store
            .append_agent_message_with_provenance(
                &agent_id,
                "initial-prompt",
                "user",
                &body,
                None,
                &ts,
                UsageMessageOrigin::Human,
            )
            .await
            .expect("append prompt before session open");

        assert!(store
            .set_agent_session_resolved_model(
                &ws_id,
                &agent_id,
                Some("default"),
                Some("Claude 3.5 Sonnet"),
            )
            .await
            .expect("persist resolved model"));
        store
            .append_agent_message(&agent_id, "assistant", &body, &ts)
            .await
            .expect("append resolved reply");

        let rows = store.get_workspace_agent_usage_data(&ws_id).await.unwrap();
        assert_eq!(rows[0].5.len(), 1, "raw placeholder cell was pruned");
        assert_eq!(rows[0].5[0].model, "Claude 3.5 Sonnet");
        assert_eq!(
            (rows[0].5[0].human_messages, rows[0].5[0].agent_messages),
            (1, 1)
        );
    }

    /// Hydration-skip matrix (monorepo#738): `get_workspace_agent_usage_data`
    /// hydrates message contents ONLY when both the decoded snapshot and
    /// baseline are absent — snapshot- and/or baseline-backed sessions return
    /// empty `contents`; a malformed-JSON snapshot decodes to `None` and
    /// still hydrates (per-message fallback preserved).
    #[tokio::test]
    async fn usage_data_skips_hydration_for_snapshot_backed_sessions() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-hydration".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let usage_msg = serde_json::json!({ "usage": { "inputTokens": 9, "outputTokens": 1 } });
        let snap = TokenUsageTotals {
            input_tokens: 70,
            output_tokens: 50,
            cache_read_tokens: 30,
            cache_creation_tokens: 4,
            thought_tokens: 0,
            cost: None,
        };

        // Each session gets one message with usage metadata; only the
        // fallback-eligible sessions must surface it.
        let with_snapshot = AgentId(format!("agent-{}", Uuid::new_v4()));
        let with_baseline = AgentId(format!("agent-{}", Uuid::new_v4()));
        let with_neither = AgentId(format!("agent-{}", Uuid::new_v4()));
        let with_malformed = AgentId(format!("agent-{}", Uuid::new_v4()));
        for id in [
            &with_snapshot,
            &with_baseline,
            &with_neither,
            &with_malformed,
        ] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert");
            store
                .append_agent_message(id, "assistant", &usage_msg, &ts)
                .await
                .expect("append message");
        }
        store
            .set_agent_session_token_usage(&ws_id, &with_snapshot, &snap)
            .await
            .expect("set snapshot");
        sqlx::query("UPDATE agent_session SET token_usage_baseline=? WHERE id=?")
            .bind(serde_json::to_string(&snap).unwrap())
            .bind(&with_baseline.0)
            .execute(store.write_pool())
            .await
            .expect("inject baseline");
        sqlx::query("UPDATE agent_session SET token_usage='not json' WHERE id=?")
            .bind(&with_malformed.0)
            .execute(store.write_pool())
            .await
            .expect("inject malformed snapshot");

        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        let by_id = |id: &AgentId| rows.iter().find(|r| r.0 == id.0).expect("row");
        let snap_row = by_id(&with_snapshot);
        assert_eq!(snap_row.2.as_ref(), Some(&snap), "snapshot surfaced");
        assert!(snap_row.4.is_empty(), "snapshot-backed: no hydration");
        let base_row = by_id(&with_baseline);
        assert_eq!(base_row.3.as_ref(), Some(&snap), "baseline surfaced");
        assert!(base_row.4.is_empty(), "baseline-backed: no hydration");
        let neither_row = by_id(&with_neither);
        assert_eq!(
            neither_row.4,
            vec![usage_msg.clone()],
            "both-absent session still reads per-message usage"
        );
        let malformed_row = by_id(&with_malformed);
        assert!(malformed_row.2.is_none(), "malformed snapshot decodes None");
        assert_eq!(
            malformed_row.4,
            vec![usage_msg],
            "malformed snapshot still reads per-message usage (fallback preserved)"
        );

        let fallback_ids = rows
            .iter()
            .filter(|row| !intent_core::token_usage_reported(row.3.as_ref(), row.2.as_ref()))
            .map(|row| row.0.as_str())
            .collect::<Vec<_>>();
        let fetched_ids = sqlx::query(sqlx::AssertSqlSafe(fallback_message_usage_sql()))
            .bind(serde_json::to_string(&fallback_ids).unwrap())
            .fetch_all(store.read_pool())
            .await
            .expect("execute exact fallback projection")
            .into_iter()
            .map(|row| row.get::<String, _>("agent_id"))
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(
            fetched_ids,
            std::collections::HashSet::from([with_neither.0.clone(), with_malformed.0.clone(),]),
            "reported sessions never enter the fallback projection result"
        );
    }

    /// Bounded fallback read (monorepo#1571): a session on the per-message
    /// fallback path — including one whose snapshot is present but carries
    /// zero counters (the cost-only persist shape, which MUST stay on the
    /// fallback) — never materializes message bodies. Only usage objects cross
    /// the boundary, in `seq` order; every shape that `extract_message_usage`
    /// tallies as zero (no usage, a null/scalar `usage` or `_meta.usage`, and
    /// non-JSON content) is dropped instead of erroring the statement. Also
    /// asserts the filter is satisfied from the partial index, since without it
    /// the read would still load and parse every message body.
    #[tokio::test]
    async fn usage_data_fallback_read_projects_usage_without_message_bodies() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-bounded".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");

        // A body large enough that its presence in the row is unmistakable.
        let blob = "x".repeat(64 * 1024);
        let usage_msg = serde_json::json!({
            "text": blob,
            "usage": { "inputTokens": 9, "outputTokens": 1 },
        });
        let meta_usage_msg = serde_json::json!({
            "text": blob,
            "_meta": { "usage": { "cacheReadTokens": 4 } },
        });
        // Non-object usage values all contribute zero counters in
        // `extract_message_usage`, so the read must drop them rather than
        // error or (for the null case, where the present-but-null top-level key
        // shadows `_meta.usage` in Rust) fall through and count 7.
        let null_usage_msg = serde_json::json!({
            "text": blob,
            "usage": serde_json::Value::Null,
            "_meta": { "usage": { "inputTokens": 7 } },
        });
        let scalar_usage_msg = serde_json::json!({ "text": blob, "usage": "legacy" });
        let scalar_meta_usage_msg = serde_json::json!({
            "text": blob,
            "_meta": { "usage": "n/a" },
        });
        // No usage metadata anywhere: pure payload, must not be read at all.
        let plain_msg = serde_json::json!([{ "type": "text", "text": blob }]);

        let cost_only = AgentId(format!("agent-{}", Uuid::new_v4()));
        let never_reported = AgentId(format!("agent-{}", Uuid::new_v4()));
        for id in [&cost_only, &never_reported] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert");
            for msg in [
                &usage_msg,
                &meta_usage_msg,
                &null_usage_msg,
                &scalar_usage_msg,
                &scalar_meta_usage_msg,
                &plain_msg,
            ] {
                store
                    .append_agent_message(id, "assistant", msg, &ts)
                    .await
                    .expect("append message");
            }
            // Non-JSON content cannot arrive through the serde-encoded write
            // paths, but the filter must tolerate it rather than error the
            // whole statement.
            sqlx::query(
                "INSERT INTO agent_message (id, agent_id, seq, role, content, created_at) \
                 VALUES (?, ?, 99, 'assistant', 'not json', ?)",
            )
            .bind(format!("msg-{}", Uuid::new_v4()))
            .bind(&id.0)
            .bind(&ts)
            .execute(store.write_pool())
            .await
            .expect("inject non-JSON content");
        }
        // Cost-only persist shape: zero counters, cost present.
        store
            .set_agent_session_token_usage(
                &ws_id,
                &cost_only,
                &TokenUsageTotals {
                    cost: Some(UsageCost {
                        amount: 0.4,
                        currency: "USD".to_string(),
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect("set cost-only snapshot");

        let rows = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("usage data");
        // Only the two object-usage messages contribute; the null, scalar,
        // scalar-`_meta`, no-usage and non-JSON rows all tally zero in
        // `extract_message_usage` and so are dropped.
        let expected = vec![
            serde_json::json!({ "usage": { "inputTokens": 9, "outputTokens": 1 } }),
            serde_json::json!({ "usage": { "cacheReadTokens": 4 } }),
        ];
        for id in [&cost_only, &never_reported] {
            let row = rows.iter().find(|r| r.0 == id.0).expect("row");
            // Compare/report on the encoded length first so a regression that
            // materializes the 64 KiB bodies does not dump them into the
            // failure output.
            let encoded = serde_json::to_string(&row.4).expect("encode usage");
            assert!(
                !encoded.contains(&blob),
                "no message body materialized for {id} ({} bytes)",
                encoded.len()
            );
            assert_eq!(
                row.4, expected,
                "fallback session {id} surfaces usage objects only, in seq order"
            );
        }

        // The filter must be satisfied from the partial index (migration 0081);
        // a plan that scans agent_message loads and parses every body, which is
        // exactly the cost this read is supposed to avoid.
        let plan_sql = format!("EXPLAIN QUERY PLAN {}", fallback_message_usage_sql());
        let plan: String = sqlx::query(sqlx::AssertSqlSafe(plan_sql.as_str()))
            .bind(serde_json::to_string(&[&cost_only.0]).unwrap())
            .fetch_all(store.read_pool())
            .await
            .expect("query plan")
            .iter()
            .map(|r| r.get::<String, _>("detail"))
            .collect::<Vec<_>>()
            .join("; ");
        assert!(
            plan.contains("idx_agent_message_usage"),
            "fallback read must use the usage partial index, plan was: {plan}"
        );
    }

    /// `update_workspace_token_usage` (monorepo#738): the closure sees the
    /// in-transaction usage rows and stored usage; a `Some` return performs a
    /// SCOPED `token_usage` write (a title changed between reads survives,
    /// activity timestamps are preserved); `None` skips the write; a missing
    /// workspace maps to `NotFound`.
    #[tokio::test]
    async fn update_workspace_token_usage_scoped_write_and_decline() {
        use intent_core::TokenUsage;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = "2026-01-01T00:00:00Z".to_string();
        let ws_id = WorkspaceId("ws-scoped".to_string());
        let mut original = baseline_test_workspace(&ws_id, &ts);
        original.last_activity = Some("2026-01-02T00:00:00Z".to_string());
        store
            .insert_workspace(&original)
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert");
        let snap = TokenUsageTotals {
            input_tokens: 70,
            output_tokens: 50,
            cache_read_tokens: 30,
            cache_creation_tokens: 4,
            thought_tokens: 0,
            cost: None,
        };
        store
            .set_agent_session_token_usage(&ws_id, &agent_id, &snap)
            .await
            .expect("set snapshot");

        // Simulate a title update landing after the recompute's decision
        // point would have read the workspace under the OLD full-row-replace
        // scheme: change the title first, then run the scoped recompute and
        // assert the title survives.
        sqlx::query("UPDATE workspace SET title='Renamed by user' WHERE id=?")
            .bind(&ws_id.0)
            .execute(store.write_pool())
            .await
            .expect("rename");

        let written = store
            .update_workspace_token_usage(&ws_id, |rows, current| {
                assert_eq!(rows.len(), 1, "closure sees the session rows");
                assert_eq!(rows[0].2.as_ref(), Some(&snap), "snapshot visible");
                assert!(current.is_none(), "no stored usage yet");
                Some(TokenUsage {
                    totals: snap.clone(),
                    ..TokenUsage::default()
                })
            })
            .await
            .expect("recompute ok");
        assert_eq!(
            written.as_ref().map(|u| &u.totals),
            Some(&snap),
            "written usage returned"
        );
        let ws = store.get_workspace(&ws_id).await.expect("get");
        assert_eq!(ws.title, "Renamed by user", "scoped write keeps the title");
        assert_eq!(ws.created_at, original.created_at);
        assert_eq!(
            ws.updated_at, original.updated_at,
            "usage bookkeeping must not look like workspace activity"
        );
        assert_eq!(ws.last_activity, original.last_activity);
        assert_eq!(
            ws.token_usage.as_ref().map(|u| &u.totals),
            Some(&snap),
            "token_usage persisted"
        );

        // Closure declines → nothing written, stored usage passed in.
        let declined = store
            .update_workspace_token_usage(&ws_id, |_, current| {
                assert_eq!(
                    current.map(|u| &u.totals),
                    Some(&snap),
                    "stored usage visible on the next recompute"
                );
                None
            })
            .await
            .expect("decline ok");
        assert!(declined.is_none(), "None return skips the write");
        let unchanged = store
            .get_workspace(&ws_id)
            .await
            .expect("get after decline");
        assert_eq!(unchanged.updated_at, original.updated_at);
        assert_eq!(unchanged.last_activity, original.last_activity);
        assert_eq!(unchanged.token_usage, ws.token_usage);

        // Missing workspace → NotFound.
        let missing = WorkspaceId("ws-missing".to_string());
        let err = store
            .update_workspace_token_usage(&missing, |_, _| Some(TokenUsage::default()))
            .await
            .expect_err("missing workspace rejected");
        assert!(matches!(err, Error::NotFound(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn re_interruption_resets_resolution() {
        use intent_core::{now_iso, Workspace};

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let agent_id = AgentId("agent-test".to_string());
        let ws_id = WorkspaceId("ws-test".to_string());

        // Seed workspace
        let ts = now_iso();
        let workspace = Workspace {
            id: ws_id.clone(),
            title: "Test".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts,
            ..Default::default()
        };
        store
            .insert_workspace(&workspace)
            .await
            .expect("insert workspace");

        // Initial interruption
        store
            .insert_interrupted_agent(&agent_id, &ws_id, "active", "2026-01-01T00:00:00Z")
            .await
            .expect("initial insert");

        // Verify the row exists (raw SQL check since get_interrupted_agent requires agent_session)
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM interrupted_agent WHERE agent_id = ? AND resolution = 'pending'",
        )
        .bind(&agent_id.0)
        .fetch_one(store.read_pool())
        .await
        .expect("count");
        assert_eq!(count, 1, "should have one pending row");

        // Resolve it (resumed)
        let updated = store
            .set_interrupted_resolution(&agent_id, "resumed", "2026-01-01T00:01:00Z")
            .await
            .expect("resolve");
        assert!(updated, "should update pending row");

        // Verify no longer pending
        let count2: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM interrupted_agent WHERE agent_id = ? AND resolution = 'pending'",
        )
        .bind(&agent_id.0)
        .fetch_one(store.read_pool())
        .await
        .expect("count after resolve");
        assert_eq!(count2, 0, "resolved row should not be pending");

        // Re-interrupt (daemon crash again, same agent)
        store
            .insert_interrupted_agent(&agent_id, &ws_id, "processing", "2026-01-01T00:02:00Z")
            .await
            .expect("re-interrupt");

        // Verify row is pending again (resolution reset)
        let count3: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM interrupted_agent WHERE agent_id = ? AND resolution = 'pending'",
        )
        .bind(&agent_id.0)
        .fetch_one(store.read_pool())
        .await
        .expect("count after re-interrupt");
        assert_eq!(count3, 1, "re-interrupted row should be pending again");

        // Verify updated fields
        let row: (String, String) = sqlx::query_as(
            "SELECT prev_status, interrupted_at FROM interrupted_agent WHERE agent_id = ?",
        )
        .bind(&agent_id.0)
        .fetch_one(store.read_pool())
        .await
        .expect("fetch row");
        assert_eq!(row.0, "processing");
        assert_eq!(row.1, "2026-01-01T00:02:00Z");

        // Attempt to resolve a non-existent agent
        let unknown_id = AgentId("agent-unknown".to_string());
        let updated2 = store
            .set_interrupted_resolution(&unknown_id, "resumed", "2026-01-01T00:03:00Z")
            .await
            .expect("resolve unknown");
        assert!(!updated2, "resolving unknown agent should return false");
    }

    #[tokio::test]
    async fn double_claim_race() {
        use intent_core::{now_iso, Workspace};

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let agent_id = AgentId("agent-double".to_string());
        let ws_id = WorkspaceId("ws-double".to_string());

        // Seed workspace
        let ts = now_iso();
        let workspace = Workspace {
            id: ws_id.clone(),
            title: "Test".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts,
            ..Default::default()
        };
        store
            .insert_workspace(&workspace)
            .await
            .expect("insert workspace");

        // Interrupt the agent
        store
            .insert_interrupted_agent(&agent_id, &ws_id, "active", "2026-01-01T00:00:00Z")
            .await
            .expect("initial insert");

        // First claim succeeds
        let claim1 = store
            .set_interrupted_resolution(&agent_id, "resumed", "2026-01-01T00:01:00Z")
            .await
            .expect("first claim");
        assert!(claim1, "first claim should succeed");

        // Second concurrent claim fails (row already resolved)
        let claim2 = store
            .set_interrupted_resolution(&agent_id, "resumed", "2026-01-01T00:01:01Z")
            .await
            .expect("second claim");
        assert!(!claim2, "second claim should fail (already resolved)");
    }

    #[tokio::test]
    async fn list_agent_session_summaries_excludes_messages() {
        use intent_core::{now_iso, AgentSession, AgentStatus, Workspace};

        let tmp = TempDb::new("test-summaries");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws_id = WorkspaceId("ws-summaries".to_string());

        // Seed workspace
        let ts = now_iso();
        let workspace = Workspace {
            id: ws_id.clone(),
            title: "Test".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts.clone(),
            ..Default::default()
        };
        store
            .insert_workspace(&workspace)
            .await
            .expect("insert workspace");

        // Insert agent session
        let agent_id = AgentId("agent-summary-test".to_string());
        let system_prompt = "large system prompt".repeat(4096);
        let image_blocks = serde_json::json!([
            {"type": "image", "data": "A".repeat(4096), "mimeType": "image/png"}
        ]);
        let session = AgentSession {
            id: agent_id.clone(),
            workspace_id: ws_id.clone(),
            name: "Test Agent".to_string(),
            status: AgentStatus::Idle,
            system_prompt: Some(system_prompt.clone()),
            created_at: ts.clone(),
            updated_at: ts.clone(),
            initial_message: Some("spawn-time first message".repeat(1024)),
            image_blocks: Some(image_blocks.clone()),
            ..Default::default()
        };
        store
            .insert_agent_session(&session)
            .await
            .expect("insert session");

        // Insert message
        store
            .append_agent_message(
                &agent_id,
                "user",
                &serde_json::json!([{"type": "text", "text": "hello"}]),
                &ts,
            )
            .await
            .expect("append message");

        // list_agent_sessions_with_transcripts should include messages
        let full = store
            .list_agent_sessions_with_transcripts(&ws_id)
            .await
            .expect("list_agent_sessions_with_transcripts");
        assert_eq!(full.len(), 1, "should have one session");
        assert_eq!(
            full[0].system_prompt.as_deref(),
            Some(system_prompt.as_str()),
            "full session reads should retain system_prompt"
        );
        assert_eq!(
            full[0].image_blocks.as_ref(),
            Some(&image_blocks),
            "full session reads should retain image_blocks"
        );
        assert_eq!(
            full[0].initial_message, session.initial_message,
            "full session reads should retain initial_message"
        );
        assert_eq!(
            full[0].messages.len(),
            1,
            "list_agent_sessions_with_transcripts should include messages"
        );

        // list_agent_session_summaries should exclude messages
        let summaries = store
            .list_agent_session_summaries(&ws_id)
            .await
            .expect("list_agent_session_summaries");
        assert_eq!(summaries.len(), 1, "should have one session");
        assert_eq!(
            summaries[0].messages.len(),
            0,
            "summaries should exclude messages"
        );
        assert_eq!(summaries[0].id, agent_id, "id should match");
        assert_eq!(summaries[0].name, "Test Agent", "name should match");
        assert_eq!(
            summaries[0].system_prompt, None,
            "summary reads should not load system_prompt"
        );
        assert_eq!(
            summaries[0].image_blocks, None,
            "summary reads should not load image_blocks"
        );
        assert_eq!(
            summaries[0].initial_message, None,
            "summary reads should not load initial_message"
        );
        assert!(
            !SESSION_SUMMARY_COLUMNS.contains("system_prompt"),
            "the summary SELECT must not mention system_prompt"
        );
        assert!(
            !SESSION_SUMMARY_COLUMNS.contains("image_blocks"),
            "the summary SELECT must not mention image_blocks"
        );
        assert!(
            !SESSION_SUMMARY_COLUMNS.contains("initial_message"),
            "the summary SELECT must not mention initial_message"
        );
    }

    #[tokio::test]
    async fn update_agent_session_invariants_without_messages() {
        use intent_core::{now_iso, AgentSession, AgentStatus, Workspace};

        let tmp = TempDb::new("test-update-inv");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws_id = WorkspaceId("ws-update-inv".to_string());
        let wrong_ws_id = WorkspaceId("ws-wrong".to_string());

        // Seed workspaces
        let ts = now_iso();
        for id in [&ws_id, &wrong_ws_id] {
            let workspace = Workspace {
                id: id.clone(),
                title: "Test".to_string(),
                branch: "main".to_string(),
                created_at: ts.clone(),
                updated_at: ts.clone(),
                ..Default::default()
            };
            store.insert_workspace(&workspace).await.expect("insert");
        }

        // Insert agent session with provider and acp_session_id
        let agent_id = AgentId("agent-inv-test".to_string());
        let mut session = AgentSession {
            id: agent_id.clone(),
            workspace_id: ws_id.clone(),
            acp_session_id: Some("acp-123".to_string()),
            name: "Test Agent".to_string(),
            provider: Some("auggie".to_string()),
            status: AgentStatus::Idle,
            created_at: ts.clone(),
            updated_at: ts.clone(),
            ..Default::default()
        };
        store.insert_agent_session(&session).await.expect("insert");

        // Insert messages (to verify invariant check doesn't fetch them)
        for _ in 0..10 {
            store
                .append_agent_message(
                    &agent_id,
                    "user",
                    &serde_json::json!([{"type": "text", "text": "msg"}]),
                    &ts,
                )
                .await
                .expect("append");
        }

        // Test workspace mismatch → NotFound
        session.name = "Updated".to_string();
        let result = store.update_agent_session(&wrong_ws_id, &session).await;
        assert!(result.is_err(), "workspace mismatch should fail");
        assert!(
            matches!(result, Err(Error::NotFound(_))),
            "should be NotFound"
        );

        // Test provider immutability
        session.provider = Some("different".to_string());
        let result2 = store.update_agent_session(&ws_id, &session).await;
        assert!(result2.is_err(), "provider change should fail");
        assert!(
            matches!(result2, Err(Error::Internal(_))),
            "should be Internal"
        );

        // Test acp_session_id write-once
        session.provider = Some("auggie".to_string()); // restore
        session.acp_session_id = Some("different-acp".to_string());
        let result3 = store.update_agent_session(&ws_id, &session).await;
        assert!(result3.is_err(), "acp_session_id change should fail");
        assert!(
            matches!(result3, Err(Error::Internal(_))),
            "should be Internal"
        );

        // Test successful update (name change OK)
        session.acp_session_id = Some("acp-123".to_string()); // restore
        session.name = "New Name".to_string();
        let result4 = store.update_agent_session(&ws_id, &session).await;
        assert!(result4.is_ok(), "name change should succeed");
    }

    /// The confirmed-effort fill lands only while the row still carries the
    /// turn's provider/model: a model switch that landed first never inherits
    /// the old model's level. A landed fill is Auto-pinned; an explicit
    /// choice clears the mark.
    #[tokio::test]
    async fn effort_fill_is_guarded_by_the_turn_identity() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-effort-guard".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-effort-guard".to_string());
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, Some("acp-live"));
        session.provider = Some("codex".to_string());
        session.model = Some("model-a".to_string());
        session.reasoning_effort = None;
        store.insert_agent_session(&session).await.expect("insert");
        store
            .set_agent_session_model(&ws_id, &agent_id, "model-b", Some("codex"), &ts)
            .await
            .expect("racing model switch");
        assert!(
            !store
                .fill_agent_session_effort_if_identity(
                    &ws_id,
                    &agent_id,
                    "high",
                    Some("codex"),
                    Some("model-a"),
                    &ts
                )
                .await
                .unwrap(),
            "model A's level must not land on model B"
        );
        assert_eq!(
            store
                .get_agent_session_with_transcript(&agent_id)
                .await
                .unwrap()
                .reasoning_effort,
            None
        );
        assert!(store
            .fill_agent_session_effort_if_identity(
                &ws_id,
                &agent_id,
                "low",
                Some("codex"),
                Some("model-b"),
                &ts
            )
            .await
            .unwrap());
        let auto = |store: &Store| {
            let store = store.clone();
            let id = agent_id.0.clone();
            async move {
                sqlx::query_scalar::<_, i64>(
                    "SELECT reasoning_effort_auto FROM agent_session WHERE id=?",
                )
                .bind(id)
                .fetch_one(store.read_pool())
                .await
                .unwrap()
            }
        };
        assert_eq!(auto(&store).await, 1, "a landed fill is Auto-pinned");
        let mut row = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .unwrap();
        store
            .update_agent_session_with_preferences(&ws_id, &row, false, None, None, false)
            .await
            .unwrap();
        assert_eq!(
            auto(&store).await,
            1,
            "an unrelated same-value rewrite keeps the mark"
        );
        row.reasoning_effort = Some("low".into());
        store
            .update_agent_session_with_preferences(&ws_id, &row, false, None, None, true)
            .await
            .unwrap();
        assert_eq!(
            auto(&store).await,
            0,
            "an explicit same-value choice clears the mark in the same write"
        );
    }

    /// `pin_agent_session_provider_if_null` only lands on a NULL/blank
    /// provider (compare-and-set: a provider pinned first wins), and
    /// `fill_agent_session_identity_if_null` only fills NULL/blank columns.
    #[tokio::test]
    async fn legacy_identity_writers_fill_only_unset_columns() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-legacy-identity".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-legacy-identity".to_string());
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, Some("acp-live"));
        session.provider = None;
        session.model = None;
        session.reasoning_effort = None;
        store.insert_agent_session(&session).await.expect("insert");

        let other = WorkspaceId("ws-other".to_string());
        assert!(matches!(
            store
                .pin_agent_session_provider_if_null(&other, &agent_id, "codex", &ts)
                .await,
            Err(Error::NotFound(_))
        ));
        assert!(store
            .pin_agent_session_provider_if_null(&ws_id, &agent_id, "codex", &ts)
            .await
            .unwrap());
        assert!(
            !store
                .pin_agent_session_provider_if_null(&ws_id, &agent_id, "claude-code", &ts)
                .await
                .unwrap(),
            "an already pinned provider is never overwritten"
        );

        assert!(!store
            .fill_agent_session_identity_if_null(&other, &agent_id, Some("x"), Some("y"), &ts)
            .await
            .unwrap());
        assert!(store
            .fill_agent_session_identity_if_null(&ws_id, &agent_id, Some("gpt-5"), None, &ts)
            .await
            .unwrap());
        assert!(store
            .fill_agent_session_identity_if_null(
                &ws_id,
                &agent_id,
                Some("other-model"),
                Some("medium"),
                &ts
            )
            .await
            .unwrap());
        assert!(!store
            .fill_agent_session_identity_if_null(
                &ws_id,
                &agent_id,
                Some("other-model"),
                Some("high"),
                &ts
            )
            .await
            .unwrap());
        let got = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .unwrap();
        assert_eq!(got.provider.as_deref(), Some("codex"));
        assert_eq!(got.model.as_deref(), Some("gpt-5"), "set model kept");
        assert_eq!(got.reasoning_effort.as_deref(), Some("medium"));
        assert_eq!(got.acp_session_id.as_deref(), Some("acp-live"));
    }

    /// The narrow `set_agent_session_model` writer (`agent.setModel`,
    /// monorepo#882): a cross-provider switch lands even after first real use
    /// (`acp_session_id` set) — the case `update_agent_session`'s
    /// immutability guard rejects — while `acp_session_id` and unrelated
    /// columns stay untouched. Wrong-workspace writes are `NotFound` and
    /// mutate nothing.
    #[tokio::test]
    async fn set_agent_session_model_allows_cross_provider_after_first_use() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-setmodel".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, Some("acp-live"));
        session.provider = Some("mock".to_string());
        session.model = Some("mock:default".to_string());
        store.insert_agent_session(&session).await.expect("insert");

        // Wrong workspace → NotFound, nothing written.
        let err = store
            .set_agent_session_model(
                &WorkspaceId("ws-other".to_string()),
                &agent_id,
                "grok:grok-4-fast",
                Some("grok"),
                &now_iso(),
            )
            .await
            .expect_err("cross-workspace write must not mutate");
        assert!(matches!(err, Error::NotFound(_)), "got: {err:?}");
        // The read backstop splits the seeded compound id on read.
        let unchanged = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(unchanged.model.as_deref(), Some("default"));
        assert_eq!(unchanged.provider.as_deref(), Some("mock"));

        // Cross-provider switch AFTER first real use (acp_session_id set).
        let updated_at = now_iso();
        store
            .set_agent_session_model(
                &ws_id,
                &agent_id,
                "grok:grok-4-fast",
                Some("grok"),
                &updated_at,
            )
            .await
            .expect("intentional cross-provider switch");
        let after = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get after");
        assert_eq!(after.model.as_deref(), Some("grok-4-fast"));
        assert_eq!(after.provider.as_deref(), Some("grok"));
        assert_eq!(after.updated_at, updated_at);
        assert_eq!(
            after.acp_session_id.as_deref(),
            Some("acp-live"),
            "acp session id untouched"
        );
        assert_eq!(after.name, "Baseline", "unrelated columns untouched");
    }

    /// The narrow `rehome_agent_session_provider` writer
    /// (intent-hq/intent#5737): a turn-start re-home off a disabled provider
    /// lands after first real use, may clear `model` (target CLI default),
    /// always clears `reasoning_effort`, and leaves `acp_session_id` and
    /// unrelated columns untouched. Wrong-workspace writes are `NotFound` and
    /// mutate nothing; a stale `expected_provider` (a concurrent
    /// `agent.setModel` moved the row) returns `Ok(false)` and mutates
    /// nothing.
    #[tokio::test]
    async fn rehome_agent_session_provider_switches_provider_and_clears_effort() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-rehome".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, Some("acp-live"));
        session.provider = Some("auggie".to_string());
        session.model = Some("opus4.7".to_string());
        session.reasoning_effort = Some("high".to_string());
        store.insert_agent_session(&session).await.expect("insert");

        let err = store
            .rehome_agent_session_provider(
                &WorkspaceId("ws-other".to_string()),
                &agent_id,
                Some("auggie"),
                "codex",
                None,
                &now_iso(),
            )
            .await
            .expect_err("cross-workspace write must not mutate");
        assert!(matches!(err, Error::NotFound(_)), "got: {err:?}");
        let unchanged = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(unchanged.provider.as_deref(), Some("auggie"));
        assert_eq!(unchanged.model.as_deref(), Some("opus4.7"));
        assert_eq!(unchanged.reasoning_effort.as_deref(), Some("high"));

        // Stale expectation (a concurrent setModel moved the row): no write.
        let landed = store
            .rehome_agent_session_provider(
                &ws_id,
                &agent_id,
                Some("claude-code"),
                "codex",
                None,
                &now_iso(),
            )
            .await
            .expect("stale expected provider is not an error");
        assert!(!landed, "compare-and-set must not land on a mismatch");
        let unchanged = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(unchanged.provider.as_deref(), Some("auggie"));
        assert_eq!(unchanged.reasoning_effort.as_deref(), Some("high"));

        let updated_at = now_iso();
        let landed = store
            .rehome_agent_session_provider(
                &ws_id,
                &agent_id,
                Some("auggie"),
                "codex",
                None,
                &updated_at,
            )
            .await
            .expect("re-home after first real use");
        assert!(landed);
        let after = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get after");
        assert_eq!(after.provider.as_deref(), Some("codex"));
        assert_eq!(after.model, None, "target CLI default clears the model");
        assert_eq!(after.reasoning_effort, None, "effort never carries over");
        assert_eq!(after.updated_at, updated_at);
        assert_eq!(after.acp_session_id.as_deref(), Some("acp-live"));
        assert_eq!(after.name, "Baseline", "unrelated columns untouched");

        let landed = store
            .rehome_agent_session_provider(
                &ws_id,
                &agent_id,
                Some("codex"),
                "mock",
                Some("m-1"),
                &now_iso(),
            )
            .await
            .expect("re-home with a settings default model");
        assert!(landed);
        let with_model = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(with_model.provider.as_deref(), Some("mock"));
        assert_eq!(with_model.model.as_deref(), Some("m-1"));

        // A NULL provider column (session resolving to the disabled default)
        // is matched by `expected_provider = None`.
        let null_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut null_session = baseline_test_session(&null_id, &ws_id, &ts, None);
        null_session.provider = None;
        store
            .insert_agent_session(&null_session)
            .await
            .expect("insert");
        assert!(
            !store
                .rehome_agent_session_provider(
                    &ws_id,
                    &null_id,
                    Some("codex"),
                    "mock",
                    None,
                    &now_iso()
                )
                .await
                .expect("mismatch is not an error"),
            "Some(expected) never matches a NULL column"
        );
        assert!(
            store
                .rehome_agent_session_provider(&ws_id, &null_id, None, "mock", None, &now_iso())
                .await
                .expect("NULL column re-home"),
            "None matches a NULL column"
        );
        let after = store
            .get_agent_session_with_transcript(&null_id)
            .await
            .expect("get");
        assert_eq!(after.provider.as_deref(), Some("mock"));
    }

    /// The narrow `failover_agent_session_provider` writer (quota failover,
    /// PROTOCOL §5.54 Backup failover): only `provider` and `updated_at`
    /// change — the model id and reasoning effort carry over to the backup,
    /// as `agent.setModel` with the same model would keep them. Compare-and-
    /// set on the provider the caller read; a wrong workspace is `NotFound`.
    #[tokio::test]
    async fn failover_agent_session_provider_switches_only_the_provider() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-failover".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, Some("acp-live"));
        session.provider = Some("claude-code".to_string());
        session.model = Some("opus".to_string());
        session.reasoning_effort = Some("high".to_string());
        store.insert_agent_session(&session).await.expect("insert");

        let err = store
            .failover_agent_session_provider(
                &WorkspaceId("ws-other".to_string()),
                &agent_id,
                "claude-code",
                Some("opus"),
                "claude-code@pbackup",
                None,
                false,
                &now_iso(),
            )
            .await
            .expect_err("cross-workspace write must not mutate");
        assert!(matches!(err, Error::NotFound(_)), "got: {err:?}");

        let landed = store
            .failover_agent_session_provider(
                &ws_id,
                &agent_id,
                "claude-code@pother",
                Some("opus"),
                "claude-code@pbackup",
                None,
                false,
                &now_iso(),
            )
            .await
            .expect("stale expected provider is not an error");
        assert!(!landed, "compare-and-set must not land on a mismatch");
        let unchanged = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(unchanged.provider.as_deref(), Some("claude-code"));

        // Same provider, but the model moved since the caller's read: no
        // write, so a notice can never name a stale model.
        let landed = store
            .failover_agent_session_provider(
                &ws_id,
                &agent_id,
                "claude-code",
                Some("sonnet"),
                "claude-code@pbackup",
                None,
                false,
                &now_iso(),
            )
            .await
            .expect("stale expected model is not an error");
        assert!(!landed, "compare-and-set covers the model too");
        let unchanged = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(unchanged.provider.as_deref(), Some("claude-code"));

        let updated_at = now_iso();
        let landed = store
            .failover_agent_session_provider(
                &ws_id,
                &agent_id,
                "claude-code",
                Some("opus"),
                "claude-code@pbackup",
                None,
                false,
                &updated_at,
            )
            .await
            .expect("failover after first real use");
        assert!(landed);
        let after = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get after");
        assert_eq!(after.provider.as_deref(), Some("claude-code@pbackup"));
        assert_eq!(after.model.as_deref(), Some("opus"), "model id unchanged");
        assert_eq!(after.reasoning_effort.as_deref(), Some("high"));
        assert_eq!(after.updated_at, updated_at);
        assert_eq!(after.acp_session_id.as_deref(), Some("acp-live"));
        assert_eq!(after.name, "Baseline", "unrelated columns untouched");
    }

    /// A manual choice token (PROTOCOL §5.54 shared quota state) lands with
    /// the selection, is cleared only by the reader holding that exact
    /// token, survives a value-equal later choice (a new token), is dropped
    /// by an automatic selection write and by a landed failover, and makes
    /// a yielding failover a no-op.
    #[tokio::test]
    async fn manual_choice_token_lifecycle() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-manual-choice".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.provider = Some("claude-code".to_string());
        session.model = Some("opus".to_string());
        session.metadata = Some(serde_json::json!({ "keep": 1 }));
        store.insert_agent_session(&session).await.expect("insert");
        let token = |store: &Store| {
            let store = store.clone();
            let agent_id = agent_id.clone();
            async move {
                store
                    .get_agent_session_with_transcript(&agent_id)
                    .await
                    .expect("get")
                    .metadata
                    .as_ref()
                    .and_then(|m| {
                        m.get(MANUAL_CHOICE_METADATA_KEY)
                            .and_then(|t| t.as_str().map(str::to_owned))
                    })
            }
        };
        let choose = |store: &Store, model: &'static str, t: &'static str| {
            let store = store.clone();
            let agent_id = agent_id.clone();
            let ws_id = ws_id.clone();
            async move {
                store
                    .set_agent_session_model_choice(
                        &ws_id,
                        &agent_id,
                        model,
                        Some("claude-code"),
                        Some(t),
                        &now_iso(),
                    )
                    .await
                    .expect("choose");
            }
        };

        choose(&store, "opus", "t1").await;
        assert_eq!(token(&store).await.as_deref(), Some("t1"));
        let row = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(row.metadata.as_ref().unwrap()["keep"], 1, "other keys kept");
        // M1 -> M2 -> M1: the stale t1 reader clears nothing.
        choose(&store, "sonnet", "t2").await;
        choose(&store, "opus", "t3").await;
        assert!(!store
            .take_agent_session_manual_choice(&ws_id, &agent_id, "t1")
            .await
            .expect("take"));
        assert_eq!(token(&store).await.as_deref(), Some("t3"));
        // A yielding failover does not move a pending choice.
        assert!(!store
            .failover_agent_session_provider(
                &ws_id,
                &agent_id,
                "claude-code",
                Some("opus"),
                "claude-code@b1",
                None,
                true,
                &now_iso(),
            )
            .await
            .expect("yielding failover"));
        // The holder of t3 clears it, once.
        assert!(store
            .take_agent_session_manual_choice(&ws_id, &agent_id, "t3")
            .await
            .expect("take"));
        assert!(!store
            .take_agent_session_manual_choice(&ws_id, &agent_id, "t3")
            .await
            .expect("take"));
        assert_eq!(token(&store).await, None);
        // An automatic selection write drops a pending token.
        choose(&store, "opus", "t4").await;
        store
            .set_agent_session_model(&ws_id, &agent_id, "opus", Some("claude-code"), &now_iso())
            .await
            .expect("automatic write");
        assert_eq!(token(&store).await, None);
        // A landed (non-yielding) failover drops it too.
        choose(&store, "opus", "t5").await;
        assert!(store
            .failover_agent_session_provider(
                &ws_id,
                &agent_id,
                "claude-code",
                Some("opus"),
                "claude-code@b1",
                Some(("providerReturn", "{\"home\":\"claude-code\"}")),
                false,
                &now_iso(),
            )
            .await
            .expect("failover"));
        let row = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        let metadata = row.metadata.expect("metadata");
        assert!(metadata.get(MANUAL_CHOICE_METADATA_KEY).is_none());
        assert_eq!(metadata["providerReturn"]["home"], "claude-code");
        assert_eq!(metadata["keep"], 1);
    }

    /// Remote launch: the `remotePlacement` projection mirror is daemon-owned.
    /// A whole-document metadata write (`agent.update` and friends) can
    /// neither erase it nor forge one.
    #[tokio::test]
    async fn whole_document_writes_cannot_set_or_clear_remote_placement() {
        use intent_core::now_iso;
        use intent_core::remote_launch::REMOTE_PLACEMENT_METADATA_KEY;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-remote-placement".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let placed = AgentId("agent-placed".to_string());
        let local = AgentId("agent-local".to_string());
        for id in [&placed, &local] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert");
        }
        store
            .set_agent_session_metadata_key_json(
                &ws_id,
                &placed,
                REMOTE_PLACEMENT_METADATA_KEY,
                r#"{"nodeId":"node-1"}"#,
                &now_iso(),
            )
            .await
            .expect("set view");
        let forged =
            serde_json::json!({ "keep": 1, REMOTE_PLACEMENT_METADATA_KEY: { "nodeId": "forged" } });
        for id in [&placed, &local] {
            store
                .update_agent_session_metadata(&ws_id, id, Some(&forged), &now_iso())
                .await
                .expect("whole write");
        }
        let placed_meta = store
            .get_agent_session_with_transcript(&placed)
            .await
            .unwrap()
            .metadata
            .unwrap();
        assert_eq!(
            placed_meta[REMOTE_PLACEMENT_METADATA_KEY]["nodeId"],
            "node-1"
        );
        assert_eq!(placed_meta["keep"], 1);
        let local_meta = store
            .get_agent_session_with_transcript(&local)
            .await
            .unwrap()
            .metadata
            .unwrap();
        assert!(local_meta.get(REMOTE_PLACEMENT_METADATA_KEY).is_none());
        assert_eq!(local_meta["keep"], 1);
    }

    /// Review of intentd#2624: whole-document writes keep the daemon-owned
    /// keys (the manual-choice token and the return state) as stored, for
    /// every document shape a stale snapshot can carry (JSON null, array,
    /// scalar, object), and never bring back stale values.
    #[tokio::test]
    async fn whole_document_writes_keep_daemon_owned_keys_for_any_shape() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-daemon-owned".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let shapes = [
            serde_json::json!(null),
            serde_json::json!([1, 2]),
            serde_json::json!("legacy"),
            serde_json::json!(7),
        ];
        for shape in shapes {
            for full_row in [true, false] {
                let case = format!("{shape} full_row={full_row}");
                let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
                let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
                session.provider = Some("claude-code".to_string());
                session.model = Some("opus".to_string());
                store.insert_agent_session(&session).await.expect("insert");
                let mut stale = store
                    .get_agent_session_with_transcript(&agent_id)
                    .await
                    .expect("get");
                stale.metadata = Some(shape.clone());
                store
                    .set_agent_session_model_choice(
                        &ws_id,
                        &agent_id,
                        "opus",
                        Some("claude-code"),
                        Some("t1"),
                        &now_iso(),
                    )
                    .await
                    .expect("choose");
                store
                    .set_agent_session_metadata_key_json(
                        &ws_id,
                        &agent_id,
                        PROVIDER_RETURN_METADATA_KEY,
                        r#"{"home":"claude-code@new"}"#,
                        &now_iso(),
                    )
                    .await
                    .expect("return state");
                if full_row {
                    store
                        .update_agent_session(&ws_id, &stale)
                        .await
                        .expect("update");
                } else {
                    store
                        .update_agent_session_metadata(
                            &ws_id,
                            &agent_id,
                            stale.metadata.as_ref(),
                            &now_iso(),
                        )
                        .await
                        .expect("metadata write");
                }
                let metadata = store
                    .get_agent_session_with_transcript(&agent_id)
                    .await
                    .expect("get")
                    .metadata
                    .expect("metadata");
                assert_eq!(metadata[MANUAL_CHOICE_METADATA_KEY], "t1", "{case}");
                assert_eq!(
                    metadata[PROVIDER_RETURN_METADATA_KEY]["home"], "claude-code@new",
                    "{case}"
                );
                assert_eq!(metadata["priorNonObjectMetadata"], shape, "{case}");
            }
        }

        // Stale object documents: stored values win, absent ones stay absent.
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.provider = Some("claude-code".to_string());
        session.model = Some("opus".to_string());
        store.insert_agent_session(&session).await.expect("insert");
        let mut stale = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        stale.metadata = Some(serde_json::json!({
            "keep": 1,
            MANUAL_CHOICE_METADATA_KEY: "old",
            PROVIDER_RETURN_METADATA_KEY: { "home": "claude-code@old", "returning": "timer" },
        }));
        for full_row in [true, false] {
            if full_row {
                store
                    .update_agent_session(&ws_id, &stale)
                    .await
                    .expect("update");
            } else {
                store
                    .update_agent_session_metadata(
                        &ws_id,
                        &agent_id,
                        stale.metadata.as_ref(),
                        &now_iso(),
                    )
                    .await
                    .expect("metadata write");
            }
            let metadata = store
                .get_agent_session_with_transcript(&agent_id)
                .await
                .expect("get")
                .metadata
                .unwrap();
            assert_eq!(metadata["keep"], 1);
            assert!(
                metadata.get(MANUAL_CHOICE_METADATA_KEY).is_none(),
                "full_row={full_row}"
            );
            assert!(
                metadata.get(PROVIDER_RETURN_METADATA_KEY).is_none(),
                "full_row={full_row}"
            );
        }
        store
            .set_agent_session_metadata_key_json(
                &ws_id,
                &agent_id,
                PROVIDER_RETURN_METADATA_KEY,
                r#"{"home":"claude-code@new"}"#,
                &now_iso(),
            )
            .await
            .expect("return state");
        store
            .update_agent_session(&ws_id, &stale)
            .await
            .expect("update");
        let metadata = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get")
            .metadata
            .unwrap();
        assert_eq!(
            metadata[PROVIDER_RETURN_METADATA_KEY],
            serde_json::json!({ "home": "claude-code@new" }),
            "replaced as a whole, never merged with the stale state"
        );
        assert!(metadata.get(MANUAL_CHOICE_METADATA_KEY).is_none());
        assert_eq!(metadata["keep"], 1);
    }

    /// Review of intentd#2624: the stored manual-choice token is
    /// authoritative against whole-document writers. A stale snapshot
    /// (without the token, or with an older one) neither erases a newer
    /// choice nor restores a used one; a write that changes the selection
    /// drops it; the yielding identity-guarded writer does not land while it
    /// is pending.
    #[tokio::test]
    async fn stale_full_writes_keep_the_stored_manual_choice() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-manual-choice-stale".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.provider = Some("claude-code".to_string());
        session.model = Some("opus".to_string());
        session.metadata = Some(serde_json::json!({ "keep": 1 }));
        store.insert_agent_session(&session).await.expect("insert");
        let get = || {
            let store = store.clone();
            let agent_id = agent_id.clone();
            async move {
                store
                    .get_agent_session_with_transcript(&agent_id)
                    .await
                    .expect("get")
            }
        };
        let token_in = |s: &AgentSession| {
            s.metadata.as_ref().and_then(|m| {
                m.get(MANUAL_CHOICE_METADATA_KEY)
                    .and_then(|t| t.as_str().map(str::to_owned))
            })
        };
        let choose = |model: &'static str, t: &'static str| {
            let store = store.clone();
            let agent_id = agent_id.clone();
            let ws_id = ws_id.clone();
            async move {
                store
                    .set_agent_session_model_choice(
                        &ws_id,
                        &agent_id,
                        model,
                        Some("claude-code"),
                        Some(t),
                        &now_iso(),
                    )
                    .await
                    .expect("choose");
            }
        };

        let stale_none = get().await;
        choose("opus", "t1").await;
        let stale_t1 = get().await;
        choose("sonnet", "t2").await;
        choose("opus", "t3").await;

        // A stale rename-style full-row write, without the token.
        let mut renamed = stale_none.clone();
        renamed.name = "renamed".to_string();
        store
            .update_agent_session(&ws_id, &renamed)
            .await
            .expect("update");
        let row = get().await;
        assert_eq!(row.name, "renamed");
        assert_eq!(token_in(&row).as_deref(), Some("t3"));
        assert_eq!(row.metadata.as_ref().unwrap()["keep"], 1);
        // With an older token: the stored one wins.
        store
            .update_agent_session(&ws_id, &stale_t1)
            .await
            .expect("update");
        assert_eq!(token_in(&get().await).as_deref(), Some("t3"));
        store
            .update_agent_session_metadata(
                &ws_id,
                &agent_id,
                stale_t1.metadata.as_ref(),
                &now_iso(),
            )
            .await
            .expect("metadata write");
        assert_eq!(token_in(&get().await).as_deref(), Some("t3"));
        store
            .update_agent_session_metadata(&ws_id, &agent_id, None, &now_iso())
            .await
            .expect("metadata write");
        assert_eq!(token_in(&get().await).as_deref(), Some("t3"));

        // The yielding identity-guarded writer waits for the pending choice.
        assert!(!store
            .set_agent_session_metadata_key_json_if_identity(
                &ws_id,
                &agent_id,
                "claude-code",
                Some("opus"),
                "providerReturn",
                "{}",
                true,
                &now_iso(),
            )
            .await
            .expect("yielding write"));
        assert!(get()
            .await
            .metadata
            .unwrap()
            .get("providerReturn")
            .is_none());

        // Once used, a stale document never brings a token back.
        assert!(store
            .take_agent_session_manual_choice(&ws_id, &agent_id, "t3")
            .await
            .expect("take"));
        store
            .update_agent_session(&ws_id, &stale_t1)
            .await
            .expect("update");
        assert_eq!(token_in(&get().await), None);
        store
            .update_agent_session_metadata(
                &ws_id,
                &agent_id,
                stale_t1.metadata.as_ref(),
                &now_iso(),
            )
            .await
            .expect("metadata write");
        assert_eq!(token_in(&get().await), None);
        assert!(store
            .set_agent_session_metadata_key_json_if_identity(
                &ws_id,
                &agent_id,
                "claude-code",
                Some("opus"),
                "providerReturn",
                "{}",
                true,
                &now_iso(),
            )
            .await
            .expect("yielding write, nothing pending"));

        // A full-row write that changes the selection drops the token: it
        // named the previous selection.
        choose("opus", "t4").await;
        let mut moved = get().await;
        moved.model = Some("sonnet".to_string());
        store
            .update_agent_session(&ws_id, &moved)
            .await
            .expect("update");
        let row = get().await;
        assert_eq!(row.model.as_deref(), Some("sonnet"));
        assert_eq!(token_in(&row), None);
    }

    /// The failover writer can carry one metadata key in the same statement
    /// (the provider move and the return bookkeeping are atomic), and the
    /// identity-guarded metadata writer refuses once a concurrent switch
    /// moved the session, so stale bookkeeping can never land after it.
    #[tokio::test]
    async fn failover_bookkeeping_is_atomic_with_the_move_and_identity_guarded() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-failover-meta".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.provider = Some("claude-code".to_string());
        session.model = Some("opus".to_string());
        session.metadata = Some(serde_json::json!({ "keep": 1 }));
        store.insert_agent_session(&session).await.expect("insert");

        let state = r#"{"home":"claude-code","awayOn":"claude-code@pb"}"#;
        assert!(store
            .failover_agent_session_provider(
                &ws_id,
                &agent_id,
                "claude-code",
                Some("opus"),
                "claude-code@pb",
                Some(("providerReturn", state)),
                false,
                &now_iso(),
            )
            .await
            .unwrap());
        let after = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .unwrap();
        assert_eq!(after.provider.as_deref(), Some("claude-code@pb"));
        let metadata = after.metadata.unwrap();
        assert_eq!(metadata["providerReturn"]["awayOn"], "claude-code@pb");
        assert_eq!(metadata["keep"], 1, "sibling keys preserved");

        // A user switch lands; stale bookkeeping for the old identity is refused.
        store
            .set_agent_session_model(
                &ws_id,
                &agent_id,
                "opus",
                Some("claude-code@pwork"),
                &now_iso(),
            )
            .await
            .unwrap();
        assert!(!store
            .set_agent_session_metadata_key_json_if_identity(
                &ws_id,
                &agent_id,
                "claude-code@pb",
                Some("opus"),
                "providerReturn",
                state,
                false,
                &now_iso(),
            )
            .await
            .unwrap());
        assert!(store
            .set_agent_session_metadata_key_json_if_identity(
                &ws_id,
                &agent_id,
                "claude-code@pwork",
                Some("opus"),
                "providerReturn",
                "null",
                false,
                &now_iso(),
            )
            .await
            .unwrap());
        let cleared = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .unwrap()
            .metadata
            .unwrap();
        assert!(cleared["providerReturn"].is_null());
    }

    /// `latest_agent_identity_notice` (intent-hq/intent#5737) returns the
    /// newest system `model_changed` / `provider_rehomed` row's metadata
    /// only: other system rows, user/assistant rows carrying those types,
    /// and other agents' rows never count; no such row reads as `None`.
    #[tokio::test]
    async fn latest_agent_identity_notice_returns_newest_identity_system_row() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-notice".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        store.insert_agent_session(&session).await.expect("insert");
        let other_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let other = baseline_test_session(&other_id, &ws_id, &ts, None);
        store.insert_agent_session(&other).await.expect("insert");

        let text = serde_json::json!([{ "type": "text", "text": "x" }]);
        let append = |agent: &AgentId, role: &str, metadata: serde_json::Value| {
            let agent = agent.clone();
            let role = role.to_string();
            let text = text.clone();
            let store = &store;
            async move {
                store
                    .append_agent_message_with_metadata(
                        &agent,
                        &role,
                        &text,
                        Some(&metadata),
                        &now_iso(),
                    )
                    .await
                    .expect("append")
            }
        };

        assert_eq!(
            store
                .latest_agent_identity_notice(&agent_id)
                .await
                .expect("read"),
            None,
            "empty transcript"
        );
        append(
            &agent_id,
            "user",
            serde_json::json!({ "type": "provider_rehomed" }),
        )
        .await;
        append(
            &agent_id,
            "system",
            serde_json::json!({ "type": "auto_unarchived" }),
        )
        .await;
        append(
            &other_id,
            "system",
            serde_json::json!({ "type": "model_changed", "toProvider": "other" }),
        )
        .await;
        assert_eq!(
            store
                .latest_agent_identity_notice(&agent_id)
                .await
                .expect("read"),
            None,
            "only system rows of the two identity types count, per agent"
        );

        append(
            &agent_id,
            "system",
            serde_json::json!({ "type": "provider_rehomed", "fromProvider": "a", "toProvider": "b" }),
        )
        .await;
        let latest = store
            .latest_agent_identity_notice(&agent_id)
            .await
            .expect("read")
            .expect("rehome row");
        assert_eq!(latest["type"], "provider_rehomed");
        assert_eq!(latest["toProvider"], "b");

        append(
            &agent_id,
            "system",
            serde_json::json!({ "type": "model_changed", "fromProvider": "b", "toProvider": "a" }),
        )
        .await;
        append(
            &agent_id,
            "assistant",
            serde_json::json!({ "type": "provider_rehomed" }),
        )
        .await;
        let latest = store
            .latest_agent_identity_notice(&agent_id)
            .await
            .expect("read")
            .expect("model_changed row");
        assert_eq!(latest["type"], "model_changed", "newest identity row wins");
        assert_eq!(latest["toProvider"], "a");

        // A quota failover switch is an identity change too.
        append(
            &agent_id,
            "system",
            serde_json::json!({ "type": "provider_failover", "fromProvider": "a", "toProvider": "c" }),
        )
        .await;
        let latest = store
            .latest_agent_identity_notice(&agent_id)
            .await
            .expect("read")
            .expect("provider_failover row");
        assert_eq!(latest["type"], "provider_failover");
        assert_eq!(latest["toProvider"], "c");

        let recent = store
            .recent_agent_identity_notices(&agent_id, 2)
            .await
            .expect("read");
        let types: Vec<_> = recent.iter().map(|m| m["type"].clone()).collect();
        assert_eq!(
            types,
            vec![
                serde_json::json!("provider_failover"),
                serde_json::json!("model_changed")
            ],
            "newest first, bounded, identity rows only"
        );
    }

    /// The prompt breakdown is written with the prompt it describes and
    /// never outlives it: a prompt rewrite without a breakdown (the narrow
    /// write or a full-row write with a different prompt) clears it, while a
    /// full-row write that keeps the prompt keeps the breakdown.
    #[tokio::test]
    async fn prompt_breakdown_follows_the_stored_system_prompt() {
        use intent_core::now_iso;
        use intent_core::prompt_breakdown::{
            est_tokens, PromptBreakdown, PromptSection, SectionLocation, SectionOwner,
        };
        use uuid::Uuid;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-breakdown".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        store.insert_agent_session(&session).await.expect("insert");
        assert_eq!(
            store
                .get_agent_session_prompt_breakdown(&agent_id, None)
                .await
                .expect("read"),
            None,
            "a new session has no breakdown"
        );

        let breakdown = PromptBreakdown::new(
            intent_core::NEWEST_HARNESS_VERSION,
            ts.clone(),
            vec![PromptSection {
                id: "doctrine".into(),
                label: "Intent instructions".into(),
                owner: SectionOwner::Intent,
                location: SectionLocation::SystemPrompt,
                chars: 6,
                est_tokens: est_tokens(6),
                control_hint: None,
            }],
            vec![],
        );
        store
            .set_agent_session_system_prompt_with_breakdown(
                &ws_id,
                &agent_id,
                "prompt",
                Some(&breakdown),
            )
            .await
            .expect("persist");
        let read = || async {
            let prompt = store
                .get_agent_session_with_transcript(&agent_id)
                .await
                .expect("get")
                .system_prompt;
            store
                .get_agent_session_prompt_breakdown(&agent_id, prompt.as_deref())
                .await
                .expect("read")
        };
        assert_eq!(read().await.as_ref(), Some(&breakdown));
        assert_eq!(
            store
                .get_agent_session_prompt_breakdown(&agent_id, Some("an older prompt"))
                .await
                .expect("read"),
            None,
            "a reader holding another prompt never gets this breakdown"
        );

        let mut full = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        full.name = "renamed".into();
        store
            .update_agent_session(&ws_id, &full)
            .await
            .expect("update");
        assert_eq!(
            read().await.as_ref(),
            Some(&breakdown),
            "a full-row write with the same prompt keeps the breakdown"
        );

        full.system_prompt = Some("hand-edited prompt".into());
        store
            .update_agent_session(&ws_id, &full)
            .await
            .expect("update");
        assert_eq!(read().await, None, "a different prompt clears it");

        store
            .set_agent_session_system_prompt_with_breakdown(
                &ws_id,
                &agent_id,
                "prompt",
                Some(&breakdown),
            )
            .await
            .expect("persist");
        store
            .set_agent_session_system_prompt(&ws_id, &agent_id, "respawned prompt")
            .await
            .expect("persist");
        assert_eq!(read().await, None, "a narrow rewrite without one clears it");

        let missing = store
            .get_agent_session_prompt_breakdown(&AgentId("agent-missing".into()), None)
            .await
            .expect_err("unknown session");
        assert!(matches!(missing, Error::NotFound(_)), "got: {missing:?}");
    }

    /// monorepo#1936 regression: the spawn path's system-prompt persist is a
    /// narrow write, so an `agent.setModel` that lands between the spawn's
    /// session read and the prompt persist survives — the prompt write must
    /// not revert `model`/`provider` (or touch `updated_at`/other columns).
    #[tokio::test]
    async fn set_agent_session_system_prompt_preserves_concurrent_model_switch() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-sysprompt".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, Some("acp-live"));
        session.provider = Some("mock".to_string());
        session.model = Some("auggie:sonnet4.5".to_string());
        store.insert_agent_session(&session).await.expect("insert");

        // Wrong workspace → NotFound, nothing written.
        let err = store
            .set_agent_session_system_prompt(
                &WorkspaceId("ws-other".to_string()),
                &agent_id,
                "prompt",
            )
            .await
            .expect_err("cross-workspace write must not mutate");
        assert!(matches!(err, Error::NotFound(_)), "got: {err:?}");
        let unchanged = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(unchanged.system_prompt, None);

        // A model switch lands mid-spawn (after the spawn path read its
        // session snapshot)…
        let switched_at = now_iso();
        store
            .set_agent_session_model(
                &ws_id,
                &agent_id,
                "auggie:haiku",
                Some("mock"),
                &switched_at,
            )
            .await
            .expect("model switch");

        // …then the spawn path persists the assembled prompt. The switch
        // must survive.
        store
            .set_agent_session_system_prompt(&ws_id, &agent_id, "assembled prompt")
            .await
            .expect("persist system prompt");
        let after = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get after");
        assert_eq!(after.system_prompt.as_deref(), Some("assembled prompt"));
        // The read backstop splits the compound id; the prefix wins over the
        // stored provider column.
        assert_eq!(
            after.model.as_deref(),
            Some("haiku"),
            "concurrent setModel must not be reverted by the prompt persist"
        );
        assert_eq!(after.provider.as_deref(), Some("auggie"));
        assert_eq!(after.updated_at, switched_at, "updated_at untouched");
        assert_eq!(after.acp_session_id.as_deref(), Some("acp-live"));
    }

    #[tokio::test]
    async fn get_agent_session_message_stats() {
        use intent_core::{now_iso, AgentSession, AgentStatus, Workspace};

        let tmp = TempDb::new("test-msg-stats");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws_id = WorkspaceId("ws-stats".to_string());

        // Seed workspace
        let ts = now_iso();
        let workspace = Workspace {
            id: ws_id.clone(),
            title: "Test".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts.clone(),
            ..Default::default()
        };
        store.insert_workspace(&workspace).await.expect("insert");

        // Create two agents
        let agent1 = AgentId("agent-stats-1".to_string());
        let agent2 = AgentId("agent-stats-2".to_string());

        for agent_id in [&agent1, &agent2] {
            let session = AgentSession {
                id: agent_id.clone(),
                workspace_id: ws_id.clone(),
                name: format!("Agent {}", agent_id.0),
                status: AgentStatus::Idle,
                created_at: ts.clone(),
                updated_at: ts.clone(),
                ..Default::default()
            };
            store.insert_agent_session(&session).await.expect("insert");
        }

        // agent1: 1 user message only (no assistant)
        store
            .append_agent_message(
                &agent1,
                "user",
                &serde_json::json!([{"type": "text", "text": "hello"}]),
                &ts,
            )
            .await
            .expect("append user");

        // agent2: 3 messages (user, assistant, user)
        for (role, text) in [("user", "q1"), ("assistant", "a1"), ("user", "q2")] {
            store
                .append_agent_message(
                    &agent2,
                    role,
                    &serde_json::json!([{"type": "text", "text": text}]),
                    &ts,
                )
                .await
                .expect("append");
        }

        // Get stats
        let stats = store
            .get_agent_session_message_stats(&ws_id)
            .await
            .expect("get_agent_session_message_stats");

        assert_eq!(stats.len(), 2, "should have stats for both agents");

        let (count1, has_assistant1, bytes1) = stats.get(&agent1.0).expect("agent1 stats");
        assert_eq!(*count1, 1, "agent1 should have 1 message");
        assert!(!has_assistant1, "agent1 should have no assistant message");
        assert!(*bytes1 > 0, "agent1 conversation bytes should be non-zero");

        let (count2, has_assistant2, bytes2) = stats.get(&agent2.0).expect("agent2 stats");
        assert_eq!(*count2, 3, "agent2 should have 3 messages");
        assert!(has_assistant2, "agent2 should have assistant message");
        assert!(
            bytes2 > bytes1,
            "agent2's 3-message conversation should outweigh agent1's 1 message"
        );
    }

    /// Regression guard for intent-hq/monorepo#3587: the hot per-workspace
    /// stats/projection reads must never touch `agent_message` — the persisted
    /// `agent_session` counters (0103) answer them. `EXPLAIN QUERY PLAN` on
    /// the exact production SQL fails this test the moment a scan or search
    /// of `agent_message` reappears in any of these statements.
    #[tokio::test]
    async fn session_stats_queries_never_touch_agent_message() {
        let tmp = TempDb::new("test-stats-plan");
        let store = Store::open(&tmp).await.expect("create test store");

        let statements: Vec<(&str, String)> = vec![
            (
                "get_agent_session_message_stats",
                SESSION_MESSAGE_STATS_SQL.to_string(),
            ),
            (
                "get_agent_session_message_projections",
                session_message_projections_sql(""),
            ),
            (
                "get_active_agent_session_message_projections",
                session_message_projections_sql(" AND s.retired_at IS NULL"),
            ),
            (
                "get_retired_agent_session_message_projections",
                session_message_projections_sql(" AND s.retired_at IS NOT NULL"),
            ),
            (
                "get_agent_session_message_projection",
                SESSION_MESSAGE_PROJECTION_SQL.to_string(),
            ),
        ];
        for (name, sql) in statements {
            let plan_rows = sqlx::query(sqlx::AssertSqlSafe(format!("EXPLAIN QUERY PLAN {sql}")))
                .bind("ws-any")
                .fetch_all(store.read_pool())
                .await
                .expect("explain query plan");
            for row in plan_rows {
                let detail: String = row.get("detail");
                assert!(
                    !detail.contains("agent_message"),
                    "{name} query plan touches agent_message (\"{detail}\") — \
                     the intent-hq/monorepo#3587 hot path must read the \
                     persisted agent_session counters instead"
                );
            }
        }
    }

    /// The per-turn first-turn probe must stay an index seek: a plan that
    /// scans `agent_message` would bring back the per-turn cost that grew
    /// with the transcript.
    #[tokio::test]
    async fn agent_has_assistant_message_is_an_index_seek() {
        let tmp = TempDb::new("test-assistant-probe-plan");
        let store = Store::open(&tmp).await.expect("create test store");
        let plan_rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "EXPLAIN QUERY PLAN {AGENT_HAS_ASSISTANT_MESSAGE_SQL}"
        )))
        .bind("agent-any")
        .fetch_all(store.read_pool())
        .await
        .expect("explain query plan");
        let details: Vec<String> = plan_rows.iter().map(|row| row.get("detail")).collect();
        let message_steps: Vec<&String> = details
            .iter()
            .filter(|detail| detail.contains("agent_message"))
            .collect();
        assert!(!message_steps.is_empty(), "plan: {details:?}");
        // Not covering: the content filter reads each candidate row, but
        // EXISTS stops at the first non-empty one.
        assert_eq!(
            message_steps,
            ["SEARCH agent_message USING INDEX idx_agent_message_agent_role_seq (agent_id=? AND role=?)"],
            "probe must seek the (agent_id, role, seq) index (plan: {details:?})"
        );
    }

    /// `agent_has_assistant_message` agrees with the full-transcript check it
    /// replaced across every write path: append, the `agent.replaceMessages`
    /// swap, the `agent.editAndRegenerate` truncation, and a direct role
    /// UPDATE — and is scoped to one agent.
    #[tokio::test]
    async fn agent_has_assistant_message_tracks_transcript_writes() {
        use intent_core::now_iso;
        let tmp = TempDb::new("test-assistant-probe");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-assistant-probe".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent = AgentId("agent-assistant-probe".to_string());
        let other = AgentId("agent-assistant-probe-other".to_string());
        for id in [&agent, &other] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert session");
        }
        let full_check = |store: &Store, id: &AgentId| {
            let store = store.clone();
            let id = id.clone();
            async move {
                store
                    .get_agent_messages(&id, None)
                    .await
                    .expect("full read")
                    .iter()
                    .any(|m| m.role == "assistant" && m.content != serde_json::json!([]))
            }
        };
        let text = |t: &str| serde_json::json!([{"type": "text", "text": t}]);

        assert!(!store.agent_has_assistant_message(&agent).await.unwrap());

        let user = store
            .append_agent_message(&agent, "user", &text("q1"), &ts)
            .await
            .expect("append user");
        assert!(!store.agent_has_assistant_message(&agent).await.unwrap());
        assert!(!full_check(&store, &agent).await);

        // A turn that failed before any output leaves an empty row: no answer.
        let empty = store
            .append_agent_message(&agent, "assistant", &serde_json::json!([]), &ts)
            .await
            .expect("append empty assistant");
        assert!(!store.agent_has_assistant_message(&agent).await.unwrap());
        assert!(!full_check(&store, &agent).await);
        store
            .truncate_agent_messages_from(&agent, empty.seq)
            .await
            .expect("drop empty assistant");

        store
            .append_agent_message(&agent, "assistant", &text("a1"), &ts)
            .await
            .expect("append assistant");
        let user2 = store
            .append_agent_message(&agent, "user", &text("q2"), &ts)
            .await
            .expect("append user 2");
        store
            .append_agent_message(&agent, "assistant", &text("a2"), &ts)
            .await
            .expect("append assistant 2");
        assert!(store.agent_has_assistant_message(&agent).await.unwrap());
        assert!(full_check(&store, &agent).await);
        assert!(
            !store.agent_has_assistant_message(&other).await.unwrap(),
            "another agent's assistant rows do not count"
        );

        // Truncation that keeps an earlier assistant reply.
        store
            .truncate_agent_messages_from(&agent, user2.seq)
            .await
            .expect("truncate after first reply");
        assert!(store.agent_has_assistant_message(&agent).await.unwrap());
        assert!(full_check(&store, &agent).await);

        // Truncation back to the first user message drops every reply.
        store
            .truncate_agent_messages_from(&agent, user.seq + 1)
            .await
            .expect("truncate to first prompt");
        assert!(!store.agent_has_assistant_message(&agent).await.unwrap());
        assert!(!full_check(&store, &agent).await);

        // The replaceMessages swap.
        let reply = text("swapped");
        store
            .replace_agent_messages(
                &agent,
                &[ReplaceMessage {
                    role: "assistant",
                    content: &reply,
                    metadata: None,
                    created_at: &ts,
                }],
            )
            .await
            .expect("replace");
        assert!(store.agent_has_assistant_message(&agent).await.unwrap());
        assert!(full_check(&store, &agent).await);

        // A direct role UPDATE.
        sqlx::query("UPDATE agent_message SET role = 'user' WHERE agent_id = ?")
            .bind(&agent.0)
            .execute(store.write_pool())
            .await
            .expect("direct update");
        assert!(!store.agent_has_assistant_message(&agent).await.unwrap());
        assert!(!full_check(&store, &agent).await);
    }

    /// The quota-failover partial-turn probe must stay index seeks: both
    /// the `MAX(seq)` user lookup and the later-assistant test read only the
    /// `(agent_id, role, seq)` covering index, never `agent_message` rows.
    #[tokio::test]
    async fn agent_has_assistant_after_last_user_is_a_covering_index_seek() {
        let tmp = TempDb::new("test-assistant-after-user-plan");
        let store = Store::open(&tmp).await.expect("create test store");
        let plan_rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "EXPLAIN QUERY PLAN {AGENT_HAS_ASSISTANT_AFTER_LAST_USER_SQL}"
        )))
        .bind("agent-any")
        .fetch_all(store.read_pool())
        .await
        .expect("explain query plan");
        let details: Vec<String> = plan_rows.iter().map(|row| row.get("detail")).collect();
        let message_steps: Vec<&String> = details
            .iter()
            .filter(|detail| detail.contains("agent_message"))
            .collect();
        assert_eq!(message_steps.len(), 2, "plan: {details:?}");
        for detail in message_steps {
            assert!(
                detail.starts_with("SEARCH")
                    && detail.contains("INDEX idx_agent_message_agent_role_seq"),
                "probe must seek the (agent_id, role, seq) index, got {detail:?} \
                 (plan: {details:?})"
            );
        }
    }

    /// `agent_has_assistant_after_last_user` agrees with the transcript scan
    /// it replaced: no rows, a trailing user row, an answered turn, system
    /// rows interleaved after the user row, truncation, and per-agent scope.
    #[tokio::test]
    async fn agent_has_assistant_after_last_user_matches_transcript_scan() {
        use intent_core::now_iso;
        let tmp = TempDb::new("test-assistant-after-user");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-assistant-after-user".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent = AgentId("agent-assistant-after-user".to_string());
        let other = AgentId("agent-assistant-after-user-other".to_string());
        for id in [&agent, &other] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert session");
        }
        let scan = |store: &Store, id: &AgentId| {
            let store = store.clone();
            let id = id.clone();
            async move {
                let messages = store
                    .get_agent_messages(&id, None)
                    .await
                    .expect("full read");
                messages
                    .iter()
                    .rposition(|m| m.role == "user")
                    .is_some_and(|i| messages[i + 1..].iter().any(|m| m.role == "assistant"))
            }
        };
        let check = |expected: bool| {
            let store = store.clone();
            let agent = agent.clone();
            async move {
                assert_eq!(
                    store
                        .agent_has_assistant_after_last_user(&agent)
                        .await
                        .unwrap(),
                    expected
                );
                assert_eq!(scan(&store, &agent).await, expected);
            }
        };
        let text = |t: &str| serde_json::json!([{"type": "text", "text": t}]);

        check(false).await;
        store
            .append_agent_message(&agent, "assistant", &text("greeting"), &ts)
            .await
            .expect("append assistant with no user");
        check(false).await;
        let user = store
            .append_agent_message(&agent, "user", &text("q1"), &ts)
            .await
            .expect("append user");
        check(false).await;
        store
            .append_agent_message(&agent, "system", &text("model changed"), &ts)
            .await
            .expect("append system");
        check(false).await;
        store
            .append_agent_message(&agent, "assistant", &text("partial"), &ts)
            .await
            .expect("append assistant");
        check(true).await;
        assert!(
            !store
                .agent_has_assistant_after_last_user(&other)
                .await
                .unwrap(),
            "another agent's rows do not count"
        );
        store
            .append_agent_message(&agent, "user", &text("q2"), &ts)
            .await
            .expect("append user 2");
        check(false).await;
        store
            .append_agent_message(&agent, "assistant", &text("a2"), &ts)
            .await
            .expect("append assistant 2");
        check(true).await;
        store
            .truncate_agent_messages_from(&agent, user.seq + 1)
            .await
            .expect("truncate to first prompt");
        check(false).await;
    }

    /// Recompute one session's stats live from `agent_message` — the ground
    /// truth the 0103 trigger-maintained counters must always agree with.
    async fn live_message_stats(store: &Store, agent_id: &AgentId) -> (i64, i64, i64) {
        let row = sqlx::query(
            "SELECT COUNT(*) AS n, COALESCE(SUM(role = 'assistant'), 0) AS a, \
             COALESCE(SUM(OCTET_LENGTH(content)), 0) AS bytes \
             FROM agent_message WHERE agent_id = ?",
        )
        .bind(&agent_id.0)
        .fetch_one(store.read_pool())
        .await
        .expect("live stats");
        (row.get("n"), row.get("a"), row.get("bytes"))
    }

    /// Read one session's persisted 0103 counter columns.
    async fn counter_cols(store: &Store, agent_id: &AgentId) -> (i64, i64, i64) {
        let row = sqlx::query(
            "SELECT message_count, assistant_message_count, conversation_bytes \
             FROM agent_session WHERE id = ?",
        )
        .bind(&agent_id.0)
        .fetch_one(store.read_pool())
        .await
        .expect("counter columns");
        (
            row.get("message_count"),
            row.get("assistant_message_count"),
            row.get("conversation_bytes"),
        )
    }

    /// The 0103 counter columns stay consistent with a live recompute across
    /// every `agent_message` write path: append (INSERT), the
    /// `agent.replaceMessages` swap (DELETE + re-INSERT), a direct
    /// content/role UPDATE, and `agent.delete`'s cascade (session row and
    /// counters go away together, no error from the delete trigger).
    #[tokio::test]
    async fn session_stats_counters_track_all_message_write_paths() {
        use intent_core::now_iso;
        let tmp = TempDb::new("test-stats-counters");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-stats-counters".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent = AgentId("agent-stats-counters".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent, &ws_id, &ts, None))
            .await
            .expect("insert session");
        assert_eq!(counter_cols(&store, &agent).await, (0, 0, 0));

        // Append path.
        for (role, text) in [("user", "q1"), ("assistant", "a1"), ("tool", "t1")] {
            store
                .append_agent_message(
                    &agent,
                    role,
                    &serde_json::json!([{"type": "text", "text": text}]),
                    &ts,
                )
                .await
                .expect("append");
        }
        let live = live_message_stats(&store, &agent).await;
        assert_eq!(counter_cols(&store, &agent).await, live);
        assert_eq!(live.0, 3);
        assert_eq!(live.1, 1);

        // Replace path (DELETE + re-INSERT inside one transaction).
        let replacement = serde_json::json!([{"type": "text", "text": "swapped, longer body"}]);
        store
            .replace_agent_messages(
                &agent,
                &[
                    ReplaceMessage {
                        role: "assistant",
                        content: &replacement,
                        metadata: None,
                        created_at: &ts,
                    },
                    ReplaceMessage {
                        role: "assistant",
                        content: &replacement,
                        metadata: None,
                        created_at: &ts,
                    },
                ],
            )
            .await
            .expect("replace");
        let live = live_message_stats(&store, &agent).await;
        assert_eq!(counter_cols(&store, &agent).await, live);
        assert_eq!(live.0, 2);
        assert_eq!(live.1, 2);

        // Direct content/role UPDATE (the 0074-style repair path).
        sqlx::query("UPDATE agent_message SET role = 'user', content = '[]' WHERE agent_id = ?")
            .bind(&agent.0)
            .execute(store.write_pool())
            .await
            .expect("direct update");
        let live = live_message_stats(&store, &agent).await;
        assert_eq!(counter_cols(&store, &agent).await, live);
        assert_eq!(live.1, 0);

        // Session delete: cascade removes messages; the delete trigger's
        // UPDATE matches no session row and the whole sweep still succeeds.
        assert!(store
            .delete_agent_session(&ws_id, &agent)
            .await
            .expect("delete session"));
        let (n, _, _) = live_message_stats(&store, &agent).await;
        assert_eq!(n, 0, "cascade removed the messages");
    }

    /// The 0103 backfill UPDATE sets the counters correctly for rows shaped
    /// like the pre-0103 state. A fresh test DB backfills an empty
    /// `agent_message`, so without this test a defect in the backfill's
    /// `UPDATE ... FROM` join would pass every trigger test while
    /// permanently mis-setting counters on existing databases (incremental
    /// counters never self-heal). Exercised 0031-style: seed sessions with
    /// messages, corrupt the counters directly, re-run the backfill
    /// statement extracted from the migration file, and assert equality
    /// with a live recompute.
    #[tokio::test]
    async fn session_stats_backfill_recomputes_existing_rows() {
        use intent_core::now_iso;
        let migration = include_str!("../migrations/0103_agent_session_stats_counters.sql");
        let backfill_start = migration
            .rfind("UPDATE agent_session SET")
            .expect("0103 must contain the backfill UPDATE");
        let backfill = &migration[backfill_start..];

        let tmp = TempDb::new("test-stats-backfill");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-stats-backfill".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let with_msgs = AgentId("agent-backfill-msgs".to_string());
        let empty = AgentId("agent-backfill-empty".to_string());
        for agent in [&with_msgs, &empty] {
            store
                .insert_agent_session(&baseline_test_session(agent, &ws_id, &ts, None))
                .await
                .expect("insert session");
        }
        for (role, text) in [("user", "q1"), ("assistant", "a1"), ("assistant", "a2")] {
            store
                .append_agent_message(
                    &with_msgs,
                    role,
                    &serde_json::json!([{"type": "text", "text": text}]),
                    &ts,
                )
                .await
                .expect("append");
        }
        let live = live_message_stats(&store, &with_msgs).await;

        // Corrupt the counters to the pre-backfill shape (columns exist but
        // hold garbage relative to agent_message).
        sqlx::query(
            "UPDATE agent_session SET message_count = 999, \
             assistant_message_count = 999, conversation_bytes = 999 WHERE id = ?",
        )
        .bind(&with_msgs.0)
        .execute(store.write_pool())
        .await
        .expect("corrupt counters");

        sqlx::raw_sql(backfill)
            .execute(store.write_pool())
            .await
            .expect("re-run 0103 backfill");

        assert_eq!(
            counter_cols(&store, &with_msgs).await,
            live,
            "backfill must recompute counters from agent_message"
        );
        assert_eq!(
            counter_cols(&store, &empty).await,
            (0, 0, 0),
            "zero-message session keeps its column-default zeros"
        );
    }

    /// `get_agent_messages_page` returns exactly the `offset..offset+limit`
    /// window of the chronological log — matching what a caller would get by
    /// slicing `get_agent_messages` — with correct boundary behavior (first
    /// page, last partial page, out-of-range, empty log).
    #[tokio::test]
    async fn get_agent_messages_page_matches_full_read_windows() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-msg-page".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        for i in 0..5 {
            store
                .append_agent_message(
                    &agent_id,
                    if i % 2 == 0 { "user" } else { "assistant" },
                    &serde_json::json!([{"type": "text", "text": format!("msg-{i}")}]),
                    &ts,
                )
                .await
                .expect("append");
        }

        let full = store
            .get_agent_messages(&agent_id, None)
            .await
            .expect("full read");
        assert_eq!(full.len(), 5);
        assert_eq!(
            store.count_agent_messages(&agent_id).await.expect("count"),
            5
        );

        // Every window matches the equivalent slice of the full read
        // (same rows, same chronological order).
        for (offset, limit) in [(0, 2), (2, 2), (4, 2), (0, 5), (1, 3), (0, 100)] {
            let page = store
                .get_agent_messages_page(&agent_id, offset, limit)
                .await
                .expect("page read");
            let start = usize::try_from(offset)
                .expect("non-negative")
                .min(full.len());
            let end =
                (start + usize::try_from(limit).expect("value fits in usize")).min(full.len());
            let expected: Vec<_> = full[start..end].iter().map(|m| (m.seq, &m.id)).collect();
            let got: Vec<_> = page.iter().map(|m| (m.seq, &m.id)).collect();
            assert_eq!(got, expected, "window offset={offset} limit={limit}");
        }

        // Out-of-range offsets and a zero limit yield empty pages.
        for (offset, limit) in [(5, 2), (10, 3), (0, 0)] {
            let page = store
                .get_agent_messages_page(&agent_id, offset, limit)
                .await
                .expect("page read");
            assert!(page.is_empty(), "offset={offset} limit={limit}");
        }

        // Negative inputs clamp to zero rather than erroring.
        let page = store
            .get_agent_messages_page(&agent_id, -1, 2)
            .await
            .expect("negative offset");
        assert_eq!(page.len(), 2);
        assert_eq!(page[0].seq, full[0].seq);
        let page = store
            .get_agent_messages_page(&agent_id, 0, -1)
            .await
            .expect("negative limit");
        assert!(page.is_empty());

        // An agent with no messages pages to empty.
        let empty_agent = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(&empty_agent, &ws_id, &ts, None))
            .await
            .expect("insert empty session");
        let page = store
            .get_agent_messages_page(&empty_agent, 0, 10)
            .await
            .expect("empty page");
        assert!(page.is_empty());
        assert_eq!(
            store
                .count_agent_messages(&empty_agent)
                .await
                .expect("count empty"),
            0
        );
    }

    /// `get_agent_user_message_index` (`agent.listUserMessages`, §5.5)
    /// returns only user-role rows, oldest→newest, with previews bounded to
    /// the requested char count and metadata projected; other
    /// roles are excluded in SQL and an empty/unknown agent yields an empty
    /// index.
    #[tokio::test]
    async fn get_agent_user_message_index_classifies_whole_monitor_envelopes() {
        let tmp = TempDb::new("monitor-index-classification");
        let store = Store::open(&tmp).await.unwrap();
        let ts = intent_core::now_iso();
        let ws = WorkspaceId("ws-monitor-index".into());
        let agent = AgentId("agent-monitor-index".into());
        store
            .insert_workspace(&baseline_test_workspace(&ws, &ts))
            .await
            .unwrap();
        store
            .insert_agent_session(&baseline_test_session(&agent, &ws, &ts, None))
            .await
            .unwrap();
        let cases = [
            (serde_json::json!([{"text":"ordinary αβ"}]), None, false),
            (
                serde_json::json!([{"text":"legacy"}]),
                Some(
                    serde_json::json!({"type":"pr_monitor_wake","repo":"owner/repo","prNumber":4}),
                ),
                false,
            ),
            (
                serde_json::json!([{"text":"private"}]),
                Some(serde_json::json!({"type":"pr_monitor_wake","resource":null})),
                true,
            ),
            (
                serde_json::json!([{"text":"private"}]),
                Some(serde_json::json!({"type":"pr_monitor_wake","availability":{}})),
                true,
            ),
            (
                serde_json::json!([{"text":"private","messageMetadata":{"type":"pr_monitor_wake","resource":{}}},{"text":"sibling"}]),
                None,
                true,
            ),
            (
                serde_json::json!(["string block",{"text":"private","messageMetadata":{"type":"pr_monitor_wake","availability":null}}]),
                None,
                true,
            ),
            (
                serde_json::json!([{"text":"ordinary","messageMetadata":{"type":"other","resource":{}}}]),
                None,
                false,
            ),
        ];
        for (body, metadata, _) in &cases {
            store
                .append_agent_message_with_metadata(&agent, "user", body, metadata.as_ref(), &ts)
                .await
                .unwrap();
        }
        let index = store
            .get_agent_user_message_index(&agent, 10)
            .await
            .unwrap();
        assert_eq!(index.len(), cases.len());
        for (item, (_, _, qualified)) in index.iter().zip(&cases) {
            assert_eq!(item.qualified_monitor, *qualified);
            assert!(item.preview.chars().count() <= 10);
        }
    }

    #[tokio::test]
    async fn get_agent_user_message_index_filters_roles_and_bounds_previews() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-user-index".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        // Interleave user rows with other roles; one user row carries
        // metadata, one has multi-block content, one is oversized.
        let long_text = "a".repeat(500);
        let first = store
            .append_agent_message(
                &agent_id,
                "user",
                &serde_json::json!([{"type": "text", "text": "first question"}]),
                &ts,
            )
            .await
            .expect("append user 1");
        store
            .append_agent_message(
                &agent_id,
                "assistant",
                &serde_json::json!([{"type": "text", "text": "an answer"}]),
                &ts,
            )
            .await
            .expect("append assistant");
        let second = store
            .append_agent_message_with_metadata(
                &agent_id,
                "user",
                &serde_json::json!([
                    {"type": "text", "text": "second"},
                    {"type": "image", "data": "zzz"},
                    {"type": "text", "text": "part"},
                ]),
                Some(&serde_json::json!({"automated": true, "source": "hook"})),
                &ts,
            )
            .await
            .expect("append user 2");
        store
            .append_agent_message(
                &agent_id,
                "system",
                &serde_json::json!([{"type": "text", "text": "system row"}]),
                &ts,
            )
            .await
            .expect("append system");
        let third = store
            .append_agent_message(
                &agent_id,
                "user",
                &serde_json::json!([{"type": "text", "text": long_text}]),
                &ts,
            )
            .await
            .expect("append user 3");

        let items = store
            .get_agent_user_message_index(&agent_id, 300)
            .await
            .expect("user index");
        assert_eq!(items.len(), 3, "only user rows are included");
        assert_eq!(
            items.iter().map(|i| i.id.as_str()).collect::<Vec<_>>(),
            vec![first.id.as_str(), second.id.as_str(), third.id.as_str()],
            "oldest→newest order"
        );
        assert_eq!(items[0].preview, "first question");
        assert_eq!(items[0].metadata, None);
        assert_eq!(
            items[1].preview, "second part",
            "text blocks join; non-text blocks contribute nothing"
        );
        assert_eq!(
            items[1].metadata,
            Some(serde_json::json!({"source": "hook"})),
            "metadata is projected to the classification fields"
        );
        assert_eq!(
            items[2].preview.chars().count(),
            300,
            "preview bounded to the requested chars"
        );
        assert!(items[2].preview.chars().all(|c| c == 'a'));

        // A tighter bound applies per call.
        let tight = store
            .get_agent_user_message_index(&agent_id, 3)
            .await
            .expect("tight index");
        assert_eq!(tight[0].preview, "fir");

        // An agent with no messages (or an unknown id) yields an empty index.
        let empty_agent = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(&empty_agent, &ws_id, &ts, None))
            .await
            .expect("insert empty session");
        assert!(store
            .get_agent_user_message_index(&empty_agent, 300)
            .await
            .expect("empty index")
            .is_empty());
    }

    /// Regression for intent-hq/intent#8278: a busy coordinator's
    /// event-notification rows carry whole event payloads in
    /// `metadata.events`, which made the index ~20 MB. The index serves only
    /// the classification fields, trimmed inside SQL, and the SQL pre-trim
    /// agrees with the Rust projection on every shape.
    #[tokio::test]
    async fn get_agent_user_message_index_projects_heavy_metadata() {
        let tmp = TempDb::new("index-metadata-projection");
        let store = Store::open(&tmp).await.unwrap();
        let ts = intent_core::now_iso();
        let ws = WorkspaceId("ws-index-projection".into());
        let agent = AgentId("agent-index-projection".into());
        store
            .insert_workspace(&baseline_test_workspace(&ws, &ts))
            .await
            .unwrap();
        store
            .insert_agent_session(&baseline_test_session(&agent, &ws, &ts, None))
            .await
            .unwrap();
        let report = "r".repeat(64 * 1024);
        let cases = [
            (
                serde_json::json!({
                    "type": "event_notification",
                    "events": [{"type": "agent:reportToParent", "report": report}],
                    "queueInfo": {
                        "queuedAt": "2026-11-01T07:01:11Z",
                        "waitedMs": 6200,
                        "batchId": "b-1",
                        "queuedMessageId": "q-1",
                        "extra": {"big": report},
                    },
                }),
                Some(serde_json::json!({
                    "type": "event_notification",
                    "queueInfo": {"queuedAt": "2026-11-01T07:01:11Z", "waitedMs": 6200, "batchId": "b-1"},
                })),
            ),
            (
                serde_json::json!({"fromAgentId": "agent-a", "source": "system", "fromPrincipalId": "p-1", "model": "m"}),
                Some(
                    serde_json::json!({"fromAgentId": "agent-a", "source": "system", "fromPrincipalId": "p-1"}),
                ),
            ),
            (
                serde_json::json!({"type": 7, "source": {"nested": true}, "queueInfo": {"queuedAt": 1, "waitedMs": "x"}}),
                None,
            ),
            (
                serde_json::json!({"queueInfo": {"queuedMessageId": "q-2"}}),
                None,
            ),
            (serde_json::json!({"userAppMessageId": "app-1"}), None),
            (
                serde_json::json!({"queueInfo": {"waitedMs": 1.5}}),
                Some(serde_json::json!({"queueInfo": {"waitedMs": 1.5}})),
            ),
            (serde_json::json!(["not", "an", "object"]), None),
            (serde_json::json!("string metadata"), None),
        ];
        for (metadata, _) in &cases {
            store
                .append_agent_message_with_metadata(
                    &agent,
                    "user",
                    &serde_json::json!([{"type": "text", "text": "row"}]),
                    Some(metadata),
                    &ts,
                )
                .await
                .unwrap();
        }
        let index = store
            .get_agent_user_message_index(&agent, 10)
            .await
            .unwrap();
        assert_eq!(index.len(), cases.len());
        for (item, (metadata, expected)) in index.iter().zip(&cases) {
            assert_eq!(&item.metadata, expected, "projection of {metadata}");
            assert_eq!(
                &project_user_message_index_metadata(metadata),
                expected,
                "Rust projection of {metadata}"
            );
        }
        let encoded =
            serde_json::to_string(&index.iter().map(|i| i.metadata.clone()).collect::<Vec<_>>())
                .unwrap();
        assert!(
            encoded.len() < 1024,
            "heavy keys never leave the store: {encoded}"
        );
    }

    /// A paged index read serves the newest `limit` rows oldest→newest, and
    /// its `next_before_seq` walks older pages to the start without gaps or
    /// repeats.
    #[tokio::test]
    async fn get_agent_user_message_index_page_walks_newest_first() {
        let tmp = TempDb::new("index-paging");
        let store = Store::open(&tmp).await.unwrap();
        let ts = intent_core::now_iso();
        let ws = WorkspaceId("ws-index-paging".into());
        let agent = AgentId("agent-index-paging".into());
        store
            .insert_workspace(&baseline_test_workspace(&ws, &ts))
            .await
            .unwrap();
        store
            .insert_agent_session(&baseline_test_session(&agent, &ws, &ts, None))
            .await
            .unwrap();
        let mut ids = Vec::new();
        for n in 0..7 {
            let row = store
                .append_agent_message(
                    &agent,
                    "user",
                    &serde_json::json!([{"type": "text", "text": format!("user {n}")}]),
                    &ts,
                )
                .await
                .unwrap();
            ids.push(row.id);
            store
                .append_agent_message(
                    &agent,
                    "assistant",
                    &serde_json::json!([{"type": "text", "text": "reply"}]),
                    &ts,
                )
                .await
                .unwrap();
        }
        let page = |before_seq| UserMessageIndexPageRequest {
            limit: 3,
            before_seq,
        };
        let first = store
            .get_agent_user_message_index_page(&agent, 300, Some(page(None)))
            .await
            .unwrap();
        assert_eq!(
            first.items.iter().map(|i| i.id.clone()).collect::<Vec<_>>(),
            ids[4..].to_vec(),
            "newest rows, oldest→newest"
        );
        let mut walked: Vec<String> = first.items.iter().map(|i| i.id.clone()).collect();
        let mut cursor = first.next_before_seq;
        let mut pages = 1;
        while let Some(before_seq) = cursor {
            let next = store
                .get_agent_user_message_index_page(&agent, 300, Some(page(Some(before_seq))))
                .await
                .unwrap();
            let mut older: Vec<String> = next.items.iter().map(|i| i.id.clone()).collect();
            older.append(&mut walked);
            walked = older;
            cursor = next.next_before_seq;
            pages += 1;
        }
        assert_eq!(pages, 3);
        assert_eq!(walked, ids, "pages cover every user row exactly once");

        let exact = store
            .get_agent_user_message_index_page(
                &agent,
                300,
                Some(UserMessageIndexPageRequest {
                    limit: 7,
                    before_seq: None,
                }),
            )
            .await
            .unwrap();
        assert_eq!(exact.items.len(), 7);
        assert_eq!(exact.next_before_seq, None, "no older rows remain");
    }

    /// The SQL preview extraction (`MESSAGE_FTS_TEXT_SQL` + `substr`) shapes:
    /// bare strings pass through, block arrays join their `text` fields,
    /// non-string/array shapes fall back to compact JSON, and truncation is
    /// char-boundary safe on multi-byte text (`SQLite` `substr` counts
    /// characters, not bytes).
    #[tokio::test]
    async fn user_message_preview_shapes_and_truncation() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-preview-shapes".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");

        // Each case gets its own agent so one call reads one shape.
        let preview_of = |content: serde_json::Value, chars: usize| {
            let store = &store;
            let ws_id = ws_id.clone();
            let ts = ts.clone();
            async move {
                let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
                store
                    .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
                    .await
                    .expect("insert session");
                store
                    .append_agent_message(&agent_id, "user", &content, &ts)
                    .await
                    .expect("append");
                let items = store
                    .get_agent_user_message_index(&agent_id, chars)
                    .await
                    .expect("index");
                items[0].preview.clone()
            }
        };

        assert_eq!(
            preview_of(serde_json::json!("plain string"), 300).await,
            "plain string"
        );
        assert_eq!(
            preview_of(serde_json::json!("plain string"), 5).await,
            "plain"
        );
        assert_eq!(
            preview_of(
                serde_json::json!([
                    {"type": "text", "text": "one"},
                    {"type": "tool_use", "name": "t"},
                    {"type": "text", "text": "two"},
                ]),
                300
            )
            .await,
            "one two"
        );
        assert_eq!(
            preview_of(serde_json::json!({"weird": "shape"}), 300).await,
            r#"{"weird":"shape"}"#
        );
        // Char-boundary-safe truncation on multi-byte text.
        let multibyte = "é".repeat(10);
        assert_eq!(preview_of(serde_json::json!(multibyte), 4).await, "éééé");
    }

    /// `get_agent_session_summary` returns the session row with `messages`
    /// empty even when a transcript exists, and maps an unknown id to
    /// `NotFound` (matching `get_agent_session_with_transcript`).
    #[tokio::test]
    async fn get_agent_session_summary_excludes_messages() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-summary".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");
        for role in ["user", "assistant"] {
            store
                .append_agent_message(
                    &agent_id,
                    role,
                    &serde_json::json!([{"type": "text", "text": role}]),
                    &ts,
                )
                .await
                .expect("append");
        }

        let summary = store
            .get_agent_session_summary(&agent_id)
            .await
            .expect("summary");
        assert_eq!(summary.id, agent_id);
        assert_eq!(summary.workspace_id, ws_id);
        assert_eq!(summary.name, "Baseline");
        assert!(
            summary.messages.is_empty(),
            "summary must not hydrate the message log"
        );

        let missing = AgentId("agent-missing".to_string());
        match store.get_agent_session_summary(&missing).await {
            Err(Error::NotFound(_)) => {}
            other => panic!("expected NotFound, got {other:?}"),
        }
    }

    /// A summary omits `system_prompt` (and the other heavy columns), and the
    /// only way to persist a change found through one is to re-read the full
    /// row: `AgentSessionSummary` cannot reach `update_agent_session` (pinned
    /// at compile time by `tests/compile_fail.rs`). This guards
    /// the runtime half: the full-row re-read keeps `system_prompt`, so the
    /// write-back cannot clear it.
    #[tokio::test]
    async fn summary_lacks_heavy_columns_and_full_row_write_back_keeps_system_prompt() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-summary-write".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.system_prompt = Some("keep me".to_string());
        session.initial_message = Some("first".to_string());
        store
            .insert_agent_session(&session)
            .await
            .expect("insert session");

        let summary = store
            .get_agent_session_summary(&agent_id)
            .await
            .expect("summary");
        assert_eq!(summary.system_prompt, None, "summary omits system_prompt");
        assert_eq!(
            summary.initial_message, None,
            "summary omits initial_message"
        );

        let mut full = store
            .get_agent_session_without_messages(&agent_id)
            .await
            .expect("full row");
        full.name = "Renamed".to_string();
        store
            .update_agent_session(&ws_id, &full)
            .await
            .expect("update");

        let stored = store
            .get_agent_session_without_messages(&agent_id)
            .await
            .expect("re-read");
        assert_eq!(stored.name, "Renamed");
        assert_eq!(stored.system_prompt.as_deref(), Some("keep me"));
        assert_eq!(stored.initial_message.as_deref(), Some("first"));
    }

    /// `AgentSessionSummary::from_session` strips the heavy columns and the
    /// message log, so a summary built from a full row has the same shape as
    /// a summary read.
    #[test]
    fn summary_from_session_strips_heavy_columns() {
        let ts = intent_core::now_iso();
        let ws_id = WorkspaceId("ws-summary-shape".to_string());
        let agent_id = AgentId("agent-summary-shape".to_string());
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.system_prompt = Some("prompt".to_string());
        session.initial_message = Some("first".to_string());
        session.image_blocks = Some(serde_json::json!([{"type": "image"}]));
        let summary = AgentSessionSummary::from_session(session);
        assert_eq!(summary.system_prompt, None);
        assert_eq!(summary.initial_message, None);
        assert_eq!(summary.image_blocks, None);
        assert!(summary.messages.is_empty());
        assert_eq!(summary.into_read_only_session().id, agent_id);
    }

    /// `get_agent_statuses` returns every requested id's persisted status in
    /// one batched query, skips ids without a session row, skips (rather
    /// than fails on) a row whose stored status does not decode, and returns
    /// empty for an empty id list (intent-hq/monorepo#3018 — the
    /// `agent.getSubscriptions` `agentStatuses` projection).
    #[tokio::test]
    async fn get_agent_statuses_batches_ids_and_skips_missing() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-statuses".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let idle = AgentId(format!("agent-{}", Uuid::new_v4()));
        let active = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(&idle, &ws_id, &ts, None))
            .await
            .expect("insert idle session");
        let mut active_session = baseline_test_session(&active, &ws_id, &ts, None);
        active_session.status = AgentStatus::Active;
        store
            .insert_agent_session(&active_session)
            .await
            .expect("insert active session");

        // A row whose persisted status no longer decodes (e.g. a daemon
        // downgrade after a newer build wrote a new variant) must be
        // skipped, not fail the whole batch.
        let corrupt = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(&corrupt, &ws_id, &ts, None))
            .await
            .expect("insert corrupt session");
        sqlx::query("UPDATE agent_session SET status = 'from-the-future' WHERE id = ?")
            .bind(&corrupt.0)
            .execute(store.write_pool())
            .await
            .expect("write undecodable status");

        let missing = AgentId("agent-missing".to_string());
        let mut statuses = store
            .get_agent_statuses(&[idle.clone(), active.clone(), missing, corrupt])
            .await
            .expect("batched statuses");
        statuses.sort_by(|a, b| a.0 .0.cmp(&b.0 .0));
        let mut expected = vec![(idle, AgentStatus::Idle), (active, AgentStatus::Active)];
        expected.sort_by(|a, b| a.0 .0.cmp(&b.0 .0));
        assert_eq!(statuses, expected);

        assert!(store
            .get_agent_statuses(&[])
            .await
            .expect("empty id list")
            .is_empty());
    }

    /// `get_agent_session_updated_at_batch` returns the `updated_at` of every
    /// requested id that has a session row in one batched query, omits ids
    /// without a row, and issues no statement for an empty id list
    /// (intent-hq/intent#5626 — the `agent.listActive` busy-set read).
    #[tokio::test]
    async fn get_agent_session_updated_at_batch_returns_present_ids_only() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-updated-at-batch".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let first = AgentId(format!("agent-{}", Uuid::new_v4()));
        let second = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(&first, &ws_id, &ts, None))
            .await
            .expect("insert first session");
        store
            .insert_agent_session(&baseline_test_session(&second, &ws_id, &ts, None))
            .await
            .expect("insert second session");
        let first_updated_at = store
            .get_agent_session_updated_at(&first)
            .await
            .expect("first updated_at");
        let second_updated_at = store
            .get_agent_session_updated_at(&second)
            .await
            .expect("second updated_at");

        let missing = AgentId("agent-missing".to_string());
        let batch = store
            .get_agent_session_updated_at_batch(&[first.clone(), missing.clone(), second.clone()])
            .await
            .expect("batched updated_at");
        assert_eq!(
            batch.len(),
            2,
            "missing id is absent, not an error: {batch:?}"
        );
        assert_eq!(batch.get(&first), Some(&first_updated_at));
        assert_eq!(batch.get(&second), Some(&second_updated_at));
        assert!(!batch.contains_key(&missing));

        // An empty id list must not touch the pool at all: with the pools
        // closed any statement would fail, so `Ok(empty)` proves none ran.
        store.close().await;
        assert!(store
            .get_agent_session_updated_at_batch(&[])
            .await
            .expect("empty id list issues no statement")
            .is_empty());
    }

    /// `update_agent_session_metadata` writes only `metadata` + `updated_at`:
    /// columns absent from the summary projection (`system_prompt`) survive,
    /// and the write is workspace-scoped (`NotFound` on mismatch or missing).
    #[tokio::test]
    async fn update_agent_session_metadata_targets_only_metadata() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-meta".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.system_prompt = Some("keep this prompt".to_string());
        store
            .insert_agent_session(&session)
            .await
            .expect("insert session");

        let metadata = serde_json::json!({ "dismissedQuestionsMessageId": "msg-1" });
        let later = now_iso();
        store
            .update_agent_session_metadata(&ws_id, &agent_id, Some(&metadata), &later)
            .await
            .expect("update metadata");

        let after = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(after.metadata, Some(metadata.clone()));
        assert_eq!(after.updated_at, later);
        assert_eq!(
            after.system_prompt.as_deref(),
            Some("keep this prompt"),
            "targeted metadata write must not touch system_prompt"
        );

        // Workspace mismatch and unknown id both surface as NotFound.
        let other_ws = WorkspaceId("ws-meta-other".to_string());
        match store
            .update_agent_session_metadata(&other_ws, &agent_id, Some(&metadata), &later)
            .await
        {
            Err(Error::NotFound(_)) => {}
            other => panic!("expected NotFound on workspace mismatch, got {other:?}"),
        }
        let missing = AgentId("agent-meta-missing".to_string());
        match store
            .update_agent_session_metadata(&ws_id, &missing, Some(&metadata), &later)
            .await
        {
            Err(Error::NotFound(_)) => {}
            other => panic!("expected NotFound on unknown id, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn chief_prompt_version_survives_reopen_and_all_summary_paths() {
        use intent_core::{chief_prompt_version, AgentListRowScope, AgentLite};
        use serde_json::json;

        let tmp = TempDb::new("chief-prompt-version");
        let store = Store::open(&tmp).await.unwrap();
        let ws = WorkspaceId::from("ws-prompt-version");
        let ts = intent_core::now_iso();
        store
            .insert_workspace(&baseline_test_workspace(&ws, &ts))
            .await
            .unwrap();
        for (index, metadata) in [
            None,
            Some(json!({})),
            Some(json!({"chiefPromptVersion": null})),
            Some(json!({"chiefPromptVersion": 3})),
            Some(json!({"chiefPromptVersion": u32::MAX})),
            Some(json!({"chiefPromptVersion": "3"})),
            Some(json!({"chiefPromptVersion": -1})),
            Some(json!({"chiefPromptVersion": 3.0})),
            Some(json!({"chiefPromptVersion": u64::MAX})),
        ]
        .into_iter()
        .enumerate()
        {
            let id = AgentId::from(format!("agent-version-{index}"));
            let mut session = baseline_test_session(&id, &ws, &ts, None);
            session.metadata = metadata;
            store.insert_agent_session(&session).await.unwrap();
        }
        drop(store);
        let store = Store::open(&tmp).await.unwrap();
        let mut paths = vec![
            store.list_agent_session_summaries(&ws).await.unwrap(),
            store
                .list_active_agent_session_summaries(&ws)
                .await
                .unwrap(),
            store
                .list_scoped_agent_session_summaries(&ws, &AgentListRowScope::TopLevel)
                .await
                .unwrap(),
            store
                .list_agent_session_summaries_by_workspace(std::slice::from_ref(&ws))
                .await
                .unwrap()
                .remove(&ws)
                .unwrap(),
        ];
        let full = store
            .list_agent_sessions_with_transcripts(&ws)
            .await
            .unwrap();
        let mut individual = Vec::new();
        for session in &full {
            individual.push(store.get_agent_session_summary(&session.id).await.unwrap());
        }
        paths.push(individual);
        for rows in paths {
            assert_eq!(rows.len(), full.len());
            for row in rows {
                let original = full.iter().find(|s| s.id == row.id).unwrap();
                assert_eq!(row.metadata, original.metadata);
                let expected = original.metadata.as_ref().and_then(chief_prompt_version);
                let lite = AgentLite::from_session(
                    row.into_read_only_session(),
                    0,
                    None,
                    None,
                    None,
                    None,
                    None,
                );
                assert_eq!(lite.metadata.chief_prompt_version, expected);
                assert_eq!(
                    serde_json::to_value(lite).unwrap()["metadata"]
                        .get("chiefPromptVersion")
                        .cloned(),
                    expected.map(|v| json!(v))
                );
            }
        }
    }

    /// The batch summary read behind `workspace.list` pages drops the
    /// prompt copies agents persist in `metadata` in SQL, so a page never
    /// transfers or parses them. Every other key, non-object metadata and
    /// NULL come back unchanged, and malformed metadata still fails the read
    /// (the list then falls back to per-workspace reads).
    #[tokio::test]
    async fn batch_summaries_drop_prompt_copies_from_metadata() {
        use serde_json::json;

        let tmp = TempDb::new("batch-summary-prompts");
        let store = Store::open(&tmp).await.unwrap();
        let ws = WorkspaceId::from("ws-batch-prompts");
        let ts = intent_core::now_iso();
        store
            .insert_workspace(&baseline_test_workspace(&ws, &ts))
            .await
            .unwrap();
        let kept = json!({
            "specialistName": "Developer",
            "lastSeenMessageId": "msg-1",
            "pendingQuestionsMessageId": "msg-2",
            "nested": {"behaviorPrompt": "kept below the top level"},
        });
        let mut heavy = kept.clone();
        for key in [
            "behaviorPrompt",
            "specialistGeneratedBehaviorPrompt",
            "initialMessage",
        ] {
            heavy[key] = json!("x".repeat(4096));
        }
        let cases = [
            (Some(heavy), Some(kept.clone())),
            (Some(kept.clone()), Some(kept)),
            (Some(json!({"initialMessage": "only"})), Some(json!({}))),
            (
                Some(json!(["behaviorPrompt"])),
                Some(json!(["behaviorPrompt"])),
            ),
            (None, None),
        ];
        for (index, (metadata, _)) in cases.iter().enumerate() {
            let id = AgentId::from(format!("agent-prompts-{index}"));
            let mut session = baseline_test_session(&id, &ws, &ts, None);
            session.metadata.clone_from(metadata);
            store.insert_agent_session(&session).await.unwrap();
        }
        let rows = store
            .list_agent_session_summaries_by_workspace(std::slice::from_ref(&ws))
            .await
            .unwrap()
            .remove(&ws)
            .unwrap();
        assert_eq!(rows.len(), cases.len());
        for (index, (_, expected)) in cases.iter().enumerate() {
            let id = format!("agent-prompts-{index}");
            let row = rows.iter().find(|row| row.id.0 == id).unwrap();
            assert_eq!(&row.metadata, expected, "{id}");
        }
        sqlx::query("UPDATE agent_session SET metadata = '{not json' WHERE id = ?")
            .bind("agent-prompts-1")
            .execute(store.write_pool())
            .await
            .unwrap();
        assert!(store
            .list_agent_session_summaries_by_workspace(std::slice::from_ref(&ws))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn chief_prompt_version_cannot_be_resurrected_by_stale_full_row_write() {
        use serde_json::json;

        let tmp = TempDb::new("chief-version-stale-write");
        let store = Store::open(&tmp).await.unwrap();
        let ws = WorkspaceId::from("ws-version-stale");
        let id = AgentId::from("agent-version-stale");
        let ts = intent_core::now_iso();
        store
            .insert_workspace(&baseline_test_workspace(&ws, &ts))
            .await
            .unwrap();
        let mut stale = baseline_test_session(&id, &ws, &ts, None);
        stale.metadata = Some(json!({"chiefPromptVersion": 3, "behaviorPrompt": "Assistant"}));
        store.insert_agent_session(&stale).await.unwrap();
        store.update_agent_session(&ws, &stale).await.unwrap();
        assert_eq!(
            store
                .get_agent_session_with_transcript(&id)
                .await
                .unwrap()
                .metadata
                .as_ref()
                .and_then(intent_core::chief_prompt_version),
            Some(3)
        );

        let mut invalidated = stale.clone();
        invalidated
            .metadata
            .as_mut()
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("chiefPromptVersion");
        store.update_agent_session(&ws, &invalidated).await.unwrap();
        stale.name = "Renamed by stale writer".into();
        stale.metadata.as_mut().unwrap()["unrelated"] = json!("preserved");
        store.update_agent_session(&ws, &stale).await.unwrap();
        let after = store.get_agent_session_with_transcript(&id).await.unwrap();
        assert_eq!(after.name, stale.name);
        assert_eq!(
            after.metadata,
            Some(json!({"behaviorPrompt": "Assistant", "unrelated": "preserved"}))
        );
    }

    /// `set_agent_session_metadata_key` writes exactly one key in SQL:
    /// sibling keys survive (no whole-column clobber), a NULL column starts
    /// from `{}`, a non-object column is preserved under
    /// `priorNonObjectMetadata`, `system_prompt` is untouched, the CAS guard
    /// enforces expected-absent / expected-value semantics (guard miss →
    /// `Ok(false)`, no write), and missing/mismatched sessions are `NotFound`.
    #[tokio::test]
    async fn set_agent_session_metadata_key_atomic_and_guarded() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-meta-key".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut session = baseline_test_session(&agent_id, &ws_id, &ts, None);
        session.system_prompt = Some("keep this prompt".to_string());
        store
            .insert_agent_session(&session)
            .await
            .expect("insert session");

        // NULL column + expected-absent guard: writes, starting from {}.
        let wrote = store
            .set_agent_session_metadata_key(
                &ws_id,
                &agent_id,
                "lastSeenMessageId",
                "msg-1",
                Some(None),
                Some(&now_iso()),
            )
            .await
            .expect("first write");
        assert!(wrote, "expected-absent guard must pass on a NULL column");

        // Sibling key written unconditionally: both keys coexist.
        let wrote = store
            .set_agent_session_metadata_key(
                &ws_id,
                &agent_id,
                "dismissedQuestionsMessageId",
                "msg-q",
                None,
                Some(&now_iso()),
            )
            .await
            .expect("sibling write");
        assert!(wrote);
        let after = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        let metadata = after.metadata.as_ref().expect("metadata");
        assert_eq!(metadata["lastSeenMessageId"], serde_json::json!("msg-1"));
        assert_eq!(
            metadata["dismissedQuestionsMessageId"],
            serde_json::json!("msg-q")
        );
        assert_eq!(
            after.system_prompt.as_deref(),
            Some("keep this prompt"),
            "single-key metadata write must not touch system_prompt"
        );

        // CAS guard miss: expected value no longer current → Ok(false), no write.
        let wrote = store
            .set_agent_session_metadata_key(
                &ws_id,
                &agent_id,
                "lastSeenMessageId",
                "msg-stale",
                Some(Some("msg-0")),
                Some(&now_iso()),
            )
            .await
            .expect("guard miss is not an error");
        assert!(!wrote, "stale expected value must not write");
        let after = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(
            after.metadata.as_ref().expect("metadata")["lastSeenMessageId"],
            serde_json::json!("msg-1"),
            "guard miss must leave the key untouched"
        );

        // CAS guard hit: expected current value → writes.
        let wrote = store
            .set_agent_session_metadata_key(
                &ws_id,
                &agent_id,
                "lastSeenMessageId",
                "msg-2",
                Some(Some("msg-1")),
                Some(&now_iso()),
            )
            .await
            .expect("guard hit");
        assert!(wrote);
        let after = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        let metadata = after.metadata.as_ref().expect("metadata");
        assert_eq!(metadata["lastSeenMessageId"], serde_json::json!("msg-2"));
        assert_eq!(
            metadata["dismissedQuestionsMessageId"],
            serde_json::json!("msg-q"),
            "sibling key must survive the guarded write"
        );

        // Non-object column: preserved under `priorNonObjectMetadata`.
        let legacy = AgentId(format!("agent-{}", Uuid::new_v4()));
        let mut legacy_session = baseline_test_session(&legacy, &ws_id, &ts, None);
        legacy_session.metadata = Some(serde_json::json!("legacy-string"));
        store
            .insert_agent_session(&legacy_session)
            .await
            .expect("insert legacy session");
        let wrote = store
            .set_agent_session_metadata_key(
                &ws_id,
                &legacy,
                "lastSeenMessageId",
                "msg-1",
                None,
                Some(&now_iso()),
            )
            .await
            .expect("legacy write");
        assert!(wrote);
        let after = store
            .get_agent_session_with_transcript(&legacy)
            .await
            .expect("get");
        let metadata = after.metadata.as_ref().expect("metadata");
        assert_eq!(metadata["lastSeenMessageId"], serde_json::json!("msg-1"));
        assert_eq!(
            metadata["priorNonObjectMetadata"],
            serde_json::json!("legacy-string"),
            "prior non-object metadata must be preserved, not dropped"
        );

        // Workspace mismatch / unknown id: NotFound (guarded and unguarded).
        let other_ws = WorkspaceId("ws-meta-key-other".to_string());
        for expected in [None, Some(Some("msg-2"))] {
            match store
                .set_agent_session_metadata_key(
                    &other_ws,
                    &agent_id,
                    "lastSeenMessageId",
                    "msg-3",
                    expected,
                    Some(&now_iso()),
                )
                .await
            {
                Err(Error::NotFound(_)) => {}
                other => panic!("expected NotFound on workspace mismatch, got {other:?}"),
            }
        }
        let missing = AgentId("agent-meta-key-missing".to_string());
        match store
            .set_agent_session_metadata_key(
                &ws_id,
                &missing,
                "lastSeenMessageId",
                "msg-3",
                Some(None),
                Some(&now_iso()),
            )
            .await
        {
            Err(Error::NotFound(_)) => {}
            other => panic!("expected NotFound on unknown id, got {other:?}"),
        }
    }

    /// Regression (intent-hq/intent#1466): `set_agent_session_metadata_key`
    /// refreshes `updated_at` only when asked. `Some(ts)` stamps the row
    /// (the activity-flavored callers), `None` writes the key and leaves
    /// `updated_at` exactly where it was (the seen-marker path), with the
    /// CAS guard and `NotFound` semantics unchanged either way.
    #[tokio::test]
    async fn set_agent_session_metadata_key_updated_at_is_optional() {
        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let pinned = "2020-01-03T00:00:00Z";
        let ws_id = WorkspaceId("ws-meta-key-ts".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, pinned))
            .await
            .expect("insert workspace");
        let agent_id = AgentId(format!("agent-{}", Uuid::new_v4()));
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, pinned, None))
            .await
            .expect("insert session");

        // No-touch variant: key written, `updated_at` untouched (guarded).
        let wrote = store
            .set_agent_session_metadata_key(
                &ws_id,
                &agent_id,
                "lastSeenMessageId",
                "msg-1",
                Some(None),
                None,
            )
            .await
            .expect("no-touch write");
        assert!(wrote);
        let after = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(
            after.metadata.as_ref().expect("metadata")["lastSeenMessageId"],
            serde_json::json!("msg-1")
        );
        assert_eq!(
            after.updated_at, pinned,
            "updated_at: None must leave the column untouched"
        );

        // No-touch guard miss: still Ok(false), still no bump.
        let wrote = store
            .set_agent_session_metadata_key(
                &ws_id,
                &agent_id,
                "lastSeenMessageId",
                "msg-stale",
                Some(Some("msg-0")),
                None,
            )
            .await
            .expect("guard miss is not an error");
        assert!(!wrote);
        let after = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(after.updated_at, pinned);

        // Default variant: `Some(ts)` still refreshes the column.
        let later = "2021-06-01T00:00:00Z";
        let wrote = store
            .set_agent_session_metadata_key(
                &ws_id,
                &agent_id,
                "dismissedQuestionsMessageId",
                "msg-q",
                None,
                Some(later),
            )
            .await
            .expect("stamping write");
        assert!(wrote);
        let after = store
            .get_agent_session_with_transcript(&agent_id)
            .await
            .expect("get");
        assert_eq!(
            after.updated_at, later,
            "updated_at: Some(ts) must refresh the column"
        );
        assert_eq!(
            after.metadata.as_ref().expect("metadata")["lastSeenMessageId"],
            serde_json::json!("msg-1"),
            "sibling key must survive"
        );

        // No-touch on a missing session is still NotFound.
        let missing = AgentId("agent-meta-key-ts-missing".to_string());
        match store
            .set_agent_session_metadata_key(
                &ws_id,
                &missing,
                "lastSeenMessageId",
                "msg-3",
                None,
                None,
            )
            .await
        {
            Err(Error::NotFound(_)) => {}
            other => panic!("expected NotFound on unknown id, got {other:?}"),
        }
    }

    /// `get_agent_session_message_projections` returns one entry per session
    /// (zero-message sessions included) with the correct count and the
    /// highest-`seq` user/assistant rows, scoped to the workspace, without
    /// decoding any `content` beyond those last rows — proven by a
    /// malformed-JSON content row parked mid-transcript, which would error
    /// the query if it were ever decoded.
    #[tokio::test]
    async fn session_message_projections_bounded_and_correct() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-proj".to_string());
        let other_ws = WorkspaceId("ws-proj-other".to_string());
        for ws in [&ws_id, &other_ws] {
            store
                .insert_workspace(&baseline_test_workspace(ws, &ts))
                .await
                .expect("insert workspace");
        }

        // empty: session with no messages at all.
        let empty = AgentId("agent-proj-empty".to_string());
        // user_only: a single user message, no assistant.
        let user_only = AgentId("agent-proj-user-only".to_string());
        // full: user/assistant/tool traffic, including a malformed-content
        // row that is neither the last user nor the last assistant message.
        let full = AgentId("agent-proj-full".to_string());
        for id in [&empty, &user_only, &full] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert session");
        }
        // foreign: identical traffic in another workspace, must not appear.
        let foreign = AgentId("agent-proj-foreign".to_string());
        store
            .insert_agent_session(&baseline_test_session(&foreign, &other_ws, &ts, None))
            .await
            .expect("insert session");

        store
            .append_agent_message(
                &user_only,
                "user",
                &serde_json::json!([{"type": "text", "text": "only"}]),
                &ts,
            )
            .await
            .expect("append");

        for (role, text) in [
            ("user", "q1"),
            ("assistant", "a1"),
            ("tool", "t1"),
            ("user", "q2"),
            ("assistant", "a2"),
        ] {
            for agent in [&full, &foreign] {
                store
                    .append_agent_message(
                        agent,
                        role,
                        &serde_json::json!([{"type": "text", "text": text}]),
                        &ts,
                    )
                    .await
                    .expect("append");
            }
        }
        // Park a NON-last user row with malformed content JSON between the
        // real rows (seq 5 < the final user/assistant appends below): the
        // projection must never touch content beyond the last user/assistant
        // rows.
        sqlx::query(
            "INSERT INTO agent_message (id, agent_id, seq, role, content, created_at) \
             VALUES (?,?,?,?,?,?)",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(&full.0)
        .bind(5_i64)
        .bind("user")
        .bind("{not-valid-json")
        .bind(&ts)
        .execute(store.write_pool())
        .await
        .expect("insert malformed row");
        for (role, text) in [("user", "q3"), ("assistant", "a3")] {
            store
                .append_agent_message(
                    &full,
                    role,
                    &serde_json::json!([{"type": "text", "text": text}]),
                    &ts,
                )
                .await
                .expect("append last rows");
        }

        let projections = store
            .get_agent_session_message_projections(&ws_id)
            .await
            .expect("projections");
        assert_eq!(
            projections.len(),
            3,
            "one entry per session in the workspace, foreign excluded"
        );

        let p = projections.get(&empty.0).expect("empty entry");
        assert_eq!(p.message_count, 0);
        assert!(p.last_assistant_text_blocks.is_none());
        assert!(p.last_user_text_blocks.is_none());

        let p = projections.get(&user_only.0).expect("user-only entry");
        assert_eq!(p.message_count, 1);
        assert!(p.last_assistant_text_blocks.is_none());
        assert_eq!(
            p.last_user_text_blocks,
            Some(vec!["only".to_string()]),
            "last user text blocks"
        );

        let p = projections.get(&full.0).expect("full entry");
        // 5 appended + 1 malformed + last user + last assistant (tool rows count).
        assert_eq!(p.message_count, 8);
        assert_eq!(
            p.last_user_text_blocks,
            Some(vec!["q3".to_string()]),
            "last user text blocks"
        );
        assert_eq!(
            p.last_assistant_text_blocks,
            Some(vec!["a3".to_string()]),
            "last assistant text blocks"
        );
    }

    /// `get_agent_session_message_projection` (per-session, monorepo#981)
    /// returns the same shape/values as the workspace-wide variant's entry
    /// for that agent — for an empty session, a user-only session, and a full
    /// session with mixed traffic (including a malformed non-last content row
    /// proving nothing beyond the last user/assistant rows is decoded).
    #[tokio::test]
    async fn per_session_message_projection_matches_workspace_variant() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-proj-single".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");

        let empty = AgentId("agent-single-empty".to_string());
        let user_only = AgentId("agent-single-user-only".to_string());
        let full = AgentId("agent-single-full".to_string());
        for id in [&empty, &user_only, &full] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert session");
        }

        store
            .append_agent_message(
                &user_only,
                "user",
                &serde_json::json!([{"type": "text", "text": "only"}]),
                &ts,
            )
            .await
            .expect("append");

        for (role, text) in [
            ("user", "q1"),
            ("assistant", "a1"),
            ("tool", "t1"),
            ("user", "q2"),
            ("assistant", "a2"),
        ] {
            store
                .append_agent_message(
                    &full,
                    role,
                    &serde_json::json!([{"type": "text", "text": text}]),
                    &ts,
                )
                .await
                .expect("append");
        }
        // Malformed non-last user row: the projection must never touch
        // content beyond the last user/assistant rows.
        sqlx::query(
            "INSERT INTO agent_message (id, agent_id, seq, role, content, created_at) \
             VALUES (?,?,?,?,?,?)",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(&full.0)
        .bind(5_i64)
        .bind("user")
        .bind("{not-valid-json")
        .bind(&ts)
        .execute(store.write_pool())
        .await
        .expect("insert malformed row");
        for (role, text) in [("user", "q3"), ("assistant", "a3")] {
            store
                .append_agent_message(
                    &full,
                    role,
                    &serde_json::json!([{"type": "text", "text": text}]),
                    &ts,
                )
                .await
                .expect("append");
        }

        let workspace_wide = store
            .get_agent_session_message_projections(&ws_id)
            .await
            .expect("workspace projections");
        for agent in [&empty, &user_only, &full] {
            let per_session = store
                .get_agent_session_message_projection(agent)
                .await
                .expect("per-session projection");
            let expected = workspace_wide.get(&agent.0).expect("workspace entry");
            assert_eq!(
                per_session.message_count, expected.message_count,
                "message_count mismatch for {agent:?}"
            );
            assert_eq!(per_session, *expected, "projection mismatch for {agent:?}");
        }
    }

    /// P1b: the projection never returns unbounded text. Multi-MB winner
    /// text blocks come back capped at [`PROJECTION_TEXT_BLOCK_CAP`] — the
    /// user block's HEAD and the assistant block's TAIL (so the final
    /// response line and trailing `<agent_digest>` span survive) — while
    /// short blocks pass through unchanged. Non-text / non-object blocks are
    /// skipped. A row written via raw SQL (bypassing write-time preview
    /// maintenance) leaves the preview column NULL regardless of its
    /// content, so its projection degrades to `None` rather than being
    /// computed from `agent_message.content`.
    #[tokio::test]
    async fn projection_text_blocks_bounded_and_tolerant() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-proj-bounded".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");

        let big = AgentId("agent-proj-big".to_string());
        let malformed = AgentId("agent-proj-malformed".to_string());
        let non_array = AgentId("agent-proj-non-array".to_string());
        for id in [&big, &malformed, &non_array] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert session");
        }

        let cap = PROJECTION_TEXT_BLOCK_CAP as usize;
        let big_user = format!("user-head-{}", "u".repeat(2 * 1024 * 1024));
        let big_assistant = format!(
            "{}\nFinal answer line\n<agent_digest>big digest</agent_digest>",
            "a".repeat(2 * 1024 * 1024)
        );
        store
            .append_agent_message(
                &big,
                "user",
                &serde_json::json!([
                    {"type": "text", "text": big_user},
                    {"type": "tool_use", "name": "t", "toolCallId": "c1"},
                    "bare-string-block",
                    {"type": "text"},
                    {"type": "text", "text": "short tail block"},
                ]),
                &ts,
            )
            .await
            .expect("append big user");
        store
            .append_agent_message(
                &big,
                "assistant",
                &serde_json::json!([{"type": "text", "text": big_assistant}]),
                &ts,
            )
            .await
            .expect("append big assistant");

        sqlx::query(
            "INSERT INTO agent_message (id, agent_id, seq, role, content, created_at) \
             VALUES (?,?,?,?,?,?)",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(&malformed.0)
        .bind(0_i64)
        .bind("user")
        .bind("{not-valid-json")
        .bind(&ts)
        .execute(store.write_pool())
        .await
        .expect("insert malformed winner");
        store
            .append_agent_message(&non_array, "user", &serde_json::json!("plain string"), &ts)
            .await
            .expect("append non-array");

        let projections = store
            .get_agent_session_message_projections(&ws_id)
            .await
            .expect("projections");

        let p = projections.get(&big.0).expect("big entry");
        let user_blocks = p.last_user_text_blocks.as_ref().expect("user blocks");
        assert_eq!(user_blocks.len(), 2, "only text blocks with string text");
        assert_eq!(user_blocks[0].chars().count(), cap, "user block capped");
        assert!(
            user_blocks[0].starts_with("user-head-"),
            "user block keeps its head"
        );
        assert_eq!(user_blocks[1], "short tail block");
        let assistant_blocks = p
            .last_assistant_text_blocks
            .as_ref()
            .expect("assistant blocks");
        assert_eq!(assistant_blocks.len(), 1);
        assert_eq!(
            assistant_blocks[0].chars().count(),
            cap,
            "assistant block capped"
        );
        assert!(
            assistant_blocks[0].ends_with("</agent_digest>"),
            "assistant block keeps its tail"
        );
        assert!(
            assistant_blocks[0].contains("Final answer line"),
            "final response line survives the cap"
        );

        // The malformed row was inserted via raw SQL, bypassing write-time
        // preview maintenance: its preview column is still NULL, so the
        // projection degrades to `None` rather than reading the row's
        // (malformed) content.
        let p = projections.get(&malformed.0).expect("malformed entry");
        assert_eq!(p.message_count, 1, "malformed count");
        assert!(
            p.last_user_text_blocks.is_none(),
            "malformed winner's untouched NULL column degrades to None"
        );
        let per_agent = store
            .get_agent_session_message_projection(&malformed)
            .await
            .expect("per-agent projection");
        assert_eq!(per_agent, *p, "malformed per-agent parity");

        // The non-array append went through the write path, which stores the
        // projection form `"[]"` for a non-array winner.
        let p = projections.get(&non_array.0).expect("non-array entry");
        assert_eq!(p.message_count, 1, "non-array count");
        assert_eq!(
            p.last_user_text_blocks,
            Some(vec![]),
            "non-array winner projects to no text blocks"
        );
        let per_agent = store
            .get_agent_session_message_projection(&non_array)
            .await
            .expect("per-agent projection");
        assert_eq!(per_agent, *p, "non-array per-agent parity");
    }

    /// The single-aggregate `get_agent_session_message_stats` never decodes
    /// message content: a workspace whose only transcript rows are malformed
    /// JSON still returns correct counts and assistant detection.
    #[tokio::test]
    async fn message_stats_do_not_decode_content() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-stats-raw".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-stats-raw".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");
        for (seq, role) in [(0_i64, "user"), (1, "assistant")] {
            sqlx::query(
                "INSERT INTO agent_message (id, agent_id, seq, role, content, created_at) \
                 VALUES (?,?,?,?,?,?)",
            )
            .bind(Uuid::now_v7().to_string())
            .bind(&agent_id.0)
            .bind(seq)
            .bind(role)
            .bind("{not-valid-json")
            .bind(&ts)
            .execute(store.write_pool())
            .await
            .expect("insert malformed row");
        }

        let stats = store
            .get_agent_session_message_stats(&ws_id)
            .await
            .expect("stats");
        let raw_len = "{not-valid-json".len() as u64;
        assert_eq!(stats.get(&agent_id.0), Some(&(2, true, 2 * raw_len)));
    }

    /// Raw `(last_assistant_preview, last_user_preview)` column values for a
    /// session (0066).
    async fn read_preview_columns(
        store: &Store,
        agent_id: &AgentId,
    ) -> (Option<String>, Option<String>) {
        let row = sqlx::query(
            "SELECT last_assistant_preview, last_user_preview FROM agent_session WHERE id = ?",
        )
        .bind(&agent_id.0)
        .fetch_one(store.read_pool())
        .await
        .expect("read preview columns");
        (
            row.get("last_assistant_preview"),
            row.get("last_user_preview"),
        )
    }

    /// Decode a preview column into the block vec it mirrors (NULL → `None`).
    fn decode_preview(col: Option<String>) -> Option<Vec<String>> {
        col.map(|raw| serde_json::from_str(&raw).expect("decode preview column"))
    }

    /// [`preview_text_blocks`] semantics: text blocks only (string `text`,
    /// string `type` equal to `text`), block order preserved, per-block char
    /// cap with assistant=TAIL / user=HEAD, non-array content → `None`,
    /// empty array → `Some(vec![])`.
    #[test]
    fn preview_text_blocks_matches_sql_expression_semantics() {
        let cap = PROJECTION_TEXT_BLOCK_CAP as usize;

        // Plain text blocks: order preserved, short blocks pass through.
        let content = serde_json::json!([
            {"type": "text", "text": "first"},
            {"type": "text", "text": "second"},
        ]);
        assert_eq!(
            preview_text_blocks("user", &content),
            Some(vec!["first".to_string(), "second".to_string()])
        );

        // Mixed block types: only objects with type == "text" and a string
        // `text` survive (bare strings, tool blocks, missing/non-string text,
        // non-string type are all skipped — same as the SQL guards).
        let content = serde_json::json!([
            {"type": "tool_use", "name": "t", "toolCallId": "c1"},
            "bare-string-block",
            {"type": "text"},
            {"type": "text", "text": 42},
            {"type": 7, "text": "not-a-text-type"},
            {"type": "text", "text": "kept"},
        ]);
        assert_eq!(
            preview_text_blocks("assistant", &content),
            Some(vec!["kept".to_string()])
        );

        // Non-array content → None (the SQL CASE's NULL).
        for content in [
            serde_json::json!("plain string"),
            serde_json::json!({"type": "text", "text": "object, not array"}),
            serde_json::json!(3),
            serde_json::Value::Null,
        ] {
            assert_eq!(preview_text_blocks("user", &content), None);
            assert_eq!(preview_text_blocks("assistant", &content), None);
        }

        // Empty array → Some(vec![]) (json_group_array over zero rows is '[]').
        assert_eq!(
            preview_text_blocks("user", &serde_json::json!([])),
            Some(vec![])
        );

        // Oversized blocks: assistant keeps the TAIL, user the HEAD, counted
        // in chars (multi-byte safe) like SQLite substr.
        let big = format!("head-marker-{}-tail-marker", "é".repeat(2 * cap));
        let content = serde_json::json!([{"type": "text", "text": big}]);
        let tail = &preview_text_blocks("assistant", &content).unwrap()[0];
        assert_eq!(tail.chars().count(), cap, "assistant block capped");
        assert!(tail.ends_with("-tail-marker"), "assistant keeps its tail");
        let head = &preview_text_blocks("user", &content).unwrap()[0];
        assert_eq!(head.chars().count(), cap, "user block capped");
        assert!(head.starts_with("head-marker-"), "user keeps its head");
    }

    /// `append_agent_message_with_id` maintains the matching preview column in
    /// the same transaction as the INSERT: user/assistant appends overwrite
    /// their column (non-array content stores `"[]"`, the projection form),
    /// other roles leave both columns untouched.
    #[tokio::test]
    async fn preview_columns_maintained_on_append() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-preview-append".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-preview-append".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        assert_eq!(
            read_preview_columns(&store, &agent_id).await,
            (None, None),
            "fresh session has NULL previews"
        );

        store
            .append_agent_message(
                &agent_id,
                "user",
                &serde_json::json!([{"type": "text", "text": "q1"}]),
                &ts,
            )
            .await
            .expect("append user");
        let (assistant, user) = read_preview_columns(&store, &agent_id).await;
        assert_eq!(assistant, None, "no assistant message yet");
        assert_eq!(decode_preview(user), Some(vec!["q1".to_string()]));

        store
            .append_agent_message(
                &agent_id,
                "assistant",
                &serde_json::json!([{"type": "text", "text": "a1"}]),
                &ts,
            )
            .await
            .expect("append assistant");
        let (assistant, user) = read_preview_columns(&store, &agent_id).await;
        assert_eq!(decode_preview(assistant), Some(vec!["a1".to_string()]));
        assert_eq!(decode_preview(user), Some(vec!["q1".to_string()]));

        store
            .append_agent_message(
                &agent_id,
                "tool",
                &serde_json::json!([{"type": "text", "text": "tool noise"}]),
                &ts,
            )
            .await
            .expect("append tool");
        let (assistant, user) = read_preview_columns(&store, &agent_id).await;
        assert_eq!(
            decode_preview(assistant),
            Some(vec!["a1".to_string()]),
            "tool append leaves previews untouched"
        );
        assert_eq!(decode_preview(user), Some(vec!["q1".to_string()]));

        // A newer user message with non-array content overwrites to '[]' —
        // the projection form (zero text blocks).
        store
            .append_agent_message(&agent_id, "user", &serde_json::json!("plain string"), &ts)
            .await
            .expect("append non-array user");
        let (assistant, user) = read_preview_columns(&store, &agent_id).await;
        assert_eq!(decode_preview(assistant), Some(vec!["a1".to_string()]));
        assert_eq!(
            user,
            Some("[]".to_string()),
            "non-array winner stores the projection form"
        );
    }

    /// `replace_agent_messages` recomputes both preview columns from the
    /// replacement batch: truncating to before the last assistant message
    /// rewinds the assistant preview, and an empty batch clears both.
    #[tokio::test]
    async fn preview_columns_recomputed_on_replace() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-preview-replace".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-preview-replace".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");
        for (role, text) in [
            ("user", "q1"),
            ("assistant", "a1"),
            ("user", "q2"),
            ("assistant", "a2"),
        ] {
            store
                .append_agent_message(
                    &agent_id,
                    role,
                    &serde_json::json!([{"type": "text", "text": text}]),
                    &ts,
                )
                .await
                .expect("append");
        }
        let (assistant, user) = read_preview_columns(&store, &agent_id).await;
        assert_eq!(decode_preview(assistant), Some(vec!["a2".to_string()]));
        assert_eq!(decode_preview(user), Some(vec!["q2".to_string()]));

        // Truncate to before the last assistant message: the assistant
        // preview rewinds to a1, the user preview to q2.
        let batch = [("user", "q1"), ("assistant", "a1"), ("user", "q2")]
            .map(|(role, text)| (role, serde_json::json!([{"type": "text", "text": text}])));
        let replace: Vec<ReplaceMessage<'_>> = batch
            .iter()
            .map(|(role, content)| ReplaceMessage {
                role,
                content,
                metadata: None,
                created_at: &ts,
            })
            .collect();
        store
            .replace_agent_messages(&agent_id, &replace)
            .await
            .expect("replace truncated");
        let (assistant, user) = read_preview_columns(&store, &agent_id).await;
        assert_eq!(
            decode_preview(assistant),
            Some(vec!["a1".to_string()]),
            "assistant preview rewound to the batch's last assistant message"
        );
        assert_eq!(decode_preview(user), Some(vec!["q2".to_string()]));

        store
            .replace_agent_messages(&agent_id, &[])
            .await
            .expect("replace with empty batch");
        assert_eq!(
            read_preview_columns(&store, &agent_id).await,
            (None, None),
            "empty batch clears both previews"
        );
    }

    /// Equivalence: for sessions with messages — written via append, replace,
    /// and the importer's `insert_agent_session_with_messages` — the persisted
    /// preview columns decode to exactly what [`preview_text_blocks`] applied
    /// to the newest message of each role produces, including capped
    /// oversized blocks and mixed block types.
    #[tokio::test]
    async fn preview_columns_equal_last_message_projection() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-preview-equiv".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");

        let cap = PROJECTION_TEXT_BLOCK_CAP as usize;
        let big_user = format!("user-head-{}", "é".repeat(2 * cap));
        let big_assistant = format!("{}<agent_digest>d</agent_digest>", "a".repeat(2 * cap));
        let batch = [
            ("user", serde_json::json!([{"type": "text", "text": "q1"}])),
            (
                "assistant",
                serde_json::json!([{"type": "text", "text": "a1"}]),
            ),
            ("tool", serde_json::json!([{"type": "text", "text": "t1"}])),
            (
                "user",
                serde_json::json!([
                    {"type": "text", "text": big_user},
                    {"type": "tool_use", "name": "t", "toolCallId": "c1"},
                    {"type": "text", "text": "short block"},
                ]),
            ),
            (
                "assistant",
                serde_json::json!([{"type": "text", "text": big_assistant}]),
            ),
        ];

        // Session 1: written through the append funnel.
        let appended = AgentId("agent-equiv-append".to_string());
        store
            .insert_agent_session(&baseline_test_session(&appended, &ws_id, &ts, None))
            .await
            .expect("insert session");
        for (role, content) in &batch {
            store
                .append_agent_message(&appended, role, content, &ts)
                .await
                .expect("append");
        }

        // Session 2: written through the importer's batched insert.
        let imported = AgentId("agent-equiv-import".to_string());
        let replace: Vec<ReplaceMessage<'_>> = batch
            .iter()
            .map(|(role, content)| ReplaceMessage {
                role,
                content,
                metadata: None,
                created_at: &ts,
            })
            .collect();
        store
            .insert_agent_session_with_messages(
                &baseline_test_session(&imported, &ws_id, &ts, None),
                &replace,
            )
            .await
            .expect("insert session with messages");

        // Session 3: written through the replace path.
        let replaced = AgentId("agent-equiv-replace".to_string());
        store
            .insert_agent_session(&baseline_test_session(&replaced, &ws_id, &ts, None))
            .await
            .expect("insert session");
        store
            .replace_agent_messages(&replaced, &replace)
            .await
            .expect("replace");

        // Expected previews computed straight from the batch's last
        // user/assistant messages via `preview_text_blocks` — the same
        // reference the write path itself uses.
        let expected_assistant = preview_text_blocks("assistant", &batch[4].1);
        let expected_user = preview_text_blocks("user", &batch[3].1);
        for agent_id in [&appended, &imported, &replaced] {
            let (assistant_col, user_col) = read_preview_columns(&store, agent_id).await;
            assert_eq!(
                decode_preview(assistant_col),
                expected_assistant,
                "assistant preview matches last assistant message for {agent_id:?}"
            );
            assert_eq!(
                decode_preview(user_col),
                expected_user,
                "user preview matches last user message for {agent_id:?}"
            );
        }
    }

    /// The 0066 migration backfill stamps columns matching
    /// [`preview_text_blocks`] applied to the newest message of each role:
    /// message rows inserted raw (bypassing write-time maintenance, like
    /// pre-migration rows) get correct previews after running the migration —
    /// including `'[]'` for a non-array winner (the projection form) and NULL
    /// for sessions with no message of a role.
    #[tokio::test]
    async fn migration_backfill_matches_last_message_projection() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-preview-backfill".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");

        let cap = PROJECTION_TEXT_BLOCK_CAP as usize;
        let full = AgentId("agent-backfill-full".to_string());
        let non_array = AgentId("agent-backfill-non-array".to_string());
        let empty = AgentId("agent-backfill-empty".to_string());
        for id in [&full, &non_array, &empty] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert session");
        }
        let big_user = format!("user-head-{}", "é".repeat(2 * cap));
        let full_rows = [
            ("user", serde_json::json!([{"type": "text", "text": "q1"}])),
            (
                "assistant",
                serde_json::json!([{"type": "text", "text": "a1"}]),
            ),
            (
                "user",
                serde_json::json!([
                    {"type": "text", "text": big_user},
                    {"type": "tool_use", "name": "t"},
                    {"type": "text", "text": "short block"},
                ]),
            ),
        ];
        for (seq, (role, content)) in full_rows.iter().enumerate() {
            sqlx::query(
                "INSERT INTO agent_message (id, agent_id, seq, role, content, created_at) \
                 VALUES (?,?,?,?,?,?)",
            )
            .bind(Uuid::now_v7().to_string())
            .bind(&full.0)
            .bind(i64::try_from(seq).expect("value fits in i64"))
            .bind(*role)
            .bind(serde_json::to_string(content).expect("encode"))
            .bind(&ts)
            .execute(store.write_pool())
            .await
            .expect("insert raw row");
        }
        sqlx::query(
            "INSERT INTO agent_message (id, agent_id, seq, role, content, created_at) \
             VALUES (?,?,?,?,?,?)",
        )
        .bind(Uuid::now_v7().to_string())
        .bind(&non_array.0)
        .bind(0_i64)
        .bind("user")
        .bind("\"plain string\"")
        .bind(&ts)
        .execute(store.write_pool())
        .await
        .expect("insert non-array row");

        // Raw inserts bypass write-time maintenance: columns are still NULL.
        assert_eq!(read_preview_columns(&store, &full).await, (None, None));

        // Recreate the pre-0066 shape (drop the columns the open-time
        // migration added), then re-run the migration file verbatim via
        // raw_sql — no statement re-parsing (PR #742 review).
        for column in ["last_assistant_preview", "last_user_preview"] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "ALTER TABLE agent_session DROP COLUMN {column}"
            )))
            .execute(store.write_pool())
            .await
            .expect("drop preview column");
        }
        sqlx::raw_sql(include_str!(
            "../migrations/0066_agent_session_last_message_previews.sql"
        ))
        .execute(store.write_pool())
        .await
        .expect("re-run 0066 migration");

        let (assistant_col, user_col) = read_preview_columns(&store, &full).await;
        assert_eq!(
            decode_preview(assistant_col),
            preview_text_blocks("assistant", &full_rows[1].1),
            "backfilled assistant preview matches the newest assistant message"
        );
        assert_eq!(
            decode_preview(user_col),
            preview_text_blocks("user", &full_rows[2].1),
            "backfilled user preview matches the newest user message"
        );

        assert_eq!(
            read_preview_columns(&store, &non_array).await,
            (None, Some("[]".to_string())),
            "non-array winner backfills to '[]' (assistant NULL: no such message)"
        );
        assert_eq!(
            read_preview_columns(&store, &empty).await,
            (None, None),
            "message-less session stays NULL"
        );
    }

    /// Degrade-only semantics: a NULL preview column for a role that HAS
    /// messages (e.g. rows written by a pre-0066 daemon after a downgrade)
    /// projects to `None` — no repair is attempted, and neither read path
    /// writes to `agent_session`. The column converges only once a new
    /// message of that role is appended.
    #[tokio::test]
    async fn projection_degrades_null_preview_columns_without_repair() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-preview-degrade".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");

        let full = AgentId("agent-degrade-full".to_string());
        let user_only = AgentId("agent-degrade-user-only".to_string());
        for id in [&full, &user_only] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert session");
        }
        for (role, text) in [("user", "q1"), ("assistant", "a1")] {
            store
                .append_agent_message(
                    &full,
                    role,
                    &serde_json::json!([{"type": "text", "text": text}]),
                    &ts,
                )
                .await
                .expect("append");
        }
        store
            .append_agent_message(
                &user_only,
                "user",
                &serde_json::json!([{"type": "text", "text": "only"}]),
                &ts,
            )
            .await
            .expect("append user-only");

        // Simulate downgrade-era writes: wipe every preview column.
        sqlx::query(
            "UPDATE agent_session SET last_assistant_preview = NULL, last_user_preview = NULL",
        )
        .execute(store.write_pool())
        .await
        .expect("wipe preview columns");
        assert_eq!(read_preview_columns(&store, &full).await, (None, None));

        let projections = store
            .get_agent_session_message_projections(&ws_id)
            .await
            .expect("projections");
        let p = projections.get(&full.0).expect("full entry");
        assert!(
            p.last_assistant_text_blocks.is_none(),
            "NULL column degrades to None even though the session has an assistant message"
        );
        assert!(
            p.last_user_text_blocks.is_none(),
            "NULL column degrades to None even though the session has a user message"
        );
        assert_eq!(
            read_preview_columns(&store, &full).await,
            (None, None),
            "workspace read never writes to agent_session"
        );

        let p = projections.get(&user_only.0).expect("user-only entry");
        assert!(p.last_assistant_text_blocks.is_none());
        assert!(p.last_user_text_blocks.is_none());

        // The per-session variant degrades the same way and is equally
        // read-only.
        let per_session = store
            .get_agent_session_message_projection(&full)
            .await
            .expect("per-session projection");
        assert_eq!(per_session, *projections.get(&full.0).expect("full entry"));
        assert_eq!(
            read_preview_columns(&store, &full).await,
            (None, None),
            "per-session read never writes to agent_session"
        );

        // Convergence: appending a new message of a role stamps its column,
        // independent of the other (still-NULL) column.
        store
            .append_agent_message(
                &full,
                "assistant",
                &serde_json::json!([{"type": "text", "text": "a2"}]),
                &ts,
            )
            .await
            .expect("append converging message");
        let converged = store
            .get_agent_session_message_projection(&full)
            .await
            .expect("converged projection");
        assert_eq!(
            converged.last_assistant_text_blocks,
            Some(vec!["a2".to_string()]),
            "assistant column converges on next append"
        );
        assert!(
            converged.last_user_text_blocks.is_none(),
            "user column stays degraded until a user message is appended"
        );
    }

    /// A NULL preview column for a role with NO messages projects to `None`
    /// exactly as for any session without such a message — it is not treated
    /// as "damaged" and reads never touch `agent_message.content` to decide
    /// otherwise. Mutating the newest message's content behind the columns'
    /// back does not change the projection, because the column — not the
    /// message table — is always the source of truth.
    #[tokio::test]
    async fn projection_missing_role_column_stays_none_without_reading_content() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-preview-missing-role".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let user_only = AgentId("agent-missing-role-user-only".to_string());
        store
            .insert_agent_session(&baseline_test_session(&user_only, &ws_id, &ts, None))
            .await
            .expect("insert session");
        store
            .append_agent_message(
                &user_only,
                "user",
                &serde_json::json!([{"type": "text", "text": "only"}]),
                &ts,
            )
            .await
            .expect("append user");

        let first = store
            .get_agent_session_message_projection(&user_only)
            .await
            .expect("first read");
        assert_eq!(first.last_user_text_blocks, Some(vec!["only".to_string()]));
        assert!(first.last_assistant_text_blocks.is_none());

        // Mutate the newest message's content behind the columns' back: if
        // any read path decoded `agent_message.content` instead of serving
        // the persisted column, the projection would change.
        sqlx::query("UPDATE agent_message SET content = ? WHERE agent_id = ?")
            .bind("[{\"type\":\"text\",\"text\":\"mutated\"}]")
            .bind(&user_only.0)
            .execute(store.write_pool())
            .await
            .expect("mutate winner content");

        for _ in 0..2 {
            let per_session = store
                .get_agent_session_message_projection(&user_only)
                .await
                .expect("repeat per-session read");
            assert_eq!(
                per_session, first,
                "repeat per-session reads are column-served and stable"
            );
            let workspace = store
                .get_agent_session_message_projections(&ws_id)
                .await
                .expect("repeat workspace read");
            assert_eq!(
                workspace.get(&user_only.0),
                Some(&first),
                "repeat workspace reads are column-served and stable"
            );
        }
        assert_eq!(
            read_preview_columns(&store, &user_only).await,
            (None, Some("[\"only\"]".to_string())),
            "columns unchanged after repeated reads"
        );
    }

    /// Raw `last_message_role` column value for a session (0070).
    async fn read_role_column(store: &Store, agent_id: &AgentId) -> Option<String> {
        sqlx::query("SELECT last_message_role FROM agent_session WHERE id = ?")
            .bind(&agent_id.0)
            .fetch_one(store.read_pool())
            .await
            .expect("read role column")
            .get("last_message_role")
    }

    /// `last_message_role` (0070) is maintained at message-write time:
    /// user/assistant appends overwrite it, other roles (system/tool) are
    /// transparent, and `replace_agent_messages` recomputes it from the
    /// batch (NULL when the batch has no user/assistant message).
    #[tokio::test]
    async fn last_message_role_maintained_on_writes() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-role-writes".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-role-writes".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        assert_eq!(
            read_role_column(&store, &agent_id).await,
            None,
            "fresh session has NULL role"
        );

        let text = |t: &str| serde_json::json!([{"type": "text", "text": t}]);
        store
            .append_agent_message(&agent_id, "user", &text("q1"), &ts)
            .await
            .expect("append user");
        assert_eq!(
            read_role_column(&store, &agent_id).await,
            Some("user".to_string())
        );

        store
            .append_agent_message(&agent_id, "assistant", &text("a1"), &ts)
            .await
            .expect("append assistant");
        assert_eq!(
            read_role_column(&store, &agent_id).await,
            Some("assistant".to_string())
        );

        // System/tool appends are transparent: the role stays "assistant".
        for role in ["system", "tool"] {
            store
                .append_agent_message(&agent_id, role, &text("noise"), &ts)
                .await
                .expect("append transparent role");
        }
        assert_eq!(
            read_role_column(&store, &agent_id).await,
            Some("assistant".to_string()),
            "system/tool appends leave the role untouched"
        );

        // Replace recomputes from the batch: newest user/assistant row wins
        // even with a trailing system row.
        let batch =
            [("user", "q1"), ("assistant", "a1"), ("user", "q2")].map(|(role, t)| (role, text(t)));
        let replace: Vec<ReplaceMessage<'_>> = batch
            .iter()
            .map(|(role, content)| ReplaceMessage {
                role,
                content,
                metadata: None,
                created_at: &ts,
            })
            .collect();
        store
            .replace_agent_messages(&agent_id, &replace)
            .await
            .expect("replace");
        assert_eq!(
            read_role_column(&store, &agent_id).await,
            Some("user".to_string()),
            "replace recomputes the role from the batch"
        );

        store
            .replace_agent_messages(&agent_id, &[])
            .await
            .expect("replace with empty batch");
        assert_eq!(
            read_role_column(&store, &agent_id).await,
            None,
            "empty batch clears the role"
        );

        // Both projection read paths serve the column.
        store
            .append_agent_message(&agent_id, "user", &text("again"), &ts)
            .await
            .expect("append user again");
        let per_session = store
            .get_agent_session_message_projection(&agent_id)
            .await
            .expect("per-session projection");
        assert_eq!(per_session.last_message_role, Some("user".to_string()));
        let workspace = store
            .get_agent_session_message_projections(&ws_id)
            .await
            .expect("workspace projections");
        assert_eq!(
            workspace
                .get(&agent_id.0)
                .and_then(|p| p.last_message_role.clone()),
            Some("user".to_string())
        );
    }

    /// The 0070 migration backfill stamps `last_message_role` from the
    /// newest user/assistant row (system tails are transparent), leaving
    /// NULL for sessions with no such message; a NULL column left by a
    /// pre-0070 daemon (or any other cause) degrades to `None` on read
    /// without repair — both projection paths never write to
    /// `agent_session`, and the column converges only on the next
    /// user/assistant append.
    #[tokio::test]
    async fn last_message_role_backfill_and_degrades_without_repair() {
        use intent_core::now_iso;

        use uuid::Uuid;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-role-backfill".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");

        let user_newest = AgentId("agent-role-user-newest".to_string());
        let system_tail = AgentId("agent-role-system-tail".to_string());
        let empty = AgentId("agent-role-empty".to_string());
        let system_only = AgentId("agent-role-system-only".to_string());
        for id in [&user_newest, &system_tail, &empty, &system_only] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert session");
        }
        let raw_insert = |agent: &AgentId, seq: i64, role: &str| {
            let agent = agent.clone();
            let role = role.to_string();
            let ts = ts.clone();
            let store = &store;
            async move {
                sqlx::query(
                    "INSERT INTO agent_message (id, agent_id, seq, role, content, created_at) \
                     VALUES (?,?,?,?,?,?)",
                )
                .bind(Uuid::now_v7().to_string())
                .bind(&agent.0)
                .bind(seq)
                .bind(&role)
                .bind("[{\"type\":\"text\",\"text\":\"x\"}]")
                .bind(&ts)
                .execute(store.write_pool())
                .await
                .expect("insert raw row");
            }
        };
        for (seq, role) in [(0_i64, "assistant"), (1, "user")] {
            raw_insert(&user_newest, seq, role).await;
        }
        for (seq, role) in [(0_i64, "user"), (1, "assistant"), (2, "system")] {
            raw_insert(&system_tail, seq, role).await;
        }
        raw_insert(&system_only, 0, "system").await;

        // Raw inserts bypass write-time maintenance: still NULL. Recreate
        // the pre-0070 shape and re-run the migration file verbatim (the
        // 0114 unread index references the column, so drop the index first
        // and re-run its migration after).
        assert_eq!(read_role_column(&store, &user_newest).await, None);
        sqlx::query("DROP INDEX idx_agent_session_unread_top_level")
            .execute(store.write_pool())
            .await
            .expect("drop 0114 index");
        sqlx::query("ALTER TABLE agent_session DROP COLUMN last_message_role")
            .execute(store.write_pool())
            .await
            .expect("drop role column");
        sqlx::raw_sql(include_str!(
            "../migrations/0070_agent_session_last_message_role.sql"
        ))
        .execute(store.write_pool())
        .await
        .expect("re-run 0070 migration");
        sqlx::raw_sql(include_str!(
            "../migrations/0114_agent_session_unread_covering_index.sql"
        ))
        .execute(store.write_pool())
        .await
        .expect("re-run 0114 migration");
        sqlx::raw_sql(include_str!(
            "../migrations/0122_agent_session_unread_index_excludes_retired.sql"
        ))
        .execute(store.write_pool())
        .await
        .expect("re-run 0122 migration");

        assert_eq!(
            read_role_column(&store, &user_newest).await,
            Some("user".to_string())
        );
        assert_eq!(
            read_role_column(&store, &system_tail).await,
            Some("assistant".to_string()),
            "system tail is transparent to the backfill"
        );
        assert_eq!(read_role_column(&store, &empty).await, None);
        assert_eq!(
            read_role_column(&store, &system_only).await,
            None,
            "system-only transcript backfills to NULL"
        );

        // Wipe the column and read through both projection paths: a NULL
        // column degrades to `None` without repair, even for a session with
        // a qualifying (transparently-tailed) message, and neither read
        // writes to `agent_session`.
        sqlx::query("UPDATE agent_session SET last_message_role = NULL")
            .execute(store.write_pool())
            .await
            .expect("wipe role column");
        let per_session = store
            .get_agent_session_message_projection(&system_tail)
            .await
            .expect("per-session read");
        assert_eq!(
            per_session.last_message_role, None,
            "NULL column degrades to None without repair"
        );
        assert_eq!(
            read_role_column(&store, &system_tail).await,
            None,
            "per-session read never writes to agent_session"
        );
        let workspace = store
            .get_agent_session_message_projections(&ws_id)
            .await
            .expect("workspace read");
        assert_eq!(
            workspace
                .get(&user_newest.0)
                .and_then(|p| p.last_message_role.clone()),
            None,
            "NULL column degrades to None for the workspace path too"
        );
        assert_eq!(
            workspace
                .get(&system_only.0)
                .and_then(|p| p.last_message_role.clone()),
            None,
            "system-only session stays None"
        );
        assert_eq!(
            read_role_column(&store, &user_newest).await,
            None,
            "workspace read never writes to agent_session"
        );

        // Convergence: a new user/assistant append stamps the column.
        store
            .append_agent_message(
                &system_tail,
                "assistant",
                &serde_json::json!([{"type": "text", "text": "converge"}]),
                &ts,
            )
            .await
            .expect("append converging message");
        assert_eq!(
            read_role_column(&store, &system_tail).await,
            Some("assistant".to_string()),
            "column converges on next append"
        );
    }

    /// Raw `last_message_id` column value for a session (0088).
    async fn read_id_column(store: &Store, agent_id: &AgentId) -> Option<String> {
        sqlx::query("SELECT last_message_id FROM agent_session WHERE id = ?")
            .bind(&agent_id.0)
            .fetch_one(store.read_pool())
            .await
            .expect("read id column")
            .get("last_message_id")
    }

    /// `last_message_id` (0088) is maintained at message-write time:
    /// user/assistant appends stamp the appended row's id, other roles
    /// (system/tool) are transparent, `replace_agent_messages` recomputes it
    /// from the batch (NULL when the batch has no user/assistant message),
    /// and the session-with-messages insert stamps the batch's newest
    /// user/assistant row.
    #[tokio::test]
    async fn last_message_id_maintained_on_writes() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-id-writes".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-id-writes".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        assert_eq!(
            read_id_column(&store, &agent_id).await,
            None,
            "fresh session has NULL id"
        );

        let text = |t: &str| serde_json::json!([{"type": "text", "text": t}]);
        let user_msg = store
            .append_agent_message(&agent_id, "user", &text("q1"), &ts)
            .await
            .expect("append user");
        assert_eq!(
            read_id_column(&store, &agent_id).await,
            Some(user_msg.id.clone())
        );

        let assistant_msg = store
            .append_agent_message(&agent_id, "assistant", &text("a1"), &ts)
            .await
            .expect("append assistant");
        assert_eq!(
            read_id_column(&store, &agent_id).await,
            Some(assistant_msg.id.clone())
        );

        // System/tool appends are transparent: the id stays on the assistant
        // row.
        for role in ["system", "tool"] {
            store
                .append_agent_message(&agent_id, role, &text("noise"), &ts)
                .await
                .expect("append transparent role");
        }
        assert_eq!(
            read_id_column(&store, &agent_id).await,
            Some(assistant_msg.id.clone()),
            "system/tool appends leave the id untouched"
        );

        // Replace recomputes from the batch: newest user/assistant row wins
        // even with a trailing system row.
        let batch = [
            ("user", "q1"),
            ("assistant", "a1"),
            ("user", "q2"),
            ("system", "tail"),
        ]
        .map(|(role, t)| (role, text(t)));
        let replace: Vec<ReplaceMessage<'_>> = batch
            .iter()
            .map(|(role, content)| ReplaceMessage {
                role,
                content,
                metadata: None,
                created_at: &ts,
            })
            .collect();
        let inserted = store
            .replace_agent_messages(&agent_id, &replace)
            .await
            .expect("replace");
        assert_eq!(
            read_id_column(&store, &agent_id).await,
            Some(inserted[2].id.clone()),
            "replace stamps the batch's newest user/assistant row id"
        );

        store
            .replace_agent_messages(&agent_id, &[])
            .await
            .expect("replace with empty batch");
        assert_eq!(
            read_id_column(&store, &agent_id).await,
            None,
            "empty batch clears the id"
        );

        // Both projection read paths serve the column.
        let again = store
            .append_agent_message(&agent_id, "user", &text("again"), &ts)
            .await
            .expect("append user again");
        let per_session = store
            .get_agent_session_message_projection(&agent_id)
            .await
            .expect("per-session projection");
        assert_eq!(per_session.last_message_id, Some(again.id.clone()));
        let workspace = store
            .get_agent_session_message_projections(&ws_id)
            .await
            .expect("workspace projections");
        assert_eq!(
            workspace
                .get(&agent_id.0)
                .and_then(|p| p.last_message_id.clone()),
            Some(again.id.clone())
        );

        // The session-with-messages insert stamps the batch's newest
        // user/assistant row (the trailing system row is transparent). Ids
        // are minted by the store, so assert against the reloaded rows.
        let seeded = AgentId("agent-id-seeded".to_string());
        let session = baseline_test_session(&seeded, &ws_id, &ts, None);
        let seed_batch = [("user", "q1"), ("assistant", "a1"), ("system", "tail")]
            .map(|(role, t)| (role, text(t)));
        let seed_messages: Vec<ReplaceMessage<'_>> = seed_batch
            .iter()
            .map(|(role, content)| ReplaceMessage {
                role,
                content,
                metadata: None,
                created_at: &ts,
            })
            .collect();
        store
            .insert_agent_session_with_messages(&session, &seed_messages)
            .await
            .expect("insert seeded session");
        let stamped = read_id_column(&store, &seeded).await;
        let persisted = store
            .get_agent_session_with_transcript(&seeded)
            .await
            .expect("reload seeded session");
        assert_eq!(persisted.messages.len(), 3);
        assert_eq!(
            stamped.as_deref(),
            Some(persisted.messages[1].id.as_str()),
            "seeded insert stamps the newest user/assistant row id"
        );
    }

    /// The 0088 migration backfill stamps `last_message_id` from the newest
    /// user/assistant row (system tails are transparent), leaving NULL for
    /// sessions with no such message; a NULL column left by a pre-0088
    /// daemon (or any other cause) degrades to `None` on read without
    /// repair — both projection paths never write to `agent_session`, and
    /// the column converges only on the next user/assistant append.
    #[tokio::test]
    async fn last_message_id_backfill_and_degrades_without_repair() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-id-backfill".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");

        let user_newest = AgentId("agent-id-user-newest".to_string());
        let system_tail = AgentId("agent-id-system-tail".to_string());
        let empty = AgentId("agent-id-empty".to_string());
        let system_only = AgentId("agent-id-system-only".to_string());
        for id in [&user_newest, &system_tail, &empty, &system_only] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert session");
        }
        let text = |t: &str| serde_json::json!([{"type": "text", "text": t}]);
        store
            .append_agent_message(&user_newest, "assistant", &text("a"), &ts)
            .await
            .expect("append assistant");
        let un_user = store
            .append_agent_message(&user_newest, "user", &text("q"), &ts)
            .await
            .expect("append user");
        store
            .append_agent_message(&system_tail, "user", &text("q"), &ts)
            .await
            .expect("append user");
        let st_assistant = store
            .append_agent_message(&system_tail, "assistant", &text("a"), &ts)
            .await
            .expect("append assistant");
        store
            .append_agent_message(&system_tail, "system", &text("s"), &ts)
            .await
            .expect("append system");
        store
            .append_agent_message(&system_only, "system", &text("s"), &ts)
            .await
            .expect("append system");

        // Recreate the pre-0088 shape and re-run the migration file
        // verbatim: the backfill stamps from the newest user/assistant row.
        // (The 0114 unread index references the column, so drop the index
        // first and re-run its migration after.)
        sqlx::query("DROP INDEX idx_agent_session_unread_top_level")
            .execute(store.write_pool())
            .await
            .expect("drop 0114 index");
        sqlx::query("ALTER TABLE agent_session DROP COLUMN last_message_id")
            .execute(store.write_pool())
            .await
            .expect("drop id column");
        sqlx::raw_sql(include_str!(
            "../migrations/0088_agent_session_last_message_id.sql"
        ))
        .execute(store.write_pool())
        .await
        .expect("re-run 0088 migration");
        sqlx::raw_sql(include_str!(
            "../migrations/0114_agent_session_unread_covering_index.sql"
        ))
        .execute(store.write_pool())
        .await
        .expect("re-run 0114 migration");
        sqlx::raw_sql(include_str!(
            "../migrations/0122_agent_session_unread_index_excludes_retired.sql"
        ))
        .execute(store.write_pool())
        .await
        .expect("re-run 0122 migration");

        assert_eq!(
            read_id_column(&store, &user_newest).await,
            Some(un_user.id.clone())
        );
        assert_eq!(
            read_id_column(&store, &system_tail).await,
            Some(st_assistant.id.clone()),
            "system tail is transparent to the backfill"
        );
        assert_eq!(read_id_column(&store, &empty).await, None);
        assert_eq!(
            read_id_column(&store, &system_only).await,
            None,
            "system-only transcript backfills to NULL"
        );

        // Wipe the column and read through both projection paths: a NULL
        // column degrades to `None` without repair, even for a session with
        // a qualifying (transparently-tailed) message, and neither read
        // writes to `agent_session`.
        sqlx::query("UPDATE agent_session SET last_message_id = NULL")
            .execute(store.write_pool())
            .await
            .expect("wipe id column");
        let per_session = store
            .get_agent_session_message_projection(&system_tail)
            .await
            .expect("per-session read");
        assert_eq!(
            per_session.last_message_id, None,
            "NULL column degrades to None without repair"
        );
        assert_eq!(
            read_id_column(&store, &system_tail).await,
            None,
            "per-session read never writes to agent_session"
        );
        let workspace = store
            .get_agent_session_message_projections(&ws_id)
            .await
            .expect("workspace read");
        assert_eq!(
            workspace
                .get(&user_newest.0)
                .and_then(|p| p.last_message_id.clone()),
            None,
            "NULL column degrades to None for the workspace path too"
        );
        assert_eq!(
            workspace
                .get(&system_only.0)
                .and_then(|p| p.last_message_id.clone()),
            None,
            "system-only session stays None"
        );
        assert_eq!(
            read_id_column(&store, &user_newest).await,
            None,
            "workspace read never writes to agent_session"
        );

        // Convergence: a new user/assistant append stamps the column.
        let converge = store
            .append_agent_message(
                &system_tail,
                "assistant",
                &serde_json::json!([{"type": "text", "text": "converge"}]),
                &ts,
            )
            .await
            .expect("append converging message");
        assert_eq!(
            read_id_column(&store, &system_tail).await,
            Some(converge.id),
            "column converges on next append"
        );
    }

    /// Raw `last_tool_use_preview` column value for a session (0098),
    /// decoded as JSON.
    async fn read_tool_use_column(store: &Store, agent_id: &AgentId) -> Option<serde_json::Value> {
        let raw: Option<String> =
            sqlx::query("SELECT last_tool_use_preview FROM agent_session WHERE id = ?")
                .bind(&agent_id.0)
                .fetch_one(store.read_pool())
                .await
                .expect("read tool use column")
                .get("last_tool_use_preview");
        raw.map(|s| serde_json::from_str(&s).expect("column is valid JSON"))
    }

    /// `last_tool_use_preview` (0098) is maintained at message-write time:
    /// a user/assistant append stamps the row's last `tool_use` block preview
    /// (NULL actively clears when the row carries no `tool_use`), system/tool
    /// appends are transparent, an over-budget input is capped with the
    /// additive truncation flags, and `replace_agent_messages` recomputes
    /// from the batch. Both projection read paths serve the column.
    #[tokio::test]
    async fn last_tool_use_preview_maintained_on_writes() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-tooluse-writes".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-tooluse-writes".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");

        assert_eq!(
            read_tool_use_column(&store, &agent_id).await,
            None,
            "fresh session has NULL preview"
        );

        let text = |t: &str| serde_json::json!([{"type": "text", "text": t}]);
        store
            .append_agent_message(&agent_id, "user", &text("q1"), &ts)
            .await
            .expect("append user");
        assert_eq!(
            read_tool_use_column(&store, &agent_id).await,
            None,
            "text-only row keeps NULL"
        );

        // Assistant row with two tool_use blocks: the LAST one wins, small
        // input passes through whole (no flags).
        let with_tools = serde_json::json!([
            {"type": "tool_use", "id": "m:0", "name": "first", "input": {"a": 1}, "toolCallId": "tc-0"},
            {"type": "text", "text": "between"},
            {"type": "tool_use", "id": "m:2", "name": "view", "input": {"path": "/tmp/f"}, "toolCallId": "tc-2"},
        ]);
        store
            .append_agent_message(&agent_id, "assistant", &with_tools, &ts)
            .await
            .expect("append assistant with tools");
        assert_eq!(
            read_tool_use_column(&store, &agent_id).await,
            Some(serde_json::json!({"name": "view", "input": {"path": "/tmp/f"}})),
            "last tool_use block wins, small input whole, no flags"
        );

        // System/tool appends are transparent.
        for role in ["system", "tool"] {
            store
                .append_agent_message(&agent_id, role, &text("noise"), &ts)
                .await
                .expect("append transparent role");
        }
        assert!(
            read_tool_use_column(&store, &agent_id).await.is_some(),
            "system/tool appends leave the preview untouched"
        );

        // A newer user/assistant row WITHOUT a tool_use actively clears.
        store
            .append_agent_message(&agent_id, "assistant", &text("plain"), &ts)
            .await
            .expect("append plain assistant");
        assert_eq!(
            read_tool_use_column(&store, &agent_id).await,
            None,
            "tool-less user/assistant row clears the preview"
        );

        // Over-budget input is capped with the additive flags; the small
        // scalar keys classifyTool reads survive the giant sibling.
        let big = serde_json::json!([{
            "type": "tool_use", "id": "m:0", "name": "write_file",
            "input": {
                "path": "/tmp/big.txt",
                "content": "x".repeat(intent_core::SLIM_PROJECTION_BUDGET_BYTES * 4),
            },
            "toolCallId": "tc-big",
        }]);
        store
            .append_agent_message(&agent_id, "assistant", &big, &ts)
            .await
            .expect("append oversized tool input");
        let preview = read_tool_use_column(&store, &agent_id)
            .await
            .expect("preview present");
        assert_eq!(preview["name"], "write_file");
        assert_eq!(preview["inputTruncated"], true);
        assert!(preview["inputBytes"].as_u64().unwrap() > 0);
        assert_eq!(preview["input"]["path"], "/tmp/big.txt");
        let capped = preview["input"]["content"].as_str().unwrap();
        assert!(capped.len() < intent_core::SLIM_PROJECTION_BUDGET_BYTES * 4);

        // Replace recomputes from the batch (newest user/assistant wins,
        // trailing system rows transparent), and an empty batch clears.
        let tool_row = serde_json::json!([
            {"type": "tool_use", "id": "m:0", "name": "grep", "input": {"q": "x"}, "toolCallId": "tc-r"},
        ]);
        let batch = vec![
            ReplaceMessage {
                role: "assistant",
                content: &tool_row,
                metadata: None,
                created_at: &ts,
            },
            ReplaceMessage {
                role: "user",
                content: &tool_row,
                metadata: None,
                created_at: &ts,
            },
            ReplaceMessage {
                role: "system",
                content: &tool_row,
                metadata: None,
                created_at: &ts,
            },
        ];
        store
            .replace_agent_messages(&agent_id, &batch)
            .await
            .expect("replace");
        assert_eq!(
            read_tool_use_column(&store, &agent_id).await,
            Some(serde_json::json!({"name": "grep", "input": {"q": "x"}})),
            "replace stamps the batch's newest user/assistant row's preview"
        );
        store
            .replace_agent_messages(&agent_id, &[])
            .await
            .expect("replace empty");
        assert_eq!(read_tool_use_column(&store, &agent_id).await, None);

        // Both projection read paths serve the column; a corrupt value
        // degrades to None without repair.
        store
            .append_agent_message(&agent_id, "assistant", &tool_row, &ts)
            .await
            .expect("re-append tool row");
        let per_session = store
            .get_agent_session_message_projection(&agent_id)
            .await
            .expect("per-session projection");
        assert_eq!(
            per_session.last_tool_use,
            Some(serde_json::json!({"name": "grep", "input": {"q": "x"}}))
        );
        let workspace = store
            .get_agent_session_message_projections(&ws_id)
            .await
            .expect("workspace projections");
        assert_eq!(
            workspace
                .get(&agent_id.0)
                .and_then(|p| p.last_tool_use.clone()),
            Some(serde_json::json!({"name": "grep", "input": {"q": "x"}}))
        );
        sqlx::query("UPDATE agent_session SET last_tool_use_preview = '{corrupt' WHERE id = ?")
            .bind(&agent_id.0)
            .execute(store.write_pool())
            .await
            .expect("corrupt column");
        let degraded = store
            .get_agent_session_message_projection(&agent_id)
            .await
            .expect("read survives corrupt column");
        assert_eq!(
            degraded.last_tool_use, None,
            "corrupt column degrades to None without repair"
        );
    }

    /// The 0098 migration backfill stamps `last_tool_use_preview` from the
    /// newest user/assistant row's LAST `tool_use` block: a small input is
    /// stored whole, an over-budget input stores only the truncation flags
    /// (the SQL backfill's one bounded divergence from the Rust write path),
    /// and tool-less / empty transcripts stay NULL.
    #[tokio::test]
    async fn last_tool_use_preview_backfill() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-tooluse-backfill".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");

        let with_tool = AgentId("agent-bf-tool".to_string());
        let big_tool = AgentId("agent-bf-big".to_string());
        let boundary = AgentId("agent-bf-boundary".to_string());
        let no_tool = AgentId("agent-bf-plain".to_string());
        let empty = AgentId("agent-bf-empty".to_string());
        for id in [&with_tool, &big_tool, &boundary, &no_tool, &empty] {
            store
                .insert_agent_session(&baseline_test_session(id, &ws_id, &ts, None))
                .await
                .expect("insert session");
        }
        let text = |t: &str| serde_json::json!([{"type": "text", "text": t}]);
        store
            .append_agent_message(
                &with_tool,
                "assistant",
                &serde_json::json!([
                    {"type": "tool_use", "id": "m:0", "name": "old", "input": {}, "toolCallId": "t0"},
                    {"type": "tool_use", "id": "m:1", "name": "view", "input": {"path": "/x"}, "toolCallId": "t1"},
                ]),
                &ts,
            )
            .await
            .expect("append tool row");
        store
            .append_agent_message(&with_tool, "system", &text("tail"), &ts)
            .await
            .expect("append system tail");
        // Over the slim budget (2048) but under the 0108 extraction ceiling
        // (4096): the input must stay INLINE — the 0098 backfill reads
        // `m.content` directly and in production only ever runs against
        // pre-0108 (inline) rows, so an extracted body would not reproduce
        // the migration-time shape.
        store
            .append_agent_message(
                &big_tool,
                "assistant",
                &serde_json::json!([{
                    "type": "tool_use", "id": "m:0", "name": "write_file",
                    "input": {"content": "x".repeat(intent_core::SLIM_PROJECTION_BUDGET_BYTES + 512)},
                    "toolCallId": "tb",
                }]),
                &ts,
            )
            .await
            .expect("append big tool row");
        // Exactly-at-budget STRING input: the Rust write path measures a
        // string body by its raw byte length (`slim_body_size`), so this row
        // must backfill whole — measuring the JSON form (`->`) would count
        // the surrounding quotes and flag it truncated (off-by-two).
        let boundary_str = "y".repeat(intent_core::SLIM_PROJECTION_BUDGET_BYTES);
        store
            .append_agent_message(
                &boundary,
                "assistant",
                &serde_json::json!([{
                    "type": "tool_use", "id": "m:0", "name": "bash",
                    "input": boundary_str,
                    "toolCallId": "ty",
                }]),
                &ts,
            )
            .await
            .expect("append boundary tool row");
        store
            .append_agent_message(&no_tool, "assistant", &text("plain"), &ts)
            .await
            .expect("append plain row");

        // Recreate the pre-0098 shape and re-run the migration verbatim.
        sqlx::query("ALTER TABLE agent_session DROP COLUMN last_tool_use_preview")
            .execute(store.write_pool())
            .await
            .expect("drop column");
        sqlx::raw_sql(include_str!(
            "../migrations/0098_agent_session_last_tool_use_preview.sql"
        ))
        .execute(store.write_pool())
        .await
        .expect("re-run 0098 migration");

        assert_eq!(
            read_tool_use_column(&store, &with_tool).await,
            Some(serde_json::json!({"name": "view", "input": {"path": "/x"}})),
            "backfill stamps the last tool_use of the newest user/assistant row (system tail transparent)"
        );
        let big = read_tool_use_column(&store, &big_tool)
            .await
            .expect("big preview present");
        assert_eq!(big["name"], "write_file");
        assert_eq!(big["inputTruncated"], true);
        assert!(big["inputBytes"].as_u64().unwrap() > 0);
        assert!(
            big.get("input").is_none(),
            "SQL backfill stores flags only for over-budget inputs"
        );
        assert_eq!(
            read_tool_use_column(&store, &boundary).await,
            Some(serde_json::json!({"name": "bash", "input": boundary_str})),
            "an exactly-at-budget string input backfills whole — the SQL size \
             accounting matches slim_body_size (raw bytes, not quoted JSON)"
        );
        assert_eq!(read_tool_use_column(&store, &no_tool).await, None);
        assert_eq!(read_tool_use_column(&store, &empty).await, None);
    }

    /// A corrupt (non-JSON) preview column value never fails the projection
    /// read: [`decode_preview_col`] degrades it to `None` (with a warning)
    /// instead of failing the whole projection — no repair is attempted, the
    /// corrupt column is left untouched, and both read paths return the
    /// degraded projection.
    #[tokio::test]
    async fn projection_degrades_corrupt_preview_columns_without_repair() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-preview-corrupt".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent_id = AgentId("agent-corrupt".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_id, &ws_id, &ts, None))
            .await
            .expect("insert session");
        for (role, text) in [("user", "q1"), ("assistant", "a1")] {
            store
                .append_agent_message(
                    &agent_id,
                    role,
                    &serde_json::json!([{"type": "text", "text": text}]),
                    &ts,
                )
                .await
                .expect("append");
        }

        // Corrupt both columns (truncated JSON).
        sqlx::query(
            "UPDATE agent_session SET last_assistant_preview = '[\"trunc', \
             last_user_preview = '{not json' WHERE id = ?",
        )
        .bind(&agent_id.0)
        .execute(store.write_pool())
        .await
        .expect("corrupt preview columns");

        let per_session = store
            .get_agent_session_message_projection(&agent_id)
            .await
            .expect("per-session read survives corrupt columns");
        assert!(
            per_session.last_assistant_text_blocks.is_none(),
            "corrupt assistant column degrades to None"
        );
        assert!(
            per_session.last_user_text_blocks.is_none(),
            "corrupt user column degrades to None"
        );
        let (assistant_col, user_col) = read_preview_columns(&store, &agent_id).await;
        assert_eq!(
            assistant_col,
            Some("[\"trunc".to_string()),
            "corrupt assistant column left untouched (no repair)"
        );
        assert_eq!(
            user_col,
            Some("{not json".to_string()),
            "corrupt user column left untouched (no repair)"
        );

        // The workspace path degrades the same way.
        let projections = store
            .get_agent_session_message_projections(&ws_id)
            .await
            .expect("workspace read survives corrupt columns");
        let p = projections.get(&agent_id.0).expect("agent entry");
        assert!(p.last_assistant_text_blocks.is_none());
        assert!(p.last_user_text_blocks.is_none());

        // Convergence: a new append overwrites the corrupt column.
        store
            .append_agent_message(
                &agent_id,
                "user",
                &serde_json::json!([{"type": "text", "text": "q2"}]),
                &ts,
            )
            .await
            .expect("append converging message");
        let (_, user_col) = read_preview_columns(&store, &agent_id).await;
        assert_eq!(
            decode_preview(user_col),
            Some(vec!["q2".to_string()]),
            "corrupt column overwritten by the next append"
        );
    }

    /// Message ids whose `agent_message_fts` row matches `query`, joined
    /// back through the search id (the FTS table is contentless, so text is
    /// never read back directly — matches are the observable).
    async fn fts_match_ids(store: &Store, query: &str) -> Vec<String> {
        sqlx::query(
            "SELECT c.message_id AS id FROM agent_message_fts \
             JOIN agent_message_search_ctx c ON c.search_id = agent_message_fts.rowid \
             WHERE agent_message_fts MATCH ? ORDER BY c.message_id",
        )
        .bind(query)
        .fetch_all(store.read_pool())
        .await
        .expect("fts match query")
        .iter()
        .map(|row| row.get::<String, _>("id"))
        .collect()
    }

    async fn fts_row_count(store: &Store) -> i64 {
        sqlx::query("SELECT COUNT(*) AS n FROM agent_message_fts")
            .fetch_one(store.read_pool())
            .await
            .expect("fts count")
            .get("n")
    }

    /// Assert the 0112 `agent_message_search_ctx` table exactly mirrors the
    /// user/assistant subset of `agent_message`: same message set, and every
    /// ctx row's denormalized agent/workspace/role matches the joined source
    /// values. The trigger discipline is shared with the FTS index, so any
    /// drift here means the two trigger sets fell out of sync.
    async fn assert_search_ctx_consistent(store: &Store) {
        let drift: i64 = sqlx::query(
            "SELECT (SELECT COUNT(*) FROM agent_message m \
                      WHERE m.role IN ('user','assistant') \
                        AND NOT EXISTS (SELECT 1 FROM agent_message_search_ctx c \
                                         WHERE c.message_id = m.id \
                                           AND c.agent_id = m.agent_id \
                                           AND c.role = m.role \
                                           AND c.workspace_id = (SELECT s.workspace_id \
                                                                   FROM agent_session s \
                                                                  WHERE s.id = m.agent_id))) \
                  + (SELECT COUNT(*) FROM agent_message_search_ctx c \
                      WHERE NOT EXISTS (SELECT 1 FROM agent_message m \
                                         WHERE m.id = c.message_id \
                                           AND m.role IN ('user','assistant'))) AS n",
        )
        .fetch_one(store.read_pool())
        .await
        .expect("ctx consistency query")
        .get("n");
        assert_eq!(drift, 0, "agent_message_search_ctx drifted from source");
    }

    async fn ctx_row_count(store: &Store) -> i64 {
        sqlx::query("SELECT COUNT(*) AS n FROM agent_message_search_ctx")
            .fetch_one(store.read_pool())
            .await
            .expect("ctx count")
            .get("n")
    }

    /// Append-path FTS maintenance (0074): user/assistant appends are
    /// indexed with the search-side `message_text` extraction semantics —
    /// bare-string content as-is, content-block arrays as their string
    /// `text` fields joined by single spaces (non-text blocks contribute
    /// nothing), other shapes as compact JSON — while tool/system rows are
    /// never indexed.
    #[tokio::test]
    async fn fts_appends_indexed_with_message_text_semantics() {
        use intent_core::now_iso;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-fts-append".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent = AgentId("agent-fts-append".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent, &ws_id, &ts, None))
            .await
            .expect("insert session");

        let user = store
            .append_agent_message(
                &agent,
                "user",
                &serde_json::json!([
                    {"type": "text", "text": "please deploy the"},
                    {"type": "tool_use", "name": "excludedblockterm"},
                    {"type": "text", "text": "staging environment"},
                ]),
                &ts,
            )
            .await
            .expect("append user");
        let assistant = store
            .append_agent_message(
                &agent,
                "assistant",
                &serde_json::json!("bare string reply zebrafish"),
                &ts,
            )
            .await
            .expect("append assistant");
        let fallback = store
            .append_agent_message(
                &agent,
                "user",
                &serde_json::json!({"unexpected": "shape", "word": "quokka"}),
                &ts,
            )
            .await
            .expect("append fallback-shape user");
        store
            .append_agent_message(
                &agent,
                "tool",
                &serde_json::json!([{"type": "text", "text": "toolonlyterm"}]),
                &ts,
            )
            .await
            .expect("append tool");
        store
            .append_agent_message(
                &agent,
                "system",
                &serde_json::json!([{"type": "text", "text": "systemonlyterm"}]),
                &ts,
            )
            .await
            .expect("append system");

        assert_eq!(
            fts_row_count(&store).await,
            3,
            "only the user/assistant rows are indexed"
        );
        // Phrase across the block boundary proves single-space joining.
        assert_eq!(
            fts_match_ids(&store, "\"the staging\"").await,
            vec![user.id.clone()]
        );
        assert_eq!(
            fts_match_ids(&store, "zebrafish").await,
            vec![assistant.id.clone()]
        );
        // Porter stemming: "deploy" indexed, query with a stemmed variant.
        assert_eq!(
            fts_match_ids(&store, "deploying").await,
            vec![user.id.clone()]
        );
        // Non-string/array content falls back to its compact JSON encoding.
        assert_eq!(fts_match_ids(&store, "quokka").await, vec![fallback.id]);
        // Non-text blocks and non-user/assistant roles contribute nothing.
        assert!(fts_match_ids(&store, "excludedblockterm").await.is_empty());
        assert!(fts_match_ids(&store, "toolonlyterm").await.is_empty());
        assert!(fts_match_ids(&store, "systemonlyterm").await.is_empty());
        // The 0112 ranking-context table tracks the same subset.
        assert_eq!(ctx_row_count(&store).await, 3);
        assert_search_ctx_consistent(&store).await;
    }

    /// The `agent.replaceMessages` swap (DELETE + re-INSERT) drops every
    /// stale FTS row and indexes only the replacement batch's
    /// user/assistant rows; deleting the session cascades `agent_message`
    /// away and the cascade fires the FTS delete trigger, emptying the
    /// index.
    #[tokio::test]
    async fn fts_synced_on_replace_and_session_delete() {
        use intent_core::now_iso;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-fts-swap".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent = AgentId("agent-fts-swap".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent, &ws_id, &ts, None))
            .await
            .expect("insert session");
        for text in ["staleterm one", "staleterm two"] {
            store
                .append_agent_message(
                    &agent,
                    "user",
                    &serde_json::json!([{"type": "text", "text": text}]),
                    &ts,
                )
                .await
                .expect("append original");
        }
        assert_eq!(fts_match_ids(&store, "staleterm").await.len(), 2);

        let replacement_user = serde_json::json!([{"type": "text", "text": "freshterm"}]);
        let replacement_tool = serde_json::json!([{"type": "text", "text": "swappedtoolterm"}]);
        let replaced = store
            .replace_agent_messages(
                &agent,
                &[
                    ReplaceMessage {
                        role: "user",
                        content: &replacement_user,
                        metadata: None,
                        created_at: &ts,
                    },
                    ReplaceMessage {
                        role: "tool",
                        content: &replacement_tool,
                        metadata: None,
                        created_at: &ts,
                    },
                ],
            )
            .await
            .expect("replace messages");
        assert!(
            fts_match_ids(&store, "staleterm").await.is_empty(),
            "stale rows are gone after the swap"
        );
        assert_eq!(
            fts_match_ids(&store, "freshterm").await,
            vec![replaced[0].id.clone()]
        );
        assert!(fts_match_ids(&store, "swappedtoolterm").await.is_empty());
        assert_eq!(fts_row_count(&store).await, 1);
        assert_eq!(ctx_row_count(&store).await, 1);
        assert_search_ctx_consistent(&store).await;

        assert!(store
            .delete_agent_session(&ws_id, &agent)
            .await
            .expect("delete session"));
        assert_eq!(
            fts_row_count(&store).await,
            0,
            "cascade delete of agent_message empties the index"
        );
        assert_eq!(
            ctx_row_count(&store).await,
            0,
            "cascade delete empties the ranking-context table too"
        );
    }

    /// Direct `UPDATE agent_message SET role/agent_id` keeps the
    /// ranking-context table in sync via the
    /// `agent_message_search_after_update` trigger (0211): role changes move
    /// rows in and out of the indexed subset together with the FTS index,
    /// and an `agent_id` re-parent refreshes the denormalized
    /// agent/workspace columns instead of stranding stale values.
    #[tokio::test]
    async fn search_ctx_synced_on_direct_role_and_agent_updates() {
        use intent_core::now_iso;
        let tmp = TempDb::new("test-ctx-update-trigger");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_a = WorkspaceId("ws-ctx-upd-a".to_string());
        let ws_b = WorkspaceId("ws-ctx-upd-b".to_string());
        for ws in [&ws_a, &ws_b] {
            store
                .insert_workspace(&baseline_test_workspace(ws, &ts))
                .await
                .expect("insert workspace");
        }
        let agent_a = AgentId("agent-ctx-upd-a".to_string());
        let agent_b = AgentId("agent-ctx-upd-b".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent_a, &ws_a, &ts, None))
            .await
            .expect("insert session a");
        store
            .insert_agent_session(&baseline_test_session(&agent_b, &ws_b, &ts, None))
            .await
            .expect("insert session b");
        let msg = store
            .append_agent_message(
                &agent_a,
                "user",
                &serde_json::json!([{"type": "text", "text": "ctxupdterm"}]),
                &ts,
            )
            .await
            .expect("append user");
        assert_eq!(ctx_row_count(&store).await, 1);

        // role → non-indexed: the row leaves ctx (and the FTS index).
        sqlx::query("UPDATE agent_message SET role = 'tool' WHERE id = ?")
            .bind(&msg.id)
            .execute(store.write_pool())
            .await
            .expect("update role to tool");
        assert_eq!(ctx_row_count(&store).await, 0);
        assert_search_ctx_consistent(&store).await;

        // role → indexed again: the row re-enters ctx.
        sqlx::query("UPDATE agent_message SET role = 'assistant' WHERE id = ?")
            .bind(&msg.id)
            .execute(store.write_pool())
            .await
            .expect("update role back");
        assert_eq!(ctx_row_count(&store).await, 1);
        assert_search_ctx_consistent(&store).await;

        // agent_id re-parent: denormalized agent/workspace must refresh.
        sqlx::query("UPDATE agent_message SET agent_id = ? WHERE id = ?")
            .bind(&agent_b.0)
            .bind(&msg.id)
            .execute(store.write_pool())
            .await
            .expect("re-parent message");
        let (ctx_agent, ctx_ws): (String, String) =
            sqlx::query("SELECT agent_id, workspace_id FROM agent_message_search_ctx")
                .fetch_one(store.read_pool())
                .await
                .map(|row| (row.get("agent_id"), row.get("workspace_id")))
                .expect("read ctx row");
        assert_eq!(ctx_agent, agent_b.0);
        assert_eq!(ctx_ws, ws_b.0);
        assert_search_ctx_consistent(&store).await;
    }

    /// The one-time activation VACUUM (`activate_incremental_vacuum`) may
    /// renumber `agent_message`'s implicit rowids (TEXT primary key). Search
    /// is keyed on the explicit search id (0211), so matches keep resolving
    /// to the correct message rows without a rebuild.
    #[tokio::test]
    async fn fts_survives_vacuum_activation() {
        use crate::AutoVacuumActivation;
        use intent_core::now_iso;
        let tmp = TempDb::new("test-agent-repo");
        // Legacy DB in auto_vacuum=NONE mode so activation runs a real VACUUM
        // (Store::open's pragma is recorded but inert on an existing file).
        {
            let opts = sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&*tmp)
                .create_if_missing(true);
            let pool = sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(opts)
                .await
                .expect("open legacy pool");
            sqlx::query("CREATE TABLE filler (id INTEGER PRIMARY KEY, data BLOB)")
                .execute(&pool)
                .await
                .expect("create filler");
            pool.close().await;
        }
        let store = Store::open(&tmp).await.expect("open store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-fts-vacuum".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent = AgentId("agent-fts-vacuum".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent, &ws_id, &ts, None))
            .await
            .expect("insert session");
        // A deleted low-rowid row leaves a gap, so the VACUUM may renumber
        // the survivor's implicit rowid.
        let doomed = store
            .append_agent_message(
                &agent,
                "user",
                &serde_json::json!([{"type": "text", "text": "doomed"}]),
                &ts,
            )
            .await
            .expect("append doomed");
        let survivor = store
            .append_agent_message(
                &agent,
                "user",
                &serde_json::json!([{"type": "text", "text": "survivorterm"}]),
                &ts,
            )
            .await
            .expect("append survivor");
        sqlx::query("DELETE FROM agent_message WHERE id = ?")
            .bind(&doomed.id)
            .execute(store.write_pool())
            .await
            .expect("delete doomed row");

        match store
            .activate_incremental_vacuum()
            .await
            .expect("activation")
        {
            AutoVacuumActivation::Activated { .. } => {}
            AutoVacuumActivation::AlreadyIncremental => {
                panic!("first activation on a NONE DB should run VACUUM")
            }
        }

        assert_eq!(
            fts_match_ids(&store, "survivorterm").await,
            vec![survivor.id.clone()],
            "post-VACUUM matches resolve to the correct message row"
        );
        assert_eq!(fts_row_count(&store).await, 1);
        // And the index keeps tracking subsequent writes.
        let after = store
            .append_agent_message(
                &agent,
                "assistant",
                &serde_json::json!([{"type": "text", "text": "postvacuumterm"}]),
                &ts,
            )
            .await
            .expect("append after VACUUM");
        assert_eq!(
            fts_match_ids(&store, "postvacuumterm").await,
            vec![after.id]
        );
        // The ranking-context table keeps tracking subsequent writes.
        assert_eq!(ctx_row_count(&store).await, 2);
        assert_search_ctx_consistent(&store).await;
    }

    /// `search.messages` workspace tiering: with equally-relevant matches in
    /// a preferred active workspace, another active workspace, and an
    /// archived workspace, adjusted ranks order preferred → other active →
    /// archived. The [`ARCHIVED_WORKSPACE_PENALTY`] applies with or without
    /// `prefer_workspace_id`, and hard workspace scoping still returns
    /// archived rows (the penalty is a ranking adjustment, never a filter).
    #[tokio::test]
    async fn search_messages_fts_tiers_active_above_archived() {
        use intent_core::now_iso;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_pref = WorkspaceId("ws-tier-pref".to_string());
        let ws_active = WorkspaceId("ws-tier-active".to_string());
        let ws_arch = WorkspaceId("ws-tier-arch".to_string());
        for ws in [&ws_pref, &ws_active] {
            store
                .insert_workspace(&baseline_test_workspace(ws, &ts))
                .await
                .expect("insert workspace");
        }
        let mut archived_ws = baseline_test_workspace(&ws_arch, &ts);
        archived_ws.archived = true;
        archived_ws.archived_at = Some(ts.clone());
        store
            .insert_workspace(&archived_ws)
            .await
            .expect("insert archived workspace");
        for (agent, ws) in [
            ("agent-tier-pref", &ws_pref),
            ("agent-tier-active", &ws_active),
            ("agent-tier-arch", &ws_arch),
        ] {
            let agent = AgentId(agent.to_string());
            store
                .insert_agent_session(&baseline_test_session(&agent, ws, &ts, None))
                .await
                .expect("insert session");
            store
                .append_agent_message(
                    &agent,
                    "user",
                    &serde_json::json!("tierterm equally relevant"),
                    &ts,
                )
                .await
                .expect("append message");
        }
        let ws_of = |hits: &[MessageFtsMatch]| {
            hits.iter()
                .map(|h| h.workspace_id.clone())
                .collect::<Vec<_>>()
        };

        // preferred → other active → archived under prefer_workspace_id.
        let hits = store
            .search_agent_messages_fts("tierterm", None, None, None, Some(&ws_pref), None)
            .await
            .expect("tiered search");
        assert_eq!(
            ws_of(&hits),
            vec![ws_pref.0.clone(), ws_active.0.clone(), ws_arch.0.clone()]
        );

        // No prefer_workspace_id: the archived penalty still applies, by
        // exactly ARCHIVED_WORKSPACE_PENALTY bm25 units on equal content.
        let hits = store
            .search_agent_messages_fts("tierterm", None, None, None, None, None)
            .await
            .expect("unpreferred search");
        assert_eq!(hits.len(), 3);
        assert_eq!(hits[2].workspace_id, ws_arch.0, "archived match ranks last");
        assert!((hits[2].rank - hits[0].rank - ARCHIVED_WORKSPACE_PENALTY).abs() < 1e-9);

        // Hard workspace scoping to the archived workspace still matches.
        let hits = store
            .search_agent_messages_fts("tierterm", Some(&ws_arch), None, None, None, None)
            .await
            .expect("scoped search");
        assert_eq!(ws_of(&hits), vec![ws_arch.0.clone()]);
    }

    /// The archived-workspace penalty is a soft boost, not strict tiering: a
    /// decisively better bm25 match from an archived workspace (short
    /// document dense in the query term) still outranks a weak match from an
    /// active workspace (single occurrence in a long document).
    #[tokio::test]
    async fn search_messages_fts_archived_penalty_is_soft() {
        use intent_core::now_iso;
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_active = WorkspaceId("ws-soft-active".to_string());
        let ws_arch = WorkspaceId("ws-soft-arch".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_active, &ts))
            .await
            .expect("insert workspace");
        let mut archived_ws = baseline_test_workspace(&ws_arch, &ts);
        archived_ws.archived = true;
        archived_ws.archived_at = Some(ts.clone());
        store
            .insert_workspace(&archived_ws)
            .await
            .expect("insert archived workspace");
        let active_agent = AgentId("agent-soft-active".to_string());
        let arch_agent = AgentId("agent-soft-arch".to_string());
        store
            .insert_agent_session(&baseline_test_session(&active_agent, &ws_active, &ts, None))
            .await
            .expect("insert active session");
        store
            .insert_agent_session(&baseline_test_session(&arch_agent, &ws_arch, &ts, None))
            .await
            .expect("insert archived session");
        // Filler documents keep the query term rare in the corpus (IDF up).
        for _ in 0..8 {
            store
                .append_agent_message(
                    &active_agent,
                    "user",
                    &serde_json::json!("padword ".repeat(8).trim()),
                    &ts,
                )
                .await
                .expect("append filler");
        }
        // Weak active match: one occurrence buried in a long document.
        store
            .append_agent_message(
                &active_agent,
                "user",
                &serde_json::json!(format!("needleterm {}", "padword ".repeat(60).trim())),
                &ts,
            )
            .await
            .expect("append weak match");
        // Decisively better archived match: short and dense in the term.
        store
            .append_agent_message(
                &arch_agent,
                "user",
                &serde_json::json!("needleterm ".repeat(8).trim()),
                &ts,
            )
            .await
            .expect("append strong match");

        let hits = store
            .search_agent_messages_fts("needleterm", None, None, None, None, None)
            .await
            .expect("soft-boost search");
        assert_eq!(hits.len(), 2, "penalty never excludes archived matches");
        assert_eq!(
            hits[0].workspace_id, ws_arch.0,
            "decisively better archived match overcomes the penalty: {hits:?}"
        );
        assert_eq!(hits[1].workspace_id, ws_active.0);
    }

    /// Harness stamp round-trip (0096): a session inserted with a harness
    /// version + captured agentFeatures snapshot reads both back verbatim on
    /// the full and summary lookups.
    #[tokio::test]
    async fn harness_stamp_roundtrip() {
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws_id = WorkspaceId("ws-test".to_string());
        insert_test_workspace(&store, &ws_id).await;
        let snapshot = serde_json::json!({ "taskGraph": true, "backgroundHooks": false });
        let mut session = test_harness_session(&ws_id);
        session.harness_version = "2.3".to_string();
        session.harness_features = Some(snapshot.clone());
        store.insert_agent_session(&session).await.expect("insert");

        let full = store
            .get_agent_session_with_transcript(&session.id)
            .await
            .expect("get");
        assert_eq!(full.harness_version, "2.3");
        assert_eq!(full.harness_features, Some(snapshot.clone()));
        let summary = store
            .get_agent_session_summary(&session.id)
            .await
            .expect("summary");
        assert_eq!(summary.harness_version, "2.3");
        assert_eq!(summary.harness_features, Some(snapshot));
    }

    /// Migration-0096 backfill: a row written without the harness columns
    /// (simulating a pre-feature session) reads back harnessVersion "1.0"
    /// with no captured features.
    #[tokio::test]
    async fn harness_backfill_defaults_to_one_dot_zero() {
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws_id = WorkspaceId("ws-test".to_string());
        insert_test_workspace(&store, &ws_id).await;
        let session = test_harness_session(&ws_id);
        // Insert bypassing the harness binds — only the pre-0096 column set —
        // so the schema defaults apply exactly as the migration backfill did.
        sqlx::query(
            "INSERT INTO agent_session (id, workspace_id, name, name_explicitly_set, status, \
             is_active, created_at, updated_at) VALUES (?,?,?,0,'idle',0,?,?)",
        )
        .bind(&session.id.0)
        .bind(&ws_id.0)
        .bind(&session.name)
        .bind(&session.created_at)
        .bind(&session.updated_at)
        .execute(store.write_pool())
        .await
        .expect("raw legacy insert");

        let full = store
            .get_agent_session_with_transcript(&session.id)
            .await
            .expect("get");
        assert_eq!(full.harness_version, "1.0", "backfill pins 1.0");
        assert_eq!(full.harness_features, None, "legacy rows carry no snapshot");
        let summary = store
            .get_agent_session_summary(&session.id)
            .await
            .expect("summary");
        assert_eq!(summary.harness_version, "1.0");
        assert_eq!(summary.harness_features, None);
    }

    /// The taskGraph pin folds into the harness snapshot: the reader prefers
    /// `harness_features -> '$.taskGraph'` and falls back to the legacy
    /// `task_graph_enabled` column for pre-snapshot rows (behavior identical).
    #[tokio::test]
    async fn task_graph_reader_prefers_snapshot_with_legacy_fallback() {
        let tmp = TempDb::new("test-agent-repo");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws_id = WorkspaceId("ws-test".to_string());
        insert_test_workspace(&store, &ws_id).await;

        // Snapshot present: taskGraph true wins even with the legacy pin off.
        let mut with_snapshot = test_harness_session(&ws_id);
        with_snapshot.harness_features = Some(serde_json::json!({ "taskGraph": true }));
        store
            .insert_agent_session_with_task_graph(&with_snapshot, false)
            .await
            .expect("insert with snapshot");
        assert!(
            store
                .get_agent_session_task_graph_enabled(&with_snapshot.id)
                .await
                .expect("read snapshot pin"),
            "snapshot taskGraph=true wins over legacy column 0"
        );

        // No snapshot (legacy row): the 0095 column still governs.
        let legacy = test_harness_session(&ws_id);
        store
            .insert_agent_session_with_task_graph(&legacy, true)
            .await
            .expect("insert legacy");
        assert!(
            store
                .get_agent_session_task_graph_enabled(&legacy.id)
                .await
                .expect("read legacy pin"),
            "NULL snapshot falls back to task_graph_enabled"
        );
    }

    /// Minimal valid session for the harness tests; harness fields at their
    /// legacy defaults (callers override as needed).
    fn test_harness_session(ws_id: &WorkspaceId) -> AgentSession {
        let ts = intent_core::now_iso();
        AgentSession {
            id: AgentId(format!("agent-{}", uuid::Uuid::new_v4())),
            workspace_id: ws_id.clone(),
            name: "Harness".to_string(),
            status: AgentStatus::Idle,
            created_at: ts.clone(),
            updated_at: ts,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn count_child_agents_distinguishes_active_from_unsettled() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-child-agent-counts");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws = WorkspaceId("ws-parent".to_string());
        let other_ws = WorkspaceId("ws-child-remote".to_string());
        insert_test_workspace(&store, &ws).await;
        insert_test_workspace(&store, &other_ws).await;

        let parent = AgentId("agent-parent".to_string());
        let children = [
            ("active", AgentStatus::Active, true, &ws),
            (
                "processing-remote",
                AgentStatus::Processing,
                true,
                &other_ws,
            ),
            ("idle", AgentStatus::RuntimeIdle, false, &ws),
            ("hook-waiting", AgentStatus::RuntimeIdle, false, &ws),
            ("pending", AgentStatus::Pending, false, &ws),
            ("inactive-active-status", AgentStatus::Active, false, &ws),
        ];
        for (suffix, status, is_active, workspace_id) in children {
            let id = AgentId(format!("agent-child-{suffix}"));
            let mut session = baseline_test_session(&id, workspace_id, &ts, Some("acp-live"));
            session.parent_agent_id = Some(parent.clone());
            session.status = status;
            session.is_active = is_active;
            store
                .insert_agent_session(&session)
                .await
                .expect("insert child");
        }

        for status in [
            AgentStatus::Completed,
            AgentStatus::Error,
            AgentStatus::Deleted,
        ] {
            let id = AgentId(format!("agent-terminal-{status:?}"));
            let mut session = baseline_test_session(&id, &ws, &ts, Some("acp-live"));
            session.parent_agent_id = Some(parent.clone());
            session.status = status;
            session.is_active = true;
            store
                .insert_agent_session(&session)
                .await
                .expect("insert terminal child");
        }

        let mut unrelated = baseline_test_session(
            &AgentId("agent-unrelated".to_string()),
            &ws,
            &ts,
            Some("acp-live"),
        );
        unrelated.parent_agent_id = Some(AgentId("agent-other-parent".to_string()));
        unrelated.status = AgentStatus::Active;
        unrelated.is_active = true;
        store
            .insert_agent_session(&unrelated)
            .await
            .expect("insert unrelated child");

        let counts = store.count_child_agents(&parent).await.expect("counts");
        assert_eq!(counts.active, 2);
        assert_eq!(counts.unsettled, 6);
        assert_eq!(counts.running, 4);
        assert_eq!(
            store
                .count_unsettled_child_agents(&parent)
                .await
                .expect("legacy count"),
            counts.unsettled
        );
    }

    /// `list_child_agent_summaries` returns every direct child — any status,
    /// any workspace (delegation crosses workspaces) — and nothing else.
    #[tokio::test]
    async fn list_child_agent_summaries_returns_direct_children_across_workspaces() {
        use intent_core::now_iso;

        let tmp = TempDb::new("test-list-child-summaries");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws = WorkspaceId("ws-parent".to_string());
        let other_ws = WorkspaceId("ws-child-remote".to_string());
        insert_test_workspace(&store, &ws).await;
        insert_test_workspace(&store, &other_ws).await;

        let parent = AgentId("agent-parent".to_string());
        for (suffix, status, workspace_id) in [
            ("local", AgentStatus::RuntimeIdle, &ws),
            ("remote", AgentStatus::Active, &other_ws),
            ("terminal", AgentStatus::Completed, &ws),
        ] {
            let id = AgentId(format!("agent-child-{suffix}"));
            let mut session = baseline_test_session(&id, workspace_id, &ts, Some("acp-live"));
            session.parent_agent_id = Some(parent.clone());
            session.status = status;
            store
                .insert_agent_session(&session)
                .await
                .expect("insert child");
        }
        // A grandchild (child of a child) is NOT a direct child of `parent`.
        let mut grandchild = baseline_test_session(
            &AgentId("agent-grandchild".to_string()),
            &ws,
            &ts,
            Some("acp-live"),
        );
        grandchild.parent_agent_id = Some(AgentId("agent-child-local".to_string()));
        store
            .insert_agent_session(&grandchild)
            .await
            .expect("insert grandchild");
        // An unrelated agent with a different parent.
        let mut unrelated = baseline_test_session(
            &AgentId("agent-unrelated".to_string()),
            &ws,
            &ts,
            Some("acp-live"),
        );
        unrelated.parent_agent_id = Some(AgentId("agent-other-parent".to_string()));
        store
            .insert_agent_session(&unrelated)
            .await
            .expect("insert unrelated child");

        let children = store
            .list_child_agent_summaries(&parent)
            .await
            .expect("list children");
        let mut ids: Vec<&str> = children.iter().map(|s| s.id.0.as_str()).collect();
        ids.sort_unstable();
        assert_eq!(
            ids,
            vec![
                "agent-child-local",
                "agent-child-remote",
                "agent-child-terminal"
            ]
        );
        // Summaries carry the fields the retire guard/cascade reads.
        let remote = children
            .iter()
            .find(|s| s.id.0 == "agent-child-remote")
            .unwrap();
        assert_eq!(remote.workspace_id, other_ws);
        assert_eq!(remote.status, AgentStatus::Active);
        assert!(remote.retired_at.is_none());

        let none = store
            .list_child_agent_summaries(&AgentId("agent-child-remote".to_string()))
            .await
            .expect("leaf has no children");
        assert!(none.is_empty());
    }

    /// Insert a minimal workspace row so agent-session FKs resolve.
    async fn insert_test_workspace(store: &Store, ws_id: &WorkspaceId) {
        use intent_core::{now_iso, Workspace};
        let ts = now_iso();
        let workspace = Workspace {
            id: ws_id.clone(),
            title: "Test".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts,
            ..Default::default()
        };
        store
            .insert_workspace(&workspace)
            .await
            .expect("insert workspace");
    }

    /// Seed a message-heavy fixture for the `search.messages` FTS benchmark:
    /// `n_ws` workspaces (the last one archived), `agents_per_ws` sessions
    /// each, `msgs_per_agent` user/assistant messages per session. Most
    /// messages contain the broad token "deploy" (the pathological
    /// common-term query from monorepo#3529); every message carries a few
    /// hundred bytes of filler so the fixture approximates a real dogfood
    /// transcript DB.
    async fn seed_search_bench_fixture(
        store: &Store,
        n_ws: usize,
        agents_per_ws: usize,
        msgs_per_agent: usize,
    ) -> Vec<WorkspaceId> {
        let ts = "2026-01-01T00:00:00Z";
        let filler = "component pipeline latency budget review checklist artifact \
                      terminal session workspace daemon protocol channel release ";
        let mut ws_ids = Vec::new();
        for wi in 0..n_ws {
            let ws_id = WorkspaceId(format!("ws-bench-{wi}"));
            let mut ws = baseline_test_workspace(&ws_id, ts);
            if wi == n_ws - 1 {
                ws.archived = true;
                ws.archived_at = Some(ts.to_string());
            }
            store.insert_workspace(&ws).await.expect("insert ws");
            for ai in 0..agents_per_ws {
                let agent_id = AgentId(format!("agent-bench-{wi}-{ai}"));
                let session = baseline_test_session(&agent_id, &ws_id, ts, None);
                let mut contents = Vec::with_capacity(msgs_per_agent);
                let mut stamps = Vec::with_capacity(msgs_per_agent);
                for mi in 0..msgs_per_agent {
                    // ~90% of messages match the broad query token.
                    let lead = if mi % 10 == 0 { "quiet" } else { "deploy" };
                    let text = format!(
                        "{lead} step {wi}-{ai}-{mi}: {}",
                        filler.repeat(16 + (mi % 16))
                    );
                    contents.push(serde_json::json!([{ "type": "text", "text": text }]));
                    // Globally unique, insertion-ordered stamps (day=ws,
                    // hour=agent), mirroring the production append-only log
                    // where created_at order == rowid order. This alignment
                    // is what makes the two-phase/single-pass equivalence
                    // test exact; the rowid-tiebreak divergence test below
                    // covers the misaligned (import) case.
                    stamps.push(format!(
                        "2026-01-{:02}T{:02}:{:02}:{:02}Z",
                        wi + 1,
                        ai,
                        mi / 60,
                        mi % 60
                    ));
                }
                let messages: Vec<ReplaceMessage<'_>> = contents
                    .iter()
                    .zip(&stamps)
                    .enumerate()
                    .map(|(mi, (content, created_at))| ReplaceMessage {
                        role: if mi % 2 == 0 { "user" } else { "assistant" },
                        content,
                        metadata: None,
                        created_at,
                    })
                    .collect();
                store
                    .insert_agent_session_with_messages(&session, &messages)
                    .await
                    .expect("insert session with messages");
            }
            ws_ids.push(ws_id);
        }
        ws_ids
    }

    /// The retired single-pass `search.messages` query (pre-monorepo#3529),
    /// kept verbatim as the semantics reference for the equivalence test and
    /// the manual benchmark: same boosts, filters, ordering, and limit
    /// handling as the shipped two-phase shape, expressed the old way.
    const SINGLE_PASS_SEARCH_SQL: &str =
        "SELECT m.id AS message_id, m.agent_id, m.role, m.content, m.created_at, \
                    s.workspace_id, s.name AS agent_name, \
                    bm25(agent_message_fts) \
                      - (CASE WHEN s.workspace_id = ? THEN ? ELSE 0.0 END) \
                      + (CASE WHEN w.archived <> 0 THEN ? ELSE 0.0 END) AS adjusted_rank \
             FROM agent_message_fts \
             JOIN agent_message_search_ctx c ON c.search_id = agent_message_fts.rowid \
             JOIN agent_message m ON m.id = c.message_id \
             JOIN agent_session s ON s.id = m.agent_id \
             JOIN workspace w ON w.id = s.workspace_id \
             WHERE agent_message_fts MATCH ? \
               AND (? IS NULL OR s.workspace_id = ?) \
               AND (? IS NULL OR m.agent_id = ?) \
               AND (? IS NULL OR m.role = ?) \
             ORDER BY adjusted_rank ASC, m.created_at DESC, m.id ASC \
             LIMIT ?";

    /// Run [`SINGLE_PASS_SEARCH_SQL`] with the same parameter surface as
    /// [`Store::search_agent_messages_fts`], returning `(message_id, rank)`
    /// pairs in result order.
    async fn single_pass_search(
        store: &Store,
        match_expr: &str,
        workspace_id: Option<&WorkspaceId>,
        agent_id: Option<&str>,
        role: Option<&str>,
        prefer_workspace_id: Option<&WorkspaceId>,
        limit: Option<i64>,
    ) -> Vec<(String, f64)> {
        let rows = sqlx::query(SINGLE_PASS_SEARCH_SQL)
            .bind(prefer_workspace_id.map(|w| w.0.as_str()))
            .bind(PREFER_WORKSPACE_BOOST)
            .bind(ARCHIVED_WORKSPACE_PENALTY)
            .bind(match_expr)
            .bind(workspace_id.map(|w| w.0.as_str()))
            .bind(workspace_id.map(|w| w.0.as_str()))
            .bind(agent_id)
            .bind(agent_id)
            .bind(role)
            .bind(role)
            .bind(limit.map_or(-1, |n| n.max(0)))
            .fetch_all(store.read_pool())
            .await
            .expect("single-pass reference query");
        rows.iter()
            .map(|row| {
                (
                    col::<String>(row, "message_id").expect("message_id"),
                    col::<f64>(row, "adjusted_rank").expect("adjusted_rank"),
                )
            })
            .collect()
    }

    /// Equivalence guard for the two-phase `search_agent_messages_fts` shape
    /// (monorepo#3529): across every filter/boost/limit combination, the
    /// shipped query must return exactly the rows — same order, same
    /// adjusted ranks — as the retired single-pass reference query.
    #[tokio::test]
    async fn search_messages_fts_two_phase_matches_single_pass() {
        type Case<'a> = (
            &'a str,
            Option<&'a WorkspaceId>,
            Option<&'a str>,
            Option<&'a str>,
            Option<&'a WorkspaceId>,
            Option<i64>,
        );
        let tmp = TempDb::new("test-fts-two-phase-equivalence");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws_ids = seed_search_bench_fixture(&store, 3, 2, 40).await;
        let ws0 = &ws_ids[0];
        let archived = &ws_ids[2];
        let agent = "agent-bench-0-1";

        let cases: Vec<Case<'_>> = vec![
            ("deploy", None, None, None, None, Some(10)),
            ("deploy", None, None, None, Some(ws0), Some(10)),
            ("deploy", None, None, None, Some(archived), Some(25)),
            ("deploy", Some(ws0), None, None, None, Some(25)),
            ("deploy", Some(archived), None, None, Some(ws0), Some(10)),
            ("deploy", None, Some(agent), None, Some(ws0), Some(5)),
            ("deploy", None, None, Some("assistant"), None, Some(10)),
            (
                "deploy",
                Some(ws0),
                Some(agent),
                Some("user"),
                Some(ws0),
                Some(7),
            ),
            ("deploy", None, None, None, Some(ws0), None),
            ("deploy", None, None, None, None, Some(0)),
            ("quiet", None, None, None, Some(ws0), Some(10)),
            ("nomatchterm", None, None, None, None, Some(10)),
        ];
        for (match_expr, ws, agent_id, role, prefer, limit) in cases {
            let reference =
                single_pass_search(&store, match_expr, ws, agent_id, role, prefer, limit).await;
            let shipped = store
                .search_agent_messages_fts(match_expr, ws, agent_id, role, prefer, limit)
                .await
                .expect("two-phase query")
                .into_iter()
                .map(|m| (m.message_id, m.rank))
                .collect::<Vec<_>>();
            assert_eq!(
                shipped, reference,
                "two-phase result diverged from single-pass reference for \
                 match={match_expr:?} ws={ws:?} agent={agent_id:?} role={role:?} \
                 prefer={prefer:?} limit={limit:?}"
            );
        }
    }

    /// Plan-shape regression guard (monorepo#4127): the ranking subquery
    /// must resolve filters and rank adjustments from the dense
    /// `agent_message_search_ctx` table (0112), never by joining the fat
    /// `agent_message` / `agent_session` tables per FTS candidate — that
    /// per-candidate random page read into multi-KB rows is exactly what
    /// breached the 1s budget. `EXPLAIN QUERY PLAN` names each table an
    /// execution step touches; `agent_message` and `agent_session` may each
    /// appear exactly once (the outer LIMIT-rows join), and the ctx table
    /// must appear as a rowid SEARCH, not a SCAN.
    #[tokio::test]
    async fn search_messages_fts_ranking_pass_avoids_fat_tables() {
        use intent_core::now_iso;
        let tmp = TempDb::new("test-fts-plan-shape");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = now_iso();
        let ws_id = WorkspaceId("ws-plan".to_string());
        store
            .insert_workspace(&baseline_test_workspace(&ws_id, &ts))
            .await
            .expect("insert workspace");
        let agent = AgentId("agent-plan".to_string());
        store
            .insert_agent_session(&baseline_test_session(&agent, &ws_id, &ts, None))
            .await
            .expect("insert session");

        // The exact production statement (shared builder — see
        // `search_messages_fts_sql`) with every optional filter present,
        // the widest surface that could regress.
        let sql = format!(
            "EXPLAIN QUERY PLAN {}",
            search_messages_fts_sql(true, true, true)
        );
        let plan: Vec<String> = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind("ws-plan")
            .bind(PREFER_WORKSPACE_BOOST)
            .bind(ARCHIVED_WORKSPACE_PENALTY)
            .bind("deploy")
            .bind("ws-plan")
            .bind("agent-plan")
            .bind("user")
            .bind(10_i64)
            .fetch_all(store.read_pool())
            .await
            .expect("explain query plan")
            .iter()
            .map(|row| row.get::<String, _>("detail"))
            .collect();
        // EXPLAIN QUERY PLAN details name tables by their alias
        // ("SEARCH m USING INTEGER PRIMARY KEY (rowid=?)"); `m`/`s` are the
        // fat outer-phase tables, `c` the ranking ctx table.
        let joined = plan.join("\n");
        let touches = |alias: &str| {
            plan.iter()
                .filter(|d| {
                    d.starts_with(&format!("SEARCH {alias} ")) || **d == format!("SCAN {alias}")
                })
                .count()
        };
        assert_eq!(
            touches("m"),
            1,
            "agent_message must be joined exactly once (outer phase only):\n{joined}"
        );
        assert_eq!(
            touches("s"),
            1,
            "agent_session must be joined exactly once (outer phase only):\n{joined}"
        );
        assert!(
            plan.iter()
                .any(|d| d.starts_with("SEARCH c USING INTEGER PRIMARY KEY")),
            "ranking ctx lookups must be rowid probes, not scans:\n{joined}"
        );
    }

    /// Documents the accepted rowid-tiebreak trade-off (monorepo#3529, PR
    /// review): once a write path lands historical `created_at` at fresh
    /// rowids (session import via `insert_agent_session_with_messages`, or
    /// `replace_agent_messages`), an exact-rank tie straddling the LIMIT
    /// cutoff may select a different — equally-ranked — row than the
    /// retired single-pass query's timestamp tiebreak. This test imports a
    /// message tying byte-identically in bm25 with the fixture's shortest
    /// "deploy" docs but carrying the oldest timestamp, then asserts the
    /// invariants that DO hold: identical rank sequences at the cutoff,
    /// selections drawn from the same unlimited result set, divergence
    /// confined to exactly-tied ranks, and full equivalence when no LIMIT
    /// splits the tie group.
    #[tokio::test]
    #[expect(clippy::float_cmp)] // rank ties are byte-identical bm25 values by construction
    async fn search_messages_fts_rowid_tiebreak_divergence_after_import() {
        let tmp = TempDb::new("test-fts-rowid-tiebreak-divergence");
        let store = Store::open(&tmp).await.expect("create test store");
        let ws_ids = seed_search_bench_fixture(&store, 3, 2, 40).await;
        let ws0 = &ws_ids[0];

        // Import a session whose message is shaped exactly like the
        // fixture's shortest "deploy" docs (same token count, tf(deploy)=1
        // → identical bm25 rank) but with a created_at OLDER than every
        // fixture message, landing at the newest rowid.
        let filler = "component pipeline latency budget review checklist artifact \
                      terminal session workspace daemon protocol channel release ";
        let agent_id = AgentId("agent-imported-9-9".to_string());
        let session = baseline_test_session(&agent_id, ws0, "2025-06-01T00:00:00Z", None);
        let text = format!("deploy step 9-9-16: {}", filler.repeat(16));
        let content = serde_json::json!([{ "type": "text", "text": text }]);
        store
            .insert_agent_session_with_messages(
                &session,
                &[ReplaceMessage {
                    role: "user",
                    content: &content,
                    metadata: None,
                    created_at: "2025-06-01T00:00:00Z",
                }],
            )
            .await
            .expect("import session");

        // Unlimited: both shapes return the same full row set, and the
        // outer rank/created_at/id ordering makes them identical.
        let reference_all =
            single_pass_search(&store, "deploy", None, None, None, None, None).await;
        let shipped_all = store
            .search_agent_messages_fts("deploy", None, None, None, None, None)
            .await
            .expect("two-phase query, no limit")
            .into_iter()
            .map(|m| (m.message_id, m.rank))
            .collect::<Vec<_>>();
        assert_eq!(shipped_all, reference_all, "unlimited results must agree");

        // limit=5 splits the top tie group: rank sequences must still be
        // identical, every selected row must come from the unlimited set
        // with its same rank, and any selection difference must be confined
        // to rows whose adjusted ranks are exactly equal.
        let reference = single_pass_search(&store, "deploy", None, None, None, None, Some(5)).await;
        let shipped = store
            .search_agent_messages_fts("deploy", None, None, None, None, Some(5))
            .await
            .expect("two-phase query, limit 5")
            .into_iter()
            .map(|m| (m.message_id, m.rank))
            .collect::<Vec<_>>();
        assert_eq!(shipped.len(), reference.len());
        let shipped_ranks: Vec<f64> = shipped.iter().map(|(_, r)| *r).collect();
        let reference_ranks: Vec<f64> = reference.iter().map(|(_, r)| *r).collect();
        assert_eq!(
            shipped_ranks, reference_ranks,
            "rank sequences at the cutoff must be identical"
        );
        for (id, rank) in &shipped {
            assert!(
                reference_all
                    .iter()
                    .any(|(rid, rr)| rid == id && rr == rank),
                "shipped row {id} must appear in the unlimited reference set"
            );
        }
        let mut diverged = false;
        for ((sid, srank), (rid, rrank)) in shipped.iter().zip(&reference) {
            if sid != rid {
                diverged = true;
                assert_eq!(
                    srank, rrank,
                    "selection may differ only between exactly-tied ranks \
                     (shipped {sid} vs reference {rid})"
                );
            }
        }
        // The imported row does displace a same-rank fixture row at this
        // cutoff — the trade-off is real, not hypothetical. If this stops
        // holding, the fixture no longer exercises the misaligned case.
        assert!(
            diverged,
            "expected the rowid tiebreak to select differently at the cutoff"
        );
    }

    /// Manual benchmark for the `search.messages` query shapes (monorepo#3529).
    /// Compares the retired single-pass shape (full result rows — including
    /// the message `content` blob — dragged through the ORDER BY sorter for
    /// every FTS candidate) against the shipped two-phase shape (rank a
    /// minimal projection, join content back for the LIMIT rows only) and an
    /// FTS-only floor (no joins/boosts; not semantics-preserving — lower
    /// bound reference). Run with:
    /// `cargo test -p intent-store --release bench_search_messages_fts_query_shapes -- --ignored --nocapture`
    #[tokio::test]
    #[ignore = "manual benchmark (monorepo#3529); run with --ignored --nocapture, --release"]
    async fn bench_search_messages_fts_query_shapes() {
        use std::time::Instant;
        let tmp = TempDb::new("bench-search-fts");
        let store = Store::open(&tmp).await.expect("create bench store");
        let ws_ids = seed_search_bench_fixture(&store, 10, 4, 2500).await;
        let prefer = ws_ids[0].0.as_str();
        let match_expr = r#"("deploy" OR "deploy"*)"#;

        let old_shape = SINGLE_PASS_SEARCH_SQL;
        let fts_only = "SELECT rowid, bm25(agent_message_fts) AS r \
             FROM agent_message_fts WHERE agent_message_fts MATCH ? \
             ORDER BY r ASC LIMIT ?";

        for prefer_bind in [None, Some(prefer)] {
            for (name, run) in [("old-single-pass", true), ("new-two-phase", false)] {
                let mut best = f64::MAX;
                for _ in 0..3 {
                    let t = Instant::now();
                    let n = if run {
                        sqlx::query(old_shape)
                            .bind(prefer_bind)
                            .bind(PREFER_WORKSPACE_BOOST)
                            .bind(ARCHIVED_WORKSPACE_PENALTY)
                            .bind(match_expr)
                            .bind(Option::<&str>::None)
                            .bind(Option::<&str>::None)
                            .bind(Option::<&str>::None)
                            .bind(Option::<&str>::None)
                            .bind(Option::<&str>::None)
                            .bind(Option::<&str>::None)
                            .bind(10_i64)
                            .fetch_all(store.read_pool())
                            .await
                            .expect("old shape")
                            .len()
                    } else {
                        store
                            .search_agent_messages_fts(
                                match_expr,
                                None,
                                None,
                                None,
                                prefer_bind.map(WorkspaceId::from).as_ref(),
                                Some(10),
                            )
                            .await
                            .expect("new shape")
                            .len()
                    };
                    assert_eq!(n, 10);
                    best = best.min(t.elapsed().as_secs_f64());
                }
                println!("prefer={:?} {name}: best {best:.3}s", prefer_bind.is_some());
            }
        }
        let mut best = f64::MAX;
        for _ in 0..3 {
            let t = Instant::now();
            let rows = sqlx::query(fts_only)
                .bind(match_expr)
                .bind(10_i64)
                .fetch_all(store.read_pool())
                .await
                .expect("fts only");
            assert_eq!(rows.len(), 10);
            best = best.min(t.elapsed().as_secs_f64());
        }
        println!("fts-only floor: best {best:.3}s");
    }

    /// A `goal_set_by` value that does not decode (for example one carried
    /// in by a transfer archive) reads as no attribution: the session itself
    /// stays readable on every projection.
    #[tokio::test]
    async fn undecodable_goal_set_by_reads_as_none() {
        let tmp = TempDb::new("goal-set-by-decode");
        let store = Store::open(&tmp).await.expect("create test store");
        let ts = intent_core::now_iso();
        let ws = intent_core::WorkspaceId("ws-goal-set-by".to_string());
        store
            .insert_workspace(&intent_core::Workspace {
                id: ws.clone(),
                title: "Test".to_string(),
                branch: "main".to_string(),
                created_at: ts.clone(),
                updated_at: ts.clone(),
                ..Default::default()
            })
            .await
            .expect("insert workspace");
        let agent = AgentId(format!("agent-{}", uuid::Uuid::new_v4()));
        store
            .insert_agent_session(&AgentSession {
                id: agent.clone(),
                workspace_id: ws.clone(),
                name: "Owner".to_string(),
                status: intent_core::AgentStatus::Idle,
                created_at: ts.clone(),
                updated_at: ts,
                ..Default::default()
            })
            .await
            .expect("insert session");
        for bad in ["{}", r#"{"principal":"renamed"}"#, "not json"] {
            sqlx::query("UPDATE agent_session SET goal='g', goal_set_by=? WHERE id=?")
                .bind(bad)
                .bind(&agent.0)
                .execute(store.write_pool())
                .await
                .expect("plant goal_set_by");
            let summary = store
                .get_agent_session_summary(&agent)
                .await
                .expect("summary");
            assert_eq!(summary.goal.as_deref(), Some("g"), "{bad}");
            assert_eq!(summary.goal_set_by, None, "{bad}");
            let full = store
                .get_agent_session_without_messages(&agent)
                .await
                .expect("full row");
            assert_eq!(full.goal_set_by, None, "{bad}");
            let listed = store.list_agent_session_summaries(&ws).await.expect("list");
            assert_eq!(listed.len(), 1, "{bad}");
        }
    }
}
