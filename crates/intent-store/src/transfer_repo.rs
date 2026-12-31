//! Row statistics for the workspace transfer manifest (`workspace.transfer.plan`)
//! plus the generic row export/import used by the transfer archive: export
//! serializes every [`TRANSFER_TABLES`] row to JSON (`rows/<table>.jsonl` in
//! the archive), import inserts transformed rows back in one transaction.
//!
//! Enumerates every workspace-scoped table that rides in a transfer archive —
//! deliberately excluding `event` (event history stays on the source, spec
//! "Resolved Design Decisions" #3) and non-workspace-scoped tables (settings,
//! secrets, `known_repo`, usage stats, idempotency keys, clients).

use intent_core::daemon_only_metadata::{self, MetadataSource};
use intent_core::transfer::TransferTableStat;
use intent_core::{Error, Result, TokenUsageTotals, WorkspaceId};
use sqlx::{Column, Row, TypeInfo, ValueRef};

use crate::Store;

/// Workspace-scoped tables included in a transfer, each with the SQL predicate
/// that scopes its rows to one workspace (`?1` = workspace id). `agent_message`
/// and `agent_queue` have no `workspace_id` column and scope through their
/// owning `agent_session`; `completion_watch` is workspace-scoped from either
/// end of the parent/child pair.
///
/// **Adding workspace state? Transfer checklist.** Every table in the live
/// schema must appear here or in [`TRANSFER_EXCLUDED_TABLES`] — the
/// `every_live_table_has_an_explicit_transfer_decision` test fails otherwise.
/// When adding a table (or a column to a table listed here), decide:
///
/// 1. Does it ride the archive? Add it here with a workspace-scoping
///    predicate, or to [`TRANSFER_EXCLUDED_TABLES`] with a rationale.
/// 2. Does any column hold machine-local values (absolute paths, client ids,
///    daemon-local ids)? If so, add an import-side transformation in
///    `intent-svc-transfer/src/transfer_import.rs` (see its path/ID rewriting).
/// 3. Is there matching non-DB state? Assets dir and git bundle ride the
///    archive separately (`transfer_export.rs` / `transfer_git.rs`); runtime
///    state (hooks, PR monitors, agent queues) is rehydrated from these rows
///    on the target at import — make sure the rehydration path picks the new
///    state up.
///
/// Note: `sqlx::migrate!()` embeds migrations at compile time; `build.rs`
/// makes `intent-store` recompile when a `.sql` migration is added, renamed
/// or edited, so these tests see a new migration without a manual rebuild.
pub const TRANSFER_TABLES: &[(&str, &str)] = &[
    ("workspace", "id = ?1"),
    ("note", "workspace_id = ?1"),
    ("note_version", "workspace_id = ?1"),
    ("note_line_attribution", "workspace_id = ?1"),
    ("comment", "workspace_id = ?1"),
    // Historical human identity is immutable attribution, not a grant or a
    // principal FK. Import clears the private retry principal to avoid rebinding.
    ("discussion_conversation", "workspace_id = ?1"),
    ("workspace_discussion_conversation", "workspace_id = ?1"),
    ("discussion_participant", "workspace_id = ?1"),
    ("workspace_discussion_message", "workspace_id = ?1"),
    ("discussion_reaction", "workspace_id = ?1"),
    ("draft", "workspace_id = ?1"),
    ("agent_session", "workspace_id = ?1"),
    // Ownership must precede queue restoration; history is imported separately
    // from live delivery so already-delivered wakes never fire again.
    ("script_monitor", "workspace_id = ?1"),
    ("script_notification_job", "workspace_id = ?1"),
    (
        "agent_queue_admission",
        "workspace_id = ?1 AND phase != 'completed'",
    ),
    (
        "agent_message",
        "agent_id IN (SELECT id FROM agent_session WHERE workspace_id = ?1)",
    ),
    (
        "agent_message_payload",
        "agent_id IN (SELECT id FROM agent_session WHERE workspace_id = ?1)",
    ),
    (
        "agent_usage_cell",
        "agent_id IN (SELECT id FROM agent_session WHERE workspace_id = ?1)",
    ),
    (
        "agent_queue",
        "agent_id IN (SELECT id FROM agent_session WHERE workspace_id = ?1) AND NOT EXISTS (SELECT 1 FROM agent_queue_admission d WHERE d.id=agent_queue.id AND d.phase='completed') AND NOT EXISTS (SELECT 1 FROM json_tree(payload) ref WHERE ref.key='discussionMessageId')",
    ),
    ("interrupted_agent", "workspace_id = ?1"),
    ("agent_flipped_completion", "workspace_id = ?1"),
    ("delegation_group", "workspace_id = ?1"),
    (
        "completion_watch",
        "parent_workspace_id = ?1 OR child_workspace_id = ?1",
    ),
    ("event_subscription", "workspace_id = ?1"),
    ("hook", "workspace_id = ?1"),
    ("pr_monitor", "workspace_id = ?1"),
    ("script", "workspace_id = ?1"),
    ("task_agent_link", "workspace_id = ?1"),
    ("tracked_changes", "workspace_id = ?1"),
    ("diffs", "workspace_id = ?1"),
    ("workspace_metrics", "workspace_id = ?1"),
    ("agent_metrics", "workspace_id = ?1"),
    ("workspace_context_item", "workspace_id = ?1"),
    ("workspace_ui_context", "workspace_id = ?1"),
    // Registry rows transfer; the files under `.intent/attachments/` are
    // git-ignored so they do NOT ride the git bundle — the archive carries
    // them explicitly as `attachments/<attachmentId>` entries (export skips
    // rows whose stored file is already deleted; import materializes files
    // before this row insert). `stored_path` is workspace-relative, so no
    // import rewriting is needed.
    ("attachments", "workspace_id = ?1"),
    // PR <-> workspace links (0161). Shipped because the import-time insert
    // triggers only see the current PR snapshot: links for PRs that left the
    // pool, or that came from git roots (not transferred), would be lost and
    // every `linked_at` reset. Imported with INSERT OR REPLACE so the
    // archive's rows win over the ones the workspace insert trigger just made.
    ("pull_request_workspace", "workspace_id = ?1"),
];

/// `agent_session_prompt` (0205) columns that ride the archive inside each
/// `agent_session` row, under their pre-0205 names: export joins them in,
/// import splits them back out, so archives keep one format across the move
/// and old archives import unchanged.
pub const AGENT_SESSION_PROMPT_COLUMNS: [&str; 2] = ["system_prompt", "prompt_breakdown"];

/// The export `SELECT` for one [`TRANSFER_TABLES`] entry.
fn export_select(table: &str, predicate: &str) -> String {
    if table == "agent_session" {
        let prompt = AGENT_SESSION_PROMPT_COLUMNS
            .map(|c| format!(", agent_session_prompt.{c}"))
            .concat();
        format!(
            "SELECT agent_session.*{prompt} FROM {} WHERE {predicate}",
            crate::agent_repo::SESSION_FROM
        )
    } else {
        format!("SELECT * FROM \"{table}\" WHERE {predicate}")
    }
}

/// Tables deliberately **excluded** from a transfer, each with the rationale.
/// Together with [`TRANSFER_TABLES`] this must cover the entire live schema
/// (enforced by `every_live_table_has_an_explicit_transfer_decision`), so a
/// new table cannot silently skip the transfer decision.
#[cfg(test)]
pub(crate) const TRANSFER_EXCLUDED_TABLES: &[(&str, &str)] = &[
    ("agent_session_prompt", "rides inside the agent_session rows (AGENT_SESSION_PROMPT_COLUMNS): export joins it in, import splits it out"),
    ("agent_context_usage", "live provider context occupancy of the source daemon; the imported session starts a fresh provider context"),
    ("agent_dismissal_notice", "notice dedupe receipts of the source daemon; an imported agent's persisted dismissal marker still guards its latest id"),
    ("agent_browser_sender", "connection-bound device receipts belong to the source daemon; imported agents must not inherit its client identities"),
    ("invite_nonce", "short-lived invite.challenge nonces bound to this daemon's invites; never transferred"),
    ("discussion_agent_grant", "local explicit addressing authority is never restored on import"),
    ("discussion_agent_activity", "local invocation receipts are not restored on import"),
    ("discussion_agent_delivery", "pending addressed messages must not replay on a destination"),
    ("pull_request_workspace_candidate", "write-only trigger funnel; its BEFORE INSERT trigger ignores every row, so it never holds data"),
    ("review_context_private_family", "installation-private denial history; never imported or transferred"),
    ("review_context_enrollment", "installation-private native family; never imported or transferred"),
    ("pr_monitor_message_provenance", "local original-message evidence; never transferable or imported authorization"),
    ("note_page_entry", "retired note paging index; removed in batches after startup (note_paging_cleanup)"),
    ("note_page_head", "retired note paging index; removed in batches after startup (note_paging_cleanup)"),
    ("note_search_ctx", "derived note search identities/context; note import triggers rebuild them"),
    ("note_fts", "derived note full-text index; note import triggers rebuild it"),
    ("note_fts_config", "FTS5 shadow table of the derived note index"),
    ("note_fts_data", "FTS5 shadow table of the derived note index"),
    ("note_fts_docsize", "FTS5 shadow table of the derived note index"),
    ("note_fts_idx", "FTS5 shadow table of the derived note index"),
    (
        "repository_selection_state",
        "daemon-local root/selection continuity and tombstones; imported intent is unverified",
    ),
    (
        "_sqlx_migrations",
        "sqlx's own migration bookkeeping; every database maintains its own",
    ),
    (
        "event",
        "event history stays on the source (spec 'Resolved Design Decisions' #3); \
         the target starts a fresh event log",
    ),
    (
        "settings",
        "daemon-global key/value settings, not workspace-scoped",
    ),
    (
        "job",
        "the source daemon's background job schedule (due times, attempts, lease tokens); \
         the target seeds its own jobs",
    ),
    (
        "forge_budget",
        "the source daemon's forge-call budget, rate-limit pause and quota probe; \
         the target keeps its own",
    ),
    (
        "mcp_oauth_tokens",
        "per-daemon OAuth secrets; credentials never leave the source machine",
    ),
    (
        "mcp_event_subscriptions",
        "rows bind agents to daemon-local MCP server configs and live cursors; \
         the mcp.servers setting never transfers, so subscriptions cannot transfer",
    ),
    (
        "mcp_event_seen_ids",
        "deduplication receipts for daemon-local MCP event subscriptions",
    ),
    (
        "intent_app",
        "daemon-global app library (PROTOCOL §5.60), not workspace-scoped",
    ),
    (
        "intent_app_storage",
        "daemon-global per-app storage (PROTOCOL §5.60), not workspace-scoped",
    ),
    (
        "intent_app_audit",
        "daemon-global app audit log (PROTOCOL §5.60), not workspace-scoped",
    ),
    (
        "intent_app_secret_index",
        "daemon-global app secret name index (PROTOCOL §5.60); values stay in the source host's credential store",
    ),
    (
        "known_repo",
        "daemon-global repository registry; the target daemon discovers repos itself",
    ),
    (
        "execution_node",
        "node registrations and pinned identities belong to the source head installation; \
         workspace transfer cannot enroll hosts or claim their ownership on the target",
    ),
    (
        "node_lease",
        "source-head lease/incarnation bindings, link generations, acknowledgement watermarks \
         and release fences are not portable execution authority; the target needs its own enrollment",
    ),
    (
        "node_assignment",
        "run ownership, capture counters, opaque node paths, merge targets and tombstones bind \
         agents to source-head leases; imported agent sessions do not inherit those assignments",
    ),
    (
        "node_checkpoint",
        "checkpoint metadata and replay receipts bind source-head assignments to immutable \
         hub refs, manifests and blobs not carried by the workspace archive; importing these \
         rows alone would create dangling recovery pointers and cannot transfer ownership",
    ),
    (
        "remote_agent",
        "binds agents to a source-head node lease; the target head has its own node and lease, \
         and an imported agent does not run on the source head's node",
    ),
    (
        "workspace_home",
        "the machine (exposed machine or cloud entry of this daemon) holding the workspace's \
         home checkout on an orchestrator; the target daemon has neither, so the workspace \
         gets a home of its own there",
    ),
    (
        "home_move",
        "a move in progress of the workspace's home between this daemon's own machines; the \
         target head has neither the machines nor the home",
    ),
    (
        "home_stop",
        "pending home stops this head owes one of its own machines (stop ids, orphan ref \
         names); the target head has neither the machine nor the home, so it could neither \
         send nor receive them",
    ),
    (
        "home_rebuild",
        "a rebuild pending for a cloud home this daemon deleted (its own home ids); the \
         target head has neither the cloud entry's sandbox nor the home",
    ),
    (
        "remote_final_stop",
        "pending final stops this head owes a machine under its own lease (stop ids, a local \
         repository path); the target head has no such lease, so it could neither send nor \
         receive them",
    ),
    (
        "executor_credential",
        "credentials this machine minted for backends are daemon-wide execution authority \
         bound to this installation's owner, not workspace state; a target must mint its own",
    ),
    (
        "node_invite",
        "node invites this machine minted are its owner's consent to lend it to a backend; \
         they follow the executor credentials they mint, which never transfer",
    ),
    (
        "executor_binding",
        "per-credential link bindings and generations of this machine's executor credentials; \
         they follow the credentials, which never transfer",
    ),
    (
        "cloud_machine_provider",
        "this backend's cloud machine provider settings; its API key is in this backend's \
         secret store, and its sandboxes are this backend's machines",
    ),
    (
        "exposed_machine",
        "machines exposed to this backend: routes, pins and credentials minted for this \
         backend's head id; the target is a different backend and holds no such credential",
    ),
    (
        "client",
        "connected FE clients are per-daemon; imported draft rows referencing them \
         are dropped by the import transform layer",
    ),
    (
        "idempotency_key",
        "per-daemon RPC replay-protection bookkeeping, not workspace state",
    ),
    (
        "attachment_idempotency_keys",
        "7-day lost-reply recovery bookkeeping for keyed attachment placements against \
         THIS daemon (intent-hq/intent#4691); a client retrying against the target is \
         talking to a different daemon, and the bound `attachments` rows transfer on \
         their own",
    ),
    (
        "deleted_workspace_id",
        "source-local tombstones guarding workspace-id reuse, not live workspace state",
    ),
    (
        "workspace_mcp_disabled_server",
        "rows reference daemon-local MCP server config ids; the `mcp.servers` \
         setting itself never transfers (settings/mcp_oauth_tokens are excluded), \
         so the markers would dangle on the target daemon",
    ),
    (
        "usage_stats_hourly",
        "daemon-global usage accounting, not workspace-scoped",
    ),
    (
        "usage_rate_minutely",
        "daemon-global usage-rate accounting, not workspace-scoped",
    ),
    (
        "disk_space_sample",
        "daemon-global host disk-space telemetry, not workspace-scoped",
    ),
    (
        "storage_cleanup_log",
        "daemon-global host cleanup audit log, not workspace-scoped",
    ),
    (
        "agent_stop_redelivery",
        "write-through mirror of transient in-memory stop-redelivery runtime state; \
         an armed payload is deliberately dropped on transfer (it is derivable from \
         the transferred `agent_message` rows), while the agents themselves are \
         captured in `interrupted_agent`",
    ),
    (
        "completion_wake_delivery",
        "per-daemon delivered-completion dedup bookkeeping (monorepo#2842); its \
         (parent, child) rows can span workspaces (chief parents) so a \
         workspace-scoped export could violate the agent_session FKs on import, \
         and losing a marker fails open — at worst one already-delivered \
         completion wake repeats once on the target",
    ),
    (
        "advisory_wake_delivery",
        "per-daemon once-per-episode advisory-wake dedup bookkeeping; its \
         (parent, child) rows can span workspaces (chief parents) so a \
         workspace-scoped export could violate the agent_session FKs on import, \
         and losing a marker fails open — at worst one already-delivered \
         advisory wake repeats once on the target",
    ),
    (
        "principal",
        "daemon-global people registry (the primary principal is minted per daemon \
         by migration 0125); principal ids are daemon-local, so the import \
         transform nulls the workspace's `owner_principal_id` / \
         `legacy_author_principal_id` and the workspace insert trigger re-derives \
         the owner from the target's primary principal",
    ),
    (
        "workspace_sharing_summary",
        "derived sharing counters; the target's grant/invitation triggers rebuild them",
    ),
    (
        "workspace_invite_seat",
        "derived daemon-local invitation reservations; no invitations transfer",
    ),
    (
        "workspace_member",
        "rows FK onto daemon-local `principal` ids; the target's workspace insert \
         trigger recreates the owner membership for its own primary principal",
    ),
    (
        "principal_credential",
        "per-daemon bearer credentials; credentials never leave the source machine",
    ),
    (
        "workspace_invite",
        "invite links FK onto daemon-local `principal` ids and hash secrets minted \
         against THIS daemon; an open invite is meaningless on the target",
    ),
    (
        "host_member",
        "host authority never transfers with a workspace",
    ),
    (
        "host_membership_state",
        "host-local authority counters and revocation clock",
    ),
    (
        "principal_revocation",
        "host-local principal revocation generations",
    ),
    (
        "repository_authority_revision",
        "daemon-local authority continuity and tombstones; target mutations retain \
         their own revisions, and source counters cannot authorize target operations",
    ),
    (
        "host_invite",
        "host-local invitations and secrets, unrelated to workspace transfer",
    ),
    (
        "agent_message_fts",
        "derived FTS5 index over `agent_message`; the target's insert triggers \
         rebuild it from the imported rows",
    ),
    (
        "agent_message_fts_config",
        "FTS5 shadow table of `agent_message_fts` (derived, rebuilt on the target)",
    ),
    (
        "agent_message_fts_data",
        "FTS5 shadow table of `agent_message_fts` (derived, rebuilt on the target)",
    ),
    (
        "agent_message_fts_docsize",
        "FTS5 shadow table of `agent_message_fts` (derived, rebuilt on the target)",
    ),
    (
        "agent_message_fts_idx",
        "FTS5 shadow table of `agent_message_fts` (derived, rebuilt on the target)",
    ),
    (
        "agent_message_search_ctx",
        "derived ranking-context side table over `agent_message` (0112); the \
         target's insert triggers rebuild it from the imported rows, same as \
         the FTS index",
    ),
    (
        "agent_message_timeline_meta",
        "derived condensed-timeline classification index over `agent_message` (0223); \
         rebuilt lazily per agent on first condensed read on the target",
    ),
    (
        "workspace_git_root",
        "registered git roots point at machine-local canonical paths (often outside \
         the workspace checkout) that do not exist on the target host; the sweep \
         would immediately auto-prune them, and submodule roots are re-detected \
         (agents re-register explicit roots) on the target",
    ),
    (
        "browser_tab",
        "rows mirror live Chrome DevTools tabs on a specific host client \
         (`host_client_id` is a per-daemon client id); the tabs do not exist on \
         the target host and are re-reported by `browser.syncTabs` on reconnect",
    ),
];

impl Store {
    /// Per-table row count + approximate serialized byte size for one
    /// workspace, over [`TRANSFER_TABLES`]. `approx_bytes` sums
    /// `OCTET_LENGTH(col)` across every column of every scoped row —
    /// an estimate of the payload carried by an export, not on-disk size.
    /// `OCTET_LENGTH` on a bare column reads the length from the record
    /// header, so values spilled to overflow pages are never loaded; the
    /// former `LENGTH(CAST(col AS BLOB))` loaded every value and made a plan
    /// read roughly the whole export (intent-hq/intent#9144).
    /// Read-only. Tables with zero rows are still listed (count 0), so the
    /// manifest shape is stable across workspaces.
    ///
    /// Batched to exactly two statements — one `pragma_table_info` join for
    /// every table's columns, one `UNION ALL` aggregate over all tables — so
    /// the `workspace.transfer.plan` dispatch stays within the `rpc_profile`
    /// statement budget instead of issuing 2 statements per table
    /// (intent-hq/monorepo#2994).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if either aggregate query fails.
    pub async fn transfer_table_stats(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<TransferTableStat>> {
        dispatch!(self, backend => backend.transfer_table_stats(workspace_id).await)
    }

    /// Export every [`TRANSFER_TABLES`] row for one workspace as JSON objects
    /// (`column name → value`), in table order. Values map `SQLite` storage
    /// classes to JSON: NULL → `null`, INTEGER → number, REAL → number,
    /// TEXT → string, BLOB → `{ "$base64": "<bytes>" }`. This is the row
    /// payload the export archive writes to `rows/<table>.jsonl` and
    /// [`Store::transfer_import_rows`] round-trips on the target.
    ///
    /// Every table is read inside ONE deferred read transaction on a single
    /// read-pool connection, so the whole export observes a single WAL
    /// snapshot: a write committing mid-export can no longer land a `note`
    /// row and a `note_version` snapshot from different revisions in the
    /// same archive (intent-hq/intent#4876). Readers never block the writer
    /// in WAL mode, so concurrent writes still proceed; the cost is that a
    /// checkpoint cannot advance past this snapshot while it is held, so the
    /// WAL can grow for the duration of a large export under sustained
    /// writes (one-shot RPC, reclaimed at the next checkpoint after commit).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn transfer_export_rows(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<(String, Vec<serde_json::Value>)>> {
        dispatch!(self, backend => backend.transfer_export_rows(workspace_id).await)
    }

    /// Read retained monitor envelopes for transfer preflight, without changing
    /// agents or creating an export. This is not the authoritative archive
    /// snapshot; the caller must also check its final `transfer_export_rows`.
    ///
    /// # Errors
    /// Returns an error if the read snapshot or row decoding fails.
    pub async fn transfer_monitor_rows(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<(String, Vec<serde_json::Value>)>> {
        dispatch!(self, backend => backend.transfer_monitor_rows(workspace_id).await)
    }

    /// Insert transformed transfer rows into their tables inside ONE
    /// transaction — the atomic heart of `workspace.import.commit`. `rows`
    /// entries must name [`TRANSFER_TABLES`] members (anything else —
    /// including `event` — is rejected before any write) and are inserted in
    /// canonical [`TRANSFER_TABLES`] order regardless of input order, so FK
    /// parents (`workspace`, `agent_session`, `note`) always land before
    /// their children. Every row's keys are validated against the live
    /// schema. Nothing is visible unless the whole batch commits. Returns
    /// the number of rows inserted.
    ///
    /// Invariant the caller owns: `agent_session` rows must arrive with the
    /// 0103 stats counter columns (`message_count`,
    /// `assistant_message_count`, `conversation_bytes`) zeroed — the
    /// `agent_message` inserts in the same batch rebuild them through the
    /// 0103 triggers, so importing exported values double-counts. The
    /// production transform (`transfer_import.rs::transform_rows`) does
    /// this; any new direct caller must too.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidParams` when a row names a table outside the transfer set, is not a JSON object, or carries a key with no matching column; `Error::Internal` if the transaction fails.
    pub async fn transfer_import_rows(
        &self,
        rows: &[(String, Vec<serde_json::Value>)],
    ) -> Result<usize> {
        dispatch!(self, backend => backend.transfer_import_rows(rows).await)
    }
}

impl crate::SqliteStore {
    pub async fn transfer_table_stats(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<TransferTableStat>> {
        // Statement 1: column names of every transfer table, in declaration
        // order (same source of truth as `table_columns`, one round-trip).
        // The names are interpolated as single-quoted literals, which relies
        // on TRANSFER_TABLES entries never containing a quote — a name with
        // one would silently drop out of the column map and report size 0.
        debug_assert!(
            TRANSFER_TABLES.iter().all(|(t, _)| !t.contains('\'')),
            "TRANSFER_TABLES names must not contain quotes"
        );
        let names = TRANSFER_TABLES
            .iter()
            .map(|(t, _)| format!("'{t}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let col_rows = sqlx::query_as::<_, (String, String)>(sqlx::AssertSqlSafe(format!(
            "SELECT m.name, p.name FROM sqlite_master m \
             JOIN pragma_table_info(m.name) p \
             WHERE m.type = 'table' AND m.name IN ({names}) \
             ORDER BY m.name, p.cid"
        )))
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("transfer stats table_info failed: {e}")))?;
        let mut columns: std::collections::HashMap<String, Vec<String>> =
            std::collections::HashMap::new();
        for (table, col) in col_rows {
            columns.entry(table).or_default().push(col);
        }

        // Statement 2: one aggregate arm per table, UNION ALL'd; `?1` is the
        // workspace id in every arm's predicate. The literal arm index keys
        // the merge back into TRANSFER_TABLES order.
        let sql = TRANSFER_TABLES
            .iter()
            .enumerate()
            .map(|(i, (table, predicate))| {
                let mut size_expr = match columns.get(*table) {
                    Some(cols) if !cols.is_empty() => cols
                        .iter()
                        // The argument must stay a bare column: any wrapper
                        // (CAST, COLLATE, an expression) loads the value again.
                        .map(|c| format!("COALESCE(OCTET_LENGTH(\"{c}\"), 0)"))
                        .collect::<Vec<_>>()
                        .join(" + "),
                    _ => "0".to_string(),
                };
                if *table == "agent_session" {
                    // The stored prompt rides each exported session row.
                    let prompt = AGENT_SESSION_PROMPT_COLUMNS
                        .map(|c| format!("COALESCE(OCTET_LENGTH(p.\"{c}\"), 0)"))
                        .join(" + ");
                    size_expr = format!(
                        "{size_expr} + COALESCE((SELECT {prompt} FROM agent_session_prompt p \
                         WHERE p.agent_id = agent_session.id), 0)"
                    );
                }
                format!(
                    "SELECT {i} AS i, COUNT(*) AS n, COALESCE(SUM({size_expr}), 0) AS b \
                     FROM \"{table}\" WHERE {predicate}"
                )
            })
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        let rows = sqlx::query_as::<_, (i64, i64, i64)>(sqlx::AssertSqlSafe(sql.as_str()))
            .persistent(false)
            .bind(&workspace_id.0)
            .fetch_all(self.read_pool())
            .await
            .map_err(|e| Error::Internal(format!("transfer stats aggregate failed: {e}")))?;

        let mut stats: Vec<TransferTableStat> = TRANSFER_TABLES
            .iter()
            .map(|(table, _)| TransferTableStat {
                name: (*table).to_string(),
                row_count: 0,
                approx_bytes: 0,
            })
            .collect();
        for (i, n, b) in rows {
            let Some(stat) = usize::try_from(i).ok().and_then(|i| stats.get_mut(i)) else {
                return Err(Error::Internal(format!(
                    "transfer stats aggregate returned unknown arm index {i}"
                )));
            };
            stat.row_count = n;
            stat.approx_bytes = b;
        }
        Ok(stats)
    }

    /// Column names of `table` in declaration order (via `PRAGMA table_info`).
    async fn table_columns(&self, table: &str) -> Result<Vec<String>> {
        let rows = sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
            "SELECT cid, name FROM pragma_table_info('{table}') ORDER BY cid"
        )))
        .persistent(false)
        .fetch_all(self.read_pool())
        .await
        .map_err(|e| Error::Internal(format!("table_info for {table} failed: {e}")))?;
        Ok(rows.into_iter().map(|(_, name)| name).collect())
    }

    pub async fn transfer_export_rows(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<(String, Vec<serde_json::Value>)>> {
        let mut tx = self
            .read_pool()
            .begin()
            .await
            .map_err(|e| Error::Internal(format!("transfer export begin failed: {e}")))?;
        let mut out = Vec::with_capacity(TRANSFER_TABLES.len());
        for (table, predicate) in TRANSFER_TABLES {
            let sql = export_select(table, predicate);
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .persistent(false)
                .bind(&workspace_id.0)
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("transfer export {table} failed: {e}")))?;
            let mut objects = Vec::with_capacity(rows.len());
            for row in rows {
                objects.push(row_to_json(table, &row)?);
            }
            out.push(((*table).to_string(), objects));
        }
        #[cfg(test)]
        {
            let barrier = self
                .export_author_barrier
                .lock()
                .map_err(|_| Error::Internal("export test barrier poisoned".into()))?
                .take();
            if let Some(barrier) = barrier {
                barrier.pause().await;
            }
        }
        crate::transfer_authorship::capture(&mut tx, &mut out).await?;
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("transfer export commit failed: {e}")))?;
        Ok(out)
    }

    pub async fn transfer_monitor_rows(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<(String, Vec<serde_json::Value>)>> {
        let mut tx = self
            .read_pool()
            .begin()
            .await
            .map_err(|e| Error::Internal(format!("transfer preflight failed: {e}")))?;
        let mut out = Vec::new();
        for (table, predicate) in TRANSFER_TABLES
            .iter()
            .filter(|(table, _)| matches!(*table, "pr_monitor" | "agent_message"))
        {
            let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT * FROM \"{table}\" WHERE {predicate}"
            )))
            .persistent(false)
            .bind(&workspace_id.0)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("transfer preflight failed: {e}")))?;
            let objects = rows
                .iter()
                .map(|row| row_to_json(table, row))
                .collect::<Result<Vec<_>>>()?;
            out.push(((*table).to_string(), objects));
        }
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("transfer preflight failed: {e}")))?;
        Ok(out)
    }

    pub async fn transfer_import_rows(
        &self,
        rows: &[(String, Vec<serde_json::Value>)],
    ) -> Result<usize> {
        let mut lifecycle = self.repository_lifecycle_write().await?;
        for (table, _) in rows {
            if !TRANSFER_TABLES.iter().any(|(t, _)| t == table) {
                return Err(Error::InvalidParams(format!(
                    "transfer import: table {table} is not part of the transfer set"
                )));
            }
        }
        // Pre-fetch schemas outside the transaction (read-only pragma).
        let mut schemas = std::collections::HashMap::new();
        for (table, _) in TRANSFER_TABLES {
            schemas.insert(*table, self.table_columns(table).await?);
        }
        let imported_agent_ids: Vec<&str> = rows
            .iter()
            .find(|(table, _)| table == "agent_session")
            .into_iter()
            .flat_map(|(_, objects)| objects)
            .filter_map(|object| object.get("id").and_then(serde_json::Value::as_str))
            .collect();
        let imported_agent_ids_json = serde_json::to_string(&imported_agent_ids)
            .map_err(|e| Error::Internal(format!("transfer import agent ids: {e}")))?;

        let mut tx = self
            .write_pool()
            .begin()
            .await
            .map_err(|e| Error::Internal(format!("transfer import begin failed: {e}")))?;
        let existing_workspaces: Vec<String> = sqlx::query_scalar(
            "SELECT id FROM workspace UNION SELECT id FROM deleted_workspace_id",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| Error::Internal(format!("read delivery import fence: {e}")))?;
        reclaim_imported_metadata(&mut tx, rows).await?;
        let mut inserted = 0usize;
        for (table, _) in TRANSFER_TABLES {
            let Some((_, objects)) = rows.iter().find(|(t, _)| t == table) else {
                continue;
            };
            let schema = &schemas[table];
            for object in objects {
                // A repeated import may restore history, never superseded live delivery.
                // Workspace lifecycle identity supplies this fence without monitor tombstones.
                if matches!(
                    *table,
                    "script_monitor" | "script_notification_job" | "agent_queue_admission"
                ) && object["workspace_id"]
                    .as_str()
                    .is_some_and(|ws| existing_workspaces.iter().any(|id| id == ws))
                {
                    continue;
                }
                // Imported conversation rows are history, not fresh wakes.
                // Stage their metadata as NULL inside this transaction, then
                // restore it by UPDATE; keep normal INSERT delivery fences on.
                let history_metadata = (*table == "agent_message")
                    .then(|| object.get("metadata").and_then(serde_json::Value::as_str))
                    .flatten()
                    .filter(|raw| {
                        serde_json::from_str::<serde_json::Value>(raw)
                            .is_ok_and(|md| md["type"] == "script_monitor_wake")
                    });
                let map = object.as_object().ok_or_else(|| {
                    Error::InvalidParams(format!(
                        "transfer import: {table} row is not a JSON object"
                    ))
                })?;
                // An archive's target/provenance labels are claims, not proof.
                // Keep the captured target fields and every old monitor field
                // for inspection, but require explicit destination validation
                // through qualify_legacy_pr_monitor_target before using them.
                // No current remote, authority counter or default forge is used.
                let monitor_map = if *table == "pr_monitor" {
                    let mut claim = map.clone();
                    // The generic importer also supports REAL values. Monitor
                    // numbers do not: never round a u64 through f64/SQLite or
                    // coerce text/bools. Signed old values stay inspectable but
                    // cannot become a resolved target until positive/checked.
                    if claim
                        .get("pr_number")
                        .and_then(serde_json::Value::as_i64)
                        .is_none()
                    {
                        return Err(Error::InvalidParams(
                            "transfer import: pr_monitor.pr_number must be an exact signed integer"
                                .into(),
                        ));
                    }
                    let has_target = [
                        "target_provider",
                        "target_instance_base_url",
                        "target_project_path",
                        "target_kind",
                    ]
                    .iter()
                    .any(|key| claim.get(*key).is_some_and(|v| !v.is_null()));
                    claim.insert("target_provenance".into(), "unresolved".into());
                    let reason = if has_target {
                        "unverified-import"
                    } else {
                        "missing-provenance"
                    };
                    claim.insert("target_unresolved_reason".into(), reason.into());
                    claim.insert("queued_wake_message_id".into(), serde_json::Value::Null);
                    claim.insert("queued_wake_baseline".into(), serde_json::Value::Null);
                    Some(claim)
                } else {
                    None
                };
                let map = monitor_map.as_ref().unwrap_or(map);
                // `agent_session` rows carry the 0205 side-table columns;
                // they are inserted into `agent_session_prompt` below.
                let session_prompt_key = |key: &str| {
                    *table == "agent_session" && AGENT_SESSION_PROMPT_COLUMNS.contains(&key)
                };
                let mut columns = Vec::with_capacity(map.len());
                for key in map.keys().filter(|key| !session_prompt_key(key.as_str())) {
                    if !schema.contains(key) {
                        return Err(Error::InvalidParams(format!(
                            "transfer import: {table} has no column {key}"
                        )));
                    }
                    columns.push(format!("\"{key}\""));
                }
                if columns.is_empty() {
                    continue;
                }
                let placeholders = vec!["?"; columns.len()].join(",");
                let verb = if *table == "pull_request_workspace" {
                    "INSERT OR REPLACE"
                } else {
                    "INSERT"
                };
                let sql = format!(
                    "{verb} INTO \"{table}\" ({}) VALUES ({placeholders})",
                    columns.join(",")
                );
                let empty_activity = serde_json::json!("[]");
                let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).persistent(false);
                for (key, value) in map
                    .iter()
                    .filter(|(key, _)| !session_prompt_key(key.as_str()))
                {
                    query = bind_json_value(
                        query,
                        table,
                        key,
                        if *table == "workspace_discussion_message"
                            && matches!(
                                key.as_str(),
                                "agent_activity_json" | "principal_mentions_json"
                            )
                        {
                            &empty_activity
                        } else if history_metadata.is_some() && key == "metadata" {
                            &serde_json::Value::Null
                        } else {
                            value
                        },
                    )?;
                }
                if inserted == 0 {
                    // The one original batch may create grants through workspace
                    // triggers. Do not nest per-row or membership tickets here.
                    lifecycle.begin(&[crate::RepositoryLifecycleKey::Database])?;
                }
                // Observe the destination before the original INSERT. A source
                // archive cannot replace its local choice or import continuity.
                let selection_before = if *table == "workspace" {
                    let id = map
                        .get("id")
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| {
                            Error::InvalidParams("transfer workspace id must be text".into())
                        })?;
                    let id = WorkspaceId::from(id);
                    let before =
                        crate::repository_selection_repo::imported_primary_before(&mut tx, &id)
                            .await?;
                    Some((id, before))
                } else {
                    None
                };
                if *table == "agent_session" {
                    // Imported identical public bytes still replace local lineage.
                    // Failed imports roll this back with their original batch.
                    sqlx::query("DELETE FROM review_context_enrollment WHERE agent_id=?")
                        .bind(object["id"].as_str())
                        .execute(&mut *tx)
                        .await
                        .map_err(|_| {
                            Error::Internal("import native enrollment invalidation failed".into())
                        })?;
                }
                if *table == "agent_message" {
                    // An imported ID never carries local original evidence.
                    // Stay inside the original lifecycle mutation and SQL
                    // transaction: a rejected import rolls this back too.
                    sqlx::query("DELETE FROM pr_monitor_message_provenance WHERE message_id=?")
                        .bind(object["id"].as_str())
                        .execute(&mut *tx)
                        .await
                        .map_err(|_| {
                            Error::Internal("import monitor provenance invalidation failed".into())
                        })?;
                }
                query.execute(&mut *tx).await.map_err(|e| {
                    Error::Internal(format!("transfer import insert into {table} failed: {e}"))
                })?;
                if *table == "agent_session" {
                    import_session_prompt(&mut tx, map).await?;
                }
                if let Some(metadata) = history_metadata {
                    sqlx::query("UPDATE agent_message SET metadata=? WHERE id=? AND agent_id=?")
                        .bind(metadata)
                        .bind(object["id"].as_str())
                        .bind(object["agent_id"].as_str())
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| {
                            Error::Internal(format!("restore imported monitor history: {e}"))
                        })?;
                }
                if let Some((id, before)) = selection_before {
                    crate::repository_selection_repo::classify_imported_primary(
                        &mut tx, &id, before,
                    )
                    .await?;
                }
                inserted += 1;
            }
        }
        if !imported_agent_ids.is_empty() {
            sqlx::query(
                "UPDATE agent_message SET \
                 usage_model=COALESCE(NULLIF(usage_model,''), \
                   COALESCE(NULLIF((SELECT resolved_model FROM agent_session \
                                    WHERE id=agent_message.agent_id),''), \
                            NULLIF((SELECT model FROM agent_session \
                                    WHERE id=agent_message.agent_id),''), 'unknown')), \
                 usage_origin=COALESCE(usage_origin, CASE \
                   WHEN role='assistant' THEN 'agent' \
                   WHEN role='user' AND CASE WHEN json_valid(metadata) \
                     THEN COALESCE(NULLIF(json_extract(metadata,'$.fromAgentId'),''),'') \
                     ELSE '' END <> '' THEN 'agent' \
                   WHEN role='user' THEN 'human' ELSE 'excluded' END) \
                 WHERE agent_id IN (SELECT value FROM json_each(?)) \
                 AND (NULLIF(usage_model,'') IS NULL OR usage_origin IS NULL)",
            )
            .bind(&imported_agent_ids_json)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("materialize imported provenance failed: {e}")))?;

            // An archive cannot vouch that this daemon composed a message
            // (PROTOCOL §5.17 "Lineage sender capability"), so imported
            // messages and queued sends lose the composed provenance.
            for key in daemon_only_metadata::dropped_keys(MetadataSource::History) {
                let message_path = format!("$.{key}");
                let queued_path = format!("$.messageMetadata.{key}");
                for (sql, path) in [
                    (
                        "UPDATE agent_message SET metadata = json_remove(metadata, ?) \
                         WHERE agent_id IN (SELECT value FROM json_each(?)) \
                         AND CASE WHEN json_valid(metadata) \
                           THEN json_type(metadata, ?) IS NOT NULL ELSE 0 END",
                        &message_path,
                    ),
                    (
                        "UPDATE agent_queue SET payload = json_remove(payload, ?) \
                         WHERE agent_id IN (SELECT value FROM json_each(?)) \
                         AND CASE WHEN json_valid(payload) \
                           THEN json_type(payload, ?) IS NOT NULL ELSE 0 END",
                        &queued_path,
                    ),
                ] {
                    sqlx::query(sql)
                        .bind(path)
                        .bind(&imported_agent_ids_json)
                        .bind(path)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| {
                            Error::Internal(format!("drop imported sender markers failed: {e}"))
                        })?;
                }
            }

            let session_rows = sqlx::query(
                "SELECT s.id, COALESCE(NULLIF(s.resolved_model,''), NULLIF(s.model,''), 'unknown') AS model, \
                 s.token_usage, s.token_usage_baseline FROM agent_session s \
                 WHERE s.id IN (SELECT value FROM json_each(?)) \
                 AND NOT EXISTS (SELECT 1 FROM agent_usage_cell c WHERE c.agent_id=s.id)",
            )
            .bind(&imported_agent_ids_json)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("read imported usage snapshots failed: {e}")))?;
            for row in session_rows {
                let snapshot = row
                    .get::<Option<String>, _>("token_usage")
                    .and_then(|raw| serde_json::from_str::<TokenUsageTotals>(&raw).ok());
                let baseline = row
                    .get::<Option<String>, _>("token_usage_baseline")
                    .and_then(|raw| serde_json::from_str::<TokenUsageTotals>(&raw).ok());
                if snapshot.is_none() && baseline.is_none() {
                    continue;
                }
                let snapshot = snapshot.unwrap_or_default();
                let baseline = baseline.unwrap_or_default();
                let mut costs = std::collections::BTreeMap::<String, f64>::new();
                for cost in [baseline.cost.as_ref(), snapshot.cost.as_ref()]
                    .into_iter()
                    .flatten()
                {
                    *costs.entry(cost.currency.clone()).or_default() += cost.amount;
                }
                let costs_json = serde_json::to_string(&costs).map_err(|e| {
                    Error::Internal(format!("encode imported usage costs failed: {e}"))
                })?;
                let to_i64 = |value: u64| i64::try_from(value).unwrap_or(i64::MAX);
                sqlx::query(
                    "INSERT INTO agent_usage_cell (agent_id, model, input_tokens, output_tokens, \
                     cache_read_tokens, cache_creation_tokens, thought_tokens, costs_json) \
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(agent_id, model) DO NOTHING",
                )
                .bind(row.get::<String, _>("id"))
                .bind(row.get::<String, _>("model"))
                .bind(to_i64(
                    baseline.input_tokens.saturating_add(snapshot.input_tokens),
                ))
                .bind(to_i64(
                    baseline
                        .output_tokens
                        .saturating_add(snapshot.output_tokens),
                ))
                .bind(to_i64(
                    baseline
                        .cache_read_tokens
                        .saturating_add(snapshot.cache_read_tokens),
                ))
                .bind(to_i64(
                    baseline
                        .cache_creation_tokens
                        .saturating_add(snapshot.cache_creation_tokens),
                ))
                .bind(to_i64(
                    baseline
                        .thought_tokens
                        .saturating_add(snapshot.thought_tokens),
                ))
                .bind(costs_json)
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Internal(format!("materialize imported usage failed: {e}")))?;
            }
            sqlx::query(
                "INSERT INTO agent_usage_cell \
                 (agent_id, model, human_messages, agent_messages) \
                 SELECT agent_id, COALESCE(NULLIF(usage_model,''),'unknown'), \
                   SUM(CASE WHEN usage_origin='human' THEN 1 ELSE 0 END), \
                   SUM(CASE WHEN role='assistant' OR usage_origin='agent' THEN 1 ELSE 0 END) \
                 FROM agent_message WHERE agent_id IN (SELECT value FROM json_each(?)) \
                 AND role IN ('user','assistant') \
                 GROUP BY agent_id, COALESCE(NULLIF(usage_model,''),'unknown') \
                 ON CONFLICT(agent_id, model) DO UPDATE SET \
                   human_messages=excluded.human_messages, \
                   agent_messages=excluded.agent_messages",
            )
            .bind(&imported_agent_ids_json)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("materialize imported counts failed: {e}")))?;
        }
        tx.commit()
            .await
            .map_err(|e| Error::Internal(format!("transfer import commit failed: {e}")))?;
        self.bump_auth_epoch();
        lifecycle.settle_after_retirement().await?;
        Ok(inserted)
    }
}

/// Older workspace deletes left these no-workspace-FK registries behind.
/// Reclaim only IDs present in this archive, owned by an absent workspace
/// that the same transaction is about to insert. No workspace-wide orphan
/// sweep, upsert, or provisioning-ownership change is implied by an import.
/// Cleanup rolls back with every later insert/validation failure.
async fn reclaim_imported_metadata(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    rows: &[(String, Vec<serde_json::Value>)],
) -> Result<()> {
    let workspaces: std::collections::HashSet<&str> = rows
        .iter()
        .find(|(table, _)| table == "workspace")
        .into_iter()
        .flat_map(|(_, objects)| objects)
        .filter_map(|row| row.get("id")?.as_str())
        .collect();
    for (table, key) in [
        ("interrupted_agent", "agent_id"),
        ("script", "id"),
        ("attachments", "id"),
    ] {
        let Some((_, objects)) = rows.iter().find(|(t, _)| t == table) else {
            continue;
        };
        for row in objects {
            let (Some(id), Some(workspace)) = (
                row.get(key).and_then(serde_json::Value::as_str),
                row.get("workspace_id").and_then(serde_json::Value::as_str),
            ) else {
                continue; // Ordinary insert validation still rejects bad rows.
            };
            if !workspaces.contains(workspace) {
                continue;
            }
            if table == "attachments" {
                // An attachment can have several retry keys. Bound each
                // statement while retaining the import's single transaction.
                loop {
                    let removed = sqlx::query(
                        "DELETE FROM attachment_idempotency_keys WHERE rowid IN \
                         (SELECT k.rowid FROM attachment_idempotency_keys k \
                          JOIN attachments a ON a.id = k.attachment_id \
                          WHERE a.id = ?1 AND a.workspace_id = ?2 AND k.workspace_id = ?2 \
                            AND NOT EXISTS (SELECT 1 FROM workspace WHERE id = ?2) LIMIT ?3)",
                    )
                    .bind(id)
                    .bind(workspace)
                    .bind(crate::agent_repo::DELETE_CASCADE_BATCH)
                    .execute(&mut **tx)
                    .await
                    .map_err(|e| {
                        Error::Internal(format!("reclaim attachment retry keys failed: {e}"))
                    })?
                    .rows_affected();
                    if removed < crate::agent_repo::DELETE_CASCADE_BATCH.unsigned_abs() {
                        break;
                    }
                }
            }
            let agent_guard = if table == "interrupted_agent" {
                " AND NOT EXISTS (SELECT 1 FROM agent_session WHERE id = ?1)"
            } else {
                ""
            };
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE {key} = ?1 AND workspace_id = ?2 \
                 AND NOT EXISTS (SELECT 1 FROM workspace WHERE id = ?2){agent_guard}"
            )))
            .persistent(false)
            .bind(id)
            .bind(workspace)
            .execute(&mut **tx)
            .await
            .map_err(|e| {
                Error::Internal(format!("reclaim imported {table} metadata failed: {e}"))
            })?;
        }
    }
    Ok(())
}

/// Insert an imported `agent_session` row's [`AGENT_SESSION_PROMPT_COLUMNS`]
/// into `agent_session_prompt`, after the session row. A row with neither
/// value stores nothing, as a fresh session does.
async fn import_session_prompt(
    tx: &mut sqlx::SqliteConnection,
    session: &serde_json::Map<String, serde_json::Value>,
) -> Result<()> {
    let values =
        AGENT_SESSION_PROMPT_COLUMNS.map(|c| session.get(c).unwrap_or(&serde_json::Value::Null));
    if values.iter().all(|v| v.is_null()) {
        return Ok(());
    }
    let Some(agent_id) = session.get("id").and_then(serde_json::Value::as_str) else {
        return Err(Error::InvalidParams(
            "transfer import: an agent_session row with a stored prompt needs a text id".into(),
        ));
    };
    let mut query = sqlx::query(
        "INSERT INTO agent_session_prompt (agent_id, system_prompt, prompt_breakdown) \
         VALUES (?, ?, ?)",
    )
    .bind(agent_id);
    for (column, value) in AGENT_SESSION_PROMPT_COLUMNS.iter().zip(values) {
        query = bind_json_value(query, "agent_session_prompt", column, value)?;
    }
    query.execute(tx).await.map_err(|e| {
        Error::Internal(format!(
            "transfer import insert into agent_session_prompt failed: {e}"
        ))
    })?;
    Ok(())
}

/// Serialize one `SQLite` row to a JSON object keyed by column name (see
/// [`Store::transfer_export_rows`] for the storage-class mapping).
fn row_to_json(table: &str, row: &sqlx::sqlite::SqliteRow) -> Result<serde_json::Value> {
    let mut object = serde_json::Map::with_capacity(row.columns().len());
    for (i, column) in row.columns().iter().enumerate() {
        let raw = row.try_get_raw(i).map_err(|e| {
            Error::Internal(format!("transfer export {table}.{}: {e}", column.name()))
        })?;
        let value = if raw.is_null() {
            serde_json::Value::Null
        } else {
            match raw.type_info().name() {
                "INTEGER" | "BOOLEAN" => serde_json::json!(row
                    .try_get::<i64, _>(i)
                    .map_err(|e| Error::Internal(format!("transfer export {table}: {e}")))?),
                "REAL" => serde_json::json!(row
                    .try_get::<f64, _>(i)
                    .map_err(|e| Error::Internal(format!("transfer export {table}: {e}")))?),
                "BLOB" => {
                    let bytes = row
                        .try_get::<Vec<u8>, _>(i)
                        .map_err(|e| Error::Internal(format!("transfer export {table}: {e}")))?;
                    serde_json::json!({ "$base64": base64_encode(&bytes) })
                }
                _ => serde_json::json!(row
                    .try_get::<String, _>(i)
                    .map_err(|e| Error::Internal(format!("transfer export {table}: {e}")))?),
            }
        };
        object.insert(column.name().to_string(), value);
    }
    Ok(serde_json::Value::Object(object))
}

/// Bind one exported JSON value back to its `SQLite` storage class (the inverse
/// of [`row_to_json`]).
fn bind_json_value<'q>(
    query: sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>,
    table: &str,
    key: &str,
    value: &serde_json::Value,
) -> Result<sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>> {
    Ok(match value {
        serde_json::Value::Null => query.bind(Option::<String>::None),
        serde_json::Value::Bool(b) => query.bind(i64::from(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                query.bind(i)
            } else if let Some(f) = n.as_f64() {
                query.bind(f)
            } else {
                return Err(Error::InvalidParams(format!(
                    "transfer import: {table}.{key} has an unrepresentable number"
                )));
            }
        }
        serde_json::Value::String(s) => query.bind(s.clone()),
        serde_json::Value::Object(o) => {
            let Some(serde_json::Value::String(encoded)) = o.get("$base64") else {
                return Err(Error::InvalidParams(format!(
                    "transfer import: {table}.{key} object value is not a $base64 blob"
                )));
            };
            query.bind(base64_decode(encoded).ok_or_else(|| {
                Error::InvalidParams(format!("transfer import: {table}.{key} invalid base64"))
            })?)
        }
        serde_json::Value::Array(_) => {
            return Err(Error::InvalidParams(format!(
                "transfer import: {table}.{key} array values are not supported"
            )));
        }
    })
}

/// Minimal standard-alphabet base64 encode (BLOB columns only; keeps
/// intent-store free of a base64 dependency). Fires on every export of a
/// session with 0108 `agent_message_payload` rows (externalized heavy
/// bodies / write-time thumbnails, `body` BLOB); other transfer tables
/// declare no BLOB columns.
pub(crate) fn base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

/// Inverse of [`base64_encode`]; `None` on any malformed input.
// Byte extraction from a 24-bit accumulator: truncation is the point.
#[expect(clippy::cast_possible_truncation)]
pub(crate) fn base64_decode(s: &str) -> Option<Vec<u8>> {
    fn val(c: u8) -> Option<u32> {
        match c {
            b'A'..=b'Z' => Some(u32::from(c - b'A')),
            b'a'..=b'z' => Some(u32::from(c - b'a') + 26),
            b'0'..=b'9' => Some(u32::from(c - b'0') + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let s = s.trim_end_matches('=').as_bytes();
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    for chunk in s.chunks(4) {
        if chunk.len() == 1 {
            return None;
        }
        let mut n = 0u32;
        for (i, &c) in chunk.iter().enumerate() {
            n |= val(c)? << (18 - 6 * i);
        }
        out.push((n >> 16) as u8);
        if chunk.len() > 2 {
            out.push((n >> 8) as u8);
        }
        if chunk.len() > 3 {
            out.push(n as u8);
        }
    }
    Some(out)
}

#[cfg(test)]
#[path = "transfer_reimport_tests.rs"]
mod reimport_tests;

#[cfg(test)]
mod tests {
    use super::{TRANSFER_EXCLUDED_TABLES, TRANSFER_TABLES};
    use crate::Store;
    use intent_core::{AgentId, TokenUsageTotals, WorkspaceId};
    use std::fmt::Write as _;
    use uuid::Uuid;

    fn monitor_import_rows(
        provider: &str,
        kind: &str,
        provenance: &str,
    ) -> Vec<(String, Vec<serde_json::Value>)> {
        use serde_json::json;
        vec![
            (
                "workspace".into(),
                vec![
                    json!({"id":"monitor-import", "title":"Transferred watch", "branch":"main", "created_at":"created", "updated_at":"updated"}),
                ],
            ),
            (
                "agent_session".into(),
                vec![
                    json!({"id":"monitor-owner", "workspace_id":"monitor-import", "name":"Original owner", "status":"idle", "created_at":"created", "updated_at":"updated"}),
                ],
            ),
            (
                "pr_monitor".into(),
                vec![json!({
                    "monitor_id":"transferred", "workspace_id":"monitor-import", "agent_id":"monitor-owner",
                    "repo_owner":"o", "repo_name":"r", "pr_number":42, "state":"active",
                    "last_snapshot":" {\"state\":\"after\"} ", "baseline_snapshot":"{\"state\":\"before\"}",
                    "pending_changes":"  [ \"Unsent original change\" ] ", "pending_since":"pending", "last_change_at":"changed",
                    "last_polled_at":"polled", "last_error":"Original error", "created_at":"created", "updated_at":"updated",
                    "target_provider":provider, "target_instance_base_url":format!("https://{provider}.com"),
                    "target_project_path":"o/r", "target_kind":kind,
                    "target_provenance":provenance, "target_unresolved_reason":null
                })],
            ),
        ]
    }

    fn old_monitor_fields(value: &serde_json::Value) -> serde_json::Value {
        let mut old = value.as_object().unwrap().clone();
        old.retain(|key, _| !key.starts_with("target_") && !key.starts_with("queued_wake_"));
        serde_json::Value::Object(old)
    }

    async fn exported_monitor(store: &Store, id: &str) -> serde_json::Value {
        store
            .transfer_export_rows(&WorkspaceId("monitor-import".into()))
            .await
            .unwrap()
            .into_iter()
            .find(|(name, _)| name == "pr_monitor")
            .unwrap()
            .1
            .into_iter()
            .find(|row| row["monitor_id"] == id)
            .unwrap()
    }

    #[tokio::test]
    async fn monitor_import_claims_need_explicit_destination_target_validation() {
        use crate::{
            MonitorQualificationOutcome, MonitorTargetProvenance, MonitorTargetUnresolvedReason,
            PersistedMonitorTarget,
        };
        for label in [
            "captured-request",
            "legacy-github-writer",
            "validated-transfer",
        ] {
            let db = TempDb::new();
            let store = Store::open(&db.path).await.unwrap();
            let rows = monitor_import_rows("github", "pull-request", label);
            let original = old_monitor_fields(&rows[2].1[0]);
            store.transfer_import_rows(&rows).await.unwrap();
            let id = intent_core::PrMonitorId("transferred".into());
            let imported = store.get_qualified_pr_monitor(&id).await.unwrap();
            assert_eq!(
                imported.target(),
                &PersistedMonitorTarget::Unresolved {
                    reason: MonitorTargetUnresolvedReason::UnverifiedImport
                }
            );
            assert_eq!(imported.target_evidence()["projectPath"], "o/r");
            assert_eq!(
                original,
                old_monitor_fields(&exported_monitor(&store, "transferred").await)
            );
            assert!(
                store
                    .find_active_pr_monitor(
                        &intent_core::AgentId("monitor-owner".into()),
                        "o",
                        "r",
                        42
                    )
                    .await
                    .unwrap()
                    .is_none(),
                "unverified claims must not select the legacy provider path"
            );
            // This is explicit fixture-supplied validation, not acceptance of
            // the archive label. The production provider resolver stays external.
            let target = intent_core::ReviewTarget {
                repository: intent_core::RepositoryTarget {
                    provider: intent_core::RepositoryProvider::Github,
                    instance_base_url: "https://github.com".into(),
                    project_path: "o/r".into(),
                },
                kind: intent_core::RepositoryResourceKind::PullRequest,
                number: 42,
            };
            assert_eq!(
                store
                    .qualify_legacy_pr_monitor_target(
                        &imported,
                        &target,
                        MonitorTargetProvenance::ValidatedTransfer
                    )
                    .await
                    .unwrap(),
                MonitorQualificationOutcome::Applied
            );
            assert_eq!(
                original,
                old_monitor_fields(&exported_monitor(&store, "transferred").await)
            );
        }
    }

    #[tokio::test]
    async fn monitor_import_preserves_same_named_different_provider_claims_without_resolving_them()
    {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.unwrap();
        let mut rows = monitor_import_rows("github", "pull-request", "captured-request");
        let mut gl = monitor_import_rows("gitlab", "merge-request", "captured-request")[2]
            .1
            .remove(0);
        gl["monitor_id"] = "transferred-gl".into();
        gl["pending_changes"] = "[\"GitLab original pending change\"]".into();
        rows[2].1.push(gl);
        assert_eq!(store.transfer_import_rows(&rows).await.unwrap(), 4);
        for source in &rows[2].1 {
            let id = source["monitor_id"].as_str().unwrap();
            let saved = exported_monitor(&store, id).await;
            assert_eq!(old_monitor_fields(&saved), old_monitor_fields(source));
            assert_eq!(saved["target_provider"], source["target_provider"]);
            assert_eq!(saved["target_provenance"], "unresolved");
        }
        let mut duplicate = rows[2].1[0].clone();
        duplicate["monitor_id"] = "same-unresolved-target-duplicate".into();
        assert!(store
            .transfer_import_rows(&[("pr_monitor".into(), vec![duplicate])])
            .await
            .is_err());
        assert_eq!(
            store
                .load_active_qualified_pr_monitors()
                .await
                .unwrap()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn malformed_monitor_import_stays_inspectable_and_cancellable() {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.unwrap();
        let mut rows = monitor_import_rows("unrecognized", "unknown-kind", "pretend-proof");
        rows[2].1[0]["pr_number"] = (-4).into();
        rows[2].1[0]["repo_owner"] = "".into();
        rows[2].1[0]["target_project_path"] = serde_json::Value::Null;
        store.transfer_import_rows(&rows).await.unwrap();
        let id = intent_core::PrMonitorId("transferred".into());
        let claim = store.get_qualified_pr_monitor(&id).await.unwrap();
        assert!(matches!(
            claim.target(),
            crate::PersistedMonitorTarget::Unresolved { .. }
        ));
        assert_eq!(claim.target_evidence()["provider"], "unrecognized");
        assert_eq!(claim.monitor().pending_changes, ["Unsent original change"]);
        assert!(store
            .update_pr_monitor_state(&id, intent_core::PrMonitorState::Cancelled, "cancelled")
            .await
            .unwrap());
        let cancelled = store.get_qualified_pr_monitor(&id).await.unwrap();
        assert_eq!(cancelled.monitor().agent_id, claim.monitor().agent_id);
        assert_eq!(
            cancelled.monitor().pending_changes,
            claim.monitor().pending_changes
        );
    }

    #[tokio::test]
    async fn monitor_import_rejects_lossy_or_non_integer_numbers() {
        for number in [
            serde_json::json!(u64::MAX),
            serde_json::json!(i64::MAX as u64 + 1),
            serde_json::json!(42.5),
            serde_json::json!("42"),
            serde_json::json!(true),
        ] {
            let db = TempDb::new();
            let store = Store::open(&db.path).await.unwrap();
            let mut rows = monitor_import_rows("gitlab", "merge-request", "captured-request");
            rows[2].1[0]["pr_number"] = number.clone();
            assert!(
                store.transfer_import_rows(&rows).await.is_err(),
                "lossy monitor number {number} was accepted"
            );
            assert!(store
                .get_workspace(&WorkspaceId("monitor-import".into()))
                .await
                .is_err());
        }
    }

    #[tokio::test]
    async fn monitor_import_rejects_runtime_authority_and_credentials_atomically() {
        for field in [
            "connection_id",
            "authority_generation",
            "credential",
            "daemon_epoch",
        ] {
            let db = TempDb::new();
            let store = Store::open(&db.path).await.unwrap();
            let mut rows = monitor_import_rows("gitlab", "merge-request", "validated-transfer");
            rows[2].1[0][field] = "untrusted runtime data".into();
            assert!(store.transfer_import_rows(&rows).await.is_err());
            assert!(store
                .get_workspace(&WorkspaceId("monitor-import".into()))
                .await
                .is_err());
        }
        let db = TempDb::new();
        let store = Store::open(&db.path).await.unwrap();
        let mut rows = monitor_import_rows("gitlab", "merge-request", "validated-transfer");
        rows.push(("repository_authority_revision".into(), vec![]));
        assert!(store.transfer_import_rows(&rows).await.is_err());
        assert!(store
            .get_workspace(&WorkspaceId("monitor-import".into()))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn monitor_transfer_retains_pending_but_uses_only_destination_continuity() {
        let source_db = TempDb::new();
        let destination_db = TempDb::new();
        let source = Store::open(&source_db.path).await.unwrap();
        let destination = Store::open(&destination_db.path).await.unwrap();
        let input = monitor_import_rows("gitlab", "merge-request", "captured-request");
        source.transfer_import_rows(&input).await.unwrap();
        sqlx::query("UPDATE repository_authority_revision SET revision=100 WHERE kind='workspace' AND subject_id='monitor-import'")
            .execute(source.write_pool()).await.unwrap();
        let ws = WorkspaceId("monitor-import".into());
        let id = intent_core::PrMonitorId("transferred".into());
        assert!(source
            .set_pr_monitor_queued_wake(
                &id,
                "updated",
                "source-queued-msg",
                Some(r#"{"head":"a"}"#)
            )
            .await
            .unwrap());
        let exported = source.transfer_export_rows(&ws).await.unwrap();
        assert!(!exported
            .iter()
            .any(|(name, _)| name == "repository_authority_revision"));
        destination.transfer_import_rows(&exported).await.unwrap();
        let local = destination
            .repository_workspace_authority_snapshot(&ws)
            .await
            .unwrap();
        assert_eq!(local.workspace.revision.unwrap().get(), 1);
        assert_eq!(
            source
                .repository_workspace_authority_snapshot(&ws)
                .await
                .unwrap()
                .workspace
                .revision
                .unwrap()
                .get(),
            100
        );
        let id = intent_core::PrMonitorId("transferred".into());
        let saved = destination.get_qualified_pr_monitor(&id).await.unwrap();
        assert!(matches!(
            saved.target(),
            crate::PersistedMonitorTarget::Unresolved { .. }
        ));
        assert_eq!(
            old_monitor_fields(&exported_monitor(&destination, "transferred").await),
            old_monitor_fields(&input[2].1[0])
        );
        assert_eq!(saved.monitor().agent_id.0, "monitor-owner");
        assert!(
            destination
                .get_pr_monitor_queued_wake(&id)
                .await
                .unwrap()
                .is_none(),
            "imported monitor clears any queued-wake record"
        );
    }

    /// A unique temp DB path cleaned up on drop (mirrors `crate::tests::TempDb`,
    /// which is private to that module).
    struct TempDb {
        path: std::path::PathBuf,
    }

    impl TempDb {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("test-transfer-{}.db", Uuid::new_v4()));
            Self { path }
        }
    }

    impl Drop for TempDb {
        fn drop(&mut self) {
            for suffix in ["", "-wal", "-shm"] {
                let mut sidecar = self.path.clone().into_os_string();
                sidecar.push(suffix);
                let _ = std::fs::remove_file(&sidecar);
            }
        }
    }

    async fn run(store: &Store, sql: String) {
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(store.write_pool())
            .await
            .unwrap_or_else(|e| panic!("seed failed: {sql}: {e}"));
    }

    /// Seed one row into every [`TRANSFER_TABLES`] entry for `ws` — two for
    /// `completion_watch` (one parent-side, one child-side), each paired with
    /// a synthetic peer workspace id unique to `ws` so the rows can never
    /// match another seeded workspace's predicate, and two for
    /// `agent_message_payload` (a full-body row and a retention-compacted
    /// `*_replay` row). All values are fixed test literals, so string
    /// interpolation into SQL is safe here.
    async fn seed(store: &Store, ws: &str) {
        let t = "2026-01-01T00:00:00Z";
        let agent = format!("agent-{ws}");
        let client = format!("client-{ws}");
        let peer = format!("peer-{ws}");
        for sql in [
            format!("INSERT INTO workspace (id, title, branch, created_at, updated_at) VALUES ('{ws}', 'T', 'main', '{t}', '{t}')"),
            format!("INSERT INTO client (id, first_seen, last_seen) VALUES ('{client}', '{t}', '{t}')"),
            format!("INSERT INTO agent_session (id, workspace_id, name, status, created_at, updated_at) VALUES ('{agent}', '{ws}', 'A', 'idle', '{t}', '{t}')"),
            format!("INSERT INTO note (id, workspace_id, title, content, created_at, updated_at) VALUES ('n1', '{ws}', 'N', 'body', '{t}', '{t}')"),
            format!("INSERT INTO note_version (note_id, workspace_id, v, date, author_id, author_name, author_type, title, content) VALUES ('n1', '{ws}', 1, '{t}', 'u', 'U', 'user', 'N', 'body')"),
            format!("INSERT INTO note_line_attribution (note_id, workspace_id, computed_at, attributions_json) VALUES ('n1', '{ws}', '{t}', '[]')"),
            format!("INSERT INTO comment (id, thread_id, note_id, workspace_id, kind, content, author, author_type, anchor_json, created_at, updated_at) VALUES ('c-{ws}', 'th', 'n1', '{ws}', 'comment', 'hi', 'u', 'user', '{{}}', '{t}', '{t}')"),
            format!("INSERT INTO discussion_conversation(id,workspace_id,kind,participants_json,created_at) VALUES ('conversation-{ws}','{ws}','direct','[]','{t}')"),
            format!("INSERT INTO workspace_discussion_conversation(workspace_id,id,name,created_at) VALUES ('{ws}','shared-{ws}','Plans','{t}')"),
            format!("INSERT INTO discussion_participant(conversation_id,workspace_id,source_principal_id,principal_id) VALUES ('conversation-{ws}','{ws}','human-{ws}','human-{ws}')"),
            format!(r#"INSERT INTO workspace_discussion_message (id,workspace_id,sequence,principal_id,client_message_id,body,author_json,created_at) VALUES ('discussion-{ws}','{ws}',1,'human-{ws}','retry','hello','{{"principalId":"human-{ws}","login":"human","displayName":null,"avatarUrl":null}}','{t}')"#),
            format!("INSERT INTO discussion_reaction(id,workspace_id,message_id,principal_id,reaction) VALUES ('reaction-{ws}','{ws}','discussion-{ws}','human-{ws}','👍')"),
            format!("INSERT INTO draft (workspace_id, agent_id, client_id, text, updated_at) VALUES ('{ws}', '{agent}', '{client}', 'd', '{t}')"),
            format!("INSERT INTO agent_message (id, agent_id, seq, role, content, created_at, usage_model, usage_origin) VALUES ('m-{ws}', '{agent}', 1, 'user', '[]', '{t}', 'test-model', 'human')"),
            format!("INSERT INTO agent_message_payload (message_id, agent_id, block_ordinal, kind, encoding, body) VALUES ('m-{ws}', '{agent}', 0, 'tool_result_output', 'none', X'227822')"),
            format!("INSERT INTO agent_message_payload (message_id, agent_id, block_ordinal, kind, encoding, body) VALUES ('m-{ws}', '{agent}', 1, 'tool_use_input_replay', 'none', X'7b2274657874223a2278222c226f726967696e616c4368617273223a317d')"),
            format!("INSERT INTO agent_usage_cell (agent_id, model, human_messages) VALUES ('{agent}', 'test-model', 1)"),
            format!("INSERT INTO agent_queue (id, agent_id, position, payload, created_at) VALUES ('q-{ws}', '{agent}', 0, '{{}}', '{t}')"),
            format!("INSERT INTO interrupted_agent (agent_id, workspace_id, prev_status, interrupted_at) VALUES ('{agent}', '{ws}', 'working', '{t}')"),
            format!("INSERT INTO agent_flipped_completion (agent_id, workspace_id, task_note_id, recorded_at) VALUES ('{agent}', '{ws}', 'n1', '{t}')"),
            format!("INSERT INTO delegation_group (group_id, workspace_id, parent_agent_id, await_mode, expected_agent_ids, created_at, updated_at) VALUES ('g-{ws}', '{ws}', '{agent}', 'after_all', '[]', '{t}', '{t}')"),
            format!("INSERT INTO completion_watch (id, parent_workspace_id, child_workspace_id, parent_agent_id, child_agent_id, created_at) VALUES ('cwp-{ws}', '{ws}', '{peer}', '{agent}', 'child', '{t}')"),
            format!("INSERT INTO completion_watch (id, parent_workspace_id, child_workspace_id, parent_agent_id, child_agent_id, created_at) VALUES ('cwc-{ws}', '{peer}', '{ws}', 'parent', '{agent}', '{t}')"),
            format!(r#"INSERT INTO event_subscription (id, workspace_id, subscriber_agent_id, event_types, created_at) VALUES ('es-{ws}', '{ws}', '{agent}', '["note:*"]', '{t}')"#),
            format!("INSERT INTO hook (hook_id, workspace_id, agent_id, name, code, delay_ms, state, created_at) VALUES ('h-{ws}', '{ws}', '{agent}', 'H', 'return', 10000, 'scheduled', '{t}')"),
            format!("INSERT INTO pr_monitor (monitor_id, workspace_id, agent_id, repo_owner, repo_name, pr_number, state, created_at, updated_at) VALUES ('pm-{ws}', '{ws}', '{agent}', 'o', 'r', 1, 'active', '{t}', '{t}')"),
            format!("INSERT INTO script (id, workspace_id, name, command, mode, source, created_at) VALUES ('s-{ws}', '{ws}', 'S', 'true', 'command', 'user', '{t}')"),
            format!("INSERT INTO script_monitor (id, workspace_id, agent_id, script_id, run_id, state, row_json, created_at) VALUES ('sm-{ws}', '{ws}', '{agent}', 's-{ws}', 'run-{ws}', 'active', '{{}}', '{t}')"),
            format!("INSERT INTO script_notification_job (wake_id,workspace_id,agent_id,script_id,run_id,metadata,body,phase,created_at) VALUES ('script-monitor:job-{ws}','{ws}','{agent}','s-{ws}','run-{ws}','{{}}','wake','pending','{t}')"),
            format!("INSERT INTO agent_queue_admission (id,agent_id,workspace_id,turn_id,payload,created_at,phase) VALUES ('script-monitor:admitted-{ws}','{agent}','{ws}','turn-{ws}','{{}}','{t}','pending')"),
            format!("INSERT INTO task_agent_link (workspace_id, note_id, task_key, task_text, agent_id, created_at) VALUES ('{ws}', 'n1', 'k', 'do', '{agent}', 1)"),
            format!("INSERT INTO tracked_changes (id, workspace_id, path, stage, status, created_at, updated_at) VALUES ('tc-{ws}', '{ws}', 'a.txt', 'unstaged', 'modified', '{t}', '{t}')"),
            format!("INSERT INTO diffs (id, workspace_id, file_path, created_at, updated_at) VALUES ('df-{ws}', '{ws}', 'a.txt', '{t}', '{t}')"),
            format!("INSERT INTO workspace_metrics (workspace_id, updated_at) VALUES ('{ws}', '{t}')"),
            format!("INSERT INTO agent_metrics (agent_id, workspace_id, updated_at) VALUES ('{agent}', '{ws}', '{t}')"),
            format!("INSERT INTO workspace_context_item (workspace_id, id, ordinal, payload) VALUES ('{ws}', 'ci', 0, '{{}}')"),
            format!("INSERT INTO workspace_ui_context (workspace_id, payload) VALUES ('{ws}', '{{}}')"),
            format!("INSERT INTO attachments (id, workspace_id, file_name, size, uploaded_at, stored_path) VALUES ('at-{ws}', '{ws}', 'f.txt', 3, '{t}', '.intent/attachments/at-{ws}')"),
            format!("INSERT INTO pull_request_workspace (pr_key, workspace_id, source, linked_at) VALUES ('github.com/o/r/pull/1', '{ws}', 'workspace', '{t}')"),
        ] {
            run(store, sql).await;
        }
    }

    /// Every [`TRANSFER_TABLES`] predicate actually selects rows: with every
    /// table seeded for two workspaces, each table reports exactly the target
    /// workspace's rows — 1 everywhere, 2 for `completion_watch` (parent-side
    /// OR child-side both match) and `agent_message_payload` (full + replay
    /// kinds) — with a positive byte estimate. The second
    /// workspace's rows prove the predicates also *exclude* foreign rows
    /// (notably the `agent_queue`/`agent_message` session subquery and the
    /// `completion_watch` parent/child pair).
    #[tokio::test]
    async fn transfer_table_stats_counts_seeded_rows_in_every_table() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        seed(&store, "ws-a").await;
        seed(&store, "ws-b").await;

        let stats = store
            .transfer_table_stats(&WorkspaceId("ws-a".to_string()))
            .await
            .expect("stats");

        assert_eq!(stats.len(), TRANSFER_TABLES.len());
        for (i, (name, _)) in TRANSFER_TABLES.iter().enumerate() {
            assert_eq!(stats[i].name, *name, "stats follow TRANSFER_TABLES order");
            let expected = if matches!(*name, "completion_watch" | "agent_message_payload") {
                2
            } else {
                1
            };
            assert_eq!(
                stats[i].row_count, expected,
                "table {name} must count exactly the target workspace's rows"
            );
            assert!(
                stats[i].approx_bytes > 0,
                "table {name} must report a positive byte estimate"
            );
        }
    }

    /// Rows exported from a seeded workspace re-import into a fresh store and
    /// come back byte-identical on a second export (full JSON round-trip:
    /// every table, every column, every storage class the seed exercises).
    /// `draft` rows are emptied first — drafts FK onto `client`, which is not
    /// part of the transfer set, so the import transform layer drops them
    /// (transient UI state; the owning client never exists on the target).
    /// The `agent_session` 0103 stats counters are zeroed first for the same
    /// reason: the transform layer zeroes them so the target's triggers
    /// rebuild them from the re-inserted `agent_message` rows (importing the
    /// exported values would double-count); the rebuilt values are asserted
    /// separately, then normalized out of the losslessness diff.
    #[tokio::test]
    async fn transfer_rows_round_trip_between_stores() {
        const COUNTERS: [&str; 3] = [
            "message_count",
            "assistant_message_count",
            "conversation_bytes",
        ];
        let src_db = TempDb::new();
        let src = Store::open(&src_db.path).await.expect("open source");
        seed(&src, "ws-rt").await;
        let ws = WorkspaceId("ws-rt".to_string());
        let agent_id = intent_core::AgentId::from("agent-ws-rt");
        let effort = crate::AgentTurnEffort {
            effort: None,
            default_value: "medium".into(),
            provider: "mock".into(),
            model: None,
        };
        src.set_agent_session_last_turn_effort(&ws, &agent_id, &effort)
            .await
            .unwrap();

        let mut exported = src.transfer_export_rows(&ws).await.expect("export");
        assert_eq!(exported.len(), TRANSFER_TABLES.len());
        for (table, rows) in &mut exported {
            if table == "draft" {
                assert_eq!(rows.len(), 1, "seed must have exercised draft export");
                rows.clear();
            }
            if table == "agent_session" {
                for row in rows.iter_mut() {
                    for counter in COUNTERS {
                        row[counter] = serde_json::json!(0);
                    }
                }
            }
        }
        let total: usize = exported.iter().map(|(_, rows)| rows.len()).sum();
        assert!(total > 0);

        let dst_db = TempDb::new();
        let dst = Store::open(&dst_db.path).await.expect("open target");
        let inserted = dst.transfer_import_rows(&exported).await.expect("import");
        assert_eq!(
            dst.get_agent_session_last_turn_effort(&ws, &agent_id)
                .await
                .unwrap(),
            Some(effort)
        );
        assert_eq!(inserted, total);

        let mut re_exported = dst.transfer_export_rows(&ws).await.expect("re-export");
        for (table, rows) in &mut re_exported {
            if table != "agent_session" {
                continue;
            }
            for row in rows.iter_mut() {
                // Seed appends one user message with content "[]" (2 bytes)
                // plus a 3-byte full-body and a 30-byte `*_replay`
                // agent_message_payload body: the target's triggers
                // (0103 + 0108) must have rebuilt exactly that.
                assert_eq!(row["message_count"], 1, "counters rebuilt on target");
                assert_eq!(row["assistant_message_count"], 0);
                assert_eq!(row["conversation_bytes"], 35);
                for counter in COUNTERS {
                    row[counter] = serde_json::json!(0);
                }
            }
        }
        assert_eq!(exported, re_exported, "round-trip must be lossless");
        // Archives made before the effort baseline column remain importable;
        // desired reasoning_effort is not evidence of a previously used level.
        // Archives made before the Auto-pin flag import with it defaulted to 0
        // (a portable value: transferred as-is, no import-side rewrite).
        for (table, rows) in &mut exported {
            if table == "agent_session" {
                for row in rows {
                    let row = row.as_object_mut().unwrap();
                    row.remove("last_turn_effort");
                    row.remove("reasoning_effort_auto");
                }
            }
        }
        let legacy_db = TempDb::new();
        let legacy = Store::open(&legacy_db.path).await.unwrap();
        legacy.transfer_import_rows(&exported).await.unwrap();
        assert!(legacy
            .get_agent_session_last_turn_effort(&ws, &agent_id)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn discussion_import_clears_principal_notification_identities_and_keeps_text() {
        let source_db = TempDb::new();
        let source = Store::open(&source_db.path).await.unwrap();
        seed(&source, "ws-mention-import").await;
        let ws = WorkspaceId::from("ws-mention-import");
        let mentions =
            serde_json::json!([{"principalId":"collision","name":"Bob","start":0,"end":4}])
                .to_string();
        sqlx::query("UPDATE workspace_discussion_message SET body='@Bob',principal_mentions_json=? WHERE workspace_id=?")
            .bind(&mentions).bind(ws.as_str()).execute(source.write_pool()).await.unwrap();
        let exported = source.transfer_export_rows(&ws).await.unwrap();
        let messages = exported
            .iter()
            .find(|(t, _)| t == "workspace_discussion_message")
            .unwrap()
            .1
            .clone();
        assert_eq!(messages[0]["principal_mentions_json"], mentions);
        for legacy in [false, true] {
            let destination_db = TempDb::new();
            let destination = Store::open(&destination_db.path).await.unwrap();
            seed(&destination, "ws-mention-import").await;
            sqlx::query("DELETE FROM workspace_discussion_message WHERE workspace_id=?")
                .bind(ws.as_str())
                .execute(destination.write_pool())
                .await
                .unwrap();
            let mut rows = messages.clone();
            if legacy {
                rows[0]
                    .as_object_mut()
                    .unwrap()
                    .remove("principal_mentions_json");
            }
            destination
                .transfer_import_rows(&[("workspace_discussion_message".into(), rows)])
                .await
                .unwrap();
            let history = destination
                .list_discussion_messages(&ws, None, None, 50)
                .await
                .unwrap();
            assert_eq!(history.messages[0].body, "@Bob");
            assert!(history.messages[0].principal_mentions.is_empty());
        }
    }

    /// Regression for intent-hq/intent#4876: the export reads every table
    /// from ONE snapshot. A writer commits versioned note updates (`note.rev`
    /// bump + matching `note_version` row, one write transaction each) in a
    /// tight loop while the export runs repeatedly; every export must pair
    /// the `note` row with a newest `note_version` of the SAME revision and
    /// content. Before the fix each table was read with its own statement on
    /// its own pooled connection, so a write landing between the `note` and
    /// `note_version` reads exported a row at rev N next to a snapshot at
    /// rev N+1.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn transfer_export_pairs_note_row_with_same_rev_snapshot_under_concurrent_writes() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        const FILLER_NOTES: usize = 64;
        const EXPORTS: usize = 200;

        let db = TempDb::new();
        let store = Store::open(&db.path).await.expect("open");
        let ws = "ws-snap";
        let t = "2026-01-01T00:00:00Z";
        run(&store, format!("INSERT INTO workspace (id, title, branch, created_at, updated_at) VALUES ('{ws}', 'T', 'main', '{t}', '{t}')")).await;
        // Filler notes widen the gap between the `note` and `note_version`
        // reads (each exported row is serialized before the next table).
        for i in 0..FILLER_NOTES {
            run(&store, format!("INSERT INTO note (id, workspace_id, title, content, created_at, updated_at, rev) VALUES ('f{i}', '{ws}', 'F', 'body', '{t}', '{t}', 1)")).await;
            run(&store, format!("INSERT INTO note_version (note_id, workspace_id, v, date, author_id, author_name, author_type, title, content) VALUES ('f{i}', '{ws}', 1, '{t}', 'u', 'U', 'user', 'F', 'body')")).await;
        }
        run(&store, format!("INSERT INTO note (id, workspace_id, title, content, created_at, updated_at, rev) VALUES ('hot', '{ws}', 'H', 'c1', '{t}', '{t}', 1)")).await;
        run(&store, format!("INSERT INTO note_version (note_id, workspace_id, v, date, author_id, author_name, author_type, title, content) VALUES ('hot', '{ws}', 1, '{t}', 'u', 'U', 'user', 'H', 'c1')")).await;

        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let store = store.clone();
            let stop = Arc::clone(&stop);
            tokio::spawn(async move {
                let mut k: i64 = 1;
                while !stop.load(Ordering::Relaxed) {
                    k += 1;
                    let mut conn = store.write_pool().acquire().await.expect("acquire");
                    for sql in [
                        "BEGIN IMMEDIATE".to_string(),
                        format!("UPDATE note SET content = 'c{k}', rev = {k} WHERE id = 'hot' AND workspace_id = '{ws}'"),
                        format!("INSERT INTO note_version (note_id, workspace_id, v, date, author_id, author_name, author_type, title, content) VALUES ('hot', '{ws}', {k}, '{t}', 'u', 'U', 'user', 'H', 'c{k}')"),
                        format!("DELETE FROM note_version WHERE note_id = 'hot' AND workspace_id = '{ws}' AND v < {k} - 20"),
                        "COMMIT".to_string(),
                    ] {
                        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                            .execute(&mut *conn)
                            .await
                            .unwrap_or_else(|e| panic!("writer failed: {sql}: {e}"));
                    }
                }
                k
            })
        };

        let ws_id = WorkspaceId(ws.to_string());
        for i in 0..EXPORTS {
            let exported = store.transfer_export_rows(&ws_id).await.expect("export");
            let table = |name: &str| {
                &exported
                    .iter()
                    .find(|(t, _)| t == name)
                    .unwrap_or_else(|| panic!("{name} exported"))
                    .1
            };
            let note = table("note")
                .iter()
                .find(|r| r["id"] == "hot")
                .expect("hot note exported");
            let rev = note["rev"].as_i64().expect("rev");
            let newest = table("note_version")
                .iter()
                .filter(|r| r["note_id"] == "hot")
                .max_by_key(|r| r["v"].as_i64().expect("v"))
                .expect("hot note_version exported");
            assert_eq!(
                newest["v"], rev,
                "export {i}: note row rev {rev} must match newest exported \
                 note_version — the export captured note/history at different times"
            );
            assert_eq!(
                newest["content"], note["content"],
                "export {i}: newest note_version content must match the note row"
            );
        }

        stop.store(true, Ordering::Relaxed);
        let last = writer.await.expect("writer task");
        assert!(last > 1, "writer must have committed at least one update");
    }

    /// The local-store half of the `postgres_backend` parity test
    /// `transfer_import_drops_unvouched_daemon_only_metadata`, for runs
    /// without the `postgres` feature.
    #[tokio::test]
    async fn transfer_import_drops_imported_sender_verified_markers() {
        use intent_core::daemon_only_metadata::{testing, MetadataSource};
        let db = TempDb::new();
        let store = Store::open(&db.path).await.expect("open target");
        let t = "2026-01-01T00:00:00Z";
        let ws = "ws-marker-transfer";
        let agent = "agent-marker-transfer";
        let forged = testing::forged("lineage_message");
        let rows = vec![
            (
                "workspace".to_string(),
                vec![serde_json::json!({
                    "id": ws, "title": "Marker", "branch": "main",
                    "created_at": t, "updated_at": t
                })],
            ),
            (
                "agent_session".to_string(),
                vec![serde_json::json!({
                    "id": agent, "workspace_id": ws, "name": "A",
                    "status": "idle", "created_at": t, "updated_at": t
                })],
            ),
            (
                "agent_message".to_string(),
                vec![serde_json::json!({
                    "id": "m-forged", "agent_id": agent, "seq": 0, "role": "user",
                    "content": "[]", "metadata": forged.to_string(), "created_at": t
                })],
            ),
            (
                "agent_queue".to_string(),
                vec![serde_json::json!({
                    "id": "q-forged", "agent_id": agent, "position": 0,
                    "payload": serde_json::json!({ "content": "hi", "messageMetadata": forged })
                        .to_string(),
                    "created_at": t
                })],
            ),
        ];
        store.transfer_import_rows(&rows).await.expect("import");

        let metadata: String =
            sqlx::query_scalar("SELECT metadata FROM agent_message WHERE id = 'm-forged'")
                .fetch_one(store.write_pool())
                .await
                .expect("message");
        let metadata: serde_json::Value = serde_json::from_str(&metadata).expect("json");
        let payload: String =
            sqlx::query_scalar("SELECT payload FROM agent_queue WHERE id = 'q-forged'")
                .fetch_one(store.write_pool())
                .await
                .expect("queue");
        let payload: serde_json::Value = serde_json::from_str(&payload).expect("json");
        for (at, metadata) in [
            ("message", &metadata),
            ("queue", &payload["messageMetadata"]),
        ] {
            let survivors = testing::survivors(metadata, MetadataSource::History);
            assert!(survivors.is_empty(), "{at}: {survivors:?} in {metadata}");
            assert_eq!(metadata["keep"], 1, "{at}: {metadata}");
        }
    }

    #[tokio::test]
    async fn transfer_import_materializes_legacy_usage_and_message_counts() {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.expect("open target");
        let t = "2026-01-01T00:00:00Z";
        let ws_id = WorkspaceId("ws-legacy-transfer".to_string());
        let agent_id = AgentId("agent-legacy-transfer".to_string());
        let snapshot = TokenUsageTotals {
            input_tokens: 70,
            ..Default::default()
        };
        let rows = vec![
            (
                "workspace".to_string(),
                vec![serde_json::json!({
                    "id": &ws_id.0, "title": "Legacy", "branch": "main",
                    "created_at": t, "updated_at": t
                })],
            ),
            (
                "agent_session".to_string(),
                vec![serde_json::json!({
                    "id": &agent_id.0, "workspace_id": &ws_id.0, "name": "Legacy",
                    "status": "idle", "model": "legacy-model",
                    "token_usage": serde_json::to_string(&snapshot).unwrap(),
                    "created_at": t, "updated_at": t
                })],
            ),
            (
                "agent_message".to_string(),
                vec![
                    serde_json::json!({
                        "id": "m-human", "agent_id": &agent_id.0, "seq": 0,
                        "role": "user", "content": "[]", "created_at": t
                    }),
                    serde_json::json!({
                        "id": "m-assistant", "agent_id": &agent_id.0, "seq": 1,
                        "role": "assistant", "content": "[]", "created_at": t
                    }),
                    serde_json::json!({
                        "id": "m-automatic", "agent_id": &agent_id.0, "seq": 2,
                        "role": "user", "content": "[]",
                        "metadata": "{\"fromAgentId\":\"agent-source\"}", "created_at": t
                    }),
                    serde_json::json!({
                        "id": "m-system", "agent_id": &agent_id.0, "seq": 3,
                        "role": "system", "content": "[]", "created_at": t
                    }),
                ],
            ),
        ];
        assert!(
            rows.iter().all(|(table, _)| table != "agent_usage_cell"),
            "pre-0115 archive has no materialized usage cells"
        );
        store
            .transfer_import_rows(&rows)
            .await
            .expect("import archive");

        let imported_usage = store
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("read imported legacy usage");
        assert_eq!(imported_usage[0].5.len(), 1);
        assert_eq!(imported_usage[0].5[0].model, "legacy-model");
        assert_eq!(
            imported_usage[0].5[0].reported_totals.input_tokens, 70,
            "legacy session snapshot seeds its missing usage cell"
        );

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
        store
            .append_agent_message(&agent_id, "user", &serde_json::json!([]), t)
            .await
            .expect("append after import");

        for _ in 0..2 {
            let usage = store
                .get_workspace_agent_usage_data(&ws_id)
                .await
                .expect("reconcile imported usage");
            assert_eq!(usage[0].5.len(), 1);
            assert_eq!(usage[0].5[0].model, "legacy-model");
            assert_eq!(usage[0].5[0].reported_totals.input_tokens, 100);
            assert_eq!(
                (usage[0].5[0].human_messages, usage[0].5[0].agent_messages),
                (2, 2),
                "legacy and appended rows count exactly once"
            );
        }
    }

    #[tokio::test]
    async fn transfer_round_trip_does_not_seed_current_model_when_modern_cells_exist() {
        let src_db = TempDb::new();
        let src = Store::open(&src_db.path).await.expect("open source");
        let t = "2026-01-01T00:00:00Z";
        let ws_id = WorkspaceId("ws-modern-model-switch".to_string());
        let agent_id = AgentId("agent-modern-model-switch".to_string());
        run(
            &src,
            format!(
                "INSERT INTO workspace (id, title, branch, created_at, updated_at) \
                 VALUES ('{}', 'Modern', 'main', '{t}', '{t}')",
                ws_id.0
            ),
        )
        .await;
        run(
            &src,
            format!(
                "INSERT INTO agent_session \
                 (id, workspace_id, name, status, model, created_at, updated_at) \
                 VALUES ('{}', '{}', 'Modern', 'idle', 'model-a', '{t}', '{t}')",
                agent_id.0, ws_id.0
            ),
        )
        .await;
        src.set_agent_session_token_usage(
            &ws_id,
            &agent_id,
            &TokenUsageTotals {
                input_tokens: 70,
                ..Default::default()
            },
        )
        .await
        .expect("persist model-a usage");
        src.set_agent_session_model(&ws_id, &agent_id, "model-b", None, t)
            .await
            .expect("switch model without a new turn");

        let exported = src.transfer_export_rows(&ws_id).await.expect("export");
        let exported_cells = exported
            .iter()
            .find(|(table, _)| table == "agent_usage_cell")
            .expect("usage-cell table");
        assert_eq!(exported_cells.1.len(), 1, "modern archive carries one cell");

        let dst_db = TempDb::new();
        let dst = Store::open(&dst_db.path).await.expect("open target");
        dst.transfer_import_rows(&exported).await.expect("import");
        let usage = dst
            .get_workspace_agent_usage_data(&ws_id)
            .await
            .expect("read imported usage");
        let cells: Vec<_> = usage[0]
            .5
            .iter()
            .map(|cell| (cell.model.as_str(), cell.reported_totals.input_tokens))
            .collect();
        assert_eq!(cells, [("model-a", 70)]);
    }

    /// The import transaction is atomic: a batch whose LAST table row
    /// violates the schema leaves nothing behind — not even the earlier
    /// valid workspace row.
    #[tokio::test]
    async fn transfer_import_rolls_back_whole_batch_on_failure() {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.expect("open");
        let t = "2026-01-01T00:00:00Z";
        let rows = vec![
            (
                "workspace".to_string(),
                vec![serde_json::json!({
                    "id": "ws-x", "title": "T", "branch": "main",
                    "created_at": t, "updated_at": t
                })],
            ),
            (
                "workspace_ui_context".to_string(),
                // NOT NULL `payload` omitted → insert fails after workspace
                // already inserted inside the same transaction.
                vec![serde_json::json!({ "workspace_id": "ws-x" })],
            ),
        ];
        store
            .transfer_import_rows(&rows)
            .await
            .expect_err("batch must fail");
        let stats = store
            .transfer_table_stats(&WorkspaceId("ws-x".to_string()))
            .await
            .expect("stats");
        assert!(
            stats.iter().all(|s| s.row_count == 0),
            "failed import must leave no rows behind"
        );
    }

    /// Unknown tables — including `event` — are rejected before any write.
    #[tokio::test]
    async fn transfer_import_rejects_non_transfer_tables() {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.expect("open");
        for table in ["event", "settings", "nope"] {
            let rows = vec![(table.to_string(), vec![serde_json::json!({})])];
            let err = store.transfer_import_rows(&rows).await.expect_err(table);
            assert!(matches!(err, intent_core::Error::InvalidParams(_)));
        }
    }

    /// Schema-parity tripwire: every table in the live post-migration schema
    /// must appear in exactly one of [`TRANSFER_TABLES`] /
    /// [`TRANSFER_EXCLUDED_TABLES`], and neither list may name a table that
    /// no longer exists. A new migration that adds a table fails here until
    /// its transfer fate is decided explicitly.
    #[tokio::test]
    async fn every_live_table_has_an_explicit_transfer_decision() {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.expect("open");
        let live: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master \
             WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )
        .fetch_all(store.read_pool())
        .await
        .expect("list live tables");

        let transferred: Vec<&str> = TRANSFER_TABLES.iter().map(|(t, _)| *t).collect();
        let excluded: Vec<&str> = TRANSFER_EXCLUDED_TABLES.iter().map(|(t, _)| *t).collect();

        let mut seen = std::collections::BTreeSet::new();
        let duplicated: Vec<&&str> = transferred
            .iter()
            .chain(excluded.iter())
            .filter(|t| !seen.insert(**t))
            .collect();
        assert!(
            duplicated.is_empty(),
            "tables listed more than once across TRANSFER_TABLES and \
             TRANSFER_EXCLUDED_TABLES: {duplicated:?} — each table must appear \
             exactly once in exactly one list (a duplicated TRANSFER_TABLES \
             entry would export/import its rows twice)"
        );

        let undecided: Vec<&String> = live
            .iter()
            .filter(|t| !transferred.contains(&t.as_str()) && !excluded.contains(&t.as_str()))
            .collect();
        assert!(
            undecided.is_empty(),
            "tables in the live schema with NO transfer decision: {undecided:?}.\n\
             You added a table without deciding its transfer fate. Either:\n\
             - add it to TRANSFER_TABLES with a predicate scoping its rows to \
             one workspace (`?1` = workspace id), or\n\
             - add it to TRANSFER_EXCLUDED_TABLES with a rationale for why it \
             does not ride the transfer archive.\n\
             If it transfers and any column holds machine-local values \
             (absolute paths, client ids, daemon-local ids), also add an \
             import-side transformation in \
             intent-svc-transfer/src/transfer_import.rs, and update the column \
             snapshot in transferred_table_columns_match_snapshot. See the \
             'Transfer checklist' on TRANSFER_TABLES."
        );

        let stale: Vec<&&str> = transferred
            .iter()
            .chain(excluded.iter())
            .filter(|t| !live.iter().any(|l| l == **t))
            .collect();
        assert!(
            stale.is_empty(),
            "tables listed in TRANSFER_TABLES / TRANSFER_EXCLUDED_TABLES but \
             absent from the live schema: {stale:?} — remove the stale entries \
             (and any import-side transformation for them)"
        );
    }

    /// Expected column list of every [`TRANSFER_TABLES`] table, in
    /// declaration order. Regenerate from the failure output of
    /// `transferred_table_columns_match_snapshot` after deciding what the
    /// column change means for transfer (see that test's message).
    const TRANSFERRED_COLUMNS: &str = "\
workspace: id, title, branch, base_ref, base_commit_sha, status, status_message, attention, repository_owner, repository_name, worktree_path, scope, skip_worktree, is_remote, default_model, pr_number, pr_url, archived, archived_at, tags, created_at, updated_at, last_activity, pr_status, active_pull_request, path, repository_path, token_usage, setup_script, branch_auto_generated, pull_requests, checkout_mode, status_image_asset_id, auto_commit_enabled, context_links, browser_client_id, legacy_author_principal_id, owner_principal_id, last_content_activity, scripts_initialized, retired_at, label, auto_archive_disabled, plain_folder, work_done, parent_workspace_id
note: id, workspace_id, title, content, content_type, tags, is_pinned, is_archived, is_default, parent_id, visibility, task_json, created_at, updated_at, rev
note_version: note_id, workspace_id, v, date, author_id, author_name, author_type, title, content, rev
note_line_attribution: note_id, workspace_id, computed_at, attributions_json
comment: id, thread_id, note_id, workspace_id, kind, content, author, author_type, status, parent_id, anchor_json, anchor_text, extra_json, created_at, updated_at
discussion_conversation: id, workspace_id, kind, participants_json, created_at
workspace_discussion_conversation: workspace_id, id, name, first_message_id, first_principal_id, first_client_message_id, created_at, deleted_at
discussion_participant: conversation_id, workspace_id, source_principal_id, principal_id
workspace_discussion_message: id, workspace_id, conversation_id, sequence, principal_id, client_message_id, body, author_json, created_at, reply_to_message_id, reply_to_json, reactions_json, reaction_version, agent_id, recipient_agent_ids_json, agent_activity_json, agent_mentions_json, principal_mentions_json
discussion_reaction: id, workspace_id, message_id, principal_id, agent_id, reaction, author_json
draft: workspace_id, agent_id, client_id, text, updated_at, attachments
agent_session: id, workspace_id, backend_session_id, acp_session_id, name, name_explicitly_set, model, provider, status, is_active, created_at, updated_at, parent_agent_id, specialist, task_note_id, skip_auto_commit, completion_report, completion_report_timestamp, delegation_depth, initial_message, context_references, image_blocks, is_background, metadata, stop_reason, token_usage, token_usage_baseline, resolved_model, last_turn_model, last_turn_provider, last_assistant_preview, last_user_preview, attention_request_kind, attention_request_reason, attention_request_timestamp, last_message_role, stop_reason_timestamp, reasoning_effort, effort_levels, last_message_id, file_blocks, task_graph_enabled, harness_version, harness_features, last_tool_use_preview, retired_at, message_count, assistant_message_count, conversation_bytes, notifications_muted, last_turn_effort, reasoning_effort_auto, pinned, permission_policy, goal, goal_set_by, stop_reason_error_code, stop_reason_provider_id, auto_approve_proposed_workspaces, system_prompt, prompt_breakdown
script_monitor: id, workspace_id, agent_id, script_id, run_id, state, row_json, created_at, cancel_intent
script_notification_job: wake_id, workspace_id, agent_id, script_id, run_id, metadata, body, phase, created_at
agent_queue_admission: id, agent_id, workspace_id, turn_id, payload, created_at, phase
agent_message: id, agent_id, seq, role, content, created_at, metadata, thumbnails, usage_model, usage_origin
agent_message_payload: message_id, agent_id, block_ordinal, kind, encoding, body
agent_usage_cell: agent_id, model, input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens, thought_tokens, costs_json, human_messages, agent_messages
agent_queue: id, agent_id, position, payload, created_at, turn_id
interrupted_agent: agent_id, workspace_id, prev_status, interrupted_at, resolution, resolved_at, reason
agent_flipped_completion: agent_id, workspace_id, task_note_id, recorded_at
delegation_group: group_id, workspace_id, parent_agent_id, await_mode, expected_agent_ids, completed_agent_ids, deleted_agent_ids, sealed, delivered, event_summaries, raw_events, created_at, updated_at
completion_watch: id, parent_workspace_id, child_workspace_id, parent_agent_id, parent_agent_name, child_agent_id, group_id, report_delivered, wake_on_attention, created_at, completion_only
event_subscription: id, workspace_id, subscriber_agent_id, event_types, exclude_self, batch_window_ms, created_at, delivered_seq
hook: hook_id, workspace_id, agent_id, name, code, delay_ms, state, created_at, last_run_at, next_run_at, run_count, last_error, last_logs, last_state, expires_at, perpetual, dispatch_count, cron, run_at, pending_wake
pr_monitor: monitor_id, workspace_id, agent_id, repo_owner, repo_name, pr_number, state, last_snapshot, pending_changes, pending_since, last_change_at, last_polled_at, last_error, created_at, updated_at, baseline_snapshot, target_provider, target_instance_base_url, target_project_path, target_kind, target_provenance, target_unresolved_reason, queued_wake_message_id, queued_wake_baseline
script: id, workspace_id, name, command, cwd, env, mode, category, source, auto_start, created_at, updated_at, was_running, purpose, archived_at, last_run, pending_run_id, pending_started_at, latest_run_id, latest_run_result, remote_author
task_agent_link: workspace_id, note_id, task_key, task_text, agent_id, created_at
tracked_changes: id, workspace_id, path, stage, status, agent_id, session_id, turn, commit_hash, old_blob_sha, new_blob_sha, additions, deletions, created_at, updated_at
diffs: id, workspace_id, file_path, staged, old_content, new_content, hunks_json, created_at, updated_at
workspace_metrics: workspace_id, additions, deletions, files_changed, updated_at
agent_metrics: agent_id, workspace_id, additions, deletions, files_changed, updated_at
workspace_context_item: workspace_id, id, ordinal, payload
workspace_ui_context: workspace_id, payload
attachments: id, workspace_id, file_name, mime_type, size, uploaded_at, stored_path
pull_request_workspace: pr_key, workspace_id, source, linked_at";

    /// Column-drift tripwire: the live columns of every transferred table
    /// must match [`TRANSFERRED_COLUMNS`]. Adding/removing a column on a
    /// transferred table fails here until the snapshot is consciously
    /// updated — forcing a decision on import-side rewriting.
    #[tokio::test]
    async fn transferred_table_columns_match_snapshot() {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.expect("open");
        let mut actual = String::new();
        for (table, _) in TRANSFER_TABLES {
            let cols: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT name FROM pragma_table_info('{table}') ORDER BY cid"
            )))
            .fetch_all(store.read_pool())
            .await
            .expect("table_info");
            let mut cols = cols;
            if *table == "agent_session" {
                // The archive's session rows also carry the side table's
                // columns; any other side-table column fails here.
                let side: Vec<String> = sqlx::query_scalar(
                    "SELECT name FROM pragma_table_info('agent_session_prompt') \
                     WHERE name != 'agent_id' ORDER BY cid",
                )
                .fetch_all(store.read_pool())
                .await
                .expect("table_info");
                assert_eq!(side, super::AGENT_SESSION_PROMPT_COLUMNS);
                cols.extend(side);
            }
            let _ = writeln!(actual, "{table}: {}", cols.join(", "));
        }
        let actual = actual.trim_end();

        assert_eq!(
            TRANSFERRED_COLUMNS.trim(),
            actual,
            "\ncolumns of a transferred table changed.\n\
             Before updating the snapshot, decide what the change means for \
             transfer:\n\
             - does the new column hold machine-local values (absolute paths, \
             client ids, daemon-local ids)? If so, add an import-side \
             transformation in intent-svc-transfer/src/transfer_import.rs (see \
             its existing path/ID rewriting);\n\
             - exported archives created before this change lack the column — \
             make sure the import path tolerates its absence (or defaults it);\n\
             then replace TRANSFERRED_COLUMNS with the actual snapshot \
             below:\n\n{actual}\n"
        );
    }

    fn selection_import_rows(path: &str) -> Vec<(String, Vec<serde_json::Value>)> {
        vec![(
            "workspace".into(),
            vec![
                serde_json::json!({"id":"selection-import","title":"Imported","branch":"main","repository_path":path,"created_at":"same","updated_at":"same"}),
            ],
        )]
    }
    fn selection_import_root() -> intent_core::RepositoryRootId {
        intent_core::RepositoryRootId {
            workspace_id: WorkspaceId::from("selection-import"),
            kind: intent_core::RepositoryRootKind::Primary,
        }
    }
    #[tokio::test]
    async fn selection_new_import_is_unresolved_without_invented_provenance() {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.unwrap();
        store
            .transfer_import_rows(&selection_import_rows("/imported"))
            .await
            .unwrap();
        let snapshot = store
            .repository_selection_snapshot(&selection_import_root())
            .await
            .unwrap();
        assert_eq!(
            snapshot.selection(),
            Some(&crate::RepositoryStoredSelection::Saved(
                intent_core::SavedReviewSelection::UnresolvedHistorical {
                    source: None,
                    record_id: None
                }
            ))
        );
        let export = store
            .transfer_export_rows(&WorkspaceId::from("selection-import"))
            .await
            .unwrap();
        assert!(!export
            .iter()
            .any(|(table, _)| table == "repository_selection_state"));
    }
    #[tokio::test]
    async fn selection_source_counter_table_is_rejected_without_any_import_effect() {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.unwrap();
        let mut input = selection_import_rows("/imported");
        input.push((
            "repository_selection_state".into(),
            vec![serde_json::json!({"root_incarnation":99,"selection_revision":99})],
        ));
        assert!(store.transfer_import_rows(&input).await.is_err());
        assert!(store
            .get_workspace(&WorkspaceId::from("selection-import"))
            .await
            .is_err());
    }
    #[tokio::test]
    async fn selection_duplicate_import_retains_original_constraint_and_local_choice() {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.unwrap();
        store
            .transfer_import_rows(&selection_import_rows("/local"))
            .await
            .unwrap();
        let root = selection_import_root();
        let before = store.repository_selection_snapshot(&root).await.unwrap();
        store
            .write_repository_selection(
                &before,
                crate::RepositorySelectionChange::ExplicitRemote {
                    remote_name: "local".into(),
                },
            )
            .await
            .result
            .unwrap();
        let local = store.repository_selection_snapshot(&root).await.unwrap();
        assert!(store
            .transfer_import_rows(&selection_import_rows("/other"))
            .await
            .is_err());
        let after = store.repository_selection_snapshot(&root).await.unwrap();
        assert_eq!(after.binding(), local.binding());
        assert_eq!(after.selection(), local.selection());
        assert_eq!(after.root_incarnation(), local.root_incarnation());
        assert_eq!(after.selection_revision(), local.selection_revision());
    }
    #[tokio::test]
    async fn selection_original_import_transaction_preserves_equal_binding_and_marks_rebind() {
        let db = TempDb::new();
        let store = Store::open(&db.path).await.unwrap();
        store
            .transfer_import_rows(&selection_import_rows("/local"))
            .await
            .unwrap();
        // Fixture BEFORE INSERT supplies acknowledged same-row/no-effect and
        // rebound outcomes to the unchanged generic INSERT algorithm. Production
        // still uses plain INSERT and retains duplicate-ID constraint errors.
        sqlx::query("CREATE TRIGGER fixture_import_existing BEFORE INSERT ON workspace WHEN EXISTS(SELECT 1 FROM workspace WHERE id=NEW.id) BEGIN UPDATE workspace SET repository_path=NEW.repository_path WHERE id=NEW.id; SELECT RAISE(IGNORE); END")
            .execute(store.write_pool()).await.unwrap();
        let root = selection_import_root();
        for change in [
            crate::RepositorySelectionChange::ExplicitRemote {
                remote_name: "local".into(),
            },
            crate::RepositorySelectionChange::Reset,
        ] {
            let before = store.repository_selection_snapshot(&root).await.unwrap();
            store
                .write_repository_selection(&before, change)
                .await
                .result
                .unwrap();
            let local = store.repository_selection_snapshot(&root).await.unwrap();
            for _ in 0..2 {
                store
                    .transfer_import_rows(&selection_import_rows("/local"))
                    .await
                    .unwrap();
                let after = store.repository_selection_snapshot(&root).await.unwrap();
                assert_eq!(after.selection(), local.selection());
                assert_eq!(after.root_incarnation(), local.root_incarnation());
                assert_eq!(after.selection_revision(), local.selection_revision());
            }
        }
        store
            .transfer_import_rows(&selection_import_rows("/rebound"))
            .await
            .unwrap();
        let after = store.repository_selection_snapshot(&root).await.unwrap();
        assert_eq!(
            after.selection(),
            Some(&crate::RepositoryStoredSelection::Saved(
                intent_core::SavedReviewSelection::UnresolvedHistorical {
                    source: None,
                    record_id: None
                }
            ))
        );
    }
}
