//! intent-store — `SQLite` persistence (§9.2, §9.4).
//!
//! Depends on `intent-core` only (§3.2). Opens a WAL-mode `SQLite` pool with the
//! required PRAGMAs, runs the embedded migrations, and exposes minimal
//! repository methods for the vertical slice (insert/list workspace and note).

use std::path::Path;
use std::time::Duration;

use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};

pub use intent_core::{Error, Result};

/// Run `$call` against the backend of `$self`, bound to `$s`. Every backend
/// must provide the method under the same name and signature, so a method
/// moves here from `pending_postgres!` once its Postgres version exists.
///
/// An awaited call must have the form `backend.method(args).await`: its
/// Postgres future is built and awaited through [`postgres::boxed_call`].
/// Postgres futures are many times larger than the `SQLite` ones; held
/// inline they grew every `Store` future, and every debug poll frame that
/// awaits one, by up to hundreds of KiB in any build with the feature, and
/// overflowed test stacks. Any other `$call` runs inside a closure on
/// Postgres, so awaiting there does not compile.
macro_rules! dispatch {
    ($self:ident, $s:ident => $b:ident . $method:ident ( $($arg:tt)* ) . await $(,)?) => {
        match &$self.backend {
            $crate::Backend::Sqlite($s) => $b.$method($($arg)*).await,
            #[cfg(feature = "postgres")]
            $crate::Backend::Postgres($s) => {
                $crate::postgres::boxed_call(|| $b.$method($($arg)*)).await
            }
        }
    };
    ($self:ident, $s:ident => $call:expr) => {
        match &$self.backend {
            $crate::Backend::Sqlite($s) => $call,
            #[cfg(feature = "postgres")]
            $crate::Backend::Postgres($s) => $crate::postgres::sync_call(|| $call),
        }
    };
}

/// A `Store` method the Postgres backend does not implement yet: `SQLite`
/// runs `$call`; Postgres panics naming the method. None are left; a new
/// one is listed in `postgres/pending/<module>.txt`. Without the `postgres` feature this is
/// exactly `dispatch!`. `postgres_port_ratchet_lint` keeps the number of
/// these from growing.
#[expect(
    unused_macros,
    reason = "no Store method is pending today; kept for the next unported one"
)]
macro_rules! pending_postgres {
    (panic $name:literal, $self:ident, $s:ident => $call:expr) => {
        match &$self.backend {
            $crate::Backend::Sqlite($s) => $call,
            #[cfg(feature = "postgres")]
            $crate::Backend::Postgres(_) => $crate::postgres::unported_panic($name),
        }
    };
}

/// A `Store` method with no Postgres meaning (`SQLite` pragmas, WAL, file
/// maintenance): `SQLite` runs `$call`; Postgres fails loudly naming it.
/// `postgres/sqlite_only.txt` lists each with its reason, and
/// `postgres_backend_lint` limits which files may call one.
macro_rules! sqlite_only {
    (panic $name:literal, $self:ident, $s:ident => $call:expr) => {
        match &$self.backend {
            $crate::Backend::Sqlite($s) => $call,
            #[cfg(feature = "postgres")]
            $crate::Backend::Postgres(_) => $crate::postgres::sqlite_only_panic($name),
        }
    };
    ($name:literal, $self:ident, $s:ident => $call:expr) => {
        match &$self.backend {
            $crate::Backend::Sqlite($s) => $call,
            #[cfg(feature = "postgres")]
            $crate::Backend::Postgres(_) => Err($crate::postgres::sqlite_only($name)),
        }
    };
}

mod advisory_wake_delivery_repo;
pub use advisory_wake_delivery_repo::AdvisoryWakeDelivery;
mod app_repo;
pub use app_repo::{AppStorageAdmit, AppStorageWrite};
mod agent_flipped_completion_repo;
mod agent_queue_merge;
mod agent_queue_repo;
mod agent_repo;
mod agent_session_summary;
/// Multi-tenant Postgres backend. Never enabled in release builds.
#[cfg(feature = "postgres")]
pub mod postgres;
pub use agent_session_summary::{AgentSessionSummary, FullAgentSessionRow};
mod agent_counts_repo;
mod attachment_repo;
mod browser_sender_repo;
mod browser_tab_repo;
mod client_repo;
mod comment_repo;
mod completion_wake_delivery_repo;
mod completion_watch_repo;
mod connection_tracking;
pub use connection_tracking::{
    enter_rpc_sql_counter, exit_rpc_sql_counter, record_rpc_sql_statement,
};
mod context_usage_repo;
mod daemon_ownership;
pub use agent_counts_repo::AgentCounts;
mod guest_connection_repo;
mod timeline_meta_repo;
pub use guest_connection_repo::GuestSeatCaps;
mod delegation_group_repo;
mod derived_index;
mod system_notice_repo;
pub use context_usage_repo::{AgentContextUsageRow, StoredContextUsage};
mod dismissal_notice_repo;
pub use derived_index::{
    check_integrity, repair_derived_indexes, DerivedIndex, IntegrityProblem, IntegrityReport,
    RepairAction, RepairReport,
};
mod desktop_repo;
mod diagnostics;
mod store_pool;
#[cfg(not(any(test, feature = "test-support")))]
use store_pool::StorePool;
/// The raw `SQLite` pool types: tests and `test-support` builds only, with
/// [`Store::write_pool`] / [`Store::read_pool`]. Release builds reach the
/// database through `Store` methods alone.
#[cfg(any(test, feature = "test-support"))]
pub use store_pool::{StorePool, StorePoolOptions};
mod delete_grace_repo;
pub use delete_grace_repo::DeleteGrace;
#[cfg(any(test, feature = "test-support"))]
mod cancel_point;
mod diffs_repo;
mod discussion_activity_repo;
mod discussion_agent_repo;
mod discussion_conversation_repo;
mod discussion_management_repo;
mod discussion_reaction_repo;
mod discussion_repo;
mod draft_repo;
mod event_repo;
mod event_subscription_repo;
mod executor_repo;
mod forge_budget_repo;
mod hook_job_repo;
mod hook_repo;
mod host_membership_repo;
mod idempotency_repo;
mod job_repo;
#[cfg(any(test, feature = "test-support"))]
mod job_test_clock;
#[cfg(any(test, feature = "test-support"))]
pub use job_test_clock::JobTestClock;
mod keyed_job_repo;
mod pr_refresh_job_repo;
pub use forge_budget_repo::{
    forge_pause_deadline_rfc3339, ForgeBudgetPolicy, ForgeBudgetStatus, ForgeGrant,
    ForgePauseChange, ForgeProbe, ForgeWaitingTake, FORGE_BUDGET_MAX_PAUSE, FORGE_BUDGET_MAX_WAIT,
    FORGE_PROBE_MAX_RESET,
};
pub use job_repo::{
    job_retry_delay, job_retry_delay_from, DueJob, JobResult, JobRun, JobSeed, JobState, JobStatus,
    DEFAULT_RETRY_BASE, JOB_DELAY_MAX, JOB_ERROR_MAX_BYTES, JOB_LEASE_SCOPE_PREFIX,
};
pub use keyed_job_repo::{
    JobCap, JobLeaseId, KeyedKind, KeyedKindSql, KeyedReconcile, KEYED_KINDS,
};
mod identity_transition_repo;
pub use idempotency_repo::{IdempotencyClaim, IdempotencyReservation, IDEMPOTENCY_CLAIM_TTL};
mod known_repo_repo;
mod mcp_events_repo;
pub use mcp_events_repo::{McpEventSubscriptionRow, MAX_SEEN_EVENT_IDS_PER_SUBSCRIPTION};
mod mcp_oauth_repo;
mod message_payload;
mod message_thumbnails;
mod metrics_repo;
mod node_invite_repo;
mod node_repo;
mod note_line_attribution_repo;
pub mod note_paging_cleanup;
mod note_repo;
pub use note_repo::{AtomicMetadataOutcome, AtomicMetadataPlan, MoveNoteAtomicOutcome};
mod note_search_repo;
mod note_version_repo;
mod note_write_connection;
mod note_write_lock;
pub use note_write_lock::{NoteWriteLock, NoteWriteTx};
mod orchestrator_only;
pub use orchestrator_only::OrchestratorOnly;
mod pr_monitor_job_repo;
mod pr_monitor_repo;
pub use intent_core::tenant_fence::TenantFence;
mod invite_nonce_repo;
mod presence_focus_repo;
mod principal_repo;
mod quota;
mod repository_authority_repo;
mod repository_lifecycle;
mod repository_selection_repo;
mod script_monitor_repo;
pub use script_monitor_repo::ScriptNotificationJob;
mod script_list_repo;
mod script_repo;
mod settings_repo;
mod storage_repo;
pub use storage_repo::DiskSpaceSampleRow;
mod sharing_projection;
mod stop_redelivery_repo;
mod subscription_agent_repo;
mod task_agent_link_repo;
mod task_event_repo;
pub use task_event_repo::{SharedTaskBaseline, TaskEventBaselines};
mod tenant_state;
pub use tenant_state::{TenantState, TenantStateMove};
mod home_move_repo;
mod home_rebuild_repo;
pub use home_move_repo::{HomeAutoStart, HomeMove, HomeMoveSwitch};
pub use home_rebuild_repo::HomeRebuild;
mod home_stop_repo;
mod tracked_changes_repo;
mod transfer_authorship;
mod transfer_repo;
mod usage_rate_repo;
mod usage_stats_repo;
mod workspace_context_repo;
mod workspace_git_root_repo;
mod workspace_home_repo;
pub use workspace_home_repo::{backup_warning_in, BACKUP_WARNING_AFTER};
mod lease_keeper;
mod lease_repo;
mod lease_write_guard;
#[cfg(any(test, feature = "test-support"))]
pub use lease_keeper::LeaseLoss;
pub use lease_keeper::{LeaseFence, LeaseKeeper};
mod lifecycle_leases;
pub use lease_write_guard::{inherit_lease_write_guards, LeaseWriteGuards};
#[cfg(any(test, feature = "test-support"))]
pub use lifecycle_leases::contended_lease_attempts_for_tests;
pub use lifecycle_leases::{
    LifecycleLease, AGENT_RETIREMENT_SCOPE, ARCHIVE_FENCE_SCOPE, LIFECYCLE_LEASE_TTL,
    SUB_AGENT_CREATE_SCOPE, WORKSPACE_DELETION_SCOPE, WORKSPACE_RETIREMENT_SCOPE,
};
mod workspace_mcp_repo;
mod workspace_repo;
mod workspace_ui_context_repo;
pub use lease_repo::Lease;

pub use repository_lifecycle::{
    RepositoryAcpCompatibilityEffect, RepositoryAcpCompatibilityOutcome,
    RepositoryAcpCompatibilityPersistence, RepositoryAcpCompatibilityResult,
    RepositoryAcpInitialization, RepositoryInitializationBinding, RepositoryInitializationClaim,
    RepositoryInitializationConfirmation, RepositoryInitializationObservation,
    RepositoryInitializationOutcome, RepositoryInitializationPersistence,
    RepositoryInitializationTicket, RepositoryLifecycleKey, RepositoryLifecycleMutationTicket,
    RepositoryLifecycleObserver, RepositoryPendingDeleteGuard,
};

pub use agent_flipped_completion_repo::AGENT_FLIPPED_COMPLETIONS_CAP;
pub use agent_queue_merge::{
    agent_queue_base, agent_queue_row_digest, lost_agent_queue_claims, merge_agent_queue,
    AgentQueueBase,
};
pub use agent_queue_repo::{AgentQueueRow, AgentQueueSync, QUEUE_ORDER_TAG_BITS};
pub(crate) use agent_repo::AgentUsageRow;
pub use agent_repo::{
    normalize_compound_model, project_user_message_index_metadata, AgentTurnEffort,
    AgentUsageCellRow, AttentionRequestState, ChildAgentCounts, MessageFtsMatch, MetadataEdit,
    MonitorMessageProvenance, PreparedMonitorMessage, PrunedToolField, PrunedToolPayload,
    ReplaceMessage, RetireIfIdleOutcome, ReviewContextEnrollment, ReviewContextEnrollmentIntent,
    ReviewContextOwnerKey, SessionMessageProjection, StaleInFlightAgentSession, UsageMessageOrigin,
    UserMessageIndexItem, UserMessageIndexPage, UserMessageIndexPageRequest, AGENT_RESUME_JOB_KIND,
    AGENT_RESUME_KEYED_KIND, ANTIGRAVITY_WORKSPACE_API_REF_PENDING_METADATA_KEY,
    CREATED_BY_PRINCIPAL_METADATA_KEY, DAEMON_OWNED_METADATA_KEYS, MANUAL_CHOICE_METADATA_KEY,
    PROJECTION_TEXT_BLOCK_CAP, PROVIDER_RETURN_METADATA_KEY,
};
pub use attachment_repo::{AttachmentIdempotencyBinding, AttachmentRecord};
pub use completion_watch_repo::{
    PersistedCompletionWatch, COMPLETION_CHILD_JOB_KIND, COMPLETION_CHILD_KEYED_KIND,
    COMPLETION_GROUP_JOB_KIND, COMPLETION_GROUP_KEYED_KIND, COMPLETION_WATCH_LEASE_SCOPE,
    DELEGATION_GROUP_LEASE_SCOPE,
};
pub use delegation_group_repo::PersistedDelegationGroup;
pub use diagnostics::DiagnosticStore;
pub use diffs_repo::NewDiff;
pub use discussion_activity_repo::DiscussionActivityReceipt;
pub use discussion_agent_repo::DiscussionDelivery;
pub use event_repo::{
    CommittedEvents, EventLink, EventQuery, EventSearchCursor, EventSearchPage, EventSearchRow,
    EventSeq, NewEvent, NoHandOff, TxEvents,
};
pub use event_subscription_repo::PersistedEventSubscription;
pub use executor_repo::ExecutorRevocation;
pub use hook_job_repo::{
    hook_job_schedule, HookColumn, HookPendingWakes, HookRunEnd, HookRunRecord,
    HOOK_JOB_FALLBACK_PERIOD, HOOK_JOB_KIND, HOOK_KEYED_KIND,
};
pub use hook_repo::ActiveHookMetadata;
pub use host_membership_repo::{
    HostInviteJoinOutcome, HostJoinCredential, HostMemberRemoval, HostMembersSnapshot,
    MirroredHostMember, MirroredMemberRow, OwnerQueuePermit,
};
pub use identity_transition_repo::IdentityWriteCheck;
pub use invite_nonce_repo::{InviteNonce, InviteNonceCaps};
pub use metrics_repo::{AgentMetricsRow, WorkspaceMetricsRow};
pub use node_invite_repo::{NodeInvite, NodeInviteRefusal, NodeInviteRevocation};
pub use note_search_repo::{NoteFtsCursor, NoteFtsMatch, NoteFtsOptions};
#[cfg(test)]
pub(crate) use note_version_repo::MAX_NOTE_VERSIONS;
pub use pr_monitor_job_repo::{
    legacy_github_pr_monitor_job_key, pr_monitor_job_key, qualified_pr_monitor_job_key,
    PR_MONITOR_JOB_KIND, PR_MONITOR_JOB_PERIOD, PR_MONITOR_KEYED_KIND,
};
pub use pr_monitor_repo::{
    pr_monitor_pause_error, MonitorQualificationOutcome, MonitorTargetProvenance,
    MonitorTargetUnresolvedReason, PersistedMonitorTarget, PrMonitorListEntry, PrMonitorPollUpdate,
    PrMonitorQueuedWakeRecord, PreparedMonitorWrite, QualifiedPrMonitor, WorkspacePrMonitorReads,
    PR_MONITOR_PAUSE_MARKER,
};
pub use pr_refresh_job_repo::{
    PR_REFRESH_JOB_KIND, PR_REFRESH_JOB_PERIOD, PR_REFRESH_KEYED_KIND, PR_REFRESH_RECONCILE_SPREAD,
};
pub use principal_repo::{
    ArchivedGuestSweep, CollaboratorAddOutcome, EffectiveWorkspaceMember, GuestCapFromSettings,
    InviteInsertOutcome, InviteJoinOutcome, WorkspaceAuthorFallback, WorkspaceGuestCount,
};
pub use quota::QuotaWrite;
pub use repository_authority_repo::{
    AuthorityRevision, RepositoryAuthoritySnapshot, RepositoryCredentialAuthority,
    RepositoryHostAuthoritySnapshot, RepositoryPrincipalAuthority, RepositoryWorkspaceAuthority,
    RepositoryWorkspaceAuthoritySnapshot, VersionedAuthority,
};
pub use repository_selection_repo::{
    RepositoryRootIncarnation, RepositorySelectionBinding, RepositorySelectionChange,
    RepositorySelectionPersistence, RepositorySelectionRevision, RepositorySelectionSnapshot,
    RepositorySelectionWriteOutcome, RepositorySelectionWriteResult, RepositoryStoredSelection,
};
pub use subscription_agent_repo::SubscriptionAgentProjection;
pub use tracked_changes_repo::{NewTrackedChange, TrackedChangeRow};
pub use transfer_repo::{AGENT_SESSION_PROMPT_COLUMNS, TRANSFER_TABLES};
pub use usage_rate_repo::{UsageRateDelta, UsageRateRow};
pub use usage_stats_repo::{LocalStamp, UsageStatsDelta, UsageStatsRow};
pub use workspace_repo::{
    PendingDelete, PullRequestLink, RepositoryWorkspaceDeleteDisposition,
    RepositoryWorkspaceDeleteOutcome, WorkspaceCheckoutReference, WorkspaceCheckoutReferences,
    WorkspaceContentClock,
};

/// Total retry window for the `SQLITE_BUSY` retry helpers (monorepo#1139).
const BUSY_RETRY_DEADLINE: Duration = Duration::from_secs(30);

/// True when an error message carries a SQLITE_BUSY-family result code.
/// sqlx formats `SQLite` errors as `(code: {extended_code}) …` where the code
/// is always the extended result code, so match the busy family explicitly:
/// 5 (`SQLITE_BUSY`), 261 (`SQLITE_BUSY_RECOVERY`), 517 (`SQLITE_BUSY_SNAPSHOT`),
/// 773 (`SQLITE_BUSY_TIMEOUT`). A bare `code: 5` substring would false-positive
/// on unrelated 5xx codes (e.g. 516 `SQLITE_ABORT_ROLLBACK`) and miss the
/// extended busy variants.
fn is_busy_message(msg: &str) -> bool {
    ["(code: 5)", "(code: 261)", "(code: 517)", "(code: 773)"]
        .iter()
        .any(|code| msg.contains(code))
}

/// sqlx's `Display` for [`sqlx::Error::PoolTimedOut`] — the only text the
/// retry helpers can classify on, since every repository flattens pool
/// failures into `Error::Internal(String)` via `format!("… failed: {e}")`.
/// Kept as a shared constant so the classifier and its tests cannot drift
/// from each other.
const POOL_TIMED_OUT_MESSAGE: &str = "pool timed out while waiting for an open connection";

/// True when an error message reports a `PoolTimedOut` from `pool.acquire()`
/// / `pool.begin()`. On the single-connection write pool this means another
/// in-process writer held the connection for the whole acquire window
/// (`WRITE_ACQUIRE_TIMEOUT`) — a saturation signal, not a defect in the
/// statement being run (intent-hq/intent#5511). `PoolClosed` ("attempted to
/// acquire a connection on a closed pool") deliberately does not match: it
/// means the store is shutting down and a retry can never succeed.
fn is_pool_timeout_message(msg: &str) -> bool {
    msg.contains(POOL_TIMED_OUT_MESSAGE)
}

/// True when an error is a transient contention signal worth retrying:
/// `SQLITE_BUSY`-family ([`is_busy_message`]) or a pool acquire timeout
/// ([`is_pool_timeout_message`]).
fn is_transient_message(msg: &str) -> bool {
    is_busy_message(msg) || is_pool_timeout_message(msg)
}

/// True when `error` reports store saturation (no pool connection came free,
/// or `SQLITE_BUSY`) rather than a fault in the rows. Callers use it to skip
/// per-row fallbacks that would only add more waits on the same pool.
#[must_use]
pub fn is_store_saturation(error: &Error) -> bool {
    match error {
        Error::StoreBusy(_) => true,
        Error::Internal(msg) => is_transient_message(msg),
        _ => false,
    }
}

#[cfg(test)]
tokio::task_local! {
    /// Test-only observer: counts the pool acquire timeouts [`with_busy_retry`]
    /// sees on the current task, whether or not they are retried. Scoped per
    /// task so a test can prove the exact operation it wraps really hit
    /// `PoolTimedOut` (see `append_agent_message_survives_write_pool_acquire_timeout`)
    /// without a global counter that other parallel tests could bump.
    pub(crate) static POOL_TIMEOUT_OBSERVER: std::sync::Arc<std::sync::atomic::AtomicUsize>;
}

/// Shared transient-error retry loop backing [`with_write_txn_retry`] and
/// [`with_read_retry`]. Executes the given async closure, retrying only when
/// the error is transient contention (`Error::Internal` whose message
/// carries a busy-family result code or a pool acquire timeout, see
/// [`is_transient_message`]). Backoff is
/// jittered exponential: ~50ms base doubling per attempt (±25% jitter), with
/// each sleep capped at 5s and clamped to the remaining `deadline` so the
/// loop degrades to steady polling until `deadline` is exhausted, at which
/// point the last error is returned. Non-transient errors are returned
/// immediately.
async fn with_busy_retry<F, Fut, T>(f: F, deadline: Duration) -> Result<T>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    const BASE_DELAY_MS: u64 = 50;
    const MAX_DELAY_MS: u64 = 5_000;

    let start = std::time::Instant::now();
    let mut attempt: u32 = 0;
    loop {
        match f().await {
            Ok(result) => return Ok(result),
            Err(e) => {
                #[cfg(test)]
                if matches!(&e, Error::Internal(msg) if is_pool_timeout_message(msg)) {
                    let _ = POOL_TIMEOUT_OBSERVER
                        .try_with(|seen| seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst));
                }
                // Only retry on transient contention: SQLITE_BUSY-family
                // (database is locked) or a pool acquire timeout.
                let transient = matches!(&e, Error::Internal(msg) if is_transient_message(msg));
                if !transient || start.elapsed() >= deadline {
                    return Err(e);
                }
                // Waiter-side attribution for single-writer saturation
                // (intent-hq/intent#7070): the message carries the waiting
                // operation's context. Error path only, so no hot-path cost.
                if let Error::Internal(msg) = &e {
                    if is_pool_timeout_message(msg) {
                        tracing::warn!(
                            error = %msg,
                            attempt,
                            waited_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX),
                            "store pool acquire timed out; retrying"
                        );
                    }
                }

                // Exponential backoff with symmetric ±25% jitter: 50ms,
                // 100ms, 200ms, ..., capped at MAX_DELAY_MS per sleep and
                // clamped to the remaining deadline.
                let delay_ms = (BASE_DELAY_MS << attempt.min(16)).min(MAX_DELAY_MS);
                let jitter_ms = delay_ms / 4; // ±25% jitter
                let jittered_delay = (delay_ms - jitter_ms
                    + rand::random::<u64>() % (2 * jitter_ms + 1))
                    .min(MAX_DELAY_MS);
                let remaining = deadline.saturating_sub(start.elapsed());
                let sleep = Duration::from_millis(jittered_delay).min(remaining);
                tokio::time::sleep(sleep).await;
                attempt += 1;
            }
        }
    }
}

/// Retry helper for write transactions that may hit `SQLITE_BUSY` during lock upgrade
/// (STAB-7) or a write-pool acquire timeout (intent-hq/intent#5511). Executes the
/// given async transaction closure via the shared [`with_busy_retry`] loop
/// (~30s total window, monorepo#1139). Returns the result on success or the
/// last error after the retry window is exhausted.
///
/// Use this for any write transaction that uses .`begin()` (DEFERRED mode) to eliminate
/// the intermittent "database is locked" (code 5) failures that occur when multiple
/// transactions try to upgrade from shared to exclusive lock simultaneously, and the
/// "pool timed out while waiting for an open connection" failures that occur when
/// another in-process writer holds the single write connection for a full acquire
/// window (`WRITE_ACQUIRE_TIMEOUT`, 10s) — brief store saturation absorbed by the
/// ~30s window (roughly three acquire attempts) instead of failing the caller's
/// turn terminally.
async fn with_write_txn_retry<F, Fut, T>(f: F) -> Result<T>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let res = with_busy_retry(f, BUSY_RETRY_DEADLINE).await;
    #[cfg(any(test, feature = "test-support"))]
    crate::cancel_point::mark("store.write_txn.after").await;
    res
}

/// Retry helper for single-shot idempotent reads that may hit transient
/// `SQLITE_BUSY` under heavy write load (monorepo#1139: "get note failed:
/// ... (code: 5) database is locked" surfaced to a production client).
/// Same shared [`with_busy_retry`] loop as [`with_write_txn_retry`]:
/// retries only busy-family / pool-acquire-timeout errors, jittered
/// exponential backoff, ~30s total window, last error surfaced.
async fn with_read_retry<F, Fut, T>(f: F) -> Result<T>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    with_busy_retry(f, BUSY_RETRY_DEADLINE).await
}

/// Roll back the transaction open on `conn` after a failed statement or
/// COMMIT (monorepo#680). If the ROLLBACK itself fails, detach the
/// connection from the pool and close it so a potentially poisoned handle
/// (open transaction + write lock on the sole write-pool connection,
/// `max_connections=1`) is never reused — the pool opens a fresh
/// replacement on demand.
///
/// Takes the connection by value: the transaction is over either way, and
/// the detach path consumes it. Emits a `tracing::warn!` when the
/// detach+close path fires so the poisoned-connection event is observable
/// in logs (monorepo#711). Implementation detail of
/// [`commit_with_rollback_guard`] — call that instead (monorepo#716).
async fn rollback_or_poison(mut conn: sqlx::pool::PoolConnection<sqlx::Sqlite>) {
    use sqlx::Connection;
    if let Err(rollback_err) = sqlx::query("ROLLBACK").execute(&mut *conn).await {
        match conn.detach().close().await {
            Ok(()) => tracing::warn!(
                rollback_error = %rollback_err,
                "ROLLBACK failed; detached and closed the potentially poisoned write-pool connection"
            ),
            Err(close_err) => tracing::warn!(
                rollback_error = %rollback_err,
                close_error = %close_err,
                "ROLLBACK failed; detached the potentially poisoned write-pool connection but close also failed"
            ),
        }
    }
}

/// Finish the raw `BEGIN IMMEDIATE` transaction open on `conn` given the
/// result of the transaction body — the single entry point for both the
/// commit and rollback paths (monorepo#716):
///
/// - `Ok(v)`: COMMIT, guarding against a failed COMMIT (monorepo#638 /
///   #657 / #670) — a failed COMMIT can leave the transaction open on the
///   pooled connection, so roll back explicitly so the connection is not
///   returned to the pool still holding the write lock (with detach+close
///   on a failed ROLLBACK, via [`rollback_or_poison`]), and return
///   `Error::Internal` with the message `"{context}: {commit error}"`.
/// - `Err(body_err)`: roll back the failed body via [`rollback_or_poison`]
///   (monorepo#680) and return the original `body_err`.
///
/// Takes the connection by value: COMMIT/ROLLBACK is the last statement of
/// the transaction either way, and the rollback path consumes it.
pub(crate) async fn commit_with_rollback_guard<T>(
    mut conn: sqlx::pool::PoolConnection<sqlx::Sqlite>,
    body_result: Result<T>,
    context: &str,
) -> Result<T> {
    // Not a wrapper over `commit_with_rollback_guard_holding`: every SQLite
    // write awaits this, and a nested future would grow every write's poll
    // frame (the workspace.create stack budget, `tests/workspace_create_stack.rs`).
    match body_result {
        Ok(v) => {
            if let Err(e) = sqlx::query("COMMIT").execute(&mut *conn).await {
                rollback_or_poison(conn).await;
                return Err(Error::Internal(format!("{context}: {e}")));
            }
            Ok(v)
        }
        Err(e) => {
            rollback_or_poison(conn).await;
            Err(e)
        }
    }
}

/// [`commit_with_rollback_guard`], returning the connection after a
/// successful COMMIT so the caller still holds the write connection (and so
/// the next writer waits) while it finishes the commit's follow-up, as
/// [`event_repo::SqliteEventTx`] does to hand its events off in seq order.
pub(crate) async fn commit_with_rollback_guard_holding<T>(
    mut conn: sqlx::pool::PoolConnection<sqlx::Sqlite>,
    body_result: Result<T>,
    context: &str,
) -> Result<(T, sqlx::pool::PoolConnection<sqlx::Sqlite>)> {
    match body_result {
        Ok(v) => {
            if let Err(e) = sqlx::query("COMMIT").execute(&mut *conn).await {
                rollback_or_poison(conn).await;
                return Err(Error::Internal(format!("{context}: {e}")));
            }
            Ok((v, conn))
        }
        Err(e) => {
            rollback_or_poison(conn).await;
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests;

/// Embedded schema migrations (§9.4).
///
/// **Adding workspace state? Transfer checklist.** A migration that adds a
/// table or column does not automatically ride the workspace-transfer
/// archive: tables must be listed in [`transfer_repo::TRANSFER_TABLES`] (with
/// a workspace-scoping predicate) or [`transfer_repo::TRANSFER_EXCLUDED_TABLES`]
/// (with a rationale) — schema-parity tests in `transfer_repo` fail until the
/// decision is made explicit. Machine-local column values (absolute paths,
/// client ids, daemon-local ids) need import-side rewriting in
/// `intent-svc-transfer/src/transfer_import.rs`. Remember non-DB state too: the
/// assets dir and git bundle are exported separately, and runtime state
/// (hooks, PR monitors, agent queues) is rehydrated from imported rows on the
/// target.
///
/// `sqlx::migrate!` embeds `migrations/` at compile time. `build.rs` makes
/// the directory a tracked input (see [`MIGRATIONS_DIGEST`]), so cargo and
/// the CI compile cache (sccache) rebuild on any add, rename or edit of a
/// migration; `tests/embedded_migrations.rs` fails on a stale build.
static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!();

/// Digest of the migration file names and contents, computed by `build.rs`.
/// Reading it with `env!` records an `env-dep` line in this crate's dep-info,
/// which cargo and sccache both hash. sccache otherwise keys on the contents
/// of the embedded files but not their names, so a rename or renumber alone
/// was served the previous build (intentd#3861 renumbered 0203 to 0204 and
/// got the old, duplicated embedding back).
const MIGRATIONS_DIGEST: &str = env!("INTENT_STORE_MIGRATIONS_DIGEST");
const _: () = assert!(!MIGRATIONS_DIGEST.is_empty());

/// The `SQLite` migrations embedded in this build, for
/// `tests/embedded_migrations.rs`, which checks them against the files.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
#[must_use]
pub fn embedded_migrator() -> &'static sqlx::migrate::Migrator {
    &MIGRATOR
}

/// Persistence handle: the one storage API the rest of the daemon uses.
/// Cheaply cloneable. Every method dispatches to the backend the handle was
/// opened with; today that is always [`SqliteStore`].
#[derive(Clone)]
pub struct Store {
    backend: Backend,
}

#[derive(Clone)]
enum Backend {
    Sqlite(SqliteStore),
    /// Boxed so the feature does not grow every `Store` (and every future
    /// and `Services` clone holding one) to the larger `PgStore`.
    #[cfg(feature = "postgres")]
    Postgres(Box<postgres::PgStore>),
}

impl Store {
    fn from_sqlite(store: SqliteStore) -> Self {
        Self {
            backend: Backend::Sqlite(store),
        }
    }
}

impl Store {
    /// Monotonic primary-process authorization epoch bumped synchronously
    /// after every `SQLite` commit that changes host role, principal/credential
    /// authority, workspace lifecycle/membership, or script purpose/archive.
    ///
    /// Returns `None` on Postgres because replica daemons can commit
    /// authorization mutations (e.g. `workspace.members.setRole`) directly
    /// against the shared database without incrementing this process's counter;
    /// callers skip cross-event caching and rely on the single-SELECT
    /// [`Self::event_delivery_access`] query instead.
    #[must_use]
    pub fn auth_epoch(&self) -> Option<u64> {
        match &self.backend {
            Backend::Sqlite(store) => Some(store.auth_epoch()),
            #[cfg(feature = "postgres")]
            Backend::Postgres(_) => None,
        }
    }

    /// The tenant whose writes guard a lease kept on this store
    /// (`lease_write_guard`); `None` on `SQLite`.
    pub(crate) fn lease_guard_tenant(&self) -> Option<String> {
        match &self.backend {
            Backend::Sqlite(_) => None,
            #[cfg(feature = "postgres")]
            Backend::Postgres(store) => Some(store.tenant().to_owned()),
        }
    }

    /// This store for request writes: a Postgres handle with the request
    /// write role (`postgres::WriteRole::Request`) sharing this one's process-local
    /// gates (its claim included), for an owner process's RPC path. While
    /// this process holds a claim its writes still compare the owner, so
    /// they stop at a takeover; owner-only writes refuse it. Taken from a
    /// store that never claimed, it is not an admin escape hatch: in a
    /// process with no claim it skips the owner comparison, so it writes to
    /// a tenant another process owns. On `SQLite` (one daemon per database)
    /// it is this store.
    #[must_use]
    pub fn request_writer(&self) -> Self {
        match &self.backend {
            Backend::Sqlite(_) => self.clone(),
            #[cfg(feature = "postgres")]
            Backend::Postgres(store) => Self {
                backend: Backend::Postgres(Box::new(store.with_role(postgres::WriteRole::Request))),
            },
        }
    }

    /// Test-only: take an owner-only write transaction (`begin_owner_write`)
    /// and roll it back. `Ok` on `SQLite`.
    ///
    /// # Errors
    /// `Error::NotOwner` on a request handle or where an owner write is
    /// fenced; otherwise as any write.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    #[cfg_attr(
        not(feature = "postgres"),
        expect(clippy::unused_async, reason = "SQLite: always the owner")
    )]
    pub async fn probe_owner_write(&self) -> Result<()> {
        match &self.backend {
            Backend::Sqlite(_) => Ok(()),
            #[cfg(feature = "postgres")]
            Backend::Postgres(store) => postgres::boxed_call(|| store.probe_owner_write()).await,
        }
    }

    /// Test-only: drain any in-flight `SQLite` write-worker command (for
    /// example a `COMMIT` or `ROLLBACK` queued right before a cancelled future
    /// was dropped) so subsequent reads observe a single consistent snapshot.
    /// No-op on Postgres.
    ///
    /// # Errors
    /// Returns `Error::Internal` if the write-pool probe fails.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn quiesce_writes_for_tests(&self) -> Result<()> {
        match &self.backend {
            Backend::Sqlite(sqlite) => {
                sqlx::query("SELECT 1")
                    .execute(sqlite.write_pool())
                    .await
                    .map_err(|e| Error::Internal(format!("quiesce writes failed: {e}")))?;
                Ok(())
            }
            #[cfg(feature = "postgres")]
            Backend::Postgres(_) => Ok(()),
        }
    }

    /// The fence of this process's current claim on the store's tenant:
    /// `None` on `SQLite` (no lease) and on a Postgres store whose process
    /// never claimed the tenant. See [`TenantFence`].
    #[must_use]
    pub fn tenant_fence(&self) -> Option<TenantFence> {
        match &self.backend {
            Backend::Sqlite(_) => None,
            #[cfg(feature = "postgres")]
            Backend::Postgres(store) => store.tenant_fence(),
        }
    }

    /// Whether `error` is the refusal of this process's own fired fence
    /// ([`TenantFence::refused`]): expected once the process stopped serving
    /// the tenant, so log it quietly and do not retry. Always `false` on
    /// `SQLite`.
    #[must_use]
    pub fn refused_by_own_fence(&self, error: &Error) -> bool {
        self.tenant_fence()
            .is_some_and(|fence| fence.refused(error))
    }
}

impl Store {
    /// The `SQLite` backend behind this handle, for in-crate tests that
    /// reach its process-local state.
    #[cfg(test)]
    pub(crate) fn sqlite(&self) -> &SqliteStore {
        match &self.backend {
            Backend::Sqlite(store) => store,
            #[cfg(feature = "postgres")]
            Backend::Postgres(_) => postgres::unported_panic("SQLite-only internals"),
        }
    }
}

/// In-crate tests reach `SQLite` internals (pools, fields, private helpers)
/// through the handle they opened.
#[cfg(test)]
impl Store {
    pub(crate) fn sqlite_mut(&mut self) -> &mut SqliteStore {
        match &mut self.backend {
            Backend::Sqlite(store) => store,
            #[cfg(feature = "postgres")]
            Backend::Postgres(_) => postgres::unported_panic("SQLite-only internals"),
        }
    }
}

/// SQLite-backed persistence handle. Cheaply cloneable (the pools are `Arc`-ed).
///
/// Holds two pools over the same DB file: a single-connection **write pool**
/// (`max_connections=1`) to serialize all mutations and eliminate in-process
/// writer-vs-writer `busy_timeout` contention, and a **read pool** (32 connections)
/// for concurrent read (SELECT) queries, enforced with `PRAGMA query_only`.
/// See `connect_write` / `connect_read` for the pool configurations.
/// Process-local atomic flags/counters shared across clones of a `SqliteStore`
/// behind a single `Arc` so adding counters does not grow `size_of::<Store>()`.
#[derive(Debug, Default)]
pub(crate) struct SqliteProcessFlags {
    pub(crate) task_events_enabled: std::sync::atomic::AtomicBool,
    pub(crate) auth_epoch: std::sync::atomic::AtomicU64,
}

#[derive(Clone)]
pub(crate) struct SqliteStore {
    // Also retained by connection options and SQLite handles; see retain_owner.
    _daemon_owner: Option<std::sync::Arc<daemon_ownership::DaemonOwnership>>,
    write_pool: StorePool,
    read_pool: StorePool,
    repository_lifecycle: std::sync::Arc<repository_lifecycle::LifecycleDomain>,
    /// Process-local `displayed` overlay of the browser tab registry; see
    /// `browser_tab_repo::DisplayedOverlay`.
    browser_tab_displayed: browser_tab_repo::DisplayedOverlay,
    desktop_writes: desktop_repo::DesktopWrites,
    #[cfg(test)]
    desktop_delete_barrier:
        std::sync::Arc<std::sync::Mutex<Option<std::sync::Arc<intentd_test_support::PausePoint>>>>,
    task_event_baselines: std::sync::Arc<TaskEventBaselines>,
    process_flags: std::sync::Arc<SqliteProcessFlags>,
    /// Per-note content-write locks; see `note_write_lock`.
    note_write_lanes: std::sync::Arc<note_write_lock::NoteWriteLanes>,
    /// This process's leases; see `lease_repo`.
    leases: lease_repo::LocalLeases,
    #[cfg(test)]
    export_author_barrier:
        std::sync::Arc<std::sync::Mutex<Option<std::sync::Arc<intentd_test_support::PausePoint>>>>,
}

/// Exclusive database ownership prepared without opening `SQLite`.
/// Dropping this before open releases the lock; after open every pool retains it.
pub struct PreparedDaemonStore {
    physical: std::path::PathBuf,
    owner: std::sync::Arc<daemon_ownership::DaemonOwnership>,
}

impl PreparedDaemonStore {
    /// Open/migrate without converting unopened notes.
    ///
    /// # Errors
    /// Returns initialization errors, preserving the database ownership guard.
    pub async fn open(self) -> Result<Store> {
        self.open_observed(None).await
    }

    /// [`Self::open`], naming the slow preparing steps (leftover WAL replay,
    /// pending migrations) on `startup` while they run.
    ///
    /// # Errors
    /// Returns initialization errors, preserving the database ownership guard.
    pub async fn open_observed(
        self,
        startup: Option<intent_core::startup::StartupStatus>,
    ) -> Result<Store> {
        // SQLite initialization callbacks retain ownership even if this caller
        // disappears, matching open_for_daemon's existing cancellation guarantee.
        intent_core::spawn_detached(crate::SqliteStore::finish_owned_startup(
            self.physical,
            self.owner,
            startup,
        ))
        .await
        .map_err(|e| Error::Internal(format!("daemon database initialization task failed: {e}")))?
        .map(Store::from_sqlite)
    }
}

impl Store {
    /// Open (creating if needed) the database at `db_path` and run migrations.
    /// Builds two pools: a single-connection write pool and a 32-connection read pool.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database cannot be opened or created, a migration fails, or the migration ledger records a version newer than this build (downgrade).
    pub async fn open(db_path: &Path) -> Result<Self> {
        crate::SqliteStore::open(db_path)
            .await
            .map(Self::from_sqlite)
    }

    /// Open an isolated, migrated in-memory `SQLite` database for tests that do
    /// not exercise on-disk WAL or fsync behavior.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the in-memory database cannot be opened or
    /// migrations fail.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn open_in_memory() -> Result<Self> {
        crate::SqliteStore::open_in_memory()
            .await
            .map(Self::from_sqlite)
    }

    /// Open for exclusive daemon startup, sweeping dead-turn payloads before
    /// returning a usable Store. Ownership survives every Store/pool clone and
    /// checked-out or detached connection, including pending `SQLite` worker work.
    /// Close and drop all handles to release it; closed pool options still retain it.
    /// Ordinary opens never perform this sweep. The lock file must not be removed.
    ///
    /// # Errors
    /// Returns an error if another daemon owns this database, locking is unsupported,
    /// or opening/migrating/sweeping the database fails.
    pub async fn open_for_daemon(db_path: &Path) -> Result<Self> {
        Self::prepare_for_daemon(db_path)?.open().await
    }

    /// Acquire database ownership before exposing startup listeners.
    ///
    /// # Errors
    /// Refuses aliases, unsupported locking, and a competing daemon owner.
    pub fn prepare_for_daemon(db_path: &Path) -> Result<PreparedDaemonStore> {
        crate::SqliteStore::prepare_for_daemon(db_path)
    }

    /// Borrow the write pool (single connection, for INSERT/UPDATE/DELETE/BEGIN).
    ///
    /// Tests and `test-support` builds only: release builds reach the database
    /// through `Store` methods alone. `SQLite`-only; Postgres panics.
    /// Acquisition and queries retain ownership throughout initialization.
    /// The facade exposes read-only settings, not a raw pool or mutable options.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn write_pool(&self) -> &StorePool {
        sqlite_only!(panic "write_pool", self, backend => backend.write_pool())
    }

    /// Borrow the read pool (32 connections, intended for read/SELECT queries).
    /// The test-only, ownership and exported-options boundary is the same as
    /// [`Self::write_pool`].
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn read_pool(&self) -> &StorePool {
        sqlite_only!(panic "read_pool", self, backend => backend.read_pool())
    }

    /// Spawn a background task that runs PRAGMA `wal_checkpoint(PASSIVE)` every
    /// ~60s and forces a `wal_checkpoint(TRUNCATE)` once the WAL passes ~64 MiB,
    /// so overlapping readers cannot keep the WAL from rewinding
    /// (intent-hq/intent#10613). Returns a handle that can be aborted to stop the task.
    ///
    /// Call this after `open()` in the daemon composition root; the task will run
    /// every ~60s until the returned handle is dropped or aborted.
    #[must_use]
    pub fn spawn_periodic_wal_checkpoint(&self) -> tokio::task::JoinHandle<()> {
        sqlite_only!(panic "spawn_periodic_wal_checkpoint", self, backend => backend.spawn_periodic_wal_checkpoint())
    }

    /// Number of pages on the database freelist (`PRAGMA freelist_count`):
    /// pages emptied by deletes that have not yet been reclaimed. On an
    /// incremental-auto-vacuum database these are the pages
    /// [`Self::incremental_vacuum_chunk`] can release back to the filesystem.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn freelist_count(&self) -> Result<i64> {
        sqlite_only!("freelist_count", self, backend => backend.freelist_count().await)
    }

    /// One-time activation of incremental auto-vacuum on a legacy database
    /// (monorepo#720 finding 1). New databases are created with
    /// `auto_vacuum = INCREMENTAL` (see [`connect_write`]), but on a database
    /// created before that pragma existed the mode stays NONE until a full
    /// `VACUUM` rebuilds the file. This method checks `PRAGMA auto_vacuum`;
    /// when it reports NONE it sets `auto_vacuum = INCREMENTAL` and runs
    /// `VACUUM` on one write connection so the incremental mode takes effect and
    /// [`Self::incremental_vacuum_chunk`] can release freelist pages from then on.
    ///
    /// Intended to run once during daemon startup, after [`Store::open`] and
    /// before any listener serves: at that point the single write connection
    /// has no open transaction (a `VACUUM` requirement) and no client is
    /// blocked by the rebuild. Callers should treat a failure as non-fatal —
    /// the daemon runs exactly as before, it just cannot return freelist
    /// pages to the filesystem.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn activate_incremental_vacuum(&self) -> Result<AutoVacuumActivation> {
        sqlite_only!("activate_incremental_vacuum", self, backend => backend.activate_incremental_vacuum().await)
    }

    /// Database page size in bytes (`PRAGMA page_size`), read on the read
    /// pool so it never queues behind the writer. Used to express freelist
    /// backlogs in bytes.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn page_size(&self) -> Result<i64> {
        sqlite_only!("page_size", self, backend => backend.page_size().await)
    }

    /// One bounded `PRAGMA incremental_vacuum(N)` step, run with the
    /// freelist reads on a single acquired write connection (one pool
    /// acquisition per chunk), which is returned to the pool before this
    /// method returns so queued writers can run between chunks. Only
    /// effective when the database has `auto_vacuum = INCREMENTAL` (a no-op
    /// otherwise — see [`connect_write`] for the activation story).
    ///
    /// `max_pages` is clamped to `1..=i32::MAX`: `SQLite` reads `N <= 0` (and
    /// an `N` that does not fit an `i32`) as "release the whole freelist",
    /// which on a large database holds the single-connection write pool for
    /// hours. Even a bounded `N` does not bound the hold — the per-page cost
    /// grows with the database (4–7 ms/page on a 33 GB file,
    /// intent-hq/intent#7448) — so periodic callers size `N` from the
    /// measured `elapsed` (see `intent_services::retention`).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the acquisition or any statement fails.
    pub async fn incremental_vacuum_chunk(&self, max_pages: u32) -> Result<VacuumChunk> {
        sqlite_only!("incremental_vacuum_chunk", self, backend => backend.incremental_vacuum_chunk(max_pages).await)
    }

    /// Run `PRAGMA optimize` on the write connection. Cheap when called
    /// repeatedly (`SQLite` only re-analyzes tables whose content changed
    /// enough to matter); intended to run periodically after retention
    /// sweeps so the query planner statistics track the shrinking event
    /// table. See <https://sqlite.org/pragma.html#pragma_optimize>.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn optimize(&self) -> Result<()> {
        sqlite_only!("optimize", self, backend => backend.optimize().await)
    }

    /// Close both pools gracefully, checkpointing the WAL and freeing resources.
    /// Call this during daemon shutdown to checkpoint the WAL and close the pools.
    /// This ensures WAL changes are visible to subsequent daemon instances
    /// (regression: persisted settings must survive app relaunches in sidecar mode).
    pub async fn close(&self) {
        dispatch!(self, backend => backend.close().await);
    }

    /// Compare the migrations embedded in the binary against the versions
    /// recorded as applied in `_sqlx_migrations`, for `intentd doctor` (§5.7).
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the database operation fails.
    pub async fn migration_status(&self) -> Result<MigrationStatus> {
        dispatch!(self, backend => backend.migration_status().await)
    }
}

impl crate::SqliteStore {
    pub(crate) fn auth_epoch(&self) -> u64 {
        self.process_flags
            .auth_epoch
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn bump_auth_epoch(&self) {
        self.process_flags
            .auth_epoch
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    pub async fn open(db_path: &Path) -> Result<Self> {
        Self::open_with_owner(db_path, None, None).await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn open_in_memory() -> Result<Self> {
        let opts = SqliteConnectOptions::new()
            .in_memory(true)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .idle_timeout(None)
            .max_lifetime(None)
            .acquire_timeout(WRITE_ACQUIRE_TIMEOUT)
            .connect_with(opts)
            .await
            .map_err(|e| Error::Internal(format!("failed to open in-memory store: {e}")))?;
        MIGRATOR
            .run(&pool)
            .await
            .map_err(|e| Error::Internal(format!("migrations failed: {e}")))?;
        Ok(Self {
            repository_lifecycle: repository_lifecycle::in_memory_domain(),
            task_event_baselines: std::sync::Arc::default(),
            process_flags: std::sync::Arc::default(),
            note_write_lanes: std::sync::Arc::default(),
            leases: crate::lease_repo::LocalLeases::default(),
            write_pool: StorePool::new(pool.clone(), false).for_writes(),
            read_pool: StorePool::new(pool, false),
            _daemon_owner: None,
            browser_tab_displayed: browser_tab_repo::DisplayedOverlay::default(),
            desktop_writes: desktop_repo::DesktopWrites::default(),
            #[cfg(test)]
            desktop_delete_barrier: std::sync::Arc::default(),
            #[cfg(test)]
            export_author_barrier: std::sync::Arc::default(),
        })
    }

    async fn open_with_owner(
        db_path: &Path,
        owner: Option<std::sync::Arc<daemon_ownership::DaemonOwnership>>,
        startup: Option<intent_core::startup::StartupStatus>,
    ) -> Result<Self> {
        #[cfg(windows)]
        if sqlite_file(db_path)
            .as_os_str()
            .to_string_lossy()
            .starts_with(r"\\")
        {
            tracing::warn!(
                path = %db_path.display(),
                "SQLite opens the database on a path starting with \\\\, so it uses its \
                 network-share locking, which can leave WAL read locks behind and pin the WAL \
                 (intent-hq/intent#10613); a shorter plain data directory path avoids this"
            );
        }
        let wal_replay = replay_leftover_wal(db_path, owner.clone(), startup.as_ref()).await;
        let write_pool = match &owner {
            Some(_) => connect_write_owned(db_path, WRITE_ACQUIRE_TIMEOUT, owner.clone()).await?,
            None => connect_write_with_acquire_timeout(db_path, WRITE_ACQUIRE_TIMEOUT).await?,
        };
        let repository_lifecycle = repository_lifecycle::domain_for(db_path)?;
        let mut lifecycle = repository_lifecycle.write().await?;
        lifecycle.begin(&[RepositoryLifecycleKey::Database])?;
        let read_pool = match &owner {
            Some(_) => connect_read_owned(db_path, owner.clone()).await?,
            None => connect_read(db_path).await?,
        };
        if let Some(conn) = wal_replay {
            use sqlx::Connection;
            if let Err(error) = conn.close().await {
                tracing::warn!(%error, "closing the WAL replay connection failed");
            }
        }
        let pending = pending_migrations(&write_pool).await;
        let started = std::time::Instant::now();
        if pending > 0 {
            tracing::info!(pending, "applying pending database migrations");
            enter_preparing_step(
                startup.as_ref(),
                intent_core::startup::PreparingStep::MigratingDatabase,
            )
            .await;
        }
        // Run migrations on the write pool (migrations are write operations).
        let migrated = MIGRATOR.run(&write_pool).await;
        if pending > 0 {
            if let Some(status) = &startup {
                status.preparing_step(None);
            }
            tracing::info!(
                pending,
                ok = migrated.is_ok(),
                elapsed_ms = elapsed_ms(started),
                "finished applying database migrations"
            );
        }
        migrated.map_err(|e| match e {
            sqlx::migrate::MigrateError::VersionMissing(version) => Error::Internal(format!(
                "database schema is newer than this intentd build (found applied \
                 migration {version} not known to this build); downgrades are \
                 unsupported — upgrade intentd to the version that created this database"
            )),
            _ => Error::Internal(format!("migrations failed: {e}")),
        })?;
        lifecycle.settle_after_retirement().await?;
        Ok(Self {
            repository_lifecycle,
            task_event_baselines: std::sync::Arc::default(),
            process_flags: std::sync::Arc::default(),
            note_write_lanes: std::sync::Arc::default(),
            leases: crate::lease_repo::LocalLeases::default(),
            write_pool: StorePool::new(write_pool, owner.is_some()).for_writes(),
            read_pool: StorePool::new(read_pool, owner.is_some()),
            _daemon_owner: owner,
            browser_tab_displayed: browser_tab_repo::DisplayedOverlay::default(),
            desktop_writes: desktop_repo::DesktopWrites::default(),
            #[cfg(test)]
            desktop_delete_barrier: std::sync::Arc::default(),
            #[cfg(test)]
            export_author_barrier: std::sync::Arc::default(),
        })
    }

    pub fn prepare_for_daemon(db_path: &Path) -> Result<PreparedDaemonStore> {
        // Resolve symlinks (including parent aliases for a new DB) before deriving
        // the lock path, so different config paths cannot acquire different locks.
        // exists() follows symlinks: a dangling final alias would otherwise get
        // a different lock name before and after SQLite creates its target.
        if std::fs::symlink_metadata(db_path).is_ok_and(|m| m.file_type().is_symlink())
            && !db_path.exists()
        {
            return Err(Error::Internal(
                "daemon database path is a dangling symlink".into(),
            ));
        }
        let physical = if db_path.exists() {
            intent_core::canonicalize(db_path)
        } else {
            let parent = db_path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            intent_core::canonicalize(parent)
                .map(|parent| parent.join(db_path.file_name().unwrap_or_default()))
        }
        .map_err(|e| Error::Internal(format!("resolve daemon database path: {e}")))?;
        let mut lock_path = physical.as_os_str().to_os_string();
        lock_path.push(".daemon.lock");
        let owner = daemon_ownership::DaemonOwnership::acquire(Path::new(&lock_path))?;
        Ok(PreparedDaemonStore {
            physical,
            owner: std::sync::Arc::new(owner),
        })
    }

    async fn finish_owned_startup(
        physical: std::path::PathBuf,
        owner: std::sync::Arc<daemon_ownership::DaemonOwnership>,
        startup: Option<intent_core::startup::StartupStatus>,
    ) -> Result<Self> {
        let store = Self::open_with_owner(&physical, Some(owner), startup).await?;
        // No Store has escaped this constructor yet, and the OS lock excludes
        // competing daemon startups. The delete trigger rebalances byte counts.
        let reaped = sqlx::query(ORPHANED_PAYLOAD_SWEEP_SQL)
            .execute(store.write_pool())
            .await
            .map_err(|e| Error::Internal(format!("orphaned payload sweep failed: {e}")))?
            .rows_affected();
        if reaped > 0 {
            tracing::info!(
                reaped,
                "reaped orphaned pre-staged agent_message_payload rows"
            );
        }
        Ok(store)
    }

    pub fn write_pool(&self) -> &StorePool {
        &self.write_pool
    }

    pub fn read_pool(&self) -> &StorePool {
        &self.read_pool
    }

    pub fn spawn_periodic_wal_checkpoint(&self) -> tokio::task::JoinHandle<()> {
        let write_pool = self.write_pool.clone();
        let read_pool = self.read_pool.clone();
        intent_core::spawn_detached(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut checkpointer =
                WalCheckpointer::new(WAL_FORCE_CHECKPOINT_FRAMES, WAL_FORCE_BACKOFF_TICKS);
            loop {
                interval.tick().await;
                checkpointer.tick(&write_pool, &read_pool).await;
            }
        })
    }

    #[cfg(test)]
    pub(crate) async fn wal_checkpoint_tick(
        &self,
        checkpointer: &mut WalCheckpointer,
    ) -> WalTickOutcome {
        checkpointer.tick(&self.write_pool, &self.read_pool).await
    }

    pub async fn freelist_count(&self) -> Result<i64> {
        freelist_count_on(&self.write_pool).await
    }

    /// Total number of pages in the database file (`PRAGMA page_count`).
    async fn page_count(&self) -> Result<i64> {
        sqlx::query("PRAGMA page_count")
            .fetch_one(&self.write_pool)
            .await
            .map(|row| row.get::<i64, _>(0))
            .map_err(|e| Error::Internal(format!("page_count failed: {e}")))
    }

    pub async fn activate_incremental_vacuum(&self) -> Result<AutoVacuumActivation> {
        let mode = sqlx::query("PRAGMA auto_vacuum")
            .fetch_one(&self.write_pool)
            .await
            .map(|row| row.get::<i64, _>(0))
            .map_err(|e| Error::Internal(format!("auto_vacuum query failed: {e}")))?;
        if mode != 0 {
            return Ok(AutoVacuumActivation::AlreadyIncremental);
        }
        // Pre-log the rebuild (PR #500 review): on a large legacy DB the
        // VACUUM can take a while, so an operator tailing the log sees why.
        tracing::info!(
            "legacy database in auto_vacuum=NONE mode; running one-time VACUUM \
             (may take a while on large databases)"
        );
        let pages_before = self.page_count().await?;
        let started = std::time::Instant::now();
        {
            // Write connections no longer set `auto_vacuum` on connect, so
            // record it on the connection that runs the rebuild.
            let mut conn = self
                .write_pool
                .acquire()
                .await
                .map_err(|e| Error::Internal(format!("activation acquire failed: {e}")))?;
            sqlx::query("PRAGMA auto_vacuum = INCREMENTAL; VACUUM")
                .execute(&mut *conn)
                .await
                .map_err(|e| Error::Internal(format!("activation VACUUM failed: {e}")))?;
        }
        // note_fts (0141) and agent_message_fts (0211) are keyed on explicit
        // INTEGER PRIMARY KEY search ids, which VACUUM preserves, so neither
        // needs a rebuild.
        let duration = started.elapsed();
        let pages_after = self.page_count().await?;
        Ok(AutoVacuumActivation::Activated {
            duration,
            pages_before,
            pages_after,
        })
    }

    pub async fn page_size(&self) -> Result<i64> {
        sqlx::query("PRAGMA page_size")
            .fetch_one(&self.read_pool)
            .await
            .map(|row| row.get::<i64, _>(0))
            .map_err(|e| Error::Internal(format!("page_size failed: {e}")))
    }

    pub async fn incremental_vacuum_chunk(&self, max_pages: u32) -> Result<VacuumChunk> {
        let pages = max_pages.clamp(1, i32::MAX.cast_unsigned());
        let mut conn = self
            .write_pool
            .acquire()
            .await
            .map_err(|e| Error::Internal(format!("incremental_vacuum acquire failed: {e}")))?;
        let before = freelist_count_on(&mut *conn).await?;
        let started = std::time::Instant::now();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "PRAGMA incremental_vacuum({pages})"
        )))
        .persistent(false)
        .execute(&mut *conn)
        .await
        .map_err(|e| Error::Internal(format!("incremental_vacuum failed: {e}")))?;
        let elapsed = started.elapsed();
        let after = freelist_count_on(&mut *conn).await?;
        drop(conn);
        Ok(VacuumChunk {
            pages_freed: (before - after).max(0).cast_unsigned(),
            freelist_remaining: after.max(0).cast_unsigned(),
            elapsed,
        })
    }

    pub async fn optimize(&self) -> Result<()> {
        sqlx::query("PRAGMA optimize")
            .execute(&self.write_pool)
            .await
            .map(|_| ())
            .map_err(|e| Error::Internal(format!("PRAGMA optimize failed: {e}")))
    }

    pub async fn close(&self) {
        let started = std::time::Instant::now();
        self.log_close_phase("wal_checkpoint", "started", 0);
        // Best-effort WAL checkpoint before closing the pools (via write pool).
        // SQLite can return a busy checkpoint as a successful query. Inspect
        // its existing result row so that this is not logged as a full checkpoint.
        let result = sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .fetch_one(&self.write_pool)
            .await;
        let state = match result.and_then(|row| row.try_get::<i64, _>(0)) {
            Ok(0) => "completed",
            Ok(_) => "busy",
            Err(_) => "failed",
        };
        self.log_close_phase("wal_checkpoint", state, elapsed_ms(started));
        let started = std::time::Instant::now();
        self.log_close_phase("write_pool_close", "started", 0);
        self.write_pool.close().await;
        self.log_close_phase("write_pool_close", "completed", elapsed_ms(started));
        let started = std::time::Instant::now();
        self.log_close_phase("read_pool_close", "started", 0);
        self.read_pool.close().await;
        self.log_close_phase("read_pool_close", "completed", elapsed_ms(started));
    }

    fn log_close_phase(&self, phase: &'static str, state: &'static str, elapsed_ms: u64) {
        // Independent SQLx snapshots, not a coherent accounting of checkouts.
        // In particular num_idle may temporarily remain nonzero after close.
        tracing::info!(target: "intent_store::close", phase, state, elapsed_ms,
            write_pool_size = self.write_pool.size(),
            write_pool_idle = self.write_pool.num_idle(),
            read_pool_size = self.read_pool.size(),
            read_pool_idle = self.read_pool.num_idle(),
            "store close phase");
    }

    pub async fn migration_status(&self) -> Result<MigrationStatus> {
        let expected: Vec<i64> = MIGRATOR.iter().map(|m| m.version).collect();
        let applied: Vec<i64> =
            sqlx::query("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(&self.read_pool)
                .await
                .map_err(|e| Error::Internal(format!("query migrations failed: {e}")))?
                .iter()
                .map(|row| row.get::<i64, _>("version"))
                .collect();
        Ok(MigrationStatus { expected, applied })
    }
}

/// `PRAGMA freelist_count` on any executor — the pool for
/// [`Store::freelist_count`], or the connection a vacuum chunk already holds.
async fn freelist_count_on<'e>(executor: impl sqlx::SqliteExecutor<'e>) -> Result<i64> {
    sqlx::query("PRAGMA freelist_count")
        .fetch_one(executor)
        .await
        .map(|row| row.get::<i64, _>(0))
        .map_err(|e| Error::Internal(format!("freelist_count failed: {e}")))
}

/// Outcome of one [`Store::incremental_vacuum_chunk`] step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VacuumChunk {
    /// Freelist pages released back to the filesystem by this step.
    pub pages_freed: u64,
    /// Freelist pages still waiting after this step.
    pub freelist_remaining: u64,
    /// Wall time of the `PRAGMA incremental_vacuum` statement alone — the
    /// span the single write connection was busy vacuuming.
    pub elapsed: std::time::Duration,
}

/// Outcome of [`Store::activate_incremental_vacuum`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AutoVacuumActivation {
    /// `PRAGMA auto_vacuum` already reports a non-NONE mode; nothing ran.
    AlreadyIncremental,
    /// The database was in NONE mode and a `VACUUM` rebuilt it in
    /// incremental mode, taking `duration` and shrinking the file from
    /// `pages_before` to `pages_after` pages.
    Activated {
        duration: std::time::Duration,
        pages_before: i64,
        pages_after: i64,
    },
}

/// Migration diagnostics: the versions embedded in the binary (`expected`) and
/// the versions recorded as applied in `_sqlx_migrations` (`applied`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationStatus {
    pub expected: Vec<i64>,
    pub applied: Vec<i64>,
}

impl MigrationStatus {
    /// True when the applied versions exactly match this build, including no newer versions.
    #[must_use]
    pub fn is_current(&self) -> bool {
        self.expected == self.applied
    }
}

/// Open a WAL-mode `SQLite` **write pool** with `max_connections=1` (§9.4).
/// The single-connection write pool serializes all mutations (INSERT/UPDATE/DELETE)
/// and eliminates in-process writer-vs-writer `busy_timeout` contention.
///
/// **WAL + synchronous=NORMAL pairing** (finding F4, fsync half): WAL mode
/// ensures crash safety with only periodic WAL checkpoints needing full fsyncs;
/// `synchronous = NORMAL` (vs the default `FULL`) skips the extra fsync on every
/// transaction commit, relying on the WAL's crash-recovery guarantees instead.
/// This cuts fsync load dramatically on high-write workloads (ephemeral events)
/// while preserving durability — a crash may lose the last uncommitted
/// transaction but never corrupts the database. See
/// <https://sqlite.org/pragma.html#pragma_synchronous> and
/// <https://sqlite.org/wal.html#performance_considerations>.
///
/// `busy_timeout=5000` is kept to protect against cross-process access (e.g.,
/// manual sqlite3 CLI probes during development), though in-process contention
/// is eliminated by the single-writer design.
///
/// **`auto_vacuum` = INCREMENTAL**: without `auto_vacuum`, pages emptied by
/// deletes (retention sweeps) accumulate on the freelist forever and the file
/// only ever grows. A **new** database is created in incremental mode (then
/// switched to WAL) by a standalone connection before the pool exists — see
/// `create_database_file` — so [`Store::incremental_vacuum_chunk`] can release
/// freelist pages in bounded slices. Pool connections never set the pragma:
/// it is a file property, and setting it rewrites the header in a full-sync
/// write transaction on every connect, inside the acquire timeout.
/// An **existing** database created without `auto_vacuum` stays NONE until a
/// one-time `VACUUM` rebuilds the file. The daemon
/// performs that activation automatically at startup — `intentd serve` calls
/// [`Store::activate_incremental_vacuum`] right after [`Store::open`], before
/// any listener serves, so no client is blocked by the rebuild (monorepo#720
/// finding 1). Manual fallback, with the daemon **stopped**:
///
/// ```sh
/// sqlite3 ~/.intentd/intentd.db "PRAGMA auto_vacuum=INCREMENTAL; VACUUM;"
/// ```
///
/// `intentd doctor` reports the current `auto_vacuum` mode and freelist size,
/// and notes the next-start activation when the database is still in NONE
/// mode.
///
/// # Errors
///
/// Returns `Error::Internal` if the pool cannot be opened (or the acquire timeout is exceeded).
#[cfg(any(test, feature = "test-support"))]
pub async fn connect_write(db_path: &Path) -> Result<SqlitePool> {
    connect_write_with_acquire_timeout(db_path, WRITE_ACQUIRE_TIMEOUT).await
}

/// WAL frames (about 64 MiB at 4 KiB pages) above which the periodic tick
/// forces a TRUNCATE checkpoint (intent-hq/intent#10613).
pub(crate) const WAL_FORCE_CHECKPOINT_FRAMES: i64 = 16_384;
/// Startup sweep deleting orphaned `agent_message_payload` rows via the compact
/// covering PK index (`sqlite_autoindex_agent_message_payload_1`) instead of a
/// full table B-tree scan across inline payload blobs.
pub(crate) const ORPHANED_PAYLOAD_SWEEP_SQL: &str =
    "DELETE FROM agent_message_payload WHERE rowid IN \
     (SELECT p.rowid FROM agent_message_payload p WHERE NOT EXISTS \
      (SELECT 1 FROM agent_message m WHERE m.id = p.message_id))";

/// Bytes of WAL file kept after `SQLite` rewinds it (64 MiB). A macro so the
/// owned pools' `after_connect` batch can `concat!` it.
macro_rules! wal_journal_size_limit {
    () => {
        "67108864"
    };
}
const WAL_JOURNAL_SIZE_LIMIT: &str = wal_journal_size_limit!();
/// Write-pool per-connection `SQLite` pager cache: 16 MiB (single connection).
macro_rules! write_pool_cache_size {
    () => {
        "-16000"
    };
}
const WRITE_POOL_CACHE_SIZE: &str = write_pool_cache_size!();
/// Read-pool per-connection `SQLite` pager cache: 4 MiB (modest across up to 32
/// connections, reclaimed via idle timeout).
macro_rules! read_pool_cache_size {
    () => {
        "-4000"
    };
}
const READ_POOL_CACHE_SIZE: &str = read_pool_cache_size!();
const WRITE_POOL_STATEMENT_CACHE_CAPACITY: usize = 512;
const READ_POOL_STATEMENT_CACHE_CAPACITY: usize = 256;
const READ_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(300);
/// Ticks skipped after a forced checkpoint stays pinned. Each further
/// pinned attempt in a row doubles it, up to [`WAL_FORCE_BACKOFF_MAX_TICKS`]:
/// a pin lasts hours, and every attempt stalls reads for the drain.
const WAL_FORCE_BACKOFF_TICKS: u32 = 10;
const WAL_FORCE_BACKOFF_MAX_TICKS: u32 = 60;
/// How long a pinned forced checkpoint waits for the read connections that
/// are checked out to come back. A transaction pinning the WAL lasts hours,
/// so a short wait tells it apart. Readers never wait on the drain: it holds
/// only idle connections, and the pool opens new ones for them.
const WAL_DRAIN_WAIT: Duration = Duration::from_secs(2);
/// How often the drain re-checks the read pool.
const WAL_DRAIN_POLL: Duration = Duration::from_millis(10);

/// What one [`WalCheckpointer::tick`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WalTickOutcome {
    /// The WAL is below the force threshold; only PASSIVE ran.
    Passive,
    /// Over the threshold, but backing off after a pinned attempt.
    BackingOff,
    /// The forced TRUNCATE checkpoint rewound the WAL.
    Truncated,
    /// The forced checkpoint stayed busy; after the drain saw every earlier
    /// intentd read end (closing idle read connections that still held a
    /// read transaction), a second one rewound the WAL.
    TruncatedAfterDrain { closed_stale_readers: u32 },
    /// The old pin is gone, but short readers kept the second checkpoint
    /// busy; the next tick retries.
    BusyAfterDrain,
    /// Read-pool connections stayed checked out (or still opening) through
    /// the drain. A long-lived intentd read transaction would do this, but
    /// so would a connection whose setup outlasts the drain: inconclusive.
    DrainTimedOut { connections_busy: u32 },
    /// No read-pool connection was left from before the drain, yet the
    /// checkpoint still stopped at the pinned frame: the reader is another
    /// process, or a connection outside the read pool.
    PinnedOutside,
    /// A checkpoint or pool acquire failed.
    Failed,
}

/// Periodic WAL checkpoint policy (intent-hq/intent#10613).
///
/// A PASSIVE checkpoint copies frames only up to the oldest open reader, and
/// `SQLite` rewinds the WAL only after a checkpoint copies every frame. Under
/// steady load the read pool always has some reader open, so PASSIVE alone
/// never rewinds it and the file grows for the daemon's lifetime. When the
/// WAL passes `force_frames`, a TRUNCATE checkpoint waits briefly for the
/// open readers (new readers no longer pin the WAL once it is fully copied),
/// then rewinds and truncates the file.
///
/// A reader that stays open for hours keeps that checkpoint busy for good.
/// The tick then drains the read pool: it waits until every read connection
/// is idle or its own, so every intentd read that was open before has
/// ended. It hands them back at once, copies the WAL with a
/// PASSIVE checkpoint, and retries the TRUNCATE. An unfinished copy that
/// still stops at the pinned frame shows the reader is not intentd's; a
/// drain that times out points at a long-lived intentd reader.
pub(crate) struct WalCheckpointer {
    force_frames: i64,
    backoff_ticks: u32,
    skip_force_ticks: u32,
    pinned_in_a_row: u32,
    drain_wait: Duration,
    /// The frame a busy forced checkpoint first stopped at, the WAL size
    /// last seen with it, and when it was first seen. Cleared when a tick
    /// finds the WAL unpinned.
    pin_seen: Option<(i64, i64, std::time::Instant)>,
}

impl WalCheckpointer {
    pub(crate) fn new(force_frames: i64, backoff_ticks: u32) -> Self {
        Self {
            force_frames,
            backoff_ticks,
            skip_force_ticks: 0,
            pinned_in_a_row: 0,
            drain_wait: WAL_DRAIN_WAIT,
            pin_seen: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_drain_wait(mut self, drain_wait: Duration) -> Self {
        self.drain_wait = drain_wait;
        self
    }

    async fn tick(&mut self, write_pool: &StorePool, read_pool: &StorePool) -> WalTickOutcome {
        let frames = match wal_checkpoint(write_pool, "PRAGMA wal_checkpoint(PASSIVE)").await {
            Ok((_, frames, _)) => frames,
            Err(e) => {
                tracing::warn!(error = %e, "periodic WAL checkpoint failed");
                return WalTickOutcome::Failed;
            }
        };
        // A pinned WAL only grows: a smaller one rewound since, so a later
        // pin is a new one even at the same frame. Every tick records the
        // size, so a rewind seen while backing off is not lost.
        self.pin_seen = match self.pin_seen {
            Some((at, log, since)) if frames >= log && frames > self.force_frames => {
                Some((at, frames, since))
            }
            _ => None,
        };
        if frames <= self.force_frames {
            return WalTickOutcome::Passive;
        }
        if self.skip_force_ticks > 0 {
            self.skip_force_ticks -= 1;
            return WalTickOutcome::BackingOff;
        }
        let outcome = match force_wal_checkpoint(write_pool).await {
            Ok(((0, frames, checkpointed), _)) => {
                tracing::info!(
                    frames,
                    checkpointed,
                    "forced WAL checkpoint truncated the WAL"
                );
                WalTickOutcome::Truncated
            }
            Ok(((_, frames, pinned_at), writer)) => {
                let since = match self.pin_seen {
                    Some((at, log, since)) if at == pinned_at && frames >= log => since,
                    _ => std::time::Instant::now(),
                };
                self.pin_seen = Some((pinned_at, frames, since));
                let pin = Pin {
                    frames,
                    at: pinned_at,
                    seen_for: since.elapsed(),
                    writer,
                };
                force_after_draining(write_pool, read_pool, self.drain_wait, pin).await
            }
            Err(e) => {
                tracing::warn!(error = %e, "forced WAL checkpoint failed");
                WalTickOutcome::Failed
            }
        };
        self.skip_force_ticks = match outcome {
            WalTickOutcome::DrainTimedOut { .. } | WalTickOutcome::PinnedOutside => {
                self.pinned_in_a_row = self.pinned_in_a_row.saturating_add(1);
                let doublings = self.pinned_in_a_row.saturating_sub(1).min(31);
                self.backoff_ticks
                    .saturating_mul(1 << doublings)
                    .min(WAL_FORCE_BACKOFF_MAX_TICKS.max(self.backoff_ticks))
            }
            WalTickOutcome::Failed => self.backoff_ticks,
            _ => {
                self.pinned_in_a_row = 0;
                self.pin_seen = None;
                0
            }
        };
        outcome
    }
}

#[cfg(test)]
thread_local! {
    /// The connection report the last `PinnedOutside` tick logged.
    pub(crate) static LAST_PIN_REPORT: std::cell::RefCell<Option<String>> =
        const { std::cell::RefCell::new(None) };
}

/// A forced checkpoint that stayed busy at frame `at` of `frames`, first seen
/// stopped there `seen_for` ago, on `writer`.
struct Pin {
    frames: i64,
    at: i64,
    seen_for: Duration,
    writer: Option<connection_tracking::Writer>,
}

/// Handle a forced checkpoint that stayed busy (intent-hq/intent#10613):
/// drain the read pool, copy, retry, and log where the pinning reader is.
async fn force_after_draining(
    write_pool: &StorePool,
    read_pool: &StorePool,
    drain_wait: Duration,
    pin: Pin,
) -> WalTickOutcome {
    let Pin {
        frames,
        at: pinned_at,
        seen_for,
        writer,
    } = pin;
    let started = std::time::Instant::now();
    let (held, drained) = drain_read_pool(read_pool, drain_wait).await;
    if matches!(drained, Err(DrainError::Closed)) {
        return WalTickOutcome::Failed;
    }
    let (closed_stale_readers, idle_without_read) = close_stale_readers(held).await;
    match drained {
        Ok(()) | Err(DrainError::Closed) => {}
        Err(DrainError::InUse(connections_busy)) => {
            tracing::warn!(
                connections_busy,
                closed_stale_readers,
                frames,
                checkpointed = pinned_at,
                "forced WAL checkpoint stayed busy, and intentd read connections stayed checked \
                 out or opening for the whole drain; a long-lived intentd read transaction is \
                 the likely cause, but this attempt cannot rule out slow connection setup"
            );
            return WalTickOutcome::DrainTimedOut { connections_busy };
        }
    }
    // Every intentd read open before the drain has ended. A reader started
    // since then holds a newer frame, so the copy passes `pinned_at` unless
    // the pinning reader is not one of ours.
    let copied = match wal_checkpoint(write_pool, "PRAGMA wal_checkpoint(PASSIVE)").await {
        Ok((_, log, checkpointed)) => (log, checkpointed),
        Err(e) => {
            tracing::warn!(error = %e, "WAL checkpoint after draining the read pool failed");
            return WalTickOutcome::Failed;
        }
    };
    // Only an unfinished copy that has not moved shows an outside reader: a
    // busy TRUNCATE may have copied every frame and waited only on a reader
    // at the newest frame, which has ended. A smaller log means SQLite
    // rewound the WAL meanwhile.
    let (log, checkpointed) = copied;
    if log >= frames && checkpointed < log && checkpointed <= pinned_at {
        // Every connection intentd opened, pooled or not: a count above the
        // pool sizes, or a transaction opened about when the pin began,
        // names the holder.
        let connections =
            connection_tracking::report(writer.as_ref(), seen_for, &idle_without_read);
        #[cfg(test)]
        LAST_PIN_REPORT.with(|last| *last.borrow_mut() = Some(connections.to_string()));
        tracing::warn!(
            frames = log,
            checkpointed,
            closed_stale_readers,
            pinned_secs = seen_for.as_secs(),
            intentd_connections = %connections.counts_text(),
            read_pool_size = read_pool.size(),
            read_pool_idle = read_pool.num_idle(),
            write_pool_size = write_pool.size(),
            idle_since_pin = %connections.oldest_text(),
            "WAL checkpoint stayed pinned with no intentd read-pool connection holding a read \
             from before (idle ones included); another process, or an intentd connection \
             outside the read pool, holds a read transaction on the database. \
             intentd_connections counts every open intentd connection; more than the pool \
             sizes means one left its pool still open. idle_since_pin lists connections with \
             no transaction started since the pin was first seen (pinned_secs ago), oldest \
             first, and any whose close SQLite refused"
        );
        return WalTickOutcome::PinnedOutside;
    }
    match force_wal_checkpoint(write_pool).await {
        Ok(((0, frames, checkpointed), _)) => {
            tracing::info!(
                frames,
                checkpointed,
                closed_stale_readers,
                elapsed_ms = elapsed_ms(started),
                "forced WAL checkpoint truncated the WAL after draining the read pool"
            );
            WalTickOutcome::TruncatedAfterDrain {
                closed_stale_readers,
            }
        }
        Ok(((busy, frames, checkpointed), _)) => {
            tracing::info!(
                busy,
                frames,
                checkpointed,
                closed_stale_readers,
                "forced WAL checkpoint after draining the read pool stayed busy behind short \
                 readers; the next tick retries"
            );
            WalTickOutcome::BusyAfterDrain
        }
        Err(e) => {
            tracing::warn!(error = %e, "forced WAL checkpoint after draining the read pool failed");
            WalTickOutcome::Failed
        }
    }
}

/// Wait until every read-pool connection is idle or held here: then no read
/// transaction open before the drain is still open on a checked-out
/// connection. Idle connections are taken as they appear so other readers
/// cannot reuse them; the drain never opens one, so slow connection setup is
/// never counted as a reader. Returns the held connections, for
/// [`close_stale_readers`]. `InUse` carries the fewest connections seen
/// checked out by others or still opening (`SQLx` counts a connection in
/// `size` before its setup ends); a pinning reader is one of them at every
/// sample.
async fn drain_read_pool(
    read_pool: &StorePool,
    wait: Duration,
) -> (Vec<PooledReader>, std::result::Result<(), DrainError>) {
    let deadline = tokio::time::Instant::now() + wait;
    let mut held = Vec::new();
    let mut fewest_in_use = usize::MAX;
    loop {
        while let Some(conn) = read_pool.try_acquire() {
            held.push(conn);
        }
        if read_pool.is_closed() {
            return (held, Err(DrainError::Closed));
        }
        // Idle first: a connection checked out between the reads lowers
        // `idle`, which only makes the check stricter.
        let idle = read_pool.num_idle();
        let size = read_pool.size() as usize;
        let in_use = size.saturating_sub(idle + held.len());
        if in_use == 0 {
            return (held, Ok(()));
        }
        fewest_in_use = fewest_in_use.min(in_use);
        if tokio::time::Instant::now() >= deadline {
            let busy = u32::try_from(fewest_in_use).unwrap_or(u32::MAX);
            return (held, Err(DrainError::InUse(busy)));
        }
        tokio::time::sleep(WAL_DRAIN_POLL).await;
    }
}

type PooledReader = sqlx::pool::PoolConnection<sqlx::Sqlite>;

/// How long closing one stale read connection may take before the tick moves on.
const STALE_READER_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// Close every idle read connection the drain holds that still has a read
/// transaction open, and hand the rest back to the pool. An idle connection
/// should never hold one; one that does pins the WAL for good
/// (intent-hq/intent#10613). Each is logged with what `SQLite` still knows
/// about it, as a lead to the code that left it open. Returns how many were
/// taken out of the pool, whether or not their close succeeded.
async fn close_stale_readers(held: Vec<PooledReader>) -> (u32, Vec<usize>) {
    use sqlx::Connection;

    let mut closed = 0;
    let mut clean = Vec::new();
    for mut conn in held {
        let open = match open_read_state(&mut conn).await {
            Ok(Some(open)) => open,
            Ok(None) => {
                if let Ok(mut handle) = conn.lock_handle().await {
                    clean.push(handle.as_raw_handle().as_ptr() as usize);
                }
                continue;
            }
            Err(e) => {
                tracing::warn!(error = %e, "could not inspect an idle read connection");
                continue;
            }
        };
        tracing::warn!(
            explicit_transaction = open.explicit_transaction,
            running_sql = %open.running_sql,
            opened_by = %open.opened_by,
            opened_secs_ago = open.opened_ago.map(|ago| ago.as_secs()),
            "an idle intentd read connection still held a read transaction, pinning the WAL; \
             closing it"
        );
        match tokio::time::timeout(STALE_READER_CLOSE_TIMEOUT, conn.detach().close()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!(error = %e, "closing a stale idle read connection failed"),
            Err(_) => tracing::warn!("closing a stale idle read connection timed out"),
        }
        closed += 1;
    }
    (closed, clean)
}

/// What an idle connection still holding a transaction shows about it.
pub(crate) struct OpenRead {
    /// A `BEGIN` without its `COMMIT`/`ROLLBACK` (autocommit off), rather than
    /// a statement that was never reset.
    pub(crate) explicit_transaction: bool,
    /// Statements stepped but not reset; `SQLx` resets each after use, so
    /// usually none.
    pub(crate) running_sql: String,
    /// The statement that opened the transaction, and for a `BEGIN` the one
    /// after it ([`connection_tracking`]).
    pub(crate) opened_by: String,
    /// How long ago the transaction opened.
    pub(crate) opened_ago: Option<Duration>,
}

/// `Some` when `conn` holds a transaction.
pub(crate) async fn open_read_state(conn: &mut PooledReader) -> sqlx::Result<Option<OpenRead>> {
    const SQL_CHARS: usize = 200;
    let mut handle = conn.lock_handle().await?;
    let db = handle.as_raw_handle().as_ptr();
    let mut running = Vec::new();
    // SAFETY: `handle` locks the connection for this scope, so no statement
    // runs on `db` concurrently; the statement pointers come from `db` and
    // are only read here, and `sqlite3_sql` text lives as long as its
    // statement, which is not finalized while the lock is held.
    let explicit_transaction = unsafe {
        if libsqlite3_sys::sqlite3_txn_state(db, std::ptr::null())
            == libsqlite3_sys::SQLITE_TXN_NONE
        {
            return Ok(None);
        }
        let mut stmt = libsqlite3_sys::sqlite3_next_stmt(db, std::ptr::null_mut());
        while !stmt.is_null() {
            if libsqlite3_sys::sqlite3_stmt_busy(stmt) != 0 {
                let sql = libsqlite3_sys::sqlite3_sql(stmt);
                if !sql.is_null() {
                    let text = std::ffi::CStr::from_ptr(sql).to_string_lossy();
                    running.push(text.chars().take(SQL_CHARS).collect::<String>());
                }
            }
            stmt = libsqlite3_sys::sqlite3_next_stmt(db, stmt);
        }
        libsqlite3_sys::sqlite3_get_autocommit(db) == 0
    };
    let (opened_by, opened_ago) =
        connection_tracking::opened_by(db).unwrap_or_else(|| ("not tracked".to_string(), None));
    Ok(Some(OpenRead {
        explicit_transaction,
        running_sql: if running.is_empty() {
            "none".to_string()
        } else {
            running.join(" | ")
        },
        opened_by,
        opened_ago,
    }))
}

enum DrainError {
    /// At least this many read connections stayed checked out or opening until the deadline.
    InUse(u32),
    Closed,
}

/// A `PRAGMA wal_checkpoint` row as `(busy, log_frames, checkpointed_frames)`.
async fn wal_checkpoint<'e, E>(executor: E, pragma: &'static str) -> sqlx::Result<(i64, i64, i64)>
where
    E: sqlx::Executor<'e, Database = sqlx::Sqlite>,
{
    let row = sqlx::query(pragma).fetch_one(executor).await?;
    Ok((row.try_get(0)?, row.try_get(1)?, row.try_get(2)?))
}

/// A forced checkpoint's row, and the write connection it ran on.
async fn force_wal_checkpoint(
    write_pool: &StorePool,
) -> sqlx::Result<((i64, i64, i64), Option<connection_tracking::Writer>)> {
    // Hold the writer at most 1 s while open readers finish, then restore
    // the write pool's 5 s busy timeout. Until the restore succeeds the guard
    // closes the connection instead of pooling it (error or cancellation), so
    // the pool reopens it with the normal timeout.
    let mut guard = ShortBusyTimeoutGuard(Some(write_pool.acquire().await?));
    let conn = guard.0.as_mut().expect("connection held until disarmed");
    let writer = connection_tracking::Writer::of(conn).await.ok();
    sqlx::query("PRAGMA busy_timeout = 1000")
        .execute(&mut **conn)
        .await?;
    let result = wal_checkpoint(&mut **conn, "PRAGMA wal_checkpoint(TRUNCATE)").await;
    sqlx::query("PRAGMA busy_timeout = 5000")
        .execute(&mut **conn)
        .await?;
    guard.0.take();
    result.map(|row| (row, writer))
}

struct ShortBusyTimeoutGuard(Option<sqlx::pool::PoolConnection<sqlx::Sqlite>>);

impl Drop for ShortBusyTimeoutGuard {
    fn drop(&mut self) {
        if let Some(conn) = self.0.take() {
            drop(conn.detach());
        }
    }
}

/// The path to hand `SQLite` for `db_path`. On Windows, `canonicalize` returns
/// a `\\?\C:\...` path, and `SQLite` treats any path starting with `\\` as a
/// network share: all connections then take their `-shm` locks through one
/// shared handle, where a read lock can leak and pin the WAL for good
/// (intent-hq/intent#10613). Elsewhere, and for paths with no plain form,
/// the path is unchanged.
pub(crate) fn sqlite_file(db_path: &Path) -> &Path {
    dunce::simplified(db_path)
}

/// How long a writer waits at `pool.acquire()` / `pool.begin()` for the
/// single write connection before sqlx reports `PoolTimedOut`.
const WRITE_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);

/// [`connect_write`] with an explicit acquire timeout. Production uses
/// [`WRITE_ACQUIRE_TIMEOUT`]; tests shrink it to exercise the acquire-timeout
/// path (intent-hq/intent#5511) without waiting out the real window.
pub(crate) async fn connect_write_with_acquire_timeout(
    db_path: &Path,
    acquire_timeout: Duration,
) -> Result<SqlitePool> {
    connect_write_owned(db_path, acquire_timeout, None).await
}

async fn connect_write_owned(
    db_path: &Path,
    acquire_timeout: Duration,
    owner: Option<std::sync::Arc<daemon_ownership::DaemonOwnership>>,
) -> Result<SqlitePool> {
    create_database_file(db_path, owner.clone()).await?;
    // No `auto_vacuum` here: `create_database_file` establishes it, and the
    // pragma rewrites the header in an fsynced write transaction on every
    // connect even when the mode is unchanged — inside `acquire_timeout`.
    // Nor `create_if_missing`: a file missing here was removed after
    // `create_database_file`, and recreating it would skip `auto_vacuum`.
    let opts = SqliteConnectOptions::new()
        .filename(sqlite_file(db_path))
        .create_if_missing(false)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(5))
        .statement_cache_capacity(WRITE_POOL_STATEMENT_CACHE_CAPACITY);
    let opts = if owner.is_none() {
        opts.journal_mode(SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
            .pragma("journal_size_limit", WAL_JOURNAL_SIZE_LIMIT)
            .pragma("cache_size", WRITE_POOL_CACHE_SIZE)
            .pragma("temp_store", "MEMORY")
    } else {
        opts
    };

    retain_pool_owner(SqlitePoolOptions::new(), owner.clone(), "write")
        .max_connections(1)
        .max_lifetime(None)
        .idle_timeout(None)
        .acquire_timeout(acquire_timeout)
        .connect_with(retain_owner(opts, owner))
        .await
        .map_err(|e| match e {
            sqlx::Error::PoolTimedOut => {
                Error::Internal("write pool exhausted (acquire timeout exceeded)".to_string())
            }
            _ => Error::Internal(format!("failed to open write pool: {e}")),
        })
}

/// A leftover WAL at least this large is also checkpointed (TRUNCATE) before
/// the pools open. The index rebuild is cheap next to that copy (473 MB: 0.2 s
/// rebuild, 11.4 s copy), so smaller WALs skip it and the runtime checkpoint
/// shrinks them; larger ones would hold the single writer that long while
/// clients wait, so startup pays for them first.
const PRE_POOL_CHECKPOINT_WAL_BYTES: u64 = 1 << 30;
/// How often a long WAL replay logs that it is still running.
const WAL_REPLAY_PROGRESS: Duration = Duration::from_secs(10);

#[cfg(any(test, feature = "test-support"))]
static PRE_POOL_CHECKPOINT_WAL_BYTES_OVERRIDE: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(PRE_POOL_CHECKPOINT_WAL_BYTES);

/// Lower the leftover-WAL size that triggers the pre-pool checkpoint, so a
/// test can exercise it without a multi-GB file. Process-global.
#[cfg(any(test, feature = "test-support"))]
pub fn set_pre_pool_checkpoint_wal_bytes_for_test(bytes: u64) {
    PRE_POOL_CHECKPOINT_WAL_BYTES_OVERRIDE.store(bytes, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "test-support"))]
fn pre_pool_checkpoint_wal_bytes() -> u64 {
    PRE_POOL_CHECKPOINT_WAL_BYTES_OVERRIDE.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(not(any(test, feature = "test-support")))]
fn pre_pool_checkpoint_wal_bytes() -> u64 {
    PRE_POOL_CHECKPOINT_WAL_BYTES
}

/// Await `step`, logging every [`WAL_REPLAY_PROGRESS`] that it still runs.
async fn with_wal_progress<T>(
    step: impl std::future::Future<Output = T>,
    wal_bytes: u64,
    started: std::time::Instant,
    what: &'static str,
) -> T {
    let mut step = std::pin::pin!(step);
    loop {
        if let Ok(output) = tokio::time::timeout(WAL_REPLAY_PROGRESS, &mut step).await {
            return output;
        }
        tracing::info!(wal_bytes, elapsed_ms = elapsed_ms(started), "still {what}");
    }
}

/// Rebuild the WAL index of a WAL left by a daemon that stopped without
/// checkpointing, on a standalone connection before the pools exist.
///
/// The first connection to a database rebuilds the WAL index from the whole
/// WAL. Inside the write pool's first connect that spent the acquire
/// deadline, and startup failed with "write pool exhausted"
/// (intent-hq/intent#10613). Here it runs with no deadline and logs
/// progress. The caller keeps the returned connection open until the pools
/// have connected: while it holds the `-shm` index, they reuse it instead of
/// rebuilding. A WAL of at least [`PRE_POOL_CHECKPOINT_WAL_BYTES`] is also
/// truncated here, before any client waits on the writer. Failures only
/// warn: the pool open that follows reports them.
async fn replay_leftover_wal(
    db_path: &Path,
    owner: Option<std::sync::Arc<daemon_ownership::DaemonOwnership>>,
    startup: Option<&intent_core::startup::StartupStatus>,
) -> Option<sqlx::SqliteConnection> {
    let conn = replay_leftover_wal_inner(db_path, owner, startup).await;
    if let Some(status) = startup {
        status.preparing_step(None);
    }
    conn
}

/// Migrations this build would apply. An unmigrated (new) database counts
/// none: creating it is not a slow upgrade worth naming. A recorded but
/// failed (dirty) migration is not pending: the run refuses it at once.
async fn pending_migrations(pool: &sqlx::SqlitePool) -> usize {
    let Ok(rows) = sqlx::query("SELECT version FROM _sqlx_migrations")
        .fetch_all(pool)
        .await
    else {
        return 0;
    };
    let applied: std::collections::HashSet<i64> =
        rows.iter().map(|row| row.get::<i64, _>(0)).collect();
    if applied.is_empty() {
        return 0;
    }
    MIGRATOR
        .iter()
        .filter(|m| m.migration_type.is_up_migration() && !applied.contains(&m.version))
        .count()
}

#[cfg_attr(
    not(all(unix, debug_assertions)),
    expect(clippy::unused_async, reason = "only the debug unix test gate awaits")
)]
async fn enter_preparing_step(
    startup: Option<&intent_core::startup::StartupStatus>,
    step: intent_core::startup::PreparingStep,
) {
    let Some(status) = startup else { return };
    status.preparing_step(Some(step));
    #[cfg(all(unix, debug_assertions))]
    preparing_step_test_gate(step).await;
}

/// Debug-only subprocess seam: hold a named preparing step until the test
/// releases it, so status can be observed while the step is current.
#[cfg(all(unix, debug_assertions))]
async fn preparing_step_test_gate(step: intent_core::startup::PreparingStep) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Some(path) = std::env::var_os("INTENTD_TEST_PREPARING_STEP_GATE") else {
        return;
    };
    let stage = match step {
        intent_core::startup::PreparingStep::RecoveringDatabase => b'r',
        intent_core::startup::PreparingStep::MigratingDatabase => b'm',
    };
    let held = async {
        let mut gate = tokio::net::UnixStream::connect(path).await?;
        gate.write_u8(stage).await?;
        gate.read_u8().await
    };
    if let Err(error) = held.await {
        tracing::warn!(%error, "preparing step test gate failed");
    }
}

async fn replay_leftover_wal_inner(
    db_path: &Path,
    owner: Option<std::sync::Arc<daemon_ownership::DaemonOwnership>>,
    startup: Option<&intent_core::startup::StartupStatus>,
) -> Option<sqlx::SqliteConnection> {
    use sqlx::ConnectOptions;

    let mut wal_path = db_path.as_os_str().to_os_string();
    wal_path.push("-wal");
    let wal_bytes = match tokio::fs::metadata(&wal_path).await {
        Ok(meta) if meta.len() > 0 => meta.len(),
        _ => return None,
    };
    let checkpoint = wal_bytes >= pre_pool_checkpoint_wal_bytes();
    tracing::info!(
        wal_bytes,
        checkpoint,
        "replaying the SQLite WAL left by the previous run before startup"
    );
    enter_preparing_step(
        startup,
        intent_core::startup::PreparingStep::RecoveringDatabase,
    )
    .await;
    let started = std::time::Instant::now();
    let opts = retain_owner(
        SqliteConnectOptions::new()
            .filename(sqlite_file(db_path))
            .create_if_missing(false)
            .busy_timeout(Duration::from_secs(5)),
        owner,
    );
    let replay = async {
        let mut conn = opts.connect().await?;
        connection_tracking::install(&mut conn, "replay").await?;
        sqlx::query("PRAGMA schema_version")
            .fetch_one(&mut conn)
            .await?;
        Ok::<_, sqlx::Error>(conn)
    };
    let mut conn =
        match with_wal_progress(replay, wal_bytes, started, "replaying the SQLite WAL").await {
            Ok(conn) => conn,
            Err(error) => {
                tracing::warn!(
                    wal_bytes,
                    %error,
                    "could not replay the leftover SQLite WAL before startup"
                );
                return None;
            }
        };
    tracing::info!(
        wal_bytes,
        elapsed_ms = elapsed_ms(started),
        "replayed the leftover SQLite WAL"
    );
    if !checkpoint {
        return Some(conn);
    }
    let truncate = sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)").fetch_one(&mut conn);
    match with_wal_progress(truncate, wal_bytes, started, "checkpointing the SQLite WAL").await {
        Ok(row) => {
            let (busy, log, checkpointed) = (
                row.get::<i64, _>(0),
                row.get::<i64, _>(1),
                row.get::<i64, _>(2),
            );
            if busy == 0 {
                tracing::info!(
                    wal_bytes,
                    log,
                    checkpointed,
                    elapsed_ms = elapsed_ms(started),
                    "checkpointed the leftover SQLite WAL"
                );
            } else {
                tracing::warn!(
                    wal_bytes,
                    busy,
                    log,
                    checkpointed,
                    elapsed_ms = elapsed_ms(started),
                    "leftover SQLite WAL checkpoint was busy; another connection holds the database"
                );
            }
        }
        Err(error) => {
            tracing::warn!(
                wal_bytes,
                elapsed_ms = elapsed_ms(started),
                %error,
                "could not checkpoint the leftover SQLite WAL before startup"
            );
        }
    }
    Some(conn)
}

/// Create a missing (or empty) database file in its final on-disk form —
/// `auto_vacuum = INCREMENTAL` and WAL — on a standalone connection, before
/// the write pool exists.
///
/// Creation commits about six fsyncs (the file, the WAL switch and the header
/// all land before `synchronous = NORMAL` applies). Inside the pool's first
/// connect they spent the acquire deadline meant for waiting on a contended
/// writer: one fsync stalled behind a busy disk failed `Store::open` with
/// "write pool exhausted" (`tests/store_open_fsync_stall.rs`). Here they run
/// with no deadline and keep `SQLite`'s default full-sync durability.
///
/// Owned opens attach the ownership collation first and run the
/// file-establishing PRAGMAs only afterwards, as [`retain_pool_owner`] does.
/// Concurrent creators are safe: `SQLite` serializes them on the file lock
/// and a second WAL switch or `auto_vacuum` on an empty file is a no-op.
async fn create_database_file(
    db_path: &Path,
    owner: Option<std::sync::Arc<daemon_ownership::DaemonOwnership>>,
) -> Result<()> {
    use sqlx::{ConnectOptions, Connection};

    match tokio::fs::metadata(db_path).await {
        Ok(meta) if meta.len() > 0 => return Ok(()),
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(Error::Internal(format!(
                "failed to inspect database file: {e}"
            )))
        }
    }
    let opts = retain_owner(
        SqliteConnectOptions::new()
            .filename(sqlite_file(db_path))
            .create_if_missing(true)
            .busy_timeout(Duration::from_secs(5)),
        owner,
    );
    let mut conn = opts
        .connect()
        .await
        .map_err(|e| Error::Internal(format!("failed to create database: {e}")))?;
    let created = sqlx::query("PRAGMA auto_vacuum = INCREMENTAL; PRAGMA journal_mode = WAL")
        .execute(&mut conn)
        .await
        .map(|_| ())
        .map_err(|e| Error::Internal(format!("failed to initialize database: {e}")));
    let closed = conn
        .close()
        .await
        .map_err(|e| Error::Internal(format!("failed to close new database: {e}")));
    created.and(closed)
}

/// Open a WAL-mode `SQLite` **read pool** with `max_connections=32` (§9.4).
/// The read pool serves read (SELECT) queries — enforced with `PRAGMA
/// query_only`, so a write fails with `SQLITE_READONLY` — and supports
/// concurrent readers without contention (`SQLite` WAL mode allows many
/// simultaneous readers).
///
/// The PRAGMAs match the write pool — `journal_mode = WAL`, `foreign_keys =
/// ON`, `busy_timeout = 5000`, `synchronous = NORMAL` — except `auto_vacuum`,
/// which is deliberately NOT set here: `auto_vacuum` is a property of the
/// database file, established at creation by [`connect_write`] ([`Store::open`]
/// opens the write pool first) or by the startup activation VACUUM
/// ([`Store::activate_incremental_vacuum`]), and only
/// [`Store::incremental_vacuum_chunk`] (write pool) ever acts on it. Setting it per
/// read connection re-executed `PRAGMA auto_vacuum = INCREMENTAL` on every
/// fresh pool connection, which surfaced as slow-statement WARNs inside hot
/// read RPCs under load and amplified write-pool contention
/// (intent-hq/monorepo#2673). For the same reason the read pool does NOT
/// create the file (`create_if_missing(false)`): the read pool never
/// establishes database-file properties, so it must never be the first to
/// create the file.
///
/// The read pool size (32) is
/// sized to absorb the client-driven startup burst (FE rehydrating several
/// workspaces at once) without saturating the pool and tripping sqlx's
/// `slow_acquire_threshold` warnings (STAB-6, STAB-46). The original size of
/// 16 was tuned against the fixed agent process cap of 30; the RAM-based cap
/// raise to 56 (intent-hq/intentd#296) roughly doubles the potential
/// concurrent-agent read load, so the pool doubles to 32 to preserve the
/// pool/agent-cap headroom ratio.
pub(crate) async fn connect_read(db_path: &Path) -> Result<SqlitePool> {
    connect_read_owned(db_path, None).await
}

async fn connect_read_owned(
    db_path: &Path,
    owner: Option<std::sync::Arc<daemon_ownership::DaemonOwnership>>,
) -> Result<SqlitePool> {
    connect_read_owned_timeout(db_path, owner, Duration::from_secs(10)).await
}

async fn connect_read_owned_timeout(
    db_path: &Path,
    owner: Option<std::sync::Arc<daemon_ownership::DaemonOwnership>>,
    acquire_timeout: Duration,
) -> Result<SqlitePool> {
    let opts = SqliteConnectOptions::new()
        .filename(sqlite_file(db_path))
        .create_if_missing(false)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(5))
        .statement_cache_capacity(READ_POOL_STATEMENT_CACHE_CAPACITY);
    let opts = if owner.is_none() {
        opts.journal_mode(SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
            .pragma("journal_size_limit", WAL_JOURNAL_SIZE_LIMIT)
            .pragma("cache_size", READ_POOL_CACHE_SIZE)
            .pragma("temp_store", "MEMORY")
    } else {
        opts
    };
    // Enforce the read-only convention (intent-hq/intent#8592): with
    // `query_only` a read connection cannot write, so a stray write fails
    // with SQLITE_READONLY instead of becoming a second concurrent writer
    // beside the single write connection. SQLite's WAL-reset corruption bug
    // (fixed in 3.51.3; this build bundles 3.51.3) needs two connections
    // writing or checkpointing at once. This narrows it but does not stop a
    // read connection from checkpointing (explicitly, or as the last one to
    // close). The WAL PRAGMAs that follow are no-ops on an existing WAL
    // database and still succeed under `query_only`.
    let opts = opts.pragma("query_only", "ON");

    retain_pool_owner(SqlitePoolOptions::new(), owner.clone(), "read")
        .max_connections(32)
        .max_lifetime(None)
        .idle_timeout(Some(READ_POOL_IDLE_TIMEOUT))
        .acquire_timeout(acquire_timeout)
        .connect_with(retain_owner(opts, owner))
        .await
        .map_err(|e| match e {
            sqlx::Error::PoolTimedOut => {
                Error::Internal("read pool exhausted (acquire timeout exceeded)".to_string())
            }
            _ => Error::Internal(format!("failed to open read pool: {e}")),
        })
}

/// Install ownership before any database PRAGMA can block. `SQLx` runs connection
/// option PRAGMAs before this hook, so owned options contain only local settings.
/// Internal acquisition timeouts may cancel this future; the `SQLite` destructor
/// then retains the lease until the actual busy worker finishes and closes.
/// Each connection is tracked under `role` ([`connection_tracking`]).
fn retain_pool_owner(
    options: SqlitePoolOptions,
    owner: Option<std::sync::Arc<daemon_ownership::DaemonOwnership>>,
    role: &'static str,
) -> SqlitePoolOptions {
    const OWNED_WRITE_PRAGMAS: &str = concat!(
        "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; ",
        "PRAGMA journal_size_limit = ",
        wal_journal_size_limit!(),
        "; PRAGMA cache_size = ",
        write_pool_cache_size!(),
        "; PRAGMA temp_store = MEMORY"
    );
    const OWNED_READ_PRAGMAS: &str = concat!(
        "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; ",
        "PRAGMA journal_size_limit = ",
        wal_journal_size_limit!(),
        "; PRAGMA cache_size = ",
        read_pool_cache_size!(),
        "; PRAGMA temp_store = MEMORY"
    );
    let owned_pragmas = if role == "write" {
        OWNED_WRITE_PRAGMAS
    } else {
        OWNED_READ_PRAGMAS
    };
    options.after_connect(move |connection, _metadata| {
        let owner = owner.clone();
        Box::pin(async move {
            if let Some(owner) = owner {
                connection.lock_handle().await?.create_collation(
                    "intent_daemon_ownership",
                    move |left, right| {
                        let _keep_alive = &owner;
                        left.cmp(right)
                    },
                )?;
                // Neither pool sets `auto_vacuum`: `create_database_file`
                // establishes it once (see `connect_write_owned`). Runs before
                // `connection_tracking::install` so connect PRAGMAs never
                // pollute connection openers or RPC statement counts.
                sqlx::query(owned_pragmas)
                    .persistent(false)
                    .execute(&mut *connection)
                    .await?;
            }
            connection_tracking::install(connection, role).await?;
            Ok(())
        })
    })
}

/// Attach the lease to both future connection creation and the actual `SQLite`
/// handle. `SQLx`'s collation registration uses `sqlite3_create_collation_v2`: its
/// destructor drops the captured Arc only when `SQLite` destroys the connection,
/// even after `PoolConnection::detach` or cancellation of the Rust query future.
/// A pool-only `after_connect` capture would miss those lifetimes. This private
/// collation is never selected by our schema/queries, so it changes no ordering.
fn retain_owner(
    options: SqliteConnectOptions,
    owner: Option<std::sync::Arc<daemon_ownership::DaemonOwnership>>,
) -> SqliteConnectOptions {
    match owner {
        Some(owner) => options.collation("intent_daemon_ownership", move |left, right| {
            let _keep_alive = &owner;
            left.cmp(right)
        }),
        None => options,
    }
}

/// Encode tags as a JSON-array TEXT column.
pub(crate) fn tags_to_db(tags: &[String]) -> Result<String> {
    serde_json::to_string(tags).map_err(|e| Error::Internal(format!("encode tags failed: {e}")))
}

/// Decode tags from a JSON-array TEXT column.
pub(crate) fn tags_from_db(s: &str) -> Result<Vec<String>> {
    serde_json::from_str(s).map_err(|e| Error::Internal(format!("decode tags failed: {e}")))
}

/// Encode an enum to its `lowercase/snake_case` string DB form via serde.
pub(crate) fn enum_to_db<T: serde::Serialize>(v: &T) -> Result<String> {
    serde_json::to_value(v)
        .ok()
        .and_then(|x| x.as_str().map(std::string::ToString::to_string))
        .ok_or_else(|| Error::Internal("failed to encode enum".to_string()))
}

/// Decode an enum from its string DB form via serde.
pub(crate) fn enum_from_db<T: serde::de::DeserializeOwned>(s: &str) -> Result<T> {
    serde_json::from_value(serde_json::Value::String(s.to_string()))
        .map_err(|e| Error::Internal(format!("failed to decode enum '{s}': {e}")))
}

fn elapsed_ms(started: std::time::Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}
