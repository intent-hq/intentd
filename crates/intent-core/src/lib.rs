//! intent-core — domain vocabulary for intentd.
//!
//! Leaf crate: it depends on no other workspace crate (§3.2 rule 1). It defines
//! entity ids, the error type, configuration, the wire-facing domain structs,
//! and the cross-layer traits (`WorkspaceApi`, `ContextEngine`) that higher
//! layers implement and consume.

/// Test-binary-wide guard: export `NODE_DISABLE_COMPILE_CACHE=1` before any
/// test runs. `path_utils::login_shell_dirs()` spawns the user's interactive
/// login shell, whose rc files may run node CLIs (nvm/npm, ng completion);
/// those inherit this and skip `module.enableCompileCache()`, which would
/// otherwise leave a `node-compile-cache/` residue at the TMPDIR root.
#[cfg(test)]
#[ctor::ctor(unsafe)]
fn disable_node_compile_cache() {
    std::env::set_var("NODE_DISABLE_COMPILE_CACHE", "1");
}

pub mod agent_configs;
pub(crate) mod agent_logs;
pub mod agent_rpc;
pub mod agent_runtime;
pub mod agent_tmp;
pub mod ansi;
pub mod apps;
pub mod blob;
pub mod browser_message;
pub mod caller;
pub mod chief_cwd;
pub mod cli_env;
pub mod clock;
pub mod cloud_session;
pub mod condensed_timeline;
pub mod config;
pub mod conversation_goal;
pub mod daemon_only_metadata;
pub mod discovery_cache;
pub mod discussion;
pub mod egress;
pub mod error;
pub mod events;
pub mod execution;
pub mod fd_limit;
pub mod git_remote_url;
pub mod host_membership;
pub mod human_author;
pub mod ids;
pub mod io_priority;
pub mod link_traffic;
pub mod machine_calls;
pub mod machine_load;
pub mod machine_order;
pub mod machine_selection;
pub mod machines;
pub mod media;
pub mod message_block_page;
pub mod model;
pub mod native_review;
pub mod node_invite;
pub mod node_link;
pub mod nodes;
pub mod note_read_bounds;
pub mod path_utils;
pub mod placement;
pub mod priority;
pub mod process_policy;
pub mod prompt_breakdown;
pub mod pull_request_key;
pub use egress::{
    is_blocked_ip, is_cloud_metadata_ip, EgressAllowEntry, EgressAllowlist, EgressBlockReason,
    EgressPolicy, EGRESS_ALLOWLIST_ENV,
};
pub use pull_request_key::{pull_request_key, PullRequestSelector};
#[doc(hidden)]
pub mod queue_visibility_contract;
pub mod remote_launch;
pub mod replay_preview;
pub mod repo_ref;
pub mod review_monitor;
pub mod sandbox_idle;
pub mod script_lists;
pub mod script_monitor;
pub mod script_output;
pub mod terminal_targets;
pub use script_monitor::{ScriptMonitor, ScriptMonitorTrigger};
pub mod gitlab_child_git;
pub mod repository_checkout;
pub mod repository_context;
#[doc(hidden)]
pub mod repository_request;
pub mod repository_resource_pages;
pub mod request_scope;
pub mod secrets;
pub mod server_control;
pub mod settings_file;
pub mod shutdown;
pub mod slug;
pub mod startup;
pub mod storage;
pub mod tailcat;
pub mod tenant_fence;
pub mod tenant_kind;
pub use tenant_kind::{
    orchestrator_head_execution_refusal_message, parse_orchestrator_allow_head_execution,
    CatalogScope, HeadExecutionPolicy, HostCatalogPolicy, HostIsolationPolicy, TenantKind,
    CLOUD_MANAGED_CODE, ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV, TUNNEL_ORCHESTRATOR_REFUSAL_BODY,
};
pub mod test_isolation;
pub mod text_field_page;
pub mod tilde;
pub(crate) mod traits;
pub mod transfer;
pub mod turn_attachments;
pub mod workload;

pub use agent_configs::{
    agent_configs_root, create_agent_configs_dir, is_npx_launch_dir_name, sweep_agent_configs,
    NPX_LAUNCH_DIR_PREFIX,
};
pub use agent_logs::{
    agent_logs_root, create_agent_log_dir, current_agent_log_file_name, open_agent_log_file,
    sweep_agent_logs, AGENT_LOG_RETENTION_DAYS,
};
pub use agent_tmp::{
    agent_tmp_root, detach_agent_tmp_dir, discard_agent_tmp_dir, keep_agent_tmp_dir,
    prepare_agent_tmp_root, remove_agent_tmp_dir, sweep_agent_tmp_root, AgentTempDir,
    AgentTmpRemoval, AGENT_TMP_ENV_KEYS, AGENT_TMP_MAX_IDLE,
};
pub use caller::{
    current_caller, is_human_authored_metadata, project_queue_for_caller,
    queue_attribution_visible_to, queue_attribution_with, queue_contents_visible_to,
    queue_entry_attribution, queue_processing_event_attribution, queue_processing_event_metadata,
    queue_visible_to, redact_self_queue_events, spawn_daemon, spawn_daemon_carrying_scope,
    spawn_detached, spawn_with_current_caller_carrying_scope, with_caller, Caller,
    QueueAttribution, QUEUE_AUTHOR_UNKNOWN_HUMAN_KEY, SELF_QUEUE_DELIVERY_MESSAGE,
};
pub use chief_cwd::{chief_cwd_root, create_chief_cwd_dir, sweep_chief_cwd};
pub use clock::{
    iso_from_unix_secs, iso_minus_ms, iso_minutes_ago, iso_ms_from_now, iso_plus_ms, now_epoch_ms,
    now_iso, parse_iso,
};
pub use config::Config;
pub use discovery_cache::DiscoveryCache;
pub use error::{
    BaseRefreshErrorCategory, BaseRefreshFailure, CloneErrorCategory, Error,
    IdentityProofErrorKind, InviteErrorKind, LinearErrorKind, PlainFolderPathReason,
    PlainFolderPathRejection, ProviderProfileFailure, Result, RetireLocalWork, RetireRefusal,
    RetireRefusalMachine, RetireRefusalReason, SchemaMismatch,
};
pub use events::is_known_event_type;
pub use git_remote_url::GitRemoteUrl;
pub use host_membership::{
    EventDeliveryAccess, HostInvite, HostMember, HostMemberRole, HostMembershipState, HostRole,
    InviteScope, PrincipalRevocation,
};
pub use ids::is_home_record_id;
pub use ids::{
    AgentId, ClientId, ExecutorCredentialId, HomeId, HookId, NoteId, PrMonitorId, PrincipalId,
    WorkspaceGitRootId, WorkspaceId, CHIEF_WORKSPACE_ID, HOME_RECORD_PREFIX,
};
pub use message_block_page::{
    page_message_block, MessageBlockPage, AGENT_MESSAGE_BLOCK_MAX_BYTES, MESSAGE_BLOCK_MAX_BYTES,
    MESSAGE_BLOCK_MIN_BYTES,
};
pub use model::asset_extension_from_mime;
pub use model::extract_spec_task_ids;
pub use model::harness_supports_repository_guidance;
pub use model::harness_uses_repository_monitor_guidance;
#[doc(hidden)]
pub use model::harness_versions_after_current;
pub use model::token_usage_reported;
pub use model::GithubRepoCreate;
pub use model::MessageOrigin;
pub use model::CURRENT_HARNESS_VERSION;
pub use model::DISMISSED_QUESTIONS_MESSAGE_ID_KEY;
pub use model::LAST_SEEN_MESSAGE_ID_KEY;
pub use model::LAST_SENDER_MACHINE_HINT_KEY;
pub use model::MAX_DELEGATION_DEPTH;
pub use model::PENDING_ARCHIVE_SCRIPT_NOTICE_KEY;
pub use model::PENDING_HOME_MOVED_NOTICE_KEY;
pub use model::PENDING_PROPOSALS_KEY;
pub use model::PENDING_QUESTIONS_MESSAGE_ID_KEY;
pub use model::PENDING_WORKSPACE_PURGE_NOTICE_KEY;
pub use model::PROPOSAL_CREATED_WORKSPACES_KEY;
pub use model::PROPOSAL_OUTCOME_APPLIED;
pub use model::PROPOSAL_OUTCOME_DISMISSED;
pub use model::PROPOSAL_RESOLUTIONS_KEY;
pub use model::REPOSITORY_GUIDANCE_HARNESS_VERSIONS;
pub use model::REPOSITORY_MONITOR_GUIDANCE_HARNESS_VERSIONS;
pub use model::SECRET_REQUEST_RESOLUTIONS_KEY;
pub use model::WORKSPACE_PURGED_STATUS_MESSAGE;
pub use model::WORKSPACE_STATUS_MESSAGE_MAX_LENGTH;
pub use model::{
    cap_json_value, fit_agent_list_frame, format_key_bytes_table, last_tool_use_preview,
    note_bounded_row, note_list_slim_row, serialized_key_bytes, slim_body_size, slim_heavy_body,
    truncated_content_len, AgentDelegatedCounts, AgentListFrameFit, AgentListRowScope,
    AgentOrphanedDelegatedCounts, AgentParentDelegatedCounts, AgentScopeCounts,
    ConversationProjection, NoteListProjection, AGENT_LIST_FRAME_BUDGET_BYTES,
    AGENT_LIST_NAME_CAP_BYTES, AGENT_LIST_PREVIEW_BUDGET_BYTES, AGENT_LIST_PREVIEW_FLOOR_BYTES,
    AGENT_LIST_ROW_BUDGET_BYTES, AGENT_LIST_ROW_KEYS, AGENT_LIST_ROW_METADATA_KEYS,
    NOTE_LIST_PREVIEW_CHARS, SLIM_PAGE_BUDGET_BYTES, SLIM_PROJECTION_BUDGET_BYTES,
};
pub use model::{chief_prompt_version, CHIEF_PROMPT_VERSION_KEY};
pub use model::{chief_workspace, CHIEF_WORKSPACE_TIMESTAMP};
pub use model::{lift_app_message_id, USER_APP_MESSAGE_ID_KEY};
pub use model::{lift_from_principal_id, FROM_PRINCIPAL_ID_KEY};
pub use model::{normalize_workspace_label, WORKSPACE_LABEL_MAX_CHARS, WORKSPACE_LABEL_PINNED};
pub use model::{
    ActorType, AgentActivity, AgentCreateExtra, AgentDelegateInput, AgentLite, AgentMessage,
    AgentMetadata, AgentSession, AgentStatus, AgentWakeCreateOptions, AgentWakeOrCreateInput,
    AuthorType, BatchTaskEntry, BatchTaskOptions, CheckoutMode, Client, ClientHostInfo, Comment,
    CommentAddResult, CommentAnchor, CommentAnchorType, CommentDeleteResult,
    CommentGetThreadResult, CommentListResult, CommentLocation, CommentResolveThreadResult,
    CommentRespondResult, CommentRespondThread, CommentStatus, CommentThread, CommentThreadSummary,
    CommentType, CommentWire, CommitSavedTo, ContentType, ContextItem, ContextLink,
    ContextLinkKind, ContextUsage, CreatedTaskEntry, CrossWorkspaceSearch, DiskUsageBreakdownEntry,
    Draft, Event, EventActor, EventQueryParams, EventSubscribeResult, EventUnsubscribeResult,
    ExitReason, FileActivity, FileStatus, GitAgentCommitResult, GitBranchStatus, GitBranches,
    GitFileStatus, GitMergeConflicts, GitPullResult, GitStatus, Hook, HookListRow, HookState,
    HookSummary, InitialAgentLaunchFailure, KnownRepo, LineAttributionAuthor,
    LineAttributionComputeResult, LineAttributionData, LineAttributionInfo, ModelImage, Note,
    NoteAddInput, NoteAddResult, NoteCreate, NoteCreateResult, NoteDeleteResult, NoteEditInput,
    NoteEditLinesInput, NoteEditLinesResult, NoteEditResult, NoteMetadata, NoteMoveResult,
    NoteRestoreVersionResult, NoteSetContentResult, NoteTaskRow, NoteUpdateInput,
    NoteUpdateMetadataResult, NoteVersion, NoteVersionAuthor, NoteVersionSummary, NoteVisibility,
    PendingProposal, PrMonitor, PrMonitorState, ProjectType, PullRequestInfo, PullRequestStatus,
    PullRequestWorkspace, ReadAssetResult, RepoConfig, RepoScript, RepoScriptCategory,
    RepoScriptMode, SaveAssetResult, Script, ScriptArchiveFilter, ScriptCreateParams,
    ScriptLastRun, ScriptMode, ScriptPurpose, ScriptRemoteAuthor, ScriptRunOutcome,
    ScriptRuntimeState, ScriptStartedBy, ScriptStatus, SessionStats, SetupScript,
    SetupScriptGeneratedBy, TaskAgentLink, TaskAssignAgentResult, TaskConvertBlocksResult,
    TaskCreatePrerequisiteResult, TaskGetMyTaskResult, TaskListPage, TaskListResult,
    TaskMarkAsTaskResult, TaskMetadata, TaskRemoveAgentFromAllTasksResult, TaskSetRelationsResult,
    TaskStatus, TaskSubtask, TaskUpdateNoteStatusResult, TaskUpdateResult, TaskUpdateStatusResult,
    TokenUsage, TokenUsageCrossFilterRow, TokenUsageTotals, TopChangedFile, UsageCost, Workspace,
    WorkspaceActivity, WorkspaceAgentInfo, WorkspaceAgentSummary, WorkspaceAttention,
    WorkspaceCreate, WorkspaceCreateAttachment, WorkspaceCreateAttachmentKind,
    WorkspaceCreateImportSession, WorkspaceCreateImportedSession, WorkspaceCreateInitialAgent,
    WorkspaceCreateOrigin, WorkspaceCreateOriginRequest, WorkspaceCreateProposalOutcome,
    WorkspaceCreateResult, WorkspaceDiskUsage, WorkspaceDisplayStatus, WorkspaceEventSummary,
    WorkspaceGitRoot, WorkspaceGitRootSource, WorkspaceListFilter, WorkspaceSetupState,
    WorkspaceSetupStatus, WorkspaceStatus, WorkspaceTask, WorkspaceTaskStats, WorkspaceUpdate,
    PROPOSAL_ORIGIN_NOT_RESOLVED, SUPPORTED_ASSET_MIME_TYPES,
};
pub use model::{
    AgentListPage, AgentListSelection, AGENT_LIST_DEFAULT_LIMIT, AGENT_LIST_MAX_LIMIT,
    AGENT_LIST_PAGE_BUDGET_BYTES, AGENT_QUEUE_DEFAULT_LIMIT, AGENT_QUEUE_MAX_LIMIT,
    AGENT_QUEUE_PAGE_BUDGET_BYTES,
};
pub use model::{AnchorContext, SuggestionDiff, WorkspaceDiffSummary, WorkspaceDiffSummaryFile};
pub use model::{
    BrowserTab, BrowserTabInput, BrowserTabSize, BrowserTabSyncResult, BrowserTabUpsertOutcome,
    BrowserTabVisibility,
};
pub use model::{HomeState, WorkspaceHome};
pub use model::{
    InvitePin, InviteProofClaim, Principal, PrincipalCredential, PrincipalIdentity,
    WorkspaceInvite, WorkspaceMember, WorkspaceMembership, WorkspaceRole,
};
pub use model::{
    WorkspacePage, WorkspacePullRequestsPage, WORKSPACE_LIST_BUDGET_BYTES,
    WORKSPACE_LIST_DEFAULT_LIMIT, WORKSPACE_LIST_MAX_LIMIT, WORKSPACE_PULL_REQUESTS_BUDGET_BYTES,
    WORKSPACE_PULL_REQUESTS_DEFAULT_LIMIT, WORKSPACE_PULL_REQUESTS_MAX_LIMIT,
};
pub use model::{MODEL_IMAGE_MAX_EDGE, MODEL_IMAGE_MAX_EDGE_LIMIT};
pub use model::{NEWEST_HARNESS_VERSION, STAGED_HARNESS_VERSION};
pub use model::{
    TOKEN_USAGE_MAX_AGENTS, TOKEN_USAGE_OTHER_AGENT_ID, WORKSPACE_AGENT_SUMMARY_CAP,
    WORKSPACE_LIST_PR_CAP, WORKSPACE_LIST_PR_KEYS, WORKSPACE_LIST_ROW_BUDGET_BYTES,
    WORKSPACE_LIST_ROW_KEYS,
};
pub use native_review::{
    NativeReviewBranchIdentity, NativeReviewBranchTarget, NativeReviewDetails,
    NativeReviewExecuteExtension, NativeReviewExecution, NativeReviewGitReceipt,
    NativeReviewOutcome, NativeReviewPreparation, NativeReviewPrepareExtension,
    NativeReviewPublication, NativeReviewStage, NativeReviewState, NativeReviewTransport,
};
pub use path_utils::{
    canonical_path_starts_with, canonicalize, canonicalize_async, prewarm_login_shell_path,
    simplify_path, strip_canonical_prefix,
};
pub use repo_ref::RepoRef;
pub use repository_context::{
    resolve_review_selection, ExecutionScope, HistoricalTargetProvenance, HistoricalTargetSource,
    RepositoryAvailability, RepositoryCapability, RepositoryCapabilityState,
    RepositoryConnectionScope, RepositoryContext, RepositoryContextRevision,
    RepositoryEndpointResolution, RepositoryOperation, RepositoryProvider, RepositoryRemote,
    RepositoryRemoteEndpoint, RepositoryResourceKind, RepositoryRootContext, RepositoryRootId,
    RepositoryRootKind, RepositoryTarget, RepositoryTargetContext, RepositoryUnavailableReason,
    RepositoryUnresolvedReason, ReviewSelectionOutcome, ReviewSelectionRequiredReason,
    ReviewSelectionResolution, ReviewSelectionSource, ReviewTarget, SavedReviewSelection,
};
pub use secrets::{
    create_dir_private, scale_secret_store_timeout, secret_store_timeout, write_private,
    write_private_hidden, FileSecretStore, InMemorySecretStore, SecretStore, SharedSecretStore,
    WithoutHostCredentials,
};
pub use server_control::{
    InviteLinkBuilder, InviteLinkEnvelope, ResolvedInviteLinkEnvelope, ServerControl,
};
pub use settings_file::{
    LegacySettings, SettingsFile, DEFAULT_CONFIG_TEMPLATE, LEGACY_SETTINGS_PATHS,
};
pub use tilde::{expand_tilde, expand_tilde_string, expand_tilde_with};
pub use traits::{
    browser_navigation_actions, AgentReverseDispatch, BoxFuture, ContextEngine, ContextError,
    EngineAvailability, GitDiffPage, PublishEvent, ResolvedClient, RetrieveRequest, RetrieveResult,
    RetrievedItem, ReverseClientConnections, ReverseConnectionInfo, ReverseConnectionSnapshot,
    ReverseDispatchError, ReverseLiveClient, ReverseRoute, ReverseTarget, UserSpecialistsSnapshot,
    WorkspaceApi, HOOK_VALIDATION_BUDGET_PARAM,
};
pub use turn_attachments::{
    is_workspace_api_input, new_attachment_id, AttachmentPolicy, TurnAttachment,
    TurnAttachmentRegistry, ATTACHMENT_ID_KEY,
};

pub mod desktop;
