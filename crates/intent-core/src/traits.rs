//! Cross-layer traits implemented by higher crates (§3.2, §6.8).

use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::ids::{
    AgentId, ClientId, HookId, NoteId, PrMonitorId, PrincipalId, WorkspaceGitRootId, WorkspaceId,
};
use crate::model::{
    AgentDelegateInput, AgentDelegatedCounts, AgentListRowScope, AgentLite, AgentScopeCounts,
    AgentSession, BrowserTab, BrowserTabInput, ClientHostInfo, CommentAddResult,
    CommentDeleteResult, CommentGetThreadResult, CommentListResult, CommentResolveThreadResult,
    CommentRespondResult, ContextItem, Draft, EventQueryParams, EventSubscribeResult,
    EventUnsubscribeResult, GitAgentCommitResult, GitBranchStatus, GitBranches, GitMergeConflicts,
    GitPullResult, GitStatus, InvitePin, InviteProofClaim, LineAttributionComputeResult,
    LineAttributionData, MessageOrigin, Note, NoteAddInput, NoteAddResult, NoteCreate,
    NoteCreateResult, NoteDeleteResult, NoteEditInput, NoteEditLinesInput, NoteEditLinesResult,
    NoteEditResult, NoteMoveResult, NoteRestoreVersionResult, NoteSetContentResult, NoteTaskRow,
    NoteUpdateInput, NoteUpdateMetadataResult, NoteVersion, NoteVersionSummary, ProjectType,
    PullRequestWorkspace, ReadAssetResult, RepoConfig, SaveAssetResult, ScriptCreateParams,
    SetupScript, TaskAgentLink, TaskAssignAgentResult, TaskConvertBlocksResult,
    TaskCreatePrerequisiteResult, TaskGetMyTaskResult, TaskListPage, TaskListResult,
    TaskMarkAsTaskResult, TaskRemoveAgentFromAllTasksResult, TaskSetRelationsResult,
    TaskUpdateNoteStatusResult, TaskUpdateResult, TaskUpdateStatusResult, TokenUsage, Workspace,
    WorkspaceCreate, WorkspaceCreateResult, WorkspaceEventSummary, WorkspaceListFilter,
    WorkspacePullRequestsPage, WorkspaceSetupStatus, WorkspaceTask, WorkspaceUpdate,
};
use crate::repo_ref::RepoRef;

/// Read-only snapshot and change stream for a row-backed user specialists
/// tier (used by `intentd-server` tenants where user specialists live in
/// Postgres instead of `~/.intent/specialists`).
pub trait UserSpecialistsSnapshot: Send + Sync + std::fmt::Debug {
    /// Every user-tier `(id -> raw markdown content)` currently in the tier.
    fn list(&self) -> std::collections::BTreeMap<String, String>;

    /// Raw markdown content of one user-tier specialist, if present.
    fn get(&self, id: &str) -> Option<String>;

    /// Monotonic counter incremented on every committed create/edit/delete.
    fn revision(&self) -> u64;

    /// Resolves to `true` once [`Self::revision`] differs from `seen`, or
    /// `false` if the backing store has been closed. Cancel-safe.
    fn wait_changed(&self, seen: u64) -> BoxFuture<'_, bool>;
}

/// Boxed, `Send` future — keeps [`WorkspaceApi`] object-safe so it can be held
/// as `Arc<dyn WorkspaceApi>` (the agent→BE callback handle, §6.8).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Paging request of one `git.diffs` / `git.branchDiff` read (PROTOCOL §5.6
/// "Response budget").
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GitDiffPage {
    /// Result budget; clamped into [64 KiB, 480,000], 480,000 when `None`.
    pub max_bytes: Option<usize>,
    /// Resumes after the file list a previous page cut (that page's trailing
    /// `{ "nextToken" }` entry).
    pub next_token: Option<String>,
}

/// `hook.schedule` param the `ws.hook.schedule` binding sets to the calling
/// eval's remaining budget (ms, less a reply reserve): the first run is cut
/// to it so the call cannot outlive its eval with nothing persisted.
pub const HOOK_VALIDATION_BUDGET_PARAM: &str = "validationBudgetMs";

/// The single shared service surface (§6.8, "one impl, two front doors"): the
/// transport JSON-RPC router and the agent→BE MCP callback both dispatch to the
/// same `WorkspaceApi`, so an agent calling `note.*`/`task.*`/`comment.*`/
/// `agent.delegate`/event queries reuses the FE's service logic without a
/// dependency cycle. Defined here in the leaf crate so `intent-acp` can hold an
/// `Arc<dyn WorkspaceApi>`; the real, store-backed implementation lives in
/// `intent-services` (§3.2 rule 3). The default bodies return an internal error
/// so downstream stubs compile until they override these methods.
pub trait WorkspaceApi: Send + Sync {
    /// Files and git on the home (monorepo `docs/protocol/node-link.md`,
    /// "Files and git on the home"): run `method` on the home machine of the
    /// workspace its params name, and answer with the machine's own result
    /// or error. `None` when the call runs here: no home on a machine, a
    /// method that is not routed, or homes switched off. Never routed by
    /// default.
    fn home_route<'a>(
        &'a self,
        method: &'a str,
        params: &'a serde_json::Map<String, serde_json::Value>,
    ) -> BoxFuture<
        'a,
        Option<std::result::Result<serde_json::Value, crate::node_link::HomeCallFailure>>,
    > {
        let _ = (method, params);
        Box::pin(async { None })
    }

    /// Whether this daemon's watcher registry watches `id`'s checkout on its
    /// own disk. An orchestrator answers `false` for a workspace homed on a
    /// machine: the home watches it and relays its events. `true` by default.
    fn watches_checkout_here(&self, id: WorkspaceId) -> BoxFuture<'_, bool> {
        let _ = id;
        Box::pin(async { true })
    }

    /// Whether this daemon runs in node mode (`intentd serve --node` or
    /// `daemon.mode = "node"`): the transport then serves only
    /// `NODE_MODE_METHODS` and refuses everything else with `node-mode`.
    /// Fixed for the process lifetime; `false` by default.
    fn node_mode(&self) -> bool {
        false
    }

    /// The kind of tenant this `WorkspaceApi` serves ([`crate::TenantKind`]):
    /// a cloud tenant refuses every credential path and every path that runs
    /// on the server host. Fixed for the tenant's lifetime;
    /// [`crate::TenantKind::SelfHosted`] by default.
    fn tenant_kind(&self) -> crate::TenantKind {
        crate::TenantKind::SelfHosted
    }

    /// Typed host-isolation policy for this `WorkspaceApi`
    /// ([`crate::HostIsolationPolicy`]).
    ///
    /// Defaults to [`crate::HostIsolationPolicy::for_daemon`] based on
    /// [`Self::tenant_kind`] and [`Self::daemon_mode`]; `Services` and server
    /// wrappers override this to carry an explicit single-host orchestrator
    /// `INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION` opt-in.
    fn host_isolation_policy(&self) -> crate::HostIsolationPolicy {
        crate::HostIsolationPolicy::for_daemon(
            self.tenant_kind(),
            self.daemon_mode() == crate::settings_file::DaemonMode::Orchestrator,
        )
    }

    /// Whether this `WorkspaceApi` isolates server `$HOME` plugin and user-skill
    /// catalogs and watchers ([`crate::HostCatalogPolicy`]).
    ///
    /// Returns [`crate::HostCatalogPolicy::TenantIsolated`] for both cloud
    /// tenants and self-hosted orchestrators (`intentd-server`), and
    /// [`crate::HostCatalogPolicy::HostLocal`] for the desktop daemon.
    fn host_catalog_policy(&self) -> crate::HostCatalogPolicy {
        self.host_isolation_policy().catalog
    }

    /// Host-catalog isolation scope pairing [`Self::host_catalog_policy`] with
    /// the isolated bundled-skills root ([`crate::CatalogScope`]).
    ///
    /// Returns [`crate::CatalogScope::HostLocal`] on desktop, and
    /// [`crate::CatalogScope::TenantIsolated`] carrying the tenant's scratch
    /// directory or the orchestrator's data directory on isolated servers.
    fn catalog_scope(&self) -> crate::CatalogScope {
        crate::CatalogScope::from_policy(self.host_catalog_policy(), None)
    }

    /// Whether this `WorkspaceApi` serves its tenant as a replica (stage D,
    /// orchestrator replica mode): another instance holds the tenant lease,
    /// and this one runs none of the tenant's owner work. Fixed for the
    /// tenant's lifetime; `false` by default.
    fn is_replica(&self) -> bool {
        false
    }

    /// On a replica, the instance that holds the tenant lease, as the
    /// replica's lease watcher last read it; `None` once no live lease
    /// exists, and always `None` off a replica.
    fn replica_lease_holder(&self) -> Option<String> {
        None
    }

    /// On a replica, the request-write scope to dispatch every call in
    /// (`ScopeLog::for_replica`), whatever the method's label; `None` off a
    /// replica, where only request-safe calls are scoped.
    fn replica_scope(&self) -> Option<crate::request_scope::ScopeLog> {
        None
    }

    /// On a replica, whether a connection admitted with a per-principal
    /// credential (`token_hash`, bound to `principal_id`, admitted with host
    /// role `admitted_role`) may still be served: the credential is still
    /// active and the principal still has that host role. Reads only (unlike
    /// admission's resolve-and-touch). The owner closes a revoked or removed
    /// principal's connections through its in-process revocation feed, which
    /// a replica does not receive, so the transport checks this on a replica
    /// before each frame and on a timer, and closes the connection when it is
    /// `false` (or the read fails). Any host-role change closes the
    /// connection (the client reconnects with its new role), where the owner
    /// re-reads the role in place. Only called on a replica.
    fn replica_credential_current(
        &self,
        principal_id: crate::PrincipalId,
        token_hash: String,
        admitted_role: crate::HostRole,
    ) -> BoxFuture<'_, Result<bool>> {
        let _ = (principal_id, token_hash, admitted_role);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::replica_credential_current not implemented".to_string(),
            ))
        })
    }

    /// Admit an Intent cloud sign-in on a cloud tenant (monorepo cloud
    /// accounts design §6.2): verify `token` for `tenant`, then mirror the
    /// user as a host member with the token's role and bind its principal.
    /// Only the router mTLS hop calls this. The default refuses: only
    /// services with a cloud authority installed admit cloud sign-ins.
    fn cloud_admit(
        &self,
        token: String,
        tenant: String,
    ) -> BoxFuture<
        '_,
        std::result::Result<
            crate::cloud_session::CloudAdmission,
            crate::cloud_session::CloudRefusal,
        >,
    > {
        let _ = (token, tenant);
        Box::pin(async { Err(crate::cloud_session::CloudRefusal::Unavailable) })
    }

    /// Whether a cloud connection (admitted as `principal_id` with
    /// `admitted_role` under `session`) may still be served: no revocation
    /// this process has seen ends the session, and the mirrored host role is
    /// unchanged. Replicas check it before each frame and on a timer, and a
    /// holder before running a forwarded call (the cloud counterpart of
    /// [`Self::replica_credential_current`]).
    fn cloud_credential_current(
        &self,
        principal_id: crate::PrincipalId,
        session: crate::cloud_session::CloudSession,
        admitted_role: crate::HostRole,
    ) -> BoxFuture<'_, Result<bool>> {
        let _ = (principal_id, session, admitted_role);
        Box::pin(async { Ok(false) })
    }

    /// The running daemon's mode (`daemonMode` in `client.hello`,
    /// `host.status` and `pairing.getInfo`). Fixed for the process lifetime.
    fn daemon_mode(&self) -> crate::settings_file::DaemonMode {
        if self.node_mode() {
            crate::settings_file::DaemonMode::Node
        } else {
            crate::settings_file::DaemonMode::Regular
        }
    }

    /// Whether `client.hello` advertises `remoteMachines: 1`: this daemon
    /// is a backend that can place agents on exposed machines, which needs
    /// the remote feature and node mode off.
    /// `false` by default.
    fn remote_machines_capability(&self) -> bool {
        false
    }

    /// Whether hello advertises `localWhisper: 1`: this build carries the
    /// in-process Whisper engine and the daemon is a regular one, or an
    /// orchestrator where `voice.whisper.allowOnOrchestrator` is on (default
    /// `true`, pinned off on multi-tenant hosts). `false` by default.
    fn local_whisper_capability(&self) -> bool {
        false
    }

    fn desktop_agent_call(
        &self,
        _workspace: WorkspaceId,
        _method: String,
        _args: serde_json::Value,
    ) -> BoxFuture<'_, crate::desktop::DesktopResult<serde_json::Value>> {
        Box::pin(async {
            Err(crate::desktop::DesktopError::new(
                "desktop-unsupported",
                "Desktop control unavailable",
            ))
        })
    }
    fn desktop_client_call(
        &self,
        _method: String,
        _args: serde_json::Value,
        _connection: crate::desktop::DesktopConnection,
    ) -> BoxFuture<'_, crate::desktop::DesktopResult<serde_json::Value>> {
        Box::pin(async {
            Err(crate::desktop::DesktopError::new(
                "desktop-unsupported",
                "Desktop control unavailable",
            ))
        })
    }

    fn repository_checkout_capture(
        &self,
        _query: crate::repository_checkout::CheckoutCaptureQuery,
    ) -> BoxFuture<
        '_,
        Result<
            crate::repository_checkout::CheckoutResult<crate::repository_checkout::CheckoutCapture>,
        >,
    > {
        Box::pin(async { Err(Error::Forbidden("Repository checkout unavailable".into())) })
    }
    fn repository_checkout_projects(
        &self,
        _query: crate::repository_checkout::CheckoutProjectsQuery,
    ) -> BoxFuture<
        '_,
        Result<
            crate::repository_checkout::CheckoutResult<
                crate::repository_checkout::CheckoutProjects,
            >,
        >,
    > {
        Box::pin(async { Err(Error::Forbidden("Repository checkout unavailable".into())) })
    }
    fn repository_checkout_project(
        &self,
        _query: crate::repository_checkout::CheckoutProjectQuery,
    ) -> BoxFuture<
        '_,
        Result<
            crate::repository_checkout::CheckoutResult<
                crate::repository_checkout::CheckoutProjectDetail,
            >,
        >,
    > {
        Box::pin(async { Err(Error::Forbidden("Repository checkout unavailable".into())) })
    }
    fn repository_checkout_branches(
        &self,
        _query: crate::repository_checkout::CheckoutBranchesQuery,
    ) -> BoxFuture<
        '_,
        Result<
            crate::repository_checkout::CheckoutResult<
                crate::repository_checkout::CheckoutBranches,
            >,
        >,
    > {
        Box::pin(async { Err(Error::Forbidden("Repository checkout unavailable".into())) })
    }
    fn repository_checkout_namespaces(
        &self,
        _query: crate::repository_checkout::CheckoutNamespacesQuery,
    ) -> BoxFuture<
        '_,
        Result<
            crate::repository_checkout::CheckoutResult<
                crate::repository_checkout::CheckoutNamespaces,
            >,
        >,
    > {
        Box::pin(async { Err(Error::Forbidden("Repository checkout unavailable".into())) })
    }
    fn repository_checkout_create_project(
        &self,
        _query: crate::repository_checkout::CheckoutCreateProjectQuery,
    ) -> BoxFuture<
        '_,
        Result<
            crate::repository_checkout::CheckoutResult<
                crate::repository_checkout::CheckoutCreatedProject,
            >,
        >,
    > {
        Box::pin(async { Err(Error::Forbidden("Repository checkout unavailable".into())) })
    }
    fn repository_checkout_repo_config(
        &self,
        _query: crate::repository_checkout::CheckoutRepoConfigQuery,
    ) -> BoxFuture<
        '_,
        Result<
            crate::repository_checkout::CheckoutResult<
                crate::repository_checkout::CheckoutRepoConfig,
            >,
        >,
    > {
        Box::pin(async { Err(Error::Forbidden("Repository checkout unavailable".into())) })
    }

    fn repository_checkout_warm(
        &self,
        _query: crate::repository_checkout::CheckoutSelection,
    ) -> BoxFuture<
        '_,
        Result<
            crate::repository_checkout::CheckoutResult<crate::repository_checkout::CheckoutWarm>,
        >,
    > {
        Box::pin(async { Err(Error::Forbidden("Repository checkout unavailable".into())) })
    }
    fn repository_checkout_release(
        &self,
        _query: crate::repository_checkout::CheckoutBinding,
    ) -> BoxFuture<'_, Result<crate::repository_checkout::CheckoutReleased>> {
        Box::pin(async { Err(Error::Forbidden("Repository checkout unavailable".into())) })
    }
    /// Capture a transport-owned repository read connection under its original
    /// caller/credential binding. This carrier alone grants no read authority.
    #[doc(hidden)]
    fn repository_read_connection(
        &self,
        _entry: crate::repository_request::RepositoryWireEntry,
    ) -> Option<std::sync::Arc<dyn crate::repository_request::RepositoryReadConnection>> {
        None
    }

    /// Owner-only policy on the original native application connection.
    fn gitlab_child_git_policy_get(
        &self,
        _query: crate::gitlab_child_git::GitlabChildGitPolicyQuery,
    ) -> BoxFuture<'_, Result<crate::gitlab_child_git::GitlabChildGitPolicy>> {
        Box::pin(async { Err(Error::Forbidden("Child Git policy unavailable".into())) })
    }
    fn gitlab_child_git_policy_set(
        &self,
        _query: crate::gitlab_child_git::GitlabChildGitPolicySet,
    ) -> BoxFuture<'_, Result<crate::gitlab_child_git::GitlabChildGitPolicy>> {
        Box::pin(async { Err(Error::Forbidden("Child Git policy unavailable".into())) })
    }
    /// Transport-private helper branch. Implementations require actual local
    /// owner admission and retain credential proof through final socket output.
    fn gitlab_child_git_credential(
        &self,
        _query: crate::gitlab_child_git::GitlabChildGitCredentialQuery,
    ) -> BoxFuture<'_, Result<crate::gitlab_child_git::GitlabChildGitCredentialResult>> {
        Box::pin(async { Err(Error::Forbidden("Child Git credential unavailable".into())) })
    }

    /// Acquire read-only repository context under the original native connection.
    /// Explicit original-socket resource reads; older implementations refuse.
    fn repository_resource_capture(
        &self,
        _query: crate::repository_request::RepositoryResourceQuery,
    ) -> BoxFuture<'_, Result<crate::repository_request::RepositoryResourceCapture>> {
        Box::pin(async {
            Err(crate::Error::Forbidden(
                "Repository resource reads unavailable".into(),
            ))
        })
    }
    fn repository_resource_detail(
        &self,
        _query: crate::repository_request::RepositoryResourceDetailQuery,
    ) -> BoxFuture<'_, Result<crate::repository_request::RepositoryResourceResult>> {
        Box::pin(async {
            Err(crate::Error::Forbidden(
                "Repository resource reads unavailable".into(),
            ))
        })
    }
    fn repository_resource_release(
        &self,
        _query: crate::repository_request::RepositoryResourceBoundQuery,
    ) -> BoxFuture<'_, Result<crate::repository_request::RepositoryContextReleased>> {
        Box::pin(async {
            Err(crate::Error::Forbidden(
                "Repository resource reads unavailable".into(),
            ))
        })
    }

    fn repository_resource_resolve_known(
        &self,
        _query: crate::repository_resource_pages::RepositoryKnownQuery,
    ) -> BoxFuture<'_, Result<crate::repository_resource_pages::RepositoryKnownSelection>> {
        Box::pin(async {
            Err(crate::Error::Forbidden(
                "Repository resource read unavailable".into(),
            ))
        })
    }

    fn repository_resource_capture_scoped(
        &self,
        _query: crate::repository_resource_pages::RepositoryScopedCaptureQuery,
    ) -> BoxFuture<'_, Result<crate::repository_resource_pages::RepositoryScopedCapture>> {
        Box::pin(async {
            Err(Error::Forbidden(
                "Repository resource reads unavailable".into(),
            ))
        })
    }
    fn repository_resource_detail_scoped(
        &self,
        _query: crate::repository_resource_pages::RepositoryScopedDetailQuery,
    ) -> BoxFuture<'_, Result<crate::repository_resource_pages::RepositoryScopedDetail>> {
        Box::pin(async {
            Err(Error::Forbidden(
                "Repository resource reads unavailable".into(),
            ))
        })
    }
    fn repository_resource_release_scoped(
        &self,
        _query: crate::repository_resource_pages::RepositoryScopedBoundQuery,
    ) -> BoxFuture<'_, Result<crate::repository_request::RepositoryContextReleased>> {
        Box::pin(async {
            Err(Error::Forbidden(
                "Repository resource reads unavailable".into(),
            ))
        })
    }
    fn repository_resource_list(
        &self,
        _query: crate::repository_resource_pages::RepositoryResourceListQuery,
    ) -> BoxFuture<'_, Result<crate::repository_resource_pages::RepositoryResourceList>> {
        Box::pin(async {
            Err(Error::Forbidden(
                "Repository resource reads unavailable".into(),
            ))
        })
    }
    fn repository_resource_discussions(
        &self,
        _query: crate::repository_resource_pages::RepositoryDiscussionsQuery,
    ) -> BoxFuture<'_, Result<crate::repository_resource_pages::RepositoryDiscussions>> {
        Box::pin(async {
            Err(Error::Forbidden(
                "Repository resource reads unavailable".into(),
            ))
        })
    }

    fn repository_context_capture(
        &self,
        query: crate::repository_request::RepositoryContextQuery,
    ) -> BoxFuture<'_, Result<crate::repository_request::RepositoryContextCapture>> {
        let _ = query;
        Box::pin(async { Err(Error::Forbidden("Repository context unavailable".into())) })
    }

    fn repository_context(
        &self,
        query: crate::repository_request::RepositoryContextBoundQuery,
    ) -> BoxFuture<'_, Result<crate::RepositoryContext>> {
        let _ = query;
        Box::pin(async { Err(Error::Forbidden("Repository context unavailable".into())) })
    }

    fn repository_context_release(
        &self,
        query: crate::repository_request::RepositoryContextBoundQuery,
    ) -> BoxFuture<'_, Result<crate::repository_request::RepositoryContextReleased>> {
        let _ = query;
        Box::pin(async { Err(Error::Forbidden("Repository context unavailable".into())) })
    }

    fn native_review_prepare(
        &self,
        _query: crate::repository_request::NativeReviewPrepareQuery,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(crate::Error::Forbidden(
                "Repository review unavailable".into(),
            ))
        })
    }
    fn native_review_execute(
        &self,
        _query: crate::repository_request::NativeReviewExecuteQuery,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(crate::Error::Forbidden(
                "Repository review unavailable".into(),
            ))
        })
    }
    fn native_review_reconcile(
        &self,
        _query: crate::repository_request::NativeReviewBoundQuery,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(crate::Error::Forbidden(
                "Repository review unavailable".into(),
            ))
        })
    }
    fn native_review_release(
        &self,
        _query: crate::repository_request::NativeReviewBoundQuery,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(crate::Error::Forbidden(
                "Repository review unavailable".into(),
            ))
        })
    }
    fn repository_selection_capture(
        &self,
        query: crate::repository_request::RepositorySelectionQuery,
    ) -> BoxFuture<'_, Result<crate::repository_request::RepositorySelectionCapture>> {
        let _ = query;
        Box::pin(async { Err(Error::Forbidden("Repository selection unavailable".into())) })
    }

    fn repository_selection_save(
        &self,
        query: crate::repository_request::RepositorySelectionSaveQuery,
    ) -> BoxFuture<'_, Result<crate::repository_request::RepositorySelectionAttempt>> {
        let _ = query;
        Box::pin(async { Err(Error::Forbidden("Repository selection unavailable".into())) })
    }

    fn repository_selection_reset(
        &self,
        query: crate::repository_request::RepositorySelectionBoundQuery,
    ) -> BoxFuture<'_, Result<crate::repository_request::RepositorySelectionAttempt>> {
        let _ = query;
        Box::pin(async { Err(Error::Forbidden("Repository selection unavailable".into())) })
    }

    fn repository_selection_reconcile(
        &self,
        query: crate::repository_request::RepositorySelectionBoundQuery,
    ) -> BoxFuture<'_, Result<crate::repository_request::RepositorySelectionAttempt>> {
        let _ = query;
        Box::pin(async { Err(Error::Forbidden("Repository selection unavailable".into())) })
    }

    fn repository_selection_release(
        &self,
        query: crate::repository_request::RepositorySelectionBoundQuery,
    ) -> BoxFuture<'_, Result<crate::repository_request::RepositorySelectionReleased>> {
        let _ = query;
        Box::pin(async { Err(Error::Forbidden("Repository selection unavailable".into())) })
    }

    /// List workspaces admitted by `filter` (PROTOCOL §5.1). Retired
    /// workspaces are returned only when `filter.include_retired` is set —
    /// `include_archived` alone never includes them.
    fn list_workspaces(
        &self,
        filter: WorkspaceListFilter,
    ) -> BoxFuture<'_, Result<Vec<Workspace>>> {
        let _ = filter;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::list_workspaces not implemented".to_string(),
            ))
        })
    }

    /// One page of [`Self::list_workspaces`] (`lite: false`) or
    /// [`Self::list_workspaces_lite`] (`lite: true`) rows in `(createdAt,
    /// id)` order (PROTOCOL §5.1 "Paged workspace lists"): at most `limit`
    /// rows (default [`crate::WORKSPACE_LIST_DEFAULT_LIMIT`], maximum
    /// [`crate::WORKSPACE_LIST_MAX_LIMIT`]), stopping early at
    /// [`crate::WORKSPACE_LIST_BUDGET_BYTES`], starting after `next_token`.
    /// `InvalidParams` for a malformed token. The default serves every row
    /// as one page, for test doubles.
    fn list_workspaces_page(
        &self,
        filter: WorkspaceListFilter,
        lite: bool,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<crate::WorkspacePage>> {
        let _ = (limit, next_token);
        Box::pin(async move {
            let workspaces = if lite {
                self.list_workspaces_lite(filter).await?
            } else {
                self.list_workspaces(filter).await?
            };
            Ok(crate::WorkspacePage {
                workspaces,
                next_token: None,
            })
        })
    }

    /// Workspaces linked to the pull request at `url`
    /// (`workspace.findByPullRequest`, PROTOCOL §5.1 "Pull request workspace
    /// lookup"): most recently linked first, archived included, narrowed to the
    /// caller's visible workspaces. `Error::InvalidParams` when `url` is not a
    /// pull-request URL.
    ///
    /// Retired workspaces are included only with `include_retired`.
    fn find_workspaces_by_pull_request(
        &self,
        url: String,
        include_retired: bool,
    ) -> BoxFuture<'_, Result<Vec<PullRequestWorkspace>>> {
        let _ = (url, include_retired);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::find_workspaces_by_pull_request not implemented".to_string(),
            ))
        })
    }

    /// Store-backed workspace rows plus live `activity` and the cheap status
    /// aggregates (`taskStats` via a counting query, derived `displayStatus`)
    /// — no notes/sessions enrichment. Used by
    /// the workspace subscription snapshot so seq-0 cannot emit multi-MB
    /// enriched payloads that HOL the connection writer (observed ~4.5 MiB /
    /// 80 workspaces) while staying self-sufficient for client status
    /// rendering. The heavy card aggregates (`agentSummary`/`diffSummary`) are
    /// omitted; clients treat missing fields as "derive locally / wait for
    /// deltas" (same as a notes-read failure on list). Default falls back to
    /// full `list_workspaces`.
    fn list_workspaces_lite(
        &self,
        filter: WorkspaceListFilter,
    ) -> BoxFuture<'_, Result<Vec<Workspace>>> {
        self.list_workspaces(filter)
    }

    /// Fetch one workspace by id; `NotFound` if absent (PROTOCOL §5.1).
    fn get_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::get_workspace not implemented".to_string(),
            ))
        })
    }

    /// Paged read of a workspace's full merged pull-request pool (workspace +
    /// secondary git roots + non-cancelled PR monitors, unslimmed detail
    /// entries, lifecycle-priority order; PROTOCOL §5.1).
    fn list_workspace_pull_requests(
        &self,
        id: WorkspaceId,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<WorkspacePullRequestsPage>> {
        let _ = (id, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::list_workspace_pull_requests not implemented".to_string(),
            ))
        })
    }

    /// The daemon-owned, in-memory setup-stage state for `id` (§6.5
    /// lifecycle: `pending` → `running` → `completed` | `failed`, or
    /// `skipped`), backing `ws.workspace.details().setupStatus` and the
    /// turn-start setup notice. Synchronous (no I/O); a workspace with no
    /// record in this daemon lifetime — including every workspace created
    /// before boot — reads `state: "unknown"`, which is also the default so
    /// non-services `WorkspaceApi` impls need not implement it.
    fn workspace_setup_status(&self, id: &WorkspaceId) -> WorkspaceSetupStatus {
        let _ = id;
        WorkspaceSetupStatus::unknown()
    }

    /// [`Self::workspace_setup_status`], falling back to the persisted
    /// `workspace:setup:*` events when this daemon lifetime has no record
    /// (a workspace created before the last restart). Still `unknown` when
    /// neither exists.
    fn workspace_setup_status_resolved(
        &self,
        id: WorkspaceId,
    ) -> BoxFuture<'_, WorkspaceSetupStatus> {
        let status = self.workspace_setup_status(&id);
        Box::pin(async move { status })
    }

    /// `workspace.diskUsage`: on-demand cached physical footprint of the
    /// workspace's daemon-managed directory (PROTOCOL §5.1) —
    /// `{ diskUsage?, refreshing }`. A fresh cache entry returns the usage
    /// with `refreshing: false`; a stale or absent entry arms a background
    /// walk and returns `refreshing: true` (the stale value is served when
    /// available). Non-qualifying workspaces (remote, skip-isolation, chief,
    /// never-provisioned directory) return `refreshing: false` with the
    /// field omitted; `NotFound` if the workspace is absent.
    fn workspace_disk_usage(&self, id: WorkspaceId) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_disk_usage not implemented".to_string(),
            ))
        })
    }

    /// `workspace.localChanges`: local git work that archiving or deleting
    /// the workspace would lose or orphan (PROTOCOL §5.1) —
    /// `{ roots: [...], hasUnpushedCommits, hasUncommittedChanges }`. One
    /// row per evaluated root: the primary worktree first (skipped when the
    /// workspace is remote or the worktree is not a git repository), then
    /// every registered secondary git root in `gitRoot.list` order (always
    /// evaluated — registered paths are host-local by construction). Each
    /// row carries `kind`, `gitRootId` (secondary only), `path`, and the
    /// per-repository signals (`branch?`, `hasRemoteRefs`, `unpushedCount`,
    /// `uncommittedCount`); a root that cannot be read yields an `error` row
    /// with zero counts instead of failing the call. `NotFound` only if the
    /// workspace is absent.
    fn workspace_local_changes(&self, id: WorkspaceId) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_local_changes not implemented".to_string(),
            ))
        })
    }

    /// `workspace.transfer.plan`: read-only preview of a workspace transfer
    /// (PROTOCOL §5.1) — the versioned [`crate::transfer::TransferManifest`]
    /// plus a size estimate broken down as DB row bytes + asset bytes +
    /// estimated git bundle bytes, and non-blocking pre-flight warnings.
    /// No side effects; `NotFound` if the workspace is absent.
    fn workspace_transfer_plan(
        &self,
        id: WorkspaceId,
    ) -> BoxFuture<'_, Result<crate::transfer::TransferPlan>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_transfer_plan not implemented".to_string(),
            ))
        })
    }

    /// `workspace.import.begin`: validate a transfer archive's manifest
    /// header (format version, exact creating-intentd-version match, id
    /// collision) and open a staged import session (PROTOCOL §5.1). Returns
    /// `{ importId, maxChunkBytes }`.
    fn workspace_import_begin(
        &self,
        manifest: serde_json::Value,
        archive_size_bytes: u64,
        archive_sha256: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (manifest, archive_size_bytes, archive_sha256);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_import_begin not implemented".to_string(),
            ))
        })
    }

    /// `workspace.import.chunk`: stage one seq-numbered base64 slice of the
    /// archive; retrying a seq is idempotent (PROTOCOL §5.1). Returns
    /// `{ importId, seq, receivedBytes }`.
    fn workspace_import_chunk(
        &self,
        import_id: String,
        seq: u64,
        data: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (import_id, seq, data);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_import_chunk not implemented".to_string(),
            ))
        })
    }

    /// `workspace.import.commit`: verify the assembled archive's checksum,
    /// unpack it, and atomically import the workspace — rows in one
    /// transaction, then assets, git materialization, and boot-style
    /// rehydration (PROTOCOL §5.1). Returns `{ workspace, importedRows,
    /// interruptedAgents, rehydrated }`.
    fn workspace_import_commit(
        &self,
        import_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = import_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_import_commit not implemented".to_string(),
            ))
        })
    }

    /// `workspace.import.abort`: delete a staged import's session and
    /// staging directory; idempotent (PROTOCOL §5.1). Returns
    /// `{ importId, aborted }`.
    fn workspace_import_abort(
        &self,
        import_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = import_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_import_abort not implemented".to_string(),
            ))
        })
    }

    /// `workspace.export.start`: stop the workspace's agents and build the
    /// transfer zip archive on a background task (PROTOCOL §5.1); progress
    /// and outcome travel on `workspace:transfer:progress` / `:ready` /
    /// `:failed` events. Returns `{ exportId, maxChunkBytes }` immediately.
    fn workspace_export_start(&self, id: WorkspaceId) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_export_start not implemented".to_string(),
            ))
        })
    }

    /// `workspace.export.read`: serve one seq-numbered base64 chunk of a
    /// ready export archive; idempotent per seq (PROTOCOL §5.1). Returns
    /// `{ exportId, seq, totalChunks, data }`.
    fn workspace_export_read(
        &self,
        export_id: String,
        seq: u64,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (export_id, seq);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_export_read not implemented".to_string(),
            ))
        })
    }

    /// `workspace.export.finalize`: settle the source after a successful
    /// relay — unwind WIP snapshots, delete staging, apply the optional
    /// final status message, and archive the workspace when requested
    /// (PROTOCOL §5.1). Returns `{ exportId, finalized, workspace }`.
    fn workspace_export_finalize(
        &self,
        export_id: String,
        archive_source: bool,
        final_status_message: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (export_id, archive_source, final_status_message);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_export_finalize not implemented".to_string(),
            ))
        })
    }

    /// `workspace.export.abort`: cancel an export — staging deleted, WIP
    /// snapshots unwound, workspace left usable (agents stay stopped);
    /// idempotent (PROTOCOL §5.1). Returns `{ exportId, aborted }`.
    fn workspace_export_abort(
        &self,
        export_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = export_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_export_abort not implemented".to_string(),
            ))
        })
    }

    /// Create a workspace from wire input, filling ids/defaults, and
    /// orchestrate the optional initial agent — created and its prompt
    /// delivered inside the same idempotency scope, so `initialAgent` is
    /// present in the result iff an agent was created (PROTOCOL §5.1).
    ///
    /// `idempotency_key` is the optional `params.idempotencyKey` (design note TB-0
    /// §5): when present and previously recorded, the original result is returned
    /// without re-executing; soft-launch when absent (warn + execute).
    fn create_workspace(
        &self,
        input: WorkspaceCreate,
        idempotency_key: Option<String>,
    ) -> BoxFuture<'_, Result<WorkspaceCreateResult>> {
        let _ = (input, idempotency_key);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::create_workspace not implemented".to_string(),
            ))
        })
    }

    /// Apply a partial update to a workspace (PROTOCOL §5.1).
    fn update_workspace(
        &self,
        id: WorkspaceId,
        update: WorkspaceUpdate,
    ) -> BoxFuture<'_, Result<Workspace>> {
        let _ = (id, update);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::update_workspace not implemented".to_string(),
            ))
        })
    }

    /// Delete a workspace by id; `NotFound` if absent (PROTOCOL §5.1).
    fn delete_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<()>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::delete_workspace not implemented".to_string(),
            ))
        })
    }

    /// Schedule a workspace deletion after a grace window (PROTOCOL §5.1):
    /// registers an in-memory pending deletion with deadline
    /// `now + undo_delay_ms` (clamped to the 60s cap) and returns the ISO
    /// `deleteAt` deadline. Re-scheduling while pending is idempotent (returns
    /// the existing deadline). On expiry the daemon runs the immediate-delete
    /// cascade ([`WorkspaceApi::delete_workspace`]). Never persisted — a
    /// daemon restart drops the pending deletion.
    fn schedule_workspace_delete(
        &self,
        id: WorkspaceId,
        undo_delay_ms: u64,
    ) -> BoxFuture<'_, Result<String>> {
        let _ = (id, undo_delay_ms);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::schedule_workspace_delete not implemented".to_string(),
            ))
        })
    }

    /// Cancel a pending workspace deletion (PROTOCOL §5.1). Returns `true`
    /// when a pending deletion was cancelled, `false` when nothing was
    /// pending (already committed, or never scheduled) — a non-error,
    /// race-safe outcome.
    fn cancel_workspace_delete(&self, id: WorkspaceId) -> BoxFuture<'_, Result<bool>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::cancel_workspace_delete not implemented".to_string(),
            ))
        })
    }

    /// Archive a workspace (status→archived) (PROTOCOL §5.1).
    ///
    /// `caller_agent_id` names the agent that initiated the archive (the
    /// agent-facing `ws.workspace.archive` host: the MCP front door and the
    /// background-hook runtime); it is excluded from the graceful interrupt
    /// sweep so an agent archiving its own workspace is not interrupted
    /// mid-tool-call. The RPC front door (FE/iOS) passes `None`, which
    /// interrupts every in-flight turn in the workspace.
    fn archive_workspace(
        &self,
        id: WorkspaceId,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<Workspace>> {
        let _ = (id, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::archive_workspace not implemented".to_string(),
            ))
        })
    }

    /// The retired workspace a call is scoped to, if any (PROTOCOL §5.1
    /// "Retired workspaces" read-only gate): `workspace_id` when that
    /// workspace is `Retired`, else the workspace of `agent_id` when it is
    /// `Retired`, else `None`. One cheap store read; the default (non-store
    /// impls) reports nothing retired.
    fn retired_workspace_for(
        &self,
        workspace_id: Option<WorkspaceId>,
        agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<Option<WorkspaceId>>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async { Ok(None) })
    }

    /// Whether `workspace_id` is a plain-folder workspace (PROTOCOL §5.1
    /// "Plain-folder workspaces"), read from the persisted `plainFolder`
    /// flag only. Gates the git and forge surfaces (the `ws.git.*`,
    /// `ws.pr.*`, `ws.mr.*` and `ws.workspace.proposeSibling` bindings and
    /// the git/accept-changes RPCs). One cheap store read; the default
    /// (non-store impls) and a failed read report `false`.
    fn is_plain_folder_workspace(&self, workspace_id: WorkspaceId) -> BoxFuture<'_, bool> {
        let _ = workspace_id;
        Box::pin(async { false })
    }

    /// Retire a workspace (PROTOCOL §5.1 `workspace.retire`): allowed from
    /// Active or Archived. An Active workspace gets the archive teardown
    /// first (interrupt turns, cancel hooks / PR monitors, detach guests);
    /// then the status flips to `Retired` with `retiredAt`, and the checkout
    /// folder and git worktree registration are removed in the background.
    /// The git branch and every DB row (agents, conversations, notes,
    /// assets, tasks) are kept. Idempotent on an already-retired workspace.
    /// `caller_agent_id` has the same meaning as on
    /// [`Self::archive_workspace`].
    fn retire_workspace(
        &self,
        id: WorkspaceId,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<Workspace>> {
        let _ = (id, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::retire_workspace not implemented".to_string(),
            ))
        })
    }

    /// Unarchive a workspace (status→active) (PROTOCOL §5.1).
    fn unarchive_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::unarchive_workspace not implemented".to_string(),
            ))
        })
    }

    /// Clear the dismissible `attention` flag to `none` (PROTOCOL §5.1).
    fn dismiss_attention(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::dismiss_attention not implemented".to_string(),
            ))
        })
    }

    /// Mark the workspace seen, clearing an `unread` `attention` flag (§5.1).
    fn mark_seen(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mark_seen not implemented".to_string(),
            ))
        })
    }

    /// Publish an event onto the event bus (§10). The bindings layer can call
    /// this to emit app:*/workspace:*/note:* events that live subscribers will
    /// receive. When no bus is wired (test/minimal configs), this is a no-op.
    /// The default impl returns `Ok(())` so bindings can call it unconditionally.
    fn publish_event(&self, event: PublishEvent) -> BoxFuture<'_, Result<()>> {
        let _ = event;
        Box::pin(async { Ok(()) })
    }

    /// Read the durable token/credit usage snapshot for a workspace (§5.23). The
    /// scan job itself is daemon-internal (no RPC); this is the wire **read** and
    /// returns a default (empty, `lastScanAt: null`) snapshot before the first
    /// scan. `NotFound` if the workspace is absent (router maps it to `-32602`).
    fn get_token_usage(&self, id: WorkspaceId) -> BoxFuture<'_, Result<TokenUsage>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::get_token_usage not implemented".to_string(),
            ))
        })
    }

    /// Read the effective per-workspace auto-commit state (§5.1): the
    /// persisted workspace override when set (mirrored from the global
    /// `git.autoCommit` at create time), else the current global setting
    /// (pre-migration rows have no override). Returns
    /// `{ enabled, source: "workspace" | "global" }`. `NotFound` if the
    /// workspace is absent (router maps it to `-32602`).
    fn get_workspace_auto_commit(
        &self,
        id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::get_workspace_auto_commit not implemented".to_string(),
            ))
        })
    }

    /// Persist the per-workspace auto-commit override (§5.1) and emit a
    /// `workspace:updated` event carrying `{ autoCommitEnabled }` so live
    /// clients mirror the toggle. `NotFound` if the workspace is absent.
    fn set_workspace_auto_commit(
        &self,
        id: WorkspaceId,
        enabled: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (id, enabled);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::set_workspace_auto_commit not implemented".to_string(),
            ))
        })
    }

    /// `client.list` (REV-2, global): live hello'd connections grouped by
    /// `clientId` — `[{ clientId, name?, capabilities, connections,
    /// transports, connectedAt }]`, ordered by each client's first
    /// connection. Empty when no reverse dispatcher is wired.
    fn client_list(&self) -> BoxFuture<'_, Result<Vec<ReverseLiveClient>>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::client_list not implemented".to_string(),
            ))
        })
    }

    /// `workspace.getBrowserClient` (REV-2): the effective browser client for
    /// agent-initiated `browser.exec` in `id` — `{ clientId?, source:
    /// "workspace" | "default", resolved: { clientId, name? } | null }`.
    /// `clientId` is the persisted pin (omitted when unpinned); `resolved`
    /// is the client a dispatch would reach right now (`null` when the pin
    /// is offline or, unpinned, no eligible client is connected). `NotFound`
    /// if the workspace is absent (router maps it to `-32602`).
    fn get_workspace_browser_client(
        &self,
        id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::get_workspace_browser_client not implemented".to_string(),
            ))
        })
    }

    /// `ws.browser.clients()` (agent binding only, no wire method): every
    /// connected client with its live connections, plus where an unpinned
    /// `browser.exec` and this workspace's `browser.exec` would go right
    /// now — `{ clients: [{ clientId, name?, canHostBrowser, connections:
    /// [{ connectionId, transport, connectedAt, canHostBrowser }] }],
    /// unpinned: Route, workspace: Route & { source } }` where a route is
    /// `{ clientId, name?, connectionId, error? }` (see
    /// [`ReverseConnectionSnapshot`]). Read-only. `agent_id` is the calling
    /// agent, whose workspace membership is checked as for `browser_exec`.
    fn browser_clients(
        &self,
        id: WorkspaceId,
        agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (id, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::browser_clients not implemented".to_string(),
            ))
        })
    }

    /// `workspace.setBrowserClient` (REV-2): persist (`Some`) or clear
    /// (`None`) the per-workspace browser-client pin, emit
    /// `workspace:updated { changes: { browserClientId } }`, and echo the
    /// `get_workspace_browser_client` shape. `InvalidParams` for the Chief
    /// workspace or a `clientId` that never completed `client.hello`;
    /// `NotFound` if the workspace is absent.
    fn set_workspace_browser_client(
        &self,
        id: WorkspaceId,
        client_id: Option<ClientId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (id, client_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::set_workspace_browser_client not implemented".to_string(),
            ))
        })
    }

    /// Read the durable worktree setup script for a workspace (§5.25). Returns a
    /// default (empty `script`, `updatedAt: 0`) record before the first save.
    /// `NotFound` if the workspace is absent (router maps it to `-32602`).
    fn get_setup_script(&self, id: WorkspaceId) -> BoxFuture<'_, Result<SetupScript>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::get_setup_script not implemented".to_string(),
            ))
        })
    }

    /// Persist a hand-written setup-script body and return the stored record with
    /// `generatedBy: "user"` and a fresh `updatedAt` (§5.25). `NotFound` if the
    /// workspace is absent.
    fn save_setup_script(
        &self,
        id: WorkspaceId,
        script: String,
    ) -> BoxFuture<'_, Result<SetupScript>> {
        let _ = (id, script);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::save_setup_script not implemented".to_string(),
            ))
        })
    }

    /// Classify the workspace's project from manifest files (§5.25); `None` when
    /// no known manifest is found. `NotFound` if the workspace is absent.
    fn detect_project_type(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Option<ProjectType>>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::detect_project_type not implemented".to_string(),
            ))
        })
    }

    /// Produce an AI-assisted draft setup script (§5.25), returned (not persisted)
    /// with `generatedBy: "agent"`. `NotFound` if the workspace is absent.
    fn generate_setup_script(&self, id: WorkspaceId) -> BoxFuture<'_, Result<SetupScript>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::generate_setup_script not implemented".to_string(),
            ))
        })
    }

    /// Read the repo config from `.intent/config.json` keyed on `workspaceId`.
    /// The server resolves the repository path from the workspace's worktree/repository
    /// fields (same resolution as `detectProjectType`). Returns an empty config when
    /// the file doesn't exist or is invalid (tolerant, never errors). `NotFound` if
    /// the workspace is absent (router maps to `-32602`).
    fn get_repo_config(&self, id: WorkspaceId) -> BoxFuture<'_, Result<RepoConfig>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::get_repo_config not implemented".to_string(),
            ))
        })
    }

    /// Merge a partial config patch into `.intent/config.json` keyed on
    /// `workspaceId` (JSON-level field merge): keys **present** in `config`
    /// overwrite the on-disk values, keys **absent** are preserved, and an
    /// explicit `null` clears a field. Unknown keys still round-trip.
    /// Creates the `.intent/` directory and `.gitignore` if they don't exist.
    /// Never overwrites an existing `.gitignore`. Returns the merged config as
    /// written. `NotFound` if the workspace is absent.
    fn save_repo_config(
        &self,
        id: WorkspaceId,
        config: serde_json::Map<String, serde_json::Value>,
    ) -> BoxFuture<'_, Result<RepoConfig>> {
        let _ = (id, config);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::save_repo_config not implemented".to_string(),
            ))
        })
    }

    /// Check if a workspace has an `.intent/config.json` file.
    /// `NotFound` if the workspace is absent (router maps to `-32602`).
    fn has_repo_config(&self, id: WorkspaceId) -> BoxFuture<'_, Result<bool>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::has_repo_config not implemented".to_string(),
            ))
        })
    }

    /// Ensure the `.intent/` directory exists with a proper `.gitignore`.
    /// Call this when initializing a workspace from a repo that doesn't have one yet.
    /// `NotFound` if the workspace is absent (router maps to `-32602`).
    fn ensure_repo_intent_dir(&self, id: WorkspaceId) -> BoxFuture<'_, Result<()>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::ensure_repo_intent_dir not implemented".to_string(),
            ))
        })
    }

    /// Read the workspace's chat-context attachment list (PROTOCOL §5.1). Returns
    /// an empty vec when nothing has been stored yet; `NotFound` if the workspace
    /// itself is absent (router maps to `-32602`).
    fn get_workspace_context(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Vec<ContextItem>>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::get_workspace_context not implemented".to_string(),
            ))
        })
    }

    /// Replace the workspace's chat-context attachment list atomically
    /// (PROTOCOL §5.1). Item order is preserved. Emits
    /// `workspace:context-changed` with the persisted list. `NotFound` if
    /// the workspace is absent.
    fn update_workspace_context(
        &self,
        id: WorkspaceId,
        items: Vec<ContextItem>,
    ) -> BoxFuture<'_, Result<Vec<ContextItem>>> {
        let _ = (id, items);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::update_workspace_context not implemented".to_string(),
            ))
        })
    }

    /// Read the workspace's UI context blob (PROTOCOL §5.1). Returns `None`
    /// when nothing has been stored yet (pre-first-save default); `NotFound`
    /// if the workspace itself is absent (router maps to `-32602`).
    fn get_workspace_ui_context(
        &self,
        id: WorkspaceId,
    ) -> BoxFuture<'_, Result<Option<serde_json::Value>>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::get_workspace_ui_context not implemented".to_string(),
            ))
        })
    }

    /// Update the workspace's UI context blob (PROTOCOL §5.1). The daemon
    /// treats the payload as an opaque JSON blob authored by the FE; no
    /// interpretation, no shape coercion — byte-for-byte round-trip
    /// preservation is the correctness requirement. Returns the persisted blob
    /// read back from the store. `NotFound` if the workspace is absent.
    fn update_workspace_ui_context(
        &self,
        id: WorkspaceId,
        ui_context: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (id, ui_context);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::update_workspace_ui_context not implemented".to_string(),
            ))
        })
    }

    /// Upsert a task↔agent link (PROTOCOL §5.4). The caller-supplied
    /// `taskKey` mirrors the FE derivation (`association.taskKey ??
    /// association.taskText`); `createdAt` is set to the current epoch-ms.
    /// Existing rows at the same key are overwritten (FE parity with
    /// `addTaskAgentAssociation`). Emits `task:agent-linked` with the
    /// persisted row.
    fn link_task_agent(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        task_key: String,
        task_text: String,
        agent_id: String,
    ) -> BoxFuture<'_, Result<TaskAgentLink>> {
        let _ = (workspace_id, note_id, task_key, task_text, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::link_task_agent not implemented".to_string(),
            ))
        })
    }

    /// Remove a task↔agent link (PROTOCOL §5.4). Returns whether the row
    /// was actually removed; deleting an unknown key is not an error.
    /// Emits `task:agent-unlinked` only when a row was actually removed.
    fn unlink_task_agent(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        task_key: String,
    ) -> BoxFuture<'_, Result<bool>> {
        let _ = (workspace_id, note_id, task_key);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::unlink_task_agent not implemented".to_string(),
            ))
        })
    }

    /// List every task↔agent link for a workspace, oldest first (PROTOCOL
    /// §5.4). Hydration read for `task.listAgentLinks`; the router groups
    /// the flat vec into the FE-parity `byNoteId → byTaskKey` shape.
    fn list_task_agent_links(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<Vec<TaskAgentLink>>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::list_task_agent_links not implemented".to_string(),
            ))
        })
    }

    /// Restore an archived workspace to `active` (PROTOCOL §5.1). Alias of
    /// [`Self::unarchive_workspace`] with the same event emission; provided so
    /// clients can express intent (archive → restore) rather than the raw state
    /// transition. `NotFound` if the workspace is absent.
    fn restore_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<Workspace>> {
        self.unarchive_workspace(id)
    }

    /// Best-effort per-workspace cleanup (PROTOCOL §5.1): reclaim the workspace
    /// cache directory and, when a local worktree exists, run `git gc` on it.
    /// Cache reclamation runs the recursive-delete under the daemon-owned
    /// `<workspaces_root>/<id>/cache/` path (never a caller-supplied path);
    /// both cache-removal and `git gc` failures are logged and swallowed so
    /// the workspace stays healthy. `NotFound` if the workspace is absent;
    /// otherwise this RPC always resolves `Ok(())`.
    fn cleanup_workspace(&self, id: WorkspaceId) -> BoxFuture<'_, Result<()>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::cleanup_workspace not implemented".to_string(),
            ))
        })
    }

    /// Scan a directory for git repositories (PROTOCOL §5.1). Returns absolute
    /// paths (as strings) of every directory that contains a `.git` folder,
    /// walking a bounded depth to keep the scan cheap. Non-repo directories are
    /// recursed into; a git repo is emitted and its subtree is skipped.
    fn find_repositories(&self, directory: String) -> BoxFuture<'_, Result<Vec<String>>> {
        let _ = directory;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::find_repositories not implemented".to_string(),
            ))
        })
    }

    /// Initialize a new git repository at `path` (PROTOCOL §5.1): create the
    /// directory when missing, `git init -b main`, seed a `.gitignore` and
    /// `README.md`, and land an initial commit. When the target is already a
    /// git repository with at least one commit the call is a quiet no-op.
    /// Failures propagate as `Internal` errors.
    fn initialize_repository(&self, path: String) -> BoxFuture<'_, Result<()>> {
        let _ = path;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::initialize_repository not implemented".to_string(),
            ))
        })
    }

    /// List notes in a workspace (PROTOCOL §5.2).
    fn list_notes<'a>(&'a self, workspace_id: &'a WorkspaceId) -> BoxFuture<'a, Result<Vec<Note>>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::list_notes not implemented".to_string(),
            ))
        })
    }

    /// Fetch one note by id, scoped to the workspace (PROTOCOL §5.2).
    fn get_note(&self, workspace_id: WorkspaceId, note_id: NoteId) -> BoxFuture<'_, Result<Note>> {
        let _ = (workspace_id, note_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::get_note not implemented".to_string(),
            ))
        })
    }

    /// Create a note from wire input (PROTOCOL §5.2).
    ///
    /// `idempotency_key` is the optional `params.idempotencyKey` (design note TB-0
    /// §5): when present and previously recorded, the original result is returned
    /// without re-executing; soft-launch when absent (warn + execute).
    ///
    /// `caller_agent_id` attributes the captured note version to the invoking
    /// agent (the MCP front door passes it); `None` → user-authored (FE/RPC
    /// path). Mirrors the LC-1 `task.updateNoteStatus` provenance threading.
    ///
    /// Returns the created note (refetched after `@@@task` auto-conversion)
    /// plus the conversion outcome (`convertedCount`, `createdTaskNoteIds`,
    /// `createdTasks`, `warnings`), matching the four content-write results.
    fn create_note(
        &self,
        workspace_id: WorkspaceId,
        input: NoteCreate,
        idempotency_key: Option<String>,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<NoteCreateResult>> {
        let _ = (workspace_id, input, idempotency_key, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::create_note not implemented".to_string(),
            ))
        })
    }

    /// CRUD `note.update`: raw content set, or title/tags metadata (PROTOCOL §5.2).
    fn update_note(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        input: NoteUpdateInput,
    ) -> BoxFuture<'_, Result<Note>> {
        let _ = (workspace_id, note_id, input);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::update_note not implemented".to_string(),
            ))
        })
    }

    /// `note.add`: append/prepend/insert content (PROTOCOL §5.2).
    ///
    /// The transform runs against the row
    /// the op read and persists through the read-merge-persist loop described
    /// on [`WorkspaceApi::set_note_content`], gated on that read's `rev`: a
    /// write that lands in between is merged into rather than overwritten.
    ///
    /// `caller_agent_id` attributes the captured note version to the invoking
    /// agent (the MCP front door passes it); `None` → user-authored.
    fn add_to_note(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        input: NoteAddInput,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<NoteAddResult>> {
        let _ = (workspace_id, note_id, input, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::add_to_note not implemented".to_string(),
            ))
        })
    }

    /// `note.edit`: first exact-match replacement (PROTOCOL §5.2).
    ///
    /// Persists through the same read-merge-persist loop as
    /// [`WorkspaceApi::add_to_note`] (see [`WorkspaceApi::set_note_content`]).
    ///
    /// `caller_agent_id` attributes the captured note version to the invoking
    /// agent (the MCP front door passes it); `None` → user-authored.
    fn edit_note(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        input: NoteEditInput,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<NoteEditResult>> {
        let _ = (workspace_id, note_id, input, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::edit_note not implemented".to_string(),
            ))
        })
    }

    /// `note.editLines`: 1-based inclusive line replace/delete/insert (PROTOCOL §5.2).
    ///
    /// Persists through the same read-merge-persist loop as
    /// [`WorkspaceApi::add_to_note`] (see [`WorkspaceApi::set_note_content`]).
    ///
    /// `caller_agent_id` attributes the captured note version to the invoking
    /// agent (the MCP front door passes it); `None` → user-authored.
    fn edit_note_lines(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        input: NoteEditLinesInput,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<NoteEditLinesResult>> {
        let _ = (workspace_id, note_id, input, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::edit_note_lines not implemented".to_string(),
            ))
        })
    }

    /// `note.setContent`: full replace with the reduction guard (PROTOCOL §5.2).
    /// `expected_version` is the base `rev` the writer read, resolved per
    /// attempt of a bounded read-merge-persist loop (§5.2, §5.6):
    ///
    /// - `None`, or equal to the current `rev`: `content` replaces as-is.
    /// - Below the current `rev` with a snapshot for that rev: the writer's
    ///   intent `diff(base → content)` is three-way-merged onto the current
    ///   text (a same-span conflict keeps both variants).
    /// - Below the current `rev` with no surviving snapshot: honest
    ///   last-writer-wins, `content` replaces as-is.
    /// - Above the current `rev`: a rev this note never served, so `Conflict`
    ///   (`-32005` carrying the current entity) immediately, without a write.
    ///
    /// Each attempt persists gated on the rev it read; a write that lands in
    /// between is merged into on the next attempt, and only when every
    /// attempt of the bounded loop misses its gate does the last `Conflict`
    /// surface — again without a write. The guard is measured against the base
    /// when one is recoverable. The result carries the post-write `rev`.
    ///
    /// `caller_agent_id` attributes the captured note version to the invoking
    /// agent (the MCP front door passes it); `None` → user-authored.
    fn set_note_content(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        content: String,
        confirm_replacement: bool,
        expected_version: Option<i64>,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<NoteSetContentResult>> {
        let _ = (
            workspace_id,
            note_id,
            content,
            confirm_replacement,
            expected_version,
            caller_agent_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::set_note_content not implemented".to_string(),
            ))
        })
    }

    /// [`WorkspaceApi::set_note_content`] with the truncated-read write guard:
    /// `base_content_bytes` is the UTF-8 size of the writer's base text.
    /// When `Some`, the write is refused with `Error::ContentBaseMismatch`
    /// (no write) unless it equals the size of the base the daemon resolves
    /// — the stored content when `expected_version` is absent or current,
    /// the merge snapshot when it is stale; an unrecoverable snapshot is an
    /// unknown base and always refuses (never last-writer-wins). The check
    /// runs on every read-merge-persist attempt, after the above-current
    /// `expected_version` `Conflict` and before the merge result is
    /// persisted; without `expected_version`, losing the rev gate to a
    /// concurrent writer is a refusal, not a retry. `None` behaves exactly
    /// like `set_note_content`.
    #[expect(clippy::too_many_arguments)]
    fn set_note_content_guarded(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        content: String,
        confirm_replacement: bool,
        expected_version: Option<i64>,
        base_content_bytes: Option<u64>,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<NoteSetContentResult>> {
        if base_content_bytes.is_none() {
            return self.set_note_content(
                workspace_id,
                note_id,
                content,
                confirm_replacement,
                expected_version,
                caller_agent_id,
            );
        }
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::set_note_content_guarded not implemented".to_string(),
            ))
        })
    }

    /// `note.updateMetadata`: title/tags, including the spec title (PROTOCOL §5.2).
    /// `expected_version` gates the write on the current `rev` when `Some` (§5.6).
    ///
    /// `caller_agent_id` is accepted for uniformity with the other note-mutation
    /// methods; metadata-only writes do not push a version snapshot, so the
    /// hint is currently unused (parity with `notes.service.ts`).
    fn update_note_metadata(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        title: Option<String>,
        tags: Option<Vec<String>>,
        expected_version: Option<i64>,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<NoteUpdateMetadataResult>> {
        let _ = (
            workspace_id,
            note_id,
            title,
            tags,
            expected_version,
            caller_agent_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::update_note_metadata not implemented".to_string(),
            ))
        })
    }

    /// `note.move`: nest a non-spec note under `parent_id`, or move it to the
    /// top level when `parent_id` is `None` (PROTOCOL §5.2). `expected_version`
    /// gates the write on the current `rev` when `Some` (§5.6).
    fn move_note(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        parent_id: Option<NoteId>,
        expected_version: Option<i64>,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<NoteMoveResult>> {
        let _ = (
            workspace_id,
            note_id,
            parent_id,
            expected_version,
            caller_agent_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::move_note not implemented".to_string(),
            ))
        })
    }

    /// `note.delete`: remove a note (PROTOCOL §5.2). `expected_version` gates the
    /// delete on the current `rev` when `Some` (§5.6); on a stale value the
    /// conflict carries the current entity snapshot prior to deletion.
    fn delete_note(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        expected_version: Option<i64>,
    ) -> BoxFuture<'_, Result<NoteDeleteResult>> {
        let _ = (workspace_id, note_id, expected_version);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::delete_note not implemented".to_string(),
            ))
        })
    }

    /// `note.listTasks`: parse checkbox rows from a note's content (PROTOCOL §5.2).
    fn list_note_tasks(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
    ) -> BoxFuture<'_, Result<Vec<NoteTaskRow>>> {
        let _ = (workspace_id, note_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::list_note_tasks not implemented".to_string(),
            ))
        })
    }

    /// `note.readAsset`: read an asset (id or `workspace-asset://` URL) (PROTOCOL §5.2).
    fn read_asset(
        &self,
        workspace_id: WorkspaceId,
        asset: String,
    ) -> BoxFuture<'_, Result<ReadAssetResult>> {
        let _ = (workspace_id, asset);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::read_asset not implemented".to_string(),
            ))
        })
    }

    /// The copy of a tool-result image to show a model: at most `max_edge`
    /// pixels on its long edge. `None` keeps the original (already small, or
    /// not decodable).
    fn shrink_model_image(
        &self,
        data: String,
        mime_type: String,
        max_edge: u32,
    ) -> BoxFuture<'_, Option<crate::ModelImage>> {
        let _ = (data, mime_type, max_edge);
        Box::pin(async { None })
    }

    /// `note.readAssetChunk`: one offset window of an asset's raw bytes as
    /// `{ assetId, mimeType, content (base64), bytesRead, size }` (`size` =
    /// whole asset byte length). Same asset resolution as
    /// [`Self::read_asset`]. `length` is capped at the transfer chunk size;
    /// over-cap or zero → `Error::InvalidParams`.
    fn read_asset_chunk(
        &self,
        workspace_id: WorkspaceId,
        asset: String,
        offset: u64,
        length: u64,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, asset, offset, length);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::read_asset_chunk not implemented".to_string(),
            ))
        })
    }

    /// `note.saveAsset`: write an image asset (base64 `data`, an optional
    /// `data:` URL prefix is stripped) under the workspace assets root and
    /// return `{ assetId, path, url }` (PROTOCOL §5.2 — additive asset write
    /// behind note image paste/upload).
    fn save_asset(
        &self,
        workspace_id: WorkspaceId,
        data: String,
        mime_type: String,
        original_name: Option<String>,
    ) -> BoxFuture<'_, Result<SaveAssetResult>> {
        let _ = (workspace_id, data, mime_type, original_name);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::save_asset not implemented".to_string(),
            ))
        })
    }

    /// `note.listVersions`: stored versions ascending by `v`, without content
    /// blobs (PROTOCOL §5.2 version-history extensions).
    fn list_note_versions(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
    ) -> BoxFuture<'_, Result<Vec<NoteVersionSummary>>> {
        let _ = (workspace_id, note_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::list_note_versions not implemented".to_string(),
            ))
        })
    }

    /// `note.getVersion`: one stored version with content (PROTOCOL §5.2
    /// version-history extensions).
    fn get_note_version(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        v: i64,
    ) -> BoxFuture<'_, Result<NoteVersion>> {
        let _ = (workspace_id, note_id, v);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::get_note_version not implemented".to_string(),
            ))
        })
    }

    /// `note.restoreVersion`: reset content to version `v` and append a new
    /// version capturing the restored state (PROTOCOL §5.2 version-history
    /// extensions).
    ///
    /// `caller_agent_id` attributes the captured note version to the invoking
    /// agent (the MCP front door passes it); `None` → user-authored.
    fn restore_note_version(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        v: i64,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<NoteRestoreVersionResult>> {
        let _ = (workspace_id, note_id, v, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::restore_note_version not implemented".to_string(),
            ))
        })
    }

    /// `note.lineAttribution.load`: return the most recently persisted
    /// per-line attribution snapshot for `note_id`, or `None` when the
    /// daemon has not yet computed one (PROTOCOL §5.2.1). Payload shape is
    /// FE-parity with what the `line-attribution:load` IPC handler served.
    fn line_attribution_load(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
    ) -> BoxFuture<'_, Result<Option<LineAttributionData>>> {
        let _ = (workspace_id, note_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::line_attribution_load not implemented".to_string(),
            ))
        })
    }

    /// `note.lineAttribution.computeNow`: force an immediate recompute of
    /// `note_id`’s attributions (PROTOCOL §5.2.1). Persists the fresh
    /// snapshot and emits `line-attribution:updated` before returning.
    fn line_attribution_compute_now(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
    ) -> BoxFuture<'_, Result<LineAttributionComputeResult>> {
        let _ = (workspace_id, note_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::line_attribution_compute_now not implemented".to_string(),
            ))
        })
    }

    /// `task.updateStatus`: flip a checkbox by exact task text (PROTOCOL §5.4).
    /// `caller_agent_id` attributes a write redirected to a linked task note
    /// (its `task:status-changed` / flipped-completion) to the calling agent.
    fn task_update_status(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        task_text: String,
        status: String,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<TaskUpdateStatusResult>> {
        let _ = (workspace_id, note_id, task_text, status, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::task_update_status not implemented".to_string(),
            ))
        })
    }

    /// `task.updateNoteStatus`: set task-note metadata status (PROTOCOL §5.4).
    /// `expected_version` gates the write on the current `rev` when `Some` (§5.6).
    /// `caller_agent_id` attributes the change to the invoking agent (the MCP
    /// front door passes it): the emitted `task:status-changed` then carries an
    /// agent actor and an `agentId` payload field, mirroring the TS provenance
    /// (`notes.service.ts` `agentId: currentActor?.type === 'agent' ? … : undefined`).
    fn task_update_note_status(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        status: String,
        expected_version: Option<i64>,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<TaskUpdateNoteStatusResult>> {
        let _ = (
            workspace_id,
            note_id,
            status,
            expected_version,
            caller_agent_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::task_update_note_status not implemented".to_string(),
            ))
        })
    }

    /// `task.update`: atomic single-line edit with `expected` conflict check (§5.4).
    /// `caller_agent_id` attributes a write redirected to a linked task note
    /// (its `task:status-changed` / flipped-completion) to the calling agent.
    #[expect(clippy::too_many_arguments)]
    fn task_update(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        line: i64,
        text: Option<String>,
        status: Option<String>,
        expected: Option<String>,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<TaskUpdateResult>> {
        let _ = (
            workspace_id,
            note_id,
            line,
            text,
            status,
            expected,
            caller_agent_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::task_update not implemented".to_string(),
            ))
        })
    }

    /// `task.getMyTask`: read a task note with subtasks + assignees (PROTOCOL §5.4).
    fn get_my_task(
        &self,
        workspace_id: WorkspaceId,
        task_note_id: NoteId,
    ) -> BoxFuture<'_, Result<TaskGetMyTaskResult>> {
        let _ = (workspace_id, task_note_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::get_my_task not implemented".to_string(),
            ))
        })
    }

    /// `task.list`: project ALL of a workspace's task notes (every note with
    /// task metadata except the spec itself — direct spec children, subtasks,
    /// and unlinked tasks alike, each flagged with `specLinked`) into the
    /// canonical `WorkspaceTask` list **plus** the workspace-wide `taskStats`
    /// aggregate (PROTOCOL §5.4). `status` optionally filters the task list to
    /// a single status; `stats` stays the unfiltered spec-linked direct-child
    /// rollup so the FE can render the progress rollup verbatim (mirrors the
    /// canonical FE `computeTaskStats` in `task-stats.ts`).
    fn task_list(
        &self,
        workspace_id: WorkspaceId,
        status: Option<String>,
    ) -> BoxFuture<'_, Result<TaskListResult>> {
        let _ = (workspace_id, status);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::task_list not implemented".to_string(),
            ))
        })
    }

    /// Paged `task.list` (`limit` / `nextToken`, bounded reads): one page of
    /// the [`Self::task_list`] rows in `(createdAt, id)` order under the
    /// read budget, plus the same `stats` and the `nextToken` for the rest.
    /// The `task.subscribe` seq-0 snapshot's token pages on through it.
    fn task_list_page(
        &self,
        workspace_id: WorkspaceId,
        status: Option<String>,
        page: crate::note_read_bounds::PageRequest,
    ) -> BoxFuture<'_, Result<TaskListPage>> {
        let _ = (workspace_id, status, page);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::task_list_page not implemented".to_string(),
            ))
        })
    }

    /// `task.get`: project a single task note into a `WorkspaceTask` (PROTOCOL
    /// §5.4). Errors with `NotFound` when the note is absent/cross-workspace and
    /// `Internal` when the note carries no task metadata.
    fn task_get(
        &self,
        workspace_id: WorkspaceId,
        task_note_id: NoteId,
    ) -> BoxFuture<'_, Result<WorkspaceTask>> {
        let _ = (workspace_id, task_note_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::task_get not implemented".to_string(),
            ))
        })
    }

    /// `task.markAsTask`: attach/replace task metadata on a note (PROTOCOL §5.4).
    ///
    /// `depends_on` / `conflicts_with` optionally seed the task's relations
    /// (validated + cycle/tree-checked like `task.setRelations`); `None`
    /// leaves any existing relations untouched.
    ///
    /// `caller_agent_id` attributes the resulting `task:created` /
    /// `task:status-changed` event to the invoking agent (the MCP front door
    /// passes it); `None` → system-attributed.
    #[expect(clippy::too_many_arguments)]
    fn mark_as_task(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        status: String,
        acceptance_criteria: Vec<String>,
        effort: Option<String>,
        depends_on: Option<Vec<NoteId>>,
        conflicts_with: Option<Vec<NoteId>>,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<TaskMarkAsTaskResult>> {
        let _ = (
            workspace_id,
            note_id,
            status,
            acceptance_criteria,
            effort,
            depends_on,
            conflicts_with,
            caller_agent_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mark_as_task not implemented".to_string(),
            ))
        })
    }

    /// `task.setRelations`: replace a task's `dependsOn` / `conflictsWith`
    /// relation lists (PROTOCOL §5.4). `None` keeps the existing list;
    /// `Some(vec![])` clears it. Ids are validated (must be task notes in the
    /// same workspace, no self-edges) and `depends_on` writes that would close
    /// a dependency cycle — or name a tree ancestor/descendant of the task
    /// (monorepo#1982) — are rejected with the offending path/relationship
    /// named in the error.
    fn task_set_relations(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        depends_on: Option<Vec<NoteId>>,
        conflicts_with: Option<Vec<NoteId>>,
    ) -> BoxFuture<'_, Result<TaskSetRelationsResult>> {
        let _ = (workspace_id, note_id, depends_on, conflicts_with);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::task_set_relations not implemented".to_string(),
            ))
        })
    }

    /// `task.convertBlocks`: `@@@task` blocks → linked child task notes (§5.4).
    ///
    /// `caller_agent_id` attributes the resulting "Converted task blocks"
    /// version snapshot to the invoking agent (the MCP front door passes it);
    /// `None` → user-authored.
    fn convert_task_blocks(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<TaskConvertBlocksResult>> {
        let _ = (workspace_id, note_id, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::convert_task_blocks not implemented".to_string(),
            ))
        })
    }

    /// `task.createPrerequisite`: create a child task note (PROTOCOL §5.4).
    ///
    /// `caller_agent_id` attributes the child's `task:created` event to the
    /// invoking agent (the MCP front door passes it); `None` → system.
    fn create_prerequisite(
        &self,
        workspace_id: WorkspaceId,
        dependent_note_id: NoteId,
        title: String,
        content: Option<String>,
        status: Option<String>,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<TaskCreatePrerequisiteResult>> {
        let _ = (
            workspace_id,
            dependent_note_id,
            title,
            content,
            status,
            caller_agent_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::create_prerequisite not implemented".to_string(),
            ))
        })
    }

    /// `task.assignAgent`: append an agent to a task's assignee list (§5.4).
    /// Assigning a NEW agent to a task that already has a live assigned agent
    /// is rejected unless `force` is `Some(true)`; re-assigning an
    /// already-assigned id stays idempotent-ok.
    fn assign_agent(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        agent_id: String,
        force: Option<bool>,
    ) -> BoxFuture<'_, Result<TaskAssignAgentResult>> {
        let _ = (workspace_id, note_id, agent_id, force);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::assign_agent not implemented".to_string(),
            ))
        })
    }

    /// `task.removeAgentFromAllTasks` (§5.4 extension): strip `agent_id` from
    /// every task-note's `assignedAgentIds` in the workspace. Called from the
    /// agent teardown path (delete-agent, wake-or-create stale-assignment
    /// cleanup) so those callers do not need to enumerate tasks and issue
    /// per-note updates.
    fn remove_agent_from_all_tasks(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<TaskRemoveAgentFromAllTasksResult>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::remove_agent_from_all_tasks not implemented".to_string(),
            ))
        })
    }

    /// `agent.delegate`: delegate a task to a new agent (PROTOCOL §5.5). Part of
    /// the shared MCP surface agents call back into; the runtime wiring
    /// (spawn/ACP) lands in a later milestone, so the default returns an
    /// internal error and the result is the opaque service value.
    ///
    /// `parent_agent_id` is the caller/spawning agent: the MCP front door passes
    /// `Some(caller)` to stamp the child's `parentAgentId`; the FE/RPC front door
    /// passes `None` (top-level creates stay parentless).
    fn agent_delegate(
        &self,
        workspace_id: WorkspaceId,
        input: AgentDelegateInput,
        parent_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, input, parent_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_delegate not implemented".to_string(),
            ))
        })
    }

    /// `agent.list`: workspace agents as the stripped [`AgentLite`] projection
    /// (PROTOCOL §5.5). Excludes soft-retired sessions (`retiredAt` set) —
    /// the wire `includeRetired: true` variant is
    /// [`WorkspaceApi::agent_list_including_retired`].
    fn agent_list(&self, workspace_id: WorkspaceId) -> BoxFuture<'_, Result<Vec<AgentLite>>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_list not implemented".to_string(),
            ))
        })
    }

    /// `agent.list` with `includeRetired: true` (PROTOCOL §5.5): every
    /// session including soft-retired ones, whose rows carry `retiredAt`.
    fn agent_list_including_retired(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<Vec<AgentLite>>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_list_including_retired not implemented".to_string(),
            ))
        })
    }

    /// `agent.list` with `retiredOnly: true` (PROTOCOL §5.5): ONLY
    /// soft-retired sessions, whose rows carry `retiredAt`.
    fn agent_list_retired_only(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<Vec<AgentLite>>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_list_retired_only not implemented".to_string(),
            ))
        })
    }

    /// Number of soft-retired sessions in a workspace — the `retiredCount`
    /// field attached to every `agent.list` response variant (PROTOCOL §5.5).
    fn agent_retired_count(&self, workspace_id: WorkspaceId) -> BoxFuture<'_, Result<u64>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_retired_count not implemented".to_string(),
            ))
        })
    }

    /// One page of an `agent.list` read (PROTOCOL §5.5 "Paged agent lists"):
    /// the `selection` rows in `(createdAt, id)` order, at most `limit`
    /// (default [`crate::AGENT_LIST_DEFAULT_LIMIT`], maximum
    /// [`crate::AGENT_LIST_MAX_LIMIT`]), stopping early at
    /// [`crate::AGENT_LIST_PAGE_BUDGET_BYTES`], starting after `next_token`.
    /// `InvalidParams` for a malformed token. The default serves the whole
    /// selection as one page, for test doubles.
    fn agent_list_page(
        &self,
        workspace_id: WorkspaceId,
        selection: crate::AgentListSelection,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<crate::AgentListPage>> {
        let _ = (limit, next_token);
        Box::pin(async move {
            let agents = match selection {
                crate::AgentListSelection::Active => self.agent_list(workspace_id).await?,
                crate::AgentListSelection::All => {
                    self.agent_list_including_retired(workspace_id).await?
                }
                crate::AgentListSelection::RetiredOnly => {
                    self.agent_list_retired_only(workspace_id).await?
                }
                crate::AgentListSelection::Scoped(scope) => {
                    self.agent_list_scoped(workspace_id, scope).await?
                }
            };
            Ok(crate::AgentListPage {
                agents,
                next_token: None,
            })
        })
    }

    /// `agent.list { scope }` (PROTOCOL §5.5): ONLY the non-retired sessions
    /// in one [`AgentListRowScope`] bin (`topLevel` / `delegated` /
    /// `background`), filtered SQL-side so cost stays O(rows returned).
    fn agent_list_scoped(
        &self,
        workspace_id: WorkspaceId,
        scope: AgentListRowScope,
    ) -> BoxFuture<'_, Result<Vec<AgentLite>>> {
        let _ = (workspace_id, scope);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_list_scoped not implemented".to_string(),
            ))
        })
    }

    /// Per-bin non-retired session counts — the `scopeCounts` field attached
    /// to every `agent.list` response variant (PROTOCOL §5.5).
    fn agent_scope_counts(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<AgentScopeCounts>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_scope_counts not implemented".to_string(),
            ))
        })
    }

    /// Per-parent non-retired delegated session counts — the `delegatedCounts`
    /// field attached to every `agent.list` response variant (PROTOCOL §5.5).
    fn agent_delegated_counts(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<AgentDelegatedCounts>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_delegated_counts not implemented".to_string(),
            ))
        })
    }

    /// `agent.listActive`: daemon-global mid-turn agent streams (PROTOCOL
    /// §5.5). No workspace id is required because the result spans workspaces.
    fn agent_list_active(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_list_active not implemented".to_string(),
            ))
        })
    }

    /// `agent.get`: one agent as [`AgentLite`]; `NotFound` falls back to disk
    /// then surfaces `-32602` (PROTOCOL §5.5).
    fn agent_get(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<AgentLite>> {
        let _ = (agent_id, workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_get not implemented".to_string(),
            ))
        })
    }

    /// `agent.getConversation`: `{ agentId, messages, truncated, totalMessages }`
    /// capped to the most-recent `limit` (PROTOCOL §5.5). The optional
    /// `around_message_id` seeks to the page containing that message instead
    /// of the newest window; `around_index` seeks to the page containing that
    /// 0-based ordinal (from the oldest message), clamped into
    /// `[0, totalMessages - 1]`. The two seek params are mutually exclusive
    /// (enforced at the transport boundary). The optional `projection`
    /// requests bounded tool/image block bodies
    /// ([`crate::ConversationProjection`]). When `include_in_progress` is
    /// `true` and the served page ends at the live tail, the in-flight
    /// turn's partial assistant message (streamed blocks so far) is appended
    /// as a trailing `inProgress: true` row (monorepo#3647); absent all
    /// optional params, behavior is byte-identical to before.
    #[expect(clippy::too_many_arguments)]
    fn agent_get_conversation(
        &self,
        agent_id: AgentId,
        limit: Option<i64>,
        workspace_id: Option<WorkspaceId>,
        page_token: Option<String>,
        around_message_id: Option<String>,
        around_index: Option<i64>,
        projection: Option<crate::ConversationProjection>,
        include_in_progress: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            agent_id,
            limit,
            workspace_id,
            page_token,
            around_message_id,
            around_index,
            projection,
            include_in_progress,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_get_conversation not implemented".to_string(),
            ))
        })
    }

    /// `agent.getCondensedTimeline` (PROTOCOL §5.5): paginates an agent's
    /// transcript by visual condensed timeline items (`request`, `reply`,
    /// `updates`, `notice`) bounded by `SLIM_PAGE_BUDGET_BYTES`.
    fn agent_get_condensed_timeline(
        &self,
        request: crate::condensed_timeline::CondensedTimelineRequest,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = request;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_get_condensed_timeline not implemented".to_string(),
            ))
        })
    }

    /// `agent.getCondensedGroup` (PROTOCOL §5.5): lazy two-level expansion of
    /// a collapsed `updates` stub, `omittedActivity`, or `omittedMessages`
    /// range (`detail: "headers"` or `"messages"`).
    fn agent_get_condensed_group(
        &self,
        request: crate::condensed_timeline::CondensedGroupRequest,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = request;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_get_condensed_group not implemented".to_string(),
            ))
        })
    }

    /// Internal condensed `chat.subscribe` settlement / `sinceSeq` resume reader
    /// (PROTOCOL §7.1). Re-projects only the tail request scope and returns
    /// either `{ frameKind: "timeline_delta", timelineDelta: { ... } }` when
    /// the tail scope fits within `SLIM_PAGE_BUDGET_BYTES` (and contains
    /// `since_seq` if provided), or `{ frameKind: "snapshot", snapshot: { ... } }`
    /// (`resumed: false`) when a bounded reset/repage snapshot is required.
    fn agent_get_condensed_tail_delta(
        &self,
        agent_id: AgentId,
        since_seq: Option<i64>,
        limit: usize,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, since_seq, limit);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_get_condensed_tail_delta not implemented".to_string(),
            ))
        })
    }

    /// Internal progressive subscription reader. Returns a bounded newest-first
    /// slim batch strictly before `before_seq`; it never hydrates heavy bodies.
    /// Callers emit every returned row before requesting another batch.
    fn agent_history_batch(
        &self,
        agent_id: AgentId,
        before_seq: Option<i64>,
        limit: usize,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, before_seq, limit);
        Box::pin(async { Err(Error::Internal("history reader unavailable".into())) })
    }

    /// `agent.getMessageBlock`: one full content block of one persisted
    /// message, by block id — `{ block, truncated, field, encoding,
    /// totalBytes, nextOffset }` (PROTOCOL §5.5). `page` caps the served
    /// block and pages its body ([`crate::page_message_block`]). The on-demand
    /// counterpart of the `projection: "slim"` conversation read: a client
    /// holding a truncated block fetches the full body here. Block ids are
    /// the served identity — persisted assistant ids and the serve-time
    /// synthetic `{messageId}:{index}` ids both resolve. Bounded cost: one
    /// primary-key message row read, never a transcript hydration.
    /// `NotFound` on an unknown agent or a workspace mismatch;
    /// `InvalidParams` on an unknown message or block id.
    fn agent_get_message_block(
        &self,
        agent_id: AgentId,
        message_id: String,
        block_id: String,
        workspace_id: Option<WorkspaceId>,
        page: crate::MessageBlockPage,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, message_id, block_id, workspace_id, page);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_get_message_block not implemented".to_string(),
            ))
        })
    }

    /// `agent.listUserMessages`: user-role messages of an agent as
    /// lightweight index items, oldest→newest —
    /// `{ agentId, items: [{ id, preview, createdAt, metadata? }], total,
    /// nextToken }` (PROTOCOL §5.5). `preview` is the extracted plain text
    /// bounded to `preview_chars` characters (`None` → server default,
    /// server-clamped); `metadata` is the row metadata projected to its
    /// classification fields when any survive. Every read is paged
    /// newest-first (`limit` default 100, max 500, plus a 480,000-byte
    /// items budget) and carries `nextToken` (`null` once no older rows
    /// remain). Non-user rows are never included.
    /// Bounded cost: one role-filtered SQL read whose previews and metadata
    /// are trimmed inside SQL — full content and metadata blobs never leave
    /// the database and the transcript is never hydrated. `NotFound` on an
    /// unknown agent or a workspace mismatch; `InvalidParams` on a malformed
    /// `next_token`.
    fn agent_list_user_messages(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
        preview_chars: Option<i64>,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, workspace_id, preview_chars, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_list_user_messages not implemented".to_string(),
            ))
        })
    }

    /// `agent.getSession`: full [`AgentSession`] projection including
    /// `systemPrompt`, `specialist`, and the persisted metadata block —
    /// the superset that `agent.get`/`AgentLite` strips (PROTOCOL §5.5).
    /// `messages` is loaded from the append-only log (chronological order).
    /// Used by the FE-side agent-backend-handler retirement to rehydrate the
    /// full `AgentSession` shape from the daemon (C1d/C1e). `NotFound` when
    /// the session is unknown.
    fn agent_get_session(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<AgentSession>> {
        let _ = (agent_id, workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_get_session not implemented".to_string(),
            ))
        })
    }

    /// The wire `agent.getSession` read (PROTOCOL §5.5): the
    /// [`Self::agent_get_session`] projection serialized, with `messages`
    /// bounded to the newest slim transcript page that keeps the session
    /// under the read payload budget, plus `messagesTotal`,
    /// `messagesTruncated` and `messagesNextToken` (continue with
    /// `agent.getConversation`). The default serves the whole session, for
    /// test doubles that only implement [`Self::agent_get_session`].
    fn agent_get_session_bounded(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async move {
            let session = self.agent_get_session(agent_id, workspace_id).await?;
            serde_json::to_value(session).map_err(|e| Error::Internal(e.to_string()))
        })
    }

    /// `agent.update`: partial update of the persisted [`AgentSession`] from
    /// a `changes` object (PROTOCOL §5.5). Only the listed fields are touched;
    /// omitted fields are preserved. Write-once (`acpSessionId`) and immutable
    /// (`provider`) invariants are enforced by the store. Emits `agent:updated`
    /// (or `agent:renamed` with `{ agentId, name, nameExplicitlySet }` when
    /// `name` is the only mutated field); any event payload carrying `name`
    /// also carries the persisted `nameExplicitlySet`. Returns
    /// `{ success: true, agent: AgentLite }` on success. `NotFound` when the
    /// session is unknown; `InvalidParams` when `changes` carries an unknown
    /// field or a malformed value.
    fn agent_update(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
        changes: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, workspace_id, changes);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_update not implemented".to_string(),
            ))
        })
    }

    /// `agent.appendMessage`: append a raw [`AgentMessage`] to the transcript
    /// (PROTOCOL §5.5). Used by the FE for wake-message insert and the
    /// `saveMessage` renderer path — mutations that carry the persisted role
    /// and pre-composed `contentBlocks` verbatim. Rejected with
    /// `InvalidParams` when the agent is mid-turn (message-log mutation must
    /// not race the daemon's streaming writer). Returns `{ success: true,
    /// message: AgentMessage }` on success. Emits `agent:message`.
    fn agent_append_message(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
        role: String,
        content: serde_json::Value,
        metadata: Option<serde_json::Value>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, workspace_id, role, content, metadata);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_append_message not implemented".to_string(),
            ))
        })
    }

    /// `agent.replaceMessages`: atomically swap the entire transcript with
    /// `messages` (PROTOCOL §5.5). Used by the FE's edit-truncate path so a
    /// re-generated turn does not leave orphaned rows. Rejected with
    /// `InvalidParams` when the agent is mid-turn (same rationale as
    /// [`WorkspaceApi::agent_append_message`]). Returns `{ success: true,
    /// messages: AgentMessage[] }` with the freshly-minted ids/`seq`s.
    fn agent_replace_messages(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
        messages: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, workspace_id, messages);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_replace_messages not implemented".to_string(),
            ))
        })
    }

    /// The agent's in-flight ("live") turn, if a `session/prompt` is currently
    /// streaming (CS-0 D5): the partial assistant message as `{ messageId,
    /// contentBlocks }` so `chat.subscribe` can merge it into the seq-0 snapshot
    /// and a client arriving mid-turn sees a coherent in-flight message. A
    /// synchronous in-memory read (no I/O). The default returns `None` (no live
    /// turn surfaced) so non-agent `WorkspaceApi` impls need not implement it.
    fn agent_live_turn(&self, agent_id: AgentId) -> Option<serde_json::Value> {
        let _ = agent_id;
        None
    }

    /// Whether a turn loop is currently in flight for `agent_id` — the
    /// authoritative "active worker" signal backing the chat snapshot's live
    /// merge gate. `chat.subscribe` consults this before merging the in-memory
    /// `agent_live_turn` so a lingering live-turn slot with no real worker (or
    /// a session that never finalized across a crash) does not surface a
    /// phantom streaming message. Synchronous (no I/O); default `false` so
    /// non-agent `WorkspaceApi` impls need not implement it.
    fn agent_is_busy(&self, agent_id: AgentId) -> bool {
        let _ = agent_id;
        false
    }

    /// Whether `agent_id`'s live provider session can take a steer
    /// (PROTOCOL §5.5 "Steering a running turn"; the `steerable` field).
    /// Synchronous (no I/O); default `false`.
    fn agent_is_steerable(&self, agent_id: AgentId) -> bool {
        let _ = agent_id;
        false
    }

    /// The daemon-owned runtime activity flags for `agent_id` as the object
    /// `{ isResponding, isWaitingOnTool, isWaitingForOtherAgents, waitingForAgentIds }`
    /// (PROTOCOL §5.5/§7.1): the BE-authoritative port of the FE agent-state
    /// selectors so `chat.subscribe`'s seq-0 snapshot carries the same liveness
    /// signal as the `AgentLite` projection. `isResponding` is the in-flight
    /// "active worker" signal ([`agent_is_busy`](WorkspaceApi::agent_is_busy));
    /// `isWaitingOnTool` is true when that turn has an unresolved `tool_use`;
    /// `isWaitingForOtherAgents` is true when the agent parents one or more
    /// pending completion watches; `waitingForAgentIds` is the distinct child
    /// agent-ids of those watches (non-empty iff `isWaitingForOtherAgents`,
    /// always emitted as `[]` otherwise — never null/omitted). Default returns
    /// all-`false`/`[]` so non-agent `WorkspaceApi` impls need not implement it.
    fn agent_activity_flags(&self, agent_id: AgentId) -> BoxFuture<'_, serde_json::Value> {
        let _ = agent_id;
        Box::pin(async {
            serde_json::json!({
                "isResponding": false,
                "isWaitingOnTool": false,
                "isWaitingForOtherAgents": false,
                "waitingForAgentIds": [],
            })
        })
    }

    /// `agent.create`: persist a new agent session; returns
    /// `{ agent: <AgentLite> }` (the full projection — a superset of the earlier
    /// `{ id, name }` shape, so existing readers stay green) (PROTOCOL §5.5).
    ///
    /// `parent_agent_id` is the caller/spawning agent: the MCP front door passes
    /// `Some(caller)` to stamp the child's `parentAgentId`; the FE/RPC front door
    /// passes `None` (top-level creates stay parentless).
    ///
    /// Agent ids are server-assigned: the daemon always mints a fresh
    /// `agent-{uuid}` id and returns it in the `AgentLite` projection.
    /// Requests still carrying a client-supplied `agentId` are rejected at
    /// the transport boundary as `-32602`.
    ///
    /// `extra` carries the widened FE-facing spawn hints
    /// (`provider`/`agentType`/`metadata`/`workspacePath`/`workspaceContext`).
    /// Only `provider` currently lands on the persisted session; the other
    /// fields are accepted so the FE seam can bind to the wire shape ahead of
    /// full persistence.
    #[expect(clippy::too_many_arguments)]
    fn agent_create(
        &self,
        workspace_id: WorkspaceId,
        name: Option<String>,
        model: Option<String>,
        specialist_id: Option<String>,
        parent_agent_id: Option<AgentId>,
        idempotency_key: Option<String>,
        extra: crate::model::AgentCreateExtra,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            name,
            model,
            specialist_id,
            parent_agent_id,
            idempotency_key,
            extra,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_create not implemented".to_string(),
            ))
        })
    }

    /// Remote-placement discovery for agents in `workspace_id` (the
    /// `ws.help("agent")` and tool-description text): the configured
    /// execution node, its platforms and how to place an agent on it.
    /// `None` when the daemon has no execution node.
    fn agent_placement_help(&self, workspace_id: WorkspaceId) -> BoxFuture<'_, Option<String>> {
        let _ = workspace_id;
        Box::pin(async { None })
    }

    /// `ws.help(topic)` for the bundled Assistant app guide: `"guide"`,
    /// `"guide.<section>"` or `"guide <words>"`. `None` when `topic` is not
    /// a guide topic or this API has no guide.
    fn app_guide_help(&self, topic: &str) -> Option<std::result::Result<String, String>> {
        let _ = topic;
        None
    }

    /// Whether this agent's `ws.help("workspace")` documents
    /// `ws.workspace.retrySetup()`: a remote agent on a machine whose link to
    /// its backend has the setup retry. Only such an agent can use it, so
    /// the call stays out of every session's tool description.
    fn offers_setup_retry(&self) -> bool {
        false
    }

    /// `ws.agent.machineModels` for agents in `workspace_id`: the backend's
    /// `remoteMachines.models` with `params` (`nodeId`, `provider`, `model`),
    /// called in process without the wire's owner check. Only where
    /// [`Self::remote_machines_capability`] holds; unsupported by default.
    fn agent_machine_models(
        &self,
        workspace_id: WorkspaceId,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, params);
        Box::pin(async {
            Err(Error::Unsupported(
                "ws.agent.machineModels: this daemon has no exposed machines".into(),
            ))
        })
    }

    /// Read the workspace's last explicitly remembered manual specialist.
    fn agent_get_creation_preferences(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "agent.getCreationPreferences not implemented".into(),
            ))
        })
    }

    /// `agent.sendToTask`: follow up with the agent assigned to a task note
    /// (PROTOCOL §5.5). `message_metadata` is the same opaque per-message
    /// payload as `agent.sendMessage` (persisted on the user row; e.g. the
    /// `agent_message` sender-attribution block for agent-to-agent sends).
    fn agent_send_to_task(
        &self,
        workspace_id: WorkspaceId,
        task_note_id: NoteId,
        message: String,
        priority: Option<String>,
        message_metadata: Option<serde_json::Value>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            task_note_id,
            message,
            priority,
            message_metadata,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_send_to_task not implemented".to_string(),
            ))
        })
    }

    /// `agent.sendMessage`: deliver a user message, auto-queuing when the agent
    /// is mid-stream; `{ success, queued, messageId? }` (PROTOCOL §5.5).
    /// `priority: "interrupt"` preempts an in-flight turn instead of queueing:
    /// the current turn is cancelled keep-alive (the agent process is never
    /// killed) and the message is delivered immediately as a fresh turn.
    ///
    /// `image_blocks` / `file_blocks` are FE-supplied attachment arrays that
    /// reach the agent as ACP content blocks appended after the text prompt
    /// (reference-parity `acp-provider.ts`); a queued message preserves them
    /// so the drained turn carries the same blocks.
    ///
    /// `note_ids` / `stdin_context` / `context_references` are the FE-side
    /// per-turn prompt-assembly hints (PROTOCOL §5.5). `stdin_context` is
    /// prepended verbatim to the outbound prompt as a `Context:` block
    /// (reference-parity `acp-provider.ts`); the other two are threaded
    /// through to the prompt builder for downstream note-image /
    /// context-reference resolution.
    ///
    /// `origin` marks who originated the delivery (PROTOCOL §5.5): the FE
    /// RPC front door passes [`MessageOrigin::User`]; the MCP front door and
    /// every internal wake/continuation path pass
    /// [`MessageOrigin::Automatic`], which enqueues instead of starting a
    /// turn while the target's workspace is archived. Pending questions gate
    /// neither origin.
    #[expect(clippy::too_many_arguments)]
    fn agent_send_message(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        content: String,
        message_id: Option<String>,
        image_blocks: Option<serde_json::Value>,
        file_blocks: Option<serde_json::Value>,
        priority: Option<String>,
        note_ids: Option<serde_json::Value>,
        stdin_context: Option<String>,
        context_references: Option<serde_json::Value>,
        message_metadata: Option<serde_json::Value>,
        origin: MessageOrigin,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            agent_id,
            content,
            message_id,
            image_blocks,
            file_blocks,
            priority,
            note_ids,
            stdin_context,
            context_references,
            message_metadata,
            origin,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_send_message not implemented".to_string(),
            ))
        })
    }

    /// `agent.sendQueuedMessageNow`: atomically dequeue the queued entry
    /// named by `message_id` and deliver it immediately with interrupt
    /// priority, preserving the rest of the queue (PROTOCOL §5.5). An absent
    /// entry is `-32602` ("queued message not found") with NO side effects —
    /// deliberately NOT idempotent (unlike `agent.removeQueuedMessage`), so
    /// the client knows the atomic send did not happen.
    fn agent_send_queued_message_now(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        message_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, message_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_send_queued_message_now not implemented".to_string(),
            ))
        })
    }

    /// `agent.sendQueuedMessageNow { mode: "steer" }` (PROTOCOL §5.5,
    /// "Steering a running turn"): deliver the queued entry under the
    /// `priority: "steer"` rules. A busy agent that cannot steer answers
    /// `steer-unsupported` and the entry stays queued.
    fn agent_steer_queued_message_now(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        message_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, message_id);
        Box::pin(async {
            Err(Error::Unsupported(
                "steering a queued message requires an agent manager".to_string(),
            ))
        })
    }

    /// `agent.sendQueuedMessagesNow`: atomically select a nonempty set of
    /// visible, ready entries and deliver them in queue order as one turn.
    fn agent_send_queued_messages_now(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        message_ids: Vec<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, message_ids);
        Box::pin(async {
            Err(Error::Unsupported(
                "explicit queue batching requires an agent manager".into(),
            ))
        })
    }

    /// `agent.dismissQuestions`: persist the question-dismissal marker
    /// (`message_id` — the assistant message whose trailing question resource
    /// blocks the user dismissed) on the agent session, emit `agent:updated`,
    /// deliver the questions-dismissed system notice, and kick the queue
    /// drain so entries parked for other reasons (busy race) resume
    /// (PROTOCOL §5.5). Idempotent: re-dismissing the same message succeeds.
    fn agent_dismiss_questions(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        message_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, message_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_dismiss_questions not implemented".to_string(),
            ))
        })
    }

    /// `agent.resolveProposal`: record the user's resolution of a pending
    /// proposal (`outcome` is `"applied"` or `"dismissed"`) — remove the
    /// entry from the session's `pendingProposals` list, persist the
    /// `proposalId -> outcome` resolution, emit `agent:updated`, and deliver
    /// a system-origin notice to the agent naming the proposal and outcome
    /// (PROTOCOL §5.5). Idempotent: re-resolving an already-resolved id
    /// succeeds without a duplicate notice. Unknown `proposalId` (never
    /// pending, never resolved) → `NotFound`. `created_workspace_id` (an
    /// in-process caller that just created the workspace for an applied
    /// `workspace-create` card; never taken from the wire) is recorded under
    /// `metadata.proposalCreatedWorkspaces` so clients can open it.
    fn agent_resolve_proposal(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        proposal_id: String,
        outcome: String,
        detail: Option<String>,
        created_workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            agent_id,
            proposal_id,
            outcome,
            detail,
            created_workspace_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_resolve_proposal not implemented".to_string(),
            ))
        })
    }

    /// Record an auto-approved `workspace-create` proposal directly as
    /// `"applied"` with its created workspace link, emitting `agent:updated`
    /// without delivering a user-applied system notice (the calling agent is
    /// mid-turn and receives the created workspace in its tool result).
    fn agent_record_auto_approved_proposal(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        proposal_id: String,
        created_workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<()>> {
        let _ = (workspace_id, agent_id, proposal_id, created_workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_record_auto_approved_proposal not implemented".to_string(),
            ))
        })
    }

    /// `agent.resolveRpcProposal`: the owner approves (`decision:
    /// "approve"`, the daemon runs the held calls in order) or rejects
    /// (`"reject"`, nothing runs) an Assistant `rpc-call` proposal, then
    /// resolves it like `agent.resolveProposal`.
    fn agent_resolve_rpc_proposal(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        proposal_id: String,
        decision: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, proposal_id, decision);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_resolve_rpc_proposal not implemented".to_string(),
            ))
        })
    }

    /// `backends.report` from an owner app connection bound to `client_id`
    /// (`device` is its machine name). Replaces that app's list.
    fn backends_report(
        &self,
        client_id: crate::ClientId,
        device: String,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (client_id, device, params);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::backends_report not implemented".to_string(),
            ))
        })
    }

    /// `ws.rpc.info()` / `ws.rpc.methods()` for the Assistant: `what` is
    /// `"info"` or `"methods"`; `args` carries the binding's options.
    fn agent_rpc_describe(
        &self,
        workspace_id: WorkspaceId,
        what: String,
        args: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, what, args);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_rpc_describe not implemented".to_string(),
            ))
        })
    }

    /// `ws.rpc.call()` / `ws.rpc.batch()` for the Assistant. A single read
    /// runs now within `budget`; a mutating call or any batch is held for
    /// the user's approval and answers `{ status: "pending-approval" }`
    /// with an `rpc-call` proposal card.
    fn agent_rpc_call(
        &self,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
        request: crate::agent_rpc::AgentRpcRequest,
        budget: std::time::Duration,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, request, budget);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_rpc_call not implemented".to_string(),
            ))
        })
    }

    /// `agent.setGoal` (PROTOCOL §5.5 "Conversation goal"): set, replace
    /// or remove (`None` / empty) the agent's conversation goal. Returns
    /// `{ action, goal, noticeMessageId? }`; a write persists one
    /// `goal_command` notice row and emits `agent:updated { agentId, goal }`.
    /// `workspace_id`, when given, must be the agent's workspace.
    fn agent_set_goal(
        &self,
        workspace_id: Option<WorkspaceId>,
        agent_id: AgentId,
        goal: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, goal);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_set_goal not implemented".to_string(),
            ))
        })
    }

    /// `agent.compact` (PROTOCOL §5.5 "Resume cost"): compact the agent's
    /// context with its adapter's `compact` command as a bare prompt turn,
    /// then deliver `then_message` (the wire `thenMessage` object) as an
    /// ordinary user message. Returns `{ success: true, compactionId }`.
    fn agent_compact(
        &self,
        workspace_id: Option<WorkspaceId>,
        agent_id: AgentId,
        then_message: Option<serde_json::Value>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, then_message);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_compact not implemented".to_string(),
            ))
        })
    }

    /// `agent.handOff` (PROTOCOL §5.5 "Resume cost"): continue the source
    /// agent's work in a new top-level agent, move its PR monitors, watches
    /// and task assignment there, and retire it. `params` is the wire params
    /// object (`fromAgentId`, `message`, …).
    fn agent_hand_off(
        &self,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_hand_off not implemented".to_string(),
            ))
        })
    }

    /// A recognized `/goal` command sent through `agent.sendMessage` /
    /// `agent.queueMessage` with `interpretCommands: true` (PROTOCOL §5.5
    /// "Conversation goal"); `statement` is the parsed, untrimmed-safe
    /// statement (empty shows the current goal). Returns the send result
    /// `{ success: true, queued: false, command }`.
    fn agent_goal_command(
        &self,
        workspace_id: Option<WorkspaceId>,
        agent_id: AgentId,
        statement: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, statement);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_goal_command not implemented".to_string(),
            ))
        })
    }

    /// `agent.markSeen`: persist the per-conversation seen marker
    /// (`message_id` — the newest transcript message the user has seen) on
    /// the agent session and emit `agent:updated` (PROTOCOL §5.5). Monotonic:
    /// naming a message OLDER than the current marker is a no-op returning
    /// the current marker. Idempotent: re-marking the same message succeeds.
    fn agent_mark_seen(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        message_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, message_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_mark_seen not implemented".to_string(),
            ))
        })
    }

    /// `agent.editAndRegenerate`: edit a past user message and regenerate from
    /// that point (PROTOCOL §5.5). Stops any in-flight turn, truncates the
    /// transcript to just before `message_id` (which must reference an existing
    /// **user** message — otherwise `-32602`), forces a fresh ACP session on
    /// the next prompt (the truncated history replays as `<supervisor>` XML so
    /// the provider does not retain the truncated turns), then sends `content`
    /// as a fresh user message with the same per-turn semantics as
    /// `agent.sendMessage`. An explicit `model` must be a bare model id
    /// (compound `provider:model` ids reject `-32602` at the wire boundary,
    /// §5.5).
    #[expect(clippy::too_many_arguments)]
    fn agent_edit_and_regenerate(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        message_id: String,
        content: String,
        image_blocks: Option<serde_json::Value>,
        file_blocks: Option<serde_json::Value>,
        model: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            agent_id,
            message_id,
            content,
            image_blocks,
            file_blocks,
            model,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_edit_and_regenerate not implemented".to_string(),
            ))
        })
    }

    /// `agent.queueMessage`: explicitly enqueue a message; `{ success,
    /// queuedMessage }` where `queuedMessage` is `{ id, content, queuedAt,
    /// position, imageBlocks?, fileBlocks?, messageMetadata? }` (PROTOCOL
    /// §5.5). Attachment arrays and the caller's `messageMetadata` are
    /// preserved on the queued entry so the drained turn carries the same
    /// blocks and the drain-time persist writes the same row metadata (a
    /// queued `question_answers` answer resolves the pending question set).
    fn agent_queue_message(
        &self,
        agent_id: AgentId,
        content: String,
        image_blocks: Option<serde_json::Value>,
        file_blocks: Option<serde_json::Value>,
        message_metadata: Option<serde_json::Value>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            agent_id,
            content,
            image_blocks,
            file_blocks,
            message_metadata,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_queue_message not implemented".to_string(),
            ))
        })
    }

    /// Queue a prepared submission with a caller identity. Legacy implementors
    /// continue to support requests which omit the optional identity.
    fn agent_queue_submission(
        &self,
        agent_id: AgentId,
        message_id: Option<String>,
        content: String,
        image_blocks: Option<serde_json::Value>,
        file_blocks: Option<serde_json::Value>,
        message_metadata: Option<serde_json::Value>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        if message_id.is_some() {
            return Box::pin(async {
                Err(Error::Unsupported(
                    "submission correlation is unavailable".into(),
                ))
            });
        }
        self.agent_queue_message(
            agent_id,
            content,
            image_blocks,
            file_blocks,
            message_metadata,
        )
    }

    /// `agent.editQueuedMessage`: edit a queued message's content (PROTOCOL §5.5).
    /// `editing` (optional) toggles the entry's under-edit state — when `Some(true)`
    /// the entry is excluded from the ready-to-send queue (drain skips it); when
    /// `Some(false)` it is re-included and self-drains; when `None` the editing
    /// flag is left unchanged (backwards-compatible with the original wire shape).
    fn agent_edit_queued_message(
        &self,
        agent_id: AgentId,
        message_id: String,
        content: String,
        editing: Option<bool>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, message_id, content, editing);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_edit_queued_message not implemented".to_string(),
            ))
        })
    }

    /// `agent.removeQueuedMessage`: remove a queued message (PROTOCOL §5.5).
    fn agent_remove_queued_message(
        &self,
        agent_id: AgentId,
        message_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, message_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_remove_queued_message not implemented".to_string(),
            ))
        })
    }

    /// Ownership-checked removal for the MCP `ws.agent.removeQueuedMessage`
    /// binding (PROTOCOL §6.8): removes the entry ONLY when its
    /// `messageMetadata.fromAgentId` equals `caller_agent_id` — an agent may
    /// retract its own pending sends but never another sender's (or the
    /// user's). Unlike the idempotent FE `agent.removeQueuedMessage`, an
    /// unknown message id is an error. Removal republishes
    /// `agent:queue:updated` and persists (same path as the FE RPC).
    fn agent_remove_queued_message_owned(
        &self,
        agent_id: AgentId,
        message_id: String,
        caller_agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, message_id, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_remove_queued_message_owned not implemented".to_string(),
            ))
        })
    }

    /// `agent.getQueue`: the agent's pending message queue; `{ success, queue:
    /// [{ id, content, queuedAt, position, imageBlocks?, fileBlocks? }] }` (PROTOCOL §5.5).
    /// When `workspace_id` is supplied the callee verifies the session belongs
    /// to that workspace (defense-in-depth against a bare `agentId` probe).
    /// One page of [`Self::agent_get_queue`] (PROTOCOL §5.5 "Paged queue
    /// reads"): at most `limit` entries in drain order (default
    /// [`crate::AGENT_QUEUE_DEFAULT_LIMIT`], maximum
    /// [`crate::AGENT_QUEUE_MAX_LIMIT`]) from `next_token`, stopping early at
    /// [`crate::AGENT_QUEUE_PAGE_BUDGET_BYTES`], plus `queueLength` (the whole
    /// queue) and `nextToken`. The default serves the whole queue as one page,
    /// for test doubles.
    fn agent_get_queue_page(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (limit, next_token);
        Box::pin(async move {
            let mut reply = self.agent_get_queue(agent_id, workspace_id).await?;
            if let Some(obj) = reply.as_object_mut() {
                obj.insert("nextToken".into(), serde_json::Value::Null);
            }
            Ok(reply)
        })
    }

    fn agent_get_queue(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_get_queue not implemented".to_string(),
            ))
        })
    }

    /// `agent.workers.list` (PROTOCOL §5.5b): the agent's complete
    /// `WorkerSnapshot` — a memory-only read, never a provider call.
    fn agent_workers_list(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async { Err(Error::Unsupported("agent.workers.list".into())) })
    }

    /// `agent.workers.stop` (PROTOCOL §5.5b): ask the provider to stop one
    /// worker of `connection_generation`; `{ asyncTaskId, stopped }`.
    fn agent_workers_stop(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        connection_generation: String,
        async_task_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, connection_generation, async_task_id);
        Box::pin(async { Err(Error::Unsupported("agent.workers.stop".into())) })
    }

    /// `agent.stop`: cancel an in-flight stream; `{ success: true }` (PROTOCOL §5.5).
    fn agent_stop(&self, agent_id: AgentId) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = agent_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_stop not implemented".to_string(),
            ))
        })
    }

    /// `agent.retrySetup`: run a remote agent's failed setup script again in
    /// its kept checkout (nodes.md "Retrying a remote agent's setup").
    /// `{ agentId, setup }` once the machine has started it. Called as the
    /// agent itself (its `ws.workspace.retrySetup()`), only for its own
    /// checkout and without the turn rule.
    fn agent_retry_setup(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async { Err(Error::Unsupported("agent.retrySetup".into())) })
    }

    /// `agent.retry`: redrive a failed agent spawn — only valid when the agent
    /// status is `error`; returns `{ ok: false }` otherwise. Clears the error
    /// status back to pending, tears down any stale child, and attempts to
    /// redrive the front-of-queue message (requeued at exhaustion) plus any
    /// subsequent messages. Reuses the spawn-retry/backoff machinery, so a
    /// retry that fails again lands back in the `error` state with events
    /// (new in intentd — not part of the ported 104).
    fn agent_retry(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_retry not implemented".to_string(),
            ))
        })
    }

    /// `agent.setModel`: change an agent's model (PROTOCOL §5.5).
    /// `model_id` is a bare model id (compound `provider:model` ids reject
    /// `-32602` at the wire boundary). `provider_id` optionally names the
    /// intended provider explicitly (additive param): absent keeps the
    /// historical behavior; present it must be a registered provider and
    /// owns the validation of the model id (session.provider is reconciled
    /// to it on success).
    fn agent_set_model(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        model_id: String,
        provider_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, model_id, provider_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_set_model not implemented".to_string(),
            ))
        })
    }

    /// `agent.getModels`: `{ models: [{ id, name, provider, description? }] }`
    /// from the auggie CLI, degrading to an empty list when the CLI is
    /// unavailable; no `workspaceId` (PROTOCOL §5.5).
    fn agent_get_models(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_get_models not implemented".to_string(),
            ))
        })
    }

    /// `models.list`: the rich model catalog for FE model pickers; no
    /// `workspaceId` (PROTOCOL §5.30). Without `provider_id` this is the
    /// backward-compatible auggie path —
    /// `{ models: [ModelInfo…], source: "auggie" | "static" }` from
    /// `auggie model list --json` (plain-text fallback), degrading to an
    /// empty `source: "static"` list when the CLI is unavailable — except
    /// that `force_refresh` with
    /// a failed probe may serve the last-good cached list with `stale`/
    /// `warning` fields added. With a `provider_id` the catalog comes from
    /// that provider's registered source through the generic per-provider
    /// cache (version-keyed; a probe runs on a miss, on an entry at or past
    /// the 24h staleness threshold, or on a forced read — a failed re-probe
    /// serves the last-good list labeled `stale` + `warning`), returning
    /// `{ providerId, models, source, stale?, warning? }`. `force_refresh`
    /// skips the cache read and awaits a fresh probe.
    fn models_list(
        &self,
        provider_id: Option<String>,
        force_refresh: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider_id, force_refresh);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::models_list not implemented".to_string(),
            ))
        })
    }

    /// `stats.getUsage`: the global usage-stats read behind the agentic
    /// usage-stats cards, aggregated over the `usage_stats_hourly` store; no
    /// `workspaceId`. `period` is `"24h"` / `"month"` / `"year"` (`key` —
    /// `"YYYY-MM"` / `"YYYY"` — is required for month/year and ignored for
    /// 24h); `tz_offset_minutes` is the client's offset east of UTC, applied
    /// to the UTC hour buckets before period filtering and hour-of-day /
    /// month grouping so results reflect the client's local time.
    fn stats_get_usage(
        &self,
        period: String,
        key: Option<String>,
        tz_offset_minutes: i64,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (period, key, tz_offset_minutes);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::stats_get_usage not implemented".to_string(),
            ))
        })
    }

    /// `stats.getRateHistory`: the global per-minute token-rate history
    /// behind the HUD TOK/MIN chart, read from the capped
    /// `usage_rate_minutely` store; no `workspaceId`. Returns the trailing
    /// `limit` minute samples (default 60, max 1440) ending at the current
    /// UTC minute, zero-filled and in chronological order.
    fn stats_get_rate_history(
        &self,
        limit: Option<i64>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = limit;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::stats_get_rate_history not implemented".to_string(),
            ))
        })
    }

    /// `agent.enhancePrompt`: one-shot prompt-enhance / AI-layout generation via
    /// the auggie CLI — `{ enhanced, original, mode }`; `mode` is `"enhance"` or
    /// `"layout"`, `workspaceId` optionally pins the CLI's cwd (PROTOCOL §5.31).
    /// `model` must be a bare model id (compound `provider:model` ids reject
    /// `-32602` at the wire boundary, §5.5).
    fn agent_enhance_prompt(
        &self,
        prompt: String,
        mode: String,
        model: Option<String>,
        workspace_id: Option<WorkspaceId>,
        timeout_ms: Option<u64>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (prompt, mode, model, workspace_id, timeout_ms);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_enhance_prompt not implemented".to_string(),
            ))
        })
    }

    /// `agent.completeOnce`: stateless one-shot prompt→completion via the
    /// auggie CLI — `{ text }`. Optional `system_prompt` is composed with
    /// `prompt` before dispatch; `workspace_id` optionally pins the CLI's cwd
    /// (PROTOCOL §5.32). Daemon owns the full lifecycle including reap on
    /// timeout/failure; no session or agent state is created.
    ///
    /// `quick_action_type` is the optional quick-action `type` hint keying
    /// `quickActions.typeOverrides`; with no explicit `model` the daemon
    /// resolves that override before the provider CLI default
    /// (monorepo#1734). An explicit `model` must be a
    /// bare model id (compound `provider:model` ids reject `-32602` at the
    /// wire boundary, §5.5). `reasoning_effort` independently overrides the
    /// quick-action effort settings; live ACP validation happens after model
    /// selection and before the prompt (§5.32).
    #[expect(clippy::too_many_arguments)]
    fn agent_complete_once(
        &self,
        prompt: String,
        system_prompt: Option<String>,
        model: Option<String>,
        quick_action_type: Option<String>,
        workspace_id: Option<WorkspaceId>,
        timeout_ms: Option<u64>,
        reasoning_effort: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            prompt,
            system_prompt,
            model,
            quick_action_type,
            workspace_id,
            timeout_ms,
            reasoning_effort,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_complete_once not implemented".to_string(),
            ))
        })
    }

    /// `agent.respondPermission`: resolve an outstanding interactive permission
    /// prompt by `requestId`, unblocking the agent with the §8 `outcome`
    /// (`{ outcome: "selected", optionId }` / `{ outcome: "cancelled" }`).
    /// `{ resolved: bool }` (`false` when no such pending prompt) (PROTOCOL §8).
    fn agent_respond_permission(
        &self,
        request_id: String,
        outcome: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (request_id, outcome);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_respond_permission not implemented".to_string(),
            ))
        })
    }

    /// `agent.pendingPermissions`: the outstanding interactive permission prompts
    /// as `{ requests: [PermissionRequestData…] }`, optionally filtered to one
    /// agent by `agentId` (= `sessionId`) (PROTOCOL §8).
    fn agent_pending_permissions(
        &self,
        agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = agent_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_pending_permissions not implemented".to_string(),
            ))
        })
    }

    /// `agent.importableSessions.list` (PROTOCOL §5.5): existing sessions of
    /// the enabled providers whose adapters can list and load or fork them,
    /// newest first, with a per-provider status.
    fn agent_importable_sessions_list(
        &self,
        provider: Option<String>,
        query: Option<String>,
        cursor: Option<String>,
        limit: Option<usize>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, query, cursor, limit);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_importable_sessions_list not implemented".to_string(),
            ))
        })
    }

    /// `agent.importSession` (PROTOCOL §5.5): bring a provider session into
    /// the workspace as a new top-level agent with its history.
    fn agent_import_session(
        &self,
        workspace_id: WorkspaceId,
        provider: String,
        session_id: String,
        name: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, provider, session_id, name);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_import_session not implemented".to_string(),
            ))
        })
    }

    /// `agent.rename`: rename an agent; `{ success: true, name }` (PROTOCOL §5.5).
    /// With `skip_if_explicitly_set = true`, an already-explicitly-named session
    /// is left untouched and the result carries `skipped: true` (P3-1.2b).
    fn agent_rename(
        &self,
        agent_id: AgentId,
        name: String,
        skip_if_explicitly_set: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, name, skip_if_explicitly_set);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_rename not implemented".to_string(),
            ))
        })
    }

    /// `agent.delete`: delete an agent session; `{ success: true }` (PROTOCOL §5.5).
    fn agent_delete(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_delete not implemented".to_string(),
            ))
        })
    }

    /// Whether `agent_id`'s session is soft-retired (`retiredAt` set) — the
    /// cheap point read backing the MCP dispatch guard that keeps a caller
    /// inert for the remainder of the turn that retired it (retirement lands
    /// mid-turn; the ACP stream only stops at the turn boundary). Missing
    /// sessions and read errors report `false`: absence is handled by the
    /// per-method `require_*` guards, and a transient store error must not
    /// blanket-deny every `workspace_api` call. Default `false` so non-agent
    /// `WorkspaceApi` impls need not implement it.
    fn agent_is_retired(&self, agent_id: AgentId) -> BoxFuture<'_, bool> {
        let _ = agent_id;
        Box::pin(async { false })
    }

    /// `ws.agent.stop` / `ws.agent.delete`: `caller` ends `target`, one of
    /// its own sub-agents (direct or deeper), and that sub-agent's whole
    /// subtree. `delete: false` retires them (restorable), `true` deletes
    /// them. Refused when `target` is not a descendant of `caller`.
    fn agent_end_descendant(
        &self,
        workspace_id: WorkspaceId,
        caller: AgentId,
        target: AgentId,
        delete: bool,
        reason: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, caller, target, delete, reason);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_end_descendant not implemented".to_string(),
            ))
        })
    }

    /// Soft-retire one of the caller's finished/idle sub-agents (`ws.agent.retireChild`):
    /// refuses self, non-descendants, and any target or descendant currently running a
    /// turn. Otherwise soft-retires `target` and its settled descendants, preserving
    /// transcripts and emitting `agent:retired`. Idempotent if already retired.
    fn agent_retire_child(
        &self,
        workspace_id: WorkspaceId,
        caller: AgentId,
        target: AgentId,
        reason: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, caller, target, reason);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_retire_child not implemented".to_string(),
            ))
        })
    }

    /// Soft retire (`ws.agent.retire`): set `retiredAt` on the session,
    /// keeping the row and its full conversation intact. The retired session
    /// is inert until `agent.restore` clears the mark. Emits `agent:retired`;
    /// idempotent on an already-retired session.
    fn agent_retire(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
        reason: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, workspace_id, reason);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_retire not implemented".to_string(),
            ))
        })
    }

    /// `agent.restore` (PROTOCOL §5.5): clear a session's `retiredAt`,
    /// returning it to normal service. Restoring a non-retired session is a
    /// no-op (`{ success: true, restored: false }`); a real restore emits
    /// `agent:restored`.
    fn agent_restore(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (agent_id, workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_restore not implemented".to_string(),
            ))
        })
    }

    /// Schedule an agent-session deletion after a grace window (PROTOCOL
    /// §5.5): registers an in-memory pending deletion with deadline
    /// `now + undo_delay_ms` (clamped to the 60s cap) and returns the ISO
    /// `deleteAt` deadline. Scheduling does NOT stop the agent — the commit
    /// performs the ordinary [`WorkspaceApi::agent_delete`] (which does).
    /// Re-scheduling while pending is idempotent (returns the existing
    /// deadline). Never persisted — a daemon restart drops the pending
    /// deletion.
    fn agent_schedule_delete(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
        undo_delay_ms: u64,
    ) -> BoxFuture<'_, Result<String>> {
        let _ = (agent_id, workspace_id, undo_delay_ms);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_schedule_delete not implemented".to_string(),
            ))
        })
    }

    /// `agent.cancelDelete`: cancel a pending agent-session deletion
    /// (PROTOCOL §5.5). Returns `true` when a pending deletion was cancelled,
    /// `false` when nothing was pending (already committed, or never
    /// scheduled) — a non-error, race-safe outcome.
    fn agent_cancel_delete(
        &self,
        agent_id: AgentId,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<bool>> {
        let _ = (agent_id, workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_cancel_delete not implemented".to_string(),
            ))
        })
    }

    /// `agent.wakeOrCreate` (PROTOCOL §5.5, widened by C1d-10a): resume the
    /// newest live/resumable agent assigned to the task, or create + assign a
    /// new one — inheriting specialist/model from the most-recent previous
    /// session and honoring the FE `WakeOrCreateTaskAgentTool` create payload
    /// (name/contextReferences/metadata/skipAutoCommit) — then deliver the
    /// context message (optionally tagged with `input.messageMetadata`).
    /// `input.callerAgentId`/`input.delegationDepth` gate the
    /// delegation-depth guard. All fields on [`crate::AgentWakeOrCreateInput`]
    /// are optional so the pre-widening 3-required-params callers stay green.
    fn agent_wake_or_create(
        &self,
        workspace_id: WorkspaceId,
        task_note_id: NoteId,
        context_message: String,
        input: crate::model::AgentWakeOrCreateInput,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, task_note_id, context_message, input);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_wake_or_create not implemented".to_string(),
            ))
        })
    }

    /// `agent.summary`: a quick summary of what the agent did (PROTOCOL §5.5).
    fn agent_summary(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_summary not implemented".to_string(),
            ))
        })
    }

    /// `agent.getSessionStats`: the per-session credit/message/tool rollup as
    /// `{ stats: SessionStats }` (PROTOCOL §5.24). `sessionId` is required; an
    /// unknown session surfaces `NotFound` which the router maps to `-32602`.
    /// When `workspace_id` is supplied the callee verifies the session belongs
    /// to that workspace (defense-in-depth against a bare `sessionId` probe).
    fn agent_get_session_stats(
        &self,
        session_id: AgentId,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (session_id, workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_get_session_stats not implemented".to_string(),
            ))
        })
    }

    /// `agent.diagnostics`: a sanitized snapshot of agent statuses,
    /// subscriptions, delegation groups, and stuck-risk signals as
    /// `{ ok, diagnostics, text }` (PROTOCOL §5.5). Optional `agent_id` /
    /// `task_note_id` focus the snapshot; `stale_responding_after_ms` tunes the
    /// stale-responding threshold (default 600000). `row_limit` caps every
    /// row list of the snapshot (default 100, maximum 200; the reply is also
    /// held under the read payload budget).
    fn agent_diagnostics(
        &self,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
        task_note_id: Option<NoteId>,
        stale_responding_after_ms: Option<i64>,
        row_limit: Option<i64>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            agent_id,
            task_note_id,
            stale_responding_after_ms,
            row_limit,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_diagnostics not implemented".to_string(),
            ))
        })
    }

    /// `ws.agent.snapshot` (MCP-only, PROTOCOL §7.1): the calling agent's own
    /// compact state digest — active hooks, completion watches, queued
    /// messages, event subscriptions, actively running (in-flight) children,
    /// pending structured questions, pending attention request, current UTC
    /// time. Zero-count and
    /// null fields are omitted from the returned object; `time` is always
    /// present. Never gated by `agentFeatures.stateSnapshot` (the toggle
    /// governs only the per-turn prompt injection). A workspace mismatch
    /// surfaces `NotFound` (defense-in-depth against bare-id probes).
    fn agent_snapshot(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_snapshot not implemented".to_string(),
            ))
        })
    }

    /// `ws.agent.compact` (MCP-only, PROTOCOL §7.1): compact the calling
    /// agent's own context when its current turn ends, then continue its work
    /// in a new turn. `instructions` say what the summary should keep.
    fn agent_compact_self(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        instructions: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, instructions);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_compact_self not implemented".to_string(),
            ))
        })
    }

    /// `ws.app.question.list` (MCP-only, PROTOCOL §5.5): the calling agent's
    /// own pending structured questions — those queued earlier in the current
    /// turn and those shown on the pending question message.
    fn agent_question_list(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_question_list not implemented".to_string(),
            ))
        })
    }

    /// `ws.app.question.dismiss` (MCP-only, PROTOCOL §5.5): withdraw ALL of the
    /// calling agent's pending structured questions, without the user-facing
    /// questions-dismissed notice.
    fn agent_question_dismiss(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_question_dismiss not implemented".to_string(),
            ))
        })
    }

    /// `agent.listInterrupted`: list pending interrupted agents (INT-41,
    /// agent-resumption phase 1). Returns joined data: agent ID, workspace info,
    /// agent name, prev status, interrupted timestamp. Sessions deleted since
    /// interruption are excluded. (PROTOCOL §5.5).
    fn agent_list_interrupted(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_list_interrupted not implemented".to_string(),
            ))
        })
    }

    /// `agent.resolveInterrupted`: resume or abandon interrupted agents (INT-41,
    /// agent-resumption phase 2). Resume: mark row `resumed`, re-register parent
    /// completion watch if delegated, deliver continuation message. Abandon: mark
    /// row `abandoned`, append system interruption message. Returns
    /// `{ resumed: string[], abandoned: string[], failed: [{ agentId, error }] }`.
    /// Ids must be pending `interrupted_agent` rows; unknown/already-resolved ids
    /// land in `failed`. An id in both lists is `-32602`. (PROTOCOL §5.5).
    fn agent_resolve_interrupted(
        &self,
        resume: Option<Vec<String>>,
        abandon: Option<Vec<String>>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            let _ = (resume, abandon);
            Err(Error::Internal(
                "WorkspaceApi::agent_resolve_interrupted not implemented".to_string(),
            ))
        })
    }

    /// `agent.reportToParent`: child→parent report; `-32603` when the caller is
    /// not a delegated agent (PROTOCOL §5.5).
    ///
    /// `caller_agent_id` is the agent invoking the tool: the MCP front door
    /// passes `Some(caller)` so the impl can resolve the caller's
    /// `parentAgentId`; the FE/RPC front door passes `None`, which always
    /// surfaces `-32603` (there is no caller context to be a delegated agent).
    fn agent_report_to_parent(
        &self,
        workspace_id: WorkspaceId,
        report: serde_json::Value,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, report, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_report_to_parent not implemented".to_string(),
            ))
        })
    }

    /// `agent.requestAttention`: an agent explicitly raises attention before
    /// ending its turn — `kind` is `"discussion"` (`ws.agent.requestDiscussion`)
    /// or `"blocker"` (`ws.agent.reportBlocker`), `reason` is required.
    /// Persists the pending request on the session, appends a system-role
    /// transcript notice, emits `agent:attention-requested`, transitions the
    /// linked task (`discussion_needed` / `blocked`), and wakes a delegated
    /// caller's parent. Available to all agents (delegated or not, with or
    /// without a linked task).
    ///
    /// `caller_agent_id` is the agent invoking the tool: the MCP front door
    /// passes `Some(caller)`; the FE/RPC front door passes `None`, which
    /// surfaces `-32603` (there is no caller session to attach the request to).
    fn agent_request_attention(
        &self,
        workspace_id: WorkspaceId,
        kind: String,
        reason: String,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, kind, reason, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_request_attention not implemented".to_string(),
            ))
        })
    }

    /// Explicit, self-scoped recovery of the caller's pending blocker.
    /// Discussions are never cleared; a nonblank recovery reason is required.
    fn agent_resolve_blocker(
        &self,
        workspace_id: WorkspaceId,
        reason: String,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, reason, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_resolve_blocker not implemented".to_string(),
            ))
        })
    }

    /// `agent.getSubscriptions`: `{ subscriptions, delegationGroups, agentStatuses }`
    /// (PROTOCOL §5.5).
    fn agent_get_subscriptions(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_get_subscriptions not implemented".to_string(),
            ))
        })
    }

    /// Auto-subscribe a parent agent to a child's completion: register a
    /// parent→child completion watch (the TS
    /// `subscribeCallerToAgentCompletion`). Called by the MCP `create_agent`
    /// front door after the child session exists and before its first turn
    /// starts. Returns `{ ok, subscriptionId }`; `ok: false` (no watch) when
    /// the parent session is deleted.
    fn agent_watch_completion(
        &self,
        workspace_id: WorkspaceId,
        parent_agent_id: AgentId,
        child_agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, parent_agent_id, child_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_watch_completion not implemented".to_string(),
            ))
        })
    }

    /// Conditionally auto-subscribe a coordination-message SENDER to the
    /// target agent's completion (SUB-1, the TS
    /// `maybeSubscribeCallerToAgentCompletionForCoordinationMessage`). Called
    /// by the MCP `send_message_to_agent` / `send_message_to_task_agent`
    /// front doors after delivery. Foreground/coordinator senders get a
    /// completion watch; delegated background task senders are skipped (their
    /// sibling coordination messages would otherwise create noisy wakeups).
    /// Returns `{ ok, subscriptionId }`; `ok: false` (null id) when skipped.
    fn agent_watch_completion_for_sender(
        &self,
        workspace_id: WorkspaceId,
        caller_agent_id: AgentId,
        target_agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, caller_agent_id, target_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_watch_completion_for_sender not implemented".to_string(),
            ))
        })
    }

    /// `agent.watch` (the `ws.agent.watch(agentId)` MCP binding,
    /// monorepo#1229): explicit caller→target subscription to the
    /// target's harness-curated completion set — idle/completed, failed,
    /// deleted, blocker raised, discussion requested. Unlike the
    /// auto-registered watches this watch also wakes on the target's
    /// attention requests (attention wakes do not consume it). Like every
    /// ungrouped watch it is deliver-once: the first delivered completion
    /// retires it, so a caller that wants further completions re-arms with
    /// another `agent.watch`. Returns `{ ok, subscriptionId, agentId }`.
    fn agent_watch(
        &self,
        workspace_id: WorkspaceId,
        caller_agent_id: AgentId,
        target_agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, caller_agent_id, target_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_watch not implemented".to_string(),
            ))
        })
    }

    /// `agent.unwatch` (the `ws.agent.unwatch` MCP binding, monorepo#1229):
    /// remove one of the caller's own completion watches, addressed by
    /// `subscription_id` or by the watched `target_agent_id`. Returns
    /// `{ ok, removed }`.
    fn agent_unwatch(
        &self,
        workspace_id: WorkspaceId,
        caller_agent_id: AgentId,
        subscription_id: Option<String>,
        target_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            caller_agent_id,
            subscription_id,
            target_agent_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_unwatch not implemented".to_string(),
            ))
        })
    }

    /// `app.agents.waitFor` (the `ws.app.agents.waitFor` MCP binding):
    /// register completion watches for `caller_agent_id` on a set of existing
    /// target agents — the subscription side of `agent.delegate` without
    /// creating children. Semantics are identical to workspace agent
    /// subscriptions: `wait_mode` `"immediate"` (default) registers a
    /// watch per target; `"after_all"` enrolls every target in the caller's
    /// open delegation group (one aggregated wake once the caller idles and
    /// all targets settle). Targets in other workspaces are permitted only
    /// for chief-workspace callers (the shared registration scope gate).
    /// Returns `{ ok, waitMode, results }` where each result is
    /// `{ agentId, agentName, workspaceId, subscriptionId, groupId }`.
    fn app_agents_wait(
        &self,
        workspace_id: WorkspaceId,
        caller_agent_id: AgentId,
        agent_ids: Vec<String>,
        wait_mode: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, caller_agent_id, agent_ids, wait_mode);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::app_agents_wait not implemented".to_string(),
            ))
        })
    }

    /// `app.agents.send` (the Chief-only `ws.app.agents.send` MCP binding):
    /// resolve a target agent across workspaces and deliver an automatically
    /// attributed message through the ordinary agent message path.
    fn app_agents_send(
        &self,
        workspace_id: WorkspaceId,
        caller_agent_id: AgentId,
        target_agent_id: AgentId,
        message: String,
        priority: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            caller_agent_id,
            target_agent_id,
            message,
            priority,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::app_agents_send not implemented".to_string(),
            ))
        })
    }

    /// `app.agents.ask` (the Chief-only `ws.app.agents.ask` MCP binding):
    /// deliver an attributed message through the ordinary send path and arm
    /// one durable completion watch. Direct replies remain ordinary messages;
    /// only target settlement consumes the watch and wakes the Chief.
    fn app_agents_ask(
        &self,
        workspace_id: WorkspaceId,
        caller_agent_id: AgentId,
        target_agent_id: AgentId,
        message: String,
        priority: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            caller_agent_id,
            target_agent_id,
            message,
            priority,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::app_agents_ask not implemented".to_string(),
            ))
        })
    }

    /// `agent.cancelSubscriptions`: cancel an agent's subscriptions —
    /// everything when unscoped, or just the named completion watch
    /// (`subscription_id`) / delegation group (`group_id`) when scoped;
    /// `{ success: true }` (PROTOCOL §5.5).
    fn agent_cancel_subscriptions(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        subscription_id: Option<String>,
        group_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, subscription_id, group_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_cancel_subscriptions not implemented".to_string(),
            ))
        })
    }

    /// `agent.subscribe` (deprecated alias): service-style subscription result;
    /// not the WS streaming surface (use `events.subscribe`) (PROTOCOL §5.5/§6).
    /// `subscriber_agent_id` is the agent that receives batched wake messages
    /// when matching events fire; `None` (front-door caller with no agent
    /// identity) registers a match-only subscription with no wake target.
    fn agent_subscribe(
        &self,
        workspace_id: WorkspaceId,
        subscriber_agent_id: Option<AgentId>,
        event_types: Vec<String>,
        exclude_self: Option<bool>,
        batch_window: Option<i64>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            subscriber_agent_id,
            event_types,
            exclude_self,
            batch_window,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_subscribe not implemented".to_string(),
            ))
        })
    }

    /// `agent.unsubscribe` (deprecated alias): service-style result (PROTOCOL §5.5/§6).
    fn agent_unsubscribe(
        &self,
        workspace_id: WorkspaceId,
        subscription_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, subscription_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_unsubscribe not implemented".to_string(),
            ))
        })
    }

    /// `comment.add`: text-anchored comment via searchContext + commentTarget (§5.3).
    ///
    /// `author_type` is the optional wire `authorType` (`"user"` | `"agent"`);
    /// it defaults to `agent` for backward compatibility with agent/MCP callers.
    ///
    /// `idempotency_key` is the optional `params.idempotencyKey` (design note TB-0
    /// §5): when present and previously recorded, the original result is returned
    /// without re-executing; soft-launch when absent (warn + execute).
    ///
    /// `comment_id` is the optional wire `commentId`: a client-supplied UUID used
    /// for the comment row, thread id, anchor ids, and the embedded
    /// `<!--anchor:{id}:start/end-->` markers, so a client that inserted
    /// optimistic anchors under that id converges with the daemon's rewrite.
    /// Absent → the daemon mints a fresh UUID (backward compatible).
    #[expect(clippy::too_many_arguments)]
    fn comment_add(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        search_context: String,
        comment_target: String,
        comment: String,
        kind: Option<String>,
        author: Option<String>,
        author_type: Option<String>,
        idempotency_key: Option<String>,
        comment_id: Option<String>,
    ) -> BoxFuture<'_, Result<CommentAddResult>> {
        let _ = (
            workspace_id,
            note_id,
            search_context,
            comment_target,
            comment,
            kind,
            author,
            author_type,
            idempotency_key,
            comment_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::comment_add not implemented".to_string(),
            ))
        })
    }

    /// `comment.list`: thread summaries with optional filters (PROTOCOL §5.3).
    fn comment_list(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        since: Option<String>,
        author_type: Option<String>,
        status: Option<String>,
        include_comments: bool,
    ) -> BoxFuture<'_, Result<CommentListResult>> {
        let _ = (
            workspace_id,
            note_id,
            since,
            author_type,
            status,
            include_comments,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::comment_list not implemented".to_string(),
            ))
        })
    }

    /// `comment.getThread`: one thread by `threadId` or `commentId` (§5.3).
    fn comment_get_thread(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        thread_id: Option<String>,
        comment_id: Option<String>,
    ) -> BoxFuture<'_, Result<CommentGetThreadResult>> {
        let _ = (workspace_id, note_id, thread_id, comment_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::comment_get_thread not implemented".to_string(),
            ))
        })
    }

    /// `comment.respond`: add a reply to a thread (PROTOCOL §5.3).
    ///
    /// `author_type` is the optional wire `authorType` (`"user"` | `"agent"`);
    /// it defaults to `agent` for backward compatibility with agent/MCP callers.
    #[expect(clippy::too_many_arguments)]
    fn comment_respond(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        thread_id: Option<String>,
        comment_id: Option<String>,
        comment: String,
        kind: Option<String>,
        author: Option<String>,
        author_type: Option<String>,
        suggestion_original: Option<String>,
        suggestion_proposed: Option<String>,
    ) -> BoxFuture<'_, Result<CommentRespondResult>> {
        let _ = (
            workspace_id,
            note_id,
            thread_id,
            comment_id,
            comment,
            kind,
            author,
            author_type,
            suggestion_original,
            suggestion_proposed,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::comment_respond not implemented".to_string(),
            ))
        })
    }

    /// `comment.delete`: remove a comment by id (PROTOCOL §5.3).
    fn comment_delete(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        comment_id: String,
    ) -> BoxFuture<'_, Result<CommentDeleteResult>> {
        let _ = (workspace_id, note_id, comment_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::comment_delete not implemented".to_string(),
            ))
        })
    }

    /// `comment.resolveThread`: mark every comment in a thread resolved (or
    /// `resolved = false` to reopen), identified by `threadId` or `commentId`.
    fn comment_resolve_thread(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        thread_id: Option<String>,
        comment_id: Option<String>,
        resolved: bool,
    ) -> BoxFuture<'_, Result<CommentResolveThreadResult>> {
        let _ = (workspace_id, note_id, thread_id, comment_id, resolved);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::comment_resolve_thread not implemented".to_string(),
            ))
        })
    }

    /// `event.agentActivity`: per-agent files (with `agentId`) or aggregated
    /// agent activity (without). The union result is returned as raw JSON
    /// (`FileActivity[]` or `AgentActivity[]`) (PROTOCOL §5.10).
    fn event_agent_activity(
        &self,
        workspace_id: WorkspaceId,
        agent_id: Option<String>,
        minutes_ago: Option<i64>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, minutes_ago);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::event_agent_activity not implemented".to_string(),
            ))
        })
    }

    /// `event.workspaceSummary`: aggregated activity summary (PROTOCOL §5.10).
    fn event_workspace_summary(
        &self,
        workspace_id: WorkspaceId,
        minutes_ago: Option<i64>,
    ) -> BoxFuture<'_, Result<WorkspaceEventSummary>> {
        let _ = (workspace_id, minutes_ago);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::event_workspace_summary not implemented".to_string(),
            ))
        })
    }

    /// `event.query`: filtered event query over the append-only log (§5.10).
    /// Returns the legacy bare array by default; when `params.paginate` (or a
    /// `params.page_token`) is set it returns the `{ items, nextToken }`
    /// pagination envelope (TA-2 / §5.5), newest→oldest with the limit clamped.
    fn event_query(
        &self,
        workspace_id: WorkspaceId,
        params: EventQueryParams,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, params);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::event_query not implemented".to_string(),
            ))
        })
    }

    /// `event.subscribe` (deprecated alias): service-style subscription result;
    /// does NOT wire WS streaming (use `events.subscribe`) (PROTOCOL §5.10/§6).
    /// `exclude_self`/`batch_window` mirror the TS shim's forwarded options.
    /// `subscriber_agent_id` is the agent that receives batched wake messages
    /// when matching events fire; `None` registers a match-only subscription
    /// with no wake target.
    fn event_subscribe(
        &self,
        workspace_id: WorkspaceId,
        subscriber_agent_id: Option<AgentId>,
        event_types: Vec<String>,
        exclude_self: Option<bool>,
        batch_window: Option<i64>,
    ) -> BoxFuture<'_, Result<EventSubscribeResult>> {
        let _ = (
            workspace_id,
            subscriber_agent_id,
            event_types,
            exclude_self,
            batch_window,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::event_subscribe not implemented".to_string(),
            ))
        })
    }

    /// `event.unsubscribe` (deprecated alias): service-style result (§5.10/§6).
    fn event_unsubscribe(
        &self,
        workspace_id: WorkspaceId,
        subscription_id: String,
    ) -> BoxFuture<'_, Result<EventUnsubscribeResult>> {
        let _ = (workspace_id, subscription_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::event_unsubscribe not implemented".to_string(),
            ))
        })
    }

    /// `git.status`: working-tree status for a workspace. Remote workspaces and
    /// non-repositories return the empty status (PROTOCOL §5.6). When
    /// `git_root_id` is set, the scan runs against that registered git root's
    /// path instead of the workspace worktree; an unknown id or one belonging
    /// to another workspace is `InvalidParams` (`-32602`).
    fn git_status(
        &self,
        workspace_id: WorkspaceId,
        git_root_id: Option<WorkspaceGitRootId>,
    ) -> BoxFuture<'_, Result<GitStatus>> {
        let _ = (workspace_id, git_root_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_status not implemented".to_string(),
            ))
        })
    }

    /// `git.status` with request options. `force_refresh` bypasses cached and
    /// pre-existing in-flight status results. The default preserves the
    /// existing behavior for implementations that only provide [`Self::git_status`].
    fn git_status_with_options(
        &self,
        workspace_id: WorkspaceId,
        git_root_id: Option<WorkspaceGitRootId>,
        force_refresh: bool,
    ) -> BoxFuture<'_, Result<GitStatus>> {
        let _ = force_refresh;
        self.git_status(workspace_id, git_root_id)
    }

    /// `gitRoot.list`: every registered git root for a workspace (agent-
    /// registered and auto-detected), as the wire envelope
    /// `{ gitRoots: [...] }` with each row carrying the persisted
    /// `WorkspaceGitRoot` fields plus a live-read `branch`. A missing
    /// workspace is `NotFound` (`-32602`); a workspace with no registered
    /// roots returns an empty list (PROTOCOL §5.6 extensions,
    /// intent-hq/monorepo#2053).
    fn git_root_list(&self, workspace_id: WorkspaceId) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_root_list not implemented".to_string(),
            ))
        })
    }

    /// Resolve a registered git root to its filesystem path after validating
    /// it belongs to `workspace_id`. An unknown id — or an id registered to a
    /// different workspace — is `InvalidParams` (`-32602`). Used by the
    /// transport for path-based git reads (`git.branchStatus`) that accept a
    /// `gitRootId` in place of a raw `repoPath`.
    fn git_root_path(
        &self,
        workspace_id: WorkspaceId,
        git_root_id: WorkspaceGitRootId,
    ) -> BoxFuture<'_, Result<String>> {
        let _ = (workspace_id, git_root_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_root_path not implemented".to_string(),
            ))
        })
    }

    /// `ws.git.registerRoot` (MCP-only): register an existing local git
    /// repository root for the workspace's multi git root tracking
    /// (monorepo#2053). `path` must exist and contain a `.git` entry; it is
    /// canonicalized and may live anywhere on the host (no worktree
    /// containment). The workspace's own primary root is rejected (it is
    /// tracked implicitly). Registration is idempotent by canonical path —
    /// re-registration appends `agent_id` to the row's attribution, and an
    /// auto-detected row is upgraded to `source: "agent"` in place. Returns
    /// the stored row in the `gitRoot.list` row shape (persisted fields plus
    /// a live-read `branch`). Invalid paths are `InvalidParams` (`-32602`); a
    /// missing workspace is `NotFound`.
    fn git_root_register(
        &self,
        workspace_id: WorkspaceId,
        path: String,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, path, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_root_register not implemented".to_string(),
            ))
        })
    }

    /// `ws.git.unregisterRoot` (MCP-only): remove the git root registered for
    /// `path` (canonicalized when the directory still exists, so the same
    /// spelling that registered it resolves; the raw path is matched
    /// otherwise). Returns `{ ok, gitRootId, path }`. A path with no
    /// registered root is `NotFound` (monorepo#2053).
    fn git_root_unregister(
        &self,
        workspace_id: WorkspaceId,
        path: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, path);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_root_unregister not implemented".to_string(),
            ))
        })
    }

    /// `git.getConfig`: read the raw `.git/config` file content from the
    /// workspace's repository (STAB-10 — retire FE filesystem reads). Returns
    /// `{ config: String }` where `config` is the entire file content.
    /// For linked worktrees, resolves the `gitdir:` pointer and `commondir` to
    /// read the main repo's config. If the worktree is not a repo, walks parent
    /// directories to find a containing repo's config (nested-repo parity with
    /// the FE). Remote workspaces and non-repositories return `{ config: "" }`.
    /// A missing workspace is `-32602`.
    fn git_get_config(&self, workspace_id: WorkspaceId) -> BoxFuture<'_, Result<String>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_get_config not implemented".to_string(),
            ))
        })
    }

    /// `git.stage`: stage `paths` (CSV string or array). `.`/`*`/`--all` are
    /// rejected (`-32603`); returns the validated path list (PROTOCOL §5.6).
    fn git_stage(
        &self,
        workspace_id: WorkspaceId,
        paths: serde_json::Value,
    ) -> BoxFuture<'_, Result<Vec<String>>> {
        let _ = (workspace_id, paths);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_stage not implemented".to_string(),
            ))
        })
    }

    /// `git.unstage`: unstage `paths` (CSV string or array), the inverse of
    /// `git.stage`. `.`/`*`/`--all` are rejected (`-32603`); idempotent on
    /// already-unstaged paths. Returns the validated path list (PROTOCOL §5.6).
    fn git_unstage(
        &self,
        workspace_id: WorkspaceId,
        paths: serde_json::Value,
    ) -> BoxFuture<'_, Result<Vec<String>>> {
        let _ = (workspace_id, paths);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_unstage not implemented".to_string(),
            ))
        })
    }

    /// `git.discard`: discard working-tree changes to `paths` (CSV string or
    /// array), mirroring `gitService.discardChanges`: tracked paths are
    /// restored from the index (`git checkout -- <paths>`); untracked paths
    /// are deleted from disk. Staged changes are untouched. `.`/`*`/`--all`
    /// are rejected (`-32603`); idempotent on already-clean paths. Returns the
    /// validated path list (PROTOCOL §5.6).
    fn git_discard(
        &self,
        workspace_id: WorkspaceId,
        paths: serde_json::Value,
    ) -> BoxFuture<'_, Result<Vec<String>>> {
        let _ = (workspace_id, paths);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_discard not implemented".to_string(),
            ))
        })
    }

    /// `git.getBranches`: branches for a known `repo_path`; an unknown repo path
    /// is `-32602` (PROTOCOL §5.6).
    fn git_get_branches(
        &self,
        repo_path: String,
        include_remote: bool,
    ) -> BoxFuture<'_, Result<GitBranches>> {
        let _ = (repo_path, include_remote);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_get_branches not implemented".to_string(),
            ))
        })
    }

    /// `git.branchStatus`: ahead/behind vs `origin/<branch_name>` + working-tree
    /// uncommitted-changes flag for a known `repo_path`. Same known-repo gate as
    /// `git_get_branches`; an unknown repo path is `-32602` (PROTOCOL §5.6).
    fn git_branch_status(
        &self,
        repo_path: String,
        branch_name: String,
    ) -> BoxFuture<'_, Result<GitBranchStatus>> {
        let _ = (repo_path, branch_name);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_branch_status not implemented".to_string(),
            ))
        })
    }

    /// `git.pull`: fetch + rebase-pull `branch_name` from `origin` for the repo
    /// at `repo_path` (path-based like `git_get_branches`; an invalid repo path
    /// is `-32602`). Ordinary pull failures are a structured `{ ok: false,
    /// error }` result, not an `Err` (PROTOCOL §5.6).
    fn git_pull(
        &self,
        repo_path: String,
        branch_name: String,
    ) -> BoxFuture<'_, Result<GitPullResult>> {
        let _ = (repo_path, branch_name);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_pull not implemented".to_string(),
            ))
        })
    }

    /// `git.agentCommit`: stage the agent's changes (or `files` when given) and
    /// commit them; `user_requested` bypasses the auto-commit gate (PROTOCOL
    /// §5.6). When `agent_id` (and optionally `linked_note_id`) are present, the
    /// commit body carries `Agent-Id:` / `Linked-Note-Id:` attribution trailers;
    /// the FE/transport path passes `None` for both (no agent context).
    ///
    /// With `git_root_id` the commit targets the registered secondary git
    /// root instead of the workspace worktree (monorepo#2053): an unknown id
    /// — or one registered to a different workspace — is `InvalidParams`
    /// (`-32602`). `None` preserves the primary-worktree behavior exactly.
    #[expect(clippy::too_many_arguments)]
    fn git_agent_commit(
        &self,
        workspace_id: WorkspaceId,
        message: String,
        agent_id: Option<AgentId>,
        linked_note_id: Option<NoteId>,
        files: Option<Vec<String>>,
        user_requested: bool,
        git_root_id: Option<WorkspaceGitRootId>,
    ) -> BoxFuture<'_, Result<GitAgentCommitResult>> {
        let _ = (
            workspace_id,
            message,
            agent_id,
            linked_note_id,
            files,
            user_requested,
            git_root_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_agent_commit not implemented".to_string(),
            ))
        })
    }

    /// `git.checkMergeConflicts`: whether merging the current branch into
    /// `target_branch` (or the detected default) would conflict (PROTOCOL §5.6).
    fn git_check_merge_conflicts(
        &self,
        workspace_id: WorkspaceId,
        target_branch: Option<String>,
    ) -> BoxFuture<'_, Result<GitMergeConflicts>> {
        let _ = (workspace_id, target_branch);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_check_merge_conflicts not implemented".to_string(),
            ))
        })
    }

    /// `git.changes`: the working-tree file list (`FileStatus[]`) for a
    /// workspace — the same `files` array as `git.status`. Remote workspaces and
    /// non-repositories return an empty array (wire §7.7). When `git_root_id`
    /// is set, the scan targets that registered root's path; an unknown or
    /// foreign id is `InvalidParams` (`-32602`).
    fn git_changes(
        &self,
        workspace_id: WorkspaceId,
        git_root_id: Option<WorkspaceGitRootId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, git_root_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_changes not implemented".to_string(),
            ))
        })
    }

    /// `git.diffs`: per-file diff hunks. When `commit_hash` is set, returns
    /// the per-file hunks for `<commit_hash>^..<commit_hash>` (the commit's own
    /// changes vs its first parent; a root commit yields all-additions) and the
    /// `staged` flag is ignored. Otherwise `staged` selects the HEAD→index diff
    /// (`true`) or the index→workdir diff (`false`, default). `paths` restricts
    /// the result to exactly those workspace-relative files (literal matching;
    /// the wire `path` param arrives folded into this set); `None` or an empty
    /// vec means the full tree. Returns `[{ path, hunks }]`; remote/non-repo
    /// workspaces and an unresolvable `commit_hash` return an empty array
    /// (wire §7.7). When `git_root_id` is set, the walk targets that
    /// registered root's path; an unknown or foreign id is `InvalidParams`
    /// (`-32602`).
    fn git_diffs(
        &self,
        workspace_id: WorkspaceId,
        paths: Option<Vec<String>>,
        staged: bool,
        commit_hash: Option<String>,
        git_root_id: Option<WorkspaceGitRootId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, paths, staged, commit_hash, git_root_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_diffs not implemented".to_string(),
            ))
        })
    }

    /// `git.diffs` with a byte budget (PROTOCOL §5.6 "Response budget"):
    /// see [`GitDiffPage`] ([`Self::git_diffs`] uses the default page). The
    /// default implementation ignores the page.
    fn git_diffs_budgeted(
        &self,
        workspace_id: WorkspaceId,
        paths: Option<Vec<String>>,
        staged: bool,
        commit_hash: Option<String>,
        git_root_id: Option<WorkspaceGitRootId>,
        page: GitDiffPage,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = page;
        self.git_diffs(workspace_id, paths, staged, commit_hash, git_root_id)
    }

    /// `git.commitDetails`: metadata + per-file `(additions, deletions)` for a
    /// single commit, addressed by `commit_hash` (full SHA or short ref).
    /// Returns the wire shape `{ commitHash, author, authorEmail, date, message,
    /// files: string[], fileDetails: [{ path, additions, deletions }] }`.
    /// Remote/non-repo workspaces and an unresolvable hash return an empty
    /// envelope (`{ commitHash, fileDetails: [], files: [] }`) so the FE renders
    /// a friendly empty state instead of crashing (wire §7.7). When
    /// `git_root_id` is set, the read runs against that registered git root's
    /// path instead of the workspace worktree; an unknown id or one belonging
    /// to another workspace is `InvalidParams` (`-32602`).
    fn git_commit_details(
        &self,
        workspace_id: WorkspaceId,
        commit_hash: String,
        git_root_id: Option<WorkspaceGitRootId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, commit_hash, git_root_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_commit_details not implemented".to_string(),
            ))
        })
    }

    /// `git.commits`: paginated reverse-chronological commit history as the
    /// canonical §5.5 page envelope `{ items: CommitInfo[], nextToken }`. Remote
    /// workspaces and non-repositories return an empty page (wire §7.7). When
    /// `git_root_id` is set, the walk targets that registered root's path; an
    /// unknown or foreign id is `InvalidParams` (`-32602`).
    fn git_commits(
        &self,
        workspace_id: WorkspaceId,
        limit: Option<i64>,
        page_token: Option<String>,
        git_root_id: Option<WorkspaceGitRootId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, limit, page_token, git_root_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_commits not implemented".to_string(),
            ))
        })
    }

    /// `git.showFile`: raw file content at a revision (`git show <ref>:<path>`
    /// semantics) as `{ content }`. `ref` accepts anything revparse-able plus
    /// the index ref `":0"`; a path missing at the ref and remote/non-repo
    /// workspaces return `{ content: "" }` (wire §7.7), while an unresolvable
    /// `ref` is `-32603` (PROTOCOL §5.6 extensions). When `git_root_id` is
    /// set, the read targets that registered root's path; an unknown or
    /// foreign id is `InvalidParams` (`-32602`).
    fn git_show_file(
        &self,
        workspace_id: WorkspaceId,
        file_path: String,
        git_ref: String,
        git_root_id: Option<WorkspaceGitRootId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, file_path, git_ref, git_root_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_show_file not implemented".to_string(),
            ))
        })
    }

    /// `git.showFileChunk`: one offset window of the raw blob bytes that
    /// [`Self::git_show_file`] would serve, as `{ content (base64),
    /// bytesRead, size }` (`size` = whole blob byte length). Same path, ref,
    /// root and fallback rules (a missing path or an unknown/remote/non-repo
    /// workspace is an empty blob). `length` is capped at the transfer chunk
    /// size; over-cap or zero → `Error::InvalidParams`.
    fn git_show_file_chunk(
        &self,
        workspace_id: WorkspaceId,
        file_path: String,
        git_ref: String,
        git_root_id: Option<WorkspaceGitRootId>,
        offset: u64,
        length: u64,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            file_path,
            git_ref,
            git_root_id,
            offset,
            length,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_show_file_chunk not implemented".to_string(),
            ))
        })
    }

    /// `git.numstat`: per-file additions/deletions for a workspace's tracked
    /// changes (mirrors `git diff --numstat`). When `base_ref`/`base_sha` are
    /// set, resolves the branch boundary (merge-base of `target_ref` and
    /// `base_ref`, else `base_sha` when it is an ancestor of `target_ref`) and
    /// returns `<boundary>..<target_ref>`; else `staged=true` selects HEAD→index
    /// (`--cached`), `staged=false` selects index→workdir tracked-only, and the
    /// unset/`None` default is HEAD→workdir tracked-only. `target_ref` defaults
    /// to `HEAD`. `paths` filters to the given repo-relative paths. Result is
    /// `[{ filePath, additions, deletions }]`; remote/non-repo workspaces and
    /// an unresolved boundary return an empty array (wire §7.7).
    fn git_numstat(
        &self,
        workspace_id: WorkspaceId,
        staged: Option<bool>,
        base_ref: Option<String>,
        base_sha: Option<String>,
        target_ref: Option<String>,
        paths: Option<Vec<String>>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, staged, base_ref, base_sha, target_ref, paths);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_numstat not implemented".to_string(),
            ))
        })
    }

    /// `git.branchDiff`: committed diff of `target_ref` vs the branch boundary
    /// (merge-base of `target_ref` and `base_ref`, else `base_sha` when it is
    /// an ancestor of `target_ref`). Returns
    /// `[{ file, chunks: [], oldContent, newContent }]` — each entry carries the
    /// full file contents at the boundary and target so the FE branch-base
    /// viewer can render the diff without a follow-up read. `target_ref`
    /// defaults to `HEAD`. `paths` narrows the result. Remote/non-repo
    /// workspaces and an unresolved boundary return an empty array (wire §7.7);
    /// omitting both `base_ref` and `base_sha` is `-32602`.
    fn git_branch_diff(
        &self,
        workspace_id: WorkspaceId,
        base_ref: Option<String>,
        base_sha: Option<String>,
        target_ref: Option<String>,
        paths: Option<Vec<String>>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, base_ref, base_sha, target_ref, paths);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_branch_diff not implemented".to_string(),
            ))
        })
    }

    /// `git.branchDiff` with a byte budget (see [`Self::git_diffs_budgeted`]).
    /// The default implementation ignores the budget.
    fn git_branch_diff_budgeted(
        &self,
        workspace_id: WorkspaceId,
        base_ref: Option<String>,
        base_sha: Option<String>,
        target_ref: Option<String>,
        paths: Option<Vec<String>>,
        page: GitDiffPage,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = page;
        self.git_branch_diff(workspace_id, base_ref, base_sha, target_ref, paths)
    }

    /// `git.getRemoteUrl`: the configured URL of the named remote for the git
    /// repository at `repo_path` (default `remote_name` = `"origin"`). Result
    /// is `{ url: string | null }` — a missing remote folds to `null` rather
    /// than an error (FE `git-tracking:get-remote-url` parity). Path-based
    /// like the branch reads (§5.6): a nonexistent or non-git `repo_path` is
    /// `-32602`.
    fn git_get_remote_url(
        &self,
        repo_path: String,
        remote_name: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (repo_path, remote_name);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_get_remote_url not implemented".to_string(),
            ))
        })
    }

    /// `git.stageHunk`: apply `hunk_patch` (a unified-diff patch for one or
    /// more hunks) to the index only for `file_path`, mirroring
    /// `gitService.stageHunk` (`git apply --cached [--3way]`). Failures surface
    /// as `-32603` (PROTOCOL §5.6).
    fn git_stage_hunk(
        &self,
        workspace_id: WorkspaceId,
        file_path: String,
        hunk_patch: String,
    ) -> BoxFuture<'_, Result<()>> {
        let _ = (workspace_id, file_path, hunk_patch);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_stage_hunk not implemented".to_string(),
            ))
        })
    }

    /// `git.unstageHunk`: reverse-apply `hunk_patch` to the index only for
    /// `file_path`, mirroring `gitService.unstageHunk`
    /// (`git apply --cached --reverse [--3way]`). Failures surface as `-32603`
    /// (PROTOCOL §5.6).
    fn git_unstage_hunk(
        &self,
        workspace_id: WorkspaceId,
        file_path: String,
        hunk_patch: String,
    ) -> BoxFuture<'_, Result<()>> {
        let _ = (workspace_id, file_path, hunk_patch);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_unstage_hunk not implemented".to_string(),
            ))
        })
    }

    /// `git.push`: push the workspace's current branch to `origin` (with
    /// `+refs/heads/<branch>` when `force` is set), mirroring
    /// `gitService.push`. Returns `{ branch, pushedSha }` (camelCase on the
    /// wire — see PROTOCOL §5.6). Failures surface as `-32603`.
    fn git_push(
        &self,
        workspace_id: WorkspaceId,
        force: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, force);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_push not implemented".to_string(),
            ))
        })
    }

    /// `git.fetch`: fetch the workspace's current branch from `origin`,
    /// mirroring `gitService.fetch`. Updates the local remote-tracking ref.
    /// Failures surface as `-32603` (PROTOCOL §5.6).
    fn git_fetch(&self, workspace_id: WorkspaceId) -> BoxFuture<'_, Result<()>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_fetch not implemented".to_string(),
            ))
        })
    }

    /// `git.createBranch`: create `branch_name` from `HEAD` in the workspace's
    /// worktree and optionally check it out (`gitService.createBranch`).
    /// Failures surface as `-32603` (PROTOCOL §5.6).
    fn git_create_branch(
        &self,
        workspace_id: WorkspaceId,
        branch_name: String,
        checkout: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, branch_name, checkout);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_create_branch not implemented".to_string(),
            ))
        })
    }

    /// `git.checkoutBranch`: check out an existing `branch_name` in the
    /// workspace's worktree (`gitService.checkoutBranch`). Failures surface as
    /// `-32603` (PROTOCOL §5.6).
    fn git_checkout_branch(
        &self,
        workspace_id: WorkspaceId,
        branch_name: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, branch_name);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_checkout_branch not implemented".to_string(),
            ))
        })
    }

    /// `git.renameBranch`: rename `old_branch_name` → `new_branch_name` in the
    /// workspace's repository (`gitService.renameBranch`). Refuses when the old
    /// branch is missing, the new name already exists, or the new name is
    /// checked out in another worktree. A same-as-old new name (after trim) is
    /// a no-op. Failures surface as `-32603`; validation failures (empty
    /// `old_branch_name` or empty `new_branch_name`) as `-32602`
    /// (PROTOCOL §5.6).
    fn git_rename_branch(
        &self,
        workspace_id: WorkspaceId,
        old_branch_name: String,
        new_branch_name: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, old_branch_name, new_branch_name);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_rename_branch not implemented".to_string(),
            ))
        })
    }

    /// `git.removeLockFile`: delete `index.lock` in the workspace worktree's
    /// git dir (`gitService.removeLockFile`). Returns `{ removed: bool }`;
    /// a missing lock file is not an error. Remote workspaces short-circuit
    /// `{ removed: false }`. Failures surface as `-32603` (PROTOCOL §5.6).
    fn git_remove_lock_file(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_remove_lock_file not implemented".to_string(),
            ))
        })
    }

    /// `git.clone`: streaming clone of `url` into `<parent_dir>/<target_name>`
    /// (or the URL-derived basename when `target_name` is `None`). Returns
    /// `{ requestId, targetPath }` promptly and pushes `git:clone:progress`
    /// frames followed by a terminal `git:clone:done` on the event bus,
    /// correlated by `requestId` (PROTOCOL §5.6 / §6.5). Payloads never carry
    /// the source URL or credentials. `-32602` on missing/invalid params;
    /// `-32603` when the daemon cannot spawn `git`.
    fn git_clone(
        &self,
        url: String,
        parent_dir: String,
        target_name: Option<String>,
        request_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (url, parent_dir, target_name, request_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::git_clone not implemented".to_string(),
            ))
        })
    }

    /// `repo.list`: the persistent known-repository registry, most-recently-used
    /// first, as `{ repos: KnownRepo[] }` (PROTOCOL §5.6). Populates the iOS
    /// Create-Workspace picker; the first invocation also lazily syncs repos from
    /// existing workspaces (never blocking/failing the response).
    fn repo_list(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::repo_list not implemented".to_string(),
            ))
        })
    }

    /// `repo.remove`: delete one entry from the persistent known-repository
    /// registry by `path`, as `{ removed: bool }` (PROTOCOL §5.11). Removing a
    /// path that is not registered is not an error — `removed` is `false`.
    fn repo_remove(&self, path: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = path;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::repo_remove not implemented".to_string(),
            ))
        })
    }

    /// `repo.warmCache`: kick off an opportunistic background refresh of the
    /// daemon-managed repo cache for one GitHub repo, as
    /// `{ started: true, owner, repo }` — the RPC returns immediately while
    /// the fetch runs detached. At most one warm runs daemon-wide; a call
    /// while one is in flight is rejected with [`Error::WarmInFlight`]
    /// (PROTOCOL §5.6). A `githubUrl` with no owner/repo pair is `-32602`.
    fn repo_warm_cache(&self, github_url: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = github_url;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::repo_warm_cache not implemented".to_string(),
            ))
        })
    }

    /// `pr.status`: the active PR's state, mergeability, and summary. Requires an
    /// active PR; otherwise `-32603` (PROTOCOL §5.7).
    fn pr_status(&self, workspace_id: WorkspaceId) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::pr_status not implemented".to_string(),
            ))
        })
    }

    /// `pr.refresh`: force the same PR discovery/refresh the background sweep
    /// runs for one workspace, returning the post-refresh linkage state as
    /// `{ outcome, prNumber?, prUrl?, prStatus?, pullRequests }`. Ineligible
    /// workspaces (remote/archived/no repo) report `outcome: "skipped"` rather
    /// than erroring (PROTOCOL §5.7 extension).
    fn pr_refresh(&self, workspace_id: WorkspaceId) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::pr_refresh not implemented".to_string(),
            ))
        })
    }

    /// Automatic `pr.refresh` calls share daemon admission with the sweep.
    /// Kept separate from explicit refresh to preserve existing callers.
    fn pr_refresh_automatic(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "automatic PR refresh not implemented".into(),
            ))
        })
    }

    /// `ws.pr.snapshot` engine (MCP-only surface, not in the FE router
    /// catalog): a compact, diff-friendly snapshot of PR `pr_number` — state,
    /// mergeability + blocked reason, check-run tally, review decision, and
    /// comment counts — for hook-based PR monitoring. Scoped to the
    /// workspace's repo unless `repo` (an `"owner/name"` slug) overrides it;
    /// the result always echoes the resolved repo as `repo` so a wrong-repo
    /// read is detectable. `pr_number` is REQUIRED; there is no active-PR
    /// fallback.
    fn pr_state(
        &self,
        workspace_id: WorkspaceId,
        pr_number: u64,
        repo: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, pr_number, repo);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::pr_state not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // `github.*` explicit-addressing surface (PROTOCOL §5.27). Unlike `pr.*`
    // (workspace/active-PR scoped), every data method takes `(owner, repo[,
    // number])` directly. Backed by the same `intent-sourcecontrol` engine.
    // ------------------------------------------------------------------------

    /// `github.pulls.create`: open a PR with `head` sent **verbatim** (no
    /// `owner:branch` login prefix) — `{ pull }` (PROTOCOL §5.27).
    #[expect(clippy::too_many_arguments)]
    fn github_pulls_create(
        &self,
        owner: String,
        repo: String,
        title: String,
        body: String,
        head: String,
        base: String,
        draft: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, title, body, head, base, draft);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_pulls_create not implemented".to_string(),
            ))
        })
    }

    /// `github.pulls.get`: `GET /repos/{owner}/{repo}/pulls/{number}` → `{ pull }`.
    fn github_pulls_get(
        &self,
        owner: String,
        repo: String,
        number: u64,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, number);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_pulls_get not implemented".to_string(),
            ))
        })
    }

    /// Read-only explicitly addressed PR checks (PROTOCOL §5.27).
    fn github_pulls_checks(
        &self,
        owner: String,
        repo: String,
        number: u64,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, number);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_pulls_checks not implemented".into(),
            ))
        })
    }

    /// Read-only explicitly addressed PR reviews (PROTOCOL §5.27).
    fn github_pulls_reviews(
        &self,
        owner: String,
        repo: String,
        number: u64,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, number, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_pulls_reviews not implemented".into(),
            ))
        })
    }

    /// Read-only explicitly addressed PR files (PROTOCOL §5.27).
    fn github_pulls_files(
        &self,
        owner: String,
        repo: String,
        number: u64,
        limit: Option<i64>,
        next_token: Option<String>,
        expected_head_sha: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, number, limit, next_token, expected_head_sha);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_pulls_files not implemented".into(),
            ))
        })
    }

    /// `github.pulls.list`: `GET /repos/{owner}/{repo}/pulls` → `{ pulls, nextToken }`.
    #[expect(clippy::too_many_arguments)]
    fn github_pulls_list(
        &self,
        owner: String,
        repo: String,
        state: Option<String>,
        head: Option<String>,
        base: Option<String>,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, state, head, base, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_pulls_list not implemented".to_string(),
            ))
        })
    }

    // ========================================================================
    // github.* browse / auth / identity (PROTOCOL §5.27)
    //
    // Repo-addressed GitHub operations backed by the `SourceControl` engine,
    // distinct from the workspace/active-PR `pr.*` surface. The PAT comes from
    // the environment and is NEVER logged, echoed, or returned over the wire —
    // only derived identity / connection state crosses it.
    // ========================================================================

    /// `github.repos.list`: the authenticated user's repositories
    /// (`GET /user/repos`) → `{ repos: GithubRepo[], nextToken }`.
    fn github_repos_list(
        &self,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_repos_list not implemented".to_string(),
            ))
        })
    }

    /// `github.pulls.search`: `GET /search/issues` (`is:pr` + `@me`
    /// involvement + free-text `query`, optionally spanning the `repos`
    /// extras in one request) → `{ pulls, nextToken }`; every pull carries
    /// its own `owner` / `repo`.
    #[expect(clippy::too_many_arguments)]
    fn github_pulls_search(
        &self,
        owner: String,
        repo: String,
        filter: Option<String>,
        state: Option<String>,
        query: Option<String>,
        repos: Vec<RepoRef>,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, filter, state, query, repos, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_pulls_search not implemented".to_string(),
            ))
        })
    }

    /// Owner-wide form of `github.pulls.search` (organization or personal account).
    fn github_org_pulls_search(
        &self,
        org: String,
        filter: Option<String>,
        state: Option<String>,
        query: Option<String>,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (org, filter, state, query, limit, next_token);
        Box::pin(async {
            Err(Error::InvalidParams(
                "organization PR search is not supported".into(),
            ))
        })
    }

    /// `github.repos.search`: search repositories (`GET /search/repositories`)
    /// → `{ repos: GithubRepo[], nextToken }`.
    fn github_repos_search(
        &self,
        query: String,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (query, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_repos_search not implemented".to_string(),
            ))
        })
    }

    /// `github.pulls.merge`: `PUT /repos/{owner}/{repo}/pulls/{number}/merge`
    /// → `{ merged, message, sha? }`.
    fn github_pulls_merge(
        &self,
        owner: String,
        repo: String,
        number: u64,
        merge_method: Option<String>,
        commit_title: Option<String>,
        commit_message: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            owner,
            repo,
            number,
            merge_method,
            commit_title,
            commit_message,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_pulls_merge not implemented".to_string(),
            ))
        })
    }

    /// `github.repos.get`: a single repository's metadata
    /// (`GET /repos/{owner}/{repo}`) → `{ repo: GithubRepo | null }`.
    fn github_repos_get(
        &self,
        owner: String,
        repo: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_repos_get not implemented".to_string(),
            ))
        })
    }

    /// `github.repos.owners` (`repoCreate: 1`): the accounts a new
    /// repository can be created under → `{ owners: GithubRepoOwner[] }`.
    fn github_repos_owners(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_repos_owners not implemented".to_string(),
            ))
        })
    }

    /// `github.repos.create` (`repoCreate: 1`): create `owner/name` with an
    /// initial README commit → `{ repo: GithubRepo }`.
    fn github_repos_create(
        &self,
        input: crate::GithubRepoCreate,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = input;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_repos_create not implemented".to_string(),
            ))
        })
    }

    /// `github.repoConfig.get`: a remote repository's `.intent/config.json`
    /// fetched via the contents API (no clone) → `{ config, exists }`. A
    /// missing file yields `{ config: null, exists: false }`; a present but
    /// invalid file folds tolerantly to `{ config: {}, exists: true }`
    /// (mirrors the local `repoConfig.get` parse semantics).
    fn github_repo_config_get(
        &self,
        owner: String,
        repo: String,
        git_ref: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, git_ref);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_repo_config_get not implemented".to_string(),
            ))
        })
    }

    /// `github.relatedRepos.list`: the GitHub repositories a remote
    /// repository's `.gitmodules` references, fetched via the contents API
    /// (no clone) → `{ repos: [{ owner, repo, path }] }` in file order,
    /// deduplicated, the parent excluded, capped at 5. A missing or
    /// unparsable `.gitmodules` yields `{ repos: [] }` (never an error).
    fn github_related_repos_list(
        &self,
        owner: String,
        repo: String,
        git_ref: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, git_ref);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_related_repos_list not implemented".to_string(),
            ))
        })
    }

    /// `github.pulls.updateBranch`:
    /// `PUT /repos/{owner}/{repo}/pulls/{number}/update-branch` → `{ message, url? }`.
    fn github_pulls_update_branch(
        &self,
        owner: String,
        repo: String,
        number: u64,
        expected_head_sha: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, number, expected_head_sha);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_pulls_update_branch not implemented".to_string(),
            ))
        })
    }

    /// `github.issues.get`: `GET /repos/{owner}/{repo}/issues/{number}` → `{ issue }`.
    fn github_issues_get(
        &self,
        owner: String,
        repo: String,
        number: u64,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, number);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_issues_get not implemented".to_string(),
            ))
        })
    }

    /// `github.issues.list`: `GET /repos/{owner}/{repo}/issues` (PRs filtered
    /// out) → `{ issues, nextToken }`.
    fn github_issues_list(
        &self,
        owner: String,
        repo: String,
        state: Option<String>,
        labels: Option<String>,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, state, labels, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_issues_list not implemented".to_string(),
            ))
        })
    }

    /// `github.branches.list`: a repository's remote branch names
    /// (`GET /repos/{owner}/{repo}/branches`) → `{ branches: string[], nextToken }`.
    /// A non-empty `prefix` narrows the listing server-side to branch names
    /// starting with it (`GET /git/matching-refs/heads/{prefix}`); absent or
    /// blank keeps the unfiltered listing.
    fn github_branches_list(
        &self,
        owner: String,
        repo: String,
        prefix: Option<String>,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, prefix, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_branches_list not implemented".to_string(),
            ))
        })
    }

    /// `github.branches.listCached`: branch names from the daemon's local
    /// repo cache — no network I/O — →
    /// `{ cached: boolean, branches: string[], defaultBranch?: string }`
    /// (`cached: false` ⇒ empty branches, no defaultBranch).
    fn github_branches_list_cached(
        &self,
        owner: String,
        repo: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_branches_list_cached not implemented".to_string(),
            ))
        })
    }

    /// `github.issues.search`: `GET /search/issues` (`is:issue` + free-text
    /// `query`, optionally spanning the `repos` extras in one request) →
    /// `{ issues, nextToken }`; every issue carries its own `owner` / `repo`.
    #[expect(clippy::too_many_arguments)]
    fn github_issues_search(
        &self,
        owner: String,
        repo: String,
        filter: Option<String>,
        state: Option<String>,
        query: Option<String>,
        repos: Vec<RepoRef>,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, filter, state, query, repos, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_issues_search not implemented".to_string(),
            ))
        })
    }

    /// `github.authStatus`: validate the resolved token via `GET /user` and
    /// report connection state, plus the in-flight device-flow state
    /// (`deviceFlow: null | { status, userCode, verificationUri, expiresIn,
    /// interval }`) when a `github.connect` flow is pending or terminal.
    /// Never returns the token.
    fn github_auth_status(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_auth_status not implemented".to_string(),
            ))
        })
    }

    /// `github.listReviewComments`:
    /// `GET /repos/{owner}/{repo}/pulls/{number}/comments` → `{ comments, nextToken }`.
    fn github_list_review_comments(
        &self,
        owner: String,
        repo: String,
        number: u64,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, number, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_list_review_comments not implemented".to_string(),
            ))
        })
    }

    /// `github.connect`: start (or return the still-pending) GitHub OAuth
    /// device flow → `{ ok, flowId, userCode, verificationUri, expiresIn,
    /// interval }`. `flowId` is the opaque handle `github.cancelAuth` scopes
    /// to. The daemon polls GitHub in the background and emits
    /// `github:auth-changed` on terminal transitions; the token is persisted
    /// server-side and never crosses the wire.
    fn github_connect(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_connect not implemented".to_string(),
            ))
        })
    }

    /// `github.cancelAuth`: abort the in-flight device flow, if any →
    /// `{ ok, cancelled }` (`cancelled: false` when nothing was pending).
    /// With `flow_id` (the `flowId` a `github.connect` returned) only that
    /// flow is cancelled: any other pending flow is left untouched and the
    /// call answers `cancelled: false`. `None` cancels whichever flow is
    /// pending.
    fn github_cancel_auth(
        &self,
        flow_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = flow_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_cancel_auth not implemented".to_string(),
            ))
        })
    }

    /// `github.replyReviewComment`: reply to a review comment
    /// (`inReplyToId = commentId`) → `{ comment }`.
    fn github_reply_review_comment(
        &self,
        owner: String,
        repo: String,
        number: u64,
        comment_id: u64,
        body: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, number, comment_id, body);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_reply_review_comment not implemented".to_string(),
            ))
        })
    }

    /// `github.revoke`: delete the stored `sourceControl.github.token` secret
    /// and abort any in-flight device flow → `{ ok }`. Env / `gh` CLI
    /// fallback resolution is untouched.
    fn github_revoke(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_revoke not implemented".to_string(),
            ))
        })
    }

    /// `github.getReviewThreads`: GraphQL `pullRequest.reviewThreads` →
    /// `{ threads, nextToken }`.
    fn github_get_review_threads(
        &self,
        owner: String,
        repo: String,
        number: u64,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (owner, repo, number, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_get_review_threads not implemented".to_string(),
            ))
        })
    }

    /// `github.resolveThread`: GraphQL `resolveReviewThread` → `{ isResolved: true }`.
    fn github_resolve_thread(&self, thread_id: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = thread_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_resolve_thread not implemented".to_string(),
            ))
        })
    }

    /// `github.unresolveThread`: GraphQL `unresolveReviewThread` →
    /// `{ isResolved: false }`.
    fn github_unresolve_thread(
        &self,
        thread_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = thread_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_unresolve_thread not implemented".to_string(),
            ))
        })
    }

    /// `github.getUser`: GitHub-derived identity (`GET /user`) →
    /// `{ user: GithubUser | null }`. Never includes the PAT.
    fn github_get_user(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_get_user not implemented".to_string(),
            ))
        })
    }

    /// `github.users.search`: login-prefix user search (`GET /search/users`)
    /// → `{ users: [{ id, login, avatarUrl, htmlUrl }] }`. `limit` defaults to
    /// 8 and is clamped into `[1, 10]`; a blank `query` answers `{ users: [] }`
    /// without touching the forge.
    fn github_users_search(
        &self,
        query: String,
        limit: Option<i64>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (query, limit);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_users_search not implemented".to_string(),
            ))
        })
    }

    /// `github.identityProof.create`: publish a host-issued `nonce` in a
    /// **secret gist** created with the stored GitHub token (guest half of
    /// the gist identity-proof join flow) → `{ gistId, login }`. Refused
    /// with `Error::IdentityProof` (`github-not-connected` when no token is
    /// stored or GitHub rejects it, `github-scope-missing` when the token
    /// lacks the `gist` scope, `github-unreachable` on transport failure).
    /// Owner-client only. Never returns the token.
    fn github_identity_proof_create(
        &self,
        nonce: String,
        host_label: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (nonce, host_label);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_identity_proof_create not implemented".to_string(),
            ))
        })
    }

    /// `github.identityProof.delete`: delete a proof gist created by
    /// `github.identityProof.create` → `{ ok: true }`. Idempotent (an
    /// already-deleted gist is `ok`); same bounded `Error::IdentityProof`
    /// codes as create, the `gist`-scope check included. The gist is read
    /// back before the delete and must be a proof gist (exactly one file,
    /// `intent-join-proof.txt`); any other gist of the account is refused
    /// with `-32602` and nothing is deleted. Owner-client only.
    fn github_identity_proof_delete(
        &self,
        gist_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = gist_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::github_identity_proof_delete not implemented".to_string(),
            ))
        })
    }

    /// `sourceControl.identityProof.create` (protocol 10.8): the
    /// provider-generic form of `github.identityProof.create`. `provider` is
    /// `github` (a secret gist, as the alias) or `gitlab` (a **public**
    /// personal snippet on `host` — the bound instance when omitted); the
    /// proof is made with the stored token for that `(provider, host)` only.
    /// → `{ proofId, provider, host, login, externalUserId, avatarUrl }`
    /// (`externalUserId` / `avatarUrl` are `null` when the forge's create
    /// does not report them — GitHub). Refused with `Error::IdentityProof`
    /// (`<provider>-not-connected` / `-scope-missing` / `-unreachable`).
    /// Owner-client only. Never returns the token.
    fn source_control_identity_proof_create(
        &self,
        provider: String,
        host: Option<String>,
        nonce: String,
        host_label: String,
        purpose: Option<String>,
        expected_identity: Option<crate::PrincipalIdentity>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            provider,
            host,
            nonce,
            host_label,
            purpose,
            expected_identity,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::source_control_identity_proof_create not implemented".to_string(),
            ))
        })
    }

    /// `sourceControl.identityProof.delete` (protocol 10.8): delete the
    /// proof `proofId` (a gist id / snippet id) created by
    /// `sourceControl.identityProof.create` for the same `(provider, host)`
    /// → `{ ok: true }`. Idempotent (an already-deleted proof is `ok`); the
    /// proof is read back first and anything that is not an Intent proof is
    /// refused with `-32602`, nothing deleted. Same bounded
    /// `Error::IdentityProof` codes as create. Owner-client only.
    fn source_control_identity_proof_delete(
        &self,
        provider: String,
        host: Option<String>,
        proof_id: String,
        purpose: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host, proof_id, purpose);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::source_control_identity_proof_delete not implemented".to_string(),
            ))
        })
    }

    // ========================================================================
    // sourceControl.* — provider-generic forge auth (PROTOCOL §5.27
    // "Provider-generic auth — `sourceControl.*`", v10.5). `provider` is
    // `"github"` | `"gitlab"` (anything else → `-32602`); `host` is
    // gitlab-only (a non-empty host with `provider: "github"` → `-32602`).
    // The `github.authStatus` / `connect` / `cancelAuth` / `revoke` /
    // `getUser` quintet above is served as aliases of these with
    // `provider: "github"` pinned and the additive fields projected away.
    // ========================================================================

    /// Collaboration-only `identity.authStatus`; administrator of the local signing-in daemon only.
    fn identity_auth_status(
        &self,
        provider: String,
        host: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host);
        Box::pin(async {
            Err(Error::Internal(
                "collaboration identity not implemented".into(),
            ))
        })
    }

    /// Collaboration-only `identity.connect`; administrator of the local signing-in daemon only.
    fn identity_connect(
        &self,
        provider: String,
        host: Option<String>,
        method: Option<String>,
        token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host, method, token);
        Box::pin(async {
            Err(Error::Internal(
                "collaboration identity not implemented".into(),
            ))
        })
    }

    /// Collaboration-only `identity.cancelAuth`; administrator of the local signing-in daemon only.
    fn identity_cancel_auth(
        &self,
        provider: String,
        host: Option<String>,
        flow_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host, flow_id);
        Box::pin(async {
            Err(Error::Internal(
                "collaboration identity not implemented".into(),
            ))
        })
    }

    /// Collaboration-only `identity.revoke`; administrator of the local signing-in daemon only.
    fn identity_revoke(
        &self,
        provider: String,
        host: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host);
        Box::pin(async {
            Err(Error::Internal(
                "collaboration identity not implemented".into(),
            ))
        })
    }

    /// Collaboration-only `identity.getUser`; administrator of the local signing-in daemon only.
    fn identity_get_user(
        &self,
        provider: String,
        host: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host);
        Box::pin(async {
            Err(Error::Internal(
                "collaboration identity not implemented".into(),
            ))
        })
    }

    /// Collaboration-only `identity.select`; administrator of the local signing-in daemon only.
    fn identity_select(
        &self,
        provider: String,
        host: Option<String>,
        external_user_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host, external_user_id);
        Box::pin(async {
            Err(Error::Internal(
                "collaboration identity not implemented".into(),
            ))
        })
    }

    /// `sourceControl.authStatus { provider, host? }`: the `github.authStatus`
    /// shape plus additive `provider`, `host`, `method`
    /// (`"device" | "pat" | "env" | null`), `user?` (iff `isConfigured`) and
    /// `deviceGrantSupported`.
    fn source_control_auth_status_for_instance(
        &self,
        provider: String,
        host: Option<String>,
        instance_base_url: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        if instance_base_url.is_some() {
            return Box::pin(async {
                Err(Error::InvalidParams(
                    "full GitLab instance target is unsupported".into(),
                ))
            });
        }
        self.source_control_auth_status(provider, host)
    }

    fn source_control_auth_status(
        &self,
        provider: String,
        host: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::source_control_auth_status not implemented".to_string(),
            ))
        })
    }

    /// `sourceControl.connect { provider, host?, method?, token? }`: start (or
    /// return the still-pending) device grant for `(provider, host)` →
    /// `{ ok, userCode, verificationUri, expiresIn, interval }`, or with
    /// `method: "pat"` validate + persist the in-band `token` →
    /// `{ ok: true, method: "pat" }`. 🔒 `token` is never logged or echoed.
    /// A provider holds one credential for one bound host, so a connect that
    /// binds `host` — device or PAT — supersedes a device flow still pending
    /// for any host (its late completion is discarded: no write, no event).
    fn source_control_connect_for_instance(
        &self,
        provider: String,
        host: Option<String>,
        method: Option<String>,
        token: Option<String>,
        instance_base_url: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        if instance_base_url.is_some() {
            return Box::pin(async {
                Err(Error::InvalidParams(
                    "full GitLab instance target is unsupported".into(),
                ))
            });
        }
        self.source_control_connect(provider, host, method, token)
    }

    fn source_control_connect(
        &self,
        provider: String,
        host: Option<String>,
        method: Option<String>,
        token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host, method, token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::source_control_connect not implemented".to_string(),
            ))
        })
    }

    /// `sourceControl.cancelAuth { provider, host? }`: abort the pending device
    /// grant for `(provider, host)` → `{ ok: true, cancelled }`.
    fn source_control_cancel_auth_for_instance(
        &self,
        provider: String,
        host: Option<String>,
        instance_base_url: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        if instance_base_url.is_some() {
            return Box::pin(async {
                Err(Error::InvalidParams(
                    "full GitLab instance target is unsupported".into(),
                ))
            });
        }
        self.source_control_cancel_auth(provider, host)
    }

    fn source_control_cancel_auth(
        &self,
        provider: String,
        host: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::source_control_cancel_auth not implemented".to_string(),
            ))
        })
    }

    /// `sourceControl.revoke { provider, host? }`: delete the stored
    /// `sourceControl.<provider>.token`, abort any in-flight grant and emit
    /// `sourceControl:auth-changed { status: "revoked" }` → `{ ok: true }`.
    fn source_control_revoke_for_instance(
        &self,
        provider: String,
        host: Option<String>,
        instance_base_url: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        if instance_base_url.is_some() {
            return Box::pin(async {
                Err(Error::InvalidParams(
                    "full GitLab instance target is unsupported".into(),
                ))
            });
        }
        self.source_control_revoke(provider, host)
    }

    fn source_control_revoke(
        &self,
        provider: String,
        host: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::source_control_revoke not implemented".to_string(),
            ))
        })
    }

    /// `sourceControl.getUser { provider, host? }`: the authenticated identity
    /// from the host's user probe → `{ user: SourceControlUser | null }`; a
    /// rejected credential → `source-control-unauthorized`.
    fn source_control_get_user_for_instance(
        &self,
        provider: String,
        host: Option<String>,
        instance_base_url: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        if instance_base_url.is_some() {
            return Box::pin(async {
                Err(Error::InvalidParams(
                    "full GitLab instance target is unsupported".into(),
                ))
            });
        }
        self.source_control_get_user(provider, host)
    }

    fn source_control_get_user(
        &self,
        provider: String,
        host: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::source_control_get_user not implemented".to_string(),
            ))
        })
    }

    // ========================================================================
    // principal.* (multiplayer w1)
    // ========================================================================

    /// `principal.me`: the principal the current request is bound to →
    /// `{ id, login?, displayName?, avatarUrl?, isAdministrator }`. Profile
    /// fields are the cached GitHub identity (served offline); a wire caller
    /// resolves to its bound principal, agent and daemon callers to the
    /// primary principal. Fails when no caller is bound (fail-closed).
    /// Intent apps (PROTOCOL §5.60, Labs): one entry point for every
    /// router `app.*` method (library, approval, sessions and the
    /// app-principal methods). The method name is the full wire name. The
    /// implementation checks the caller per method; the transport has
    /// already applied its connection-level allowlists.
    fn app_call(
        &self,
        method: String,
        params: serde_json::Map<String, serde_json::Value>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (method, params);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::app_call not implemented".to_string(),
            ))
        })
    }

    /// `app.session.attach` (PROTOCOL §5.60): resolve a session token to
    /// its app principal. The transport binds the connection on success.
    fn app_session_attach(
        &self,
        token: String,
    ) -> BoxFuture<'_, Result<crate::apps::AppAttachment>> {
        let _ = token;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::app_session_attach not implemented".to_string(),
            ))
        })
    }

    /// End the app sessions an administrator connection opened, when that
    /// connection closes (PROTOCOL §5.60 "Session end").
    fn app_sessions_end(&self, session_ids: Vec<String>) -> BoxFuture<'_, ()> {
        let _ = session_ids;
        Box::pin(async {})
    }

    fn principal_me(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::principal_me not implemented".to_string(),
            ))
        })
    }

    /// `principal.list` (direct guest add): the host's credentialed people
    /// → `{ principals: [{ principalId, login?, displayName?, avatarUrl?,
    /// githubUserId?, identity?, hostRole }] }` — every non-primary principal holding at least
    /// one active (non-revoked) credential, by `createdAt`; a guest that
    /// revoked itself is omitted (it cannot connect). No params.
    /// Available to the owner and active host members; workspace guests
    /// are `Forbidden`. Trusted agents and the daemon retain their access.
    fn principal_list(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::principal_list not implemented".to_string(),
            ))
        })
    }

    /// Human-only conversation history with participant authorization.
    fn discussion_list(
        &self,
        workspace_id: WorkspaceId,
        conversation_id: String,
        before_sequence: Option<i64>,
        after_sequence: Option<i64>,
        limit: u32,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            conversation_id,
            before_sequence,
            after_sequence,
            limit,
        );
        Box::pin(async { Err(Error::Internal("discussion.list not implemented".into())) })
    }
    /// Atomic first send or participant-authorized append with exact retry semantics.
    fn discussion_send(
        &self,
        workspace_id: WorkspaceId,
        message_id: String,
        body: String,
        target: crate::discussion::DiscussionTarget,
    ) -> BoxFuture<'_, Result<crate::discussion::DiscussionSendResult>> {
        let _ = (workspace_id, message_id, body, target);
        Box::pin(async { Err(Error::Internal("discussion.send not implemented".into())) })
    }
    /// Human-only compare-and-swap control of an explicitly addressed invocation.
    fn discussion_control_agent(
        &self,
        request: crate::discussion::DiscussionAgentControl,
        retry: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (request, retry);
        Box::pin(async { Err(Error::Internal("discussion control not implemented".into())) })
    }
    /// Set one human's desired reaction state; retries are no-ops.
    fn discussion_react(
        &self,
        workspace_id: WorkspaceId,
        conversation_id: String,
        message_id: String,
        reaction: String,
        active: bool,
    ) -> BoxFuture<'_, Result<crate::discussion::DiscussionReactionState>> {
        let _ = (workspace_id, conversation_id, message_id, reaction, active);
        Box::pin(async { Err(Error::Internal("discussion.react not implemented".into())) })
    }
    /// Rename a workspace-wide discussion as its owner or manager.
    fn discussion_rename(
        &self,
        workspace_id: WorkspaceId,
        conversation_id: String,
        name: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, conversation_id, name);
        Box::pin(async {
            Err(Error::Internal(
                "discussion management not implemented".into(),
            ))
        })
    }

    /// Delete a workspace-wide discussion as its owner.
    fn discussion_delete(
        &self,
        workspace_id: WorkspaceId,
        conversation_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, conversation_id);
        Box::pin(async {
            Err(Error::Internal(
                "discussion management not implemented".into(),
            ))
        })
    }

    /// Bounded discovery, with legacy private history filtered by original participation.
    fn discussion_conversations(
        &self,
        workspace_id: WorkspaceId,
        before_id: Option<String>,
        limit: u32,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, before_id, limit);
        Box::pin(async {
            Err(Error::Internal(
                "discussion.conversations not implemented".into(),
            ))
        })
    }
    /// Bounded offline-capable effective member picker.
    fn discussion_recipients(
        &self,
        workspace_id: WorkspaceId,
        query: String,
        after_id: Option<String>,
        limit: u32,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, query, after_id, limit);
        Box::pin(async {
            Err(Error::Internal(
                "discussion.recipients not implemented".into(),
            ))
        })
    }
    /// Delivery-time participant projection, including owners. Fail closed by default.
    fn discussion_project_event(
        &self,
        event: crate::Event,
    ) -> BoxFuture<'_, Result<Option<crate::Event>>> {
        let _ = event;
        Box::pin(async { Ok(None) })
    }

    /// `workspace.members.list` (multiplayer w3): the members of a workspace
    /// → `{ members: [{ principalId, login?, displayName?, avatarUrl?, role,
    /// addedAt }], guestCount, guestLimit }`, owners first. `guestCount` is
    /// the collaborators plus open invites spent against `guestLimit`
    /// (`sharing.maxGuestsPerWorkspace`). Member-visible; a non-member gets
    /// `NotFound`.
    fn workspace_members_list(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_members_list not implemented".to_string(),
            ))
        })
    }

    /// `workspace.members.add` (direct member add): attach an existing
    /// credentialed guest as a collaborator → `{ added: bool, memberCount }`;
    /// `added: false` when the principal is already a member (idempotent,
    /// nothing published). Owner-only. `InvalidParams` for an unknown
    /// principal, the primary principal, or a principal without an active
    /// credential; `guest-limit` when the workspace's guest cap is spent.
    /// On an add the same `workspace:updated { members: true,
    /// addedPrincipalId, memberCount }` an invite join publishes.
    fn workspace_members_add(
        &self,
        workspace_id: WorkspaceId,
        principal_id: PrincipalId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, principal_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_members_add not implemented".to_string(),
            ))
        })
    }

    /// Owner-only direct guest role change. Owner and inherited host roles
    /// are immutable here. Emits workspace:updated only when changed.
    fn workspace_members_set_role(
        &self,
        workspace_id: WorkspaceId,
        principal_id: PrincipalId,
        role: crate::WorkspaceRole,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, principal_id, role);
        Box::pin(async {
            Err(Error::Internal(
                "workspace_members_set_role not implemented".into(),
            ))
        })
    }

    /// `workspace.members.remove` (multiplayer w3): drop a collaborator from
    /// a workspace → `{ removed: bool }`. Owner-only; the owner membership
    /// itself cannot be removed (`InvalidParams`). The removed member's
    /// queued user messages in the workspace are dropped.
    fn workspace_members_remove(
        &self,
        workspace_id: WorkspaceId,
        principal_id: PrincipalId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, principal_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_members_remove not implemented".to_string(),
            ))
        })
    }

    /// `workspace.members.leave` (multiplayer w4): the bound caller drops its
    /// own collaborator membership → `{ left: bool }`. An owner cannot leave
    /// (`InvalidParams`); a non-member gets `NotFound`. Same teardown as
    /// `workspace.members.remove` (queued messages dropped, `workspace:updated`
    /// with `removedPrincipalId`).
    fn workspace_members_leave(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_members_leave not implemented".to_string(),
            ))
        })
    }

    /// `principal.revokeSelf` (multiplayer w4): a per-principal wire caller
    /// revokes every one of its own credentials and leaves every workspace it
    /// collaborates in → `{ revoked: true, credentials, workspaces }`. Its
    /// live connections are closed (the transport observes
    /// [`Self::subscribe_principal_revocations`]). The daemon administrator
    /// (legacy token) cannot revoke itself (`InvalidParams`).
    fn principal_revoke_self(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::principal_revoke_self not implemented".to_string(),
            ))
        })
    }

    /// `push.createLink`: register this daemon with the push relay if needed
    /// and mint a one-time link token for the caller's phone →
    /// `{ linkToken, expiresAt, daemonId, relayUrl }`.
    fn push_create_link(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::push_create_link not implemented".to_string(),
            ))
        })
    }

    /// `push.revokeLink`: unlink every phone the caller linked → `{ revoked }`.
    fn push_revoke_link(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::push_revoke_link not implemented".to_string(),
            ))
        })
    }

    /// `push.status` → `{ enabled, relayUrl, daemonId, linked }`.
    fn push_status(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::push_status not implemented".to_string(),
            ))
        })
    }

    /// Transport seam (multiplayer w4): a live feed of committed invalidations for principals whose
    /// credentials were just revoked, so a listener can close the connections
    /// still bound to them. `None` when the implementation has no principal
    /// store (test stubs).
    fn subscribe_principal_revocations(
        &self,
    ) -> Option<tokio::sync::broadcast::Receiver<crate::PrincipalRevocation>> {
        None
    }

    // Presence (multiplayer w5). The daemon keeps an ephemeral, in-memory
    // presence table keyed by (principal, connection); `connection_id` is the
    // transport's per-connection token (never a wire parameter). Every call
    // resolves the principal from the bound `Caller::Wire`; agent / daemon
    // callers and unbound requests are refused (`Forbidden`). Nothing here is
    // persisted: the events are transient only.

    /// Record which logical client a hello'd connection belongs to, so the
    /// browser router can map its focus history to a client
    /// (intent-hq/intent#7855). Re-hello rebinds; unknown connections are
    /// ignored. The default does nothing.
    fn presence_bind_client(&self, connection_id: String, client_id: ClientId) {
        let _ = (connection_id, client_id);
    }

    /// A hello'd connection came online for its principal. Publishes
    /// `presence:changed` to every workspace the principal is a member of
    /// when this is its first live connection.
    fn presence_connect(&self, connection_id: String) -> BoxFuture<'_, Result<()>> {
        let _ = connection_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::presence_connect not implemented".to_string(),
            ))
        })
    }

    /// `presence.update({ focus: [{ workspaceId, agentId?, noteId? }],
    /// typing?: { agentId } | null, discussionTyping?: { workspaceId } | null })`:
    /// replace the connection's focus set (sent whole) and typing targets → `{ ok: true, typingSource }`, where
    /// `typingSource` is the connection's own opaque, daemon-minted typing
    /// source handle (the `source` its typing entry carries in
    /// `presence:changed`, so the client can suppress only itself). Every
    /// update naming a typing agent is a keystroke pulse: the entry's
    /// `pulse` counter advances (a receiver restarts its expiry timer on an
    /// unseen `(source, pulse)`, never on wall clocks) while `since` stays
    /// the episode start; other connections' updates re-project the entry
    /// unchanged. Requires
    /// a hello'd connection; every focused workspace and the typing agent's
    /// workspace must be a member workspace (`NotFound` otherwise). Publishes
    /// `presence:changed` to each workspace whose aggregate changed. Discussion
    /// typing requires a human member in its target workspace, shares the
    /// connection source with a separate counter, and clears when omitted or null.
    fn presence_update(
        &self,
        connection_id: String,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (connection_id, params);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::presence_update not implemented".to_string(),
            ))
        })
    }

    /// `presence.snapshot({ workspaceId })`: the current `presence:changed`
    /// roster of a member workspace on demand — `{ workspaceId, members }`
    /// with the same member rows the event carries — for a client that
    /// attached its event subscription after its hello (or a second
    /// connection of an already-online principal, whose hello publishes
    /// nothing). Member+; a non-member sees `NotFound`. Human rows include
    /// `discussionTyping: [{ source, since, pulse }]` (empty when idle);
    /// agent/daemon snapshots omit that field.
    fn presence_snapshot(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::presence_snapshot not implemented".to_string(),
            ))
        })
    }

    /// Caller-authorized current focus for one member of a source workspace.
    /// Used only by the connection-owned presence.focus channel. Returns a full
    /// replacement snapshot; source/person refusal carries no destination data.
    fn presence_focus_snapshot(
        &self,
        workspace_id: WorkspaceId,
        principal_id: crate::PrincipalId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, principal_id);
        Box::pin(async { Err(Error::Internal("presence focus not implemented".into())) })
    }

    /// A connection closed (clean close or heartbeat reap alike): drop its
    /// presence row and every note-presence lease it held, publishing the
    /// resulting `presence:changed` / `note:presence` deltas. Never fails.
    fn presence_disconnect(&self, connection_id: String) -> BoxFuture<'_, ()> {
        let _ = connection_id;
        Box::pin(async {})
    }

    /// `note.presence.subscribe` join half: register lease `lease_id` of the
    /// connection as a viewer of `note_id` → the seq-0 snapshot
    /// `{ viewers: [{ principalId, login?, displayName?, avatarUrl?,
    /// cursor? }] }` (the caller included). Member-only (`NotFound` for a
    /// non-member); publishes `note:presence { kind: "joined" }` when the
    /// principal was not yet viewing the note.
    fn note_presence_join(
        &self,
        connection_id: String,
        lease_id: String,
        workspace_id: WorkspaceId,
        note_id: NoteId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (connection_id, lease_id, workspace_id, note_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::note_presence_join not implemented".to_string(),
            ))
        })
    }

    /// Release one note-presence lease (unsubscribe or connection close);
    /// publishes `note:presence { kind: "left" }` when it was the principal's
    /// last lease on the note. Never fails.
    fn note_presence_leave(&self, connection_id: String, lease_id: String) -> BoxFuture<'_, ()> {
        let _ = (connection_id, lease_id);
        Box::pin(async {})
    }

    /// `note.presence.update({ workspaceId, noteId, rev, anchor, head })`:
    /// the connection's caret on a note it is subscribed to → `{ ok: true }`.
    /// Member+ on every call (`NotFound` for a non-member — a lease outlives
    /// a membership removal, and a caret still deferred when the membership
    /// ended is dropped rather than flushed); `InvalidParams` when the
    /// connection holds no lease on the note. The daemon stamps the
    /// principal and coalesces the resulting `note:presence { kind:
    /// "updated" }` deltas to ≤10/s per (principal, note), last writer wins.
    fn note_presence_update(
        &self,
        connection_id: String,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        cursor: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (connection_id, workspace_id, note_id, cursor);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::note_presence_update not implemented".to_string(),
            ))
        })
    }

    /// `workspace.invite.create` (multiplayer w4), service half: mint an
    /// invite for `workspace_id` → `{ invite, secret }`. Unpinned, the invite
    /// is reusable until it expires or is revoked; pinned, it is single-use
    /// (`invite.reusable` on the wire). The plaintext `secret` is persisted
    /// next to its hash (migration `0128`) so the owner can copy the link
    /// again later, but it never serialises as a field: this result carries
    /// it exactly once, and afterwards it reaches the wire only inside the
    /// rebuilt `url` of `workspace_invite_list`. Workspace-manager-only.
    /// Intent workspace management authority suffices without a forge connection; `pin` names
    /// the login to pin to on `pin.provider` / `pin.host` (both default to
    /// the owner's own identity forge), resolved to its account and stored
    /// as the pin triple (`InviteErrorKind::PinUnknown` when it names no
    /// account). The first invite of a workspace sets its
    /// `legacy_author_principal_id` to the owner when unset.
    /// `expires_in_secs` defaults to 7 days. The transport wraps the result
    /// into the `intent://invite?…` link.
    fn workspace_invite_create(
        &self,
        workspace_id: WorkspaceId,
        pin: Option<InvitePin>,
        expires_in_secs: Option<u64>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, pin, expires_in_secs);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_invite_create not implemented".to_string(),
            ))
        })
    }

    /// `workspace.invite.list` (multiplayer w4): the open invites of a
    /// workspace → `{ invites: [WorkspaceInvite + url?] }` — each row is the
    /// serialised `WorkspaceInvite` (secrets never included as fields) plus
    /// the additive `url`, the invite's `intent://invite?…` link rebuilt from
    /// the stored secret; `url` is omitted when the row predates the stored
    /// secret or no link can be built right now (listener down, tunnel
    /// down — invite links are tunnel-only). Workspace-manager-only.
    fn workspace_invite_list(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_invite_list not implemented".to_string(),
            ))
        })
    }

    /// `workspace.invite.revoke` (multiplayer w4): revoke an open invite of
    /// `workspace_id` → `{ revoked: bool }` (`false` when already closed).
    /// Workspace-manager-only; an invite of another workspace is `NotFound`.
    fn workspace_invite_revoke(
        &self,
        workspace_id: WorkspaceId,
        invite_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, invite_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_invite_revoke not implemented".to_string(),
            ))
        })
    }

    /// Owner-only roster: primary first, then members by addedAt / principalId.
    /// Returns `{ members: HostMember[], revision }`, excluding workspace guests.
    fn host_members_list(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::host_members_list not implemented".into(),
            ))
        })
    }

    /// Owner-only atomic removal and credential/invitation revocation.
    /// The primary cannot be removed; an inactive member is a no-op.
    fn host_members_remove(
        &self,
        principal_id: PrincipalId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = principal_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::host_members_remove not implemented".into(),
            ))
        })
    }

    /// Owner-authorized bounded public account suggestions; create still resolves the pin.
    fn host_invite_search_accounts(
        &self,
        provider: String,
        host: Option<String>,
        query: String,
        limit: Option<u8>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider, host, query, limit);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::host_invite_search_accounts not implemented".into(),
            ))
        })
    }

    /// Owner-only, pinned, single-use host membership invitation, lasting seven days.
    /// Provider and nonblank login are required; the transport resolves the tunnel
    /// envelope before this operation persists anything.
    fn host_invite_create(&self, pin: InvitePin) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = pin;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::host_invite_create not implemented".into(),
            ))
        })
    }

    /// Owner/member allowlisted execution defaults and credential policy.
    fn host_execution_context(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::host_execution_context not implemented".into(),
            ))
        })
    }

    /// Internal discovery input: connected-host paths without exposing settings.*.
    /// Not a wire method. The default supports legacy/test API compositions.
    fn execution_provider_paths(
        &self,
    ) -> BoxFuture<'_, Result<std::collections::HashMap<String, String>>> {
        Box::pin(async move {
            let mut paths = std::collections::HashMap::new();
            if let Ok(value) = self.settings_get("providers.paths".into()).await {
                if let Some(map) = value.get("value").and_then(serde_json::Value::as_object) {
                    for (key, value) in map {
                        if let Some(path) = value.as_str().filter(|s| !s.trim().is_empty()) {
                            paths.insert(key.clone(), path.to_string());
                        }
                    }
                }
            }
            if let Ok(value) = self.settings_get("context.auggiePath".into()).await {
                if let Some(path) = value
                    .get("value")
                    .and_then(serde_json::Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                {
                    paths.insert("auggie".into(), path.into());
                }
            }
            Ok(paths)
        })
    }

    /// Internal owner setup invalidation; never carries setup details on the wire.
    fn notify_execution_setup_changed(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Internal bounded probe observation; no provider metadata is broadcast.
    fn observe_execution_readiness(
        &self,
        _readiness: serde_json::Value,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Owner-only open host invitations, ordered by createdAt / id.
    /// URLs require both a stored secret and an available tunnel envelope.
    fn host_invite_list(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::host_invite_list not implemented".into(),
            ))
        })
    }

    /// Owner-only host invite revocation; closed rows return `{ revoked: false }`.
    /// Unknown or workspace-scoped IDs return `Error::NotFound`.
    fn host_invite_revoke(&self, invite_id: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = invite_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::host_invite_revoke not implemented".into(),
            ))
        })
    }

    /// `executor.mint` (daemon-to-daemon remote agents, owner-only): params
    /// `{ backendId, backendName, backendFingerprint? }` → `{ credentialId,
    /// token, machine }`. The token is returned once and never logged.
    fn executor_mint(&self, params: serde_json::Value) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::executor_mint not implemented".into(),
            ))
        })
    }

    /// `executor.list` (owner-only): `{ backends }`, the unrevoked
    /// credentials with live status, never tokens.
    fn executor_list(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::executor_list not implemented".into(),
            ))
        })
    }

    /// `executor.revoke` (owner-only): `{ ok: true }`; an already revoked id
    /// is a no-op, an unknown id is `Error::NotFound`.
    fn executor_revoke(&self, credential_id: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = credential_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::executor_revoke not implemented".into(),
            ))
        })
    }

    /// `executor.invite.create` (owner-only): params `{ label?,
    /// expiresInSecs?, host? }` → `{ invite, secret, uri, hosts, port,
    /// fingerprint, tcAddress? }`. The secret is returned once and never
    /// logged.
    fn executor_invite_create(
        &self,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::executor_invite_create not implemented".into(),
            ))
        })
    }

    /// `executor.revoke { inviteId }` (owner-only): `{ ok: true }`; a used or
    /// already revoked invite is a no-op, an unknown id `Error::NotFound`.
    fn executor_invite_revoke(
        &self,
        invite_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = invite_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::executor_invite_revoke not implemented".into(),
            ))
        })
    }

    /// Transport seam (`/node/claim`): decide one claim and, when the invite
    /// is open, spend it and mint the executor credential in one
    /// transaction. Default: every invite is unknown.
    fn claim_node_invite(
        &self,
        frame: crate::node_invite::ClaimFrame,
    ) -> BoxFuture<'_, Result<crate::node_invite::ClaimReply>> {
        let _ = frame;
        Box::pin(async {
            Ok(crate::node_invite::ClaimReply::refused(
                crate::node_invite::codes::INVALID,
            ))
        })
    }

    /// `remoteLinkTraffic.*` (owner-only capture of executor-link traffic):
    /// `method` is the part after `remoteLinkTraffic.` (`start`, `stop`,
    /// `snapshot`) and `params` the request's params object. Results and
    /// errors as documented in monorepo `docs/protocol/methods/nodes.md`,
    /// "Link traffic capture".
    fn remote_link_traffic(
        &self,
        method: &'static str,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async move {
            Err(Error::Internal(format!(
                "WorkspaceApi::remote_link_traffic({method}) not implemented"
            )))
        })
    }

    /// `workspace.setHome` (monorepo `docs/protocol/methods/nodes.md`,
    /// "Moving the home"): `params` is the request's params object; the
    /// result is `{ home }`.
    fn set_workspace_home(
        &self,
        workspace_id: WorkspaceId,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, params);
        Box::pin(async move {
            Err(Error::Internal(
                "WorkspaceApi::set_workspace_home not implemented".into(),
            ))
        })
    }

    /// `remoteMachines.*` (daemon-to-daemon remote agents, backend side,
    /// owner-only): `method` is the part after `remoteMachines.`
    /// (`backendInfo`, `add`, `list`, `remove`, `refresh`) and `params` the
    /// request's params object. Results and errors as documented in monorepo
    /// `docs/protocol/methods/nodes.md`; never returns the executor token.
    fn remote_machines(
        &self,
        method: &'static str,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async move {
            Err(Error::Internal(format!(
                "WorkspaceApi::remote_machines({method}) not implemented"
            )))
        })
    }

    /// `cloudMachines.*` (E2B cloud machines, backend side): `method` is the
    /// part after `cloudMachines.` (`configure`, `list`, `remove`) and
    /// `params` the request's params object. Never returns the E2B key.
    fn cloud_machines(
        &self,
        method: &'static str,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async move {
            Err(Error::Internal(format!(
                "WorkspaceApi::cloud_machines({method}) not implemented"
            )))
        })
    }

    /// `savedHosts.*` (machine transfer saved-hosts registry, owner-only):
    /// `method` is `list`, `upsert`, `remove`, or `exportSecrets`.
    fn saved_hosts(
        &self,
        method: &'static str,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async move {
            Err(Error::Internal(format!(
                "WorkspaceApi::saved_hosts({method}) not implemented"
            )))
        })
    }

    /// `invite.inspect` (multiplayer w4, unauthenticated `/invite`
    /// endpoint): validate `(invite_id, secret, scope)` — the
    /// [`crate::InviteErrorKind`] refusals for an unknown / expired /
    /// revoked / (pinned and) redeemed link — and answer
    /// `{ scope, role, pinIdentity }` without contacting a forge or issuing
    /// a nonce. Workspace previews also carry `workspaceId` / `workspaceTitle`;
    /// host previews have role `member` and no workspace. `pinIdentity` is the
    /// `{ provider, host, externalUserId }` triple (including legacy GitHub
    /// pins), or explicit `null` for an unpinned link; older daemons omit it.
    /// Errors disclose no pin. The `/invite` transport
    /// extends the result with the host's `hostname` / `prettyHostname`
    /// (same sources as `system.status`), so a client can show the consent
    /// prompt before it decides between `invite.accept` and
    /// `invite.challenge` / `invite.prove`.
    fn invite_inspect(
        &self,
        invite_id: String,
        secret: String,
        scope: crate::InviteScope,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (invite_id, secret, scope);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::invite_inspect not implemented".to_string(),
            ))
        })
    }

    /// `invite.accept` (multiplayer w4, unauthenticated `/invite` endpoint):
    /// the returning guest's join. `credential` is a per-principal bearer
    /// credential this host minted earlier (another workspace's join);
    /// its hash resolves the principal like the `/ws` bearer gate does —
    /// unknown or revoked is [`crate::InviteErrorKind::CredentialInvalid`]
    /// (`credential-invalid`); one bound to the primary principal (the host
    /// owner's own account) is [`crate::InviteErrorKind::OwnerSelfJoin`]
    /// (`owner-self-join`). The invite is then validated like
    /// [`Self::invite_inspect`], a pin is checked against the
    /// principal's stored full identity (`invite-pin-mismatch`), and the join
    /// commits without a forge call or profile refresh. Returns the same
    /// scoped authorization as [`Self::invite_prove`] with the presented bearer
    /// unchanged. Scope defaults to workspace on the wire.
    fn invite_accept(
        &self,
        invite_id: String,
        secret: String,
        scope: crate::InviteScope,
        credential: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (invite_id, secret, scope, credential);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::invite_accept not implemented".to_string(),
            ))
        })
    }

    /// `invite.challenge` (gist identity-proof join, unauthenticated
    /// `/invite` endpoint): validate `(invite_id, secret, scope)` exactly like
    /// [`Self::invite_inspect`] and issue a single-use nonce bound to the
    /// invite and scope. Returns its scoped preview plus `nonce` / `nonceExpiresAt`.
    /// Captures the authorization generation for the proof commit's revocation guard.
    /// The nonce is 32 random bytes (base64url, unpadded), lives 10 minutes
    /// and is consumed by the first [`Self::invite_prove`] that names it.
    /// No forge is contacted. The `/invite` transport extends the result
    /// with the host's `hostname` / `prettyHostname`.
    fn invite_challenge(
        &self,
        invite_id: String,
        secret: String,
        scope: crate::InviteScope,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (invite_id, secret, scope);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::invite_challenge not implemented".to_string(),
            ))
        })
    }

    /// `invite.prove` (forge identity-proof join, unauthenticated `/invite`
    /// endpoint): the guest published `nonce` in a proof under its own
    /// account — a gist on GitHub, a personal snippet on GitLab — and names
    /// it in `claim` (`proof_id`, `login`, the forge `provider` / `host`;
    /// protocol 10.8). The host reads the proof back through the provider
    /// seam and requires the owner login to equal `login`
    /// (case-insensitively), the proof file to start with the nonce and the
    /// proof to have been created no earlier than the nonce was issued; then
    /// resolves the account and commits the join → `{ status: "authorized",
    /// token, principalId, login, identity, hostRole, scope }`, adding `workspaceId`
    /// only for workspace scope. Identity is the full forge triple, and hostRole
    /// is effective authority. Refusals:
    /// [`crate::InviteErrorKind::ProofInvalid`]
    /// (any mismatch, an unknown proof, or a nonce not issued for this invite
    /// / already consumed), [`crate::InviteErrorKind::ProofExpired`],
    /// [`crate::InviteErrorKind::GithubUnreachable`],
    /// [`Error::IdentityUnverifiable`] (a GitLab instance that will not
    /// serve the proof to this host); [`crate::InviteErrorKind::OwnerSelfJoin`]
    /// (`owner-self-join`) when the proven account is the primary
    /// principal's own — the host owner cannot join its own host as a guest
    /// and no credential is minted; a closed invite, a pin mismatch and a
    /// full workspace answer their existing kinds. The nonce is consumed by
    /// the first attempt that reaches the verification, except when the
    /// forge was unreachable (the guest may retry).
    fn invite_prove(
        &self,
        invite_id: String,
        secret: String,
        scope: crate::InviteScope,
        nonce: String,
        claim: InviteProofClaim,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (invite_id, secret, scope, nonce, claim);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::invite_prove not implemented".to_string(),
            ))
        })
    }

    /// Transport seam: the daemon's primary principal, bound to UDS
    /// connections and to the legacy file bearer token at WSS upgrade.
    /// Errors when the composition root has no principal store (test stubs);
    /// the transport then admits the connection with no caller bound.
    fn primary_principal_id(&self) -> BoxFuture<'_, Result<PrincipalId>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::primary_principal_id not implemented".to_string(),
            ))
        })
    }

    /// Transport seam: resolve a presented bearer credential — already hashed
    /// (hex SHA-256) by the caller, the store never sees plaintext — to its
    /// principal. `None` for an unknown or revoked hash. Default: no
    /// per-principal credentials exist.
    fn resolve_principal_credential(
        &self,
        token_hash: String,
    ) -> BoxFuture<'_, Result<Option<PrincipalId>>> {
        let _ = token_hash;
        Box::pin(async { Ok(None) })
    }

    /// Transport seam (daemon-to-daemon executor link): resolve a presented
    /// `/node/*` bearer token, already hashed (hex SHA-256), to its **active**
    /// executor credential, touching its last use. Only the `/node/*` gate
    /// calls this; executor credentials are never looked up on `/ws`,
    /// `/tunnel` or `/invite`. `None` for an unknown or revoked hash.
    /// Default: no executor credentials exist.
    fn resolve_executor_credential(
        &self,
        token_hash: String,
    ) -> BoxFuture<'_, Result<Option<crate::machines::ExecutorCredential>>> {
        let _ = token_hash;
        Box::pin(async { Ok(None) })
    }

    /// Transport seam (executor link): decide a backend's bind offer on this
    /// machine (`node_id`) for one executor credential and, when accepted,
    /// durably store it as that credential's binding before returning.
    /// `NotFound` when the credential is unknown or revoked. Default: refuse.
    fn bind_executor(
        &self,
        credential_id: crate::ids::ExecutorCredentialId,
        node_id: String,
        offered: crate::node_link::LeaseBinding,
    ) -> BoxFuture<'_, Result<crate::node_link::BindDecision>> {
        let _ = (credential_id, node_id, offered);
        Box::pin(async { Err(Error::NotFound("executor credential".into())) })
    }

    /// Transport seam (executor link): a live feed of executor credentials
    /// just revoked, so the listener closes their `/node/*` connections with
    /// `1008`. A lagged or closed feed must fail closed. `None` when the
    /// implementation has no executor store (test stubs).
    fn subscribe_executor_revocations(
        &self,
    ) -> Option<tokio::sync::broadcast::Receiver<crate::ids::ExecutorCredentialId>> {
        None
    }

    /// Transport seam: resolve a credential-bound principal's current host
    /// authority. Never infer a role from credential storage or client input.
    /// Unknown principals and unavailable authority fail closed.
    fn principal_host_role(
        &self,
        principal_id: PrincipalId,
    ) -> BoxFuture<'_, Result<crate::HostRole>> {
        let _ = principal_id;
        Box::pin(async { Err(Error::Forbidden("host authority unavailable".into())) })
    }

    /// Transport seam: monotonic primary-process authorization epoch bumped
    /// synchronously after every store commit that mutates host role,
    /// principal/credential state, workspace lifecycle/membership, or script
    /// purpose/archive/deletion. Returns `None` on replicas (where mutations
    /// commit on another process) and default test mocks so `MembershipGate`
    /// never caches across an unobserved mutation.
    fn auth_epoch(&self) -> Option<u64> {
        None
    }

    /// Transport seam: narrow delivery-time authorization check for
    /// `MembershipGate::allows`, resolving host role, workspace access, and
    /// optional active-saved script status in one store query without
    /// workspace enrichment, sharing snapshots, or script runtime locks.
    /// The default implementation delegates to `principal_host_role`,
    /// `get_workspace`, and `script_get` so existing test mocks keep working.
    fn event_delivery_access(
        &self,
        principal_id: PrincipalId,
        workspace_id: Option<WorkspaceId>,
        script_id: Option<String>,
    ) -> BoxFuture<'_, Result<crate::EventDeliveryAccess>> {
        Box::pin(async move {
            let host_role = self.principal_host_role(principal_id).await.ok();
            let Some(ws_id) = workspace_id else {
                return Ok(crate::EventDeliveryAccess {
                    host_role,
                    ..crate::EventDeliveryAccess::denied()
                });
            };
            let Ok(ws) = self.get_workspace(ws_id.clone()).await else {
                return Ok(crate::EventDeliveryAccess {
                    host_role,
                    ..crate::EventDeliveryAccess::denied()
                });
            };
            let (can_manage, my_role) = ws
                .membership
                .map_or((false, None), |m| (m.can_manage, m.my_role));
            let script_is_active_saved = match script_id {
                Some(id)
                    if host_role.is_some()
                        && !can_manage
                        && my_role == Some(crate::WorkspaceRole::Manager) =>
                {
                    self.script_get(ws_id, id)
                        .await
                        .is_ok_and(|script| script["purpose"] == "saved")
                }
                _ => false,
            };
            Ok(crate::EventDeliveryAccess {
                host_role,
                workspace_accessible: true,
                can_manage,
                my_role,
                script_is_active_saved,
            })
        })
    }

    /// Transport seam (`guestServicePreview: 1`): admit a workspace guest's
    /// `/tunnel?workspaceId=<id>` upgrade. `Ok` only while `principal_id` is
    /// a current member of `workspace_id`; anything else (and the default)
    /// fails closed.
    fn guest_preview_admit(
        &self,
        principal_id: PrincipalId,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<()>> {
        let _ = (principal_id, workspace_id);
        Box::pin(async { Err(Error::Forbidden("guest service preview unavailable".into())) })
    }

    /// Transport seam (`guestServicePreview: 1`): whether a guest bound to
    /// `workspace_id` may open `port` now. Re-read on every `OPEN`: the
    /// principal is still a member, the workspace is not archived, and a
    /// running service script of the workspace owns the socket that accepts
    /// `127.0.0.1:<port>`. The default serves nothing.
    fn guest_preview_port_allowed(
        &self,
        principal_id: PrincipalId,
        workspace_id: WorkspaceId,
        port: u16,
    ) -> BoxFuture<'_, Result<bool>> {
        let _ = (principal_id, workspace_id, port);
        Box::pin(async { Ok(false) })
    }

    /// `linear.authStatus`: validate the resolved Linear API key via the GraphQL
    /// `viewer` probe and report `{ authenticated, login?, scopes }`. The key is
    /// never returned. A missing/invalid key surfaces as `Internal` (PROTOCOL
    /// §5.28).
    fn linear_auth_status(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::linear_auth_status not implemented".to_string(),
            ))
        })
    }

    /// `linear.listIssues`: the viewer's issues for the typed `filter`
    /// (`assigned`|`created`|`subscribed`|`team`|`all`, default `assigned`),
    /// returned as `{ issues: LinearIssueResult[], nextToken }`. `next_token`
    /// is the opaque base64 token from a previous page (§5.5; malformed →
    /// first page); the result's `nextToken` is an opaque base64 string when
    /// another page exists, else `null` (PROTOCOL §5.28).
    fn linear_list_issues(
        &self,
        filter: Option<String>,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (filter, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::linear_list_issues not implemented".to_string(),
            ))
        })
    }

    /// `linear.searchIssues`: full-text issue search by `query`, returned as
    /// `{ issues: LinearIssueResult[], nextToken }` with the same cursor
    /// semantics as `linear.listIssues` (PROTOCOL §5.28).
    fn linear_search_issues(
        &self,
        query: String,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (query, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::linear_search_issues not implemented".to_string(),
            ))
        })
    }

    /// `linear.getIssue`: a single flattened `LinearIssueResult` looked up by
    /// UUID `id` or `ENG-123` `identifier` (PROTOCOL §5.28).
    fn linear_get_issue(
        &self,
        id_or_identifier: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = id_or_identifier;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::linear_get_issue not implemented".to_string(),
            ))
        })
    }

    /// `linear.viewer`: the authenticated user as a bare `LinearUser`
    /// (PROTOCOL §5.28).
    fn linear_viewer(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::linear_viewer not implemented".to_string(),
            ))
        })
    }

    /// `linear.listTeams`: teams as a bare `LinearTeam[]` (PROTOCOL §5.28).
    fn linear_list_teams(&self, limit: Option<i64>) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = limit;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::linear_list_teams not implemented".to_string(),
            ))
        })
    }

    /// `linear.listWorkflowStates`: workflow states as a bare
    /// `LinearWorkflowState[]` (PROTOCOL §5.28).
    fn linear_list_workflow_states(
        &self,
        limit: Option<i64>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = limit;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::linear_list_workflow_states not implemented".to_string(),
            ))
        })
    }

    /// `linear.listProjects`: projects as a bare `LinearProject[]`
    /// (PROTOCOL §5.28).
    fn linear_list_projects(&self, limit: Option<i64>) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = limit;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::linear_list_projects not implemented".to_string(),
            ))
        })
    }

    /// `linear.listLabels`: issue labels as a bare `LinearLabel[]`
    /// (PROTOCOL §5.28).
    fn linear_list_labels(&self, limit: Option<i64>) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = limit;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::linear_list_labels not implemented".to_string(),
            ))
        })
    }

    /// `linear.createIssue`: create a Linear issue (`issueCreate` mutation).
    /// `request` is the bare `CreateIssueRequest` JSON: `title` and `teamId`
    /// are required; everything else is optional. Returns the flattened
    /// issue (`LinearIssueResult`); the API key never crosses the wire
    /// (PROTOCOL §5.28).
    fn linear_create_issue(
        &self,
        request: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = request;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::linear_create_issue not implemented".to_string(),
            ))
        })
    }

    /// `linear.updateIssue`: update a Linear issue (`issueUpdate` mutation).
    /// `request` is the bare `UpdateIssueRequest` JSON: `issueId` is required;
    /// only the fields present are sent through `IssueUpdateInput`. Returns
    /// the flattened issue (`LinearIssueResult`); the API key never crosses
    /// the wire (PROTOCOL §5.28).
    fn linear_update_issue(
        &self,
        request: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = request;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::linear_update_issue not implemented".to_string(),
            ))
        })
    }

    /// `sentry.authStatus`: probe the resolved Sentry credentials via
    /// `GET /organizations/{org}/` and report `{ authenticated, organization?,
    /// error? }`. The token is never returned. A missing pair surfaces as
    /// `Internal` (PROTOCOL §5.29).
    fn sentry_auth_status(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::sentry_auth_status not implemented".to_string(),
            ))
        })
    }

    /// `sentry.listIssues`: issues matching the typed `status` filter
    /// (`unresolved`|`resolved`|`ignored`|`all`, default `unresolved`),
    /// optional `project` slug, optional free-text `query`, returned as
    /// `{ issues: SentryIssueResult[], nextToken }`. `next_token` is the
    /// opaque base64 token from a previous page (§5.5; malformed → first
    /// page); the result's `nextToken` is an opaque base64 string when
    /// another page exists, else `null` (PROTOCOL §5.29).
    fn sentry_list_issues(
        &self,
        project: Option<String>,
        status: Option<String>,
        query: Option<String>,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (project, status, query, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::sentry_list_issues not implemented".to_string(),
            ))
        })
    }

    /// `sentry.searchIssues`: full-text issue search by `query`, optional
    /// `project` slug, returned as `{ issues: SentryIssueResult[], nextToken }`
    /// with the same cursor semantics as `sentry.listIssues` (PROTOCOL §5.29).
    fn sentry_search_issues(
        &self,
        query: String,
        project: Option<String>,
        limit: Option<i64>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (query, project, limit, next_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::sentry_search_issues not implemented".to_string(),
            ))
        })
    }

    /// `sentry.listProjects`: projects for the configured organization as a
    /// bare `SentryProject[]` (PROTOCOL §5.29).
    fn sentry_list_projects(&self, limit: Option<i64>) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = limit;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::sentry_list_projects not implemented".to_string(),
            ))
        })
    }

    /// `sentry.getIssue`: a single flattened `SentryIssueResult` looked up by
    /// numeric/UUID id or shortId (e.g. `WEB-1`). The router enforces that at
    /// least one of `id`/`shortId` is supplied (PROTOCOL §5.29).
    fn sentry_get_issue(&self, id_or_short_id: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = id_or_short_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::sentry_get_issue not implemented".to_string(),
            ))
        })
    }

    /// `sentry.resolveIssue`: mutate the issue's status to `resolved` and
    /// return the updated flattened issue (PROTOCOL §5.29).
    fn sentry_resolve_issue(&self, id: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::sentry_resolve_issue not implemented".to_string(),
            ))
        })
    }

    /// `sentry.ignoreIssue`: mutate the issue's status to `ignored` and return
    /// the updated flattened issue (PROTOCOL §5.29).
    fn sentry_ignore_issue(&self, id: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::sentry_ignore_issue not implemented".to_string(),
            ))
        })
    }

    /// `sentry.assignIssue`: assign the issue to `assignedTo` (an explicit
    /// `null`/absent unassigns) and return the updated flattened issue
    /// (PROTOCOL §5.29).
    fn sentry_assign_issue(
        &self,
        id: String,
        assigned_to: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (id, assigned_to);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::sentry_assign_issue not implemented".to_string(),
            ))
        })
    }

    /// `input.autocomplete`: a short continuation of the user's composer
    /// draft from the configured `autocomplete.*` service. `params` carries
    /// `text` (the draft, 1..=2000 chars) and `context` (recent conversation,
    /// 0..=4000 chars); returns `{ completion }`. Bad types or lengths →
    /// `InvalidParams` (-32602). Every upstream or configuration failure is
    /// soft: `{ completion: "" }`, never an error.
    fn input_autocomplete(
        &self,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::input_autocomplete not implemented".to_string(),
            ))
        })
    }

    /// `voice.transcribe`: speech-to-text over a pluggable provider
    /// (`ElevenLabs` Scribe | `OpenAI`). `params` carries `audio` (required,
    /// base64), optional `mimeType`, `language`, `provider` override, and
    /// `context { prompt?, keyterms? }`; returns `{ text, provider,
    /// durationMs? }`. Missing/oversized/invalid audio → `InvalidParams`
    /// (-32602); a missing API key or provider failure → `Internal` (-32603).
    /// The provider API keys never cross the wire.
    fn voice_transcribe(
        &self,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::voice_transcribe not implemented".to_string(),
            ))
        })
    }

    /// `voice.getWorkspaceVocabulary`: the auto-derived workspace vocabulary
    /// — derived terms only, the user's `voice.vocabulary` is not merged in —
    /// as `{ terms: string[] }` (PROTOCOL §5.41, v4.6). Served from the same
    /// content-hash cache the `voice.transcribe` injection uses, capped by
    /// `voice.workspaceVocabulary.maxTerms` (`{ terms: [] }` when the setting
    /// is `0` or nothing derives). An unknown `workspaceId` → `NotFound`
    /// (-32602 with `error.data.code: "not-found"` on the wire).
    fn voice_get_workspace_vocabulary(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::voice_get_workspace_vocabulary not implemented".to_string(),
            ))
        })
    }

    /// `voice.whisperModels.list` — the local Whisper catalog with each
    /// model's download state, plus the selected `voice.whisper.model`:
    /// `{ models: [{ id, sizeBytes, englishOnly, state, downloadedBytes,
    /// error }], selected }`. Unsupported builds → `Internal` (-32603).
    fn voice_whisper_models_list(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::voice_whisper_models_list not implemented".to_string(),
            ))
        })
    }

    /// `voice.whisperModels.download { model }` — start a background,
    /// SHA-256-verified download (idempotent) → `{ state }`. An unknown
    /// model → `InvalidParams` (-32602).
    fn voice_whisper_models_download(
        &self,
        model: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = model;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::voice_whisper_models_download not implemented".to_string(),
            ))
        })
    }

    /// `voice.whisperModels.delete { model }` — cancel a running download
    /// and remove the model file → `{ deleted }`. An unknown model →
    /// `InvalidParams` (-32602).
    fn voice_whisper_models_delete(
        &self,
        model: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = model;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::voice_whisper_models_delete not implemented".to_string(),
            ))
        })
    }

    /// `file-tracking.getChanges`: the filtered tracked-change list
    /// (`{ changes, truncated, totalCount }`) (PROTOCOL §5.19).
    fn file_tracking_get_changes(
        &self,
        workspace_id: WorkspaceId,
        filter: Option<serde_json::Value>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, filter);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_tracking_get_changes not implemented".to_string(),
            ))
        })
    }

    /// `file-tracking.getAgentLocks`: the daemon-computed agent-lock snapshot
    /// (`{ autoCommitEnabled, lockedAgentIds, lockedFilePaths }`) (PROTOCOL
    /// §5.19). The hydration read for the `changes:agent-locks` event (§6.5).
    fn file_tracking_get_agent_locks(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_tracking_get_agent_locks not implemented".to_string(),
            ))
        })
    }

    /// `file-tracking.loadCommits`: commit history with attribution
    /// (`{ commits: CommitWithAttribution[], boundarySha, nextToken }`).
    /// Wire shape details pending docs/protocol/ update (see monorepo Task 3).
    fn file_tracking_load_commits(
        &self,
        workspace_id: WorkspaceId,
        limit: Option<i64>,
        page_token: Option<String>,
        include_older: Option<bool>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, limit, page_token, include_older);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_tracking_load_commits not implemented".to_string(),
            ))
        })
    }

    /// `file-tracking.getLineStats`: real-time additions/deletions totals
    /// (`{ additions, deletions }`) (PROTOCOL §5.19).
    fn file_tracking_get_line_stats(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_tracking_get_line_stats not implemented".to_string(),
            ))
        })
    }

    /// `file-tracking.stage`: stage `paths` and move their audit rows to the
    /// `staged` stage (`{ ok: true }`) (PROTOCOL §5.19).
    fn file_tracking_stage(
        &self,
        workspace_id: WorkspaceId,
        paths: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, paths);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_tracking_stage not implemented".to_string(),
            ))
        })
    }

    /// `file-tracking.unstage`: unstage `paths` and move their audit rows back to
    /// the `unstaged` stage (`{ ok: true }`) (PROTOCOL §5.19).
    fn file_tracking_unstage(
        &self,
        workspace_id: WorkspaceId,
        paths: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, paths);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_tracking_unstage not implemented".to_string(),
            ))
        })
    }

    /// `metrics.getWorkspaceStats`: the workspace's line-change `Metrics`
    /// (`{ additions, deletions, filesChanged, byAgent }`) or `null` (PROTOCOL §5.20).
    fn metrics_get_workspace_stats(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::metrics_get_workspace_stats not implemented".to_string(),
            ))
        })
    }

    /// `metrics.getAgentStats`: one agent's `Metrics` summed across workspaces
    /// (`{ additions, deletions, filesChanged }`, `byAgent` omitted) or `null` (§5.20).
    fn metrics_get_agent_stats(
        &self,
        agent_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = agent_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::metrics_get_agent_stats not implemented".to_string(),
            ))
        })
    }

    /// `metrics.getAllWorkspaceStats`: a `{ [workspaceId]: Metrics }` map across
    /// every workspace (PROTOCOL §5.20).
    fn metrics_get_all_workspace_stats(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::metrics_get_all_workspace_stats not implemented".to_string(),
            ))
        })
    }

    /// `metrics.clearAgentStats`: reset one agent's counters across workspaces,
    /// returning `{ success: boolean }` (PROTOCOL §5.20).
    fn metrics_clear_agent_stats(
        &self,
        agent_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = agent_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::metrics_clear_agent_stats not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // settings.* — BE-owned settings namespace (PROTOCOL §5.12, §9.8). Global
    // (no `workspaceId`); sensitive values are redacted in list/get and never
    // cross the wire in plaintext.
    // ------------------------------------------------------------------------

    /// `settings.list`: every setting definition with its (redacted) current
    /// value — `{ settings: SettingDefinitionWithValue[] }` (PROTOCOL §5.12).
    fn settings_list(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::settings_list not implemented".to_string(),
            ))
        })
    }

    /// `settings.get`: one setting as `{ path, value, definition, origin?, revision }`; the value is
    /// redacted when sensitive; unknown path → `-32602` (PROTOCOL §5.12).
    fn settings_get(&self, path: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = path;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::settings_get not implemented".to_string(),
            ))
        })
    }

    /// `settings.update`: atomic batch apply of `changes: [{ path, value }]`
    /// (unknown path / read-only / failed validation → `-32602`, nothing
    /// applied); returns `{ applied: [{ path, value }] }` redacted and emits
    /// `settings:changed` on success (PROTOCOL §5.12).
    fn settings_update(
        &self,
        changes: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = changes;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::settings_update not implemented".to_string(),
            ))
        })
    }

    /// `settings.reset`: restore a setting's default, returning the redacted
    /// `{ path, value }` and emitting `settings:changed`; unknown path → `-32602`
    /// (PROTOCOL §5.12).
    fn settings_reset(&self, path: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = path;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::settings_reset not implemented".to_string(),
            ))
        })
    }

    /// Best-effort bounded host adapter preparation admission; never waits for probes or downloads.
    fn prepare_provider_adapters(&self, provider_ids: Vec<String>) {
        let _ = provider_ids;
    }

    /// Default-provider self-heal (monorepo#3044), invoked by the transport
    /// after a `host.providerDiscovery` pass with the registry-ordered ids of
    /// the providers discovery reported as installed. When no default
    /// provider is derivable from settings and at least one installed
    /// provider exists, the implementation persists the first installed
    /// provider as `model.defaultProvider` (and, when a cached model catalog
    /// exists for it, its default model as a bare `model.default`).
    /// Idempotent, and never overwrites an existing settings value. Returns
    /// `{ healed: boolean, ... }`. Default: no-op (read-only wirings).
    fn settings_heal_default_provider(
        &self,
        installed_provider_ids: Vec<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = installed_provider_ids;
        Box::pin(async { Ok(serde_json::json!({ "healed": false })) })
    }

    /// `system.capabilities`: machine-level capabilities independent of any
    /// workspace — a map of feature flags (PROTOCOL §5.7). Unlike the
    /// `system.status`/`system.shutdown` control fast-path, this is a router
    /// method served by the service layer, not composition-root daemon state.
    fn system_capabilities(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::system_capabilities not implemented".to_string(),
            ))
        })
    }

    /// `debug.sampleStacks`: capture a point-in-time sample of the daemon's
    /// own thread stacks over a short window and return the rendered text
    /// report — `{ report, durationMs, frequencyHz, sampleCount,
    /// distinctStacks }` (PROTOCOL §5.43, monorepo#1755). Both params are
    /// optional and clamped server-side (`durationMs` 100–10000, default
    /// 1000; `frequencyHz` 1–250, default 99). Unix-only; other platforms
    /// return `Error::Unsupported`. Daemon-global — no `workspaceId`.
    fn debug_sample_stacks(
        &self,
        duration_ms: Option<i64>,
        frequency_hz: Option<i64>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (duration_ms, frequency_hz);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::debug_sample_stacks not implemented".to_string(),
            ))
        })
    }

    /// `providers.catalog`: the static provider registry (monorepo#928) —
    /// `{ providers: [...] }`, one row per registered provider in registry
    /// order, so clients no longer need a local copy of the provider config.
    /// Each row is `{ id, displayName, shortName, command, canBeDisabled,
    /// loginCommandHint?, loginDocsUrl?, authErrorPatterns?,
    /// requiresEnvVar?, requiresFeatureCode?, visible }`; `visible` is the
    /// daemon-evaluated gating result (env var present / no feature code
    /// required) while the raw gating fields are passed through when set. No
    /// default designation and no tier metadata — clients derive an
    /// effective default from settings (`model.default` prefix, else
    /// `providers.active`). No params, no workspaceId — static data.
    fn providers_catalog(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::providers_catalog not implemented".to_string(),
            ))
        })
    }

    /// `providers.profiles.list` (PROTOCOL §5.54): `{ profiles, revision }`,
    /// optionally filtered by `baseProviderId`. Env values are masked.
    /// Administrator-only.
    /// `providers.authFlow.start` (PROTOCOL §5.62): start a daemon-owned guided
    /// provider CLI sign-in flow (`authLogin` or `setupToken`) inside a private
    /// PTY; returns the initial `ProviderAuthFlowSnapshot` and emits
    /// `providers:auth-flow-changed`.
    fn provider_auth_flow_start(
        &self,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_auth_flow_start not implemented".to_string(),
            ))
        })
    }

    /// `providers.authFlow.status` (PROTOCOL §5.62): return the current (or
    /// `flowId`-matched) `ProviderAuthFlowSnapshot` without secrets.
    fn provider_auth_flow_status(
        &self,
        flow_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = flow_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_auth_flow_status not implemented".to_string(),
            ))
        })
    }

    /// `providers.authFlow.submitCode` (PROTOCOL §5.62): submit a pasted
    /// verification code or localhost callback URL to the active auth flow.
    fn provider_auth_flow_submit_code(
        &self,
        flow_id: String,
        code: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (flow_id, code);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_auth_flow_submit_code not implemented".to_string(),
            ))
        })
    }

    /// `providers.authFlow.deliverCallback` (PROTOCOL §5.62): forward a
    /// client-captured OAuth callback query string to the active flow's local
    /// loopback listener on the daemon host.
    fn provider_auth_flow_deliver_callback(
        &self,
        flow_id: String,
        query: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (flow_id, query);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_auth_flow_deliver_callback not implemented".to_string(),
            ))
        })
    }

    /// `providers.authFlow.cancel` (PROTOCOL §5.62): cooperatively cancel the
    /// active auth flow (optionally scoped to `flowId`) and reap its PTY.
    fn provider_auth_flow_cancel(
        &self,
        flow_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = flow_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_auth_flow_cancel not implemented".to_string(),
            ))
        })
    }

    fn provider_profiles_list(
        &self,
        base_provider_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = base_provider_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_profiles_list not implemented".to_string(),
            ))
        })
    }

    /// `providers.profiles.create` (PROTOCOL §5.54): `params` carries
    /// `baseProviderId`, `name` and optional `env` / `backup`; returns
    /// `{ profile, revision }` and emits `providers:profiles-changed`.
    fn provider_profiles_create(
        &self,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_profiles_create not implemented".to_string(),
            ))
        })
    }

    /// `providers.profiles.update` (PROTOCOL §5.54): optional `name`,
    /// `backup` and complete `env` list; returns `{ profile, revision, activation }`.
    fn provider_profiles_update(
        &self,
        profile_id: String,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (profile_id, params);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_profiles_update not implemented".to_string(),
            ))
        })
    }

    /// `providers.profiles.delete` (PROTOCOL §5.54): `{ profileId, revision }`;
    /// refused with `provider-profile-in-use` while saved settings select it.
    fn provider_profiles_delete(
        &self,
        profile_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = profile_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_profiles_delete not implemented".to_string(),
            ))
        })
    }

    /// `providers.profiles.reorder` (PROTOCOL §5.54): `params` carries
    /// `baseProviderId` and `profileIds` (every saved profile of that base,
    /// once); returns `{ profiles, revision }` and emits
    /// `providers:profiles-changed` (`change: "reordered"`).
    fn provider_profiles_reorder(
        &self,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_profiles_reorder not implemented".to_string(),
            ))
        })
    }

    /// `providers.profiles.updateDefault` (PROTOCOL §5.54 "Default
    /// configuration overrides"): `baseProviderId`, optional `name` and
    /// `env`; returns `{ defaultConfig, revision, activation }` and emits
    /// `providers:profiles-changed` (`change: "default-updated"`).
    fn provider_profiles_update_default(
        &self,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = params;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_profiles_update_default not implemented".to_string(),
            ))
        })
    }

    /// `host.providerAuthStatus` entries for Default configurations with
    /// saved environment overrides (PROTOCOL §5.54): one
    /// `{ id: baseProviderId, authenticated, identity? }` per such Default,
    /// probed with its saved overlay; they replace the base sweep's rows.
    /// `Some(id)` limits it to one base provider. Returns a JSON array
    /// (empty when no Default has overrides).
    fn provider_default_auth_status(
        &self,
        provider_id: Option<String>,
        force: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider_id, force);
        Box::pin(async { Ok(serde_json::Value::Array(Vec::new())) })
    }

    /// `host.providerAuthStatus` entries for named profiles (PROTOCOL §5.54):
    /// one `{ id: providerRef, authenticated, identity? }` per profile, probed
    /// with that profile's saved environment. `Some(ref)` checks one profile
    /// (a missing one fails with `provider-profile-replacement-required`);
    /// `None` sweeps every saved profile (`includeProfiles: true`). Returns a
    /// JSON array.
    fn provider_profiles_auth_status(
        &self,
        provider_ref: Option<String>,
        force: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider_ref, force);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_profiles_auth_status not implemented".to_string(),
            ))
        })
    }

    /// `host.providerTestPrompt` for a named profile reference (PROTOCOL
    /// §5.54): the live probe runs with that profile's saved environment and
    /// promotes or demotes only its verdict. A missing profile fails with
    /// `provider-profile-replacement-required`.
    fn provider_profiles_test_prompt(
        &self,
        provider_ref: String,
        model: Option<String>,
        node_max_old_space_mb: Option<u32>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (provider_ref, model, node_max_old_space_mb);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::provider_profiles_test_prompt not implemented".to_string(),
            ))
        })
    }

    /// `unsloth.status`: observe the daemon-managed singleton Unsloth server
    /// (monorepo#878) — `{ running: boolean, repoId?, port?, pid?, uptimeSecs?,
    /// phase?, cpuPercent?, memoryBytes?, attachedAgentCount? }`. `running:
    /// false` (with every other field omitted) when no managed server is up;
    /// `attachedAgentCount` counts currently-tracked agents spawned with the
    /// `unsloth` provider, regardless of `running` (a stopped-but-attached
    /// state is possible mid-restart).
    fn unsloth_status(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::unsloth_status not implemented".to_string(),
            ))
        })
    }

    /// `unsloth.stop`: gracefully terminate managed Unsloth servers (and
    /// their process trees) — `{ stopped: boolean }`. With `repo_id`, only
    /// the server for that model stops; without it, every server stops.
    /// `stopped: false` is a no-op result, not an error, when no matching
    /// server was running. Safe to call while agents are attached; the daemon
    /// does not block or warn — callers should check `unsloth.status` first
    /// if a live-agent warning is desired.
    fn unsloth_stop(&self, repo_id: Option<String>) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = repo_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::unsloth_stop not implemented".to_string(),
            ))
        })
    }

    /// `storage.status`: read-only snapshot of volume space, consumption rate,
    /// downsampled disk-space history, cached prioritized reclaimable
    /// inventory, and recent cleanup audit entries (§5.61).
    fn storage_status(
        &self,
        range_hours: Option<u32>,
        category: Option<String>,
        limit: Option<u32>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (range_hours, category, limit);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::storage_status not implemented".to_string(),
            ))
        })
    }

    /// `storage.scan`: trigger a single-flight background scan of Intent-managed
    /// directories using the parallel `gdu`-strategy walker (§5.61).
    fn storage_scan(&self, force: bool) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = force;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::storage_scan not implemented".to_string(),
            ))
        })
    }

    /// `storage.delete`: delete one or more items from the cached prioritized
    /// inventory by opaque id after re-verifying all safety guards (§5.61).
    fn storage_delete(&self, item_ids: Vec<String>) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = item_ids;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::storage_delete not implemented".to_string(),
            ))
        })
    }

    /// `storage.runCleanup`: execute one immediate pass of the proactive
    /// cleanup algorithm (or dry-run preview) (§5.61).
    fn storage_run_cleanup(
        &self,
        dry_run: bool,
        include_archived_workspaces: Option<bool>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (dry_run, include_archived_workspaces);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::storage_run_cleanup not implemented".to_string(),
            ))
        })
    }

    /// `agent.memoryUsage`: daemon-wide per-agent memory attribution from the
    /// descendant-tree sampler (§5.5) — `{ sampledAt, totalBytes, agents:
    /// [{ agentId, agentName, workspaceId, provider, model?, rootPid,
    /// processCount, memoryBytes, processes: [{ pid, parentPid, name,
    /// cmdline, memoryBytes }] }] }`, `agents` sorted by `memoryBytes`
    /// descending; a bucket whose session row is gone is omitted. No
    /// workspace id: the sample spans every live agent.
    /// `{ sampledAt: null, totalBytes: null, agents: [] }` before the first
    /// sample lands or when no tree probe is installed.
    fn agent_memory_usage(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::agent_memory_usage not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // rules.* — user-rule overrides + (internal) prompt-injection (§18.1,
    // PROTOCOL §5.21). `list`/`get` are reads; `update` upserts the user
    // override. Only user-override entries are editable; file-sourced entries
    // are read-only over the wire. The injection pipeline that assembles these
    // into an agent's prompt is internal (§6.8) — not a method here.
    // ------------------------------------------------------------------------

    /// `rules.list`: all rule sources as `{ rules: RuleSet }` — every
    /// user-override type with content plus, when `workspace_id` is given, the
    /// live workspace rule files (read-only) (PROTOCOL §5.21).
    fn rules_list(
        &self,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::rules_list not implemented".to_string(),
            ))
        })
    }

    /// `rules.get`: `{ enabled, content, updatedAt }` for one user-override type
    /// (PROTOCOL §5.21).
    fn rules_get(
        &self,
        workspace_id: WorkspaceId,
        rule_type: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, rule_type);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::rules_get not implemented".to_string(),
            ))
        })
    }

    /// `rules.update`: upsert a user-override body (+ optional `enabled`),
    /// re-read the set, and emit `settings:changed`; returns `{ rules: RuleSet }`
    /// (PROTOCOL §5.21).
    fn rules_update(
        &self,
        workspace_id: WorkspaceId,
        rule_type: String,
        content: String,
        enabled: Option<bool>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, rule_type, content, enabled);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::rules_update not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // specialist.* — file-backed specialist definitions (PROTOCOL §5.11,
    // §18.2). Global (no `workspaceId`); resolved 3-tier project > user >
    // bundled. `list`/`get` read the resolved view; `create`/`edit`/`delete`
    // write user/project markdown-with-frontmatter files (`bundled` is
    // read-only). Nothing is persisted in SQLite.
    // ------------------------------------------------------------------------

    /// `specialist.list` → `{ specialists: SpecialistDef[] }` (user/project
    /// files override bundled). An optional `workspace_path` adds the project
    /// tier (PROTOCOL §5.11). An optional `provider` supplies the resolution
    /// context for the additive `resolvedModel`/`resolvedProvider` preview
    /// fields (defaults to the daemon's default provider; omitted when
    /// resolution yields the provider CLI default).
    fn specialist_list(
        &self,
        workspace_path: Option<String>,
        provider: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_path, provider);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::specialist_list not implemented".to_string(),
            ))
        })
    }

    /// `specialist.list { projectOnly: true }` → `{ specialists, importDiagnostics? }`:
    /// project-tier (`source: "project"`) definitions and project-tier import
    /// diagnostics only, with full 3-tier inheritance, `bundled` baselines, and
    /// `resolvedModel`/`resolvedProvider` previews preserved (PROTOCOL §5.11).
    fn specialist_list_project_only(
        &self,
        workspace_path: Option<String>,
        provider: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_path, provider);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::specialist_list_project_only not implemented".to_string(),
            ))
        })
    }

    /// `agent.listSpecialists` (the `ws.agent.listSpecialists` MCP binding):
    /// the same resolved catalog as [`Self::specialist_list`], but the
    /// `resolvedModel`/`resolvedProvider` preview fields are computed
    /// per-specialist — each row against the provider a no-`model`
    /// `agent.delegate` of that specialist would actually spawn on (its own
    /// frontmatter `codingAgent` pin first, else the
    /// settings-derived default) — instead of one shared caller/settings
    /// provider context. Matches the session-start specialist hints.
    fn specialist_list_dispatch(
        &self,
        workspace_path: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_path;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::specialist_list_dispatch not implemented".to_string(),
            ))
        })
    }

    /// `specialist.get` → `{ specialist: SpecialistDef }`, the resolved view;
    /// unknown id → `-32602` (PROTOCOL §5.11). An optional `provider` supplies
    /// the resolution context for the additive `resolvedModel`/
    /// `resolvedProvider` preview fields (defaults to the daemon's default
    /// provider; omitted when resolution yields the provider CLI default).
    fn specialist_get(
        &self,
        id: String,
        workspace_path: Option<String>,
        provider: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (id, workspace_path, provider);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::specialist_get not implemented".to_string(),
            ))
        })
    }

    /// `specialist.create` → write a new user/project file (default scope
    /// `user`); returns `{ specialist: SpecialistDef }` (PROTOCOL §5.11).
    fn specialist_create(
        &self,
        id: String,
        spec: serde_json::Value,
        scope: Option<String>,
        workspace_path: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (id, spec, scope, workspace_path);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::specialist_create not implemented".to_string(),
            ))
        })
    }

    /// `skill.list` → discovered skills for a workspace as a bare array of
    /// `{ name, description, location, scope, allowedTools?, compatibility? }`
    /// (name-sorted, scope: "project"|"user") (PROTOCOL §5.33).
    /// Unknown `workspace_id` → `-32602` (not found).
    fn skill_list(&self, workspace_id: WorkspaceId) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::skill_list not implemented".to_string(),
            ))
        })
    }

    /// `skill.read` → `{ name, location, scope, content }` for one skill that
    /// [`Self::skill_list`] lists for `workspace_id` (agent-aux.md §5.34).
    /// The name resolves through discovery, never a caller path. Unknown
    /// workspace or skill → `NotFound`; an oversized or non-UTF-8 file →
    /// `InvalidParams`.
    fn skill_read(
        &self,
        workspace_id: WorkspaceId,
        name: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, name);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::skill_read not implemented".to_string(),
            ))
        })
    }

    /// `skill.list` with `agentId` → `{ skills, stale?, unavailable? }`,
    /// name-sorted, before paging: a remote agent's machine skills
    /// (agent-aux.md § Skills of a remote agent), else the workspace's.
    /// `-32602` when the agent is not in `workspace_id`.
    fn skill_list_for_agent(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::skill_list_for_agent not implemented".to_string(),
            ))
        })
    }

    /// `specialist.edit` → overwrite an existing user/project file; returns
    /// `{ specialist: SpecialistDef }`; missing file → `-32602` (PROTOCOL §5.11).
    fn specialist_edit(
        &self,
        id: String,
        spec: serde_json::Value,
        scope: String,
        workspace_path: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (id, spec, scope, workspace_path);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::specialist_edit not implemented".to_string(),
            ))
        })
    }

    /// `specialist.delete` → remove a user/project file; returns
    /// `{ success: true }`; missing/bundled id → `-32602` (PROTOCOL §5.11).
    fn specialist_delete(
        &self,
        id: String,
        scope: String,
        workspace_path: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (id, scope, workspace_path);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::specialist_delete not implemented".to_string(),
            ))
        })
    }

    /// The user specialist tier these services were given
    /// (`Services::with_specialist_dirs`), or `None` for the process default
    /// (`~/.intent/specialists`, or `INTENTD_USER_SPECIALISTS_DIR`). When
    /// [`Self::specialists_user_store`] is `Some`, the store wins over any
    /// directory.
    fn specialists_user_dir(&self) -> Option<PathBuf> {
        None
    }

    /// Row-backed user specialist tier (`Services::with_user_specialists_store`),
    /// used by `intentd-server` tenants so user specialists live in Postgres
    /// instead of ephemeral pod disk. When `Some`, the specialists watcher
    /// follows row changes through this snapshot and watches no local user
    /// directory.
    fn specialists_user_store(&self) -> Option<Arc<dyn UserSpecialistsSnapshot>> {
        None
    }

    // ------------------------------------------------------------------------
    // mcp.servers.* — external MCP-server lifecycle/config (PROTOCOL §5.22,
    // §18.3). Config lives in the **sensitive** `mcp.servers` setting (`env`/
    // `headers` redacted over the wire); runtime status is not persisted and
    // transitions push `mcp.servers:status-changed`. Distinct from the §6.8
    // agent→BE callback.
    // ------------------------------------------------------------------------

    /// `mcp.servers.list` → `{ servers: McpServerConfig[] }` — configured
    /// external servers with sensitive `env`/`headers` redacted (PROTOCOL §5.22).
    fn mcp_servers_list(
        &self,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_servers_list not implemented".to_string(),
            ))
        })
    }

    /// `mcp.servers.create` → add a server definition; returns
    /// `{ server: McpServerConfig }` (redacted) (PROTOCOL §5.22).
    fn mcp_servers_create(
        &self,
        config: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = config;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_servers_create not implemented".to_string(),
            ))
        })
    }

    /// `mcp.servers.update` → edit an existing definition; returns
    /// `{ server: McpServerConfig }` (redacted) (PROTOCOL §5.22).
    fn mcp_servers_update(
        &self,
        server_id: String,
        config: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (server_id, config);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_servers_update not implemented".to_string(),
            ))
        })
    }

    /// `mcp.servers.delete` → remove a definition (stopping it first); returns
    /// `{ success: true }` (PROTOCOL §5.22).
    fn mcp_servers_delete(&self, server_id: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = server_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_servers_delete not implemented".to_string(),
            ))
        })
    }

    /// `mcp.servers.toggle` → enable (start) / disable (stop) a server; returns
    /// `{ status: McpServerStatus }` (PROTOCOL §5.22). With a `workspace_id`
    /// scope the toggle sets/clears the **per-workspace** disabled marker
    /// instead of the global config/lifecycle, returning
    /// `{ status, workspaceDisabled }` — global disable always wins; the
    /// workspace layer only narrows an otherwise-enabled server.
    fn mcp_servers_toggle(
        &self,
        server_id: String,
        enabled: bool,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (server_id, enabled, workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_servers_toggle not implemented".to_string(),
            ))
        })
    }

    /// `plugin.list` → `{ plugins: PluginInfo[] }`: installed user-scope Agent
    /// Plugins, valid or not, sorted by name.
    fn plugin_list(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::plugin_list not implemented".to_string(),
            ))
        })
    }

    /// `plugin.install { source }` → `{ plugin }`: copy a local folder or clone a
    /// git URL into the user plugins folder after validation.
    fn plugin_install(&self, source: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = source;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::plugin_install not implemented".to_string(),
            ))
        })
    }

    /// `plugin.update { name }` → `{ plugin }`: re-fetch from the recorded source.
    fn plugin_update(&self, name: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = name;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::plugin_update not implemented".to_string(),
            ))
        })
    }

    /// `plugin.uninstall { name, keepData? }` → `{ name, removed }`.
    fn plugin_uninstall(
        &self,
        name: String,
        keep_data: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (name, keep_data);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::plugin_uninstall not implemented".to_string(),
            ))
        })
    }

    /// `plugin.toggle { name, enabled }` → `{ plugin }`.
    fn plugin_toggle(
        &self,
        name: String,
        enabled: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (name, enabled);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::plugin_toggle not implemented".to_string(),
            ))
        })
    }

    /// `mcp.servers.restart` → stop-then-start a server; returns
    /// `{ status: McpServerStatus }` (PROTOCOL §5.22).
    fn mcp_servers_restart(&self, server_id: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = server_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_servers_restart not implemented".to_string(),
            ))
        })
    }

    /// `mcp.servers.getStatus` → point read of one server's live status as
    /// `{ status: McpServerStatus }` (PROTOCOL §5.22).
    fn mcp_servers_get_status(
        &self,
        server_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = server_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_servers_get_status not implemented".to_string(),
            ))
        })
    }

    /// `mcp.oauth.list` → `{ tokens: [{ serverId, value }] }` — one entry per
    /// stored OAuth bag, `value` always the redaction placeholder. The bag
    /// itself never crosses the wire (PROTOCOL §5.22 companion).
    fn mcp_oauth_list(&self) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_oauth_list not implemented".to_string(),
            ))
        })
    }

    /// `mcp.oauth.get` → `{ serverId, value }`; `value` is the redaction
    /// placeholder when a bag exists and `null` when it does not (PROTOCOL
    /// §5.22 companion).
    fn mcp_oauth_get(&self, server_id: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = server_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_oauth_get not implemented".to_string(),
            ))
        })
    }

    /// `mcp.oauth.set` → persist `tokenBag` for `serverId` and return
    /// `{ serverId, value }` with the redaction placeholder as `value` (the
    /// bag itself is never echoed). PROTOCOL §5.22 companion.
    fn mcp_oauth_set(
        &self,
        server_id: String,
        token_bag: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (server_id, token_bag);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_oauth_set not implemented".to_string(),
            ))
        })
    }

    /// `mcp.oauth.delete` → drop the persisted bag for `serverId`; idempotent
    /// `{ success: true }` (PROTOCOL §5.22 companion).
    fn mcp_oauth_delete(&self, server_id: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = server_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_oauth_delete not implemented".to_string(),
            ))
        })
    }

    /// `mcp.testConnection` → `{ status, statusCode?, errorMessage? }` — probe
    /// an HTTP/SSE MCP endpoint from the daemon host to detect whether it is
    /// reachable and whether it requires authentication, reusing the stored
    /// OAuth bag for `serverName` when no explicit `Authorization` header is
    /// supplied (PROTOCOL §5.22.2).
    fn mcp_test_connection(
        &self,
        url: String,
        headers: Option<serde_json::Value>,
        server_name: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (url, headers, server_name);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_test_connection not implemented".to_string(),
            ))
        })
    }

    /// `ws.mcp.listServers` (agent bridge/hook surface only — no wire
    /// method): the configured external MCP servers projected to a
    /// non-sensitive allowlist — `{ servers: [{ id, name, transport,
    /// enabled, state, toolCount?, workspaceDisabled? }] }`. `env`/`headers`
    /// never appear. Gated server-side on `agentFeatures.mcpTools` and
    /// `mcp.enableUserServers`. `workspace_id` scopes the per-workspace
    /// disabled layer (`workspaceDisabled: true` on servers disabled in that
    /// workspace).
    fn mcp_list_servers(
        &self,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_list_servers not implemented".to_string(),
            ))
        })
    }

    /// `ws.mcp.listTools` (agent bridge/hook surface only — no wire method):
    /// forward `tools/list` to one running external MCP server, returning
    /// the raw MCP result (`{ tools: [...] }`). Same settings gates as
    /// [`Self::mcp_list_servers`], plus the per-server disabled list and the
    /// per-workspace disabled layer for `workspace_id`.
    fn mcp_list_tools(
        &self,
        server_id: String,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (server_id, workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_list_tools not implemented".to_string(),
            ))
        })
    }

    /// `ws.mcp.callTool` (agent bridge/hook surface only — no wire method):
    /// forward `tools/call` to one running external MCP server, returning
    /// the raw MCP result. `timeout_ms` is a caller override the hub caps at
    /// its own bound. Same settings gates as [`Self::mcp_list_tools`],
    /// including the per-workspace disabled layer for `workspace_id`.
    /// When `interactive_agent_id` is `Some` (an interactive agent turn, never
    /// a background hook), MCP 2026-07-28 MRTR `input_required` elicitation is
    /// enabled for that call.
    fn mcp_call_tool(
        &self,
        server_id: String,
        tool_name: String,
        args: serde_json::Value,
        timeout_ms: Option<u64>,
        workspace_id: Option<WorkspaceId>,
        interactive_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            server_id,
            tool_name,
            args,
            timeout_ms,
            workspace_id,
            interactive_agent_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_call_tool not implemented".to_string(),
            ))
        })
    }

    /// `mcp.elicitation.list`: list pending interactive MRTR elicitations
    /// (owner-only, PROTOCOL §5.22.4).
    fn mcp_elicitation_list(
        &self,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_elicitation_list not implemented".to_string(),
            ))
        })
    }

    /// `mcp.elicitation.respond`: answer a pending interactive MRTR elicitation
    /// (owner-only, PROTOCOL §5.22.4).
    fn mcp_elicitation_respond(
        &self,
        workspace_id: WorkspaceId,
        request_id: String,
        action: String,
        content: Option<serde_json::Value>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, request_id, action, content);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_elicitation_respond not implemented".to_string(),
            ))
        })
    }

    /// `mcp.events.list`: list external MCP event subscriptions (owner-only, PROTOCOL §5.22.3).
    fn mcp_events_list(
        &self,
        workspace_id: Option<WorkspaceId>,
        agent_id: Option<String>,
        include_inactive: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, include_inactive);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_events_list not implemented".to_string(),
            ))
        })
    }

    /// `mcp.events.cancel`: cancel an active external MCP event subscription (owner-only, PROTOCOL §5.22.3).
    fn mcp_events_cancel(
        &self,
        subscription_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = subscription_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_events_cancel not implemented".to_string(),
            ))
        })
    }

    /// `ws.mcp.listEvents`: list event types advertised by an external MCP server
    /// that supports `io.modelcontextprotocol/events`.
    fn mcp_list_events(
        &self,
        server_id: String,
        workspace_id: Option<WorkspaceId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (server_id, workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_list_events not implemented".to_string(),
            ))
        })
    }

    /// `ws.mcp.subscribeEvent`: subscribe the calling agent to an external MCP event.
    fn mcp_subscribe_event(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, params);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_subscribe_event not implemented".to_string(),
            ))
        })
    }

    /// `ws.mcp.listEventSubscriptions`: list MCP event subscriptions owned by the calling agent.
    fn mcp_list_event_subscriptions(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        include_inactive: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, include_inactive);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_list_event_subscriptions not implemented".to_string(),
            ))
        })
    }

    /// `ws.mcp.unsubscribeEvent`: cancel one MCP event subscription owned by the calling agent.
    fn mcp_unsubscribe_event(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        subscription_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, subscription_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::mcp_unsubscribe_event not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // accept-changes.* — commit→push→PR→merge orchestration (PROTOCOL §5.18).
    // ------------------------------------------------------------------------

    /// `accept-changes.getStatus`: the `WorkspaceGitStatus` for the accept-changes
    /// panel (branch, ahead/behind trunk, remote/push state, local commits with
    /// attribution, linked PR) (PROTOCOL §5.18).
    fn accept_changes_get_status(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::accept_changes_get_status not implemented".to_string(),
            ))
        })
    }

    /// `accept-changes.prepare`: validate an action and return a `PrepareResult`
    /// (warnings/errors, suggested commit message/PR fields, per-file stats)
    /// (PROTOCOL §5.18).
    fn accept_changes_prepare(
        &self,
        workspace_id: WorkspaceId,
        action: String,
        files: Option<Vec<String>>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, action, files);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::accept_changes_prepare not implemented".to_string(),
            ))
        })
    }

    /// `accept-changes.execute`: run the requested action (commit, optionally
    /// chaining push + create-PR via `options`) and return an `AcceptChangesResult`
    /// with per-step status (PROTOCOL §5.18). `params` is the full request object.
    fn accept_changes_execute(
        &self,
        workspace_id: WorkspaceId,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, params);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::accept_changes_execute not implemented".to_string(),
            ))
        })
    }

    /// `accept-changes.mergePR`: merge the linked PR via the forge and return an
    /// `AcceptChangesResult` (PROTOCOL §5.18).
    fn accept_changes_merge_pr(
        &self,
        workspace_id: WorkspaceId,
        pr_number: u64,
        merge_method: Option<String>,
        commit_title: Option<String>,
        commit_message: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            pr_number,
            merge_method,
            commit_title,
            commit_message,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::accept_changes_merge_pr not implemented".to_string(),
            ))
        })
    }

    /// `accept-changes.addRemote`: add (and, if needed, initialize) the `origin`
    /// remote, returning the refreshed `WorkspaceGitStatus` (PROTOCOL §5.18).
    fn accept_changes_add_remote(
        &self,
        workspace_id: WorkspaceId,
        remote_url: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, remote_url);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::accept_changes_add_remote not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // search.* — BE-owned file/path search (PROTOCOL §5.15).
    // ------------------------------------------------------------------------

    /// `search.inFiles`: gitignore-aware ripgrep content search over the
    /// workspace worktree. `opts` is the raw `{ caseSensitive?, regex?, globs?,
    /// maxResults? }` object; a malformed `opts.regex` surfaces as
    /// `InvalidParams` ("Invalid regex"). Returns `{ requestId, matches,
    /// truncated }`, minting `request_id` when absent (PROTOCOL §5.15).
    fn search_in_files(
        &self,
        workspace_id: WorkspaceId,
        query: String,
        opts: Option<serde_json::Value>,
        request_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, query, opts, request_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::search_in_files not implemented".to_string(),
            ))
        })
    }

    /// `search.fileNames`: gitignore-aware path/glob filename search over the
    /// worktree. Returns `{ requestId, files, truncated }`, minting `request_id`
    /// when absent (PROTOCOL §5.15).
    fn search_file_names(
        &self,
        workspace_id: WorkspaceId,
        pattern: String,
        limit: Option<i64>,
        request_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, pattern, limit, request_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::search_file_names not implemented".to_string(),
            ))
        })
    }

    /// `search.cancel`: abort an in-flight search by its `requestId`. A no-op
    /// success for an unknown/already-finished id (`{ ok: true }`) (PROTOCOL §5.15).
    fn search_cancel(&self, request_id: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = request_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::search_cancel not implemented".to_string(),
            ))
        })
    }

    /// `search.messages`: full-text (FTS5, bm25-ranked) search over persisted
    /// user/assistant agent messages. `workspace_id` `None` → global across
    /// all workspaces; `Some` → hard scope filter. `prefer_workspace_id` is a
    /// soft ranking boost: results stay global but matches from that workspace
    /// outrank equally-relevant matches elsewhere. Archived-workspace matches
    /// carry a soft ranking penalty, so equally-relevant matches tier
    /// preferred → other active → archived. Returns
    /// `{ requestId, matches: MessageMatch[] }` inline, or
    /// `{ requestId, matches: [] }` (a prompt ack) when the result set is
    /// streamed via `search:result`/`search:done` (PROTOCOL §5.15 / §6.5).
    #[expect(clippy::too_many_arguments)]
    fn search_messages(
        &self,
        workspace_id: Option<WorkspaceId>,
        query: String,
        agent_id: Option<String>,
        role: Option<String>,
        limit: Option<i64>,
        prefer_workspace_id: Option<WorkspaceId>,
        request_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            query,
            agent_id,
            role,
            limit,
            prefer_workspace_id,
            request_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::search_messages not implemented".to_string(),
            ))
        })
    }

    /// `search.events`: substring search over the BE event log. `workspaceId` is
    /// optional (absent → all workspaces). Returns `{ requestId, matches:
    /// EventMatch[] }` inline or a streamed prompt ack (PROTOCOL §5.15 / §6.5).
    fn search_events(
        &self,
        query: String,
        workspace_id: Option<WorkspaceId>,
        limit: Option<i64>,
        request_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (query, workspace_id, limit, request_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::search_events not implemented".to_string(),
            ))
        })
    }

    /// `search.notes`: ranked full-text search across visible workspaces, with
    /// optional hard scope and soft preference. Always returns inline
    /// `{ requestId, matches: NoteMatch[], indexed: true, nextToken }`, one
    /// page of at most `limit` hits (default 50, max 200) within 480,000
    /// bytes; `nextToken` continues the ranked list (PROTOCOL §5.15).
    #[expect(clippy::too_many_arguments)]
    fn search_notes(
        &self,
        query: String,
        workspace_id: Option<WorkspaceId>,
        prefer_workspace_id: Option<WorkspaceId>,
        limit: Option<i64>,
        include_archived: bool,
        request_id: Option<String>,
        next_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            query,
            workspace_id,
            prefer_workspace_id,
            limit,
            include_archived,
            request_id,
            next_token,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::search_notes not implemented".to_string(),
            ))
        })
    }

    /// `search.codebase`: v1 ripgrep/symbol-backed content search over a
    /// workspace worktree (context-engine wiring deferred, §8). Returns
    /// `{ requestId, matches: CodebaseMatch[] }` inline or a streamed prompt ack
    /// (PROTOCOL §5.15 / §6.5).
    fn search_codebase(
        &self,
        workspace_id: WorkspaceId,
        query: String,
        request_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, query, request_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::search_codebase not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // terminal.* — interactive PTYs on the unified host (PROTOCOL §5.13, §12).
    // ------------------------------------------------------------------------

    /// `terminal.create`: spawn a PTY (default shell when `command` is absent)
    /// scoped to the workspace and start fanning its output to subscribers as
    /// `terminal:data` events. `env` is an optional overlay layered over the
    /// daemon's inherited environment so callers can pass through per-terminal
    /// variables (e.g. `FORCE_COLOR`, `PATH` additions). Returns
    /// `{ terminalId }` (PROTOCOL §5.13).
    fn terminal_create(
        &self,
        workspace_id: WorkspaceId,
        cols: u16,
        rows: u16,
        cwd: Option<String>,
        command: Option<String>,
        env: Option<std::collections::BTreeMap<String, String>>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, cols, rows, cwd, command, env);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::terminal_create not implemented".to_string(),
            ))
        })
    }

    /// `terminal.create` with a `target` (nodes.md "Terminal targets"): on
    /// an orchestrator, open the terminal on the home, a remote agent's
    /// checkout or a machine's home directory. Returns `{ terminalId }`.
    #[expect(clippy::too_many_arguments, reason = "the terminal.create RPC shape")]
    fn terminal_create_at(
        &self,
        workspace_id: WorkspaceId,
        cols: u16,
        rows: u16,
        cwd: Option<String>,
        command: Option<String>,
        env: Option<std::collections::BTreeMap<String, String>>,
        target: crate::terminal_targets::TerminalTargetRequest,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, cols, rows, cwd, command, env, target);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::terminal_create_at not implemented".to_string(),
            ))
        })
    }

    /// `terminal.targets`: the rows of the terminal target picker
    /// (nodes.md "Terminal targets"). Returns `{ targets }`.
    fn terminal_targets(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::terminal_targets not implemented".to_string(),
            ))
        })
    }

    /// `terminal.write`: write base64-encoded input bytes to a PTY's stdin
    /// (writes are serialized into the single master). Returns `{ ok: true }`
    /// (PROTOCOL §5.13).
    fn terminal_write(
        &self,
        terminal_id: String,
        data: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (terminal_id, data);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::terminal_write not implemented".to_string(),
            ))
        })
    }

    /// `terminal.resize`: resize a PTY's visible area. Returns `{ ok: true }`
    /// (PROTOCOL §5.13).
    fn terminal_resize(
        &self,
        terminal_id: String,
        cols: u16,
        rows: u16,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (terminal_id, cols, rows);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::terminal_resize not implemented".to_string(),
            ))
        })
    }

    /// `terminal.kill`: signal/terminate a PTY's process group; the streamer
    /// emits `terminal:exit` when the process ends. Returns `{ ok: true }`
    /// (PROTOCOL §5.13).
    fn terminal_kill(&self, terminal_id: String) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = terminal_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::terminal_kill not implemented".to_string(),
            ))
        })
    }

    /// `terminal.getBuffer`: snapshot a PTY's server-side scrollback for replay,
    /// base64-encoded (optionally trailing `maxBytes`). Returns
    /// `{ terminalId, data }` (PROTOCOL §5.13).
    fn terminal_get_buffer(
        &self,
        terminal_id: String,
        max_bytes: Option<i64>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (terminal_id, max_bytes);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::terminal_get_buffer not implemented".to_string(),
            ))
        })
    }

    /// `terminal.list`: the workspace's live terminals wrapped in the per-boot
    /// envelope `{ terminals: [{ id, name, cwd, isExecutingCommand }],
    /// daemonBootId }` (PROTOCOL §5.13; monorepo#1334). `daemonBootId` is the
    /// daemon's per-process boot id, stable within one daemon lifetime and
    /// fresh after a restart.
    fn terminal_list(&self, workspace_id: WorkspaceId) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::terminal_list not implemented".to_string(),
            ))
        })
    }

    /// `terminal.readOutput`: a formatted, ANSI-stripped string view of a
    /// terminal's scrollback, keeping the trailing `max_lines` (default 200)
    /// (PROTOCOL §5.13).
    fn terminal_read_output(
        &self,
        workspace_id: WorkspaceId,
        terminal_id: String,
        max_lines: Option<i64>,
        paginate: Option<bool>,
        page_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, terminal_id, max_lines, paginate, page_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::terminal_read_output not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // script.* — named processes on the unified PTY host (PROTOCOL §5.8, §12.2).
    // ------------------------------------------------------------------------

    /// `script.list`: the workspace's scripts with runtime state as
    /// `{ scripts: [...] }` (PROTOCOL §5.8).
    fn script_list(&self, workspace_id: WorkspaceId) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::script_list not implemented".to_string(),
            ))
        })
    }

    /// Select only active definitions, preserving the legacy list envelope.
    fn script_list_filtered(
        &self,
        workspace_id: WorkspaceId,
        archive: crate::ScriptArchiveFilter,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async move {
            if archive != crate::ScriptArchiveFilter::Active {
                return Err(Error::InvalidParams(
                    "only active script lists are supported".into(),
                ));
            }
            let mut result = self.script_list(workspace_id).await?;
            let rows = if result.is_array() {
                result.as_array_mut()
            } else {
                result
                    .get_mut("scripts")
                    .and_then(serde_json::Value::as_array_mut)
            };
            if let Some(rows) = rows {
                rows.retain(|row| row.get("archivedAt").is_none_or(serde_json::Value::is_null));
            }
            Ok(result)
        })
    }

    /// Strict active-only list views.
    fn script_list_view(
        &self,
        workspace_id: WorkspaceId,
        options: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async move {
            let parsed = crate::script_lists::ScriptListOptions::parse(&options, false)?;
            if parsed.summary {
                return Err(Error::InvalidParams("summary lists unsupported".into()));
            }
            self.script_list_filtered(workspace_id, crate::ScriptArchiveFilter::Active)
                .await
        })
    }
    /// Selected unarchived definition; never archive history.
    fn script_get(
        &self,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, script_id);
        Box::pin(async { Err(Error::InvalidParams("script.get unsupported".into())) })
    }
    /// Strict active-only monitor list views.
    fn script_monitor_list_view(
        &self,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
        options: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async move {
            let parsed = crate::script_lists::ScriptListOptions::parse(&options, true)?;
            if parsed.summary {
                return Err(Error::InvalidParams("summary lists unsupported".into()));
            }
            self.script_monitor_list(workspace_id, agent_id).await
        })
    }
    /// Selected active monitor with optional authenticated owner restriction.
    fn script_monitor_get(
        &self,
        workspace_id: WorkspaceId,
        monitor_id: String,
        owner: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, monitor_id, owner);
        Box::pin(async { Err(Error::InvalidParams("scriptMonitor.get unsupported".into())) })
    }

    /// Archive an explicit workspace-scoped selection without stopping processes.
    fn script_archive(
        &self,
        workspace_id: WorkspaceId,
        script_ids: Vec<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, script_ids);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::script_archive not implemented".into(),
            ))
        })
    }

    /// Restore retained definitions without starting processes.
    fn script_restore(
        &self,
        workspace_id: WorkspaceId,
        script_ids: Vec<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, script_ids);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::script_restore not implemented".into(),
            ))
        })
    }

    /// `script.create`: register a script definition; returns the created
    /// [`Script`](crate::model::Script) (PROTOCOL §5.8).
    fn script_create(
        &self,
        workspace_id: WorkspaceId,
        params: ScriptCreateParams,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, params);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::script_create not implemented".to_string(),
            ))
        })
    }

    /// `script.remove`: stop (if running) and forget a script; returns
    /// `{ ok, scriptId }` (PROTOCOL §5.8). Workspace-scoped: the callee
    /// looks up the script under `(workspace_id, script_id)` so a script id
    /// owned by another workspace surfaces as `NotFound`.
    fn script_remove(
        &self,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, script_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::script_remove not implemented".to_string(),
            ))
        })
    }

    /// Register a script monitor using authenticated MCP owner context.
    fn script_monitor(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        script_id: String,
        options: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, script_id, options);
        Box::pin(async { Err(Error::Internal("script monitoring unavailable".into())) })
    }
    /// List retained script monitors in an authorized workspace.
    fn script_monitor_list(
        &self,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async { Err(Error::Internal("script monitoring unavailable".into())) })
    }
    /// Stop observation or atomically stop the bound run; owner is set by MCP only.
    fn script_monitor_cancel(
        &self,
        workspace_id: WorkspaceId,
        monitor_id: String,
        owner: Option<AgentId>,
        stop_run: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, monitor_id, owner, stop_run);
        Box::pin(async { Err(Error::Internal("script monitoring unavailable".into())) })
    }

    /// `script.start`: spawn the script on the PTY host (service mode auto-
    /// restarts per policy); returns `{ ok, scriptId }` (PROTOCOL §5.8).
    /// Workspace-scoped.
    /// `script.<method>` with `remoteAgentId` (`remoteScripts: 1`): that
    /// remote agent's machine run of the script (`params` are the request's).
    fn script_machine_run(
        &self,
        workspace_id: WorkspaceId,
        method: String,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, params);
        Box::pin(async move {
            Err(Error::InvalidParams(format!(
                "script.{method}: remoteAgentId is not supported"
            )))
        })
    }

    fn script_start(
        &self,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, script_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::script_start not implemented".to_string(),
            ))
        })
    }

    /// Default-on completion wake for an agent-started run: after
    /// `ws.script.start` / `ws.script.restart` by `agent_id` accepts run
    /// `run_id`, register the same monitor `ws.script.monitor` would (owned by
    /// the agent) so the agent is woken when a command-mode run finishes even
    /// if it ends its turn without arming anything. Returns the
    /// `script.monitor` reply (`{ ok, monitor }` or a refusal), or `null` when
    /// the script is not command-mode (services keep running by design). The
    /// default implementation arms nothing.
    fn script_start_monitor(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        script_id: String,
        run_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, script_id, run_id);
        Box::pin(async { Ok(serde_json::Value::Null) })
    }

    /// `script.stop`: stop a running script (cancels pending auto-restart);
    /// returns `{ ok, scriptId }` (PROTOCOL §5.8). Workspace-scoped.
    fn script_stop(
        &self,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, script_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::script_stop not implemented".to_string(),
            ))
        })
    }

    /// `script.restart`: stop then start, resetting the restart counter; returns
    /// `{ ok, scriptId }` (PROTOCOL §5.8). Workspace-scoped.
    fn script_restart(
        &self,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, script_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::script_restart not implemented".to_string(),
            ))
        })
    }

    /// `script.output`: the script's current PTY scrollback as plaintext
    /// output-buffer text (optionally trailing `maxLines`, default 100); returns
    /// a bare string (`"No output yet."` when empty), not an object (§5.8).
    /// Workspace-scoped.
    fn script_output(
        &self,
        workspace_id: WorkspaceId,
        script_id: String,
        max_lines: Option<i64>,
        paginate: Option<bool>,
        page_token: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, script_id, max_lines, paginate, page_token);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::script_output not implemented".to_string(),
            ))
        })
    }

    /// `script.output` with `cursor: true`: the latest run's newest log bytes
    /// (base64) with their stream positions (PROTOCOL §5.8 output cursors).
    /// Workspace-scoped.
    fn script_output_cursor(
        &self,
        workspace_id: WorkspaceId,
        script_id: String,
        max_lines: Option<i64>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, script_id, max_lines);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::script_output_cursor not implemented".to_string(),
            ))
        })
    }

    /// `script.status`: the script's [`ScriptRuntimeState`](crate::model::ScriptRuntimeState)
    /// (PROTOCOL §5.8). Workspace-scoped.
    fn script_status(
        &self,
        workspace_id: WorkspaceId,
        script_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, script_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::script_status not implemented".to_string(),
            ))
        })
    }

    /// `script.run`: run a command-mode script to completion (optional
    /// `timeoutSeconds`), returning `{ exitCode?, output, timedOut?, warning? }`;
    /// service-mode scripts return a `warning` (PROTOCOL §5.8). Workspace-scoped.
    fn script_run(
        &self,
        workspace_id: WorkspaceId,
        script_id: String,
        max_lines: Option<i64>,
        timeout_seconds: Option<i64>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, script_id, max_lines, timeout_seconds);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::script_run not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // client.hello + drafts.* — stable client identity & per-client drafts
    // (PROTOCOL §5.16/§5.17). These back the transport-level interceptors;
    // they are not routed through the JSON-RPC dispatcher, but live on
    // `WorkspaceApi` so the transport reaches persistence through services
    // without depending on `intent-store` (per the dependency-direction rules).
    // ------------------------------------------------------------------------

    /// `client.hello` persistence: upsert the logical `client` row, setting
    /// `first_seen` once and touching `last_seen`, and persisting `name` /
    /// `capabilities` (a JSON bag) / the client's [`ClientHostInfo`]. The
    /// connection→client binding and the `server` capability block are
    /// transport concerns (§16) (PROTOCOL §5.17).
    fn upsert_client(
        &self,
        client_id: ClientId,
        name: Option<String>,
        capabilities: Option<serde_json::Value>,
        host: ClientHostInfo,
    ) -> BoxFuture<'_, Result<()>> {
        let _ = (client_id, name, capabilities, host);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::upsert_client not implemented".to_string(),
            ))
        })
    }

    /// `client.hello` follow-up (intent-hq/intent#8045): move the open
    /// browser tabs still hosted by `superseded` — earlier ids of the same
    /// device that a backend later prefixed into `client_id`, already limited
    /// by the transport to ids the caller may act as — onto `client_id`,
    /// skipping any superseded id with a live connection, and publish
    /// `browser:tab-updated` per moved tab. Returns how many tabs moved. The
    /// default moves nothing.
    fn rehome_superseded_browser_tabs(
        &self,
        client_id: ClientId,
        superseded: Vec<ClientId>,
    ) -> BoxFuture<'_, Result<usize>> {
        let _ = (client_id, superseded);
        Box::pin(async { Ok(0) })
    }

    /// Anonymous-connection draft placeholder: ensure a `client` row exists for
    /// a connection-scoped `client_id` minted on its first draft write, so the
    /// draft FK is satisfied. Unlike [`Self::upsert_client`] this records no
    /// hello — the row is never eligible as a `workspace.setBrowserClient` pin
    /// — and is a no-op on an existing row (PROTOCOL §5.16).
    fn ensure_client(&self, client_id: ClientId) -> BoxFuture<'_, Result<()>> {
        let _ = client_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::ensure_client not implemented".to_string(),
            ))
        })
    }

    /// `drafts.get`: the draft for the calling client (`client_id` resolved from
    /// the connection, never a param), or `None` when absent (PROTOCOL §5.16).
    fn draft_get(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        client_id: ClientId,
    ) -> BoxFuture<'_, Result<Option<Draft>>> {
        let _ = (workspace_id, agent_id, client_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::draft_get not implemented".to_string(),
            ))
        })
    }

    /// `drafts.set`: upsert the calling client's draft. An empty `text` with no
    /// `attachments` is a clear (the row is deleted); empty text WITH
    /// attachments persists the row. `attachments` is an opaque JSON array
    /// stored verbatim (`None` ⇒ none stored). Returns `Some(updatedAt)` when a
    /// draft was stored or `None` when it was cleared, and emits
    /// `draft:changed` (carrying `hasDraft`, never the content) (PROTOCOL
    /// §5.16/§6.5).
    fn draft_set(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        client_id: ClientId,
        text: String,
        attachments: Option<serde_json::Value>,
    ) -> BoxFuture<'_, Result<Option<String>>> {
        let _ = (workspace_id, agent_id, client_id, text, attachments);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::draft_set not implemented".to_string(),
            ))
        })
    }

    /// `drafts.clear`: delete the calling client's draft (idempotent if none),
    /// emitting `draft:changed` with `hasDraft: false` (PROTOCOL §5.16/§6.5).
    fn draft_clear(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        client_id: ClientId,
    ) -> BoxFuture<'_, Result<()>> {
        let _ = (workspace_id, agent_id, client_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::draft_clear not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // browser.listTabs / upsertTab / removeTab / syncTabs — the daemon-owned
    // browser tab registry (REV-2 Model 2 & 6). Like `drafts.*`, the write
    // methods consume the connection's `client_id` binding (the reporting
    // host) and are transport-level interceptors that reach persistence
    // through this trait.
    // ------------------------------------------------------------------------

    /// `browser.listTabs`: every open tab of `workspace_id`, oldest first,
    /// without host presence decoration (the transport adds `hostName` /
    /// `hostConnected` from the live reverse registry).
    fn browser_list_tabs(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<Vec<BrowserTab>>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::browser_list_tabs not implemented".to_string(),
            ))
        })
    }

    /// `browser.listTabs { hosted: true }`: every open tab hosted by `host`
    /// (the caller's hello-bound `clientId`) across the workspaces the caller
    /// may read, oldest first (`createdAt`, then `tabId`). Rows in a
    /// workspace the caller is not a member of are omitted, not an error.
    /// Undecorated, like [`Self::browser_list_tabs`].
    fn browser_list_hosted_tabs(&self, host: ClientId) -> BoxFuture<'_, Result<Vec<BrowserTab>>> {
        let _ = host;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::browser_list_hosted_tabs not implemented".to_string(),
            ))
        })
    }

    /// `browser.upsertTab` (host only): `host` becomes / stays the tab's
    /// host; a tab hosted by another client is `Error::InvalidParams`. Emits
    /// `browser:tab-opened` for a new row or `browser:tab-updated { changes }`
    /// when a field changed — nothing when the report matched the stored
    /// state. Returns the persisted row.
    fn browser_upsert_tab(
        &self,
        host: ClientId,
        tab: BrowserTabInput,
    ) -> BoxFuture<'_, Result<BrowserTab>> {
        let _ = (host, tab);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::browser_upsert_tab not implemented".to_string(),
            ))
        })
    }

    /// `browser.removeTab` (host only): delete the tab and emit
    /// `browser:tab-closed`. Unknown ids are an idempotent no-op; a tab hosted
    /// by another client is `Error::InvalidParams`.
    fn browser_remove_tab(&self, host: ClientId, tab_id: String) -> BoxFuture<'_, Result<()>> {
        let _ = (host, tab_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::browser_remove_tab not implemented".to_string(),
            ))
        })
    }

    /// `browser.syncTabs` (host only): reconcile `host`'s full tab snapshot
    /// per REV-2 Model 6, emitting the matching `browser:tab-*` events, and
    /// return the tab ids the host must drop.
    fn browser_sync_tabs(
        &self,
        host: ClientId,
        tabs: Vec<BrowserTabInput>,
    ) -> BoxFuture<'_, Result<Vec<String>>> {
        let _ = (host, tabs);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::browser_sync_tabs not implemented".to_string(),
            ))
        })
    }

    /// `browser.navigateTab { tabId, url }` (any client, REV-2 Model 4):
    /// route a navigation request to the client that must perform it — the
    /// workspace's driving client for a claimed tab, the physical host for an
    /// unclaimed one — as a reverse `browser.exec { action: "navigate" }`,
    /// and echo that action's result envelope. Unknown tab ⇒
    /// `Error::InvalidParams`; target offline ⇒ `Error::Internal`.
    fn browser_navigate_tab(
        &self,
        tab_id: String,
        url: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (tab_id, url);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::browser_navigate_tab not implemented".to_string(),
            ))
        })
    }

    /// `browser.closeTab { tabId, force? }` (any client, REV-2 Model 6):
    /// route the close to the tab's routing target (as
    /// `browser_navigate_tab`); the host's own report then removes the row.
    /// With `force`, or when the target is offline, the row is tombstoned
    /// daemon-side and `browser:tab-closed` published (the host is told to
    /// drop it on its next `browser.syncTabs`). Unknown tab ⇒
    /// `Error::InvalidParams`; target offline without `force` ⇒
    /// `Error::Internal`. Returns `{ ok: true }`.
    fn browser_close_tab(
        &self,
        tab_id: String,
        force: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (tab_id, force);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::browser_close_tab not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // file.* — workspace-scoped filesystem access (PROTOCOL §5.10). Every path
    // is validated within the resolved workspace root; access-denied and other
    // filesystem failures surface as `Error::Internal` (→ `-32603`), matching
    // the TS handler which wraps the builder errors in `INTERNAL_ERROR`.
    // ------------------------------------------------------------------------

    /// `file.read`: the file's UTF-8 contents as a **bare JSON string** (not an
    /// object), per the TS `ws.file.read` builder (PROTOCOL §5.10).
    /// `caller_agent_id` identifies the calling agent (it works in the workspace checkout).
    /// `git_root_id` selects a registered root owned by this workspace instead.
    fn file_read(
        &self,
        workspace_id: WorkspaceId,
        path: String,
        caller_agent_id: Option<AgentId>,
        git_root_id: Option<WorkspaceGitRootId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, path, caller_agent_id, git_root_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_read not implemented".to_string(),
            ))
        })
    }

    /// `file.readChunk`: one offset-windowed slice of a workspace file's raw
    /// bytes as `{ content (base64), bytesRead, size }` — the FE-ward binary
    /// counterpart of the UTF-8-only `file.read` (PROTOCOL §5.9;
    /// monorepo#2458). `length` is capped at 16 MiB decoded (over-cap →
    /// `Error::InvalidParams`); a read at/past EOF returns an empty chunk.
    /// `caller_agent_id` identifies the calling agent (it works in the workspace checkout).
    /// `git_root_id` selects a registered root owned by this workspace instead.
    fn file_read_chunk(
        &self,
        workspace_id: WorkspaceId,
        path: String,
        offset: u64,
        length: u64,
        caller_agent_id: Option<AgentId>,
        git_root_id: Option<WorkspaceGitRootId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            path,
            offset,
            length,
            caller_agent_id,
            git_root_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_read_chunk not implemented".to_string(),
            ))
        })
    }

    /// HMAC-SHA256 signing key (key id + 32 bytes) for `/media/<ticket>` tokens
    /// (PROTOCOL §1.5, §2.8). Standalone daemons use a process-ephemeral CSPRNG
    /// key; multi-tenant servers derive it from the shared `SecretKeyring`.
    fn media_ticket_signing_key(&self) -> (String, [u8; 32]) {
        ("ephemeral".to_owned(), [0u8; 32])
    }

    /// Look up a media ticket verification key by `key_id` (supports keyring
    /// rotation alongside the active signing key).
    fn media_ticket_verify_key(&self, key_id: &str) -> Option<[u8; 32]> {
        let (active_id, key) = self.media_ticket_signing_key();
        (active_id == key_id).then_some(key)
    }

    /// Tenant identifier bound into media streaming tickets.
    fn media_tenant_id(&self) -> String {
        "default".to_owned()
    }

    /// Validate caller access, containment, MIME allowlist, magic bytes, and
    /// size cap for `media.mintTicket` / `HEAD /media/<ticket>` (PROTOCOL §1.5, §5.9).
    fn media_inspect(
        &self,
        workspace_id: WorkspaceId,
        source: crate::media::MediaSource,
    ) -> BoxFuture<'_, Result<crate::media::MediaStreamMeta>> {
        let _ = (workspace_id, source);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::media_inspect not implemented".to_string(),
            ))
        })
    }

    /// Open a validated workspace file or note asset for raw binary HTTP
    /// `Range` streaming (PROTOCOL §1.5). `range = None` opens a `HEAD` / full
    /// read (`include_body = false` for `HEAD` skips starting remote streams).
    fn media_open_range(
        &self,
        workspace_id: WorkspaceId,
        source: crate::media::MediaSource,
        range: Option<crate::media::MediaStreamRange>,
        include_body: bool,
    ) -> BoxFuture<'_, Result<crate::media::MediaOpen>> {
        let _ = (workspace_id, source, range, include_body);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::media_open_range not implemented".to_string(),
            ))
        })
    }

    /// Whether a cloud session carried by a media ticket has been revoked.
    fn is_cloud_session_revoked(&self, session: &crate::cloud_session::CloudSession) -> bool {
        let _ = session;
        false
    }

    /// `file.write`: create/overwrite a file (parent dirs created); returns
    /// `{ ok: true, path, size }` where `size` is the content byte/char length
    /// (PROTOCOL §5.10).
    /// `caller_agent_id` identifies the calling agent (it works in the workspace checkout).
    fn file_write(
        &self,
        workspace_id: WorkspaceId,
        path: String,
        content: String,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, path, content, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_write not implemented".to_string(),
            ))
        })
    }

    /// Create a NEW file with bytes that need not be UTF-8 (an app
    /// template's icon): the containment, guards and attribution of
    /// [`Self::file_write`], returning `{ ok: true, path, size }` with `size`
    /// the byte length. It never overwrites: an existing file or link at
    /// `path` fails with `InvalidParams("file-exists: …")`. Workspace API
    /// only (`ws.appLibrary.scaffold`); no router method.
    fn file_create_bytes(
        &self,
        workspace_id: WorkspaceId,
        path: String,
        content: Vec<u8>,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, path, content, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_create_bytes not implemented".to_string(),
            ))
        })
    }

    /// `file.list`: directory entries as a **bare array** of
    /// `{ name, type }` (`type` = `"file"`/`"directory"`); `path` defaults to
    /// `"."` (PROTOCOL §5.10).
    /// `caller_agent_id` identifies the calling agent (it works in the workspace checkout).
    fn file_list(
        &self,
        workspace_id: WorkspaceId,
        path: String,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, path, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_list not implemented".to_string(),
            ))
        })
    }

    /// `file.delete`: remove a single file (rejects directories); returns
    /// `{ ok: true, path, deleted: true }` (PROTOCOL §5.10).
    /// `caller_agent_id` identifies the calling agent (it works in the workspace checkout).
    fn file_delete(
        &self,
        workspace_id: WorkspaceId,
        path: String,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, path, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_delete not implemented".to_string(),
            ))
        })
    }

    /// `file.mkdir`: create a directory (recursive); returns
    /// `{ ok: true, path, created: true }`, or `{ ok: true, path, existed: true }`
    /// when the directory already exists (PROTOCOL §5.10).
    /// `caller_agent_id` identifies the calling agent (it works in the workspace checkout).
    fn file_mkdir(
        &self,
        workspace_id: WorkspaceId,
        path: String,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, path, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_mkdir not implemented".to_string(),
            ))
        })
    }

    /// `file.rename`: move a file/directory (destination must not exist);
    /// returns `{ ok: true, oldPath, newPath, renamed: true, isDirectory }`
    /// (PROTOCOL §5.10).
    /// `caller_agent_id` identifies the calling agent (it works in the workspace checkout).
    fn file_rename(
        &self,
        workspace_id: WorkspaceId,
        old_path: String,
        new_path: String,
        caller_agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, old_path, new_path, caller_agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_rename not implemented".to_string(),
            ))
        })
    }

    /// `file.tree`: directory entries directly under `path` (defaulting to the
    /// workspace root) as a **bare array** of `{ path, name, isDirectory }`
    /// (camelCase on the wire). The FE anchors the explorer on the root and
    /// lazy-lists children via `file.list`, so a shallow listing is sufficient.
    /// Shares the same within-workspace guard as the other file ops.
    fn file_tree(
        &self,
        workspace_id: WorkspaceId,
        path: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, path);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_tree not implemented".to_string(),
            ))
        })
    }

    /// `file.exists`: existence + type probe returning
    /// `{ exists, isFile, isDirectory }` (PROTOCOL §5.9). Mirrors the legacy
    /// `FileExistsResult` shape so retirement-wave consumers swap over 1:1;
    /// lookup errors collapse to `{ exists: false, isFile: false, isDirectory: false }`.
    fn file_exists(
        &self,
        workspace_id: WorkspaceId,
        path: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, path);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_exists not implemented".to_string(),
            ))
        })
    }

    /// `file.stat`: file/directory metadata as
    /// `{ size, mtime, isFile, isDirectory, isSymlink, permissions }`
    /// (PROTOCOL §5.9). Mirrors the legacy `StatResult` shape. Symlinks are
    /// followed for size/type reporting; `permissions` is the octal mode
    /// string (`"0644"`).
    fn file_stat(
        &self,
        workspace_id: WorkspaceId,
        path: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, path);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_stat not implemented".to_string(),
            ))
        })
    }

    /// `file.placeAttachment`: place an attachment payload into the
    /// workspace's `.intent/attachments/` directory with a collision-safe
    /// name and return `{ ok, path, fileName, size, attachmentId, mimeType?,
    /// uploadedAt }` where `path` is workspace-relative and `size` is the
    /// placed byte length (PROTOCOL §5.9; intent-hq/monorepo#1948). Exactly
    /// one of `data` (base64 payload, `data:` URL prefix tolerated) or
    /// `source_path` (absolute host-local file to copy — the daemon and
    /// caller share the host) must be provided; anything else is
    /// `Error::InvalidParams` (→ `-32602`). The directory is covered by the
    /// default `.intent/.gitignore`, so placed files never reach git
    /// tracking, auto-commit, or attribution. Placement also registers the
    /// file in the attachment registry (`attachments` table) under a
    /// daemon-minted UUID — the additive `attachmentId` / `mimeType?` /
    /// `uploadedAt` result fields (presence-detected; old clients unaffected)
    /// — so agents can retrieve it later via `ws.file.getAttachment`.
    /// `mime_type` is the optional client-supplied MIME type, recorded
    /// verbatim. `idempotency_key` (optional, 1–128 chars, client-minted;
    /// intent-hq/intent#4691) binds the placement per `(workspace, key)`:
    /// a repeat with a live binding and the same payload identity replays
    /// the ORIGINAL result plus `replayed: true` without placing anything,
    /// a repeat with a different payload identity is
    /// `Error::InvalidParams` ("already used with a different payload"),
    /// and an absent key is byte-identical to the unkeyed behavior.
    fn file_place_attachment(
        &self,
        workspace_id: WorkspaceId,
        file_name: String,
        data: Option<String>,
        source_path: Option<String>,
        mime_type: Option<String>,
        idempotency_key: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            file_name,
            data,
            source_path,
            mime_type,
            idempotency_key,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_place_attachment not implemented".to_string(),
            ))
        })
    }

    /// `file.attachmentUpload.begin`: open a staged chunked attachment
    /// upload session for payloads larger than one RPC frame (PROTOCOL
    /// §5.9). Validates the header — the workspace must exist, `file_name`
    /// non-empty, `size_bytes` positive and within the 1 GiB attachment cap,
    /// `sha256` 64 hex chars — and returns `{ uploadId, maxChunkBytes }`.
    /// `idempotency_key` (optional; intent-hq/intent#4691) is carried to the
    /// commit, which binds it like a keyed `file.placeAttachment`; a begin
    /// whose key is already bound to a committed attachment is
    /// `Error::InvalidParams` ("already committed; look it up"), so the
    /// response stays shape-stable.
    fn file_attachment_upload_begin(
        &self,
        workspace_id: WorkspaceId,
        file_name: String,
        size_bytes: u64,
        sha256: String,
        mime_type: Option<String>,
        idempotency_key: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            file_name,
            size_bytes,
            sha256,
            mime_type,
            idempotency_key,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_attachment_upload_begin not implemented".to_string(),
            ))
        })
    }

    /// `file.attachmentUpload.begin { purpose: "app-package" }`: open a
    /// staged upload of an Intent app package (PROTOCOL §5.60 "Package
    /// upload"). No workspace; administrator user only (an agent is
    /// `forbidden` / `user-only`); `app.install { uploadId }` consumes it in
    /// place of `commit`. Returns `{ uploadId, maxChunkBytes }`.
    fn file_app_package_upload_begin(
        &self,
        file_name: String,
        size_bytes: u64,
        sha256: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (file_name, size_bytes, sha256);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_app_package_upload_begin not implemented".to_string(),
            ))
        })
    }

    /// `file.attachmentUpload.begin { purpose: "workspace-create" }`: open a
    /// pre-workspace staged attachment upload consumed by `workspace.create`
    /// (§5.1 / §5.9, `workspaceCreateAtomic: 1`). No workspace, no
    /// `idempotencyKey`; requires workspace-creator authority and not an agent;
    /// bound to the calling principal. Returns `{ uploadId, maxChunkBytes }`.
    fn file_workspace_create_upload_begin(
        &self,
        file_name: String,
        size_bytes: u64,
        sha256: String,
        mime_type: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (file_name, size_bytes, sha256, mime_type);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_workspace_create_upload_begin not implemented".to_string(),
            ))
        })
    }

    /// `file.attachmentUpload.chunk`: stage one seq-numbered base64 slice of
    /// the payload; retrying a seq is idempotent and chunks may arrive in
    /// any order (PROTOCOL §5.9). Returns `{ uploadId, seq, receivedBytes }`.
    fn file_attachment_upload_chunk(
        &self,
        upload_id: String,
        seq: u64,
        data: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (upload_id, seq, data);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_attachment_upload_chunk not implemented".to_string(),
            ))
        })
    }

    /// `file.attachmentUpload.commit`: verify the assembled payload's
    /// SHA-256 and place it through the same collision-safe placement +
    /// attachment-registry path as `file.placeAttachment` (PROTOCOL §5.9).
    /// The result is byte-shape-identical to a successful
    /// `file.placeAttachment`: `{ ok, path, fileName, size, attachmentId,
    /// mimeType?, uploadedAt }`.
    fn file_attachment_upload_commit(
        &self,
        upload_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = upload_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_attachment_upload_commit not implemented".to_string(),
            ))
        })
    }

    /// `file.attachmentUpload.abort`: drop the staged upload session and
    /// delete its staging directory (PROTOCOL §5.9). Idempotent — aborting
    /// an unknown id succeeds quietly. Returns `{ uploadId, aborted }`.
    fn file_attachment_upload_abort(
        &self,
        upload_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = upload_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_attachment_upload_abort not implemented".to_string(),
            ))
        })
    }

    /// `file.getAttachmentInfo`: attachment-registry metadata lookup
    /// (PROTOCOL §5.9) → `{ attachmentId, fileName, mimeType?, size,
    /// uploadedAt, path, exists }`. `path` is the stored workspace-relative
    /// path (under `.intent/attachments/`) and `exists` reflects whether the
    /// file is still on disk (a user may delete it out-of-band; the registry
    /// row survives). Unknown id → `Error::NotFound`.
    fn file_get_attachment_info(
        &self,
        attachment_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = attachment_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_get_attachment_info not implemented".to_string(),
            ))
        })
    }

    /// `file.getAttachmentInfo { workspaceId, idempotencyKey }` arm
    /// (PROTOCOL §5.9; intent-hq/intent#4691): resolve a live
    /// `(workspace, idempotencyKey)` binding to the same result shape as the
    /// `attachmentId` arm. A key with no live binding (never committed,
    /// another workspace's, or past the 7-day retention) is
    /// `Error::InvalidParams` ("unknown idempotency key") — the client's
    /// "outcome unknown ⇒ safe to retry with the same key" signal.
    fn file_get_attachment_info_by_key(
        &self,
        workspace_id: WorkspaceId,
        idempotency_key: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, idempotency_key);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_get_attachment_info_by_key not implemented".to_string(),
            ))
        })
    }

    /// MCP `ws.file.getAttachment` backing op: copy a registered attachment
    /// from the CANONICAL workspace store into the calling agent's own
    /// working directory (the workspace checkout) under the git-ignored
    /// `.intent/attachments/` directory, and return `{ path, fileName,
    /// mimeType?, size, uploadedAt }` with `path` relative to that working
    /// directory. The copy is skipped when an identical file is already
    /// present. Two DISTINCT failure modes (never conflated): an unknown
    /// `attachment_id` is `Error::NotFound` ("unknown attachment id"), while
    /// a registry row whose stored file is gone from disk is
    /// `Error::Internal` naming the original `fileName` and `uploadedAt` and
    /// telling the model to continue without the file rather than retry.
    fn file_get_attachment(
        &self,
        workspace_id: WorkspaceId,
        attachment_id: String,
        caller_agent_id: Option<AgentId>,
        dest_dir: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, attachment_id, caller_agent_id, dest_dir);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_get_attachment not implemented".to_string(),
            ))
        })
    }

    /// MCP `ws.file.pull` backing op: copy `path` (a file or folder) from
    /// the checkout of `from_agent_id`, another agent of the same workspace,
    /// into the caller's checkout at `to` (default: the same relative path),
    /// and return `{ path, kind, size, sha256, files, skipped }`. Both paths
    /// are confined to their checkout after links are followed; at most
    /// `remote_launch::workspace_api::MAX_PULL_BYTES` are copied. Failures
    /// are `InvalidParams` whose message starts with a `file-pull-*` code.
    fn file_pull(
        &self,
        workspace_id: WorkspaceId,
        caller_agent_id: Option<AgentId>,
        from_agent_id: AgentId,
        path: String,
        to: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, caller_agent_id, from_agent_id, path, to);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_pull not implemented".to_string(),
            ))
        })
    }

    /// MCP `ws.file.publish` backing op: copy a regular file at `path` from
    /// the calling agent's checkout (pulling via `checkoutRead` when the
    /// caller is a remote agent) into the workspace's durable asset store,
    /// returning `{ assetId, url, originalName, mimeType, size, markdownLink }`.
    fn file_publish(
        &self,
        workspace_id: WorkspaceId,
        caller_agent_id: Option<AgentId>,
        path: String,
        original_name: Option<String>,
        mime_type: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            caller_agent_id,
            path,
            original_name,
            mime_type,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::file_publish not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // primitive.* — append a fenced ```ws-block:<type>``` JSON primitive to a
    // note. Each returns `{ ok: true, primitiveId, noteId, content }` where
    // `content` is the full note text after the append, matching the TS
    // `appendPrimitiveBlock` builder (PROTOCOL §5.x). Every primitive carries
    // `version: 1` and `createdBy: "agent"`.
    // ------------------------------------------------------------------------

    /// `primitive.addReference`: append a `reference` primitive (`target.kind`
    /// = `symbol` for `#symbol:` semantic ids, else `file_range`; optional code
    /// `snapshot`).
    fn primitive_add_reference(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        semantic_id: String,
        description: String,
        snapshot: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, note_id, semantic_id, description, snapshot);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::primitive_add_reference not implemented".to_string(),
            ))
        })
    }

    /// `primitive.addCli`: append a `cli` primitive (`cwd` defaults to `"./"`,
    /// `display.showCommandPrefix` = `"$"`).
    fn primitive_add_cli(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        command: String,
        description: String,
        working_directory: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            note_id,
            command,
            description,
            working_directory,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::primitive_add_cli not implemented".to_string(),
            ))
        })
    }

    /// `primitive.addPatch`: append a `patch` primitive with a single-entry
    /// `patches: [{ filePath, diff }]` array.
    fn primitive_add_patch(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        file_path: String,
        diff: String,
        description: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, note_id, file_path, diff, description);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::primitive_add_patch not implemented".to_string(),
            ))
        })
    }

    /// `primitive.addAgentAction`: append an `agent_action` primitive with empty
    /// `inputs`.
    fn primitive_add_agent_action(
        &self,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        agent_id: String,
        goal: String,
        description: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, note_id, agent_id, goal, description);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::primitive_add_agent_action not implemented".to_string(),
            ))
        })
    }

    // ------------------------------------------------------------------------
    // crossWorkspace.* — read-only access to sibling workspaces that share the
    // caller's `repositoryPath`. Sibling-scope and access-control failures
    // mirror the TS builder messages ("Current workspace is not associated with
    // a repository", "Access denied: ...", "Note not found: ...") and surface
    // as `Error::Internal` (→ `-32603`), matching the TS handler which wraps the
    // builder errors in `INTERNAL_ERROR` (PROTOCOL §5.x).
    // ------------------------------------------------------------------------

    /// `crossWorkspace.listSiblings`: workspaces sharing the caller's
    /// `repositoryPath`, excluding self. Bare array of
    /// `{ id, title, branch, status, createdAt, updatedAt }` (`title` defaults
    /// to `"Untitled"`; `status` is the `PascalCase` `WorkspaceStatus`).
    ///
    /// Retired siblings are included only with `include_retired`.
    fn cross_workspace_list_siblings(
        &self,
        workspace_id: WorkspaceId,
        include_retired: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, include_retired);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::cross_workspace_list_siblings not implemented".to_string(),
            ))
        })
    }

    /// `ws.crossWorkspace.search` (agent binding only; no wire method): the
    /// caller's sibling workspaces matching `search`, best first, as
    /// `{ matches: [{ id, title, branch, status, archived, updatedAt,
    /// matchedOn, pullRequests?, notes? }], truncated }`. Same sibling scope
    /// and errors as [`Self::cross_workspace_list_siblings`].
    fn cross_workspace_search(
        &self,
        workspace_id: WorkspaceId,
        search: crate::CrossWorkspaceSearch,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, search);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::cross_workspace_search not implemented".to_string(),
            ))
        })
    }

    /// `ws.app.workspaces.search` (Assistant workspace only): the
    /// [`Self::cross_workspace_search`] ranking over every workspace the
    /// caller can see, across repositories (the Assistant workspace itself
    /// excluded). `repository` narrows to one GitHub `owner/name`
    /// (case-insensitive). Rows also carry `repository` / `repositoryPath`.
    fn app_workspaces_search(
        &self,
        workspace_id: WorkspaceId,
        search: crate::CrossWorkspaceSearch,
        repository: Option<crate::RepoRef>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, search, repository);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::app_workspaces_search not implemented".to_string(),
            ))
        })
    }

    /// Workspace lineage for `ws.workspace.details()` (§5.1 "Workspace
    /// lineage"): `{ parent: { id, title, status } | null, children: [...] }`
    /// with only relatives the caller can see.
    fn workspace_lineage(
        &self,
        workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = workspace_id;
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::workspace_lineage not implemented".to_string(),
            ))
        })
    }

    /// The `ws.crossWorkspace` lineage read gate (§5.11 "Lineage access"):
    /// the target workspace when it is `workspace_id` itself or a direct
    /// parent or child the caller can see, else `NotFound`.
    fn cross_workspace_lineage_target(
        &self,
        workspace_id: WorkspaceId,
        target_workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<Workspace>> {
        let _ = (workspace_id, target_workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::cross_workspace_lineage_target not implemented".to_string(),
            ))
        })
    }

    /// `ws.crossWorkspace.send` (agent binding only): an agent-origin
    /// message from `caller_agent_id` to an agent in a direct lineage
    /// relative of `workspace_id` (§5.11 "Lineage access").
    #[expect(clippy::too_many_arguments)]
    fn cross_workspace_send(
        &self,
        workspace_id: WorkspaceId,
        caller_agent_id: AgentId,
        target_workspace_id: WorkspaceId,
        target_agent_id: AgentId,
        message: String,
        priority: Option<String>,
        message_id: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            caller_agent_id,
            target_workspace_id,
            target_agent_id,
            message,
            priority,
            message_id,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::cross_workspace_send not implemented".to_string(),
            ))
        })
    }

    /// `crossWorkspace.listNotes`: notes in a sibling workspace as a bare array
    /// of `{ id, title, createdAt, updatedAt }`.
    fn cross_workspace_list_notes(
        &self,
        workspace_id: WorkspaceId,
        target_workspace_id: WorkspaceId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, target_workspace_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::cross_workspace_list_notes not implemented".to_string(),
            ))
        })
    }

    /// `crossWorkspace.readNote`: one note in a sibling workspace as
    /// `{ id, title, content, numberedContent, sourceWorkspaceId,
    /// sourceWorkspaceTitle, branch, lineCount }`. With a line `window`, or
    /// with `bounded_default` set, the read is bounded to the window and the
    /// [`crate::note_read_bounds::NOTE_READ_BUDGET_BYTES`] budget and a
    /// partial page adds `startLine` / `endLine` / `truncated` /
    /// `nextStartLine`; otherwise the whole note is served.
    fn cross_workspace_read_note(
        &self,
        workspace_id: WorkspaceId,
        target_workspace_id: WorkspaceId,
        note_id: NoteId,
        window: crate::note_read_bounds::LineWindow,
        bounded_default: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            target_workspace_id,
            note_id,
            window,
            bounded_default,
        );
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::cross_workspace_read_note not implemented".to_string(),
            ))
        })
    }

    /// `browser.exec` (PROTOCOL §5.14): validate + forward a batch of CDP
    /// actions to the connected frontend and reshape the reply. The MCP
    /// binding (`ws.browser.exec`) calls this; the concrete implementation
    /// wraps a per-connection reverse channel (owned by `intent-transport`).
    /// The default returns an internal error so units of the codebase that
    /// have no reverse channel available (agent-MCP without a wired FE) fail
    /// loudly rather than silently drop the call.
    fn browser_exec(
        &self,
        workspace_id: WorkspaceId,
        actions: Vec<serde_json::Value>,
        tab_id: Option<String>,
        agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, actions, tab_id, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::browser_exec not implemented".to_string(),
            ))
        })
    }

    /// `ws.host.exec`: one-shot process exec on the daemon host for the
    /// agent-JS binding, with the wire `host.exec` semantics (PROTOCOL §5.14):
    /// argv-only (no shell interpolation), `timeoutMs` reaps the whole process
    /// group, workspace-cwd containment, and secret-safe env (values never
    /// logged or returned). `params` carries the raw
    /// `{ command, args?, cwd?, env?, timeoutMs? }` object; `workspace_id`
    /// anchors the cwd containment guard — a caller-supplied `workspaceId`
    /// cannot retarget it. The concrete implementation delegates to
    /// `intent-services::host_exec::run`.
    fn host_exec(
        &self,
        workspace_id: WorkspaceId,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, params);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::host_exec not implemented".to_string(),
            ))
        })
    }

    /// `ws.host.exec` from an agent or one of its hooks (PROTOCOL §5.56):
    /// like [`WorkspaceApi::host_exec`], plus the agent-only `secretEnv`
    /// option, resolved from `agent_id`'s own memory-held secrets and
    /// redacted from the output. A missing secret fails before spawning with
    /// `secret-unavailable`.
    fn agent_host_exec(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = agent_id;
        self.host_exec(workspace_id, params)
    }

    /// `ws.script.start` with `secretEnv` from a top-level agent's own turn
    /// (PROTOCOL §5.56): resolves `secretEnv` from `agent_id`'s memory-held
    /// secrets, enforces command-mode and non-live preconditions before
    /// admission, injects values in memory only, and redacts PTY output before
    /// scrollback, disk logs, or events.
    fn agent_script_start(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        script_id: String,
        secret_env: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, script_id, secret_env);
        Box::pin(async {
            Err(Error::Unsupported(
                "secretEnv on ws.script.start is not supported by this daemon".to_string(),
            ))
        })
    }

    /// `ws.script.run` with `secretEnv` from a top-level agent's own turn
    /// (PROTOCOL §5.56): same resolution and streaming PTY redaction as
    /// [`WorkspaceApi::agent_script_start`].
    fn agent_script_run(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        script_id: String,
        max_lines: Option<i64>,
        timeout_seconds: Option<i64>,
        secret_env: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (
            workspace_id,
            agent_id,
            script_id,
            max_lines,
            timeout_seconds,
            secret_env,
        );
        Box::pin(async {
            Err(Error::Unsupported(
                "secretEnv on ws.script.run is not supported by this daemon".to_string(),
            ))
        })
    }

    /// `ws.secret.request` (MCP-only, PROTOCOL §5.56): record a pending
    /// secret request for the calling top-level agent. Returns
    /// `{ requestId, agentId, name, reason, created }`; `created` is false
    /// when a pending request for the same name was reused.
    fn secret_request(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        name: String,
        reason: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, name, reason);
        Box::pin(async {
            Err(Error::Unsupported(
                "secret requests are not supported by this daemon".to_string(),
            ))
        })
    }

    /// `secret.list` / `ws.secret.list` (PROTOCOL §5.56): names only —
    /// `{ secrets, pendingRequests, answeredRequests }` for one agent.
    fn secret_list(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async {
            Err(Error::Unsupported(
                "secret requests are not supported by this daemon".to_string(),
            ))
        })
    }

    /// `secret.forget` / `ws.secret.forget` (PROTOCOL §5.56): drop one of an
    /// agent's held secrets → `{ ok, forgotten }`.
    fn secret_forget(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        name: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, name);
        Box::pin(async {
            Err(Error::Unsupported(
                "secret requests are not supported by this daemon".to_string(),
            ))
        })
    }

    /// `secret.provide` (PROTOCOL §5.56): answer a pending request with its
    /// value, held in memory for the requesting agent only, and deliver the
    /// provided notice. The value is never logged, echoed or persisted.
    fn secret_provide(
        &self,
        workspace_id: WorkspaceId,
        request_id: String,
        value: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, request_id, value);
        Box::pin(async {
            Err(Error::Unsupported(
                "secret requests are not supported by this daemon".to_string(),
            ))
        })
    }

    /// `secret.dismiss` (PROTOCOL §5.56): decline a pending request and
    /// deliver the declined notice.
    fn secret_dismiss(
        &self,
        workspace_id: WorkspaceId,
        request_id: String,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, request_id);
        Box::pin(async {
            Err(Error::Unsupported(
                "secret requests are not supported by this daemon".to_string(),
            ))
        })
    }

    /// `ws.hook.schedule` / wire `hook.schedule`: register a background hook
    /// (an agent-owned scheduled script) after one immediate real run.
    /// `params` carries `{ name, code }` plus exactly one schedule kind —
    /// `delayMs` (fixed cadence), `cron` (recurring UTC expression), or
    /// `runAt` (one-shot RFC3339 fire time); `agent_id` is the owning
    /// agent (the MCP caller). The binding also sets
    /// [`HOOK_VALIDATION_BUDGET_PARAM`]. Returns the persisted hook on success.
    fn hook_schedule(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, params);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::hook_schedule not implemented".to_string(),
            ))
        })
    }

    /// `ws.hook.list` / wire `hook.list`: hooks in a workspace, optionally
    /// narrowed to one owning agent, as `{ hooks: [Hook] }`. Active hooks
    /// only by default (full rows); `include_retired` appends the terminal
    /// rows as a light projection without `code` / `lastState` / `lastLogs`.
    fn hook_list(
        &self,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
        include_retired: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, include_retired);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::hook_list not implemented".to_string(),
            ))
        })
    }

    /// Wire `hook.list`: one page of [`Self::hook_list`]'s workspace rows.
    /// `params` carries `includeRetired?`, `limit?` (1–200, default 100) and
    /// `cursor?`; the reply is `{ hooks, nextCursor? }`.
    fn hook_list_page(
        &self,
        workspace_id: WorkspaceId,
        params: serde_json::Value,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, params);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::hook_list_page not implemented".to_string(),
            ))
        })
    }

    /// `ws.hook.get` (MCP-only, no wire method): one hook row by id — the
    /// full row including `code`, for active AND terminal (retired) hooks,
    /// so an agent can recover a retired hook's script to re-arm it. Hooks
    /// belonging to another workspace read as `NotFound`.
    fn hook_get(
        &self,
        workspace_id: WorkspaceId,
        hook_id: HookId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, hook_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::hook_get not implemented".to_string(),
            ))
        })
    }

    /// `ws.hook.cancel` / wire `hook.cancel`: stop an active hook. `caller`
    /// is the cancelling agent (MCP): an agent may only cancel its own hooks
    /// — a non-owner is rejected — and an owner cancel delivers no self-wake.
    /// `None` is the FE path: any hook can be cancelled and the owner is
    /// additionally woken with a cancellation notice.
    fn hook_cancel(
        &self,
        workspace_id: WorkspaceId,
        hook_id: HookId,
        caller: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, hook_id, caller);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::hook_cancel not implemented".to_string(),
            ))
        })
    }

    /// `ws.hook.runNow` / wire `hook.runNow`: trigger an immediate run of an
    /// active hook, resetting its inter-run timer. On a `runAt` hook the
    /// triggered run IS the one-shot fire: the hook fires early and retires
    /// (the one-shot contract is honored over the timestamp).
    fn hook_run_now(
        &self,
        workspace_id: WorkspaceId,
        hook_id: HookId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, hook_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::hook_run_now not implemented".to_string(),
            ))
        })
    }

    /// Planned addressed observation seam. No binding dispatches here until
    /// reviewMonitoring capability version 1 is implemented. Original private
    /// request admission must be captured synchronously before the first await.
    /// Defaults refuse; they must never reinterpret a target as legacy GitHub.
    fn pr_state_addressed(
        &self,
        _workspace_id: WorkspaceId,
        _request: crate::review_monitor::ReviewMonitorRequest,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Unsupported(
                "Addressed review monitoring unavailable".into(),
            ))
        })
    }

    /// Planned agent-owned registration seam, sharing the existing registry,
    /// caller ownership, limits and adoption rules across both aliases.
    fn pr_monitor_start_addressed(
        &self,
        _workspace_id: WorkspaceId,
        _agent_id: AgentId,
        _request: crate::review_monitor::ReviewMonitorRequest,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Unsupported(
                "Addressed review monitoring unavailable".into(),
            ))
        })
    }

    /// Planned addressed cancellation of the original caller's own monitor.
    /// No provider read is needed to cancel; never cancel by a colliding number.
    fn pr_monitor_stop_addressed(
        &self,
        _workspace_id: WorkspaceId,
        _agent_id: AgentId,
        _request: crate::review_monitor::ReviewMonitorRequest,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        Box::pin(async {
            Err(Error::Unsupported(
                "Addressed review monitoring unavailable".into(),
            ))
        })
    }

    /// `ws.pr.monitor`: register (idempotently) a centralized monitor on
    /// `pr_number` for `agent_id`, returning the monitor row plus the freshly
    /// fetched merge-requirements checklist — `requirements: null` plus a
    /// `pausedUntil` deadline when the forge quota is exhausted and the
    /// baseline fetch is deferred to the end of the daemon's global
    /// rate-limit pause (the monitor is still registered). `repo` is an
    /// optional `"owner/name"` override; `None` resolves the workspace repo.
    /// MCP-only — monitors are agent-owned, so there is no wire registration
    /// method.
    fn pr_monitor_start(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        pr_number: u64,
        repo: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, pr_number, repo);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::pr_monitor_start not implemented".to_string(),
            ))
        })
    }

    /// Parent-routing hint for `ws.pr.snapshot` and `ws.hook.schedule`:
    /// when a sub-agent of `caller` (any depth) holds the workspace's active
    /// monitor on `(repo, pr_number)`, the owner and an instruction to
    /// `ws.agent.watch` the sub-agent for its report instead of polling the
    /// PR. `None` otherwise, and on any lookup failure: the hint never
    /// fails the call it rides on.
    fn pr_monitor_sub_agent_hint(
        &self,
        workspace_id: WorkspaceId,
        caller: AgentId,
        pr_number: u64,
        repo: Option<String>,
    ) -> BoxFuture<'_, Option<serde_json::Value>> {
        let _ = (workspace_id, caller, pr_number, repo);
        Box::pin(async { None })
    }

    /// `ws.pr.unmonitor`: cancel the calling agent's own active monitor on
    /// `(repo, pr_number)`. MCP-only, and never self-wakes the owner.
    fn pr_monitor_stop(
        &self,
        workspace_id: WorkspaceId,
        agent_id: AgentId,
        pr_number: u64,
        repo: Option<String>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id, pr_number, repo);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::pr_monitor_stop not implemented".to_string(),
            ))
        })
    }

    /// `ws.pr.monitors` / wire `prMonitor.list`: monitors as
    /// `{ monitors: [...] }`. `agent_id` narrows to one owning agent (the MCP
    /// caller's own); `None` is the workspace-wide FE view. Cancelled rows are
    /// excluded, `completed` rows retained so merged PRs stay visible.
    fn pr_monitor_list(
        &self,
        workspace_id: WorkspaceId,
        agent_id: Option<AgentId>,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, agent_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::pr_monitor_list not implemented".to_string(),
            ))
        })
    }

    /// Wire `prMonitor.cancel`: cancel any monitor in the workspace by id and
    /// notify the owning agent that its monitor is gone (the FE path — the
    /// agent path is `pr_monitor_stop`, which never self-wakes).
    fn pr_monitor_cancel_by_id(
        &self,
        workspace_id: WorkspaceId,
        monitor_id: PrMonitorId,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, monitor_id);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::pr_monitor_cancel_by_id not implemented".to_string(),
            ))
        })
    }

    /// Wire `prMonitor.flush`: deliver a monitor's pending consolidated wake
    /// now, bypassing the remaining debounce window. A no-op
    /// (`{ ok: true, flushed: false }`) when nothing is pending. With
    /// `check: true`, the daemon first re-polls the monitor on demand so the
    /// flush covers changes the poll loop has not seen yet.
    fn pr_monitor_flush_pending(
        &self,
        workspace_id: WorkspaceId,
        monitor_id: PrMonitorId,
        check: bool,
    ) -> BoxFuture<'_, Result<serde_json::Value>> {
        let _ = (workspace_id, monitor_id, check);
        Box::pin(async {
            Err(Error::Internal(
                "WorkspaceApi::pr_monitor_flush_pending not implemented".to_string(),
            ))
        })
    }
}

/// Whether a context engine is usable right now (§8.1). `Unavailable` is a
/// first-class, non-error state — never something that fails a request (§8.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EngineAvailability {
    /// A working engine is present; `version` is best-effort.
    Available {
        name: String,
        version: Option<String>,
    },
    /// No usable engine (not installed, not logged in, …) — not an error.
    Unavailable { reason: String },
}

/// Natural-language code/context retrieval request scoped to a workspace (§8.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetrieveRequest {
    pub workspace_id: WorkspaceId,
    pub workspace_path: PathBuf,
    pub query: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_results: Option<usize>,
}

/// A single retrieved code/context hit (§8.1).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetrievedItem {
    /// Workspace-relative file path.
    pub file: String,
    /// Detected symbol/identifier, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    /// 1-based line, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<u64>,
    /// Snippet/preview of the matched content.
    pub preview: String,
    /// Relevance score, when provided by the engine.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub score: Option<f64>,
}

/// The result of a [`ContextEngine::retrieve`] call (§8.1).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetrieveResult {
    pub items: Vec<RetrievedItem>,
}

/// Errors raised by a [`ContextEngine`] (§8.1, §11.1). Construction never fails
/// the daemon and `availability()` never errors; these surface only from
/// `retrieve()`.
#[derive(Debug, thiserror::Error)]
pub enum ContextError {
    /// No usable engine for this request (maps to `ContextUnavailable`, §11.1).
    #[error("context engine unavailable: {reason}")]
    Unavailable { reason: String },
    /// Spawning the engine process failed.
    #[error("failed to spawn context engine: {0}")]
    Spawn(String),
    /// The engine did not return within the timeout.
    #[error("context engine timed out")]
    Timeout,
    /// The engine ran but exited unsuccessfully.
    #[error("context engine failed: {0}")]
    CommandFailed(String),
    /// The engine's output could not be parsed.
    #[error("failed to parse context engine output: {0}")]
    Parse(String),
}

/// Context-engine abstraction implemented by `intent-context` (§3.1, §8.1).
///
/// Code retrieval is an **optional** capability: the daemon degrades gracefully
/// when no engine is available (§8.3). `availability()` is a non-error probe;
/// only `retrieve()` can fail with [`ContextError`].
#[async_trait::async_trait]
pub trait ContextEngine: Send + Sync {
    /// Is a working engine available right now?
    async fn availability(&self) -> EngineAvailability;

    /// Natural-language code/context retrieval scoped to a workspace.
    async fn retrieve(
        &self,
        req: RetrieveRequest,
    ) -> std::result::Result<RetrieveResult, ContextError>;
}

/// Whether every action can run on a navigation-only native browser.
/// Unknown actions and empty batches never gain navigation eligibility.
#[must_use]
pub fn browser_navigation_actions(actions: &[serde_json::Value]) -> bool {
    !actions.is_empty()
        && actions.iter().all(|action| {
            matches!(
                action["action"].as_str(),
                Some("openTab" | "showTab" | "focusTab" | "closeTab" | "navigate")
            )
        })
}

/// Which client an agent-initiated reverse RPC should be delivered to (REV-2).
///
/// Resolution is performed by the [`AgentReverseDispatch`] implementation
/// against its live, capability-eligible connections (a connection is
/// eligible for automation when its `client.hello` advertised
/// `capabilities.browserExec === true`. Navigation-only batches can additionally
/// use `browserNavigation === true` (PROTOCOL §5.17):
///
/// - [`Client`](Self::Client) / [`Pinned`](Self::Pinned): the named logical
///   client's **newest** eligible connection; no such connection ⇒
///   [`ReverseDispatchError::ClientOffline`] (with `pinned` set for `Pinned`).
///   `Client` is what tab-host routing uses, `Pinned` what the per-workspace
///   browser-client pin uses — same lookup, distinct error wording.
/// - [`Default`](Self::Default): the **first-connected** eligible client,
///   via its **newest** eligible connection (the same per-client rule as
///   `Client` / `Pinned`); none ⇒ [`ReverseDispatchError::NoClient`].
/// - [`Preferred`](Self::Preferred): the first listed client with an
///   eligible connection (its newest), else exactly as `Default`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReverseTarget {
    /// A specific logical client (e.g. the host of a browser tab).
    Client(ClientId),
    /// The workspace's pinned browser client.
    Pinned(ClientId),
    /// The first-connected eligible client.
    Default,
    /// The clients that most recently focused the workspace, best first
    /// (REV-2 rule 5, intent-hq/intent#7855); falls back to `Default` when
    /// none of them has an eligible connection. Never empty when built by
    /// the router.
    Preferred(Vec<ClientId>),
}

/// Why an agent-initiated reverse RPC could not be delivered (REV-1/REV-2).
/// Kept as a small named enum so the service layer can distinguish "no client
/// connected" from a transport-level failure without inspecting error strings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReverseDispatchError {
    /// No eligible client is currently connected — nothing to route a
    /// [`ReverseTarget::Default`] request to.
    NoClient,
    /// The requested [`ReverseTarget::Client`] / [`ReverseTarget::Pinned`]
    /// client has no live eligible connection. `name` is the client's display
    /// name when the dispatcher knows it (it may not for a client that is
    /// fully offline); `pinned` mirrors the target variant so callers can
    /// word the failure as a pin miss.
    ClientOffline {
        client_id: ClientId,
        name: Option<String>,
        pinned: bool,
    },
    /// The reverse RPC could not be completed successfully — covers delivery
    /// failures (e.g. the outbound queue was closed before the request left
    /// the daemon), transport-level failures (timeout waiting for the
    /// response, connection dropped in-flight), and JSON-RPC error replies
    /// returned by the client. In other words: anything that isn't
    /// [`NoClient`](Self::NoClient) and isn't a successful `result`. The
    /// daemon does not interpret `code`; it just carries whatever the client
    /// / transport surfaced.
    Transport { code: i64, message: String },
}

impl std::fmt::Display for ReverseDispatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReverseDispatchError::NoClient => f.write_str("no client connected"),
            ReverseDispatchError::ClientOffline {
                client_id,
                name,
                pinned,
            } => {
                let kind = if *pinned {
                    "pinned browser client"
                } else {
                    "browser client"
                };
                match name {
                    Some(name) => write!(
                        f,
                        "{kind} \"{name}\" ({}) is not connected",
                        client_id.as_str()
                    ),
                    None => write!(f, "{kind} {} is not connected", client_id.as_str()),
                }
            }
            ReverseDispatchError::Transport { message, .. } => f.write_str(message),
        }
    }
}

impl std::error::Error for ReverseDispatchError {}

/// The client a [`ReverseTarget`] resolved to without dispatching
/// ([`AgentReverseDispatch::resolve`]) — the `resolved` half of
/// `workspace.getBrowserClient` (REV-2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedClient {
    pub client_id: ClientId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(flatten, default)]
    pub host: ClientHostInfo,
}

/// One logical client as reported by `client.list` (REV-2): every live
/// hello'd connection sharing a `clientId`, grouped. `name` comes from the
/// newest connection's hello; `capabilities` is the newest hello's bag with
/// `browserExec` replaced by the per-client aggregate — a client is
/// `browserExec`-eligible when **any** of its live connections advertises it,
/// so a later auxiliary socket without the capability never masks an earlier
/// eligible connection (#1756 review). `host` (flattened: `hostname` /
/// `prettyHostname` / `deviceKind`, each presence-detected) is the newest
/// hello's device identification. `transports` carries the wire spelling
/// (`"uds"` / `"wss"`) of each live connection, oldest first; `connected_at`
/// is the ISO-8601 registration time of the oldest live connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReverseLiveClient {
    pub client_id: ClientId,
    /// Admission-bound identity. Absent only on legacy/internal registry adapters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal_id: Option<crate::PrincipalId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_role: Option<crate::HostRole>,
    #[serde(default)]
    pub login: Option<String>,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub avatar_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<crate::PrincipalIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub capabilities: serde_json::Value,
    #[serde(flatten)]
    pub host: ClientHostInfo,
    pub connections: usize,
    pub transports: Vec<String>,
    pub connected_at: String,
}

/// One live hello'd connection in a [`ReverseConnectionSnapshot`].
/// `connection_id` is the registry's arrival sequence (the number a
/// `browser.exec` timeout error names); `transport` is the wire spelling
/// (`"uds"` / `"wss"`); `can_host_browser` is whether a `browser.exec` of
/// the snapshot's workspace may be routed to it (`browserExec` advertised,
/// browser-hosting authority, and administrator-only for Chief) — the same
/// predicate `dispatch` selects on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReverseConnectionInfo {
    pub connection_id: u64,
    pub transport: String,
    pub connected_at: String,
    pub can_host_browser: bool,
    #[serde(default)]
    pub can_host_desktop: bool,
}

/// One logical client in a [`ReverseConnectionSnapshot`]: its live hello'd
/// connections, oldest first. `name` and `host` come from the newest hello
/// (as for [`ReverseLiveClient`]); `can_host_browser` / `can_host_desktop`
/// are true when any connection can.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReverseClientConnections {
    pub client_id: ClientId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, flatten)]
    pub host: ClientHostInfo,
    pub can_host_browser: bool,
    #[serde(default)]
    pub can_host_desktop: bool,
    pub connections: Vec<ReverseConnectionInfo>,
}

/// Where one [`ReverseTarget`] would be delivered right now. On success
/// `connection_id` names the receiving connection and `name` is the
/// client's listed (newest-hello) name; otherwise `connection_id` is `None`
/// and `error` carries the [`ReverseDispatchError`] text (`client_id` /
/// `name` still name a pinned or tab-host client that is offline; the
/// service layer rewords it as `browser.exec` would).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReverseRoute {
    pub client_id: Option<ClientId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub connection_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl ReverseRoute {
    /// The route of a target that resolved to no connection.
    #[must_use]
    pub fn failed(error: &ReverseDispatchError) -> Self {
        let (client_id, name) = match error {
            ReverseDispatchError::ClientOffline {
                client_id, name, ..
            } => (Some(client_id.clone()), name.clone()),
            _ => (None, None),
        };
        Self {
            client_id,
            name,
            connection_id: None,
            error: Some(error.to_string()),
        }
    }
}

/// Read-only view of the live connections behind each client plus the
/// route of each requested target, taken under one registry lock so the
/// two agree ([`AgentReverseDispatch::connection_snapshot`], the source of
/// `ws.browser.clients()`). Clients are in first-connection order; `routes`
/// follows the order of the requested targets.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReverseConnectionSnapshot {
    pub clients: Vec<ReverseClientConnections>,
    pub routes: Vec<ReverseRoute>,
}

/// Agent-initiated daemon→client reverse-RPC seam (REV-1/REV-2, PROTOCOL
/// §5.14/§12.4).
///
/// Provides the target-selection decision the service layer needs when an
/// agent (not a per-connection client) triggers a reverse intent (currently
/// `browser.exec`). The concrete implementation lives in `intent-transport`
/// (a shared registry of live `ReverseChannel`s that learns each connection's
/// logical `clientId` and `capabilities` from `client.hello`);
/// `intent-services` holds it as `Arc<dyn AgentReverseDispatch>` so the crate
/// graph stays acyclic (§3.2).
///
/// Semantics: `dispatch` resolves `target` (see [`ReverseTarget`]) and returns
/// the same JSON `Value` the connected client echoed back verbatim, or a
/// [`ReverseDispatchError`] describing why the request could not be
/// delivered. `is_connected` is a cheap synchronous probe that lets the
/// service surface a friendlier error before it composes the forward params.
pub trait AgentReverseDispatch: Send + Sync {
    /// Eligible authenticated desktop connections for an unassigned workspace.
    /// Each candidate remains bound to its execution incarnation.
    fn desktop_candidates(
        &self,
        principal: &crate::PrincipalId,
    ) -> Vec<crate::desktop::DesktopConnection> {
        self.desktop_resolve(&ReverseTarget::Default, principal)
            .into_iter()
            .collect()
    }
    /// Changes to admitted execution connections; consumers re-resolve authority.
    fn desktop_changes(&self) -> Option<std::sync::Arc<tokio::sync::Notify>> {
        None
    }

    /// Resolve the browser primary first, then require desktop capability and
    /// the exact authenticated principal. Never fall back to another device.
    ///
    /// # Errors
    /// Returns offline, unsupported or forbidden for an ineligible primary.
    fn desktop_resolve(
        &self,
        _target: &ReverseTarget,
        _principal: &crate::PrincipalId,
    ) -> crate::desktop::DesktopResult<crate::desktop::DesktopConnection> {
        Err(crate::desktop::DesktopError::new(
            "desktop-unsupported",
            "Desktop control is unavailable",
        ))
    }

    /// Dispatch only to this exact incarnation; reconnect never replays work.
    fn desktop_dispatch(
        &self,
        _connection: crate::desktop::DesktopConnection,
        _params: serde_json::Value,
    ) -> BoxFuture<'_, crate::desktop::DesktopResult<serde_json::Value>> {
        Box::pin(async {
            Err(crate::desktop::DesktopError::new(
                "desktop-offline",
                "Desktop connection is unavailable",
            ))
        })
    }

    /// Whether at least one eligible client is currently connected (i.e. a
    /// [`ReverseTarget::Default`] dispatch would find a target).
    fn is_connected(&self) -> bool;

    /// Resolve `target` without dispatching — the probe behind
    /// `workspace.getBrowserClient`. Same rules and errors as `dispatch`.
    /// The default reports nothing connected.
    ///
    /// # Errors
    ///
    /// `NoClient` when `Default` finds no eligible connection; `ClientOffline`
    /// when the named client has no live eligible connection.
    fn resolve(
        &self,
        target: &ReverseTarget,
    ) -> std::result::Result<ResolvedClient, ReverseDispatchError> {
        match target {
            ReverseTarget::Default | ReverseTarget::Preferred(_) => {
                Err(ReverseDispatchError::NoClient)
            }
            ReverseTarget::Client(client_id) | ReverseTarget::Pinned(client_id) => {
                Err(ReverseDispatchError::ClientOffline {
                    client_id: client_id.clone(),
                    name: None,
                    pinned: matches!(target, ReverseTarget::Pinned(_)),
                })
            }
        }
    }

    /// Resolve native navigation without widening automation eligibility.
    /// Defaults prefer automation-capable clients; pins never fall back.
    ///
    /// # Errors
    /// Returns the same offline errors as `resolve`.
    fn resolve_navigation(
        &self,
        target: &ReverseTarget,
        _workspace_id: &WorkspaceId,
    ) -> std::result::Result<ResolvedClient, ReverseDispatchError> {
        self.resolve(target)
    }

    /// Live hello'd connections grouped by `clientId` (the `client.list`
    /// projection). The default reports no clients.
    fn live_clients(&self) -> Vec<ReverseLiveClient> {
        Vec::new()
    }

    /// Whether `client_id` is live or about to be: a hello'd connection, or a
    /// `client.hello` in flight that has not bound yet. The superseded-id tab
    /// rehome (intent-hq/intent#8045) never moves such a host. The default
    /// consults [`Self::live_clients`] only.
    fn client_active(&self, client_id: &ClientId) -> bool {
        self.live_clients()
            .iter()
            .any(|client| &client.client_id == client_id)
    }

    /// Every live hello'd connection grouped by client, plus where each of
    /// `targets` would be delivered for a `browser.exec` scoped to
    /// `workspace_id` (Chief selects administrator connections only, as in
    /// `dispatch`). Read-only: nothing is sent to any client. The default
    /// lists no clients and reports each target through [`Self::resolve`]
    /// (no connection id).
    fn connection_snapshot(
        &self,
        workspace_id: &crate::ids::WorkspaceId,
        targets: &[ReverseTarget],
    ) -> ReverseConnectionSnapshot {
        let _ = workspace_id;
        ReverseConnectionSnapshot {
            clients: Vec::new(),
            routes: targets
                .iter()
                .map(|target| match self.resolve(target) {
                    Ok(resolved) => ReverseRoute {
                        client_id: Some(resolved.client_id),
                        name: resolved.name,
                        connection_id: None,
                        error: None,
                    },
                    Err(error) => ReverseRoute::failed(&error),
                })
                .collect(),
        }
    }

    /// All hello'd devices, including guests that cannot host a browser.
    /// Services apply current person/role projection and caller visibility.
    fn authenticated_clients(&self) -> Vec<ReverseLiveClient> {
        self.live_clients()
    }

    /// Queue full device updates after a durable person/role mutation.
    fn client_profile_changed(&self, _principal: &crate::PrincipalId) {}

    /// Remove the revoked person's devices before allowing fresh admission.
    fn client_principal_removed(&self, _principal: &crate::PrincipalId) {}

    /// Dispatch a reverse JSON-RPC request to the client `target` resolves to
    /// and await its response.
    fn dispatch<'a>(
        &'a self,
        method: &'a str,
        params: serde_json::Value,
        target: ReverseTarget,
    ) -> BoxFuture<'a, std::result::Result<serde_json::Value, ReverseDispatchError>>;
}

/// Minimal event structure for `WorkspaceApi::publish_event` (used by bindings
/// that don't import `intent_store::NewEvent`).
#[derive(Debug, Clone)]
pub struct PublishEvent {
    pub workspace_id: crate::ids::WorkspaceId,
    pub event_type: String,
    pub data: serde_json::Value,
}
