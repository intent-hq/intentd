//! Typed domain errors that map to JSON-RPC error codes (§11.1, PROTOCOL §9).
//!
//! Kept small but principled: `InvalidParams` and `NotFound` both surface as
//! `-32602` (per PROTOCOL §9 "not found" lookups are invalid-params), while
//! `Internal` is `-32603`. Higher layers translate these into JSON-RPC error
//! objects via [`Error::code`].

/// Domain error type for intentd.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Safe member recovery for a classified execution authorization error.
    /// The source preserves the owner's established error contract internally.
    #[error("{}", authorization.message())]
    ExecutionAuthorization {
        source: Box<Error>,
        authorization: Box<crate::execution::ExecutionAuthorizationFailure>,
    },
    /// The verified account or selection changed during collaboration sign-in.
    #[error("collaboration identity does not match the selected account")]
    IdentityMismatch,
    /// Explicit selection cannot merge independently admitted people.
    #[error("collaboration identity is already bound to another principal")]
    IdentityInUse,
    /// Workspace access is inherited from active host membership.
    #[error("workspace access is inherited; change host membership instead")]
    HostMembershipRequired,
    /// A required parameter was missing or malformed.
    #[error("invalid params: {0}")]
    InvalidParams(String),

    /// A requested entity does not exist.
    #[error("not found: {0}")]
    NotFound(String),

    /// The workspace is retired (§5.1 `workspace.retire`): its checkout
    /// folder was deleted, so a call that needs disk state (file write,
    /// script start, terminal, git ops, commit) is refused. Surfaces as
    /// `-32602` with machine-readable
    /// `error.data = { code: "workspace-retired", workspaceId }`.
    #[error("workspace {workspace_id} is retired; its folder on disk was deleted")]
    WorkspaceRetired { workspace_id: String },

    /// `workspace.retire` on a workspace whose folder is not a daemon-owned
    /// git worktree (§5.1): a `cow` / `direct` checkout (the folder IS the
    /// repository, so deleting it loses the branch), a `skipIsolation`
    /// workspace (the folder is the user's repository), a remote workspace,
    /// or one without a checkout. Nothing is changed. Surfaces as `-32602`
    /// with `error.data = { code: "retire-unsupported", checkoutMode? }`.
    /// A plain-folder workspace (`plain_folder: true`, §5.1 "Plain-folder
    /// workspaces") adds `plainFolder: true` and the message
    /// `workspace.retire is not available in plain-folder workspaces`.
    /// Kept small (no owned reason string) so [`Error`] does not grow.
    #[error("{}", retire_unsupported_message(workspace_id, *plain_folder))]
    RetireUnsupported {
        workspace_id: String,
        checkout_mode: Option<crate::model::CheckoutMode>,
        plain_folder: bool,
    },

    /// `workspace.retire` of a standalone `cow` / `direct` checkout refused
    /// for now (§5.1 "Retired workspaces"): its folder holds work no remote
    /// has, or a remote agent's machine has not confirmed its final stop.
    /// Nothing is removed. Surfaces as `-32602` with `error.data = { code:
    /// "retire-refused", reason, ... }` ([`RetireRefusal`]).
    #[error("{0}")]
    RetireRefused(Box<RetireRefusal>),

    /// An operation that needs git or a forge, called for a plain-folder
    /// workspace (§5.1 "Plain-folder workspaces"), e.g. `git.push`.
    /// Nothing is changed. Surfaces as `-32602` with `error.data = { code:
    /// "plain-folder-unsupported", operation }`.
    #[error("{operation} is not available in plain-folder workspaces")]
    PlainFolderUnsupported { operation: &'static str },

    /// `workspace.create { parentWorkspaceId }` named no workspace the
    /// caller can see (§5.1 "Workspace lineage"): unknown, deleted, the
    /// Assistant workspace, or a workspace the caller is not a member of.
    /// Raised before any side effect. Surfaces as `-32602` with
    /// `error.data = { code: "parent-workspace-not-found", parentWorkspaceId }`.
    #[error("invalid params: parent workspace {parent_workspace_id} not found")]
    ParentWorkspaceNotFound { parent_workspace_id: String },

    /// `agent.delegate` asked for `isolation: "cow"`: per-agent `CoW`
    /// sandboxes are retired (protocol 16, `methods/nodes.md` "Errors and
    /// retirement gates"). Raised before any side effect. Surfaces as
    /// `-32602` with `error.data = { code: "isolation-removed" }`.
    #[error("invalid params: isolation \"cow\" was removed; per-agent copy-on-write sandboxes are retired and agents that are not placed on a remote machine work in the workspace checkout")]
    IsolationRemoved,

    /// `isolated: true` came with an option that asks for a shared checkout
    /// (`isolation`, `placement.target: "local"`, a shared
    /// `placement.checkout`; nodes.md "Isolated sub-agents"). Raised before
    /// any side effect. Surfaces as `-32602` with `error.data = { code:
    /// "isolated-conflict" }`.
    #[error("invalid params: isolated: true cannot be combined with {0}: an isolated agent always gets its own checkout")]
    IsolatedConflict(&'static str),

    /// A `workspace.create { plainFolder: true }` request-shape rejection
    /// (§5.1 "Plain-folder workspaces"): a git-only option, a pr-kind
    /// context link, or a missing `repositoryPath`. Same `-32602` and message
    /// shape as [`Error::InvalidParams`], plus the documented
    /// `error.data = { code: "invalid-params" }`.
    #[error("invalid params: {0}")]
    PlainFolderInvalidParams(String),

    /// `workspace.create { plainFolder: true }` named a path that cannot hold
    /// a plain folder (§5.1). Raised before any side effect. Surfaces as
    /// `-32602` with `error.data = { code: "plain-folder-path-rejected",
    /// reason, path, repositoryRoot? }`. Boxed to keep [`Error`] small.
    #[error("{}", .0.message())]
    PlainFolderPathRejected(Box<PlainFolderPathRejection>),

    /// A §5.56 secret-request call failed for a typed reason
    /// (`secret-request-unknown`, `invalid-params`, `secret-unavailable`).
    /// Surfaces as `-32602` with `error.data = { code }`. The message names
    /// the request or secret only — it never carries a secret value.
    #[error("{message}")]
    SecretRequest { code: &'static str, message: String },

    /// `agent.compact` refused the compaction (§5.5 "Resume cost"):
    /// `no_compact_command` or `agent_busy`. Surfaces as `-32602` with
    /// `error.data = { code }`.
    #[error("invalid params: {message}")]
    AgentCompact { code: &'static str, message: String },

    /// `priority: "steer"` reached a busy agent whose live provider session
    /// cannot take a steer (PROTOCOL §5.5 "Steering a running turn").
    /// Surfaces as `-32602` with `error.data = { code: "steer-unsupported",
    /// agentId }`. Nothing was persisted or queued.
    #[error(
        "agent {agent_id} cannot be steered: its provider does not support steering a running turn"
    )]
    SteerUnsupported { agent_id: String },

    /// A conversation goal call (`agent.setGoal`, a `/goal` command) failed
    /// for a documented reason (PROTOCOL §5.5 "Conversation goal").
    /// Surfaces as `-32602` with the exact contract message and
    /// [`crate::conversation_goal::GoalError::data`]. Nothing was changed.
    #[error("{}", .0.message())]
    ConversationGoal(crate::conversation_goal::GoalError),

    /// libgit2 classified an authentication failure. Legacy wire rendering
    /// matches Internal; shared execution may attach safe recovery.
    #[error("internal error: {0}")]
    GitAuthorization(String),

    /// An unexpected internal failure (I/O, persistence, serialization).
    #[error("internal error: {0}")]
    Internal(String),

    /// A file operation's path does not exist: a file, or a `folder` for a
    /// listing. Surfaces like `Internal` (`-32603`, message "Internal
    /// error", the Display as `data`), the file-op convention, but reads as
    /// what it is. The Display ends with the OS error, as the plain OS text
    /// did: desktop apps recognize a missing path by that suffix.
    #[error("{} not found: {path} (os error {os_error})", if *folder { "folder" } else { "file" })]
    PathNotFound {
        path: String,
        folder: bool,
        os_error: i32,
    },

    /// The daemon is shutting down, so the operation was refused or cut off.
    /// Nothing about the request was wrong: the same call can succeed after
    /// the daemon restarts. Renders like `Internal` and surfaces as `-32603`;
    /// daemon-owned runs (hooks) see it through [`crate::shutdown`].
    #[error("internal error: daemon shutting down")]
    ShuttingDown,

    /// A conditional write lost an optimistic-concurrency check: the entity's
    /// current `rev` did not match the supplied `expectedVersion`. Carries the
    /// current entity so the client can reconcile (PROTOCOL §4, §5.6 — surfaced
    /// as `-32005` with `error.data.current`).
    #[error("conflict: version mismatch")]
    Conflict { current: serde_json::Value },

    /// A requested operation is not supported on this platform or configuration.
    #[error("unsupported: {0}")]
    Unsupported(String),

    /// Invalid input provided to an operation (e.g., file already exists, path doesn't exist).
    #[error("invalid input: {0}")]
    InvalidInput(String),

    /// A workspace base ref could not be resolved during checkout
    /// provisioning. Surfaces as `-32602` with the same human message as the
    /// plain `InvalidParams` shape plus machine-readable
    /// `error.data = { code: "base-ref-unresolvable", baseRef }` so clients
    /// stop matching on prose (monorepo#761).
    #[error("invalid params: cannot resolve base ref '{base_ref}'")]
    BaseRefUnresolvable { base_ref: String },

    /// A guarded whole-content note write (`note.setContent` / the content
    /// arm of `note.update` carrying `baseContentBytes`) whose base size does
    /// not match the base the daemon resolved, or whose base is unknown
    /// (`resolved_base_bytes: None`). Nothing is written. Surfaces as
    /// `-32602` with `error.data = { code: "content-base-mismatch",
    /// baseContentBytes, resolvedBaseBytes }` (protocol "Truncated note reads").
    #[error("Content base does not match the stored note; re-read the full note and retry.")]
    ContentBaseMismatch {
        base_content_bytes: u64,
        resolved_base_bytes: Option<u64>,
    },

    /// No node can run the requested agent placement. Surfaces as `-32602`
    /// with [`crate::placement::PlacementUnavailable::message`] and the
    /// documented `error.data = { code: "placement-unavailable", requested,
    /// reason, availablePlatforms, supportedPlatforms, availableOs,
    /// retryable, observedAt }`. The text form carries the data too, for MCP.
    #[error("{0}")]
    PlacementUnavailable(Box<crate::placement::PlacementUnavailable>),

    /// No exposed machine offers the requested model. Surfaces as `-32602`
    /// with [`crate::machines::ModelUnavailable::message`] and `error.data =
    /// { code: "model-unavailable", provider, model, machines, retryable }`.
    #[error("{0}")]
    ModelUnavailable(Box<crate::machines::ModelUnavailable>),

    /// A backend and a machine share no node-link protocol version.
    /// Surfaces as `-32602` with
    /// [`crate::machines::MachineUpdateRequired::message`] and `error.data =
    /// { code: "machine-update-required", machineVersion, backendVersion,
    /// update }`.
    #[error("{0}")]
    MachineUpdateRequired(Box<crate::machines::MachineUpdateRequired>),

    /// The daemon runs in node mode (`intentd serve --node` or
    /// `daemon.mode = "node"`): its own orchestration is off, so a method
    /// outside the node-mode list, or a front door that would start local
    /// work, is refused. Surfaces as `-32003` with `error.data = { code:
    /// "node-mode", detail }`, the same envelope the transport's node-mode
    /// gate emits.
    #[error("not available in node mode: {0}")]
    NodeMode(String),

    /// The daemon runs as an orchestrator (`intentd serve --orchestrator`
    /// or `daemon.mode = "orchestrator"`): it never starts a provider
    /// process itself, so local work (a local placement, a local agent's
    /// start, a test prompt, a session import) is refused. Surfaces as
    /// `-32003` with `error.data = { code: "orchestrator-mode", detail }`.
    #[error("not available on an orchestrator: {0}")]
    OrchestratorMode(String),

    /// A cloud tenant ([`crate::TenantKind::Cloud`]) refuses a path the
    /// Intent cloud manages instead of this server: membership and invites
    /// (the account API), pairing and server tokens, and work that would run
    /// a process or read host paths on the server (it runs on a machine).
    /// Surfaces as `-32003` with `error.data = { code: "cloud-managed",
    /// detail }`. Raised before any side effect.
    #[error("managed by Intent cloud: {0}")]
    CloudManaged(String),

    /// A tenant object-storage write would take stored bytes over the tenant's
    /// quota (PROTOCOL §9 "Tenant object storage errors"). Surfaces as `-32602`
    /// with `error.data = { code: "storage-quota", limit: "bytes", current, max }`.
    #[error("storage quota exceeded ({current} / {max} bytes)")]
    StorageQuota { current: u64, max: u64 },

    /// The server's upload staging budget is full (PROTOCOL §9 "Tenant object
    /// storage errors"). Surfaces as `-32603` with
    /// `error.data = { code: "storage-busy", retryable: true }`.
    #[error("storage staging busy: {0}")]
    StorageBusy(String),

    /// Tenant object storage is unreachable or returned a transient failure
    /// (PROTOCOL §9 "Tenant object storage errors"). Surfaces as `-32603` with
    /// `error.data = { code: "storage-unavailable", retryable: true }`.
    #[error("object storage unavailable: {0}")]
    StorageUnavailable(String),

    /// `workspace.create` on an orchestrator named a local folder source
    /// (`plainFolder`, `isNewRepo`, or a new local `repositoryPath`;
    /// workspace.md "Local folders on an orchestrator"). Surfaces as
    /// `-32003` with this exact message and `error.data = { code:
    /// "orchestrator-mode" }`. Raised before any side effect.
    #[error("New workspaces on an orchestrator use a GitHub or GitLab repository")]
    OrchestratorLocalFolder,

    /// `github.repos.create` named a repository the owner already has
    /// (§5.27 "Creating repositories"). Surfaces as `-32602` with
    /// `error.data = { code: "repo-name-taken" }`.
    #[error("repository name already exists: {0}")]
    RepoNameTaken(String),

    /// A named provider profile request failed (PROTOCOL §5.54). `data`
    /// carries the machine-readable discriminator (`data.code`, e.g.
    /// `invalid-params` + `fieldErrors`, `provider-profile-in-use` + `inUse`,
    /// `provider-profile-not-found`, `provider-profiles-unreadable`) and is
    /// passed through verbatim as `error.data`. `internal` selects `-32603`
    /// (an unreadable profile file); otherwise `-32602`. Neither `message`
    /// nor `data` ever carries an environment value.
    #[error("{}", .0.message)]
    ProviderProfile(Box<ProviderProfileFailure>),

    /// A `remoteMachines.*` request about an exposed machine failed
    /// (`machine-unreachable` with the routes tried, `machine-revoked`,
    /// `machine-in-use`), or `workspace.create`'s placed initial agent could
    /// not start after the workspace committed (`launch-failed`). `data`
    /// (`data.code` plus details) is passed through verbatim as
    /// `error.data`; `internal` selects `-32603`, otherwise `-32602`.
    /// Neither carries the executor token.
    #[error("{}", .0.message)]
    RemoteMachine(Box<ProviderProfileFailure>),

    /// A request that needs the user's explicit confirmation before it runs
    /// (e.g. `unsloth-model-switch-confirmation-required`). Always `-32602`;
    /// `data` (`data.code` plus details) is passed through verbatim as
    /// `error.data`.
    #[error("{}", .0.message)]
    ConfirmationRequired(Box<ProviderProfileFailure>),

    /// A `workspace.create` clone/provisioning step failed.
    /// Carries a machine-readable category plus a sanitized human-readable
    /// detail (git stderr tail with credentials redacted) so clients can show
    /// the underlying cause instead of a bare "Internal error" and key
    /// behavior off `error.data.code` (monorepo#825/#826). User-fixable
    /// categories (`PathInvalid`, `DestinationExistsNonEmpty`) surface as
    /// `-32602`; environmental ones (`AuthRequired`, `AskpassMissing`,
    /// `RepoNotFound`, `AccessDenied`, `Network`, `Other`) as `-32603` with
    /// the detail preserved in the message.
    #[error("workspace.create clone failed ({}): {detail}", category.as_str())]
    CloneFailed {
        category: CloneErrorCategory,
        detail: String,
    },

    /// A local-repo `workspace.create` could not refresh its base branch
    /// (`git fetch <remote> <base>` before the worktree / `CoW` checkout; PROTOCOL
    /// §9.2). Surfaces as `-32603` with a readable `message` and
    /// `error.data = { code: "base-refresh-failed", category, detail, baseRef,
    /// remote }`. `detail` is git's (bounded, credential-redacted) output.
    /// Distinct from [`Error::CloneFailed`]: its classifier is fetch-specific.
    #[error("{}", .0.message())]
    BaseRefreshFailed(Box<BaseRefreshFailure>),

    /// The `voice.transcribe` provider API key is missing. Surfaces as
    /// `-32603` with the same "Internal error" message as the plain
    /// `Internal` shape plus machine-readable
    /// `error.data = { code: "voice-no-api-key", detail }` so clients stop
    /// matching on prose (monorepo#1448). `detail` carries the descriptive
    /// text unchanged from the pre-structured shape.
    #[error("internal error: {detail}")]
    VoiceNotConfigured { detail: String },

    /// The selected local Whisper model is not downloaded. Surfaces like
    /// [`Error::VoiceNotConfigured`] (`-32603`, "Internal error") with
    /// `error.data = { code: "voice-whisper-model-missing", detail }`, so
    /// clients offer the model download instead of a key prompt.
    #[error("internal error: {detail}")]
    VoiceModelMissing { detail: String },

    /// A `git.showFile` path resolves to a non-blob tree entry (a `160000`
    /// gitlink / submodule pin, or a `040000` tree), so there is no file
    /// content to return. Surfaces as `-32602` with machine-readable
    /// `error.data = { code: "not-a-file", path, mode }` so clients can route
    /// gitlink entries to a dedicated presentation instead of matching on an
    /// opaque "Internal error" (monorepo#1739). `mode` is the octal tree-entry
    /// mode string (e.g. `"160000"`).
    #[error("invalid params: path is not a file at this ref: {path} (mode {mode})")]
    NotAFile { path: String, mode: String },

    /// The TCP (WSS) listener is not running, so `pairing.getInfo` has no
    /// port to embed in the pairing payload. Surfaces as `-32603` with the
    /// same human message as the previous `Unsupported` shape plus
    /// machine-readable `error.data = { code: "listener-down" }` so
    /// `intentd pair` stops matching on prose (monorepo#1822).
    #[error(
        "unsupported: TCP listener is not running — ensure the WSS listener is enabled \
         (server.wsApi.enabled) and started successfully (check daemon logs for bind \
         errors, e.g. port already in use) before pairing"
    )]
    ListenerDown,

    /// The tunnel is not running, so `workspace.invite.create` has no `tc`
    /// address to embed in the (tunnel-only) invite link. Surfaces as
    /// `-32603` with machine-readable `error.data = { code: "tunnel-down" }`
    /// so clients route it without matching on prose. Distinct from
    /// [`Error::ListenerDown`]: the WSS listener IS up here.
    #[error(
        "tunnel is not running — invite links are tunnel-only; enable the tunnel \
         (server.tunnel.enabled) and wait for it to come up before inviting"
    )]
    TunnelDown,

    /// A `repo.warmCache` request was rejected because an opportunistic warm
    /// is already in flight (global single-flight — at most one warm
    /// daemon-wide). Surfaces as `-32603` with machine-readable
    /// `error.data = { code: "warm-in-flight", owner, repo }` naming the repo
    /// currently being warmed, so clients key off `error.data.code` instead
    /// of prose. Deliberately not queued: the caller fires and forgets.
    #[error("repo cache warm already in flight for {owner}/{repo}")]
    WarmInFlight { owner: String, repo: String },

    /// An `agent.completeOnce` call gave up waiting for a slot in the
    /// daemon-wide ephemeral-adapter bound (`agents.maxConcurrentAdapters`):
    /// the daemon was already running its full complement of adapter chains
    /// and the caller's own `timeoutMs` elapsed while queued. Surfaces as
    /// `-32603` with machine-readable
    /// `error.data = { code: "adapter-busy", provider, waitedMs, limit }` so a
    /// client can distinguish "the daemon is saturated, retry later" from "the
    /// model was slow" without matching on prose (monorepo#2062). Nothing was
    /// spawned and no model was asked, so a retry is always safe.
    #[error(
        "no free adapter slot for {provider} after {waited_ms}ms \
         (agents.maxConcurrentAdapters = {limit})"
    )]
    AdapterBusy {
        provider: String,
        waited_ms: u64,
        limit: u32,
    },

    /// `sourceControl.connect { method: "device" }` against a forge host that
    /// cannot run an OAuth device grant: no client id resolves for it, or the
    /// instance rejected the grant (GitLab < 17.1 / application not enabled
    /// for it). Surfaces as `-32603` with machine-readable
    /// `error.data = { code: "device-grant-unsupported", provider, host }` —
    /// the FE keys its PAT fallback on this code (PROTOCOL §5.27).
    #[error("device grant unsupported on {provider} host {host}")]
    DeviceGrantUnsupported { provider: String, host: String },

    /// The forge rejected a source-control credential: a PAT offered to
    /// `sourceControl.connect { method: "pat" }` that fails the host's user
    /// probe (nothing is stored), or a stored/env credential the host rejects
    /// on `sourceControl.getUser`. Surfaces as `-32603` with machine-readable
    /// `error.data = { code: "source-control-unauthorized", provider, host }`.
    /// A merely *absent* credential is not an error (PROTOCOL §5.27).
    #[error("{provider} host {host} rejected the credential")]
    SourceControlUnauthorized { provider: String, host: String },

    /// The source-control forge rate-limited a request (REST 403/429 with an
    /// exhausted quota). Distinct from `Internal` so background sweeps can
    /// detect the class and pause globally until the quota window resets, and
    /// so logs stop misreporting quota exhaustion as
    /// "source control auth error" (monorepo#2961). Surfaces as `-32603`.
    #[error("source control rate limited: {0}")]
    RateLimited(String),

    /// A `linear.*` integration call failed for a typed reason (PROTOCOL
    /// §5.28, §9): missing credentials (`not-configured`), Linear rate limit
    /// (`rate-limited`), or rejected credentials (`unauthorized`). Surfaces as
    /// `-32603` with the descriptive message and `error.data = { code }`.
    #[error("{message}")]
    Linear {
        kind: LinearErrorKind,
        message: String,
    },

    /// The store could not start the operation in time: a Postgres writer
    /// waited longer than its budget for its tenant's writer lock (another
    /// writer of the same tenant held it), or no pool connection came free.
    /// This store call wrote nothing, so it may be retried later; a service
    /// operation that made several store calls may have committed earlier
    /// ones. Distinct from `Internal` so callers can tell saturation from a
    /// failure. Surfaces as `-32603`.
    #[error("store busy: {0}")]
    StoreBusy(String),

    /// The Postgres schema's applied migrations are not exactly the ones
    /// this build embeds: not migrated yet, part-way, changed after they were
    /// applied, or newer than this build. The store refused to open before
    /// it wrote anything; serving daemons never migrate (a separate migrate
    /// job does). Boxed to keep [`Error`] small. Surfaces as `-32603`.
    #[error("{0}")]
    SchemaMismatch(Box<SchemaMismatch>),

    /// This process does not own the Postgres tenant: another process holds
    /// its lease, or took it over since this process claimed it (the
    /// tenant's epoch moved on). The write was rolled back and changed
    /// nothing; the process must stop serving the tenant. Surfaces as
    /// `-32603`.
    #[error("not the tenant owner: {0}")]
    NotOwner(String),

    /// The Postgres tenant is closing or closed (its `tenant_writer` state
    /// is not `open`): it is being stopped, retired or migrated, so every
    /// write is refused, whichever process holds its lease. The write was
    /// rolled back and changed nothing; it may succeed once the tenant is
    /// open again. Surfaces as `-32603`.
    #[error("tenant closed: {0}")]
    TenantClosed(String),

    /// A write guarded by a store lease (`Store::acquire_lease`) found the
    /// lease no longer held: it expired by the database clock, another
    /// holder took it, or it was released. The write was rolled back; the
    /// work that held the lease must stop. Unlike [`Self::NotOwner`] it
    /// says nothing about the tenant. Surfaces as `-32603`.
    #[error("lease lost: {0}")]
    LeaseLost(String),

    /// A request forwarded to an agent's provider adapter failed (JSON-RPC
    /// error, timeout, or the connection ended before or during the request),
    /// e.g. `agent.workers.stop` (PROTOCOL §5.5b). Surfaces as `-32603` with
    /// `data.code: "provider-error"`.
    #[error("provider request failed: {0}")]
    ProviderRequest(String),

    /// The bound caller lacks the capability for this operation (multiplayer
    /// w3 capability matrix: an Owner-only or administrator-only method
    /// invoked by a collaborator). Surfaces as `-32003 Forbidden` — the same
    /// code the transport's default-deny allowlist uses — so a client cannot
    /// tell a service-layer refusal from a transport one. A non-member is
    /// answered with `NotFound`, never `Forbidden`, so membership itself is
    /// not disclosed.
    #[error("forbidden: {0}")]
    Forbidden(String),

    /// A typed Intent apps refusal (PROTOCOL §5.60 "Errors"): the code,
    /// message and `error.data` travel as given. Boxed to keep [`Error`]
    /// small.
    #[error("{0}")]
    App(Box<crate::apps::AppError>),

    /// A workspace-invite operation was refused for a reason the client must
    /// key off machine-readably (multiplayer w4): the invite is unknown /
    /// expired / revoked / already redeemed, the pinned GitHub login does not
    /// match the authorizing account, the owner has no GitHub identity to
    /// invite from, or the gist identity proof did not check out. Surfaces
    /// as `-32602` (`-32603` for the daemon-side conditions) with
    /// `error.data = { code: kind.as_str() }`.
    #[error("{}", .0.message())]
    Invite(InviteErrorKind),

    /// A guest-side identity-proof operation
    /// (`sourceControl.identityProof.create` / `.delete`, or the
    /// `github.identityProof.*` aliases) was refused for a reason the client
    /// must key off machine-readably: no token is stored for the provider,
    /// the stored token lacks the scope the proof needs, or the forge could
    /// not be reached. Surfaces as `-32603` with
    /// `error.data = { code: kind.as_str() }`.
    #[error("{}", .0.message())]
    IdentityProof(IdentityProofErrorKind),

    /// Host half of the identity proof: the forge at `host` will not serve
    /// the guest's proof to this daemon — anonymous reads are restricted on
    /// that instance and the host holds no credential for it (or the one it
    /// holds was refused) — so the claimed identity can be neither confirmed
    /// nor denied. Surfaces as `-32603` with
    /// `error.data = { code: "identity-unverifiable", host }` (protocol 10.8).
    #[error("cannot verify identity on {host}")]
    IdentityUnverifiable { host: String },
}

/// Machine-readable reason a `linear.*` integration call failed, surfaced
/// on the wire as `error.data.code` on `-32603` (PROTOCOL §5.28, §9).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinearErrorKind {
    /// No Linear API key is configured (`linear.token` / `LINEAR_API_KEY`).
    NotConfigured,
    /// Linear rate-limited the request (HTTP 429 or GraphQL `RATELIMITED`).
    RateLimited,
    /// Linear rejected the configured API key (HTTP 401/403 or GraphQL
    /// `AUTHENTICATION_ERROR`).
    Unauthorized,
}

impl LinearErrorKind {
    /// Stable wire identifier for this kind (`error.data.code`).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            LinearErrorKind::NotConfigured => "not-configured",
            LinearErrorKind::RateLimited => "rate-limited",
            LinearErrorKind::Unauthorized => "unauthorized",
        }
    }
}

/// Machine-readable reason an identity-proof operation was refused,
/// surfaced on the wire as `error.data.code`. The GitHub kinds are the
/// gist proof's original codes; the GitLab kinds are their snippet-proof
/// twins (protocol 10.8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityProofErrorKind {
    /// No GitHub token is stored (`github.connect` never completed, or the
    /// token was revoked / rejected by GitHub).
    NotConnected,
    /// The stored token lacks the `gist` OAuth scope; the user must
    /// re-authorize (`github.connect`) to grant it.
    ScopeMissing,
    /// GitHub could not be reached.
    Unreachable,
    /// No GitLab token is stored for the instance (`sourceControl.connect`
    /// never completed for it, the instance is not the bound one, or the
    /// token was revoked / rejected).
    GitlabNotConnected,
    /// The stored GitLab token lacks the `api` scope snippets need; the user
    /// must reconnect with a token that grants it.
    GitlabScopeMissing,
    /// The GitLab instance could not be reached.
    GitlabUnreachable,
}

impl IdentityProofErrorKind {
    /// Stable wire identifier for this kind (`error.data.code`).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            IdentityProofErrorKind::NotConnected => "github-not-connected",
            IdentityProofErrorKind::ScopeMissing => "github-scope-missing",
            IdentityProofErrorKind::Unreachable => "github-unreachable",
            IdentityProofErrorKind::GitlabNotConnected => "gitlab-not-connected",
            IdentityProofErrorKind::GitlabScopeMissing => "gitlab-scope-missing",
            IdentityProofErrorKind::GitlabUnreachable => "gitlab-unreachable",
        }
    }

    /// Human-readable message for this kind.
    #[must_use]
    pub fn message(self) -> &'static str {
        match self {
            IdentityProofErrorKind::NotConnected => {
                "internal error: GitHub is not connected — sign in (github.connect) before \
                 proving your identity"
            }
            IdentityProofErrorKind::ScopeMissing => {
                "internal error: the stored GitHub token lacks the `gist` scope — sign in again \
                 (github.connect) to grant it"
            }
            IdentityProofErrorKind::Unreachable => "internal error: GitHub could not be reached",
            IdentityProofErrorKind::GitlabNotConnected => {
                "internal error: GitLab is not connected for this host — sign in \
                 (sourceControl.connect) before proving your identity"
            }
            IdentityProofErrorKind::GitlabScopeMissing => {
                "internal error: the stored GitLab token lacks the `api` scope — reconnect \
                 (sourceControl.connect) with a token that grants it"
            }
            IdentityProofErrorKind::GitlabUnreachable => {
                "internal error: the GitLab instance could not be reached"
            }
        }
    }
}

/// Machine-readable reason an invite / join operation was refused, surfaced
/// on the wire as `error.data.code` (multiplayer w4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InviteErrorKind {
    /// No invite has this id, or the secret does not match it.
    NotFound,
    /// The invite's `expiresAt` has passed.
    Expired,
    /// The owner revoked the invite.
    Revoked,
    /// The invite was already redeemed (single use).
    Redeemed,
    /// The requested scope differs from the stored invitation.
    ScopeMismatch,
    /// The person was revoked after the proof challenge was issued.
    AccessRevoked,
    /// The invite is pinned to another forge account.
    PinMismatch,
    /// The pinned login does not name a GitHub account.
    PinUnknown,
    /// Sharing requires a connected owner forge: with neither GitHub nor
    /// GitLab connected on the host, no invite is minted and no open invite
    /// is redeemed (the code name predates GitLab identities).
    GithubIdentityRequired,
    /// The primary user's GitHub identity cannot change while other
    /// principals or open invites exist (reconnect guard).
    IdentityLocked,
    /// The host is throttling unauthenticated invite requests: the
    /// listener-wide start budget (a token bucket, so a burst of serial
    /// requests trips it with nothing in flight) or the outstanding-nonce
    /// cap is spent; retry later.
    FlowBusy,
    /// The workspace's guest cap (`sharing.maxGuestsPerWorkspace`) is spent
    /// by its collaborators plus open invites; no further invite is minted.
    GuestLimit,
    /// The workspace's collaborators already reach the guest cap; the join
    /// is refused and the invite stays open.
    WorkspaceFull,
    /// The `credential` an `invite.accept` presented is unknown to this host
    /// or was revoked; the guest must join through the gist identity proof.
    CredentialInvalid,
    /// The gist an `invite.prove` named does not prove the claimed login:
    /// unknown gist, another owner, no proof file or a first line that is
    /// not the nonce, a gist created before the nonce was issued, or a
    /// nonce this host never issued for the invite (or already consumed).
    ProofInvalid,
    /// The nonce an `invite.prove` presented was issued but its 10-minute
    /// lifetime passed; the guest must start over with `invite.challenge`.
    ProofExpired,
    /// GitHub could not be reached (or answered a server error) while
    /// verifying the proof gist; the nonce stays valid for a retry.
    GithubUnreachable,
    /// The proven (or credential-bound) GitHub account is the host owner's
    /// own — the primary principal. The owner cannot join its own host as a
    /// guest: no per-principal credential is ever minted for the primary
    /// row, and the invite stays open.
    OwnerSelfJoin,
    /// The workspace is archived: archiving detaches every guest and closes
    /// every open invite, so no invite is minted, no member is added and no
    /// join is committed against it until it is unarchived. Nothing was
    /// written.
    WorkspaceArchived,
}

impl InviteErrorKind {
    /// Stable wire identifier for this kind (`error.data.code`).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            InviteErrorKind::NotFound => "invite-not-found",
            InviteErrorKind::ScopeMismatch => "invite-scope-mismatch",
            InviteErrorKind::AccessRevoked => "access-revoked",
            InviteErrorKind::Expired => "invite-expired",
            InviteErrorKind::Revoked => "invite-revoked",
            InviteErrorKind::Redeemed => "invite-redeemed",
            InviteErrorKind::PinMismatch => "invite-pin-mismatch",
            InviteErrorKind::PinUnknown => "invite-pin-unknown",
            InviteErrorKind::GithubIdentityRequired => "github-identity-required",
            InviteErrorKind::IdentityLocked => "primary-identity-locked",
            InviteErrorKind::FlowBusy => "invite-flow-busy",
            InviteErrorKind::GuestLimit => "guest-limit",
            InviteErrorKind::WorkspaceFull => "workspace-full",
            InviteErrorKind::CredentialInvalid => "credential-invalid",
            InviteErrorKind::ProofInvalid => "proof-invalid",
            InviteErrorKind::ProofExpired => "proof-expired",
            InviteErrorKind::GithubUnreachable => "github-unreachable",
            InviteErrorKind::OwnerSelfJoin => "owner-self-join",
            InviteErrorKind::WorkspaceArchived => "workspace-archived",
        }
    }

    /// Human-readable message for this kind.
    #[must_use]
    pub fn message(self) -> &'static str {
        match self {
            InviteErrorKind::NotFound => "invalid params: invite not found",
            InviteErrorKind::ScopeMismatch => "invalid params: invitation scope does not match",
            InviteErrorKind::AccessRevoked => {
                "invalid params: access was revoked during proof; start a new join"
            }
            InviteErrorKind::Expired => "invalid params: invite has expired",
            InviteErrorKind::Revoked => "invalid params: invite was revoked",
            InviteErrorKind::Redeemed => "invalid params: invite was already redeemed",
            InviteErrorKind::PinMismatch => {
                "invalid params: this invite is pinned to a different GitHub account"
            }
            InviteErrorKind::PinUnknown => {
                "invalid params: pinLogin does not name a GitHub account"
            }
            InviteErrorKind::GithubIdentityRequired => {
                "unsupported: sharing requires the host owner's connected forge identity — \
                 connect GitHub (github.connect) or GitLab (sourceControl.connect) to create \
                 or redeem invites"
            }
            InviteErrorKind::IdentityLocked => {
                "unsupported: the primary GitHub identity cannot change while other \
                 principals or open invites exist"
            }
            InviteErrorKind::FlowBusy => {
                "internal error: the host is throttling invite requests; retry shortly"
            }
            InviteErrorKind::GuestLimit => {
                "invalid params: this workspace has reached its guest limit (collaborators \
                 plus open invites); revoke an invite or remove a member first"
            }
            InviteErrorKind::WorkspaceFull => {
                "invalid params: this workspace has reached its guest limit; ask the owner \
                 to make room"
            }
            InviteErrorKind::CredentialInvalid => {
                "invalid params: the credential is unknown to this host or was revoked; \
                 join through the GitHub identity proof instead"
            }
            InviteErrorKind::ProofInvalid => {
                "invalid params: the gist does not prove the claimed GitHub identity for \
                 this invite"
            }
            InviteErrorKind::ProofExpired => {
                "invalid params: the identity-proof nonce expired; request a new challenge"
            }
            InviteErrorKind::GithubUnreachable => {
                "internal error: GitHub could not be reached to verify the identity proof"
            }
            InviteErrorKind::OwnerSelfJoin => {
                "invalid params: this GitHub account owns the host; open it from your \
                 paired daemons instead of joining as a guest"
            }
            InviteErrorKind::WorkspaceArchived => {
                "invalid params: this workspace is archived; unarchive it before inviting \
                 or adding members"
            }
        }
    }

    /// JSON-RPC 2.0 numeric error code for this kind.
    #[must_use]
    pub fn code(self) -> i32 {
        match self {
            InviteErrorKind::NotFound
            | InviteErrorKind::ScopeMismatch
            | InviteErrorKind::AccessRevoked
            | InviteErrorKind::Expired
            | InviteErrorKind::Revoked
            | InviteErrorKind::Redeemed
            | InviteErrorKind::PinMismatch
            | InviteErrorKind::PinUnknown
            | InviteErrorKind::GuestLimit
            | InviteErrorKind::WorkspaceFull
            | InviteErrorKind::CredentialInvalid
            | InviteErrorKind::ProofInvalid
            | InviteErrorKind::ProofExpired
            | InviteErrorKind::OwnerSelfJoin
            | InviteErrorKind::WorkspaceArchived => -32602,
            InviteErrorKind::GithubIdentityRequired
            | InviteErrorKind::IdentityLocked
            | InviteErrorKind::FlowBusy
            | InviteErrorKind::GithubUnreachable => -32603,
        }
    }
}

/// Machine-readable category for a failed clone/provisioning step, surfaced
/// on the wire as `error.data.code` (PROTOCOL §9, monorepo#826).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloneErrorCategory {
    /// The clone destination path is missing, malformed, or not creatable.
    PathInvalid,
    /// The clone destination already exists (and is not an empty directory).
    DestinationExistsNonEmpty,
    /// The remote rejected the clone for lack of credentials.
    AuthRequired,
    /// The daemon's askpass helper script could not be executed (missing or
    /// unreachable — e.g. macOS quarantine relocating the app bundle). Looks
    /// like an auth failure in git's stderr, but the fix is local
    /// (monorepo#837).
    AskpassMissing,
    /// The remote reports the repository does not exist ("Repository not
    /// found", HTTP 404). With credential injection in play (monorepo#825),
    /// GitHub also answers 404 for private repositories the presented token
    /// cannot see.
    RepoNotFound,
    /// The remote refused access to an existing repository (HTTP 403,
    /// "access denied").
    AccessDenied,
    /// The remote could not be reached (DNS, connect, timeout).
    Network,
    /// Any other clone failure; the detail still carries the stderr tail.
    Other,
}

impl CloneErrorCategory {
    /// Stable wire identifier for this category (`error.data.code`).
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            CloneErrorCategory::PathInvalid => "path-invalid",
            CloneErrorCategory::DestinationExistsNonEmpty => "destination-exists-non-empty",
            CloneErrorCategory::AuthRequired => "auth-required",
            CloneErrorCategory::AskpassMissing => "askpass-missing",
            CloneErrorCategory::RepoNotFound => "repo-not-found",
            CloneErrorCategory::AccessDenied => "access-denied",
            CloneErrorCategory::Network => "network",
            CloneErrorCategory::Other => "clone-failed",
        }
    }
}

/// Why a workspace base refresh (`git fetch`) failed (PROTOCOL §9.2
/// `data.category`). Classified from the fetch's outcome and stderr.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BaseRefreshErrorCategory {
    /// The daemon killed the fetch at its wall-clock bound.
    Timeout,
    /// "Host key verification failed": the SSH host is not trusted yet.
    SshHostKey,
    /// No usable credential (SSH key / agent, HTTPS credential).
    AuthRequired,
    /// The remote host could not be reached (DNS, connect, route).
    Network,
    /// The remote repository or path does not exist.
    RepoNotFound,
    /// The remote refused access to an existing repository (HTTP 403).
    AccessDenied,
    /// Anything else; `detail` still carries git's message.
    Other,
}

impl BaseRefreshErrorCategory {
    /// Stable wire identifier (`error.data.category`).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::SshHostKey => "ssh-host-key",
            Self::AuthRequired => "auth-required",
            Self::Network => "network",
            Self::RepoNotFound => "repo-not-found",
            Self::AccessDenied => "access-denied",
            Self::Other => "other",
        }
    }
}

/// Payload of [`Error::BaseRefreshFailed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseRefreshFailure {
    pub category: BaseRefreshErrorCategory,
    /// Git's fetch output (bounded tail), credentials redacted.
    pub detail: String,
    /// Canonical base branch name (remote prefix stripped).
    pub base_ref: String,
    /// Remote name (e.g. `origin`).
    pub remote: String,
}

impl BaseRefreshFailure {
    /// One-line wire `message`: `Couldn't update <base> from <remote>:
    /// <cause>`, where the cause is the first meaningful line of `detail`
    /// (skipping blank, `hint:` and `warning:` lines). The full text stays in
    /// `detail`.
    #[must_use]
    pub fn message(&self) -> String {
        let cause = self
            .detail
            .lines()
            .map(str::trim)
            .find(|line| {
                let lower = line.to_ascii_lowercase();
                !line.is_empty() && !lower.starts_with("hint:") && !lower.starts_with("warning:")
            })
            .unwrap_or_else(|| self.detail.trim());
        format!(
            "Couldn't update {} from {}: {cause}",
            self.base_ref, self.remote
        )
    }
}

/// Why `workspace.retire` refused a standalone checkout's folder for now
/// ([`Error::RetireRefused`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetireRefusal {
    pub workspace_id: String,
    pub reason: RetireRefusalReason,
}

/// [`RetireRefusal`]'s cause, as `error.data.reason` and its fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetireRefusalReason {
    /// `reason: "local-work"`: the folder holds `work` no remote has.
    LocalWork { work: RetireLocalWork },
    /// `reason: "remote-agents"`: these machines have not confirmed their
    /// agents' final stops, so they may still push into the folder.
    RemoteAgents { machines: Vec<RetireRefusalMachine> },
}

/// `error.data.work` of a `local-work` refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum RetireLocalWork {
    Uncommitted,
    Unpushed,
    Stash,
    ExternalWorktree,
    /// The folder could not be evaluated.
    Unknown,
}

/// One entry of a `remote-agents` refusal's `error.data.machines`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RetireRefusalMachine {
    pub machine_id: String,
    pub name: String,
    pub online: bool,
    /// Agents on the machine that have not confirmed.
    pub agents: usize,
}

impl std::fmt::Display for RetireRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let id = &self.workspace_id;
        match &self.reason {
            RetireRefusalReason::LocalWork { work } => {
                let work = match work {
                    RetireLocalWork::Uncommitted => "uncommitted changes",
                    RetireLocalWork::Unpushed => "unpushed commits",
                    RetireLocalWork::Stash => "a stash",
                    RetireLocalWork::ExternalWorktree => "a linked worktree outside the folder",
                    RetireLocalWork::Unknown => "work that could not be evaluated",
                };
                write!(
                    f,
                    "workspace {id} cannot be retired: its folder is its own repository and \
                     still holds work no remote has ({work}); push or discard it first"
                )
            }
            RetireRefusalReason::RemoteAgents { machines } => {
                let total: usize = machines.iter().map(|m| m.agents).sum();
                let on = machines
                    .iter()
                    .map(|m| {
                        let agents = if m.agents == 1 { "agent" } else { "agents" };
                        let state = if m.online { "" } else { " (offline)" };
                        format!("{} remote {agents} on {}{state}", m.agents, m.name)
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let (verb, its) = if total == 1 {
                    ("has", "its")
                } else {
                    ("have", "their")
                };
                let advice = if machines.iter().any(|m| !m.online) {
                    "Retry once the machine is online, or remove the machine."
                } else {
                    "Retry in a minute."
                };
                write!(
                    f,
                    "workspace {id} cannot be retired yet: {on} {verb} not confirmed saving \
                     {its} work into this folder. {advice}"
                )
            }
        }
    }
}

impl RetireRefusal {
    /// `error.data` on the wire: `{ code: "retire-refused", reason, ... }`.
    #[must_use]
    pub fn wire_data(&self) -> serde_json::Value {
        match &self.reason {
            RetireRefusalReason::LocalWork { work } => serde_json::json!({
                "code": "retire-refused",
                "reason": "local-work",
                "work": work,
            }),
            RetireRefusalReason::RemoteAgents { machines } => serde_json::json!({
                "code": "retire-refused",
                "reason": "remote-agents",
                "machines": machines,
            }),
        }
    }
}

/// Message for [`Error::RetireUnsupported`].
fn retire_unsupported_message(workspace_id: &str, plain_folder: bool) -> String {
    if plain_folder {
        "workspace.retire is not available in plain-folder workspaces".to_string()
    } else {
        format!(
            "workspace {workspace_id} cannot be retired: only git worktree workspaces can retire"
        )
    }
}

impl Error {
    #[must_use]
    pub fn execution_authorization(
        &self,
    ) -> Option<&crate::execution::ExecutionAuthorizationFailure> {
        match self {
            Self::ExecutionAuthorization { authorization, .. } => Some(authorization),
            _ => None,
        }
    }

    /// JSON-RPC 2.0 numeric error code for this error (PROTOCOL §9).
    #[must_use]
    pub fn code(&self) -> i32 {
        match self {
            Error::ExecutionAuthorization { source, .. } => match source.as_ref() {
                Error::CloneFailed { .. } | Error::SourceControlUnauthorized { .. } => source.code(),
                _ => -32603,
            },

            Error::ProviderProfile(failure) | Error::RemoteMachine(failure) => {
                if failure.internal {
                    -32603
                } else {
                    -32602
                }
            }
            Error::IdentityMismatch
            | Error::IdentityInUse
            | Error::HostMembershipRequired
            | Error::InvalidParams(_)
            | Error::NotFound(_)
            | Error::WorkspaceRetired { .. }
            | Error::RetireUnsupported { .. }
            | Error::RetireRefused(_)
            | Error::PlainFolderUnsupported { .. }
            | Error::ParentWorkspaceNotFound { .. }
            | Error::IsolationRemoved
            | Error::IsolatedConflict(_)
            | Error::PlainFolderInvalidParams(_)
            | Error::PlainFolderPathRejected(_)
            | Error::SecretRequest { .. }
            | Error::AgentCompact { .. }
            | Error::SteerUnsupported { .. }
            | Error::RepoNameTaken(_)
            | Error::ConversationGoal(_)
            | Error::InvalidInput(_)
            | Error::BaseRefUnresolvable { .. }
            | Error::PlacementUnavailable(_)
            | Error::ModelUnavailable(_)
            | Error::MachineUpdateRequired(_)
            | Error::ContentBaseMismatch { .. }
            | Error::ConfirmationRequired(_)
            | Error::StorageQuota { .. }
            | Error::NotAFile { .. } => -32602,
            Error::CloneFailed { category, .. } => match category {
                CloneErrorCategory::PathInvalid | CloneErrorCategory::DestinationExistsNonEmpty => {
                    -32602
                }
                CloneErrorCategory::AuthRequired
                | CloneErrorCategory::AskpassMissing
                | CloneErrorCategory::RepoNotFound
                | CloneErrorCategory::AccessDenied
                | CloneErrorCategory::Network
                | CloneErrorCategory::Other => -32603,
            },
            Error::Internal(_)
            | Error::PathNotFound { .. }
            | Error::ShuttingDown
            | Error::BaseRefreshFailed(_)
            | Error::GitAuthorization(_)
            | Error::VoiceNotConfigured { .. }
            | Error::VoiceModelMissing { .. }
            | Error::ListenerDown
            | Error::TunnelDown
            | Error::WarmInFlight { .. }
            | Error::AdapterBusy { .. }
            | Error::DeviceGrantUnsupported { .. }
            | Error::SourceControlUnauthorized { .. }
            | Error::RateLimited(_)
            | Error::Linear { .. }
            | Error::StoreBusy(_)
            | Error::SchemaMismatch(_)
            | Error::NotOwner(_)
            | Error::TenantClosed(_)
            | Error::LeaseLost(_)
            | Error::ProviderRequest(_)
            | Error::IdentityProof(_)
            | Error::IdentityUnverifiable { .. }
            | Error::StorageBusy(_)
            | Error::StorageUnavailable(_)
            // Unsupported: map to internal error for now
            | Error::Unsupported(_) => -32603,
            Error::Conflict { .. } => -32005,
            Error::Forbidden(_)
            | Error::NodeMode(_)
            | Error::OrchestratorMode(_)
            | Error::CloudManaged(_)
            | Error::OrchestratorLocalFolder => -32003,
            Error::App(e) => e.rpc_code,
            Error::Invite(kind) => kind.code(),
        }
    }
}

/// What [`Error::SchemaMismatch`] found: the schema's migration ledger
/// against the migrations this build embeds. The schema matches only when
/// `applied == expected` and `changed` and `part_way` are empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaMismatch {
    /// Versions the ledger records as complete, ascending; may include
    /// versions this build does not know (a newer schema).
    pub applied: Vec<i64>,
    /// Versions this build embeds, ascending.
    pub expected: Vec<i64>,
    /// Applied versions whose checksum differs from this build's file.
    pub changed: Vec<i64>,
    /// Versions a migrate run started but did not finish, ascending.
    pub part_way: Vec<i64>,
    /// The schema has no ledger rows but was migrated by the earlier sqlx
    /// migrator (`_sqlx_migrations`), which the migrate job refuses.
    pub legacy_sqlx: bool,
    /// The ledger records the numbered Postgres migrations (`0001_compat`
    /// to `0016_agent_session_goal`) that were folded into one schema file. The
    /// migrate job refuses such a schema: recreate it.
    pub folded_history: bool,
}

impl SchemaMismatch {
    /// Ledger versions (complete or part-way) this build does not know.
    #[must_use]
    pub fn unknown(&self) -> Vec<i64> {
        let mut unknown: Vec<i64> = self
            .applied
            .iter()
            .chain(&self.part_way)
            .filter(|v| !self.expected.contains(v))
            .copied()
            .collect();
        unknown.sort_unstable();
        unknown
    }
}

impl std::fmt::Display for SchemaMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "postgres schema does not match this build: applied migrations {:?}, this build \
             expects {:?}",
            self.applied, self.expected
        )?;
        if !self.part_way.is_empty() {
            write!(f, "; part-way: {:?}", self.part_way)?;
        }
        if !self.changed.is_empty() {
            write!(f, "; changed since they were applied: {:?}", self.changed)?;
        }
        // The first fix that applies; the migrate job refuses the first four.
        let unknown = self.unknown();
        if self.legacy_sqlx {
            f.write_str(
                "; the schema was migrated by the earlier sqlx migrator (_sqlx_migrations) \
                 and has no intent_schema_migrations record: recreate the schema, then run \
                 the migrate job",
            )
        } else if self.folded_history {
            f.write_str(
                "; the schema was built from the numbered Postgres migrations that are now \
                 one schema file: recreate the schema, then run the migrate job",
            )
        } else if !unknown.is_empty() {
            write!(
                f,
                "; the schema is newer than this build (unknown {unknown:?}): run a build that \
                 knows every applied migration"
            )
        } else if !self.changed.is_empty() {
            // While nobody runs Postgres the schema file is edited in place,
            // so a changed file is the usual case.
            f.write_str(
                "; a migration file changed after it was applied: restore it, or recreate \
                 the schema and run the migrate job",
            )
        } else {
            f.write_str("; run the migrate job with this build, then start the daemon")
        }
    }
}

/// Why a plain-folder create path was refused (§5.1 `reason`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlainFolderPathReason {
    /// The folder (or, for a new folder, its parent) is a git repository or
    /// inside one.
    InsideGitRepo,
    /// The path is the daemon workspaces root or inside it.
    InsideWorkspacesRoot,
    /// The path contains a daemon workspaces root (the boot root or a
    /// configured `workspace.worktreesLocation`), e.g. the home folder.
    ContainsWorkspacesRoot,
    /// The path exists and is not a directory.
    NotADirectory,
    /// The path does not exist and neither does its parent.
    ParentMissing,
}

impl PlainFolderPathReason {
    /// Wire `error.data.reason` value.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InsideGitRepo => "inside-git-repo",
            Self::InsideWorkspacesRoot => "inside-workspaces-root",
            Self::ContainsWorkspacesRoot => "contains-workspaces-root",
            Self::NotADirectory => "not-a-directory",
            Self::ParentMissing => "parent-missing",
        }
    }
}

/// Payload of [`Error::PlainFolderPathRejected`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlainFolderPathRejection {
    pub reason: PlainFolderPathReason,
    /// The requested (tilde-expanded) `repositoryPath`.
    pub path: String,
    /// Top level of the enclosing repository, for `InsideGitRepo` only.
    pub repository_root: Option<String>,
}

impl PlainFolderPathRejection {
    /// Human-readable `error.message`.
    #[must_use]
    pub fn message(&self) -> String {
        match self.reason {
            PlainFolderPathReason::InsideGitRepo => format!(
                "{} is inside the git repository {}; choose a folder outside any git repository or create a git workspace",
                self.path,
                self.repository_root.as_deref().unwrap_or("(unknown)")
            ),
            PlainFolderPathReason::InsideWorkspacesRoot => format!(
                "{} is inside the Intent workspaces folder; choose a folder outside it",
                self.path
            ),
            PlainFolderPathReason::ContainsWorkspacesRoot => format!(
                "{} contains the Intent workspaces folder; choose a folder that does not hold it",
                self.path
            ),
            PlainFolderPathReason::NotADirectory => {
                format!("{} exists and is not a folder", self.path)
            }
            PlainFolderPathReason::ParentMissing => format!(
                "{} does not exist and neither does its parent folder",
                self.path
            ),
        }
    }
}

/// Payload of [`Error::ProviderProfile`], boxed to keep [`Error`] small.
#[derive(Debug)]
pub struct ProviderProfileFailure {
    /// `-32603` when true (unreadable profile file); otherwise `-32602`.
    pub internal: bool,
    /// Human message; never carries an environment value.
    pub message: String,
    /// `error.data`, passed through verbatim (`data.code` plus details).
    pub data: serde_json::Value,
}

impl Error {
    /// Build an [`Error::ProviderProfile`].
    #[must_use]
    pub fn provider_profile(
        internal: bool,
        message: impl Into<String>,
        data: serde_json::Value,
    ) -> Self {
        Self::ProviderProfile(Box::new(ProviderProfileFailure {
            internal,
            message: message.into(),
            data,
        }))
    }
}

impl Error {
    /// Append `hint` to an admission failure's message, leaving its code and
    /// `error.data` unchanged: the typed placement, model and update
    /// failures, provider-profile and remote-machine failures, and
    /// invalid params. Other errors are returned as they are.
    #[must_use]
    pub fn with_hint(self, hint: &str) -> Self {
        match self {
            Self::PlacementUnavailable(mut failure) => {
                failure.hint = Some(hint.to_owned());
                Self::PlacementUnavailable(failure)
            }
            Self::ModelUnavailable(mut failure) => {
                failure.hint = Some(hint.to_owned());
                Self::ModelUnavailable(failure)
            }
            Self::MachineUpdateRequired(mut failure) => {
                failure.hint = Some(hint.to_owned());
                Self::MachineUpdateRequired(failure)
            }
            Self::ProviderProfile(mut failure) => {
                failure.message = format!("{} {hint}", failure.message);
                Self::ProviderProfile(failure)
            }
            Self::RemoteMachine(mut failure) => {
                failure.message = format!("{} {hint}", failure.message);
                Self::RemoteMachine(failure)
            }
            Self::InvalidParams(message) => Self::InvalidParams(format!("{message} {hint}")),
            other => other,
        }
    }

    /// Build an [`Error::ConfirmationRequired`]; `data` must carry `code`.
    #[must_use]
    pub fn confirmation_required(message: impl Into<String>, data: serde_json::Value) -> Self {
        Self::ConfirmationRequired(Box::new(ProviderProfileFailure {
            internal: false,
            message: message.into(),
            data,
        }))
    }

    /// Build an [`Error::RemoteMachine`]; `data` must carry `code`.
    #[must_use]
    pub fn remote_machine(
        internal: bool,
        message: impl Into<String>,
        data: serde_json::Value,
    ) -> Self {
        Self::RemoteMachine(Box::new(ProviderProfileFailure {
            internal,
            message: message.into(),
            data,
        }))
    }
}

/// Convenience result alias used across the workspace.
pub type Result<T> = std::result::Result<T, Error>;
