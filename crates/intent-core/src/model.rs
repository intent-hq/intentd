//! Wire-facing domain structs (§9.1). Every struct uses
//! `#[serde(rename_all = "camelCase")]` so JSON matches the existing TS types
//! and docs/protocol/methods/ §5.1/§5.2. Enums serialize to their lowercase / `snake_case`
//! string forms, which are also their stored DB representations.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::ids::{
    AgentId, ClientId, HookId, NoteId, PrMonitorId, PrincipalId, WorkspaceGitRootId, WorkspaceId,
};
use crate::repo_ref::RepoRef;

/// Builds a [`RepoRef`] from an optional owner/name pair: `Some` only when
/// both halves are present and non-empty.
fn repo_ref_from_parts(owner: Option<&str>, name: Option<&str>) -> Option<RepoRef> {
    match (owner, name) {
        (Some(owner), Some(name)) if !owner.is_empty() && !name.is_empty() => {
            Some(RepoRef::new(owner, name))
        }
        _ => None,
    }
}

/// Workspace lifecycle (§9.1; TS `WorkspaceStatus` in `src/shared/types.ts`).
/// Wire values are the `PascalCase` variant names (`Active`/`Inactive`/`Archived`/
/// `Retired`/`Deleted`), matching the TS string enum exactly; these are also the
/// stored DB words (the column DEFAULT is unused — inserts always bind explicitly).
///
/// `Retired` (§5.1 `workspace.retire`): the checkout folder on disk was deleted
/// to free space, but every DB row (agents, conversations, notes, assets,
/// tasks) is kept and readable. A retired row stays `archived` and is hidden
/// from every workspace list unless the caller opts in with
/// [`WorkspaceListFilter::include_retired`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum WorkspaceStatus {
    #[default]
    Active,
    Inactive,
    Archived,
    Retired,
    Deleted,
}

/// Which lifecycle states a workspace list includes (§5.1 `workspace.list`
/// `includeArchived` / `includeRetired`). Retired workspaces are opt-in only:
/// [`Self::include_archived`] alone never includes them, so a caller sees a
/// retired row only when it explicitly sets [`Self::include_retired`]. Every
/// list surface (store, service, RPC, subscription, MCP bindings, internal
/// sweeps) takes this type rather than a bare `bool` so no call site can pick
/// up retired rows by accident.
/// Default `workspace.list` page size when a paged read omits `limit`
/// (PROTOCOL §5.1 "Paged workspace lists").
pub const WORKSPACE_LIST_DEFAULT_LIMIT: usize = 100;
/// Maximum `workspace.list` page size; larger `limit` values clamp down.
pub const WORKSPACE_LIST_MAX_LIMIT: usize = 200;
/// Serialized-size ceiling of one `workspace.list` page's rows (and of the
/// paged workspace snapshot): the shared 480,000-byte page budget, so the
/// frame stays under the 512,000-byte read budget. A page stops early at it
/// and its `nextToken` resumes at the first row left out.
pub const WORKSPACE_LIST_BUDGET_BYTES: usize = 480_000;

/// One page of a paged `workspace.list` read (PROTOCOL §5.1).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct WorkspacePage {
    /// The page's rows, in `(createdAt, id)` ascending order.
    pub workspaces: Vec<Workspace>,
    /// Opaque token for the next page; `None` after the last page.
    pub next_token: Option<String>,
}

/// Default `workspace.listPullRequests` page size when `limit` is omitted
/// (PROTOCOL §5.1 "Paged pull requests").
pub const WORKSPACE_PULL_REQUESTS_DEFAULT_LIMIT: usize = 50;
/// Maximum `workspace.listPullRequests` page size; larger `limit` values clamp down.
pub const WORKSPACE_PULL_REQUESTS_MAX_LIMIT: usize = 200;
/// Serialized-size ceiling of one `workspace.listPullRequests` page's rows
/// (shared 480,000-byte page budget, under the 512,000-byte soft limit).
pub const WORKSPACE_PULL_REQUESTS_BUDGET_BYTES: usize = 480_000;

/// One page of a paged `workspace.listPullRequests` read (PROTOCOL §5.1).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct WorkspacePullRequestsPage {
    /// The page's unslimmed merged pull requests in lifecycle-priority order.
    pub pull_requests: Vec<PullRequestInfo>,
    /// Total number of pull requests in the full merged pool.
    pub total: usize,
    /// Opaque token for the next page; `None` after the last page.
    pub next_token: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WorkspaceListFilter {
    /// Include archived (non-retired) workspaces.
    pub include_archived: bool,
    /// Include retired workspaces (independent of `include_archived`).
    pub include_retired: bool,
}

impl WorkspaceListFilter {
    /// Live (non-archived, non-retired) workspaces only.
    pub const ACTIVE: Self = Self {
        include_archived: false,
        include_retired: false,
    };
    /// Live and archived workspaces; retired ones stay excluded.
    pub const WITH_ARCHIVED: Self = Self {
        include_archived: true,
        include_retired: false,
    };
    /// Every workspace row, retired included. Only for callers that must see
    /// retired rows on purpose (explicit `includeRetired: true`, lifecycle
    /// sweeps that act on retired rows).
    pub const ALL: Self = Self {
        include_archived: true,
        include_retired: true,
    };

    /// Build from the wire flags (`includeArchived`, `includeRetired`).
    #[must_use]
    pub const fn new(include_archived: bool, include_retired: bool) -> Self {
        Self {
            include_archived,
            include_retired,
        }
    }

    /// Whether `ws` passes this filter.
    #[must_use]
    pub fn admits(&self, ws: &Workspace) -> bool {
        if ws.is_retired() {
            return self.include_retired;
        }
        self.include_archived || !ws.archived
    }
}

/// Derived in-flight agent state (green dot; read-only, not persisted) (§9.9).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceActivity {
    #[default]
    Idle,
    AgentRunning,
}

/// Dismissible attention flag (blue dot; server-owned) (§9.9).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceAttention {
    #[default]
    None,
    Unread,
    ReviewRequired,
}

/// Pull-request lifecycle status (§9.1; TS `PullRequestStatus` in
/// `src/shared/types.ts`). Wire values are the `PascalCase` variant names
/// (`Open`/`Closed`/`Merged`/`Draft`), matching the TS string enum exactly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PullRequestStatus {
    Open,
    Closed,
    Merged,
    Draft,
}

/// One `workspace.findByPullRequest` result row (§5.1 "Pull request workspace
/// lookup"): a workspace linked to the requested PR. `linked_at` is when the
/// daemon first linked this workspace to the PR (RFC 3339); results are
/// ordered by it, most recent first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PullRequestWorkspace {
    pub id: WorkspaceId,
    pub title: String,
    pub archived: bool,
    pub linked_at: String,
}

/// `ws.crossWorkspace.search` input: free text and/or a pull-request
/// reference, scoped to the caller's sibling workspaces (the
/// `crossWorkspace.*` same-repository rule). When both are set a workspace
/// must match both. `limit` caps the returned workspaces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CrossWorkspaceSearch {
    /// Case-insensitive free text: every whitespace-separated term must
    /// appear in the workspace's metadata, or the note index must match it.
    pub query: Option<String>,
    /// A pull-request reference resolved against the PR link index.
    pub pr: Option<crate::PullRequestSelector>,
    /// Include retired siblings (archived siblings are always searched).
    pub include_retired: bool,
    /// Maximum workspaces returned.
    pub limit: usize,
}

/// Pull-request metadata persisted on a [`Workspace`] as `activePullRequest`
/// (§7.6; TS `PullRequestInfo` in `src/shared/types.ts`). A focused subset of
/// the TS shape populated from the host-agnostic forge `PullRequest`; required
/// fields match the TS required set, and absent optionals are omitted from the
/// wire to mirror `JSON.stringify`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PullRequestInfo {
    pub id: String,
    pub number: u64,
    pub url: String,
    pub title: String,
    pub status: PullRequestStatus,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mergeable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mergeable_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_draft: Option<bool>,
    /// The PR sits in the host's merge queue (GitHub GraphQL
    /// `isInMergeQueue`). Presence-detected: `Some(true)` exactly when a
    /// signal-bearing read (the `github.pulls.get` fold, §5.27) reported the
    /// PR queued, `None` otherwise — a REST read carries no queue signal (a
    /// queued PR reads `mergeable_state: "clean"`), so the REST-only refresh
    /// paths inherit a persisted `Some(true)` instead of erasing it
    /// (`pr_ops::carry_merge_queue_signal`). Rows persisted before the field
    /// existed read `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_in_merge_queue: Option<bool>,
}

impl PullRequestInfo {
    /// Strip the detail-only PR fields from a `workspace.list` row entry
    /// (`activePullRequest` / `pullRequests[]`); see
    /// [`Workspace::slim_for_list`]. The list-context readers (sidebar PR
    /// dropdown, card status, delete warning) need `number` / `url` /
    /// `title` / `status` / `isDraft` plus the timestamps used for ordering,
    /// and `mergeable` / `mergeableState` / `isInMergeQueue` — the FE derives
    /// the PR lifecycle display status from them on list rows, so all three
    /// stay. `headSha` and `author` feed hover tooltips only, so they are
    /// `workspace.get`-only.
    pub fn slim_for_list(&mut self) {
        self.head_sha = None;
        self.author = None;
    }

    /// Whether `other` names the same pull request as `self`. Identity is
    /// the repository-qualified `url` — the key the emit-path merge dedups
    /// on — never `id` / `number`: the merged `pullRequests` pool carries
    /// the workspace's own PRs plus git-root and PR-monitor entries from
    /// other repositories, and both `pr_ops::build_pr_info` and the monitor
    /// fold derive `id` from the bare number, so `o/main#1` and `o/sub#1`
    /// share an `id`. The fallback is repository + `number`, and the only
    /// repository this struct knows is the one in the URL: two entries that
    /// both lack a URL share an (unknown) repository, so their `number`
    /// decides; an entry with a URL is matched by its exact URL only — a
    /// blank-URL entry never satisfies a lookup for it, whatever its
    /// `number`.
    #[must_use]
    pub fn same_pull_request(&self, other: &Self) -> bool {
        match (self.url.is_empty(), other.url.is_empty()) {
            (false, false) => self.url == other.url,
            (true, true) => self.number == other.number,
            _ => false,
        }
    }
}

/// Kind of a workspace context link (§5.1). Wire values are lowercase
/// (`"issue"` / `"pr"`); the set is deliberately extensible for future
/// link kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ContextLinkKind {
    Issue,
    Pr,
}

/// A repository issue/PR context link persisted on a [`Workspace`] as
/// `contextLinks` (§5.1). Supplied by clients on `workspace.create` from the
/// initializer's issue/PR context mentions and returned on the `Workspace`
/// wire shape so any client opening the workspace can seed its layout from
/// the linked pages.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextLink {
    pub kind: ContextLinkKind,
    pub url: String,
    pub owner: String,
    pub repo: String,
    /// Issue/PR number. `u64` on purpose: a negative or fractional wire value
    /// rejects `-32602` at deserialization time (like an unknown `kind`),
    /// before the service validation that names `contextLinks[i].number` —
    /// only a zero gets the entry-named error.
    pub number: u64,
}

/// Note body content type (§9.1). `PlainText` serializes as `plain_text` to
/// match the TS `ContentType` enum (`src/shared/types.ts`); the others are their
/// lowercase names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ContentType {
    #[default]
    Markdown,
    #[serde(rename = "plain_text")]
    PlainText,
    Json,
    Code,
}

/// Note visibility (§9.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NoteVisibility {
    Private,
    #[default]
    Workspace,
    Shared,
    Public,
}

/// Derived `Workspace.displayStatus` (TS `WorkspaceDisplayStatus` union):
/// the BE-owned canonical status rollup over the active/latest PR,
/// `taskStats`, live agent activity, and the per-workspace attention axes.
/// Wire values are the `snake_case` variant names, matching the FE union
/// exactly. Canonical precedence (§6.5): `Failed` (a top-level agent parked
/// in `error`) > `Blocked` (a top-level pending `blocker` attention
/// request) > `NeedsAttention` (discussion requests, pending structured
/// questions, or the `review_required` attention flag) > `InProgress`
/// (running agent) > the PR/task rollup. Within the open-PR rung,
/// `PrQueued` (the PR sits in the forge's merge queue) outranks `PrReady`
/// (mergeable, action needed), which outranks `PrOpen`. The dismissible
/// `unread` attention flag (`Workspace.attention`, §9.9) never feeds the
/// derivation — unread is the flag's own contract, not a display status.
/// Without a running agent, a task-stage rollup (`InProgress`/`NotStarted`)
/// demotes to `Idle` — so `NotStarted` and the task-derived `InProgress`
/// never reach the wire on their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceDisplayStatus {
    NotStarted,
    InProgress,
    NeedsAttention,
    Failed,
    Blocked,
    Idle,
    Complete,
    PrQueued,
    PrReady,
    PrOpen,
    PrMerged,
}

/// Workspace entity (§9.1).
///
/// `Default` is the one shared constructor: every field takes its type's
/// default (a fresh [`WorkspaceId`], empty strings and timestamps, `Active`,
/// `Idle`, no attention, `false`, `None`). Build rows with struct-update
/// syntax — `Workspace { id, title, ..Default::default() }` — and set only
/// the fields that matter, so a new optional field needs no edits outside
/// this type. `full_literal_lint` rejects a full literal anywhere.
/// Because the id is a fresh UUID, two default-built rows never compare
/// equal; a test that compares or looks up rows should set `id` explicitly.
// The bool fields mirror the protocol's wire shape; grouping them would
// change the serialized contract.
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Workspace {
    pub id: WorkspaceId,
    pub title: String,
    /// The workspace's working branch. Empty (`""`) for plain-folder
    /// workspaces (§5.1 "Plain-folder workspaces"), which have no git branch.
    pub branch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit_sha: Option<String>,
    pub status: WorkspaceStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_message: Option<String>,
    /// Asset id of the agent-authored workspace status screenshot
    /// (intent-hq/monorepo#997). Points at a content-addressed asset stored
    /// via the `note.saveAsset` machinery; clients render it with
    /// `note.readAsset` / `workspace-asset://<workspaceId>/<assetId>`.
    /// Omitted (not `null`) until an agent sets one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_image_asset_id: Option<String>,
    /// The workspace's single Home grouping label (§9.1): the reserved value
    /// [`WORKSPACE_LABEL_PINNED`] for the built-in Pinned label, or a
    /// trimmed free-form name of 1–[`WORKSPACE_LABEL_MAX_CHARS`] characters.
    /// Set / cleared via `workspace.update { label }` (owner-only); there is
    /// no label registry — the labels that exist are the distinct values
    /// workspaces hold. Omitted (not `null`) when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Per-workspace auto-archive opt-out (§5.1 "Auto-archive opt-out"):
    /// while `true` the automatic archive sweep never archives this
    /// workspace. Off by default. Set via `workspace.update
    /// { autoArchiveDisabled }` (owner-only). Omitted (not `false`) while off.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub auto_archive_disabled: bool,
    /// Plain-folder workspace (§5.1 "Plain-folder workspaces"): the workspace
    /// works directly in the ordinary, non-git folder at `repositoryPath`
    /// with no checkout and no forge. Set only by `workspace.create
    /// { plainFolder: true }` and never changed afterwards (it stays `true`
    /// if a `.git` later appears); it is the single source of truth for the
    /// mode — never infer it from `worktreePath`, `checkoutMode` or
    /// `skipWorktree`. Omitted (not `false`) on every other workspace.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub plain_folder: bool,
    /// Declared "work is done" flag (§5.1 `Workspace.workDone`): stands in
    /// for the all-tasks-complete `complete` rung of `displayStatus` while
    /// the workspace has no counted tasks. Written by `workspace.update
    /// { workDone }` and by every agent `setStatusMessage` (`true` only with
    /// `done: true`); clearing `statusMessage` clears it. Omitted (not
    /// `false`) while off.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub work_done: bool,
    /// Workspace lineage (§5.1 "Workspace lineage"): the workspace this one
    /// started from. Set only by `workspace.create { parentWorkspaceId }`
    /// and never changed. May name a deleted workspace; readers treat an id
    /// naming no visible workspace as no parent. Omitted when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_workspace_id: Option<WorkspaceId>,
    /// Derived, read-only; never persisted (§9.9).
    pub activity: WorkspaceActivity,
    pub attention: WorkspaceAttention,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_activity: Option<String>,
    /// Persisted high-water mark of recorded user/assistant message timestamps
    /// and note update timestamps. Excludes metadata/usage maintenance. Historical
    /// backfill uses retained content only; absent when no valid content exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_content_activity: Option<String>,
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository_name: Option<String>,
    /// Central repository service id (`intentd-repos`, A3d) for a cloud
    /// workspace with a home. Postgres-only and internal (never serialized on
    /// the wire); `None` on desktop and self-hosted workspaces.
    #[serde(skip)]
    pub repo_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    pub skip_worktree: bool,
    /// Durable worktree setup script (§5.25): the persisted `SetupScript` record
    /// read/written via `workspace.getSetupScript`/`saveSetupScript`. Omitted (not
    /// `null`) until a script has been saved, and always omitted on list rows
    /// ([`Workspace::slim_for_list`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_script: Option<SetupScript>,
    pub is_remote: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_number: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
    /// Persisted PR lifecycle status for the linked PR (§7.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_status: Option<PullRequestStatus>,
    /// Persisted snapshot of the linked PR (§7.6); refreshed in the background.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_pull_request: Option<PullRequestInfo>,
    /// Persisted list of PR snapshots discovered for the workspace's baseRef
    /// (§7.6). Distinct from `activePullRequest` (the currently-linked PR); the
    /// FE reconciles stale PR links against this collection. List rows carry
    /// at most [`WORKSPACE_LIST_PR_CAP`] entries ([`Workspace::slim_for_list`]);
    /// `workspace.get` serves the full pool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_requests: Option<Vec<PullRequestInfo>>,
    /// List-only (`workspace.list` / lite `workspace.subscribe` seq-0): the
    /// pre-cap length of `pullRequests` when [`Workspace::slim_for_list`]
    /// truncated the pool to [`WORKSPACE_LIST_PR_CAP`] entries. Derived on the
    /// list emit path from the row already in hand (no extra read); never
    /// persisted. Omitted (not `null`) when the pool fit — and always omitted
    /// on `workspace.get`, which serves the full pool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_requests_total: Option<u32>,
    /// Issue/PR context links supplied at `workspace.create` (§5.1), persisted
    /// on the row and returned on every detail `Workspace` payload (omitted on
    /// list rows, [`Workspace::slim_for_list`]). Omitted (not `null`) when the
    /// workspace was created without links.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_links: Option<Vec<ContextLink>>,
    pub archived: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<String>,
    /// When the workspace was retired (§5.1 `workspace.retire`; RFC 3339).
    /// Present only while `status` is `Retired`; omitted otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_at: Option<String>,
    /// Card-aggregate rollups (§9.1). Populated only on the `workspace.list` /
    /// `workspace.get` emit paths (omitted elsewhere, e.g. `create`/`update`).
    /// The iOS coverflow cards read `taskStats`, `agentSummary`, and
    /// `diffSummary`; each is omitted (not `null`) when not computable so absent
    /// simply yields a sparser card.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_stats: Option<WorkspaceTaskStats>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_summary: Option<WorkspaceAgentSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_summary: Option<WorkspaceDiffSummary>,
    /// Derived "current cycle" display status. Computed on the same
    /// `workspace.list` / `workspace.get` emit path as the card aggregates
    /// (never persisted) from the active/latest PR and `taskStats`; omitted
    /// elsewhere.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_status: Option<WorkspaceDisplayStatus>,
    /// Daemon-owned orthogonal wait flag (PROTOCOL §5.1): `true` when the workspace
    /// has any of ACTIVE background hooks, ACTIVE PR monitors, or waiting
    /// agent subscriptions (undelivered child completion watches held by
    /// top-level foreground agents, anchored in the parent's home
    /// workspace; `event.subscribe` registrations deliberately do not
    /// count) — the workspace is watching an external condition without a
    /// running agent turn. Orthogonal to `displayStatus` (a workspace can
    /// be `complete` or `pr_ready` and still waiting). Served from the
    /// last-observed cache on the same `workspace.list` / `workspace.get` /
    /// subscription emit path as `displayStatus` (never persisted; the
    /// hook/monitor/watch mutation choke points keep the cache current, and
    /// only a first-touch miss probes the store); omitted (not `false`)
    /// when no wait signal is live.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub waiting: bool,
    /// Daemon-owned orthogonal script flag (PROTOCOL §5.1): `true` while the
    /// workspace has a command-mode script run in flight (service-mode
    /// scripts never count). Read live from the in-memory script registry on
    /// the same emit path as `waiting`; never persisted; omitted (not
    /// `false`) when nothing runs. Feeds neither `activity` nor
    /// `displayStatus`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scripts_running: bool,
    /// Daemon-owned orthogonal background-task flag (PROTOCOL §5.1): `true`
    /// while any agent of the workspace has a §5.5b provider background task
    /// (e.g. a backgrounded shell command) still running on a supported,
    /// continuous connection. Read live from the in-memory worker
    /// projections on the same emit path as `scripts_running`; never
    /// persisted; omitted (not `false`) when none runs. Feeds neither
    /// `activity` nor `displayStatus`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub background_tasks_running: bool,
    /// Durable token/credit usage accounting (§5.23 / §19.1), materialized by the
    /// daemon-internal periodic scan job and surfaced by `workspace.getTokenUsage`.
    /// Omitted (not `null`) until the first scan writes a snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_usage: Option<TokenUsage>,
    /// How the workspace checkout was provisioned by `workspace.create` (§5.1):
    /// `worktree` (linked git worktree), `cow` (standalone copy-on-write
    /// clone), or `direct` (standalone plain repository — a local git clone
    /// hydrated from the repo cache, or an `isNewRepo` initialization working
    /// directly in the repository folder). Omitted for rows without a
    /// daemon-provisioned checkout (`skipWorktree`, remote, caller-supplied
    /// `worktreePath`, non-git repo paths, pre-existing rows).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout_mode: Option<CheckoutMode>,
    /// Per-workspace browser-client pin (REV-2): the logical `clientId`
    /// agent-initiated `browser.exec` requests for this workspace are routed
    /// to (`workspace.setBrowserClient`). Omitted (not `null`) when unpinned
    /// — the first-connected eligible client then serves the workspace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub browser_client_id: Option<ClientId>,
    /// Disk footprint of the daemon-managed workspace directory
    /// (`<workspaces_root>/<workspaceId>`: repo checkout, tool-outputs, agent
    /// sandboxes, everything). Never populated on `workspace.list` /
    /// `workspace.get` rows (monorepo#1396) — clients fetch it on demand via
    /// the dedicated `workspace.diskUsage` method (§5.1), which serves a
    /// cached background walk; never persisted. Omitted (not `null`) until
    /// the first walk completes and for rows without a daemon-managed
    /// directory (remote / skip-isolation / chief).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_usage: Option<WorkspaceDiskUsage>,
    /// ISO deadline of an in-memory pending deletion (PROTOCOL §5.1): set on
    /// `workspace.list` / `workspace.get` rows while a `workspace.delete`
    /// grace window (`undoDelayMs > 0`) is running, so clients can render or
    /// hide the row as they choose. Never persisted — a daemon restart drops
    /// the pending deletion and the field disappears. Omitted (not `null`)
    /// when no deletion is pending.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_delete_at: Option<String>,
    /// Membership summary (multiplayer w1), flattened onto the row as
    /// `ownerPrincipalId` / `myRole` / `memberCount` / `openInviteCount`.
    /// Computed from `workspace_member` in SQL on `workspace.get` /
    /// `workspace.list` (one query per call, never per row); `myRole` is
    /// relative to the request's bound [`crate::Caller`]. Omitted when the
    /// row was not served through the service layer.
    #[serde(default, flatten, skip_serializing_if = "Option::is_none")]
    pub membership: Option<WorkspaceMembership>,
    /// The workspace's home on an orchestrator (monorepo
    /// `docs/protocol/methods/nodes.md`, "Workspace homes"): the machine that
    /// holds its home checkout. Kept in its own table and overlaid by the
    /// service layer; omitted on a regular daemon.
    /// Boxed: the row is held by long-running futures (`workspace.create`
    /// has a stack budget), and most rows have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home: Option<Box<WorkspaceHome>>,
}

/// A workspace's home (nodes.md "Workspace homes").
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceHome {
    /// This home's generation: a new id at create and at every move.
    pub home_id: crate::HomeId,
    /// An exposed machine, or a running cloud home's machine row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// A cloud home's entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloud_machine_id: Option<String>,
    /// The machine's or entry's name.
    pub name: String,
    pub state: HomeState,
    /// When `state` last changed.
    pub since: String,
    /// The last push of `home/head` or `home/wip` the orchestrator holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_backup_at: Option<String>,
    /// `true` once backups have failed for 15 minutes.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub backup_warning: bool,
    /// Opening the home checkout on its machine (nodes.md "Opening the
    /// home"). Never stored: the backend keeps it in memory and adds it when
    /// it serves the home.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<crate::remote_launch::RemoteSetupStatus>,
}

/// [`WorkspaceHome::state`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum HomeState {
    Attached,
    Detached,
    Moving,
    /// A cloud home whose sandbox is starting, resuming or being rebuilt.
    Starting,
}

impl HomeState {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Attached => "attached",
            Self::Detached => "detached",
            Self::Moving => "moving",
            Self::Starting => "starting",
        }
    }
}

/// The membership fields carried on a [`Workspace`] row (multiplayer w1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceMembership {
    /// Effective management authority for the current caller. Host members
    /// inherit this on ordinary workspaces without becoming their owner.
    #[serde(default)]
    pub can_manage: bool,
    /// The workspace's owner; `None` only for a row whose principal columns
    /// were nulled by transfer import and not yet re-derived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_principal_id: Option<PrincipalId>,
    /// The caller's role in this workspace; omitted when the caller is not a
    /// member (or no principal is bound to the request).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub my_role: Option<WorkspaceRole>,
    /// Number of `workspace_member` rows (the owner counts).
    pub member_count: u64,
    /// Open invitations (not revoked, not expired, and — pinned ones — not
    /// redeemed; a reusable one stays open across redemptions) awaiting
    /// acceptance (multiplayer w4).
    pub open_invite_count: u64,
}

/// Whole-row byte budget for one serialized `workspace.list` row (and the
/// identical lite `workspace.subscribe` seq-0 row): a worst-case-realistic
/// ACTIVE row after [`Workspace::slim_for_list`] — several PRs, a
/// `diffSummary`, an `agentSummary` of ten agents, every small optional
/// scalar present — must serialize at or under this many bytes, enforced by
/// the row-budget golden test in intent-services (`tests.rs`), which prints
/// a per-field byte table on failure.
///
/// Arithmetic. The transport warns on outbound frames over 1 MiB
/// (1,048,576 B); ~500 workspaces under that line means ≈ 2,097 B/row
/// averaged over the fleet, and the fleet is mostly archived rows (the
/// dogfooding set that motivated the slimming, monorepo#3041, was ~85%
/// archived). The golden's worst-case active row measures ≈ 7.4 KB:
/// `agentSummary` ≈ 3.5 KB (≈ 300 B per agent — id, name, status,
/// specialist, lastActivity, parentAgentId, the two liveness flags — plus
/// ≈ 46 B per `agentIds` entry, ×10), the PR pool at its cap plus the
/// linked `activePullRequest` ≈ 2.3 KB (six slimmed entries at ≈ 390 B
/// each, `mergeable` / `mergeableState` kept for the client's lifecycle
/// display status, plus `pullRequestsTotal`), and ≈ 1.5 KB of fixed
/// fields (ids, paths, timestamps, a long title / status message,
/// `taskStats`, `diffSummary` totals). The five-entry PR pool is an
/// enforced bound, not a fixture assumption: [`Workspace::slim_for_list`]
/// keeps at most [`WORKSPACE_LIST_PR_CAP`] `pullRequests` entries on a list
/// row (the golden fixture stores eight so the cap is exercised), so
/// `agentSummary` is the only field that scales with accumulated state,
/// which is why archived rows drop it: the same worst case archived is
/// ≈ 3.9 KB, and a typical row (one to three agents, one PR, short paths)
/// is ≈ 1.5–2 KB — under the fleet average the 1 MiB goal needs, as the
/// 130-row realistic-fleet test alongside the golden shows. The budget
/// below is the measured worst case plus a small margin; the key allowlist
/// ([`WORKSPACE_LIST_ROW_KEYS`] / [`WORKSPACE_LIST_PR_KEYS`]) keeps the
/// fixed part from regrowing field-by-field. Shrinking further means
/// slimming `agentSummary` (e.g. dropping the redundant `agentIds` mirror
/// once the TS consumer reads `agents[].id`) — a separate protocol
/// decision.
pub const WORKSPACE_LIST_ROW_BUDGET_BYTES: usize = 7_680;

/// Maximum number of `pullRequests[]` entries a `workspace.list` or
/// `workspace.get` row carries after capping. The pool's length is unbounded
/// in production (every PR ever opened from the workspace's branch, plus the
/// folded git-root and PR-monitor entries), and
/// [`WORKSPACE_LIST_ROW_BUDGET_BYTES`] was sized from a five-entry pool
/// (≈ 390 B per slimmed entry). Survivors prioritize draft, open, merged,
/// then closed PRs. Within each lifecycle state, the
/// entry matching `activePullRequest` — by repository-qualified `url`
/// ([`PullRequestInfo::same_pull_request`]; PR numbers collide across the
/// repositories the merged pool spans, and a blank-URL entry never stands
/// in for an active PR that has a URL) — comes first, followed by recency
/// (`updatedAt` descending, `number` descending, `url` ascending on ties).
/// A terminal active PR cannot displace unfinished PRs; `activePullRequest`
/// itself remains available separately. A truncated row reports the pre-cap
/// length as `pullRequestsTotal`. `workspace.listPullRequests` serves the
/// full merged pool paged.
pub const WORKSPACE_LIST_PR_CAP: usize = 5;

/// Maximum number of entries in [`WorkspaceAgentSummary::agents`] and
/// [`WorkspaceAgentSummary::agent_ids`] on `workspace.get` and active
/// `workspace.list` rows (PROTOCOL §5.1). [`WorkspaceAgentSummary::count`]
/// always carries the true total of live (non-deleted, non-retired) sessions.
pub const WORKSPACE_AGENT_SUMMARY_CAP: usize = 50;

/// Reserved [`Workspace::label`] value for the built-in Pinned label.
pub const WORKSPACE_LABEL_PINNED: &str = "pinned";

/// Maximum length, in characters, of a trimmed [`Workspace::label`].
pub const WORKSPACE_LABEL_MAX_CHARS: usize = 64;

/// Normalise a `workspace.update { label }` value: trim surrounding
/// whitespace and require 1–[`WORKSPACE_LABEL_MAX_CHARS`] characters.
///
/// # Errors
/// [`crate::Error::InvalidParams`] when the trimmed label is empty or too
/// long.
pub fn normalize_workspace_label(raw: &str) -> crate::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(crate::Error::InvalidParams(
            "workspace.update: `label` must not be empty (pass null to clear it)".to_string(),
        ));
    }
    if trimmed.chars().count() > WORKSPACE_LABEL_MAX_CHARS {
        return Err(crate::Error::InvalidParams(format!(
            "workspace.update: `label` must be at most {WORKSPACE_LABEL_MAX_CHARS} characters"
        )));
    }
    Ok(trimmed.to_string())
}

/// Key allowlist golden for a serialized `workspace.list` row: the
/// top-level keys a list row may carry after [`Workspace::slim_for_list`].
/// The row-budget golden test compares every key of a worst-case row
/// against this list — an unlisted key fails with guidance to either add
/// it here (list-relevant AND small) or serve it on `workspace.get` only.
/// Detail-only fields (`setupScript`, `contextLinks`, `tokenUsage`,
/// `diskUsage`) are deliberately absent; `pullRequestsTotal` is the one
/// list-only key (set by the [`WORKSPACE_LIST_PR_CAP`] truncation, never on
/// `workspace.get`). The flattened [`WorkspaceMembership`] keys
/// (`ownerPrincipalId`, `myRole`, `canManage`, `memberCount`, `openInviteCount`)
/// are list-relevant (role badge, management actions and member count), small,
/// and rung 1: persisted authority projected in one bulk membership query. Adding a
/// key here is a
/// wire-contract change — update `docs/protocol/methods/workspace.md` in
/// the same commit and state which rung of the derived-field ladder the
/// field sits on.
pub const WORKSPACE_LIST_ROW_KEYS: &[&str] = &[
    "id",
    "title",
    "branch",
    "baseRef",
    "baseCommitSha",
    "status",
    "statusMessage",
    "statusImageAssetId",
    "label",
    "autoArchiveDisabled",
    "plainFolder",
    "workDone",
    "activity",
    "attention",
    "createdAt",
    "updatedAt",
    "lastActivity",
    "tags",
    "path",
    "repositoryPath",
    "repositoryOwner",
    "repositoryName",
    "worktreePath",
    "scope",
    "skipWorktree",
    "isRemote",
    "defaultModel",
    "prNumber",
    "prUrl",
    "prStatus",
    "activePullRequest",
    "pullRequests",
    "pullRequestsTotal",
    "archived",
    "archivedAt",
    "retiredAt",
    "taskStats",
    "agentSummary",
    "diffSummary",
    "displayStatus",
    "waiting",
    "checkoutMode",
    "browserClientId",
    "pendingDeleteAt",
    "ownerPrincipalId",
    "myRole",
    "canManage",
    "memberCount",
    "openInviteCount",
];

/// Key allowlist golden for an `activePullRequest` / `pullRequests[]` entry
/// of a `workspace.list` row; companion of [`WORKSPACE_LIST_ROW_KEYS`] with
/// the same rules. `headSha` and `author` are detail-only (see
/// [`PullRequestInfo::slim_for_list`]) and deliberately absent;
/// `mergeable` / `mergeableState` stay because the FE derives the PR
/// lifecycle display status from them on list rows.
pub const WORKSPACE_LIST_PR_KEYS: &[&str] = &[
    "id",
    "number",
    "url",
    "title",
    "status",
    "createdAt",
    "updatedAt",
    "baseRef",
    "headRef",
    "isDraft",
    "mergeable",
    "mergeableState",
];

impl Workspace {
    /// Whether the workspace is retired (§5.1 `workspace.retire`): its
    /// checkout folder is gone and disk-backed mutations are refused with
    /// [`crate::Error::WorkspaceRetired`].
    #[must_use]
    pub fn is_retired(&self) -> bool {
        self.status == WorkspaceStatus::Retired
    }

    /// Sort a merged pull-request pool into deterministic lifecycle-priority
    /// order: draft, open (including queued/conflicted), merged, then closed;
    /// within each state the entry matching `active` leads, followed by
    /// `updatedAt` descending, `number` descending, and `url` ascending.
    pub fn sort_pull_requests_by_priority(
        prs: &mut [PullRequestInfo],
        active: Option<&PullRequestInfo>,
    ) {
        let priority = |pr: &PullRequestInfo| match pr.status {
            PullRequestStatus::Draft => 0,
            PullRequestStatus::Open if pr.is_draft == Some(true) => 0,
            PullRequestStatus::Open => 1,
            PullRequestStatus::Merged => 2,
            PullRequestStatus::Closed => 3,
        };
        let is_active = |pr: &PullRequestInfo| active.is_some_and(|a| pr.same_pull_request(a));
        prs.sort_by(|a, b| {
            priority(a)
                .cmp(&priority(b))
                .then_with(|| is_active(b).cmp(&is_active(a)))
                .then_with(|| b.updated_at.cmp(&a.updated_at))
                .then_with(|| b.number.cmp(&a.number))
                .then_with(|| a.url.cmp(&b.url))
        });
    }

    /// Cap `pullRequests` to [`WORKSPACE_LIST_PR_CAP`] entries using
    /// [`Self::sort_pull_requests_by_priority`], recording the pre-cap pool
    /// length in `pullRequestsTotal` when truncated. Preserves any already
    /// recorded larger `pullRequestsTotal` (for example when `slim_for_list`
    /// runs on a `workspace.get` row in `workspace_delta`).
    pub fn cap_pull_requests(&mut self) {
        let active = self.active_pull_request.as_ref();
        if let Some(prs) = self.pull_requests.as_mut() {
            if prs.len() > WORKSPACE_LIST_PR_CAP {
                let len_u32 = u32::try_from(prs.len()).unwrap_or(u32::MAX);
                self.pull_requests_total = Some(
                    self.pull_requests_total
                        .map_or(len_u32, |prev| prev.max(len_u32)),
                );
                Self::sort_pull_requests_by_priority(prs, active);
                prs.truncate(WORKSPACE_LIST_PR_CAP);
            }
        }
    }

    /// Detail-frame bounding for `workspace.get`: omit `tokenUsage` (served
    /// solely by `workspace.getTokenUsage` + `workspace:tokenUsage-changed`)
    /// and `diskUsage` (`workspace.diskUsage`), and cap `pullRequests` to
    /// [`WORKSPACE_LIST_PR_CAP`] with `pullRequestsTotal` when truncated
    /// (full pool on `workspace.listPullRequests`). Detail-only fields
    /// (`setupScript`, `contextLinks`, per-PR `headSha`/`author`, and
    /// `agentSummary` on archived rows) stay intact.
    pub fn slim_for_detail(&mut self) {
        self.token_usage = None;
        self.disk_usage = None;
        self.cap_pull_requests();
    }

    /// List-frame slimming for `workspace.list` and the lite
    /// `workspace.subscribe` seq-0 snapshot (monorepo#3041, extended).
    pub fn slim_for_list(&mut self) {
        self.token_usage = None;
        if self.archived {
            self.agent_summary = None;
        }
        self.setup_script = None;
        self.context_links = None;
        self.disk_usage = None;
        if let Some(diff) = self.diff_summary.as_mut() {
            diff.files.clear();
        }
        if let Some(pr) = self.active_pull_request.as_mut() {
            pr.slim_for_list();
        }
        if let Some(prs) = self.pull_requests.as_mut() {
            for pr in prs.iter_mut() {
                pr.slim_for_list();
            }
        }
        self.cap_pull_requests();
    }

    /// The workspace's on-disk root: `path`, else `worktreePath`, else
    /// `repositoryPath` — direct-checkout workspaces (`skipIsolation`) may
    /// persist only `repositoryPath` (monorepo#3778). Empty strings are
    /// filtered at every step; `None` when no non-empty candidate exists.
    #[must_use]
    pub fn effective_path(&self) -> Option<&str> {
        [
            self.path.as_deref(),
            self.worktree_path.as_deref(),
            self.repository_path.as_deref(),
        ]
        .into_iter()
        .flatten()
        .find(|p| !p.is_empty())
    }

    /// The workspace's forge repository as a case-insensitive [`RepoRef`]
    /// (`repositoryOwner` / `repositoryName`). Compare and key on this rather
    /// than the raw fields: two workspaces whose slugs differ only in ASCII
    /// case name the same repository. `None` when either half is missing or
    /// empty.
    #[must_use]
    pub fn repo(&self) -> Option<RepoRef> {
        repo_ref_from_parts(
            self.repository_owner.as_deref(),
            self.repository_name.as_deref(),
        )
    }
}

/// Provisioning mode of a workspace checkout (`Workspace.checkoutMode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckoutMode {
    /// Linked git worktree of the source repository.
    Worktree,
    /// Standalone copy-on-write clone of the source repository directory.
    Cow,
    /// Standalone plain git repository: a local clone hydrated from the repo
    /// cache (non-CoW filesystems), or an `isNewRepo` initialization working
    /// directly in the repository folder (no worktree provisioned).
    Direct,
}

/// Disk footprint of a workspace's daemon-managed directory
/// (`Workspace.diskUsage`). Reports **physical (allocated) bytes** — sparse
/// regions excluded, hard links deduped within one walk — so the number is an
/// upper bound for CoW-clone checkouts (clone-shared extents count at full
/// size in every workspace that references them).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceDiskUsage {
    /// Physical (allocated) bytes for the whole workspace folder.
    pub bytes: u64,
    /// Regular files that contributed bytes (hard-link duplicates once).
    pub file_count: u64,
    /// RFC-3339 wall-clock time the walk completed.
    pub computed_at: String,
    /// Per top-level entry of the workspace folder, sorted by bytes desc
    /// (loose top-level files grouped under `"other"`).
    pub breakdown: Vec<DiskUsageBreakdownEntry>,
}

/// One top-level entry of a workspace folder's disk-usage breakdown
/// (directory name, or `"other"` for loose files).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiskUsageBreakdownEntry {
    pub name: String,
    pub bytes: u64,
    pub file_count: u64,
}

/// Fixed timestamp for the synthetic Chief workspace (TS
/// `CHIEF_WORKSPACE_TIMESTAMP` in `workspace.repository.ts`). Chief is not a
/// real workspace on disk, so its `createdAt` / `updatedAt` / `lastActivity`
/// are pinned to a stable epoch rather than the daemon's clock.
pub const CHIEF_WORKSPACE_TIMESTAMP: &str = "2026-01-01T00:00:00.000Z";

/// Return the synthesized "Chief of Staff" [`Workspace`] (TS
/// `getChiefWorkspace` in `workspace.repository.ts`). Chief has no
/// repository, worktree, branch, or card aggregates: it is a daemon-known
/// virtual scope for Chief-of-Staff agents that never appears in
/// `workspace.list` and is never persisted, but `workspace.get` returns
/// this shape and `agent.create` accepts its id as the workspace scope.
#[must_use]
pub fn chief_workspace() -> Workspace {
    Workspace {
        id: WorkspaceId::chief(),
        title: "Assistant".to_string(),
        created_at: CHIEF_WORKSPACE_TIMESTAMP.to_string(),
        updated_at: CHIEF_WORKSPACE_TIMESTAMP.to_string(),
        last_activity: Some(CHIEF_WORKSPACE_TIMESTAMP.to_string()),
        ..Default::default()
    }
}

/// A monetary cost figure attached to a token tally (PROTOCOL §5.23), sourced
/// from the ACP `usage_update` session notification's `cost` object. `amount`
/// is the cumulative spend and `currency` an ISO 4217 code (e.g. `"USD"`).
/// Only providers that report cost populate it — absence is never coerced to
/// zero.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageCost {
    pub amount: f64,
    pub currency: String,
}

impl UsageCost {
    /// Pairwise cost merge used where at most two figures combine (the
    /// recreate baseline fold and the `baseline + snapshot` per-agent tally):
    /// matching currencies sum, a (pathological) mismatch keeps the larger
    /// amount (ties keep `lhs`, the banked baseline). Absent operands
    /// contribute nothing.
    ///
    /// The mismatch arm is deliberately lossy and, unlike the bucket roll-up
    /// (which sums per currency before picking the dominant one), it is
    /// applied iteratively: each ACP session recreate re-merges into the
    /// banked baseline, so an agent that switches to a cheaper-per-session
    /// currency discards the new currency's spend one fold at a time. That is
    /// an accepted consequence of storing a single figure — a cross-currency
    /// numeric comparison is semantically meaningless and the daemon never
    /// invents a conversion rate.
    #[must_use]
    pub fn merge(lhs: Option<&UsageCost>, rhs: Option<&UsageCost>) -> Option<UsageCost> {
        match (lhs, rhs) {
            (None, None) => None,
            (Some(c), None) | (None, Some(c)) => Some(c.clone()),
            (Some(a), Some(b)) => Some(if a.currency == b.currency {
                UsageCost {
                    amount: a.amount + b.amount,
                    currency: a.currency.clone(),
                }
            } else if b.amount > a.amount {
                b.clone()
            } else {
                a.clone()
            }),
        }
    }
}

/// The consumption counters of a token tally (PROTOCOL §5.23 / §19.1), plus
/// the optional provider-reported cost. Reused for the per-agent, per-model,
/// and workspace-wide rollups.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsageTotals {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    /// Cumulative reasoning ("thought") tokens, sourced from the end-of-turn
    /// ACP `PromptResponse.usage.thoughtTokens` field (not the `usage_update`
    /// notification, which carries only `used`/`size`/`cost`). DISJOINT from
    /// `outputTokens`: providers whose wire report is a subset (codex, grok)
    /// have it carved out of `outputTokens` at ingestion, so summing all five
    /// counters yields the correct total (intent-hq/intent#3796). Omitted
    /// (not `0`) when nothing reported any, so clients that predate the field
    /// see the previous shape byte-for-byte.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub thought_tokens: u64,
    /// Cumulative cost, present only when at least one contributing session
    /// reported one via ACP `usage_update`. Omitted (not `null`) otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<UsageCost>,
}

/// Context-window occupancy of an agent's ACP session (PROTOCOL §5.5), from
/// the latest `usage_update` notification's required `used`/`size` fields
/// (intent-hq/intent#3797). Point-in-time occupancy (input + cache tokens vs.
/// the model's context window) — a UI signal, never a token-tally input.
/// Latest-wins and persisted (intent-hq/intent#10787): it survives a daemon
/// restart and is cleared on delete and on a fresh-context session recreate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextUsage {
    /// Tokens currently in the session's context window.
    pub used: u64,
    /// Total context window size in tokens.
    pub size: u64,
    /// RFC-3339 timestamp of the report this snapshot came from.
    pub updated_at: String,
    /// RFC-3339 time the provider's prompt cache expires: `updated_at` plus
    /// [`Self::cache_lifetime_ms`] (intent-hq/intent#10787). Set by the
    /// service projection; omitted when not computed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_expires_at: Option<String>,
    /// The prompt-cache lifetime used for [`Self::cache_expires_at`], in ms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_lifetime_ms: Option<u64>,
}

// serde's `skip_serializing_if` requires a `fn(&T) -> bool` signature.
#[expect(clippy::trivially_copy_pass_by_ref)]
fn is_zero(value: &u64) -> bool {
    *value == 0
}

impl TokenUsageTotals {
    /// Whether every consumption counter is zero, i.e. this tally carries
    /// no token report at all. A persisted session snapshot in that state is a
    /// cost-only report (§5.23) and MUST NOT suppress the per-message token
    /// fallback for a provider that never sends an end-of-turn token report.
    pub(crate) fn counters_are_zero(&self) -> bool {
        self.input_tokens == 0
            && self.output_tokens == 0
            && self.cache_read_tokens == 0
            && self.cache_creation_tokens == 0
            && self.thought_tokens == 0
    }
}

/// Whether a session's persisted recreate `baseline` / current-session
/// `snapshot` pair carries an actual token report, i.e. whether the per-agent
/// tally uses it instead of falling back to summing per-message usage
/// metadata (§5.23). An all-zero-counter part counts as "no report": a
/// cost-only `usage_update` persist writes exactly that shape, and treating it
/// as a report would silently zero the counters of a provider that never sends
/// the end-of-turn token report. Shared by the store's usage-row fetch (which
/// hydrates message contents only for fallback sessions, monorepo#738) and the
/// tally itself, so the two decisions can never drift apart.
#[must_use]
pub fn token_usage_reported(
    baseline: Option<&TokenUsageTotals>,
    snapshot: Option<&TokenUsageTotals>,
) -> bool {
    let reported = |t: Option<&TokenUsageTotals>| t.is_some_and(|t| !t.counters_are_zero());
    reported(baseline) || reported(snapshot)
}

/// Maximum number of individual agents retained in [`TokenUsage::by_agent_id`],
/// [`TokenUsage::by_agent_model`], and [`TokenUsage::agent_names`] (PROTOCOL §5.23).
/// Additional active agents are rolled into [`TOKEN_USAGE_OTHER_AGENT_ID`] so
/// `workspace.getTokenUsage` and `workspace:tokenUsage-changed` stay bounded O(1)
/// regardless of how many sessions a workspace accumulates.
pub const TOKEN_USAGE_MAX_AGENTS: usize = 50;

/// Synthetic agent bucket key holding the rolled-up usage of active agents
/// beyond [`TOKEN_USAGE_MAX_AGENTS`] (PROTOCOL §5.23).
pub const TOKEN_USAGE_OTHER_AGENT_ID: &str = "other";

/// Durable token-usage snapshot returned by `workspace.getTokenUsage` and pushed
/// via `workspace:tokenUsage-changed` (PROTOCOL §5.23 / §6.5). `byAgentId` keys
/// are `agent-{uuid}` (plus [`TOKEN_USAGE_OTHER_AGENT_ID`] when capped);
/// `byModel` keys are the effective model name (`"unknown"` fallback);
/// `lastScanAt` is the RFC-3339 timestamp of the last internal scan (`null`
/// before the first scan).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsage {
    pub by_agent_id: BTreeMap<String, TokenUsageTotals>,
    pub totals: TokenUsageTotals,
    pub by_model: BTreeMap<String, TokenUsageTotals>,
    /// Sparse, deterministic agent × model projection. `None` means the
    /// persisted snapshot predates this additive field; new materializations
    /// always write `Some`, including `Some([])` for an empty workspace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by_agent_model: Option<Vec<TokenUsageCrossFilterRow>>,
    /// Display name per `byAgentId` key (§5.23), so clients can label usage
    /// rows for agents they have not loaded (retired, unloaded delegated,
    /// pending delete). Keys are a subset of `by_agent_id`; sessions whose
    /// trimmed name is empty are omitted, and an empty map is omitted from
    /// the wire. Snapshots persisted before this field deserialize to empty.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub agent_names: BTreeMap<String, String>,
    pub last_scan_at: Option<String>,
}

/// One sparse cell in [`TokenUsage::by_agent_model`] (PROTOCOL §5.23).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsageCrossFilterRow {
    pub agent_id: String,
    pub model: String,
    pub totals: TokenUsageTotals,
    pub human_messages: u64,
    pub agent_messages: u64,
}

/// Coarse project classification for worktree setup (PROTOCOL §5.25), detected
/// from a manifest file. The source detector additionally distinguishes package
/// managers (npm/yarn/pnpm, pip/poetry); the BE collapses to this coarse enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProjectType {
    Node,
    Python,
    Go,
    Rust,
    Ruby,
}

/// Who authored a [`SetupScript`] body (PROTOCOL §5.25): `user` for a hand-saved
/// script (`saveSetupScript`) or `agent` for an AI-assisted draft
/// (`generateSetupScript`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SetupScriptGeneratedBy {
    User,
    Agent,
}

/// Durable per-workspace worktree setup script (PROTOCOL §5.25). Persisted on the
/// `setupScript` field of the `Workspace`; returned by `workspace.getSetupScript`,
/// `saveSetupScript`, and `generateSetupScript`. `updatedAt` is the last-write
/// epoch-ms; `generatedBy` records whether the body was hand-written or drafted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetupScript {
    pub script: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_type: Option<ProjectType>,
    pub updated_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated_by: Option<SetupScriptGeneratedBy>,
}

/// Lifecycle state of a workspace's setup stage (§6.5 `workspace:setup:*`),
/// as tracked in the daemon's in-memory per-workspace map and surfaced to
/// agents through `ws.workspace.details().setupStatus`. Never persisted: a
/// workspace with no record (created before the daemon booted) reads
/// [`Unknown`](Self::Unknown).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkspaceSetupState {
    /// The worktree exists; the effective setup script is not yet resolved.
    Pending,
    /// A setup script was resolved and its terminal spawned.
    Running,
    /// The script exited `0`.
    Completed,
    /// The script exited non-zero, or failed before/at spawn (no exit code).
    Failed,
    /// No effective script (or no worktree): the stage never ran.
    Skipped,
    /// No record for this workspace in the current daemon lifetime.
    Unknown,
}

/// Snapshot of a workspace's setup stage: the [`WorkspaceSetupState`] plus
/// the details known at that point. Optional fields are omitted (never
/// `null`) when not applicable to the state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceSetupStatus {
    pub state: WorkspaceSetupState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
}

impl WorkspaceSetupStatus {
    /// The bare status for `state` with every optional detail omitted.
    #[must_use]
    pub fn new(state: WorkspaceSetupState) -> Self {
        Self {
            state,
            exit_code: None,
            terminal_id: None,
            started_at: None,
            finished_at: None,
        }
    }

    /// The status of a workspace with no record: `state: "unknown"`.
    #[must_use]
    pub fn unknown() -> Self {
        Self::new(WorkspaceSetupState::Unknown)
    }
}

/// Script mode for repo scripts (service = long-running, command = run-once).
/// Matches `RepoScript.mode` in `cloudlands-fe/src/shared/types/repo-config.types.ts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RepoScriptMode {
    Service,
    Command,
}

/// Script category for repo scripts. Matches `RepoScript.category` in
/// `cloudlands-fe/src/shared/types/repo-config.types.ts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RepoScriptCategory {
    Dev,
    Build,
    Test,
    Lint,
    Typecheck,
    Format,
    Storybook,
    Other,
}

/// Per-repository script definition (FE-parity with `RepoScript` in
/// `cloudlands-fe/src/shared/types/repo-config.types.ts`). Part of the
/// committable `.intent/config.json` file. Scripts can be seeded into
/// workspace script storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoScript {
    pub name: String,
    pub command: String,
    pub mode: RepoScriptMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<RepoScriptCategory>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_start: Option<bool>,
    /// Unknown/extra keys preserved on round-trip to avoid dropping fields other tools add.
    #[serde(flatten, default)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

/// Per-repository configuration stored in `.intent/config.json` in a repo root.
/// FE-parity with `RepoConfig` in `cloudlands-fe/src/shared/types/repo-config.types.ts`.
/// All fields are optional; missing fields fall back to global app settings or none.
/// Unknown JSON keys are preserved on read→write round-trip.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct RepoConfig {
    /// Branch prefix for new workspaces created from this repo (e.g. "feature/").
    /// Overrides the global branch prefix setting.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch_prefix: Option<String>,

    /// Default setup script to run after creating a git worktree.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub setup_script: Option<String>,

    /// General instructions for AI agents working in this repo, appended to system prompt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,

    /// Script to run the project in development mode (for agents to start dev servers).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_script: Option<String>,

    /// Script to run when archiving/cleaning up a workspace (runs before worktree removal).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archive_script: Option<String>,

    /// Command run in a fresh clone of the daemon's cached copy of this repo
    /// (download deps, a baseline build) before the clone replaces the cache,
    /// so copy-on-write workspace checkouts start with those files.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_warm_script: Option<String>,

    /// Shared script definitions for this repo (bootstrap workspace scripts from config).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scripts: Option<Vec<RepoScript>>,

    /// Unknown/extra keys preserved on round-trip to avoid dropping fields other tools add.
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

/// One chat-context attachment for a workspace (PROTOCOL §5.1 —
/// `workspace.getContext` / `updateContext`). The daemon treats the item as an
/// opaque JSON blob authored by the FE (`ContextItem` union in
/// `packages/cloudlands-fe/src/features/context/types.ts` — notes, linear /
/// github / sentry issues, browser URLs) and only pulls `id` out for keying
/// and ordering. All other fields round-trip verbatim via
/// `#[serde(flatten)]`, so provider-specific extras (`identifier`, `number`,
/// `favicon`, …) reach the FE without the daemon needing a matching Rust
/// union.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextItem {
    pub id: String,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Persisted task↔agent linkage (PROTOCOL §5.4 — `task.linkAgent` /
/// `unlinkAgent` / `listAgentLinks`, §6.5 `task:agent-linked` /
/// `task:agent-unlinked`). Migrates the renderer-only
/// `localStorage["task-agent-associations:{workspaceId}"]` store into
/// daemon-owned rows. `taskKey` is the FE's association key
/// (`association.taskKey ?? association.taskText`); `taskText` records the
/// human-readable checkbox text at link time; `createdAt` is epoch-ms (FE
/// parity with `TaskAgentAssociation.createdAt: number`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentLink {
    pub workspace_id: WorkspaceId,
    pub note_id: NoteId,
    pub task_key: String,
    pub task_text: String,
    pub agent_id: String,
    pub created_at: i64,
}

/// `Workspace.taskStats` card aggregate (§9.1; TS `WorkspaceTaskStats`). Ports
/// the canonical `computeTaskStats` (`task-stats.ts`): `total` excludes
/// `cancelled`, `completed` counts `complete`, and `inProgress` counts
/// `in_progress` + `review_required`. The optional renderer-only per-task
/// `tasks` array is omitted (the server source-of-truth emits only the counts).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceTaskStats {
    pub total: usize,
    pub completed: usize,
    pub in_progress: usize,
}

/// Extract the spec-linked task-note ids from a spec note's markdown body
/// (`[text](intent://local/task/{id})`), mirroring the TS `extractSpecTaskIds`
/// (`TASK_LINK_REGEX_FLEXIBLE`). Shared by the enriched `taskStats` path
/// (intent-services `compute_task_stats`) and the cheap store-level counting
/// query (`Store::count_task_stats`) so the two stay in lock-step.
#[must_use]
pub fn extract_spec_task_ids(content: &str) -> std::collections::HashSet<String> {
    const MARKER: &str = "(intent://local/task/";
    let mut ids = std::collections::HashSet::new();
    let mut rest = content;
    while let Some(pos) = rest.find(MARKER) {
        let after = &rest[pos + MARKER.len()..];
        match after.find(')') {
            Some(end) => {
                let id = &after[..end];
                if !id.is_empty() {
                    ids.insert(id.to_string());
                }
                rest = &after[end + 1..];
            }
            None => break,
        }
    }
    ids
}

/// One entry of [`WorkspaceAgentSummary::agents`] (§5.5 card; TS
/// `WorkspaceAgentInfo`). The live iOS `WorkspaceStore.parseWorkspace` decodes
/// `id`/`name`/`status`/`isStreaming`/`isResponding` as non-optional and
/// `specialist`/`lastActivity` as optional. `status` carries the same wire
/// strings as `agent.list`; `isStreaming`/`isResponding` are always `false`
/// (the headless backend has no live stream state — `status` carries liveness,
/// matching the `AgentLite` iOS wire-shape parity decision). `parentAgentId`
/// (v2.9, additive) is the delegating/spawning agent — the same session value
/// surfaced as `metadata.createdByAgentId` on full `agent.get` loads — omitted
/// for root agents so cards can draw the delegation tree from the summary.
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceAgentInfo {
    pub id: AgentId,
    pub name: String,
    pub status: AgentStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub specialist: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_activity: Option<String>,
    pub is_streaming: bool,
    pub is_responding: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<AgentId>,
    /// The session's persisted `is_background` flag (the same value served
    /// as `metadata.isBackground` on `agent.list`/`agent.get`, §5.5), so
    /// clients can gate background agents from the summary alone. Additive
    /// (monorepo#3789): omitted when `false`, never `false` on the wire.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_background: bool,
    /// The session's persisted `notifications_muted` flag (the same value
    /// served as `AgentLite.notificationsMuted`). Additive: omitted when
    /// `false`, never `false` on the wire.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub notifications_muted: bool,
}

/// `Workspace.agentSummary` card aggregate. The iOS coverflow reads the richer
/// `{ count, agents }` object (the live `WorkspaceStore.parseWorkspace`
/// consumer); `agentIds` is additionally emitted alongside it for forward-compat
/// with the TS `WorkspaceAgentIdSummary { agentIds }` (a future
/// desktop-on-intentd reads `agentSummary?.agentIds ?? []`). `agentIds` lists
/// the same agents used to build `agents` in the same order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceAgentSummary {
    pub count: usize,
    pub agents: Vec<WorkspaceAgentInfo>,
    pub agent_ids: Vec<AgentId>,
}

/// One entry of [`WorkspaceDiffSummary::files`] (TS `WorkspaceDiffSummaryFile`).
/// The on-demand workspace card summary emits an empty `files` array (per-file
/// detail is fetched via the dedicated diff endpoints), but the type matches the
/// TS wire shape for completeness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceDiffSummaryFile {
    pub path: String,
    /// `create` | `modify` | `delete` | `rename` (TS `DiffSummaryFileAction`).
    pub action: String,
    pub additions: usize,
    pub deletions: usize,
}

/// `Workspace.diffSummary` card aggregate (§9.1; TS `WorkspaceDiffSummary`).
/// Ports the on-demand `computeWorkspaceDiffSummary` (`workspace-summaries.ts`):
/// `totalFiles` counts changed-vs-`HEAD` (staged+unstaged) plus untracked files;
/// `totalAdditions`/`totalDeletions` sum line stats over the tracked changes.
/// iOS reads `totalFiles`; `files` mirrors the on-demand source (empty array).
/// Omitted from a workspace when there are no changes (or no git worktree).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceDiffSummary {
    pub schema_version: u32,
    pub updated_at: String,
    pub total_files: usize,
    pub total_additions: usize,
    pub total_deletions: usize,
    pub files: Vec<WorkspaceDiffSummaryFile>,
}

/// Wire input for `workspace.create` (PROTOCOL §5.1). All fields are optional;
/// the service fills ids/timestamps/defaults. `initialAgent` carries the full
/// agent payload for daemon-owned initial-agent orchestration; its `prompt`
/// also seeds the auto-generated branch slug (TS `generateLocalSlug` parity).
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct WorkspaceCreate {
    /// Original native pre-workspace checkout selection. Mutually exclusive
    /// with caller-supplied repository/clone/worktree paths and legacy URLs.
    pub repository_checkout: Option<crate::repository_checkout::CheckoutSelection>,
    pub title: Option<String>,
    pub status_message: Option<String>,
    pub branch: Option<String>,
    pub base_ref: Option<String>,
    pub base_commit_sha: Option<String>,
    pub tags: Option<Vec<String>>,
    pub path: Option<String>,
    pub repository_path: Option<String>,
    pub repository_owner: Option<String>,
    pub repository_name: Option<String>,
    pub worktree_path: Option<String>,
    pub scope: Option<String>,
    /// Opt out of the isolated checkout (worktree or `CoW` clone) and work
    /// directly in the repository folder. Canonical wire name is
    /// `skipIsolation`; `skipWorktree` is the deprecated pre-CoW alias
    /// (either set ⇒ direct mode). The persisted column keeps its historical
    /// `skip_worktree` name (`Workspace.skipWorktree`) — no DB migration.
    #[serde(alias = "skipWorktree")]
    pub skip_isolation: Option<bool>,
    pub setup_script: Option<String>,
    pub is_remote: Option<bool>,
    pub default_model: Option<String>,
    /// Git remote used to resolve `baseRef` when provisioning the worktree
    /// (default `origin`; e.g. `upstream` for forks). Not persisted.
    pub remote: Option<String>,
    /// Skip the base-branch fetch a local-repo worktree / `CoW` create runs
    /// before checkout (PROTOCOL §5.1 worktree provisioning; §9.2): the base
    /// resolves from local state, so a branch base starts at the existing
    /// `refs/remotes/<remote>/<baseRef>` as last fetched. Used by "Continue
    /// from last-fetched" after `base-refresh-failed`. Default `false`; not
    /// persisted.
    pub skip_base_refresh: Option<bool>,
    /// GitHub-style clone URL (https or ssh). When set and `repositoryPath` is
    /// not already an existing local git repo, the daemon clones the URL into
    /// `clonePath` (or a default derived from the workspaces root) *before*
    /// worktree provisioning, and the resulting checkout becomes the
    /// workspace's `repositoryPath` (PROTOCOL §5.1).
    pub github_url: Option<String>,
    /// Optional clone target directory used when `githubUrl` is set. Defaults
    /// to `<workspaces_root>/clones/<repo-name>` when omitted.
    pub clone_path: Option<String>,
    /// New-project flow (PROTOCOL §5.1, intent-hq/monorepo#962): when `true`,
    /// `repositoryPath` is set, no `githubUrl` clone is in play, and the path
    /// is not already a local git repository, the daemon initializes the
    /// directory as a git repository (`git init -b main` + seeded initial
    /// commit) before branch naming and worktree provisioning. Absent/false
    /// keeps the legacy behavior (non-git paths skip provisioning); `true` on
    /// an existing git repo is a no-op.
    pub is_new_repo: Option<bool>,
    /// Plain-folder mode (§5.1 "Plain-folder workspaces"): `true` creates a
    /// workspace that works directly in the non-git folder named by
    /// `repositoryPath` — an existing folder (row only) or a new one (the
    /// daemon creates that one directory, no `.git`). Refused with git-only
    /// options or a path the folder cannot live at. `false` / absent keeps
    /// the legacy behavior exactly.
    pub plain_folder: Option<bool>,
    /// Workspace lineage (§5.1 "Workspace lineage"): the parent workspace.
    /// The service validates it before any side effect
    /// (`parent-workspace-not-found`) and persists it on the row. A wire
    /// `null` reads as absent.
    pub parent_workspace_id: Option<String>,
    /// Client-supplied correlation id (PROTOCOL §5.1): when present, every
    /// `git:clone:progress` / `git:clone:done` frame this create emits echoes
    /// it as `data.progressId`, and provisioning paths that stream nothing
    /// today (worktree / `CoW` / direct) emit milestone frames. Absent keeps
    /// the legacy event behavior exactly. Never persisted.
    pub progress_id: Option<String>,
    /// Issue/PR context links from the initializer's context mentions (§5.1).
    /// Validated and bounded by the service; persisted on the workspace row
    /// and returned as `Workspace.contextLinks`.
    pub context_links: Option<Vec<ContextLink>>,
    /// Persisted PR number when no PR-kind `contextLinks` entry already supplies
    /// one (§5.1, `workspaceCreateAtomic: 1`). Must be positive; disallowed with
    /// `plainFolder: true`.
    pub pr_number: Option<u64>,
    /// When `true` on a local `skipIsolation: true` create (`!plainFolder`,
    /// `!isNewRepo`), pull the source repository's branch before inserting the
    /// workspace row (§5.1, `workspaceCreateAtomic: 1`). Not persisted.
    pub pull_source_branch: Option<bool>,
    /// Initial agent payload (full shape; `prompt` also seeds the branch slug).
    pub initial_agent: Option<WorkspaceCreateInitialAgent>,
    /// Import an existing provider session as the workspace's initial agent
    /// inside this create op (§5.1, `workspaceCreateAtomic: 1`). Mutually
    /// exclusive with `initialAgent`. Boxed to keep `WorkspaceCreate` compact.
    pub import_session: Option<Box<WorkspaceCreateImportSession>>,
    /// Daemon-internal provenance echoed on the `workspace:created` event as
    /// `data.origin` (PROTOCOL §6.5). Never read from the wire
    /// (`#[serde(skip)]`) and never persisted: only in-process callers that
    /// create a workspace on someone's behalf (`ws.workspace.applyProposal`)
    /// set it, so clients can surface the new workspace next to its source.
    #[serde(skip)]
    pub origin: Option<WorkspaceCreateOrigin>,
    /// Wire `origin` param (PROTOCOL §5.1 "Proposal origin",
    /// intent-hq/intent#8086): the proposal card a client's create applies.
    /// The service validates it, derives the source workspace from the
    /// agent, records it as [`Self::origin`] and resolves the proposal
    /// `applied` after a successful create. Its shape is always validated;
    /// it is otherwise ignored when an in-process caller already set
    /// [`Self::origin`] (such callers clear it to be safe).
    #[serde(rename = "origin")]
    pub origin_request: Option<WorkspaceCreateOriginRequest>,
}

/// Params of `github.repos.create` (§5.27 "Creating repositories"). The
/// router validates `owner` / `name` as GitHub slugs before any forge request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GithubRepoCreate {
    pub owner: String,
    pub name: String,
    /// Absent → `true`.
    pub private: bool,
    /// Passed through only when non-blank.
    pub description: Option<String>,
}

/// Provenance of a `workspace.create` (see [`WorkspaceCreate::origin`]),
/// serialized verbatim as the `workspace:created` event's `data.origin`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum WorkspaceCreateOrigin {
    /// Created by applying a `workspace-create` proposal that the agent
    /// `agentId` emitted in workspace `sourceWorkspaceId`.
    #[serde(rename_all = "camelCase")]
    Proposal {
        proposal_id: String,
        agent_id: AgentId,
        source_workspace_id: WorkspaceId,
    },
}

/// Wire shape of `workspace.create`'s `origin` param (PROTOCOL §5.1). Only
/// `kind: "proposal"` exists; any other `kind` fails deserialization
/// (`-32602`). A client-sent `sourceWorkspaceId` is ignored: the daemon
/// derives it from the agent's session.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum WorkspaceCreateOriginRequest {
    /// The `workspace-create` proposal `proposalId` (its `pendingProposals`
    /// key) that agent `agentId` emitted.
    #[serde(rename_all = "camelCase")]
    Proposal {
        agent_id: String,
        proposal_id: String,
    },
}

/// The `initialAgent` sub-object of `workspace.create` (PROTOCOL §5.1). Full
/// agent payload mirroring `agent.create` (§5.5) so the daemon can own
/// initial-agent creation and prompt delivery inside the create op; agent ids
/// are server-assigned (a client-supplied `agentId` is rejected `-32602` at
/// the transport boundary), and `prompt` doubles as the branch-slug seed (TS
/// `generateLocalSlug` parity).
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct WorkspaceCreateInitialAgent {
    /// Opt in to remembering a successful manual initial-agent selection.
    pub remember_specialist: Option<bool>,
    /// False marks a client-supplied name as a generated placeholder.
    pub name_explicitly_set: Option<bool>,
    pub prompt: Option<String>,
    pub name: Option<String>,
    /// Bare model id (no `provider:` prefix — compound ids are rejected
    /// `-32602` at the wire boundary, PROTOCOL §5.5); pair with `provider`.
    pub model: Option<String>,
    /// Creation-time effort, with the same resolution as `agent.create`.
    /// A present blank string clears effort instead of inheriting defaults.
    pub reasoning_effort: Option<String>,
    pub specialist: Option<String>,
    pub provider: Option<String>,
    pub behavior_prompt: Option<String>,
    pub agent_type: Option<String>,
    pub context_references: Option<serde_json::Value>,
    pub image_blocks: Option<serde_json::Value>,
    pub file_blocks: Option<serde_json::Value>,
    /// Staged files/images to place into the new workspace's attachment
    /// registry before the initial agent persists and starts its first turn
    /// (§5.1, `workspaceCreateAtomic: 1`).
    pub attachments: Option<Vec<WorkspaceCreateAttachment>>,
    pub metadata: Option<serde_json::Value>,
    /// Start the initial agent on another machine (the closed placement
    /// object of `agent.create`); omitted means local, `null` is `-32602`.
    #[serde(deserialize_with = "present_placement")]
    pub placement: Option<crate::placement::AgentPlacement>,
}

/// Whether a [`WorkspaceCreateAttachment`] becomes a canonical `fileBlocks`
/// entry or a canonical `imageBlocks` entry on the initial turn.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum WorkspaceCreateAttachmentKind {
    #[default]
    File,
    Image,
}

/// One attachment carried inside `workspace.create` (§5.1,
/// `workspaceCreateAtomic: 1`), placed into the new workspace's attachment
/// registry before the initial agent starts its first turn.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct WorkspaceCreateAttachment {
    pub kind: WorkspaceCreateAttachmentKind,
    pub file_name: String,
    pub mime_type: Option<String>,
    pub data: Option<String>,
    pub source_path: Option<String>,
    pub upload_id: Option<String>,
}

/// Wire input for `workspace.create`'s `importSession` (§5.1,
/// `workspaceCreateAtomic: 1`): import an existing provider session as the
/// workspace's initial agent and optionally send the first message with
/// attachments in one RPC.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct WorkspaceCreateImportSession {
    pub provider: String,
    pub session_id: String,
    pub name: Option<String>,
    pub prompt: Option<String>,
    pub context_references: Option<serde_json::Value>,
    pub image_blocks: Option<serde_json::Value>,
    pub file_blocks: Option<serde_json::Value>,
    pub attachments: Option<Vec<WorkspaceCreateAttachment>>,
}

/// Result summary for a `workspace.create { importSession }` (§5.1,
/// `workspaceCreateAtomic: 1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceCreateImportedSession {
    pub session_id: String,
    pub forked: bool,
    pub message_count: usize,
}

/// A present `placement` must be the placement object: `null` is refused
/// rather than read as omitted.
fn present_placement<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<crate::placement::AgentPlacement>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    crate::placement::AgentPlacement::deserialize(deserializer).map(Some)
}

/// Why `workspace.create`'s placed initial agent could not start after the
/// workspace committed: the `-32603` `launch-failed` error the create
/// reports instead of a result, kept with the idempotent result so a keyed
/// retry replays it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitialAgentLaunchFailure {
    /// Human message naming the machine and the cause.
    pub message: String,
    /// `error.data`: `{ code: "launch-failed", retryable, workspaceId,
    /// launch: { agentId, state }, cause: { code, message } }`.
    pub data: serde_json::Value,
}

/// Result of `workspace.create` (PROTOCOL §5.1): the created workspace plus,
/// when the request carried an `initialAgent`, the created agent's `AgentLite`
/// wire projection (the same shape as the `agent.create` result's `agent`).
/// The agent row is persisted whenever `initialAgent` is present; the first
/// turn only starts when a non-empty prompt was supplied. Serialized verbatim
/// as the RPC result object.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceCreateResult {
    pub workspace: Workspace,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_agent: Option<serde_json::Value>,
    /// Outcome of `workspace.create { importSession }` (§5.1,
    /// `workspaceCreateAtomic: 1`), paired with `initialAgent`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub imported_session: Option<WorkspaceCreateImportedSession>,
    /// What this request's wire `origin` did (PROTOCOL §5.1 "Proposal
    /// origin"): present whenever the request carried a well-formed
    /// `origin`, so a client knows the daemon handled the card and must not
    /// fall back to its own `agent.resolveProposal` — except after a failed
    /// resolution write of an accepted origin, where it is omitted so that
    /// fallback retries. Computed per request (an idempotent replay reports
    /// its own `origin`), never persisted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proposal_origin: Option<WorkspaceCreateProposalOutcome>,
    /// The launch notice of an initial agent started on another machine
    /// (the `agent.create` `notice` text).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice: Option<String>,
    /// Set when the placed initial agent could not start after the
    /// workspace committed: the create then fails with this error. Never on
    /// the wire as a result field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_agent_launch_failure: Option<InitialAgentLaunchFailure>,
}

/// `workspace.create` result `proposalOrigin` (PROTOCOL §5.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceCreateProposalOutcome {
    /// The request's `origin.proposalId`.
    pub proposal_id: String,
    /// The proposal's persisted outcome after this create: `"applied"` or
    /// `"dismissed"` (an earlier resolution is kept), or `"notResolved"`
    /// when the daemon declined the origin (unknown agent, no access, not a
    /// pending `workspace-create` card, or another card's idempotency key).
    pub outcome: String,
}

/// [`WorkspaceCreateProposalOutcome::outcome`] when the daemon declined the
/// origin and left the proposal as it was.
pub const PROPOSAL_ORIGIN_NOT_RESOLVED: &str = "notResolved";

/// Wire input for `workspace.update` (PROTOCOL §5.1). Every field is optional;
/// an absent field leaves the stored value unchanged (`workspaceId` is supplied
/// separately by the router).
///
/// Serializes with `skip_serializing_if = "Option::is_none"` so the
/// `workspace:updated` change event only carries the fields the caller
/// actually asked to mutate.
///
/// Clearable optional fields (`pr_url`, `pr_number`, `pr_status`,
/// `active_pull_request`, `pull_requests`) use `Option<Option<T>>` so a wire
/// `null` deserializes to `Some(None)` (explicit clear) and can be distinguished
/// from a missing field (`None`, no change). Callers pass `null` to drop the
/// stored value; the response `Workspace` still omits cleared optionals (§9.1
/// `skip_serializing_if`) rather than echoing `null`.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", default)]
pub struct WorkspaceUpdate {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status_message: Option<String>,
    /// Clearable status-screenshot asset id (intent-hq/monorepo#997): a wire
    /// `null` (`Some(None)`) clears the stored value, `Some(Some(id))` sets
    /// it, missing (`None`) leaves it untouched.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_field"
    )]
    pub status_image_asset_id: Option<Option<String>>,
    /// Clearable Home label (§9.1 `Workspace.label`): a wire `null`
    /// (`Some(None)`) clears it, `Some(Some(label))` sets it (trimmed and
    /// validated by the service), missing (`None`) leaves it untouched.
    /// Owner-only — not in the collaborator-editable allowlist.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_field"
    )]
    pub label: Option<Option<String>>,
    /// Auto-archive opt-out (§5.1 `Workspace.autoArchiveDisabled`): `true`
    /// exempts the workspace from the automatic archive sweep, `false`
    /// re-enables it, missing leaves it untouched; an explicit `null` (or any
    /// other non-boolean) is a deserialize error (`-32602`). Owner-only — not
    /// in the collaborator-editable allowlist.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_field"
    )]
    pub auto_archive_disabled: Option<bool>,
    /// Declared "work is done" flag (§5.1 `Workspace.workDone`): `true` /
    /// `false` set it, missing leaves it untouched; an explicit `null` is a
    /// deserialize error (`-32602`). A call that clears `statusMessage`
    /// also clears it unless it sets `workDone: true`. Collaborator-editable
    /// with the rest of the card metadata.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_field"
    )]
    pub work_done: Option<bool>,
    /// `Workspace.plainFolder` is create-only (§5.1 "Plain-folder
    /// workspaces"): any `plainFolder` key on an update fails
    /// deserialization (`-32602`, `error.data.code = "invalid-params"`), so
    /// nothing is written. Never set on a successful parse and never
    /// serialized, so `workspace:updated` carries no `plainFolder` change.
    #[serde(
        default,
        skip_serializing,
        deserialize_with = "reject_plain_folder_update"
    )]
    pub plain_folder: Option<serde::de::IgnoredAny>,
    /// `Workspace.parentWorkspaceId` is create-only (§5.1 "Workspace
    /// lineage"); rejected like `plainFolder`.
    #[serde(
        default,
        skip_serializing,
        deserialize_with = "reject_parent_workspace_update"
    )]
    pub parent_workspace_id: Option<serde::de::IgnoredAny>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_commit_sha: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<WorkspaceStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository_owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// Toggle direct mode (no isolated checkout). Canonical wire name is
    /// `skipIsolation`; `skipWorktree` is the deprecated pre-CoW alias —
    /// matches [`WorkspaceCreate::skip_isolation`]. Serializes as
    /// `skipIsolation` in the `workspace:updated { changes }` delta. The
    /// persisted column keeps its historical `skip_worktree` name
    /// (`Workspace.skipWorktree`) — no DB migration.
    #[serde(skip_serializing_if = "Option::is_none", alias = "skipWorktree")]
    pub skip_isolation: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub setup_script: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_remote: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_field"
    )]
    pub pr_number: Option<Option<u64>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_field"
    )]
    pub pr_url: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_field"
    )]
    pub pr_status: Option<Option<PullRequestStatus>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_field"
    )]
    pub active_pull_request: Option<Option<PullRequestInfo>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_field"
    )]
    pub pull_requests: Option<Option<Vec<PullRequestInfo>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_activity: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attention: Option<WorkspaceAttention>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archived: Option<bool>,
}

/// `workspace.update` never writes `plainFolder` (§5.1): reject the key
/// whatever its value.
fn reject_plain_folder_update<'de, D>(
    _deserializer: D,
) -> std::result::Result<Option<serde::de::IgnoredAny>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Err(serde::de::Error::custom(
        "plainFolder is set only by workspace.create and cannot be changed",
    ))
}

/// `workspace.update` never writes `parentWorkspaceId` (§5.1): reject the
/// key whatever its value.
fn reject_parent_workspace_update<'de, D>(
    _deserializer: D,
) -> std::result::Result<Option<serde::de::IgnoredAny>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Err(serde::de::Error::custom(
        "parentWorkspaceId is set only by workspace.create and cannot be changed",
    ))
}

/// A field that is optional but, when present, must hold a non-null `T`:
/// missing (via `#[serde(default)]`) is `None`, a present value is
/// `Some(value)`, and a wire `null` fails like any other wrong type.
fn deserialize_present_field<'de, T, D>(deserializer: D) -> std::result::Result<Option<T>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// Deserialize a JSON `null` as `Some(None)` (explicit clear) and a missing
/// field as `None` (no change), so `Option<Option<T>>` on [`WorkspaceUpdate`]
/// can distinguish the two. A present non-null value maps to `Some(Some(v))`.
#[expect(clippy::option_option)] // the nesting IS the absent-vs-null distinction
fn deserialize_optional_field<'de, T, D>(
    deserializer: D,
) -> std::result::Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<T>::deserialize(deserializer)?))
}

/// Additional per-note metadata that ships nested under `metadata` on the wire
/// (§9.1). Mirrors the TS `NoteMetadata` shape; today only carries the optional
/// [`TaskMetadata`] for task notes. Kept as its own struct so future fields
/// (author, session, etc.) land under `metadata.*` rather than at the top level.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskMetadata>,
}

impl NoteMetadata {
    /// True when no metadata field is populated; used by [`Note`]'s
    /// `skip_serializing_if` so plain notes omit the `metadata` key entirely.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.task.is_none()
    }
}

/// Note entity (§9.1). `metadata.task` carries serialized task metadata when
/// the note is a task; this slice treats it opaquely (stored as `task_json`
/// TEXT).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Note {
    pub id: NoteId,
    pub workspace_id: WorkspaceId,
    pub title: String,
    pub content: String,
    pub content_type: ContentType,
    pub tags: Vec<String>,
    pub is_pinned: bool,
    pub is_archived: bool,
    pub is_default: bool,
    pub parent_id: Option<NoteId>,
    pub visibility: NoteVisibility,
    #[serde(default, skip_serializing_if = "NoteMetadata::is_empty")]
    pub metadata: NoteMetadata,
    pub created_at: String,
    /// Monotonic version counter (§8.3). Bumped on every write; used as the
    /// `expectedVersion` optimistic-concurrency token. Existing rows default `0`.
    pub rev: i64,
    pub updated_at: String,
}

/// Task workflow status (§9.1). Serializes to the `snake_case` strings the TS
/// app uses (`not_started`, `in_progress`, …); these are also the stored forms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    #[default]
    NotStarted,
    Waiting,
    DiscussionNeeded,
    /// Agent reported a blocker it cannot resolve (`ws.agent.reportBlocker`).
    /// Non-terminal; excluded from `inProgress` in task-stats rollups, like
    /// `discussion_needed`.
    Blocked,
    InProgress,
    ReviewRequired,
    Complete,
    Cancelled,
}

/// Task-note metadata (§9.1). Present iff a [`Note`] is a task; serialized into
/// the note's `task_json` column. Field names/optionality match the TS
/// `TaskMetadata` so the wire object is identical.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskMetadata {
    pub status: TaskStatus,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assigned_agent_ids: Vec<AgentId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub acceptance_criteria: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_order: Option<i64>,
    /// Task-note ids this task depends on (hard ordering edges). Written via
    /// `task.setRelations` / `task.markAsTask`; cycle-checked at write time.
    /// Omitted on the wire when empty so pre-existing notes are unchanged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<NoteId>,
    /// Task-note ids this task conflicts with (advisory, symmetric by
    /// convention — no cycle check). Omitted on the wire when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicts_with: Vec<NoteId>,
    /// **Computed, never persisted** (monorepo#1979): the `depends_on` subset
    /// whose task note is not `complete` (missing and cancelled deps count as
    /// unmet — same rule as the `task.list` projection). Projected onto
    /// note-shaped reads/pushes at the service layer; stripped from
    /// `task_json` at store encode time. Omitted on the wire when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmet_depends_on: Vec<NoteId>,
}

/// Comment discriminant (§9.1). Serializes to the TS wire form (e.g.
/// `change-request`) and is stored verbatim in the `comment.kind` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CommentType {
    #[default]
    Comment,
    Suggestion,
    ChangeRequest,
    Question,
    Session,
}

/// Comment lifecycle status (§9.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CommentStatus {
    #[default]
    Open,
    Resolved,
    Accepted,
    Rejected,
    Pending,
}

/// Comment author kind (§9.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuthorType {
    #[default]
    User,
    Agent,
}

/// Anchor positioning kind for [`CommentAnchor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CommentAnchorType {
    #[default]
    Range,
    Point,
}

/// Where a comment attaches in a note (§9.1). Matches the TS `CommentAnchor`
/// shape (`type` + optional `startId`/`endId`/`pointId`); stored as
/// `comment.anchor_json`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentAnchor {
    #[serde(rename = "type")]
    pub kind: CommentAnchorType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub point_id: Option<String>,
}

/// Comment entity (§9.1; the TS `CommentV2` union flattened). The Rust field
/// `kind` serializes as `type` to match the TS wire (Rust reserves `type`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Comment {
    pub id: String,
    pub thread_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note_id: Option<NoteId>,
    #[serde(rename = "type")]
    pub kind: CommentType,
    pub content: String,
    pub author: String,
    pub author_type: AuthorType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_principal_id: Option<PrincipalId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_identity: Option<PrincipalIdentity>,
    pub status: CommentStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    /// Replies carry `None` — they anchor via their thread/parent
    /// (`thread_id`/`parent_id`), never independently (monorepo#729). Roots
    /// created by `comment.add` always carry an anchor, but legacy data can
    /// deviate either way: legacy-imported roots without a `markId` have no
    /// anchor, and replies stored before this contract change may still carry
    /// a (non-authoritative) clone of the parent's anchor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<CommentAnchor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_before: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_after: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggestion_original: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggestion_proposed: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// True when a subsequent note edit destroyed the anchor markers and
    /// recovery from the stored surrounding context (`anchor_before` /
    /// `anchor_after`) failed (reference
    /// `commentsRepository.update({ isOrphaned: true })` in
    /// `notes.service.ts` `applyEditEvent`). Serialized as camelCase
    /// `isOrphaned`; omitted when `None` (untouched rows). `Some(false)` is
    /// serialized explicitly so a healed comment can be signalled to clients.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_orphaned: Option<bool>,
    pub created_at: String,
    pub updated_at: String,
}

/// A comment thread: the comments sharing one `thread_id`, ordered by creation
/// time. Mirrors the TS `comment.getThread` result (`{ threadId, comments }`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentThread {
    pub thread_id: String,
    pub comments: Vec<Comment>,
}

/// Wire input for `note.create` (PROTOCOL §5.2). `title` is required; the
/// service fills ids/timestamps/defaults. Built by the router from request
/// params.
#[derive(Debug, Clone, Default)]
pub struct NoteCreate {
    pub title: String,
    pub content: Option<String>,
    pub tags: Option<Vec<String>>,
    pub parent_id: Option<String>,
}

/// Wire input for the CRUD `note.update` path (PROTOCOL §5.2). `content`
/// present → raw full-content set; otherwise `title`/`tags` metadata update.
#[derive(Debug, Clone, Default)]
pub struct NoteUpdateInput {
    pub content: Option<String>,
    pub title: Option<String>,
    pub tags: Option<Vec<String>>,
    /// Optimistic-concurrency gate: when `Some`, the write only succeeds if the
    /// note's current `rev` matches; absent → last-writer-wins (PROTOCOL §5.6).
    pub expected_version: Option<i64>,
    /// Truncated-read write guard (`baseContentBytes`): on the content arm,
    /// the UTF-8 size of the writer's base text; a mismatch with the stored
    /// content refuses the write (`Error::ContentBaseMismatch`). Ignored on
    /// the metadata arm.
    pub base_content_bytes: Option<u64>,
}

/// Wire input for `note.add` (PROTOCOL §5.2).
#[derive(Debug, Clone, Default)]
pub struct NoteAddInput {
    pub content: String,
    pub heading: Option<String>,
    pub position: Option<String>,
}

/// Wire input for `note.edit` (PROTOCOL §5.2).
#[derive(Debug, Clone, Default)]
pub struct NoteEditInput {
    pub old: String,
    pub new: String,
}

/// Wire input for `note.editLines` (PROTOCOL §5.2); 1-based inclusive lines.
#[derive(Debug, Clone, Default)]
pub struct NoteEditLinesInput {
    pub start: i64,
    pub end: i64,
    pub content: String,
}

/// Result of `note.create` — the created (post-auto-convert) note plus the
/// `@@@task` conversion outcome, matching the four content-write results.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteCreateResult {
    pub note: Note,
    pub converted_count: i64,
    pub created_task_note_ids: Vec<String>,
    /// One entry per task note created by the auto-conversion, in block
    /// order (parallel to `created_task_note_ids`).
    #[serde(default)]
    pub created_tasks: Vec<CreatedTaskEntry>,
    /// Non-fatal auto-conversion warnings (see
    /// [`TaskConvertBlocksResult::warnings`]).
    #[serde(default)]
    pub warnings: Vec<String>,
}

impl<'de> Deserialize<'de> for NoteCreateResult {
    /// Legacy-tolerant decode: `note.create` idempotency records persisted
    /// before the conversion fields existed contain a serialized bare `Note`,
    /// so a replay of a pre-upgrade key must still decode. A bare note maps
    /// to a zeroed conversion outcome; the current `{ note, ... }` shape
    /// decodes as derived (the count/id fields tolerate absence like the
    /// `#[serde(default)]` vecs, for symmetry with older-daemon responses).
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Current {
            note: Note,
            #[serde(default)]
            converted_count: i64,
            #[serde(default)]
            created_task_note_ids: Vec<String>,
            #[serde(default)]
            created_tasks: Vec<CreatedTaskEntry>,
            #[serde(default)]
            warnings: Vec<String>,
        }
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Compat {
            Current(Current),
            LegacyBareNote(Note),
        }
        match Compat::deserialize(deserializer)? {
            Compat::Current(c) => Ok(NoteCreateResult {
                note: c.note,
                converted_count: c.converted_count,
                created_task_note_ids: c.created_task_note_ids,
                created_tasks: c.created_tasks,
                warnings: c.warnings,
            }),
            Compat::LegacyBareNote(note) => Ok(NoteCreateResult {
                note,
                converted_count: 0,
                created_task_note_ids: Vec::new(),
                created_tasks: Vec::new(),
                warnings: Vec::new(),
            }),
        }
    }
}

/// Result of `note.add` — mirrors the TS `ws.note.add` peer return shape.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteAddResult {
    pub ok: bool,
    pub note_id: NoteId,
    pub added_length: usize,
    pub total_length: usize,
    pub position: String,
    pub old_content: String,
    pub new_content: String,
    pub converted_count: i64,
    pub created_task_note_ids: Vec<String>,
    /// One entry per task note created by the auto-conversion, in block
    /// order (parallel to `created_task_note_ids`).
    #[serde(default)]
    pub created_tasks: Vec<CreatedTaskEntry>,
    /// Non-fatal auto-conversion warnings (see
    /// [`TaskConvertBlocksResult::warnings`]).
    #[serde(default)]
    pub warnings: Vec<String>,
}

/// Result of `note.edit` — first exact-match replacement.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteEditResult {
    pub ok: bool,
    pub note_id: NoteId,
    pub old_text_length: usize,
    pub new_text_length: usize,
    /// Scalar (char) offset of the match, or `-1` when the note was empty.
    pub match_position: i64,
    pub old_content: String,
    pub new_content: String,
    pub converted_count: i64,
    pub created_task_note_ids: Vec<String>,
    /// One entry per task note created by the auto-conversion, in block
    /// order (parallel to `created_task_note_ids`).
    #[serde(default)]
    pub created_tasks: Vec<CreatedTaskEntry>,
    /// Non-fatal auto-conversion warnings (see
    /// [`TaskConvertBlocksResult::warnings`]).
    #[serde(default)]
    pub warnings: Vec<String>,
}

/// Result of `note.editLines` — 1-based inclusive replace/delete/insert.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteEditLinesResult {
    pub ok: bool,
    pub note_id: NoteId,
    pub start_line: i64,
    pub end_line: i64,
    pub total_lines_before: usize,
    pub total_lines_after: usize,
    pub old_content: String,
    pub new_content: String,
    pub converted_count: i64,
    pub created_task_note_ids: Vec<String>,
    /// One entry per task note created by the auto-conversion, in block
    /// order (parallel to `created_task_note_ids`).
    #[serde(default)]
    pub created_tasks: Vec<CreatedTaskEntry>,
    /// Non-fatal auto-conversion warnings (see
    /// [`TaskConvertBlocksResult::warnings`]).
    #[serde(default)]
    pub warnings: Vec<String>,
}

/// Result of `note.setContent` — full replace with the reduction guard.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteSetContentResult {
    pub ok: bool,
    pub note_id: NoteId,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_title: Option<String>,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_content: Option<String>,
    pub new_content: String,
    pub converted_count: i64,
    pub created_task_note_ids: Vec<String>,
    /// One entry per task note created by the auto-conversion, in block
    /// order (parallel to `created_task_note_ids`).
    #[serde(default)]
    pub created_tasks: Vec<CreatedTaskEntry>,
    /// Non-fatal auto-conversion warnings (see
    /// [`TaskConvertBlocksResult::warnings`]).
    #[serde(default)]
    pub warnings: Vec<String>,
    /// The note's `rev` after the write (post auto-conversion refetch): the
    /// base a follow-up conditional write should send as `expectedVersion`.
    #[serde(default)]
    pub rev: i64,
}

/// Result of `note.updateMetadata`. `skipped`/`reason` are no longer set; they
/// stay on the wire shape because older daemons skipped spec renames with them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteUpdateMetadataResult {
    pub ok: bool,
    pub note_id: NoteId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipped: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The note's `rev` after the write: the base a follow-up conditional
    /// write should send as `expectedVersion`. Absent on the `skipped` arm,
    /// which writes nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rev: Option<i64>,
}

/// Result of `note.move`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteMoveResult {
    pub ok: bool,
    pub note_id: NoteId,
    pub parent_id: Option<NoteId>,
    pub previous_parent_id: Option<NoteId>,
    pub updated_at: String,
    pub rev: i64,
}

/// Result of `note.delete`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteDeleteResult {
    pub ok: bool,
    pub note_id: NoteId,
    pub deleted: bool,
}

/// One parsed checkbox row returned by `note.listTasks`. `taskNoteId` is
/// serialized as `null` when the row has no `intent://local/task/<id>` link.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteTaskRow {
    pub line_number: usize,
    pub text: String,
    pub status: String,
    pub task_note_id: Option<String>,
    pub linked_task_note_id: Option<String>,
    /// Relations mirrored from the linked task note's metadata (empty and
    /// omitted for rows without a linked task note).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<NoteId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicts_with: Vec<NoteId>,
    /// Computed: `dependsOn` ids whose task is not yet `complete`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmet_depends_on: Vec<NoteId>,
}

/// Result of `note.readAsset` (PROTOCOL §5.2). `data` is base64; `sizeKb` is
/// rounded from the base64 string length to match the TS peer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadAssetResult {
    pub asset_id: String,
    pub mime_type: String,
    pub data: String,
    pub size_kb: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_name: Option<String>,
}

/// MIME types accepted by `note.saveAsset`, paired with their persisted file
/// extensions. Callers must reject values absent from this table so a later
/// `note.readAsset` call can recover the correct MIME type from the asset ID.
pub const SUPPORTED_ASSET_MIME_TYPES: &[(&str, &str)] = &[
    ("image/png", ".png"),
    ("image/jpeg", ".jpg"),
    ("image/jpg", ".jpg"),
    ("image/gif", ".gif"),
    ("image/webp", ".webp"),
    ("image/svg+xml", ".svg"),
    ("image/bmp", ".bmp"),
    ("image/tiff", ".tiff"),
    ("video/mp4", ".mp4"),
    ("video/webm", ".webm"),
];

/// Return the persisted extension for a supported asset MIME type.
#[must_use]
pub fn asset_extension_from_mime(mime_type: &str) -> Option<&'static str> {
    SUPPORTED_ASSET_MIME_TYPES
        .iter()
        .find_map(|(supported, extension)| (*supported == mime_type).then_some(*extension))
}

/// Result of `note.saveAsset` (PROTOCOL §5.2 — additive asset write). `path`
/// is the absolute on-disk location under the workspace assets root; `url` is
/// the `workspace-asset://<workspaceId>/<assetId>` form the FE embeds in note
/// markdown and feeds back to `note.readAsset`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveAssetResult {
    pub asset_id: String,
    pub path: String,
    pub url: String,
}

/// The reduced copy of a tool-result image that a model is shown
/// (PROTOCOL §7.1). The stored original is unchanged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelImage {
    /// Base64 image bytes.
    pub data: String,
    pub mime_type: String,
    pub width: u32,
    pub height: u32,
    pub original_width: u32,
    pub original_height: u32,
}

/// Longest edge, in pixels, of an image a tool result shows a model, unless
/// the call asks for another `maxEdge`.
pub const MODEL_IMAGE_MAX_EDGE: u32 = 1280;

/// Largest `maxEdge` an agent can ask for.
pub const MODEL_IMAGE_MAX_EDGE_LIMIT: u32 = 2000;

/// Author stamp on a stored note version (PROTOCOL §5.2 version-history
/// extensions). Mirrors the FE `VersionAuthor` shape.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NoteVersionAuthor {
    pub id: String,
    pub name: String,
    /// `user` | `agent` | `system`.
    #[serde(rename = "type")]
    pub author_type: String,
}

/// One version-list entry returned by `note.listVersions` — the FE
/// `VersionEntry` shape without the content blob (`contentLength` instead).
/// `entry_type` is always `"snapshot"` (full-snapshot model).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteVersionSummary {
    #[serde(rename = "type")]
    pub entry_type: String,
    pub v: i64,
    pub date: String,
    pub author: NoteVersionAuthor,
    pub title: String,
    pub content_length: i64,
}

/// One full stored note version returned by `note.getVersion`. `entry_type`
/// is always `"snapshot"` (full-snapshot model).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteVersion {
    #[serde(rename = "type")]
    pub entry_type: String,
    pub v: i64,
    pub date: String,
    pub author: NoteVersionAuthor,
    pub title: String,
    pub content: String,
}

/// Result of `note.restoreVersion` — the note's content is reset to version
/// `restoredFrom` and a new version `v` capturing the restored state is
/// appended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteRestoreVersionResult {
    pub ok: bool,
    pub note_id: NoteId,
    pub restored_from: i64,
    pub v: i64,
    pub note: Note,
}

// ---------------------------------------------------------------------------
// Line-attribution wire types (new in intentd; PROTOCOL §5.2.1). Ported from
// the FE `LineAttributionData` / `LineAttributionInfo` / `LineAuthor` shapes
// so the `line-attribution:load` + `line-attribution:updated` payloads stay
// drop-in-compatible with what `LineAttributionGutter.svelte` consumes.
// ---------------------------------------------------------------------------

/// Author info stamped on an attributed line (FE `LineAuthor`).
/// `author_type` is one of `user` / `agent` / `system`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LineAttributionAuthor {
    pub id: String,
    pub name: String,
    #[serde(rename = "type")]
    pub author_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_number: Option<i64>,
}

/// Attribution info for a single line (FE `LineAttributionInfo`).
/// `timestamp` is milliseconds since Unix epoch (JS `Date.now()`-compatible)
/// so the FE gutter’s age math works unchanged.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LineAttributionInfo {
    pub timestamp: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub author: Option<LineAttributionAuthor>,
}

/// Serialized attribution payload for a note (FE `LineAttributionData`).
/// Keys of `attributions` are stringified 1-based line numbers so the JSON
/// shape matches the FE `Record<number, AttributionInfo>` decoder.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LineAttributionData {
    pub note_id: NoteId,
    pub workspace_id: WorkspaceId,
    pub computed_at: String,
    pub attributions: std::collections::BTreeMap<String, LineAttributionInfo>,
}

/// Result of `note.lineAttribution.computeNow`. Mirrors the FE IPC handler’s
/// inner `{ success: true }` — `success` is IPC-transport-level and dropped
/// on the wire; the RPC result carries only `ok`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LineAttributionComputeResult {
    pub ok: bool,
}

// ---------------------------------------------------------------------------
// task.* result DTOs (PROTOCOL §5.4). Field names/optionality match the TS
// `ws.task.*` peer returns so the iOS client is unchanged.
// ---------------------------------------------------------------------------

/// Result of `task.updateStatus` (checkbox edit by task text).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskUpdateStatusResult {
    pub ok: bool,
    pub note_id: NoteId,
    pub task_text: String,
    /// Checkbox status string: `todo` / `in-progress` / `done`.
    pub status: String,
}

/// Result of `task.updateNoteStatus` (task-note metadata status).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskUpdateNoteStatusResult {
    pub ok: bool,
    pub note_id: NoteId,
    pub status: TaskStatus,
    pub note: Note,
    /// Presence-detected: set only when the caller-aware terminal guard
    /// refused the write (a task's own linked agent tried to move it out of
    /// `complete` / `cancelled`). `status` / `note` then echo the unchanged
    /// task; absent (never `null`) on every write that went through.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advisory: Option<String>,
}

/// Result of `task.update` (atomic single-line edit).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskUpdateResult {
    pub ok: bool,
    pub note_id: NoteId,
    pub line_number: i64,
    pub previous_text: String,
    pub new_text: String,
    /// Checkbox status string: `todo` / `in-progress` / `done`.
    pub status: String,
}

/// One subtask row in [`TaskGetMyTaskResult`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskSubtask {
    pub id: NoteId,
    pub title: String,
    /// Child task status string, or `unknown` if the child lost its metadata.
    pub status: String,
}

/// Result of `task.getMyTask`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskGetMyTaskResult {
    pub note_id: NoteId,
    pub title: String,
    pub content: String,
    pub status: TaskStatus,
    pub task_metadata: TaskMetadata,
    pub parent_id: Option<NoteId>,
    pub subtasks: Vec<TaskSubtask>,
    pub assigned_agents: Vec<AgentId>,
    /// Monotonic version counter echoed from the backing note (§8.3/§8.4).
    pub rev: i64,
    /// Computed: `dependsOn` ids whose task is not yet `complete` (missing
    /// and cancelled deps count as unmet). Omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmet_depends_on: Vec<NoteId>,
}

/// Canonical task facts for a workspace (TS `WorkspaceTask`, `shared/types.ts`).
/// Returned by `task.list`/`task.get` so the FE can drop its `note.list`
/// metadata derivation of the workspace task set. The renderer selectors derive
/// counts/progress/groupings from this `{ id, title, status, updatedAt }` shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceTask {
    pub id: NoteId,
    pub title: String,
    pub status: TaskStatus,
    pub updated_at: String,
    /// True iff this task's id appears in the spec note body as an
    /// `intent://local/task/{id}` link. Additive field, always serialized
    /// (`false` for every row when the spec has no links); not conditioned
    /// on `parent_id`.
    #[serde(default)]
    pub spec_linked: bool,
    /// Backing note's parent pointer, so clients can distinguish subtasks
    /// (parent is another task) from top-level tasks (parent is the spec or
    /// absent) and reconstruct the hierarchy from `task.list` alone.
    /// Additive; omitted when the note has no parent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<NoteId>,
    /// Task relations (empty and omitted for tasks without them).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<NoteId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicts_with: Vec<NoteId>,
    /// Computed: `dependsOn` ids whose task is not yet `complete`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmet_depends_on: Vec<NoteId>,
}

/// `task.list` result envelope: the projected `WorkspaceTask` list (honouring
/// the optional `status` filter) **and** the workspace-wide `taskStats`
/// aggregate. `tasks` membership is workspace-wide — every task note except
/// the spec itself, each flagged with `specLinked` — while `stats` stays the
/// spec-linked direct-child rollup (mirrors the canonical FE
/// `computeTaskStats` in `task-stats.ts`). Lets the FE render the progress
/// rollup verbatim instead of re-deriving it from `note.list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskListResult {
    pub tasks: Vec<WorkspaceTask>,
    pub stats: WorkspaceTaskStats,
}

/// A paged `task.list` reply (`limit` / `nextToken`): one bounded page of
/// `WorkspaceTask` rows in `(createdAt, id)` order, the unchanged
/// workspace-wide `stats`, and the token for the rest (`None` on the last
/// page).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskListPage {
    pub tasks: Vec<serde_json::Value>,
    pub stats: WorkspaceTaskStats,
    pub next_token: Option<String>,
}

/// Result of `task.markAsTask`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskMarkAsTaskResult {
    pub ok: bool,
    pub note_id: NoteId,
    pub status: TaskStatus,
}

/// Result of `task.setRelations` (PROTOCOL §5.4). Echoes the stored relations
/// after the write so callers see the normalized (deduped) lists — always
/// present (a cleared list echoes `[]`), unlike the omitted-when-empty
/// projections on the read paths.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskSetRelationsResult {
    pub ok: bool,
    pub note_id: NoteId,
    #[serde(default)]
    pub depends_on: Vec<NoteId>,
    #[serde(default)]
    pub conflicts_with: Vec<NoteId>,
}

/// One task note created by `@@@task` block conversion: the block's `key=`
/// header attribute (when authored), its title, and the created note's id.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreatedTaskEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    pub title: String,
    pub note_id: String,
}

/// Result of `task.convertBlocks`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskConvertBlocksResult {
    pub ok: bool,
    pub converted_count: i64,
    pub created_note_ids: Vec<String>,
    /// One entry per task note created by this conversion, in block order
    /// (parallel to `created_note_ids`); reused existing children are not
    /// listed.
    #[serde(default)]
    pub created_tasks: Vec<CreatedTaskEntry>,
    /// Non-fatal conversion problems: header parse issues, unresolvable or
    /// ambiguous `dependsOn`/`conflictsWith` references, and validator-
    /// rejected edges. Conversion never fails on these — the blocks still
    /// convert and each skipped edge/attribute adds one entry here.
    #[serde(default)]
    pub warnings: Vec<String>,
}

/// Result of `task.createPrerequisite`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskCreatePrerequisiteResult {
    pub ok: bool,
    pub prerequisite_note_id: NoteId,
    pub dependent_note_id: NoteId,
    pub title: String,
}

/// Result of `task.assignAgent`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskAssignAgentResult {
    pub ok: bool,
    pub note_id: NoteId,
    pub agent_id: AgentId,
}

/// Result of `task.removeAgentFromAllTasks` (§5.4 extension). Bulk-sweep helper
/// called during agent teardown: strips the given agent from every task-note's
/// `assignedAgentIds` in the workspace and reports how many task-notes were
/// mutated.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskRemoveAgentFromAllTasksResult {
    pub ok: bool,
    pub updated_count: u32,
}

// ---------------------------------------------------------------------------
// comment.* wire DTOs (PROTOCOL §5.3). The stored [`Comment`] keeps anchor and
// suggestion fields flat; on the wire they nest into `anchorContext` /
// `suggestionDiff` to match the TS `CommentV2` shape the iOS client expects.
// ---------------------------------------------------------------------------

/// Nested `anchorContext` on the wire (`{ before, after }`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnchorContext {
    pub before: String,
    pub after: String,
}

/// Nested `suggestionDiff` on the wire (`{ original, proposed }`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SuggestionDiff {
    pub original: String,
    pub proposed: String,
}

/// Wire-facing comment (the TS `CommentV2`). Built from the flat [`Comment`]
/// via [`CommentWire::from_comment`]; nests `anchorContext`/`suggestionDiff`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentWire {
    pub id: String,
    pub thread_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note_id: Option<NoteId>,
    #[serde(rename = "type")]
    pub kind: CommentType,
    pub content: String,
    pub author: String,
    pub author_type: AuthorType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_principal_id: Option<PrincipalId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_identity: Option<PrincipalIdentity>,
    pub status: CommentStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    /// Omitted for replies: they anchor via `threadId`/`parentId`
    /// (monorepo#729). Present on roots created by `comment.add`; may be
    /// absent on legacy-imported roots that had no `markId`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<CommentAnchor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_context: Option<AnchorContext>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggestion_diff: Option<SuggestionDiff>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_orphaned: Option<bool>,
    pub created_at: String,
    pub updated_at: String,
}

impl CommentWire {
    /// Map a stored [`Comment`] to its nested wire shape.
    #[must_use]
    pub fn from_comment(c: &Comment) -> Self {
        let anchor_context = match (&c.anchor_before, &c.anchor_after) {
            (None, None) => None,
            (before, after) => Some(AnchorContext {
                before: before.clone().unwrap_or_default(),
                after: after.clone().unwrap_or_default(),
            }),
        };
        let suggestion_diff = match (&c.suggestion_original, &c.suggestion_proposed) {
            (Some(original), Some(proposed)) => Some(SuggestionDiff {
                original: original.clone(),
                proposed: proposed.clone(),
            }),
            _ => None,
        };
        Self {
            id: c.id.clone(),
            thread_id: c.thread_id.clone(),
            note_id: c.note_id.clone(),
            kind: c.kind,
            content: c.content.clone(),
            author: c.author.clone(),
            author_type: c.author_type,
            author_principal_id: c.author_principal_id.clone(),
            author_identity: c.author_identity.clone(),
            status: c.status,
            parent_id: c.parent_id.clone(),
            anchor: c.anchor.clone(),
            anchor_text: c.anchor_text.clone(),
            anchor_context,
            suggestion_diff,
            agent_id: c.agent_id.clone(),
            is_orphaned: c.is_orphaned,
            created_at: c.created_at.clone(),
            updated_at: c.updated_at.clone(),
        }
    }
}

/// Anchor location echoed by `comment.add`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentLocation {
    pub line: usize,
    pub anchored_text: String,
}

/// Result of `comment.add`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentAddResult {
    pub success: bool,
    pub message: String,
    pub comment_id: String,
    pub anchored: bool,
    /// The note's post-rewrite revision: `comment.add` embeds anchor markers
    /// into the note markdown (an `update_note` that bumps `rev`), so the
    /// result echoes the authoritative new `rev` instead of leaving clients
    /// to assume "exactly one bump per add" (monorepo#638).
    pub note_rev: i64,
    pub location: CommentLocation,
}

/// One thread summary in `comment.list`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentThreadSummary {
    pub thread_id: String,
    pub note_id: NoteId,
    pub targeted_text: Option<String>,
    pub anchor_id: Option<String>,
    pub status: String,
    pub created_at: String,
    pub last_activity: String,
    pub latest_comment_author: String,
    pub latest_comment_author_type: AuthorType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_comment_author_principal_id: Option<PrincipalId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_comment_author_identity: Option<PrincipalIdentity>,
    pub latest_comment_at: String,
    pub comment_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comments: Option<Vec<CommentWire>>,
}

/// Result of `comment.list`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentListResult {
    pub threads: Vec<CommentThreadSummary>,
    pub total_threads: usize,
    pub total_comments: usize,
}

/// Result of `comment.getThread`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentGetThreadResult {
    pub thread_id: String,
    pub note_id: NoteId,
    pub root_comment: CommentWire,
    pub replies: Vec<CommentWire>,
    pub total_comments: usize,
    pub status: String,
}

/// The `thread` summary echoed by `comment.respond`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentRespondThread {
    pub thread_id: String,
    pub total_comments: usize,
}

/// Result of `comment.respond`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentRespondResult {
    pub success: bool,
    pub message: String,
    pub comment: CommentWire,
    pub thread: CommentRespondThread,
}

/// Result of `comment.delete`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentDeleteResult {
    pub success: bool,
    pub message: String,
}

/// Result of `comment.resolveThread`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentResolveThreadResult {
    pub success: bool,
    pub thread_id: String,
    pub note_id: NoteId,
    pub resolved: bool,
    pub status: String,
    pub comment_count: usize,
}

/// Event actor kind (§9.1, `events/types.ts` `ActorType`). Serializes to its
/// lowercase string form, matching the TS wire values used by the iOS client.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActorType {
    #[default]
    User,
    Agent,
    System,
    External,
    Tool,
}

/// Who originated an event (§9.1; `events/types.ts` `EventActor`). The `type`
/// field is required; the rest are optional and omitted from the wire when
/// absent, matching the TS shape. Stored as the `event.actor` JSON column.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventActor {
    #[serde(rename = "type")]
    pub actor_type: ActorType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Value>,
}

/// Append-only workspace event (§9.1 / §10; `events/types.ts`
/// `WorkspaceEventBase`). `event_type` serializes as `type` and the
/// type-specific payload lives in `data`, matching the TS/iOS wire shape.
/// Persisted to the insert-only `event` table; never updated or deleted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Event {
    pub id: String,
    pub workspace_id: WorkspaceId,
    pub timestamp: String,
    #[serde(rename = "type")]
    pub event_type: String,
    pub actor: EventActor,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_event_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Value>,
    #[serde(default)]
    pub data: serde_json::Value,
}

/// One file-change activity row (§5.10; `agent-event-tools.ts` `FileActivity`).
/// Returned by `event.agentActivity` (per-agent variant) and embedded in
/// `event.workspaceSummary`. `actor` is `"type:name"` in the summary and the bare
/// actor name for the per-agent variant; absent optionals are omitted from the
/// wire to match the TS `JSON.stringify` shape.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileActivity {
    pub path: String,
    pub relative_path: String,
    pub action: String,
    pub timestamp: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub additions: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletions: Option<serde_json::Value>,
}

/// Aggregated per-agent activity (§5.10; `agent-event-tools.ts` `AgentActivity`).
/// Returned by `event.agentActivity` (no `agentId`) and embedded in
/// `event.workspaceSummary.activeAgents`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentActivity {
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    pub event_count: i64,
    pub tool_calls: i64,
    pub files_modified: Vec<String>,
    pub last_active: String,
}

/// One entry of `event.workspaceSummary.topChangedFiles` (§5.10).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopChangedFile {
    pub path: String,
    pub change_count: i64,
}

/// `event.workspaceSummary` result (§5.10; `WorkspaceActivity` in
/// `agent-event-tools.ts`, renamed here to avoid colliding with the
/// lifecycle [`WorkspaceActivity`] enum).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceEventSummary {
    pub recent_files: Vec<FileActivity>,
    pub active_agents: Vec<AgentActivity>,
    pub event_rate: f64,
    pub top_changed_files: Vec<TopChangedFile>,
}

/// `event.subscribe` (deprecated alias) service result (§5.10 / §6). Mirrors the
/// `ws.event.subscribe` peer return `{ subscriptionId, eventTypes }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventSubscribeResult {
    pub subscription_id: String,
    pub event_types: Vec<String>,
}

/// `event.unsubscribe` (deprecated alias) service result (§5.10 / §6). Mirrors
/// the `ws.event.unsubscribe` peer return `{ ok: true, subscriptionId }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventUnsubscribeResult {
    pub ok: bool,
    pub subscription_id: String,
}

/// Filter inputs for `event.query` (§5.10). Built by the transport router from
/// request params and consumed by the service layer; not serialized on the wire.
#[derive(Debug, Clone, Default)]
pub struct EventQueryParams {
    pub event_type: Option<String>,
    pub actor_type: Option<String>,
    pub actor_id: Option<String>,
    pub path: Option<String>,
    pub minutes_ago: Option<i64>,
    pub limit: Option<i64>,
    /// Opt-in pagination (TA-2 / §5.5): when set true (or when `page_token` is
    /// present), `event.query` returns the `{ items, nextToken }` envelope
    /// (newest→oldest, limit clamped to [1,200] default 50) instead of the
    /// legacy bare array. Absent/false preserves the legacy shape.
    pub paginate: Option<bool>,
    /// Opaque continuation token from a previous paginated `event.query`.
    pub page_token: Option<String>,
}

/// Agent runtime status (§9.1; `AgentStatus` in `agent.types.ts`). The modern
/// values are lowercase (`pending`/`active`/`idle`/`error`/`deleted`); the
/// capitalized variants are legacy values kept so persisted sessions round-trip
/// without rewriting. Mixed casing means each variant carries an explicit
/// `rename` rather than a blanket `rename_all`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum AgentStatus {
    #[default]
    #[serde(rename = "pending")]
    Pending,
    #[serde(rename = "active")]
    Active,
    /// Lowercase `idle` persisted by app-level runtime events (including Chief).
    #[serde(rename = "idle")]
    RuntimeIdle,
    #[serde(rename = "error")]
    Error,
    #[serde(rename = "deleted")]
    Deleted,
    /// Legacy capitalized values kept for backward-compatible round-trips.
    #[serde(rename = "Idle")]
    Idle,
    #[serde(rename = "Waiting")]
    Waiting,
    #[serde(rename = "Completed")]
    Completed,
    #[serde(rename = "Processing")]
    Processing,
}

impl AgentStatus {
    /// Every variant in declaration order — the enumeration behind the
    /// running-turn golden and the store's SQL status lists. Completeness is
    /// pinned against serde's derived variant inventory
    /// (`agent_status_all_matches_serde_variant_inventory`), so a variant
    /// added to the enum but not here fails the suite.
    pub const ALL: [Self; 9] = [
        Self::Pending,
        Self::Active,
        Self::RuntimeIdle,
        Self::Error,
        Self::Deleted,
        Self::Idle,
        Self::Waiting,
        Self::Completed,
        Self::Processing,
    ];

    /// Whether a session persisted in this status is running a turn: `pending`,
    /// `active`, or the legacy capitalized `Processing`. The single definition
    /// of the rule behind the §5.5 retire guard, the §5.19 agent-lock liveness
    /// test, the transfer export "agents-running" warning, and the
    /// `delegatedCounts.running` SQL aggregate on `agent.list`. Exhaustive so a
    /// new variant fails to compile until it is classified.
    #[must_use]
    pub const fn is_running_turn(self) -> bool {
        match self {
            Self::Pending | Self::Active | Self::Processing => true,
            Self::RuntimeIdle
            | Self::Error
            | Self::Deleted
            | Self::Idle
            | Self::Waiting
            | Self::Completed => false,
        }
    }
}

/// Per-session credit/message/tool stats (§9.1 / §19.2). A derived snapshot
/// populated from `auggie session stats --json`; it is **not** persisted in the
/// `agent_session` table (the `stats` field is recomputed on demand). Field
/// names match the TS `SessionStats`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionStats {
    #[serde(default)]
    pub credits_used: Option<f64>,
    pub message_count: u64,
    pub tool_count: u64,
}

/// One row of the append-only agent conversation log (§9.2 `agent_message`).
/// `seq` is monotonic per agent (enforced by `UNIQUE(agent_id, seq)`); `content`
/// holds the message's JSON content blocks. Names use camelCase to match the
/// wire shape returned by `agent.getConversation` (PROTOCOL §5.5). The `content`
/// and `created_at` fields serialize as `contentBlocks`/`timestamp` to match the
/// TS `AgentMessage` (`src/shared/types/agent-message.ts`); the Rust identifiers
/// stay `content`/`created_at` so DB code and call sites are unchanged.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentMessage {
    pub id: String,
    pub agent_id: AgentId,
    pub seq: i64,
    /// `user` | `assistant` | `tool` | `system`.
    pub role: String,
    #[serde(rename = "contentBlocks")]
    pub content: serde_json::Value,
    /// Opaque per-message payload the FE attaches to `agent.sendMessage` as
    /// `messageMetadata` (PROTOCOL §5.5): e.g.
    /// `{ source: "system" }` for daemon-initiated turns. Persisted verbatim
    /// on the user message row and round-tripped on transcript reads; `None`
    /// for messages without caller-supplied metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Value>,
    /// Client-minted logical message identity (`userAppMessageId`, PROTOCOL
    /// §5.5): the FE mints an `app-msg-*` id for its optimistic user message
    /// and the daemon round-trips it so clients can match the canonical row
    /// against the optimistic insert (dedup guard). Persisted inside the row
    /// `metadata` JSON under `userAppMessageId` (no schema migration) and
    /// lifted to this top-level wire field (`appMessageId`, matching the TS
    /// `AgentMessage`) on reads. `None` for messages without a client id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_message_id: Option<String>,
    /// Serve-time author projection of a `user` row (multiplayer w2):
    /// `{ principalId, login, displayName, avatarUrl }` resolved from the
    /// row's [`FROM_PRINCIPAL_ID_KEY`] stamp, else the workspace's legacy
    /// author, else its owner. Never persisted; attached on typed reads
    /// (`agent.getSession`) by the same resolver the JSON transcript reads
    /// use. `None` for non-user rows and for rows that resolve no author.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<serde_json::Value>,
    #[serde(rename = "timestamp")]
    pub created_at: String,
}

/// The `projection` param on conversation reads (PROTOCOL §5.5):
/// `agent.getConversation` and `chat.subscribe` serve bounded
/// `tool_use`/`tool_result`/`image` blocks so large transcripts never
/// produce multi-MB RPC frames. Slim is the wire default since v8.0 — an
/// absent / `null` `projection` selects it, `"slim"` is an explicit no-op —
/// so `None` survives only as an internal plumbing value meaning "no
/// transform" (test seams and non-wire callers). Oversized `tool_use.input`
/// / `tool_result.output` bodies are replaced by a
/// [`SLIM_PROJECTION_BUDGET_BYTES`] preview with additive
/// `*Truncated`/`*Bytes` flags; oversized `image.data` is replaced by the
/// thumbnail persisted at message-write time (`dataIsThumbnail: true`), or
/// omitted for pre-thumbnail rows. Full block bodies are read on demand via
/// `agent.getMessageBlock`. Serve-time only; stored rows are untouched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConversationProjection {
    /// Bounded tool/image block bodies (previews + additive flags).
    Slim,
}

/// Per-body byte budget for the slim conversation projection: a
/// `tool_use.input` / `tool_result.output` / `image.data` body at or under
/// this size is served whole with no flags; a larger one is replaced by a
/// bounded preview (or persisted thumbnail). Shared by the serve-time
/// transform (intent-services) and the write-time thumbnail trigger
/// (intent-store) so the two sides agree on what "oversized" means.
pub const SLIM_PROJECTION_BUDGET_BYTES: usize = 2048;

/// Whole-page byte budget for slim conversation reads (PROTOCOL §5.5): the
/// per-block budget above bounds each body, but `limit` counts messages and a
/// message can carry hundreds of blocks, so a slim page could still serialize
/// to multiple MB (observed: 3,672 capped blocks → 2.87MB frame). A slim
/// `agent.getConversation` page (and the seq-0 chat snapshot that reuses it)
/// stops early once its cumulative serialized size would exceed this budget,
/// re-minting the continuation token at the first excluded message. The page
/// always serves at least one message; a message that alone is over budget
/// is cut to fit (`intent_services::tool_block::fit_oversized_slim_row`:
/// text previews with `textTruncated`, then `bodyOmitted` block stubs, all
/// still readable through `agent.getMessageBlock`), so the page stays within
/// the budget. Serve-time only; the full (absent-projection) read is never
/// budgeted.
///
/// Sized at 480,000 bytes like the other bounded reads, so a whole page's
/// JSON-RPC frame — the messages plus their separators, the result fields
/// (`agentId`, `totalMessages`, cursors) and the response or
/// `subscription.push` envelope — stays within the 500 KiB (512,000-byte)
/// read payload budget. The old 512 × 1024 value was larger than that frame
/// budget before any envelope was added.
pub const SLIM_PAGE_BUDGET_BYTES: usize = 480_000;

/// Byte size of a `tool_use.input` / `tool_result.output` body for the slim
/// budget check: string bodies by length, everything else by serialized JSON
/// length counted through a discarding writer — no multi-MB string is
/// allocated just to be measured (a body that fails to serialize measures 0
/// and passes through). Shared by the serve-time slim projection
/// (intent-services `tool_block`) and the write-time `lastToolUse` preview
/// (intent-store, [`last_tool_use_preview`]).
#[must_use]
pub fn slim_body_size(body: &serde_json::Value) -> usize {
    struct CountingSink(usize);
    impl std::io::Write for CountingSink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    match body {
        serde_json::Value::String(s) => s.len(),
        other => {
            let mut sink = CountingSink(0);
            serde_json::to_writer(&mut sink, other).map_or(0, |()| sink.0)
        }
    }
}

/// Bounded, structure-preserving preview of a JSON body (slim projection):
/// object entries are admitted smallest-value-first while the shared `budget`
/// lasts (each charges its key length plus a punctuation allowance; an entry
/// whose key charge alone exceeds the remaining budget is skipped outright —
/// the key would be copied verbatim and bypass the bound), so the small
/// scalar keys the FE's tool classification reads —
/// `classifyTool(name, input)` — survive giant blob siblings; entries beyond
/// the budget are dropped, keeping the preview bounded regardless of key
/// count. String leaves are truncated (char-boundary safe) against the
/// budget and charge a quote allowance on top of their content, array
/// elements charge a punctuation allowance each (so a flood of `""` / `[]` /
/// `{}` elements still exhausts the budget), array tails beyond it are
/// dropped, and non-string scalars pass through with a nominal charge. With
/// the budget exhausted, strings collapse to `""` and containers to their
/// already-emitted prefix, so the preview's serialized size stays within a
/// small constant factor of the budget regardless of input shape. Shared
/// like [`slim_body_size`].
pub fn cap_json_value(value: &serde_json::Value, budget: &mut usize) -> serde_json::Value {
    use serde_json::Value;
    match value {
        Value::String(s) => {
            let mut end = (*budget).min(s.len());
            while end > 0 && !s.is_char_boundary(end) {
                end -= 1;
            }
            // The quote allowance keeps empty/short strings from being
            // budget-free: unbounded repetition must exhaust the budget.
            *budget = budget.saturating_sub(end + 2);
            Value::String(s[..end].to_string())
        }
        Value::Array(items) => {
            let mut out = Vec::new();
            for item in items {
                if *budget == 0 {
                    break;
                }
                // Per-element punctuation charge: empty containers and empty
                // strings must consume budget, or a flood of them would keep
                // the preview unbounded.
                *budget = budget.saturating_sub(2);
                out.push(cap_json_value(item, budget));
            }
            Value::Array(out)
        }
        Value::Object(map) => {
            // Smallest values first: serialization order is key-sorted
            // regardless of insertion order, so processing order only decides
            // WHICH entries fit, never how the preview is laid out.
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by_key(|(_, val)| slim_body_size(val));
            let mut out = serde_json::Map::new();
            for (key, val) in entries {
                if *budget == 0 {
                    break;
                }
                let charge = key.len() + 4;
                if charge > *budget {
                    // The key is copied verbatim (never truncated), so an
                    // over-budget key must be dropped — admitting it would
                    // bypass the advertised bound. Later (smaller-keyed)
                    // entries still get a chance at the remaining budget.
                    continue;
                }
                *budget -= charge;
                out.insert(key.clone(), cap_json_value(val, budget));
            }
            Value::Object(out)
        }
        other => {
            *budget = budget.saturating_sub(8);
            other.clone()
        }
    }
}

/// Bound one `tool_use.input` / `tool_result.output` body in place — THE
/// slim-preview transform (PROTOCOL §5.5), shared by the serve-time slim
/// projection (intent-services `tool_block`, `threshold` =
/// [`SLIM_PROJECTION_BUDGET_BYTES`]) and the write-time heavy-payload
/// extraction (intent-store `message_payload`, `threshold` = its inline
/// ceiling), so a persisted preview is byte-identical to what serving the
/// full body slim would have produced. A body over `threshold` is replaced
/// by [`cap_json_value`]'s bounded preview (budget always
/// [`SLIM_PROJECTION_BUDGET_BYTES`]) plus additive `truncated_flag: true` /
/// `bytes_flag: <original size>` and the ORIGINAL body is returned (the
/// extraction side persists it; the serve side drops it). At-or-under
/// threshold bodies — and blocks already carrying `truncated_flag` (a
/// persisted write-time preview; re-capping would corrupt `bytes_flag` and
/// shrink the preview) — pass through untouched as `None`.
pub fn slim_heavy_body(
    block: &mut serde_json::Value,
    field: &str,
    truncated_flag: &str,
    bytes_flag: &str,
    threshold: usize,
) -> Option<serde_json::Value> {
    use serde_json::Value;
    if block.get(truncated_flag).and_then(Value::as_bool) == Some(true) {
        return None;
    }
    let body = block.get(field)?;
    let size = slim_body_size(body);
    if size <= threshold {
        return None;
    }
    let mut budget = SLIM_PROJECTION_BUDGET_BYTES;
    let capped = cap_json_value(body, &mut budget);
    let obj = block.as_object_mut()?;
    let original = obj.insert(field.to_string(), capped)?;
    obj.insert(truncated_flag.to_string(), Value::Bool(true));
    obj.insert(bytes_flag.to_string(), serde_json::json!(size));
    Some(original)
}

/// The `lastToolUse` preview of one message's content blocks (PROTOCOL §5.5 /
/// §6.5): the LAST `tool_use` block's `name` plus its `input` bounded by
/// [`SLIM_PROJECTION_BUDGET_BYTES`] — an over-budget input is replaced by
/// [`cap_json_value`]'s structure-preserving preview with additive
/// `inputTruncated` / `inputBytes` flags (the same treatment as the slim
/// conversation projection), an absent input is omitted. A block already
/// carrying `inputTruncated: true` (a write-time extraction placeholder —
/// 0108/0109 — whose `input` is the persisted bounded preview) serves that
/// preview as-is WITH its flags propagated: the capped input fits the budget
/// here, so recomputing would silently drop the truncation signal even
/// though the transcript hydrates the full body. `None` when the content is
/// not a block array or carries no `tool_use` block. Shared by the
/// write-time `agent_session.last_tool_use_preview` column maintenance
/// (intent-store, 0098) and the `agent:last-message` event payload
/// (intent-services), so the persisted column and the event always agree.
pub fn last_tool_use_preview(content: &serde_json::Value) -> Option<serde_json::Value> {
    use serde_json::Value;
    let blocks = content.as_array()?;
    let block = blocks
        .iter()
        .rev()
        .find(|b| b.get("type").and_then(Value::as_str) == Some("tool_use"))?;
    let name = block.get("name").and_then(Value::as_str).unwrap_or("");
    let mut preview = serde_json::Map::new();
    preview.insert("name".to_string(), Value::String(name.to_string()));
    if let Some(input) = block.get("input") {
        if block.get("inputTruncated").and_then(Value::as_bool) == Some(true) {
            preview.insert("input".to_string(), input.clone());
            preview.insert("inputTruncated".to_string(), Value::Bool(true));
            if let Some(bytes) = block.get("inputBytes") {
                preview.insert("inputBytes".to_string(), bytes.clone());
            }
        } else {
            let size = slim_body_size(input);
            if size <= SLIM_PROJECTION_BUDGET_BYTES {
                preview.insert("input".to_string(), input.clone());
            } else {
                let mut budget = SLIM_PROJECTION_BUDGET_BYTES;
                preview.insert("input".to_string(), cap_json_value(input, &mut budget));
                preview.insert("inputTruncated".to_string(), Value::Bool(true));
                preview.insert("inputBytes".to_string(), serde_json::json!(size));
            }
        }
    }
    Some(Value::Object(preview))
}

/// The additive `projection` param on `note.list` (PROTOCOL §5.2): full note
/// rows scale the response with total workspace note content, tripping the
/// 1 MiB outbound frame warn on note-heavy workspaces (monorepo#3573 — the
/// oversized-list-response family). `projection: "slim"` serves rows with
/// `content` omitted, replaced by a bounded `contentPreview` (first
/// [`NOTE_LIST_PREVIEW_CHARS`] chars) plus `contentLength` (total chars,
/// matching the `note.listVersions` `contentLength` unit); every other Note
/// field is unchanged. Absent / `null` / `"full"` keep responses
/// byte-identical to before — existing clients are unaffected. Serve-time
/// only; stored rows are untouched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoteListProjection {
    /// Bounded rows: `content` → `contentPreview` + `contentLength`.
    Slim,
}

/// Character budget for the slim `note.list` `contentPreview`: enough for a
/// list-context summary (first heading + opening lines) while keeping a
/// slim row's serialized size bounded regardless of note length.
pub const NOTE_LIST_PREVIEW_CHARS: usize = 500;

/// One slim `note.list` row ([`NoteListProjection::Slim`]): the note's full
/// wire object with `content` removed and replaced by `contentPreview`
/// (first [`NOTE_LIST_PREVIEW_CHARS`] chars, char-boundary safe by
/// construction) and `contentLength` (total chars — Unicode scalar values,
/// the same unit as the `note.listVersions` summaries' SQL `LENGTH(content)`
/// for the NUL-free content the daemon writes; on content containing U+0000
/// this counts every scalar while the SQL `LENGTH` stops at the NUL). All
/// other fields serialize exactly as the full row does.
///
/// Consumes the note and takes `content` out BEFORE serializing, so the
/// full body is never copied into the JSON value — the transform allocates
/// only the bounded preview, keeping the hot `note.list` path free of
/// content-sized work beyond the row fetch itself.
#[must_use]
pub fn note_list_slim_row(mut note: Note) -> serde_json::Value {
    let content = std::mem::take(&mut note.content);
    let mut value = serde_json::to_value(&note).unwrap_or_else(|e| {
        tracing::warn!(note_id = %note.id.0, error = %e, "note_list_slim_row: serializing note failed; serving null row");
        serde_json::Value::Null
    });
    if let serde_json::Value::Object(map) = &mut value {
        map.remove("content");
        let preview: String = content.chars().take(NOTE_LIST_PREVIEW_CHARS).collect();
        map.insert(
            "contentPreview".to_string(),
            serde_json::Value::String(preview),
        );
        map.insert(
            "contentLength".to_string(),
            serde_json::json!(content.chars().count()),
        );
    }
    value
}

/// Byte length of the longest prefix of `content` that the truncated-read
/// cut rule keeps under `limit` UTF-8 bytes, or `None` when the whole
/// `content` fits (the row is then served unchanged).
///
/// The prefix ends right after the last line feed within the limit; with no
/// line feed in range it ends on the last UTF-8 character boundary, stepping
/// back one byte so a `\r\n` pair is never split (protocol `note.get`
/// "Truncated note reads", fixtures `notes/truncated-read.json`).
#[must_use]
pub fn truncated_content_len(content: &str, limit: usize) -> Option<usize> {
    let bytes = content.as_bytes();
    if bytes.len() <= limit {
        return None;
    }
    if let Some(lf) = bytes[..limit].iter().rposition(|&b| b == b'\n') {
        return Some(lf + 1);
    }
    let mut end = limit;
    while end > 0 && !content.is_char_boundary(end) {
        end -= 1;
    }
    if end > 0 && bytes[end - 1] == b'\r' && bytes[end] == b'\n' {
        end -= 1;
    }
    Some(end)
}

/// Serialize one `Note` for a read that opted in with `maxContentBytes`
/// (`note.get`, `note.subscribe`): a note whose content fits serializes
/// exactly as the unbounded row; a larger one carries the
/// [`truncated_content_len`] prefix plus `contentTruncated: true` and
/// `contentBytes` (the full stored UTF-8 size). Every other field is
/// unchanged. The content is cut in place, so the full body is never copied.
#[must_use]
pub fn note_bounded_row(mut note: Note, max_content_bytes: usize) -> serde_json::Value {
    let full_bytes = note.content.len();
    let cut = truncated_content_len(&note.content, max_content_bytes);
    if let Some(end) = cut {
        note.content.truncate(end);
    }
    let mut value = serde_json::to_value(&note).unwrap_or_else(|e| {
        tracing::warn!(note_id = %note.id.0, error = %e, "note_bounded_row: serializing note failed; serving null row");
        serde_json::Value::Null
    });
    if cut.is_some() {
        if let serde_json::Value::Object(map) = &mut value {
            map.insert(
                "contentTruncated".to_string(),
                serde_json::Value::Bool(true),
            );
            map.insert("contentBytes".to_string(), serde_json::json!(full_bytes));
        }
    }
    value
}

/// `agent.list { scope }` row scope (§5.5): which bin of the workspace's
/// NON-retired sessions a scoped read serves. The three bins partition the
/// `retired_at IS NULL` rows exactly — `topLevel ∪ delegated ∪ background`
/// is the default read's row set and the bins are pairwise disjoint — so a
/// client can render the collapsed bins from [`AgentScopeCounts`] alone and
/// fetch a bin's rows only on expand (the same pattern as the v8.3 retired
/// bin). Retired sessions are their own bin (`retiredOnly`), never part of
/// any scope.
/// Default `agent.list` page size when a paged read omits `limit`
/// (PROTOCOL §5.5 "Paged agent lists").
pub const AGENT_LIST_DEFAULT_LIMIT: usize = 100;
/// Maximum `agent.list` page size; larger `limit` values clamp down.
pub const AGENT_LIST_MAX_LIMIT: usize = 200;
/// Serialized-size ceiling of one `agent.list` page's rows (and of the paged
/// agent snapshot); a page stops early at it and its `nextToken` resumes at
/// the first row left out.
pub const AGENT_LIST_PAGE_BUDGET_BYTES: usize = 480_000;

/// Default `agent.getQueue` page size when a paged read omits `limit`
/// (PROTOCOL §5.5 "Paged queue reads").
pub const AGENT_QUEUE_DEFAULT_LIMIT: usize = 50;
/// Maximum `agent.getQueue` page size; larger `limit` values clamp down.
pub const AGENT_QUEUE_MAX_LIMIT: usize = 200;
/// Serialized-size ceiling of one `agent.getQueue` page's entries; a page
/// stops early at it (always serving at least one entry).
pub const AGENT_QUEUE_PAGE_BUDGET_BYTES: usize = 480_000;

/// Which sessions an `agent.list` read serves (PROTOCOL §5.5): the four
/// wire variants (`includeRetired`, `retiredOnly`, `scope`, default).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentListSelection {
    /// Default read: active (not soft-retired) sessions.
    Active,
    /// `includeRetired: true`: every session.
    All,
    /// `retiredOnly: true`: soft-retired sessions only.
    RetiredOnly,
    /// `scope`: one bin of the active sessions.
    Scoped(AgentListRowScope),
}

/// One page of a paged `agent.list` read (PROTOCOL §5.5).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct AgentListPage {
    /// The page's rows, in `(createdAt, id)` ascending order.
    pub agents: Vec<AgentLite>,
    /// Opaque token for the next page; `None` after the last page.
    pub next_token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentListRowScope {
    /// `parent_agent_id IS NULL AND is_background = 0` — the rows the FE
    /// lists by default.
    TopLevel,
    /// `parent_agent_id IS NOT NULL`, optionally narrowed to one parent's
    /// direct sub-agents (`parent_agent_id = ?`) OR — `orphaned_only` — to
    /// the workspace's orphaned delegated rows (the rows
    /// [`AgentDelegatedCounts::orphaned`] counts). The two sub-filters are
    /// mutually exclusive; the router rejects the pair with `-32602`.
    Delegated {
        parent_agent_id: Option<AgentId>,
        orphaned_only: bool,
    },
    /// `parent_agent_id IS NULL AND is_background <> 0` — unparented
    /// background agents.
    Background,
}

impl AgentListRowScope {
    /// The wire `scope` value naming this bin.
    #[must_use]
    pub fn wire_name(&self) -> &'static str {
        match self {
            Self::TopLevel => "topLevel",
            Self::Delegated { .. } => "delegated",
            Self::Background => "background",
        }
    }
}

/// Per-bin counts of a workspace's non-retired sessions — the always-present
/// `scopeCounts` field on every `agent.list` response variant (§5.5), one
/// grouped SQL aggregate. `delegated` is the workspace-wide count even when
/// the rows read was narrowed by `parentAgentId`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentScopeCounts {
    pub top_level: u64,
    pub delegated: u64,
    pub background: u64,
}

/// One parent's entry in [`AgentDelegatedCounts::by_parent`] (§5.5):
/// `total` is the number of non-retired sessions whose `parent_agent_id`
/// names that parent (direct children only — a grandchild counts under its
/// own parent), `running` the subset whose persisted status is
/// `pending` / `active` / legacy `Processing` (the daemon's
/// `is_running_turn` rule).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentParentDelegatedCounts {
    pub total: u64,
    pub running: u64,
}

/// The **orphaned** subset of [`AgentDelegatedCounts`] (§5.5, within 10.6):
/// non-retired sessions with `parent_agent_id` set whose parent is NOT a
/// non-retired `agent_session` row of the same workspace (parent deleted,
/// soft-retired, or absent). Orphan-hood is decided by the DIRECT parent's
/// liveness only — a child of a live standalone background parent is not
/// an orphan, and neither is a child of an orphan. `running` follows the
/// same `is_running_turn` rule as `byParent[*].running`. Always present:
/// `{ total: 0, running: 0 }` when the workspace has no orphaned delegated
/// session. Invariant: `total ≤ scopeCounts.delegated`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentOrphanedDelegatedCounts {
    pub total: u64,
    pub running: u64,
}

/// The always-present `delegatedCounts` field on every `agent.list`
/// response variant (§5.5): the workspace's non-retired delegated sessions
/// (the `delegated` bin, `parent_agent_id IS NOT NULL`) counted per DIRECT
/// parent, one grouped SQL aggregate — so a client renders each top-level
/// agent's collapsed "N delegated" / "R / N running" group from the counts
/// alone and pulls one parent's children only on expand. `running` is the
/// workspace-wide running delegated count (`Σ byParent[*].running`);
/// `by_parent` carries NO entry for a parent without non-retired children
/// and is always serialized (an empty object on a workspace with no
/// delegated sessions), and its keys are the raw `parent_agent_id` values,
/// so a key may name a parent outside this workspace (cross-workspace
/// delegation). Invariant: `Σ byParent[*].total == scopeCounts.delegated`.
/// `orphaned` is the always-present orphaned sub-aggregate of the same row
/// set ([`AgentOrphanedDelegatedCounts`]), served from the same statement.
/// Like [`AgentScopeCounts`], the counts stay workspace-wide even when the
/// rows read was narrowed by `scope`, `parentAgentId` or `orphanedOnly`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentDelegatedCounts {
    pub running: u64,
    pub by_parent: BTreeMap<AgentId, AgentParentDelegatedCounts>,
    #[serde(default)]
    pub orphaned: AgentOrphanedDelegatedCounts,
}

/// Per-field byte budget for `agent.list` row previews (list-payload cost
/// contract, extending monorepo#2932): the preview fields exist to render a
/// one-line summary in list contexts (sidebar rows, HUD cells), so each is
/// bounded to this render-sized budget on the LIST path only — `agent.get` /
/// `agent.getSession` keep serving full values. See
/// [`AgentLite::cap_list_previews`]. String fields count JSON-SERIALIZED
/// content bytes against the budget (escaping-heavy content is truncated
/// harder, so the wire bound holds); the `lastToolUse` input preview goes
/// through [`cap_json_value`], whose serialized size stays within a small
/// constant factor of the budget. Sized against the dogfooding workspace
/// that motivated the cap (253 sessions, ~1.1 MB `agent.list` frames): at
/// 400 bytes/field the same response serializes to ~630 KB — well under the
/// transport's 1 MiB large-frame warn — while keeping each preview long
/// enough for its one-line render.
pub const AGENT_LIST_PREVIEW_BUDGET_BYTES: usize = 400;

/// List-row byte cap for the short identifying strings `name` and `model`
/// (intent-hq/intent#5383): neither is a preview, so the render-sized
/// 400-byte preview budget would over-provision them. A session name is a
/// 1–5 word label (the daemon's own naming guidance) and a model id is a
/// provider slug (`claude-sonnet-4-5-20250929`, ~26 B); 128 B keeps every
/// realistic value intact and bounds a pathological one. Same
/// JSON-serialized-bytes, char-boundary-safe truncation as the previews
/// ([`AgentLite::cap_list_previews`]); `agent.get` serves full values.
pub const AGENT_LIST_NAME_CAP_BYTES: usize = 128;

/// Whole-row byte budget for one serialized `agent.list` row
/// (intent-hq/intent#5383): the per-field caps above bound each string,
/// but the row is the unit the transport frames, so a
/// worst-case-realistic row — every optional field present, every capped
/// string at its cap ([`AGENT_LIST_PREVIEW_BUDGET_BYTES`] for the previews
/// and `metadata.attentionRequestReason`, [`AGENT_LIST_NAME_CAP_BYTES`]
/// for `name` / `model`), two active hooks
/// and two PR monitors, the detail-only fields stripped
/// ([`AgentLite::strip_detail_only_fields`]) — must serialize at or under
/// this many bytes, enforced by the row-budget golden test in
/// intent-services (`agent_ops::tests`), which prints a per-field byte
/// table on failure.
///
/// Arithmetic. The transport warns on outbound frames over 1 MiB
/// (1,048,576 B); the `agent.list` envelope
/// (`{"jsonrpc":"2.0","id":…,"result":{"agents":[…]}}` plus one comma per
/// row) costs about 1,060 B for 1,000 rows, so the frame goal is
/// ≈ 1,047 B/row. The caps alone put the worst-case row above that: six
/// preview-capped slots (`lastAgentResponse`, `lastUserMessage`, `digest`,
/// `metadata.completionReport`, `lastToolUse.input`,
/// `metadata.attentionRequestReason`) × 400 B ≈ 2,600 B on the wire (keys,
/// quotes and the `lastToolUse` preview flags included), plus the four
/// smaller caps (2 × 128 B + 2 × 256 B ≈ 800 B with keys) before a single
/// fixed field. The measured worst-case row is ≈ 5,840 B (it drifts by a
/// few bytes with RFC-3339 sub-second precision): those ≈ 3,400 B of
/// capped strings plus ≈ 2,440 B of fixed fields — eight `agent-<uuid>`
/// ids (≈ 470 B), nine RFC-3339 timestamps (≈ 470 B), four message ids
/// (≈ 230 B), two hook entries (326 B), two PR-monitor entries (206 B),
/// the sandbox id (≈ 40 B), and the boolean/enum flags. This budget is
/// that measurement rounded up to the next half KiB (6 KiB, ≈ 5%
/// margin); a row that regrows past it fails the golden with the
/// per-field table. The five preview truncation flags
/// (`lastAgentResponseTruncated` …
/// `metadata.attentionRequestReasonTruncated`, all set on the worst-case
/// row) add ≈ 190 B, putting the measured row at ≈ 6,030 B — inside the
/// budget with ≈ 2% margin left. Placed-agent rows then gained the remote
/// placement (`nodeId`, `nodeName` at [`AGENT_LIST_NAME_CAP_BYTES`],
/// `placement`, `effectiveIsolation`, and `placementError` at its write-time
/// caps) so the agent list can show a remote agent's node and provisioning
/// state without opening it: ≈ 1,110 B more, a measured ≈ 7,160 B worst case,
/// and the budget rose to 7.5 KiB (≈ 7% margin). Only remote agents carry
/// these fields, and only a failed start carries the ≈ 570 B
/// `placementError`. Typical rows are far smaller (the issue's 404-row
/// measurement averaged 2.6 KB/row BEFORE slimming; few sessions carry an
/// attention request, sandbox fields, hooks AND monitors at once, and
/// previews rarely all hit the cap), and the per-key allowlist
/// ([`AGENT_LIST_ROW_KEYS`]) keeps the fixed part from regrowing
/// field-by-field. Meeting the ≈ 1 KB/row frame goal for 1,000 worst-case
/// rows would require lowering the preview cap (each 100 B off
/// [`AGENT_LIST_PREVIEW_BUDGET_BYTES`] takes ≈ 600 B off this budget) or
/// paging `agent.list` — separate protocol decisions. The response-level
/// frame fit ([`fit_agent_list_frame`]) is the non-protocol half of that:
/// it lowers the preview cap per response when the row count demands it.
/// The user-set conversation `goal` (PROTOCOL §5.5 "Conversation goal",
/// 1–1,000 characters, never truncated) then joined the row so the chat
/// header and goal strip render from the list without opening each agent.
/// The worst-case row carries a goal of 1,000 four-byte characters (the
/// widest printable UTF-8, ≈ 4,010 B serialized): a measured ≈ 11,000 B
/// worst case, and the budget rose to 11.5 KiB (≈ 7% margin). Only agents
/// with a goal carry it and typical goals are a sentence or two (an ASCII
/// goal at the cap adds ≈ 1,010 B). A goal built from control characters
/// (escaped as 6-byte `\u00XX`) could exceed this; that is not realistic
/// input, and `agent.list` pages still stop at their 480,000-byte budget.
/// Its `goalSetBy` attribution (a principal id plus two profile names, each
/// capped at [`crate::conversation_goal::SET_BY_NAME_CAP_BYTES`], control
/// characters stripped) adds at most ≈ 600 B and is included in the measured
/// worst case.
pub const AGENT_LIST_ROW_BUDGET_BYTES: usize = 11 * 1024 + 512;

/// Response-level byte budget for the serialized `agent.list` rows array
/// (intent-hq/intent#5531, fourth recurrence of the oversize frame): the
/// per-field and per-row caps above bound each ROW, but the frame the
/// transport warns on (1 MiB = 1,048,576 B, `rpc_profile`) is the whole
/// RESPONSE, and a 459-session workspace whose rows all sat inside the row
/// contract (2,338 B/row average — previews at the 400 B cap, detail fields
/// stripped) still encoded to 1.07 MB. [`fit_agent_list_frame`] measures the
/// serialized rows against this budget after the per-row pass and, when
/// over, re-applies [`AgentLite::cap_list_previews_to`] with a tighter
/// preview budget. 1,000 KiB leaves ≈ 24 KiB under the warn threshold for
/// the envelope (`{"jsonrpc":"2.0","id":…,"result":{"agents":[…],
/// "retiredCount":…,"scopeCounts":{…},"delegatedCounts":{…}}}`, well under
/// 300 B on a workspace without delegated sessions and ≈ 70 B per
/// `byParent` entry otherwise (outside the rows array; see the §5.5 row) with
/// the small
/// counter / UUID `id`s real clients send). The `id` is client-chosen and
/// echoed by the router; the service layer never sees it, so a client that
/// sends a multi-KiB `id` adds its own bytes on top of this budget and can
/// still draw the WARN — that is the client's contribution, not the rows'.
pub const AGENT_LIST_FRAME_BUDGET_BYTES: usize = 1000 * 1024;

/// Smallest per-field preview budget the frame fit descends to
/// (intent-hq/intent#5531): the fit halves [`AGENT_LIST_PREVIEW_BUDGET_BYTES`]
/// (400 → 200 → 100 → this floor) until the rows array fits
/// [`AGENT_LIST_FRAME_BUDGET_BYTES`], and stops here so every list row keeps
/// a one-line-render-sized preview even on a workspace too large to fit —
/// the non-preview part of a row (ids, timestamps, flags) measures ≈ 1,140 B
/// on the motivating workspace, so with previews at zero the frame would
/// still overflow at ≈ 900 rows; bounding THAT needs paging (a protocol
/// decision), not harder truncation.
pub const AGENT_LIST_PREVIEW_FLOOR_BYTES: usize = 50;

/// Outcome of [`fit_agent_list_frame`] when the rows array was over
/// [`AGENT_LIST_FRAME_BUDGET_BYTES`] at the default preview cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentListFrameFit {
    /// Serialized size of the rows array at [`AGENT_LIST_PREVIEW_BUDGET_BYTES`].
    pub bytes_before: usize,
    /// Serialized size of the rows array after the tightened re-cap. May
    /// still exceed the budget when `preview_budget` reached
    /// [`AGENT_LIST_PREVIEW_FLOOR_BYTES`].
    pub bytes_after: usize,
    /// The preview budget the rows were re-capped to.
    pub preview_budget: usize,
}

/// Serialized size of the JSON array `rows` would encode to
/// (`[` + rows + separating commas + `]`), counted through a discarding writer.
fn agent_list_rows_bytes(rows: &[AgentLite]) -> usize {
    struct CountingSink(usize);
    impl std::io::Write for CountingSink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut sink = CountingSink(0);
    serde_json::to_writer(&mut sink, rows).map_or(0, |()| sink.0)
}

/// Response-level frame fit for `agent.list` rows (intent-hq/intent#5531):
/// the list path's per-row strip + cap pass
/// ([`AgentLite::strip_detail_only_fields`] + [`AgentLite::cap_list_previews`])
/// must already have run on every row. Measures the serialized rows array
/// against [`AGENT_LIST_FRAME_BUDGET_BYTES`]; when it fits, nothing changes
/// and `None` is returned. Otherwise the preview budget is halved from
/// [`AGENT_LIST_PREVIEW_BUDGET_BYTES`] and every row re-capped
/// ([`AgentLite::cap_list_previews_to`] is monotone, so re-capping an
/// already-capped row only shortens it) until the array fits or the budget
/// reaches [`AGENT_LIST_PREVIEW_FLOOR_BYTES`], whichever comes first. Row
/// shape is unchanged and no key outside the documented row contract is
/// introduced: the one presence effect stays inside the documented truncation
/// flags — an `input` that passed the 400-byte list cap unflagged and is
/// truncated by a tighter re-cap gains `inputTruncated: true` + `inputBytes`
/// (original serialized size), and a preview string that passed it unflagged
/// gains its `…Truncated: true` flag, exactly as the normal cap stamps them —
/// so no client sees a new wire shape.
/// O(rows) work: at most four serialization passes over the rows.
pub fn fit_agent_list_frame(rows: &mut [AgentLite]) -> Option<AgentListFrameFit> {
    let bytes_before = agent_list_rows_bytes(rows);
    if bytes_before <= AGENT_LIST_FRAME_BUDGET_BYTES {
        return None;
    }
    let mut preview_budget = AGENT_LIST_PREVIEW_BUDGET_BYTES;
    let mut bytes_after = bytes_before;
    while bytes_after > AGENT_LIST_FRAME_BUDGET_BYTES
        && preview_budget > AGENT_LIST_PREVIEW_FLOOR_BYTES
    {
        preview_budget = (preview_budget / 2).max(AGENT_LIST_PREVIEW_FLOOR_BYTES);
        for row in rows.iter_mut() {
            row.cap_list_previews_to(preview_budget);
        }
        bytes_after = agent_list_rows_bytes(rows);
    }
    Some(AgentListFrameFit {
        bytes_before,
        bytes_after,
        preview_budget,
    })
}

/// Key allowlist golden for a serialized `agent.list` row
/// (intent-hq/intent#5383): the top-level keys a list row may carry. The
/// row-budget golden test compares every key of a worst-case row against
/// this list — an unlisted key fails with guidance to either add it here
/// (list-relevant AND small) or serve it on `agent.get` / `agent.getSession`
/// only. Detail-only fields (`harnessFeatures`, `effortLevels`,
/// `contextReferences`, `fileBlocks`, `stats`) are deliberately absent: the
/// list projection strips them and the detail reads keep serving them.
/// Adding a key here is a wire-contract change — update
/// `docs/protocol/methods/agents.md` in the same commit and state which
/// rung of the derived-field ladder the field sits on.
pub const AGENT_LIST_ROW_KEYS: &[&str] = &[
    "id",
    "workspaceId",
    "parentAgentId",
    "backendSessionId",
    "acpSessionId",
    "name",
    "nameExplicitlySet",
    "model",
    "reasoningEffort",
    "provider",
    "status",
    "isActive",
    "isStreaming",
    "isProcessing",
    "isResponding",
    "isWaitingOnTool",
    "isWaitingForOtherAgents",
    "waitingForAgentIds",
    "waitingOnHooks",
    "waitingOnPrMonitors",
    "turnInFlight",
    "lastStreamActivityAt",
    "steerable",
    "contextUsage",
    "createdAt",
    "updatedAt",
    "lastActivity",
    "messageCount",
    "lastAgentResponse",
    "lastAgentResponseTruncated",
    "lastUserMessage",
    "lastUserMessageTruncated",
    "lastMessageRole",
    "lastMessageId",
    "lastToolUse",
    "digest",
    "digestTruncated",
    "stopReason",
    "stopReasonTimestamp",
    "stopReasonErrorCode",
    "stopReasonProviderId",
    "sessionCorrupted",
    "pendingDeleteAt",
    "retiredAt",
    "notificationsMuted",
    "pinned",
    "permissionPolicy",
    "effectivePermissionPolicy",
    "autoApproveProposedWorkspaces",
    "goal",
    "goalSetBy",
    "harnessVersion",
    "nodeId",
    "nodeName",
    "placement",
    "effectiveIsolation",
    "placementError",
    "setup",
    "cloudStart",
    "metadata",
];

/// Key allowlist golden for the nested `metadata` object of an `agent.list`
/// row; companion of [`AGENT_LIST_ROW_KEYS`] with the same rules.
/// `pendingProposals` / `proposalResolutions` are detail-only (the open
/// chat's proposal cards read them via `agent.get`) and deliberately
/// absent.
pub const AGENT_LIST_ROW_METADATA_KEYS: &[&str] = &[
    "isBackground",
    "specialist",
    "createdByAgentId",
    "taskNoteId",
    "completionReport",
    "completionReportTruncated",
    "completionReportTimestamp",
    "attentionRequestKind",
    "attentionRequestReason",
    "attentionRequestReasonTruncated",
    "attentionRequestTimestamp",
    "delegationDepth",
    "dismissedQuestionsMessageId",
    "pendingQuestionsMessageId",
    "lastSeenMessageId",
    "isInitialAgent",
    "sponsorAgentId",
    "chiefPromptVersion",
];

/// Serialized-size attribution of one JSON object for list-row budget
/// tests: `(total_bytes, per_key)` where `total_bytes` is the compact
/// serialized length of `value` and `per_key` charges each top-level entry
/// its serialized key, the `:` separator, its serialized value, and one
/// byte of `,`/`}` punctuation, sorted largest-first (ties by key). A
/// non-object value attributes everything to a single `<value>` entry.
/// Shared by the `agent.list` / `workspace.list` row-budget goldens so
/// their failure messages name the fields that blew the budget.
#[must_use]
pub fn serialized_key_bytes(value: &serde_json::Value) -> (usize, Vec<(String, usize)>) {
    let total = serde_json::to_vec(value).map_or(0, |v| v.len());
    let mut per_key: Vec<(String, usize)> = match value {
        serde_json::Value::Object(map) => map
            .iter()
            .map(|(k, v)| {
                let key_bytes = serde_json::to_vec(k).map_or(0, |b| b.len());
                let value_bytes = serde_json::to_vec(v).map_or(0, |b| b.len());
                (k.clone(), key_bytes + 1 + value_bytes + 1)
            })
            .collect(),
        _ => vec![("<value>".to_string(), total)],
    };
    per_key.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    (total, per_key)
}

/// Render a [`serialized_key_bytes`] breakdown as an aligned
/// `bytes  key` table (largest first) for assertion messages.
#[must_use]
pub fn format_key_bytes_table(total: usize, per_key: &[(String, usize)]) -> String {
    use std::fmt::Write as _;
    let mut out = format!("total {total} B\n");
    for (key, bytes) in per_key {
        let _ = writeln!(out, "{bytes:>7} B  {key}");
    }
    out
}

/// Per-session fields an agent must never learn about. `notificationsMuted`
/// is a user-facing notification preference served on the wire [`AgentLite`]
/// / [`AgentSession`] and stamped on persisted `agent:updated` / `agent:idle`
/// / `agent:attention-requested` payloads — an agent reading its own or a
/// sibling's mute state (directly, through event history, or through the
/// `event_notification` metadata of a completion / subscription wake) would
/// let it condition behavior on whether the user is watching. Scrubbed with
/// [`strip_agent_hidden_fields`] at every agent-facing boundary: the MCP
/// `ws.agent.*` / `ws.event.*` results and the per-event `data` copied into
/// parent-wake message metadata.
///
/// Every agent-facing egress that serves session or event data is listed in
/// the egress registry of the contract test
/// `crates/intent-acp/src/tests_hidden_field_egress.rs`, which proves no key
/// here survives any of them. Adding a key needs no test edit (the fixture
/// reads this const); adding a NEW egress requires a registry entry there.
pub const AGENT_HIDDEN_FIELDS: &[&str] = &["notificationsMuted"];

/// Recursively remove [`AGENT_HIDDEN_FIELDS`] from `value` (however deeply
/// nested in objects or arrays). Call it at the dispatch boundary of any new
/// agent-facing egress and register that egress in
/// `crates/intent-acp/src/tests_hidden_field_egress.rs` (see
/// [`AGENT_HIDDEN_FIELDS`]).
pub fn strip_agent_hidden_fields(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(obj) => {
            for key in AGENT_HIDDEN_FIELDS {
                obj.remove(*key);
            }
            for v in obj.values_mut() {
                strip_agent_hidden_fields(v);
            }
        }
        serde_json::Value::Array(items) => {
            for v in items {
                strip_agent_hidden_fields(v);
            }
        }
        _ => {}
    }
}

/// Metadata key under which the client-supplied `userAppMessageId` is
/// persisted on the `agent_message.metadata` JSON (PROTOCOL §5.5). Shared by
/// the router (which folds the top-level param into `messageMetadata`) and
/// the store (which lifts it back out as [`AgentMessage::app_message_id`]).
pub const USER_APP_MESSAGE_ID_KEY: &str = "userAppMessageId";

/// Lift the client-supplied app-message id out of a persisted `metadata`
/// payload: `Some` only when the metadata is an object carrying a non-empty,
/// non-whitespace string under [`USER_APP_MESSAGE_ID_KEY`]. Trimmed to match
/// the router's fold-side normalization, so a padded or whitespace-only value
/// smuggled directly through `messageMetadata` never surfaces as a
/// meaningless `appMessageId` on reads/events.
pub fn lift_app_message_id(metadata: Option<&serde_json::Value>) -> Option<String> {
    metadata
        .and_then(|m| m.get(USER_APP_MESSAGE_ID_KEY))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Metadata key under which the daemon stamps the authoring principal on
/// every user-origin message row and queue entry (multiplayer w2). A key of
/// its own, distinct from the agent-origin `fromAgentId` / `fromAgentName`
/// stamp, so client user-authorship predicates keyed on those fields are
/// unaffected. Daemon-authoritative: a client-supplied value is always
/// overwritten (wire caller) or stripped (agent / daemon caller).
pub const FROM_PRINCIPAL_ID_KEY: &str = "fromPrincipalId";

/// Lift the stamped authoring principal out of a persisted `metadata`
/// payload: `Some` only when the metadata is an object carrying a non-empty
/// string under [`FROM_PRINCIPAL_ID_KEY`].
pub fn lift_from_principal_id(metadata: Option<&serde_json::Value>) -> Option<PrincipalId> {
    metadata
        .and_then(|m| m.get(FROM_PRINCIPAL_ID_KEY))
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
        .map(|s| PrincipalId(s.to_string()))
}

/// The harness version stamped on every newly created agent session
/// (intent-hq/monorepo#2459). Single-source constant: session creation
/// (`agent.create` and everything funneling through it — delegate,
/// wakeOrCreate) stamps exactly this value, and a new session ALWAYS gets the
/// current version — the stamp depends only on creation time, never on the
/// creating parent's pinned version. Bump when versioned guidance behavior,
/// doctrine text or feature defaults change materially; existing sessions keep their stamped version
/// for life (no upgrade/migration path). Pre-feature rows backfill to "1.0"
/// (migration 0096).
pub const CURRENT_HARNESS_VERSION: &str = "3.25";

/// A harness experiment while it is built: registered and admitted
/// like a released one, but stamped only through the eval-only override
/// (`INTENTD_EVAL_HARNESS_VERSION`). Making it [`CURRENT_HARNESS_VERSION`]
/// sets this back to `None`. A later narrow release may bypass this version
/// without promoting the experiment or changing its existing session pins.
pub const STAGED_HARNESS_VERSION: Option<&str> = None;

/// The numerically newest registered version, regardless of rollout status.
pub const NEWEST_HARNESS_VERSION: &str = match STAGED_HARNESS_VERSION {
    Some(version) if version_is_newer(version, CURRENT_HARNESS_VERSION) => version,
    _ => CURRENT_HARNESS_VERSION,
};

// Constants here are validated MAJOR.MINOR strings with small numeric parts.
const fn version_is_newer(a: &str, b: &str) -> bool {
    const fn parts(version: &str) -> (u32, u32) {
        let bytes = version.as_bytes();
        let (mut major, mut minor, mut after_dot, mut i) = (0, 0, false, 0);
        while i < bytes.len() {
            if bytes[i] == b'.' {
                after_dot = true;
            } else if after_dot {
                minor = minor * 10 + (bytes[i] - b'0') as u32;
            } else {
                major = major * 10 + (bytes[i] - b'0') as u32;
            }
            i += 1;
        }
        (major, minor)
    }
    let (a_major, a_minor) = parts(a);
    let (b_major, b_minor) = parts(b);
    a_major > b_major || (a_major == b_major && a_minor > b_minor)
}

/// Harness versions that receive repository guidance, oldest first. The single
/// source for every admission gate and boundary test: bumping
/// [`CURRENT_HARNESS_VERSION`] means appending the new version here (and to
/// [`REPOSITORY_MONITOR_GUIDANCE_HARNESS_VERSIONS`]), and the compile-time
/// check below fails the build until that is done. Exact strings only, so
/// malformed or unknown stamps are never admitted.
pub const REPOSITORY_GUIDANCE_HARNESS_VERSIONS: &[&str] = &[
    "3.0", "3.1", "3.2", "3.3", "3.4", "3.5", "3.6", "3.7", "3.8", "3.9", "3.10", "3.11", "3.12",
    "3.13", "3.14", "3.15", "3.16", "3.17", "3.18", "3.19", "3.20", "3.21", "3.22", "3.23", "3.24",
    "3.25",
];

/// Harness versions that receive monitor-style repository guidance and the
/// repository-callback prompt envelope, oldest first. Always the newest part
/// of [`REPOSITORY_GUIDANCE_HARNESS_VERSIONS`] (checked at compile time).
pub const REPOSITORY_MONITOR_GUIDANCE_HARNESS_VERSIONS: &[&str] = &[
    "3.2", "3.3", "3.4", "3.5", "3.6", "3.7", "3.8", "3.9", "3.10", "3.11", "3.12", "3.13", "3.14",
    "3.15", "3.16", "3.17", "3.18", "3.19", "3.20", "3.21", "3.22", "3.23", "3.24", "3.25",
];

const fn const_str_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// `versions` ends with the newest registered version and includes both
/// current and staged, even when a narrow release bypasses an experiment.
const fn ends_with_current(versions: &[&str]) -> bool {
    let n = versions.len();
    if n == 0 || !const_str_eq(versions[n - 1], NEWEST_HARNESS_VERSION) {
        return false;
    }
    match STAGED_HARNESS_VERSION {
        Some(staged) => {
            let other = if const_str_eq(staged, NEWEST_HARNESS_VERSION) {
                CURRENT_HARNESS_VERSION
            } else {
                staged
            };
            let mut i = 0;
            while i + 1 < n {
                if const_str_eq(versions[i], other) {
                    return true;
                }
                i += 1;
            }
            false
        }
        None => true,
    }
}

const fn is_suffix_of(suffix: &[&str], list: &[&str]) -> bool {
    if suffix.len() > list.len() {
        return false;
    }
    let offset = list.len() - suffix.len();
    let mut i = 0;
    while i < suffix.len() {
        if !const_str_eq(suffix[i], list[offset + i]) {
            return false;
        }
        i += 1;
    }
    true
}

const fn is_major_minor(version: &str) -> bool {
    let bytes = version.as_bytes();
    let (mut i, mut dots, mut digits_in_part) = (0, 0, 0);
    while i < bytes.len() {
        match bytes[i] {
            b'0'..=b'9' => digits_in_part += 1,
            b'.' if digits_in_part > 0 => {
                dots += 1;
                digits_in_part = 0;
            }
            _ => return false,
        }
        i += 1;
    }
    dots == 1 && digits_in_part > 0
}

const _: () = {
    assert!(
        is_major_minor(CURRENT_HARNESS_VERSION),
        "CURRENT_HARNESS_VERSION must be MAJOR.MINOR (e.g. \"3.3\")"
    );
    assert!(
        match STAGED_HARNESS_VERSION {
            Some(version) => is_major_minor(version),
            None => true,
        },
        "STAGED_HARNESS_VERSION must be MAJOR.MINOR (e.g. \"3.3\")"
    );
    assert!(
        ends_with_current(REPOSITORY_GUIDANCE_HARNESS_VERSIONS),
        "CURRENT_HARNESS_VERSION changed: append it to REPOSITORY_GUIDANCE_HARNESS_VERSIONS"
    );
    assert!(
        ends_with_current(REPOSITORY_MONITOR_GUIDANCE_HARNESS_VERSIONS),
        "CURRENT_HARNESS_VERSION changed: append it to REPOSITORY_MONITOR_GUIDANCE_HARNESS_VERSIONS"
    );
    assert!(
        is_suffix_of(
            REPOSITORY_MONITOR_GUIDANCE_HARNESS_VERSIONS,
            REPOSITORY_GUIDANCE_HARNESS_VERSIONS
        ),
        "REPOSITORY_MONITOR_GUIDANCE_HARNESS_VERSIONS must be the newest part of REPOSITORY_GUIDANCE_HARNESS_VERSIONS"
    );
};

/// Explicit admission preserves repository guidance without admitting unknown versions.
#[must_use]
pub fn harness_supports_repository_guidance(version: &str) -> bool {
    REPOSITORY_GUIDANCE_HARNESS_VERSIONS.contains(&version)
}

/// Whether a session stamped with `version` gets monitor-style repository
/// guidance and the repository-callback prompt envelope. Exact match against
/// [`REPOSITORY_MONITOR_GUIDANCE_HARNESS_VERSIONS`].
#[must_use]
pub fn harness_uses_repository_monitor_guidance(version: &str) -> bool {
    REPOSITORY_MONITOR_GUIDANCE_HARNESS_VERSIONS.contains(&version)
}

/// Test support: the next minor and next major harness version after
/// [`NEWEST_HARNESS_VERSION`] (for "3.3": `["3.4", "4.0"]`). Boundary tests
/// use these as "not yet admitted" stamps instead of hard-coding a version
/// that a bump would silently admit.
#[doc(hidden)]
#[must_use]
pub fn harness_versions_after_current() -> [String; 2] {
    harness_versions_after(NEWEST_HARNESS_VERSION)
        .expect("NEWEST_HARNESS_VERSION is MAJOR.MINOR (checked at compile time)")
}

fn harness_versions_after(version: &str) -> Option<[String; 2]> {
    let (major, minor) = version.split_once('.')?;
    let (major, minor): (u32, u32) = (major.parse().ok()?, minor.parse().ok()?);
    Some([
        format!("{major}.{}", minor.checked_add(1)?),
        format!("{}.0", major.checked_add(1)?),
    ])
}

/// Serde default for [`AgentSession::harness_version`]: payloads persisted or
/// exported before harness versioning existed deserialize as "1.0", matching
/// the migration-0096 backfill. Deliberately the literal "1.0", NOT
/// [`CURRENT_HARNESS_VERSION`]: a version bump must never relabel pre-feature
/// payloads to a doctrine they were not created under.
fn default_harness_version() -> String {
    "1.0".to_string()
}

/// Metadata key under which the question-dismissal marker is persisted on the
/// `agent_session.metadata` JSON (PROTOCOL §5.5, pending questions): the id of the
/// assistant message whose trailing question resource blocks the user
/// dismissed via `agent.dismissQuestions`. No schema migration — the marker
/// rides the existing free-form `metadata` column and survives daemon
/// restarts. Read back by [`AgentSession::dismissed_questions_message_id`].
pub const DISMISSED_QUESTIONS_MESSAGE_ID_KEY: &str = "dismissedQuestionsMessageId";

/// Metadata key under which the pending-questions marker is persisted on the
/// `agent_session.metadata` JSON (PROTOCOL §5.5, pending questions): the id of the
/// assistant message whose trailing question resource blocks are still
/// awaiting an answer. Written at turn end when the persisted assistant tail
/// bears question blocks (a newer question-bearing turn overwrites it —
/// single-slot), and cleared (written as the empty string, which reads back as
/// absent) when the answer for that exact message id persists or the
/// transcript is truncated by `agent.editAndRegenerate`. Stored-on-write so
/// the pending-questions derivation stays a bounded metadata read and
/// pendingness survives later user messages, agent turns, and daemon
/// restarts. No schema migration — the marker rides the existing free-form
/// `metadata` column. Read back by
/// [`AgentSession::pending_questions_message_id`] /
/// [`AgentSession::pending_questions_marker_written`].
pub const PENDING_QUESTIONS_MESSAGE_ID_KEY: &str = "pendingQuestionsMessageId";

/// Metadata key under which the pending-proposals list is persisted on the
/// `agent_session.metadata` JSON (PROTOCOL §5.5): an ordered array of
/// `{ proposalId, messageId }` entries, one per proposal resource block whose
/// carrying assistant message persisted and whose proposal is still awaiting
/// an Apply/Dismiss resolution. Unlike the single-slot question marker this
/// is a SET — multiple proposals across turns stay pending together; a
/// re-proposed id replaces its older entry (newest wins, appended last). No
/// schema migration — the list rides the existing free-form `metadata`
/// column and survives daemon restarts. Read back by
/// [`AgentSession::pending_proposals`].
pub const PENDING_PROPOSALS_KEY: &str = "pendingProposals";

/// Metadata key under which resolved-proposal outcomes are persisted on the
/// `agent_session.metadata` JSON (PROTOCOL §5.5, `agent.resolveProposal`): a
/// `proposalId -> "applied" | "dismissed"` map recording how each formerly
/// pending proposal was resolved. Doubles as the durable idempotency marker
/// for `agent.resolveProposal`: re-resolving an id that is no longer pending
/// succeeds without a duplicate notice, across daemon restarts. An id is
/// never both pending and resolved: a re-proposed id re-enters the pending
/// list as a fresh card and its earlier outcome is dropped; its
/// re-resolution records a new one. Legacy metadata holding an id in both
/// reads as resolved ([`AgentSession::pending_proposals`]). Bounded: the resolver evicts the
/// oldest entries past its retention cap, so the map (and the `AgentLite`
/// projection lifting it into hot `agent.list` / `agent.get` payloads) never
/// grows without bound. No schema migration — the map rides the existing
/// free-form `metadata` column. Read back by
/// [`AgentSession::proposal_resolutions`].
pub const PROPOSAL_RESOLUTIONS_KEY: &str = "proposalResolutions";

/// Metadata key under which the workspaces created by applied
/// `workspace-create` proposals are persisted on the `agent_session.metadata`
/// JSON (PROTOCOL §5.5): a `proposalId -> workspaceId` map written when the
/// daemon resolves a card `applied` for a create it ran (`workspace.create
/// { origin }`, `ws.workspace.applyProposal`). Lets every client open the
/// created workspace from an applied card, including cards applied by the
/// agent, another client, or before a restart. Bounded to the ids still in
/// [`PROPOSAL_RESOLUTIONS_KEY`]. No schema migration — the map rides the
/// existing free-form `metadata` column. Read back by
/// [`AgentSession::proposal_created_workspaces`].
pub const PROPOSAL_CREATED_WORKSPACES_KEY: &str = "proposalCreatedWorkspaces";

/// The only two `outcome` values `agent.resolveProposal` accepts and the
/// [`PROPOSAL_RESOLUTIONS_KEY`] map may carry. The reader
/// ([`AgentSession::proposal_resolutions`]) filters entries against this set
/// so caller-seeded session metadata cannot smuggle an unknown outcome into
/// the projection or the RPC's idempotent echo.
pub const PROPOSAL_OUTCOME_APPLIED: &str = "applied";
/// See [`PROPOSAL_OUTCOME_APPLIED`].
pub const PROPOSAL_OUTCOME_DISMISSED: &str = "dismissed";

/// Metadata key under which answered secret requests are persisted on the
/// `agent_session.metadata` JSON (PROTOCOL §5.56): a
/// `requestId -> "provided" | "declined"` map written when the user answers
/// a card. Holds outcomes only, never a value. Lets every client settle the
/// card across reloads and daemon restarts without finding the notice row.
/// Bounded: the writer evicts the oldest entries past its retention cap. No
/// schema migration — the map rides the existing free-form `metadata`
/// column. Read back by [`AgentSession::secret_request_resolutions`].
pub const SECRET_REQUEST_RESOLUTIONS_KEY: &str = "secretRequestResolutions";

/// Metadata key under which the per-conversation seen marker is persisted on
/// the `agent_session.metadata` JSON (PROTOCOL §5.5): the id of the newest
/// transcript message the user has seen, advanced monotonically by
/// `agent.markSeen`. No schema migration — the marker rides the existing
/// free-form `metadata` column and survives daemon restarts. Read back by
/// [`AgentSession::last_seen_message_id`].
pub const LAST_SEEN_MESSAGE_ID_KEY: &str = "lastSeenMessageId";

/// Metadata key under which the last sender-machine hint delivered to an agent
/// is persisted on `agent_session.metadata`: `{ clientId, label }`. Used to
/// emit the hint once at chat start and again whenever the user switches
/// machines or mobile devices in remote/orchestrator mode, without repeating
/// on subsequent turns from the same device. Never projected onto `AgentLite`.
pub const LAST_SENDER_MACHINE_HINT_KEY: &str = "lastSenderMachineHint";

/// Metadata key under which a one-time "workspace folder purged" prompt
/// notice waits on `agent_session.metadata` (PROTOCOL §5.1 Revive): written
/// for the workspace's agents when a retired workspace is revived, and taken
/// (read + removed atomically) by the agent's next turn, which appends it as
/// a trailing `[SYSTEM NOTICE]`. No schema migration — it rides the existing
/// free-form `metadata` column and survives daemon restarts.
pub const PENDING_WORKSPACE_PURGE_NOTICE_KEY: &str = "pendingWorkspacePurgeNotice";

/// Metadata key under which a one-time "archive script ran" prompt notice
/// waits on `agent_session.metadata` (intent-hq/intent#8850): written for the
/// workspace's agents after its `archiveScript` runs at archive or purge, and
/// taken by the agent's next turn — which only starts once the workspace is
/// unarchived — so the model knows to check `.intent/config.json` before it
/// relies on resources the script removed.
pub const PENDING_ARCHIVE_SCRIPT_NOTICE_KEY: &str = "pendingArchiveScriptNotice";

/// Metadata key under which a one-time "the home moved" prompt notice waits
/// on `agent_session.metadata`: written when an agent that shared the
/// workspace's home checkout starts in a checkout of its own after a home
/// move (nodes.md "Moving the home" step 4), and taken by that start's turn.
pub const PENDING_HOME_MOVED_NOTICE_KEY: &str = "pendingHomeMovedNotice";

/// Metadata key under which the initial-agent flag is persisted on the
/// `agent_session.metadata` JSON (PROTOCOL §5.1/§5.5): stamped `true` by the
/// daemon's `workspace.create` initial-agent orchestration so clients can
/// classify the workspace's coordinator. No schema migration — the flag rides
/// the existing free-form `metadata` column and survives daemon restarts.
/// Read back by [`AgentSession::is_initial_agent`].
pub(crate) const IS_INITIAL_AGENT_KEY: &str = "isInitialAgent";

/// Sponsor attribution key in `agent_session.metadata` JSON: stamped by
/// `ws.agent.create({ topLevel: true })` with the creating agent's id so
/// `agent.list` / `agent.get` can serve `metadata.sponsorAgentId` on
/// sponsored top-level rows. Rides the existing free-form `metadata` column
/// (no schema migration), like [`IS_INITIAL_AGENT_KEY`]. Read back by
/// [`AgentSession::sponsor_agent_id`].
pub(crate) const SPONSOR_AGENT_ID_KEY: &str = "sponsorAgentId";

/// Client-supplied version of the Assistant prompt frozen at creation.
/// Never inferred from specialist identity or creation time.
pub const CHIEF_PROMPT_VERSION_KEY: &str = "chiefPromptVersion";

/// Read a positive JSON integer version; malformed legacy values fail closed.
pub fn chief_prompt_version(metadata: &serde_json::Value) -> Option<u32> {
    metadata
        .get(CHIEF_PROMPT_VERSION_KEY)
        .and_then(serde_json::Value::as_u64)
        .and_then(|n| u32::try_from(n).ok())
        .filter(|n| *n > 0)
}

/// Who originated an `agent.sendMessage`-shaped delivery (PROTOCOL §5.5).
/// `User` marks the explicit user-action front doors — the FE
/// `agent.sendMessage` RPC, a user-typed `agent.queueMessage` entry (the
/// FE's mid-turn reply path, restored as `User` on drain),
/// `agent.sendQueuedMessageNow`, and `agent.editAndRegenerate` — each of
/// which revives an archived workspace and retires a pending attention
/// request. Everything else (MCP
/// front-door sends, reportToParent / completion-watch / event-subscription
/// wakes, `agent.sendToTask`, `agent.wakeOrCreate`, internal continuations)
/// is `Automatic`: parked in the queue while the target's workspace is
/// archived (intent-hq/monorepo#2732) and never treated as user attention.
/// Pending questions gate NEITHER origin — a pending Q&A is resolved only by
/// an answer-tagged row, `agent.dismissQuestions`, or a newer question turn,
/// never by delivery order. `Automatic` is the `Default` so unmarked internal
/// paths fail closed (never mistaken for a user action).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MessageOrigin {
    /// FE-originated user action: `agent.sendMessage` (typed message or
    /// wizard answers), a drained `agent.queueMessage` entry,
    /// `agent.sendQueuedMessageNow`, or `agent.editAndRegenerate`.
    User,
    /// System/agent-originated delivery.
    #[default]
    Automatic,
}

impl MessageOrigin {
    /// `true` for [`MessageOrigin::User`].
    #[must_use]
    pub fn is_user(self) -> bool {
        matches!(self, MessageOrigin::User)
    }
}

/// Default maximum delegation depth to prevent unbounded recursive agent
/// creation (port of the TS `MAX_DELEGATION_DEPTH` in
/// `agent-interaction-tools.ts`). Runtime enforcement reads the live
/// `agents.maxDelegationDepth` setting (`0..=10`, defaulting to this constant).
/// Depth 0 = user-created agents, depth 1 = their children, depth 2 =
/// grandchildren (default max). A parent already at or above the configured
/// depth cannot spawn further delegates.
pub const MAX_DELEGATION_DEPTH: i64 = crate::config::DEFAULT_MAX_DELEGATION_DEPTH as i64;

/// Maximum length (chars) of a workspace `statusMessage` (port of the TS
/// `WORKSPACE_STATUS_MESSAGE_MAX_LENGTH` in `src/shared/types.ts`). The MCP
/// `set_workspace_status_message` tool enforces this cap before calling
/// `update_workspace`, matching the reference `ws.workspace.setStatusMessage`.
pub const WORKSPACE_STATUS_MESSAGE_MAX_LENGTH: usize = 500;

/// The workspace `statusMessage` a retire (the "purge workspace folder"
/// operation, PROTOCOL §5.1 Retired workspaces) writes, so the workspace card
/// shows the user that the folder is gone. A revive clears it only while
/// the message still equals this text.
pub const WORKSPACE_PURGED_STATUS_MESSAGE: &str = "Workspace folder purged to free disk space.";

/// Agent runtime session (§9.1). Field names/casing match the TS `AgentSession`
/// (`agent-session.ts`): `backendSessionId`, `acpSessionId` (write-once after
/// the provider's `session:created`), `nameExplicitlySet`, `systemPrompt`, etc.
/// `messages` is the append-only conversation log; `stats` is a derived snapshot
/// (not persisted, §19.2). `provider` is immutable once set on first real use.
// The bool fields mirror the TS wire shape; grouping them would change the
// serialized contract.
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSession {
    pub id: AgentId,
    pub workspace_id: WorkspaceId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend_session_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_session_id: Option<String>,
    pub name: String,
    #[serde(default)]
    pub name_explicitly_set: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Reasoning-effort level requested for this session (PROTOCOL §5.5,
    /// Option B). Stored as-is (providers interpret the vocabulary; the
    /// daemon never normalizes it) and applied on the next prompt send.
    /// `None` = provider default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// Effort levels the provider's `thought_level` config option advertised
    /// at the most recent session open (PROTOCOL §5.5, Option C), minus the
    /// adapter's `"default"` sentinel. Replaced wholesale at every session
    /// open; `None` when the provider advertised no such option (the FE falls
    /// back to catalog metadata). Never `Some(empty)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_levels: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
    /// Specialist id this agent was created with (`agent.create`'s `specialistId`),
    /// surfaced as `metadata.specialist` in the `AgentLite` projection. `None` for
    /// plain (non-specialist) agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub specialist: Option<String>,
    pub status: AgentStatus,
    #[serde(default)]
    pub is_active: bool,
    #[serde(default)]
    pub messages: Vec<AgentMessage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stats: Option<SessionStats>,
    /// Task note this agent is linked to (set on `agent.delegate` when
    /// `taskNoteId`/`noteId` is provided). Drives the `Linked-Note-Id:` trailer
    /// resolution for the daemon-side auto-commit-on-idle subscriber (LNI-1).
    /// `None` for non-task agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_note_id: Option<NoteId>,
    /// Opt-out flag forwarded from `agent.delegate`'s `skipAutoCommit`. When
    /// `true`, the auto-commit-on-idle subscriber skips this session even if it
    /// is task-linked (LNI-1). Omitted from the wire when `false` to preserve
    /// the TS `AgentSession` shape for non-opted-out sessions.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub skip_auto_commit: bool,
    /// The child's final report persisted by `agent.reportToParent` (P3-1.2b;
    /// FE `metadata.completionReport`). Surfaced as `metadata.completionReport`
    /// in the [`AgentLite`] projection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_report: Option<String>,
    /// ISO timestamp the completion report was saved at (FE
    /// `metadata.completionReportTimestamp`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_report_timestamp: Option<String>,
    /// Pending attention request raised by `ws.agent.requestDiscussion` /
    /// `ws.agent.reportBlocker`: `"discussion"` or `"blocker"`. Cleared when
    /// the agent next receives a message. Omitted when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attention_request_kind: Option<String>,
    /// The reason supplied with the pending attention request. Omitted when
    /// absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attention_request_reason: Option<String>,
    /// ISO timestamp the pending attention request was raised at. Omitted
    /// when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attention_request_timestamp: Option<String>,
    /// Delegation-chain depth (FE `metadata.delegationDepth`): 0/absent for
    /// user-created agents, parent depth + 1 for delegated children. Gates
    /// runaway delegation loops.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_depth: Option<i64>,
    /// The first message a delegated agent was started with (harvested from
    /// the `metadata.initialMessage` create param), persisted so a wake-up can
    /// resume. Served by `agent.getSession` only — deliberately absent from
    /// the `AgentLite` projection (see `AgentMetadata`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_message: Option<String>,
    /// Session-level context references captured at spawn (FE top-level
    /// `contextReferences`); an opaque JSON array persisted verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_references: Option<serde_json::Value>,
    /// Session-level image blocks captured at spawn (FE top-level
    /// `imageBlocks`); an opaque JSON array persisted verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_blocks: Option<serde_json::Value>,
    /// Session-level file blocks captured at spawn (FE top-level
    /// `fileBlocks`); an opaque JSON array persisted verbatim. Since
    /// protocol 10.0 every entry carries an attachment-registry
    /// `attachmentId` reference — inline `data` is rejected `-32602` at every
    /// input seam (PROTOCOL §5.5); rows persisted before 10.0 may still hold
    /// legacy inline entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_blocks: Option<serde_json::Value>,
    /// Whether the agent runs in the background (FE `metadata.isBackground`;
    /// G-A1/P3-1.2c). Persisted at `agent.create`/`agent.delegate` and served
    /// as `metadata.isBackground` in the [`AgentLite`] projection — the FE
    /// branches rehydration/list-placement/retry behavior on it. Omitted from
    /// the session wire form when `false` to preserve the TS `AgentSession`
    /// shape for foreground sessions.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_background: bool,
    /// Free-form `metadata` object persisted with the session (C1d-10a). Closes
    /// the metadata half of the P2-12a deferral for `agent_create_op` so the
    /// widened `agent.wakeOrCreate` composite can read back
    /// `delegationDepth` / `createdByAgentId` / `taskNoteId` / `isBackground`
    /// / `source` / `skipAutoCommit` from a parent's session without a
    /// follow-up round-trip. `None` for pre-existing rows and for creates
    /// that omit the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Value>,
    /// Canonical stop/finish reason from the latest terminal stream/status event
    /// (Phase 2 — daemon-side persistence of agent failure text). Surfaced as
    /// top-level `stopReason` on both `AgentSession` and `AgentLite` serialization,
    /// omitted when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    /// ISO timestamp recorded when `stop_reason` was persisted (terminal agent
    /// failures). Set alongside `stop_reason`, cleared wherever `stop_reason`
    /// clears (turn begin, `agent.retry`), so clients can render how long ago
    /// a parked-in-error session failed. Serialized as `stopReasonTimestamp`
    /// on both `AgentSession` and `AgentLite`; omitted when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason_timestamp: Option<String>,
    /// Machine-readable terminal failure classification persisted alongside
    /// `stop_reason` (currently `"quota-exceeded"` only; PROTOCOL §5.5). Set
    /// alongside `stop_reason`, cleared wherever `stop_reason` clears (turn
    /// begin, `agent.retry`), and omitted when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason_error_code: Option<String>,
    /// Exhausted provider or profile selection persisted alongside
    /// `stop_reason_error_code` (PROTOCOL §5.5). Cleared wherever `stop_reason`
    /// clears, and omitted when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason_provider_id: Option<String>,
    /// Derived-on-emit corrupted/poisoned-session flag (monorepo#940): `true`
    /// when the session is parked in `error` AND the failure classifies as
    /// session-fatal (provider block or deterministic prompt rejection) or the
    /// identical-failure streak hit the poisoned threshold — retry will
    /// recreate the provider session instead of resuming. NOT persisted: the
    /// service layer overlays it on read (`agent.getSession`); omitted from
    /// the wire when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub session_corrupted: bool,
    /// ISO deadline of an in-memory pending deletion (PROTOCOL §5.5): set on
    /// `agent.getSession` reads while an `agent.delete` grace window
    /// (`undoDelayMs > 0`) is running for this session. NOT persisted — the
    /// service layer overlays it on read from the in-memory registry, and a
    /// daemon restart drops the pending deletion (the session survives and
    /// the field disappears). Omitted (not `null`) when no deletion is
    /// pending.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_delete_at: Option<String>,
    /// ISO timestamp the session was soft-retired at (`ws.agent.retire`),
    /// or `None` for active sessions. A retired session keeps its full
    /// conversation (still searchable) but is INERT: excluded from default
    /// `agent.list` reads, unreachable on the agent-facing MCP surface, and
    /// nothing may start a turn on it. Cleared by the user/FE-initiated
    /// `agent.restore` wire method.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_at: Option<String>,
    /// Daemon-owned per-session notification mute flag, so every client
    /// (desktop, HUD, iOS) sees the same state. Toggled through
    /// `agent.update { notificationsMuted }` and served — always present,
    /// `false` included — here and as `AgentLite.notificationsMuted`. Never
    /// exposed to the agent itself (stripped from every `ws.agent.*` and
    /// `ws.event.*` MCP result).
    #[serde(default)]
    pub notifications_muted: bool,
    /// Daemon-owned per-session sidebar pin, so every client lists the same
    /// agents first. Toggled through `agent.update { pinned }`. The session
    /// wire form serves it only when `true` (absent means unpinned), while
    /// `AgentLite.pinned` is always present. A user preference, not agent
    /// activity: toggling it never advances `updated_at`, and ordinary
    /// full-row session writes never revert it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pinned: bool,
    /// Per-session permission policy override (PROTOCOL §8):
    /// `interactive` | `allow` | `auto` | `deny`, or `None` to follow the
    /// daemon default. Set through `agent.update { permissionPolicy }`; a
    /// user preference like [`Self::pinned`], so ordinary full-row session
    /// writes never revert it. Applied when the agent's process next starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_policy: Option<String>,
    /// Per-session preference to automatically approve future `workspace-create`
    /// proposals using workspace and daemon defaults (PROTOCOL §5.5). Toggled
    /// through `agent.update { autoApproveProposedWorkspaces }`. The session
    /// wire form serves it only when `true` (absent means `false`), while
    /// `AgentLite.autoApproveProposedWorkspaces` is always present. A user
    /// preference like [`Self::pinned`]: toggling it never advances
    /// `updated_at`, and ordinary full-row session writes never revert it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub auto_approve_proposed_workspaces: bool,
    /// User-set conversation goal (PROTOCOL §5.5 "Conversation goal"):
    /// 1–[`crate::conversation_goal::MAX_CHARS`] characters, `None` when
    /// unset (and then omitted from the wire form). Written only by the
    /// store's narrow goal writer behind `/goal` and `agent.setGoal`; a user preference like [`Self::pinned`], so it never
    /// advances `updated_at` and ordinary full-row session writes never
    /// revert it. Rendered into every outbound turn prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<String>,
    /// Who wrote [`Self::goal`] (PROTOCOL §5.5 "Conversation goal" →
    /// "Attribution"); `None` when no goal is set, when the writer was not a
    /// known principal, or for a goal written before the field existed.
    /// Written only together with `goal` by the same narrow goal writer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal_set_by: Option<crate::conversation_goal::GoalSetBy>,
    /// Harness version this session was stamped with at creation
    /// (intent-hq/monorepo#2459). Immutable for the session's life — a daemon
    /// upgrade never changes it, and there is no upgrade/migration/pinning
    /// op. Pre-feature rows read back "1.0" (migration-0096 backfill; same
    /// serde default for pre-feature payloads).
    #[serde(default = "default_harness_version")]
    pub harness_version: String,
    /// JSON snapshot of the effective `agentFeatures` on/off values captured
    /// at session creation ([`crate::settings_file::AgentFeaturesSettings`]
    /// in its camelCase wire form). Immutable like `harness_version` once
    /// set; later settings changes affect only new sessions. `None` only for
    /// legacy pre-snapshot rows that have not been activated since the
    /// feature landed: the service layer projects the current settings on
    /// read so the wire always carries a value, and the row's first
    /// activation freezes the snapshot lazily (one-time materialization;
    /// the legacy `task_graph_enabled` pin wins over the live setting).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness_features: Option<serde_json::Value>,
    pub created_at: String,
    pub updated_at: String,
}

/// The one shared starting record: fresh [`AgentId`] / [`WorkspaceId`],
/// [`AgentStatus::default`], the [`CURRENT_HARNESS_VERSION`] stamp, empty
/// strings and timestamps, no messages, `false`, `None`. Build rows with
/// struct-update syntax — `AgentSession { id, workspace_id, name,
/// ..Default::default() }` — and set only the fields that matter, so a new
/// field needs an edit here and nowhere else. `full_literal_lint` rejects a
/// full literal anywhere. Because the ids are fresh UUIDs, two default-built
/// rows never compare equal; a test that compares or looks up rows should set
/// `id` (and `workspace_id`) explicitly.
impl Default for AgentSession {
    fn default() -> Self {
        Self {
            id: AgentId::new(),
            workspace_id: WorkspaceId::new(),
            parent_agent_id: None,
            backend_session_id: None,
            acp_session_id: None,
            name: String::new(),
            name_explicitly_set: false,
            model: None,
            reasoning_effort: None,
            effort_levels: None,
            provider: None,
            system_prompt: None,
            specialist: None,
            status: AgentStatus::default(),
            is_active: false,
            messages: Vec::new(),
            stats: None,
            task_note_id: None,
            skip_auto_commit: false,
            completion_report: None,
            completion_report_timestamp: None,
            attention_request_kind: None,
            attention_request_reason: None,
            attention_request_timestamp: None,
            delegation_depth: None,
            initial_message: None,
            context_references: None,
            image_blocks: None,
            file_blocks: None,
            is_background: false,
            metadata: None,
            stop_reason: None,
            stop_reason_timestamp: None,
            stop_reason_error_code: None,
            stop_reason_provider_id: None,
            session_corrupted: false,
            pending_delete_at: None,
            retired_at: None,
            notifications_muted: false,
            pinned: false,
            permission_policy: None,
            auto_approve_proposed_workspaces: false,
            goal: None,
            goal_set_by: None,
            harness_version: CURRENT_HARNESS_VERSION.to_string(),
            harness_features: None,
            created_at: String::new(),
            updated_at: String::new(),
        }
    }
}

impl AgentSession {
    /// The question-dismissal marker persisted under
    /// [`DISMISSED_QUESTIONS_MESSAGE_ID_KEY`] in the session's free-form
    /// `metadata`: `Some` only when the metadata is an object carrying a
    /// non-empty string under that key. The pending-questions derivation
    /// compares this against the pending marker — a match means the user
    /// dismissed that message's questions and nothing is pending.
    pub fn dismissed_questions_message_id(&self) -> Option<&str> {
        self.metadata
            .as_ref()
            .and_then(|m| m.get(DISMISSED_QUESTIONS_MESSAGE_ID_KEY))
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
    }

    /// The pending-questions marker persisted under
    /// [`PENDING_QUESTIONS_MESSAGE_ID_KEY`] in the session's free-form
    /// `metadata`: `Some` only when the metadata is an object carrying a
    /// non-empty string under that key. The pending-questions derivation reads
    /// it directly (no transcript walk) — a set marker that differs from
    /// [`AgentSession::dismissed_questions_message_id`] means questions are
    /// still pending. Cleared markers are written as the empty string, which
    /// reads back as `None` here while
    /// [`AgentSession::pending_questions_marker_written`] stays `true`.
    pub fn pending_questions_message_id(&self) -> Option<&str> {
        self.metadata
            .as_ref()
            .and_then(|m| m.get(PENDING_QUESTIONS_MESSAGE_ID_KEY))
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
    }

    /// `true` when the pending-questions marker key is PRESENT in the
    /// session's metadata at all (set or cleared-to-empty). Distinguishes a
    /// session the marker-based derivation has already written (an empty
    /// marker authoritatively means "nothing pending") from a pre-upgrade
    /// session that never saw a marker write, where the derivation must fall
    /// back to the transcript tail walk so a live pending set is not lost
    /// across the upgrade.
    pub fn pending_questions_marker_written(&self) -> bool {
        self.metadata
            .as_ref()
            .and_then(|m| m.get(PENDING_QUESTIONS_MESSAGE_ID_KEY))
            .is_some_and(serde_json::Value::is_string)
    }

    /// The effective pending-proposals list: [`Self::pending_proposals_raw`]
    /// minus every id that also has an outcome in
    /// [`Self::proposal_resolutions`]. Invariant (PROTOCOL §5.5): a proposal
    /// id is never both pending and resolved. Legacy metadata can still hold
    /// such a contradiction (an id-less card re-proposed under a resolved
    /// title before re-recording cleared the stale outcome, or a resolve that
    /// failed between its two writes); it reads as RESOLVED here, matching
    /// what clients render for the card. Every reader (the `AgentLite`
    /// projection, `agent.resolveProposal`, `workspace.create { origin }`,
    /// `ws.workspace.applyProposal`) goes through this view; only the
    /// pending-list writers read the raw list so they can drop the stale
    /// entry on their next write.
    #[must_use]
    pub fn pending_proposals(&self) -> Vec<PendingProposal> {
        let resolutions = self.proposal_resolutions();
        let mut pending = self.pending_proposals_raw();
        if !resolutions.is_empty() {
            pending.retain(|p| !resolutions.contains_key(&p.proposal_id));
        }
        pending
    }

    /// The pending-proposals list exactly as persisted under
    /// [`PENDING_PROPOSALS_KEY`] in the session's free-form `metadata`: the
    /// ordered `{ proposalId, messageId }` entries recorded as awaiting
    /// resolution, NOT filtered against [`Self::proposal_resolutions`] — use
    /// [`Self::pending_proposals`] for what is really pending. Order is
    /// preserved; malformed entries (non-object, missing/empty ids) are
    /// skipped defensively. Absent key, non-array value, or an empty array
    /// all read as an empty list.
    pub fn pending_proposals_raw(&self) -> Vec<PendingProposal> {
        self.metadata
            .as_ref()
            .and_then(|m| m.get(PENDING_PROPOSALS_KEY))
            .and_then(serde_json::Value::as_array)
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(|e| {
                        serde_json::from_value::<PendingProposal>(e.clone())
                            .ok()
                            .filter(|p| !p.proposal_id.is_empty() && !p.message_id.is_empty())
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The resolved-proposal outcomes persisted under
    /// [`PROPOSAL_RESOLUTIONS_KEY`] in the session's free-form `metadata`:
    /// a `proposalId -> "applied" | "dismissed"` map. Malformed entries are
    /// skipped defensively — empty ids, and any outcome outside the
    /// [`PROPOSAL_OUTCOME_APPLIED`] / [`PROPOSAL_OUTCOME_DISMISSED`] set
    /// (session creation persists caller metadata unchanged, so a seeded
    /// entry with an arbitrary outcome must not read as authoritative).
    /// Absent key or a non-object value reads as an empty map.
    pub fn proposal_resolutions(&self) -> serde_json::Map<String, serde_json::Value> {
        self.metadata
            .as_ref()
            .and_then(|m| m.get(PROPOSAL_RESOLUTIONS_KEY))
            .and_then(serde_json::Value::as_object)
            .map(|entries| {
                entries
                    .iter()
                    .filter(|(id, outcome)| {
                        !id.is_empty()
                            && outcome.as_str().is_some_and(|o| {
                                o == PROPOSAL_OUTCOME_APPLIED || o == PROPOSAL_OUTCOME_DISMISSED
                            })
                    })
                    .map(|(id, outcome)| (id.clone(), outcome.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The answered secret requests persisted under
    /// [`SECRET_REQUEST_RESOLUTIONS_KEY`]: a
    /// `requestId -> "provided" | "declined"` map. Entries with an empty id
    /// or any other outcome are skipped, so seeded metadata cannot read as
    /// authoritative. Absent key or a non-object value reads as empty.
    pub fn secret_request_resolutions(&self) -> serde_json::Map<String, serde_json::Value> {
        self.metadata
            .as_ref()
            .and_then(|m| m.get(SECRET_REQUEST_RESOLUTIONS_KEY))
            .and_then(serde_json::Value::as_object)
            .map(|entries| {
                entries
                    .iter()
                    .filter(|(id, outcome)| {
                        !id.is_empty() && matches!(outcome.as_str(), Some("provided" | "declined"))
                    })
                    .map(|(id, outcome)| (id.clone(), outcome.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The created-workspace ids persisted under
    /// [`PROPOSAL_CREATED_WORKSPACES_KEY`] in the session's free-form
    /// `metadata`: a `proposalId -> workspaceId` map. Entries with an empty
    /// id or a non-string / empty workspace id are skipped defensively.
    /// Absent key or a non-object value reads as an empty map.
    pub fn proposal_created_workspaces(&self) -> serde_json::Map<String, serde_json::Value> {
        self.metadata
            .as_ref()
            .and_then(|m| m.get(PROPOSAL_CREATED_WORKSPACES_KEY))
            .and_then(serde_json::Value::as_object)
            .map(|entries| {
                entries
                    .iter()
                    .filter(|(id, ws)| !id.is_empty() && ws.as_str().is_some_and(|w| !w.is_empty()))
                    .map(|(id, ws)| (id.clone(), ws.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The per-conversation seen marker persisted under
    /// [`LAST_SEEN_MESSAGE_ID_KEY`] in the session's free-form `metadata`:
    /// `Some` only when the metadata is an object carrying a non-empty string
    /// under that key. Clients position the "New messages" divider right
    /// after this message on conversation entry.
    pub fn last_seen_message_id(&self) -> Option<&str> {
        self.metadata
            .as_ref()
            .and_then(|m| m.get(LAST_SEEN_MESSAGE_ID_KEY))
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
    }

    /// The initial-agent flag persisted under [`IS_INITIAL_AGENT_KEY`] in the
    /// session's free-form `metadata`: `true` only when the metadata is an
    /// object carrying the JSON boolean `true` under that key (any other
    /// value — absent, `false`, or non-boolean — reads as `false`). Stamped
    /// by the daemon's `workspace.create` initial-agent orchestration.
    pub fn is_initial_agent(&self) -> bool {
        self.metadata
            .as_ref()
            .and_then(|m| m.get(IS_INITIAL_AGENT_KEY))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
    }

    /// The sponsor attribution persisted under [`SPONSOR_AGENT_ID_KEY`] in
    /// the session's free-form `metadata`: the agent that created this
    /// independent top-level agent via `ws.agent.create({ topLevel: true })`.
    /// `None` for non-sponsored sessions (absent, empty, or non-string
    /// values all read as `None`).
    pub fn sponsor_agent_id(&self) -> Option<&str> {
        self.metadata
            .as_ref()
            .and_then(|m| m.get(SPONSOR_AGENT_ID_KEY))
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
    }
}

/// One pending-proposal entry in the [`PENDING_PROPOSALS_KEY`] list
/// (PROTOCOL §5.5): the proposal's identity (`applyToolCallId ??
/// preview.title`, the same identity `proposal_resource_uri` encodes) plus
/// the id of the assistant message carrying the proposal resource block, so
/// clients can recover the full proposal from the transcript.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingProposal {
    pub proposal_id: String,
    pub message_id: String,
}

/// Nested `metadata` object on [`AgentLite`] (PROTOCOL §5.5). Mirrors the subset
/// of the TS `AgentMetadata` the iOS `AgentSession.parseAgent` reads:
/// `isBackground`, `specialist`, `createdByAgentId` (the parent/spawning agent),
/// and `taskNoteId` — plus the persistence-gap fields the FE writer stored
/// under `metadata` (`completionReport`, `completionReportTimestamp`,
/// `delegationDepth`; P3-1.2b). `isBackground` is always
/// emitted (iOS reads it with a `false` default) and carries the persisted
/// session value (G-A1/P3-1.2c); the rest are omitted when absent.
///
/// The persisted spawn-time `initialMessage` is deliberately ABSENT from this
/// projection (extending the monorepo#2932 list carve-out to `agent.get`):
/// it is the last unbounded `AgentLite` field, no client reads it off agent
/// rows (the FE is write-only at creation; iOS never references it), and the
/// detail read `agent.getSession` still serves the full persisted value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentMetadata {
    pub is_background: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub specialist: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_note_id: Option<NoteId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_report: Option<String>,
    /// `true` only when the list-row preview cap
    /// ([`AgentLite::cap_list_previews_to`]) shortened `completionReport`;
    /// omitted otherwise (never `false`). List-shaped rows only — the detail
    /// reads skip the list cap (they serve the stored report) and never set it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub completion_report_truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_report_timestamp: Option<String>,
    /// Pending attention request (`"discussion"` / `"blocker"`); omitted when
    /// absent. Mirrors [`AgentSession::attention_request_kind`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attention_request_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attention_request_reason: Option<String>,
    /// `true` only when the list-row preview cap
    /// ([`AgentLite::cap_list_previews_to`]) shortened
    /// `attentionRequestReason`; omitted otherwise (never `false`). A client
    /// seeing it renders the reason as a prefix and reads `agent.get` for the
    /// full text (intent-hq/intent#7250 follow-up).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub attention_request_reason_truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attention_request_timestamp: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation_depth: Option<i64>,
    /// Question-dismissal marker (PROTOCOL §5.5, pending questions): the id of the
    /// assistant message whose trailing question resource blocks the user
    /// dismissed via `agent.dismissQuestions`. Clients gate the Q&A wizard on
    /// it so a dismissed question set never re-surfaces (including after
    /// reload). Omitted when nothing was dismissed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dismissed_questions_message_id: Option<String>,
    /// Authoritative pending-question marker (PROTOCOL §5.5): a non-empty
    /// message id means that message's questions are pending; an empty string
    /// means no questions are pending. Omitted only for legacy sessions whose
    /// raw metadata never carried the marker key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_questions_message_id: Option<String>,
    /// Pending-proposals list (PROTOCOL §5.5): the ordered
    /// `{ proposalId, messageId }` entries still awaiting an Apply/Dismiss
    /// resolution, mirroring [`AgentSession::pending_proposals`]. Unlike the
    /// single-slot question marker this is a set — multiple proposals across
    /// turns stay pending together. Omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_proposals: Vec<PendingProposal>,
    /// Resolved-proposal outcomes (PROTOCOL §5.5, `agent.resolveProposal`):
    /// a `proposalId -> "applied" | "dismissed"` map recording how each
    /// formerly pending proposal was resolved, mirroring
    /// [`AgentSession::proposal_resolutions`]. Clients render resolved
    /// transcript proposal cards from it. Omitted when empty.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub proposal_resolutions: serde_json::Map<String, serde_json::Value>,
    /// Workspaces created by applied `workspace-create` proposals
    /// (PROTOCOL §5.5): a `proposalId -> workspaceId` map, mirroring
    /// [`AgentSession::proposal_created_workspaces`]. Clients open the
    /// created workspace from an applied card with it. Omitted when empty.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub proposal_created_workspaces: serde_json::Map<String, serde_json::Value>,
    /// Answered secret requests (PROTOCOL §5.56): a
    /// `requestId -> "provided" | "declined"` map, mirroring
    /// [`AgentSession::secret_request_resolutions`]. Clients settle secret
    /// cards from it. Detail-only. Omitted when empty.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub secret_request_resolutions: serde_json::Map<String, serde_json::Value>,
    /// Per-conversation seen marker (PROTOCOL §5.5): the id of the newest
    /// transcript message the user has seen, advanced monotonically by
    /// `agent.markSeen`. Clients position the "New messages" divider right
    /// after it on conversation entry. Omitted when nothing was marked seen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen_message_id: Option<String>,
    /// Initial-agent flag (PROTOCOL §5.1/§5.5): present as `true` only when
    /// the raw session metadata carries the daemon-stamped
    /// [`IS_INITIAL_AGENT_KEY`] boolean `true` (the `workspace.create`
    /// initial-agent orchestration). Omitted otherwise — never `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_initial_agent: Option<bool>,
    /// Sponsor attribution for `ws.agent.create({ topLevel: true })`-created
    /// agents: the agent that created this INDEPENDENT top-level agent.
    /// Attribution only —
    /// unlike `createdByAgentId` it implies no parent linkage, no reporting
    /// obligation, and no delegation depth. Rides the free-form session
    /// `metadata` under [`SPONSOR_AGENT_ID_KEY`] (like
    /// [`IS_INITIAL_AGENT_KEY`]); omitted for non-peer agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sponsor_agent_id: Option<String>,
    /// Explicit creation-time Assistant prompt version. Missing/invalid legacy
    /// markers are omitted; prompt or specialist changes invalidate it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chief_prompt_version: Option<u32>,
}

/// Lightweight `agent.list` / `agent.get` projection (PROTOCOL §5.5). Mirrors
/// the TS `AgentLite`: the full [`AgentSession`] with `messages`,
/// `systemPrompt`, and the session-level `imageBlocks` stripped (clients fetch
/// the transcript via `agent.getConversation`; the spawn-time image blocks —
/// potentially large base64 blobs — are detail-only and served by
/// `agent.getSession`), plus a derived `messageCount`, the
/// `lastAgentResponse` / `digest` / `lastUserMessage` computed from the
/// transcript, a nested `metadata` object, and the runtime activity flags the
/// iOS coverflow reads.
// The bool fields mirror the TS wire shape; grouping them would change the
// serialized contract.
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentLite {
    pub id: AgentId,
    pub workspace_id: WorkspaceId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend_session_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_session_id: Option<String>,
    pub name: String,
    #[serde(default)]
    pub name_explicitly_set: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Reasoning-effort level for the session (PROTOCOL §5.5, Option B);
    /// mirrors [`AgentSession::reasoning_effort`]. Omitted when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// Session-discovered effort levels (PROTOCOL §5.5, Option C); mirrors
    /// [`AgentSession::effort_levels`]. Omitted when the provider advertised
    /// no `thought_level` option at session open.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_levels: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    pub status: AgentStatus,
    #[serde(default)]
    pub is_active: bool,
    /// Runtime activity flags (iOS `isStreaming`/`isProcessing`/`isResponding`).
    /// `isStreaming`/`isProcessing` stay `false` (the projection has no separate
    /// stream/process distinction); `isResponding` is the daemon-owned in-flight
    /// signal and is overlaid by the service projection (it stays `false` here in
    /// [`AgentLite::from_session`], which has no runtime context).
    #[serde(default)]
    pub is_streaming: bool,
    #[serde(default)]
    pub is_processing: bool,
    #[serde(default)]
    pub is_responding: bool,
    /// Daemon-owned waiting flags (PROTOCOL §5.5/§7.1): the BE-authoritative port
    /// of the FE agent-state selectors so clients render verbatim. `isWaitingOnTool`
    /// is true when the in-flight turn has an unresolved `tool_use` (a tool call
    /// awaiting its result); `isWaitingForOtherAgents` is true when the agent
    /// parents one or more pending completion watches. Both stay `false` in
    /// [`AgentLite::from_session`] (no runtime context) and are overlaid by the
    /// service projection.
    #[serde(default)]
    pub is_waiting_on_tool: bool,
    #[serde(default)]
    pub is_waiting_for_other_agents: bool,
    /// The specific child agent-ids this agent is waiting on (the distinct
    /// `child_agent_id`s of its pending completion watches; PROTOCOL §5.5/§7.1).
    /// Consistent with `isWaitingForOtherAgents`: non-empty iff that flag is
    /// `true`, empty array otherwise. Always serialized (never null/omitted) so
    /// clients consume verbatim without healing. Stays empty in
    /// [`AgentLite::from_session`] (no runtime context) and is overlaid by the
    /// service projection.
    #[serde(default)]
    pub waiting_for_agent_ids: Vec<AgentId>,
    /// Idle-visibility: light metadata for the agent's active
    /// (`scheduled`/`running`) background hooks —
    /// `[{ hookId, name, nextRunAt?, expiresAt? }]` — so a parent/client can
    /// tell a hook-waiting idle agent from a stalled one. Omitted when the
    /// agent owns no active hook. Stays empty in
    /// [`AgentLite::from_session`] (no runtime context) and is overlaid by
    /// the service projection.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waiting_on_hooks: Vec<serde_json::Value>,
    /// Idle-visibility (unified external-wait, mirrors `waitingOnHooks`):
    /// light metadata for the agent's active PR monitors —
    /// `[{ monitorId, repo, prNumber, title? }]` — so a parent/client can
    /// tell a PR-monitor-waiting idle agent from a stalled one. Omitted when
    /// the agent owns no active monitor. Stays empty in
    /// [`AgentLite::from_session`] (no runtime context) and is overlaid by
    /// the service projection.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waiting_on_pr_monitors: Vec<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waiting_on_script_monitors: Vec<serde_json::Value>,
    /// Turn-liveness (STAB-125): `turnInFlight` is `true` while a
    /// `session/prompt` turn's live-turn slot is open for this agent, and
    /// `lastStreamActivityAt` is the RFC-3339 timestamp of the most recent
    /// stream event observed for that turn — so a poller can tell a
    /// long-but-alive turn (timestamp advancing) from a wedged agent
    /// (timestamp pinned) before anything persists. Both are additive wire
    /// fields: `turnInFlight` stays `false` and `lastStreamActivityAt` is
    /// omitted in [`AgentLite::from_session`] (no runtime context); the
    /// service projection overlays them.
    #[serde(default)]
    pub turn_in_flight: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_stream_activity_at: Option<String>,
    /// Agent steer (PROTOCOL §5.5 "Steering a running turn"): `true` while
    /// the agent's live provider session can take a `priority: "steer"`
    /// message. Stays `false` in [`AgentLite::from_session`] (no runtime
    /// context) and is overlaid by the service projection.
    #[serde(default)]
    pub steerable: bool,
    /// Context-window occupancy from the latest ACP `usage_update`
    /// (intent-hq/intent#3797, additive): `{ used, size, updatedAt,
    /// cacheExpiresAt?, cacheLifetimeMs? }` — latest-wins, persisted
    /// (intent-hq/intent#10787). Omitted when no report exists. Stays `None`
    /// in [`AgentLite::from_session`] and is overlaid by the service
    /// projection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_usage: Option<ContextUsage>,
    /// The agent's adapter advertised a `compact` command in its latest ACP
    /// `available_commands_update` (intent-hq/intent#10787, additive).
    /// Omitted when `false`; overlaid by the service projection.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub compactable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stats: Option<SessionStats>,
    pub created_at: String,
    pub updated_at: String,
    /// Most-recent activity timestamp; derived from `updated_at` (iOS falls back
    /// to this after `updatedAt`). Mid-turn the service projection overlays the
    /// live-turn stream stamp when newer (monorepo#3647), so it advances on
    /// tool-call/stream activity while nothing has persisted yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_activity: Option<String>,
    pub message_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_agent_response: Option<String>,
    /// `true` only when the list-row preview cap
    /// ([`AgentLite::cap_list_previews_to`]) shortened `lastAgentResponse`; omitted
    /// otherwise (never `false`). List-shaped rows only. Reports the list
    /// cap alone: `agent.get` skips it but serves its own bounded preview.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub last_agent_response_truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_user_message: Option<String>,
    /// `true` only when the list-row preview cap
    /// ([`AgentLite::cap_list_previews_to`]) shortened `lastUserMessage`; omitted
    /// otherwise (never `false`). List-shaped rows only. Reports the list
    /// cap alone: `agent.get` skips it but serves its own bounded preview.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub last_user_message_truncated: bool,
    /// Role (`"user"` / `"assistant"`) of the session's newest
    /// user/assistant transcript message — system (and any other) rows are
    /// transparent. Additive wire field; omitted when the session has no
    /// user/assistant message. Mid-turn, the service projection overlays
    /// `"assistant"` once the in-flight turn has derivable streamed text
    /// (the same gate as the live `lastAgentResponse` overlay).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_message_role: Option<String>,
    /// Row id of the session's newest user/assistant transcript message —
    /// system (and any other) rows are transparent, matching
    /// `lastMessageRole`. Additive wire field; omitted when the session has
    /// no user/assistant message. Serves per-agent unread computation
    /// against `metadata.lastSeenMessageId` without transcript reads
    /// (intent-hq/monorepo#1597). No live-turn overlay: mid-turn it stays on
    /// the last persisted message until the assistant row persists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_message_id: Option<String>,
    /// Preview of the newest user/assistant message's LAST `tool_use` block —
    /// `{ name, input?, inputTruncated?, inputBytes? }` with `input` bounded
    /// by [`SLIM_PROJECTION_BUDGET_BYTES`] (see [`last_tool_use_preview`]) —
    /// served from the persisted `agent_session.last_tool_use_preview` column
    /// (0098) maintained at message-write time. Additive wire field; omitted
    /// when the newest user/assistant message carries no `tool_use` block (or
    /// the session has no such message).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_tool_use: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
    /// `true` only when the list-row preview cap
    /// ([`AgentLite::cap_list_previews_to`]) shortened `digest`; omitted
    /// otherwise (never `false`). List-shaped rows only. Reports the list
    /// cap alone: `agent.get` skips it but serves its own bounded preview.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub digest_truncated: bool,
    /// Session-level context references persisted at spawn (P3-1.2b); omitted
    /// when absent so pre-gap wire shapes are unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_references: Option<serde_json::Value>,
    /// Session-level file blocks persisted at spawn (PROTOCOL §5.5); omitted
    /// when absent so pre-existing wire shapes are unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_blocks: Option<serde_json::Value>,
    /// Canonical stop/finish reason from the latest terminal stream/status event
    /// (Phase 2). Top-level `stopReason`, matching the FE shared type; omitted when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    /// When `stopReason` was recorded; see [`AgentSession::stop_reason_timestamp`].
    /// Top-level `stopReasonTimestamp`; omitted when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason_timestamp: Option<String>,
    /// Machine-readable failure classification; see
    /// [`AgentSession::stop_reason_error_code`]. Top-level
    /// `stopReasonErrorCode`; omitted when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason_error_code: Option<String>,
    /// Exhausted provider/profile selection; see
    /// [`AgentSession::stop_reason_provider_id`]. Top-level
    /// `stopReasonProviderId`; omitted when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason_provider_id: Option<String>,
    /// Derived-on-emit corrupted/poisoned-session flag (monorepo#940); see
    /// [`AgentSession::session_corrupted`]. Overlaid by the service projection
    /// (`agent.list`/`agent.get`); omitted from the wire when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub session_corrupted: bool,
    /// ISO deadline of an in-memory pending deletion (PROTOCOL §5.5): set on
    /// `agent.list` / `agent.get` rows while an `agent.delete` grace window
    /// (`undoDelayMs > 0`) is running for this session, so clients can render
    /// or hide the row as they choose. Never persisted — overlaid by the
    /// service projection from the in-memory registry (stays `None` in
    /// [`AgentLite::from_session`], which has no runtime context); a daemon
    /// restart drops the pending deletion and the field disappears. Omitted
    /// (not `null`) when no deletion is pending.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_delete_at: Option<String>,
    /// `true` while the agent's live provider process started with a named
    /// profile's earlier saved settings (PROTOCOL §5.54 activation). Omitted
    /// once they match or no process is live. Overlaid by the service
    /// projection (no runtime context in [`AgentLite::from_session`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub using_earlier_profile_settings: bool,
    /// `{ providerRef, reason: "profile-missing" | "provider-disabled" }`
    /// when the session's named profile selection would refuse the next
    /// turn (PROTOCOL §5.54). Overlaid by the service projection; omitted
    /// otherwise and always for bare provider ids.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_replacement_required: Option<serde_json::Value>,
    /// ISO timestamp the session was soft-retired at; mirrors
    /// [`AgentSession::retired_at`]. Omitted for active sessions. Rows
    /// carrying it appear in `agent.list` only with `includeRetired: true`
    /// (and always in `agent.get`, so clients can render the preserved
    /// conversation read-only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_at: Option<String>,
    /// Per-session notification mute flag; mirrors
    /// [`AgentSession::notifications_muted`]. Always emitted (like
    /// `metadata.isBackground`) so clients can gate alerts from the list row.
    #[serde(default)]
    pub notifications_muted: bool,
    /// Per-session sidebar pin; mirrors [`AgentSession::pinned`]. Always
    /// emitted (like `notificationsMuted`), so its presence tells clients the
    /// daemon accepts `agent.update { pinned }`; older daemons omit it.
    #[serde(default)]
    pub pinned: bool,
    /// Per-session permission policy override; mirrors
    /// [`AgentSession::permission_policy`]. Always emitted (`null` = the
    /// daemon default), so its presence tells clients the daemon accepts
    /// `agent.update { permissionPolicy }`.
    #[serde(default)]
    pub permission_policy: Option<String>,
    /// The policy the agent's next process start uses: the override, else
    /// the daemon default. Overlaid by the service projection (no runtime
    /// context here); omitted for remote agents, whose machine applies
    /// `remoteAgents.permission`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_permission_policy: Option<String>,
    /// Per-session preference to automatically approve future `workspace-create`
    /// proposals; mirrors [`AgentSession::auto_approve_proposed_workspaces`].
    /// Always emitted (like `pinned`), so its presence tells clients the daemon
    /// accepts `agent.update { autoApproveProposedWorkspaces }`.
    #[serde(default)]
    pub auto_approve_proposed_workspaces: bool,
    /// User-set conversation goal; mirrors [`AgentSession::goal`]. Omitted
    /// when unset: support is advertised by `conversationGoal: 1`, not by
    /// this key's presence (PROTOCOL §5.5 "Conversation goal").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<String>,
    /// Who wrote [`Self::goal`]; mirrors [`AgentSession::goal_set_by`].
    /// Omitted when absent (PROTOCOL §5.5 "Conversation goal" → "Attribution").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal_set_by: Option<crate::conversation_goal::GoalSetBy>,
    /// Harness version the session was stamped with at creation; mirrors
    /// [`AgentSession::harness_version`] (intent-hq/monorepo#2459).
    #[serde(default = "default_harness_version")]
    pub harness_version: String,
    /// Captured `agentFeatures` snapshot; mirrors
    /// [`AgentSession::harness_features`]. `None` for pre-snapshot rows here
    /// (no settings context) — the service projection overlays the current
    /// settings so `agent.get` always carries a value. Detail-only: stripped
    /// from `agent.list` rows by [`Self::strip_detail_only_fields`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness_features: Option<serde_json::Value>,
    /// Execution node of a remote agent (PROTOCOL `methods/nodes.md`
    /// placed-agent projection). Omitted for local agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Lease the remote agent runs under. Omitted for local agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    /// The configured display name of the remote agent's node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_name: Option<String>,
    /// The resolved `placement` of a remote agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<crate::placement::AgentPlacement>,
    /// `pending` until the remote agent's isolated checkout is ready, then
    /// `isolated`. Omitted for local agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_isolation: Option<crate::remote_launch::EffectiveIsolation>,
    /// Why the remote agent could not start on its node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement_error: Option<crate::remote_launch::PlacementError>,
    /// The submodule pins a remote agent was placed with, parents first.
    /// Detail-only; omitted for local agents and agents placed before pins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submodules: Option<Vec<crate::remote_launch::RemoteSubmodulePin>>,
    /// The setup of a remote agent's checkout on its machine; rows omit its
    /// output. Absent for local agents and before the first nodeProtocol 10
    /// launch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<crate::remote_launch::RemoteSetupStatus>,
    /// While the agent's cloud machine starts: `{ step }`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloud_start: Option<crate::machines::CloudStart>,
    pub metadata: AgentMetadata,
}

impl AgentLite {
    /// Project an [`AgentSession`] into its `agent.list`/`agent.get` form,
    /// stripping `messages`/`systemPrompt` and attaching the derived fields.
    pub fn from_session(
        session: AgentSession,
        message_count: u64,
        last_agent_response: Option<String>,
        last_user_message: Option<String>,
        digest: Option<String>,
        last_message_role: Option<String>,
        last_message_id: Option<String>,
    ) -> Self {
        let dismissed_questions_message_id =
            session.dismissed_questions_message_id().map(str::to_string);
        let pending_questions_message_id = session.pending_questions_marker_written().then(|| {
            session
                .pending_questions_message_id()
                .unwrap_or_default()
                .to_string()
        });
        let pending_proposals = session.pending_proposals();
        let proposal_resolutions = session.proposal_resolutions();
        let proposal_created_workspaces = session.proposal_created_workspaces();
        let secret_request_resolutions = session.secret_request_resolutions();
        let last_seen_message_id = session.last_seen_message_id().map(str::to_string);
        let is_initial_agent = session.is_initial_agent().then_some(true);
        let sponsor_agent_id = session.sponsor_agent_id().map(str::to_string);
        let chief_prompt_version = session.metadata.as_ref().and_then(chief_prompt_version);
        let remote =
            crate::remote_launch::RemotePlacementView::from_metadata(session.metadata.as_ref());
        let metadata = AgentMetadata {
            attention_request_reason_truncated: false,
            completion_report_truncated: false,
            is_background: session.is_background,
            specialist: session.specialist,
            created_by_agent_id: session.parent_agent_id.clone(),
            task_note_id: session.task_note_id.clone(),
            completion_report: session.completion_report,
            completion_report_timestamp: session.completion_report_timestamp,
            attention_request_kind: session.attention_request_kind,
            attention_request_reason: session.attention_request_reason,
            attention_request_timestamp: session.attention_request_timestamp,
            delegation_depth: session.delegation_depth,
            dismissed_questions_message_id,
            pending_questions_message_id,
            pending_proposals,
            proposal_resolutions,
            proposal_created_workspaces,
            secret_request_resolutions,
            last_seen_message_id,
            is_initial_agent,
            sponsor_agent_id,
            chief_prompt_version,
        };
        Self {
            digest_truncated: false,
            last_agent_response_truncated: false,
            last_user_message_truncated: false,
            id: session.id,
            workspace_id: session.workspace_id,
            parent_agent_id: session.parent_agent_id,
            backend_session_id: session.backend_session_id,
            acp_session_id: session.acp_session_id,
            name: session.name,
            name_explicitly_set: session.name_explicitly_set,
            model: session.model,
            reasoning_effort: session.reasoning_effort,
            effort_levels: session.effort_levels,
            provider: session.provider,
            status: session.status,
            is_active: session.is_active,
            is_streaming: false,
            is_processing: false,
            is_responding: false,
            is_waiting_on_tool: false,
            is_waiting_for_other_agents: false,
            waiting_for_agent_ids: Vec::new(),
            waiting_on_hooks: Vec::new(),
            waiting_on_pr_monitors: Vec::new(),
            waiting_on_script_monitors: Vec::new(),
            turn_in_flight: false,
            steerable: false,
            last_stream_activity_at: None,
            context_usage: None,
            compactable: false,
            stats: session.stats,
            last_activity: Some(session.updated_at.clone()),
            created_at: session.created_at,
            updated_at: session.updated_at,
            message_count,
            last_agent_response,
            last_user_message,
            last_message_role,
            last_message_id,
            // Overlaid by the service projections from the persisted 0098
            // column ([`Self::last_tool_use`]); no session-level source here.
            last_tool_use: None,
            digest,
            context_references: session.context_references,
            file_blocks: session.file_blocks,
            stop_reason: session.stop_reason,
            stop_reason_timestamp: session.stop_reason_timestamp,
            stop_reason_error_code: session.stop_reason_error_code,
            stop_reason_provider_id: session.stop_reason_provider_id,
            session_corrupted: session.session_corrupted,
            pending_delete_at: session.pending_delete_at,
            using_earlier_profile_settings: false,
            provider_replacement_required: None,
            retired_at: session.retired_at,
            notifications_muted: session.notifications_muted,
            pinned: session.pinned,
            permission_policy: session.permission_policy,
            effective_permission_policy: None,
            auto_approve_proposed_workspaces: session.auto_approve_proposed_workspaces,
            goal: session.goal,
            goal_set_by: session.goal_set_by,
            harness_version: session.harness_version,
            harness_features: session.harness_features,
            node_id: remote
                .as_ref()
                .filter(|r| !r.is_unlinked())
                .map(|r| r.node_id.clone()),
            lease_id: remote
                .as_ref()
                .filter(|r| !r.is_unlinked())
                .map(|r| r.lease_id.clone()),
            cloud_start: remote.as_ref().and_then(|r| r.cloud_start),
            node_name: remote.as_ref().map(|r| r.node_name.clone()),
            placement: remote.as_ref().map(|r| r.placement.clone()),
            effective_isolation: remote.as_ref().map(|r| r.effective_isolation),
            submodules: remote
                .as_ref()
                .filter(|_| crate::node_link::offers_prepared_checkout())
                .and_then(|r| {
                    r.submodules.as_ref().map(|pins| {
                        pins.iter()
                            .map(|pin| crate::remote_launch::RemoteSubmodulePin {
                                path: pin.path.clone(),
                                commit: pin.commit.clone(),
                            })
                            .collect()
                    })
                }),
            setup: remote
                .as_ref()
                .filter(|_| crate::node_link::offers_prepared_checkout())
                .and_then(|r| r.setup.clone()),
            placement_error: remote.and_then(|r| r.placement_error),
            metadata,
        }
    }

    /// List-path detail-field strip (intent-hq/intent#5383): drop the fields
    /// that only the open-agent (detail) UI reads — `harnessFeatures`,
    /// `effortLevels`, `contextReferences`, `fileBlocks`, `stats`, the
    /// placed agent's `leaseId`, `metadata.pendingProposals`,
    /// `metadata.proposalResolutions`, `metadata.proposalCreatedWorkspaces`,
    /// `metadata.secretRequestResolutions` — so an
    /// `agent.list` row carries only what list contexts render. Every one of
    /// these is presence-detected on the wire (`skip_serializing_if`), so a
    /// stripped row simply omits the key (absent, never `null`). `agent.list`
    /// applies this to every row alongside [`Self::cap_list_previews`]; the
    /// detail reads (`agent.get` / `agent.getSession`) never call it and keep
    /// serving the full values. Serve-time projection only — nothing changes
    /// at write time. The key allowlist goldens [`AGENT_LIST_ROW_KEYS`] /
    /// [`AGENT_LIST_ROW_METADATA_KEYS`] pin the resulting shape.
    ///
    /// The other placed-agent fields (`nodeId`, `nodeName`, `placement`,
    /// `effectiveIsolation`, `placementError`) stay on the row: the agent
    /// list badges remote agents and shows their provisioning state, which
    /// must follow `effectiveIsolation` from `pending` to `isolated` without
    /// the agent being opened.
    pub fn strip_detail_only_fields(&mut self) {
        self.harness_features = None;
        self.lease_id = None;
        self.submodules = None;
        if let Some(setup) = self.setup.as_mut() {
            setup.output = None;
            setup.output_truncated = None;
        }
        self.effort_levels = None;
        self.context_references = None;
        self.file_blocks = None;
        self.stats = None;
        self.metadata.pending_proposals.clear();
        self.metadata.proposal_resolutions.clear();
        self.metadata.proposal_created_workspaces.clear();
        self.metadata.secret_request_resolutions.clear();
    }

    /// List-path preview capping (list-payload cost contract, extending
    /// monorepo#2932): bound every render-preview field to
    /// [`AGENT_LIST_PREVIEW_BUDGET_BYTES`] — `lastAgentResponse`,
    /// `lastUserMessage`, `digest`, and `metadata.completionReport` are
    /// truncated char-boundary safe against their JSON-SERIALIZED size
    /// (escaping-heavy content cannot defeat the wire-frame goal by
    /// expanding 6x on serialization). The remaining free-text strings a
    /// list row carries get the same truncation at a cap sized for
    /// the field — `metadata.attentionRequestReason` (a long reason blew
    /// the row budget in production, intent-hq/intent#5383) at the preview
    /// budget, and `name` / `model` / `nodeName` at [`AGENT_LIST_NAME_CAP_BYTES`]
    /// — so every free-text string a list row
    /// carries is bounded (`placementError` is capped at write time,
    /// [`crate::remote_launch::PLACEMENT_ERROR_DETAIL_MAX_BYTES`];
    /// `lastToolUse.name` is the one string left
    /// untouched: it is a tool identifier, not free text, and the FE keys
    /// its tool classification on it). `lastToolUse` keeps the documented §5.5
    /// preview contract (`{ name, input?, inputTruncated?, inputBytes? }`):
    /// only an over-budget `input` is replaced by [`cap_json_value`]'s
    /// structure-preserving preview, with `inputTruncated: true` stamped
    /// structurally and `inputBytes` recording the input's serialized size —
    /// a write-time `inputBytes` (already-flagged persisted preview) is kept,
    /// so it always names the ORIGINAL block's size, mirroring
    /// [`last_tool_use_preview`]. Each of the five preview strings that is
    /// actually shortened gets its sibling flag (`lastAgentResponseTruncated`,
    /// `lastUserMessageTruncated`, `digestTruncated`,
    /// `metadata.completionReportTruncated`,
    /// `metadata.attentionRequestReasonTruncated`; intent-hq/intent#7250
    /// follow-up) so clients never mistake a prefix for the full value; the
    /// identifier-sized `name` / `model` / `nodeName` caps stay
    /// unflagged.
    /// `name` is never touched, so the FE's tool
    /// classification keeps working. These fields exist to render a one-line
    /// summary in list contexts, so `agent.list` applies this to every row;
    /// the detail reads (`agent.get` / `agent.getSession`) never call it and
    /// keep serving full values. Equivalent to
    /// [`Self::cap_list_previews_to`] at [`AGENT_LIST_PREVIEW_BUDGET_BYTES`].
    pub fn cap_list_previews(&mut self) {
        self.cap_list_previews_to(AGENT_LIST_PREVIEW_BUDGET_BYTES);
    }

    /// [`Self::cap_list_previews`] with an explicit per-field preview budget
    /// in place of [`AGENT_LIST_PREVIEW_BUDGET_BYTES`] — the seam the
    /// response-level frame fit ([`fit_agent_list_frame`],
    /// intent-hq/intent#5531) uses to re-cap every row of an over-budget
    /// `agent.list` response harder. Only the six preview slots
    /// (`lastAgentResponse`, `lastUserMessage`, `digest`,
    /// `metadata.completionReport`, `metadata.attentionRequestReason`,
    /// `lastToolUse.input`) follow `preview_budget`; `name` / `model` keep their
    /// own fixed cap. Monotone: re-capping an
    /// already-capped row at a smaller budget only shortens it.
    pub fn cap_list_previews_to(&mut self, preview_budget: usize) {
        use serde_json::Value;
        // JSON-escaped content bytes of `s` as it will hit the wire (quotes
        // excluded), counted through a discarding writer like
        // [`slim_body_size`]: escaping-heavy content (`"`/`\`/control chars,
        // up to 6 bytes per char) must count against the budget, or a
        // control-character-dense preview would defeat the frame-size goal.
        fn escaped_len(s: &str) -> usize {
            struct CountingSink(usize);
            impl std::io::Write for CountingSink {
                fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                    self.0 += buf.len();
                    Ok(buf.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }
            let mut sink = CountingSink(0);
            serde_json::to_writer(&mut sink, s).map_or(0, |()| sink.0.saturating_sub(2))
        }
        fn cap_str(s: &mut String, budget: usize) -> bool {
            let mut end = s.len().min(budget);
            loop {
                while end > 0 && !s.is_char_boundary(end) {
                    end -= 1;
                }
                let escaped = escaped_len(&s[..end]);
                if escaped <= budget || end == 0 {
                    break;
                }
                // Proportional shrink: `escaped > budget` makes the new
                // end strictly smaller, so the loop converges without
                // overshooting escaping-heavy content to zero.
                end = end * budget / escaped;
            }
            if end < s.len() {
                s.truncate(end);
                true
            } else {
                false
            }
        }
        /// Caps `field` and returns whether it was shortened.
        fn cap_string(field: &mut Option<String>, budget: usize) -> bool {
            field.as_mut().is_some_and(|s| cap_str(s, budget))
        }
        /// Caps a flagged preview: `|=` so a re-cap (frame fit) never clears
        /// a flag an earlier pass stamped (intent-hq/intent#7250 follow-up).
        fn cap_flagged(field: &mut Option<String>, truncated: &mut bool, budget: usize) {
            *truncated |= cap_string(field, budget);
        }
        let budget = preview_budget;
        cap_flagged(
            &mut self.last_agent_response,
            &mut self.last_agent_response_truncated,
            budget,
        );
        cap_flagged(
            &mut self.last_user_message,
            &mut self.last_user_message_truncated,
            budget,
        );
        cap_flagged(&mut self.digest, &mut self.digest_truncated, budget);
        let meta = &mut self.metadata;
        cap_flagged(
            &mut meta.completion_report,
            &mut meta.completion_report_truncated,
            budget,
        );
        cap_flagged(
            &mut meta.attention_request_reason,
            &mut meta.attention_request_reason_truncated,
            budget,
        );
        // Identifier-sized caps stay unflagged: realistic values never reach them.
        cap_str(&mut self.name, AGENT_LIST_NAME_CAP_BYTES);
        cap_string(&mut self.model, AGENT_LIST_NAME_CAP_BYTES);
        cap_string(&mut self.node_name, AGENT_LIST_NAME_CAP_BYTES);
        match self.last_tool_use.as_mut() {
            Some(Value::Object(preview)) => {
                if let Some(input) = preview.get("input") {
                    let size = slim_body_size(input);
                    if size > preview_budget {
                        let mut budget = preview_budget;
                        let capped = cap_json_value(input, &mut budget);
                        preview.insert("input".to_string(), capped);
                        preview.insert("inputTruncated".to_string(), Value::Bool(true));
                        preview
                            .entry("inputBytes")
                            .or_insert_with(|| serde_json::json!(size));
                    }
                }
            }
            // Defensive: the persisted 0098 preview is always the object
            // shape above; a non-object value still gets the whole-value
            // bound so no row can smuggle an unbounded payload.
            Some(other) if slim_body_size(other) > preview_budget => {
                let mut budget = preview_budget;
                *other = cap_json_value(other, &mut budget);
            }
            _ => {}
        }
    }
}

/// Optional wire fields on `agent.create` beyond the ported core
/// (`workspaceId`/`name`/`model`/`specialistId`/`idempotencyKey`/`agentId`)
/// — carried in a struct to keep the trait signature manageable. All fields are
/// optional; the FE fills them in when routing an agent-spawn through the daemon
/// so the seam does not need to make a follow-up RPC for provider/context.
///
/// `provider` is persisted on the created [`AgentSession`] (existing column).
/// `metadata` is harvested for the persistence-gap fields (`delegationDepth`,
/// `initialMessage`, `contextReferences`; P3-1.2b); `contextReferences` /
/// `imageBlocks` / `isBackground` also land as session-level fields (top-level
/// params win over the `metadata` fallback). `agentType`, `workspacePath`, and
/// `workspaceContext` are accepted and currently forwarded no further
/// (deferred per the P2-12a audit).
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct AgentCreateExtra {
    /// Opt in to remembering this successful manual creation’s specialist.
    pub remember_specialist: bool,
    pub provider: Option<String>,
    /// Reasoning-effort level persisted on the created session (PROTOCOL
    /// §5.5, Option B). Stored as-is when a non-empty string; empty /
    /// whitespace-only values collapse to `None` at the boundary.
    pub reasoning_effort: Option<String>,
    pub agent_type: Option<String>,
    pub metadata: Option<serde_json::Value>,
    pub workspace_path: Option<String>,
    pub workspace_context: Option<serde_json::Value>,
    pub context_references: Option<serde_json::Value>,
    pub image_blocks: Option<serde_json::Value>,
    /// Session-level file blocks captured at spawn (PROTOCOL §5.5, v10.0):
    /// every entry carries an attachment-registry `attachmentId` reference
    /// (inline `data` is rejected `-32602`); validated at the create seam
    /// like send/queue.
    pub file_blocks: Option<serde_json::Value>,
    pub is_background: Option<bool>,
    /// The documented `placement` object (PROTOCOL `model-platform-routing`):
    /// present only when the caller chose one, so an omitted placement keeps
    /// today's local launch. `null` is rejected rather than read as omitted.
    #[serde(deserialize_with = "crate::placement::present")]
    pub placement: Option<crate::placement::AgentPlacement>,
    /// `isolated: true` (nodes.md "Isolated sub-agents"): the agent gets its
    /// own checkout and is never placed in a shared one.
    pub isolated: Option<bool>,
    /// Internal override for the created session's `nameExplicitlySet` flag.
    /// Not accepted from the wire (`#[serde(skip)]`): `agent_delegate_op`
    /// sets `Some(false)` so a delegated child keeps its task-derived name
    /// while remaining renameable by the `ws.workspace.setAgentName`
    /// (`skipIfExplicitlySet: true`) opening-turn self-rename. `None`
    /// preserves the default `name.is_some()` behavior.
    #[serde(skip)]
    pub name_explicitly_set: Option<bool>,
}

/// Wire input for `agent.delegate` (PROTOCOL §5.5). `workspaceId` is passed
/// separately; these are the delegation options. Built by the router/MCP
/// surface; the runtime wiring lands in a later milestone.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct AgentDelegateInput {
    pub task_note_id: Option<NoteId>,
    pub note_id: Option<NoteId>,
    pub task_text: Option<String>,
    pub agent_instructions: Option<String>,
    pub specialist: Option<String>,
    /// Bare model id for the delegated child (PROTOCOL §5.5). Compound
    /// `provider:model` ids are rejected on the wire with `-32602` before
    /// any side effect — pass [`Self::provider`] alongside the bare id.
    pub model: Option<String>,
    /// Explicit ACP provider for the delegated child (PROTOCOL §5.5).
    /// Disambiguates models that exist under multiple providers. Wins over
    /// every derived resolution rung (specialist frontmatter, settings
    /// default); must name a known, available provider.
    pub provider: Option<String>,
    /// Reasoning-effort level for the delegated child (PROTOCOL §5.5/§5.11).
    /// Wins over the chosen model option's `reasoningEffort` and the
    /// specialist's frontmatter scalar; validated against the cached model
    /// catalog's `effortLevels` evidence when the resolved model has any.
    pub reasoning_effort: Option<String>,
    pub behavior_prompt: Option<String>,
    pub wait_mode: Option<String>,
    pub skip_auto_commit: Option<bool>,
    /// Retired per-agent isolation selector. `"cow"` is rejected with
    /// `-32602` / `data.code: "isolation-removed"` before any side effect
    /// (per-agent `CoW` sandboxes were removed in protocol 16); `"direct"` and
    /// `"shared"` are accepted as no-ops, except on a sub-agent that inherits
    /// a remote parent's placement, where any `isolation` is rejected. An
    /// agent that is not placed on a remote machine works in the workspace
    /// checkout.
    pub isolation: Option<String>,
    /// Occupancy override: a task that already has a live assigned agent
    /// rejects a second delegation unless `force: true` is passed to
    /// intentionally add another agent.
    pub force: Option<bool>,
    /// The documented `placement` object for the delegated child, or the
    /// default of every batch task (an entry's own wins). `null` is
    /// rejected rather than read as omitted.
    #[serde(deserialize_with = "crate::placement::present")]
    pub placement: Option<crate::placement::AgentPlacement>,
    /// `isolated: true` (nodes.md "Isolated sub-agents"): the delegated child gets its
    /// own checkout and is never placed in a shared one. The
    /// default of every batch task (an entry's own wins).
    pub isolated: Option<bool>,
    /// Batch form (PROTOCOL §5.5): a list of tasks to classify and start
    /// together — each entry either a bare task-note id or a
    /// [`BatchTaskEntry::Options`] object carrying per-task
    /// `specialist`/`model`/`provider`/`reasoningEffort` overrides. Mutually exclusive
    /// with `taskNoteId`/`noteId`/`taskText`, and the single-task-only
    /// `agentInstructions`/`force` are rejected alongside it; when present
    /// the result enumerates every listed task with its disposition
    /// (`started` / `held:*` / `skipped`) plus the unlock plan. Single-task
    /// calls (this field absent) behave exactly as before.
    pub tasks: Option<Vec<BatchTaskEntry>>,
    /// REMOVED batch conflict override (PROTOCOL §5.5): kept as a field only
    /// so a request still passing `greedy` gets a clear rejection instead of
    /// being silently ignored — delegate a held task individually to force
    /// it past a conflict hold. `Option<Option<bool>>` via
    /// [`deserialize_optional_field`] so an explicit `null` (`Some(None)`)
    /// is detected as present and rejected too; only a missing field
    /// (`None`) passes.
    #[serde(deserialize_with = "deserialize_optional_field")]
    pub greedy: Option<Option<bool>>,
}

/// One entry of the batch `agent.delegate` `tasks` array (PROTOCOL §5.5):
/// either a bare task-note id string (the original shape, unchanged) or an
/// object carrying the id plus per-task option overrides.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum BatchTaskEntry {
    /// Bare task-note id — inherits the call's top-level
    /// `specialist`/`model`/`provider`/`reasoningEffort` defaults.
    Id(NoteId),
    /// Object entry with per-task overrides.
    Options(BatchTaskOptions),
}

impl BatchTaskEntry {
    /// The task-note id this entry addresses, regardless of shape.
    #[must_use]
    pub fn task_note_id(&self) -> &NoteId {
        match self {
            BatchTaskEntry::Id(id) => id,
            BatchTaskEntry::Options(opts) => &opts.task_note_id,
        }
    }
}

/// Object form of a batch `tasks` entry (PROTOCOL §5.5): per-task
/// `specialist`/`model`/`provider`/`reasoningEffort`/`placement` override the
/// call's top-level defaults for that task only. `agentInstructions` is carried solely so the
/// delegate op can reject it with a clear error — it is never honored (each
/// started task's first message resolves from its own task note).
/// `deny_unknown_fields` so a typo'd or unsupported per-entry key (e.g.
/// `behaviorPrompt`, `waitMode`, `greedy`) fails deserialization instead of
/// being silently dropped — the same silent-ignore failure mode the modeled
/// rejection fields exist to prevent (works with `untagged`: serde buffers
/// the content).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BatchTaskOptions {
    pub task_note_id: NoteId,
    #[serde(default)]
    pub specialist: Option<String>,
    /// Bare model id — compound `provider:model` ids reject with `-32602`
    /// on the wire (PROTOCOL §5.5); pass `provider` alongside the bare id.
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    #[serde(default)]
    pub agent_instructions: Option<String>,
    /// This task's `placement`, replacing the call's whole object; `null`
    /// is rejected rather than read as omitted.
    #[serde(default, deserialize_with = "crate::placement::present")]
    pub placement: Option<crate::placement::AgentPlacement>,
    /// This task's `isolated`, replacing the call's default.
    #[serde(default)]
    pub isolated: Option<bool>,
}

/// Optional `create.*` payload on [`AgentWakeOrCreateInput`] — the fields the
/// widened `agent.wakeOrCreate` (C1d-10a) forwards into `agent.create` when the
/// task has no live/resumable assigned agent. Mirrors the FE
/// `WakeOrCreateTaskAgentTool` create payload: `name`, `specialist`,
/// `provider`, `agentType`, `model`, `contextReferences`, `metadata`, and
/// `skipAutoCommit`. All optional so the pre-widening wire shape stays valid;
/// specialist/model inheritance from a previous assigned session wins over
/// these when both are present.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct AgentWakeCreateOptions {
    pub name: Option<String>,
    pub specialist: Option<String>,
    pub provider: Option<String>,
    pub agent_type: Option<String>,
    /// Bare model id — compound `provider:model` ids reject with `-32602`
    /// on the wire (PROTOCOL §5.5); pass `provider` alongside the bare id.
    pub model: Option<String>,
    /// Reasoning-effort level for the created child (PROTOCOL §5.5/§5.11),
    /// used only on the create branch. Overridden by the wake-level
    /// [`AgentWakeOrCreateInput::reasoning_effort`] when both are present.
    pub reasoning_effort: Option<String>,
    pub context_references: Option<serde_json::Value>,
    pub metadata: Option<serde_json::Value>,
    pub skip_auto_commit: Option<bool>,
    /// The documented `placement` object, used only when a new agent is
    /// created; an existing assigned agent keeps where it runs.
    #[serde(deserialize_with = "crate::placement::present")]
    pub placement: Option<crate::placement::AgentPlacement>,
    /// `isolated`, used only when a new agent is created.
    pub isolated: Option<bool>,
}

/// Wire input for `agent.wakeOrCreate` (PROTOCOL §5.5, widened by C1d-10a).
/// `workspaceId`, `taskNoteId`, `contextMessage` are passed separately (the
/// existing 3-required-params shape). Everything here is optional so the
/// pre-widening callers stay green: `model` is the wake-branch model override;
/// `callerAgentId`/`delegationDepth` drive the delegation-depth guard;
/// `messageMetadata` is threaded onto the delivered context message on both
/// branches; `create` carries the rich `agent.create` payload used when no
/// live/resumable assigned agent is found.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct AgentWakeOrCreateInput {
    /// Wake-branch model override: a bare model id — compound
    /// `provider:model` ids reject with `-32602` on the wire (PROTOCOL §5.5).
    pub model: Option<String>,
    /// Reasoning-effort override for the create branch (PROTOCOL §5.5/§5.11);
    /// wins over `create.reasoningEffort` and the specialist frontmatter.
    pub reasoning_effort: Option<String>,
    pub caller_agent_id: Option<AgentId>,
    pub delegation_depth: Option<i64>,
    pub message_metadata: Option<serde_json::Value>,
    pub create: Option<AgentWakeCreateOptions>,
}

/// A single file's status line, mirroring the TS `GitFileStatus` enum
/// (`src/shared/types.ts`). Serializes to the porcelain status character so the
/// wire shape matches `git.status` exactly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GitFileStatus {
    #[serde(rename = "M")]
    Modified,
    #[serde(rename = "A")]
    Added,
    #[serde(rename = "D")]
    Deleted,
    #[serde(rename = "R")]
    Renamed,
    #[serde(rename = "C")]
    Copied,
    #[serde(rename = "?")]
    Untracked,
    #[serde(rename = "!")]
    Ignored,
}

/// One entry in [`GitStatus::files`] (`{ path, status, staged }`), mirroring the
/// TS `FileStatus`. A file with both staged and unstaged changes yields two
/// entries (matching the TS `parseStatusOutput`).
///
/// Submodule (gitlink) entries additionally carry `mode: "160000"` plus the
/// old/new pin SHAs (monorepo#1739) so a client can route them to a dedicated
/// presentation without probing `git.showFile`. All three fields are omitted
/// for regular file entries (additive, backward-compatible).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileStatus {
    pub path: String,
    pub status: GitFileStatus,
    pub staged: bool,
    /// Octal tree-entry mode string, present only for gitlinks (`"160000"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// Pre-change submodule pin SHA (`None` for a newly added submodule).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_sha: Option<String>,
    /// Post-change submodule pin SHA (`None` for a deleted submodule).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_sha: Option<String>,
}

/// `git.status` result (`GitStatus` in `src/shared/types.ts`). `diverged` is true
/// only when the branch is both ahead and behind its upstream.
///
/// `files` served over the wire is capped (monorepo#3635): when the working
/// tree carries more entries than the per-response cap, the list is truncated
/// (tracked changes preferred over untracked) and the additive truncation
/// markers are set — `filesTruncated: true` plus `totalFiles` carrying the
/// full pre-cap count. Both are omitted from the wire on an untruncated
/// result, so the pre-#3635 shape is preserved byte-for-byte. Aggregate flags
/// (`hasUncommittedChanges`, `hasUntrackedFiles`) always reflect the full
/// scan, never the truncated list.
///
/// Upstream tracking (monorepo#4058): `hasUpstream` says whether
/// `refs/remotes/origin/<branch>` exists, so clients can distinguish an
/// even-with-upstream branch from a never-pushed one (both report
/// `ahead: 0`); `unpushedCount` is the `upstream..HEAD` commit count
/// (exactly `ahead` when the upstream exists), omitted from the wire when
/// there is no upstream to count against.
///
/// The bools mirror the wire contract 1:1 (each an independent flag on the
/// `git.status` result), so folding them into enums would diverge the model
/// from the protocol shape.
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitStatus {
    pub branch: String,
    pub ahead: i64,
    pub behind: i64,
    pub diverged: bool,
    pub files: Vec<FileStatus>,
    pub has_uncommitted_changes: bool,
    pub has_untracked_files: bool,
    /// `true` when `files` was truncated to the per-response cap
    /// (monorepo#3635). Omitted from the wire when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub files_truncated: bool,
    /// Full working-tree entry count before the cap was applied. Present only
    /// alongside `filesTruncated: true`; omitted on an untruncated result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_files: Option<usize>,
    /// Whether the branch's upstream ref (`refs/remotes/origin/<branch>`)
    /// exists (monorepo#4058). `false` on detached/unborn HEAD and for the
    /// empty non-repo fallback.
    #[serde(default)]
    pub has_upstream: bool,
    /// Commits ahead of the upstream (`upstream..HEAD`; equals `ahead`).
    /// Present only alongside `hasUpstream: true`; omitted when there is no
    /// upstream to count against (monorepo#4058).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unpushed_count: Option<i64>,
}

/// `git.getBranches` result (`{ branches, remoteBranches, currentBranch,
/// defaultBranch }`), matching the TS `git.getBranches` handler.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitBranches {
    pub branches: Vec<String>,
    pub remote_branches: Vec<String>,
    pub current_branch: String,
    pub default_branch: String,
}

/// `git.branchStatus` result — ahead/behind of the queried branch's upstream
/// (`origin/<branchName>`), the worktree's currently-checked-out branch (with a
/// derived `isCurrentBranch` flag against the queried name), and whether the
/// working tree has any uncommitted changes (staged + unstaged + untracked,
/// matching the legacy `git status --porcelain` semantics).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitBranchStatus {
    pub branch: String,
    pub current_branch: String,
    pub is_current_branch: bool,
    pub ahead: i64,
    pub behind: i64,
    pub has_uncommitted_changes: bool,
}

/// `git.pull` result (`{ ok, error? }`), mirroring the legacy `git:pullBranch`
/// IPC's `{ success, error? }` payload: ordinary pull failures (conflicts,
/// unreachable remote, stash-recovery problems) are a structured `ok: false` +
/// `error` rather than a JSON-RPC error, so the workspace-create flow can show
/// its pull-conflict dialog. `error` is omitted on success.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitPullResult {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// `git.agentCommit` service result (the `ok` flag is added by the transport).
/// Mirrors the TS `ws.git.agentCommit` payload `{ hash, files, fileCount }`;
/// only the agent-facing `ws.git.commit` reply also carries `savedTo`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitAgentCommitResult {
    pub hash: String,
    pub files: Vec<String>,
    pub file_count: i64,
    /// Where the commit was when the helper answered.
    pub saved_to: CommitSavedTo,
}

/// Where `ws.git.commit` left the commit. None of these is the forge: the
/// helper never pushes to the GitHub or GitLab branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CommitSavedTo {
    /// A local agent's commit: it is in the workspace's checkout on the
    /// backend.
    Workspace,
    /// The machine copied it to the workspace's store on the backend (the
    /// agent's `head` ref).
    WorkspaceStore,
    /// That copy failed or ran out of time: only the agent's checkout on
    /// its machine has the commit.
    MachineOnly,
}

/// `git.checkMergeConflicts` result, mirroring the TS `ws.git.checkMergeConflicts`
/// payload `{ hasConflicts, conflictedFiles, cannotDetermine?, targetBranch,
/// currentBranch }`. `cannotDetermine` is omitted unless the merge base could not
/// be resolved (the TS legacy fallback's only producer).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitMergeConflicts {
    pub has_conflicts: bool,
    pub conflicted_files: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cannot_determine: Option<bool>,
    pub target_branch: String,
    pub current_branch: String,
}

/// Script execution mode (`script.*`, PROTOCOL §5.8; ported from the TS
/// `ScriptMode`). `service` is a long-running, auto-restartable process (dev
/// server / watcher); `command` runs once to completion (build / test / lint).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScriptMode {
    #[default]
    Service,
    Command,
}

/// Explicit retention choice; legacy definitions remain saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ScriptPurpose {
    #[default]
    Saved,
    OneOff,
}

/// Archive selection. Lists support only unarchived definitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScriptArchiveFilter {
    #[default]
    Active,
    Archived,
    All,
}

/// Latest settled command outcome, independent of transient runtime state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScriptRunOutcome {
    Succeeded,
    Failed,
    Cancelled,
    Interrupted,
}

/// Who started a script run (`startedBy` on the run's runtime state and
/// `lastRun`). Omitted when unknown: legacy rows and daemon-initiated runs
/// (boot restore, `autoStart`). An automatic service restart keeps the
/// logical run's value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ScriptStartedBy {
    Agent {
        #[serde(rename = "agentId")]
        agent_id: AgentId,
    },
    User,
}

impl ScriptStartedBy {
    /// The run starter for `caller`: an agent session or a user client.
    /// The daemon and executor links start nothing on anyone's behalf.
    #[must_use]
    pub fn from_caller(caller: Option<&crate::caller::Caller>) -> Option<Self> {
        use crate::caller::Caller;
        match caller? {
            Caller::Agent { agent_id } => Some(Self::Agent {
                agent_id: agent_id.clone(),
            }),
            Caller::Wire { .. } => Some(Self::User),
            Caller::Daemon | Caller::Executor { .. } | Caller::App(_) => None,
        }
    }

    /// [`Self::from_caller`] for the request bound to the current task.
    #[must_use]
    pub fn current() -> Option<Self> {
        Self::from_caller(crate::caller::current_caller().as_ref())
    }
}

/// Why a script run, `host.exec` call or terminal ended, when the daemon
/// knows more than the exit code (intent-hq/intent#9809). Additive wire
/// field `exitReason`; omitted when no reason is known.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ExitReason {
    /// The workload memory limit killed a process of the run and the run
    /// did not succeed.
    MemoryLimit,
}

impl ExitReason {
    /// The `error` text shown for this reason.
    #[must_use]
    pub fn message(self) -> &'static str {
        match self {
            Self::MemoryLimit => "killed: workload memory limit",
        }
    }
}

/// Compact durable result; full PTY output remains transient.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScriptLastRun {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub outcome: ScriptRunOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    pub stopped_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_by: Option<ScriptStartedBy>,
    /// Why the run ended, when known (intent-hq/intent#9809).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_reason: Option<ExitReason>,
}

/// Runtime status of a script process (ported from the TS `ScriptStatus`,
/// plus `restarting` — new in intentd, monorepo#1318 — and `starting` —
/// intent-hq/intent#4858). `restarting` covers the restart-in-flight window
/// (the auto-restart backoff and the `script.restart` stop→start gap) so
/// clients can distinguish it from a final exit; the respawn flips it back to
/// `running`. `starting` covers the `script.start` launch window: it is set
/// synchronously before `script.start` replies and holds until the spawn's
/// `running` (or `exited` on a spawn failure), so a status read after `start`
/// returns never observes the pre-launch `idle`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScriptStatus {
    #[default]
    Idle,
    Starting,
    Running,
    Restarting,
    Exited,
}

/// In-memory runtime state of a script process — the `script.status` result and
/// the `runtime` field of a `script.list` entry (ported from the TS
/// `ScriptRuntimeState`). Not persisted, except the `was_running` marker
/// behind `previously_running` (stored-on-write on the `script` row).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScriptRuntimeState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub status: ScriptStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stopped_at: Option<String>,
    pub restart_count: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detected_url: Option<String>,
    /// `Some(true)` on a hydrated `idle` state whose service-mode script was
    /// running when the previous daemon process died (the persisted
    /// `was_running` marker), so clients can re-render its tab after a
    /// restart. Omitted otherwise (presence-detected additive convention,
    /// PROTOCOL §5.8); cleared once the script is started or stopped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previously_running: Option<bool>,
    /// Who started the current (or latest) run; see [`ScriptStartedBy`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_by: Option<ScriptStartedBy>,
    /// Why the process exited, when known (intent-hq/intent#9809); cleared
    /// on the next start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_reason: Option<ExitReason>,
    /// TCP ports a running service script's process tree serves on IPv4
    /// loopback, ascending (`guestServicePreview: 1`, §5.8 "Served ports").
    /// Read from listening sockets, refreshed while the service runs; omitted
    /// for command scripts, when none are found and when not `running`. It
    /// grants nothing: the guest tunnel re-checks ownership on every `OPEN`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub served_ports: Option<Vec<u16>>,
}

impl Default for ScriptRuntimeState {
    fn default() -> Self {
        Self {
            status: ScriptStatus::Idle,
            run_id: None,
            pid: None,
            exit_code: None,
            started_at: None,
            stopped_at: None,
            restart_count: 0,
            error: None,
            detected_url: None,
            previously_running: None,
            started_by: None,
            exit_reason: None,
            served_ports: None,
        }
    }
}

/// A workspace script definition — the `script.create` result and the base of a
/// `script.list` entry (ported from the TS `WorkspaceScript`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Script {
    #[serde(default)]
    pub purpose: ScriptPurpose,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run: Option<ScriptLastRun>,
    pub id: String,
    pub workspace_id: String,
    pub name: String,
    pub command: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env: Option<BTreeMap<String, String>>,
    pub mode: ScriptMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    pub source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_start: Option<bool>,
    pub created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    /// The remote agent that created this script (`remoteScripts: 1`).
    /// Daemon-owned: no `script.create` param sets it and an upsert keeps the
    /// stored value. A remote agent changes only definitions it authored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_author: Option<ScriptRemoteAuthor>,
}

/// `Script.remoteAuthor`: the remote agent that created the script and its
/// machine (the `remoteMachines` row id, the agent's placement `nodeId`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScriptRemoteAuthor {
    pub agent_id: AgentId,
    pub node_id: String,
}

/// Wire input for `script.create` (PROTOCOL §5.8); built by the router from
/// request params. `workspaceId` is passed separately.
#[derive(Debug, Clone, Default)]
pub struct ScriptCreateParams {
    pub purpose: Option<ScriptPurpose>,
    pub name: String,
    pub command: String,
    pub mode: ScriptMode,
    pub cwd: Option<String>,
    pub env: Option<BTreeMap<String, String>>,
    pub category: Option<String>,
    pub auto_start: Option<bool>,
    pub script_id: Option<String>,
}

/// Lifecycle state of a background hook. `scheduled` and `running` are the
/// active states (rehydrated into the scheduler at boot); `dispatched`,
/// `evicted`, `cancelled`, and `expired` are terminal. Wire/DB words are the
/// lowercase variant names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HookState {
    /// Waiting for its next run (sleeping `delayMs`).
    Scheduled,
    /// A run is currently executing.
    Running,
    /// A run signalled dispatch; the owner was woken and the hook terminated.
    Dispatched,
    /// Evicted after a throw/timeout; the owner was woken with the reason.
    /// A run that failed because the daemon was shutting down is not evicted:
    /// it is rescheduled and runs again after the restart.
    Evicted,
    /// Cancelled by the owner or from the FE.
    Cancelled,
    /// TTL elapsed (`expiresAt` passed); the owner was woken so it can
    /// reschedule if the condition is still worth watching.
    Expired,
}

/// A background hook: a small agent-owned script the daemon runs on one of
/// three schedule kinds — a fixed `delayMs` cadence, a recurring `cron`
/// expression, or a one-shot `runAt` timestamp — until it signals a
/// dispatch, fails, is cancelled, or its TTL expires. Persisted to the
/// `hook` table so schedules survive a daemon restart; the name length cap
/// (≤50 chars) is enforced at the service layer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Hook {
    pub hook_id: HookId,
    pub workspace_id: WorkspaceId,
    pub agent_id: AgentId,
    pub name: String,
    pub code: String,
    /// Inter-run delay for the fixed-cadence kind; 0 for cron/runAt hooks.
    pub delay_ms: i64,
    /// Cron expression (standard 5-field, evaluated in UTC) for the
    /// recurring kind; `None` for delayMs/runAt hooks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    /// Exact one-shot fire time (RFC3339) for the runAt kind; `None` for
    /// delayMs/cron hooks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_at: Option<String>,
    pub state: HookState,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_run_at: Option<String>,
    pub run_count: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Captured `console.*` output from the most recent completed run
    /// (overwritten each run; capped/head-truncated at the service layer).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_logs: Option<String>,
    /// JSON-serialized state returned by the most recent completed run and
    /// injected into the next run as the `hookState` global (overwritten
    /// each run; size-capped at the service layer).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_state: Option<String>,
    /// TTL deadline (`createdAt` + clamped `ttlMs`, ≤ 24 hours): the hook
    /// expires when this passes. `None` only on pre-TTL legacy rows, which
    /// never expire.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    /// Perpetual hooks stay active after a dispatch (the owner is woken and
    /// the hook returns to `scheduled`), running on their cadence until TTL
    /// expiry, cancel, or eviction. `false` is the one-shot default.
    #[serde(default)]
    pub perpetual: bool,
    /// How many runs signalled a dispatch. Always ≤ 1 for a one-shot hook;
    /// perpetual hooks accumulate across fires.
    #[serde(default)]
    pub dispatch_count: i64,
}

/// The LIGHT `hook.list` projection of a retired hook: every [`Hook`] field
/// except the heavy `code`, `lastLogs` and `lastState` blobs, which the store
/// never hydrates for terminal rows (intent-hq/intent#5307). `hook.get`
/// remains the full-row recovery path.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HookSummary {
    pub hook_id: HookId,
    pub workspace_id: WorkspaceId,
    pub agent_id: AgentId,
    pub name: String,
    pub delay_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_at: Option<String>,
    pub state: HookState,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_run_at: Option<String>,
    pub run_count: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default)]
    pub perpetual: bool,
    #[serde(default)]
    pub dispatch_count: i64,
}

/// One `hook.list` row, oldest first: an ACTIVE (`scheduled`/`running`)
/// hook is the full [`Hook`]; a RETIRED hook is the light [`HookSummary`].
/// Serialized untagged, so the wire shape is the row itself.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum HookListRow {
    Active(Hook),
    Retired(HookSummary),
}

/// Lifecycle state of a PR monitor. `active` is the only live state
/// (rehydrated into the poll loop at boot); `completed` (the PR merged or
/// closed) and `cancelled` are terminal. Completed rows are RETAINED and stay
/// visible in list surfaces; cancelled rows are excluded. Wire/DB words are
/// the lowercase variant names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PrMonitorState {
    /// Being polled; changes accumulate and wake the owner after the
    /// debounce window.
    Active,
    /// The PR reached a terminal lifecycle (merged or closed); the owner was
    /// woken immediately and monitoring stopped.
    Completed,
    /// Cancelled by the owning agent (`ws.pr.unmonitor`) or from the app
    /// (`prMonitor.cancel`).
    Cancelled,
}

/// A PR monitor: an agent-owned watch on one pull request, polled centrally
/// by the daemon. Changes to the PR's merge-requirements checklist are
/// accumulated (`pendingChanges`) and delivered as ONE consolidated wake once
/// the PR has been quiet for the debounce window. Persisted to the
/// `pr_monitor` table so monitors survive a daemon restart.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrMonitor {
    pub monitor_id: PrMonitorId,
    pub workspace_id: WorkspaceId,
    pub agent_id: AgentId,
    pub repo_owner: String,
    pub repo_name: String,
    pub pr_number: i64,
    pub state: PrMonitorState,
    /// JSON-serialized merge-requirements baseline the next poll diffs
    /// against. `None` until the first successful poll.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_snapshot: Option<String>,
    /// JSON-serialized snapshot as of the last delivered wake (or
    /// registration) — the emit baseline pending changes are coalesced
    /// against. Backfilled from `last_snapshot` for pre-existing rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_snapshot: Option<String>,
    /// Change lines accumulated since the last emit, awaiting the debounce
    /// window to close. Empty when nothing is pending.
    #[serde(default)]
    pub pending_changes: Vec<String>,
    /// When the oldest un-emitted change was detected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_since: Option<String>,
    /// When the most recent change was detected — the quiet-window anchor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_change_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_polled_at: Option<String>,
    /// Most recent forge-poll error (cleared by a successful poll); a failing
    /// poll never kills the loop.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

impl PrMonitor {
    /// The monitored repository as a case-insensitive [`RepoRef`]
    /// (`repoOwner` / `repoName`). Compare and key on this rather than the
    /// raw fields: monitors whose slugs differ only in ASCII case watch the
    /// same repository.
    #[must_use]
    pub fn repo(&self) -> RepoRef {
        RepoRef::new(self.repo_owner.as_str(), self.repo_name.as_str())
    }
}

/// How a [`WorkspaceGitRoot`] came to be tracked. Wire/DB words are the
/// lowercase variant names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkspaceGitRootSource {
    /// Registered explicitly by an agent (`ws.git.registerRoot`).
    Agent,
    /// Auto-detected by the daemon (the workspace worktree's git submodules).
    Auto,
}

/// A secondary local git repository tracked for a workspace (multi git root
/// tracking, intent-hq/monorepo#2053) — an agent-created subtree checkout, a
/// submodule, or a sibling clone anywhere on the host. Persisted to the
/// `workspace_git_root` table (rows cascade with their workspace); the daemon
/// runs the same background PR discovery on each root as on the primary
/// workspace root, so the PR fields mirror the [`Workspace`] PR fields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceGitRoot {
    pub id: WorkspaceGitRootId,
    pub workspace_id: WorkspaceId,
    /// Canonicalized absolute path of the git repository root. Registration
    /// is idempotent by `(workspaceId, path)`.
    pub path: String,
    pub source: WorkspaceGitRootSource,
    /// Repository owner detected from the root's `origin` remote.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_owner: Option<String>,
    /// Repository name detected from the root's `origin` remote.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_name: Option<String>,
    /// Agents that registered this root, in registration order (deduped).
    /// Empty for auto-detected roots with no explicit registrations.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub registered_by_agent_ids: Vec<AgentId>,
    /// The root's HEAD commit SHA captured when the root was first registered
    /// (agent registration or sweep auto-detect); immutable once set — merges
    /// never touch it. `None` when HEAD was unreadable at registration or the
    /// row predates the field; the background sweep best-effort-backfills
    /// such rows with the root's current HEAD (a going-forward boundary).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registered_commit_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_number: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_url: Option<String>,
    /// Persisted PR lifecycle status for the root's linked PR (§7.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_status: Option<PullRequestStatus>,
    /// Persisted list of PR snapshots discovered for the root's current
    /// branch (§7.6). `None` = never populated by the daemon; `Some(vec![])`
    /// = explicitly no discovered PRs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_requests: Option<Vec<PullRequestInfo>>,
    pub created_at: String,
    pub updated_at: String,
}

impl WorkspaceGitRoot {
    /// The root's detected forge repository as a case-insensitive [`RepoRef`]
    /// (`repoOwner` / `repoName`). Compare and key on this rather than the
    /// raw fields: roots whose slugs differ only in ASCII case name the same
    /// repository. `None` when either half is missing or empty.
    #[must_use]
    pub fn repo(&self) -> Option<RepoRef> {
        repo_ref_from_parts(self.repo_owner.as_deref(), self.repo_name.as_deref())
    }
}

/// The provider-neutral identity key of a principal (migration
/// `0130_principal_identity`): which forge (`provider`, e.g. `github` /
/// `gitlab`), which instance of it (`host`, e.g. `github.com` or a
/// self-hosted GitLab host) and the account's stable id there
/// (`external_user_id`, the provider's numeric id as text). Two accounts
/// with the same numeric id on different providers or hosts are different
/// principals. Stored and compared verbatim.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrincipalIdentity {
    pub provider: String,
    pub host: String,
    pub external_user_id: String,
}

impl PrincipalIdentity {
    /// The `provider` of every github.com account.
    pub const GITHUB_PROVIDER: &'static str = "github";
    /// The `host` of every github.com account.
    pub const GITHUB_HOST: &'static str = "github.com";

    /// The identity of a github.com account by its numeric user id — the
    /// triple migration `0130` backfills from `github_user_id`.
    #[must_use]
    pub fn github(github_user_id: i64) -> Self {
        Self {
            provider: Self::GITHUB_PROVIDER.to_string(),
            host: Self::GITHUB_HOST.to_string(),
            external_user_id: github_user_id.to_string(),
        }
    }

    /// The numeric GitHub user id when this is a github.com identity; `None`
    /// for every other provider / host.
    #[must_use]
    pub fn github_user_id(&self) -> Option<i64> {
        (self.provider == Self::GITHUB_PROVIDER && self.host == Self::GITHUB_HOST)
            .then(|| self.external_user_id.parse().ok())
            .flatten()
    }

    /// Whether this identity lives on the forge `(provider, host)` — the
    /// account itself aside.
    #[must_use]
    pub fn is_on(&self, provider: &str, host: &str) -> bool {
        self.provider == provider && self.host == host
    }
}

/// The account a `workspace.invite.create` pins its invite to, as the wire
/// names it (protocol 10.8): `login` on the forge `provider` / `host`, both
/// optional and defaulting to the inviting principal's own identity forge
/// (`provider` is `"github"` | `"gitlab"`; `host` is gitlab-only, the bound
/// instance when omitted).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct InvitePin {
    pub login: String,
    pub provider: Option<String>,
    pub host: Option<String>,
}

impl InvitePin {
    /// A pin by `login` alone: the forge defaults to the inviter's.
    #[must_use]
    pub fn login(login: impl Into<String>) -> Self {
        Self {
            login: login.into(),
            provider: None,
            host: None,
        }
    }
}

/// What a first-time guest names on `invite.prove` (protocol 10.8): the
/// proof it published (`proof_id` — a gist id on GitHub, a snippet id on
/// GitLab; the wire spells it `proofId`, or `gistId` for a GitHub proof),
/// the `login` it claims, and the forge the proof lives on (an omitted
/// `provider` is `"github"` — never inferred from the invite's pin; `host`
/// is gitlab-only and defaults to the pin host only when the pin's provider
/// equals the chosen provider, else the bound instance).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InviteProofClaim {
    pub proof_id: String,
    pub login: String,
    pub provider: Option<String>,
    pub host: Option<String>,
}

impl InviteProofClaim {
    /// A pre-10.8 claim: a GitHub gist `gist_id` owned by `login`.
    #[must_use]
    pub fn github(gist_id: impl Into<String>, login: impl Into<String>) -> Self {
        Self {
            proof_id: gist_id.into(),
            login: login.into(),
            provider: Some(PrincipalIdentity::GITHUB_PROVIDER.to_string()),
            host: None,
        }
    }
}

/// A person known to the daemon (multiplayer w1). A principal is keyed by
/// its provider-neutral [`PrincipalIdentity`] once linked (`None` for the
/// primary principal until the auth flow links it); `github_user_id` is the
/// legacy github.com projection of that key, kept populated for github
/// principals (dual-write) and `None` for every other provider. `login` /
/// `display_name` / `avatar_url` are cached profile fields refreshed on each
/// link. Exactly one principal per daemon is `is_primary` — the daemon's
/// original single user, minted by migration `0125_principals`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Principal {
    pub id: PrincipalId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<PrincipalIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github_user_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    pub is_primary: bool,
    pub created_at: String,
    pub updated_at: String,
}

impl Principal {
    /// The identity key this row resolves by: the stored `identity`, or —
    /// for a row written before the triple existed (or a caller that only
    /// set the legacy field) — the github.com triple of `github_user_id`.
    #[must_use]
    pub fn identity_key(&self) -> Option<PrincipalIdentity> {
        self.identity
            .clone()
            .or_else(|| self.github_user_id.map(PrincipalIdentity::github))
    }

    /// Link (or unlink, with `None`) a github.com account: sets the identity
    /// triple and its legacy `github_user_id` projection together, so the two
    /// never disagree.
    pub fn set_github_user_id(&mut self, github_user_id: Option<i64>) {
        self.github_user_id = github_user_id;
        self.identity = github_user_id.map(PrincipalIdentity::github);
    }

    /// Link any forge account: sets the identity triple and derives the
    /// legacy `github_user_id` projection from it (`None` for every
    /// non-github.com identity), so the two never disagree.
    pub fn set_identity(&mut self, identity: PrincipalIdentity) {
        self.github_user_id = identity.github_user_id();
        self.identity = Some(identity);
    }
}

/// A principal's role within a workspace. Wire/DB words are the lowercase
/// variant names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkspaceRole {
    Owner,
    /// Participant in the UI; retain the original wire/database word.
    Collaborator,
    /// A guest allowed to create agents and operate saved scripts, not an owner.
    Manager,
}

impl WorkspaceRole {
    /// Stored / wire spelling.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            WorkspaceRole::Owner => "owner",
            WorkspaceRole::Collaborator => "collaborator",
            WorkspaceRole::Manager => "manager",
        }
    }
}

/// One `workspace_member` row: a principal's membership in a workspace with
/// its [`WorkspaceRole`]. The owner membership is created alongside the
/// workspace (by trigger, mirroring `workspace.owner_principal_id`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceMember {
    pub workspace_id: WorkspaceId,
    pub principal_id: PrincipalId,
    pub role: WorkspaceRole,
    pub added_at: String,
}

/// One `principal_credential` row: a bearer token issued to a principal,
/// persisted only as `token_hash` (hex SHA-256 of the presented token; the
/// service layer hashes, the store never sees plaintext). A revoked
/// credential keeps its row with `revoked_at` set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrincipalCredential {
    pub token_hash: String,
    pub principal_id: PrincipalId,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_used_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<String>,
}

impl PrincipalCredential {
    /// Whether the credential is still usable (not revoked).
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.revoked_at.is_none()
    }
}

/// One `workspace_invite` row (multiplayer w4): an expiring link an owner
/// minted so people can join a workspace as collaborators. Redemption
/// matches the link secret against `secret_hash` (hex SHA-256); the
/// plaintext `secret` is kept alongside (migration `0128`, `None` on older
/// rows) only so the owner can copy the link again — it never serialises,
/// reaching the wire solely inside a rebuilt `url`. An optional pin
/// restricts redemption to one GitHub account, entered as a login but
/// stored and compared as the stable `pin_github_user_id`.
///
/// Reuse is derived from the pin (migration `0129`): an **unpinned** invite
/// is [`reusable`](Self::is_reusable) — any number of distinct accounts may
/// redeem it until it expires or is revoked — while a **pinned** invite
/// closes on its single redemption. `redeemed_at` /
/// `redeemed_by_principal_id` name the *last* redemption and
/// `redemption_count` the memberships the link created (a member re-joining
/// through the same link is idempotent and not counted again).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceInvite {
    pub id: String,
    pub workspace_id: WorkspaceId,
    #[serde(skip_serializing)]
    pub secret_hash: String,
    #[serde(default, skip_serializing)]
    pub secret: Option<String>,
    pub created_by_principal_id: PrincipalId,
    /// The account the invite is pinned to, as the provider-neutral triple
    /// (migration `0130`); `pin_github_user_id` is its legacy github.com
    /// projection, kept populated for a github pin.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_identity: Option<PrincipalIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_github_user_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_login: Option<String>,
    pub created_at: String,
    pub expires_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redeemed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redeemed_by_principal_id: Option<PrincipalId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<String>,
    /// Memberships this link created so far.
    #[serde(default)]
    pub redemption_count: u64,
}

impl WorkspaceInvite {
    /// The identity the invite is pinned to: the stored `pin_identity`, or
    /// the github.com triple of a legacy `pin_github_user_id`; `None` when
    /// unpinned.
    #[must_use]
    pub fn pin_identity_key(&self) -> Option<PrincipalIdentity> {
        self.pin_identity
            .clone()
            .or_else(|| self.pin_github_user_id.map(PrincipalIdentity::github))
    }

    /// Whether the invite stays open across redemptions: `true` when
    /// unpinned, `false` when pinned to one account (single-use).
    #[must_use]
    pub fn is_reusable(&self) -> bool {
        self.pin_identity.is_none() && self.pin_github_user_id.is_none()
    }

    /// Whether the invite can still be redeemed at `now` (ISO-8601 UTC,
    /// compared lexically like every other timestamp column): not revoked,
    /// not expired, and — for a pinned, single-use invite — not yet redeemed.
    #[must_use]
    pub fn is_open_at(&self, now: &str) -> bool {
        (self.is_reusable() || self.redeemed_at.is_none())
            && self.revoked_at.is_none()
            && self.expires_at.as_str() > now
    }
}

/// Host identification a client supplies about *its own* device in
/// `client.hello` (§5.17) — the mirror image of the `hostname` /
/// `prettyHostname` / `deviceKind` triple the daemon reports about itself in
/// `host.status` / `server.pairingInfo`, with the same semantics: `hostname`
/// is the OS hostname, `pretty_hostname` the user-facing device name (macOS
/// Computer Name) falling back to the hostname, `device_kind` the detected
/// device category. All optional: clients pre-dating the fields send none.
/// Persisted on the `client` row and refreshed on every hello.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientHostInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pretty_hostname: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_kind: Option<String>,
}

impl ClientHostInfo {
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.hostname.is_none() && self.pretty_hostname.is_none() && self.device_kind.is_none()
    }
}

/// Logical client record (§9.2, §16). The stable, client-supplied identity that
/// survives reconnects; persisted to the `client` table with `name`,
/// `capabilities`, the [`ClientHostInfo`] triple, `first_seen`, and
/// `last_seen`. `last_hello_at` is `None` for a row minted only to key an
/// anonymous connection's drafts (§5.16) — such a client never completed
/// `client.hello`. The ephemeral per-connection id is transport-only and
/// never stored here.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Client {
    pub id: ClientId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub capabilities: serde_json::Value,
    #[serde(flatten)]
    pub host: ClientHostInfo,
    pub first_seen: String,
    pub last_seen: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_hello_at: Option<String>,
}

/// Per-client chat draft (§9.10, §15), keyed by `(workspaceId, agentId,
/// clientId)` so concurrent clients never clobber one another. Persisted to the
/// `draft` table; an empty draft is represented by the row's absence (a
/// `drafts.set` with empty text and no attachments clears it). `attachments`
/// is an opaque, FE-authored JSON array stored verbatim (like workspace
/// context items); `None` when the draft has none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Draft {
    pub workspace_id: WorkspaceId,
    pub agent_id: AgentId,
    pub client_id: ClientId,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachments: Option<serde_json::Value>,
    pub updated_at: String,
}

/// Visibility of a daemon-owned browser tab (REV-2). `hidden` is an
/// agent-owned-tab state only; user tabs are always `visible`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum BrowserTabVisibility {
    #[default]
    Visible,
    Hidden,
}

impl BrowserTabVisibility {
    /// Stored / wire spelling.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            BrowserTabVisibility::Visible => "visible",
            BrowserTabVisibility::Hidden => "hidden",
        }
    }

    /// Parse the stored spelling; unknown values fall back to `Visible`.
    #[must_use]
    pub fn parse(s: &str) -> Self {
        match s {
            "hidden" => BrowserTabVisibility::Hidden,
            _ => BrowserTabVisibility::Visible,
        }
    }
}

/// Emulated viewport of a browser tab (`{ width, height }`, CSS pixels).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowserTabSize {
    pub width: u32,
    pub height: u32,
}

/// Daemon-owned logical browser tab (REV-2 Model 2). Persisted to the
/// `browser_tab` table; the daemon is the shared source of truth for every
/// connected client. `host_client_id` is the logical client whose process owns
/// the live webview — CDP-backed actions run there and it reports canonical
/// `url` / `title`; every other client is a viewer. `tab_id` is minted by the
/// host and unique per daemon. Panel geometry is client-local and never
/// stored.
///
/// `displayed` is the host-reported **layout fact** of the hidden-by-default
/// contract (§5.9, monorepo#3045): `true` when the tab is not hidden AND is
/// the active tab of the panel holding it in the workspace's saved layout.
/// `None` means the host has never reported it (a pre-`displayed` host, or
/// no report yet since the daemon started — see the store's process-local
/// overlay); it is never `false` by default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowserTab {
    /// Native navigation only; once set, this tab never migrates or gains automation.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub navigation_only: bool,
    pub tab_id: String,
    pub workspace_id: WorkspaceId,
    pub host_client_id: ClientId,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_agent_name: Option<String>,
    #[serde(default)]
    pub visibility: BrowserTabVisibility,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emulated_size: Option<BrowserTabSize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub displayed: Option<bool>,
    pub created_at: String,
    pub updated_at: String,
}

impl BrowserTab {
    /// Field-wise diff against a host report: every wire field whose value
    /// differs from the stored row, keyed by wire name and carrying the
    /// reported value (`null` when cleared). Empty when the report matches —
    /// the "nothing changed ⇒ no event" test.
    #[must_use]
    pub fn changes_from(
        &self,
        input: &BrowserTabInput,
    ) -> serde_json::Map<String, serde_json::Value> {
        let mut changes = serde_json::Map::new();
        if input.navigation_only && !self.navigation_only {
            changes.insert("navigationOnly".into(), true.into());
        }
        if self.workspace_id != input.workspace_id {
            changes.insert(
                "workspaceId".to_string(),
                serde_json::Value::String(input.workspace_id.0.clone()),
            );
        }
        if self.url != input.url {
            changes.insert(
                "url".to_string(),
                serde_json::Value::String(input.url.clone()),
            );
        }
        if self.requested_url != input.requested_url {
            changes.insert(
                "requestedUrl".to_string(),
                serde_json::json!(input.requested_url),
            );
        }
        if self.title != input.title {
            changes.insert("title".to_string(), serde_json::json!(input.title));
        }
        if self.owner_agent_id != input.owner_agent_id {
            changes.insert(
                "ownerAgentId".to_string(),
                serde_json::json!(input.owner_agent_id),
            );
        }
        if self.owner_agent_name != input.owner_agent_name {
            changes.insert(
                "ownerAgentName".to_string(),
                serde_json::json!(input.owner_agent_name),
            );
        }
        if self.visibility != input.visibility {
            changes.insert(
                "visibility".to_string(),
                serde_json::json!(input.visibility),
            );
        }
        if self.emulated_size != input.emulated_size {
            changes.insert(
                "emulatedSize".to_string(),
                serde_json::json!(input.emulated_size),
            );
        }
        if self.displayed != input.displayed {
            changes.insert("displayed".to_string(), serde_json::json!(input.displayed));
        }
        changes
    }

    /// Overwrite the host-reported fields from `input`, leaving the
    /// daemon-owned host / timestamps untouched.
    pub fn apply_input(&mut self, input: BrowserTabInput) {
        let BrowserTabInput {
            navigation_only,
            tab_id: _,
            workspace_id,
            url,
            requested_url,
            title,
            owner_agent_id,
            owner_agent_name,
            visibility,
            emulated_size,
            displayed,
        } = input;
        self.navigation_only |= navigation_only;
        self.workspace_id = workspace_id;
        self.url = url;
        self.requested_url = requested_url;
        self.title = title;
        self.owner_agent_id = owner_agent_id;
        self.owner_agent_name = owner_agent_name;
        self.visibility = visibility;
        self.emulated_size = emulated_size;
        self.displayed = displayed;
    }
}

/// Host-reported tab state: a [`BrowserTab`] minus the daemon-owned fields
/// (host and timestamps). The `tab` param of `browser.upsertTab` (with
/// `workspaceId` taken from the envelope) and each entry of the
/// `browser.syncTabs` snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowserTabInput {
    /// Native navigation only; once set, this tab never migrates or gains automation.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub navigation_only: bool,
    pub tab_id: String,
    pub workspace_id: WorkspaceId,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_agent_name: Option<String>,
    #[serde(default)]
    pub visibility: BrowserTabVisibility,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emulated_size: Option<BrowserTabSize>,
    /// Layout fact (see [`BrowserTab::displayed`]); omitted / `null` when
    /// the host does not report it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub displayed: Option<bool>,
}

/// Outcome of a host-reported `browser.upsertTab`: the persisted row plus
/// how it changed, so the caller can emit `browser:tab-opened` (new row) or
/// `browser:tab-updated { changes }` (field-wise diff of the wire fields) — or
/// nothing when the report matched the stored state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BrowserTabUpsertOutcome {
    Opened(BrowserTab),
    Updated {
        tab: BrowserTab,
        changes: serde_json::Value,
    },
    Unchanged(BrowserTab),
}

impl BrowserTabUpsertOutcome {
    /// The persisted row regardless of outcome.
    #[must_use]
    pub fn tab(&self) -> &BrowserTab {
        match self {
            BrowserTabUpsertOutcome::Opened(tab)
            | BrowserTabUpsertOutcome::Updated { tab, .. }
            | BrowserTabUpsertOutcome::Unchanged(tab) => tab,
        }
    }
}

/// Result of a host's `browser.syncTabs` reconciliation (REV-2 Model 6).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BrowserTabSyncResult {
    /// Tab ids the host must drop: closed daemon-side while it was offline,
    /// or hosted by another client.
    pub drop: Vec<String>,
    /// Rows created by the snapshot (⇒ `browser:tab-opened`).
    pub opened: Vec<BrowserTab>,
    /// Rows whose wire fields changed (⇒ `browser:tab-updated`).
    pub updated: Vec<(BrowserTab, serde_json::Value)>,
    /// Rows of this host absent from the snapshot (⇒ `browser:tab-closed`).
    pub closed: Vec<BrowserTab>,
}

/// A persistently-registered repository (parity with the TS `KnownRepo`). Backs
/// the `repo.list` method that populates the Create-Workspace picker. Timestamps
/// are ISO-8601 strings; `owner` is omitted from the wire when absent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KnownRepo {
    /// Absolute path to the repository.
    pub path: String,
    /// Repository name (typically the folder name).
    pub name: String,
    /// GitHub organization or user who owns this repository.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// ISO timestamp of when this repo was first added.
    pub added_at: String,
    /// ISO timestamp of when this repo was last used (workspace created).
    pub last_used_at: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_session_default_is_a_fresh_current_harness_row() {
        let a = AgentSession::default();
        let b = AgentSession::default();
        assert_eq!(a.harness_version, CURRENT_HARNESS_VERSION);
        assert_eq!(a.status, AgentStatus::default());
        assert!(a.messages.is_empty() && a.name.is_empty() && a.created_at.is_empty());
        assert!(a.parent_agent_id.is_none() && a.permission_policy.is_none());
        assert!(!a.is_active && !a.pinned && !a.skip_auto_commit);
        assert_ne!(a.id, b.id, "each default row mints a fresh agent id");
        assert_ne!(a.workspace_id, b.workspace_id, "and a fresh workspace id");
    }

    use serde_json::json;

    /// [`Workspace::effective_path`] precedence (monorepo#3778): `path`, else
    /// `worktreePath`, else `repositoryPath`; empty strings are skipped at
    /// every step and `None` is returned only when no non-empty candidate
    /// remains — direct-checkout workspaces persisting only `repositoryPath`
    /// must still resolve.
    #[test]
    fn workspace_effective_path_precedence_and_empty_filtering() {
        let mut ws = chief_workspace();
        assert_eq!(ws.effective_path(), None);

        // repositoryPath alone resolves (the monorepo#3778 case).
        ws.repository_path = Some("/repo".to_string());
        assert_eq!(ws.effective_path(), Some("/repo"));

        // worktreePath beats repositoryPath; path beats both.
        ws.worktree_path = Some("/worktree".to_string());
        assert_eq!(ws.effective_path(), Some("/worktree"));
        ws.path = Some("/path".to_string());
        assert_eq!(ws.effective_path(), Some("/path"));

        // Empty strings never win — each step falls through.
        ws.path = Some(String::new());
        assert_eq!(ws.effective_path(), Some("/worktree"));
        ws.worktree_path = Some(String::new());
        assert_eq!(ws.effective_path(), Some("/repo"));
        ws.repository_path = Some(String::new());
        assert_eq!(ws.effective_path(), None);
    }

    /// [`Workspace::repo`]: case-variant `repositoryOwner` / `repositoryName`
    /// fold to one [`RepoRef`] identity; `None` when either half is missing or
    /// empty.
    #[test]
    fn workspace_repo_folds_case_and_requires_both_halves() {
        let mut ws = chief_workspace();
        assert_eq!(ws.repo(), None);

        ws.repository_owner = Some("Intent-HQ".to_string());
        assert_eq!(ws.repo(), None);
        ws.repository_name = Some(String::new());
        assert_eq!(ws.repo(), None);

        ws.repository_name = Some("IntentD".to_string());
        let upper = ws.repo().expect("both halves present");
        assert_eq!(upper, RepoRef::new("intent-hq", "intentd"));
        assert_eq!(upper.owner, "Intent-HQ");
        assert_eq!(upper.name, "IntentD");

        let mut lower = ws.clone();
        lower.repository_owner = Some("intent-hq".to_string());
        lower.repository_name = Some("intentd".to_string());
        assert_eq!(lower.repo(), ws.repo());

        ws.repository_owner = Some(String::new());
        assert_eq!(ws.repo(), None);
        ws.repository_owner = None;
        assert_eq!(ws.repo(), None);
    }

    fn git_root_with_repo(owner: Option<&str>, name: Option<&str>) -> WorkspaceGitRoot {
        WorkspaceGitRoot {
            id: WorkspaceGitRootId::from("root-1"),
            workspace_id: WorkspaceId::from("ws-1"),
            path: "/repo".to_string(),
            source: WorkspaceGitRootSource::Agent,
            repo_owner: owner.map(str::to_string),
            repo_name: name.map(str::to_string),
            registered_by_agent_ids: Vec::new(),
            registered_commit_sha: None,
            pr_number: None,
            pr_url: None,
            pr_status: None,
            pull_requests: None,
            created_at: "t0".to_string(),
            updated_at: "t0".to_string(),
        }
    }

    /// [`WorkspaceGitRoot::repo`]: same contract as [`Workspace::repo`] —
    /// case-variant slugs are one identity, and a missing or empty half
    /// yields `None`.
    #[test]
    fn workspace_git_root_repo_folds_case_and_requires_both_halves() {
        assert_eq!(
            git_root_with_repo(Some("Intent-HQ"), Some("IntentD")).repo(),
            git_root_with_repo(Some("intent-hq"), Some("intentd")).repo()
        );
        assert_eq!(
            git_root_with_repo(Some("Intent-HQ"), Some("IntentD")).repo(),
            Some(RepoRef::new("INTENT-HQ", "INTENTD"))
        );
        assert_eq!(git_root_with_repo(None, None).repo(), None);
        assert_eq!(git_root_with_repo(Some("intent-hq"), None).repo(), None);
        assert_eq!(git_root_with_repo(None, Some("intentd")).repo(), None);
        assert_eq!(git_root_with_repo(Some(""), Some("intentd")).repo(), None);
        assert_eq!(git_root_with_repo(Some("intent-hq"), Some("")).repo(), None);
    }

    /// [`PrMonitor::repo`] equals a case-variant [`RepoRef`] while keeping
    /// the stored casing on the fields.
    #[test]
    fn pr_monitor_repo_equals_case_variant_repo_ref() {
        let monitor = PrMonitor {
            monitor_id: PrMonitorId::from("m-1"),
            workspace_id: WorkspaceId::from("ws-1"),
            agent_id: AgentId::from("agent-1"),
            repo_owner: "Intent-HQ".to_string(),
            repo_name: "IntentD".to_string(),
            pr_number: 7,
            state: PrMonitorState::Active,
            last_snapshot: None,
            baseline_snapshot: None,
            pending_changes: Vec::new(),
            pending_since: None,
            last_change_at: None,
            last_polled_at: None,
            last_error: None,
            created_at: "t0".to_string(),
            updated_at: "t0".to_string(),
        };
        let repo = monitor.repo();
        assert_eq!(repo, RepoRef::new("intent-hq", "intentd"));
        assert_eq!(repo.identity_key(), "intent-hq/intentd");
        assert_eq!(repo.owner, "Intent-HQ");
        assert_eq!(repo.name, "IntentD");
        assert_ne!(repo, RepoRef::new("other-org", "intentd"));
    }

    /// [`note_list_slim_row`] projection (§5.2, monorepo#3573): `content` is
    /// removed and replaced by `contentPreview` (first
    /// [`NOTE_LIST_PREVIEW_CHARS`] chars — char-counted, so multibyte
    /// content never splits) + `contentLength` (total chars); short content
    /// previews whole; every other field serializes as the full row does.
    #[test]
    fn note_list_slim_row_shapes() {
        let mut note = Note {
            id: NoteId::from("n1"),
            workspace_id: WorkspaceId::from("ws-1"),
            title: "Spec".to_string(),
            content: "# Hi".to_string(),
            content_type: ContentType::Markdown,
            tags: vec!["a".to_string()],
            is_pinned: false,
            is_archived: false,
            is_default: true,
            parent_id: None,
            visibility: NoteVisibility::Workspace,
            metadata: NoteMetadata::default(),
            created_at: "t0".to_string(),
            rev: 3,
            updated_at: "t1".to_string(),
        };

        // Short content: whole preview, exact char count.
        let full = serde_json::to_value(&note).unwrap();
        let row = note_list_slim_row(note.clone());
        assert!(row.get("content").is_none());
        assert_eq!(row["contentPreview"], "# Hi");
        assert_eq!(row["contentLength"], 4);
        for (k, v) in full.as_object().unwrap() {
            if k != "content" {
                assert_eq!(&row[k], v, "field {k} unchanged");
            }
        }

        // Long multibyte content: truncated at the char budget, never a
        // byte split; contentLength counts chars, not bytes.
        note.content = "é".repeat(NOTE_LIST_PREVIEW_CHARS * 3);
        let row = note_list_slim_row(note);
        let preview = row["contentPreview"].as_str().unwrap();
        assert_eq!(preview.chars().count(), NOTE_LIST_PREVIEW_CHARS);
        assert_eq!(preview, "é".repeat(NOTE_LIST_PREVIEW_CHARS));
        assert_eq!(row["contentLength"], NOTE_LIST_PREVIEW_CHARS * 3);
    }

    /// A `pullRequests[]` entry whose `updatedAt` orders it `n`-th: entry
    /// `n` was updated `n` minutes into the hour, so a higher `n` is more
    /// recent.
    fn list_cap_pr(n: u64) -> PullRequestInfo {
        PullRequestInfo {
            id: format!("PR_{n}"),
            number: 100 + n,
            url: format!("https://github.com/intent-hq/intentd/pull/{}", 100 + n),
            title: format!("PR {n}"),
            status: PullRequestStatus::Open,
            created_at: "2026-01-01T00:00:00Z".to_string(),
            updated_at: format!("2026-01-01T00:{n:02}:00Z"),
            base_ref: None,
            head_ref: None,
            head_sha: Some("deadbeef".to_string()),
            author: Some("dev".to_string()),
            mergeable: None,
            mergeable_state: None,
            is_draft: None,
            is_in_merge_queue: None,
        }
    }

    fn list_cap_workspace(pool: u64, active: Option<u64>) -> Workspace {
        let mut ws = chief_workspace();
        ws.active_pull_request = active.map(list_cap_pr);
        ws.pull_requests = Some((0..pool).map(list_cap_pr).collect());
        ws
    }

    fn pr_numbers(ws: &Workspace) -> Vec<u64> {
        ws.pull_requests
            .as_ref()
            .unwrap()
            .iter()
            .map(|pr| pr.number)
            .collect()
    }

    /// [`Workspace::slim_for_list`] caps `pullRequests` at
    /// [`WORKSPACE_LIST_PR_CAP`]: eight entries → the five most recently
    /// updated survive in `updatedAt`-descending order and the row reports
    /// `pullRequestsTotal: 8`; the clone taken before slimming (what
    /// `workspace.get` serves) still carries all eight with no total.
    #[test]
    fn workspace_list_caps_pull_requests_to_most_recent() {
        let full = list_cap_workspace(8, None);
        let mut row = full.clone();
        row.slim_for_list();

        assert_eq!(pr_numbers(&row), vec![107, 106, 105, 104, 103]);
        assert_eq!(row.pull_requests_total, Some(8));
        assert!(row
            .pull_requests
            .as_ref()
            .unwrap()
            .iter()
            .all(|pr| pr.head_sha.is_none()));
        let v = serde_json::to_value(&row).unwrap();
        assert_eq!(v["pullRequestsTotal"], 8);
        assert_eq!(
            v["pullRequests"].as_array().unwrap().len(),
            WORKSPACE_LIST_PR_CAP
        );

        // The detail projection is untouched: full pool, no total.
        assert_eq!(pr_numbers(&full), (100..108).collect::<Vec<_>>());
        assert_eq!(full.pull_requests_total, None);
        let detail = serde_json::to_value(&full).unwrap();
        assert!(detail.get("pullRequestsTotal").is_none());
        assert_eq!(detail["pullRequests"].as_array().unwrap().len(), 8);
    }

    /// The `activePullRequest` match is always retained — even when it is
    /// the 7th most recently updated of eight — counts toward the cap, and
    /// leads the survivors; `activePullRequest` itself is untouched.
    #[test]
    fn workspace_list_cap_keeps_active_pull_request_first() {
        let mut row = list_cap_workspace(8, Some(1));
        row.slim_for_list();

        assert_eq!(pr_numbers(&row), vec![101, 107, 106, 105, 104]);
        assert_eq!(row.pull_requests_total, Some(8));
        assert_eq!(row.active_pull_request.as_ref().unwrap().number, 101);

        // An active PR outside the pool changes nothing about the survivors.
        let mut row = list_cap_workspace(8, Some(42));
        row.slim_for_list();
        assert_eq!(pr_numbers(&row), vec![107, 106, 105, 104, 103]);
    }

    #[test]
    fn workspace_list_cap_keeps_unfinished_before_merged_active() {
        let mut row = list_cap_workspace(8, None);
        let pool = row.pull_requests.as_mut().unwrap();
        for pr in pool.iter_mut().skip(2) {
            pr.status = PullRequestStatus::Merged;
            // A stale draft bit must not revive a terminal PR.
            pr.is_draft = Some(true);
        }
        pool[0].is_draft = Some(true);
        pool[0].url = "https://github.com/intent-hq/cloudlands-fe/pull/100".into();
        row.active_pull_request = Some(pool[7].clone());
        let full = row.clone();
        row.slim_for_list();

        assert_eq!(pr_numbers(&row), vec![100, 101, 107, 106, 105]);
        assert_eq!(row.pull_requests_total, Some(8));
        assert_eq!(row.active_pull_request.as_ref().unwrap().number, 107);
        assert_eq!(pr_numbers(&full), (100..108).collect::<Vec<_>>());
        assert_eq!(full.pull_requests_total, None);
    }

    #[test]
    fn workspace_list_cap_does_not_reserve_a_slot_for_terminal_active() {
        let mut row = list_cap_workspace(8, None);
        let pool = row.pull_requests.as_mut().unwrap();
        pool[7].status = PullRequestStatus::Merged;
        row.active_pull_request = Some(pool[7].clone());
        row.slim_for_list();

        assert_eq!(pr_numbers(&row), vec![106, 105, 104, 103, 102]);
        assert_eq!(row.active_pull_request.as_ref().unwrap().number, 107);
        assert_eq!(row.pull_requests_total, Some(8));
    }

    /// The active-PR match is by repository-qualified `url`, not `id` /
    /// `number`: the merged pool spans repositories (workspace, git-root and
    /// monitor entries), and the merge derives `id` from the bare number, so
    /// an old active `o/main#1` and a newer `o/sub#1` share `id` and
    /// `number`. The old active entry must lead the survivors and count
    /// toward the five; matching on `id` would keep `o/sub#1` and drop it.
    #[test]
    fn workspace_list_cap_retains_active_pull_request_by_url_across_repos() {
        let mut active = list_cap_pr(1);
        active.id = "1".to_string();
        active.number = 1;
        active.url = "https://github.com/o/main/pull/1".to_string();
        let mut sub_copy = list_cap_pr(2);
        sub_copy.id = "1".to_string();
        sub_copy.number = 1;
        sub_copy.url = "https://github.com/o/sub/pull/1".to_string();

        let mut row = list_cap_workspace(8, None);
        row.active_pull_request = Some(active.clone());
        {
            let pool = row.pull_requests.as_mut().unwrap();
            pool[1] = active.clone();
            pool[2] = sub_copy.clone();
        }
        let full = row.clone();
        row.slim_for_list();

        let urls: Vec<&str> = row
            .pull_requests
            .as_ref()
            .unwrap()
            .iter()
            .map(|pr| pr.url.as_str())
            .collect();
        assert_eq!(
            urls,
            vec![
                "https://github.com/o/main/pull/1",
                "https://github.com/intent-hq/intentd/pull/107",
                "https://github.com/intent-hq/intentd/pull/106",
                "https://github.com/intent-hq/intentd/pull/105",
                "https://github.com/intent-hq/intentd/pull/104",
            ],
            "the same-URL active entry leads and counts toward the cap; the \
             same-number entry from another repository is an ordinary candidate"
        );
        assert_eq!(row.pull_requests_total, Some(8));
        assert_eq!(
            row.active_pull_request.as_ref().unwrap().url,
            "https://github.com/o/main/pull/1"
        );
        // Detail projection untouched: both same-number entries still present.
        assert_eq!(
            full.pull_requests
                .as_ref()
                .unwrap()
                .iter()
                .filter(|pr| pr.number == 1)
                .count(),
            2
        );

        // Identity falls back to the number only between entries that both
        // lack a URL; a blank-URL entry never matches one that has a URL.
        assert!(active.same_pull_request(&active));
        assert!(!active.same_pull_request(&sub_copy));
        let mut blank = active.clone();
        blank.url.clear();
        assert!(!blank.same_pull_request(&active));
        assert!(!active.same_pull_request(&blank));
        assert!(!blank.same_pull_request(&sub_copy));
        assert!(blank.same_pull_request(&blank));
        let mut other_number = blank.clone();
        other_number.number = 2;
        assert!(!other_number.same_pull_request(&blank));
    }

    /// A newer blank-URL entry with the active PR's `number` must not stand
    /// in for the active entry: the exact URL match is found across the whole
    /// pool, leads the survivors and counts toward the five, while the
    /// blank-URL and other-repository same-number entries are ordinary
    /// candidates. The previous fallback (bare `number` when either URL was
    /// blank) let the newer blank-URL entry win `position()` and truncated
    /// the real active PR.
    #[test]
    fn workspace_list_cap_exact_url_active_beats_newer_blank_url_same_number() {
        let mut active = list_cap_pr(1);
        active.id = "1".to_string();
        active.number = 1;
        active.url = "https://github.com/o/main/pull/1".to_string();
        let mut blank_copy = list_cap_pr(6);
        blank_copy.id = "1".to_string();
        blank_copy.number = 1;
        blank_copy.url.clear();
        let mut sub_copy = list_cap_pr(4);
        sub_copy.id = "1".to_string();
        sub_copy.number = 1;
        sub_copy.url = "https://github.com/o/sub/pull/1".to_string();

        let mut row = list_cap_workspace(8, None);
        row.active_pull_request = Some(active.clone());
        {
            let pool = row.pull_requests.as_mut().unwrap();
            pool[1] = active.clone();
            pool[4] = sub_copy;
            pool[6] = blank_copy;
        }
        row.slim_for_list();

        let urls: Vec<&str> = row
            .pull_requests
            .as_ref()
            .unwrap()
            .iter()
            .map(|pr| pr.url.as_str())
            .collect();
        assert_eq!(
            urls,
            vec![
                "https://github.com/o/main/pull/1",
                "https://github.com/intent-hq/intentd/pull/107",
                "",
                "https://github.com/intent-hq/intentd/pull/105",
                "https://github.com/o/sub/pull/1",
            ],
            "the exact-URL active entry leads; the newer blank-URL #1 and the \
             other-repository #1 are ordinary candidates ordered by updatedAt"
        );
        assert_eq!(row.pull_requests_total, Some(8));
        assert_eq!(
            row.active_pull_request.as_ref().unwrap().url,
            "https://github.com/o/main/pull/1"
        );

        // Without a URL on the active PR, only a blank-URL pool entry with
        // the same number can stand in for it; URL-bearing entries never do.
        let mut blank_active = active.clone();
        blank_active.url.clear();
        let mut row = list_cap_workspace(8, None);
        row.active_pull_request = Some(blank_active.clone());
        {
            let pool = row.pull_requests.as_mut().unwrap();
            pool[1] = active.clone();
            pool[2] = blank_active;
        }
        row.slim_for_list();
        let survivors: Vec<(u64, &str)> = row
            .pull_requests
            .as_ref()
            .unwrap()
            .iter()
            .map(|pr| (pr.number, pr.url.as_str()))
            .collect();
        assert_eq!(
            survivors,
            vec![
                (1, ""),
                (107, "https://github.com/intent-hq/intentd/pull/107"),
                (106, "https://github.com/intent-hq/intentd/pull/106"),
                (105, "https://github.com/intent-hq/intentd/pull/105"),
                (104, "https://github.com/intent-hq/intentd/pull/104"),
            ]
        );
    }

    /// A pool within the cap is left as stored: no reorder, no truncation,
    /// `pullRequestsTotal` absent — on the wire too.
    #[test]
    fn workspace_list_cap_leaves_small_pool_untouched() {
        for pool in [0, 1, 4, 5] {
            let mut row = list_cap_workspace(pool, Some(0));
            row.pull_requests.as_mut().unwrap().reverse();
            let before = pr_numbers(&row);
            row.slim_for_list();
            assert_eq!(pr_numbers(&row), before, "pool of {pool} untouched");
            assert_eq!(row.pull_requests_total, None);
            let v = serde_json::to_value(&row).unwrap();
            assert!(v.get("pullRequestsTotal").is_none());
        }
        assert!(WORKSPACE_LIST_ROW_KEYS.contains(&"pullRequestsTotal"));
    }

    #[test]
    fn workspace_slim_for_detail_omits_token_usage_and_caps_prs_keeping_detail_fields() {
        let mut row = list_cap_workspace(8, Some(1));
        row.token_usage = Some(TokenUsage::default());
        row.setup_script = Some(SetupScript {
            script: "npm test".into(),
            project_type: None,
            updated_at: 1,
            generated_by: Some(SetupScriptGeneratedBy::User),
        });
        row.slim_for_detail();
        assert!(row.token_usage.is_none(), "detail omits tokenUsage");
        assert!(row.setup_script.is_some(), "detail keeps setupScript");
        assert_eq!(row.pull_requests_total, Some(8));
        let prs = row.pull_requests.as_ref().unwrap();
        assert_eq!(prs.len(), WORKSPACE_LIST_PR_CAP);
        assert!(
            prs[0].head_sha.is_some() && prs[0].author.is_some(),
            "detail keeps per-PR headSha/author"
        );
        // Running slim_for_list after slim_for_detail (workspace_delta path)
        // must preserve the pre-cap pullRequestsTotal rather than losing it.
        row.slim_for_list();
        assert_eq!(row.pull_requests_total, Some(8));
        assert!(row.setup_script.is_none());
        assert!(row.pull_requests.as_ref().unwrap()[0].head_sha.is_none());
    }

    /// [`last_tool_use_preview`] derivation: the LAST `tool_use` block wins,
    /// an under-budget input passes through whole (no flags), an over-budget
    /// input is capped with the additive `inputTruncated`/`inputBytes`
    /// flags, a tool-less / non-array content yields `None`, and a missing
    /// `input` omits the field.
    #[test]
    fn last_tool_use_preview_shapes() {
        // Last block wins; small input passes through whole.
        let content = json!([
            { "type": "tool_use", "id": "m:0", "name": "old", "input": {"a": 1}, "toolCallId": "t0" },
            { "type": "text", "text": "between" },
            { "type": "tool_use", "id": "m:2", "name": "view", "input": {"path": "/x"}, "toolCallId": "t2" },
        ]);
        assert_eq!(
            last_tool_use_preview(&content),
            Some(json!({"name": "view", "input": {"path": "/x"}}))
        );

        // Over-budget input: capped preview + flags; small scalar keys
        // survive the giant sibling (smallest-value-first admission).
        let big = json!([{
            "type": "tool_use", "id": "m:0", "name": "write_file",
            "input": {
                "path": "/tmp/a.txt",
                "content": "x".repeat(SLIM_PROJECTION_BUDGET_BYTES * 8),
            },
            "toolCallId": "tb",
        }]);
        let preview = last_tool_use_preview(&big).unwrap();
        assert_eq!(preview["name"], "write_file");
        assert_eq!(preview["inputTruncated"], true);
        assert!(
            usize::try_from(preview["inputBytes"].as_u64().unwrap()).expect("value fits in usize")
                > SLIM_PROJECTION_BUDGET_BYTES
        );
        assert_eq!(preview["input"]["path"], "/tmp/a.txt");
        let served = serde_json::to_string(&preview["input"]).unwrap();
        assert!(
            served.len() <= SLIM_PROJECTION_BUDGET_BYTES * 2,
            "capped input stays near the budget, got {} bytes",
            served.len()
        );

        // A write-time extraction placeholder (0108/0109): the block's
        // `input` is already the capped preview and fits the budget here —
        // the flags must propagate rather than be recomputed away, so the
        // session preview keeps saying the input is truncated.
        let placeholder = json!([{
            "type": "tool_use", "id": "m:0", "name": "write_file",
            "input": {"path": "/tmp/a.txt"},
            "inputTruncated": true, "inputBytes": 99_999,
            "toolCallId": "tp",
        }]);
        assert_eq!(
            last_tool_use_preview(&placeholder),
            Some(json!({
                "name": "write_file",
                "input": {"path": "/tmp/a.txt"},
                "inputTruncated": true,
                "inputBytes": 99_999,
            }))
        );

        // Missing input omits the field; missing name degrades to "".
        let no_input = json!([{ "type": "tool_use", "id": "m:0", "toolCallId": "t" }]);
        assert_eq!(last_tool_use_preview(&no_input), Some(json!({"name": ""})));

        // Tool-less and non-array contents yield None.
        assert_eq!(
            last_tool_use_preview(&json!([{ "type": "text", "text": "hi" }])),
            None
        );
        assert_eq!(last_tool_use_preview(&json!("raw")), None);
    }

    /// [`cap_json_value`] adversarial-shape bounding: elements that
    /// serialize to almost nothing (empty strings / empty containers) and
    /// oversized object keys must not bypass the budget — the capped
    /// preview's serialized size stays within a small constant factor of the
    /// budget for every input shape.
    #[test]
    fn cap_json_value_bounds_adversarial_shapes() {
        let bound = SLIM_PROJECTION_BUDGET_BYTES * 2;
        let capped_len = |v: &serde_json::Value| {
            let mut budget = SLIM_PROJECTION_BUDGET_BYTES;
            serde_json::to_string(&cap_json_value(v, &mut budget))
                .unwrap()
                .len()
        };

        // A flood of empty strings: each charges a quote allowance, so the
        // array is cut long before it is copied whole.
        let empty_strings = json!(vec![""; 100_000]);
        let len = capped_len(&empty_strings);
        assert!(len <= bound, "empty-string flood stays bounded, got {len}");

        // A flood of empty containers: the per-element punctuation charge
        // exhausts the budget the same way.
        let empty_arrays = json!(vec![serde_json::json!([]); 100_000]);
        let len = capped_len(&empty_arrays);
        assert!(len <= bound, "empty-array flood stays bounded, got {len}");

        // One object key larger than the whole budget: the entry is dropped
        // (a key is copied verbatim, so admitting it would bypass the bound),
        // while a small sibling that fits is kept.
        let huge_key = "k".repeat(SLIM_PROJECTION_BUDGET_BYTES * 8);
        let one_huge_key = json!({ huge_key.clone(): 1, "path": "/x" });
        let mut budget = SLIM_PROJECTION_BUDGET_BYTES;
        let capped = cap_json_value(&one_huge_key, &mut budget);
        assert!(capped.get(&huge_key).is_none(), "over-budget key dropped");
        assert_eq!(capped["path"], "/x", "small sibling entry survives");
        let len = serde_json::to_string(&capped).unwrap().len();
        assert!(len <= bound, "huge-key object stays bounded, got {len}");

        // Nested repetition of the above shapes stays bounded too.
        let nested = json!({
            "a": vec![""; 50_000],
            "b": { huge_key: vec![serde_json::json!({}); 50_000] },
        });
        let len = capped_len(&nested);
        assert!(len <= bound, "nested adversarial shape bounded, got {len}");
    }

    #[test]
    fn event_wire_shape_matches_ts() {
        // Mirrors `WorkspaceEventBase` + `EventActor` in events/types.ts: the
        // discriminant is `type`, ids/timestamps are camelCase, and absent
        // optionals are omitted.
        let event = Event {
            id: "01900000-0000-7000-8000-000000000000".to_string(),
            workspace_id: WorkspaceId::from("ws-1"),
            timestamp: "2026-01-01T00:00:00Z".to_string(),
            event_type: "file:changed".to_string(),
            actor: EventActor {
                actor_type: ActorType::Agent,
                id: Some("agent-7".to_string()),
                model: Some("opus".to_string()),
                ..Default::default()
            },
            session_id: Some("sess-1".to_string()),
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: json!({ "path": "src/a.rs", "action": "modify" }),
        };
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            json!({
                "id": "01900000-0000-7000-8000-000000000000",
                "workspaceId": "ws-1",
                "timestamp": "2026-01-01T00:00:00Z",
                "type": "file:changed",
                "actor": { "type": "agent", "id": "agent-7", "model": "opus" },
                "sessionId": "sess-1",
                "data": { "path": "src/a.rs", "action": "modify" }
            })
        );
        // Round-trips back to an equal value.
        let back: Event = serde_json::from_value(serde_json::to_value(&event).unwrap()).unwrap();
        assert_eq!(back, event);
    }

    #[test]
    fn agent_delegate_input_tasks_accepts_mixed_string_and_object_entries() {
        // PROTOCOL §5.5 batch form: a bare taskNoteId string and an object
        // entry with per-task overrides deserialize side by side.
        let input: AgentDelegateInput = serde_json::from_value(json!({
            "tasks": [
                "bare-id",
                { "taskNoteId": "obj-id", "specialist": "verifier",
                  "model": "mock:m", "reasoningEffort": "high" },
                { "taskNoteId": "min-id" },
            ],
            "specialist": "implementor",
        }))
        .unwrap();
        let tasks = input.tasks.expect("tasks");
        assert_eq!(tasks.len(), 3);
        assert!(matches!(&tasks[0], BatchTaskEntry::Id(id) if id.0 == "bare-id"));
        assert_eq!(tasks[0].task_note_id().0, "bare-id");
        match &tasks[1] {
            BatchTaskEntry::Options(o) => {
                assert_eq!(o.task_note_id.0, "obj-id");
                assert_eq!(o.specialist.as_deref(), Some("verifier"));
                assert_eq!(o.model.as_deref(), Some("mock:m"));
                assert_eq!(o.reasoning_effort.as_deref(), Some("high"));
                assert!(o.agent_instructions.is_none());
            }
            other @ BatchTaskEntry::Id(_) => panic!("expected Options, got {other:?}"),
        }
        assert_eq!(tasks[2].task_note_id().0, "min-id");

        // An object entry without a taskNoteId fails to deserialize.
        assert!(serde_json::from_value::<AgentDelegateInput>(
            json!({ "tasks": [{ "specialist": "verifier" }] })
        )
        .is_err());

        // deny_unknown_fields: a typo'd or unsupported per-entry key fails
        // deserialization instead of being silently dropped.
        for bad in [
            json!({ "taskNoteId": "x", "speciallist": "verifier" }),
            json!({ "taskNoteId": "x", "behaviorPrompt": "be terse" }),
            json!({ "taskNoteId": "x", "waitMode": "after_all" }),
            json!({ "taskNoteId": "x", "greedy": true }),
        ] {
            assert!(
                serde_json::from_value::<AgentDelegateInput>(json!({ "tasks": [bad] })).is_err(),
                "unknown per-entry key must fail deserialization: {bad}"
            );
        }

        // The removed `greedy` param is presence-aware: a missing field is
        // `None`, while `true`/`false`/an explicit `null` all deserialize as
        // present (`Some(..)`) so the service layer can reject any of them.
        assert!(input.greedy.is_none());
        for (val, expect) in [
            (json!(true), Some(Some(true))),
            (json!(false), Some(Some(false))),
            (json!(null), Some(None)),
        ] {
            let with_greedy: AgentDelegateInput =
                serde_json::from_value(json!({ "tasks": ["x"], "greedy": val })).unwrap();
            assert_eq!(with_greedy.greedy, expect);
        }
    }

    #[test]
    fn event_metadata_serializes_camel_case() {
        // Mirrors `WorkspaceEventBase.metadata` in events/types.ts: an optional
        // free-form object emitted under the camelCase `metadata` key.
        let event = Event {
            id: "01900000-0000-7000-8000-000000000001".to_string(),
            workspace_id: WorkspaceId::from("ws-1"),
            timestamp: "2026-01-01T00:00:00Z".to_string(),
            event_type: "agent:message".to_string(),
            actor: EventActor::default(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: Some(json!({ "source": "test", "retryCount": 2 })),
            data: json!({}),
        };
        let wire = serde_json::to_value(&event).unwrap();
        assert_eq!(
            wire["metadata"],
            json!({ "source": "test", "retryCount": 2 })
        );
        let back: Event = serde_json::from_value(wire).unwrap();
        assert_eq!(back, event);
    }

    #[test]
    fn script_status_serializes_restarting_lowercase() {
        // The restart-in-flight window (monorepo#1318) rides the same
        // lowercase wire encoding as the ported statuses.
        assert_eq!(
            serde_json::to_value(ScriptStatus::Restarting).unwrap(),
            json!("restarting")
        );
        let back: ScriptStatus = serde_json::from_value(json!("restarting")).unwrap();
        assert_eq!(back, ScriptStatus::Restarting);
    }

    #[test]
    fn checkout_mode_wire_values_round_trip() {
        // `Workspace.checkoutMode` wire values are lowercase strings:
        // `worktree`, `cow`, and `direct` (standalone plain repo — cache
        // hydration fallback or isNewRepo initialization).
        for (mode, wire) in [
            (CheckoutMode::Worktree, "worktree"),
            (CheckoutMode::Cow, "cow"),
            (CheckoutMode::Direct, "direct"),
        ] {
            assert_eq!(serde_json::to_value(mode).unwrap(), json!(wire));
            let back: CheckoutMode = serde_json::from_value(json!(wire)).unwrap();
            assert_eq!(back, mode);
        }
    }

    #[test]
    fn workspace_create_parses_is_new_repo_wire_name() {
        // `isNewRepo` (camelCase) is the wire name for the new-project flow
        // flag (intent-hq/monorepo#962); absent keeps `None` so legacy
        // callers are unaffected.
        let with_flag: WorkspaceCreate =
            serde_json::from_value(json!({ "repositoryPath": "/tmp/new", "isNewRepo": true }))
                .unwrap();
        assert_eq!(with_flag.is_new_repo, Some(true));
        assert_eq!(with_flag.repository_path.as_deref(), Some("/tmp/new"));

        let explicit_false: WorkspaceCreate =
            serde_json::from_value(json!({ "isNewRepo": false })).unwrap();
        assert_eq!(explicit_false.is_new_repo, Some(false));

        let absent: WorkspaceCreate = serde_json::from_value(json!({})).unwrap();
        assert_eq!(absent.is_new_repo, None);

        // snake_case is not a wire name — the unknown key is ignored and the
        // field stays `None` (camelCase only).
        let snake: WorkspaceCreate =
            serde_json::from_value(json!({ "is_new_repo": true })).unwrap();
        assert_eq!(snake.is_new_repo, None);
    }

    /// `contextLinks` (§5.1) parses from its camelCase wire name with
    /// lowercase `kind` values; absent keeps `None`, and an unknown `kind`
    /// rejects at deserialization time.
    #[test]
    fn workspace_create_parses_context_links() {
        let parsed: WorkspaceCreate = serde_json::from_value(json!({
            "contextLinks": [
                {
                    "kind": "issue",
                    "url": "https://github.com/intent-hq/intent/issues/42",
                    "owner": "intent-hq",
                    "repo": "intent",
                    "number": 42,
                },
                {
                    "kind": "pr",
                    "url": "https://github.com/intent-hq/intentd/pull/7",
                    "owner": "intent-hq",
                    "repo": "intentd",
                    "number": 7,
                },
            ]
        }))
        .unwrap();
        let links = parsed.context_links.expect("parsed links");
        assert_eq!(links.len(), 2);
        assert_eq!(links[0].kind, ContextLinkKind::Issue);
        assert_eq!(links[0].owner, "intent-hq");
        assert_eq!(links[0].number, 42);
        assert_eq!(links[1].kind, ContextLinkKind::Pr);
        assert_eq!(links[1].repo, "intentd");

        let absent: WorkspaceCreate = serde_json::from_value(json!({})).unwrap();
        assert!(absent.context_links.is_none());

        // Unknown `kind` is a deserialization error, not a silent skip.
        let bad = serde_json::from_value::<WorkspaceCreate>(json!({
            "contextLinks": [{
                "kind": "discussion",
                "url": "https://example.com",
                "owner": "o",
                "repo": "r",
                "number": 1,
            }]
        }));
        assert!(bad.is_err(), "unknown kind must reject");
    }

    #[test]
    fn known_repo_wire_shape_matches_ts() {
        // Mirrors `KnownRepo` in src/shared/types/known-repo.ts: camelCase
        // `addedAt`/`lastUsedAt`, and `owner` omitted when absent.
        let with_owner = KnownRepo {
            path: "/Users/me/src/intent".to_string(),
            name: "intent".to_string(),
            owner: Some("intent-hq".to_string()),
            added_at: "2026-01-01T00:00:00Z".to_string(),
            last_used_at: "2026-01-02T00:00:00Z".to_string(),
        };
        assert_eq!(
            serde_json::to_value(&with_owner).unwrap(),
            json!({
                "path": "/Users/me/src/intent",
                "name": "intent",
                "owner": "intent-hq",
                "addedAt": "2026-01-01T00:00:00Z",
                "lastUsedAt": "2026-01-02T00:00:00Z"
            })
        );
        // `owner: None` omits the key entirely (no `null`).
        let no_owner = KnownRepo {
            owner: None,
            ..with_owner.clone()
        };
        let wire = serde_json::to_value(&no_owner).unwrap();
        assert!(wire.get("owner").is_none());
        assert_eq!(serde_json::from_value::<KnownRepo>(wire).unwrap(), no_owner);
    }

    #[test]
    fn content_type_wire_forms_match_ts() {
        // Mirrors `ContentType` in src/shared/types.ts: plain_text (not plaintext).
        for (variant, wire) in [
            (ContentType::Markdown, "\"markdown\""),
            (ContentType::PlainText, "\"plain_text\""),
            (ContentType::Json, "\"json\""),
            (ContentType::Code, "\"code\""),
        ] {
            assert_eq!(serde_json::to_string(&variant).unwrap(), wire);
            assert_eq!(serde_json::from_str::<ContentType>(wire).unwrap(), variant);
        }
    }

    /// A regular comment with `anchorContext` and no suggestion fields must
    /// serialize to the camelCase `CommentV2` wire shape (`type`, `authorType`,
    /// `createdAt`, nested `anchorContext`) the iOS client expects (§5.3).
    #[test]
    fn comment_wire_regular_camel_case_parity() {
        let comment = Comment {
            id: "c1".to_string(),
            thread_id: "t1".to_string(),
            note_id: Some(NoteId::from("note-1")),
            kind: CommentType::Comment,
            content: "hello".to_string(),
            author: "Agent".to_string(),
            author_type: AuthorType::Agent,
            author_principal_id: None,
            author_identity: None,
            status: CommentStatus::Open,
            parent_id: None,
            anchor: Some(CommentAnchor {
                kind: CommentAnchorType::Range,
                start_id: Some("c1".to_string()),
                end_id: Some("c1".to_string()),
                point_id: None,
            }),
            anchor_text: Some("Seed".to_string()),
            anchor_before: Some("be".to_string()),
            anchor_after: Some("af".to_string()),
            suggestion_original: None,
            suggestion_proposed: None,
            agent_id: None,
            is_orphaned: None,
            created_at: "t0".to_string(),
            updated_at: "t0".to_string(),
        };
        let value = serde_json::to_value(CommentWire::from_comment(&comment)).unwrap();
        assert_eq!(
            value,
            json!({
                "id": "c1",
                "threadId": "t1",
                "noteId": "note-1",
                "type": "comment",
                "content": "hello",
                "author": "Agent",
                "authorType": "agent",
                "status": "open",
                "anchor": { "type": "range", "startId": "c1", "endId": "c1" },
                "anchorText": "Seed",
                "anchorContext": { "before": "be", "after": "af" },
                "createdAt": "t0",
                "updatedAt": "t0"
            })
        );
    }

    /// A suggestion comment nests `suggestionDiff` and omits `anchorContext`
    /// when no anchor context is present (matches `comment-loader.ts`). As a
    /// reply it carries no `anchor`/`anchorText` of its own — both keys are
    /// absent on the wire (monorepo#729).
    #[test]
    fn comment_wire_suggestion_nests_suggestion_diff() {
        let comment = Comment {
            id: "c2".to_string(),
            thread_id: "t1".to_string(),
            note_id: Some(NoteId::from("note-1")),
            kind: CommentType::Suggestion,
            content: "try this".to_string(),
            author: "Agent".to_string(),
            author_type: AuthorType::Agent,
            author_principal_id: None,
            author_identity: None,
            status: CommentStatus::Open,
            parent_id: Some("c1".to_string()),
            anchor: None,
            anchor_text: None,
            anchor_before: None,
            anchor_after: None,
            suggestion_original: Some("Seed".to_string()),
            suggestion_proposed: Some("Sprout".to_string()),
            agent_id: None,
            is_orphaned: None,
            created_at: "t0".to_string(),
            updated_at: "t0".to_string(),
        };
        let value = serde_json::to_value(CommentWire::from_comment(&comment)).unwrap();
        assert_eq!(value["type"], json!("suggestion"));
        assert_eq!(value["parentId"], json!("c1"));
        assert_eq!(
            value["suggestionDiff"],
            json!({ "original": "Seed", "proposed": "Sprout" })
        );
        assert!(value.get("anchorContext").is_none());
        assert!(value.get("suggestion_original").is_none());
        // Reply-anchoring contract (monorepo#729): no anchor/anchorText keys.
        assert!(value.get("anchor").is_none());
        assert!(value.get("anchorText").is_none());
    }

    /// `comment.add` echoes a camelCase `commentId` + nested `location`
    /// (`anchoredText`), matching the TS `ws.comment.add` return (§5.3),
    /// plus the post-rewrite `noteRev` (monorepo#638).
    #[test]
    fn comment_add_result_camel_case_parity() {
        let result = CommentAddResult {
            success: true,
            message: "Comment successfully anchored to \"Seed\"".to_string(),
            comment_id: "c1".to_string(),
            anchored: true,
            note_rev: 3,
            location: CommentLocation {
                line: 1,
                anchored_text: "Seed".to_string(),
            },
        };
        assert_eq!(
            serde_json::to_value(result).unwrap(),
            json!({
                "success": true,
                "message": "Comment successfully anchored to \"Seed\"",
                "commentId": "c1",
                "anchored": true,
                "noteRev": 3,
                "location": { "line": 1, "anchoredText": "Seed" }
            })
        );
    }

    /// `task.update` returns `lineNumber` (camelCase) + a checkbox status word.
    #[test]
    fn task_update_result_camel_case_parity() {
        let result = TaskUpdateResult {
            ok: true,
            note_id: NoteId::from("task-1"),
            line_number: 3,
            previous_text: "old".to_string(),
            new_text: "new".to_string(),
            status: "done".to_string(),
        };
        assert_eq!(
            serde_json::to_value(result).unwrap(),
            json!({
                "ok": true,
                "noteId": "task-1",
                "lineNumber": 3,
                "previousText": "old",
                "newText": "new",
                "status": "done"
            })
        );
    }

    /// `AgentStatus` keeps the modern lowercase values and the legacy
    /// capitalized ones distinct, so persisted sessions round-trip unchanged
    /// (`agent.types.ts`).
    #[test]
    fn agent_status_wire_forms_match_ts() {
        for (variant, wire) in [
            (AgentStatus::Pending, "\"pending\""),
            (AgentStatus::Active, "\"active\""),
            (AgentStatus::RuntimeIdle, "\"idle\""),
            (AgentStatus::Error, "\"error\""),
            (AgentStatus::Deleted, "\"deleted\""),
            (AgentStatus::Idle, "\"Idle\""),
            (AgentStatus::Waiting, "\"Waiting\""),
            (AgentStatus::Completed, "\"Completed\""),
            (AgentStatus::Processing, "\"Processing\""),
        ] {
            assert_eq!(serde_json::to_string(&variant).unwrap(), wire);
            assert_eq!(serde_json::from_str::<AgentStatus>(wire).unwrap(), variant);
        }
    }

    /// Golden for the running-turn rule (PROTOCOL §5.5 `agent.list`
    /// `delegatedCounts` "running rule"): exactly `pending`, `active` and the
    /// legacy capitalized `Processing` count as running, keyed by the persisted
    /// wire name so the docs prose has one authoritative counterpart.
    /// `AgentStatus::ALL` must enumerate every variant exactly once.
    #[test]
    fn agent_status_running_turn_golden() {
        let expected = [
            ("pending", true),
            ("active", true),
            ("idle", false),
            ("error", false),
            ("deleted", false),
            ("Idle", false),
            ("Waiting", false),
            ("Completed", false),
            ("Processing", true),
        ];
        assert_eq!(AgentStatus::ALL.len(), expected.len());
        for (status, (wire, running)) in AgentStatus::ALL.into_iter().zip(expected) {
            assert_eq!(
                serde_json::to_string(&status).unwrap(),
                format!("\"{wire}\""),
                "ALL order must match the golden"
            );
            assert_eq!(
                status.is_running_turn(),
                running,
                "running-turn classification of {wire}"
            );
        }
        assert_eq!(
            AgentStatus::ALL
                .iter()
                .filter(|s| s.is_running_turn())
                .map(|s| serde_json::to_value(s).unwrap())
                .collect::<Vec<_>>(),
            vec![json!("pending"), json!("active"), json!("Processing")]
        );
    }

    /// `AgentStatus::ALL` is complete: serde's derive generates the variant
    /// inventory from the enum itself and lists it in the unknown-variant
    /// error ("expected one of `a`, `b`, …"), so a variant added to the
    /// enum — and classified in the exhaustive `is_running_turn` match — but
    /// left out of `ALL` fails here instead of silently dropping out of the
    /// store's generated SQL status list.
    #[test]
    fn agent_status_all_matches_serde_variant_inventory() {
        let err = serde_json::from_str::<AgentStatus>("\"__not_a_status__\"")
            .unwrap_err()
            .to_string();
        let (_, listed) = err
            .split_once("expected one of ")
            .unwrap_or_else(|| panic!("serde unknown-variant error shape changed: {err}"));
        let mut inventory: Vec<&str> = listed.split('`').skip(1).step_by(2).collect();
        inventory.sort_unstable();
        let mut all: Vec<String> = AgentStatus::ALL
            .iter()
            .map(|s| {
                serde_json::to_value(s)
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        all.sort_unstable();
        assert_eq!(
            all, inventory,
            "AgentStatus::ALL must list every variant exactly once"
        );
    }

    /// `WorkspaceStatus` serializes to the `PascalCase` TS `WorkspaceStatus` string
    /// enum (`src/shared/types.ts`): `Active`/`Inactive`/`Archived`/`Deleted`.
    #[test]
    fn workspace_status_wire_forms_match_ts() {
        for (variant, wire) in [
            (WorkspaceStatus::Active, "\"Active\""),
            (WorkspaceStatus::Inactive, "\"Inactive\""),
            (WorkspaceStatus::Archived, "\"Archived\""),
            (WorkspaceStatus::Retired, "\"Retired\""),
            (WorkspaceStatus::Deleted, "\"Deleted\""),
        ] {
            assert_eq!(serde_json::to_string(&variant).unwrap(), wire);
            assert_eq!(
                serde_json::from_str::<WorkspaceStatus>(wire).unwrap(),
                variant
            );
        }
    }

    /// `Workspace` emits `PascalCase` `status` and omits absent optionals
    /// (`skip_serializing_if`) so the iOS decoder sees the documented field set
    /// without nulls.
    #[test]
    fn workspace_status_pascal_and_optionals_absent() {
        let ts = "2026-01-01T00:00:00Z".to_string();
        let ws = Workspace {
            id: WorkspaceId::from("ws-1"),
            title: "WS".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts.clone(),
            ..Default::default()
        };
        let v = serde_json::to_value(&ws).unwrap();
        assert_eq!(v["status"], "Active");
        // Absent optionals are omitted, not serialized as null.
        for key in [
            "statusMessage",
            "baseRef",
            "prNumber",
            "prStatus",
            "activePullRequest",
            "pullRequests",
            "contextLinks",
            "repositoryOwner",
            "lastActivity",
            "archivedAt",
            "diskUsage",
        ] {
            assert!(v.get(key).is_none(), "expected `{key}` to be omitted");
        }
        // Presence-detected `waiting`: omitted when false, emitted when true.
        assert!(v.get("waiting").is_none(), "waiting omitted when false");
        // Round-trips back with optionals defaulted to None.
        let back: Workspace = serde_json::from_value(v).unwrap();
        assert_eq!(back, ws);

        let mut waiting_ws = ws.clone();
        waiting_ws.waiting = true;
        let v = serde_json::to_value(&waiting_ws).unwrap();
        assert_eq!(v["waiting"], serde_json::json!(true));
        let back: Workspace = serde_json::from_value(v).unwrap();
        assert_eq!(back, waiting_ws);

        // Presence-detected `scriptsRunning`: omitted when false.
        assert!(serde_json::to_value(&ws)
            .unwrap()
            .get("scriptsRunning")
            .is_none());
        let mut running_ws = ws.clone();
        running_ws.scripts_running = true;
        let v = serde_json::to_value(&running_ws).unwrap();
        assert_eq!(v["scriptsRunning"], serde_json::json!(true));
        let back: Workspace = serde_json::from_value(v).unwrap();
        assert_eq!(back, running_ws);

        // Presence-detected `backgroundTasksRunning`: omitted when false.
        assert!(serde_json::to_value(&ws)
            .unwrap()
            .get("backgroundTasksRunning")
            .is_none());
        let mut background_ws = ws.clone();
        background_ws.background_tasks_running = true;
        let v = serde_json::to_value(&background_ws).unwrap();
        assert_eq!(v["backgroundTasksRunning"], serde_json::json!(true));
        let back: Workspace = serde_json::from_value(v).unwrap();
        assert_eq!(back, background_ws);
    }

    /// The card aggregates serialize with the exact nested field names + casing
    /// the iOS `WorkspaceStore.parseWorkspace` reads (`taskStats.{total,
    /// completed,inProgress}`, `agentSummary.{count,agents[]}` with
    /// `WorkspaceAgentInfo`, `diffSummary.{totalFiles,...}`).
    #[test]
    fn workspace_card_aggregates_nested_wire_shape() {
        let ts = "2026-01-01T00:00:00Z".to_string();
        let agent = WorkspaceAgentInfo {
            id: AgentId::from("agent-1"),
            name: "Builder".to_string(),
            status: AgentStatus::Active,
            specialist: Some("implementor".to_string()),
            last_activity: Some(ts.clone()),
            is_streaming: false,
            is_responding: false,
            parent_agent_id: Some(AgentId::from("agent-root")),
            is_background: true,
            notifications_muted: true,
        };
        let summary = WorkspaceAgentSummary {
            count: 1,
            agents: vec![agent],
            agent_ids: vec![AgentId::from("agent-1")],
        };
        let task_stats = WorkspaceTaskStats {
            total: 3,
            completed: 1,
            in_progress: 1,
        };
        let diff = WorkspaceDiffSummary {
            schema_version: 1,
            updated_at: ts.clone(),
            total_files: 2,
            total_additions: 10,
            total_deletions: 4,
            files: vec![],
        };
        let v = serde_json::to_value(&task_stats).unwrap();
        assert_eq!(v["total"], 3);
        assert_eq!(v["completed"], 1);
        assert_eq!(v["inProgress"], 1);

        let v = serde_json::to_value(&summary).unwrap();
        assert_eq!(v["count"], 1);
        assert_eq!(v["agents"][0]["id"], "agent-1");
        assert_eq!(v["agents"][0]["name"], "Builder");
        assert_eq!(v["agents"][0]["status"], "active");
        assert_eq!(v["agents"][0]["specialist"], "implementor");
        assert_eq!(v["agents"][0]["lastActivity"], ts);
        assert_eq!(v["agents"][0]["isStreaming"], false);
        assert_eq!(v["agents"][0]["isResponding"], false);
        // `parentAgentId` (v2.9): the delegating agent, camelCased on the wire.
        assert_eq!(v["agents"][0]["parentAgentId"], "agent-root");
        // `isBackground` (monorepo#3789): present only when the session is
        // background, camelCased on the wire.
        assert_eq!(v["agents"][0]["isBackground"], true);
        // `agentIds` is emitted alongside `agents` (forward-compat TS parity).
        assert_eq!(v["agentIds"][0], "agent-1");
        assert_eq!(v["agentIds"].as_array().unwrap().len(), 1);

        let v = serde_json::to_value(&diff).unwrap();
        assert_eq!(v["schemaVersion"], 1);
        assert_eq!(v["totalFiles"], 2);
        assert_eq!(v["totalAdditions"], 10);
        assert_eq!(v["totalDeletions"], 4);
        assert!(v["files"].is_array());
    }

    /// `WorkspaceUpdate` distinguishes an explicit wire `null` on the
    /// clearable PR fields from a missing field: `null` → `Some(None)`
    /// (clear the stored value), missing → `None` (no change), value →
    /// `Some(Some(v))` (set the stored value). Mirrors PROTOCOL §5.1.
    #[test]
    fn workspace_update_pr_fields_null_clear_semantics() {
        // Missing fields → outer `None` (no change).
        let empty: WorkspaceUpdate = serde_json::from_value(serde_json::json!({})).unwrap();
        assert!(empty.pr_url.is_none(), "missing prUrl → None (no change)");
        assert!(empty.pr_number.is_none());
        assert!(empty.pr_status.is_none());
        assert!(empty.active_pull_request.is_none());
        assert!(empty.pull_requests.is_none());

        // Explicit wire `null` → `Some(None)` (explicit clear).
        let cleared: WorkspaceUpdate = serde_json::from_value(serde_json::json!({
            "prUrl": null,
            "prNumber": null,
            "prStatus": null,
            "activePullRequest": null,
            "pullRequests": null,
        }))
        .unwrap();
        assert_eq!(cleared.pr_url, Some(None));
        assert_eq!(cleared.pr_number, Some(None));
        assert_eq!(cleared.pr_status, Some(None));
        assert_eq!(cleared.active_pull_request, Some(None));
        assert_eq!(cleared.pull_requests, Some(None));

        // Present value → `Some(Some(v))`.
        let set: WorkspaceUpdate = serde_json::from_value(serde_json::json!({
            "prUrl": "https://example.com/pr/1",
            "prNumber": 42,
            "prStatus": "Open",
            "pullRequests": [],
        }))
        .unwrap();
        assert_eq!(
            set.pr_url,
            Some(Some("https://example.com/pr/1".to_string()))
        );
        assert_eq!(set.pr_number, Some(Some(42)));
        assert_eq!(set.pr_status, Some(Some(PullRequestStatus::Open)));
        assert_eq!(set.pull_requests, Some(Some(vec![])));
    }

    /// The `workspace:updated` event carries the applied `WorkspaceUpdate`
    /// delta as `changes` (§6.5). Missing fields are omitted from the wire
    /// (`skip_serializing_if = "Option::is_none"`); an explicit `Some(None)`
    /// clear serializes as JSON `null`, distinguishable from omission.
    #[test]
    fn workspace_update_serializes_omits_missing_and_emits_null_for_clear() {
        let empty = WorkspaceUpdate::default();
        let v = serde_json::to_value(&empty).unwrap();
        for key in [
            "prUrl",
            "prNumber",
            "prStatus",
            "activePullRequest",
            "pullRequests",
        ] {
            assert!(v.get(key).is_none(), "expected `{key}` to be omitted");
        }

        let clear = WorkspaceUpdate {
            pr_url: Some(None),
            pr_number: Some(None),
            pr_status: Some(None),
            active_pull_request: Some(None),
            pull_requests: Some(None),
            ..Default::default()
        };
        let v = serde_json::to_value(&clear).unwrap();
        assert_eq!(v["prUrl"], serde_json::Value::Null);
        assert_eq!(v["prNumber"], serde_json::Value::Null);
        assert_eq!(v["prStatus"], serde_json::Value::Null);
        assert_eq!(v["activePullRequest"], serde_json::Value::Null);
        assert_eq!(v["pullRequests"], serde_json::Value::Null);
    }

    /// `WorkspaceDiffSummaryFile` matches the TS per-file wire shape.
    #[test]
    fn workspace_diff_summary_file_wire_shape() {
        let f = WorkspaceDiffSummaryFile {
            path: "src/main.rs".to_string(),
            action: "modify".to_string(),
            additions: 3,
            deletions: 1,
        };
        let v = serde_json::to_value(&f).unwrap();
        assert_eq!(v["path"], "src/main.rs");
        assert_eq!(v["action"], "modify");
        assert_eq!(v["additions"], 3);
        assert_eq!(v["deletions"], 1);
    }

    /// `TokenUsage`/`TokenUsageTotals` serialize with the camelCase counter names
    /// and `agent-{uuid}`/model keys the protocol specifies (§5.23); `lastScanAt`
    /// is `null` (not omitted) before the first scan and round-trips.
    #[test]
    fn token_usage_wire_shape() {
        let mut by_agent_id = BTreeMap::new();
        by_agent_id.insert(
            "agent-123".to_string(),
            TokenUsageTotals {
                input_tokens: 12000,
                output_tokens: 3400,
                cache_read_tokens: 8000,
                cache_creation_tokens: 1200,
                thought_tokens: 0,
                cost: None,
            },
        );
        let mut by_model = BTreeMap::new();
        by_model.insert("opus-4.8".to_string(), by_agent_id["agent-123"].clone());
        let usage = TokenUsage {
            by_agent_id,
            totals: by_model["opus-4.8"].clone(),
            by_model,
            by_agent_model: None,
            agent_names: BTreeMap::new(),
            last_scan_at: None,
        };
        let v = serde_json::to_value(&usage).unwrap();
        assert_eq!(v["byAgentId"]["agent-123"]["inputTokens"], 12000);
        assert_eq!(v["byAgentId"]["agent-123"]["cacheReadTokens"], 8000);
        assert_eq!(v["byAgentId"]["agent-123"]["cacheCreationTokens"], 1200);
        assert_eq!(v["byModel"]["opus-4.8"]["outputTokens"], 3400);
        assert_eq!(v["totals"]["inputTokens"], 12000);
        assert_eq!(v["lastScanAt"], serde_json::Value::Null);
        // Absent cost is OMITTED (not null) so existing clients see the
        // pre-cost shape byte-for-byte.
        assert!(v["totals"].get("cost").is_none());
        // Same for an unreported thought count — zero omits the key.
        assert!(v["totals"].get("thoughtTokens").is_none());
        let back: TokenUsage = serde_json::from_value(v).unwrap();
        assert_eq!(back, usage);
    }

    #[test]
    fn token_usage_agent_names_are_additive_and_omitted_when_empty() {
        let legacy: TokenUsage = serde_json::from_value(serde_json::json!({
            "byAgentId": {},
            "totals": { "inputTokens": 0, "outputTokens": 0, "cacheReadTokens": 0, "cacheCreationTokens": 0 },
            "byModel": {},
            "lastScanAt": null
        }))
        .expect("pre-agentNames snapshot deserializes");
        assert!(legacy.agent_names.is_empty());
        let v = serde_json::to_value(&legacy).unwrap();
        assert!(v.get("agentNames").is_none(), "empty map omitted");

        let mut named = legacy;
        named
            .agent_names
            .insert("agent-123".to_string(), "Coordinator".to_string());
        let v = serde_json::to_value(&named).unwrap();
        assert_eq!(v["agentNames"]["agent-123"], "Coordinator");
        let back: TokenUsage = serde_json::from_value(v).unwrap();
        assert_eq!(back, named);
    }

    #[test]
    fn token_usage_cross_filter_wire_shape_is_additive() {
        let row = TokenUsageCrossFilterRow {
            agent_id: "agent-123".to_string(),
            model: "opus-4.8".to_string(),
            totals: TokenUsageTotals {
                input_tokens: 7,
                ..Default::default()
            },
            human_messages: 2,
            agent_messages: 3,
        };
        let usage = TokenUsage {
            by_agent_model: Some(vec![row]),
            ..Default::default()
        };
        let value = serde_json::to_value(&usage).unwrap();
        assert_eq!(value["byAgentModel"][0]["agentId"], "agent-123");
        assert_eq!(value["byAgentModel"][0]["model"], "opus-4.8");
        assert_eq!(value["byAgentModel"][0]["totals"]["inputTokens"], 7);
        assert_eq!(value["byAgentModel"][0]["humanMessages"], 2);
        assert_eq!(value["byAgentModel"][0]["agentMessages"], 3);
    }

    /// Reported reasoning tokens serialize as the additive camelCase
    /// `thoughtTokens` counter on every `TokenUsage` bucket and round-trip
    /// (§5.23).
    #[test]
    fn token_usage_thought_tokens_wire_shape() {
        let totals = TokenUsageTotals {
            input_tokens: 10,
            output_tokens: 5,
            thought_tokens: 42,
            ..TokenUsageTotals::default()
        };
        let mut by_agent_id = BTreeMap::new();
        by_agent_id.insert("agent-123".to_string(), totals.clone());
        let mut by_model = BTreeMap::new();
        by_model.insert("opus-4.8".to_string(), totals.clone());
        let usage = TokenUsage {
            by_agent_id,
            totals,
            by_model,
            by_agent_model: None,
            agent_names: BTreeMap::new(),
            last_scan_at: None,
        };
        let v = serde_json::to_value(&usage).unwrap();
        assert_eq!(v["totals"]["thoughtTokens"], 42);
        assert_eq!(v["byAgentId"]["agent-123"]["thoughtTokens"], 42);
        assert_eq!(v["byModel"]["opus-4.8"]["thoughtTokens"], 42);
        let back: TokenUsage = serde_json::from_value(v).unwrap();
        assert_eq!(back, usage);
    }

    /// A thought-only tally still counts as a token report, so it does not
    /// fall through to the per-message usage fallback (§5.23).
    #[test]
    fn thought_tokens_alone_count_as_a_report() {
        let thought_only = TokenUsageTotals {
            thought_tokens: 5,
            ..TokenUsageTotals::default()
        };
        assert!(!thought_only.counters_are_zero());
        assert!(token_usage_reported(None, Some(&thought_only)));
        assert!(TokenUsageTotals::default().counters_are_zero());
    }

    /// A reported cost serializes as camelCase `cost: { amount, currency }`
    /// on every `TokenUsage` bucket and round-trips (§5.23).
    #[test]
    fn token_usage_cost_wire_shape() {
        let totals = TokenUsageTotals {
            input_tokens: 10,
            output_tokens: 5,
            cost: Some(UsageCost {
                amount: 1.25,
                currency: "USD".to_string(),
            }),
            ..TokenUsageTotals::default()
        };
        let mut by_agent_id = BTreeMap::new();
        by_agent_id.insert("agent-123".to_string(), totals.clone());
        let mut by_model = BTreeMap::new();
        by_model.insert("opus-4.8".to_string(), totals.clone());
        let usage = TokenUsage {
            by_agent_id,
            totals,
            by_model,
            by_agent_model: None,
            agent_names: BTreeMap::new(),
            last_scan_at: None,
        };
        let v = serde_json::to_value(&usage).unwrap();
        assert_eq!(v["totals"]["cost"]["amount"], 1.25);
        assert_eq!(v["totals"]["cost"]["currency"], "USD");
        assert_eq!(v["byAgentId"]["agent-123"]["cost"]["amount"], 1.25);
        assert_eq!(v["byModel"]["opus-4.8"]["cost"]["currency"], "USD");
        let back: TokenUsage = serde_json::from_value(v).unwrap();
        assert_eq!(back, usage);
    }

    /// `UsageCost::merge`: matching currencies sum, a mismatch keeps the
    /// larger amount, and absent operands contribute nothing.
    #[test]
    fn usage_cost_merge_rules() {
        let usd = |amount: f64| UsageCost {
            amount,
            currency: "USD".to_string(),
        };
        let eur = |amount: f64| UsageCost {
            amount,
            currency: "EUR".to_string(),
        };
        assert_eq!(UsageCost::merge(None, None), None);
        assert_eq!(UsageCost::merge(Some(&usd(1.0)), None), Some(usd(1.0)));
        assert_eq!(UsageCost::merge(None, Some(&usd(2.0))), Some(usd(2.0)));
        assert_eq!(
            UsageCost::merge(Some(&usd(1.5)), Some(&usd(2.5))),
            Some(usd(4.0))
        );
        assert_eq!(
            UsageCost::merge(Some(&usd(1.0)), Some(&eur(9.0))),
            Some(eur(9.0)),
            "mismatched currencies keep the larger amount"
        );
        assert_eq!(
            UsageCost::merge(Some(&usd(2.0)), Some(&eur(2.0))),
            Some(usd(2.0)),
            "an equal-amount cross-currency tie keeps the lhs (banked baseline)"
        );
    }

    /// `SetupScript` serializes with the camelCase `updatedAt`/`generatedBy` keys
    /// and lowercase `projectType`/`generatedBy` enum values the protocol
    /// specifies (§5.25); optional fields round-trip and are omitted when absent.
    #[test]
    fn setup_script_wire_shape() {
        let s = SetupScript {
            script: "#!/usr/bin/env bash\ncargo fetch\n".to_string(),
            project_type: Some(ProjectType::Rust),
            updated_at: 1_750_000_000_000,
            generated_by: Some(SetupScriptGeneratedBy::Agent),
        };
        let v = serde_json::to_value(&s).unwrap();
        assert_eq!(v["script"], "#!/usr/bin/env bash\ncargo fetch\n");
        assert_eq!(v["projectType"], "rust");
        assert_eq!(v["updatedAt"], 1_750_000_000_000u64);
        assert_eq!(v["generatedBy"], "agent");
        let back: SetupScript = serde_json::from_value(v).unwrap();
        assert_eq!(back, s);

        // Optional fields omitted (not null) when absent.
        let bare = SetupScript {
            script: String::new(),
            project_type: None,
            updated_at: 0,
            generated_by: None,
        };
        let v = serde_json::to_value(&bare).unwrap();
        assert_eq!(v.get("projectType"), None);
        assert_eq!(v.get("generatedBy"), None);
        assert_eq!(v["updatedAt"], 0);
        let back: SetupScript = serde_json::from_value(v).unwrap();
        assert_eq!(back, bare);
    }

    /// `RepoScript` serializes with camelCase keys (`autoStart` not `auto_start`),
    /// lowercase mode/category enum values, and omits optional fields when absent.
    #[test]
    fn repo_script_wire_shape() {
        use std::collections::BTreeMap;

        let s = RepoScript {
            name: "dev".to_string(),
            command: "pnpm dev".to_string(),
            mode: RepoScriptMode::Service,
            category: Some(RepoScriptCategory::Dev),
            cwd: Some("frontend".to_string()),
            env: {
                let mut m = BTreeMap::new();
                m.insert("PORT".to_string(), "3000".to_string());
                Some(m)
            },
            auto_start: Some(true),
            extra: BTreeMap::new(),
        };
        let v = serde_json::to_value(&s).unwrap();
        assert_eq!(v["name"], "dev");
        assert_eq!(v["command"], "pnpm dev");
        assert_eq!(v["mode"], "service");
        assert_eq!(v["category"], "dev");
        assert_eq!(v["cwd"], "frontend");
        assert_eq!(v["env"]["PORT"], "3000");
        assert_eq!(v["autoStart"], true);
        let back: RepoScript = serde_json::from_value(v).unwrap();
        assert_eq!(back, s);

        // Optional fields omitted (not null) when absent.
        let bare = RepoScript {
            name: "test".to_string(),
            command: "cargo test".to_string(),
            mode: RepoScriptMode::Command,
            category: None,
            cwd: None,
            env: None,
            auto_start: None,
            extra: BTreeMap::new(),
        };
        let v = serde_json::to_value(&bare).unwrap();
        assert_eq!(v.get("category"), None);
        assert_eq!(v.get("cwd"), None);
        assert_eq!(v.get("env"), None);
        assert_eq!(v.get("autoStart"), None);
        let back: RepoScript = serde_json::from_value(v).unwrap();
        assert_eq!(back, bare);
    }

    /// `RepoConfig` serializes with camelCase keys (`branchPrefix`, `setupScript`, etc.),
    /// omits optional fields when absent, and preserves unknown keys via `extra`.
    #[test]
    fn repo_config_wire_shape() {
        use std::collections::BTreeMap;

        let cfg = RepoConfig {
            branch_prefix: Some("feature/".to_string()),
            setup_script: Some("npm install".to_string()),
            instructions: Some("Use TypeScript strict mode".to_string()),
            run_script: Some("npm run dev".to_string()),
            archive_script: Some("docker compose down".to_string()),
            cache_warm_script: Some("make warm-cache".to_string()),
            scripts: Some(vec![RepoScript {
                name: "build".to_string(),
                command: "npm run build".to_string(),
                mode: RepoScriptMode::Command,
                category: Some(RepoScriptCategory::Build),
                cwd: None,
                env: None,
                auto_start: None,
                extra: BTreeMap::new(),
            }]),
            extra: {
                let mut m = BTreeMap::new();
                m.insert("customKey".to_string(), serde_json::json!("customValue"));
                m
            },
        };
        let v = serde_json::to_value(&cfg).unwrap();
        assert_eq!(v["branchPrefix"], "feature/");
        assert_eq!(v["setupScript"], "npm install");
        assert_eq!(v["instructions"], "Use TypeScript strict mode");
        assert_eq!(v["runScript"], "npm run dev");
        assert_eq!(v["archiveScript"], "docker compose down");
        assert_eq!(v["cacheWarmScript"], "make warm-cache");
        assert_eq!(v["scripts"][0]["name"], "build");
        assert_eq!(v["scripts"][0]["mode"], "command");
        assert_eq!(v["customKey"], "customValue");
        let back: RepoConfig = serde_json::from_value(v).unwrap();
        assert_eq!(back, cfg);

        // Optional fields omitted (not null) when absent; extra preserves unknown keys.
        let bare = RepoConfig::default();
        let v = serde_json::to_value(&bare).unwrap();
        assert_eq!(v.get("branchPrefix"), None);
        assert_eq!(v.get("setupScript"), None);
        assert_eq!(v.get("instructions"), None);
        assert_eq!(v.get("runScript"), None);
        assert_eq!(v.get("archiveScript"), None);
        assert_eq!(v.get("scripts"), None);
        let back: RepoConfig = serde_json::from_value(v).unwrap();
        assert_eq!(back, bare);

        // Unknown keys in JSON are preserved in `extra` on round-trip.
        let json = serde_json::json!({
            "branchPrefix": "bugfix/",
            "unknownField": "some-value",
            "anotherUnknown": 42
        });
        let parsed: RepoConfig = serde_json::from_value(json).unwrap();
        assert_eq!(parsed.branch_prefix.as_deref(), Some("bugfix/"));
        assert_eq!(parsed.extra.get("unknownField").unwrap(), "some-value");
        assert_eq!(parsed.extra.get("anotherUnknown").unwrap(), 42);
        let v = serde_json::to_value(&parsed).unwrap();
        assert_eq!(v["branchPrefix"], "bugfix/");
        assert_eq!(v["unknownField"], "some-value");
        assert_eq!(v["anotherUnknown"], 42);
    }

    /// The retired `cowCloneExclude` key is no longer a typed field: a repo
    /// config file that still holds it keeps the key verbatim in `extra`, so
    /// a read→write round-trip neither drops nor reshapes it.
    #[test]
    fn repo_config_retired_cow_clone_exclude_round_trips_via_extra() {
        let json = serde_json::json!({
            "branchPrefix": "feature/",
            "cowCloneExclude": ["node_modules", "packages/big/cache"],
        });
        let parsed: RepoConfig = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(
            parsed.extra.get("cowCloneExclude"),
            Some(&serde_json::json!(["node_modules", "packages/big/cache"]))
        );
        assert_eq!(serde_json::to_value(&parsed).unwrap(), json);
    }

    /// `WorkspaceAgentInfo` omits the optional `specialist`/`lastActivity`/
    /// `parentAgentId` keys when absent (not `null`) and the additive
    /// `isBackground` flag when `false` (monorepo#3789), while the
    /// non-optional flags stay present; a pre-#3789 payload without the key
    /// deserializes as foreground.
    #[test]
    fn workspace_agent_info_optionals_absent() {
        let agent = WorkspaceAgentInfo {
            id: AgentId::from("agent-2"),
            name: "Plain".to_string(),
            status: AgentStatus::Pending,
            specialist: None,
            last_activity: None,
            is_streaming: false,
            is_responding: false,
            parent_agent_id: None,
            is_background: false,
            notifications_muted: false,
        };
        let v = serde_json::to_value(&agent).unwrap();
        assert!(v.get("specialist").is_none());
        assert!(v.get("lastActivity").is_none());
        assert!(v.get("parentAgentId").is_none());
        assert!(v.get("isBackground").is_none());
        assert!(v.get("notificationsMuted").is_none());
        assert_eq!(v["status"], "pending");
        assert_eq!(v["isStreaming"], false);
        assert_eq!(v["isResponding"], false);
        let back: WorkspaceAgentInfo = serde_json::from_value(v).unwrap();
        assert!(!back.is_background);
        assert!(!back.notifications_muted);
    }

    /// `AgentLite` carries the nested `metadata` object (`isBackground`/
    /// `specialist`/`createdByAgentId`/`taskNoteId`) and the activity flags the
    /// iOS `AgentSession.parseAgent` reads.
    #[test]
    fn agent_lite_metadata_and_activity_wire_shape() {
        let ts = "t1".to_string();
        let session = AgentSession {
            id: AgentId::from("agent-1"),
            workspace_id: WorkspaceId::from("ws-1"),
            parent_agent_id: Some(AgentId::from("agent-parent")),
            name: "Builder".to_string(),
            name_explicitly_set: true,
            specialist: Some("implementor".to_string()),
            status: AgentStatus::Active,
            is_active: true,
            is_background: true,
            metadata: Some(json!({
                DISMISSED_QUESTIONS_MESSAGE_ID_KEY: "msg-q1",
                LAST_SEEN_MESSAGE_ID_KEY: "msg-seen",
                IS_INITIAL_AGENT_KEY: true,
            })),
            notifications_muted: true,
            created_at: "t0".to_string(),
            updated_at: ts.clone(),
            ..Default::default()
        };
        let lite = AgentLite::from_session(
            session,
            0,
            None,
            Some("hi".to_string()),
            None,
            Some("user".to_string()),
            Some("msg-last".to_string()),
        );
        let v = serde_json::to_value(&lite).unwrap();
        assert_eq!(v["metadata"]["specialist"], "implementor");
        // The persisted mute flag is served top-level, always present.
        assert_eq!(v["notificationsMuted"], true);
        // The question-dismissal marker is lifted out of the free-form session
        // metadata into the AgentLite metadata projection.
        assert_eq!(v["metadata"]["dismissedQuestionsMessageId"], "msg-q1");
        // The per-conversation seen marker is lifted the same way.
        assert_eq!(v["metadata"]["lastSeenMessageId"], "msg-seen");
        // The daemon-stamped initial-agent flag is lifted the same way.
        assert_eq!(v["metadata"]["isInitialAgent"], true);
        // The persisted session value is served, not a hard-coded `false`
        // (G-A1/P3-1.2c).
        assert_eq!(v["metadata"]["isBackground"], true);
        assert_eq!(v["metadata"]["createdByAgentId"], "agent-parent");
        assert_eq!(v["isStreaming"], false);
        assert_eq!(v["isProcessing"], false);
        assert_eq!(v["isResponding"], false);
        assert_eq!(v["isWaitingOnTool"], false);
        assert_eq!(v["isWaitingForOtherAgents"], false);
        // `waitingForAgentIds` is always emitted (never null/omitted), defaulting
        // to `[]` when no completion watches are pending (PROTOCOL §5.5/§7.1).
        assert_eq!(v["waitingForAgentIds"], json!([]));
        assert_eq!(v["lastUserMessage"], "hi");
        assert_eq!(v["lastMessageRole"], "user");
        assert_eq!(v["lastMessageId"], "msg-last");
        assert_eq!(v["lastActivity"], "t1");
    }

    /// [`AgentLite::cap_list_previews`] (list-payload cost contract): each
    /// preview string is truncated to [`AGENT_LIST_PREVIEW_BUDGET_BYTES`]
    /// char-boundary safe, an over-budget `lastToolUse` collapses to the
    /// bounded [`cap_json_value`] preview with the small `name` key
    /// surviving, and under-budget values pass through untouched. The
    /// non-preview strings get their own smaller caps: `name` / `model` at
    /// [`AGENT_LIST_NAME_CAP_BYTES`].
    #[test]
    fn agent_lite_cap_list_previews_bounds_preview_fields() {
        let session = AgentSession {
            id: AgentId::from("agent-1"),
            workspace_id: WorkspaceId::from("ws-1"),
            name: "n".repeat(AGENT_LIST_NAME_CAP_BYTES + 1),
            name_explicitly_set: true,
            model: Some("claude-sonnet-4-5-20250929".to_string()),
            status: AgentStatus::Active,
            is_active: true,
            // Multi-byte tail: truncation must land on a char boundary.
            completion_report: Some(format!(
                "{}{}",
                "r".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES - 1),
                "é".repeat(8)
            )),
            created_at: "t0".to_string(),
            updated_at: "t1".to_string(),
            ..Default::default()
        };
        let mut lite = AgentLite::from_session(
            session,
            2,
            Some("a".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES * 4)),
            Some("short user ask".to_string()),
            Some("d".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES + 1)),
            Some("assistant".to_string()),
            Some("msg-1".to_string()),
        );
        lite.last_tool_use = Some(json!({
            "name": "write_file",
            "input": {
                "path": "/tmp/a.txt",
                "content": "x".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES * 8),
            },
        }));
        let long_reason = format!("blocked on {}", "q".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES));
        lite.metadata.attention_request_reason = Some(long_reason.clone());
        lite.node_name = Some("N".repeat(AGENT_LIST_NAME_CAP_BYTES * 2));

        lite.cap_list_previews();

        assert_eq!(
            lite.last_agent_response.as_deref().map(str::len),
            Some(AGENT_LIST_PREVIEW_BUDGET_BYTES)
        );
        // Truncation flags (intent-hq/intent#7250 follow-up): every shortened
        // preview string is flagged, an untouched one is not, and the wire
        // omits an unset flag rather than serving `false`.
        assert!(lite.last_agent_response_truncated);
        assert!(lite.digest_truncated);
        assert!(lite.metadata.completion_report_truncated);
        assert!(lite.metadata.attention_request_reason_truncated);
        assert!(!lite.last_user_message_truncated);
        let reason = lite.metadata.attention_request_reason.as_deref().unwrap();
        assert_eq!(reason.len(), AGENT_LIST_PREVIEW_BUDGET_BYTES);
        assert!(long_reason.starts_with(reason));
        let wire = serde_json::to_value(&lite).unwrap();
        assert_eq!(wire["lastAgentResponseTruncated"], json!(true));
        assert_eq!(wire["digestTruncated"], json!(true));
        assert_eq!(wire["metadata"]["completionReportTruncated"], json!(true));
        assert_eq!(
            wire["metadata"]["attentionRequestReasonTruncated"],
            json!(true)
        );
        assert!(wire.get("lastUserMessageTruncated").is_none());
        // Re-capping an already-capped row keeps the flags (idempotent).
        lite.cap_list_previews();
        assert!(lite.metadata.attention_request_reason_truncated);
        assert!(!lite.last_user_message_truncated);
        assert_eq!(
            lite.digest.as_deref().map(str::len),
            Some(AGENT_LIST_PREVIEW_BUDGET_BYTES)
        );
        // Under-budget values pass through untouched.
        assert_eq!(lite.last_user_message.as_deref(), Some("short user ask"));
        // The non-preview strings land on their own smaller caps; realistic
        // values (a model slug, a short branch) pass through untouched.
        assert_eq!(lite.name.len(), AGENT_LIST_NAME_CAP_BYTES);
        assert_eq!(
            lite.node_name.as_deref().map(str::len),
            Some(AGENT_LIST_NAME_CAP_BYTES)
        );
        assert_eq!(lite.model.as_deref(), Some("claude-sonnet-4-5-20250929"));
        // The multi-byte report truncates on a char boundary at or under the
        // budget (never mid-`é`).
        let report = lite.metadata.completion_report.as_deref().unwrap();
        assert!(report.len() <= AGENT_LIST_PREVIEW_BUDGET_BYTES);
        assert!(report.is_char_boundary(report.len()));
        // The over-budget tool input collapses to the bounded shape with the
        // structural `name` untouched and the §5.5 truncation flags stamped:
        // `inputTruncated: true` plus `inputBytes` naming the original
        // input's serialized size.
        let tool_use = lite.last_tool_use.as_ref().unwrap();
        assert_eq!(tool_use["name"], "write_file");
        assert_eq!(tool_use["inputTruncated"], json!(true));
        let original_input_bytes = slim_body_size(&json!({
            "path": "/tmp/a.txt",
            "content": "x".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES * 8),
        }));
        assert_eq!(tool_use["inputBytes"], json!(original_input_bytes));
        let served = serde_json::to_string(&tool_use["input"]).unwrap();
        assert!(
            served.len() <= AGENT_LIST_PREVIEW_BUDGET_BYTES * 2,
            "capped lastToolUse input stays near the budget, got {} bytes",
            served.len()
        );
    }

    /// [`AgentLite::cap_list_previews`] on an ALREADY-FLAGGED persisted
    /// preview (input was over the write-time 2 KiB budget, so 0098 stored
    /// `inputTruncated`/`inputBytes` alongside a capped input): the list
    /// re-cap tightens `input` to the list budget but keeps the write-time
    /// `inputBytes` — it always names the ORIGINAL block's size — and the
    /// flags stay structural (never subject to budget admission).
    /// An under-budget preview passes through untouched, flags absent.
    #[test]
    fn agent_lite_cap_list_previews_keeps_write_time_truncation_flags() {
        let mk = |tool_use: serde_json::Value| {
            let session = AgentSession {
                id: AgentId::from("agent-1"),
                workspace_id: WorkspaceId::from("ws-1"),
                name: "Builder".to_string(),
                name_explicitly_set: true,
                status: AgentStatus::Active,
                is_active: true,
                created_at: "t0".to_string(),
                updated_at: "t1".to_string(),
                ..Default::default()
            };
            let mut lite = AgentLite::from_session(session, 1, None, None, None, None, None);
            lite.last_tool_use = Some(tool_use);
            lite
        };

        // Write-time-flagged preview: the persisted input (already capped at
        // 2 KiB by 0098) is still over the list budget; the original block
        // was 5000 serialized bytes.
        let mut flagged = mk(json!({
            "name": "write_file",
            "input": { "content": "x".repeat(SLIM_PROJECTION_BUDGET_BYTES - 64) },
            "inputTruncated": true,
            "inputBytes": 5000,
        }));
        flagged.cap_list_previews();
        let tool_use = flagged.last_tool_use.as_ref().unwrap();
        assert_eq!(tool_use["name"], "write_file");
        assert_eq!(tool_use["inputTruncated"], json!(true));
        assert_eq!(
            tool_use["inputBytes"],
            json!(5000),
            "write-time inputBytes (original block size) survives the re-cap"
        );
        let served = serde_json::to_string(&tool_use["input"]).unwrap();
        assert!(
            served.len() <= AGENT_LIST_PREVIEW_BUDGET_BYTES * 2,
            "re-capped input stays near the list budget, got {} bytes",
            served.len()
        );

        // Under-budget preview: untouched, no flags appear.
        let small = json!({ "name": "read_file", "input": { "path": "/tmp/a.txt" } });
        let mut unflagged = mk(small.clone());
        unflagged.cap_list_previews();
        assert_eq!(unflagged.last_tool_use.as_ref(), Some(&small));
    }

    /// The string-field cap counts JSON-SERIALIZED bytes: escaping-heavy
    /// content (control chars expand to `\u00XX`, 6 bytes per char) is
    /// truncated harder so the serialized preview stays at the budget — a
    /// 400-char control-character message must not serialize to 2400 wire
    /// bytes. Plain content is unaffected (escaped size == in-memory size).
    #[test]
    fn agent_lite_cap_list_previews_bounds_serialized_bytes() {
        let session = AgentSession {
            id: AgentId::from("agent-1"),
            workspace_id: WorkspaceId::from("ws-1"),
            name: "Builder".to_string(),
            name_explicitly_set: true,
            status: AgentStatus::Active,
            is_active: true,
            created_at: "t0".to_string(),
            updated_at: "t1".to_string(),
            ..Default::default()
        };
        let mut lite = AgentLite::from_session(
            session,
            1,
            // 400 control chars: 400 in-memory bytes, 2400 serialized.
            Some("\u{1}".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES)),
            // Escaping-free content at exactly the budget passes untouched.
            Some("p".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES)),
            None,
            Some("assistant".to_string()),
            Some("msg-1".to_string()),
        );

        lite.cap_list_previews();

        let response = lite.last_agent_response.as_deref().unwrap();
        let serialized = serde_json::to_string(response).unwrap();
        assert!(
            serialized.len() - 2 <= AGENT_LIST_PREVIEW_BUDGET_BYTES,
            "escaping-heavy preview bounded at the SERIALIZED budget, got {} bytes",
            serialized.len() - 2
        );
        assert!(!response.is_empty(), "content retained, not zeroed");
        assert_eq!(
            lite.last_user_message.as_deref().map(str::len),
            Some(AGENT_LIST_PREVIEW_BUDGET_BYTES),
            "escaping-free content at exactly the budget passes untouched"
        );
    }

    /// Per-agent `CoW` sandboxes are retired (protocol 16): neither a session
    /// nor its `AgentLite` row emits a sandbox field on the wire.
    #[test]
    fn retired_sandbox_fields_are_not_emitted() {
        let session = AgentSession {
            id: AgentId::from("agent-1"),
            workspace_id: WorkspaceId::from("ws-1"),
            name: "Builder".to_string(),
            name_explicitly_set: true,
            status: AgentStatus::Active,
            is_active: true,
            created_at: "t0".to_string(),
            updated_at: "t1".to_string(),
            ..Default::default()
        };
        let wire = serde_json::to_string(&session).unwrap();
        let lite = serde_json::to_string(&AgentLite::from_session(
            session, 0, None, None, None, None, None,
        ))
        .unwrap();
        for text in [&wire, &lite] {
            for key in ["sandboxId", "sandboxPath", "sandboxBranch", "sandbox_path"] {
                assert!(!text.contains(key), "{key} emitted: {text}");
            }
        }
    }

    /// [`fit_agent_list_frame`] (intent-hq/intent#5531): a rows array that
    /// fits [`AGENT_LIST_FRAME_BUDGET_BYTES`] at the default preview cap is
    /// left untouched (`None`); one that overflows — the motivating shape,
    /// hundreds of delegated rows each inside the row contract with every
    /// preview at the cap — is re-capped at successively halved preview
    /// budgets until it fits, the fit reports the applied budget and the
    /// before/after sizes, and rows keep every field (harder truncation,
    /// same shape). The floor bounds the descent: a workspace too large to
    /// fit even at the floor still gets floor-sized previews, never zero.
    #[test]
    fn fit_agent_list_frame_tightens_previews_until_rows_fit() {
        let row = |i: usize| {
            let session = AgentSession {
                id: AgentId::from(format!("agent-{i:0>36}").as_str()),
                workspace_id: WorkspaceId::from("ws-1"),
                parent_agent_id: Some(AgentId::from("agent-parent-0000-0000-0000-000000000000")),
                acp_session_id: Some(format!("acp-{i:0>36}")),
                name: "Delegated worker".to_string(),
                model: Some("claude-sonnet-4-5-20250929".to_string()),
                provider: Some("auggie".to_string()),
                specialist: Some("implementor".to_string()),
                status: AgentStatus::Idle,
                task_note_id: Some(format!("task-{i:0>32}").into()),
                completion_report: Some("r".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES * 2)),
                completion_report_timestamp: Some("2026-09-21T05:00:00.000000000Z".to_string()),
                delegation_depth: Some(1),
                metadata: Some(
                    json!({ "createdByAgentId": "agent-parent-0000-0000-0000-000000000000" }),
                ),
                created_at: "2026-09-21T04:00:00.000000000Z".to_string(),
                updated_at: "2026-09-21T05:00:00.000000000Z".to_string(),
                ..Default::default()
            };
            let mut lite = AgentLite::from_session(
                session,
                40,
                Some("a".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES * 2)),
                Some("u".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES * 2)),
                None,
                Some("assistant".to_string()),
                Some(format!("msg-{i:0>36}")),
            );
            lite.last_tool_use = Some(json!({
                "name": "launch-process",
                "input": { "command": "x".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES * 2) },
            }));
            // Under the default cap, over any tightened one: the frame fit
            // must stamp its truncation flag.
            lite.digest = Some("g".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES * 3 / 4));
            lite.strip_detail_only_fields();
            lite.cap_list_previews();
            lite
        };

        // A small workspace fits at the default cap: untouched.
        let mut few: Vec<AgentLite> = (0..10).map(row).collect();
        let before = serde_json::to_string(&few).unwrap();
        assert_eq!(fit_agent_list_frame(&mut few), None);
        assert_eq!(serde_json::to_string(&few).unwrap(), before);
        assert!(!few[0].digest_truncated, "digest fits the default cap");
        assert!(few[0].last_user_message_truncated);

        // 460 rows at the default cap encode past the frame budget (each row
        // is inside the row budget); the fit tightens until they fit.
        let mut many: Vec<AgentLite> = (0..460).map(row).collect();
        let per_row = serde_json::to_string(&many[0]).unwrap().len();
        assert!(
            per_row <= AGENT_LIST_ROW_BUDGET_BYTES,
            "fixture row {per_row} B"
        );
        let fit = fit_agent_list_frame(&mut many).expect("over budget at the default cap");
        assert!(
            fit.bytes_before > AGENT_LIST_FRAME_BUDGET_BYTES,
            "fixture must overflow at the default cap: {fit:?}"
        );
        assert!(
            fit.bytes_after <= AGENT_LIST_FRAME_BUDGET_BYTES,
            "460 rows fit after the re-cap: {fit:?}"
        );
        assert_eq!(
            serde_json::to_string(&many).unwrap().len(),
            fit.bytes_after,
            "reported size is the serialized rows array"
        );
        assert!(
            fit.preview_budget < AGENT_LIST_PREVIEW_BUDGET_BYTES
                && fit.preview_budget >= AGENT_LIST_PREVIEW_FLOOR_BYTES,
            "tightened budget is between the floor and the default: {fit:?}"
        );
        let served = &many[0];
        assert_eq!(
            served.last_user_message.as_deref().map(str::len),
            Some(fit.preview_budget)
        );
        assert_eq!(
            served.last_agent_response.as_deref().map(str::len),
            Some(fit.preview_budget)
        );
        assert_eq!(
            served.metadata.completion_report.as_deref().map(str::len),
            Some(fit.preview_budget)
        );
        // A preview that passed the default cap unflagged gains its flag when
        // the frame fit shortens it.
        assert_eq!(
            served.digest.as_deref().map(str::len),
            Some(fit.preview_budget)
        );
        assert!(served.digest_truncated);
        assert!(served.last_user_message_truncated);
        let tool_use = served.last_tool_use.as_ref().unwrap();
        assert_eq!(tool_use["name"], "launch-process");
        assert_eq!(tool_use["inputTruncated"], json!(true));
        assert_eq!(
            tool_use["inputBytes"],
            json!(slim_body_size(
                &json!({ "command": "x".repeat(AGENT_LIST_PREVIEW_BUDGET_BYTES * 2) })
            )),
            "inputBytes still names the ORIGINAL input size after the re-cap"
        );

        // Too many rows to fit even at the floor: the descent stops at the
        // floor and reports the residual overflow rather than zeroing previews.
        let mut huge: Vec<AgentLite> = (0..2000).map(row).collect();
        let fit = fit_agent_list_frame(&mut huge).expect("over budget");
        assert_eq!(fit.preview_budget, AGENT_LIST_PREVIEW_FLOOR_BYTES);
        assert!(fit.bytes_after > AGENT_LIST_FRAME_BUDGET_BYTES, "{fit:?}");
        assert_eq!(
            huge[0].last_user_message.as_deref().map(str::len),
            Some(AGENT_LIST_PREVIEW_FLOOR_BYTES)
        );
    }

    /// Presence-sensitive `AgentLite` metadata fields preserve their distinct
    /// wire states: `pendingQuestionsMessageId` is omitted for legacy rows,
    /// emitted with a message id when set, and emitted as `""` when cleared;
    /// `isInitialAgent` is emitted only for the JSON boolean `true`.
    #[test]
    fn agent_lite_presence_sensitive_metadata_wire_shape() {
        let session = |metadata: Option<serde_json::Value>| AgentSession {
            id: AgentId::from("agent-1"),
            workspace_id: WorkspaceId::from("ws-1"),
            name: "Builder".to_string(),
            name_explicitly_set: true,
            status: AgentStatus::Active,
            is_active: true,
            metadata,
            created_at: "t0".to_string(),
            updated_at: "t1".to_string(),
            ..Default::default()
        };
        let project = |metadata: Option<serde_json::Value>| {
            let lite = AgentLite::from_session(session(metadata), 0, None, None, None, None, None);
            serde_json::to_value(&lite).unwrap()
        };

        let legacy = project(Some(json!({})));
        assert!(legacy["metadata"]
            .get("pendingQuestionsMessageId")
            .is_none());
        let set = project(Some(json!({ PENDING_QUESTIONS_MESSAGE_ID_KEY: "msg-q1" })));
        assert_eq!(set["metadata"]["pendingQuestionsMessageId"], "msg-q1");
        let cleared = project(Some(json!({ PENDING_QUESTIONS_MESSAGE_ID_KEY: "" })));
        assert_eq!(cleared["metadata"]["pendingQuestionsMessageId"], "");

        // No metadata at all, key absent, `false`, and non-boolean values all
        // omit the key entirely.
        for metadata in [
            None,
            Some(json!({})),
            Some(json!({ IS_INITIAL_AGENT_KEY: false })),
            Some(json!({ IS_INITIAL_AGENT_KEY: "true" })),
        ] {
            let v = project(metadata.clone());
            assert!(
                v["metadata"].get("isInitialAgent").is_none(),
                "expected isInitialAgent omitted for metadata {metadata:?}: {v}"
            );
        }

        // Only the JSON boolean `true` surfaces the flag.
        let v = project(Some(json!({ IS_INITIAL_AGENT_KEY: true })));
        assert_eq!(v["metadata"]["isInitialAgent"], true);

        for version in [json!(1), json!(3), json!(u32::MAX)] {
            let v = project(Some(json!({ CHIEF_PROMPT_VERSION_KEY: version })));
            assert_eq!(v["metadata"][CHIEF_PROMPT_VERSION_KEY], version);
        }
        for version in [
            json!(null),
            json!(0),
            json!(-1),
            json!(3.0),
            json!(1.5),
            json!("3"),
            json!(true),
            json!({}),
            json!([]),
            json!(u64::MAX),
        ] {
            let v = project(Some(json!({ CHIEF_PROMPT_VERSION_KEY: version })));
            assert!(v["metadata"].get(CHIEF_PROMPT_VERSION_KEY).is_none());
        }
        assert!(legacy["metadata"].get(CHIEF_PROMPT_VERSION_KEY).is_none());
    }

    #[test]
    fn harness_guidance_version_sets_admit_exact_listed_versions() {
        for version in REPOSITORY_GUIDANCE_HARNESS_VERSIONS {
            assert!(harness_supports_repository_guidance(version), "{version}");
        }
        for version in REPOSITORY_MONITOR_GUIDANCE_HARNESS_VERSIONS {
            assert!(
                harness_uses_repository_monitor_guidance(version),
                "{version}"
            );
            assert!(REPOSITORY_GUIDANCE_HARNESS_VERSIONS.contains(version));
        }
        assert!(harness_supports_repository_guidance(
            CURRENT_HARNESS_VERSION
        ));
        assert!(harness_uses_repository_monitor_guidance(
            CURRENT_HARNESS_VERSION
        ));
        let first_monitor = REPOSITORY_MONITOR_GUIDANCE_HARNESS_VERSIONS[0];
        for version in REPOSITORY_GUIDANCE_HARNESS_VERSIONS
            .iter()
            .take_while(|v| **v != first_monitor)
        {
            assert!(
                !harness_uses_repository_monitor_guidance(version),
                "{version}"
            );
        }
    }

    #[test]
    fn harness_guidance_version_sets_reject_unknown_and_malformed_stamps() {
        let after = harness_versions_after_current();
        let malformed = [
            "", "1.0", "2.9", "2.10", "3", "3.0.0", " 3.0", "3.0 ", "v3.0", "03.0", "unknown",
        ];
        for version in after.iter().map(String::as_str).chain(malformed) {
            assert!(
                !harness_supports_repository_guidance(version),
                "{version:?}"
            );
            assert!(
                !harness_uses_repository_monitor_guidance(version),
                "{version:?}"
            );
        }
    }

    #[test]
    fn harness_versions_after_are_next_minor_and_major() {
        let after = |v: &str| harness_versions_after(v).map(|[a, b]| (a, b));
        assert_eq!(after("3.3"), Some(("3.4".into(), "4.0".into())));
        assert_eq!(after("3.9"), Some(("3.10".into(), "4.0".into())));
        assert_eq!(after("12.0"), Some(("12.1".into(), "13.0".into())));
        for malformed in ["", "3", "3.", ".3", "3.3.1", "v3.3", "3.x"] {
            assert_eq!(after(malformed), None, "{malformed:?}");
        }
        assert_eq!(
            harness_versions_after_current(),
            harness_versions_after(NEWEST_HARNESS_VERSION).unwrap()
        );
        for version in harness_versions_after_current() {
            assert!(!REPOSITORY_GUIDANCE_HARNESS_VERSIONS.contains(&version.as_str()));
        }
    }

    /// Versions that already shipped with guidance keep it for life: sessions
    /// stamped with them persist. These literals are history, not the
    /// current version, so a bump only appends to the lists and never
    /// edits this test; dropping an entry fails it.
    #[test]
    fn harness_guidance_never_drops_shipped_versions() {
        for version in ["3.0", "3.1", "3.2", "3.3"] {
            assert!(harness_supports_repository_guidance(version), "{version}");
        }
        for version in ["3.2", "3.3"] {
            assert!(
                harness_uses_repository_monitor_guidance(version),
                "{version}"
            );
        }
        for version in ["3.0", "3.1"] {
            assert!(
                !harness_uses_repository_monitor_guidance(version),
                "{version}"
            );
        }
    }

    #[test]
    fn harness_version_set_const_helpers_compare_exactly() {
        assert!(const_str_eq("3.3", "3.3"));
        assert!(!const_str_eq("3.3", "3.30"));
        assert!(!const_str_eq("3.3", "3.4"));
        let newest: &[&str] = match STAGED_HARNESS_VERSION {
            Some(staged) if NEWEST_HARNESS_VERSION == staged => {
                &["2.9", CURRENT_HARNESS_VERSION, staged]
            }
            Some(staged) => &["2.9", staged, CURRENT_HARNESS_VERSION],
            None => &["2.9", CURRENT_HARNESS_VERSION],
        };
        assert!(ends_with_current(newest));
        assert!(!ends_with_current(&[]));
        assert!(!ends_with_current(&[NEWEST_HARNESS_VERSION, "9.9"]));
        if let Some(staged) = STAGED_HARNESS_VERSION {
            assert!(
                !ends_with_current(&["2.9", staged]),
                "both current and staged must be present"
            );
        }
        assert!(is_suffix_of(&["b", "c"], &["a", "b", "c"]));
        assert!(is_suffix_of(&[], &["a"]));
        assert!(!is_suffix_of(&["a", "b"], &["a", "b", "c"]));
        assert!(!is_suffix_of(&["a", "b", "c", "d"], &["b", "c", "d"][..]));
        for valid in ["3.3", "10.0", "3.10"] {
            assert!(is_major_minor(valid), "{valid}");
        }
        for invalid in ["", "3", "3.", ".3", "3.3.1", "v3.3", "3.x", " 3.3"] {
            assert!(!is_major_minor(invalid), "{invalid:?}");
        }
    }

    #[test]
    fn harness_stamps_preserve_missing_and_saved_versions() {
        for stamp in [
            None,
            Some("1.0"),
            Some("2.9"),
            Some("future-unknown"),
            Some("3.0"),
        ] {
            let mut payload = json!({
                "id":"agent-legacy", "workspaceId":"ws-legacy", "name":"Saved",
                "status":"idle", "createdAt":"t0", "updatedAt":"t0",
                "harnessFeatures":{"peerAgents":false}
            });
            if let Some(stamp) = stamp {
                payload["harnessVersion"] = json!(stamp);
            }
            let session: AgentSession = serde_json::from_value(payload).unwrap();
            let expected = stamp.unwrap_or("1.0");
            assert_eq!(session.harness_version, expected);
            assert_eq!(session.harness_features, Some(json!({"peerAgents":false})));
            let round_trip: AgentSession =
                serde_json::from_value(serde_json::to_value(&session).unwrap()).unwrap();
            assert_eq!(round_trip, session);
            let lite = AgentLite::from_session(session, 0, None, None, None, None, None);
            let mut payload = serde_json::to_value(lite).unwrap();
            if stamp.is_none() {
                payload.as_object_mut().unwrap().remove("harnessVersion");
            }
            let lite: AgentLite = serde_json::from_value(payload).unwrap();
            assert_eq!(lite.harness_version, expected);
            assert_eq!(lite.harness_features, Some(json!({"peerAgents":false})));
        }
    }

    /// `AgentSession` serializes to the camelCase `agent-session.ts` wire shape:
    /// `backendSessionId`/`acpSessionId`/`nameExplicitlySet`/`isActive`/
    /// `systemPrompt`, with absent optionals omitted and a nested message log.
    #[test]
    fn agent_session_camel_case_parity() {
        let session = AgentSession {
            id: AgentId::from("agent-1"),
            workspace_id: WorkspaceId::from("ws-1"),
            backend_session_id: Some(AgentId::from("backend-9")),
            acp_session_id: Some("acp-uuid".to_string()),
            name: "Builder".to_string(),
            name_explicitly_set: true,
            model: Some("opus".to_string()),
            effort_levels: Some(vec!["low".to_string(), "high".to_string()]),
            provider: Some("auggie".to_string()),
            status: AgentStatus::Active,
            is_active: true,
            messages: vec![AgentMessage {
                id: "msg-1".to_string(),
                agent_id: AgentId::from("agent-1"),
                seq: 0,
                role: "user".to_string(),
                content: json!([{ "type": "text", "text": "hi" }]),
                metadata: None,
                app_message_id: None,
                author: None,
                created_at: "t0".to_string(),
            }],
            created_at: "t0".to_string(),
            updated_at: "t1".to_string(),
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_value(&session).unwrap(),
            json!({
                "id": "agent-1",
                "workspaceId": "ws-1",
                "backendSessionId": "backend-9",
                "acpSessionId": "acp-uuid",
                "name": "Builder",
                "nameExplicitlySet": true,
                "model": "opus",
                "effortLevels": ["low", "high"],
                "provider": "auggie",
                "status": "active",
                "isActive": true,
                "messages": [{
                    "id": "msg-1",
                    "agentId": "agent-1",
                    "seq": 0,
                    "role": "user",
                    "contentBlocks": [{ "type": "text", "text": "hi" }],
                    "timestamp": "t0"
                }],
                "notificationsMuted": false,
                "harnessVersion": CURRENT_HARNESS_VERSION,
                "createdAt": "t0",
                "updatedAt": "t1"
            })
        );
        let back: AgentSession =
            serde_json::from_value(serde_json::to_value(&session).unwrap()).unwrap();
        assert_eq!(back, session);
    }

    /// `AgentMessage` serializes its block array and timestamp under the TS wire
    /// names `contentBlocks`/`timestamp` (`agent-message.ts`) — never `content`/
    /// `createdAt` — so the iOS conversation view renders populated bubbles.
    #[test]
    fn agent_message_content_blocks_timestamp_wire_parity() {
        let message = AgentMessage {
            id: "msg-1".to_string(),
            agent_id: AgentId::from("agent-1"),
            seq: 0,
            role: "user".to_string(),
            content: json!([{ "type": "text", "text": "hi" }]),
            metadata: None,
            app_message_id: None,
            author: None,
            created_at: "t0".to_string(),
        };
        let value = serde_json::to_value(&message).unwrap();
        assert_eq!(
            value,
            json!({
                "id": "msg-1",
                "agentId": "agent-1",
                "seq": 0,
                "role": "user",
                "contentBlocks": [{ "type": "text", "text": "hi" }],
                "timestamp": "t0"
            })
        );
        let obj = value.as_object().unwrap();
        assert!(obj.contains_key("contentBlocks"));
        assert!(obj.contains_key("timestamp"));
        assert!(!obj.contains_key("content"));
        assert!(!obj.contains_key("createdAt"));
        // Absent client id stays off the wire (backward compatible).
        assert!(!obj.contains_key("appMessageId"));
        let back: AgentMessage = serde_json::from_value(value).unwrap();
        assert_eq!(back, message);
    }

    /// `appMessageId` (PROTOCOL §5.5): the client-minted `userAppMessageId`
    /// serializes under the TS wire name `appMessageId` when present, and
    /// [`lift_app_message_id`] extracts it from a persisted row `metadata`
    /// payload (object with a non-empty string) only.
    #[test]
    fn agent_message_app_message_id_wire_parity_and_lift() {
        let message = AgentMessage {
            id: "msg-1".to_string(),
            agent_id: AgentId::from("agent-1"),
            seq: 0,
            role: "user".to_string(),
            content: json!([{ "type": "text", "text": "hi" }]),
            metadata: Some(json!({ "userAppMessageId": "app-msg-1" })),
            app_message_id: Some("app-msg-1".to_string()),
            author: None,
            created_at: "t0".to_string(),
        };
        let value = serde_json::to_value(&message).unwrap();
        assert_eq!(value["appMessageId"], json!("app-msg-1"));
        let back: AgentMessage = serde_json::from_value(value).unwrap();
        assert_eq!(back, message);

        assert_eq!(
            lift_app_message_id(Some(&json!({ "userAppMessageId": "app-msg-1" }))),
            Some("app-msg-1".to_string())
        );
        assert_eq!(lift_app_message_id(None), None);
        assert_eq!(lift_app_message_id(Some(&json!({ "other": 1 }))), None);
        assert_eq!(
            lift_app_message_id(Some(&json!({ "userAppMessageId": "" }))),
            None
        );
        assert_eq!(
            lift_app_message_id(Some(&json!({ "userAppMessageId": "   " }))),
            None
        );
        assert_eq!(
            lift_app_message_id(Some(&json!({ "userAppMessageId": " padded " }))),
            Some("padded".to_string())
        );
        assert_eq!(
            lift_app_message_id(Some(&json!({ "userAppMessageId": 42 }))),
            None
        );
    }

    #[test]
    fn workspace_create_initial_agent_parses_full_payload() {
        // PROTOCOL §5.1: `initialAgent` mirrors the agent.create payload so the
        // daemon can own initial-agent orchestration inside workspace.create.
        let input: WorkspaceCreate = serde_json::from_value(json!({
            "title": "WS",
            "initialAgent": {
                "prompt": "fix the auth flow",
                "name": "Auth fixer",
                "model": "opus",
                "reasoningEffort": "high",
                "specialist": "implementor",
                "provider": "auggie",
                "behaviorPrompt": "be terse",
                "agentType": "task-loop",
                "contextReferences": [{ "path": "src/auth.ts" }],
                "imageBlocks": [{ "type": "image", "data": "abc" }],
                "metadata": { "initialMessage": "fix the auth flow" }
            }
        }))
        .unwrap();
        let agent = input.initial_agent.expect("initialAgent");
        assert_eq!(agent.prompt.as_deref(), Some("fix the auth flow"));
        assert_eq!(agent.name.as_deref(), Some("Auth fixer"));
        assert_eq!(agent.model.as_deref(), Some("opus"));
        assert_eq!(agent.reasoning_effort.as_deref(), Some("high"));
        assert_eq!(agent.specialist.as_deref(), Some("implementor"));
        assert_eq!(agent.provider.as_deref(), Some("auggie"));
        assert_eq!(agent.behavior_prompt.as_deref(), Some("be terse"));
        assert_eq!(agent.agent_type.as_deref(), Some("task-loop"));
        assert_eq!(
            agent.context_references,
            Some(json!([{ "path": "src/auth.ts" }]))
        );
        assert_eq!(
            agent.image_blocks,
            Some(json!([{ "type": "image", "data": "abc" }]))
        );
        assert_eq!(
            agent.metadata,
            Some(json!({ "initialMessage": "fix the auth flow" }))
        );

        // Absent sub-fields stay None (all optional, `default` container).
        let bare: WorkspaceCreate =
            serde_json::from_value(json!({ "initialAgent": { "prompt": "p" } })).unwrap();
        let bare = bare.initial_agent.expect("initialAgent");
        assert_eq!(bare.prompt.as_deref(), Some("p"));
        assert!(bare.specialist.is_none());
        assert!(bare.reasoning_effort.is_none());
        assert!(bare.metadata.is_none());
    }

    #[test]
    fn workspace_create_initial_agent_effort_preserves_explicit_clear() {
        for effort in [
            None,
            Some(json!(null)),
            Some(json!("")),
            Some(json!(" \t ")),
        ] {
            let mut initial_agent = json!({});
            if let Some(value) = &effort {
                initial_agent["reasoningEffort"] = value.clone();
            }
            let input: WorkspaceCreate =
                serde_json::from_value(json!({ "initialAgent": initial_agent })).unwrap();
            assert_eq!(
                input.initial_agent.unwrap().reasoning_effort.as_deref(),
                effort.as_ref().and_then(serde_json::Value::as_str)
            );
        }
    }

    #[test]
    fn workspace_create_skip_isolation_accepts_both_wire_names() {
        // PROTOCOL §5.1: `skipIsolation` is canonical; `skipWorktree` is the
        // deprecated pre-CoW alias. Either set ⇒ direct mode.
        let new_name: WorkspaceCreate =
            serde_json::from_value(json!({ "skipIsolation": true })).unwrap();
        assert_eq!(new_name.skip_isolation, Some(true));

        let old_name: WorkspaceCreate =
            serde_json::from_value(json!({ "skipWorktree": true })).unwrap();
        assert_eq!(old_name.skip_isolation, Some(true));

        let absent: WorkspaceCreate = serde_json::from_value(json!({})).unwrap();
        assert_eq!(absent.skip_isolation, None);
    }

    #[test]
    fn workspace_update_skip_isolation_accepts_new_wire_name() {
        // PROTOCOL §5.1: `skipIsolation` is the canonical `workspace.update`
        // param, mirroring the create-side rename.
        let update: WorkspaceUpdate =
            serde_json::from_value(json!({ "skipIsolation": true })).unwrap();
        assert_eq!(update.skip_isolation, Some(true));

        // Serialization (the `workspace:updated { changes }` delta) emits the
        // canonical name and omits the field when absent.
        let v = serde_json::to_value(&update).unwrap();
        assert_eq!(v["skipIsolation"], json!(true));
        assert!(v.get("skipWorktree").is_none());

        let absent: WorkspaceUpdate = serde_json::from_value(json!({})).unwrap();
        assert_eq!(absent.skip_isolation, None);
        let v = serde_json::to_value(&absent).unwrap();
        assert!(v.get("skipIsolation").is_none());
    }

    #[test]
    fn workspace_update_skip_isolation_accepts_deprecated_alias() {
        // The deprecated pre-CoW `skipWorktree` alias still deserializes into
        // the canonical field (either set ⇒ same skip behavior).
        let update: WorkspaceUpdate =
            serde_json::from_value(json!({ "skipWorktree": false })).unwrap();
        assert_eq!(update.skip_isolation, Some(false));
    }

    #[test]
    fn note_create_result_decodes_legacy_bare_note_idempotency_record() {
        // `note.create` idempotency records persisted before the conversion
        // fields existed contain a serialized bare `Note` — a replayed key
        // must decode it as a zeroed conversion outcome, not fail.
        let note_json = json!({
            "id": "n-1",
            "workspaceId": "ws-1",
            "title": "T",
            "content": "c",
            "contentType": "markdown",
            "tags": [],
            "isPinned": false,
            "isArchived": false,
            "isDefault": false,
            "parentId": null,
            "visibility": "workspace",
            "createdAt": "2026-01-01T00:00:00Z",
            "rev": 0,
            "updatedAt": "2026-01-01T00:00:00Z"
        });
        let legacy: NoteCreateResult = serde_json::from_value(note_json.clone()).unwrap();
        assert_eq!(legacy.note.id.0, "n-1");
        assert_eq!(legacy.converted_count, 0);
        assert!(legacy.created_task_note_ids.is_empty());
        assert!(legacy.created_tasks.is_empty());
        assert!(legacy.warnings.is_empty());

        // The current shape round-trips (serialize → deserialize → equal).
        let current = NoteCreateResult {
            note: legacy.note.clone(),
            converted_count: 2,
            created_task_note_ids: vec!["t-1".into(), "t-2".into()],
            created_tasks: vec![CreatedTaskEntry {
                key: Some("k".into()),
                title: "Child".into(),
                note_id: "t-1".into(),
            }],
            warnings: vec!["w".into()],
        };
        let back: NoteCreateResult =
            serde_json::from_value(serde_json::to_value(&current).unwrap()).unwrap();
        assert_eq!(back, current);

        // An enveloped record missing the conversion fields (older-daemon
        // response shape) also decodes with defaults.
        let sparse: NoteCreateResult =
            serde_json::from_value(json!({ "note": note_json })).unwrap();
        assert_eq!(sparse.note.id.0, "n-1");
        assert_eq!(sparse.converted_count, 0);
        assert!(sparse.warnings.is_empty());
    }
}
