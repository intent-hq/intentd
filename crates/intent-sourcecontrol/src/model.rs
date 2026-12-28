//! Host-agnostic data models for the forge API (§7.2).
//!
//! Timestamps are kept as RFC-3339 strings (parity with the TS ground truth,
//! which passes ISO strings straight through) rather than a datetime type, so
//! the crate stays free of a chrono/time coupling. Field names serialize as
//! `camelCase` to match the existing FE wire shapes.

use serde::{Deserialize, Serialize};

/// Case-insensitive repository identity; defined in `intent-core` so every
/// slug-holding crate shares one type, re-exported here at its historical path.
pub use intent_core::RepoRef;

/// Repository metadata (parity with the FE `GithubRepo`). Backs the
/// `github.repos.list/search/get` browse surface. `url` carries GitHub's
/// `html_url`; absent optionals are omitted from the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Repo {
    /// Validated owning-namespace image for explicitly negotiated checkout output.
    /// This metadata must not extend the unrelated legacy repository browse wire.
    #[serde(skip)]
    pub owner_avatar_url: Option<String>,
    pub owner: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

/// Kind of account a new repository can be created under.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RepoOwnerKind {
    User,
    Organization,
}

/// An account a new repository can be created under (`github.repos.owners`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoOwner {
    pub login: String,
    pub kind: RepoOwnerKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
}

/// A repository to create (`github.repos.create`). The provider always
/// initializes it with one README commit so it has its default branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewRepo {
    pub owner: String,
    pub name: String,
    pub private: bool,
    pub description: Option<String>,
}

/// A remote branch (`GET /repos/{owner}/{name}/branches` item).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Branch {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commit_sha: Option<String>,
    #[serde(default)]
    pub protected: bool,
}

/// Pagination input for the forge list reads (§5.5 uniform pagination).
///
/// `limit` is the server-clamped page size (`1..=200`; the default is applied by
/// the services layer). `cursor` is an **engine-native** continuation token — a
/// REST page number (`"2"`) or a GraphQL end-cursor — not the opaque base64
/// `nextToken` exposed on the wire; the services layer wraps/unwraps that.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PageParams {
    pub limit: u8,
    pub cursor: Option<String>,
}

impl PageParams {
    /// A first-page request of `limit` items (no continuation cursor).
    #[must_use]
    pub fn first(limit: u8) -> Self {
        Self {
            limit,
            cursor: None,
        }
    }
}

/// A page of forge items plus the engine-native cursor for the next page
/// (`None` on the last page). The services layer projects `items` onto the wire
/// DTOs and wraps `next_cursor` into the opaque base64 `nextToken`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
}

/// Normalized pull/merge/change-request state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PrState {
    Open,
    Closed,
    Merged,
}

/// Merge strategy requested for a pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MergeMethod {
    Merge,
    Squash,
    Rebase,
}

/// Verdict carried by a submitted review. Wire values are kebab-case
/// (`approve` / `request-changes` / `comment`, §5.18 `Review`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReviewVerdict {
    Approve,
    RequestChanges,
    Comment,
}

/// The forge's authoritative review-requirement verdict for a pull request
/// (GitHub GraphQL `reviewDecision`). `None` at the trait level means the
/// forge reports no review requirement (unprotected base) or the host does
/// not support the signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewDecision {
    Approved,
    ChangesRequested,
    ReviewRequired,
}

/// Normalized CI check-run state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckState {
    Pending,
    Success,
    Failure,
    Neutral,
    Cancelled,
    /// The check was skipped without running (GitHub conclusion / GitLab job
    /// status `skipped`). Distinct from [`CheckState::Neutral`], which ran.
    Skipped,
}

/// A pull/merge/change request, normalized across hosts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PullRequest {
    pub number: u64,
    pub url: String,
    pub title: String,
    pub body: Option<String>,
    pub state: PrState,
    pub draft: bool,
    pub source_branch: String,
    pub target_branch: String,
    pub author: String,
    pub mergeable: Option<bool>,
    /// Raw forge mergeability state (e.g. GitHub `mergeable_state`:
    /// `clean`/`dirty`/`blocked`/`unstable`/`behind`/`unknown`). Powers the
    /// `pr.status` summary parity; `None` when the forge does not expose it.
    pub mergeable_state: Option<String>,
    /// SHA of the head commit (race protection; default `pr.listCheckRuns` ref).
    pub head_sha: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// Input for opening a pull request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NewPullRequest {
    pub title: String,
    pub body: Option<String>,
    pub source_branch: String,
    pub target_branch: String,
    #[serde(default)]
    pub draft: bool,
}

/// Partial update applied to a pull request.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrPatch {
    pub title: Option<String>,
    pub body: Option<String>,
    pub target_branch: Option<String>,
    pub draft: Option<bool>,
    pub state: Option<PrState>,
}

/// Involvement of the authenticated user (`@me`) for PR search. Parity with the
/// FE `searchGitHubPullRequests` `filter` values; the FE `all` filter carries no
/// involvement constraint and maps to `None`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PrInvolvement {
    /// `author:@me`.
    Created,
    /// `assignee:@me`.
    Assigned,
    /// `review-requested:@me`.
    ReviewRequested,
    /// `involves:@me`.
    Involves,
}

/// Filter for listing pull requests.
///
/// When `involvement`, `search`, or `extra_repos` is set, listing routes
/// through `GET /search/issues` (`is:pr repo:o/r [repo:o2/r2 …] is:<state>
/// [<filter>:@me] [<text>]`) so callers can express
/// author/assignee/review-requested/involves @me, free text, and a multi-repo
/// scope; otherwise the plain `GET /repos/{o}/{r}/pulls` path is used with
/// client-side `author` filtering.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrQuery {
    pub state: Option<PrState>,
    pub base: Option<String>,
    pub head: Option<String>,
    pub author: Option<String>,
    pub involvement: Option<PrInvolvement>,
    /// Free-text search term appended to the `/search/issues` query; a
    /// non-blank value routes the listing through `/search/issues` even
    /// without `involvement`. Blank/absent leaves listing behavior unchanged.
    pub search: Option<String>,
    /// Additional repositories searched alongside the addressed repo in ONE
    /// `/search/issues` request (a `repo:` qualifier each); GitHub blends and
    /// orders the hits natively. Non-empty routes the listing through search
    /// even with a blank `search`; empty leaves listing behavior unchanged.
    #[serde(default)]
    pub extra_repos: Vec<RepoRef>,
    pub limit: Option<u8>,
    /// Engine-native continuation cursor (a REST page number); `None` is the
    /// first page. The opaque wire `nextToken` is owned by the services layer.
    pub cursor: Option<String>,
}

/// Options carried by a merge request.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeOptions {
    pub commit_title: Option<String>,
    pub commit_message: Option<String>,
}

/// Outcome of a merge operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeOutcome {
    pub merged: bool,
    pub message: String,
    pub sha: Option<String>,
}

/// Mergeability detail for a pull request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Mergeability {
    pub mergeable: Option<bool>,
    pub conflicts: bool,
    pub required_checks_passed: bool,
}

/// A submitted review on a pull request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Review {
    pub author: String,
    pub verdict: ReviewVerdict,
    pub body: Option<String>,
    pub submitted_at: String,
    /// The forge's review identity (GitHub REST `id` / GraphQL
    /// `databaseId`), when reported. Distinguishes two reviews by the same
    /// author with the same verdict.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// The commit the review was submitted against (GitHub `commit_id` /
    /// GraphQL `commit.oid`); `None` when the host does not report it
    /// (GitLab approvals).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_sha: Option<String>,
}

/// One changed PR file; absent patches include binary or forge-omitted diffs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PullRequestFile {
    pub filename: String,
    #[serde(alias = "previous_filename")]
    pub previous_filename: Option<String>,
    pub status: String,
    pub additions: u64,
    pub deletions: u64,
    pub changes: u64,
    pub patch: Option<String>,
    #[serde(alias = "blob_url")]
    pub url: Option<String>,
}

/// A bounded changed-file page with an explicit forge-limit signal.
#[derive(Debug, Clone)]
pub struct PullRequestFilesPage {
    pub items: Vec<PullRequestFile>,
    pub next_cursor: Option<String>,
    pub truncated: bool,
}

/// A review detail row preserving dismissed/pending states and stable identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PullRequestReview {
    pub id: u64,
    pub author: String,
    pub state: String,
    pub body: Option<String>,
    pub submitted_at: Option<String>,
    pub url: Option<String>,
}

/// A conversation (issue/PR) comment, optionally line-anchored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Comment {
    pub id: String,
    pub author: String,
    pub body: String,
    pub path: Option<String>,
    pub line: Option<u64>,
    pub created_at: String,
    /// Forge web URL of the comment (GitHub `html_url`); `None` when the host
    /// does not surface one. Powers the `pr.postComment` `htmlUrl` reply.
    pub url: Option<String>,
}

/// Where a review comment is anchored in the diff.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommentAnchor {
    pub path: String,
    pub line: u64,
    pub side: Option<String>,
}

/// A line-anchored review comment (REST `pulls/{n}/comments`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewComment {
    pub id: u64,
    pub body: String,
    pub path: String,
    pub line: Option<u64>,
    pub author: String,
    pub created_at: String,
    pub updated_at: String,
    pub in_reply_to_id: Option<u64>,
    pub url: String,
}

/// A single comment within a review thread (GraphQL).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewThreadComment {
    pub id: String,
    pub body: String,
    pub author: String,
    pub path: String,
    pub line: Option<u64>,
    pub created_at: String,
}

/// A review thread with its resolution state (GraphQL).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewThread {
    pub id: String,
    pub is_resolved: bool,
    pub comments: Vec<ReviewThreadComment>,
}

/// One complete conversation from the provider's discussion collection.
/// Standalone notes and non-resolvable threads are not readiness blockers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewDiscussion {
    pub id: String,
    pub individual_note: bool,
    pub notes: Vec<DiscussionNote>,
}

/// Canonical note identity and optional diff anchor, without inventing resolution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionNote {
    pub id: String,
    pub in_reply_to_id: Option<String>,
    pub author: String,
    pub body: String,
    pub created_at: String,
    pub path: Option<String>,
    pub line: Option<u64>,
    /// Diff-position provenance, not an attestation of the current MR head.
    pub position_head_sha: Option<String>,
    pub url: Option<String>,
    pub resolvable: bool,
    pub resolved: Option<bool>,
}

/// A CI check-run for a git ref.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckRun {
    pub name: String,
    pub state: CheckState,
    pub url: Option<String>,
    /// When the run started (REST `started_at`, RFC 3339), used only to pick
    /// the live run among same-name twins on a head (see
    /// [`RollupCheck::started_at`]). Daemon-internal: never serialized, so
    /// the documented `CheckRun` wire shape is unchanged.
    #[serde(skip)]
    pub started_at: Option<String>,
}

/// An issue (PRs excluded; gated by capabilities).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Issue {
    pub number: u64,
    pub title: String,
    pub body: Option<String>,
    pub state: String,
    pub url: String,
    pub author: String,
    pub created_at: String,
    pub updated_at: String,
}

/// Exact authenticated-user filters supported by GitLab issue listing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum IssueInvolvement {
    Created,
    Assigned,
}

/// Filter for listing issues.
///
/// When `search` or `extra_repos` is set, listing routes through
/// `GET /search/issues` (`is:issue repo:o/r [repo:o2/r2 …] [state:<state>]
/// <text>`) so callers can express free text and a multi-repo scope;
/// otherwise the plain `GET /repos/{o}/{r}/issues` listing is used.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueQuery {
    pub state: Option<String>,
    pub labels: Option<String>,
    /// Free-text search term; a non-blank value routes the listing through
    /// `/search/issues`. Blank/absent leaves listing behavior unchanged.
    pub search: Option<String>,
    /// Additional repositories searched alongside the addressed repo in ONE
    /// `/search/issues` request (a `repo:` qualifier each); GitHub blends and
    /// orders the hits natively. Non-empty routes the listing through search
    /// even with a blank `search`; empty leaves listing behavior unchanged.
    #[serde(default)]
    pub extra_repos: Vec<RepoRef>,
    pub limit: Option<u8>,
    /// Engine-native continuation cursor (a REST page number); `None` is the
    /// first page. The opaque wire `nextToken` is owned by the services layer.
    pub cursor: Option<String>,
}

/// Authenticated GitHub identity (`GET /user`). Only non-sensitive identity
/// fields are surfaced — the credential/token is never included. `avatarUrl` /
/// `htmlUrl` mirror GitHub's `avatar_url` / `html_url`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserIdentity {
    pub login: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub html_url: Option<String>,
}

/// Auth / connectivity probe result (`settings`/`doctor`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthStatus {
    pub authenticated: bool,
    pub login: Option<String>,
    pub scopes: Vec<String>,
}

/// Conservative headroom for the resources used by PR reads, from the host's probe
/// ([`crate::SourceControl::rate_limit_status`]); every field is `None`
/// when the host lacks the signal.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RateLimitStatus {
    /// When the quota window resets, as a unix timestamp (seconds).
    pub reset_at: Option<u64>,
    /// Requests left in the current window.
    pub remaining: Option<u64>,
    /// The window's full request quota.
    pub limit: Option<u64>,
}

/// Capabilities a concrete host may or may not support (FE gates UI on these).
// One bool per independent capability; the flat shape IS the wire contract.
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScCapabilities {
    pub draft_prs: bool,
    pub squash_merge: bool,
    pub rebase_merge: bool,
    pub review_required_changes: bool,
    pub check_runs: bool,
    pub issues: bool,
}

/// One entry of the forge's status-check rollup for a pull request, carrying
/// the per-check "is this required to merge?" flag GitHub only exposes through
/// GraphQL (`statusCheckRollup.contexts` → `isRequired(pullRequestNumber:)`).
/// Both check-runs and legacy commit statuses collapse onto this shape;
/// [`RollupCheck::kind`] tells them apart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RollupCheck {
    pub name: String,
    /// Which kind of rollup node this is. A legacy commit status posted under
    /// a check run's name is independent evidence, not another attempt of
    /// that run: GitHub requires both to pass when their shared name is
    /// required.
    #[serde(default)]
    pub kind: RollupCheckKind,
    pub state: CheckState,
    /// Whether the host reports this check as required for merging. `false`
    /// when the host says so *and* when the signal is unavailable — callers
    /// that need the distinction consult [`MergeRequirementSignals`].
    pub is_required: bool,
    pub url: Option<String>,
    /// When the check-run started (GraphQL `CheckRun.startedAt`, RFC 3339).
    /// `None` for legacy commit statuses and hosts that do not report it.
    /// A head that carries several runs of the same check (a re-run, or a
    /// `concurrency`-cancelled duplicate beside the live run) is resolved
    /// onto the latest start, matching how the host reports the required
    /// check's state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
}

/// The kind of node a [`RollupCheck`] was mapped from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RollupCheckKind {
    /// A check run (GraphQL `CheckRun`, REST `/check-runs`).
    #[default]
    CheckRun,
    /// A legacy commit status (GraphQL `StatusContext`, REST `/statuses`).
    StatusContext,
}

/// Merge-relevant branch rules for a pull request's base branch (GitHub
/// `GET /repos/{owner}/{repo}/rules/branches/{branch}`). Every field is
/// optional/empty when the host does not report that rule; an unreadable rules
/// endpoint yields no [`BranchRules`] at all rather than an error.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchRules {
    /// Approvals the base branch requires before merging.
    pub required_approving_review_count: Option<u32>,
    /// Whether every review thread must be resolved before merging.
    pub required_conversation_resolution: Option<bool>,
    /// Names of the status checks the base branch requires.
    pub required_status_checks: Vec<String>,
}

/// One open pull request and the paths it changes, as listed by
/// [`crate::SourceControl::open_pr_files`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenPrFiles {
    pub number: u64,
    pub title: String,
    pub url: String,
    pub base_branch: String,
    /// Up to the host's per-PR read limit, in host order.
    pub files: Vec<String>,
    /// False when the PR changes more files than were read.
    pub files_complete: bool,
    /// Whether the host reports the PR queued in its merge queue (GitHub
    /// GraphQL `isInMergeQueue`). `None` when the host does not report it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_in_merge_queue: Option<bool>,
    /// 1-based place in the merge queue (`mergeQueueEntry.position`) while
    /// queued. `None` when not queued or not reported by the host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_queue_position: Option<u32>,
}

/// One bounded page of a repository's open pull requests with their files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenPrFilesListing {
    /// Most recently updated first.
    pub prs: Vec<OpenPrFiles>,
    /// False when the repository has more open PRs than were read.
    pub complete: bool,
}

/// The PR's latest merge-queue removal event (GitHub GraphQL
/// `RemovedFromMergeQueueEvent` timeline item): when the queue ejected the PR
/// and why. Monotonic — a new ejection produces a new event with a later
/// `at`; the host never retracts one. This is the raw event: GitHub also
/// records one (reason `merged`) when the queue *lands* the PR, so consumers
/// project it through intent-services' `MergeQueueEjection::from_removal`,
/// which drops merge removals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeQueueRemoval {
    /// When the removal happened (`createdAt`, RFC 3339).
    pub at: String,
    /// The host's removal reason (e.g. `failed_checks`); `None` when the
    /// host does not report one.
    pub reason: Option<String>,
}

/// The PR's place in the host's merge queue (GitHub GraphQL
/// `PullRequest.mergeQueueEntry`), reported only while the PR is queued.
/// Informational: consumers display it but never diff it, so queue movement
/// alone is not a PR change. Every key but `position` is presence-detected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeQueueEntry {
    /// 1-based place in the queue; `1` is next to merge.
    pub position: u32,
    /// Entries currently in the queue, this one included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_size: Option<u32>,
    /// The host's raw entry state word, lowercased (GitHub: `queued`,
    /// `awaiting_checks`, `mergeable`, `unmergeable`, `locked`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// When the PR entered the queue (RFC 3339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enqueued_at: Option<String>,
    /// The host's estimate, in whole seconds, of how long until this entry
    /// merges, as reported. GitHub recomputes it on queue events rather than
    /// counting it down, so it is a duration estimate, not a deadline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_time_to_merge: Option<u64>,
    /// The first failed check on the entry's merge-group commit (GitHub
    /// GraphQL `MergeQueueEntry.headCommit`), when one has failed. GitHub
    /// marks an entry whose merge-group CI failed `unmergeable` before it
    /// ejects it, so this tells a CI failure from a conflict.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_check: Option<Box<MergeGroupFailedCheck>>,
}

/// A check on a merge-queue entry's merge-group commit that ended in a
/// failing conclusion. When several failed, this is the one that finished
/// first: a fail-fast job cancels the rest after it, and a gate job fails
/// last.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeGroupFailedCheck {
    /// Check-run name, or the status context.
    pub name: String,
    /// The conclusion, lowercased (GitHub: `failure`, `timed_out`,
    /// `cancelled`, `startup_failure`, `action_required`; a status context's
    /// `failure` / `error`).
    pub conclusion: String,
    /// The check's details link (a GitHub Actions job URL).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// Per-PR merge-requirement signals a host can report beyond the plain
/// [`PullRequest`] snapshot. Hosts without the signals return
/// [`crate::Error::Unsupported`]; individual fields degrade to `None`/empty
/// when a sub-read is unavailable rather than failing the whole probe.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeRequirementSignals {
    /// Raw forge merge-state status (GitHub GraphQL `mergeStateStatus`:
    /// `CLEAN`/`BLOCKED`/`BEHIND`/`DIRTY`/`UNSTABLE`/`DRAFT`/`HAS_HOOKS`/
    /// `UNKNOWN`). Finer-grained than REST `mergeable_state`.
    pub merge_state_status: Option<String>,
    /// The forge's authoritative review verdict, same value the standalone
    /// [`crate::SourceControl::review_decision`] read returns.
    pub review_decision: Option<ReviewDecision>,
    /// The PR head's status-check rollup, with per-check `isRequired`.
    pub checks: Vec<RollupCheck>,
    /// Whether the rollup's `isRequired` flags are trustworthy — `false` when
    /// the host did not report the rollup at all.
    pub checks_known: bool,
    /// Internal observation identity, when the host supplies one. The service
    /// must not combine these checks with a PR read for a different head.
    /// This is adapter bookkeeping, not an addition to the public wire payload.
    #[serde(skip)]
    pub checks_head_sha: Option<String>,
    /// When the PR head commit was committed (GitHub GraphQL
    /// `Commit.committedDate`, RFC 3339) — the clock anchor for flagging a
    /// head on which CI never started. The host exposes no push time, so the
    /// commit time is the closest available evidence. `None` when the host
    /// does not report it (GitLab, REST-only reads).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_committed_at: Option<String>,
    /// Base-branch rules, or `None` when they are unreadable (missing scope,
    /// unsupported endpoint) — a degraded but non-fatal probe. Quota
    /// exhaustion on that read is never folded into `None`; it fails the
    /// probe with [`crate::Error::RateLimited`].
    pub branch_rules: Option<BranchRules>,
    /// Whether the PR is currently queued in the host's merge queue (GitHub
    /// GraphQL `isInMergeQueue`). `None` when the host does not report it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_in_merge_queue: Option<bool>,
    /// The PR's latest merge-queue removal event. `None` when the host does
    /// not report it (no merge-queue support) or the PR was never ejected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_queue_removal: Option<MergeQueueRemoval>,
    /// The PR's place in the merge queue while it is queued. `None` when
    /// the PR is not queued or the host does not report it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_queue_entry: Option<MergeQueueEntry>,
}

/// Tallies of a pull request's inline review threads: the total number of
/// review comments across every thread (replies included) and the number of
/// unresolved threads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewThreadTally {
    pub review_comment_count: i64,
    pub unresolved: i64,
}

/// Everything the PR monitor's per-poll snapshot needs about one pull
/// request, read by [`crate::SourceControl::pr_observation`] in ONE forge
/// round trip where the host can fold it (GitHub GraphQL): the
/// [`PullRequest`] itself, the merge-requirement signals, the submitted
/// reviews, the review-thread tally, and the conversation-comment count.
///
/// The bounded windows degrade to `None` rather than truncating silently:
/// `reviews` is `None` when the PR has more reviews than one window carries,
/// `threads` when it has more review threads — callers then take the paged
/// per-signal reads for that piece only. `signals.branch_rules` is `None`
/// unless the host folded the base branch's rules in; callers read them via
/// [`crate::SourceControl::branch_rules`] when they need them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrObservation {
    pub pr: PullRequest,
    /// Live revisions from the same observation, never the PR's stored base OID.
    /// Internal cache/adapter identity; absent for REST-only observations.
    #[serde(skip)]
    pub ancestry_identity: Option<PrAncestryIdentity>,
    pub signals: MergeRequirementSignals,
    pub reviews: Option<Vec<Review>>,
    pub threads: Option<ReviewThreadTally>,
    pub conversation_count: i64,
}

/// A measured, revision-bound ancestry result. Missing old baseline fields
/// decode to unknown; an unreadable comparison is never a zero count.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum PrAncestry {
    #[default]
    Unknown,
    Known {
        #[serde(rename = "baseSha")]
        base_sha: String,
        #[serde(rename = "headSha")]
        head_sha: String,
        #[serde(rename = "behindBy")]
        behind_by: u64,
    },
}

/// Immutable comparison inputs and the branch/fork identity that scopes reuse.
/// Kept in the existing in-memory PR cache, not persisted or projected on PRs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrAncestryIdentity {
    pub base_sha: String,
    pub head_sha: String,
    pub target_branch: String,
    pub head_repository: Option<String>,
}

impl PrAncestryIdentity {
    /// GitHub object IDs must be full commit hashes, never symbolic refs.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        let sha = |s: &str| s.len() == 40 && s.bytes().all(|c| c.is_ascii_hexdigit());
        sha(&self.base_sha) && sha(&self.head_sha) && !self.target_branch.is_empty()
    }
}
/// Availability of one provider field; absent evidence is never a passing result.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProviderAvailability {
    Available,
    Restricted,
    Unavailable,
    Transient,
    RateLimited,
    #[default]
    Unknown,
}

/// Provider-confirmed project and branch, within one logical instance.
/// Missing identities stay `None` in the containing detail envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewBranchIdentity {
    pub instance_base_url: String,
    pub project_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_path: Option<String>,
    pub branch: String,
}

/// Positively observed provider state, independent of the legacy PR projection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConfirmedReviewState {
    Open,
    Locked,
    Closed,
    Merged,
}

/// Additive detail projection; the legacy `PullRequest` and GitHub shapes stay unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewDetails {
    pub review: PullRequest,
    pub source: Option<ReviewBranchIdentity>,
    pub target: Option<ReviewBranchIdentity>,
    /// Actual provider boolean; absence or a malformed value cannot establish non-draft status.
    #[serde(default)]
    pub confirmed_draft: Option<bool>,
    /// Actual provider state; consumers must not infer this from legacy `review.state`.
    #[serde(default)]
    pub confirmed_state: Option<ConfirmedReviewState>,
}
impl ReviewDetails {
    /// Reuse requires positively open state, known draft status and exact project/branch identities.
    #[must_use]
    pub fn matches_open(
        &self,
        source: &ReviewBranchIdentity,
        target: &ReviewBranchIdentity,
    ) -> bool {
        let equal = |actual: &ReviewBranchIdentity, expected: &ReviewBranchIdentity| {
            actual.instance_base_url == expected.instance_base_url
                && actual.project_id == expected.project_id
                && actual.branch == expected.branch
                && match (&actual.project_path, &expected.project_path) {
                    (Some(a), Some(b)) => a == b,
                    _ => true,
                }
        };
        self.confirmed_state == Some(ConfirmedReviewState::Open)
            && self.confirmed_draft.is_some()
            && self.review.state == PrState::Open
            && !source.instance_base_url.is_empty()
            && source.instance_base_url == target.instance_base_url
            && source.project_id > 0
            && source.project_id == target.project_id
            && !source.branch.is_empty()
            && !target.branch.is_empty()
            && source.branch != target.branch
            && self.source.as_ref().is_some_and(|s| equal(s, source))
            && self.target.as_ref().is_some_and(|t| equal(t, target))
    }
}

/// Availability accompanying optional reads, separate from their legacy projections.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewAvailability {
    pub policy: ProviderAvailability,
    pub approvals: ProviderAvailability,
    pub checks: ProviderAvailability,
    pub discussions: ProviderAvailability,
}

/// Review observation with explicit unknown/restricted fields and confirmed identities.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewObservation {
    pub details: ReviewDetails,
    pub signals: MergeRequirementSignals,
    pub reviews: Option<Vec<Review>>,
    pub threads: Option<ReviewThreadTally>,
    pub conversation_count: Option<i64>,
    pub availability: ReviewAvailability,
}

/// Outcome of the API stage only; this says nothing about local commit publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReviewCreateOutcome {
    Created,
    Reused,
}

/// An actual API response or an existing open review, never synthesized request metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewCreateResult {
    pub outcome: ReviewCreateOutcome,
    pub details: ReviewDetails,
}
