//! intent-sourcecontrol — provider-agnostic forge abstraction (§3.1, §7).
//!
//! Depends on `intent-core` only among workspace crates (§3.2). It defines the
//! host-agnostic [`SourceControl`] trait (the remote *forge* API — pull/merge
//! requests, reviews, comments, check-runs, mergeability, issues), the v1
//! [`GitHubSourceControl`] implementation backed by `octocrab`, and a
//! [`SourceControlRegistry`] that builds the active implementation from
//! settings (§7.4). Local git operations stay in `intent-git` (§9.5).
//!
//! No `pr.*` wire methods or routing live here — those map onto this trait in a
//! later milestone (§7.5).

pub mod account_search;
pub mod branch_rules_cache;
pub mod cache_scope;
pub mod device_flow;
pub mod egress_http;
pub mod error;
pub mod gh_sync;
pub mod github;
mod github_transport;
pub mod gitlab;
pub mod gitlab_auth;
pub mod gitlab_token;
pub mod identity_proof;
pub mod instance;
pub mod model;
pub mod open_pr_files_cache;
pub mod registry;
pub mod remote_project;
pub mod request_budget;
pub mod token;
pub mod traffic;

use async_trait::async_trait;

pub use device_flow::{DeviceFlow, PollStatus};
pub use error::{Error, Result};
pub use github::GitHubSourceControl;
pub use gitlab::{GitLabSourceControl, GitlabRequestCredentials, WallClock};
pub use gitlab_auth::{
    GitlabDeviceAuthorization, GitlabDeviceFlow, GitlabExchange, GitlabGrant, GitlabHost,
    GitlabPollStatus, GitlabUser, StoredCredential,
};
pub use gitlab_token::GitlabTokenSource;
pub use instance::{GitlabDescriptor, GitlabInstance};
pub use model::{
    AuthStatus, Branch, BranchRules, CheckRun, CheckState, Comment, CommentAnchor, Issue,
    IssueInvolvement, IssueQuery, MergeGroupFailedCheck, MergeMethod, MergeOptions, MergeOutcome,
    MergeQueueEntry, MergeQueueRemoval, MergeRequirementSignals, Mergeability, NewPullRequest,
    NewRepo, OpenPrFiles, OpenPrFilesListing, Page, PageParams, PrAncestry, PrAncestryIdentity,
    PrInvolvement, PrObservation, PrPatch, PrQuery, PrState, PullRequest, PullRequestFile,
    PullRequestFilesPage, PullRequestReview, RateLimitStatus, Repo, RepoOwner, RepoOwnerKind,
    RepoRef, Review, ReviewComment, ReviewDecision, ReviewThread, ReviewThreadComment,
    ReviewThreadTally, ReviewVerdict, RollupCheck, RollupCheckKind, ScCapabilities, UserIdentity,
};
pub use model::{
    ConfirmedReviewState, DiscussionNote, ProviderAvailability, ReviewAvailability,
    ReviewBranchIdentity, ReviewCreateOutcome, ReviewCreateResult, ReviewDetails, ReviewDiscussion,
    ReviewObservation,
};
pub use registry::{GithubSettings, GitlabSettings, SourceControlRegistry, SourceControlSettings};
/// Re-exported so callers can hand [`gitlab_auth::persist_gitlab_token`] a
/// redacted token without depending on `secrecy` themselves.
pub use secrecy::{ExposeSecret, SecretString};
pub use token::TokenSource;

/// The provider-agnostic forge API (§7.2).
///
/// `services` consumes only `Arc<dyn SourceControl>`, never `octocrab`
/// directly, so a new host is added by writing one implementation. Hosts
/// advertise [`ScCapabilities`] so the FE can gate UI on what the active
/// provider supports; operations a host cannot perform return
/// [`Error::Unsupported`]. "PR" is host-agnostic (PR / MR / change-request).
#[async_trait]
pub trait SourceControl: Send + Sync {
    /// Stable id of the provider, e.g. `"github"`.
    fn provider_id(&self) -> &'static str;

    /// Authorization-scoped identity for shared reads. Providers without this
    /// contract keep the legacy uncached path.
    fn cache_scope(&self) -> Option<cache_scope::CacheScope> {
        None
    }

    /// Capabilities the active host supports (FE can gate UI on these).
    fn capabilities(&self) -> ScCapabilities;

    /// Auth / connectivity probe (used by `settings`/`doctor`).
    async fn check_auth(&self) -> Result<AuthStatus>;

    /// The host's PR-read quota — when it resets (unix seconds), how many
    /// requests remain, and the window's limit — queried after a call
    /// failed with [`Error::RateLimited`] so background sweeps can pause
    /// until the window turns over, and re-probed while paused so the pause
    /// lifts early once the quota has recovered (monorepo#2961). GitHub uses
    /// authoritative headers from small REST/GraphQL reads, costing at most
    /// one point per resource; its `/rate_limit` overview can disagree with
    /// enforced counters and must not establish recovery (intent#5837). Hosts
    /// without the signal return the all-`None` default and callers fall
    /// back to a fixed pause that runs its full window.
    async fn rate_limit_status(&self) -> Result<RateLimitStatus> {
        Ok(RateLimitStatus::default())
    }

    /// Minimum spacing between quota probes shared by the service's sweeps.
    /// Metered probes must opt in; the default preserves hosts with free probes.
    fn rate_limit_probe_interval(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }

    /// Authenticated user identity (`GET /user`). Backs `github.getUser`.
    async fn get_user(&self) -> Result<UserIdentity>;

    /// Public profile of another account by login (`GET /users/{login}`),
    /// used to resolve an invite pin to a stable account id (multiplayer w4).
    /// [`Error::NotFound`] when no account has that login.
    async fn get_user_by_login(&self, login: &str) -> Result<UserIdentity> {
        Err(Error::Unsupported(format!(
            "user lookup by login is not supported by this provider (login {login:?})"
        )))
    }

    /// Search user accounts by login prefix (`GET /search/users`), at most
    /// `limit` hits. Backs `github.users.search`. Providers without a user
    /// search answer `Unsupported`.
    async fn search_users(&self, query: &str, limit: u8) -> Result<Vec<UserIdentity>> {
        Err(Error::Unsupported(format!(
            "user search is not supported by this provider (query {query:?}, limit {limit})"
        )))
    }

    /// The host-side read of a guest's identity-proof gist
    /// (`GET /gists/{gist_id}`), projected onto what the verification needs
    /// ([`identity_proof::ProofGistView`]). [`Error::NotFound`] when no gist
    /// has that id. Backs `invite.prove`.
    async fn get_proof_gist(&self, gist_id: &str) -> Result<identity_proof::ProofGistView> {
        Err(Error::Unsupported(format!(
            "gist lookup is not supported by this provider (gist {gist_id:?})"
        )))
    }

    // --- Repositories ---

    /// List repositories the authenticated user has access to, one §5.5 page at
    /// a time (`GET /user/repos`). Backs `github.repos.list`.
    async fn list_repos(&self, page: PageParams) -> Result<Page<Repo>>;

    /// Search repositories (`GET /search/repositories?sort=stars`), one §5.5
    /// page at a time; the raw query is rewritten so `owner/name` →
    /// `name user:owner`. Backs `github.repos.search`.
    async fn search_repos(&self, query: &str, page: PageParams) -> Result<Page<Repo>>;

    /// Fetch a single repository's metadata. Backs `github.repos.get`.
    async fn get_repo(&self, owner: &str, name: &str) -> Result<Repo>;

    /// The accounts a new repository can be created under: the authenticated
    /// user first, then its organizations in forge order (every page). Backs
    /// `github.repos.owners`.
    async fn list_repo_owners(&self) -> Result<Vec<RepoOwner>> {
        Err(Error::Unsupported(
            "repository creation is not supported by this provider".into(),
        ))
    }

    /// Create a repository with one initial README commit. Backs
    /// `github.repos.create`. A `422` for a name a follow-up read finds is
    /// [`Error::NameTaken`]; any other rejection keeps its usual error.
    async fn create_repo(&self, input: NewRepo) -> Result<Repo> {
        Err(Error::Unsupported(format!(
            "repository creation is not supported by this provider ({}/{})",
            input.owner, input.name
        )))
    }

    /// List a repository's remote branches, one §5.5 page at a time. Backs
    /// `github.branches.list`. A non-empty `prefix` narrows the listing to
    /// branch names starting with it, server-side; `None` (or empty) keeps
    /// the unfiltered listing.
    async fn list_remote_branches(
        &self,
        owner: &str,
        name: &str,
        prefix: Option<&str>,
        page: PageParams,
    ) -> Result<Page<Branch>>;

    /// Fetch one repository file's decoded UTF-8 text via the host's contents
    /// API (`GET /repos/{owner}/{repo}/contents/{path}` on GitHub). A `None`
    /// `git_ref` reads from the repo's default branch (the host's contents-API
    /// default). Returns `Ok(None)` when the file does not exist at that ref.
    /// Backs `github.repoConfig.get`.
    async fn get_file_content(
        &self,
        repo: &RepoRef,
        path: &str,
        git_ref: Option<&str>,
    ) -> Result<Option<String>>;

    // --- Pull/merge requests ---

    /// Open a new pull/merge request.
    async fn create_pr(&self, repo: &RepoRef, input: NewPullRequest) -> Result<PullRequest>;

    /// Fetch a single pull request by number.
    async fn get_pr(&self, repo: &RepoRef, number: u64) -> Result<PullRequest>;

    /// Additive detail with provider-confirmed metadata where available.
    /// This legacy wrapper leaves confirmation unknown; normalized fields are not raw evidence.
    async fn review_details(&self, repo: &RepoRef, number: u64) -> Result<ReviewDetails> {
        Ok(ReviewDetails {
            review: self.get_pr(repo, number).await?,
            source: None,
            target: None,
            confirmed_draft: None,
            confirmed_state: None,
        })
    }

    /// Qualified observation whose optional-field failures remain explicit.
    async fn review_observation(&self, _repo: &RepoRef, _number: u64) -> Result<ReviewObservation> {
        Err(Error::Unsupported("qualified review observation".into()))
    }

    /// List pull requests matching `query`, one §5.5 page at a time (the page
    /// cursor / size travel in `query`). Backs `github.pulls.list/search`.
    async fn list_prs(&self, repo: &RepoRef, query: PrQuery) -> Result<Page<PullRequest>>;

    /// Complete conversations, including standalone/general/non-resolvable notes.
    /// This read does not replace the separate readiness-thread projection.
    async fn list_discussions(
        &self,
        _repo: &RepoRef,
        _number: u64,
        _page: PageParams,
    ) -> Result<Page<ReviewDiscussion>> {
        Err(Error::Unsupported("complete review discussions".into()))
    }

    /// One page (up to 100) of the repository's open PRs whose head lives in
    /// the repository owner's account: shared PR discovery's repository-wide
    /// listing, which must not attach another fork's same-name branch
    /// (intent-hq/intent#8010). The default lists every open PR, for forges
    /// that report no head owner.
    async fn list_own_open_prs(
        &self,
        repo: &RepoRef,
        cursor: Option<String>,
    ) -> Result<Page<PullRequest>> {
        self.list_prs(
            repo,
            PrQuery {
                state: Some(PrState::Open),
                limit: Some(100),
                cursor,
                ..PrQuery::default()
            },
        )
        .await
    }

    /// Open PRs whose head branch is `head_ref` in the workspace's own head
    /// repository, in one bounded read. More matches than one page is an
    /// error rather than a truncated answer. The default suits forges whose
    /// `head` filter is the bare source branch (GitLab); GitHub scopes the
    /// head by repository owner (intent-hq/intent#8010).
    async fn list_open_prs_by_head(
        &self,
        repo: &RepoRef,
        head_ref: &str,
    ) -> Result<Vec<PullRequest>> {
        let page = self
            .list_prs(
                repo,
                PrQuery {
                    state: Some(PrState::Open),
                    head: Some(head_ref.to_string()),
                    limit: Some(100),
                    ..PrQuery::default()
                },
            )
            .await?;
        if page.next_cursor.is_some() {
            return Err(Error::Api(
                "more than one page of open PRs for one head".into(),
            ));
        }
        Ok(page
            .items
            .into_iter()
            .filter(|pr| pr.state == PrState::Open && pr.source_branch == head_ref)
            .collect())
    }

    /// Search PRs across token-visible repositories owned by an organization or user.
    /// Providers must opt in; never silently substitute a repository listing.
    async fn list_org_prs(&self, _org: &str, _query: PrQuery) -> Result<Page<PullRequest>> {
        Err(Error::Unsupported(
            "organization pull request search".into(),
        ))
    }

    /// The repository's open PRs with the paths each changes, one bounded
    /// page (GitHub: 100 most recently updated PRs, 100 files each),
    /// reused per repository for [`open_pr_files_cache::MAX_AGE`]. `Ok(None)`
    /// — the default — means the host has no such listing.
    async fn open_pr_files(
        &self,
        _repo: &RepoRef,
    ) -> Result<Option<std::sync::Arc<OpenPrFilesListing>>> {
        Ok(None)
    }

    /// Read one bounded page of changed files including available patches.
    async fn pull_files(
        &self,
        _repo: &RepoRef,
        _number: u64,
        _page: PageParams,
    ) -> Result<PullRequestFilesPage> {
        Err(Error::Unsupported("pull request files".into()))
    }

    /// Read one bounded page of reviews without collapsing dismissed states.
    async fn pull_reviews(
        &self,
        _repo: &RepoRef,
        _number: u64,
        _page: PageParams,
    ) -> Result<Page<PullRequestReview>> {
        Err(Error::Unsupported("pull request review details".into()))
    }

    /// Apply a partial update to a pull request.
    async fn update_pr(&self, repo: &RepoRef, number: u64, patch: PrPatch) -> Result<PullRequest>;

    /// Merge a pull request using `method` and optional commit overrides.
    async fn merge_pr(
        &self,
        repo: &RepoRef,
        number: u64,
        method: MergeMethod,
        options: MergeOptions,
    ) -> Result<MergeOutcome>;

    /// Mergeability detail for a pull request.
    async fn mergeability(&self, repo: &RepoRef, number: u64) -> Result<Mergeability>;

    /// Update the PR branch from its base (`pr.updateBranch`).
    async fn update_branch(&self, repo: &RepoRef, number: u64) -> Result<()>;

    // --- Reviews & comments ---

    /// Submit a review (approve / request-changes / comment).
    async fn submit_review(
        &self,
        repo: &RepoRef,
        number: u64,
        verdict: ReviewVerdict,
        body: Option<String>,
    ) -> Result<Review>;

    /// List submitted reviews for a pull request.
    async fn list_reviews(&self, repo: &RepoRef, number: u64) -> Result<Vec<Review>>;

    /// The forge's authoritative review-requirement verdict for a pull
    /// request (GraphQL `reviewDecision` on GitHub). `Ok(None)` means no
    /// authoritative decision is available (e.g. an unprotected base
    /// branch, or the host lacks the signal) — not a positive assertion
    /// that reviews aren't required; callers fall back to an
    /// aggregate-derived decision. The default implementation returns
    /// `Ok(None)` for hosts without the signal.
    async fn review_decision(
        &self,
        _repo: &RepoRef,
        _number: u64,
    ) -> Result<Option<ReviewDecision>> {
        Ok(None)
    }

    /// Per-PR merge-requirement signals beyond the plain [`PullRequest`]
    /// snapshot: the host's merge-state status, its authoritative review
    /// decision, the head's status-check rollup with per-check
    /// "required to merge" flags, and the base branch's merge rules.
    ///
    /// Sub-reads degrade individually — unreadable branch rules yield
    /// `branch_rules: None`, a missing rollup yields `checks_known: false` —
    /// so a partially-visible forge still produces a usable probe. Quota
    /// exhaustion is the one non-degrading failure: [`Error::RateLimited`]
    /// from any sub-read propagates so callers pause instead of persisting
    /// a degraded probe as a successful read. Hosts without the signals
    /// return [`Error::Unsupported`] (the default implementation).
    async fn merge_requirements(
        &self,
        _repo: &RepoRef,
        _number: u64,
    ) -> Result<MergeRequirementSignals> {
        Err(Error::Unsupported("merge requirements probe".to_string()))
    }

    /// The merge-relevant rules of one branch (GitHub
    /// `GET /repos/{owner}/{repo}/rules/branches/{branch}`) — the base-branch
    /// sub-read of [`merge_requirements`](Self::merge_requirements), exposed
    /// on its own so a caller holding a [`PrObservation`] can read the rules
    /// only when it needs them. Hosts without the endpoint return
    /// [`Error::Unsupported`] (the default implementation).
    async fn branch_rules(&self, _repo: &RepoRef, _branch: &str) -> Result<BranchRules> {
        Err(Error::Unsupported("branch rules".to_string()))
    }

    /// Everything the PR monitor's per-poll snapshot needs, in ONE round
    /// trip: the [`PullRequest`], the [`MergeRequirementSignals`] (minus the
    /// base branch's rules, see [`PrObservation`]), the submitted reviews,
    /// the review-thread tally and the conversation-comment count. Replaces
    /// the `get_pr` / `merge_requirements` / `list_reviews` /
    /// `get_review_threads` / `list_comments` sequence on hosts that can
    /// fold it (GitHub GraphQL). `Ok(None)` — the default — means the host
    /// has no folded read and callers take the per-signal reads instead;
    /// an `Err` fails the observation the same way a failing `get_pr`
    /// would, [`Error::RateLimited`] included.
    async fn pr_observation(&self, _repo: &RepoRef, _number: u64) -> Result<Option<PrObservation>> {
        Ok(None)
    }

    /// Compare the observed immutable revisions in the base repository. One
    /// bounded attempt; ordinary failures degrade to unknown at the service
    /// boundary, while quota exhaustion must propagate. Unsupported hosts add
    /// no requests and cannot establish current ancestry.
    async fn pr_ancestry(
        &self,
        _repo: &RepoRef,
        _identity: &PrAncestryIdentity,
    ) -> Result<PrAncestry> {
        Ok(PrAncestry::Unknown)
    }

    /// List issue/PR (conversation) comments.
    async fn list_comments(&self, repo: &RepoRef, number: u64) -> Result<Vec<Comment>>;

    /// Add a conversation comment, or a line-anchored review comment when an
    /// `anchor` is supplied.
    async fn add_comment(
        &self,
        repo: &RepoRef,
        number: u64,
        body: &str,
        anchor: Option<CommentAnchor>,
    ) -> Result<Comment>;

    /// List line-anchored review comments on a pull request, one §5.5 page at a
    /// time. Backs `github.listReviewComments`.
    async fn list_review_comments(
        &self,
        repo: &RepoRef,
        number: u64,
        page: PageParams,
    ) -> Result<Page<ReviewComment>>;

    /// Reply to an existing review comment.
    async fn reply_to_review_comment(
        &self,
        repo: &RepoRef,
        number: u64,
        comment_id: u64,
        body: &str,
    ) -> Result<ReviewComment>;

    /// Fetch review threads (GraphQL on GitHub), one §5.5 page at a time. Backs
    /// `github.getReviewThreads`.
    async fn get_review_threads(
        &self,
        repo: &RepoRef,
        number: u64,
        page: PageParams,
    ) -> Result<Page<ReviewThread>>;

    /// Resolve a review thread; returns the resulting resolved state.
    async fn resolve_thread(&self, thread_id: &str) -> Result<bool>;

    /// Unresolve a review thread; returns the resulting resolved state.
    async fn unresolve_thread(&self, thread_id: &str) -> Result<bool>;

    // --- CI / checks ---

    /// Check-runs for a git ref/sha.
    async fn check_runs(&self, repo: &RepoRef, git_ref: &str) -> Result<Vec<CheckRun>>;

    // --- Issues (optional; gated by capabilities) ---

    /// Create an issue.
    async fn create_issue(&self, repo: &RepoRef, title: &str, body: Option<&str>) -> Result<Issue>;

    /// Fetch a single issue by number.
    async fn get_issue(&self, repo: &RepoRef, number: u64) -> Result<Issue>;

    /// List issues matching `query` (PRs excluded), one §5.5 page at a time (the
    /// page cursor / size travel in `query`). A free-text `query.search` routes
    /// through `GET /search/issues`. Backs `github.issues.list/search`.
    async fn list_issues(&self, repo: &RepoRef, query: IssueQuery) -> Result<Page<Issue>>;
}

/// Dead local proxy for every lib test: see
/// [`intentd_test_support::block_test_egress`].
#[cfg(test)]
#[ctor::ctor(unsafe)]
fn block_test_egress() {
    intentd_test_support::block_test_egress();
}
