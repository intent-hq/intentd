//! `GitHubSourceControl` — the v1 [`SourceControl`] impl backed by `octocrab`
//! (§7.3, §7.5).
//!
//! REST calls go through octocrab's generic `get`/`post`/`patch`/`put` helpers
//! (returning raw JSON we map ourselves, mirroring the TS ground truth which
//! parsed raw GitHub payloads), and review-thread resolution uses the GraphQL
//! client. octocrab unwraps the GraphQL envelope itself (`data` on success,
//! `errors` mapped onto [`Error::Api`]), so [`graphql_data`] only guards
//! against a `null` payload.

use std::fmt::Write as _;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};

use crate::error::{Error, Result};
use crate::model::{
    AuthStatus, Branch, BranchRules, CheckRun, CheckState, Comment, CommentAnchor, Issue,
    IssueQuery, MergeGroupFailedCheck, MergeMethod, MergeOptions, MergeOutcome, MergeQueueEntry,
    MergeQueueRemoval, MergeRequirementSignals, Mergeability, NewPullRequest, NewRepo, OpenPrFiles,
    OpenPrFilesListing, Page, PageParams, PrAncestry, PrAncestryIdentity, PrInvolvement,
    PrObservation, PrPatch, PrQuery, PrState, PullRequest, PullRequestFile, PullRequestFilesPage,
    PullRequestReview, RateLimitStatus, Repo, RepoOwner, RepoOwnerKind, RepoRef, Review,
    ReviewComment, ReviewDecision, ReviewThread, ReviewThreadComment, ReviewThreadTally,
    ReviewVerdict, RollupCheck, RollupCheckKind, ScCapabilities, UserIdentity,
};
use crate::SourceControl;

/// Bounded TCP connect wait for every octocrab request. Without these
/// timeouts a connection that goes dark makes an in-flight request pend
/// forever, which wedged the serialized PR-monitor sweep — `lastPolledAt`
/// froze for *all* monitors and no wakes were delivered
/// (intent-hq/monorepo#1988).
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Bounded per-read/-write socket wait for every octocrab request; same
/// rationale as [`CONNECT_TIMEOUT`] (intent-hq/monorepo#1988).
pub(crate) const READ_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// Only headers on an enforced request describe its actual quota. In
/// particular, `/rate_limit` can report a healthy overview while these
/// counters reject requests (intent#5837). Missing/malformed headers never
/// establish recovery, nor does an unrelated resource's allowance.
fn enforced_quota(headers: &http::HeaderMap, resource: &str) -> RateLimitStatus {
    if headers
        .get("x-ratelimit-resource")
        .and_then(|v| v.to_str().ok())
        != Some(resource)
    {
        return RateLimitStatus::default();
    }
    let number = |name| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
    };
    let status = RateLimitStatus {
        reset_at: number("x-ratelimit-reset"),
        remaining: number("x-ratelimit-remaining"),
        limit: number("x-ratelimit-limit"),
    };
    match (status.remaining, status.limit) {
        (Some(remaining), Some(limit)) if limit > 0 && remaining <= limit => status,
        _ => RateLimitStatus::default(),
    }
}

/// PR reads spend both REST and GraphQL quota. Preserve an exhausted
/// resource's reset (the later one when both are exhausted); otherwise use
/// conservative headroom across BOTH resources. One unreadable resource
/// cannot be declared recovered just because the other has quota left.
fn pr_read_quota(core: RateLimitStatus, graphql: RateLimitStatus) -> RateLimitStatus {
    if let Some(exhausted) = [core, graphql]
        .into_iter()
        .filter(|status| status.remaining == Some(0))
        .max_by_key(|status| status.reset_at)
    {
        return exhausted;
    }
    match (core.remaining, graphql.remaining, core.limit, graphql.limit) {
        (Some(rest), Some(gql), Some(rest_limit), Some(gql_limit)) => RateLimitStatus {
            remaining: Some(rest.min(gql)),
            limit: Some(rest_limit.max(gql_limit)),
            reset_at: match rest.cmp(&gql) {
                std::cmp::Ordering::Less => core.reset_at,
                std::cmp::Ordering::Greater => graphql.reset_at,
                // Equal headroom remains constrained until both refill.
                std::cmp::Ordering::Equal => core.reset_at.max(graphql.reset_at),
            },
        },
        _ => RateLimitStatus::default(),
    }
}

/// GitHub implementation of [`SourceControl`].
pub struct GitHubSourceControl {
    transport: crate::github_transport::Transport,
    cache_scope: crate::cache_scope::CacheScope,
}

fn github_cache_scope(
    token: Option<&str>,
    base: Option<&str>,
) -> Result<crate::cache_scope::CacheScope> {
    let base = reqwest::Url::parse(base.unwrap_or("https://api.github.com"))
        .map_err(|_| Error::Config("invalid github apiBaseUrl".into()))?;
    Ok(crate::cache_scope::CacheScope::github(
        token,
        base.as_str().trim_end_matches('/'),
    ))
}

impl GitHubSourceControl {
    /// Build a client from a personal token, optionally targeting a GitHub
    /// Enterprise instance via `api_base_url` (`octocrab` `.base_uri(...)`).
    ///
    /// # Errors
    ///
    /// Returns an error if the octocrab client cannot be built (e.g. an invalid `api_base_url`).
    pub fn new(token: &str, api_base_url: Option<&str>) -> Result<Self> {
        Self::new_with_egress(token, api_base_url, intent_core::EgressPolicy::Unrestricted)
    }

    /// Build a client from a personal token enforcing `egress_policy` on every
    /// outbound request and redirect hop (no ambient proxy bypass, DNS-pinned).
    ///
    /// # Errors
    ///
    /// Returns an error if the octocrab client cannot be built (e.g. an invalid `api_base_url`).
    pub fn new_with_egress(
        token: &str,
        api_base_url: Option<&str>,
        egress_policy: intent_core::EgressPolicy,
    ) -> Result<Self> {
        Ok(Self {
            transport: crate::github_transport::Transport::new_with_egress(
                Some(token),
                api_base_url,
                egress_policy,
            )?,
            cache_scope: github_cache_scope(Some(token), api_base_url)?,
        })
    }

    /// Read the authenticated account and actual OAuth grant from the same response.
    /// An omitted scope header is unknown, not an empty or requested grant.
    ///
    /// # Errors
    /// Returns the same typed API/auth/rate-limit errors as `get_user`.
    pub async fn get_user_with_scopes(&self) -> Result<(UserIdentity, Option<Vec<String>>)> {
        use octocrab::FromResponse;
        let response = octocrab::map_github_error(self.client()._get("/user").await?).await?;
        let scopes = response
            .headers()
            .get("x-oauth-scopes")
            .and_then(|v| v.to_str().ok())
            .map(crate::device_flow::parse_scopes);
        let value = Value::from_response(response).await?;
        Ok((map_user_identity(value)?, scopes))
    }

    /// Build a client with **no** credential (same base URI and timeouts as
    /// [`Self::new`]): the host's fallback for reading a guest's public or
    /// secret proof gist when it holds no GitHub token of its own. Every
    /// authenticated read on it fails with `Auth`.
    ///
    /// # Errors
    ///
    /// Returns an error if the octocrab client cannot be built (e.g. an
    /// invalid `api_base_url`).
    pub fn anonymous(api_base_url: Option<&str>) -> Result<Self> {
        Self::anonymous_with_egress(api_base_url, intent_core::EgressPolicy::Unrestricted)
    }

    /// Build an unauthenticated client enforcing `egress_policy` on every
    /// outbound request and redirect hop.
    ///
    /// # Errors
    ///
    /// Returns an error if the octocrab client cannot be built (e.g. an
    /// invalid `api_base_url`).
    pub fn anonymous_with_egress(
        api_base_url: Option<&str>,
        egress_policy: intent_core::EgressPolicy,
    ) -> Result<Self> {
        Ok(Self {
            transport: crate::github_transport::Transport::new_with_egress(
                None,
                api_base_url,
                egress_policy,
            )?,
            cache_scope: github_cache_scope(None, api_base_url)?,
        })
    }

    /// A facade over the shared HTTP pool capturing this caller's accounting context.
    pub(crate) fn client(&self) -> octocrab::Octocrab {
        self.transport.client(false, None)
    }

    fn quota_client(&self) -> octocrab::Octocrab {
        self.transport.client(true, None)
    }

    async fn graphql_accounted(&self, payload: &Value) -> octocrab::Result<Value> {
        self.graphql_accounted_as(payload, crate::traffic::Operation::PrDetail)
            .await
    }

    /// [`Self::graphql_accounted`], attributing a query to `query_operation`.
    async fn graphql_accounted_as(
        &self,
        payload: &Value,
        query_operation: crate::traffic::Operation,
    ) -> octocrab::Result<Value> {
        let mut payload = payload.clone();
        let is_mutation = payload
            .get("query")
            .and_then(Value::as_str)
            .is_some_and(|q| q.trim_start().starts_with("mutation"));
        let operation = if is_mutation {
            crate::traffic::Operation::Other
        } else {
            query_operation
        };
        // All documents here are daemon-owned. Queries can request their actual
        // cost alongside the existing selections; mutations do not expose it.
        if let Some(query) = payload.get("query").and_then(Value::as_str) {
            if !is_mutation {
                if let Some(end) = query.rfind('}') {
                    payload["query"] = Value::String(format!(
                        "{} rateLimit {{ cost }} {}",
                        &query[..end],
                        &query[end..]
                    ));
                }
            }
        }
        let result: octocrab::Result<Value> = self
            .transport
            .client(false, Some(operation))
            .graphql(&payload)
            .await;
        let cost = result
            .as_ref()
            .ok()
            .and_then(|v| v.pointer("/rateLimit/cost"))
            .and_then(Value::as_u64);
        crate::traffic::graphql_result(
            operation,
            cost,
            matches!(&result, Err(octocrab::Error::Graphql { .. })),
        );
        result
    }

    /// One raw `GET /repos/{o}/{r}/pulls` page for `query` (no search
    /// routing, no author filter) and its validated continuation cursor.
    async fn list_pulls_rest(
        &self,
        repo: &RepoRef,
        query: &PrQuery,
    ) -> Result<(Vec<Value>, Option<String>)> {
        let per_page = rest_per_page(query.limit.unwrap_or(30));
        let page_no = rest_page(query.cursor.as_deref());
        let mut params: Vec<(&str, String)> = vec![(
            "state",
            match query.state {
                Some(PrState::Open) => "open",
                Some(PrState::Closed) => "closed",
                _ => "all",
            }
            .to_string(),
        )];
        if let Some(base) = &query.base {
            params.push(("base", base.clone()));
        }
        if let Some(head) = &query.head {
            params.push(("head", head.clone()));
        }
        params.push(("per_page", per_page.to_string()));
        params.push(("page", page_no.to_string()));
        let route = Self::repo_path(repo, "/pulls");
        let page: octocrab::Page<Value> = self.client().get(&route, Some(&params)).await?;
        // Consume GitHub's continuation when supplied, but never follow its URL
        // with credentials. Only a strictly advancing numeric page is accepted;
        // the next request reconstructs this same repository route and filters.
        let next_cursor = if let Some(next) = page.next.as_ref() {
            let next = reqwest::Url::parse(&next.to_string())
                .map_err(|_| Error::Decode("invalid PR pagination link".into()))?;
            let pages: Vec<_> = next.query_pairs().filter(|(k, _)| k == "page").collect();
            let number = if pages.len() == 1 {
                pages[0].1.parse::<u64>().ok()
            } else {
                None
            };
            Some(
                number
                    .filter(|n| Some(*n) == page_no.checked_add(1))
                    .ok_or_else(|| Error::Decode("non-advancing PR pagination link".into()))?
                    .to_string(),
            )
        } else if page.prev.is_some() || page.first.is_some() || page.last.is_some() {
            None
        } else {
            // Hosts/fixtures omitting Link need the empty sentinel page at an
            // exact page-size boundary; a full page alone cannot prove absence.
            rest_next_cursor(page_no, page.items.len(), per_page)
        };
        Ok((page.items, next_cursor))
    }

    fn repo_path(repo: &RepoRef, suffix: &str) -> String {
        format!("/repos/{}/{}{}", repo.owner, repo.name, suffix)
    }

    /// One `GET /search/issues` page for `q`, newest-updated first; the raw
    /// `items` array (empty when absent).
    async fn search_issues_page(
        &self,
        q: String,
        per_page: u64,
        page_no: u64,
    ) -> Result<Vec<Value>> {
        let v = self.search_issues_response(q, per_page, page_no).await?;
        Ok(serde_json::from_value(
            v.get("items")
                .cloned()
                .unwrap_or_else(|| Value::Array(Vec::new())),
        )?)
    }

    async fn search_issues_response(
        &self,
        q: String,
        per_page: u64,
        page_no: u64,
    ) -> Result<Value> {
        let params: Vec<(&str, String)> = vec![
            ("q", q),
            ("sort", "updated".to_string()),
            ("order", "desc".to_string()),
            ("per_page", per_page.to_string()),
            ("page", page_no.to_string()),
        ];
        self.client()
            .get("/search/issues", Some(&params))
            .await
            .map_err(Into::into)
    }

    /// [`Self::search_issues_page`] over a repo `scope`, tolerant of
    /// unreadable repos in a multi-repo scope: GitHub rejects the whole search
    /// with 422 ("The listed users and repositories cannot be searched either
    /// because the resources do not exist or you do not have permission to
    /// view them" → [`Error::Conflict`]) when any `repo:` qualifier names a
    /// repo the token cannot read. On THAT rejection — recognized by its
    /// message via [`is_unsearchable_scope_rejection`]; other 422s (query over
    /// 256 characters, a page past the 1000-result window) surface unchanged —
    /// each scoped repo is probed (`GET /repos/{o}/{r}`), the ones answering
    /// not-found/forbidden are dropped (debug log), and the search is retried
    /// ONCE over the readable remainder. A single-repo scope never probes, so
    /// its behavior is unchanged; a scope with nothing droppable surfaces the
    /// original error.
    async fn search_issues_scoped(
        &self,
        scope: &[RepoRef],
        build: impl Fn(&[RepoRef]) -> String,
        per_page: u64,
        page_no: u64,
    ) -> Result<Vec<Value>> {
        let err = match self
            .search_issues_page(build(scope), per_page, page_no)
            .await
        {
            Ok(items) => return Ok(items),
            Err(err) => match &err {
                Error::Conflict(msg) if scope.len() > 1 && is_unsearchable_scope_rejection(msg) => {
                    err
                }
                _ => return Err(err),
            },
        };
        let mut readable: Vec<RepoRef> = Vec::with_capacity(scope.len());
        for repo in scope {
            match self
                .client()
                .get::<Value, _, _>(&Self::repo_path(repo, ""), None::<&()>)
                .await
            {
                Ok(_) => readable.push(repo.clone()),
                Err(e) => match Error::from(e) {
                    Error::NotFound(_) | Error::Auth(_) => tracing::debug!(
                        owner = %repo.owner,
                        repo = %repo.name,
                        "dropping unreadable repo from multi-repo search scope"
                    ),
                    _ => readable.push(repo.clone()),
                },
            }
        }
        if readable.is_empty() || readable.len() == scope.len() {
            return Err(err);
        }
        self.search_issues_page(build(&readable), per_page, page_no)
            .await
    }
}

/// Whether a search 422's message is GitHub's whole-search rejection for a
/// `repo:` qualifier the token cannot read ("The listed users and repositories
/// cannot be searched either because the resources do not exist or you do not
/// have permission to view them"), as opposed to any other validation failure.
fn is_unsearchable_scope_rejection(msg: &str) -> bool {
    msg.contains("cannot be searched")
}

/// Capabilities of the GitHub host (everything the trait models is supported).
pub(crate) const GITHUB_CAPABILITIES: ScCapabilities = ScCapabilities {
    draft_prs: true,
    squash_merge: true,
    rebase_merge: true,
    review_required_changes: true,
    check_runs: true,
    issues: true,
};

// --- REST pagination helpers (§5.5) ---

/// GitHub honors at most 100 items per REST page regardless of the requested
/// `limit`, so the page size sent upstream is clamped here and the
/// next-page heuristic is measured against the clamped size.
const REST_MAX_PER_PAGE: u8 = 100;

/// Parse an engine REST cursor (a 1-based `"<page>"` string) into a page
/// number; an absent or malformed cursor starts at page 1.
fn rest_page(cursor: Option<&str>) -> u64 {
    cursor
        .and_then(|c| c.parse::<u64>().ok())
        .filter(|p| *p >= 1)
        .unwrap_or(1)
}

/// Per-page size sent to GitHub for a requested `limit` (`1..=100`).
fn rest_per_page(limit: u8) -> u64 {
    u64::from(limit.clamp(1, REST_MAX_PER_PAGE))
}

/// The next REST cursor when the fetched page filled the per-page window — the
/// same count heuristic the prior single-page branch listing used (a final
/// exactly-full page costs one extra empty fetch; GitHub's `Link` header is not
/// surfaced by octocrab's generic `get`).
/// `GET /user/orgs` page size for `github.repos.owners`.
const OWNER_ORG_PAGE_SIZE: usize = 100;
/// Safety bound on `GET /user/orgs` pages (1,000 organizations), which keeps
/// the `github.repos.owners` reply under the read payload budget.
const OWNER_ORG_MAX_PAGES: usize = 10;

fn rest_next_cursor(page: u64, fetched: usize, per_page: u64) -> Option<String> {
    if per_page > 0 && fetched as u64 == per_page {
        Some((page + 1).to_string())
    } else {
        None
    }
}

/// Hard safety cap for exhaustive (non-cursored) REST reads: at most 10 pages
/// of `per_page=100` (1000 items), bounding rate-limit cost if a PR ever
/// accumulates a pathological number of reviews/check runs.
const REST_EXHAUSTIVE_MAX_PAGES: u64 = 10;

/// Whether an exhaustive REST read should fetch the next page: the current
/// page filled the per-page window (same count heuristic as
/// [`rest_next_cursor`]) and the [`REST_EXHAUSTIVE_MAX_PAGES`] cap has not
/// been reached.
fn rest_fetch_next_page(page: u64, fetched: usize, per_page: u64) -> bool {
    page < REST_EXHAUSTIVE_MAX_PAGES && per_page > 0 && fetched as u64 == per_page
}

/// Client-side pagination for endpoints that return the entire result set in
/// one response (GitHub ignores `per_page`/`page` on `matching-refs`,
/// github/docs#3863): slice the 1-based `(page, per_page)` window out of
/// `all` and emit a next cursor only when items remain beyond it — an
/// exactly-full final window therefore ends the listing without the extra
/// empty fetch [`rest_next_cursor`] tolerates.
fn page_full_set<T>(all: Vec<T>, page: u64, per_page: u64) -> Page<T> {
    let offset = page.saturating_sub(1).saturating_mul(per_page);
    let has_more = (all.len() as u64) > page.saturating_mul(per_page);
    let items = all
        .into_iter()
        .skip(usize::try_from(offset).expect("value fits in usize"))
        .take(usize::try_from(per_page).expect("value fits in usize"))
        .collect();
    Page {
        items,
        next_cursor: has_more.then(|| (page + 1).to_string()),
    }
}

// --- JSON → model mapping (pure; unit-tested with fixtures) ---

fn login_of(user: Option<&dto::User>) -> String {
    user.and_then(|u| u.login.clone())
        .unwrap_or_else(|| "unknown".to_string())
}

/// Derive normalized PR state (parity: `merged` wins over `closed`).
pub(crate) fn derive_pr_state(merged: bool, merged_at: Option<&str>, state: &str) -> PrState {
    if merged || merged_at.is_some() {
        PrState::Merged
    } else if state == "closed" {
        PrState::Closed
    } else {
        PrState::Open
    }
}

/// Map a check-run's `status`/`conclusion` onto [`CheckState`].
pub(crate) fn derive_check_state(status: &str, conclusion: Option<&str>) -> CheckState {
    if status != "completed" {
        return CheckState::Pending;
    }
    match conclusion {
        Some("success") => CheckState::Success,
        Some("neutral") => CheckState::Neutral,
        Some("skipped") => CheckState::Skipped,
        Some("cancelled") => CheckState::Cancelled,
        _ => CheckState::Failure,
    }
}

/// Map a GitHub review `state` string onto a [`ReviewVerdict`].
pub(crate) fn verdict_from_state(state: &str) -> ReviewVerdict {
    match state {
        "APPROVED" => ReviewVerdict::Approve,
        "CHANGES_REQUESTED" => ReviewVerdict::RequestChanges,
        _ => ReviewVerdict::Comment,
    }
}

/// The GitHub `event` value for a verdict when submitting a review.
fn verdict_event(verdict: ReviewVerdict) -> &'static str {
    match verdict {
        ReviewVerdict::Approve => "APPROVE",
        ReviewVerdict::RequestChanges => "REQUEST_CHANGES",
        ReviewVerdict::Comment => "COMMENT",
    }
}

/// Whether a REST pull's head repository belongs to `repo`'s owner (folded
/// as [`RepoRef`] identity). `head.repo: null` (deleted fork) is not; an
/// absent `head.repo` is unknown and kept.
fn head_owned_by(pull: &Value, repo: &RepoRef) -> bool {
    match pull.pointer("/head/repo") {
        None => true,
        Some(head) => head
            .pointer("/owner/login")
            .and_then(Value::as_str)
            .is_some_and(|login| {
                RepoRef::new(login, repo.name.as_str()).identity_parts().0
                    == repo.identity_parts().0
            }),
    }
}

pub(crate) fn map_pull(value: Value) -> Result<PullRequest> {
    let p: dto::Pull = serde_json::from_value(value)?;
    let head_sha = p.head.as_ref().and_then(|r| r.sha.clone());
    let source_branch = p.head.and_then(|r| r.r#ref).unwrap_or_default();
    Ok(PullRequest {
        number: p.number,
        url: p.html_url.unwrap_or_default(),
        title: p.title.unwrap_or_default(),
        body: p.body,
        state: derive_pr_state(
            p.merged,
            p.merged_at.as_deref(),
            p.state.as_deref().unwrap_or("open"),
        ),
        draft: p.draft,
        source_branch,
        target_branch: p.base.and_then(|r| r.r#ref).unwrap_or_default(),
        author: login_of(p.user.as_ref()),
        mergeable: p.mergeable,
        mergeable_state: p.mergeable_state,
        head_sha,
        created_at: p.created_at.unwrap_or_default(),
        updated_at: p.updated_at.unwrap_or_default(),
    })
}

pub(crate) fn map_mergeability(value: Value) -> Result<Mergeability> {
    let p: dto::Pull = serde_json::from_value(value)?;
    let state = p.mergeable_state.as_deref().unwrap_or_default();
    Ok(Mergeability {
        mergeable: p.mergeable,
        conflicts: state == "dirty",
        required_checks_passed: state == "clean",
    })
}

pub(crate) fn map_issue(value: Value) -> Result<Issue> {
    let i: dto::Issue = serde_json::from_value(value)?;
    Ok(Issue {
        number: i.number,
        title: i.title.unwrap_or_default(),
        body: i.body,
        state: i.state.unwrap_or_default(),
        url: i.html_url.unwrap_or_default(),
        author: login_of(i.user.as_ref()),
        created_at: i.created_at.unwrap_or_default(),
        updated_at: i.updated_at.unwrap_or_default(),
    })
}

/// [`map_issue`] for `get_issue`'s single-item fetch: GitHub's
/// `/issues/{number}` endpoint returns a PR's issue-shaped payload when
/// `number` names a pull request (the REST API models every PR as an issue,
/// tagged with a `pull_request` key). Reject that case as not-found instead
/// of mapping it, so `github.issues.get` never leaks a PR as an issue --
/// callers get the same not-found treatment as a number that doesn't exist.
pub(crate) fn map_issue_at_number(value: Value, number: u64) -> Result<Issue> {
    if value.get("pull_request").is_some() {
        return Err(Error::NotFound(format!(
            "#{number} is a pull request, not an issue"
        )));
    }
    map_issue(value)
}

pub(crate) fn map_repo(value: Value) -> Result<Repo> {
    let r: dto::Repo = serde_json::from_value(value)?;
    Ok(Repo {
        owner_avatar_url: None,
        owner: r.owner.and_then(|o| o.login).unwrap_or_default(),
        name: r.name.unwrap_or_default(),
        url: r.html_url,
        default_branch: r.default_branch,
        created_at: r.created_at,
        updated_at: r.updated_at,
    })
}

pub(crate) fn map_branch(value: Value) -> Result<Branch> {
    let b: dto::Branch = serde_json::from_value(value)?;
    Ok(Branch {
        name: b.name.unwrap_or_default(),
        commit_sha: b.commit.and_then(|c| c.sha),
        protected: b.protected,
    })
}

/// Map a `GET /git/matching-refs/heads/{prefix}` entry onto a [`Branch`]:
/// `refs/heads/<name>` → `<name>` plus the ref object's SHA. Non-branch refs
/// map to `None` (defensive; the route already scopes to `heads/`). The refs
/// API carries no protection flag, so `protected` defaults to `false`.
pub(crate) fn map_matching_ref(value: Value) -> Result<Option<Branch>> {
    let r: dto::MatchingRef = serde_json::from_value(value)?;
    let full = r.r#ref.unwrap_or_default();
    let Some(name) = full.strip_prefix("refs/heads/") else {
        return Ok(None);
    };
    Ok(Some(Branch {
        name: name.to_string(),
        commit_sha: r.object.and_then(|o| o.sha),
        protected: false,
    }))
}

pub(crate) fn map_user_identity(value: Value) -> Result<UserIdentity> {
    let u: dto::UserFull = serde_json::from_value(value)?;
    Ok(UserIdentity {
        login: u.login.unwrap_or_default(),
        id: u.id,
        name: u.name,
        avatar_url: u.avatar_url,
        html_url: u.html_url,
    })
}

/// Blank-stripped free-text search term: `None` when absent or whitespace-only
/// so a blank `search` never changes the listing route.
fn search_term(search: Option<&str>) -> Option<&str> {
    search.map(str::trim).filter(|t| !t.is_empty())
}

/// Neutralize search-syntax escapes in free text so it cannot widen the
/// `repo:{o}/{r}` scope the builders prefix: embedded quotes are stripped and
/// any token carrying qualifier (`:`) or boolean-operator (`OR`/`AND`/`NOT`)
/// semantics is double-quoted, which GitHub search treats as a literal term.
fn sanitize_search_text(text: &str) -> String {
    text.split_whitespace()
        .map(|token| {
            let token = token.replace('"', "");
            if token.contains(':') || matches!(token.as_str(), "OR" | "AND" | "NOT") {
                format!("\"{token}\"")
            } else {
                token
            }
        })
        .filter(|t| !t.is_empty() && t != "\"\"")
        .collect::<Vec<_>>()
        .join(" ")
}

/// One `repo:{o}/{r}` qualifier per repository, space-joined. GitHub search
/// implicitly ORs repeated `repo:` qualifiers, so a multi-repo scope is a
/// single request whose hits GitHub blends and orders natively.
fn repo_qualifiers(repos: &[RepoRef]) -> String {
    repos
        .iter()
        .map(|r| format!("repo:{}/{}", r.owner, r.name))
        .collect::<Vec<_>>()
        .join(" ")
}

/// The full search scope for a query: the addressed repo first, then the
/// `extra_repos` in caller order.
fn search_scope(repo: &RepoRef, extra_repos: &[RepoRef]) -> Vec<RepoRef> {
    let mut scope = Vec::with_capacity(1 + extra_repos.len());
    scope.push(repo.clone());
    scope.extend(extra_repos.iter().cloned());
    scope
}

/// Build the `GET /search/issues` query for a PR search: `is:pr repo:{o}/{r}
/// [repo:{o2}/{r2} …] is:{state}` plus the optional `@me` involvement clause
/// (parity with the FE `searchGitHubPullRequests`) and the optional free-text
/// term. `repos` is the addressed repo followed by any extra repos.
pub(crate) fn build_pr_search_query(
    repos: &[RepoRef],
    state: &str,
    involvement: Option<PrInvolvement>,
    search: Option<&str>,
) -> String {
    build_pr_search_with_scope(&repo_qualifiers(repos), state, involvement, search)
}

fn build_pr_search_with_scope(
    scope: &str,
    state: &str,
    involvement: Option<PrInvolvement>,
    search: Option<&str>,
) -> String {
    let mut q = format!("is:pr {scope}");
    if state != "all" {
        let _ = write!(q, " is:{state}");
    }
    if let Some(involvement) = involvement {
        let involve = match involvement {
            PrInvolvement::Created => "author:@me",
            PrInvolvement::Assigned => "assignee:@me",
            PrInvolvement::ReviewRequested => "review-requested:@me",
            PrInvolvement::Involves => "involves:@me",
        };
        q.push(' ');
        q.push_str(involve);
    }
    if let Some(text) = search_term(search) {
        let text = sanitize_search_text(text);
        if !text.is_empty() {
            q.push(' ');
            q.push_str(&text);
        }
    }
    q
}

/// Build the `GET /search/issues` query for an issue search: `is:issue
/// repo:{o}/{r} [repo:{o2}/{r2} …]` plus a `state:` clause (`all` adds none),
/// a `label:` clause per comma-separated label (parity with the `/issues`
/// listing `labels` param), and the free-text term. `repos` is the addressed
/// repo followed by any extra repos.
pub(crate) fn build_issue_search_query(
    repos: &[RepoRef],
    state: &str,
    labels: Option<&str>,
    search: &str,
) -> String {
    let mut q = format!("is:issue {}", repo_qualifiers(repos));
    if matches!(state, "open" | "closed") {
        let _ = write!(q, " state:{state}");
    }
    for label in labels
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|l| !l.is_empty())
    {
        let _ = write!(q, " label:\"{}\"", label.replace('"', ""));
    }
    let text = sanitize_search_text(search);
    if !text.is_empty() {
        q.push(' ');
        q.push_str(&text);
    }
    q
}

/// Rewrite raw repo-search input into GitHub `/search/repositories` syntax
/// (parity with the FE `buildRepoSearchQuery`): `owner/name` → `name
/// user:owner`, `owner/` → `user:owner`, `/name` → `name`, bare → unchanged.
pub(crate) fn build_repo_search_query(input: &str) -> String {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    match trimmed.find('/') {
        None => trimmed.to_string(),
        Some(idx) => {
            let owner = trimmed[..idx].trim();
            let name = trimmed[idx + 1..].trim();
            match (owner.is_empty(), name.is_empty()) {
                (false, false) => format!("{name} user:{owner}"),
                (false, true) => format!("user:{owner}"),
                (true, false) => name.to_string(),
                (true, true) => String::new(),
            }
        }
    }
}

/// Rewrite raw user-search input into GitHub `/search/users` syntax: trim, drop
/// one leading `@`, keep only the leading run of login characters (ASCII
/// alphanumerics and `-`, GitHub's login alphabet), then narrow to login
/// matches on user accounts (`<prefix> in:login type:user`). Cutting at the
/// first non-login character keeps the input from reaching GitHub's search
/// parser as syntax — `alice in:name`, `foo OR bar` and `repos:>100` search
/// the logins `alice`, `foo` and `repos`, never a qualifier or a boolean.
/// Input with no login prefix yields an empty query so the caller can skip
/// the network round trip.
pub(crate) fn build_user_search_query(input: &str) -> String {
    let trimmed = input.trim();
    let trimmed = trimmed.strip_prefix('@').unwrap_or(trimmed).trim_start();
    let prefix_len = trimmed
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '-'))
        .unwrap_or(trimmed.len());
    let prefix = &trimmed[..prefix_len];
    if prefix.is_empty() {
        return String::new();
    }
    format!("{prefix} in:login type:user")
}

pub(crate) fn map_review(value: Value) -> Result<Review> {
    let r: dto::Review = serde_json::from_value(value)?;
    Ok(Review {
        author: login_of(r.user.as_ref()),
        verdict: verdict_from_state(r.state.as_deref().unwrap_or_default()),
        body: r.body,
        submitted_at: r.submitted_at.unwrap_or_default(),
        id: r.id.map(|id| id.to_string()),
        commit_sha: r.commit_id.filter(|sha| !sha.is_empty()),
    })
}

pub(crate) fn map_issue_comment(value: Value) -> Result<Comment> {
    let c: dto::IssueComment = serde_json::from_value(value)?;
    Ok(Comment {
        id: c.id.to_string(),
        author: login_of(c.user.as_ref()),
        body: c.body.unwrap_or_default(),
        path: None,
        line: None,
        created_at: c.created_at.unwrap_or_default(),
        url: c.html_url,
    })
}

pub(crate) fn map_review_comment(value: Value) -> Result<ReviewComment> {
    let c: dto::ReviewComment = serde_json::from_value(value)?;
    Ok(ReviewComment {
        id: c.id,
        body: c.body.unwrap_or_default(),
        path: c.path.unwrap_or_default(),
        line: c.line,
        author: login_of(c.user.as_ref()),
        created_at: c.created_at.unwrap_or_default(),
        updated_at: c.updated_at.unwrap_or_default(),
        in_reply_to_id: c.in_reply_to_id,
        url: c.html_url.unwrap_or_default(),
    })
}

fn review_comment_as_comment(rc: ReviewComment) -> Comment {
    Comment {
        id: rc.id.to_string(),
        author: rc.author,
        body: rc.body,
        path: Some(rc.path),
        line: rc.line,
        created_at: rc.created_at,
        url: Some(rc.url),
    }
}

pub(crate) fn map_check_run(value: Value) -> Result<CheckRun> {
    let c: dto::CheckRun = serde_json::from_value(value)?;
    Ok(CheckRun {
        name: c.name.unwrap_or_default(),
        state: derive_check_state(
            c.status.as_deref().unwrap_or_default(),
            c.conclusion.as_deref(),
        ),
        url: c.html_url.or(c.details_url),
        started_at: c.started_at,
    })
}

pub(crate) fn map_review_thread(value: Value) -> Result<ReviewThread> {
    let t: dto::ReviewThreadNode = serde_json::from_value(value)?;
    let comments = t
        .comments
        .map(|c| c.nodes)
        .unwrap_or_default()
        .into_iter()
        .map(|c| ReviewThreadComment {
            id: c.id.unwrap_or_default(),
            body: c.body.unwrap_or_default(),
            author: login_of(c.author.as_ref()),
            path: c.path.unwrap_or_default(),
            line: c.line,
            created_at: c.created_at.unwrap_or_default(),
        })
        .collect();
    Ok(ReviewThread {
        id: t.id.unwrap_or_default(),
        is_resolved: t.is_resolved,
        comments,
    })
}

fn map_list<T>(value: Value, f: impl Fn(Value) -> Result<T>) -> Result<Vec<T>> {
    let items: Vec<Value> = serde_json::from_value(value)?;
    items.into_iter().map(f).collect()
}

/// Decode a contents-API **file** payload (`GET /repos/{o}/{r}/contents/{path}`)
/// into its UTF-8 text. GitHub returns `{ "type": "file", "encoding": "base64",
/// "content": "<base64 wrapped at 60 cols>" }`; the wrap whitespace is stripped
/// before decoding. Directory (array) payloads and non-base64 encodings are
/// decode errors — the caller asked for one file's text.
fn decode_contents_file(v: &Value) -> Result<String> {
    use base64::Engine as _;
    if v.is_array() {
        return Err(Error::Decode(
            "contents path is a directory, not a file".to_string(),
        ));
    }
    let content = v
        .get("content")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Decode("contents payload missing string `content`".to_string()))?;
    let encoding = v
        .get("encoding")
        .and_then(Value::as_str)
        .unwrap_or("base64");
    if encoding != "base64" {
        return Err(Error::Decode(format!(
            "unsupported contents encoding {encoding:?}"
        )));
    }
    let compact: String = content.chars().filter(|c| !c.is_whitespace()).collect();
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(compact)
        .map_err(|e| Error::Decode(format!("invalid base64 in contents payload: {e}")))?;
    String::from_utf8(bytes)
        .map_err(|e| Error::Decode(format!("contents payload is not UTF-8: {e}")))
}

/// Percent-encode a repo-relative path for use in a REST route, keeping `/`
/// as the segment separator. Everything outside RFC 3986 unreserved
/// (`A-Z a-z 0-9 - . _ ~`) is `%XX`-encoded byte-wise so paths with spaces,
/// `#`, `?`, `%`, etc. cannot break or redirect the route.
fn encode_path_segments(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for byte in path.bytes() {
        match byte {
            b'/' | b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(byte as char);
            }
            _ => {
                let _ = write!(out, "%{byte:02X}");
            }
        }
    }
    out
}

/// Validate the `data` payload of a GraphQL response.
///
/// `octocrab::Octocrab::graphql` already unwraps the envelope — it returns the
/// `data` object on success and turns an `errors` array into
/// `octocrab::Error::Graphql` (mapped onto [`Error::RateLimited`] when a
/// message names the rate limit, else [`Error::Api`]) — so the only remaining
/// failure mode is a `null` payload with no accompanying error.
fn graphql_data(data: Value) -> Result<Value> {
    if data.is_null() {
        return Err(Error::Api("graphql response returned no data".to_string()));
    }
    Ok(data)
}

mod dto {
    use serde::Deserialize;

    #[derive(Deserialize)]
    pub(super) struct User {
        pub login: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct UserFull {
        pub login: Option<String>,
        pub id: Option<u64>,
        pub name: Option<String>,
        pub avatar_url: Option<String>,
        pub html_url: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct RepoOwner {
        pub login: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct Repo {
        pub name: Option<String>,
        pub owner: Option<RepoOwner>,
        pub html_url: Option<String>,
        pub default_branch: Option<String>,
        pub created_at: Option<String>,
        pub updated_at: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct BranchCommit {
        pub sha: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct Branch {
        pub name: Option<String>,
        pub commit: Option<BranchCommit>,
        #[serde(default)]
        pub protected: bool,
    }

    #[derive(Deserialize)]
    pub(super) struct GitRef {
        #[serde(rename = "ref")]
        pub r#ref: Option<String>,
        pub sha: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct RefObject {
        pub sha: Option<String>,
    }

    /// A `GET /git/matching-refs/{ref}` entry: the fully-qualified ref name
    /// plus the object it points at.
    #[derive(Deserialize)]
    pub(super) struct MatchingRef {
        #[serde(rename = "ref")]
        pub r#ref: Option<String>,
        pub object: Option<RefObject>,
    }

    #[derive(Deserialize)]
    pub(super) struct Pull {
        pub number: u64,
        pub html_url: Option<String>,
        pub title: Option<String>,
        pub body: Option<String>,
        pub state: Option<String>,
        #[serde(default)]
        pub draft: bool,
        #[serde(default)]
        pub merged: bool,
        pub merged_at: Option<String>,
        pub mergeable: Option<bool>,
        pub mergeable_state: Option<String>,
        pub user: Option<User>,
        pub head: Option<GitRef>,
        pub base: Option<GitRef>,
        pub created_at: Option<String>,
        pub updated_at: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct Issue {
        pub number: u64,
        pub title: Option<String>,
        pub body: Option<String>,
        pub state: Option<String>,
        pub html_url: Option<String>,
        pub user: Option<User>,
        pub created_at: Option<String>,
        pub updated_at: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct Review {
        #[serde(default)]
        pub id: Option<u64>,
        pub user: Option<User>,
        pub state: Option<String>,
        pub body: Option<String>,
        pub submitted_at: Option<String>,
        #[serde(default)]
        pub commit_id: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct IssueComment {
        pub id: u64,
        pub user: Option<User>,
        pub body: Option<String>,
        pub created_at: Option<String>,
        pub html_url: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct ReviewComment {
        pub id: u64,
        pub body: Option<String>,
        pub path: Option<String>,
        pub line: Option<u64>,
        pub user: Option<User>,
        pub created_at: Option<String>,
        pub updated_at: Option<String>,
        pub in_reply_to_id: Option<u64>,
        pub html_url: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct CheckRun {
        pub name: Option<String>,
        pub status: Option<String>,
        pub conclusion: Option<String>,
        pub html_url: Option<String>,
        pub details_url: Option<String>,
        pub started_at: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct ReviewThreadComment {
        pub id: Option<String>,
        pub body: Option<String>,
        pub author: Option<User>,
        pub path: Option<String>,
        pub line: Option<u64>,
        #[serde(rename = "createdAt")]
        pub created_at: Option<String>,
    }

    #[derive(Deserialize)]
    pub(super) struct ReviewThreadComments {
        pub nodes: Vec<ReviewThreadComment>,
    }

    #[derive(Deserialize)]
    pub(super) struct ReviewThreadNode {
        pub id: Option<String>,
        #[serde(default, rename = "isResolved")]
        pub is_resolved: bool,
        pub comments: Option<ReviewThreadComments>,
    }
}

const REVIEW_DECISION_QUERY: &str = r"
query GetReviewDecision($owner: String!, $repo: String!, $prNumber: Int!) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $prNumber) {
      reviewDecision
    }
  }
}
";

/// Map the GraphQL `reviewDecision` payload to [`ReviewDecision`]. GitHub
/// reports `null` when the base branch has no review requirement; that (or
/// any unrecognized value) maps to `None`.
fn parse_review_decision(data: &Value) -> Option<ReviewDecision> {
    match data
        .pointer("/repository/pullRequest/reviewDecision")
        .and_then(Value::as_str)
    {
        Some("APPROVED") => Some(ReviewDecision::Approved),
        Some("CHANGES_REQUESTED") => Some(ReviewDecision::ChangesRequested),
        Some("REVIEW_REQUIRED") => Some(ReviewDecision::ReviewRequired),
        _ => None,
    }
}

/// The first page of a head-bound check observation. Both entrypoints drain
/// the connection through `graphql_with_all_checks` before trusting it.
const MERGE_REQUIREMENTS_QUERY: &str = r"
query GetMergeRequirements($owner: String!, $repo: String!, $prNumber: Int!, $checksCursor: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $prNumber) {
      headRefOid
      mergeStateStatus
      isInMergeQueue
      mergeQueueEntry {
        position
        state
        enqueuedAt
        estimatedTimeToMerge
        mergeQueue { entries { totalCount } }
        headCommit {
          statusCheckRollup {
            contexts(first: 100) {
              nodes {
                __typename
                ... on CheckRun { name conclusion completedAt detailsUrl }
                ... on StatusContext { context state createdAt targetUrl }
              }
            }
          }
        }
      }
      timelineItems(last: 1, itemTypes: [REMOVED_FROM_MERGE_QUEUE_EVENT]) {
        nodes {
          ... on RemovedFromMergeQueueEvent {
            createdAt
            reason
          }
        }
      }
      reviewDecision
      baseRefName
      commits(last: 1) {
        nodes {
          commit {
            oid
            committedDate
            statusCheckRollup {
              contexts(first: 100, after: $checksCursor) {
                pageInfo { hasNextPage endCursor }
                totalCount
                nodes {
                  __typename
                  ... on CheckRun {
                    name
                    status
                    conclusion
                    startedAt
                    detailsUrl
                    isRequired(pullRequestNumber: $prNumber)
                  }
                  ... on StatusContext {
                    context
                    state
                    targetUrl
                    isRequired(pullRequestNumber: $prNumber)
                  }
                }
              }
            }
          }
        }
      }
    }
  }
}
";

/// The merge-queue removal-event selection of [`MERGE_REQUIREMENTS_QUERY`],
/// verbatim, so the schema fallback can strip it. The `last: 1` timeline
/// window fetches only the LATEST removal event — the one the monitor diffs
/// on — in the same round trip as the rest of the probe.
const MERGE_QUEUE_TIMELINE_SELECTION: &str = "
      timelineItems(last: 1, itemTypes: [REMOVED_FROM_MERGE_QUEUE_EVENT]) {
        nodes {
          ... on RemovedFromMergeQueueEvent {
            createdAt
            reason
          }
        }
      }";

/// The merge-queue entry selection of [`MERGE_REQUIREMENTS_QUERY`] and
/// [`PR_OBSERVATION_QUERY`], verbatim, so the schema fallback can strip it:
/// the PR's queue position, entry state, enqueue time, the host's
/// time-to-merge estimate, the queue's size and the merge-group commit's
/// checks (to name a failed one), in the same round trip (`null` while the
/// PR is not queued; measured `rateLimit.cost` stays 1).
const MERGE_QUEUE_ENTRY_SELECTION: &str = "
      mergeQueueEntry {
        position
        state
        enqueuedAt
        estimatedTimeToMerge
        mergeQueue { entries { totalCount } }
        headCommit {
          statusCheckRollup {
            contexts(first: 100) {
              nodes {
                __typename
                ... on CheckRun { name conclusion completedAt detailsUrl }
                ... on StatusContext { context state createdAt targetUrl }
              }
            }
          }
        }
      }";

/// A per-PR `query` ([`MERGE_REQUIREMENTS_QUERY`] or
/// [`PR_OBSERVATION_QUERY`], which embed the selections verbatim) minus the
/// merge-queue selections (`isInMergeQueue`, the queue-entry selection and
/// the removal-event timeline items), for hosts whose GraphQL schema predates merge queues (older
/// GHES): GraphQL rejects the WHOLE query on an unknown field, so the read
/// retries once with this selection and the signals degrade to `None`
/// instead of failing the entire checklist. A schema lacking
/// `isInMergeQueue` also lacks `mergeQueueEntry` and
/// `RemovedFromMergeQueueEvent`, so all three go together.
fn without_merge_queue_selections(query: &str) -> String {
    query
        .replace(MERGE_QUEUE_ENTRY_SELECTION, "")
        .replace("\n      isInMergeQueue", "")
        .replace(MERGE_QUEUE_TIMELINE_SELECTION, "")
}

/// Merge-queue selection embedded in [`OPEN_PR_FILES_QUERY`], stripped on a
/// single fallback retry for hosts whose schema predates merge queues.
const OPEN_PR_FILES_MERGE_QUEUE_SELECTION: &str = " isInMergeQueue mergeQueueEntry { position }";

/// One page of a repository's open PRs with their changed paths and merge-queue
/// membership/position, for the overlapping-PR report: at most 100 PRs (most
/// recently updated first) and 100 files each, 10,100 nodes and one point of
/// the GraphQL quota.
const OPEN_PR_FILES_QUERY: &str = r"
query ListOpenPrFiles($owner: String!, $repo: String!) {
  repository(owner: $owner, name: $repo) {
    pullRequests(states:OPEN,first:100,orderBy:{field:UPDATED_AT,direction:DESC}) {
      totalCount
      nodes { number title url baseRefName changedFiles isInMergeQueue mergeQueueEntry { position } files(first:100) { nodes { path } } }
    }
  }
}";

/// Map [`OPEN_PR_FILES_QUERY`]'s `pullRequests` connection.
fn parse_open_pr_files(connection: &Value) -> Result<OpenPrFilesListing> {
    let invalid = |what: &str| Error::Decode(format!("open PR listing: {what}"));
    let nodes = connection
        .get("nodes")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("missing nodes"))?;
    let total = connection
        .get("totalCount")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid("missing totalCount"))?;
    let mut prs = Vec::with_capacity(nodes.len());
    for node in nodes {
        let text = |key: &str| node.get(key).and_then(Value::as_str).map(str::to_string);
        let number = node
            .get("number")
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid("PR without a number"))?;
        let files: Vec<String> = node
            .pointer("/files/nodes")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|f| f.get("path").and_then(Value::as_str).map(str::to_string))
            .collect();
        let changed = node.get("changedFiles").and_then(Value::as_u64);
        let is_in_merge_queue = node.get("isInMergeQueue").and_then(Value::as_bool);
        let merge_queue_position = if is_in_merge_queue == Some(true) {
            node.pointer("/mergeQueueEntry/position")
                .and_then(Value::as_u64)
                .filter(|&p| p > 0)
                .and_then(|p| u32::try_from(p).ok())
        } else {
            None
        };
        prs.push(OpenPrFiles {
            number,
            title: text("title").unwrap_or_default(),
            url: text("url").unwrap_or_default(),
            base_branch: text("baseRefName").ok_or_else(|| invalid("PR without a base"))?,
            files_complete: changed.is_some_and(|c| c <= files.len() as u64),
            files,
            is_in_merge_queue,
            merge_queue_position,
        });
    }
    Ok(OpenPrFilesListing {
        complete: total <= prs.len() as u64,
        prs,
    })
}

/// The PR monitor's folded per-poll read ([`SourceControl::pr_observation`]):
/// [`MERGE_REQUIREMENTS_QUERY`]'s selections plus the [`PullRequest`]
/// fields, the last window of reviews, the review-thread tally and the
/// conversation-comment count — ONE GraphQL request in place of the
/// `GET /pulls/{n}` + probe + `GET /pulls/{n}/reviews` + review-threads +
/// `GET /issues/{n}/comments` sequence. Measured against api.github.com on
/// a 21-review / 8-thread / 20-context PR: `rateLimit.cost` 1,
/// `nodeCount` 302 (the `totalCount`-only connections request no nodes).
///
/// Windows: `reviews(last: 100)` and `reviewThreads(first: 100)` are single
/// pages; `pageInfo` tells the caller when a PR outgrew them so it can take
/// the paged reads instead of trusting a truncated tally. Check contexts are
/// drained across pages with a consistent head before the observation returns.
///
/// Count parity: the `totalCount`s are unbounded, but the per-signal reads
/// they replace are not — `list_comments` is a single `per_page=100` page
/// and [`REVIEW_THREADS_QUERY`] selects `comments(first: 100)` per thread —
/// so the parse saturates each count at the same ceiling
/// ([`OBSERVED_COUNT_CEILING`]). Otherwise a poll that fell back to the
/// per-signal reads on a busy PR would report a different count for the
/// same forge state and fabricate a new-comment change.
const PR_OBSERVATION_QUERY: &str = r"
query GetPrObservation($owner: String!, $repo: String!, $prNumber: Int!, $checksCursor: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $prNumber) {
      number
      url
      title
      body
      state
      isDraft
      headRefName
      headRefOid
      headRepository { id }
      author { login }
      mergeable
      createdAt
      updatedAt
      mergeStateStatus
      isInMergeQueue
      mergeQueueEntry {
        position
        state
        enqueuedAt
        estimatedTimeToMerge
        mergeQueue { entries { totalCount } }
        headCommit {
          statusCheckRollup {
            contexts(first: 100) {
              nodes {
                __typename
                ... on CheckRun { name conclusion completedAt detailsUrl }
                ... on StatusContext { context state createdAt targetUrl }
              }
            }
          }
        }
      }
      timelineItems(last: 1, itemTypes: [REMOVED_FROM_MERGE_QUEUE_EVENT]) {
        nodes {
          ... on RemovedFromMergeQueueEvent {
            createdAt
            reason
          }
        }
      }
      reviewDecision
      baseRefName
      baseRef { target { oid } }
      commits(last: 1) {
        nodes {
          commit {
            oid
            committedDate
            statusCheckRollup {
              contexts(first: 100, after: $checksCursor) {
                pageInfo { hasNextPage endCursor }
                totalCount
                nodes {
                  __typename
                  ... on CheckRun {
                    name
                    status
                    conclusion
                    startedAt
                    detailsUrl
                    isRequired(pullRequestNumber: $prNumber)
                  }
                  ... on StatusContext {
                    context
                    state
                    targetUrl
                    isRequired(pullRequestNumber: $prNumber)
                  }
                }
              }
            }
          }
        }
      }
      reviews(last: 100) {
        pageInfo { hasPreviousPage }
        nodes { author { login } state submittedAt commit { oid } }
      }
      reviewThreads(first: 100) {
        pageInfo { hasNextPage }
        nodes {
          isResolved
          comments { totalCount }
        }
      }
      comments { totalCount }
    }
  }
}
";

/// Map the `pullRequest` node of [`PR_OBSERVATION_QUERY`] onto the same
/// [`PullRequest`] `GET /pulls/{n}` yields: GraphQL's `mergeable`
/// (`MERGEABLE`/`CONFLICTING`/`UNKNOWN`) becomes the REST tri-state bool,
/// `mergeStateStatus` lowercased IS REST `mergeable_state` (same value set),
/// and an empty `body` maps to `None` as REST reports it.
fn map_graphql_pull(pr: &Value) -> Result<PullRequest> {
    let text = |key: &str| pr.get(key).and_then(Value::as_str);
    let owned = |key: &str| text(key).unwrap_or_default().to_string();
    let number = pr
        .get("number")
        .and_then(Value::as_u64)
        .ok_or_else(|| Error::Decode("pullRequest node missing `number`".to_string()))?;
    let state = match text("state") {
        Some("MERGED") => PrState::Merged,
        Some("CLOSED") => PrState::Closed,
        _ => PrState::Open,
    };
    let mergeable = match text("mergeable") {
        Some("MERGEABLE") => Some(true),
        Some("CONFLICTING") => Some(false),
        _ => None,
    };
    Ok(PullRequest {
        number,
        url: owned("url"),
        title: owned("title"),
        body: text("body").filter(|b| !b.is_empty()).map(String::from),
        state,
        draft: pr.get("isDraft").and_then(Value::as_bool).unwrap_or(false),
        source_branch: owned("headRefName"),
        target_branch: owned("baseRefName"),
        author: graphql_login(pr.get("author")),
        mergeable,
        mergeable_state: text("mergeStateStatus").map(str::to_ascii_lowercase),
        head_sha: text("headRefOid").map(String::from),
        created_at: owned("createdAt"),
        updated_at: owned("updatedAt"),
    })
}

fn parse_ancestry_identity(pr: &Value) -> Option<PrAncestryIdentity> {
    let identity = PrAncestryIdentity {
        base_sha: pr.pointer("/baseRef/target/oid")?.as_str()?.to_string(),
        head_sha: pr.get("headRefOid")?.as_str()?.to_string(),
        target_branch: pr.get("baseRefName")?.as_str()?.to_string(),
        head_repository: pr
            .pointer("/headRepository/id")
            .and_then(Value::as_str)
            .map(str::to_string),
    };
    identity.is_valid().then_some(identity)
}

/// `author { login }` → login, `"unknown"` for a deleted account (`null`
/// author) — parity with the REST [`login_of`].
fn graphql_login(author: Option<&Value>) -> String {
    author
        .and_then(|a| a.get("login"))
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string()
}

/// The merge-requirement signals a merge-requirements-shaped GraphQL
/// payload carries (everything but the base branch's rules, which are a
/// separate REST read).
fn parse_merge_requirement_signals(data: &Value) -> MergeRequirementSignals {
    let pr = data.pointer("/repository/pullRequest");
    let rollup = data
        .pointer(ROLLUP_CONTEXTS_POINTER)
        .and_then(Value::as_array);
    MergeRequirementSignals {
        merge_state_status: pr
            .and_then(|p| p.get("mergeStateStatus"))
            .and_then(Value::as_str)
            .map(String::from),
        review_decision: parse_review_decision(data),
        checks: rollup
            .map(|nodes| nodes.iter().filter_map(map_rollup_context).collect())
            .unwrap_or_default(),
        checks_known: rollup.is_some(),
        checks_head_sha: pr
            .and_then(|p| p.get("headRefOid"))
            .and_then(Value::as_str)
            .map(String::from),
        head_committed_at: parse_head_committed_at(data),
        branch_rules: None,
        // Absent on hosts that do not report it: degrades to `None`.
        is_in_merge_queue: pr
            .and_then(|p| p.get("isInMergeQueue"))
            .and_then(Value::as_bool),
        merge_queue_removal: parse_merge_queue_removal(pr),
        merge_queue_entry: parse_merge_queue_entry(pr),
    }
}

/// The `reviews(last: 100)` window of [`PR_OBSERVATION_QUERY`] as
/// [`Review`]s (bodies are not selected), or `None` when `hasPreviousPage`
/// says the PR has more reviews than the window carries.
fn parse_observed_reviews(pr: &Value) -> Option<Vec<Review>> {
    let reviews = pr.get("reviews")?;
    if reviews
        .pointer("/pageInfo/hasPreviousPage")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return None;
    }
    let nodes = reviews.get("nodes").and_then(Value::as_array)?;
    Some(
        nodes
            .iter()
            .map(|r| Review {
                author: graphql_login(r.get("author")),
                verdict: verdict_from_state(r.get("state").and_then(Value::as_str).unwrap_or("")),
                body: None,
                submitted_at: r
                    .get("submittedAt")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                // `databaseId` is a 32-bit GraphQL Int that current review
                // ids overflow, and `fullDatabaseId` is missing on older GHES
                // schemas, so this window carries no id; consumers key
                // reviews on `submitted_at`, which both read paths report.
                id: None,
                commit_sha: r
                    .pointer("/commit/oid")
                    .and_then(Value::as_str)
                    .filter(|sha| !sha.is_empty())
                    .map(String::from),
            })
            .collect(),
    )
}

/// The ceiling a folded `totalCount` saturates at so it equals what the
/// per-signal read reports: one `per_page=100` page of conversation
/// comments, `comments(first: 100)` per review thread.
const OBSERVED_COUNT_CEILING: i64 = REST_MAX_PER_PAGE as i64;

/// A `{ totalCount }` selection saturated at [`OBSERVED_COUNT_CEILING`];
/// `0` when absent.
fn observed_count(connection: Option<&Value>) -> i64 {
    connection
        .and_then(|c| c.get("totalCount"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .min(OBSERVED_COUNT_CEILING)
}

/// The `reviewThreads(first: 100)` window of [`PR_OBSERVATION_QUERY`] as a
/// [`ReviewThreadTally`], or `None` when `hasNextPage` says the PR has more
/// threads than the window carries. Each thread's comment count saturates
/// at [`OBSERVED_COUNT_CEILING`], as the paged read's `comments(first: 100)`
/// does.
fn parse_observed_threads(pr: &Value) -> Option<ReviewThreadTally> {
    let threads = pr.get("reviewThreads")?;
    if threads
        .pointer("/pageInfo/hasNextPage")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return None;
    }
    let nodes = threads.get("nodes").and_then(Value::as_array)?;
    let mut tally = ReviewThreadTally::default();
    for thread in nodes {
        tally.review_comment_count += observed_count(thread.get("comments"));
        if !thread
            .get("isResolved")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            tally.unresolved += 1;
        }
    }
    Some(tally)
}

/// True when a merge-requirements probe error is GraphQL rejecting one of the
/// merge-queue selections as unknown (the schema-validation wording is
/// `Field 'isInMergeQueue' doesn't exist on type 'PullRequest'`, and a schema
/// without merge queues likewise rejects the `RemovedFromMergeQueueEvent`
/// timeline selection; octocrab folds GraphQL errors into their message text,
/// which [`From`] maps onto [`Error::Api`]). Any other error — auth, rate
/// limit (a `RATE_LIMIT` envelope maps onto [`Error::RateLimited`], never
/// `Api`), network — stays a hard failure.
fn merge_queue_field_unsupported(err: &Error) -> bool {
    // Case-insensitive: covers `isInMergeQueue`, `mergeQueueEntry`, the
    // nested `MergeQueueEntry` / `MergeQueue` types (a host lacking one of
    // the entry's fields names its type), `RemovedFromMergeQueueEvent`, and
    // a field error whose `path` runs through the entry selection.
    matches!(
        err,
        Error::Api(msg) if {
            let msg = msg.to_ascii_lowercase();
            msg.contains("mergequeue") || msg.contains("merge_queue")
        }
    )
}

/// Extract the PR's merge-queue entry from the probe's `mergeQueueEntry`
/// selection. `None` when the PR is not queued (`null`), the host does not
/// report the selection (schema fallback), or the node lacks a usable
/// `position`; every other key degrades to `None` on its own.
fn parse_merge_queue_entry(pr: Option<&Value>) -> Option<MergeQueueEntry> {
    let entry = pr?.get("mergeQueueEntry")?;
    let position = u32::try_from(entry.get("position")?.as_u64()?).ok()?;
    Some(MergeQueueEntry {
        position,
        queue_size: entry
            .pointer("/mergeQueue/entries/totalCount")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok()),
        state: entry
            .get("state")
            .and_then(Value::as_str)
            .map(str::to_ascii_lowercase),
        enqueued_at: entry
            .get("enqueuedAt")
            .and_then(Value::as_str)
            .map(String::from),
        estimated_time_to_merge: entry.get("estimatedTimeToMerge").and_then(Value::as_u64),
        failed_check: parse_merge_group_failed_check(entry),
    })
}

/// The merge-group commit's first failed check, from the entry's
/// `headCommit.statusCheckRollup` selection: of the checks with a failing
/// conclusion, the one that finished earliest (a fail-fast job cancels the
/// others after it; a gate job fails last). A check without a finish time
/// sorts after the timed ones, and on a tie a non-cancelled failure wins.
/// `None` when nothing failed or the rollup is absent.
fn parse_merge_group_failed_check(entry: &Value) -> Option<Box<MergeGroupFailedCheck>> {
    const FAILING: [&str; 6] = [
        "failure",
        "timed_out",
        "cancelled",
        "startup_failure",
        "action_required",
        "error",
    ];
    let nodes = entry
        .pointer("/headCommit/statusCheckRollup/contexts/nodes")?
        .as_array()?;
    nodes
        .iter()
        .filter_map(|node| {
            let str_at = |key: &str| node.get(key).and_then(Value::as_str);
            let (name, conclusion, at, url) = match str_at("__typename")? {
                "CheckRun" => (
                    str_at("name")?,
                    str_at("conclusion")?,
                    str_at("completedAt"),
                    str_at("detailsUrl"),
                ),
                "StatusContext" => (
                    str_at("context")?,
                    str_at("state")?,
                    str_at("createdAt"),
                    str_at("targetUrl"),
                ),
                _ => return None,
            };
            let conclusion = conclusion.to_ascii_lowercase();
            FAILING
                .contains(&conclusion.as_str())
                .then_some((at, name, conclusion, url))
        })
        .min_by_key(|(at, _, conclusion, _)| (at.is_none(), *at, conclusion == "cancelled"))
        .map(|(_, name, conclusion, url)| {
            Box::new(MergeGroupFailedCheck {
                name: name.to_string(),
                conclusion,
                url: url.filter(|u| !u.is_empty()).map(String::from),
            })
        })
}

/// Extract the PR's latest merge-queue removal event from the probe's
/// `timelineItems` selection. `None` when the host does not report the
/// selection (schema fallback), the PR was never ejected, or the node lacks
/// `createdAt`; a missing `reason` degrades to `None` on the event instead.
fn parse_merge_queue_removal(pr: Option<&Value>) -> Option<MergeQueueRemoval> {
    let nodes = pr?.pointer("/timelineItems/nodes")?.as_array()?;
    nodes.iter().rev().find_map(|node| {
        Some(MergeQueueRemoval {
            at: node.get("createdAt")?.as_str()?.to_string(),
            reason: node.get("reason").and_then(Value::as_str).map(String::from),
        })
    })
}

/// The PR's last commit in the merge-requirements-shaped GraphQL payload.
const HEAD_COMMIT_POINTER: &str = "/repository/pullRequest/commits/nodes/0/commit";

/// The head commit's `committedDate`, only when the commit node IS the PR's
/// head (`oid == headRefOid`): a commit time read off any other commit would
/// start the never-started-CI clock for the wrong head.
fn parse_head_committed_at(data: &Value) -> Option<String> {
    let head = data
        .pointer("/repository/pullRequest/headRefOid")
        .and_then(Value::as_str)?;
    let commit = data.pointer(HEAD_COMMIT_POINTER)?;
    if commit.get("oid").and_then(Value::as_str) != Some(head) {
        return None;
    }
    commit
        .get("committedDate")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(String::from)
}

/// The GraphQL pointer to the PR's status-check rollup contexts (the last
/// commit on the PR is its head).
const ROLLUP_CONTEXTS_POINTER: &str =
    "/repository/pullRequest/commits/nodes/0/commit/statusCheckRollup/contexts/nodes";

/// Map a legacy commit-status `state` (`StatusState`) onto [`CheckState`].
/// `EXPECTED`/`PENDING` are still running; `ERROR`/`FAILURE` fail.
fn derive_status_context_state(state: &str) -> CheckState {
    match state {
        "SUCCESS" => CheckState::Success,
        "EXPECTED" | "PENDING" => CheckState::Pending,
        _ => CheckState::Failure,
    }
}

/// Map one `statusCheckRollup.contexts` node onto a [`RollupCheck`]. GraphQL
/// `CheckRun` carries `status`/`conclusion` in `SCREAMING_SNAKE_CASE` (unlike
/// the lowercase REST payload [`derive_check_state`] expects), so the values
/// are lowercased before mapping; `StatusContext` uses the legacy `state`.
fn map_rollup_context(value: &Value) -> Option<RollupCheck> {
    let is_required = value
        .get("isRequired")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let text = |key: &str| value.get(key).and_then(Value::as_str).map(String::from);
    match value.get("__typename").and_then(Value::as_str) {
        Some("StatusContext") => Some(RollupCheck {
            name: value
                .get("context")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            kind: RollupCheckKind::StatusContext,
            state: derive_status_context_state(
                value
                    .get("state")
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
            ),
            is_required,
            url: text("targetUrl"),
            started_at: None,
        }),
        Some("CheckRun") => {
            let status = value
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_ascii_lowercase();
            let conclusion = value
                .get("conclusion")
                .and_then(Value::as_str)
                .map(str::to_ascii_lowercase);
            Some(RollupCheck {
                name: value
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                kind: RollupCheckKind::CheckRun,
                state: derive_check_state(&status, conclusion.as_deref()),
                is_required,
                url: text("detailsUrl"),
                started_at: text("startedAt"),
            })
        }
        _ => None,
    }
}

/// A malformed/partial policy must never become a cacheable empty ruleset.
/// Unknown future rule types remain ignored, matching the existing projection.
fn validate_branch_rules(value: &Value) -> Result<()> {
    let invalid = || Error::Decode("incomplete branch rules response".into());
    let items = value.as_array().ok_or_else(invalid)?;
    for item in items {
        let kind = item
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?;
        let params = item.get("parameters");
        match kind {
            "pull_request" => {
                if params
                    .and_then(|p| p.get("required_approving_review_count"))
                    .and_then(Value::as_u64)
                    .is_none()
                    || params
                        .and_then(|p| p.get("required_review_thread_resolution"))
                        .and_then(Value::as_bool)
                        .is_none()
                {
                    return Err(invalid());
                }
            }
            "required_status_checks" => {
                let checks = params
                    .and_then(|p| p.get("required_status_checks"))
                    .and_then(Value::as_array)
                    .ok_or_else(invalid)?;
                if checks
                    .iter()
                    .any(|c| c.get("context").and_then(Value::as_str).is_none())
                {
                    return Err(invalid());
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Map the `GET /repos/{o}/{r}/rules/branches/{branch}` payload (a flat array
/// of the rules that apply to the branch) onto the merge-relevant subset.
/// Unknown rule types are ignored; the strictest value wins when several
/// rulesets impose the same rule.
fn map_branch_rules(value: &Value) -> BranchRules {
    let mut rules = BranchRules::default();
    let Some(items) = value.as_array() else {
        return rules;
    };
    for item in items {
        let params = item.get("parameters");
        match item.get("type").and_then(Value::as_str) {
            Some("pull_request") => {
                if let Some(count) = params
                    .and_then(|p| p.get("required_approving_review_count"))
                    .and_then(Value::as_u64)
                {
                    let count = u32::try_from(count).unwrap_or(u32::MAX);
                    rules.required_approving_review_count = Some(
                        rules
                            .required_approving_review_count
                            .map_or(count, |prev| prev.max(count)),
                    );
                }
                if let Some(required) = params
                    .and_then(|p| p.get("required_review_thread_resolution"))
                    .and_then(Value::as_bool)
                {
                    rules.required_conversation_resolution =
                        Some(rules.required_conversation_resolution.unwrap_or(false) || required);
                }
            }
            Some("required_status_checks") => {
                let checks = params
                    .and_then(|p| p.get("required_status_checks"))
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                for check in checks {
                    if let Some(context) = check.get("context").and_then(Value::as_str) {
                        if !rules.required_status_checks.iter().any(|c| c == context) {
                            rules.required_status_checks.push(context.to_string());
                        }
                    }
                }
            }
            _ => {}
        }
    }
    rules
}

const REVIEW_THREADS_QUERY: &str = r"
query GetReviewThreads($owner: String!, $repo: String!, $prNumber: Int!, $first: Int!, $after: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $prNumber) {
      reviewThreads(first: $first, after: $after) {
        pageInfo { hasNextPage endCursor }
        nodes {
          id
          isResolved
          comments(first: 100) {
            nodes { id body author { login } path line createdAt }
          }
        }
      }
    }
  }
}
";

#[async_trait]
impl SourceControl for GitHubSourceControl {
    fn cache_scope(&self) -> Option<crate::cache_scope::CacheScope> {
        Some(self.cache_scope.clone())
    }

    fn provider_id(&self) -> &'static str {
        "github"
    }

    fn capabilities(&self) -> ScCapabilities {
        GITHUB_CAPABILITIES
    }

    async fn check_auth(&self) -> Result<AuthStatus> {
        match self
            .client()
            .get::<Value, _, ()>("/user", None::<&()>)
            .await
        {
            Ok(user) => Ok(AuthStatus {
                authenticated: true,
                login: user.get("login").and_then(Value::as_str).map(String::from),
                scopes: Vec::new(),
            }),
            Err(_) => Ok(AuthStatus {
                authenticated: false,
                login: None,
                scopes: Vec::new(),
            }),
        }
    }

    async fn rate_limit_status(&self) -> Result<RateLimitStatus> {
        // GitHub explicitly makes request headers authoritative over its
        // quota overview: https://docs.github.com/en/rest/rate-limit/rate-limit.
        // These small reads cost at most one point per resource; never query
        // PR details merely to decide whether to resume them. Bypass HTTP
        // caches; the shared gate bounds how often these reads can run.
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CACHE_CONTROL,
            http::HeaderValue::from_static("no-cache"),
        );
        let rest = self
            .quota_client()
            ._get_with_headers("/user", Some(headers))
            .await?;
        let core = enforced_quota(rest.headers(), "core");
        let core = if rest.status().is_success() || core.remaining == Some(0) {
            core
        } else {
            RateLimitStatus::default()
        };
        let _body = self.quota_client().body_to_string(rest).await?;
        let graphql = self
            .quota_client()
            ._post(
                "/graphql",
                Some(&json!({"query": "query { rateLimit { remaining } }"})),
            )
            .await?;
        let quota = enforced_quota(graphql.headers(), "graphql");
        let quota = if graphql.status().is_success() || quota.remaining == Some(0) {
            quota
        } else {
            RateLimitStatus::default()
        };
        let _body = self.quota_client().body_to_string(graphql).await?;
        Ok(pr_read_quota(core, quota))
    }

    fn rate_limit_probe_interval(&self) -> Duration {
        Duration::from_secs(60)
    }

    async fn get_user(&self) -> Result<UserIdentity> {
        let v: Value = self.client().get("/user", None::<&()>).await?;
        map_user_identity(v)
    }

    async fn get_user_by_login(&self, login: &str) -> Result<UserIdentity> {
        let login = login.trim();
        if login.is_empty() || login.contains('/') {
            return Err(Error::NotFound(format!("github user {login:?}")));
        }
        let v: Value = self
            .client()
            .get(format!("/users/{login}"), None::<&()>)
            .await?;
        map_user_identity(v)
    }

    async fn get_proof_gist(&self, gist_id: &str) -> Result<crate::identity_proof::ProofGistView> {
        let gist_id = gist_id.trim();
        if gist_id.is_empty() || !gist_id.chars().all(|c| c.is_ascii_alphanumeric()) {
            return Err(Error::NotFound(format!("gist {gist_id:?}")));
        }
        let v: Value = self
            .client()
            .get(format!("/gists/{gist_id}"), None::<&()>)
            .await?;
        crate::identity_proof::proof_gist_view(&v)
    }

    async fn search_users(&self, query: &str, limit: u8) -> Result<Vec<UserIdentity>> {
        let search_query = build_user_search_query(query);
        if search_query.is_empty() {
            return Ok(Vec::new());
        }
        let params: Vec<(&str, String)> =
            vec![("q", search_query), ("per_page", limit.max(1).to_string())];
        let v: Value = self.client().get("/search/users", Some(&params)).await?;
        let items: Vec<Value> = serde_json::from_value(
            v.get("items")
                .cloned()
                .unwrap_or_else(|| Value::Array(Vec::new())),
        )?;
        items.into_iter().map(map_user_identity).collect()
    }

    async fn list_repos(&self, page: PageParams) -> Result<Page<Repo>> {
        let per_page = rest_per_page(page.limit);
        let page_no = rest_page(page.cursor.as_deref());
        let params: Vec<(&str, String)> = vec![
            ("per_page", per_page.to_string()),
            ("page", page_no.to_string()),
            ("sort", "updated".to_string()),
        ];
        let v: Value = self.client().get("/user/repos", Some(&params)).await?;
        let items: Vec<Value> = serde_json::from_value(v)?;
        let fetched = items.len();
        let repos = items
            .into_iter()
            .map(map_repo)
            .collect::<Result<Vec<_>>>()?;
        Ok(Page {
            items: repos,
            next_cursor: rest_next_cursor(page_no, fetched, per_page),
        })
    }

    async fn search_repos(&self, query: &str, page: PageParams) -> Result<Page<Repo>> {
        let search_query = build_repo_search_query(query);
        if search_query.is_empty() {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        }
        let per_page = rest_per_page(page.limit);
        let page_no = rest_page(page.cursor.as_deref());
        let params: Vec<(&str, String)> = vec![
            ("q", search_query),
            ("sort", "stars".to_string()),
            ("order", "desc".to_string()),
            ("per_page", per_page.to_string()),
            ("page", page_no.to_string()),
        ];
        let v: Value = self
            .client()
            .get("/search/repositories", Some(&params))
            .await?;
        let items: Vec<Value> = serde_json::from_value(
            v.get("items")
                .cloned()
                .unwrap_or_else(|| Value::Array(Vec::new())),
        )?;
        let fetched = items.len();
        let repos = items
            .into_iter()
            .map(map_repo)
            .collect::<Result<Vec<_>>>()?;
        Ok(Page {
            items: repos,
            next_cursor: rest_next_cursor(page_no, fetched, per_page),
        })
    }

    async fn get_repo(&self, owner: &str, name: &str) -> Result<Repo> {
        let route = format!("/repos/{owner}/{name}");
        let v: Value = self.client().get(&route, None::<&()>).await?;
        map_repo(v)
    }

    async fn list_repo_owners(&self) -> Result<Vec<RepoOwner>> {
        let user = self.get_user().await?;
        let mut owners = vec![RepoOwner {
            login: user.login,
            kind: RepoOwnerKind::User,
            avatar_url: user.avatar_url,
        }];
        for page_no in 1..=OWNER_ORG_MAX_PAGES {
            let params: Vec<(&str, String)> = vec![
                ("per_page", OWNER_ORG_PAGE_SIZE.to_string()),
                ("page", page_no.to_string()),
            ];
            let v: Value = self.client().get("/user/orgs", Some(&params)).await?;
            let items: Vec<Value> = serde_json::from_value(v)?;
            let fetched = items.len();
            for item in items {
                let org: dto::UserFull = serde_json::from_value(item)?;
                if let Some(login) = org.login.filter(|l| !l.is_empty()) {
                    owners.push(RepoOwner {
                        login,
                        kind: RepoOwnerKind::Organization,
                        avatar_url: org.avatar_url,
                    });
                }
            }
            if fetched < OWNER_ORG_PAGE_SIZE {
                break;
            }
        }
        Ok(owners)
    }

    async fn create_repo(&self, input: NewRepo) -> Result<Repo> {
        let mut body = json!({
            "name": input.name,
            "private": input.private,
            "auto_init": true,
        });
        if let Some(description) = input
            .description
            .as_deref()
            .map(str::trim)
            .filter(|d| !d.is_empty())
        {
            body["description"] = json!(description);
        }
        let login = self.get_user().await?.login;
        // The authenticated account uses `POST /user/repos`; any other owner
        // is an organization (`POST /orgs/{owner}/repos`).
        let route = if RepoRef::new(&input.owner, &input.name) == RepoRef::new(&login, &input.name)
        {
            "/user/repos".to_string()
        } else {
            format!("/orgs/{}/repos", input.owner)
        };
        match self.client().post::<_, Value>(route, Some(&body)).await {
            Ok(v) => map_repo(v),
            // Only a `422` may mean "taken", and only when the repository
            // can then be read; GitHub's error text is never parsed.
            Err(octocrab::Error::GitHub { ref source, .. })
                if source.status_code.as_u16() == 422
                    && self.get_repo(&input.owner, &input.name).await.is_ok() =>
            {
                Err(Error::NameTaken(format!("{}/{}", input.owner, input.name)))
            }
            Err(e) => Err(Error::from(e)),
        }
    }

    async fn list_remote_branches(
        &self,
        owner: &str,
        name: &str,
        prefix: Option<&str>,
        page: PageParams,
    ) -> Result<Page<Branch>> {
        let per_page = rest_per_page(page.limit);
        let page_no = rest_page(page.cursor.as_deref());
        let params: Vec<(&str, String)> = vec![
            ("per_page", per_page.to_string()),
            ("page", page_no.to_string()),
        ];
        if let Some(prefix) = prefix.filter(|p| !p.is_empty()) {
            // Server-side prefix search via the git refs API
            // (`GET /git/matching-refs/heads/{prefix}`). GitHub ignores
            // `per_page`/`page` on this endpoint and returns the entire
            // match set (github/docs#3863), so the `(page, per_page)`
            // window is applied client-side over the deterministic
            // (ref-ordered) full set after the defensive non-`refs/heads/`
            // filter.
            let route = format!(
                "/repos/{owner}/{name}/git/matching-refs/heads/{}",
                encode_path_segments(prefix)
            );
            let v: Value = self.client().get(&route, None::<&()>).await?;
            let items: Vec<Value> = serde_json::from_value(v)?;
            let branches: Vec<Branch> = items
                .into_iter()
                .map(map_matching_ref)
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .flatten()
                .collect();
            return Ok(page_full_set(branches, page_no, per_page));
        }
        let route = format!("/repos/{owner}/{name}/branches");
        let v: Value = self.client().get(&route, Some(&params)).await?;
        let items: Vec<Value> = serde_json::from_value(v)?;
        let fetched = items.len();
        let branches = items
            .into_iter()
            .map(map_branch)
            .collect::<Result<Vec<_>>>()?;
        Ok(Page {
            items: branches,
            next_cursor: rest_next_cursor(page_no, fetched, per_page),
        })
    }

    async fn get_file_content(
        &self,
        repo: &RepoRef,
        path: &str,
        git_ref: Option<&str>,
    ) -> Result<Option<String>> {
        let route = Self::repo_path(repo, &format!("/contents/{}", encode_path_segments(path)));
        let params: Option<Vec<(&str, String)>> = git_ref.map(|r| vec![("ref", r.to_string())]);
        let v: Value = match self.client().get(&route, params.as_ref()).await {
            Ok(v) => v,
            Err(e) => {
                // 404 (file/repo/ref absent) is the graceful "no such file"
                // outcome, not an error.
                return match Error::from(e) {
                    Error::NotFound(_) => Ok(None),
                    other => Err(other),
                };
            }
        };
        decode_contents_file(&v).map(Some)
    }

    async fn create_pr(&self, repo: &RepoRef, input: NewPullRequest) -> Result<PullRequest> {
        let body = json!({
            "title": input.title,
            "head": input.source_branch,
            "base": input.target_branch,
            "body": input.body.unwrap_or_default(),
            "draft": input.draft,
        });
        let route = Self::repo_path(repo, "/pulls");
        let v: Value = self.client().post(route, Some(&body)).await?;
        map_pull(v)
    }

    async fn get_pr(&self, repo: &RepoRef, number: u64) -> Result<PullRequest> {
        let route = Self::repo_path(repo, &format!("/pulls/{number}"));
        let v: Value = self.client().get(&route, None::<&()>).await?;
        map_pull(v)
    }

    async fn list_prs(&self, repo: &RepoRef, query: PrQuery) -> Result<Page<PullRequest>> {
        let per_page = rest_per_page(query.limit.unwrap_or(30));
        let page_no = rest_page(query.cursor.as_deref());
        let search = search_term(query.search.as_deref());
        if query.involvement.is_some() || search.is_some() || !query.extra_repos.is_empty() {
            // GitHub's `/pulls` listing cannot express assignee/review-requested/
            // involves @me, free text, or a multi-repo scope, so route those
            // queries through `/search/issues` (parity with the FE
            // `searchGitHubPullRequests`).
            let state = match query.state {
                Some(PrState::Open) => "open",
                Some(PrState::Closed) => "closed",
                Some(PrState::Merged) => "merged",
                None => "all",
            };
            let scope = search_scope(repo, &query.extra_repos);
            let items = self
                .search_issues_scoped(
                    &scope,
                    |repos| build_pr_search_query(repos, state, query.involvement, search),
                    per_page,
                    page_no,
                )
                .await?;
            let fetched = items.len();
            let prs = items
                .into_iter()
                .map(map_pull)
                .collect::<Result<Vec<_>>>()?;
            return Ok(Page {
                items: prs,
                next_cursor: rest_next_cursor(page_no, fetched, per_page),
            });
        }
        let (raw, next_cursor) = self.list_pulls_rest(repo, &query).await?;
        let prs = raw.into_iter().map(map_pull).collect::<Result<Vec<_>>>()?;
        let items = match &query.author {
            Some(author) => prs.into_iter().filter(|p| &p.author == author).collect(),
            None => prs,
        };
        Ok(Page { items, next_cursor })
    }

    /// Open PRs whose head is `head_ref` in the workspace repository owner's
    /// account (intent-hq/intent#8010). GitHub's REST `head=<owner>:<branch>`
    /// filter is applied server-side on the head repository owner (not the PR
    /// author), so other forks' same-name heads (`main`, `patch-1`) neither
    /// fill the page nor match. A PR from another owner's fork is never this
    /// workspace's: the workspace tracks no separate push identity.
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
                    head: Some(format!("{}:{head_ref}", repo.owner)),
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

    /// One page of open PRs whose head repository is owned by `repo.owner`
    /// (intent-hq/intent#8010): another fork's same-name branch is never the
    /// workspace's. A head whose repository was deleted (`head.repo: null`)
    /// is excluded; a payload without `head.repo` at all carries no owner
    /// evidence and is kept, as before.
    async fn list_own_open_prs(
        &self,
        repo: &RepoRef,
        cursor: Option<String>,
    ) -> Result<Page<PullRequest>> {
        let query = PrQuery {
            state: Some(PrState::Open),
            limit: Some(100),
            cursor,
            ..PrQuery::default()
        };
        let (raw, next_cursor) = self.list_pulls_rest(repo, &query).await?;
        let items = raw
            .into_iter()
            .filter(|pr| head_owned_by(pr, repo))
            .map(map_pull)
            .collect::<Result<Vec<_>>>()?;
        Ok(Page { items, next_cursor })
    }

    async fn list_org_prs(&self, org: &str, query: PrQuery) -> Result<Page<PullRequest>> {
        // Validate at the engine boundary too: the owner is search syntax,
        // not free text, and must never inject qualifiers into the query.
        if org.is_empty()
            || org.len() > 39
            || !org.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(Error::Config("org must be a GitHub owner slug".into()));
        }
        if !query.extra_repos.is_empty()
            || query.base.is_some()
            || query.head.is_some()
            || query.author.is_some()
        {
            return Err(Error::Config(
                "organization PR search does not accept repository filters".into(),
            ));
        }
        let state = match query.state {
            Some(PrState::Open) => "open",
            Some(PrState::Closed) => "closed",
            Some(PrState::Merged) => "merged",
            None => "all",
        };
        let per_page = rest_per_page(query.limit.unwrap_or(30));
        let page_no = rest_page(query.cursor.as_deref());
        let q = build_pr_search_with_scope(
            &format!("user:{org}"),
            state,
            query.involvement,
            query.search.as_deref(),
        );
        let response = self.search_issues_response(q, per_page, page_no).await?;
        if response.get("incomplete_results").and_then(Value::as_bool) == Some(true) {
            return Err(Error::Api(
                "GitHub organization search returned incomplete results; retry or narrow the query"
                    .into(),
            ));
        }
        let items: Vec<Value> =
            serde_json::from_value(response.get("items").cloned().unwrap_or_else(|| json!([])))?;
        let next_cursor = rest_next_cursor(page_no, items.len(), per_page);
        Ok(Page {
            items: items
                .into_iter()
                .map(map_pull)
                .collect::<Result<Vec<_>>>()?,
            next_cursor,
        })
    }

    async fn update_pr(&self, repo: &RepoRef, number: u64, patch: PrPatch) -> Result<PullRequest> {
        let mut body = serde_json::Map::new();
        if let Some(title) = patch.title {
            body.insert("title".into(), json!(title));
        }
        if let Some(b) = patch.body {
            body.insert("body".into(), json!(b));
        }
        if let Some(base) = patch.target_branch {
            body.insert("base".into(), json!(base));
        }
        match patch.state {
            Some(PrState::Open) => {
                body.insert("state".into(), json!("open"));
            }
            Some(PrState::Closed | PrState::Merged) => {
                body.insert("state".into(), json!("closed"));
            }
            None => {}
        }
        let route = Self::repo_path(repo, &format!("/pulls/{number}"));
        let v: Value = self
            .client()
            .patch(route, Some(&Value::Object(body)))
            .await?;
        map_pull(v)
    }

    async fn merge_pr(
        &self,
        repo: &RepoRef,
        number: u64,
        method: MergeMethod,
        options: MergeOptions,
    ) -> Result<MergeOutcome> {
        let mut body = serde_json::Map::new();
        body.insert(
            "merge_method".into(),
            json!(match method {
                MergeMethod::Merge => "merge",
                MergeMethod::Squash => "squash",
                MergeMethod::Rebase => "rebase",
            }),
        );
        if let Some(title) = options.commit_title {
            body.insert("commit_title".into(), json!(title));
        }
        if let Some(message) = options.commit_message {
            body.insert("commit_message".into(), json!(message));
        }
        let route = Self::repo_path(repo, &format!("/pulls/{number}/merge"));
        let v: Value = self.client().put(route, Some(&Value::Object(body))).await?;
        Ok(MergeOutcome {
            merged: v.get("merged").and_then(Value::as_bool).unwrap_or(false),
            message: v
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            sha: v.get("sha").and_then(Value::as_str).map(String::from),
        })
    }

    async fn mergeability(&self, repo: &RepoRef, number: u64) -> Result<Mergeability> {
        let route = Self::repo_path(repo, &format!("/pulls/{number}"));
        let v: Value = self.client().get(&route, None::<&()>).await?;
        map_mergeability(v)
    }

    async fn update_branch(&self, repo: &RepoRef, number: u64) -> Result<()> {
        let route = Self::repo_path(repo, &format!("/pulls/{number}/update-branch"));
        let _: Value = self.client().put(route, None::<&()>).await?;
        Ok(())
    }

    async fn submit_review(
        &self,
        repo: &RepoRef,
        number: u64,
        verdict: ReviewVerdict,
        body: Option<String>,
    ) -> Result<Review> {
        let mut payload = serde_json::Map::new();
        payload.insert("event".into(), json!(verdict_event(verdict)));
        if let Some(b) = body {
            payload.insert("body".into(), json!(b));
        }
        let route = Self::repo_path(repo, &format!("/pulls/{number}/reviews"));
        let v: Value = self
            .client()
            .post(route, Some(&Value::Object(payload)))
            .await?;
        map_review(v)
    }

    async fn pull_files(
        &self,
        repo: &RepoRef,
        number: u64,
        page: PageParams,
    ) -> Result<PullRequestFilesPage> {
        let per_page = rest_per_page(page.limit);
        let page_no = rest_page(page.cursor.as_deref());
        let route = Self::repo_path(repo, &format!("/pulls/{number}/files"));
        let params = [
            ("per_page", per_page.to_string()),
            ("page", page_no.to_string()),
        ];
        let items: Vec<PullRequestFile> = self.client().get(&route, Some(&params)).await?;
        // GitHub never serves more than 3,000 PR files. Treat reaching that
        // boundary conservatively as incomplete, even when it is exactly full.
        let truncated = page_no
            .saturating_sub(1)
            .saturating_mul(per_page)
            .saturating_add(items.len() as u64)
            >= 3_000;
        let next_cursor = if truncated {
            None
        } else {
            rest_next_cursor(page_no, items.len(), per_page)
        };
        Ok(PullRequestFilesPage {
            items,
            next_cursor,
            truncated,
        })
    }

    async fn pull_reviews(
        &self,
        repo: &RepoRef,
        number: u64,
        page: PageParams,
    ) -> Result<Page<PullRequestReview>> {
        let per_page = rest_per_page(page.limit);
        let page_no = rest_page(page.cursor.as_deref());
        let route = Self::repo_path(repo, &format!("/pulls/{number}/reviews"));
        let params = [
            ("per_page", per_page.to_string()),
            ("page", page_no.to_string()),
        ];
        let rows: Vec<Value> = self.client().get(&route, Some(&params)).await?;
        let next_cursor = rest_next_cursor(page_no, rows.len(), per_page);
        let items = rows.into_iter().map(|row| {
            serde_json::from_value(json!({
                "id": row["id"], "author": row.pointer("/user/login").and_then(Value::as_str).unwrap_or(""),
                "state": row["state"], "body": row["body"], "submittedAt": row["submitted_at"], "url": row["html_url"],
            })).map_err(Error::from)
        }).collect::<Result<Vec<PullRequestReview>>>()?;
        Ok(Page { items, next_cursor })
    }

    async fn list_reviews(&self, repo: &RepoRef, number: u64) -> Result<Vec<Review>> {
        let route = Self::repo_path(repo, &format!("/pulls/{number}/reviews"));
        self.rest_collect_all(&route, false, |v| v, map_review)
            .await
    }

    async fn review_decision(&self, repo: &RepoRef, number: u64) -> Result<Option<ReviewDecision>> {
        let payload = json!({
            "query": REVIEW_DECISION_QUERY,
            "variables": {
                "owner": repo.owner,
                "repo": repo.name,
                "prNumber": number,
            },
        });
        let resp: Value = self.graphql_accounted(&payload).await?;
        let data = graphql_data(resp)?;
        Ok(parse_review_decision(&data))
    }

    async fn merge_requirements(
        &self,
        repo: &RepoRef,
        number: u64,
    ) -> Result<MergeRequirementSignals> {
        let data = self
            .graphql_with_all_checks(MERGE_REQUIREMENTS_QUERY, repo, number)
            .await?;
        let mut signals = parse_merge_requirement_signals(&data);

        // The base branch's rules are a separate REST read whose endpoint may
        // be unreadable (older GHES, a token without the scope); that degrades
        // to `None` instead of failing the probe. Quota exhaustion is the one
        // exception: it propagates so the caller pauses instead of persisting
        // a degraded checklist as a successful poll (intent-hq/intent#5281).
        let base = data
            .pointer("/repository/pullRequest/baseRefName")
            .and_then(Value::as_str)
            .filter(|b| !b.is_empty());
        if let Some(base) = base {
            signals.branch_rules = match self.branch_rules(repo, base).await {
                Ok(rules) => Some(rules),
                Err(e @ Error::RateLimited(_)) => return Err(e),
                Err(e) => {
                    tracing::debug!(
                        error = %e,
                        pr_number = number,
                        "merge_requirements: branch rules unreadable, degrading"
                    );
                    None
                }
            };
        }
        Ok(signals)
    }

    async fn branch_rules(&self, repo: &RepoRef, branch: &str) -> Result<BranchRules> {
        let route = Self::repo_path(
            repo,
            &format!("/rules/branches/{}", encode_path_segments(branch)),
        );
        crate::branch_rules_cache::read(self.cache_scope.clone(), repo, branch, async {
            let v: Value = self.client().get(&route, None::<&()>).await?;
            validate_branch_rules(&v)?;
            Ok(map_branch_rules(&v))
        })
        .await
    }

    async fn open_pr_files(
        &self,
        repo: &RepoRef,
    ) -> Result<Option<std::sync::Arc<OpenPrFilesListing>>> {
        let listing = crate::open_pr_files_cache::read(self.cache_scope.clone(), repo, async {
            let variables = json!({ "owner": repo.owner, "repo": repo.name });
            let payload = json!({
                "query": OPEN_PR_FILES_QUERY,
                "variables": variables,
            });
            let data = match self
                .graphql_accounted_as(&payload, crate::traffic::Operation::Discovery)
                .await
                .map_err(Error::from)
                .and_then(graphql_data)
            {
                Ok(data) => data,
                Err(err) if merge_queue_field_unsupported(&err) => {
                    tracing::debug!(
                        repo = %format!("{}/{}", repo.owner, repo.name),
                        "open_pr_files: host schema lacks merge-queue fields, retrying without them"
                    );
                    let fallback = json!({
                        "query": OPEN_PR_FILES_QUERY.replace(OPEN_PR_FILES_MERGE_QUEUE_SELECTION, ""),
                        "variables": variables,
                    });
                    let resp = crate::traffic::with_attempt(
                        crate::traffic::Attempt::Fallback,
                        self.graphql_accounted_as(&fallback, crate::traffic::Operation::Discovery),
                    )
                    .await?;
                    graphql_data(resp)?
                }
                Err(err) => return Err(err),
            };
            let connection = data
                .pointer("/repository/pullRequests")
                .filter(|c| !c.is_null())
                .ok_or_else(|| {
                    Error::NotFound(format!("repository {}/{}", repo.owner, repo.name))
                })?;
            Ok(std::sync::Arc::new(parse_open_pr_files(connection)?))
        })
        .await?;
        Ok(Some(listing))
    }

    async fn pr_observation(&self, repo: &RepoRef, number: u64) -> Result<Option<PrObservation>> {
        let data = self
            .graphql_with_all_checks(PR_OBSERVATION_QUERY, repo, number)
            .await?;
        let pr = data
            .pointer("/repository/pullRequest")
            .filter(|p| !p.is_null())
            .ok_or_else(|| Error::NotFound(format!("PR #{number} not found")))?;
        Ok(Some(PrObservation {
            pr: map_graphql_pull(pr)?,
            ancestry_identity: parse_ancestry_identity(pr),
            signals: parse_merge_requirement_signals(&data),
            reviews: parse_observed_reviews(pr),
            threads: parse_observed_threads(pr),
            // Saturated like `list_comments`' single page below.
            conversation_count: observed_count(pr.get("comments")),
        }))
    }

    async fn pr_ancestry(
        &self,
        repo: &RepoRef,
        identity: &PrAncestryIdentity,
    ) -> Result<PrAncestry> {
        if !identity.is_valid() {
            return Ok(PrAncestry::Unknown);
        }
        // Validated full hashes contain only hex; no symbolic refs or path
        // characters can reach this route. Fork commits use the base repo's
        // network, and inaccessible commits fail rather than becoming current.
        let route = Self::repo_path(
            repo,
            &format!(
                "/compare/{}...{}?per_page=1&page=1",
                identity.base_sha, identity.head_sha
            ),
        );
        let value: Value = self
            .transport
            .comparison_client()
            .get(&route, None::<&()>)
            .await?;
        Ok(match value.get("behind_by").and_then(Value::as_u64) {
            Some(behind_by) => PrAncestry::Known {
                base_sha: identity.base_sha.clone(),
                head_sha: identity.head_sha.clone(),
                behind_by,
            },
            None => PrAncestry::Unknown,
        })
    }

    // Known ceiling: a single `per_page=100` page (newest first), not a full
    // pagination walk. Past 100 conversation comments the count plateaus, so
    // consumers diffing the count for change detection (the PR monitor's
    // `conversationCount`) stop seeing new-comment changes on such PRs.
    async fn list_comments(&self, repo: &RepoRef, number: u64) -> Result<Vec<Comment>> {
        let route = Self::repo_path(
            repo,
            &format!("/issues/{number}/comments?per_page=100&page=1&sort=created&direction=desc"),
        );
        let v: Value = self.client().get(&route, None::<&()>).await?;
        map_list(v, map_issue_comment)
    }

    async fn add_comment(
        &self,
        repo: &RepoRef,
        number: u64,
        body: &str,
        anchor: Option<CommentAnchor>,
    ) -> Result<Comment> {
        match anchor {
            None => {
                let route = Self::repo_path(repo, &format!("/issues/{number}/comments"));
                let v: Value = self
                    .client()
                    .post(route, Some(&json!({ "body": body })))
                    .await?;
                map_issue_comment(v)
            }
            Some(anchor) => {
                let mut payload = serde_json::Map::new();
                payload.insert("body".into(), json!(body));
                payload.insert("path".into(), json!(anchor.path));
                payload.insert("line".into(), json!(anchor.line));
                if let Some(side) = anchor.side {
                    payload.insert("side".into(), json!(side));
                }
                let route = Self::repo_path(repo, &format!("/pulls/{number}/comments"));
                let v: Value = self
                    .client()
                    .post(route, Some(&Value::Object(payload)))
                    .await?;
                Ok(review_comment_as_comment(map_review_comment(v)?))
            }
        }
    }

    async fn list_review_comments(
        &self,
        repo: &RepoRef,
        number: u64,
        page: PageParams,
    ) -> Result<Page<ReviewComment>> {
        let per_page = rest_per_page(page.limit);
        let page_no = rest_page(page.cursor.as_deref());
        let route = Self::repo_path(repo, &format!("/pulls/{number}/comments"));
        let params: Vec<(&str, String)> = vec![
            ("per_page", per_page.to_string()),
            ("page", page_no.to_string()),
            ("sort", "created".to_string()),
            ("direction", "desc".to_string()),
        ];
        let v: Value = self.client().get(&route, Some(&params)).await?;
        let items: Vec<Value> = serde_json::from_value(v)?;
        let fetched = items.len();
        let comments = items
            .into_iter()
            .map(map_review_comment)
            .collect::<Result<Vec<_>>>()?;
        Ok(Page {
            items: comments,
            next_cursor: rest_next_cursor(page_no, fetched, per_page),
        })
    }

    async fn reply_to_review_comment(
        &self,
        repo: &RepoRef,
        number: u64,
        comment_id: u64,
        body: &str,
    ) -> Result<ReviewComment> {
        let route = Self::repo_path(repo, &format!("/pulls/{number}/comments"));
        let payload = json!({ "body": body, "in_reply_to": comment_id });
        let v: Value = self.client().post(route, Some(&payload)).await?;
        map_review_comment(v)
    }

    async fn get_review_threads(
        &self,
        repo: &RepoRef,
        number: u64,
        page: PageParams,
    ) -> Result<Page<ReviewThread>> {
        // GraphQL caps `first` at 100; the cursor is the native `endCursor`.
        let first = i64::from(page.limit.clamp(1, 100));
        let after = page.cursor.clone();
        let payload = json!({
            "query": REVIEW_THREADS_QUERY,
            "variables": {
                "owner": repo.owner,
                "repo": repo.name,
                "prNumber": number,
                "first": first,
                "after": after,
            },
        });
        let attempt = if after.is_some() {
            crate::traffic::Attempt::Continuation
        } else {
            crate::traffic::Attempt::Initial
        };
        let resp: Value =
            crate::traffic::with_attempt(attempt, self.graphql_accounted(&payload)).await?;
        let data = graphql_data(resp)?;
        let threads = data.pointer("/repository/pullRequest/reviewThreads");
        let nodes = threads
            .and_then(|t| t.get("nodes"))
            .cloned()
            .unwrap_or_else(|| Value::Array(Vec::new()));
        let has_next = threads
            .and_then(|t| t.pointer("/pageInfo/hasNextPage"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let end_cursor = threads
            .and_then(|t| t.pointer("/pageInfo/endCursor"))
            .and_then(Value::as_str)
            .map(String::from);
        let items = map_list(nodes, map_review_thread)?;
        Ok(Page {
            items,
            next_cursor: if has_next { end_cursor } else { None },
        })
    }

    async fn resolve_thread(&self, thread_id: &str) -> Result<bool> {
        self.set_thread_resolution(thread_id, true).await
    }

    async fn unresolve_thread(&self, thread_id: &str) -> Result<bool> {
        self.set_thread_resolution(thread_id, false).await
    }

    async fn check_runs(&self, repo: &RepoRef, git_ref: &str) -> Result<Vec<CheckRun>> {
        let route = Self::repo_path(repo, &format!("/commits/{git_ref}/check-runs"));
        // Missing data and a page-cap stop are unreadable, not authoritative
        // empty/partial checks. The monitor must retain its last observation.
        self.rest_collect_all(
            &route,
            true,
            |v| v.get("check_runs").cloned().unwrap_or(Value::Null),
            map_check_run,
        )
        .await
    }

    async fn create_issue(&self, repo: &RepoRef, title: &str, body: Option<&str>) -> Result<Issue> {
        let mut payload = serde_json::Map::new();
        payload.insert("title".into(), json!(title));
        if let Some(b) = body {
            payload.insert("body".into(), json!(b));
        }
        let route = Self::repo_path(repo, "/issues");
        let v: Value = self
            .client()
            .post(route, Some(&Value::Object(payload)))
            .await?;
        map_issue(v)
    }

    async fn get_issue(&self, repo: &RepoRef, number: u64) -> Result<Issue> {
        let route = Self::repo_path(repo, &format!("/issues/{number}"));
        let v: Value = self.client().get(&route, None::<&()>).await?;
        map_issue_at_number(v, number)
    }

    async fn list_issues(&self, repo: &RepoRef, query: IssueQuery) -> Result<Page<Issue>> {
        let per_page = rest_per_page(query.limit.unwrap_or(30));
        let page_no = rest_page(query.cursor.as_deref());
        let search = search_term(query.search.as_deref());
        if search.is_some() || !query.extra_repos.is_empty() {
            // The `/issues` listing cannot express free text or a multi-repo
            // scope, so route those queries through `/search/issues` (mirror
            // of the `list_prs` involvement branch).
            let state = query.state.as_deref().unwrap_or("open");
            let labels = query.labels.as_deref();
            let search = search.unwrap_or_default();
            let scope = search_scope(repo, &query.extra_repos);
            let items = self
                .search_issues_scoped(
                    &scope,
                    |repos| build_issue_search_query(repos, state, labels, search),
                    per_page,
                    page_no,
                )
                .await?;
            let fetched = items.len();
            // `is:issue` already excludes PRs server-side; the `pull_request`
            // filter stays as defense-in-depth (paging is measured on the raw
            // page, parity with the listing path below).
            let issues = items
                .into_iter()
                .filter(|i| i.get("pull_request").is_none())
                .map(map_issue)
                .collect::<Result<Vec<_>>>()?;
            return Ok(Page {
                items: issues,
                next_cursor: rest_next_cursor(page_no, fetched, per_page),
            });
        }
        let mut params: Vec<(&str, String)> = vec![(
            "state",
            query.state.clone().unwrap_or_else(|| "open".into()),
        )];
        if let Some(labels) = &query.labels {
            params.push(("labels", labels.clone()));
        }
        params.push(("per_page", per_page.to_string()));
        params.push(("page", page_no.to_string()));
        let route = Self::repo_path(repo, "/issues");
        let v: Value = self.client().get(&route, Some(&params)).await?;
        let raw: Vec<Value> = serde_json::from_value(v)?;
        // Paging is measured on the raw GitHub page; the `pull_request` filter
        // only narrows what this page returns (parity with the `author` filter
        // on `list_prs`).
        let next_cursor = rest_next_cursor(page_no, raw.len(), per_page);
        let items = raw
            .into_iter()
            .filter(|i| i.get("pull_request").is_none())
            .map(map_issue)
            .collect::<Result<Vec<_>>>()?;
        Ok(Page { items, next_cursor })
    }
}

impl GitHubSourceControl {
    /// Fetch a REST listing to exhaustion: request `per_page=100` pages from
    /// page 1, extract each page's item array with `extract`, map items with
    /// `map`, and stop on a short page or at the [`REST_EXHAUSTIVE_MAX_PAGES`]
    /// safety cap (see [`rest_fetch_next_page`]). `require_complete` makes a
    /// cap stop an error rather than returning a partial check observation.
    async fn rest_collect_all<T>(
        &self,
        route: &str,
        require_complete: bool,
        extract: impl Fn(Value) -> Value,
        map: impl Fn(Value) -> Result<T>,
    ) -> Result<Vec<T>> {
        let per_page = u64::from(REST_MAX_PER_PAGE);
        let mut page = 1u64;
        let mut out = Vec::new();
        loop {
            let params: Vec<(&str, String)> = vec![
                ("per_page", per_page.to_string()),
                ("page", page.to_string()),
            ];
            let v: Value = self.client().get(route, Some(&params)).await?;
            let items: Vec<Value> = serde_json::from_value(extract(v))?;
            let fetched = items.len();
            for item in items {
                out.push(map(item)?);
            }
            if !rest_fetch_next_page(page, fetched, per_page) {
                if require_complete && fetched as u64 == per_page {
                    return Err(Error::Decode(
                        "incomplete check-runs observation: page limit exceeded".into(),
                    ));
                }
                break;
            }
            page += 1;
        }
        Ok(out)
    }

    /// Collect the whole rollup or fail the read: no partial vector escapes.
    /// Re-query the PR so each page's head and commit OID can be checked against
    /// page one, retaining that first page's other signals. Cursor cycles,
    /// malformed metadata, count changes and the safety cap are errors; callers
    /// may retry via their ordinary fallback/poll path. Quota errors propagate.
    async fn graphql_with_all_checks(
        &self,
        query: &str,
        repo: &RepoRef,
        number: u64,
    ) -> Result<Value> {
        const MAX_PAGES: usize = 100;
        const COMMIT: &str = "/repository/pullRequest/commits/nodes/0/commit";
        let mut data = self
            .graphql_tolerating_merge_queue_schema(query, repo, number, None)
            .await?;
        // A missing rollup retains the existing REST fallback. An existing
        // connection with missing/invalid metadata must not be trusted instead.
        if data
            .pointer(&format!("{COMMIT}/statusCheckRollup"))
            .is_none_or(Value::is_null)
        {
            return Ok(data);
        }
        let invalid =
            |reason: &str| Error::Decode(format!("incomplete PR check observation: {reason}"));
        let head = data
            .pointer("/repository/pullRequest/headRefOid")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| invalid("missing head"))?
            .to_string();
        let mut page = data.clone();
        let ancestry_identity = data
            .pointer("/repository/pullRequest")
            .and_then(parse_ancestry_identity);
        let mut contexts = Vec::new();
        let mut cursors = std::collections::HashSet::new();
        let mut expected_total = None;
        for _ in 0..MAX_PAGES {
            if page
                .pointer("/repository/pullRequest")
                .and_then(parse_ancestry_identity)
                != ancestry_identity
            {
                // A moving base, retarget or changed fork must not attach a
                // comparison to mixed observations. Preserve unrelated checks.
                if let Some(pr) = data.pointer_mut("/repository/pullRequest") {
                    pr.as_object_mut().expect("PR object").remove("baseRef");
                }
            }
            if page
                .pointer("/repository/pullRequest/headRefOid")
                .and_then(Value::as_str)
                != Some(&head)
                || page
                    .pointer(&format!("{COMMIT}/oid"))
                    .and_then(Value::as_str)
                    != Some(&head)
            {
                return Err(invalid("head changed during collection"));
            }
            let connection = page
                .pointer(&format!("{COMMIT}/statusCheckRollup/contexts"))
                .ok_or_else(|| invalid("missing connection"))?;
            let nodes = connection
                .get("nodes")
                .and_then(Value::as_array)
                .ok_or_else(|| invalid("missing nodes"))?;
            if nodes.iter().any(|n| map_rollup_context(n).is_none()) {
                return Err(invalid("unreadable context"));
            }
            let total = connection
                .get("totalCount")
                .and_then(Value::as_u64)
                .ok_or_else(|| invalid("missing total count"))?;
            if *expected_total.get_or_insert(total) != total {
                return Err(invalid("context count changed during collection"));
            }
            contexts.extend(nodes.iter().cloned());
            let more = connection
                .pointer("/pageInfo/hasNextPage")
                .and_then(Value::as_bool)
                .ok_or_else(|| invalid("missing page info"))?;
            if !more {
                if contexts.len() as u64 != total {
                    return Err(invalid("context count does not match collected pages"));
                }
                *data
                    .pointer_mut(ROLLUP_CONTEXTS_POINTER)
                    .expect("first page has nodes") = json!(contexts);
                return Ok(data);
            }
            let cursor = connection
                .pointer("/pageInfo/endCursor")
                .and_then(Value::as_str)
                .filter(|c| !c.is_empty())
                .ok_or_else(|| invalid("missing continuation cursor"))?;
            if !cursors.insert(cursor.to_string()) {
                return Err(invalid("repeated continuation cursor"));
            }
            if cursors.len() == MAX_PAGES {
                break;
            }
            page = crate::traffic::with_attempt(
                crate::traffic::Attempt::Continuation,
                self.graphql_tolerating_merge_queue_schema(query, repo, number, Some(cursor)),
            )
            .await?;
        }
        Err(invalid("page limit exceeded"))
    }

    /// Run a per-PR GraphQL `query` (the merge-requirements probe or the
    /// folded PR observation) and return its `data`. Schema tolerance: a
    /// host whose GraphQL schema lacks `isInMergeQueue` (older GHES) rejects
    /// the WHOLE query, so retry once without the merge-queue selections —
    /// those signals degrade to `None` instead of failing the entire read.
    async fn graphql_tolerating_merge_queue_schema(
        &self,
        query: &str,
        repo: &RepoRef,
        number: u64,
        checks_cursor: Option<&str>,
    ) -> Result<Value> {
        let variables = json!({
            "owner": repo.owner,
            "repo": repo.name,
            "prNumber": number,
            "checksCursor": checks_cursor,
        });
        let payload = json!({ "query": query, "variables": variables });
        let resp: Value = match self.graphql_accounted(&payload).await {
            Ok(resp) => resp,
            Err(err) => {
                let err = Error::from(err);
                if !merge_queue_field_unsupported(&err) {
                    return Err(err);
                }
                tracing::debug!(
                    pr_number = number,
                    "merge_requirements: host schema lacks isInMergeQueue, retrying without it"
                );
                let fallback = json!({
                    "query": without_merge_queue_selections(query),
                    "variables": variables,
                });
                crate::traffic::with_attempt(
                    crate::traffic::Attempt::Fallback,
                    self.graphql_accounted(&fallback),
                )
                .await?
            }
        };
        graphql_data(resp)
    }

    async fn set_thread_resolution(&self, thread_id: &str, resolve: bool) -> Result<bool> {
        let (mutation, field) = if resolve {
            (
                "mutation($id: ID!) { resolveReviewThread(input: { threadId: $id }) { thread { id isResolved } } }",
                "resolveReviewThread",
            )
        } else {
            (
                "mutation($id: ID!) { unresolveReviewThread(input: { threadId: $id }) { thread { id isResolved } } }",
                "unresolveReviewThread",
            )
        };
        let payload = json!({ "query": mutation, "variables": { "id": thread_id } });
        let resp: Value = self.graphql_accounted(&payload).await?;
        let data = graphql_data(resp)?;
        Ok(data
            .pointer(&format!("/{field}/thread/isResolved"))
            .and_then(Value::as_bool)
            .unwrap_or(false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_merged_pull_request() {
        let v = json!({
            "number": 42,
            "html_url": "https://github.com/o/r/pull/42",
            "title": "Add thing",
            "body": "does the thing",
            "state": "closed",
            "draft": false,
            "merged": true,
            "merged_at": "2026-01-02T03:04:05Z",
            "mergeable": null,
            "user": { "login": "octocat" },
            "head": { "ref": "feature" },
            "base": { "ref": "main" },
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-02T03:04:05Z"
        });
        let pr = map_pull(v).unwrap();
        assert_eq!(pr.number, 42);
        assert_eq!(pr.state, PrState::Merged);
        assert_eq!(pr.source_branch, "feature");
        assert_eq!(pr.target_branch, "main");
        assert_eq!(pr.author, "octocat");
    }

    #[test]
    fn maps_head_sha_and_mergeable_state() {
        let v = json!({
            "number": 7,
            "state": "open",
            "mergeable": true,
            "mergeable_state": "clean",
            "head": { "ref": "feature", "sha": "abc123" },
            "base": { "ref": "main" }
        });
        let pr = map_pull(v).unwrap();
        assert_eq!(pr.head_sha.as_deref(), Some("abc123"));
        assert_eq!(pr.mergeable_state.as_deref(), Some("clean"));
        assert_eq!(pr.source_branch, "feature");
    }

    #[test]
    fn open_draft_pull_request_state() {
        let v = json!({ "number": 1, "state": "open", "draft": true });
        let pr = map_pull(v).unwrap();
        assert_eq!(pr.state, PrState::Open);
        assert!(pr.draft);
        assert_eq!(pr.author, "unknown");
    }

    #[test]
    fn maps_mergeability_states() {
        let dirty = map_mergeability(
            json!({ "number": 1, "mergeable": false, "mergeable_state": "dirty" }),
        )
        .unwrap();
        assert!(dirty.conflicts);
        assert!(!dirty.required_checks_passed);
        let clean =
            map_mergeability(json!({ "number": 1, "mergeable": true, "mergeable_state": "clean" }))
                .unwrap();
        assert!(!clean.conflicts);
        assert!(clean.required_checks_passed);
    }

    #[test]
    fn check_state_mapping() {
        assert_eq!(derive_check_state("in_progress", None), CheckState::Pending);
        assert_eq!(
            derive_check_state("completed", Some("success")),
            CheckState::Success
        );
        assert_eq!(
            derive_check_state("completed", Some("skipped")),
            CheckState::Skipped
        );
        assert_eq!(
            derive_check_state("completed", Some("neutral")),
            CheckState::Neutral
        );
        assert_eq!(
            derive_check_state("completed", Some("cancelled")),
            CheckState::Cancelled
        );
        assert_eq!(
            derive_check_state("completed", Some("timed_out")),
            CheckState::Failure
        );
    }

    #[test]
    fn maps_check_run_fixture() {
        let cr = map_check_run(json!({
            "name": "build",
            "status": "completed",
            "conclusion": "failure",
            "started_at": "2026-09-18T11:08:02Z",
            "details_url": "https://ci/run/1"
        }))
        .unwrap();
        assert_eq!(cr.name, "build");
        assert_eq!(cr.state, CheckState::Failure);
        assert_eq!(cr.url.as_deref(), Some("https://ci/run/1"));
        assert_eq!(cr.started_at.as_deref(), Some("2026-09-18T11:08:02Z"));
        // Internal tie-break signal only: the wire shape stays `{ name, state, url? }`.
        assert!(serde_json::to_value(&cr)
            .unwrap()
            .get("startedAt")
            .is_none());
    }

    #[test]
    fn maps_review_and_verdict() {
        let r = map_review(json!({
            "user": { "login": "rev" },
            "state": "CHANGES_REQUESTED",
            "body": "please fix",
            "submitted_at": "2026-01-01T00:00:00Z"
        }))
        .unwrap();
        assert_eq!(r.author, "rev");
        assert_eq!(r.verdict, ReviewVerdict::RequestChanges);
        assert_eq!(
            (r.id, r.commit_sha),
            (None, None),
            "absent fields stay unknown"
        );
        let r = map_review(json!({
            "id": 5_639_064_405_u64,
            "user": { "login": "rev" },
            "state": "CHANGES_REQUESTED",
            "submitted_at": "2026-10-24T17:01:00Z",
            "commit_id": "c0f1e6f11"
        }))
        .unwrap();
        assert_eq!(r.id.as_deref(), Some("5639064405"));
        assert_eq!(r.commit_sha.as_deref(), Some("c0f1e6f11"));
        assert_eq!(verdict_from_state("APPROVED"), ReviewVerdict::Approve);
        assert_eq!(verdict_from_state("COMMENTED"), ReviewVerdict::Comment);
    }

    #[test]
    fn maps_review_comment_fixture() {
        let rc = map_review_comment(json!({
            "id": 555,
            "body": "nit",
            "path": "src/lib.rs",
            "line": 10,
            "user": { "login": "rev" },
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z",
            "in_reply_to_id": 554,
            "html_url": "https://github.com/o/r/pull/1#c555"
        }))
        .unwrap();
        assert_eq!(rc.id, 555);
        assert_eq!(rc.line, Some(10));
        assert_eq!(rc.in_reply_to_id, Some(554));
    }

    #[test]
    fn maps_review_thread_fixture() {
        let thread = map_review_thread(json!({
            "id": "RT_1",
            "isResolved": true,
            "comments": { "nodes": [
                { "id": "RC_1", "body": "hi", "author": { "login": "rev" }, "path": "a.rs", "line": 3, "createdAt": "2026-01-01T00:00:00Z" }
            ] }
        }))
        .unwrap();
        assert_eq!(thread.id, "RT_1");
        assert!(thread.is_resolved);
        assert_eq!(thread.comments.len(), 1);
        assert_eq!(thread.comments[0].author, "rev");
    }

    #[test]
    fn graphql_data_passes_payload_and_rejects_null() {
        // octocrab hands us the already-unwrapped `data` payload.
        let data = graphql_data(json!({ "repository": { "x": 1 } })).unwrap();
        assert_eq!(data, json!({ "repository": { "x": 1 } }));

        let no_data = graphql_data(Value::Null).unwrap_err();
        assert!(matches!(no_data, Error::Api(_)));
    }

    #[test]
    fn merge_queue_fallback_query_drops_only_those_selections() {
        // The degraded query differs from the primary by exactly the
        // `isInMergeQueue` line and the removal-event timeline block —
        // everything else survives verbatim.
        let fallback = without_merge_queue_selections(MERGE_REQUIREMENTS_QUERY);
        assert!(!fallback.contains("isInMergeQueue"));
        assert!(!fallback.contains("timelineItems"));
        assert!(!fallback.contains("RemovedFromMergeQueueEvent"));
        assert!(MERGE_REQUIREMENTS_QUERY.contains("isInMergeQueue"));
        assert!(
            MERGE_REQUIREMENTS_QUERY.contains(MERGE_QUEUE_TIMELINE_SELECTION),
            "the strip target must match the primary query verbatim"
        );
        for kept in [
            "mergeStateStatus",
            "reviewDecision",
            "baseRefName",
            "statusCheckRollup",
        ] {
            assert!(fallback.contains(kept), "fallback keeps {kept}");
        }
        assert!(!fallback.contains("mergeQueueEntry"));
        assert!(
            MERGE_REQUIREMENTS_QUERY.contains(MERGE_QUEUE_ENTRY_SELECTION),
            "the entry strip target must match the primary query verbatim"
        );
        assert_eq!(
            fallback.lines().count(),
            MERGE_REQUIREMENTS_QUERY.lines().count()
                - 1
                - MERGE_QUEUE_ENTRY_SELECTION.matches('\n').count()
                - MERGE_QUEUE_TIMELINE_SELECTION.matches('\n').count(),
            "exactly the merge-queue lines removed"
        );
    }

    #[test]
    fn pr_observation_query_embeds_the_probe_and_strips_the_same_way() {
        assert!(PR_OBSERVATION_QUERY.contains("baseRef { target { oid } }"));
        // `databaseId` is a 32-bit Int that current review ids overflow.
        assert!(!PR_OBSERVATION_QUERY.contains("databaseId"));
        assert!(!PR_OBSERVATION_QUERY.contains("baseRefOid"));
        // The folded read carries every probe selection verbatim (so the
        // same parser serves both) and the schema fallback strips exactly
        // the merge-queue lines from it too.
        for probe_selection in [
            "mergeStateStatus",
            "isInMergeQueue",
            "reviewDecision",
            "baseRefName",
            "statusCheckRollup",
            "isRequired(pullRequestNumber: $prNumber)",
        ] {
            assert!(PR_OBSERVATION_QUERY.contains(probe_selection));
        }
        assert!(PR_OBSERVATION_QUERY.contains(MERGE_QUEUE_TIMELINE_SELECTION));
        assert!(PR_OBSERVATION_QUERY.contains(MERGE_QUEUE_ENTRY_SELECTION));
        let fallback = without_merge_queue_selections(PR_OBSERVATION_QUERY);
        assert!(!fallback.contains("isInMergeQueue"));
        assert!(!fallback.contains("mergeQueueEntry"));
        assert!(!fallback.contains("timelineItems"));
        assert_eq!(
            fallback.lines().count(),
            PR_OBSERVATION_QUERY.lines().count()
                - 1
                - MERGE_QUEUE_ENTRY_SELECTION.matches('\n').count()
                - MERGE_QUEUE_TIMELINE_SELECTION.matches('\n').count(),
        );
    }

    #[test]
    fn graphql_pull_maps_onto_the_rest_shape() {
        let pr = json!({
            "number": 42,
            "url": "https://github.com/o/r/pull/42",
            "title": "Add thing",
            "body": "",
            "state": "OPEN",
            "isDraft": true,
            "headRefName": "feature",
            "headRefOid": "abc123",
            "baseRefName": "main",
            "author": null,
            "mergeable": "CONFLICTING",
            "mergeStateStatus": "DIRTY",
            "createdAt": "2026-01-01T00:00:00Z",
            "updatedAt": "2026-01-02T00:00:00Z",
        });
        let mapped = map_graphql_pull(&pr).unwrap();
        assert_eq!(
            mapped,
            PullRequest {
                number: 42,
                url: "https://github.com/o/r/pull/42".into(),
                title: "Add thing".into(),
                body: None,
                state: PrState::Open,
                draft: true,
                source_branch: "feature".into(),
                target_branch: "main".into(),
                author: "unknown".into(),
                mergeable: Some(false),
                mergeable_state: Some("dirty".into()),
                head_sha: Some("abc123".into()),
                created_at: "2026-01-01T00:00:00Z".into(),
                updated_at: "2026-01-02T00:00:00Z".into(),
            }
        );
        let merged = json!({ "number": 1, "state": "MERGED", "mergeable": "UNKNOWN", "author": { "login": "octocat" } });
        let merged = map_graphql_pull(&merged).unwrap();
        assert_eq!(merged.state, PrState::Merged);
        assert_eq!(merged.mergeable, None);
        assert_eq!(merged.mergeable_state, None);
        assert_eq!(merged.author, "octocat");
        assert!(map_graphql_pull(&json!({ "state": "OPEN" })).is_err());
    }

    #[test]
    fn observed_windows_degrade_to_none_when_exhausted() {
        let pr = json!({
            "reviews": {
                "pageInfo": { "hasPreviousPage": false },
                "nodes": [
                    { "author": { "login": "a" }, "state": "APPROVED", "submittedAt": "2026-01-01T00:00:00Z", "commit": { "oid": "abc123" } },
                    { "author": null, "state": "COMMENTED", "submittedAt": null },
                ]
            },
            "reviewThreads": {
                "pageInfo": { "hasNextPage": false },
                "nodes": [
                    { "isResolved": true, "comments": { "totalCount": 2 } },
                    { "isResolved": false, "comments": { "totalCount": 3 } },
                ]
            },
        });
        let reviews = parse_observed_reviews(&pr).expect("window complete");
        assert_eq!(reviews.len(), 2);
        assert_eq!(reviews[0].verdict, ReviewVerdict::Approve);
        assert_eq!(
            reviews[0].id, None,
            "the GraphQL window selects no review id"
        );
        assert_eq!(reviews[0].commit_sha.as_deref(), Some("abc123"));
        assert_eq!(
            (reviews[1].id.as_deref(), reviews[1].commit_sha.as_deref()),
            (None, None)
        );
        assert_eq!(reviews[1].author, "unknown");
        assert_eq!(reviews[1].verdict, ReviewVerdict::Comment);
        assert_eq!(
            parse_observed_threads(&pr),
            Some(ReviewThreadTally {
                review_comment_count: 5,
                unresolved: 1,
            })
        );

        let overflowing = json!({
            "reviews": { "pageInfo": { "hasPreviousPage": true }, "nodes": [] },
            "reviewThreads": { "pageInfo": { "hasNextPage": true }, "nodes": [] },
        });
        assert_eq!(parse_observed_reviews(&overflowing), None);
        assert_eq!(parse_observed_threads(&overflowing), None);
        assert_eq!(parse_observed_reviews(&json!({})), None);
        assert_eq!(parse_observed_threads(&json!({})), None);
    }

    /// The folded `totalCount`s saturate where the per-signal reads do —
    /// `list_comments` at one `per_page=100` page, a thread's comments at
    /// `comments(first: 100)` — so a fallback poll reports the same count.
    #[test]
    fn observed_counts_saturate_at_the_per_signal_ceiling() {
        assert_eq!(observed_count(None), 0);
        assert_eq!(observed_count(Some(&json!({ "totalCount": 7 }))), 7);
        assert_eq!(observed_count(Some(&json!({ "totalCount": 100 }))), 100);
        assert_eq!(observed_count(Some(&json!({ "totalCount": 101 }))), 100);
        assert_eq!(observed_count(Some(&json!({ "totalCount": 5000 }))), 100);

        let pr = json!({
            "reviewThreads": {
                "pageInfo": { "hasNextPage": false },
                "nodes": [
                    { "isResolved": false, "comments": { "totalCount": 250 } },
                    { "isResolved": true, "comments": { "totalCount": 3 } },
                ]
            },
        });
        assert_eq!(
            parse_observed_threads(&pr),
            Some(ReviewThreadTally {
                review_comment_count: 103,
                unresolved: 1,
            })
        );
    }

    #[test]
    fn merge_queue_field_unsupported_matches_only_the_schema_rejection() {
        // The GraphQL schema-validation wording on a host that predates
        // merge queues names the unknown field; octocrab folds GraphQL
        // errors into `Error::Api` message text.
        let schema = Error::Api(
            "GraphQL Error: Field 'isInMergeQueue' doesn't exist on type 'PullRequest'".into(),
        );
        assert!(merge_queue_field_unsupported(&schema));
        // The removal-event selection is rejected with the same wording on
        // hosts that lack it.
        let timeline =
            Error::Api("GraphQL Error: Field 'RemovedFromMergeQueueEvent' doesn't exist".into());
        assert!(merge_queue_field_unsupported(&timeline));
        let item_type = Error::Api(
            "GraphQL Error: Value 'REMOVED_FROM_MERGE_QUEUE_EVENT' doesn't exist in \
             'PullRequestTimelineItemsItemType' enum"
                .into(),
        );
        assert!(merge_queue_field_unsupported(&item_type));
        let entry = Error::Api(
            "GraphQL Error: Field 'mergeQueueEntry' doesn't exist on type 'PullRequest'".into(),
        );
        assert!(merge_queue_field_unsupported(&entry));
        // A host with the entry but without one of its nested fields names
        // the nested type instead.
        let nested = Error::Api(
            "GraphQL Error: Field 'estimatedTimeToMerge' doesn't exist on type 'MergeQueueEntry'"
                .into(),
        );
        assert!(merge_queue_field_unsupported(&nested));
        // A field-level denial on the selection carries its path.
        let denied = Error::Api(
            "GraphQL Error: 1 GraphQL Error\n1: Resource not accessible by personal access token \
             (path: [Key(\"repository\"), Key(\"pullRequest\"), Key(\"mergeQueueEntry\")])"
                .into(),
        );
        assert!(merge_queue_field_unsupported(&denied));

        // Any other failure — auth, rate limit, unrelated API error — stays
        // a hard failure rather than triggering the degraded retry.
        for hard in [
            Error::Api("500: something broke".into()),
            Error::Auth("Bad credentials".into()),
            Error::RateLimited("API rate limit exceeded".into()),
        ] {
            assert!(!merge_queue_field_unsupported(&hard), "{hard:?}");
        }
    }

    #[test]
    fn parses_review_decision_including_null() {
        let data = |v: Value| json!({ "repository": { "pullRequest": { "reviewDecision": v } } });
        assert_eq!(
            parse_review_decision(&data(json!("APPROVED"))),
            Some(ReviewDecision::Approved)
        );
        assert_eq!(
            parse_review_decision(&data(json!("CHANGES_REQUESTED"))),
            Some(ReviewDecision::ChangesRequested)
        );
        assert_eq!(
            parse_review_decision(&data(json!("REVIEW_REQUIRED"))),
            Some(ReviewDecision::ReviewRequired)
        );
        // Null (unprotected base: no review requirement) and unrecognized
        // values map to None, as does a missing pullRequest node.
        assert_eq!(parse_review_decision(&data(Value::Null)), None);
        assert_eq!(parse_review_decision(&data(json!("SOMETHING_NEW"))), None);
        assert_eq!(
            parse_review_decision(&json!({ "repository": { "pullRequest": null } })),
            None
        );
    }

    #[test]
    fn maps_rollup_contexts_from_both_variants() {
        let check = map_rollup_context(&json!({
            "__typename": "CheckRun",
            "name": "build",
            "status": "COMPLETED",
            "conclusion": "SUCCESS",
            "startedAt": "2026-09-18T11:32:04Z",
            "detailsUrl": "https://ci/run/1",
            "isRequired": true
        }))
        .unwrap();
        assert_eq!(check.name, "build");
        assert_eq!(check.state, CheckState::Success);
        assert!(check.is_required);
        assert_eq!(check.url.as_deref(), Some("https://ci/run/1"));
        assert_eq!(check.started_at.as_deref(), Some("2026-09-18T11:32:04Z"));
        assert_eq!(check.kind, RollupCheckKind::CheckRun);

        // An in-flight check-run is pending regardless of conclusion.
        let pending = map_rollup_context(&json!({
            "__typename": "CheckRun",
            "name": "e2e",
            "status": "IN_PROGRESS",
            "conclusion": null,
            "isRequired": false
        }))
        .unwrap();
        assert_eq!(pending.state, CheckState::Pending);
        assert!(!pending.is_required);
        assert_eq!(pending.started_at, None);

        let status = map_rollup_context(&json!({
            "__typename": "StatusContext",
            "context": "ci/legacy",
            "state": "FAILURE",
            "targetUrl": "https://ci/legacy",
            "isRequired": true
        }))
        .unwrap();
        assert_eq!(status.name, "ci/legacy");
        assert_eq!(status.kind, RollupCheckKind::StatusContext);
        assert_eq!(status.state, CheckState::Failure);
        assert!(status.is_required);
        assert_eq!(status.started_at, None);

        // Unknown union members are skipped rather than mis-mapped.
        assert!(map_rollup_context(&json!({ "__typename": "Something" })).is_none());
    }

    #[test]
    fn maps_branch_rules_subset_and_ignores_unknown_types() {
        let rules = map_branch_rules(&json!([
            { "type": "deletion" },
            {
                "type": "pull_request",
                "parameters": {
                    "required_approving_review_count": 1,
                    "required_review_thread_resolution": true
                }
            },
            {
                "type": "pull_request",
                "parameters": { "required_approving_review_count": 2 }
            },
            {
                "type": "required_status_checks",
                "parameters": {
                    "required_status_checks": [
                        { "context": "build" },
                        { "context": "test" },
                        { "context": "build" }
                    ]
                }
            }
        ]));
        // The strictest approval count across rulesets wins; contexts dedupe.
        assert_eq!(rules.required_approving_review_count, Some(2));
        assert_eq!(rules.required_conversation_resolution, Some(true));
        assert_eq!(
            rules.required_status_checks,
            vec!["build".to_string(), "test".to_string()]
        );

        // An empty ruleset array reports no rules (not an error).
        assert_eq!(map_branch_rules(&json!([])), BranchRules::default());
        assert_eq!(map_branch_rules(&json!({})), BranchRules::default());
    }

    #[test]
    fn merge_requirement_signals_serialize_camel_case() {
        let signals = MergeRequirementSignals {
            merge_state_status: Some("BLOCKED".into()),
            review_decision: Some(ReviewDecision::ReviewRequired),
            checks: vec![RollupCheck {
                name: "build".into(),
                kind: RollupCheckKind::CheckRun,
                state: CheckState::Pending,
                is_required: true,
                url: None,
                started_at: None,
            }],
            checks_head_sha: None,
            checks_known: true,
            head_committed_at: None,
            branch_rules: Some(BranchRules {
                required_approving_review_count: Some(1),
                required_conversation_resolution: Some(true),
                required_status_checks: vec!["build".into()],
            }),
            is_in_merge_queue: Some(true),
            merge_queue_removal: Some(MergeQueueRemoval {
                at: "2026-08-27T00:00:00Z".into(),
                reason: Some("failed_checks".into()),
            }),
            merge_queue_entry: Some(MergeQueueEntry {
                position: 2,
                queue_size: Some(3),
                state: Some("queued".into()),
                enqueued_at: None,
                estimated_time_to_merge: Some(600),
                failed_check: None,
            }),
        };
        let wire = serde_json::to_value(&signals).unwrap();
        assert_eq!(wire["mergeQueueEntry"]["position"], 2);
        assert_eq!(wire["mergeQueueEntry"]["estimatedTimeToMerge"], 600);
        assert_eq!(wire["mergeStateStatus"], "BLOCKED");
        assert_eq!(wire["isInMergeQueue"], true);
        assert_eq!(wire["mergeQueueRemoval"]["at"], "2026-08-27T00:00:00Z");
        assert_eq!(wire["mergeQueueRemoval"]["reason"], "failed_checks");
        assert_eq!(wire["reviewDecision"], "review_required");
        assert_eq!(wire["checksKnown"], true);
        assert_eq!(wire["checks"][0]["isRequired"], true);
        assert_eq!(
            wire["branchRules"]["requiredApprovingReviewCount"],
            json!(1)
        );
        assert_eq!(
            wire["branchRules"]["requiredConversationResolution"],
            json!(true)
        );
        assert_eq!(
            wire["branchRules"]["requiredStatusChecks"],
            json!(["build"])
        );

        // A host that does not report the merge-queue signals omits the keys.
        let wire = serde_json::to_value(MergeRequirementSignals::default()).unwrap();
        assert!(wire.get("isInMergeQueue").is_none());
        assert!(wire.get("mergeQueueRemoval").is_none());
        assert!(wire.get("mergeQueueEntry").is_none());

        // A persisted payload predating the removal field still parses.
        let old: MergeRequirementSignals = serde_json::from_value(json!({
            "mergeStateStatus": "CLEAN",
            "reviewDecision": null,
            "checks": [],
            "checksKnown": false,
            "branchRules": null,
        }))
        .unwrap();
        assert_eq!(old.merge_queue_removal, None);
        assert_eq!(old.merge_queue_entry, None);
    }

    #[test]
    fn parses_merge_queue_entry() {
        // The live GitHub shape (intent-hq/intentd#2534, 2026-10-20).
        let pr = json!({
            "isInMergeQueue": true,
            "mergeQueueEntry": {
                "position": 2,
                "state": "AWAITING_CHECKS",
                "enqueuedAt": "2026-10-20T03:50:26Z",
                "estimatedTimeToMerge": 2254,
                "mergeQueue": { "entries": { "totalCount": 3 } }
            }
        });
        assert_eq!(
            parse_merge_queue_entry(Some(&pr)),
            Some(MergeQueueEntry {
                position: 2,
                queue_size: Some(3),
                state: Some("awaiting_checks".into()),
                enqueued_at: Some("2026-10-20T03:50:26Z".into()),
                estimated_time_to_merge: Some(2254),
                failed_check: None,
            })
        );
        // The full signal parse carries it.
        let data = json!({ "repository": { "pullRequest": pr } });
        assert_eq!(
            parse_merge_requirement_signals(&data)
                .merge_queue_entry
                .map(|e| e.position),
            Some(2)
        );
    }

    #[test]
    fn parses_head_committed_at_only_for_the_head_commit() {
        let head = "8c0e5137c0000000000000000000000000000000";
        let data = |oid: &str, date: Value| {
            json!({ "repository": { "pullRequest": {
                "headRefOid": head,
                "commits": { "nodes": [ { "commit": {
                    "oid": oid,
                    "committedDate": date,
                    "statusCheckRollup": null
                } } ] }
            } } })
        };
        // The intentd#2531 head: its commit time anchors the stall clock.
        assert_eq!(
            parse_merge_requirement_signals(&data(head, json!("2026-10-20T23:12:00Z")))
                .head_committed_at
                .as_deref(),
            Some("2026-10-20T23:12:00Z")
        );
        // A commit node that is not the head, a null or empty date, or no
        // commit node at all: unknown, never a stale anchor.
        for (oid, date) in [
            (
                "ffffffffffffffffffffffffffffffffffffffff",
                json!("2026-10-20T23:12:00Z"),
            ),
            (head, Value::Null),
            (head, json!("")),
        ] {
            assert_eq!(
                parse_merge_requirement_signals(&data(oid, date)).head_committed_at,
                None
            );
        }
        let no_commits = json!({ "repository": { "pullRequest": { "headRefOid": head } } });
        assert_eq!(
            parse_merge_requirement_signals(&no_commits).head_committed_at,
            None
        );
        // Both folded queries select it.
        assert!(MERGE_REQUIREMENTS_QUERY.contains("committedDate"));
        assert!(PR_OBSERVATION_QUERY.contains("committedDate"));
    }

    #[test]
    fn merge_queue_entry_degrades_per_key() {
        // No estimate yet and no queue size: position alone survives.
        let sparse = json!({ "mergeQueueEntry": { "position": 1, "estimatedTimeToMerge": null } });
        assert_eq!(
            parse_merge_queue_entry(Some(&sparse)),
            Some(MergeQueueEntry {
                position: 1,
                queue_size: None,
                state: None,
                enqueued_at: None,
                estimated_time_to_merge: None,
                failed_check: None,
            })
        );
        // Not queued (`null`), selection absent (schema fallback), no PR,
        // or an unusable position: no entry.
        assert_eq!(
            parse_merge_queue_entry(Some(&json!({ "mergeQueueEntry": null }))),
            None
        );
        assert_eq!(parse_merge_queue_entry(Some(&json!({}))), None);
        assert_eq!(parse_merge_queue_entry(None), None);
        for bad in [json!("2"), json!(-1), json!(1.5), json!(u64::MAX)] {
            let pr = json!({ "mergeQueueEntry": { "position": bad } });
            assert_eq!(parse_merge_queue_entry(Some(&pr)), None, "{bad}");
        }
    }

    /// intentd#3154 (2026-11-08): the entry turned UNMERGEABLE minutes after
    /// its merge-group run failed, so the entry carries the job that failed
    /// first — the cause, not the gate that failed last or the jobs the
    /// fail-fast watcher cancelled after it.
    #[test]
    fn merge_queue_entry_names_the_first_failed_merge_group_check() {
        let run = |name: &str, conclusion: Value, at: Value| {
            json!({
                "__typename": "CheckRun",
                "name": name,
                "conclusion": conclusion,
                "completedAt": at,
                "detailsUrl": format!("https://github.com/o/r/actions/runs/1/job/{name}"),
            })
        };
        let entry = |nodes: Vec<Value>| {
            json!({ "mergeQueueEntry": {
                "position": 1,
                "state": "UNMERGEABLE",
                "headCommit": { "statusCheckRollup": { "contexts": { "nodes": nodes } } }
            } })
        };
        let failed = |pr: Value| parse_merge_queue_entry(Some(&pr)).unwrap().failed_check;
        let check = |name: &str, conclusion: &str| {
            Some(Box::new(MergeGroupFailedCheck {
                name: name.into(),
                conclusion: conclusion.into(),
                url: Some(format!("https://github.com/o/r/actions/runs/1/job/{name}")),
            }))
        };

        // A failed job, then fail-fast cancels the rest, then the gate fails.
        let fail_fast = entry(vec![
            run("CI Gate", json!("FAILURE"), json!("2026-11-08T11:08:00Z")),
            run("check", json!("CANCELLED"), json!("2026-11-08T11:07:00Z")),
            run("route", json!("SUCCESS"), json!("2026-11-08T11:00:00Z")),
            run(
                "cache-smoke / verify",
                json!("FAILURE"),
                json!("2026-11-08T11:06:00Z"),
            ),
            run("coverage-e2e", Value::Null, Value::Null),
        ]);
        assert_eq!(failed(fail_fast), check("cache-smoke / verify", "failure"));

        // A job hits its timeout (reported cancelled) before fail-fast
        // cancels the others.
        let timeout = entry(vec![
            run("check", json!("CANCELLED"), json!("2026-11-08T11:45:30Z")),
            run(
                "release-scripts",
                json!("CANCELLED"),
                json!("2026-11-08T11:45:00Z"),
            ),
            run("CI Gate", json!("FAILURE"), json!("2026-11-08T11:46:00Z")),
        ]);
        assert_eq!(failed(timeout), check("release-scripts", "cancelled"));

        // On a tie a real failure beats a cancellation; an untimed failure
        // sorts after a timed one; a status context counts.
        let tie = entry(vec![
            run("a", json!("CANCELLED"), json!("2026-11-08T11:00:00Z")),
            run("b", json!("TIMED_OUT"), json!("2026-11-08T11:00:00Z")),
        ]);
        assert_eq!(failed(tie), check("b", "timed_out"));
        let untimed = entry(vec![
            run("late", json!("FAILURE"), Value::Null),
            json!({
                "__typename": "StatusContext",
                "context": "ci/legacy",
                "state": "ERROR",
                "createdAt": "2026-11-08T11:00:00Z",
                "targetUrl": "",
            }),
        ]);
        assert_eq!(
            failed(untimed),
            Some(Box::new(MergeGroupFailedCheck {
                name: "ci/legacy".into(),
                conclusion: "error".into(),
                url: None,
            }))
        );

        // Nothing failed (yet), no rollup, or no merge-group commit: none.
        for pr in [
            entry(vec![
                run("check", json!("SUCCESS"), json!("2026-11-08T11:00:00Z")),
                run("CI Gate", Value::Null, Value::Null),
                json!({ "__typename": "StatusContext", "context": "x", "state": "PENDING" }),
            ]),
            json!({ "mergeQueueEntry": { "position": 1, "headCommit": { "statusCheckRollup": null } } }),
            json!({ "mergeQueueEntry": { "position": 1, "headCommit": null } }),
        ] {
            assert_eq!(failed(pr.clone()), None, "{pr}");
        }
    }

    #[test]
    fn merge_queue_entry_serializes_camel_case_and_omits_unknowns() {
        let wire = serde_json::to_value(MergeQueueEntry {
            position: 2,
            queue_size: Some(3),
            state: Some("queued".into()),
            enqueued_at: Some("2026-10-20T03:50:26Z".into()),
            estimated_time_to_merge: Some(2254),
            failed_check: None,
        })
        .unwrap();
        assert_eq!(
            wire,
            json!({
                "position": 2,
                "queueSize": 3,
                "state": "queued",
                "enqueuedAt": "2026-10-20T03:50:26Z",
                "estimatedTimeToMerge": 2254
            })
        );
        let sparse = serde_json::to_value(MergeQueueEntry {
            position: 1,
            queue_size: None,
            state: None,
            enqueued_at: None,
            estimated_time_to_merge: None,
            failed_check: None,
        })
        .unwrap();
        assert_eq!(sparse, json!({ "position": 1 }));
        let failed = serde_json::to_value(MergeQueueEntry {
            failed_check: Some(Box::new(MergeGroupFailedCheck {
                name: "check".into(),
                conclusion: "failure".into(),
                url: None,
            })),
            position: 1,
            queue_size: None,
            state: None,
            enqueued_at: None,
            estimated_time_to_merge: None,
        })
        .unwrap();
        assert_eq!(
            failed,
            json!({ "position": 1, "failedCheck": { "name": "check", "conclusion": "failure" } })
        );
    }

    #[test]
    fn parses_latest_merge_queue_removal_event() {
        let pr = json!({
            "timelineItems": { "nodes": [{
                "createdAt": "2026-08-26T22:26:36Z",
                "reason": "failed_checks"
            }] }
        });
        assert_eq!(
            parse_merge_queue_removal(Some(&pr)),
            Some(MergeQueueRemoval {
                at: "2026-08-26T22:26:36Z".into(),
                reason: Some("failed_checks".into()),
            })
        );

        // A host that reports the event without a reason still yields it.
        let no_reason = json!({
            "timelineItems": { "nodes": [{ "createdAt": "2026-08-26T22:26:36Z" }] }
        });
        assert_eq!(
            parse_merge_queue_removal(Some(&no_reason))
                .expect("event without reason")
                .reason,
            None
        );
    }

    #[test]
    fn merge_queue_removal_degrades_to_none_without_event() {
        // Never ejected: the timeline window is empty.
        let empty = json!({ "timelineItems": { "nodes": [] } });
        assert_eq!(parse_merge_queue_removal(Some(&empty)), None);
        // Schema fallback: the selection is absent entirely.
        let absent = json!({ "mergeStateStatus": "CLEAN" });
        assert_eq!(parse_merge_queue_removal(Some(&absent)), None);
        assert_eq!(parse_merge_queue_removal(None), None);
        // A malformed node (no createdAt) degrades rather than panics.
        let malformed = json!({
            "timelineItems": { "nodes": [{ "reason": "failed_checks" }] }
        });
        assert_eq!(parse_merge_queue_removal(Some(&malformed)), None);
    }

    #[test]
    fn maps_issue_and_comment() {
        let issue = map_issue(json!({
            "number": 7, "title": "bug", "body": "broken", "state": "open",
            "html_url": "https://github.com/o/r/issues/7",
            "user": { "login": "octocat" },
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-02T00:00:00Z"
        }))
        .unwrap();
        assert_eq!(issue.number, 7);
        assert_eq!(issue.state, "open");
        assert_eq!(issue.author, "octocat");
        assert_eq!(issue.created_at, "2026-01-01T00:00:00Z");
        assert_eq!(issue.updated_at, "2026-01-02T00:00:00Z");

        // Missing author/timestamps default like the other REST mappers.
        let bare = map_issue(json!({ "number": 8 })).unwrap();
        assert_eq!(bare.author, "unknown");
        assert_eq!(bare.created_at, "");
        assert_eq!(bare.updated_at, "");

        let c = map_issue_comment(json!({
            "id": 99, "user": { "login": "u" }, "body": "hello",
            "created_at": "2026-01-01T00:00:00Z"
        }))
        .unwrap();
        assert_eq!(c.id, "99");
        assert_eq!(c.author, "u");
        assert!(c.path.is_none());
    }

    #[test]
    fn get_issue_rejects_pull_request_shaped_payload() {
        // `/issues/{number}` on a PR number comes back issue-shaped but
        // carries a `pull_request` key -- must be rejected as not-found,
        // never mapped as an issue.
        let err = map_issue_at_number(
            json!({
                "number": 42,
                "title": "Add thing",
                "pull_request": { "url": "https://api.github.com/repos/o/r/pulls/42" }
            }),
            42,
        )
        .unwrap_err();
        assert!(
            matches!(err, Error::NotFound(msg) if msg.contains("#42") && msg.contains("pull request"))
        );

        // A genuine issue payload (no `pull_request` key) still maps normally.
        let issue = map_issue_at_number(json!({ "number": 7, "title": "bug" }), 7).unwrap();
        assert_eq!(issue.number, 7);
    }

    #[test]
    fn maps_repo_fixture_and_camel_case_shape() {
        let repo = map_repo(json!({
            "name": "react",
            "owner": { "login": "facebook" },
            "html_url": "https://github.com/facebook/react",
            "default_branch": "main",
            "created_at": "2013-05-24T16:15:54Z",
            "updated_at": "2026-01-02T03:04:05Z"
        }))
        .unwrap();
        assert_eq!(repo.owner, "facebook");
        assert_eq!(repo.name, "react");
        assert_eq!(
            repo.url.as_deref(),
            Some("https://github.com/facebook/react")
        );
        assert_eq!(repo.default_branch.as_deref(), Some("main"));
        let wire = serde_json::to_value(&repo).unwrap();
        assert_eq!(wire["url"], "https://github.com/facebook/react");
        assert_eq!(wire["defaultBranch"], "main");
        assert_eq!(wire["createdAt"], "2013-05-24T16:15:54Z");
        assert_eq!(wire["updatedAt"], "2026-01-02T03:04:05Z");
    }

    #[test]
    fn map_repo_omits_absent_optionals() {
        let repo = map_repo(json!({ "name": "r", "owner": { "login": "o" } })).unwrap();
        let wire = serde_json::to_value(&repo).unwrap();
        assert_eq!(wire["owner"], "o");
        assert_eq!(wire["name"], "r");
        assert!(wire.get("url").is_none());
        assert!(wire.get("defaultBranch").is_none());
        assert!(wire.get("createdAt").is_none());
        assert!(wire.get("updatedAt").is_none());
    }

    #[test]
    fn maps_branch_fixture() {
        let b = map_branch(json!({
            "name": "main",
            "commit": { "sha": "deadbeef" },
            "protected": true
        }))
        .unwrap();
        assert_eq!(b.name, "main");
        assert_eq!(b.commit_sha.as_deref(), Some("deadbeef"));
        assert!(b.protected);
        let wire = serde_json::to_value(&b).unwrap();
        assert_eq!(wire["commitSha"], "deadbeef");
        assert_eq!(wire["protected"], true);
    }

    #[test]
    fn branch_defaults_protected_and_omits_sha() {
        let b = map_branch(json!({ "name": "dev" })).unwrap();
        assert_eq!(b.name, "dev");
        assert!(!b.protected);
        let wire = serde_json::to_value(&b).unwrap();
        assert!(wire.get("commitSha").is_none());
        assert_eq!(wire["protected"], false);
    }

    #[test]
    fn maps_matching_ref_fixture() {
        // `refs/heads/<name>` → branch name (slashes in the name preserved),
        // SHA from the ref object, and no protection flag on the refs API.
        let b = map_matching_ref(json!({
            "ref": "refs/heads/feature/login",
            "object": { "sha": "deadbeef", "type": "commit" }
        }))
        .unwrap()
        .expect("branch ref maps");
        assert_eq!(b.name, "feature/login");
        assert_eq!(b.commit_sha.as_deref(), Some("deadbeef"));
        assert!(!b.protected);
    }

    #[test]
    fn matching_ref_skips_non_branch_refs_and_defaults_sha() {
        // Defensive: a non-`refs/heads/` ref maps to `None` instead of a
        // mangled branch name.
        assert!(map_matching_ref(json!({ "ref": "refs/tags/v1.0.0" }))
            .unwrap()
            .is_none());
        let b = map_matching_ref(json!({ "ref": "refs/heads/dev" }))
            .unwrap()
            .expect("branch ref maps");
        assert_eq!(b.name, "dev");
        assert!(b.commit_sha.is_none());
    }

    #[test]
    fn rest_pagination_helpers() {
        // Cursor parsing: absent / garbage / sub-1 all start at page 1.
        assert_eq!(rest_page(None), 1);
        assert_eq!(rest_page(Some("bad")), 1);
        assert_eq!(rest_page(Some("0")), 1);
        assert_eq!(rest_page(Some("3")), 3);
        // Per-page is clamped into `1..=100` regardless of the requested limit.
        assert_eq!(rest_per_page(0), 1);
        assert_eq!(rest_per_page(50), 50);
        assert_eq!(rest_per_page(200), 100);
        // A full page yields the next cursor; a short (final) page does not.
        assert_eq!(rest_next_cursor(1, 100, 100).as_deref(), Some("2"));
        assert_eq!(rest_next_cursor(2, 40, 100), None);
        assert_eq!(rest_next_cursor(1, 0, 100), None);
    }

    #[test]
    fn client_side_pagination_of_full_match_set() {
        // `matching-refs` returns the whole match set, so the window is cut
        // client-side: page 1 takes the first `per_page`, page 2 the rest.
        let all = || vec![1, 2, 3, 4, 5];
        let p1 = page_full_set(all(), 1, 2);
        assert_eq!(p1.items, vec![1, 2]);
        assert_eq!(p1.next_cursor.as_deref(), Some("2"));
        let p2 = page_full_set(all(), 2, 2);
        assert_eq!(p2.items, vec![3, 4]);
        assert_eq!(p2.next_cursor.as_deref(), Some("3"));
        let p3 = page_full_set(all(), 3, 2);
        assert_eq!(p3.items, vec![5]);
        assert_eq!(p3.next_cursor, None);
        // An exactly-full final window ends the listing with no next cursor
        // (no trailing empty fetch, and no repeat of the same results).
        let exact = page_full_set(vec![1, 2], 1, 2);
        assert_eq!(exact.items, vec![1, 2]);
        assert_eq!(exact.next_cursor, None);
        // A window larger than the set returns everything, once.
        let small = page_full_set(vec![1], 1, 100);
        assert_eq!(small.items, vec![1]);
        assert_eq!(small.next_cursor, None);
        // Pages past the end are empty with no next cursor.
        let past = page_full_set(all(), 4, 2);
        assert!(past.items.is_empty());
        assert_eq!(past.next_cursor, None);
        let empty = page_full_set(Vec::<i32>::new(), 1, 2);
        assert!(empty.items.is_empty());
        assert_eq!(empty.next_cursor, None);
    }

    #[test]
    fn rest_exhaustive_page_loop_termination() {
        // A full page continues to the next one.
        assert!(rest_fetch_next_page(1, 100, 100));
        assert!(rest_fetch_next_page(5, 100, 100));
        // A short or empty page stops the loop.
        assert!(!rest_fetch_next_page(1, 40, 100));
        assert!(!rest_fetch_next_page(1, 0, 100));
        // The safety cap stops the loop even on a full page: the last page
        // fetched is `REST_EXHAUSTIVE_MAX_PAGES`.
        assert!(rest_fetch_next_page(
            REST_EXHAUSTIVE_MAX_PAGES - 1,
            100,
            100
        ));
        assert!(!rest_fetch_next_page(REST_EXHAUSTIVE_MAX_PAGES, 100, 100));
        assert!(!rest_fetch_next_page(
            REST_EXHAUSTIVE_MAX_PAGES + 1,
            100,
            100
        ));
    }

    #[test]
    fn maps_user_identity_and_omits_credentials() {
        let u = map_user_identity(json!({
            "login": "octocat",
            "id": 583_231,
            "name": "The Octocat",
            "avatar_url": "https://avatars.githubusercontent.com/u/583231",
            "html_url": "https://github.com/octocat"
        }))
        .unwrap();
        assert_eq!(u.login, "octocat");
        assert_eq!(u.id, Some(583_231));
        let wire = serde_json::to_value(&u).unwrap();
        assert_eq!(wire["login"], "octocat");
        assert_eq!(
            wire["avatarUrl"],
            "https://avatars.githubusercontent.com/u/583231"
        );
        assert_eq!(wire["htmlUrl"], "https://github.com/octocat");
    }

    #[test]
    fn user_identity_minimal_shape() {
        let u = map_user_identity(json!({ "login": "u" })).unwrap();
        let wire = serde_json::to_value(&u).unwrap();
        assert_eq!(wire["login"], "u");
        assert!(wire.get("id").is_none());
        assert!(wire.get("name").is_none());
        assert!(wire.get("avatarUrl").is_none());
        assert!(wire.get("htmlUrl").is_none());
    }

    #[test]
    fn rewrites_repo_search_query() {
        assert_eq!(
            build_repo_search_query("facebook/react"),
            "react user:facebook"
        );
        assert_eq!(build_repo_search_query("facebook/"), "user:facebook");
        assert_eq!(build_repo_search_query("/react"), "react");
        assert_eq!(build_repo_search_query("react"), "react");
        assert_eq!(
            build_repo_search_query("  vercel/next.js  "),
            "next.js user:vercel"
        );
        assert_eq!(build_repo_search_query("   "), "");
        assert_eq!(build_repo_search_query(""), "");
    }

    #[test]
    fn rewrites_user_search_query() {
        assert_eq!(
            build_user_search_query("octocat"),
            "octocat in:login type:user"
        );
        assert_eq!(
            build_user_search_query("  @octocat  "),
            "octocat in:login type:user"
        );
        assert_eq!(
            build_user_search_query("octo-cat42"),
            "octo-cat42 in:login type:user"
        );
        assert_eq!(build_user_search_query("@"), "");
        assert_eq!(build_user_search_query("   "), "");
        assert_eq!(build_user_search_query(""), "");
    }

    /// Search syntax never leaks through: the query is cut at the first
    /// non-login character, so qualifiers, booleans, quotes and parentheses
    /// in the typed text can neither widen the login-prefix contract nor
    /// break the forge request.
    #[test]
    fn user_search_query_keeps_only_the_login_prefix() {
        assert_eq!(
            build_user_search_query("alice in:name"),
            "alice in:login type:user"
        );
        assert_eq!(
            build_user_search_query("foo OR bar"),
            "foo in:login type:user"
        );
        assert_eq!(
            build_user_search_query("repos:>100"),
            "repos in:login type:user"
        );
        assert_eq!(
            build_user_search_query("@bob@example.com"),
            "bob in:login type:user"
        );
        assert_eq!(
            build_user_search_query("octo\"cat"),
            "octo in:login type:user"
        );
        // A bare qualifier is just the login prefix before its colon.
        assert_eq!(build_user_search_query("in:name"), "in in:login type:user");
        // No login prefix at all: nothing to search.
        assert_eq!(build_user_search_query("(x)"), "");
        assert_eq!(build_user_search_query("\"quoted\""), "");
        assert_eq!(build_user_search_query("@ (x)"), "");
    }

    #[test]
    fn builds_pr_search_query() {
        let repo = RepoRef::new("o", "r");
        let repo = std::slice::from_ref(&repo);
        // Involvement-only (the pre-existing branch shape).
        assert_eq!(
            build_pr_search_query(repo, "open", Some(PrInvolvement::Created), None),
            "is:pr repo:o/r is:open author:@me"
        );
        // Free text combines with involvement and state.
        assert_eq!(
            build_pr_search_query(
                repo,
                "closed",
                Some(PrInvolvement::ReviewRequested),
                Some("panic on save")
            ),
            "is:pr repo:o/r is:closed review-requested:@me panic on save"
        );
        // Free text without involvement still searches; text is trimmed.
        assert_eq!(
            build_pr_search_query(repo, "merged", None, Some("  flaky test  ")),
            "is:pr repo:o/r is:merged flaky test"
        );
        // Blank text adds no clause.
        assert_eq!(
            build_pr_search_query(repo, "open", Some(PrInvolvement::Involves), Some("   ")),
            "is:pr repo:o/r is:open involves:@me"
        );
    }

    #[test]
    fn builds_issue_search_query() {
        let repo = RepoRef::new("o", "r");
        let repo = std::slice::from_ref(&repo);
        assert_eq!(
            build_issue_search_query(repo, "open", None, "login bug"),
            "is:issue repo:o/r state:open login bug"
        );
        assert_eq!(
            build_issue_search_query(repo, "closed", None, "crash"),
            "is:issue repo:o/r state:closed crash"
        );
        // `all` carries no state clause; text is trimmed.
        assert_eq!(
            build_issue_search_query(repo, "all", None, "  crash  "),
            "is:issue repo:o/r crash"
        );
        // Comma-separated labels become quoted `label:` clauses.
        assert_eq!(
            build_issue_search_query(repo, "open", Some("bug, needs triage ,"), "crash"),
            "is:issue repo:o/r state:open label:\"bug\" label:\"needs triage\" crash"
        );
    }

    /// A multi-repo scope is ONE query with a `repo:` qualifier per repo, the
    /// addressed repo first and the extras in caller order, for 1..=6 repos;
    /// every other clause keeps its single-repo position. A blank issue
    /// search over several repos is a bare scope query (the multi-repo
    /// blank-query path routes through search).
    #[test]
    fn builds_multi_repo_search_queries() {
        let primary = RepoRef::new("o", "r");
        let extras: Vec<RepoRef> = (1..=5)
            .map(|i| RepoRef::new(format!("o{i}"), format!("r{i}")))
            .collect();
        for n in 0..=extras.len() {
            let scope = search_scope(&primary, &extras[..n]);
            assert_eq!(scope.len(), n + 1);
            let qualifiers = scope
                .iter()
                .map(|r| format!("repo:{}/{}", r.owner, r.name))
                .collect::<Vec<_>>()
                .join(" ");
            assert_eq!(
                build_pr_search_query(&scope, "open", Some(PrInvolvement::Created), Some("x")),
                format!("is:pr {qualifiers} is:open author:@me x")
            );
            assert_eq!(
                build_issue_search_query(&scope, "closed", Some("bug"), "x"),
                format!("is:issue {qualifiers} state:closed label:\"bug\" x")
            );
            assert_eq!(
                build_issue_search_query(&scope, "all", None, ""),
                format!("is:issue {qualifiers}")
            );
        }
        let scope = search_scope(&primary, &extras[..2]);
        assert_eq!(
            build_pr_search_query(&scope, "open", None, None),
            "is:pr repo:o/r repo:o1/r1 repo:o2/r2 is:open"
        );
    }

    #[test]
    fn search_term_strips_blank_input() {
        assert_eq!(search_term(None), None);
        assert_eq!(search_term(Some("")), None);
        assert_eq!(search_term(Some("   ")), None);
        assert_eq!(search_term(Some("  x  ")), Some("x"));
    }

    #[test]
    fn sanitizes_search_syntax_in_free_text() {
        // Plain text passes through (whitespace collapsed).
        assert_eq!(sanitize_search_text("login  bug"), "login bug");
        // Qualifier-shaped tokens are quoted so they cannot widen the
        // builder-owned `repo:` scope.
        assert_eq!(
            sanitize_search_text("crash repo:other/repo"),
            "crash \"repo:other/repo\""
        );
        // Boolean operators are quoted into literals.
        assert_eq!(sanitize_search_text("a OR b"), "a \"OR\" b");
        assert_eq!(sanitize_search_text("NOT ready"), "\"NOT\" ready");
        // Embedded quotes are stripped before quoting.
        assert_eq!(sanitize_search_text("\"repo:x/y\" fix"), "\"repo:x/y\" fix");
        // The builders keep the scope prefix intact around sanitized text.
        let repo = RepoRef::new("o", "r");
        let repo = std::slice::from_ref(&repo);
        assert_eq!(
            build_issue_search_query(repo, "open", None, "x repo:evil/evil"),
            "is:issue repo:o/r state:open x \"repo:evil/evil\""
        );
        assert_eq!(
            build_pr_search_query(repo, "open", None, Some("a OR org:evil")),
            "is:pr repo:o/r is:open a \"OR\" \"org:evil\""
        );
    }

    #[test]
    fn pr_involvement_serializes_kebab_case() {
        assert_eq!(
            serde_json::to_value(PrInvolvement::ReviewRequested).unwrap(),
            json!("review-requested")
        );
        assert_eq!(
            serde_json::to_value(PrInvolvement::Created).unwrap(),
            json!("created")
        );
        assert_eq!(
            serde_json::from_value::<PrInvolvement>(json!("involves")).unwrap(),
            PrInvolvement::Involves
        );
    }

    #[test]
    fn decodes_contents_file_payload() {
        // "hello world\n" base64-encoded, wrapped the way GitHub wraps it.
        let v = json!({
            "type": "file",
            "encoding": "base64",
            "content": "aGVsbG8g\nd29ybGQK\n",
        });
        assert_eq!(decode_contents_file(&v).unwrap(), "hello world\n");
    }

    #[test]
    fn decodes_contents_file_defaults_to_base64_encoding() {
        let v = json!({ "content": "e30=" });
        assert_eq!(decode_contents_file(&v).unwrap(), "{}");
    }

    #[test]
    fn contents_directory_payload_is_decode_error() {
        let v = json!([{ "type": "file", "name": "a.txt" }]);
        let err = decode_contents_file(&v).unwrap_err();
        assert!(matches!(err, Error::Decode(_)), "got {err:?}");
    }

    #[test]
    fn contents_missing_content_is_decode_error() {
        let v = json!({ "type": "file", "encoding": "base64" });
        assert!(matches!(
            decode_contents_file(&v).unwrap_err(),
            Error::Decode(_)
        ));
    }

    #[test]
    fn contents_unsupported_encoding_is_decode_error() {
        let v = json!({ "content": "abc", "encoding": "none" });
        assert!(matches!(
            decode_contents_file(&v).unwrap_err(),
            Error::Decode(_)
        ));
    }

    #[test]
    fn contents_invalid_base64_is_decode_error() {
        let v = json!({ "content": "!!!not-base64!!!", "encoding": "base64" });
        assert!(matches!(
            decode_contents_file(&v).unwrap_err(),
            Error::Decode(_)
        ));
    }

    #[test]
    fn contents_non_utf8_is_decode_error() {
        // 0xFF 0xFE is not valid UTF-8.
        let v = json!({ "content": "//4=", "encoding": "base64" });
        assert!(matches!(
            decode_contents_file(&v).unwrap_err(),
            Error::Decode(_)
        ));
    }

    #[test]
    fn encodes_path_segments_for_contents_route() {
        // Slashes stay as separators; unreserved chars pass through.
        assert_eq!(
            encode_path_segments(".intent/config.json"),
            ".intent/config.json"
        );
        // Spaces, `#`, `?`, `%` cannot break or redirect the route.
        assert_eq!(
            encode_path_segments("dir name/f#1?x=2 50%.json"),
            "dir%20name/f%231%3Fx%3D2%2050%25.json"
        );
    }
}
