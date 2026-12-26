//! Wire-policy glue for the `pr.*` survivors and shared forge plumbing
//! (§5.7, §7.5, §7.6).
//!
//! Pure mapping/aggregation ported from the TS ground truth (`ws-pr-api.ts`,
//! `github.service.ts`): the `pr.status` summary, the workspace↔PR linkage
//! rules behind `pr.refresh` and the background sweep, and the review /
//! check-run / thread aggregation backing the MCP-only `ws.pr.snapshot`
//! engine. The forge calls themselves go through the host-agnostic
//! [`SourceControl`] trait; this module owns only the parity-critical glue so it
//! stays unit-testable without a network.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use intent_core::{parse_iso, Error, PullRequestInfo, PullRequestStatus, Result, Workspace};
use intent_sourcecontrol::{
    CheckRun, CheckState, MergeMethod, MergeRequirementSignals, Page, PageParams, PrAncestry,
    PrObservation, PrQuery, PrState, PullRequest, RepoRef, Review, ReviewComment, ReviewDecision,
    ReviewThread, ReviewThreadComment, ReviewVerdict, RollupCheck, RollupCheckKind, SourceControl,
    SourceControlRegistry, SourceControlSettings,
};
use time::OffsetDateTime;

mod qualified_snapshot;
#[cfg_attr(
    not(test),
    expect(
        clippy::allow_attributes,
        reason = "The frozen helper must compile both before and after consumer integration"
    ),
    allow(dead_code, reason = "qualified read consumer is integrated separately")
)]
pub(crate) fn qualified_review_snapshot(
    target: &intent_core::ReviewTarget,
    observation: &intent_sourcecontrol::ReviewObservation,
) -> intent_core::Result<serde_json::Value> {
    qualified_snapshot::qualified_review_snapshot(target, observation)
}

/// TS `NO_ACTIVE_PR_ERROR`; every active-PR-scoped method needs one (§5.7).
pub(crate) const NO_ACTIVE_PR: &str = "No active PR";

/// Map a forge error onto the domain `Internal` error (→ `-32603`): the TS
/// `pr.*` handlers wrap every underlying throw in `INTERNAL_ERROR` (§5.7), and
/// the graceful "not configured" path (§8.3) surfaces the same way.
/// `Unsupported` (§7.2/§7.4 capability gating) maps onto a stable wire message
/// with the `unsupported by provider:` prefix so clients can match on it.
/// `RateLimited` keeps its class ([`Error::RateLimited`], same `-32603` wire
/// code) so the background sweeps can detect quota exhaustion and pause
/// instead of misreporting it as an auth/internal error (monorepo#2961).
pub(crate) fn map_sc_err(e: intent_sourcecontrol::Error) -> Error {
    crate::execution_call::forge_error(e)
}

/// Resolve the active [`SourceControl`]: the injected handle (tests / explicit
/// wiring) else the registry-built provider from default settings (token from
/// `secrets` — the calling `Services`' store — / env / `gh`, §7.3). A missing token yields `Internal` (graceful).
/// `override_uri` is the calling `Services`' API-base override
/// (`Services::github_api_base_uri`), so a test's mock applies here too.
/// Async because the keychain / `gh` lookups run on the blocking pool with
/// bounded timeouts so a wedged OS keychain or hung child never blocks the
/// async runtime.
pub(crate) async fn resolve_source_control(
    injected: Option<Arc<dyn SourceControl>>,
    override_uri: Option<&str>,
    secrets: &intent_core::SharedSecretStore,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<Arc<dyn SourceControl>> {
    if let Some(reason) = secrets.quarantine_reason(intent_sourcecontrol::token::SECRET_ACCOUNT) {
        tracing::warn!(
            %reason,
            "refusing quarantined GitHub credential during source-control resolution"
        );
        return Err(map_sc_err(intent_sourcecontrol::Error::NotConfigured(
            format!(
                "GitHub credential is quarantined ({reason}); reconnect or revoke to reconcile"
            ),
        )));
    }
    if let Some(sc) = injected {
        return Ok(sc);
    }
    default_forge_registry(override_uri, secrets, egress_policy)
        .await
        .map_err(map_sc_err)
}

/// The only place the daemon builds its forge client from default settings:
/// it applies the API-base seam ([`crate::invite_ops::resolve_api_base_uri`]:
/// `override_uri`, else `$INTENTD_GITHUB_API_BASE_URI`, loopback-or-https
/// only), so a test daemon's forge reads reach its mock and never
/// api.github.com with a fake token (intentd#3712). Returns the raw forge
/// error so callers can tell `NotConfigured` apart.
/// `default_forge_settings_lint` rejects any other default-settings or
/// registry build.
pub(crate) async fn default_forge_registry(
    override_uri: Option<&str>,
    secrets: &intent_core::SharedSecretStore,
    egress_policy: &intent_core::EgressPolicy,
) -> std::result::Result<Arc<dyn SourceControl>, intent_sourcecontrol::Error> {
    let mut settings = SourceControlSettings::default();
    settings.github.api_base_url = crate::invite_ops::resolve_api_base_uri(override_uri);
    settings.egress_policy = egress_policy.clone();
    SourceControlRegistry::from_settings(&settings, secrets).await
}

/// The workspace's forge repository ([`Workspace::repo`]) for its active
/// provider, or [`NO_ACTIVE_PR`] when either slug half is unset (§7.6).
pub(crate) fn repo_of(ws: &Workspace) -> Result<RepoRef> {
    ws.repo()
        .ok_or_else(|| Error::Internal(NO_ACTIVE_PR.to_string()))
}

/// Parse the `ws.pr.snapshot` cross-repo override: an `"owner/name"` slug
/// with exactly one `/` and both halves non-empty.
pub(crate) fn parse_repo_slug(slug: &str) -> Result<(String, String)> {
    let trimmed = slug.trim();
    if let Some((owner, name)) = trimmed.split_once('/') {
        if !owner.is_empty() && !name.is_empty() && !name.contains('/') {
            return Ok((owner.to_string(), name.to_string()));
        }
    }
    Err(Error::InvalidParams(format!(
        "repo must be an \"owner/name\" slug, got `{slug}`"
    )))
}

/// Whether a `git.root-maintenance` run maintains `ws`'s git roots: a
/// `full` run maintains every workspace, any other run those active (by
/// `updatedAt` or `lastActivity`, an unparseable stamp counting as active)
/// in the 30 minutes before `now`. These metadata clocks schedule local
/// work only, independently of forge admission.
pub(crate) fn local_root_maintenance_due(ws: &Workspace, full: bool, now: OffsetDateTime) -> bool {
    if full {
        return true;
    }
    let cutoff = now - time::Duration::minutes(30);
    let active = |ts: &str| parse_iso(ts).is_none_or(|at| at >= cutoff);
    active(&ws.updated_at) || ws.last_activity.as_deref().is_some_and(active)
}

/// The workspace's active PR number, or [`NO_ACTIVE_PR`] when unlinked.
pub(crate) fn active_pr_number(ws: &Workspace) -> Result<u64> {
    ws.pr_number
        .ok_or_else(|| Error::Internal(NO_ACTIVE_PR.to_string()))
}

// ===========================================================================
// Workspace ↔ PR linkage (§7.6). The matching rule ports from the TS side:
// a PR belongs to a workspace when its head ref equals the workspace's OWN
// branch (`pr.head.ref === workspace.branch`) OR its source branch matches
// the workspace's `baseRef` (`matchesBaseRef` in the FE `baseref-matching.ts`
// — review workspaces created *for* a PR store that PR's head as `baseRef`).
// Branch match takes precedence where ordering matters. The baseRef arm only
// strips a conservative remote-name allowlist (`origin/`, `upstream/`,
// `fork/`) so slashed local branches are never over-stripped.
// ===========================================================================

/// Outcome of a single workspace PR refresh (§7.6). Drives which `pr:*` event
/// (if any) the caller emitted; `Skipped`/`Unchanged` emit nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrRefreshOutcome {
    /// Not eligible (remote/archived workspace, no repo, or no branch),
    /// or an automatic refresh deferred by idle/quota admission.
    /// Git-root refreshes still run the repo-scoped stale-pool heal on a
    /// branchless root ([`refresh_stale_pool_entries`]), upgrading to
    /// `Updated` when it changed the pool.
    Skipped,
    /// Eligible but nothing changed (linked PR snapshot identical; or no
    /// matching PR found during discovery).
    Unchanged,
    /// A previously unlinked workspace gained a PR link (`pr:linked`).
    Linked,
    /// A linked PR's persisted snapshot changed (`pr:updated`).
    Updated,
    /// A stale link was cleared after a positive mismatch against both the
    /// workspace's branch and its `baseRef` (`pr:unlinked`).
    Unlinked,
}

impl PrRefreshOutcome {
    /// The lowercase wire form of the outcome for the `pr.refresh` result
    /// (PROTOCOL §5.7 extension).
    pub(crate) fn as_wire_str(self) -> &'static str {
        match self {
            PrRefreshOutcome::Skipped => "skipped",
            PrRefreshOutcome::Unchanged => "unchanged",
            PrRefreshOutcome::Linked => "linked",
            PrRefreshOutcome::Updated => "updated",
            PrRefreshOutcome::Unlinked => "unlinked",
        }
    }
}

/// True when `pr.head.ref` (the host-agnostic `source_branch`) equals the
/// workspace's own `branch`, and both are non-empty — the link/discovery rule.
pub(crate) fn pr_matches_branch(pr: &PullRequest, branch: &str) -> bool {
    !pr.source_branch.is_empty() && !branch.is_empty() && pr.source_branch == branch
}

/// Port of the FE `baseref-matching.ts::matchesBaseRef` (§7.6): true when a
/// PR's `source_branch` matches the workspace's `baseRef`. Raw equality always
/// wins (covers plain branches and slashed local branches alike); when
/// `base_ref` starts with a known remote from [`intent_git::refs::CANONICAL_BASE_REF_REMOTES`]
/// the stripped remainder is also compared — defensive, covering legacy rows
/// persisted before write-side canonicalisation. First path segments outside
/// the allowlist are NOT stripped (`feature/foo` never matches `foo`);
/// empty/absent inputs never match.
pub(crate) fn matches_base_ref(pr_source_branch: &str, base_ref: Option<&str>) -> bool {
    let Some(base_ref) = base_ref.filter(|s| !s.is_empty()) else {
        return false;
    };
    if pr_source_branch.is_empty() {
        return false;
    }
    if pr_source_branch == base_ref {
        return true;
    }
    let stripped = crate::canonicalise_base_ref(base_ref);
    stripped != base_ref && stripped == pr_source_branch
}

/// Combined §7.6 link predicate: a PR matches a workspace when its head ref
/// equals the workspace's own `branch` OR its source branch matches the
/// workspace's `baseRef`. Branch match takes precedence where ordering
/// matters (see [`discover_matching_open_pr`]).
pub(crate) fn pr_matches_workspace(pr: &PullRequest, branch: &str, base_ref: Option<&str>) -> bool {
    pr_matches_branch(pr, branch) || matches_base_ref(&pr.source_branch, base_ref)
}

/// The §7.6 stale-unlink rule: true only on a POSITIVE mismatch against the
/// whole workspace — the PR's `source_branch` is known, at least one of the
/// workspace's `branch` / `baseRef` is known, and NEITHER matches. Unknown
/// inputs (empty `source_branch`, or both `branch` and `baseRef` empty) are
/// "cannot determine" and never clear a link, mirroring the TS guard that only
/// clears a stale link when the source branch is present and differs; a
/// branch-less workspace with a mismatching `baseRef` still unlinks.
pub(crate) fn pr_workspace_mismatch(
    pr: &PullRequest,
    branch: &str,
    base_ref: Option<&str>,
) -> bool {
    if pr.source_branch.is_empty() {
        return false;
    }
    let branch_known = !branch.is_empty();
    let base_ref_known = base_ref.is_some_and(|s| !s.is_empty());
    if !branch_known && !base_ref_known {
        return false;
    }
    !pr_matches_workspace(pr, branch, base_ref)
}

/// Port of the FE `getBaseRefMatchCandidates`: the head-query candidates for a
/// workspace `baseRef` — the raw value plus the allowlist-stripped remainder
/// when it differs (legacy remote-qualified rows). Empty/absent `baseRef`
/// yields no candidates.
pub(crate) fn base_ref_match_candidates(base_ref: Option<&str>) -> Vec<String> {
    let Some(base_ref) = base_ref.filter(|s| !s.is_empty()) else {
        return Vec::new();
    };
    let mut candidates = vec![base_ref.to_string()];
    let stripped = crate::canonicalise_base_ref(base_ref);
    if stripped != base_ref {
        candidates.push(stripped);
    }
    candidates
}

/// Discover the open PR a workspace should link (§7.6): query head = the
/// workspace's own `branch` first (branch match takes precedence); when that
/// yields no match, fall back to one open-PR query per `baseRef` candidate
/// (skipping candidates equal to `branch` — already covered) and accept PRs
/// matching the combined branch-OR-baseRef predicate. `exclude` drops a
/// just-merged/closed PR number so relink never loops back onto it. When
/// several PRs match, the highest number wins so selection is deterministic
/// regardless of forge sort order.
pub(crate) async fn discover_matching_open_pr(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    branch: &str,
    base_ref: Option<&str>,
    exclude: Option<u64>,
) -> std::result::Result<Option<PullRequest>, intent_sourcecontrol::Error> {
    if !branch.is_empty() {
        let query = PrQuery {
            state: Some(PrState::Open),
            head: Some(branch.to_string()),
            ..Default::default()
        };
        if let Some(pr) = sc
            .list_prs(repo_ref, query)
            .await?
            .items
            .into_iter()
            .filter(|p| Some(p.number) != exclude && pr_matches_branch(p, branch))
            .max_by_key(|p| p.number)
        {
            return Ok(Some(pr));
        }
    }
    let mut best: Option<PullRequest> = None;
    for candidate in base_ref_match_candidates(base_ref) {
        if candidate == branch {
            continue;
        }
        let query = PrQuery {
            state: Some(PrState::Open),
            head: Some(candidate),
            ..Default::default()
        };
        let matched = sc
            .list_prs(repo_ref, query)
            .await?
            .items
            .into_iter()
            .filter(|p| Some(p.number) != exclude && pr_matches_workspace(p, branch, base_ref))
            .max_by_key(|p| p.number);
        if let Some(p) = matched {
            if best.as_ref().is_none_or(|b| p.number > b.number) {
                best = Some(p);
            }
        }
    }
    Ok(best)
}

fn collect_strings<'a>(value: &'a serde_json::Value, out: &mut Vec<&'a str>) {
    match value {
        serde_json::Value::String(s) => out.push(s),
        serde_json::Value::Array(items) => items.iter().for_each(|v| collect_strings(v, out)),
        serde_json::Value::Object(map) => map.values().for_each(|v| collect_strings(v, out)),
        _ => {}
    }
}

/// The shell command of a tool call's input: `command` (or `cmd`) as a
/// string (Claude Code's Bash) or an argv array (Codex), joined by spaces.
/// Other input fields (a description, the echoed title) are never read.
fn tool_command(input: &serde_json::Value) -> Option<String> {
    let field = input.get("command").or_else(|| input.get("cmd"))?;
    match field {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Array(items) => Some(
            items
                .iter()
                .filter_map(serde_json::Value::as_str)
                .collect::<Vec<_>>()
                .join(" "),
        ),
        _ => None,
    }
}

/// The PRs an agent's finished shell tool call opened: its command runs
/// `gh pr create` and an output line is exactly a github.com PR URL, as `gh`
/// prints for a new PR and after "already exists:" for an existing one. A
/// URL inside other text (a log, a grep hit) is not one. Each
/// `(repo, number)` appears once.
pub(crate) fn created_pr_refs(
    input: &serde_json::Value,
    output: &serde_json::Value,
) -> Vec<(RepoRef, u64)> {
    static GH_PR_CREATE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?:^|[\s;&|(`])(?:\S*/)?gh\s+pr\s+create\b")
            .expect("valid gh pr create pattern")
    });
    static PR_URL_LINE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"^https://github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)/pull/(\d+)$")
            .expect("valid PR URL pattern")
    });
    if !tool_command(input).is_some_and(|command| GH_PR_CREATE.is_match(&command)) {
        return Vec::new();
    }
    let mut outputs = Vec::new();
    collect_strings(output, &mut outputs);
    let mut found: Vec<(RepoRef, u64)> = Vec::new();
    for line in outputs.iter().flat_map(|text| text.lines()) {
        let Some(caps) = PR_URL_LINE.captures(line.trim()) else {
            continue;
        };
        let Ok(number) = caps[3].parse::<u64>() else {
            continue;
        };
        let repo = RepoRef::new(&caps[1], &caps[2]);
        if !found.iter().any(|(r, n)| *n == number && *r == repo) {
            found.push((repo, number));
        }
    }
    found
}

/// Carry a persisted merge-queue signal onto a REST-only snapshot
/// (intent-hq/intent#5654). A REST read never observes the merge queue — a
/// queued PR reads `mergeable_state: "clean"` — so `fresh` arrives with
/// `is_in_merge_queue: None` whether or not the PR is still queued, and
/// taking it verbatim would erase the `Some(true)` the last signal-bearing
/// read ([`build_pr_info_with_merge_queue`], the `github.pulls.get` fold)
/// persisted. The rule: an incoming `None` inherits the persisted `Some(true)`
/// while the PR stays **open, non-draft and on the same known `head_sha`**;
/// it lapses when the PR leaves `Open` (merged / closed / draft), when the
/// head moves (a new push after a queue ejection), or when either head SHA is
/// unknown. A signal-bearing read always wins: `fresh` carrying `Some(_)`
/// (or written through [`upsert_pr_info_by_url`], which never carries) is
/// taken as reported.
///
/// The donor must be the same PR, not merely a same-numbered one: pools can
/// be cross-repository, and a queued `fork/repo#42` may share a commit with
/// an unqueued `upstream/repo#42` (the same head pushed to both), so identity
/// is the URL ([`same_pr_url`]) in addition to the number the caller matched.
pub(crate) fn carry_merge_queue_signal(fresh: &mut PullRequestInfo, previous: &PullRequestInfo) {
    if fresh.is_in_merge_queue.is_some()
        || previous.is_in_merge_queue != Some(true)
        || !same_pr_url(&fresh.url, &previous.url)
    {
        return;
    }
    let open = fresh.status == PullRequestStatus::Open && fresh.is_draft != Some(true);
    let same_head = matches!(
        (fresh.head_sha.as_deref(), previous.head_sha.as_deref()),
        (Some(a), Some(b)) if a == b
    );
    if open && same_head {
        fresh.is_in_merge_queue = Some(true);
    }
}

/// Upsert a PR snapshot into the daemon-owned `workspace.pull_requests` list
/// (keyed by PR number), returning `true` when the list actually changed.
/// Keeps merged/closed PRs recorded alongside the currently-linked one so the
/// FE can render the full per-branch PR history without a refetch (§7.6).
/// Pre-existing duplicates for the same number (e.g. written via
/// `workspace.update` before the daemon owned the list) are collapsed into the
/// single upserted entry.
///
/// This is the REST-only path (branch sweep, git-root sweep, `pr.refresh`,
/// stale-pool heal), so the entry the snapshot replaces lends it its
/// merge-queue signal per [`carry_merge_queue_signal`]; `info` is updated in
/// place so a caller persisting the same snapshot elsewhere
/// (`activePullRequest`) writes one coherent copy.
pub(crate) fn upsert_pr_info(
    list: &mut Option<Vec<PullRequestInfo>>,
    info: &mut PullRequestInfo,
) -> bool {
    let items = list.get_or_insert_with(Vec::new);
    if let Some(previous) = items.iter().find(|p| p.number == info.number) {
        carry_merge_queue_signal(info, previous);
    }
    let matches = items.iter().filter(|p| p.number == info.number).count();
    // Unchanged only when exactly one entry for this number exists and it
    // already equals the snapshot.
    if matches == 1 {
        let existing = items.iter_mut().find(|p| p.number == info.number).unwrap();
        if *existing == *info {
            return false;
        }
        *existing = info.clone();
        return true;
    }
    // 0 matches: append. >1 matches: collapse the duplicates, keeping the
    // fresh snapshot at the first duplicate's position.
    if matches == 0 {
        items.push(info.clone());
        return true;
    }
    let first = items.iter().position(|p| p.number == info.number).unwrap();
    items.retain(|p| p.number != info.number);
    items.insert(first, info.clone());
    true
}

/// PR URL identity for the passive `github.pulls.get` fold. The forge serves
/// PR URLs in its canonical slug casing while persisted URLs may carry a
/// client-supplied variant (`workspace.update` accepts them unchanged), so
/// two URLs name the same PR when they agree ignoring ASCII case — the
/// in-memory counterpart of the `COLLATE NOCASE` store lookups
/// (`list_workspaces_referencing_pr_url` and its git-root sibling).
pub(crate) fn same_pr_url(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

/// URL-keyed sibling of [`upsert_pr_info`] for the passive `github.pulls.get`
/// fold: a fetched snapshot replaces every pool entry sharing its `url`
/// ([`same_pr_url`]; appending when absent) and never a same-numbered PR from
/// another repository. Pre-existing same-URL duplicates collapse into the
/// single fetched snapshot at the first duplicate's position, so no stale
/// copy outlives the fold. Returns `true` when the list actually changed.
///
/// The fold rides a signal-bearing full read, so — unlike [`upsert_pr_info`]
/// — the snapshot's `is_in_merge_queue` is taken as reported and never
/// inherits the replaced entry's: a `None` here means the read observed the
/// PR not queued (or the host reported nothing), which clears a persisted
/// `Some(true)` ([`carry_merge_queue_signal`]).
pub(crate) fn upsert_pr_info_by_url(
    list: &mut Option<Vec<PullRequestInfo>>,
    info: &PullRequestInfo,
) -> bool {
    let items = list.get_or_insert_with(Vec::new);
    let same = |p: &PullRequestInfo| same_pr_url(&p.url, &info.url);
    let matches = items.iter().filter(|p| same(p)).count();
    if matches == 1 {
        let existing = items.iter_mut().find(|p| same(p)).unwrap();
        if *existing == *info {
            return false;
        }
        *existing = info.clone();
        return true;
    }
    if matches == 0 {
        items.push(info.clone());
        return true;
    }
    let first = items.iter().position(&same).unwrap();
    items.retain(|p| !same(p));
    items.insert(first, info.clone());
    true
}

/// The cache-hit projection of the passive fold (intent-hq/intent#5654). The
/// fold runs on every serve, fetched or cached: a fetch writes the fresh
/// record whole, while a snapshot served from the shared PR cache — a hit,
/// no forge read of its own — writes **only** `is_in_merge_queue`, and only
/// onto a persisted copy on the **same known head**. Rationale: a
/// `ws.pr.snapshot` (or another reader's fill) can seed the cache with the
/// queue signal the pool never received, and the next hover must land it
/// instead of skipping the fold as a hit; but a REST sweep may have run
/// between the fill and the hit, so writing the older cached record back
/// would roll fresher pool fields (title, `updatedAt`, `mergeableState`,
/// status) back — the queue signal is the one field only a signal-bearing
/// read owns. A differing head means the cached signal describes a head the
/// pool has already left (or an unknown one): nothing is written. Returns
/// whether `persisted` changed; an agreeing hit writes nothing.
pub(crate) fn project_served_queue_signal(
    persisted: &mut PullRequestInfo,
    served: &PullRequestInfo,
) -> bool {
    let same_known_head = persisted.head_sha.is_some() && persisted.head_sha == served.head_sha;
    let queue = served.is_in_merge_queue.filter(|&queued| {
        queued && persisted.status == PullRequestStatus::Open && persisted.is_draft != Some(true)
    });
    if !same_known_head || persisted.is_in_merge_queue == queue {
        return false;
    }
    persisted.is_in_merge_queue = queue;
    true
}

/// [`project_served_queue_signal`] over a pool: every entry sharing the
/// served URL ([`same_pr_url`]) takes the projection; an absent entry is
/// never added (a hit never grows a pool). Returns whether any entry changed.
pub(crate) fn project_pool_queue_signal(
    pool: &mut Option<Vec<PullRequestInfo>>,
    served: &PullRequestInfo,
) -> bool {
    let Some(items) = pool.as_mut() else {
        return false;
    };
    let mut changed = false;
    for p in items.iter_mut() {
        if same_pr_url(&p.url, &served.url) {
            changed |= project_served_queue_signal(p, served);
        }
    }
    changed
}

/// Rebase a REST-path `pull_requests` list about to be persisted onto the
/// pool currently in the store (intent-hq/intent#5654). REST refreshes build
/// their list from a row read taken before the forge round trip (the sweep
/// reads it once at sweep start), so a signal-bearing `github.pulls.get`
/// fold landing in between is invisible to them: taking the list verbatim
/// would erase a concurrent enqueue (the fold's `Some(true)` is not in the
/// snapshot the carry ran against) or resurrect a concurrent dequeue (the
/// snapshot still holds the `Some(true)` the fold cleared) — and, unlike the
/// plain REST fields, [`carry_merge_queue_signal`] would then perpetuate the
/// stale value sweep after sweep instead of converging. Runs inside the
/// store's write transaction, against the row as it is at write time:
///
/// - an entry whose number is in `refreshed` was fetched fresh from the forge
///   this pass, so its REST fields stand and only its queue signal is
///   re-derived — the snapshot-based carry is discarded and
///   [`carry_merge_queue_signal`] reruns against the persisted same-PR
///   entry;
/// - any other entry was not touched this pass, so the persisted copy (at
///   least as new as the snapshot's) replaces it wholesale;
/// - a persisted entry the outgoing list lacks (appended by a concurrent
///   fold) is kept.
///
/// Identity is number plus [`same_pr_url`] throughout, so a same-numbered PR
/// of another repository never donates or replaces. A row with no persisted
/// list leaves `outgoing` as built.
pub(crate) fn rebase_pool_on_persisted(
    outgoing: &mut Option<Vec<PullRequestInfo>>,
    persisted: Option<Vec<PullRequestInfo>>,
    refreshed: &[u64],
) {
    let Some(persisted) = persisted else {
        return;
    };
    let same = |a: &PullRequestInfo, b: &PullRequestInfo| {
        a.number == b.number && same_pr_url(&a.url, &b.url)
    };
    let items = outgoing.get_or_insert_with(Vec::new);
    for entry in items.iter_mut() {
        let Some(current) = persisted.iter().find(|p| same(p, entry)) else {
            continue;
        };
        if refreshed.contains(&entry.number) {
            entry.is_in_merge_queue = None;
            carry_merge_queue_signal(entry, current);
        } else {
            *entry = current.clone();
        }
    }
    for current in persisted {
        if !items.iter().any(|e| same(e, &current)) {
            items.push(current);
        }
    }
}

/// Workspace form of [`rebase_pool_on_persisted`] for the REST-path
/// persist (`Store::update_workspace_pr_linkage_rebased`): rebases
/// `ws.pull_requests`, then re-mirrors `activePullRequest` from the linked
/// PR's rebased pool entry so the two persisted copies stay one coherent
/// snapshot.
pub(crate) fn rebase_workspace_pr_pool(
    ws: &mut Workspace,
    persisted: Option<Vec<PullRequestInfo>>,
    refreshed: &[u64],
) {
    rebase_pool_on_persisted(&mut ws.pull_requests, persisted, refreshed);
    if let (Some(number), Some(active)) = (ws.pr_number, ws.active_pull_request.as_mut()) {
        let pooled = ws.pull_requests.as_deref().and_then(|items| {
            items
                .iter()
                .find(|p| p.number == number && same_pr_url(&p.url, &active.url))
        });
        if let Some(entry) = pooled {
            *active = entry.clone();
        }
    }
}

/// Cap on stale `pull_requests` re-fetches per git root per sweep
/// (monorepo#3127). Bounds the forge calls added by
/// [`refresh_stale_pool_entries`] so a long PR history stays within the
/// sweep's per-root `PR_REFRESH_FETCH_TIMEOUT` budget; entries beyond the
/// cap converge over successive sweeps (oldest-updated first).
pub(crate) const MAX_STALE_POOL_REFETCHES: usize = 5;

/// Heal persisted staleness in a `pull_requests` list by re-fetching entries
/// against the forge and upserting their fresh snapshots (monorepo#3127).
/// Sweep-time work only — never attach this to an RPC read path (see the
/// RPC cost contract).
///
/// Every non-Merged entry (Open, Draft, AND Closed) is a candidate: Merged
/// is the only irreversible forge state — a Closed PR can be reopened, and
/// the list PR pool merge is deliberately one-way (a terminal entry is never
/// downgraded by a candidate), so only this authoritative re-fetch can move
/// a persisted Closed entry back to Open. `fetched_fresh` names PR numbers
/// already fetched fresh this pass (the linked / just-discovered PR), which
/// are skipped; every number this call re-fetches successfully is appended
/// to it, so the caller's persist can tell fresh entries from untouched ones
/// ([`rebase_pool_on_persisted`]). At most
/// [`MAX_STALE_POOL_REFETCHES`] entries are re-fetched per call, oldest
/// `updatedAt` first (unparseable timestamps sort oldest, ties by number);
/// fail-soft per entry — a forge error logs and keeps the persisted
/// snapshot, and each re-fetch is bounded by `per_entry_timeout` so one
/// hung connection (monorepo#1988 lineage) can never eat the caller's whole
/// per-root budget and starve the linked-PR delta persist that follows the
/// heal. Returns whether the list changed, plus the rate-limit detail when a
/// re-fetch hit the forge's quota (monorepo#2961) — the one non-fail-soft
/// class: the remaining candidates are skipped (they would burn the
/// exhausted quota for the same answer) and the caller pauses the sweeps
/// instead of this loop WARN-ing per entry.
pub(crate) async fn refresh_stale_pool_entries(
    services: &crate::Services,
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    list: &mut Option<Vec<PullRequestInfo>>,
    fetched_fresh: &mut Vec<u64>,
    per_entry_timeout: std::time::Duration,
) -> (bool, Option<String>) {
    let Some(items) = list.as_deref() else {
        return (false, None);
    };
    let mut candidates: Vec<(Option<OffsetDateTime>, u64)> = items
        .iter()
        .filter(|p| p.status != PullRequestStatus::Merged && !fetched_fresh.contains(&p.number))
        .map(|p| (parse_iso(&p.updated_at), p.number))
        .collect();
    // Unread/least-recently-attempted records first. Forge updatedAt alone
    // never moves for a quiet open PR, so it could pin the same five entries
    // ahead of the rest of a long history forever.
    candidates.sort_by_key(|(updated, number)| {
        (
            services.pr_discovery.last_attempt(sc, repo_ref, *number),
            *updated,
            *number,
        )
    });
    candidates.truncate(MAX_STALE_POOL_REFETCHES);
    let mut changed = false;
    for (_, number) in candidates {
        match tokio::time::timeout(
            per_entry_timeout,
            services.shared_pr_record(sc, repo_ref, number),
        )
        .await
        {
            Ok(Ok(pr)) => {
                fetched_fresh.push(number);
                changed |= upsert_pr_info(list, &mut build_pr_info(&pr));
            }
            Ok(Err(intent_sourcecontrol::Error::RateLimited(detail))) => {
                return (changed, Some(detail));
            }
            // Expected local admission, not a forge failure: the next
            // sweep retries it (intent-hq/intent#7264).
            Ok(Err(e)) if crate::pr_discovery::is_budget_deferral_sc(&e) => {
                tracing::debug!(
                    pr_number = number,
                    "stale PR pool re-fetch deferred by request budget; keeping persisted snapshot"
                );
            }
            Ok(Err(e)) => {
                tracing::warn!(
                    pr_number = number,
                    error = %e,
                    "stale PR pool re-fetch failed; keeping persisted snapshot"
                );
            }
            Err(_) => {
                tracing::warn!(
                    pr_number = number,
                    timeout = ?per_entry_timeout,
                    "stale PR pool re-fetch timed out; keeping persisted snapshot"
                );
            }
        }
    }
    (changed, None)
}

/// Derive the persisted [`PullRequestStatus`] from a forge PR (draft wins over
/// open; merged/closed map directly), mirroring [`derive_status_state`].
pub(crate) fn derive_pr_status(pr: &PullRequest) -> PullRequestStatus {
    match pr.state {
        PrState::Merged => PullRequestStatus::Merged,
        PrState::Closed => PullRequestStatus::Closed,
        PrState::Open if pr.draft => PullRequestStatus::Draft,
        PrState::Open => PullRequestStatus::Open,
    }
}

/// Build the persisted [`PullRequestInfo`] snapshot from a forge PR (§7.6).
/// Empty strings on optional fields collapse to `None` so absent values are
/// omitted from the wire, matching the TS `PullRequestInfo` JSON shape. The
/// REST `PullRequest` carries no merge-queue signal, so `is_in_merge_queue`
/// is `None`; see [`build_pr_info_with_merge_queue`] for the signal-bearing
/// read.
pub(crate) fn build_pr_info(pr: &PullRequest) -> PullRequestInfo {
    build_pr_info_with_merge_queue(pr, None)
}

/// [`build_pr_info`] for a signal-bearing read: `merge_queue_reported` is the
/// host's merge-queue state as reported by the same full read
/// ([`MergeRequirementsRead::merge_queue_reported`]). Only a reported `true`
/// is persisted (`Some(true)`); a reported `false` or an unreported state
/// both land as `None`, matching the presence-only
/// `MergeRequirements::is_in_merge_queue` (intent-hq/intent#5654).
pub(crate) fn build_pr_info_with_merge_queue(
    pr: &PullRequest,
    merge_queue_reported: Option<bool>,
) -> PullRequestInfo {
    let non_empty = |s: &str| (!s.is_empty()).then(|| s.to_string());
    PullRequestInfo {
        id: pr.number.to_string(),
        number: pr.number,
        url: pr.url.clone(),
        title: pr.title.clone(),
        status: derive_pr_status(pr),
        created_at: pr.created_at.clone(),
        updated_at: pr.updated_at.clone(),
        base_ref: non_empty(&pr.target_branch),
        head_ref: non_empty(&pr.source_branch),
        head_sha: pr.head_sha.clone().filter(|s| !s.is_empty()),
        author: non_empty(&pr.author),
        mergeable: pr.mergeable,
        mergeable_state: pr.mergeable_state.clone(),
        is_draft: Some(pr.draft),
        is_in_merge_queue: merge_queue_reported
            .filter(|&queued| queued && derive_pr_status(pr) == PullRequestStatus::Open),
    }
}

/// The 4-value wire state for `pr.status` (TS `getPullRequest` derivation:
/// merged wins, then draft, then open/closed).
pub(crate) fn derive_status_state(pr: &PullRequest) -> &'static str {
    if pr.state == PrState::Merged {
        "merged"
    } else if pr.draft {
        "draft"
    } else if pr.state == PrState::Closed {
        "closed"
    } else {
        "open"
    }
}

/// Port of `buildStatusSummary` (`ws-pr-api.ts`): a human-readable one-liner
/// from the derived `state`, `mergeable`, and raw `mergeable_state`.
pub(crate) fn build_status_summary(
    state: &str,
    mergeable: Option<bool>,
    mergeable_state: &str,
) -> String {
    let mut parts: Vec<String> = Vec::new();
    let has_conflicts = mergeable_state == "dirty";
    if state == "merged" {
        parts.push("✅ PR is merged.".to_string());
    } else if state == "closed" {
        parts.push("🚫 PR is closed.".to_string());
    } else {
        if state == "draft" {
            parts.push("📝 PR is a draft.".to_string());
        }
        if has_conflicts {
            parts.push("⚠️ PR has merge conflicts that need to be resolved.".to_string());
        } else if mergeable == Some(true) && mergeable_state == "clean" {
            parts.push("✅ PR is mergeable with no conflicts.".to_string());
        } else if mergeable_state == "unknown" || mergeable.is_none() {
            parts.push("⏳ GitHub is still computing mergeability.".to_string());
        }
        if mergeable_state == "blocked" {
            parts.push(
                "🔒 PR is blocked (e.g., required reviews or branch protection rules not met)."
                    .to_string(),
            );
        } else if mergeable_state == "unstable" {
            parts.push("⚠️ PR has failing status checks.".to_string());
        } else if mergeable_state == "behind" {
            parts.push(
                "🔄 PR branch is behind the target branch and needs to be updated.".to_string(),
            );
        }
    }
    if parts.is_empty() {
        parts.push(format!(
            "PR is in state: {state}, mergeableState: {mergeable_state}."
        ));
    }
    parts.join(" ")
}

/// Aggregated actionable-review counts for the `ws.pr.snapshot` `reviews`
/// block.
pub(crate) struct ReviewAggregate {
    pub approval_count: i64,
    pub changes_requested_count: i64,
}

/// Port of `github.service.getReviews`: keep the latest *actionable* review per
/// author (approve / request-changes), then derive the decision.
///
/// PARITY NOTE: GitHub's `DISMISSED` state collapses to the host-agnostic
/// `comment` verdict (§5.18 has only three verdicts), so a dismissal here is
/// treated as non-actionable rather than clearing a prior actionable review.
pub(crate) fn aggregate_reviews(reviews: &[Review]) -> ReviewAggregate {
    let mut order: Vec<String> = Vec::new();
    let mut latest: HashMap<String, (ReviewVerdict, String)> = HashMap::new();
    for r in reviews {
        if !matches!(
            r.verdict,
            ReviewVerdict::Approve | ReviewVerdict::RequestChanges
        ) {
            continue;
        }
        match latest.get(&r.author) {
            Some((_, prev_at)) if r.submitted_at <= *prev_at => {}
            Some(_) => {
                latest.insert(r.author.clone(), (r.verdict, r.submitted_at.clone()));
            }
            None => {
                order.push(r.author.clone());
                latest.insert(r.author.clone(), (r.verdict, r.submitted_at.clone()));
            }
        }
    }
    let mut approval_count = 0;
    let mut changes_requested_count = 0;
    for login in &order {
        match latest.get(login) {
            Some((ReviewVerdict::Approve, _)) => approval_count += 1,
            Some((ReviewVerdict::RequestChanges, _)) => changes_requested_count += 1,
            _ => {}
        }
    }
    ReviewAggregate {
        approval_count,
        changes_requested_count,
    }
}

/// Comment tallies for the `ws.pr.snapshot` `comments` block: the total number
/// of inline review comments across `threads` (EVERY thread comment counts,
/// including replies inside a thread) and the number of unresolved threads.
pub(crate) fn count_thread_comments(threads: &[ReviewThread]) -> (i64, i64) {
    let review_comment_count = threads
        .iter()
        .map(|t| i64::try_from(t.comments.len()).expect("value fits in i64"))
        .sum();
    let unresolved = i64::try_from(threads.iter().filter(|t| !t.is_resolved).count())
        .expect("value fits in i64");
    (review_comment_count, unresolved)
}

/// The `ws.pr.snapshot` `mergeBlockedReason` derivation: a human-readable
/// reason merging is blocked, non-`None` exactly when the PR is open (incl.
/// draft) and cannot be merged, from the [`derive_status_state`] `state`,
/// `mergeable`, and raw `mergeable_state`. Merged/closed PRs yield `None`;
/// for any other `mergeable_state` (e.g. still-computing `unknown`) a draft
/// PR or an explicit `mergeable == Some(false)` still produces a reason
/// before falling back to `None`.
pub(crate) fn merge_blocked_reason(
    state: &str,
    mergeable: Option<bool>,
    mergeable_state: &str,
) -> Option<String> {
    if state == "merged" || state == "closed" {
        return None;
    }
    let reason = match mergeable_state {
        "dirty" => Some("merge conflicts"),
        "blocked" => Some("blocked by required checks or reviews"),
        "behind" => Some("branch behind base"),
        _ if state == "draft" => Some("draft PRs cannot be merged"),
        _ if mergeable == Some(false) => Some("not mergeable"),
        _ => None,
    };
    reason.map(str::to_string)
}

/// The `ws.pr.snapshot` `reviews.decision` derivation. The forge's
/// authoritative [`ReviewDecision`] (GraphQL `reviewDecision` on GitHub) maps
/// directly when present — `review_required` only for open (incl. draft)
/// PRs. Without one (no review requirement on the base branch, a host
/// without the signal, or a failed fetch) the decision falls back to the
/// aggregated actionable reviews: `changes_requested`, else `approved`, else
/// `none`. REST `mergeable_state` is never consulted — its `blocked` value
/// conflates required checks / merge queues / token access and is not a
/// review-requirement signal (intent-hq/monorepo#1524).
pub(crate) fn snapshot_review_decision(
    agg: &ReviewAggregate,
    state: &str,
    provider_decision: Option<ReviewDecision>,
) -> &'static str {
    match provider_decision {
        Some(ReviewDecision::ChangesRequested) => "changes_requested",
        Some(ReviewDecision::Approved) => "approved",
        Some(ReviewDecision::ReviewRequired) if state == "open" || state == "draft" => {
            "review_required"
        }
        _ => {
            if agg.changes_requested_count > 0 {
                "changes_requested"
            } else if agg.approval_count > 0 {
                "approved"
            } else {
                "none"
            }
        }
    }
}

/// Page size for the exhaustive review-thread fetch (`ws.pr.snapshot`).
pub(crate) const REVIEW_FETCH_PAGE_LIMIT: u8 = 100;

/// Page cap for the exhaustive review-thread fetch: at most 10 pages
/// (× [`REVIEW_FETCH_PAGE_LIMIT`] items) per request; when the cap stops the
/// loop early the reply reports `hasMore: true`.
pub(crate) const REVIEW_FETCH_MAX_PAGES: usize = 10;

/// Drain a cursor-paginated forge read (`ws.pr.snapshot` thread/comment
/// counting): fetch pages of [`REVIEW_FETCH_PAGE_LIMIT`] via `next_cursor`
/// until exhausted or [`REVIEW_FETCH_MAX_PAGES`] is hit. Returns `(items,
/// pages_fetched, has_more)`, `has_more` being true iff the cap stopped the
/// loop early.
pub(crate) async fn fetch_all_pages<T, F, Fut>(
    mut fetch: F,
) -> std::result::Result<(Vec<T>, usize, bool), intent_sourcecontrol::Error>
where
    F: FnMut(PageParams) -> Fut,
    Fut: Future<Output = std::result::Result<Page<T>, intent_sourcecontrol::Error>>,
{
    let mut items = Vec::new();
    let mut cursor: Option<String> = None;
    let mut pages_fetched = 0;
    while pages_fetched < REVIEW_FETCH_MAX_PAGES {
        let page = fetch(PageParams {
            limit: REVIEW_FETCH_PAGE_LIMIT,
            cursor: cursor.take(),
        })
        .await?;
        pages_fetched += 1;
        items.extend(page.items);
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok((items, pages_fetched, false)),
        }
    }
    Ok((items, pages_fetched, true))
}

/// Group flat REST review comments into synthetic threads via `in_reply_to_id`
/// (the GraphQL-unavailable fallback in `ws-pr-api.ts`).
pub(crate) fn fallback_threads(mut comments: Vec<ReviewComment>) -> Vec<ReviewThread> {
    comments.sort_by_key(|c| c.id);
    let mut order: Vec<u64> = Vec::new();
    let mut map: HashMap<u64, ReviewThread> = HashMap::new();
    let mut reply_root: HashMap<u64, u64> = HashMap::new();
    for c in comments {
        let root = if let Some(parent) = c.in_reply_to_id {
            let candidate = *reply_root.get(&parent).unwrap_or(&parent);
            if map.contains_key(&candidate) {
                candidate
            } else {
                c.id
            }
        } else {
            c.id
        };
        reply_root.insert(c.id, root);
        let tc = ReviewThreadComment {
            id: c.id.to_string(),
            body: c.body,
            author: c.author,
            path: c.path,
            line: c.line,
            created_at: c.created_at,
        };
        if let Some(thread) = map.get_mut(&root) {
            thread.comments.push(tc);
        } else {
            order.push(root);
            map.insert(
                root,
                ReviewThread {
                    id: format!("rest-thread-{root}"),
                    is_resolved: false,
                    comments: vec![tc],
                },
            );
        }
    }
    order.into_iter().filter_map(|id| map.remove(&id)).collect()
}

// ===========================================================================
// Merge-requirements checklist ("what is needed to merge this PR"), composed
// from the plain PR snapshot plus the host's merge-requirement signals. The
// camelCase serde types are shared by the MCP result and the monitor loop.
// ===========================================================================

/// One check on the merge-requirements checklist.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeRequirementCheck {
    pub name: String,
    /// `passed` / `failed` / `pending` — the [`CheckState`] rollup collapsed
    /// onto the three states the checklist reports.
    pub status: String,
    /// Whether the base branch requires this check to merge. `false` when the
    /// host reports it as optional *or* when the requirement is unknown (see
    /// [`MergeRequirementsChecks::required_known`]).
    pub required: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// A check link without its query or fragment.
fn bare_link(url: &str) -> &str {
    url.split(['?', '#'])
        .next()
        .unwrap_or(url)
        .trim_end_matches('/')
}

/// The host and check-run id of a GitHub check-run link: `/runs/<id>` (REST
/// `html_url`) or Actions `/actions/runs/<run>/job/<id>` (GraphQL
/// `detailsUrl`) name the same run.
fn github_check_run_id(url: &str) -> Option<(&str, &str)> {
    let bare = bare_link(url);
    let host = bare.split('/').nth(2)?;
    let segments: Vec<&str> = bare.split('/').collect();
    let [.., parent, kind, id] = segments.as_slice() else {
        return None;
    };
    let numeric = !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit());
    (numeric && (*kind == "job" || (*kind == "runs" && *parent != "actions")))
        .then_some((host, *id))
}

/// The tie-break key among same-name twins. A twin whose link is a GitHub
/// check-run link keys on the check-run id, which both read paths report
/// alike. Any twin without one (a CI vendor's details link, an empty link, or
/// none) outranks those: a read that sees such a twin then reports a link
/// that [`is_new_check_run`] never compares, rather than a check-run id the
/// other read path, which may see every twin's id, could rank differently.
fn check_run_identity(url: Option<&str>) -> (bool, &str, &str) {
    match url.and_then(github_check_run_id) {
        Some((host, id)) => (false, host, id),
        None => (true, "", url.map_or("", bare_link)),
    }
}

/// Whether two links of the same check name point at different runs: a
/// re-run that kept the status (intent-hq/intent#9852). Only GitHub
/// check-run links on one host are evidence, compared by check-run id. Other
/// links can change without a re-run: the rollup and the REST fallback give a
/// CI vendor's check different links, and a name with both a check run and a
/// legacy status moves its link between them. Empty and absent links are
/// never evidence either.
pub(crate) fn is_new_check_run(before: Option<&str>, after: Option<&str>) -> bool {
    match (
        before.and_then(github_check_run_id),
        after.and_then(github_check_run_id),
    ) {
        (Some(a), Some(b)) => a.0 == b.0 && a.1 != b.1,
        _ => false,
    }
}

/// The `checks` block of the checklist.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeRequirementsChecks {
    pub total: i64,
    /// Checks that ran and passed; skipped checks are counted in `skipped`.
    pub passed: i64,
    pub failed: i64,
    pub pending: i64,
    /// Checks the forge skipped without running. They do not block merge.
    /// Serde-defaulted so persisted monitor baselines written before the
    /// field existed still parse (without phantom diff lines).
    #[serde(default)]
    pub skipped: i64,
    /// Every check, in rollup order, each with its own `required` flag.
    pub items: Vec<MergeRequirementCheck>,
    /// Names of the required checks that are failing.
    pub failing_required: Vec<String>,
    /// Names of the required checks that are still running.
    pub pending_required: Vec<String>,
    /// Whether the per-check `required` flags are trustworthy — `false` when
    /// the host did not report the rollup (degraded probe).
    pub required_known: bool,
}

impl MergeRequirementsChecks {
    pub(crate) fn from_items(items: Vec<MergeRequirementCheck>, required_known: bool) -> Self {
        let tally = |word: &str| {
            i64::try_from(items.iter().filter(|c| c.status == word).count())
                .expect("value fits in i64")
        };
        let names = |word: &str| {
            items
                .iter()
                .filter(|c| c.required && c.status == word)
                .map(|c| c.name.clone())
                .collect::<Vec<_>>()
        };
        Self {
            total: i64::try_from(items.len()).expect("value fits in i64"),
            passed: tally("passed"),
            failed: tally("failed"),
            pending: tally("pending"),
            skipped: tally("skipped"),
            failing_required: names("failed"),
            pending_required: names("pending"),
            required_known,
            items,
        }
    }

    /// Names of the checks reporting `status`, in rollup order.
    pub(crate) fn names_with(&self, status: &str) -> Vec<&str> {
        self.items
            .iter()
            .filter(|c| c.status == status)
            .map(|c| c.name.as_str())
            .collect()
    }

    /// REST observes check runs but neither legacy statuses nor required flags.
    /// Combine fresh runs with just those missing signals from the same head.
    pub(crate) fn retain_status_evidence(
        &mut self,
        previous: &Self,
        statuses: &[MergeRequirementCheck],
        required_check_names: &std::collections::BTreeSet<String>,
    ) {
        let before: HashMap<_, _> = previous.items.iter().map(|c| (&c.name, c)).collect();
        for check in &mut self.items {
            if let Some(prior) = before.get(&check.name) {
                check.required = prior.required;
            }
        }
        let severity = |status: &str| match status {
            "failed" => 2,
            "pending" => 1,
            _ => 0,
        };
        let mut slots: HashMap<_, _> = self
            .items
            .iter()
            .enumerate()
            .map(|(i, c)| (c.name.clone(), i))
            .collect();
        for status in statuses {
            if let Some(&i) = slots.get(&status.name) {
                let check = &mut self.items[i];
                if severity(&status.status) > severity(&check.status) {
                    check.status.clone_from(&status.status);
                    check.url.clone_from(&status.url);
                }
                check.required |= status.required;
            } else {
                slots.insert(status.name.clone(), self.items.len());
                self.items.push(status.clone());
            }
        }
        let required_known = if self.items.is_empty() {
            previous.required_known
        } else {
            self.items
                .iter()
                .all(|c| required_check_names.contains(&c.name))
        };
        *self = Self::from_items(std::mem::take(&mut self.items), required_known);
    }
}

/// The `approvals` block of the checklist.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeRequirementsApprovals {
    /// The `ws.pr.snapshot` decision wire word (`approved` /
    /// `changes_requested` / `review_required` / `none`).
    pub decision: String,
    /// Distinct approving reviewers (latest actionable review per author).
    pub have: i64,
    /// Approvals the base branch requires, when the rules are readable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub needed: Option<u32>,
    pub changes_requested: i64,
    /// Each reviewer's latest review ([`latest_reviews`]), newest first — so a consumer
    /// can tell a fresh review from an old one with the same verdict, and
    /// whether it covers the current head. Presence-detected: `None` (key
    /// omitted) when the review read degraded, never an empty fabrication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_reviews: Option<Vec<LatestReview>>,
}

/// One reviewer's latest submitted review in
/// [`MergeRequirementsApprovals::latest_reviews`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LatestReview {
    pub reviewer: String,
    /// `approved` / `changes_requested` / `commented` (GitHub `DISMISSED`
    /// collapses to `commented`, as in [`aggregate_reviews`]).
    pub state: String,
    pub submitted_at: String,
    /// The commit the review covers; omitted when the host does not report it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_sha: Option<String>,
    /// Whether `commit_sha` is the PR's current head; omitted when either is
    /// unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_current_head: Option<bool>,
    /// The forge's review identity, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

impl LatestReview {
    /// The identity the monitor diff keys "new review submitted" on: the
    /// submission time. Not the forge id — the GraphQL observation selects
    /// none (see `parse_observed_reviews`), so an id-based key would flip
    /// whenever a poll switched between the folded and per-signal reads.
    pub(crate) fn identity(&self) -> &str {
        &self.submitted_at
    }

    /// Recompute [`Self::on_current_head`] against `head` (empty = unknown).
    pub(crate) fn reanchor(&mut self, head: Option<&str>) {
        let head = head.filter(|h| !h.is_empty());
        self.on_current_head = self
            .commit_sha
            .as_deref()
            .zip(head)
            .map(|(commit, head)| commit == head);
    }
}

/// The wire word for a review verdict in [`LatestReview::state`].
fn latest_review_state(verdict: ReviewVerdict) -> &'static str {
    match verdict {
        ReviewVerdict::Approve => "approved",
        ReviewVerdict::RequestChanges => "changes_requested",
        ReviewVerdict::Comment => "commented",
    }
}

/// Each reviewer's latest review, newest first.
///
/// - A reviewer's latest approve / request-changes review wins over any
///   later comment-only review: on GitHub every inline thread reply is
///   stored as its own `COMMENTED` review, which must neither mask a
///   standing change request nor read as a fresh review. A reviewer with
///   no actionable review is represented by their latest comment review.
/// - The PR author (`pr_author`) is skipped: their reviews are thread
///   replies (an author cannot approve their own PR), often posted by the
///   very agent that owns the monitor.
/// - Comment reviews without a submission time (GitHub's author-only
///   `PENDING`) are skipped; actionable ones are kept (GitLab approvals may
///   lack `approved_at`), so the list agrees with the approval counts.
/// - On equal timestamps the EARLIER list entry wins, as in
///   [`aggregate_reviews`], so both derivations pick the same review.
pub(crate) fn latest_reviews(
    reviews: &[Review],
    head_sha: Option<&str>,
    pr_author: Option<&str>,
) -> Vec<LatestReview> {
    let actionable = |r: &Review| {
        matches!(
            r.verdict,
            ReviewVerdict::Approve | ReviewVerdict::RequestChanges
        )
    };
    let mut latest: HashMap<&str, &Review> = HashMap::new();
    for r in reviews.iter().filter(|r| {
        Some(r.author.as_str()) != pr_author && (actionable(r) || !r.submitted_at.is_empty())
    }) {
        let replace = match latest.get(r.author.as_str()) {
            None => true,
            Some(prev) => match (actionable(prev), actionable(r)) {
                (false, true) => true,
                (true, false) => false,
                _ => r.submitted_at > prev.submitted_at,
            },
        };
        if replace {
            latest.insert(r.author.as_str(), r);
        }
    }
    let mut out: Vec<LatestReview> = latest
        .into_values()
        .map(|r| {
            let mut review = LatestReview {
                reviewer: r.author.clone(),
                state: latest_review_state(r.verdict).to_string(),
                submitted_at: r.submitted_at.clone(),
                commit_sha: r.commit_sha.clone(),
                on_current_head: None,
                id: r.id.clone(),
            };
            review.reanchor(head_sha);
            review
        })
        .collect();
    out.sort_by(|a, b| {
        b.submitted_at
            .cmp(&a.submitted_at)
            .then_with(|| a.reviewer.cmp(&b.reviewer))
    });
    out
}

/// The `mergeQueueEjection` block: the PR's latest merge-queue removal event
/// (when the queue ejected the PR and why). Mirrors
/// [`intent_sourcecontrol::MergeQueueRemoval`] onto the wire through
/// [`MergeQueueEjection::from_removal`], which drops a removal that records
/// the queue *landing* the PR (reason `merged`, or any removal on a merged
/// PR): that is not an ejection (cloudlands-fe#3524 was reported ejected on
/// merge).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeQueueEjection {
    /// When the removal happened (RFC 3339).
    pub at: String,
    /// The host's raw removal reason (e.g. `failed_checks`); omitted when
    /// the host does not report one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl MergeQueueEjection {
    /// The ejection a host removal event represents, given the PR's
    /// lifecycle `state` word — `None` when the removal records the queue
    /// landing the PR rather than ejecting it. Every surface that projects
    /// `mergeQueueEjection` builds it here so they cannot disagree.
    pub(crate) fn from_removal(
        removal: &intent_sourcecontrol::MergeQueueRemoval,
        state: &str,
    ) -> Option<Self> {
        let ejection = Self {
            at: removal.at.clone(),
            reason: removal.reason.clone(),
        };
        (!ejection.records_merge(state)).then_some(ejection)
    }

    /// Whether this event records a merge, not an ejection: the host's
    /// reason is `merged` (case-insensitive), or the PR itself is merged — a
    /// merged PR has no ejection to act on, whatever reason string the host
    /// used for the landing removal.
    pub(crate) fn records_merge(&self, state: &str) -> bool {
        state == "merged"
            || self
                .reason
                .as_deref()
                .is_some_and(|reason| reason.eq_ignore_ascii_case("merged"))
    }

    /// Whether the PR's CURRENT merge-queue entry began after this ejection,
    /// i.e. the PR was re-queued since and the ejection no longer applies
    /// (intent-hq/intent#7523: an ejection first observed after the re-queue
    /// was reported as news while the queue was about to land the PR). True
    /// only when `requirements` reports the PR queued with an `enqueuedAt`
    /// strictly later than [`Self::at`]; a missing entry, missing or
    /// unparseable timestamp is not proof of staleness and returns false.
    /// The PR monitor adopts a superseded ejection into its baselines
    /// silently, so it never becomes a change line.
    pub(crate) fn superseded_by_queue_entry(&self, requirements: &MergeRequirements) -> bool {
        if requirements.is_in_merge_queue != Some(true) {
            return false;
        }
        let Some(enqueued_at) = requirements
            .merge_queue
            .as_ref()
            .and_then(|entry| entry.enqueued_at.as_deref())
        else {
            return false;
        };
        match (parse_iso(enqueued_at), parse_iso(&self.at)) {
            (Some(enqueued_at), Some(ejected_at)) => enqueued_at > ejected_at,
            _ => false,
        }
    }
}

/// The `threads` block of the checklist.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeRequirementsThreads {
    /// The number of unresolved review threads; `None` (key omitted on the
    /// wire, presence-detected like `mergeable`) when the per-thread
    /// resolution state was unreadable — the GraphQL threads read failed and
    /// the REST comments fallback carries no resolution state — rather than
    /// inflating every thread to unresolved or defaulting to zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unresolved: Option<i64>,
    /// Whether the base branch requires every thread resolved before merging;
    /// `None` when the rules are unreadable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolution_required: Option<bool>,
}

/// "What is needed to merge this PR" — the reusable checklist backing
/// `ws.pr.monitor` and the monitor loop's change detection. Composed by
/// [`merge_requirements`] from a [`PullRequest`] snapshot, the host's
/// [`MergeRequirementSignals`], and the already-aggregated review / thread
/// rollups.
// The bool fields mirror the wire checklist shape; grouping them would
// change the serialized contract.
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeRequirements {
    /// The 4-value [`derive_status_state`] word.
    pub state: String,
    pub is_draft: bool,
    /// True when the forge reports merge conflicts.
    pub has_conflicts: bool,
    /// Legacy forge BEHIND verdict (REST OR GraphQL), not measured ancestry.
    pub is_behind: bool,
    /// Measured ancestry of the observed live base/head, unknown on old baselines.
    #[serde(default)]
    pub ancestry: PrAncestry,
    /// Forge-required update, independent of ancestry. Absent means unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_update_required: Option<bool>,
    /// The forge's mergeability tri-state (`None` = still computing).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mergeable: Option<bool>,
    pub checks: MergeRequirementsChecks,
    pub approvals: MergeRequirementsApprovals,
    pub threads: MergeRequirementsThreads,
    /// The host's raw merge-state status (GitHub GraphQL `mergeStateStatus`),
    /// when reported — the residual signal for rules with no finer detail
    /// (merge queue, signed commits, hooks).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub merge_state_status: Option<String>,
    /// The human-readable [`merge_blocked_reason`] line.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub merge_blocked_reason: Option<String>,
    /// Whether the base branch's rules were readable; `false` marks a degraded
    /// checklist where `approvals.needed` / `threads.resolutionRequired` are
    /// simply unknown.
    pub rules_known: bool,
    /// Whether the PR is currently queued in the host's merge queue (GitHub
    /// GraphQL `isInMergeQueue`). Presence-detected: `Some(true)` exactly when
    /// the host reports the PR queued; the key is omitted (never null) when
    /// not queued or unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_in_merge_queue: Option<bool>,
    /// The PR's latest merge-queue removal event; omitted when the host does
    /// not report one (no merge-queue support) or the PR was never ejected.
    /// Serde-defaulted so persisted monitor baselines written before the
    /// field existed still parse (without phantom diff lines).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_queue_ejection: Option<MergeQueueEjection>,
    /// The PR's place in the merge queue (`{ position, queueSize?, state?,
    /// enqueuedAt?, estimatedTimeToMerge?, failedCheck? }`), present only
    /// alongside `is_in_merge_queue: Some(true)` when the host reported the
    /// entry. Informational except an `unmergeable` state (worded as a CI
    /// failure when `failedCheck` is set, else as a conflict): queue
    /// movement wakes no agent; agents read it on request (`ws.pr.snapshot`
    /// / `ws.pr.monitors`).
    /// Serde-defaulted so persisted baselines predating it still parse.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_queue: Option<intent_sourcecontrol::MergeQueueEntry>,
    /// Present when CI never started on the current head: zero check runs
    /// and statuses [`CHECKS_NOT_STARTED_AFTER`] past the head's commit time
    /// (see [`checks_not_started`]). Derived when the checklist is served or
    /// polled — never by [`merge_requirements`] — so a cached read still
    /// crosses the threshold. Serde-defaulted so persisted baselines
    /// predating it still parse.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checks_not_started: Option<ChecksNotStarted>,
}

/// How long a PR head may carry no check runs at all before the checklist
/// flags that CI never started on it (intentd#2531: a head re-pushed right
/// before a merge-queue ejection got no workflow runs for five hours).
pub(crate) const CHECKS_NOT_STARTED_AFTER: time::Duration = time::Duration::minutes(15);

/// The `checksNotStarted` checklist entry: the head on which no check run or
/// status appeared within [`CHECKS_NOT_STARTED_AFTER`] of its commit time.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChecksNotStarted {
    /// The PR head the flag is about — the monitor's one-wake-per-head key.
    pub head_sha: String,
    /// The head commit's forge-reported commit time (RFC 3339): the host
    /// exposes no push time, so this is the stall clock's anchor.
    pub head_committed_at: String,
    /// The wait applied before flagging, in whole minutes.
    pub threshold_minutes: i64,
}

/// What the never-started-CI derivation needs beyond the checklist itself,
/// captured from one forge read and kept with the cached snapshot so the
/// verdict can be re-derived at any later `now`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ChecksStartEvidence {
    /// The head the commit time belongs to — only set when the probe's head
    /// matches the PR record's.
    pub(crate) head_sha: Option<String>,
    /// The head commit's commit time (RFC 3339), when the host reports it.
    pub(crate) head_committed_at: Option<String>,
    /// Whether the base branch's rules were readable and require at least
    /// one status check — the guard that keeps repositories without required
    /// CI from ever flagging.
    pub(crate) checks_required: bool,
}

impl ChecksStartEvidence {
    /// The evidence a probe carries for the PR record `pr`.
    pub(crate) fn from_signals(
        pr: &PullRequest,
        signals: Option<&MergeRequirementSignals>,
    ) -> Self {
        let Some(signals) = signals else {
            return Self::default();
        };
        let same_head = signals.checks_head_sha.is_some() && signals.checks_head_sha == pr.head_sha;
        Self {
            head_sha: pr.head_sha.clone().filter(|_| same_head),
            head_committed_at: signals.head_committed_at.clone().filter(|_| same_head),
            checks_required: signals
                .branch_rules
                .as_ref()
                .is_some_and(|r| !r.required_status_checks.is_empty()),
        }
    }
}

/// Whether CI never started on the PR head: the PR is open and ready (a
/// draft may legitimately run nothing until `ready_for_review`) and KNOWN
/// to be conflict-free (GitHub starts no `pull_request` workflow on a
/// conflicting head, and an unknown verdict may be hiding one), its checks were freshly observed and number zero, the base
/// branch requires status checks, and [`CHECKS_NOT_STARTED_AFTER`] has
/// passed since the head's commit time. Every unknown input — no commit
/// time, unreadable rules, unobserved checks — yields `None`: absence means
/// "not flagged or unknown", never "CI is running".
pub(crate) fn checks_not_started(
    requirements: &MergeRequirements,
    checks_observed: bool,
    evidence: &ChecksStartEvidence,
    now: OffsetDateTime,
) -> Option<ChecksNotStarted> {
    // Positive conflict-free evidence: `has_conflicts == false` alone also
    // holds while GitHub recomputes mergeability (`mergeable: None`,
    // `mergeStateStatus: UNKNOWN`) — and conflicts are themselves a reason
    // `pull_request` CI never starts.
    let conflict_free = requirements.mergeable == Some(true)
        && !requirements.has_conflicts
        && requirements
            .merge_state_status
            .as_deref()
            .is_none_or(|s| !s.eq_ignore_ascii_case("UNKNOWN") && !s.eq_ignore_ascii_case("DIRTY"));
    if requirements.state != "open"
        || !conflict_free
        || !checks_observed
        || requirements.checks.total != 0
        || !evidence.checks_required
    {
        return None;
    }
    let head_sha = evidence.head_sha.as_ref().filter(|s| !s.is_empty())?;
    let committed_at = evidence.head_committed_at.as_ref()?;
    let committed = parse_iso(committed_at)?;
    (now - committed >= CHECKS_NOT_STARTED_AFTER).then(|| ChecksNotStarted {
        head_sha: head_sha.clone(),
        head_committed_at: committed_at.clone(),
        threshold_minutes: CHECKS_NOT_STARTED_AFTER.whole_minutes(),
    })
}

/// The checklist word for a rollup check's state.
fn check_status_word(state: CheckState) -> &'static str {
    match state {
        CheckState::Pending => "pending",
        CheckState::Success | CheckState::Neutral => "passed",
        CheckState::Skipped => "skipped",
        CheckState::Failure | CheckState::Cancelled => "failed",
    }
}

/// One run of a named check, before the checklist collapses same-name runs.
struct CheckRunSignal {
    name: String,
    kind: RollupCheckKind,
    state: CheckState,
    required: bool,
    url: Option<String>,
    started_at: Option<OffsetDateTime>,
}

/// What the checklist holds for one check name: the live check run (several
/// attempts collapse onto one, see [`live_key`]) and, separately, the legacy
/// commit status posted under the same context name. The two are independent
/// evidence — GitHub requires BOTH to pass when their shared name is required
/// — so a run never supersedes a status, nor a status a run.
#[derive(Default)]
struct NameEvidence {
    run: Option<CheckRunSignal>,
    status: Option<CheckRunSignal>,
}

impl NameEvidence {
    fn slot(&mut self, kind: RollupCheckKind) -> &mut Option<CheckRunSignal> {
        match kind {
            RollupCheckKind::CheckRun => &mut self.run,
            RollupCheckKind::StatusContext => &mut self.status,
        }
    }

    /// The outcome the checklist reports for the name: the worse of its
    /// independent live outcomes (failed over pending over passed), the run
    /// on a tie so it supplies the link.
    fn reported(&self) -> &CheckRunSignal {
        [self.run.as_ref(), self.status.as_ref()]
            .into_iter()
            .flatten()
            .reduce(|held, next| {
                if outcome_severity(next.state) > outcome_severity(held.state) {
                    next
                } else {
                    held
                }
            })
            .expect("a name is only slotted by a run")
    }
}

/// How far a check outcome is from letting the PR merge. A skipped check
/// counts as passed here: GitHub treats a skipped required check as
/// satisfied.
fn outcome_severity(state: CheckState) -> u8 {
    match check_status_word(state) {
        "failed" => 2,
        "pending" => 1,
        _ => 0,
    }
}

/// Last resort among same-name runs with equal (or equally unknown) starts:
/// a real failure over a success, and a `cancelled` run last — a
/// `concurrency`-cancelled duplicate must never shadow the run that actually
/// completed, and a `skipped` twin ranks below every run that ran.
fn check_state_rank(state: CheckState) -> u8 {
    match state {
        CheckState::Pending => 5,
        CheckState::Failure => 4,
        CheckState::Success => 3,
        CheckState::Neutral => 2,
        CheckState::Skipped => 1,
        CheckState::Cancelled => 0,
    }
}

/// The liveness key of one run of a named check: the greatest key among a
/// name's runs of the same [`RollupCheckKind`] is the live one. A single
/// lexicographic key — not a pairwise rule that switches criteria on missing
/// data — so the maximum, and with it the checklist, is the same for every
/// order the host lists the runs in.
///
/// 1. In-flight beats completed: a re-run in progress (even one the host has
///    not stamped a start on yet) makes the check pending.
/// 2. The later start wins — a re-run, or the run that superseded a
///    `concurrency`-cancelled duplicate (intent-hq/intent#5372). A run with
///    no reported start (a host that omits it) sorts below every timed run:
///    an unknown start is never evidence of being newer.
/// 3. [`check_state_rank`] settles equal or equally unknown starts.
fn live_key(run: &CheckRunSignal) -> (bool, Option<OffsetDateTime>, u8) {
    (
        run.state == CheckState::Pending,
        run.started_at,
        check_state_rank(run.state),
    )
}

/// Whether `candidate` is the live run of its name over `held`. Equal keys
/// fall back to the run the link names, so the same twin supplies the link
/// in any listing order and under either read path: a flipped link would
/// read as a re-run (intent-hq/intent#9852).
fn supersedes(candidate: &CheckRunSignal, held: &CheckRunSignal) -> bool {
    fn run(signal: &CheckRunSignal) -> (bool, &str, &str) {
        check_run_identity(signal.url.as_deref())
    }
    (live_key(candidate), run(candidate)) > (live_key(held), run(held))
}

/// One checklist entry per check name. A head that carries several runs of
/// the same check (a concurrency-cancelled duplicate beside the live run, a
/// re-run beside its predecessor) is collapsed onto the run with the greatest
/// [`live_key`]; a legacy commit status under the same name is kept beside
/// the live run and the entry reports the worse of the two
/// ([`NameEvidence::reported`]). The first occurrence keeps its position, and
/// the name is required when any of its runs is.
fn dedupe_checks(runs: impl IntoIterator<Item = CheckRunSignal>) -> Vec<MergeRequirementCheck> {
    let mut slots: HashMap<String, usize> = HashMap::new();
    let mut kept: Vec<(String, bool, NameEvidence)> = Vec::new();
    for run in runs {
        let i = *slots.entry(run.name.clone()).or_insert_with(|| {
            kept.push((run.name.clone(), false, NameEvidence::default()));
            kept.len() - 1
        });
        let (_, required, evidence) = &mut kept[i];
        *required |= run.required;
        let slot = evidence.slot(run.kind);
        if slot.as_ref().is_none_or(|held| supersedes(&run, held)) {
            *slot = Some(run);
        }
    }
    kept.into_iter()
        .map(|(name, required, evidence)| {
            let live = evidence.reported();
            MergeRequirementCheck {
                name,
                status: check_status_word(live.state).to_string(),
                required,
                url: live.url.clone(),
            }
        })
        .collect()
}

pub(crate) fn rollup_items<'a>(
    checks: impl IntoIterator<Item = &'a RollupCheck>,
) -> Vec<MergeRequirementCheck> {
    dedupe_checks(checks.into_iter().map(|c| CheckRunSignal {
        name: c.name.clone(),
        kind: c.kind,
        state: c.state,
        required: c.is_required,
        url: c.url.clone(),
        started_at: c.started_at.as_deref().and_then(parse_iso),
    }))
}

pub(crate) fn status_checks(
    signals: Option<&MergeRequirementSignals>,
) -> Option<Vec<MergeRequirementCheck>> {
    signals.filter(|s| s.checks_known).map(|s| {
        rollup_items(
            s.checks
                .iter()
                .filter(|c| c.kind == RollupCheckKind::StatusContext),
        )
    })
}

/// Compose the merge-requirements checklist (§ task 1) from a PR snapshot, the
/// host's merge-requirement signals, the aggregated reviews, and the
/// unresolved-thread count (`None` when the resolution state was unreadable).
///
/// Degradation is per-signal, never fatal: a host that reports no rollup
/// yields `checks.requiredKnown == false` (with every `required` flag
/// `false`), unreadable branch rules yield `rulesKnown == false` with
/// `approvals.needed` / `threads.resolutionRequired` omitted, an unreadable
/// thread resolution state yields `threads.unresolved` omitted, and a probe
/// that failed entirely (`signals: None`) still produces the state /
/// conflicts / approvals / threads rows from the snapshot alone. When the
/// rollup is unavailable, the `checks` tallies fall back to `fallback_runs`
/// (the REST check-runs the snapshot already fetched).
pub(crate) fn merge_requirements(
    pr: &PullRequest,
    signals: Option<&MergeRequirementSignals>,
    fallback_runs: &[CheckRun],
    agg: &ReviewAggregate,
    unresolved_threads: Option<i64>,
) -> MergeRequirements {
    let state = derive_status_state(pr);
    let mergeable_state = pr.mergeable_state.as_deref().unwrap_or("unknown");
    let merge_state_status = signals.and_then(|s| s.merge_state_status.clone());
    let raw_status = merge_state_status.as_deref().unwrap_or_default();

    // The GraphQL `mergeStateStatus` is finer-grained than REST
    // `mergeable_state`; either reporting the condition is enough.
    let has_conflicts = mergeable_state == "dirty" || raw_status == "DIRTY";
    let is_behind = mergeable_state == "behind" || raw_status == "BEHIND";
    let branch_update_required = if is_behind {
        Some(true)
    } else {
        let statuses: Vec<_> = [pr.mergeable_state.as_deref(), merge_state_status.as_deref()]
            .into_iter()
            .flatten()
            .collect();
        (!statuses.is_empty()
            && statuses.iter().all(|status| {
                matches!(
                    status.to_ascii_uppercase().as_str(),
                    "CLEAN" | "UNSTABLE" | "HAS_HOOKS"
                )
            }))
        .then_some(false)
    };

    let rollup: Option<&[RollupCheck]> = signals
        .filter(|s| s.checks_known)
        .map(|s| s.checks.as_slice());
    let items: Vec<MergeRequirementCheck> = match rollup {
        Some(checks) => rollup_items(checks),
        None => dedupe_checks(fallback_runs.iter().map(|r| CheckRunSignal {
            name: r.name.clone(),
            kind: RollupCheckKind::CheckRun,
            state: r.state,
            required: false,
            url: r.url.clone(),
            started_at: r.started_at.as_deref().and_then(parse_iso),
        })),
    };
    let checks = MergeRequirementsChecks::from_items(items, rollup.is_some());

    let rules = signals.and_then(|s| s.branch_rules.as_ref());
    let approvals = MergeRequirementsApprovals {
        decision: snapshot_review_decision(agg, state, signals.and_then(|s| s.review_decision))
            .to_string(),
        have: agg.approval_count,
        needed: rules.and_then(|r| r.required_approving_review_count),
        changes_requested: agg.changes_requested_count,
        latest_reviews: None,
    };
    let threads = MergeRequirementsThreads {
        unresolved: unresolved_threads,
        resolution_required: rules.and_then(|r| r.required_conversation_resolution),
    };

    MergeRequirements {
        state: state.to_string(),
        is_draft: state == "draft",
        has_conflicts,
        is_behind,
        ancestry: PrAncestry::Unknown,
        branch_update_required,
        mergeable: pr.mergeable,
        checks,
        approvals,
        threads,
        merge_state_status,
        merge_blocked_reason: merge_blocked_reason(state, pr.mergeable, mergeable_state),
        rules_known: rules.is_some(),
        is_in_merge_queue: signals.and_then(|s| s.is_in_merge_queue).filter(|&q| q),
        merge_queue_ejection: signals
            .and_then(|s| s.merge_queue_removal.as_ref())
            .and_then(|r| MergeQueueEjection::from_removal(r, state)),
        merge_queue: signals.and_then(queued_merge_queue_entry),
        checks_not_started: None,
    }
}

/// The probe's merge-queue entry, only while the host also reports the PR
/// queued: a stale or inconsistent entry never outlives `isInMergeQueue`.
pub(crate) fn queued_merge_queue_entry(
    signals: &MergeRequirementSignals,
) -> Option<intent_sourcecontrol::MergeQueueEntry> {
    if signals.is_in_merge_queue == Some(true) {
        signals.merge_queue_entry.clone()
    } else {
        None
    }
}

/// Fetch and compose the merge-requirements checklist for one PR — the
/// one-call engine behind `ws.pr.monitor` and the monitor loop's refresh.
///
/// Every forge read degrades independently: an `Unsupported`/failing
/// merge-requirements probe (non-GitHub hosts) falls back to the REST
/// check-runs on the PR head, a failing check-run read reports an empty
/// tally, a failing review read leaves the approvals aggregate empty, and a
/// failing review-thread read leaves `threads.unresolved` unknown. Only
/// [`SourceControl::get_pr`] is load-bearing, so a partially-visible forge
/// still yields a usable checklist. The one exception is quota exhaustion:
/// [`Error::RateLimited`] from ANY sub-read propagates (see
/// [`merge_requirements_for_pr`]).
#[cfg(test)]
pub(crate) async fn fetch_merge_requirements(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
) -> Result<MergeRequirements> {
    let (_, read) = fetch_merge_requirements_detailed(sc, repo_ref, number).await?;
    Ok(read.requirements)
}

/// [`fetch_merge_requirements`] plus the by-products the PR monitor needs
/// for its own snapshot — the [`PullRequest`] the checklist was composed from
/// (title / url / head SHA) and the [`MergeRequirementsRead`] it came with
/// (review-comment count from the same thread fetch, probe-answered flag,
/// sub-read completeness) — so a poll never repeats the `get_pr` / thread
/// reads. Production reads go through the PR cache's full fetch, which
/// issues the same sequence with its own `get_pr` error mapping.
#[cfg(test)]
pub(crate) async fn fetch_merge_requirements_detailed(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
) -> Result<(PullRequest, MergeRequirementsRead)> {
    let pr = sc.get_pr(repo_ref, number).await.map_err(map_sc_err)?;
    let read = merge_requirements_for_pr_detailed(sc, repo_ref, number, &pr).await?;
    Ok((pr, read))
}

/// Split a best-effort forge read into "answered" / "degraded" while
/// preserving quota exhaustion: an ordinary error becomes `Ok(None)` for the
/// caller to degrade on, but [`intent_sourcecontrol::Error::RateLimited`]
/// propagates as [`Error::RateLimited`] so a quota hit on a secondary read is
/// never mistaken for a degraded-but-successful poll (the sweep must pause
/// the shared gate, not persist the degraded snapshot).
fn degrade_unless_rate_limited<T>(
    result: std::result::Result<T, intent_sourcecontrol::Error>,
) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(intent_sourcecontrol::Error::RateLimited(msg)) => Err(Error::RateLimited(msg)),
        Err(_) => Ok(None),
    }
}

/// [`fetch_merge_requirements_detailed`] for a [`PullRequest`] the caller
/// already read — the composition shared by the PR monitor and the one-shot
/// `ws.pr.snapshot`, so both surfaces describe a PR with the same object.
/// Every forge sub-read degrades on its own (see
/// [`fetch_merge_requirements`]); the ONLY error is [`Error::RateLimited`],
/// returned as soon as any sub-read reports quota exhaustion so no further
/// forge calls are issued and the caller never persists a degraded snapshot
/// as a successful poll. Returns the checklist, the review-comment
/// count from the same thread fetch, and whether the merge-requirements
/// probe itself answered — the probe is the ONLY source of the merge-queue
/// ejection signal, so `false` means the checklist's `mergeQueueEjection` is
/// "unknown", not "no ejection" (the PR monitor keeps its previously
/// observed event instead of dropping it).
#[cfg(test)]
pub(crate) async fn merge_requirements_for_pr(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
    pr: &PullRequest,
) -> Result<(MergeRequirements, i64, bool)> {
    let read = merge_requirements_for_pr_detailed(sc, repo_ref, number, pr).await?;
    Ok((
        read.requirements,
        read.review_comment_count,
        read.ejection_known,
    ))
}

/// [`merge_requirements_for_pr`]'s result plus whether EVERY sub-read behind
/// it answered — the PR monitor's precondition for reusing a checklist on
/// later polls instead of re-fetching it.
#[derive(Debug, Clone)]
pub(crate) struct MergeRequirementsRead {
    pub(crate) requirements: MergeRequirements,
    /// Review-comment count from the same thread fetch.
    pub(crate) review_comment_count: i64,
    /// Whether the merge-requirements probe itself answered (the only source
    /// of the merge-queue ejection signal).
    pub(crate) ejection_known: bool,
    /// `false` when ANY sub-read degraded — probe, reviews, review decision,
    /// fallback check runs, or review threads (whose fallback cannot report
    /// thread resolution) — so the checklist carries a default in place of a
    /// signal the forge may answer on the next read.
    pub(crate) complete: bool,
    /// Whether check runs answered, independently of other reads. The legacy
    /// status subset is tracked separately in `status_checks`.
    pub(crate) check_runs_known: bool,
    pub(crate) status_checks: Option<Vec<MergeRequirementCheck>>,
    /// The host's merge-queue state as reported (GitHub GraphQL
    /// `isInMergeQueue`): `Some(true)` / `Some(false)` exactly when the probe
    /// carried it, `None` when the host did not report it (no probe, REST-only
    /// fallback). Unlike the checklist's presence-only
    /// `MergeRequirements::is_in_merge_queue`, this keeps the reported
    /// `false` — what `GithubPullRequest.isInMergeQueue` carries.
    pub(crate) merge_queue_reported: Option<bool>,
    /// The inputs [`checks_not_started`] re-derives the never-started-CI
    /// flag from at serve / poll time.
    pub(crate) checks_start: ChecksStartEvidence,
}

/// [`merge_requirements_for_pr`] reporting per-sub-read completeness (see
/// [`MergeRequirementsRead::complete`]).
pub(crate) async fn merge_requirements_for_pr_detailed(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
    pr: &PullRequest,
) -> Result<MergeRequirementsRead> {
    let (signals, reviews) = tokio::join!(
        sc.merge_requirements(repo_ref, number),
        sc.list_reviews(repo_ref, number)
    );
    let mut signals = degrade_unless_rate_limited(signals.inspect_err(|e| {
        tracing::debug!(
            error = %e,
            pr_number = number,
            "merge requirements: probe unavailable, degrading to snapshot-only checklist"
        );
    }))?;
    if let Some(signals) = signals.as_mut() {
        if signals
            .checks_head_sha
            .as_ref()
            .is_some_and(|head| Some(head) != pr.head_sha.as_ref())
        {
            signals.checks_known = false;
            signals.checks.clear();
        }
    }
    let reviews = degrade_unless_rate_limited(reviews)?;
    // Captured BEFORE the review-decision backfill below can fabricate a
    // stub `signals` for a failed probe.
    let ejection_known = signals.is_some();
    let mut complete = ejection_known && reviews.is_some();
    let agg = aggregate_reviews(reviews.as_deref().unwrap_or_default());

    // The probe carries the forge's `reviewDecision`; when it did not — no
    // probe at all, or a host reporting the rest without the verdict — the
    // standalone read supplies it, so the decision never degrades to the
    // aggregate merely because the probe is unavailable. A failing read
    // degrades to `None` (aggregate-derived decision).
    if signals.as_ref().is_none_or(|s| s.review_decision.is_none()) {
        let decision = degrade_unless_rate_limited(
            sc.review_decision(repo_ref, number).await.inspect_err(|e| {
                tracing::debug!(
                    error = %e,
                    pr_number = number,
                    "merge requirements: review_decision fetch failed, falling back to aggregate"
                );
            }),
        )?;
        complete &= decision.is_some();
        if let Some(decision) = decision.flatten() {
            signals.get_or_insert_with(Default::default).review_decision = Some(decision);
        }
    }

    let (fallback_runs, runs_complete) =
        fallback_check_runs(sc, repo_ref, pr, signals.as_ref()).await?;
    complete &= runs_complete
        && (signals.as_ref().is_some_and(|s| s.checks_known) || !sc.capabilities().check_runs);
    let (review_comments, unresolved, threads_complete) =
        read_review_thread_tally(sc, repo_ref, number).await?;
    complete &= threads_complete;

    let merge_queue_reported = signals.as_ref().and_then(|s| s.is_in_merge_queue);
    let mut requirements =
        merge_requirements(pr, signals.as_ref(), &fallback_runs, &agg, unresolved);
    requirements.approvals.latest_reviews = reviews
        .as_deref()
        .map(|r| latest_reviews(r, pr.head_sha.as_deref(), Some(pr.author.as_str())));
    Ok(MergeRequirementsRead {
        requirements,
        review_comment_count: review_comments,
        ejection_known,
        complete,
        check_runs_known: runs_complete,
        status_checks: status_checks(signals.as_ref()),
        merge_queue_reported,
        checks_start: ChecksStartEvidence::from_signals(pr, signals.as_ref()),
    })
}

/// [`merge_requirements_for_pr_detailed`] composed from a folded
/// [`PrObservation`] (the PR monitor's one-round-trip read) instead of the
/// per-signal reads: the observation already carries the probe, the reviews,
/// the thread tally and the review decision — its `reviewDecision` IS the
/// standalone read's answer, so a `None` there is authoritative and never
/// re-fetched — leaving only the base branch's rules to read (when the host
/// did not fold them in), plus the same per-piece fallbacks as the
/// per-signal path: the REST check-runs when the probe carried no rollup,
/// and the paged reviews / review threads when the PR outgrew the
/// observation's windows. Same completeness and quota semantics.
pub(crate) async fn merge_requirements_from_observation(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
    observation: &PrObservation,
) -> Result<MergeRequirementsRead> {
    let pr = &observation.pr;
    let mut signals = observation.signals.clone();
    let mut complete = true;
    if signals.branch_rules.is_none() && !pr.target_branch.is_empty() {
        signals.branch_rules =
            degrade_unless_rate_limited(sc.branch_rules(repo_ref, &pr.target_branch).await)?;
    }
    let reviews = if let Some(reviews) = &observation.reviews {
        Some(reviews.clone())
    } else {
        let reviews = degrade_unless_rate_limited(sc.list_reviews(repo_ref, number).await)?;
        complete &= reviews.is_some();
        reviews
    };
    let agg = aggregate_reviews(reviews.as_deref().unwrap_or_default());

    let (fallback_runs, runs_complete) =
        fallback_check_runs(sc, repo_ref, pr, Some(&signals)).await?;
    complete &= runs_complete && (signals.checks_known || !sc.capabilities().check_runs);
    let (review_comments, unresolved, threads_complete) = match observation.threads {
        Some(tally) => (tally.review_comment_count, Some(tally.unresolved), true),
        None => read_review_thread_tally(sc, repo_ref, number).await?,
    };
    complete &= threads_complete;

    let merge_queue_reported = signals.is_in_merge_queue;
    let mut requirements = merge_requirements(pr, Some(&signals), &fallback_runs, &agg, unresolved);
    requirements.approvals.latest_reviews = reviews
        .as_deref()
        .map(|r| latest_reviews(r, pr.head_sha.as_deref(), Some(pr.author.as_str())));
    if let Some(identity) = observation.ancestry_identity.as_ref().filter(|identity| {
        pr.state == PrState::Open
            && identity.is_valid()
            && pr.head_sha.as_deref() == Some(identity.head_sha.as_str())
            && pr.target_branch == identity.target_branch
    }) {
        // Ordinary comparison failure is itself a bounded cached unknown,
        // not an incomplete checklist forcing a retry on every cheap poll.
        requirements.ancestry =
            degrade_unless_rate_limited(sc.pr_ancestry(repo_ref, identity).await)?
                .unwrap_or_default();
    }
    Ok(MergeRequirementsRead {
        requirements,
        review_comment_count: review_comments,
        ejection_known: true,
        complete,
        check_runs_known: runs_complete,
        status_checks: status_checks(Some(&signals)),
        merge_queue_reported,
        checks_start: ChecksStartEvidence::from_signals(pr, Some(&signals)),
    })
}

/// The REST check-runs on the PR head, read only when the probe carried no
/// rollup (and the host supports check-runs). Returns the runs — empty when
/// not needed — and whether the read (if issued) answered.
async fn fallback_check_runs(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    pr: &PullRequest,
    signals: Option<&MergeRequirementSignals>,
) -> Result<(Vec<CheckRun>, bool)> {
    let rollup_known = signals.is_some_and(|s| s.checks_known);
    let head_ref = pr
        .head_sha
        .clone()
        .filter(|s| !s.is_empty())
        .or_else(|| Some(pr.source_branch.clone()).filter(|s| !s.is_empty()));
    match head_ref {
        Some(git_ref) if !rollup_known && sc.capabilities().check_runs => {
            let runs = degrade_unless_rate_limited(
                intent_sourcecontrol::traffic::with_attempt(
                    intent_sourcecontrol::traffic::Attempt::Fallback,
                    sc.check_runs(repo_ref, &git_ref),
                )
                .await,
            )?;
            let complete = runs.is_some();
            Ok((runs.unwrap_or_default(), complete))
        }
        _ => Ok((Vec::new(), rollup_known || !sc.capabilities().check_runs)),
    }
}

/// Inline review comments: threads via GraphQL when available, else the
/// flat REST list grouped by reply parent. Resolution state is unavailable
/// on the fallback path, so the unresolved count is reported as unknown
/// (`None`) there rather than inflated to every thread or defaulted to
/// zero — both degradations are logged at `warn` so they are visible at
/// the default log level. Returns `(review_comment_count, unresolved,
/// complete)`, `complete` being false on either degradation.
async fn read_review_thread_tally(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
) -> Result<(i64, Option<i64>, bool)> {
    match fetch_all_pages(|p| sc.get_review_threads(repo_ref, number, p)).await {
        Ok((threads, _, _)) => {
            let (comments, unresolved) = count_thread_comments(&threads);
            Ok((comments, Some(unresolved), true))
        }
        Err(intent_sourcecontrol::Error::RateLimited(msg)) => Err(Error::RateLimited(msg)),
        Err(e) => {
            tracing::warn!(
                error = %e,
                pr_number = number,
                "merge requirements: review threads unavailable, falling back to REST comments (thread resolution state unavailable, unresolved count reported as unknown)"
            );
            match intent_sourcecontrol::traffic::with_attempt(
                intent_sourcecontrol::traffic::Attempt::Fallback,
                fetch_all_pages(|p| sc.list_review_comments(repo_ref, number, p)),
            )
            .await
            {
                Ok((comments, _, _)) => Ok((
                    count_thread_comments(&fallback_threads(comments)).0,
                    None,
                    false,
                )),
                Err(intent_sourcecontrol::Error::RateLimited(msg)) => Err(Error::RateLimited(msg)),
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        pr_number = number,
                        "merge requirements: review comments unavailable, reporting zero review comments and unknown unresolved"
                    );
                    Ok((0, None, false))
                }
            }
        }
    }
}

// ===========================================================================
// Merge glue shared by `github.pulls.merge` and `accept-changes.mergePR`.
// ===========================================================================

/// Validate/default the `mergeMethod` argument (TS `validateMergeMethod`,
/// default `merge`); an invalid value throws → `-32603`.
pub(crate) fn validate_merge_method(method: Option<&str>) -> Result<MergeMethod> {
    match method {
        None | Some("merge") => Ok(MergeMethod::Merge),
        Some("squash") => Ok(MergeMethod::Squash),
        Some("rebase") => Ok(MergeMethod::Rebase),
        Some(_) => Err(Error::Internal(
            "mergeMethod must be one of: merge, squash, rebase".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refs(input: &serde_json::Value, output: &serde_json::Value) -> Vec<(String, u64)> {
        created_pr_refs(input, output)
            .into_iter()
            .map(|(repo, n)| (format!("{}/{}", repo.owner, repo.name), n))
            .collect()
    }

    #[test]
    fn created_pr_refs_reads_the_url_gh_prints_for_each_tool_shape() {
        let claude =
            serde_json::json!({ "command": "cd lib && gh pr create --fill", "description": "x" });
        let printed = serde_json::json!("https://github.com/acme/lib/pull/7\n");
        assert_eq!(refs(&claude, &printed), [("acme/lib".to_owned(), 7)]);
        let codex =
            serde_json::json!({ "command": ["bash", "-lc", "/usr/bin/gh pr create -t t -b b"] });
        let wrapped = serde_json::json!([{ "type": "content", "content": { "type": "text",
            "text": "Warning: 2 uncommitted changes\nhttps://github.com/Acme/Lib/pull/8" } }]);
        assert_eq!(refs(&codex, &wrapped), [("Acme/Lib".to_owned(), 8)]);
        let cmd = serde_json::json!({ "cmd": "gh pr create" });
        let exists = serde_json::json!(
            "a pull request for branch \"fix\" into branch \"main\" already exists:\nhttps://github.com/acme/lib/pull/9\n"
        );
        assert_eq!(refs(&cmd, &exists), [("acme/lib".to_owned(), 9)]);
    }

    #[test]
    fn created_pr_refs_ignores_other_commands_and_embedded_urls() {
        let url = serde_json::json!("https://github.com/acme/lib/pull/7");
        // Only the command field counts, not a description or echoed title.
        let described = serde_json::json!({ "command": "rg pull docs", "description": "before gh pr create",
            "_acpTitle": "gh pr create" });
        for input in [
            described,
            serde_json::json!({ "command": "gh pr view 7" }),
            serde_json::json!({ "command": "mygh pr create" }),
            serde_json::json!({ "code": "gh pr create" }),
        ] {
            assert!(refs(&input, &url).is_empty(), "{input}");
        }
        // A URL inside other text, or on another host, is not the created PR.
        let create = serde_json::json!({ "command": "gh pr create && rg pull/ docs" });
        let noisy = serde_json::json!(
            "docs/a.md: see https://github.com/acme/lib/pull/3\nhttps://github.example.com/acme/lib/pull/4\nhttps://github.com/acme/lib/pull/5"
        );
        assert_eq!(refs(&create, &noisy), [("acme/lib".to_owned(), 5)]);
    }

    fn pr(state: PrState, draft: bool, mergeable: Option<bool>, ms: Option<&str>) -> PullRequest {
        PullRequest {
            number: 1,
            url: "u".into(),
            title: "t".into(),
            body: None,
            state,
            draft,
            source_branch: "feat".into(),
            target_branch: "main".into(),
            author: "a".into(),
            mergeable,
            mergeable_state: ms.map(str::to_string),
            head_sha: None,
            created_at: String::new(),
            updated_at: String::new(),
        }
    }

    fn review(author: &str, verdict: ReviewVerdict, at: &str) -> Review {
        Review {
            author: author.into(),
            verdict,
            body: None,
            submitted_at: at.into(),
            id: None,
            commit_sha: None,
        }
    }

    #[test]
    fn parse_repo_slug_accepts_owner_name_and_trims() {
        assert_eq!(
            parse_repo_slug("acme/widgets").unwrap(),
            ("acme".to_string(), "widgets".to_string())
        );
        assert_eq!(
            parse_repo_slug("  acme/widgets  ").unwrap(),
            ("acme".to_string(), "widgets".to_string())
        );
    }

    #[test]
    fn parse_repo_slug_rejects_malformed_slugs() {
        for bad in ["", " ", "acme", "acme/", "/widgets", "a/b/c"] {
            let err = parse_repo_slug(bad).unwrap_err();
            assert!(
                matches!(&err, Error::InvalidParams(m) if m.contains("owner/name")),
                "slug `{bad}` should be rejected, got {err:?}"
            );
        }
    }

    #[test]
    fn branch_predicate_matches_on_head_ref() {
        // The sample PR's `source_branch` (head.ref) is "feat".
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        assert!(pr_matches_branch(&p, "feat"));
        assert!(!pr_matches_branch(&p, "main"));
        // Empty branch / empty source branch never match.
        assert!(!pr_matches_branch(&p, ""));
        let mut empty = p.clone();
        empty.source_branch = String::new();
        assert!(!pr_matches_branch(&empty, "feat"));
    }

    #[test]
    fn base_ref_matches_on_raw_equality() {
        // Mirrors `baseref-matching.test.ts`: plain and slashed local
        // branches match raw-equal, without any stripping.
        assert!(matches_base_ref("main", Some("main")));
        assert!(matches_base_ref("feature/foo", Some("feature/foo")));
        assert!(!matches_base_ref("dev", Some("main")));
    }

    #[test]
    fn base_ref_strips_only_known_remote_prefixes() {
        // Allowlisted remotes are stripped for the comparison…
        assert!(matches_base_ref("main", Some("origin/main")));
        assert!(matches_base_ref(
            "release/1.0",
            Some("upstream/release/1.0")
        ));
        assert!(matches_base_ref("foo", Some("fork/foo")));
        // …but slashed local branches / unknown remotes are NOT stripped.
        assert!(!matches_base_ref("foo", Some("feature/foo")));
        assert!(!matches_base_ref("main", Some("myremote/main")));
        assert!(!matches_base_ref("dev", Some("origin/main")));
    }

    #[test]
    fn base_ref_empty_inputs_never_match() {
        assert!(!matches_base_ref("", Some("main")));
        assert!(!matches_base_ref("main", None));
        assert!(!matches_base_ref("main", Some("")));
        assert!(!matches_base_ref("", None));
    }

    #[test]
    fn base_ref_candidates_follow_allowlist_rule() {
        // Mirrors the FE `getBaseRefMatchCandidates` cases.
        assert_eq!(
            base_ref_match_candidates(Some("origin/foo")),
            vec!["origin/foo".to_string(), "foo".to_string()]
        );
        assert_eq!(
            base_ref_match_candidates(Some("upstream/release/1.0")),
            vec![
                "upstream/release/1.0".to_string(),
                "release/1.0".to_string()
            ]
        );
        assert_eq!(
            base_ref_match_candidates(Some("feature/foo")),
            vec!["feature/foo".to_string()]
        );
        assert_eq!(
            base_ref_match_candidates(Some("main")),
            vec!["main".to_string()]
        );
        assert!(base_ref_match_candidates(None).is_empty());
        assert!(base_ref_match_candidates(Some("")).is_empty());
    }

    #[test]
    fn combined_predicate_matches_branch_or_base_ref() {
        // The sample PR's `source_branch` is "feat".
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        // Branch match alone.
        assert!(pr_matches_workspace(&p, "feat", None));
        // baseRef match alone (plain and legacy remote-qualified).
        assert!(pr_matches_workspace(&p, "other", Some("feat")));
        assert!(pr_matches_workspace(&p, "other", Some("origin/feat")));
        // Neither matches.
        assert!(!pr_matches_workspace(&p, "other", Some("main")));
        assert!(!pr_matches_workspace(&p, "other", None));
        // Empty source branch matches nothing.
        let mut empty = p.clone();
        empty.source_branch = String::new();
        assert!(!pr_matches_workspace(&empty, "feat", Some("feat")));
    }

    #[test]
    fn workspace_mismatch_unlinks_only_on_positive_dual_mismatch() {
        // The unlink rule is `pr_workspace_mismatch`: a PR whose head equals
        // the workspace's `baseRef` (review workspace) stays linked despite a
        // positive branch mismatch.
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        assert!(matches_base_ref(&p.source_branch, Some("feat")));
        assert!(!pr_workspace_mismatch(&p, "review-ws", Some("feat")));
        // A positive mismatch against BOTH still unlinks.
        assert!(pr_workspace_mismatch(&p, "review-ws", Some("main")));
        // Branch-only workspaces keep the old branch-mismatch semantics.
        assert!(pr_workspace_mismatch(&p, "review-ws", None));
        assert!(!pr_workspace_mismatch(&p, "feat", None));
        // A branch-less workspace with a mismatching baseRef still unlinks…
        assert!(pr_workspace_mismatch(&p, "", Some("main")));
        assert!(!pr_workspace_mismatch(&p, "", Some("feat")));
        // …but fully-unknown inputs never do (cannot determine).
        assert!(!pr_workspace_mismatch(&p, "", None));
        assert!(!pr_workspace_mismatch(&p, "", Some("")));
        let mut empty = p.clone();
        empty.source_branch = String::new();
        assert!(!pr_workspace_mismatch(&empty, "review-ws", Some("main")));
    }

    #[test]
    fn upserts_pr_info_by_number() {
        let mut open = build_pr_info(&pr(PrState::Open, false, Some(true), Some("clean")));
        let mut list: Option<Vec<PullRequestInfo>> = None;

        // Insert into an absent list.
        assert!(upsert_pr_info(&mut list, &mut open));
        assert_eq!(list.as_ref().unwrap().len(), 1);

        // Identical snapshot: no change.
        assert!(!upsert_pr_info(&mut list, &mut open));
        assert_eq!(list.as_ref().unwrap().len(), 1);

        // Same number, different snapshot: replaced in place.
        let mut merged = build_pr_info(&pr(PrState::Merged, false, None, None));
        assert!(upsert_pr_info(&mut list, &mut merged));
        assert_eq!(list.as_ref().unwrap().len(), 1);
        assert_eq!(list.as_ref().unwrap()[0].status, PullRequestStatus::Merged);

        // A different number appends.
        let mut second = pr(PrState::Open, false, None, None);
        second.number = 2;
        assert!(upsert_pr_info(&mut list, &mut build_pr_info(&second)));
        assert_eq!(list.as_ref().unwrap().len(), 2);

        // Pre-existing duplicates (e.g. legacy workspace.update writes) are
        // collapsed into a single entry at the first duplicate's position.
        let dup = list.as_ref().unwrap()[0].clone();
        list.as_mut().unwrap().push(dup);
        assert_eq!(list.as_ref().unwrap().len(), 3);
        assert!(upsert_pr_info(&mut list, &mut merged));
        let items = list.as_ref().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].number, merged.number);
        assert_eq!(items[0].status, PullRequestStatus::Merged);
        assert_eq!(items[1].number, 2);
    }

    /// A merge-queued open PR as the signal-bearing fold persisted it: REST
    /// mergeability `clean` (GitHub never reports `queued` there) plus
    /// `is_in_merge_queue: Some(true)`, on head `sha1`.
    fn queued_pooled_pr() -> PullRequestInfo {
        let mut queued = pr(PrState::Open, false, Some(true), Some("clean"));
        queued.head_sha = Some("sha1".into());
        build_pr_info_with_merge_queue(&queued, Some(true))
    }

    /// The signal-bearing builder persists only a reported `true`: `false`
    /// and unreported both land as `None`, and the REST builder never sets
    /// the field (intent-hq/intent#5654).
    #[test]
    fn build_pr_info_persists_only_a_reported_queued_signal() {
        let open = pr(PrState::Open, false, Some(true), Some("clean"));
        assert_eq!(
            build_pr_info_with_merge_queue(&open, Some(true)).is_in_merge_queue,
            Some(true)
        );
        assert_eq!(
            build_pr_info_with_merge_queue(&open, Some(false)).is_in_merge_queue,
            None
        );
        assert_eq!(
            build_pr_info_with_merge_queue(&open, None).is_in_merge_queue,
            None
        );
        assert_eq!(build_pr_info(&open).is_in_merge_queue, None);
        // Everything else is the plain REST snapshot.
        let mut with_signal = build_pr_info_with_merge_queue(&open, Some(true));
        with_signal.is_in_merge_queue = None;
        assert_eq!(with_signal, build_pr_info(&open));
    }

    /// The number-keyed (REST-only) upsert carries a persisted
    /// `is_in_merge_queue: Some(true)` onto a refresh that cannot observe the
    /// queue, exactly while the PR stays open, non-draft and on the same
    /// head; the caller's snapshot is updated in place so `activePullRequest`
    /// and the pool entry agree (intent-hq/intent#5654).
    #[test]
    fn upsert_pr_info_keeps_queued_signal_on_a_same_head_rest_refresh() {
        let mut list = Some(vec![queued_pooled_pr()]);
        let mut rest = pr(PrState::Open, false, Some(true), Some("clean"));
        rest.head_sha = Some("sha1".into());
        rest.updated_at = "2026-01-02T00:00:00Z".into();
        let mut fresh = build_pr_info(&rest);
        assert_eq!(fresh.is_in_merge_queue, None);

        assert!(upsert_pr_info(&mut list, &mut fresh));
        assert_eq!(fresh.is_in_merge_queue, Some(true));
        let items = list.as_ref().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].is_in_merge_queue, Some(true));
        assert_eq!(items[0].updated_at, "2026-01-02T00:00:00Z");
        // The carried snapshot is stable: the same refresh again is a no-op.
        assert!(!upsert_pr_info(&mut list, &mut build_pr_info(&rest)));
    }

    /// Every transition that lapses the carried signal: the PR leaves
    /// `Open` (merged, closed, draft), the head moves (a new push after a
    /// queue ejection), or the head is unknown on either side.
    #[test]
    fn upsert_pr_info_drops_queued_signal_when_the_pr_leaves_the_queue_shape() {
        type Mutate = Box<dyn Fn(&mut PullRequest)>;
        let cases: [(&str, Mutate); 6] = [
            ("merged", Box::new(|p| p.state = PrState::Merged)),
            ("closed", Box::new(|p| p.state = PrState::Closed)),
            ("draft", Box::new(|p| p.draft = true)),
            ("new head", Box::new(|p| p.head_sha = Some("sha2".into()))),
            ("unknown fresh head", Box::new(|p| p.head_sha = None)),
            ("unknown persisted head", Box::new(|_| {})),
        ];
        for (label, mutate) in cases {
            let mut persisted = queued_pooled_pr();
            if label == "unknown persisted head" {
                persisted.head_sha = None;
            }
            let mut list = Some(vec![persisted]);
            let mut rest = pr(PrState::Open, false, Some(true), Some("clean"));
            rest.head_sha = Some("sha1".into());
            mutate(&mut rest);
            let mut fresh = build_pr_info(&rest);
            assert!(upsert_pr_info(&mut list, &mut fresh), "{label}");
            assert_eq!(fresh.is_in_merge_queue, None, "{label}");
            assert_eq!(list.as_ref().unwrap()[0].is_in_merge_queue, None, "{label}");
        }
    }

    /// A signal-bearing snapshot is taken as reported through either upsert:
    /// the REST-keyed path never overrides a `Some(_)` it is handed, and the
    /// fold's URL-keyed path never inherits — a fold that observed the PR
    /// no longer queued (or a host reporting nothing) clears the persisted
    /// `Some(true)` even on the same open head.
    #[test]
    fn signal_bearing_snapshots_replace_the_queued_signal_as_reported() {
        let mut queued = pr(PrState::Open, false, Some(true), Some("clean"));
        queued.head_sha = Some("sha1".into());

        // Fold: same head, not queued any more → cleared.
        let mut list = Some(vec![queued_pooled_pr()]);
        let dequeued = build_pr_info_with_merge_queue(&queued, Some(false));
        assert!(upsert_pr_info_by_url(&mut list, &dequeued));
        assert_eq!(list.as_ref().unwrap()[0].is_in_merge_queue, None);
        // Fold: host reported nothing → cleared too.
        let mut list = Some(vec![queued_pooled_pr()]);
        assert!(upsert_pr_info_by_url(
            &mut list,
            &build_pr_info_with_merge_queue(&queued, None)
        ));
        assert_eq!(list.as_ref().unwrap()[0].is_in_merge_queue, None);
        // Fold: queued reported onto a plain REST entry → set.
        let mut list = Some(vec![build_pr_info(&queued)]);
        assert!(upsert_pr_info_by_url(
            &mut list,
            &build_pr_info_with_merge_queue(&queued, Some(true))
        ));
        assert_eq!(list.as_ref().unwrap()[0].is_in_merge_queue, Some(true));

        // Number-keyed path handed a signal-bearing `Some(true)` on a plain
        // entry keeps it as reported.
        let mut list = Some(vec![build_pr_info(&queued)]);
        let mut fresh = build_pr_info_with_merge_queue(&queued, Some(true));
        assert!(upsert_pr_info(&mut list, &mut fresh));
        assert_eq!(list.as_ref().unwrap()[0].is_in_merge_queue, Some(true));

        // No persisted entry → nothing to carry.
        let mut list: Option<Vec<PullRequestInfo>> = None;
        let mut fresh = build_pr_info(&queued);
        assert!(upsert_pr_info(&mut list, &mut fresh));
        assert_eq!(fresh.is_in_merge_queue, None);
    }

    /// The donor must be the same PR: a queued `fork/repo#42` sharing its
    /// head commit with an unqueued `upstream/repo#42` never lends it the
    /// signal, while the same PR under a case-variant URL still does.
    #[test]
    fn carry_merge_queue_signal_requires_the_same_pr_url() {
        let queued = queued_pooled_pr();
        let mut rest = pr(PrState::Open, false, Some(true), Some("clean"));
        rest.head_sha = Some("sha1".into());

        // Same number + head, another repository → no inheritance.
        rest.url = "https://github.com/fork/repo/pull/1".into();
        let mut stranger = build_pr_info(&rest);
        carry_merge_queue_signal(&mut stranger, &queued);
        assert_eq!(stranger.is_in_merge_queue, None);
        let mut list = Some(vec![queued.clone()]);
        let mut stranger = build_pr_info(&rest);
        assert!(upsert_pr_info(&mut list, &mut stranger));
        assert_eq!(stranger.is_in_merge_queue, None);
        assert_eq!(list.as_ref().unwrap()[0].is_in_merge_queue, None);

        // Same PR, slug casing differs → inherits.
        rest.url = queued.url.to_ascii_uppercase();
        let mut same = build_pr_info(&rest);
        carry_merge_queue_signal(&mut same, &queued);
        assert_eq!(same.is_in_merge_queue, Some(true));
    }

    /// The cache-hit projection: a served snapshot on the same known head
    /// writes only its queue signal onto the persisted copy — a differing
    /// signal lands (enqueue and dequeue alike) while title, `updatedAt`,
    /// `mergeableState` and status stay as persisted; an agreeing signal, a
    /// moved head or an unknown head on either side writes nothing. Over a
    /// pool, only entries sharing the served URL take the projection (a
    /// same-numbered stranger is left alone, a case-variant URL matches, an
    /// absent entry is never added).
    #[test]
    fn queue_projection_does_not_requeue_terminal_or_draft_copies() {
        let queued = queued_pooled_pr();
        for status in [
            PullRequestStatus::Merged,
            PullRequestStatus::Closed,
            PullRequestStatus::Draft,
        ] {
            let mut persisted = queued.clone();
            persisted.status = status;
            persisted.is_in_merge_queue = None;
            assert!(!project_served_queue_signal(&mut persisted, &queued));
            assert_eq!(persisted.is_in_merge_queue, None);
            persisted.is_in_merge_queue = Some(true);
            assert!(project_served_queue_signal(&mut persisted, &queued));
            assert_eq!(persisted.is_in_merge_queue, None);
        }
    }

    #[test]
    fn project_served_queue_signal_writes_only_the_signal_on_the_same_head() {
        let queued = queued_pooled_pr();
        let mut dequeued = queued.clone();
        dequeued.is_in_merge_queue = None;
        dequeued.title = "renamed by the cached read".into();
        dequeued.updated_at = "2025-12-31T00:00:00Z".into();
        dequeued.mergeable_state = Some("blocked".into());
        dequeued.status = PullRequestStatus::Merged;

        let mut persisted = queued.clone();
        assert!(!project_served_queue_signal(&mut persisted, &queued));
        assert_eq!(persisted, queued, "an agreeing hit writes nothing");

        assert!(project_served_queue_signal(&mut persisted, &dequeued));
        assert_eq!(persisted.is_in_merge_queue, None, "the dequeue lands");
        assert_eq!(persisted.title, queued.title, "REST fields stay persisted");
        assert_eq!(persisted.updated_at, queued.updated_at);
        assert_eq!(persisted.mergeable_state, queued.mergeable_state);
        assert_eq!(persisted.status, queued.status, "status stays persisted");

        let mut requeued = persisted.clone();
        assert!(project_served_queue_signal(&mut requeued, &queued));
        assert_eq!(requeued.is_in_merge_queue, Some(true), "the enqueue lands");

        let mut moved = dequeued.clone();
        moved.head_sha = Some("sha2".into());
        let mut persisted = queued.clone();
        assert!(!project_served_queue_signal(&mut persisted, &moved));
        assert_eq!(persisted, queued, "a moved head writes nothing");
        let mut unknown = dequeued.clone();
        unknown.head_sha = None;
        assert!(!project_served_queue_signal(&mut persisted, &unknown));
        let mut headless = queued.clone();
        headless.head_sha = None;
        assert!(!project_served_queue_signal(&mut headless, &unknown));
        assert_eq!(headless.is_in_merge_queue, Some(true));

        let mut none: Option<Vec<PullRequestInfo>> = None;
        assert!(!project_pool_queue_signal(&mut none, &dequeued));
        assert!(none.is_none(), "a hit never grows a pool");
        let mut empty = Some(Vec::new());
        assert!(!project_pool_queue_signal(&mut empty, &dequeued));
        assert_eq!(empty.as_deref(), Some(&[][..]));

        let mut stranger = dequeued.clone();
        stranger.url = "https://github.com/fork/repo/pull/1".into();
        let mut pool = Some(vec![queued.clone()]);
        assert!(!project_pool_queue_signal(&mut pool, &stranger));
        assert_eq!(pool.as_deref().unwrap()[0].is_in_merge_queue, Some(true));

        let mut cased = dequeued.clone();
        cased.url = queued.url.to_ascii_uppercase();
        assert!(project_pool_queue_signal(&mut pool, &cased));
        let entry = &pool.as_deref().unwrap()[0];
        assert_eq!(entry.is_in_merge_queue, None);
        assert_eq!(entry.url, queued.url, "the persisted URL spelling stays");
        assert_eq!(entry.title, queued.title);
    }

    /// The write-time rebase re-derives a fresh entry's queue signal from the
    /// persisted row rather than the snapshot the refresh started from: a
    /// fold that enqueued in between is kept, a fold that dequeued in between
    /// is not resurrected, a moved head lapses, an untouched entry takes the
    /// persisted copy wholesale, a concurrently appended entry survives, and
    /// a same-numbered stranger is left alone (intent-hq/intent#5654).
    #[test]
    fn rebase_pool_on_persisted_rederives_the_queue_signal_at_write_time() {
        let mut rest = pr(PrState::Open, false, Some(true), Some("clean"));
        rest.head_sha = Some("sha1".into());
        rest.updated_at = "2026-01-02T00:00:00Z".into();
        let fresh = build_pr_info(&rest);

        // Snapshot had no signal; a fold enqueued before the write.
        let mut outgoing = Some(vec![fresh.clone()]);
        rebase_pool_on_persisted(&mut outgoing, Some(vec![queued_pooled_pr()]), &[1]);
        let items = outgoing.as_ref().unwrap();
        assert_eq!(items[0].is_in_merge_queue, Some(true));
        assert_eq!(
            items[0].updated_at, "2026-01-02T00:00:00Z",
            "REST fields stand"
        );

        // Snapshot carried `Some(true)`; a fold dequeued before the write.
        let mut carried = fresh.clone();
        carried.is_in_merge_queue = Some(true);
        let mut outgoing = Some(vec![carried.clone()]);
        let mut dequeued = queued_pooled_pr();
        dequeued.is_in_merge_queue = None;
        rebase_pool_on_persisted(&mut outgoing, Some(vec![dequeued]), &[1]);
        assert_eq!(outgoing.as_ref().unwrap()[0].is_in_merge_queue, None);

        // Persisted queued on another head → lapses.
        let mut moved = fresh.clone();
        moved.head_sha = Some("sha2".into());
        let mut outgoing = Some(vec![moved]);
        rebase_pool_on_persisted(&mut outgoing, Some(vec![queued_pooled_pr()]), &[1]);
        assert_eq!(outgoing.as_ref().unwrap()[0].is_in_merge_queue, None);

        // Not refreshed this pass → the persisted copy replaces the snapshot's.
        let mut outgoing = Some(vec![fresh.clone()]);
        rebase_pool_on_persisted(&mut outgoing, Some(vec![queued_pooled_pr()]), &[]);
        assert_eq!(outgoing.as_ref().unwrap()[0], queued_pooled_pr());

        // A concurrently appended entry is kept; a same-numbered stranger
        // neither donates nor replaces.
        let mut other = pr(PrState::Open, false, Some(true), Some("clean"));
        other.number = 2;
        other.url = "https://github.com/o/r/pull/2".into();
        let mut stranger = queued_pooled_pr();
        stranger.url = "https://github.com/fork/repo/pull/1".into();
        let mut outgoing = Some(vec![fresh.clone()]);
        rebase_pool_on_persisted(
            &mut outgoing,
            Some(vec![stranger.clone(), build_pr_info(&other)]),
            &[1],
        );
        let items = outgoing.as_ref().unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0], fresh);
        assert_eq!(items[1], stranger);
        assert_eq!(items[2].number, 2);

        // No persisted list → the outgoing list stands.
        let mut outgoing = Some(vec![carried.clone()]);
        rebase_pool_on_persisted(&mut outgoing, None, &[1]);
        assert_eq!(outgoing.as_ref().unwrap()[0], carried);
    }

    #[test]
    fn upserts_pr_info_by_url_never_touches_a_same_numbered_stranger() {
        let open = build_pr_info(&pr(PrState::Open, false, Some(true), Some("clean")));
        let mut list: Option<Vec<PullRequestInfo>> = None;

        // Insert into an absent list; identical snapshot is a no-op.
        assert!(upsert_pr_info_by_url(&mut list, &open));
        assert!(!upsert_pr_info_by_url(&mut list, &open));
        assert_eq!(list.as_ref().unwrap().len(), 1);

        // Same URL, different snapshot: replaced in place.
        let merged = build_pr_info(&pr(PrState::Merged, false, None, None));
        assert!(upsert_pr_info_by_url(&mut list, &merged));
        assert_eq!(list.as_ref().unwrap().len(), 1);
        assert_eq!(list.as_ref().unwrap()[0].status, PullRequestStatus::Merged);

        // Same number from another repository (cross-repo pool): appended,
        // and the original entry is left untouched.
        let mut other_repo = pr(PrState::Open, false, None, None);
        other_repo.url = "https://github.com/other/repo/pull/1".into();
        let other_info = build_pr_info(&other_repo);
        assert!(upsert_pr_info_by_url(&mut list, &other_info));
        let items = list.as_ref().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].number, items[1].number);
        assert_eq!(items[0].status, PullRequestStatus::Merged);
        assert_eq!(items[1].url, other_info.url);
    }

    /// Regression (intent-hq/intentd#1923 review): a persisted pool holding
    /// the same URL twice (`workspace.update` accepts duplicates) collapses
    /// into the single fetched snapshot at the first duplicate's position —
    /// never `[Merged, Open]` with a stale copy keeping the rollup at
    /// `pr_ready` — while a distinct cross-repo URL survives.
    #[test]
    fn upserts_pr_info_by_url_collapses_same_url_duplicates() {
        let open = build_pr_info(&pr(PrState::Open, false, Some(true), Some("clean")));
        let mut other_repo = pr(PrState::Open, false, None, None);
        other_repo.url = "https://github.com/other/repo/pull/1".into();
        let other_info = build_pr_info(&other_repo);
        let mut list = Some(vec![open.clone(), other_info.clone(), open.clone()]);

        let merged = build_pr_info(&pr(PrState::Merged, false, None, None));
        assert!(upsert_pr_info_by_url(&mut list, &merged));
        let items = list.as_ref().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].status, PullRequestStatus::Merged);
        assert_eq!(items[1].url, other_info.url);
        // The collapsed pool is stable: an identical re-fetch is a no-op.
        assert!(!upsert_pr_info_by_url(&mut list, &merged));
    }

    /// Regression (intent-hq/intentd#1923 review): PR URL identity folds
    /// ASCII case — a persisted `example/repo` URL is the same PR as the
    /// forge's canonical `Example/Repo` casing, so the fetched snapshot
    /// replaces it (adopting the forge casing) instead of appending a
    /// duplicate.
    #[test]
    fn upserts_pr_info_by_url_matches_case_variant_urls() {
        let mut persisted = pr(PrState::Open, false, Some(true), Some("clean"));
        persisted.url = "https://github.com/example/repo/pull/42".into();
        let mut list = Some(vec![build_pr_info(&persisted)]);

        let mut fetched = pr(PrState::Merged, false, None, None);
        fetched.url = "https://github.com/Example/Repo/pull/42".into();
        let fetched_info = build_pr_info(&fetched);
        assert!(same_pr_url(&persisted.url, &fetched.url));
        assert!(upsert_pr_info_by_url(&mut list, &fetched_info));
        let items = list.as_ref().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].status, PullRequestStatus::Merged);
        assert_eq!(items[0].url, fetched_info.url);
        assert!(!upsert_pr_info_by_url(&mut list, &fetched_info));
    }

    #[test]
    fn derives_pr_status_draft_merged_closed_open() {
        assert_eq!(
            derive_pr_status(&pr(PrState::Merged, true, None, None)),
            PullRequestStatus::Merged
        );
        assert_eq!(
            derive_pr_status(&pr(PrState::Closed, false, None, None)),
            PullRequestStatus::Closed
        );
        assert_eq!(
            derive_pr_status(&pr(PrState::Open, true, None, None)),
            PullRequestStatus::Draft
        );
        assert_eq!(
            derive_pr_status(&pr(PrState::Open, false, None, None)),
            PullRequestStatus::Open
        );
    }

    #[test]
    fn builds_pr_info_snapshot_from_forge_pr() {
        let mut p = pr(PrState::Open, false, Some(true), Some("clean"));
        p.head_sha = Some("abc123".into());
        p.created_at = "2026-01-01".into();
        p.updated_at = "2026-01-02".into();
        let info = build_pr_info(&p);
        assert_eq!(info.id, "1");
        assert_eq!(info.number, 1);
        assert_eq!(info.status, PullRequestStatus::Open);
        assert_eq!(info.head_ref.as_deref(), Some("feat"));
        assert_eq!(info.base_ref.as_deref(), Some("main"));
        assert_eq!(info.head_sha.as_deref(), Some("abc123"));
        assert_eq!(info.is_draft, Some(false));
        // PascalCase status wire word matches the TS `PullRequestStatus` enum.
        let v = serde_json::to_value(&info).unwrap();
        assert_eq!(v["status"], serde_json::json!("Open"));
        assert_eq!(v["headRef"], serde_json::json!("feat"));
    }

    #[test]
    fn derives_four_value_state() {
        assert_eq!(
            derive_status_state(&pr(PrState::Merged, true, None, None)),
            "merged"
        );
        assert_eq!(
            derive_status_state(&pr(PrState::Open, true, None, None)),
            "draft"
        );
        assert_eq!(
            derive_status_state(&pr(PrState::Closed, false, None, None)),
            "closed"
        );
        assert_eq!(
            derive_status_state(&pr(PrState::Open, false, None, None)),
            "open"
        );
    }

    #[test]
    fn summary_branches_match_ts() {
        assert_eq!(
            build_status_summary("merged", None, "unknown"),
            "✅ PR is merged."
        );
        assert_eq!(
            build_status_summary("closed", None, "unknown"),
            "🚫 PR is closed."
        );
        assert_eq!(
            build_status_summary("open", Some(true), "clean"),
            "✅ PR is mergeable with no conflicts."
        );
        assert_eq!(
            build_status_summary("open", Some(false), "dirty"),
            "⚠️ PR has merge conflicts that need to be resolved."
        );
        assert_eq!(
            build_status_summary("draft", None, "blocked"),
            "📝 PR is a draft. ⏳ GitHub is still computing mergeability. 🔒 PR is blocked (e.g., required reviews or branch protection rules not met)."
        );
        assert_eq!(
            build_status_summary("open", Some(true), "weird"),
            "PR is in state: open, mergeableState: weird."
        );
    }

    #[test]
    fn aggregates_latest_actionable_review_per_user() {
        let reviews = vec![
            review("alice", ReviewVerdict::Approve, "2026-01-01"),
            review("alice", ReviewVerdict::RequestChanges, "2026-01-02"),
            review("bob", ReviewVerdict::Approve, "2026-01-03"),
            review("carol", ReviewVerdict::Comment, "2026-01-04"),
        ];
        let agg = aggregate_reviews(&reviews);
        assert_eq!(agg.approval_count, 1);
        assert_eq!(agg.changes_requested_count, 1);
    }

    fn review_on(
        author: &str,
        verdict: ReviewVerdict,
        at: &str,
        id: Option<&str>,
        commit: Option<&str>,
    ) -> Review {
        Review {
            id: id.map(String::from),
            commit_sha: commit.map(String::from),
            ..review(author, verdict, at)
        }
    }

    /// intentd#2605: two `CHANGES_REQUESTED` reviews by the same bot on
    /// different commits — only the newer one is the bot's latest review,
    /// and it is the one that covers the head.
    #[test]
    fn latest_review_per_reviewer_tracks_newest_review_and_its_commit() {
        let reviews = vec![
            review_on(
                "bot",
                ReviewVerdict::RequestChanges,
                "2026-10-24T09:00:00Z",
                Some("1"),
                Some("old0000000"),
            ),
            review_on(
                "alice",
                ReviewVerdict::Approve,
                "2026-10-24T10:00:00Z",
                Some("2"),
                Some("old0000000"),
            ),
            review_on(
                "bot",
                ReviewVerdict::RequestChanges,
                "2026-10-24T17:01:00Z",
                Some("5639064405"),
                Some("c0f1e6f11"),
            ),
            review_on(
                "pending",
                ReviewVerdict::Comment,
                "",
                Some("3"),
                Some("c0f1e6f11"),
            ),
        ];
        let latest = latest_reviews(&reviews, Some("c0f1e6f11"), Some("author"));
        assert_eq!(latest.len(), 2, "a pending (unsubmitted) review is skipped");
        assert_eq!(latest[0].reviewer, "bot", "newest first");
        assert_eq!(latest[0].state, "changes_requested");
        assert_eq!(latest[0].id.as_deref(), Some("5639064405"));
        assert_eq!(latest[0].on_current_head, Some(true));
        assert_eq!(latest[1].reviewer, "alice");
        assert_eq!(latest[1].state, "approved");
        assert_eq!(latest[1].on_current_head, Some(false));
    }

    #[test]
    fn latest_review_keeps_a_standing_verdict_over_later_comment_reviews() {
        let reviews = vec![
            review_on(
                "bot",
                ReviewVerdict::RequestChanges,
                "2026-10-24T09:00:00Z",
                None,
                Some("aaa"),
            ),
            // A thread reply: GitHub stores it as a COMMENTED review.
            review_on(
                "bot",
                ReviewVerdict::Comment,
                "2026-10-24T09:05:00Z",
                None,
                Some("aaa"),
            ),
            review_on(
                "commenter",
                ReviewVerdict::Comment,
                "2026-10-24T09:10:00Z",
                None,
                Some("aaa"),
            ),
            // The PR author's own thread reply (often the owning agent).
            review_on(
                "author",
                ReviewVerdict::Comment,
                "2026-10-24T09:20:00Z",
                None,
                Some("aaa"),
            ),
            // GitLab approvals can lack `approved_at`.
            review("gitlab-approver", ReviewVerdict::Approve, ""),
        ];
        let latest = latest_reviews(&reviews, Some("aaa"), Some("author"));
        let names: Vec<_> = latest.iter().map(|r| r.reviewer.as_str()).collect();
        assert_eq!(
            names,
            ["commenter", "bot", "gitlab-approver"],
            "author skipped; untimed approval kept"
        );
        assert_eq!(
            latest[1].state, "changes_requested",
            "a later comment review does not mask a standing change request"
        );
        assert_eq!(latest[1].identity(), "2026-10-24T09:00:00Z");
        assert_eq!(latest[0].state, "commented", "comment-only reviewer kept");
        assert_eq!(latest[2].commit_sha, None);
        assert_eq!(
            latest[2].on_current_head, None,
            "unknown commit stays unknown"
        );
        assert_eq!(
            latest_reviews(&reviews, None, None)[0].on_current_head,
            None,
            "unknown head stays unknown"
        );
        assert_eq!(aggregate_reviews(&reviews).changes_requested_count, 1);
        assert_eq!(aggregate_reviews(&reviews).approval_count, 1);
    }

    #[test]
    fn latest_review_ties_pick_the_same_review_as_the_aggregate() {
        let at = "2026-10-24T09:00:00Z";
        let reviews = vec![
            review("bot", ReviewVerdict::RequestChanges, at),
            review("bot", ReviewVerdict::Approve, at),
        ];
        let agg = aggregate_reviews(&reviews);
        let latest = latest_reviews(&reviews, None, None);
        assert_eq!(agg.changes_requested_count, 1);
        assert_eq!(latest[0].state, "changes_requested");
    }

    #[test]
    fn latest_reviews_serialize_presence_detected() {
        let mut approvals = MergeRequirementsApprovals {
            decision: "none".into(),
            have: 0,
            needed: None,
            changes_requested: 0,
            latest_reviews: None,
        };
        let wire = serde_json::to_value(&approvals).unwrap();
        assert!(
            wire.get("latestReviews").is_none(),
            "absent = unknown, never null"
        );
        approvals.latest_reviews = Some(latest_reviews(
            &[review_on(
                "bot",
                ReviewVerdict::RequestChanges,
                "2026-10-24T17:01:00Z",
                Some("9"),
                Some("c0f1e6f11"),
            )],
            Some("c0f1e6f11"),
            None,
        ));
        let wire = serde_json::to_value(&approvals).unwrap();
        assert_eq!(
            wire["latestReviews"],
            serde_json::json!([{
                "reviewer": "bot",
                "state": "changes_requested",
                "submittedAt": "2026-10-24T17:01:00Z",
                "commitSha": "c0f1e6f11",
                "onCurrentHead": true,
                "id": "9",
            }])
        );
        // A persisted checklist from before the field existed still parses.
        let old: MergeRequirementsApprovals = serde_json::from_value(serde_json::json!({
            "decision": "none", "have": 0, "changesRequested": 0
        }))
        .unwrap();
        assert_eq!(old.latest_reviews, None);
    }

    #[test]
    fn aggregate_empty_has_zero_counts() {
        let agg = aggregate_reviews(&[]);
        assert_eq!(agg.approval_count, 0);
        assert_eq!(agg.changes_requested_count, 0);
    }

    #[test]
    fn thread_comment_count_includes_replies() {
        let comment = |id: &str| ReviewThreadComment {
            id: id.into(),
            body: "b".into(),
            author: "a".into(),
            path: "x.rs".into(),
            line: Some(1),
            created_at: String::new(),
        };
        let threads = vec![
            ReviewThread {
                id: "RT1".into(),
                is_resolved: false,
                // Root comment + two replies: all three count.
                comments: vec![comment("c1"), comment("c2"), comment("c3")],
            },
            ReviewThread {
                id: "RT2".into(),
                is_resolved: true,
                comments: vec![comment("c4")],
            },
        ];
        assert_eq!(count_thread_comments(&threads), (4, 1));
        assert_eq!(count_thread_comments(&[]), (0, 0));
    }

    #[test]
    fn merge_blocked_reason_matches_open_and_not_mergeable() {
        // Blocked states on an open PR derive a human-readable reason.
        assert_eq!(
            merge_blocked_reason("open", Some(false), "dirty").as_deref(),
            Some("merge conflicts")
        );
        assert_eq!(
            merge_blocked_reason("open", Some(true), "blocked").as_deref(),
            Some("blocked by required checks or reviews")
        );
        assert_eq!(
            merge_blocked_reason("open", Some(true), "behind").as_deref(),
            Some("branch behind base")
        );
        assert_eq!(
            merge_blocked_reason("draft", Some(true), "clean").as_deref(),
            Some("draft PRs cannot be merged")
        );
        // A blocked-state reason wins over the draft fallback.
        assert_eq!(
            merge_blocked_reason("draft", Some(false), "dirty").as_deref(),
            Some("merge conflicts")
        );
        assert_eq!(
            merge_blocked_reason("open", Some(false), "weird").as_deref(),
            Some("not mergeable")
        );
        // Not blocked: mergeable/clean, unstable (non-required checks), and
        // still-computing mergeability.
        assert!(merge_blocked_reason("open", Some(true), "clean").is_none());
        assert!(merge_blocked_reason("open", Some(true), "unstable").is_none());
        assert!(merge_blocked_reason("open", None, "unknown").is_none());
        // Merged/closed PRs never report a blocked reason.
        assert!(merge_blocked_reason("merged", Some(false), "dirty").is_none());
        assert!(merge_blocked_reason("closed", Some(false), "blocked").is_none());
    }

    #[test]
    fn snapshot_decision_maps_provider_decision_directly() {
        let agg = |approvals: i64, changes: i64| ReviewAggregate {
            approval_count: approvals,
            changes_requested_count: changes,
        };
        // The forge's authoritative decision wins over the aggregate.
        assert_eq!(
            snapshot_review_decision(&agg(0, 0), "open", Some(ReviewDecision::ChangesRequested)),
            "changes_requested"
        );
        assert_eq!(
            snapshot_review_decision(&agg(0, 1), "open", Some(ReviewDecision::Approved)),
            "approved"
        );
        assert_eq!(
            snapshot_review_decision(&agg(0, 0), "open", Some(ReviewDecision::ReviewRequired)),
            "review_required"
        );
        assert_eq!(
            snapshot_review_decision(&agg(0, 0), "draft", Some(ReviewDecision::ReviewRequired)),
            "review_required"
        );
        // `review_required` only applies to open/draft PRs; merged/closed
        // fall back to the aggregate.
        assert_eq!(
            snapshot_review_decision(&agg(0, 0), "merged", Some(ReviewDecision::ReviewRequired)),
            "none"
        );
        assert_eq!(
            snapshot_review_decision(&agg(1, 0), "closed", Some(ReviewDecision::ReviewRequired)),
            "approved"
        );
    }

    #[test]
    fn snapshot_decision_without_provider_decision_derives_from_aggregate() {
        // Regression (intent-hq/monorepo#1524): with a null `reviewDecision`
        // and no reviews, the decision is `none` — never `review_required`
        // inferred from REST `mergeable_state == "blocked"` (which is no
        // longer consulted at all).
        let agg = |approvals: i64, changes: i64| ReviewAggregate {
            approval_count: approvals,
            changes_requested_count: changes,
        };
        assert_eq!(snapshot_review_decision(&agg(0, 0), "open", None), "none");
        assert_eq!(snapshot_review_decision(&agg(0, 0), "draft", None), "none");
        assert_eq!(
            snapshot_review_decision(&agg(1, 1), "open", None),
            "changes_requested"
        );
        assert_eq!(
            snapshot_review_decision(&agg(2, 0), "open", None),
            "approved"
        );
        assert_eq!(snapshot_review_decision(&agg(0, 0), "merged", None), "none");
    }

    #[test]
    fn fallback_groups_replies_under_root() {
        let mk = |id: u64, reply: Option<u64>, path: &str| ReviewComment {
            id,
            body: "b".into(),
            path: path.into(),
            line: Some(1),
            author: "a".into(),
            created_at: String::new(),
            updated_at: String::new(),
            in_reply_to_id: reply,
            url: String::new(),
        };
        let threads = fallback_threads(vec![mk(10, None, "x.rs"), mk(11, Some(10), "x.rs")]);
        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].id, "rest-thread-10");
        assert_eq!(threads[0].comments.len(), 2);
    }

    fn rollup(name: &str, state: CheckState, required: bool) -> RollupCheck {
        RollupCheck {
            name: name.into(),
            kind: RollupCheckKind::CheckRun,
            state,
            is_required: required,
            url: None,
            started_at: None,
        }
    }

    fn agg(approvals: i64, changes: i64) -> ReviewAggregate {
        ReviewAggregate {
            approval_count: approvals,
            changes_requested_count: changes,
        }
    }

    #[test]
    fn ancestry_contract_distinguishes_unknown_from_current_and_forge_updates() {
        for (rest, graphql, expected) in [
            (Some("clean"), Some("CLEAN"), Some(false)),
            (None, Some("UNSTABLE"), Some(false)),
            (Some("has_hooks"), None, Some(false)),
            (Some("behind"), Some("CLEAN"), Some(true)),
            (Some("clean"), Some("BEHIND"), Some(true)),
            (Some("dirty"), Some("BEHIND"), Some(true)),
            (Some("dirty"), Some("CLEAN"), None),
            (Some("clean"), Some("BLOCKED"), None),
            (Some("unknown"), Some("CLEAN"), None),
            (None, Some("FUTURE_STATE"), None),
            (None, None, None),
        ] {
            let p = pr(PrState::Open, false, Some(true), rest);
            let signals = MergeRequirementSignals {
                merge_state_status: graphql.map(str::to_string),
                ..Default::default()
            };
            let req = merge_requirements(&p, Some(&signals), &[], &agg(0, 0), Some(0));
            let wire = serde_json::to_value(&req).unwrap();
            assert_eq!(wire["ancestry"], serde_json::json!({"status":"unknown"}));
            assert_eq!(
                wire.get("branchUpdateRequired"),
                expected.map(serde_json::Value::Bool).as_ref(),
                "{rest:?}/{graphql:?}"
            );
            assert_eq!(
                req.is_behind,
                rest == Some("behind") || graphql == Some("BEHIND")
            );
            assert_eq!(
                req.has_conflicts,
                rest == Some("dirty") || graphql == Some("DIRTY")
            );
        }
    }

    /// Incident: intentd#2581 at 6c92d3256 (run 39724275631) had 23 green
    /// checks plus `coverage-all` / `coverage-e2e` skipped, and the snapshot
    /// reported 25/25 passed. Skipped checks are counted on their own.
    fn skipped_incident_signals(required: bool) -> MergeRequirementSignals {
        let mut checks: Vec<RollupCheck> = (1..=23)
            .map(|i| rollup(&format!("job-{i:02}"), CheckState::Success, required))
            .collect();
        checks.insert(5, rollup("coverage-all", CheckState::Skipped, required));
        checks.push(rollup("coverage-e2e", CheckState::Skipped, required));
        MergeRequirementSignals {
            checks,
            checks_known: true,
            ..Default::default()
        }
    }

    #[test]
    fn skipped_checks_are_counted_apart_from_passed() {
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        let req = merge_requirements(
            &p,
            Some(&skipped_incident_signals(false)),
            &[],
            &agg(0, 0),
            Some(0),
        );
        let c = &req.checks;
        assert_eq!(
            (c.total, c.passed, c.skipped, c.failed, c.pending),
            (25, 23, 2, 0, 0)
        );
        assert_eq!(
            c.names_with("skipped"),
            vec!["coverage-all", "coverage-e2e"]
        );
        let wire = serde_json::to_value(c).unwrap();
        assert_eq!(wire["skipped"], 2);
        assert_eq!(wire["passed"], 23);
    }

    #[test]
    fn skipped_required_checks_do_not_block_merge() {
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        let req = merge_requirements(
            &p,
            Some(&skipped_incident_signals(true)),
            &[],
            &agg(0, 0),
            Some(0),
        );
        assert_eq!(req.checks.skipped, 2);
        assert!(req.checks.failing_required.is_empty(), "{:?}", req.checks);
        assert!(req.checks.pending_required.is_empty(), "{:?}", req.checks);
    }

    #[test]
    fn a_real_run_beats_a_skipped_same_name_duplicate() {
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        for order in [
            vec![
                rollup("gate", CheckState::Skipped, true),
                rollup("gate", CheckState::Success, true),
            ],
            vec![
                rollup("gate", CheckState::Success, true),
                rollup("gate", CheckState::Skipped, true),
            ],
        ] {
            let signals = MergeRequirementSignals {
                checks: order,
                checks_known: true,
                ..Default::default()
            };
            let req = merge_requirements(&p, Some(&signals), &[], &agg(0, 0), Some(0));
            assert_eq!(
                (req.checks.total, req.checks.passed, req.checks.skipped),
                (1, 1, 0)
            );
            assert_eq!(req.checks.items[0].status, "passed");
        }
    }

    #[test]
    fn checks_without_a_skipped_count_still_deserialize() {
        let legacy = serde_json::json!({
            "total": 1, "passed": 1, "failed": 0, "pending": 0,
            "items": [{"name": "build", "status": "passed", "required": true}],
            "failingRequired": [], "pendingRequired": [], "requiredKnown": true,
        });
        let checks: MergeRequirementsChecks = serde_json::from_value(legacy).unwrap();
        assert_eq!((checks.passed, checks.skipped), (1, 0));
    }

    #[test]
    fn merge_requirements_full_checklist_names_required_checks() {
        let p = pr(PrState::Open, false, Some(false), Some("blocked"));
        let signals = MergeRequirementSignals {
            merge_state_status: Some("BLOCKED".into()),
            review_decision: Some(ReviewDecision::ReviewRequired),
            checks: vec![
                rollup("build", CheckState::Success, true),
                rollup("test", CheckState::Failure, true),
                rollup("e2e", CheckState::Pending, true),
                rollup("optional-lint", CheckState::Failure, false),
            ],
            checks_head_sha: None,
            checks_known: true,
            head_committed_at: None,
            branch_rules: Some(intent_sourcecontrol::BranchRules {
                required_approving_review_count: Some(2),
                required_conversation_resolution: Some(true),
                required_status_checks: vec!["build".into(), "test".into(), "e2e".into()],
            }),
            is_in_merge_queue: None,
            merge_queue_removal: None,
            merge_queue_entry: None,
        };
        let req = merge_requirements(&p, Some(&signals), &[], &agg(1, 0), Some(3));

        assert_eq!(req.state, "open");
        assert!(!req.is_draft);
        assert!(!req.has_conflicts);
        assert!(!req.is_behind);
        assert_eq!(req.checks.total, 4);
        assert_eq!(
            (req.checks.passed, req.checks.failed, req.checks.pending),
            (1, 2, 1)
        );
        // Only required checks are named; the optional failure is excluded.
        assert_eq!(req.checks.failing_required, vec!["test".to_string()]);
        assert_eq!(req.checks.pending_required, vec!["e2e".to_string()]);
        assert!(req.checks.required_known);
        assert_eq!(req.approvals.decision, "review_required");
        assert_eq!(req.approvals.have, 1);
        assert_eq!(req.approvals.needed, Some(2));
        assert_eq!(req.threads.unresolved, Some(3));
        assert_eq!(req.threads.resolution_required, Some(true));
        assert_eq!(req.merge_state_status.as_deref(), Some("BLOCKED"));
        assert_eq!(
            req.merge_blocked_reason.as_deref(),
            Some("blocked by required checks or reviews")
        );
        assert!(req.rules_known);

        // camelCase wire shape (shared by the MCP result and the monitor).
        let wire = serde_json::to_value(&req).unwrap();
        assert_eq!(wire["isDraft"], serde_json::json!(false));
        assert_eq!(wire["hasConflicts"], serde_json::json!(false));
        assert_eq!(wire["mergeStateStatus"], serde_json::json!("BLOCKED"));
        assert_eq!(
            wire["checks"]["failingRequired"],
            serde_json::json!(["test"])
        );
        assert_eq!(wire["checks"]["requiredKnown"], serde_json::json!(true));
        assert_eq!(wire["approvals"]["needed"], serde_json::json!(2));
        assert_eq!(
            wire["threads"]["resolutionRequired"],
            serde_json::json!(true)
        );
        assert_eq!(wire["rulesKnown"], serde_json::json!(true));
    }

    #[test]
    fn merge_requirements_degrades_without_rules_access() {
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        let signals = MergeRequirementSignals {
            merge_state_status: Some("CLEAN".into()),
            review_decision: Some(ReviewDecision::Approved),
            checks: vec![rollup("build", CheckState::Success, false)],
            checks_head_sha: None,
            checks_known: true,
            head_committed_at: None,
            branch_rules: None,
            is_in_merge_queue: None,
            merge_queue_removal: None,
            merge_queue_entry: None,
        };
        let req = merge_requirements(&p, Some(&signals), &[], &agg(1, 0), Some(0));

        assert!(!req.rules_known);
        assert_eq!(req.approvals.needed, None);
        assert_eq!(req.threads.resolution_required, None);
        assert_eq!(req.approvals.decision, "approved");
        assert!(req.merge_blocked_reason.is_none());
        // Unknown values are omitted from the wire, not sent as null.
        let wire = serde_json::to_value(&req).unwrap();
        assert!(wire["approvals"].get("needed").is_none());
        assert!(wire["threads"].get("resolutionRequired").is_none());
    }

    #[test]
    fn merge_requirements_falls_back_to_rest_runs_without_a_rollup() {
        let p = pr(PrState::Open, false, Some(true), Some("unstable"));
        let runs = vec![
            CheckRun {
                name: "build".into(),
                state: CheckState::Success,
                url: Some("https://ci/1".into()),
                started_at: None,
            },
            CheckRun {
                name: "test".into(),
                state: CheckState::Failure,
                url: None,
                started_at: None,
            },
        ];
        // A probe that failed entirely still yields the snapshot-derived rows.
        let req = merge_requirements(&p, None, &runs, &agg(0, 0), Some(2));
        assert_eq!(req.checks.total, 2);
        assert_eq!((req.checks.passed, req.checks.failed), (1, 1));
        assert!(!req.checks.required_known);
        // Without the rollup no check can be named as required.
        assert!(req.checks.failing_required.is_empty());
        assert!(req.checks.pending_required.is_empty());
        assert_eq!(req.checks.items[0].url.as_deref(), Some("https://ci/1"));
        assert!(!req.rules_known);
        assert_eq!(req.approvals.decision, "none");
        assert_eq!(req.threads.unresolved, Some(2));
        assert!(req.merge_state_status.is_none());

        // A host that reports the signals but no rollup degrades the same way.
        let signals = MergeRequirementSignals {
            merge_state_status: Some("UNSTABLE".into()),
            checks_known: false,
            ..Default::default()
        };
        let req = merge_requirements(&p, Some(&signals), &runs, &agg(0, 0), Some(0));
        assert_eq!(req.checks.total, 2);
        assert!(!req.checks.required_known);
        assert_eq!(req.merge_state_status.as_deref(), Some("UNSTABLE"));
    }

    /// Two same-name twins with equal liveness keys, each of every link kind,
    /// read by the rollup (`detailsUrl`) and by the REST fallback
    /// (`html_url`), in both listing orders and both id orders: the same pair
    /// of runs never reads as a new run, across paths or within one. A real
    /// re-run (new check-run ids on both reads) still does
    /// (intent-hq/intent#9852).
    #[test]
    fn twin_link_kinds_never_read_as_a_rerun_across_read_paths() {
        #[derive(Clone, Copy, Debug)]
        enum Kind {
            ActionsJob,
            CheckRun,
            Vendor,
            Empty,
            Null,
        }
        const KINDS: [Kind; 5] = [
            Kind::ActionsJob,
            Kind::CheckRun,
            Kind::Vendor,
            Kind::Empty,
            Kind::Null,
        ];
        let rollup_url = |kind: Kind, id: u32| match kind {
            Kind::ActionsJob => Some(format!("https://github.com/o/r/actions/runs/9/job/{id}")),
            Kind::CheckRun => Some(format!("https://github.com/o/r/runs/{id}")),
            Kind::Vendor => Some(format!("https://ci.example/build/{id}")),
            Kind::Empty => Some(String::new()),
            Kind::Null => None,
        };
        let rest_url = |_: Kind, id: u32| Some(format!("https://github.com/o/r/runs/{id}"));
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        let link = |urls: Vec<Option<String>>| {
            let signals = MergeRequirementSignals {
                merge_state_status: Some("BLOCKED".into()),
                checks: urls
                    .into_iter()
                    .map(|url| RollupCheck {
                        url,
                        ..rollup("build", CheckState::Failure, true)
                    })
                    .collect(),
                checks_known: true,
                ..Default::default()
            };
            merge_requirements(&p, Some(&signals), &[], &agg(0, 0), Some(0))
                .checks
                .items[0]
                .url
                .clone()
        };
        let read = |path: &dyn Fn(Kind, u32) -> Option<String>,
                    twins: [(Kind, u32); 2],
                    reversed: bool| {
            let mut urls: Vec<_> = twins.iter().map(|&(k, id)| path(k, id)).collect();
            if reversed {
                urls.reverse();
            }
            link(urls)
        };
        for a in KINDS {
            for b in KINDS {
                for (id_a, id_b) in [(100, 200), (200, 100)] {
                    let twins = [(a, id_a), (b, id_b)];
                    let reads: Vec<Option<String>> = [false, true]
                        .into_iter()
                        .flat_map(|reversed| {
                            [
                                read(&rollup_url, twins, reversed),
                                read(&rest_url, twins, reversed),
                            ]
                        })
                        .collect();
                    for before in &reads {
                        for after in &reads {
                            assert!(
                                !is_new_check_run(before.as_deref(), after.as_deref()),
                                "{twins:?}: {before:?} → {after:?}"
                            );
                        }
                    }
                }
            }
        }
        let rerun = read(
            &rest_url,
            [(Kind::CheckRun, 300), (Kind::CheckRun, 400)],
            false,
        );
        for kind in [Kind::ActionsJob, Kind::CheckRun] {
            let first = read(&rollup_url, [(kind, 100), (kind, 200)], false);
            assert!(
                is_new_check_run(first.as_deref(), rerun.as_deref()),
                "{kind:?}"
            );
        }
    }

    /// Twins with equal liveness keys supply the same link in any listing
    /// order, so a reordered rollup never reads as a re-run
    /// (intent-hq/intent#9852).
    #[test]
    fn merge_requirements_twin_link_ignores_listing_order() {
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        let twin = |n: u8| RollupCheck {
            url: Some(format!("https://github.com/o/r/runs/{n}")),
            ..rollup("build", CheckState::Failure, true)
        };
        let link = |checks: Vec<RollupCheck>| {
            let signals = MergeRequirementSignals {
                merge_state_status: Some("BLOCKED".into()),
                checks,
                checks_known: true,
                ..Default::default()
            };
            let req = merge_requirements(&p, Some(&signals), &[], &agg(0, 0), Some(0));
            req.checks.items[0].url.clone()
        };
        assert_eq!(link(vec![twin(1), twin(2)]), link(vec![twin(2), twin(1)]));

        // The rollup lists Actions job links, the REST fallback check-run
        // links: both reads pick the same run.
        let at = |url: &str| RollupCheck {
            url: Some(url.into()),
            ..rollup("build", CheckState::Failure, true)
        };
        let rollup_link = link(vec![
            at("https://github.com/o/r/actions/runs/100/job/200"),
            at("https://github.com/o/r/actions/runs/101/job/100"),
        ]);
        let rest_link = link(vec![
            at("https://github.com/o/r/runs/200"),
            at("https://github.com/o/r/runs/100"),
        ]);
        assert!(!is_new_check_run(
            rollup_link.as_deref(),
            rest_link.as_deref()
        ));

        // An Actions twin beside a CI vendor app's twin: the rollup gives the
        // app's details link, REST its check-run link. Whichever id is
        // larger, the two reads never report a new run.
        for (actions_id, app_id) in [(100, 200), (200, 100)] {
            let rollup_link = link(vec![
                at(&format!(
                    "https://github.com/o/r/actions/runs/9/job/{actions_id}"
                )),
                at("https://app.circleci.com/pipelines/gh/o/r/5/workflows/w/jobs/9"),
            ]);
            let rest_link = link(vec![
                at(&format!("https://github.com/o/r/runs/{actions_id}")),
                at(&format!("https://github.com/o/r/runs/{app_id}")),
            ]);
            assert!(
                !is_new_check_run(rollup_link.as_deref(), rest_link.as_deref()),
                "{rollup_link:?} vs {rest_link:?}"
            );
        }
    }

    /// Regression (intent-hq/intent#5372): a head carrying two runs of the
    /// same workflow — the live `completed/success` run and an earlier
    /// `concurrency`-cancelled duplicate whose gate job reports a genuine
    /// `failure` — reports ONE `passed` entry per check name, whichever
    /// order the host lists the nodes in: the latest-started run is the
    /// live one, so the tally never counts the superseded twin and never
    /// depends on rollup order. Without start times a genuine failure
    /// still wins over a same-name success, an in-flight re-run over any
    /// completed outcome, and a cancelled run over nothing.
    #[test]
    fn merge_requirements_dedupes_same_name_checks_by_live_outcome() {
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        let signals = |checks: Vec<RollupCheck>| MergeRequirementSignals {
            merge_state_status: Some("CLEAN".into()),
            checks,
            checks_known: true,
            ..Default::default()
        };
        // The superseding run started 24 minutes after the duplicate.
        let live = |name: &str, state: CheckState| RollupCheck {
            url: Some(format!("https://ci/live/{name}")),
            started_at: Some("2026-09-18T11:32:04Z".into()),
            ..rollup(name, state, true)
        };
        let dup = |name: &str, state: CheckState| RollupCheck {
            url: Some(format!("https://ci/dup/{name}")),
            started_at: Some("2026-09-18T11:08:02Z".into()),
            ..rollup(name, state, true)
        };

        let cancelled_first = vec![
            dup("CI Gate", CheckState::Failure),
            dup("route", CheckState::Cancelled),
            live("CI Gate", CheckState::Success),
            live("route", CheckState::Success),
        ];
        let cancelled_last = cancelled_first.iter().rev().cloned().collect::<Vec<_>>();
        for order in [cancelled_first, cancelled_last] {
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!(req.checks.total, 2, "{:?}", req.checks.items);
            assert_eq!(
                (req.checks.passed, req.checks.failed, req.checks.pending),
                (2, 0, 0),
                "{:?}",
                req.checks.items
            );
            assert!(req.checks.failing_required.is_empty(), "{:?}", req.checks);
            let gate = req
                .checks
                .items
                .iter()
                .find(|c| c.name == "CI Gate")
                .expect("one CI Gate entry");
            assert_eq!(gate.status, "passed");
            assert!(gate.required);
            assert_eq!(gate.url.as_deref(), Some("https://ci/live/CI Gate"));
        }

        // A later re-run that failed IS the live outcome, whichever side it
        // is listed on — the latest start decides, not the friendlier state.
        let rerun = |name: &str, state: CheckState| RollupCheck {
            started_at: Some("2026-09-18T12:00:00Z".into()),
            ..rollup(name, state, true)
        };
        for order in [
            vec![
                live("test", CheckState::Success),
                rerun("test", CheckState::Failure),
            ],
            vec![
                rerun("test", CheckState::Failure),
                live("test", CheckState::Success),
            ],
        ] {
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!(req.checks.total, 1);
            assert_eq!((req.checks.passed, req.checks.failed), (0, 1));
            assert_eq!(req.checks.failing_required, vec!["test".to_string()]);
        }

        // Without start times (a host that omits them) the state decides: a
        // failure over a success, an in-flight run over any completed twin,
        // and a cancelled run only when it is alone.
        let untimed = |name: &str, state: CheckState| rollup(name, state, true);
        for order in [
            vec![
                untimed("lint", CheckState::Success),
                untimed("lint", CheckState::Failure),
            ],
            vec![
                untimed("lint", CheckState::Failure),
                untimed("lint", CheckState::Success),
            ],
        ] {
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!((req.checks.passed, req.checks.failed), (0, 1));
        }
        let req = merge_requirements(
            &p,
            Some(&signals(vec![
                untimed("e2e", CheckState::Failure),
                untimed("e2e", CheckState::Pending),
                untimed("docs", CheckState::Cancelled),
                untimed("docs", CheckState::Success),
            ])),
            &[],
            &agg(0, 0),
            Some(0),
        );
        assert_eq!(
            (req.checks.passed, req.checks.failed, req.checks.pending),
            (1, 0, 1),
            "{:?}",
            req.checks.items
        );
        assert_eq!(req.checks.pending_required, vec!["e2e".to_string()]);

        // Mixed evidence — two timed runs plus an untimed run under one name
        // — must reduce to the same answer in every one of the six orders:
        // the reduction is a single total order, not a pairwise rule that
        // switches criteria on missing data. The latest timed run wins; an
        // untimed run never outranks a timed one. An in-flight run with no
        // start stamped yet still wins outright.
        let mixed = [
            dup("gate", CheckState::Failure),
            live("gate", CheckState::Success),
            untimed("gate", CheckState::Failure),
        ];
        for perm in PERMUTATIONS_OF_THREE {
            let order: Vec<RollupCheck> = perm.iter().map(|&i| mixed[i].clone()).collect();
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!(req.checks.total, 1, "{perm:?}: {:?}", req.checks.items);
            assert_eq!(
                (req.checks.passed, req.checks.failed),
                (1, 0),
                "{perm:?}: {:?}",
                req.checks.items
            );
            assert_eq!(
                req.checks.items[0].url.as_deref(),
                Some("https://ci/live/gate"),
                "{perm:?}"
            );
        }
        let queued = [
            dup("gate", CheckState::Failure),
            live("gate", CheckState::Success),
            untimed("gate", CheckState::Pending),
        ];
        for perm in PERMUTATIONS_OF_THREE {
            let order: Vec<RollupCheck> = perm.iter().map(|&i| queued[i].clone()).collect();
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!(
                (req.checks.passed, req.checks.failed, req.checks.pending),
                (0, 0, 1),
                "{perm:?}: {:?}",
                req.checks.items
            );
        }

        // The REST check-runs fallback carries `started_at` too, so the
        // older duplicate's genuine failure loses to the newer success there
        // as well, and an untimed cancelled twin never wins.
        let rest = |state: CheckState, started_at: Option<&str>, url: Option<&str>| CheckRun {
            name: "build".into(),
            state,
            url: url.map(String::from),
            started_at: started_at.map(String::from),
        };
        for runs in [
            vec![
                rest(CheckState::Failure, Some("2026-09-18T11:08:02Z"), None),
                rest(
                    CheckState::Success,
                    Some("2026-09-18T11:32:04Z"),
                    Some("https://ci/live/build"),
                ),
            ],
            vec![
                rest(
                    CheckState::Success,
                    Some("2026-09-18T11:32:04Z"),
                    Some("https://ci/live/build"),
                ),
                rest(CheckState::Failure, Some("2026-09-18T11:08:02Z"), None),
            ],
            vec![
                rest(CheckState::Cancelled, None, None),
                rest(CheckState::Success, None, Some("https://ci/live/build")),
            ],
        ] {
            let req = merge_requirements(&p, None, &runs, &agg(0, 0), Some(0));
            assert_eq!(req.checks.total, 1, "{:?}", req.checks.items);
            assert_eq!(
                (req.checks.passed, req.checks.failed),
                (1, 0),
                "{:?}",
                req.checks.items
            );
            assert_eq!(
                req.checks.items[0].url.as_deref(),
                Some("https://ci/live/build")
            );
        }
    }

    /// A legacy commit status posted under a check run's name is independent
    /// evidence, not an older attempt of the run: GitHub requires both to
    /// pass when the shared name is required. Deduping the run's attempts
    /// must never let a timed success hide the status's failure (or vice
    /// versa), in either order; the entry reports the worse of the two.
    #[test]
    fn merge_requirements_keeps_a_same_name_legacy_status_beside_the_live_run() {
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        let signals = |checks: Vec<RollupCheck>| MergeRequirementSignals {
            merge_state_status: Some("CLEAN".into()),
            checks,
            checks_known: true,
            ..Default::default()
        };
        let run = |state: CheckState, started_at: &str| RollupCheck {
            url: Some(format!("https://ci/run/{started_at}")),
            started_at: Some(started_at.into()),
            ..rollup("build", state, true)
        };
        let status = |state: CheckState| RollupCheck {
            kind: RollupCheckKind::StatusContext,
            url: Some("https://ci/status".into()),
            ..rollup("build", state, true)
        };
        let both_orders = |a: RollupCheck, b: RollupCheck| [vec![a.clone(), b.clone()], vec![b, a]];
        let live = "2026-09-18T11:32:04Z";
        let dup = "2026-09-18T11:08:02Z";

        // Timed success + failing status: failed, required, the status's link.
        for order in both_orders(run(CheckState::Success, live), status(CheckState::Failure)) {
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!(req.checks.total, 1, "{:?}", req.checks.items);
            assert_eq!(
                (req.checks.passed, req.checks.failed, req.checks.pending),
                (0, 1, 0),
                "{:?}",
                req.checks.items
            );
            assert_eq!(req.checks.failing_required, vec!["build".to_string()]);
            assert_eq!(
                req.checks.items[0].url.as_deref(),
                Some("https://ci/status")
            );
        }
        // Failing run + passing status is just as blocked, with the run's link.
        for order in both_orders(run(CheckState::Failure, live), status(CheckState::Success)) {
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!((req.checks.passed, req.checks.failed), (0, 1));
            assert_eq!(req.checks.failing_required, vec!["build".to_string()]);
            assert_eq!(
                req.checks.items[0].url.as_deref(),
                Some("https://ci/run/2026-09-18T11:32:04Z")
            );
        }
        // A status still pending holds the name pending; an in-flight run
        // beside a failed status is still a failure.
        for order in both_orders(run(CheckState::Success, live), status(CheckState::Pending)) {
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!((req.checks.passed, req.checks.pending), (0, 1));
            assert_eq!(req.checks.pending_required, vec!["build".to_string()]);
        }
        for order in both_orders(run(CheckState::Pending, live), status(CheckState::Failure)) {
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!((req.checks.failed, req.checks.pending), (1, 0));
        }
        // Both green: one passed entry, the run's link.
        for order in both_orders(run(CheckState::Success, live), status(CheckState::Success)) {
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!(req.checks.total, 1);
            assert_eq!((req.checks.passed, req.checks.failed), (1, 0));
            assert_eq!(
                req.checks.items[0].url.as_deref(),
                Some("https://ci/run/2026-09-18T11:32:04Z")
            );
        }
        // A green status never covers for a check run that only ever got
        // cancelled: the run is still the name's live run, and it failed.
        for order in both_orders(
            run(CheckState::Cancelled, live),
            status(CheckState::Success),
        ) {
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!(
                (req.checks.total, req.checks.passed, req.checks.failed),
                (1, 0, 1),
                "{:?}",
                req.checks.items
            );
            assert_eq!(req.checks.failing_required, vec!["build".to_string()]);
        }
        // The cancelled duplicate still collapses onto the live run when a
        // status shares the name, and the status's failure still counts.
        let triple = [
            run(CheckState::Failure, dup),
            run(CheckState::Success, live),
            status(CheckState::Success),
        ];
        let blocked = [
            run(CheckState::Failure, dup),
            run(CheckState::Success, live),
            status(CheckState::Failure),
        ];
        for perm in PERMUTATIONS_OF_THREE {
            let order: Vec<RollupCheck> = perm.iter().map(|&i| triple[i].clone()).collect();
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!(
                (req.checks.total, req.checks.passed, req.checks.failed),
                (1, 1, 0),
                "{perm:?}: {:?}",
                req.checks.items
            );
            let order: Vec<RollupCheck> = perm.iter().map(|&i| blocked[i].clone()).collect();
            let req = merge_requirements(&p, Some(&signals(order)), &[], &agg(0, 0), Some(0));
            assert_eq!(
                (req.checks.total, req.checks.passed, req.checks.failed),
                (1, 0, 1),
                "{perm:?}: {:?}",
                req.checks.items
            );
            assert_eq!(req.checks.failing_required, vec!["build".to_string()]);
        }
    }

    /// Every ordering of three rollup nodes, as index triples.
    const PERMUTATIONS_OF_THREE: [[usize; 3]; 6] = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];

    #[test]
    fn merge_requirements_reports_draft_and_conflicts() {
        let draft = pr(PrState::Open, true, Some(true), Some("clean"));
        let signals = MergeRequirementSignals {
            merge_state_status: Some("DRAFT".into()),
            ..Default::default()
        };
        let req = merge_requirements(&draft, Some(&signals), &[], &agg(0, 0), Some(0));
        assert_eq!(req.state, "draft");
        assert!(req.is_draft);
        assert_eq!(
            req.merge_blocked_reason.as_deref(),
            Some("draft PRs cannot be merged")
        );

        let dirty = pr(PrState::Open, false, Some(false), Some("dirty"));
        let req = merge_requirements(&dirty, None, &[], &agg(0, 0), Some(0));
        assert!(req.has_conflicts);
        assert_eq!(req.merge_blocked_reason.as_deref(), Some("merge conflicts"));

        // The GraphQL status alone is enough to report conflicts / behind when
        // REST `mergeable_state` is still computing.
        let unknown = pr(PrState::Open, false, None, Some("unknown"));
        let signals = MergeRequirementSignals {
            merge_state_status: Some("BEHIND".into()),
            ..Default::default()
        };
        let req = merge_requirements(&unknown, Some(&signals), &[], &agg(0, 0), Some(0));
        assert!(req.is_behind);
        assert!(!req.has_conflicts);
    }

    #[test]
    fn merge_requirements_reports_merge_queue_presence_only_when_queued() {
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        let queued = MergeRequirementSignals {
            merge_state_status: Some("CLEAN".into()),
            is_in_merge_queue: Some(true),
            ..Default::default()
        };
        let req = merge_requirements(&p, Some(&queued), &[], &agg(0, 0), Some(0));
        assert_eq!(req.is_in_merge_queue, Some(true));
        let wire = serde_json::to_value(&req).unwrap();
        assert_eq!(wire["isInMergeQueue"], serde_json::json!(true));

        // Not queued, host does not report it, or no probe at all: the key
        // is omitted from the wire, never null.
        for signals in [
            Some(MergeRequirementSignals {
                is_in_merge_queue: Some(false),
                ..Default::default()
            }),
            Some(MergeRequirementSignals::default()),
            None,
        ] {
            let req = merge_requirements(&p, signals.as_ref(), &[], &agg(0, 0), Some(0));
            assert_eq!(req.is_in_merge_queue, None);
            let wire = serde_json::to_value(&req).unwrap();
            assert!(wire.get("isInMergeQueue").is_none());
        }
    }

    /// The probe's removal event maps onto the wire as `mergeQueueEjection`
    /// — raw reason value preserved (a `merged` removal is excluded; see
    /// below) — and the key is omitted when the host
    /// reports no event.
    #[test]
    fn merge_requirements_carries_merge_queue_ejection_raw_on_the_wire() {
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        let signals = MergeRequirementSignals {
            merge_queue_removal: Some(intent_sourcecontrol::MergeQueueRemoval {
                at: "2026-01-02T03:04:05Z".into(),
                reason: Some("failed_checks".into()),
            }),
            ..Default::default()
        };
        let req = merge_requirements(&p, Some(&signals), &[], &agg(0, 0), Some(0));
        let wire = serde_json::to_value(&req).unwrap();
        assert_eq!(
            wire["mergeQueueEjection"],
            serde_json::json!({ "at": "2026-01-02T03:04:05Z", "reason": "failed_checks" })
        );

        // No event, or no probe at all: the key is omitted, never null.
        for signals in [Some(MergeRequirementSignals::default()), None] {
            let req = merge_requirements(&p, signals.as_ref(), &[], &agg(0, 0), Some(0));
            assert_eq!(req.merge_queue_ejection, None);
            let wire = serde_json::to_value(&req).unwrap();
            assert!(wire.get("mergeQueueEjection").is_none());
        }

        // A reason-less event omits `reason` inside the block.
        let no_reason = MergeRequirementSignals {
            merge_queue_removal: Some(intent_sourcecontrol::MergeQueueRemoval {
                at: "2026-01-02T03:04:05Z".into(),
                reason: None,
            }),
            ..Default::default()
        };
        let req = merge_requirements(&p, Some(&no_reason), &[], &agg(0, 0), Some(0));
        let wire = serde_json::to_value(&req).unwrap();
        assert_eq!(
            wire["mergeQueueEjection"],
            serde_json::json!({ "at": "2026-01-02T03:04:05Z" })
        );
    }

    /// Regression: GitHub also records a `RemovedFromMergeQueueEvent` (reason
    /// `merged`) when the queue lands the PR. That is not an ejection, so the
    /// checklist omits `mergeQueueEjection` — cloudlands-fe#3524's merge was
    /// surfaced as an ejection and stalled a watcher.
    #[test]
    fn merge_requirements_omits_merge_queue_ejection_for_merged_removal() {
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        for reason in ["merged", "MERGED", "Merged"] {
            let signals = MergeRequirementSignals {
                merge_queue_removal: Some(intent_sourcecontrol::MergeQueueRemoval {
                    at: "2026-10-19T17:57:04Z".into(),
                    reason: Some(reason.into()),
                }),
                ..Default::default()
            };
            let req = merge_requirements(&p, Some(&signals), &[], &agg(0, 0), Some(0));
            assert_eq!(req.merge_queue_ejection, None, "reason {reason}");
            let wire = serde_json::to_value(&req).unwrap();
            assert!(wire.get("mergeQueueEjection").is_none(), "reason {reason}");
        }

        // A real ejection on the same PR shape is still reported.
        let ejected = MergeRequirementSignals {
            merge_queue_removal: Some(intent_sourcecontrol::MergeQueueRemoval {
                at: "2026-10-19T17:57:04Z".into(),
                reason: Some("failed_checks".into()),
            }),
            ..Default::default()
        };
        let req = merge_requirements(&p, Some(&ejected), &[], &agg(0, 0), Some(0));
        assert_eq!(
            req.merge_queue_ejection,
            Some(MergeQueueEjection {
                at: "2026-10-19T17:57:04Z".into(),
                reason: Some("failed_checks".into()),
            })
        );

        // A merged PR never reports an ejection, whatever reason string the
        // host used for its latest removal (or none at all).
        let merged = pr(PrState::Merged, false, Some(true), Some("clean"));
        for reason in [
            Some("failed_checks"),
            Some("The pull request was merged"),
            None,
        ] {
            let signals = MergeRequirementSignals {
                merge_queue_removal: Some(intent_sourcecontrol::MergeQueueRemoval {
                    at: "2026-10-19T17:57:04Z".into(),
                    reason: reason.map(String::from),
                }),
                ..Default::default()
            };
            let req = merge_requirements(&merged, Some(&signals), &[], &agg(0, 0), Some(0));
            assert_eq!(req.merge_queue_ejection, None, "reason {reason:?}");
        }
    }

    #[test]
    fn merge_requirements_leaves_unknown_mergeability_unresolved() {
        let p = pr(PrState::Open, false, None, Some("unknown"));
        let req = merge_requirements(&p, None, &[], &agg(0, 0), Some(0));
        assert_eq!(req.mergeable, None);
        assert!(!req.has_conflicts);
        assert!(!req.is_behind);
        // Still-computing mergeability is not a blocked reason.
        assert!(req.merge_blocked_reason.is_none());
        let wire = serde_json::to_value(&req).unwrap();
        assert!(wire.get("mergeable").is_none());
        assert!(wire.get("mergeBlockedReason").is_none());
    }

    #[test]
    fn unknown_unresolved_thread_count_is_omitted_on_the_wire() {
        let p = pr(PrState::Open, false, Some(true), Some("clean"));
        let req = merge_requirements(&p, None, &[], &agg(0, 0), None);
        assert_eq!(req.threads.unresolved, None);
        let wire = serde_json::to_value(&req).unwrap();
        // Presence-detected: the key is omitted, never `null`.
        assert!(wire["threads"].get("unresolved").is_none());
        assert!(wire["threads"].get("resolutionRequired").is_none());
        let back: MergeRequirements = serde_json::from_value(wire).unwrap();
        assert_eq!(back, req);

        // A known count still serializes as before, and a pre-existing
        // persisted snapshot without the key deserializes as unknown.
        let known = merge_requirements(&p, None, &[], &agg(0, 0), Some(2));
        let wire = serde_json::to_value(&known).unwrap();
        assert_eq!(wire["threads"]["unresolved"], 2);
        let present: MergeRequirementsThreads = serde_json::from_value(serde_json::json!({
            "unresolved": 2,
            "resolutionRequired": true
        }))
        .unwrap();
        assert_eq!(present.unresolved, Some(2));
        assert_eq!(present.resolution_required, Some(true));
        let back: MergeRequirements = serde_json::from_value(wire).unwrap();
        assert_eq!(back.threads.unresolved, Some(2));
        let legacy: MergeRequirementsThreads =
            serde_json::from_value(serde_json::json!({ "resolutionRequired": true })).unwrap();
        assert_eq!(legacy.unresolved, None);
        assert_eq!(legacy.resolution_required, Some(true));
    }

    #[test]
    fn validates_merge_method_with_default() {
        assert_eq!(validate_merge_method(None).unwrap(), MergeMethod::Merge);
        assert_eq!(
            validate_merge_method(Some("squash")).unwrap(),
            MergeMethod::Squash
        );
        assert_eq!(
            validate_merge_method(Some("rebase")).unwrap(),
            MergeMethod::Rebase
        );
        assert!(validate_merge_method(Some("bad")).is_err());
    }

    // ── checksNotStarted (intentd#2531) ─────────────────────────────────

    const STALL_HEAD: &str = "8c0e5137c0000000000000000000000000000000";

    fn stall_now() -> OffsetDateTime {
        parse_iso("2026-10-21T04:00:00Z").unwrap()
    }

    /// The checklist and evidence of the intentd#2531 head: open, no
    /// conflicts, zero check runs on a base branch that requires checks.
    fn stall_inputs(
        committed_at: &str,
        checks: Vec<RollupCheck>,
    ) -> (MergeRequirements, ChecksStartEvidence) {
        let mut p = pr(PrState::Open, false, Some(true), Some("blocked"));
        p.head_sha = Some(STALL_HEAD.into());
        let signals = MergeRequirementSignals {
            checks,
            checks_known: true,
            checks_head_sha: Some(STALL_HEAD.into()),
            head_committed_at: Some(committed_at.into()),
            branch_rules: Some(intent_sourcecontrol::BranchRules {
                required_status_checks: vec!["build".into()],
                ..Default::default()
            }),
            ..Default::default()
        };
        let req = merge_requirements(&p, Some(&signals), &[], &agg(0, 0), Some(0));
        (req, ChecksStartEvidence::from_signals(&p, Some(&signals)))
    }

    #[test]
    fn checks_not_started_flags_a_zero_run_head_past_the_threshold() {
        let (req, evidence) = stall_inputs("2026-10-20T23:12:00Z", vec![]);
        // `merge_requirements` itself never derives it: it is clock-bound.
        assert_eq!(req.checks_not_started, None);
        assert_eq!(
            checks_not_started(&req, true, &evidence, stall_now()),
            Some(ChecksNotStarted {
                head_sha: STALL_HEAD.into(),
                head_committed_at: "2026-10-20T23:12:00Z".into(),
                threshold_minutes: 15,
            })
        );
    }

    #[test]
    fn checks_not_started_never_flags_a_head_with_runs() {
        for state in [
            CheckState::Pending,
            CheckState::Success,
            CheckState::Failure,
        ] {
            let (req, evidence) =
                stall_inputs("2026-10-20T23:12:00Z", vec![rollup("build", state, true)]);
            assert_eq!(
                checks_not_started(&req, true, &evidence, stall_now()),
                None,
                "{state:?}"
            );
        }
    }

    #[test]
    fn checks_not_started_waits_out_the_threshold_on_a_fresh_head() {
        let (req, evidence) = stall_inputs("2026-10-21T03:50:00Z", vec![]);
        // Ten minutes after the push: inside the threshold, not flagged.
        assert_eq!(checks_not_started(&req, true, &evidence, stall_now()), None);
        // One second short of fifteen minutes: still not flagged.
        let almost = parse_iso("2026-10-21T04:04:59Z").unwrap();
        assert_eq!(checks_not_started(&req, true, &evidence, almost), None);
        // The same cached read at the threshold: flagged.
        let at = parse_iso("2026-10-21T04:05:00Z").unwrap();
        assert!(checks_not_started(&req, true, &evidence, at).is_some());
    }

    #[test]
    fn checks_not_started_never_guesses_from_unknown_or_excusing_inputs() {
        let (base, evidence) = stall_inputs("2026-10-20T23:12:00Z", vec![]);
        let flag = |req: &MergeRequirements, observed: bool, ev: &ChecksStartEvidence| {
            checks_not_started(req, observed, ev, stall_now())
        };
        assert!(flag(&base, true, &evidence).is_some(), "control");

        // Checks unobserved (degraded read): unknown, not zero.
        assert_eq!(flag(&base, false, &evidence), None);
        // Conflicts: GitHub starts no pull_request workflow on such a head.
        let mut conflicted = base.clone();
        conflicted.has_conflicts = true;
        assert_eq!(flag(&conflicted, true, &evidence), None);
        // Merged / closed PRs need no CI.
        for state in ["merged", "closed"] {
            let mut done = base.clone();
            done.state = state.into();
            assert_eq!(flag(&done, true, &evidence), None, "{state}");
        }
        // Drafts: workflows may only trigger on `ready_for_review`.
        let mut draft = base.clone();
        draft.state = "draft".into();
        assert_eq!(flag(&draft, true, &evidence), None);
        // No required checks on the base (or unreadable rules): a repo
        // without required CI never flags.
        let no_ci = ChecksStartEvidence {
            checks_required: false,
            ..evidence.clone()
        };
        assert_eq!(flag(&base, true, &no_ci), None);
        // No commit time (GitLab, REST-only) or an unparsable one.
        for committed in [None, Some("not a date".to_string())] {
            let ev = ChecksStartEvidence {
                head_committed_at: committed,
                ..evidence.clone()
            };
            assert_eq!(flag(&base, true, &ev), None);
        }
        // No head identity.
        let headless = ChecksStartEvidence {
            head_sha: None,
            ..evidence.clone()
        };
        assert_eq!(flag(&base, true, &headless), None);
    }

    #[test]
    fn checks_not_started_requires_known_conflict_free_mergeability() {
        let (base, evidence) = stall_inputs("2026-10-20T23:12:00Z", vec![]);
        let flag = |req: &MergeRequirements| checks_not_started(req, true, &evidence, stall_now());
        assert!(flag(&base).is_some(), "control: mergeable, BLOCKED-free");
        // GitHub recomputing: no verdict yet, or an UNKNOWN merge state.
        let mut recomputing = base.clone();
        recomputing.mergeable = None;
        assert_eq!(flag(&recomputing), None);
        let mut unknown_state = base.clone();
        unknown_state.merge_state_status = Some("UNKNOWN".into());
        assert_eq!(flag(&unknown_state), None);
        // Contradictory inputs never read as conflict-free.
        let mut not_mergeable = base.clone();
        not_mergeable.mergeable = Some(false);
        assert_eq!(flag(&not_mergeable), None);
        let mut dirty_but_mergeable = base.clone();
        dirty_but_mergeable.merge_state_status = Some("DIRTY".into());
        assert_eq!(flag(&dirty_but_mergeable), None);
        // A known BLOCKED (waiting on the missing required checks) is the
        // intentd#2531 shape and still flags.
        let mut blocked = base.clone();
        blocked.merge_state_status = Some("BLOCKED".into());
        assert!(flag(&blocked).is_some());
    }

    #[test]
    fn checks_start_evidence_requires_the_probe_head_to_match_the_pr() {
        let mut p = pr(PrState::Open, false, Some(true), None);
        p.head_sha = Some(STALL_HEAD.into());
        let signals =
            |probe_head: Option<&str>, rules: Option<Vec<&str>>| MergeRequirementSignals {
                checks_head_sha: probe_head.map(String::from),
                head_committed_at: Some("2026-10-20T23:12:00Z".into()),
                branch_rules: rules.map(|names| intent_sourcecontrol::BranchRules {
                    required_status_checks: names.into_iter().map(String::from).collect(),
                    ..Default::default()
                }),
                ..Default::default()
            };
        let matching = ChecksStartEvidence::from_signals(
            &p,
            Some(&signals(Some(STALL_HEAD), Some(vec!["build"]))),
        );
        assert_eq!(matching.head_sha.as_deref(), Some(STALL_HEAD));
        assert_eq!(
            matching.head_committed_at.as_deref(),
            Some("2026-10-20T23:12:00Z")
        );
        assert!(matching.checks_required);
        // A probe that observed another head lends no commit time.
        for probe in [Some("ffffffff"), None] {
            let other =
                ChecksStartEvidence::from_signals(&p, Some(&signals(probe, Some(vec!["build"]))));
            assert_eq!(
                (other.head_sha, other.head_committed_at),
                (None, None),
                "{probe:?}"
            );
        }
        // Rules without required checks, unreadable rules, or no probe.
        assert!(
            !ChecksStartEvidence::from_signals(&p, Some(&signals(Some(STALL_HEAD), Some(vec![]))))
                .checks_required
        );
        assert!(
            !ChecksStartEvidence::from_signals(&p, Some(&signals(Some(STALL_HEAD), None)))
                .checks_required
        );
        assert_eq!(
            ChecksStartEvidence::from_signals(&p, None),
            ChecksStartEvidence::default()
        );
    }

    #[test]
    fn checks_not_started_is_presence_detected_on_the_wire() {
        let (mut req, evidence) = stall_inputs("2026-10-20T23:12:00Z", vec![]);
        let wire = serde_json::to_value(&req).unwrap();
        assert!(
            wire.get("checksNotStarted").is_none(),
            "omitted, never null"
        );
        req.checks_not_started = checks_not_started(&req, true, &evidence, stall_now());
        let wire = serde_json::to_value(&req).unwrap();
        assert_eq!(
            wire["checksNotStarted"],
            serde_json::json!({
                "headSha": STALL_HEAD,
                "headCommittedAt": "2026-10-20T23:12:00Z",
                "thresholdMinutes": 15,
            })
        );
        // A checklist persisted before the field existed still parses.
        let mut old = wire;
        old.as_object_mut().unwrap().remove("checksNotStarted");
        let parsed: MergeRequirements = serde_json::from_value(old).unwrap();
        assert_eq!(parsed.checks_not_started, None);
    }
}
