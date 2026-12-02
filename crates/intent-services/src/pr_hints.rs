//! Compact PR state hints for agents: why an open PR cannot merge yet, and
//! whether a local checkout holds commits its PR head lacks (a fix that is
//! committed but not pushed). Both read facts the daemon already holds — a
//! monitor's persisted checklist, the saved PR fields, local refs — and
//! never call the forge or fetch.

use std::path::{Path, PathBuf};

use intent_core::{GitRemoteUrl, PullRequestInfo, RepoRef, Workspace, WorkspaceGitRoot};

use crate::pr_monitor::PrMonitorSnapshot;

#[cfg(test)]
pub(crate) mod tests;

/// A reason an open PR cannot merge yet, as the snapshot names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrBlockReason {
    Conflicts,
    Behind,
    ChecksFailing,
    ChecksPending,
    ChangesRequested,
    ReviewRequired,
    UnresolvedThreads,
}

impl PrBlockReason {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Conflicts => "conflicts",
            Self::Behind => "behind",
            Self::ChecksFailing => "checks failing",
            Self::ChecksPending => "checks pending",
            Self::ChangesRequested => "changes requested",
            Self::ReviewRequired => "review required",
            Self::UnresolvedThreads => "unresolved threads",
        }
    }
}

/// The snapshot `prs` group an open PR lands in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PrGroup {
    Draft,
    Blocked,
    Mergeable,
    Unknown,
}

/// Why a monitored PR cannot merge, from its persisted checklist. Facts
/// GitHub resets while it recomputes mergeability keep their last known
/// value, as the monitor's own diff does.
pub(crate) fn monitor_block_reasons(s: &PrMonitorSnapshot) -> Vec<PrBlockReason> {
    let r = &s.requirements;
    let merge_state = s.merge_state_status_known();
    let mut out = Vec::new();
    if s.has_conflicts_known() || merge_state == Some("DIRTY") {
        out.push(PrBlockReason::Conflicts);
    }
    // The forge reports no update verdict under BLOCKED, so a carried one
    // stands only while mergeability is recomputing.
    let update_required = if s.merge_recomputing() {
        s.branch_update_required_known()
    } else {
        r.branch_update_required
    };
    if r.is_behind || update_required == Some(true) || merge_state == Some("BEHIND") {
        out.push(PrBlockReason::Behind);
    }
    if !r.checks.failing_required.is_empty() {
        out.push(PrBlockReason::ChecksFailing);
    }
    if !r.checks.pending_required.is_empty() {
        out.push(PrBlockReason::ChecksPending);
    }
    let approvals_missing = r
        .approvals
        .needed
        .is_some_and(|needed| r.approvals.have < i64::from(needed));
    match r.approvals.decision.as_str() {
        "changes_requested" => out.push(PrBlockReason::ChangesRequested),
        "review_required" => out.push(PrBlockReason::ReviewRequired),
        "none" if approvals_missing => out.push(PrBlockReason::ReviewRequired),
        _ => {}
    }
    if r.threads.resolution_required == Some(true)
        && s.unresolved_threads_known().is_some_and(|n| n > 0)
    {
        out.push(PrBlockReason::UnresolvedThreads);
    }
    out
}

/// The group of a monitored PR, or `None` once it is merged or closed.
pub(crate) fn monitor_group(s: &PrMonitorSnapshot) -> Option<PrGroup> {
    let r = &s.requirements;
    if matches!(r.state.as_str(), "merged" | "closed") {
        return None;
    }
    if r.is_draft || r.state == "draft" {
        return Some(PrGroup::Draft);
    }
    let blocked_state = matches!(
        s.merge_state_status_known(),
        Some("BLOCKED" | "BEHIND" | "DIRTY")
    );
    let mergeable = s.mergeable_known();
    Some(
        if blocked_state || mergeable == Some(false) || !monitor_block_reasons(s).is_empty() {
            PrGroup::Blocked
        } else if mergeable == Some(true) {
            PrGroup::Mergeable
        } else {
            PrGroup::Unknown
        },
    )
}

/// Why a saved PR cannot merge, from its REST `mergeableState` alone: only
/// `dirty` and `behind` name a reason (`blocked` conflates checks, reviews
/// and other rules).
pub(crate) fn info_block_reasons(pr: &PullRequestInfo) -> Vec<PrBlockReason> {
    match pr.mergeable_state.as_deref() {
        Some("dirty") => vec![PrBlockReason::Conflicts],
        Some("behind") => vec![PrBlockReason::Behind],
        _ => Vec::new(),
    }
}

/// A local branch that holds commits its PR head lacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LocalBranchLead {
    /// Local commits not reachable from the PR head.
    pub(crate) ahead: u64,
    /// The PR head also has commits the local branch lacks (a local
    /// rebase or amend): pushing needs a force push.
    pub(crate) diverged: bool,
}

/// `label` with its reasons and local lead appended in parentheses, e.g.
/// `o/r#1 (conflicts, 2 unpushed)`; `label` unchanged when there is none.
pub(crate) fn annotate(
    label: String,
    reasons: &[PrBlockReason],
    lead: Option<LocalBranchLead>,
) -> String {
    let mut items: Vec<String> = reasons.iter().map(|r| r.label().to_string()).collect();
    if let Some(lead) = lead {
        items.push(format!("{} unpushed", lead.ahead));
        if lead.diverged {
            items.push("diverged".to_string());
        }
    }
    if items.is_empty() {
        label
    } else {
        format!("{label} ({})", items.join(", "))
    }
}

/// How the local `branch` in the repository at `path` relates to the PR
/// head `head_sha`: `Some` only when the branch has commits the head lacks
/// and its remote-tracking ref does not already contain them.
/// Local refs and objects only — no fetch. Every unknown reads as no hint:
/// no repository, no such branch, a malformed SHA or branch name, or a head
/// commit that is not in the local object store.
pub(crate) fn local_branch_lead(
    path: &Path,
    branch: &str,
    head_sha: &str,
) -> Option<LocalBranchLead> {
    if branch.is_empty() {
        return None;
    }
    let head = git2::Oid::from_str(head_sha).ok()?;
    let repo = git2::Repository::open(path).ok()?;
    let local = repo
        .find_reference(&format!("refs/heads/{branch}"))
        .ok()?
        .target()?;
    if local == head || pushed(&repo, branch, local) {
        return None;
    }
    repo.find_commit(head).ok()?;
    let (ahead, behind) = repo.graph_ahead_behind(local, head).ok()?;
    (ahead > 0).then(|| LocalBranchLead {
        ahead: u64::try_from(ahead).unwrap_or(u64::MAX),
        diverged: behind > 0,
    })
}

/// Whether the remote-tracking ref of `branch` (its configured upstream, or
/// `origin/<branch>` only when it has none) already contains the local tip
/// `local`: the saved PR
/// head lags a push until the next forge read, so this keeps a just-pushed
/// branch from reading as unpushed.
fn pushed(repo: &git2::Repository, branch: &str, local: git2::Oid) -> bool {
    let upstream = repo
        .find_branch(branch, git2::BranchType::Local)
        .ok()
        .and_then(|b| b.upstream().ok())
        .and_then(|u| u.get().target());
    let tracking = upstream.or_else(|| {
        repo.find_reference(&format!("refs/remotes/origin/{branch}"))
            .ok()
            .and_then(|r| r.target())
    });
    tracking.is_some_and(|remote| {
        remote == local || repo.graph_descendant_of(remote, local).unwrap_or(false)
    })
}

/// The workspace's local checkouts by repository: its worktree under the
/// workspace repository, each registered git root under its own, and — on
/// demand ([`Self::add_submodules_for`]) — the initialized submodules of
/// those checkouts under their own `origin` repository.
#[derive(Debug, Clone, Default)]
pub(crate) struct LocalCheckouts(Vec<(RepoRef, PathBuf)>);

impl LocalCheckouts {
    pub(crate) fn new(workspace: Option<&Workspace>, roots: &[WorkspaceGitRoot]) -> Self {
        let primary = workspace.and_then(|ws| Some((ws.repo()?, ws.worktree_path.clone()?)));
        let roots = roots
            .iter()
            .filter_map(|root| Some((root.repo()?, root.path.clone())));
        Self::from_paths(
            primary
                .into_iter()
                .chain(roots)
                .map(|(repo, path)| (repo, PathBuf::from(path)))
                .collect(),
        )
    }

    pub(crate) fn from_paths(paths: Vec<(RepoRef, PathBuf)>) -> Self {
        let mut checkouts = Self::default();
        for (repo, path) in paths {
            checkouts.push(repo, &path);
        }
        checkouts
    }

    /// Add `path` unless a checkout already has it (trailing separators
    /// ignored).
    fn push(&mut self, repo: RepoRef, path: &Path) {
        let path: PathBuf = path.components().collect();
        if !self.0.iter().any(|(_, p)| *p == path) {
            self.0.push((repo, path));
        }
    }

    fn covers(&self, repo: &RepoRef) -> bool {
        self.0.iter().any(|(r, _)| r == repo)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// When some repository in `needed` has no checkout, add the initialized
    /// submodules of every current checkout (one level), each under the
    /// repository its own `origin` remote names — how a registered root's
    /// identity is detected. Uninitialized submodules, unreadable
    /// repositories and unparseable remotes are skipped. Blocking (local Git
    /// reads): call from a blocking context.
    pub(crate) fn add_submodules_for<'a>(&mut self, needed: impl IntoIterator<Item = &'a RepoRef>) {
        if needed.into_iter().all(|repo| self.covers(repo)) {
            return;
        }
        let parents: Vec<PathBuf> = self.0.iter().map(|(_, p)| p.clone()).collect();
        for parent in parents {
            let Ok(repo) = git2::Repository::open(&parent) else {
                continue;
            };
            let Ok(submodules) = repo.submodules() else {
                continue;
            };
            for submodule in submodules {
                let Ok(sub) = submodule.open() else {
                    continue;
                };
                if let (Some(path), Some(repo)) = (sub.workdir(), origin_repo(&sub)) {
                    self.push(repo, path);
                }
            }
        }
    }

    /// The first checkout of `repo` whose `branch` leads the PR head. Blocking
    /// (local Git reads): call from a blocking context.
    pub(crate) fn lead(
        &self,
        repo: &RepoRef,
        branch: &str,
        head_sha: &str,
    ) -> Option<LocalBranchLead> {
        self.0
            .iter()
            .filter(|(r, _)| r == repo)
            .find_map(|(_, path)| local_branch_lead(path, branch, head_sha))
    }
}

/// The repository `repo`'s `origin` remote names.
fn origin_repo(repo: &git2::Repository) -> Option<RepoRef> {
    let remote = repo.find_remote("origin").ok()?;
    GitRemoteUrl::parse(remote.url().ok()?)?.repo_slug()
}
