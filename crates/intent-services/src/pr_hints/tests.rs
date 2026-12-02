use std::path::Path;

use git2::{Oid, Repository, Signature};
use intent_core::{PullRequestInfo, PullRequestStatus};

use intent_core::RepoRef;

use super::{
    annotate, info_block_reasons, local_branch_lead, monitor_block_reasons, monitor_group,
    LocalBranchLead, LocalCheckouts, PrBlockReason, PrGroup,
};
use crate::pr_monitor::PrMonitorSnapshot;

/// Every blocker cleared: an open, conflict-free, approved PR with green
/// required checks and no unresolved threads.
fn ready() -> PrMonitorSnapshot {
    let mut s = crate::v1_goldens::pr_snapshot("open");
    let r = &mut s.requirements;
    r.checks.pending_required.clear();
    r.approvals.decision = "approved".into();
    r.approvals.have = 1;
    r.threads.unresolved = Some(0);
    r.branch_update_required = Some(false);
    r.merge_state_status = Some("CLEAN".into());
    s
}

fn labels(s: &PrMonitorSnapshot) -> Vec<&'static str> {
    monitor_block_reasons(s)
        .into_iter()
        .map(PrBlockReason::label)
        .collect()
}

#[test]
fn ready_snapshot_has_no_reason_and_reads_mergeable() {
    let s = ready();
    assert!(labels(&s).is_empty());
    assert_eq!(monitor_group(&s), Some(PrGroup::Mergeable));
}

#[test]
fn conflicts_read_as_conflicts_and_blocked() {
    let mut s = ready();
    s.requirements.has_conflicts = true;
    s.requirements.mergeable = Some(false);
    s.requirements.merge_state_status = Some("DIRTY".into());
    assert_eq!(labels(&s), ["conflicts"]);
    assert_eq!(monitor_group(&s), Some(PrGroup::Blocked));
}

#[test]
fn conflicts_stay_known_while_github_recomputes() {
    let mut s = ready();
    s.requirements.mergeable = None;
    s.requirements.merge_state_status = Some("UNKNOWN".into());
    s.has_conflicts_last_known = true;
    s.mergeable_last_known = Some(false);
    assert_eq!(labels(&s), ["conflicts"]);
    assert_eq!(monitor_group(&s), Some(PrGroup::Blocked));
}

#[test]
fn required_update_reads_behind() {
    let mut s = ready();
    s.requirements.branch_update_required = Some(true);
    s.requirements.merge_state_status = Some("BEHIND".into());
    assert_eq!(labels(&s), ["behind"]);
}

#[test]
fn a_remembered_update_requirement_reads_behind_only_while_recomputing() {
    // Updated, then blocked by reviews: the forge reports no update verdict
    // under BLOCKED, and the carried `Some(true)` is stale.
    let mut s = ready();
    s.requirements.merge_state_status = Some("BLOCKED".into());
    s.requirements.branch_update_required = None;
    s.branch_update_required_last_known = Some(true);
    assert!(labels(&s).is_empty());
    // While GitHub recomputes, the last known verdict still stands.
    s.requirements.mergeable = None;
    s.requirements.merge_state_status = Some("UNKNOWN".into());
    s.merge_state_status_last_known = None;
    assert_eq!(labels(&s), ["behind"]);
}

#[test]
fn failing_and_pending_required_checks_are_named_apart() {
    let mut s = ready();
    s.requirements.checks.failing_required = vec!["lint".into()];
    assert_eq!(labels(&s), ["checks failing"]);
    s.requirements.checks.failing_required.clear();
    s.requirements.checks.pending_required = vec!["build".into()];
    assert_eq!(labels(&s), ["checks pending"]);
    assert_eq!(monitor_group(&s), Some(PrGroup::Blocked));
}

#[test]
fn review_decisions_map_to_review_reasons() {
    let mut s = ready();
    s.requirements.approvals.decision = "changes_requested".into();
    assert_eq!(labels(&s), ["changes requested"]);
    s.requirements.approvals.decision = "review_required".into();
    assert_eq!(labels(&s), ["review required"]);
    // No forge decision, but the branch rules still demand an approval.
    s.requirements.approvals.decision = "none".into();
    s.requirements.approvals.have = 0;
    s.requirements.approvals.needed = Some(1);
    assert_eq!(labels(&s), ["review required"]);
}

#[test]
fn unresolved_threads_block_only_when_resolution_is_required() {
    let mut s = ready();
    s.requirements.threads.unresolved = Some(2);
    s.requirements.threads.resolution_required = Some(false);
    assert!(labels(&s).is_empty());
    s.requirements.threads.resolution_required = Some(true);
    assert_eq!(labels(&s), ["unresolved threads"]);
}

#[test]
fn several_blockers_list_in_a_stable_order() {
    // The fixture: pending required build, review required, one thread.
    let s = crate::v1_goldens::pr_snapshot("open");
    assert_eq!(
        labels(&s),
        ["checks pending", "review required", "unresolved threads"]
    );
}

#[test]
fn draft_and_terminal_snapshots_group_apart() {
    let mut s = ready();
    s.requirements.is_draft = true;
    assert_eq!(monitor_group(&s), Some(PrGroup::Draft));
    let mut s = ready();
    s.requirements.state = "draft".into();
    assert_eq!(monitor_group(&s), Some(PrGroup::Draft));
    for state in ["merged", "closed"] {
        let mut s = ready();
        s.requirements.state = state.into();
        assert_eq!(monitor_group(&s), None, "{state}");
    }
}

#[test]
fn blocked_merge_state_without_a_named_reason_is_blocked() {
    let mut s = ready();
    s.requirements.merge_state_status = Some("BLOCKED".into());
    assert!(labels(&s).is_empty());
    assert_eq!(monitor_group(&s), Some(PrGroup::Blocked));
}

#[test]
fn unknown_mergeability_reads_unknown() {
    let mut s = ready();
    s.requirements.mergeable = None;
    s.requirements.merge_state_status = None;
    assert_eq!(monitor_group(&s), Some(PrGroup::Unknown));
}

fn info(mergeable_state: Option<&str>) -> PullRequestInfo {
    PullRequestInfo {
        id: "1".into(),
        number: 1,
        url: String::new(),
        title: String::new(),
        status: PullRequestStatus::Open,
        created_at: String::new(),
        updated_at: String::new(),
        base_ref: None,
        head_ref: None,
        head_sha: None,
        author: None,
        mergeable: None,
        mergeable_state: mergeable_state.map(str::to_string),
        is_draft: None,
        is_in_merge_queue: None,
    }
}

#[test]
fn saved_mergeable_state_names_conflicts_and_behind_only() {
    let names = |state| {
        info_block_reasons(&info(state))
            .into_iter()
            .map(PrBlockReason::label)
            .collect::<Vec<_>>()
    };
    assert_eq!(names(Some("dirty")), ["conflicts"]);
    assert_eq!(names(Some("behind")), ["behind"]);
    assert!(names(Some("blocked")).is_empty());
    assert!(names(Some("clean")).is_empty());
    assert!(names(None).is_empty());
}

#[test]
fn annotate_appends_reasons_and_local_lead() {
    use PrBlockReason::{ChecksFailing, Conflicts};
    assert_eq!(annotate("o/r#1".into(), &[], None), "o/r#1");
    assert_eq!(
        annotate("o/r#1".into(), &[Conflicts, ChecksFailing], None),
        "o/r#1 (conflicts, checks failing)"
    );
    let ahead = LocalBranchLead {
        ahead: 2,
        diverged: false,
    };
    assert_eq!(
        annotate("o/r#1".into(), &[Conflicts], Some(ahead)),
        "o/r#1 (conflicts, 2 unpushed)"
    );
    let diverged = LocalBranchLead {
        ahead: 3,
        diverged: true,
    };
    assert_eq!(
        annotate("o/r#1".into(), &[], Some(diverged)),
        "o/r#1 (3 unpushed, diverged)"
    );
}

// ---- local_branch_lead ----

fn commit(repo: &Repository, refname: &str, parents: &[Oid], msg: &str) -> Oid {
    let sig = Signature::now("t", "t@example.com").unwrap();
    let tree_id = {
        let mut index = repo.index().unwrap();
        index.write_tree().unwrap()
    };
    let tree = repo.find_tree(tree_id).unwrap();
    let parents: Vec<_> = parents
        .iter()
        .map(|p| repo.find_commit(*p).unwrap())
        .collect();
    let parent_refs: Vec<_> = parents.iter().collect();
    let oid = repo
        .commit(None, &sig, &sig, msg, &tree, &parent_refs)
        .unwrap();
    repo.reference(refname, oid, true, msg).unwrap();
    oid
}

fn repo() -> (tempfile::TempDir, Repository) {
    let dir = tempfile::tempdir().unwrap();
    let repo = Repository::init(dir.path()).unwrap();
    (dir, repo)
}

fn lead(path: &Path, branch: &str, head: Oid) -> Option<LocalBranchLead> {
    local_branch_lead(path, branch, &head.to_string())
}

#[test]
fn local_branch_ahead_of_pr_head_reports_unpushed_commits() {
    let (dir, repo) = repo();
    let pushed = commit(&repo, "refs/heads/feat", &[], "base");
    let fix = commit(&repo, "refs/heads/feat", &[pushed], "fix");
    commit(&repo, "refs/heads/feat", &[fix], "fix 2");
    assert_eq!(
        lead(dir.path(), "feat", pushed),
        Some(LocalBranchLead {
            ahead: 2,
            diverged: false
        })
    );
}

#[test]
fn a_branch_its_remote_tracking_ref_already_contains_is_pushed() {
    // Just pushed: the saved PR head still names the old tip, but the
    // remote-tracking ref has the new one.
    let (dir, git) = repo();
    let old_head = commit(&git, "refs/heads/feat", &[], "base");
    let fix = commit(&git, "refs/heads/feat", &[old_head], "fix");
    git.reference("refs/remotes/origin/feat", fix, true, "push")
        .unwrap();
    assert_eq!(lead(dir.path(), "feat", old_head), None);
    // A newer local commit on top of the pushed one is unpushed again.
    commit(&git, "refs/heads/feat", &[fix], "fix 2");
    assert_eq!(
        lead(dir.path(), "feat", old_head),
        Some(LocalBranchLead {
            ahead: 2,
            diverged: false
        })
    );
    // A rebase not yet force-pushed still reads diverged.
    let (dir, git) = repo();
    let base = commit(&git, "refs/heads/main", &[], "base");
    let pushed = commit(&git, "refs/heads/feat", &[base], "pr commit");
    git.reference("refs/remotes/origin/feat", pushed, true, "push")
        .unwrap();
    let main = commit(&git, "refs/heads/main", &[base], "main moved");
    commit(&git, "refs/heads/feat", &[main], "pr commit rebased");
    assert_eq!(
        lead(dir.path(), "feat", pushed),
        Some(LocalBranchLead {
            ahead: 2,
            diverged: true
        })
    );
}

#[test]
fn a_configured_upstream_wins_over_origin() {
    // The branch tracks `fork`, which still has the old tip; `origin` happens
    // to have the fix. The fix is not pushed where the PR reads from.
    let (dir, git) = repo();
    let old_head = commit(&git, "refs/heads/feat", &[], "base");
    let fix = commit(&git, "refs/heads/feat", &[old_head], "fix");
    git.remote("fork", "https://github.com/me/r").unwrap();
    git.reference("refs/remotes/fork/feat", old_head, true, "fetch")
        .unwrap();
    git.reference("refs/remotes/origin/feat", fix, true, "push")
        .unwrap();
    git.find_branch("feat", git2::BranchType::Local)
        .unwrap()
        .set_upstream(Some("fork/feat"))
        .unwrap();
    assert_eq!(
        lead(dir.path(), "feat", old_head),
        Some(LocalBranchLead {
            ahead: 1,
            diverged: false
        })
    );
}

#[test]
fn rebased_local_branch_reports_diverged() {
    let (dir, repo) = repo();
    let base = commit(&repo, "refs/heads/main", &[], "base");
    let pushed = commit(&repo, "refs/heads/old", &[base], "pr commit");
    let main = commit(&repo, "refs/heads/main", &[base], "main moved");
    commit(&repo, "refs/heads/feat", &[main], "pr commit rebased");
    assert_eq!(
        lead(dir.path(), "feat", pushed),
        Some(LocalBranchLead {
            ahead: 2,
            diverged: true
        })
    );
}

#[test]
fn equal_behind_absent_or_unknown_heads_give_no_hint() {
    let (dir, repo) = repo();
    let base = commit(&repo, "refs/heads/feat", &[], "base");
    let newer = commit(&repo, "refs/heads/other", &[base], "pushed elsewhere");
    // Local equals the PR head.
    assert_eq!(lead(dir.path(), "feat", base), None);
    // Local is behind the PR head: nothing to push.
    assert_eq!(lead(dir.path(), "feat", newer), None);
    // The PR branch does not exist locally.
    assert_eq!(lead(dir.path(), "missing", base), None);
    // The PR head commit is not in the local object store (not fetched).
    let foreign = Oid::from_str("0123456789abcdef0123456789abcdef01234567").unwrap();
    assert_eq!(lead(dir.path(), "feat", foreign), None);
    // A malformed head SHA or branch name.
    assert_eq!(local_branch_lead(dir.path(), "feat", "not-a-sha"), None);
    assert_eq!(
        local_branch_lead(dir.path(), "bad..name", &base.to_string()),
        None
    );
}

#[test]
fn a_path_that_is_not_a_repository_gives_no_hint() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        local_branch_lead(
            dir.path(),
            "feat",
            "0123456789abcdef0123456789abcdef01234567"
        ),
        None
    );
    assert_eq!(
        local_branch_lead(
            &dir.path().join("gone"),
            "feat",
            "0123456789abcdef0123456789abcdef01234567"
        ),
        None
    );
}

// ---- LocalCheckouts: unregistered submodules ----

/// A parent repository at `dir` (origin `o/parent`) with an initialized
/// submodule at `sub` whose origin is `https://github.com/o/sub`; returns
/// the submodule repository, its `main` at one commit.
pub(crate) fn repo_with_submodule(dir: &Path) -> Repository {
    let parent = Repository::init(dir).unwrap();
    parent
        .remote("origin", "https://github.com/o/parent")
        .unwrap();
    let mut sm = parent
        .submodule("https://github.com/o/sub", Path::new("sub"), true)
        .unwrap();
    let sub = sm.open().unwrap();
    commit(&sub, "refs/heads/main", &[], "sub base");
    sub.set_head("refs/heads/main").unwrap();
    sm.add_finalize().unwrap();
    sub
}

#[test]
fn an_unregistered_submodule_is_checked_under_its_own_origin() {
    let dir = tempfile::tempdir().unwrap();
    let sub = repo_with_submodule(dir.path());
    let pushed = commit(&sub, "refs/heads/feat", &[], "pushed");
    commit(&sub, "refs/heads/feat", &[pushed], "fix");

    let parent = RepoRef::new("o", "parent");
    let sub_repo = RepoRef::new("O", "Sub");
    let mut checkouts =
        LocalCheckouts::from_paths(vec![(parent.clone(), dir.path().to_path_buf())]);
    assert_eq!(checkouts.lead(&sub_repo, "feat", &pushed.to_string()), None);

    checkouts.add_submodules_for([&sub_repo]);
    assert_eq!(
        checkouts.lead(&sub_repo, "feat", &pushed.to_string()),
        Some(LocalBranchLead {
            ahead: 1,
            diverged: false
        })
    );
    // The submodule never answers for the parent's repository.
    assert_eq!(checkouts.lead(&parent, "feat", &pushed.to_string()), None);
}

#[test]
fn submodules_are_not_scanned_when_every_repo_has_a_checkout() {
    let dir = tempfile::tempdir().unwrap();
    let sub = repo_with_submodule(dir.path());
    let pushed = commit(&sub, "refs/heads/feat", &[], "pushed");
    commit(&sub, "refs/heads/feat", &[pushed], "fix");

    let parent = RepoRef::new("o", "parent");
    let mut checkouts =
        LocalCheckouts::from_paths(vec![(parent.clone(), dir.path().to_path_buf())]);
    checkouts.add_submodules_for([&parent]);
    let sub_repo = RepoRef::new("o", "sub");
    assert_eq!(checkouts.lead(&sub_repo, "feat", &pushed.to_string()), None);
}

#[test]
fn an_uninitialized_submodule_or_missing_parent_is_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let parent_repo = Repository::init(dir.path()).unwrap();
    // Declared in .gitmodules but never cloned.
    std::fs::write(
        dir.path().join(".gitmodules"),
        "[submodule \"sub\"]\n\tpath = sub\n\turl = https://github.com/o/sub\n",
    )
    .unwrap();
    drop(parent_repo);
    let sub_repo = RepoRef::new("o", "sub");
    let mut checkouts = LocalCheckouts::from_paths(vec![
        (RepoRef::new("o", "parent"), dir.path().to_path_buf()),
        (RepoRef::new("o", "gone"), dir.path().join("gone")),
    ]);
    checkouts.add_submodules_for([&sub_repo]);
    assert_eq!(
        checkouts.lead(
            &sub_repo,
            "feat",
            "0123456789abcdef0123456789abcdef01234567"
        ),
        None
    );
}
