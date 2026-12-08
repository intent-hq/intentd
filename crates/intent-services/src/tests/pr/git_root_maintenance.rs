//! Local git-root maintenance (submodule auto-detect, prune, commit-SHA
//! backfill) runs as the `git.root-maintenance` job, not in the PR refresh
//! sweep: the sweep keeps only the per-root forge refresh.

use super::*;
use crate::git_root_maintenance::{GitRootMaintenanceJob, GIT_ROOT_MAINTENANCE_JOB};
use crate::jobs::{JobClass, JobHandler};

impl Services {
    /// One workspace's local maintenance (when `maintain`) and
    /// then its per-root forge refresh (when `sc`), as one call: the test
    /// entry point the root sweep tests share.
    pub(crate) async fn sweep_workspace_git_roots(
        &self,
        ws: &intent_core::Workspace,
        sc: Option<&Arc<dyn intent_sourcecontrol::SourceControl>>,
        interval_secs: u64,
        maintain: bool,
    ) {
        if maintain {
            self.maintain_workspace_git_roots(ws).await;
        }
        if let Some(sc) = sc {
            let mut deferrals = crate::pr_discovery::DeferralTally::default();
            let roots = self.store.list_workspace_git_roots(&ws.id).await.unwrap();
            self.sweep_workspace_git_roots_tallied(ws, roots, sc, interval_secs, &mut deferrals)
                .await;
            deferrals.log(&self.pr_discovery);
        }
    }
}

fn rfc3339(at: time::OffsetDateTime) -> String {
    at.format(&time::format_description::well_known::Rfc3339)
        .unwrap()
}

/// Stamp the stored workspace's activity clocks at `at`.
async fn active_at(svc: &Services, ws: &WorkspaceId, at: time::OffsetDateTime) {
    sqlx::query("UPDATE workspace SET updated_at = ?, last_activity = ? WHERE id = ?")
        .bind(rfc3339(at))
        .bind(rfc3339(at))
        .bind(&ws.0)
        .execute(svc.store().write_pool())
        .await
        .unwrap();
}

/// A workspace whose worktree holds an initialized submodule, a tracked root
/// whose directory is gone, and a tracked root with a NULL commit SHA.
struct Fixture {
    gone: intent_core::WorkspaceGitRoot,
    unstamped: intent_core::WorkspaceGitRoot,
    _repos: Vec<SweepRepo>,
}

async fn seed(svc: &Services, ws: &intent_core::Workspace, parent: &SweepRepo) -> Fixture {
    let sub_dir = parent.dir.join("packages").join("sub");
    std::fs::create_dir_all(&sub_dir).unwrap();
    git2::Repository::init(&sub_dir).unwrap();
    std::fs::write(
        parent.dir.join(".gitmodules"),
        "[submodule \"packages/sub\"]\n\tpath = packages/sub\n\turl = https://github.com/o/r.git\n",
    )
    .unwrap();
    let gone_guard = test_tempdir("intentd-gone-");
    let gone = sweep_root(&ws.id, gone_guard.path(), None);
    svc.store().upsert_workspace_git_root(&gone).await.unwrap();
    drop(gone_guard);
    let stamped = SweepRepo::init("feature", None);
    sweep_commit(&stamped.dir);
    let unstamped = sweep_root(&ws.id, &stamped.dir, None);
    svc.store()
        .upsert_workspace_git_root(&unstamped)
        .await
        .unwrap();
    Fixture {
        gone,
        unstamped,
        _repos: vec![stamped],
    }
}

/// Whether the maintenance ran on `ws`: the submodule is registered, the
/// gone root pruned and the NULL commit SHA backfilled — or none of them.
async fn maintained(svc: &Services, ws: &WorkspaceId, fixture: &Fixture) -> bool {
    let roots = svc.store().list_workspace_git_roots(ws).await.unwrap();
    let auto = roots
        .iter()
        .any(|r| r.source == intent_core::WorkspaceGitRootSource::Auto);
    let pruned = roots.iter().all(|r| r.id != fixture.gone.id);
    let stamped = roots
        .iter()
        .find(|r| r.id == fixture.unstamped.id)
        .is_some_and(|r| r.registered_commit_sha.is_some());
    assert!(
        auto == pruned && pruned == stamped,
        "maintenance is all or nothing: auto {auto}, pruned {pruned}, stamped {stamped}"
    );
    auto
}

/// The PR refresh job does no local root maintenance: after a run with a
/// forge, the submodule is not registered, the gone root is
/// not pruned and the NULL commit SHA stays NULL.
#[tokio::test]
async fn the_pr_refresh_job_does_no_local_root_maintenance() {
    let parent = SweepRepo::init("main", None);
    let (_t, svc, ws) = sweep_setup(&parent.dir).await;
    let forge = Arc::new(StubForge::default());
    let svc = svc.with_source_control(forge.clone());
    let fixture = seed(&svc, &ws, &parent).await;
    active_at(&svc, &ws.id, time::OffsetDateTime::now_utc()).await;

    svc.run_due_pr_refresh_jobs().await;

    assert!(!maintained(&svc, &ws.id, &fixture).await);
}

/// The forge sweep spends no forge call on a linked root whose path is
/// gone, and leaves its prune to the maintenance job.
#[tokio::test]
async fn the_forge_sweep_skips_a_root_whose_path_is_gone() {
    let parent = SweepRepo::init("main", None);
    let (_t, svc, ws) = sweep_setup(&parent.dir).await;
    let gone_guard = test_tempdir("intentd-gone-");
    let mut gone = sweep_root(&ws.id, gone_guard.path(), Some(("o", "r")));
    gone.pr_number = Some(42);
    svc.store().upsert_workspace_git_root(&gone).await.unwrap();
    drop(gone_guard);
    let forge = Arc::new(StubForge {
        discover: true,
        ..Default::default()
    });
    let sc: Arc<dyn SourceControl> = forge.clone();

    svc.sweep_workspace_git_roots(&ws, Some(&sc), 60, false)
        .await;

    assert!(forge.seen_get_pr.lock().unwrap().is_empty());
    assert!(svc.store().get_workspace_git_root(&gone.id).await.is_ok());
}

/// A plain run maintains only the workspaces active in the last 30
/// minutes; a full run maintains all of them. A plain folder is never
/// maintained.
#[tokio::test]
async fn a_run_maintains_active_workspaces_and_a_full_run_all() {
    let active_repo = SweepRepo::init("main", None);
    let (_t, svc, active) = sweep_setup(&active_repo.dir).await;
    let active_fixture = seed(&svc, &active, &active_repo).await;
    let now = time::OffsetDateTime::now_utc();
    active_at(&svc, &active.id, now).await;

    let idle_repo = SweepRepo::init("main", None);
    let mut idle = crate::test_support::fixtures::workspace(&WorkspaceId::new());
    idle.worktree_path = Some(idle_repo.dir.to_string_lossy().into_owned());
    svc.store().insert_workspace(&idle).await.unwrap();
    let idle_fixture = seed(&svc, &idle, &idle_repo).await;
    active_at(&svc, &idle.id, now - time::Duration::hours(1)).await;

    let plain_repo = SweepRepo::init("main", None);
    let mut plain = crate::test_support::fixtures::workspace(&WorkspaceId::new());
    plain.worktree_path = Some(plain_repo.dir.to_string_lossy().into_owned());
    plain.plain_folder = true;
    svc.store().insert_workspace(&plain).await.unwrap();
    let plain_gone_guard = test_tempdir("intentd-gone-");
    let plain_gone = sweep_root(&plain.id, plain_gone_guard.path(), None);
    svc.store()
        .upsert_workspace_git_root(&plain_gone)
        .await
        .unwrap();
    drop(plain_gone_guard);
    active_at(&svc, &plain.id, now).await;

    let report = svc.maintain_git_roots(false, now, None).await;
    assert_eq!(report.workspaces, 1);
    assert!(maintained(&svc, &active.id, &active_fixture).await);
    assert!(!maintained(&svc, &idle.id, &idle_fixture).await);

    let report = svc.maintain_git_roots(true, now, None).await;
    assert_eq!(report.workspaces, 2, "the plain folder is not maintained");
    assert!(maintained(&svc, &idle.id, &idle_fixture).await);
    assert!(
        svc.store()
            .get_workspace_git_root(&plain_gone.id)
            .await
            .is_ok(),
        "a plain folder's roots are left alone"
    );
}

/// The first run after a start and every tenth run after it are full.
#[test]
fn the_first_run_and_every_tenth_are_full() {
    let job = GitRootMaintenanceJob::default();
    let full: Vec<bool> = (0..21).map(|_| job.next_run_is_full()).collect();
    let expected: Vec<bool> = (0..21).map(|run| run % 10 == 0).collect();
    assert_eq!(full, expected);
}

/// An upkeep job every three minutes, first a minute after its row is
/// first seeded (as the loop's first tick was).
#[test]
fn the_job_is_upkeep_every_three_minutes() {
    let spec = GitRootMaintenanceJob::default().spec();
    assert_eq!(spec.kind, GIT_ROOT_MAINTENANCE_JOB);
    assert_eq!(spec.kind, "git.root-maintenance");
    assert_eq!(spec.class, JobClass::Upkeep);
    assert_eq!(spec.period, Some(std::time::Duration::from_secs(180)));
    assert_eq!(spec.first_delay, std::time::Duration::from_secs(60));
}
