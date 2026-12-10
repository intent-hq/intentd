//! Tests for the stale tracked-change sweep (intent-hq/intent#7266).

use std::path::{Path, PathBuf};

use git2::{Repository, Signature};
use intent_core::{AgentStatus, WorkspaceId};
use intent_store::{NewTrackedChange, Store};

use super::CleanRows;
use crate::tests::{test_tempdir, workspace, TempDb};
use crate::Services;

struct Repo {
    dir: PathBuf,
    _guard: tempfile::TempDir,
}

fn init_repo() -> Repo {
    let guard = test_tempdir("intentd-sweep-");
    let dir = guard.path().to_path_buf();
    let repo = Repository::init(&dir).unwrap();
    let mut cfg = repo.config().unwrap();
    cfg.set_str("user.name", "Test").unwrap();
    cfg.set_str("user.email", "test@example.com").unwrap();
    commit(&dir, &[("seed.txt", "seed\n")]);
    Repo { dir, _guard: guard }
}

fn write(dir: &Path, rel: &str, contents: &str) {
    let full = dir.join(rel);
    std::fs::create_dir_all(full.parent().unwrap()).unwrap();
    std::fs::write(full, contents).unwrap();
}

/// Write and commit `files` (paths added through the index, like `git add -f`).
fn commit(dir: &Path, files: &[(&str, &str)]) {
    let repo = Repository::open(dir).unwrap();
    let mut index = repo.index().unwrap();
    for (rel, contents) in files {
        write(dir, rel, contents);
        index.add_path(Path::new(rel)).unwrap();
    }
    index.write().unwrap();
    let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
    let sig = Signature::now("Test", "test@example.com").unwrap();
    let parents: Vec<git2::Commit> = repo
        .head()
        .ok()
        .and_then(|h| h.target())
        .and_then(|oid| repo.find_commit(oid).ok())
        .into_iter()
        .collect();
    let refs: Vec<&git2::Commit> = parents.iter().collect();
    repo.commit(Some("HEAD"), &sig, &sig, "commit", &tree, &refs)
        .unwrap();
}

fn stage(dir: &Path, rel: &str) {
    let repo = Repository::open(dir).unwrap();
    let mut index = repo.index().unwrap();
    index.add_path(Path::new(rel)).unwrap();
    index.write().unwrap();
}

/// Register `child` as a populated submodule of `parent` at `sub_rel`.
fn add_submodule(parent: &Path, child: &Path, sub_rel: &str) {
    let repo = Repository::open(parent).unwrap();
    let url = child.to_string_lossy().to_string();
    let mut sm = repo.submodule(&url, Path::new(sub_rel), true).unwrap();
    let sub_path = parent.join(sub_rel);
    let _ = std::fs::remove_dir_all(&sub_path);
    let sub_repo = Repository::clone(&url, &sub_path).unwrap();
    {
        let mut cfg = sub_repo.config().unwrap();
        cfg.set_str("user.name", "Test").unwrap();
        cfg.set_str("user.email", "test@example.com").unwrap();
    }
    sm.add_to_index(true).unwrap();
    sm.add_finalize().unwrap();
    let mut index = repo.index().unwrap();
    index.read(true).unwrap();
    let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
    let sig = Signature::now("Test", "test@example.com").unwrap();
    let head = repo
        .find_commit(repo.head().unwrap().target().unwrap())
        .unwrap();
    repo.commit(Some("HEAD"), &sig, &sig, "add submodule", &tree, &[&head])
        .unwrap();
}

async fn svc_for(worktree: Option<&Path>) -> (TempDb, Services, WorkspaceId) {
    let tmp = TempDb::new();
    let store = Store::open(&tmp.path).await.expect("open store");
    let id = WorkspaceId::new();
    let mut ws = workspace(&id);
    ws.worktree_path = worktree.map(|p| p.to_string_lossy().to_string());
    store.insert_workspace(&ws).await.unwrap();
    (tmp, Services::new_isolated(store), id)
}

async fn track(svc: &Services, ws: &WorkspaceId, path: &str, stage: &str) {
    svc.store()
        .upsert_tracked_change(&NewTrackedChange {
            workspace_id: ws.clone(),
            path: path.to_string(),
            stage: stage.to_string(),
            status: "modified".to_string(),
            agent_id: Some("agent-1".to_string()),
            session_id: None,
            turn: None,
            commit_hash: None,
            old_blob_sha: None,
            new_blob_sha: None,
            additions: 1,
            deletions: 0,
        })
        .await
        .unwrap();
}

async fn paths(svc: &Services, ws: &WorkspaceId) -> Vec<(String, String)> {
    let mut rows: Vec<(String, String)> = svc
        .store()
        .list_tracked_changes(ws)
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.path, r.stage))
        .collect();
    rows.sort();
    rows
}

/// Mark then confirm: run two passes and return the rows the confirming pass
/// deleted (the marking pass never deletes).
async fn prune_confirmed(svc: &Services, ws: &WorkspaceId) -> u64 {
    let first = svc
        .prune_stale_tracked_changes(ws, &CleanRows::new())
        .await
        .unwrap();
    assert_eq!(first.deleted, 0, "the first pass only marks");
    svc.prune_stale_tracked_changes(ws, &first.clean)
        .await
        .unwrap()
        .deleted
}

fn owned(v: &[(&str, &str)]) -> Vec<(String, String)> {
    v.iter()
        .map(|(p, s)| ((*p).to_string(), (*s).to_string()))
        .collect()
}

/// Regression (intent-hq/intent#7266): rows whose path git reports clean —
/// ignored, deleted-untracked, reverted, committed outside the daemon — are
/// pruned; rows for real changes and non-working stages stay; the pruned
/// paths drop out of the agent-lock snapshot.
#[tokio::test]
async fn prune_drops_clean_paths_and_keeps_dirty_ones() {
    let repo = init_repo();
    let d = &repo.dir;
    commit(
        d,
        &[
            (".gitignore", ".dev/\n"),
            ("edited.rs", "a\n"),
            ("removed.rs", "a\n"),
            ("reverted.rs", "a\n"),
            ("old.rs", "fn old() {}\n"),
            ("history.rs", "h\n"),
        ],
    );
    // Committed from a terminal after the agent's row was recorded.
    commit(d, &[("terminal.rs", "t\n")]);
    write(d, "edited.rs", "b\n");
    std::fs::remove_file(d.join("removed.rs")).unwrap();
    write(d, "untracked.rs", "n\n");
    write(d, "staged.rs", "s\n");
    stage(d, "staged.rs");
    write(d, ".dev/scratch.json", "{}");
    // Unstaged rename: the old side is a tracked deletion, the new side untracked.
    std::fs::rename(d.join("old.rs"), d.join("new.rs")).unwrap();

    let (_t, svc, ws) = svc_for(Some(d)).await;
    let agent = crate::agent_locks::tests::session("agent-1", &ws, AgentStatus::Active, None);
    svc.store().insert_agent_session(&agent).await.unwrap();
    for p in [
        "edited.rs",
        "removed.rs",
        "untracked.rs",
        "new.rs",
        "old.rs",
        ".dev/scratch.json",
        ".dev/gone.json",
        "reverted.rs",
        "terminal.rs",
    ] {
        track(&svc, &ws, p, "unstaged").await;
    }
    track(&svc, &ws, "staged.rs", "staged").await;
    track(&svc, &ws, "history.rs", "committed").await;

    let deleted = prune_confirmed(&svc, &ws).await;
    assert_eq!(deleted, 4);
    assert_eq!(
        paths(&svc, &ws).await,
        owned(&[
            ("edited.rs", "unstaged"),
            ("history.rs", "committed"),
            ("new.rs", "unstaged"),
            ("old.rs", "unstaged"),
            ("removed.rs", "unstaged"),
            ("staged.rs", "staged"),
            ("untracked.rs", "unstaged"),
        ])
    );
    let after = svc.compute_agent_locks(&ws).await;
    assert_eq!(
        after.locked_file_paths,
        vec![
            "edited.rs".to_string(),
            "new.rs".to_string(),
            "old.rs".to_string(),
            "removed.rs".to_string(),
            "staged.rs".to_string(),
            "untracked.rs".to_string(),
        ]
    );
    // Another round finds nothing more.
    assert_eq!(prune_confirmed(&svc, &ws).await, 0);
}

/// A path that later becomes git-ignored is pruned too.
#[tokio::test]
async fn prune_drops_paths_that_became_ignored() {
    let repo = init_repo();
    write(&repo.dir, "logs/run.log", "x\n");
    let (_t, svc, ws) = svc_for(Some(&repo.dir)).await;
    track(&svc, &ws, "logs/run.log", "unstaged").await;
    assert_eq!(prune_confirmed(&svc, &ws).await, 0);
    commit(&repo.dir, &[(".gitignore", "logs/\n")]);
    assert_eq!(prune_confirmed(&svc, &ws).await, 1);
    assert!(paths(&svc, &ws).await.is_empty());
}

/// Rows inside a submodule follow the submodule's own status and
/// `.gitignore`; rows inside an unpopulated submodule are kept.
#[tokio::test]
async fn prune_judges_submodule_rows_by_the_submodule() {
    let child = init_repo();
    commit(
        &child.dir,
        &[
            (".gitignore", "target/\n"),
            ("lib.rs", "x\n"),
            ("clean.rs", "c\n"),
        ],
    );
    let other = init_repo();
    let repo = init_repo();
    add_submodule(&repo.dir, &child.dir, "pkg/sub");
    add_submodule(&repo.dir, &other.dir, "empty");
    std::fs::remove_dir_all(repo.dir.join("empty")).unwrap();
    std::fs::create_dir_all(repo.dir.join("empty")).unwrap();
    write(&repo.dir, "pkg/sub/lib.rs", "changed\n");
    write(&repo.dir, "pkg/sub/target/out.o", "bin");

    let (_t, svc, ws) = svc_for(Some(&repo.dir)).await;
    for p in [
        "pkg/sub/lib.rs",
        "pkg/sub/clean.rs",
        "pkg/sub/target/out.o",
        "empty/unknown.rs",
    ] {
        track(&svc, &ws, p, "unstaged").await;
    }
    assert_eq!(prune_confirmed(&svc, &ws).await, 2);
    assert_eq!(
        paths(&svc, &ws).await,
        owned(&[
            ("empty/unknown.rs", "unstaged"),
            ("pkg/sub/lib.rs", "unstaged")
        ])
    );
}

/// Race guard: a row re-recorded after the confirming pass listed it (an
/// agent write landing while the scan runs) survives, even though its path
/// looked clean in both passes.
#[tokio::test]
async fn prune_keeps_a_row_recorded_after_listing() {
    let repo = init_repo();
    let (_t, svc, ws) = svc_for(Some(&repo.dir)).await;
    track(&svc, &ws, "late.rs", "unstaged").await;
    track(&svc, &ws, "gone.rs", "unstaged").await;
    let first = svc
        .prune_stale_tracked_changes(&ws, &CleanRows::new())
        .await
        .unwrap();
    assert_eq!(first.clean.len(), 2);
    let hook_svc = svc.clone();
    let hook_ws = ws.clone();
    super::set_before_scan_hook(
        &ws,
        Box::new(move || {
            Box::pin(async move {
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                track(&hook_svc, &hook_ws, "late.rs", "unstaged").await;
            })
        }),
    );
    let second = svc
        .prune_stale_tracked_changes(&ws, &first.clean)
        .await
        .unwrap();
    assert_eq!(second.deleted, 1);
    assert_eq!(paths(&svc, &ws).await, owned(&[("late.rs", "unstaged")]));
}

/// A path that is clean only momentarily — `git stash` then `stash pop`
/// between passes — keeps its row: the confirming pass sees it dirty again.
#[tokio::test]
async fn prune_keeps_a_row_whose_path_is_dirty_again_by_the_confirming_pass() {
    let repo = init_repo();
    commit(&repo.dir, &[("work.rs", "base\n")]);
    let (_t, svc, ws) = svc_for(Some(&repo.dir)).await;
    track(&svc, &ws, "work.rs", "unstaged").await;
    // Stashed: the worktree matches HEAD.
    let first = svc
        .prune_stale_tracked_changes(&ws, &CleanRows::new())
        .await
        .unwrap();
    assert_eq!(first.clean.len(), 1, "marked while stashed");
    // Popped: the agent's edit is back.
    write(&repo.dir, "work.rs", "agent edit\n");
    let second = svc
        .prune_stale_tracked_changes(&ws, &first.clean)
        .await
        .unwrap();
    assert_eq!(second.deleted, 0);
    assert!(second.clean.is_empty());
    assert_eq!(paths(&svc, &ws).await, owned(&[("work.rs", "unstaged")]));
}

/// A daemon commit advances HEAD before it moves its rows to `committed`; a
/// pass landing in that gap only marks the row, and the stage move keeps the
/// confirming pass from deleting it.
#[tokio::test]
async fn prune_keeps_a_row_committed_between_passes() {
    let repo = init_repo();
    let (_t, svc, ws) = svc_for(Some(&repo.dir)).await;
    commit(&repo.dir, &[("done.rs", "d\n")]);
    track(&svc, &ws, "done.rs", "unstaged").await;
    let first = svc
        .prune_stale_tracked_changes(&ws, &CleanRows::new())
        .await
        .unwrap();
    assert_eq!(first.clean.len(), 1, "marked in the commit gap");
    svc.store()
        .set_tracked_change_stage(&ws, "done.rs", "unstaged", "committed")
        .await
        .unwrap();
    let second = svc
        .prune_stale_tracked_changes(&ws, &first.clean)
        .await
        .unwrap();
    assert_eq!(second.deleted, 0);
    assert_eq!(paths(&svc, &ws).await, owned(&[("done.rs", "committed")]));
}

/// A workspace whose worktree cannot be scanned, or that has no local
/// worktree, deletes nothing; the multi-workspace pass prunes the rest.
#[tokio::test]
async fn sweep_skips_unscannable_workspaces() {
    let not_a_repo = test_tempdir("intentd-sweep-norepo-");
    let (_t, svc, broken) = svc_for(Some(not_a_repo.path())).await;
    track(&svc, &broken, "a.rs", "unstaged").await;

    let pathless = WorkspaceId::new();
    svc.store()
        .insert_workspace(&workspace(&pathless))
        .await
        .unwrap();
    track(&svc, &pathless, "b.rs", "unstaged").await;

    let mut remote_ws = workspace(&WorkspaceId::new());
    remote_ws.is_remote = true;
    let repo = init_repo();
    remote_ws.worktree_path = Some(repo.dir.to_string_lossy().to_string());
    svc.store().insert_workspace(&remote_ws).await.unwrap();
    track(&svc, &remote_ws.id, "c.rs", "unstaged").await;

    let live = WorkspaceId::new();
    let mut live_ws = workspace(&live);
    live_ws.worktree_path = Some(repo.dir.to_string_lossy().to_string());
    svc.store().insert_workspace(&live_ws).await.unwrap();
    track(&svc, &live, "d.rs", "unstaged").await;

    let mut memory = std::collections::HashMap::new();
    assert_eq!(
        svc.sweep_stale_tracked_changes(&mut memory, std::time::Duration::ZERO, None)
            .await,
        0
    );
    assert_eq!(
        memory.keys().collect::<Vec<_>>(),
        vec![&live],
        "only the scannable workspace marks rows"
    );
    assert_eq!(
        svc.sweep_stale_tracked_changes(&mut memory, std::time::Duration::ZERO, None)
            .await,
        1
    );
    assert!(memory.is_empty());
    assert_eq!(paths(&svc, &broken).await.len(), 1);
    assert_eq!(paths(&svc, &pathless).await.len(), 1);
    assert_eq!(paths(&svc, &remote_ws.id).await.len(), 1);
    assert!(paths(&svc, &live).await.is_empty());
}

/// Pruning recomputes the metrics aggregates and publishes
/// `changes:metrics-changed` for the workspace.
#[tokio::test]
async fn prune_recomputes_and_publishes_metrics() {
    let repo = init_repo();
    let (_t, svc, ws) = svc_for(Some(&repo.dir)).await;
    let bus = crate::EventBus::new(svc.store().clone());
    let svc = svc.with_event_bus(bus.clone());
    write(&repo.dir, "kept.rs", "k\n");
    track(&svc, &ws, "kept.rs", "unstaged").await;
    track(&svc, &ws, "gone.rs", "unstaged").await;
    crate::metrics::recompute(svc.store(), &ws).await.unwrap();
    let mut sub = bus.subscribe(crate::SubscriptionFilter {
        workspace_id: Some(ws.0.clone()),
        event_types: vec![intent_core::events::CHANGES_METRICS_CHANGED.to_string()],
        ..Default::default()
    });

    assert_eq!(prune_confirmed(&svc, &ws).await, 1);
    let events = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
        sub.recv(),
    )
    .await
    .expect("metrics event")
    .expect("subscription open");
    let event = events.first().expect("one event");
    assert_eq!(event.data["metrics"]["filesChanged"], serde_json::json!(1));
    let stored = svc
        .store()
        .get_workspace_metrics(&ws)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.files_changed, 1);
}

/// intent-hq/intent#7183: a workspace whose checkout folder is missing is
/// skipped (nothing marked or deleted) and recorded in the shared presence
/// map; once the folder returns the sweep resumes for it.
#[tokio::test]
async fn sweep_skips_missing_checkout_and_resumes_when_it_returns() {
    let repo = init_repo();
    let (_t, svc, ws) = svc_for(Some(&repo.dir)).await;
    track(&svc, &ws, "gone.rs", "unstaged").await;

    let away = repo.dir.with_extension("unmounted");
    std::fs::rename(&repo.dir, &away).unwrap();
    let outcome = svc
        .prune_stale_tracked_changes(&ws, &CleanRows::new())
        .await
        .unwrap();
    assert!(outcome.clean.is_empty() && outcome.deleted == 0);
    assert!(svc.worktree_presence().is_missing(&ws));

    std::fs::rename(&away, &repo.dir).unwrap();
    assert_eq!(prune_confirmed(&svc, &ws).await, 1);
    assert!(!svc.worktree_presence().is_missing(&ws));
    assert!(paths(&svc, &ws).await.is_empty());
}

fn fast_limits() -> crate::jobs::JobLimits {
    crate::jobs::JobLimits {
        poll_min: std::time::Duration::from_millis(10),
        poll_max: std::time::Duration::from_millis(25),
        ..crate::jobs::JobLimits::default()
    }
}

/// An upkeep `RuntimeHost` job every 30 minutes, first 120 seconds after its
/// row is first seeded (as the loop's first tick was).
#[test]
fn the_job_is_upkeep_runtime_host_every_thirty_minutes() {
    use super::{TrackedChangesSweepJob, TRACKED_CHANGES_SWEEP_JOB};
    use crate::jobs::{JobClass, JobHandler, JobPlacement};

    let spec = TrackedChangesSweepJob::default().spec();
    assert_eq!(spec.kind, TRACKED_CHANGES_SWEEP_JOB);
    assert_eq!(spec.kind, "git.tracked-changes-sweep");
    assert!(!spec.keyed);
    assert_eq!(spec.class, JobClass::Upkeep);
    assert_eq!(spec.placement, JobPlacement::RuntimeHost);
    assert_eq!(spec.period, Some(std::time::Duration::from_secs(30 * 60)));
    assert_eq!(spec.first_delay, std::time::Duration::from_secs(120));
}

/// Running `TrackedChangesSweepJob` through the job runner prunes clean rows
/// in two passes (mark then confirm) and keeps dirty rows intact.
#[tokio::test]
async fn job_runner_prunes_stale_tracked_changes_in_two_passes() {
    use std::sync::Arc;
    use std::time::Duration;

    use super::{TrackedChangesSweepJob, TRACKED_CHANGES_SWEEP_JOB};
    use crate::jobs::JobHandler;

    let repo = init_repo();
    write(&repo.dir, "dirty.rs", "changed\n");
    let (_t, svc, ws) = svc_for(Some(&repo.dir)).await;
    track(&svc, &ws, "dirty.rs", "unstaged").await;
    track(&svc, &ws, "gone.rs", "unstaged").await;

    let job: Arc<dyn JobHandler> = Arc::new(TrackedChangesSweepJob::new(
        Duration::from_millis(30),
        Duration::ZERO,
    ));
    let runner = svc
        .spawn_job_runner(vec![job], fast_limits())
        .expect("runtime host spawns job runner");

    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(15)),
        async {
            loop {
                let status = svc
                    .store()
                    .job_status(TRACKED_CHANGES_SWEEP_JOB, "")
                    .await
                    .unwrap();
                if paths(&svc, &ws).await == owned(&[("dirty.rs", "unstaged")])
                    && status.is_some_and(|s| s.finished)
                {
                    break;
                }
                // timing-guard: wait for two sweep passes to prune `gone.rs`
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        },
    )
    .await
    .expect("two passes of the job pruned the clean row");

    let status = svc
        .store()
        .job_status(TRACKED_CHANGES_SWEEP_JOB, "")
        .await
        .unwrap()
        .expect("job row exists");
    assert!(status.finished);
    runner.abort();
}

/// A non-host runner (`with_runtime_host(false)` or node mode) does not
/// register `git.tracked-changes-sweep`, seeds no row, and leaves clean rows
/// untouched; a replica starts no job runner at all.
#[tokio::test]
async fn non_host_and_replica_do_not_run_tracked_changes_sweep() {
    use std::sync::Arc;
    use std::time::Duration;

    use super::{TrackedChangesSweepJob, TRACKED_CHANGES_SWEEP_JOB};
    use crate::jobs::JobHandler;

    for mode in ["non-host", "node-mode"] {
        let repo = init_repo();
        let (_t, base, ws) = svc_for(Some(&repo.dir)).await;
        track(&base, &ws, "gone.rs", "unstaged").await;

        let non_host = match mode {
            "non-host" => base.clone().with_runtime_host(false),
            "node-mode" => base.clone().with_node_mode(true),
            _ => unreachable!(),
        };
        let job: Arc<dyn JobHandler> = Arc::new(TrackedChangesSweepJob::new(
            Duration::from_millis(20),
            Duration::ZERO,
        ));
        let runner = non_host
            .spawn_job_runner(vec![job], fast_limits())
            .expect("non-host still spawns a runner");
        tokio::time::sleep(Duration::from_millis(120)).await;
        runner.abort();

        assert!(
            non_host
                .store()
                .job_status(TRACKED_CHANGES_SWEEP_JOB, "")
                .await
                .unwrap()
                .is_none(),
            "{mode}: RuntimeHost job must not be seeded"
        );
        assert_eq!(
            paths(&non_host, &ws).await,
            owned(&[("gone.rs", "unstaged")]),
            "{mode}: clean row must remain untouched"
        );
    }

    let repo = init_repo();
    let (_t, base, _ws) = svc_for(Some(&repo.dir)).await;
    let (_holder, watching) = tokio::sync::watch::channel(Some("orch-a".to_owned()));
    let replica = base.with_replica(crate::replica::ReplicaState::new(watching));
    let job: Arc<dyn JobHandler> = Arc::new(TrackedChangesSweepJob::new(
        Duration::from_millis(20),
        Duration::ZERO,
    ));
    assert!(
        replica.spawn_job_runner(vec![job], fast_limits()).is_none(),
        "a replica runs no job runner"
    );
}

/// Losing the job lease mid-sweep (via the `LeaseLoss` test seam) fences the
/// current workspace's delete and stops the run before scanning the next
/// workspace.
#[tokio::test]
async fn tracked_changes_sweep_stops_when_job_lease_is_lost() {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::{TrackedChangesSweepJob, TRACKED_CHANGES_SWEEP_JOB};
    use crate::jobs::{JobContext, JobFuture, JobHandler, JobSpec};

    struct HandsOverItsLease {
        job: Arc<TrackedChangesSweepJob>,
        loss: Arc<Mutex<Option<Arc<intent_store::LeaseLoss>>>>,
    }

    impl JobHandler for HandsOverItsLease {
        fn spec(&self) -> JobSpec {
            self.job.spec()
        }

        fn run(&self, ctx: JobContext) -> JobFuture {
            *self.loss.lock().unwrap() = Some(ctx.lease_loss());
            self.job.run(ctx)
        }
    }

    let repo1 = init_repo();
    let repo2 = init_repo();
    let (_t, svc, ws1) = svc_for(Some(&repo1.dir)).await;
    let ws2 = WorkspaceId::new();
    let mut row2 = workspace(&ws2);
    row2.worktree_path = Some(repo2.dir.to_string_lossy().to_string());
    svc.store().insert_workspace(&row2).await.unwrap();
    track(&svc, &ws1, "gone1.rs", "unstaged").await;
    track(&svc, &ws2, "gone2.rs", "unstaged").await;

    // Pre-mark both workspaces in the job's memory so the run would delete both
    // if its lease were not lost mid-scan. Use a 1 ms confirmation interval and
    // let it elapse before starting the runner so the confirming pass is
    // eligible to delete (the stolen lease keeps any subsequent run from
    // starting until `taken_holder` is released).
    let job = Arc::new(TrackedChangesSweepJob::new(
        Duration::from_millis(1),
        Duration::ZERO,
    ));
    {
        let mut mem = job.memory.lock().await;
        assert_eq!(
            svc.sweep_stale_tracked_changes(&mut mem, Duration::from_millis(1), None)
                .await,
            0
        );
        assert_eq!(
            mem.len(),
            2,
            "both workspaces marked before the confirming run"
        );
    }
    tokio::time::sleep(Duration::from_millis(5)).await;

    let loss: Arc<Mutex<Option<Arc<intent_store::LeaseLoss>>>> = Arc::default();
    let loss_for_hook = Arc::clone(&loss);
    let lost_done = Arc::new(tokio::sync::Notify::new());
    let lost_done_hook = Arc::clone(&lost_done);
    let taken_holder: Arc<Mutex<Option<intent_store::Lease>>> = Arc::default();
    let taken_holder_hook = Arc::clone(&taken_holder);

    // Attach the hook to whichever workspace is scanned first (store order is
    // not assumed).
    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    for ws in [&ws1, &ws2] {
        let loss_h = Arc::clone(&loss_for_hook);
        let done_h = Arc::clone(&lost_done_hook);
        let holder_h = Arc::clone(&taken_holder_hook);
        let fired_h = Arc::clone(&fired);
        super::set_before_scan_hook(
            ws,
            Box::new(move || {
                Box::pin(async move {
                    if !fired_h.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        let seam = loss_h
                            .lock()
                            .unwrap()
                            .take()
                            .expect("the run's LeaseLoss seam");
                        let guard = seam.lose().await.expect("lose the job lease");
                        *holder_h.lock().unwrap() = Some(guard);
                        done_h.notify_one();
                    }
                })
            }),
        );
    }

    let runner = svc
        .spawn_job_runner(
            vec![Arc::new(HandsOverItsLease {
                job: Arc::clone(&job),
                loss: Arc::clone(&loss),
            })],
            fast_limits(),
        )
        .expect("spawn job runner");

    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(15)),
        lost_done.notified(),
    )
    .await
    .expect("lease loss fired during first workspace scan");

    // Drain in-flight store writers deterministically rather than sleeping.
    runner.abort();
    svc.shutdown_store_writers().await;
    super::clear_before_scan_hooks(&[&ws1, &ws2]);

    assert_eq!(
        paths(&svc, &ws1).await,
        owned(&[("gone1.rs", "unstaged")]),
        "first workspace delete must be fenced after lease loss"
    );
    assert_eq!(
        paths(&svc, &ws2).await,
        owned(&[("gone2.rs", "unstaged")]),
        "second workspace must not be pruned after lease loss"
    );
    assert!(
        job.memory.lock().await.is_empty(),
        "an interrupted pass clears confirmation memory so a retry does not delete prematurely"
    );
    let status = svc
        .store()
        .job_status(TRACKED_CHANGES_SWEEP_JOB, "")
        .await
        .unwrap()
        .expect("job row exists");
    assert!(!status.finished, "a lost run records no completion");
    drop(taken_holder);
}

/// Losing the job lease after the first workspace was marked clean in pass 1
/// leaves `TrackedChangesSweepJob`'s confirmation memory empty, so a quick
/// retry after lease re-acquisition only marks and does not delete before a
/// full sweep interval.
#[tokio::test]
async fn aborted_marking_pass_clears_memory_so_retry_does_not_delete_prematurely() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::{TrackedChangesSweepJob, TRACKED_CHANGES_SWEEP_JOB};
    use crate::jobs::{JobContext, JobFuture, JobHandler, JobSpec};

    struct HandsOverItsLease {
        job: Arc<TrackedChangesSweepJob>,
        loss: Arc<Mutex<Option<Arc<intent_store::LeaseLoss>>>>,
    }

    impl JobHandler for HandsOverItsLease {
        fn spec(&self) -> JobSpec {
            self.job.spec()
        }

        fn run(&self, ctx: JobContext) -> JobFuture {
            *self.loss.lock().unwrap() = Some(ctx.lease_loss());
            self.job.run(ctx)
        }
    }

    let repo1 = init_repo();
    let repo2 = init_repo();
    let (_t, svc, ws1) = svc_for(Some(&repo1.dir)).await;
    let ws2 = WorkspaceId::new();
    let mut row2 = workspace(&ws2);
    row2.worktree_path = Some(repo2.dir.to_string_lossy().to_string());
    svc.store().insert_workspace(&row2).await.unwrap();
    track(&svc, &ws1, "gone1.rs", "unstaged").await;
    track(&svc, &ws2, "gone2.rs", "unstaged").await;

    let job = Arc::new(TrackedChangesSweepJob::new(
        Duration::from_secs(3600),
        Duration::ZERO,
    ));
    let loss: Arc<Mutex<Option<Arc<intent_store::LeaseLoss>>>> = Arc::default();
    let lost_done = Arc::new(tokio::sync::Notify::new());
    let taken_holder: Arc<Mutex<Option<intent_store::Lease>>> = Arc::default();
    let seen = Arc::new(AtomicUsize::new(0));

    // Let the first workspace finish marking cleanly, then lose the lease on
    // the second workspace's scan.
    for ws in [&ws1, &ws2] {
        let loss_h = Arc::clone(&loss);
        let done_h = Arc::clone(&lost_done);
        let holder_h = Arc::clone(&taken_holder);
        let seen_h = Arc::clone(&seen);
        super::set_before_scan_hook(
            ws,
            Box::new(move || {
                Box::pin(async move {
                    if seen_h.fetch_add(1, Ordering::SeqCst) == 1 {
                        let seam = loss_h
                            .lock()
                            .unwrap()
                            .take()
                            .expect("the run's LeaseLoss seam");
                        let guard = seam.lose().await.expect("lose the job lease");
                        *holder_h.lock().unwrap() = Some(guard);
                        done_h.notify_one();
                    }
                })
            }),
        );
    }

    let runner = svc
        .spawn_job_runner(
            vec![Arc::new(HandsOverItsLease {
                job: Arc::clone(&job),
                loss: Arc::clone(&loss),
            })],
            fast_limits(),
        )
        .expect("spawn job runner");

    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(15)),
        lost_done.notified(),
    )
    .await
    .expect("lease loss fired during second workspace scan");

    runner.abort();
    svc.shutdown_store_writers().await;
    super::clear_before_scan_hooks(&[&ws1, &ws2]);

    assert!(
        job.memory.lock().await.is_empty(),
        "partial clean-row marks from an aborted pass must not be retained"
    );
    assert_eq!(paths(&svc, &ws1).await, owned(&[("gone1.rs", "unstaged")]));
    assert_eq!(paths(&svc, &ws2).await, owned(&[("gone2.rs", "unstaged")]));
    let status = svc
        .store()
        .job_status(TRACKED_CHANGES_SWEEP_JOB, "")
        .await
        .unwrap()
        .expect("job row exists");
    assert!(!status.finished, "a lost run records no completion");

    // Now release the stolen lease, make the job immediately due again (as a
    // retry after lease loss), and run a fresh runner with the same job
    // handler: the retry must only mark (deleting nothing) because the aborted
    // pass cleared confirmation memory and the 30-minute interval has not
    // elapsed.
    let taken = taken_holder
        .lock()
        .unwrap()
        .take()
        .expect("the stolen lease");
    svc.store()
        .release_lease(taken)
        .await
        .expect("release stolen lease");
    // Start a fresh Services on the same store (since `shutdown_store_writers`
    // closed `svc.store_tasks`) and verify the retry runs to completion
    // without deleting either workspace's row.
    let retry_svc = Services::new_isolated(svc.store().clone());
    retry_svc
        .store()
        .pull_job_due(TRACKED_CHANGES_SWEEP_JOB, "", Duration::ZERO)
        .await
        .unwrap();
    let retry_runner = retry_svc
        .spawn_job_runner(vec![Arc::clone(&job) as Arc<dyn JobHandler>], fast_limits())
        .expect("spawn retry runner");
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(15)),
        async {
            loop {
                if retry_svc
                    .store()
                    .job_status(TRACKED_CHANGES_SWEEP_JOB, "")
                    .await
                    .unwrap()
                    .is_some_and(|s| s.finished)
                {
                    break;
                }
                // timing-guard: wait for the retry pass to finish
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        },
    )
    .await
    .expect("retry pass completed");
    retry_runner.abort();
    retry_svc.shutdown_store_writers().await;

    assert_eq!(
        paths(&retry_svc, &ws1).await,
        owned(&[("gone1.rs", "unstaged")]),
        "retry after aborted pass must only mark, not delete"
    );
    assert_eq!(
        paths(&retry_svc, &ws2).await,
        owned(&[("gone2.rs", "unstaged")]),
        "retry after aborted pass must only mark, not delete"
    );
    assert_eq!(
        job.memory.lock().await.len(),
        2,
        "retry pass freshly marked both workspaces"
    );
}

/// Regression (review P2): an early retry (e.g. shortly after a marking pass
/// whose `finish_job` write failed transiently) must not confirm and delete
/// rows before the full configured sweep interval has elapsed since the row's
/// actual scan completed — even when the marking scan itself was delayed by
/// more than a full interval relative to the start of the sweep — and must
/// preserve the original observation instant so the next full-interval pass
/// confirms them.
#[tokio::test]
async fn early_retry_within_interval_does_not_confirm_marked_rows() {
    use std::time::Duration;

    let repo = init_repo();
    let (_t, svc, ws) = svc_for(Some(&repo.dir)).await;
    track(&svc, &ws, "stashed.rs", "unstaged").await;

    let interval = Duration::from_millis(80);
    let sweep_start = tokio::time::Instant::now();
    let mut memory = std::collections::HashMap::new();

    // Delay this workspace's marking scan by more than a full `interval`
    // relative to sweep start (simulating earlier workspaces taking 30 min).
    super::set_before_scan_hook(
        &ws,
        Box::new(move || {
            Box::pin(async move {
                // timing-guard: simulate a slow earlier-workspace delay exceeding `interval`
                tokio::time::sleep(Duration::from_millis(120)).await;
            })
        }),
    );

    // Pass 1: marks `stashed.rs` at scan completion (>= sweep_start + 120 ms),
    // NOT at `sweep_start`.
    assert_eq!(
        svc.sweep_stale_tracked_changes(&mut memory, interval, None)
            .await,
        0
    );
    assert_eq!(memory.get(&ws).map(std::collections::HashMap::len), Some(1));
    let observed_at = *memory.get(&ws).unwrap().values().next().unwrap();
    assert!(
        observed_at >= sweep_start + Duration::from_millis(120),
        "observation timestamp must reflect scan completion, not sweep start"
    );

    // Immediate retry right after the delayed marking scan (simulating
    // transient `finish_job` failure): more than `interval` has elapsed since
    // `sweep_start`, but less than `interval` since `observed_at`, so it must
    // NOT delete and must keep `observed_at`.
    assert_eq!(
        svc.sweep_stale_tracked_changes(&mut memory, interval, None)
            .await,
        0,
        "early retry within sweep interval after delayed scan must not confirm or delete"
    );
    assert_eq!(paths(&svc, &ws).await, owned(&[("stashed.rs", "unstaged")]));
    assert_eq!(
        *memory.get(&ws).unwrap().values().next().unwrap(),
        observed_at,
        "early retry preserves the original observation instant"
    );

    // Wait for a full `interval` to elapse since `observed_at`: now confirmed
    // and deleted.
    // timing-guard: wait out the configured confirmation interval
    tokio::time::sleep(interval + Duration::from_millis(20)).await;
    assert_eq!(
        svc.sweep_stale_tracked_changes(&mut memory, interval, None)
            .await,
        1,
        "pass after full interval since observation confirms and deletes"
    );
    assert!(paths(&svc, &ws).await.is_empty());
    assert!(memory.is_empty());
}
