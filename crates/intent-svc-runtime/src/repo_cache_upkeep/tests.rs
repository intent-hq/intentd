//! Repo cache upkeep against real clones, a real warm script and a real
//! store: warm the slots live workspaces use, delete the others, keep the
//! old copy when a warm fails, and do nothing on an orchestrator.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use intent_core::{WorkspaceId, WorkspaceStatus};
use intent_git::repo_cache::{cache_path_for, cache_root_for};
use intent_services::feature_api::test_support::{fixtures, test_tempdir};

use super::*;
use crate::test_runtime::setup_lifecycle_services;

const WARM: &str = r#"mkdir -p target && echo "warm $INTENT_REPO_CACHE_WARM" > target/artifact"#;

fn file_url(path: &Path) -> String {
    format!("file://{}", path.display())
}

/// Commit every file under `path` (a git repo) to HEAD.
fn commit_all(path: &Path, message: &str) {
    let repo = git2::Repository::open(path).unwrap();
    let mut index = repo.index().unwrap();
    index
        .add_all(["*"].iter(), git2::IndexAddOption::DEFAULT, None)
        .unwrap();
    index.write().unwrap();
    let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
    let sig = git2::Signature::now("Tester", "t@e.dev").unwrap();
    let parent = repo.head().ok().and_then(|h| h.peel_to_commit().ok());
    let parents: Vec<_> = parent.iter().collect();
    repo.commit(Some("HEAD"), &sig, &sig, message, &tree, &parents)
        .unwrap();
}

/// Set (or drop) the origin's `cacheWarmScript` and commit.
fn set_warm_script(origin: &Path, script: Option<&str>) {
    let config = match script {
        Some(script) => serde_json::json!({ "cacheWarmScript": script }),
        None => serde_json::json!({}),
    };
    std::fs::create_dir_all(origin.join(".intent")).unwrap();
    std::fs::write(
        origin.join(".intent/config.json"),
        serde_json::to_string_pretty(&config).unwrap(),
    )
    .unwrap();
    commit_all(origin, "chore: warm script");
}

/// An origin repo at `<base>/origins/<owner>/<repo>` (so its URL's last two
/// segments are `<owner>/<repo>`) with an ignored `target/`.
fn origin(base: &Path, owner: &str, repo: &str, script: Option<&str>) -> PathBuf {
    let path = base.join("origins").join(owner).join(repo);
    std::fs::create_dir_all(&path).unwrap();
    git2::Repository::init(&path).unwrap();
    std::fs::write(path.join(".gitignore"), "target/\n").unwrap();
    std::fs::write(path.join("a.txt"), "one\n").unwrap();
    commit_all(&path, "chore: init");
    set_warm_script(&path, script);
    path
}

/// A cache slot cloned straight from `origin`, as an earlier create left it.
fn cached(cache_root: &Path, owner: &str, repo: &str, origin: &Path) -> PathBuf {
    let slot = cache_path_for(cache_root, owner, repo);
    git2::Repository::clone(&file_url(origin), &slot).unwrap();
    slot
}

async fn insert(services: &Services, id: &str, edit: impl FnOnce(&mut intent_core::Workspace)) {
    let mut ws = fixtures::workspace(&WorkspaceId::from_string(id));
    edit(&mut ws);
    services.store().insert_workspace(&ws).await.unwrap();
}

#[tokio::test]
async fn upkeep_warms_live_repos_evicts_unused_ones_and_keeps_a_copy_when_a_warm_fails() {
    let base = test_tempdir("repo-cache-upkeep-");
    let ws_root = base.path().join("workspaces");
    std::fs::create_dir_all(&ws_root).unwrap();
    let cache_root = cache_root_for(&ws_root);
    let (services, _bus, _db) = setup_lifecycle_services(ws_root.clone()).await;

    let widget_origin = origin(base.path(), "acme", "widget", Some(WARM));
    let gadget_origin = origin(base.path(), "acme", "gadget", None);
    let orphan_origin = origin(base.path(), "acme", "orphan", Some(WARM));
    let shelved_origin = origin(base.path(), "acme", "shelved", Some(WARM));
    let widget = cached(&cache_root, "acme", "widget", &widget_origin);
    let gadget = cached(&cache_root, "acme", "gadget", &gadget_origin);
    let orphan = cached(&cache_root, "acme", "orphan", &orphan_origin);
    let shelved = cached(&cache_root, "acme", "shelved", &shelved_origin);

    // Live by its persisted GitHub identity (any casing).
    insert(&services, "ws-widget", |ws| {
        ws.repository_owner = Some("Acme".into());
        ws.repository_name = Some("Widget".into());
    })
    .await;
    // Live by its checkout's origin (a non-GitHub forge has no owner/name).
    let checkout = base.path().join("checkouts").join("gadget");
    git2::Repository::clone(&file_url(&gadget_origin), &checkout).unwrap();
    insert(&services, "ws-gadget", |ws| {
        ws.worktree_path = Some(checkout.to_string_lossy().into_owned());
    })
    .await;
    // Archived only: not live.
    insert(&services, "ws-shelved", |ws| {
        ws.repository_owner = Some("acme".into());
        ws.repository_name = Some("shelved".into());
        ws.archived = true;
        ws.status = WorkspaceStatus::Archived;
    })
    .await;

    let now = SystemTime::now();
    let report = services.run_repo_cache_upkeep(now).await;
    assert_eq!(report.warmed, ["acme/widget"]);
    assert!(report.warm_failed.is_empty(), "{report:?}");
    assert_eq!(report.evicted, ["acme/orphan", "acme/shelved"]);
    assert_eq!(
        std::fs::read_to_string(widget.join("target/artifact")).unwrap(),
        "warm 1\n"
    );
    assert!(
        gadget.join("a.txt").exists(),
        "a live repo without a script stays"
    );
    assert!(!gadget.join("target").exists());
    assert!(!orphan.exists() && !shelved.exists());
    assert!(upkeep::read_warm_state(&cache_root, "acme", "widget").is_some_and(|s| s.holds_output));
    assert!(
        !cache_root
            .join(".staging/acme")
            .read_dir()
            .unwrap()
            .any(|_| true),
        "no staged clone is left behind"
    );

    // Within the interval: nothing to do.
    assert_eq!(
        services.run_repo_cache_upkeep(now).await,
        UpkeepReport::default()
    );

    // A day later the script fails: the warmed copy stays in place. The
    // gadget repository added a script since its cache was cloned: the
    // upkeep reads the default branch, not the cached copy, and warms it.
    set_warm_script(&widget_origin, Some("exit 3"));
    set_warm_script(&gadget_origin, Some(WARM));
    let report = services
        .run_repo_cache_upkeep(now + Duration::from_secs(25 * 3600))
        .await;
    assert_eq!(report.warm_failed, ["acme/widget"]);
    assert_eq!(report.warmed, ["acme/gadget"]);
    assert_eq!(
        std::fs::read_to_string(gadget.join("target/artifact")).unwrap(),
        "warm 1\n"
    );
    assert_eq!(
        std::fs::read_to_string(widget.join("target/artifact")).unwrap(),
        "warm 1\n"
    );
    assert!(upkeep::read_warm_state(&cache_root, "acme", "widget").is_some_and(|s| s.holds_output));

    // The next day it works again, from a fresh clone of the new tip.
    std::fs::write(widget_origin.join("a.txt"), "two\n").unwrap();
    set_warm_script(
        &widget_origin,
        Some("mkdir -p target && cat a.txt > target/artifact"),
    );
    let report = services
        .run_repo_cache_upkeep(now + Duration::from_secs(50 * 3600))
        .await;
    assert_eq!(report.warmed, ["acme/gadget", "acme/widget"]);
    assert_eq!(
        std::fs::read_to_string(widget.join("target/artifact")).unwrap(),
        "two\n"
    );

    // The script is removed: the slot no longer counts as warmed, so the
    // next create-path refresh drops the stale output again.
    set_warm_script(&widget_origin, None);
    let report = services
        .run_repo_cache_upkeep(now + Duration::from_secs(75 * 3600))
        .await;
    assert!(
        !report.warmed.contains(&"acme/widget".to_string()),
        "{report:?}"
    );
    assert!(upkeep::read_warm_state(&cache_root, "acme", "widget").is_some_and(|s| !s.holds_output));
}

#[tokio::test]
async fn zero_hours_turns_warming_off_but_still_evicts() {
    let base = test_tempdir("repo-cache-upkeep-off-");
    let ws_root = base.path().join("workspaces");
    std::fs::create_dir_all(&ws_root).unwrap();
    let cache_root = cache_root_for(&ws_root);
    let config = base.path().join("config.toml");
    std::fs::write(&config, "[workspace]\nrepoCacheRefreshHours = 0\n").unwrap();
    let registry =
        std::sync::Arc::new(intent_services::feature_api::SettingsRegistry::load(&config).unwrap());
    let (services, _bus, _db) = setup_lifecycle_services(ws_root.clone()).await;
    let services = services.with_settings_registry(registry);

    let live_origin = origin(base.path(), "acme", "widget", Some(WARM));
    let unused_origin = origin(base.path(), "acme", "orphan", None);
    let live = cached(&cache_root, "acme", "widget", &live_origin);
    let unused = cached(&cache_root, "acme", "orphan", &unused_origin);
    insert(&services, "ws-widget", |ws| {
        ws.repository_owner = Some("acme".into());
        ws.repository_name = Some("widget".into());
    })
    .await;

    let report = services.run_repo_cache_upkeep(SystemTime::now()).await;
    assert!(report.warmed.is_empty(), "{report:?}");
    assert_eq!(report.evicted, ["acme/orphan"]);
    assert!(live.exists() && !live.join("target").exists());
    assert!(!unused.exists());
}

#[tokio::test]
async fn an_orchestrator_never_touches_the_cache() {
    let base = test_tempdir("repo-cache-upkeep-orch-");
    let ws_root = base.path().join("workspaces");
    std::fs::create_dir_all(&ws_root).unwrap();
    let cache_root = cache_root_for(&ws_root);
    let (services, _bus, _db) = setup_lifecycle_services(ws_root.clone()).await;
    let services = services.with_orchestrator_mode(true);
    let unused_origin = origin(base.path(), "acme", "orphan", Some(WARM));
    let unused = cached(&cache_root, "acme", "orphan", &unused_origin);

    assert!(!services.repo_cache_upkeep_allowed());
    assert_eq!(
        services.run_repo_cache_upkeep(SystemTime::now()).await,
        UpkeepReport::default()
    );
    assert!(unused.exists());
    services
        .spawn_repo_cache_upkeep_loop()
        .await
        .expect("the orchestrator's upkeep task is a finished no-op");
}

/// Dropping a running warm (the daemon stops mid-build) kills the script's
/// whole process group, not only its shell, before the clone is deleted.
#[tokio::test]
async fn a_dropped_warm_kills_the_whole_process_tree() {
    let dir = test_tempdir("repo-cache-upkeep-kill-");
    let pid_file = dir.path().join("child.pid");
    let script = format!("sleep 600 & echo $! > '{}'; wait", pid_file.display());
    let work = dir.path().to_path_buf();
    let run = tokio::spawn(async move { run_warm_script("acme/widget", &work, &script).await });
    let pid = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            loop {
                if let Some(pid) = std::fs::read_to_string(&pid_file)
                    .ok()
                    .and_then(|s| s.trim().parse::<i32>().ok())
                {
                    return pid;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("the script starts its background child");
    run.abort();
    let _ = run.await;
    let alive =
        || nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok() && !is_zombie(pid);
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while alive() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("the background build process is killed with the warm");
}

/// A killed child stays a zombie until its parent (here `init`, once the
/// shell is gone) reaps it; it no longer runs.
fn is_zombie(pid: i32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .and_then(|stat| {
            stat.rsplit_once(')')
                .map(|(_, rest)| rest.trim_start().starts_with('Z'))
        })
        .unwrap_or(false)
}
