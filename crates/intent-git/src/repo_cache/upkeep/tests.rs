use std::path::Path;
use std::time::{Duration, SystemTime};

use super::*;
use crate::repo_cache::{ensure_cached_repo, forget_fresh};
use crate::testutil::{commit_file, init_repo};

fn file_url(path: &Path) -> String {
    format!("file://{}", path.display())
}

/// An origin whose `target/` is git-ignored, as a build output folder is.
fn origin_with_ignored_target(tag: &str) -> crate::testutil::TempDir {
    let origin = init_repo(tag);
    commit_file(origin.path(), ".gitignore", "target/\n");
    commit_file(origin.path(), "a.txt", "one\n");
    origin
}

#[test]
fn list_skips_upkeep_folders_the_qualified_cache_files_and_symlinks() {
    let root = tempfile::tempdir().unwrap();
    for dir in [
        "acme/widget",
        "acme/gadget",
        ".staging/acme/widget-1",
        ".trash/x",
        ".warm-state/acme",
        ".evicted/acme",
        "qualified/0123abcd",
    ] {
        std::fs::create_dir_all(root.path().join(dir)).unwrap();
    }
    std::fs::write(root.path().join("acme/notes.txt"), "file").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(root.path().join("acme"), root.path().join("linked")).unwrap();

    let slots: Vec<_> = list_cache_slots(root.path())
        .into_iter()
        .map(|s| format!("{}/{}", s.owner, s.repo))
        .collect();
    assert_eq!(slots, ["acme/gadget", "acme/widget"]);
    assert!(list_cache_slots(&root.path().join("missing")).is_empty());
}

#[test]
fn warm_state_round_trips_and_ages() {
    let root = tempfile::tempdir().unwrap();
    assert_eq!(read_warm_state(root.path(), "Acme", "Widget"), None);
    write_warm_state(root.path(), "Acme", "Widget", false);
    let state = read_warm_state(root.path(), "acme", "widget").expect("case-folded key");
    assert!(!state.holds_output);
    let now = SystemTime::now();
    assert!(!state.is_older_than(Duration::from_secs(3600), now));
    assert!(state.is_older_than(Duration::from_secs(3600), now + Duration::from_secs(3601)));
    clear_warm_state(root.path(), "acme", "widget");
    assert_eq!(read_warm_state(root.path(), "acme", "widget"), None);
}

/// A published warm replaces the slot with the staged clone (ignored output
/// included), records the warm, and a later create-path refresh keeps the
/// ignored output while still dropping untracked pollution.
#[tokio::test]
async fn publish_swaps_in_the_warmed_clone_and_refresh_keeps_its_output() {
    let origin = origin_with_ignored_target("upkeep-publish");
    let root = tempfile::tempdir().unwrap();
    let url = file_url(origin.path());
    let slot = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
        .await
        .unwrap();
    std::fs::write(slot.join("old-only"), "old slot").unwrap();

    commit_file(origin.path(), "a.txt", "two\n");
    let staged = stage_fresh_clone(root.path(), "Acme", "Widget", &url, None)
        .await
        .unwrap();
    let staged_path = staged.path().to_path_buf();
    assert!(staged_path.starts_with(root.path().join(".staging")));
    std::fs::create_dir_all(staged_path.join("target")).unwrap();
    std::fs::write(staged_path.join("target/artifact"), "built").unwrap();
    publish_staged_clone(staged).await.unwrap();

    assert!(!staged_path.exists());
    assert!(!slot.join("old-only").exists(), "the old slot is replaced");
    assert_eq!(
        std::fs::read_to_string(slot.join("a.txt")).unwrap(),
        "two\n"
    );
    assert_eq!(
        std::fs::read_to_string(slot.join("target/artifact")).unwrap(),
        "built"
    );
    assert!(read_warm_state(root.path(), "acme", "widget").is_some_and(|s| s.holds_output));
    assert!(
        !std::fs::read_dir(root.path().join(".trash")).is_ok_and(|mut d| d.next().is_some()),
        "the old slot is deleted after the swap"
    );

    std::fs::write(slot.join("stray.txt"), "untracked").unwrap();
    commit_file(origin.path(), "a.txt", "three\n");
    forget_fresh(&slot);
    ensure_cached_repo(root.path(), &url, "acme", "widget", None)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(slot.join("a.txt")).unwrap(),
        "three\n"
    );
    assert!(
        slot.join("target/artifact").exists(),
        "warm output survives refresh"
    );
    assert!(
        !slot.join("stray.txt").exists(),
        "untracked files are still cleaned"
    );
}

/// Without a successful warm, refresh still restores a pristine slot
/// (ignored files removed), and a re-clone forgets an earlier warm.
#[tokio::test]
async fn unwarmed_refresh_drops_ignored_files_and_reclone_forgets_the_warm() {
    let origin = origin_with_ignored_target("upkeep-unwarmed");
    let other = origin_with_ignored_target("upkeep-unwarmed-other");
    let root = tempfile::tempdir().unwrap();
    let url = file_url(origin.path());
    let slot = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
        .await
        .unwrap();
    std::fs::create_dir_all(slot.join("target")).unwrap();
    std::fs::write(slot.join("target/artifact"), "stale").unwrap();
    forget_fresh(&slot);
    ensure_cached_repo(root.path(), &url, "acme", "widget", None)
        .await
        .unwrap();
    assert!(!slot.join("target/artifact").exists());

    write_warm_state(root.path(), "acme", "widget", true);
    forget_fresh(&slot);
    ensure_cached_repo(root.path(), &file_url(other.path()), "acme", "widget", None)
        .await
        .unwrap();
    assert_eq!(read_warm_state(root.path(), "acme", "widget"), None);
}

#[tokio::test]
async fn a_dropped_staged_clone_is_deleted() {
    let origin = origin_with_ignored_target("upkeep-drop");
    let root = tempfile::tempdir().unwrap();
    let staged = stage_fresh_clone(
        root.path(),
        "acme",
        "widget",
        &file_url(origin.path()),
        None,
    )
    .await
    .unwrap();
    let path = staged.path().to_path_buf();
    assert!(path.join("a.txt").exists());
    drop(staged);
    assert!(!path.exists());
}

#[tokio::test]
async fn a_failed_clone_leaves_nothing_staged() {
    let root = tempfile::tempdir().unwrap();
    let missing = root.path().join("no-such-origin");
    let err = stage_fresh_clone(root.path(), "acme", "widget", &file_url(&missing), None)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Internal(_)), "{err}");
    let staged = root.path().join(".staging/acme");
    assert!(!std::fs::read_dir(&staged).is_ok_and(|mut d| d.next().is_some()));
}

/// Eviction refuses a slot another cache operation holds or one ensured
/// within the grace period; otherwise it deletes the slot, its warm state
/// and the emptied owner folder.
#[tokio::test]
async fn evict_respects_the_lock_and_the_grace_period() {
    let origin = origin_with_ignored_target("upkeep-evict");
    let root = tempfile::tempdir().unwrap();
    let path = ensure_cached_repo(
        root.path(),
        &file_url(origin.path()),
        "acme",
        "widget",
        None,
    )
    .await
    .unwrap();
    write_warm_state(root.path(), "acme", "widget", true);
    let slot = list_cache_slots(root.path()).remove(0);
    assert_eq!(slot.identity(), RepoRef::new("Acme", "Widget"));
    assert_eq!(slot.origin_url(), Some(file_url(origin.path())));

    assert_eq!(
        evict_cached_repo(root.path(), &slot, Duration::from_secs(3600))
            .await
            .unwrap(),
        EvictOutcome::RecentlyUsed
    );
    forget_fresh(&path);
    {
        let lock = lock_for(&path);
        let _held = lock.lock().await;
        assert_eq!(
            evict_cached_repo(root.path(), &slot, Duration::from_secs(3600))
                .await
                .unwrap(),
            EvictOutcome::Busy
        );
    }
    assert!(path.exists());

    assert_eq!(
        evict_cached_repo(root.path(), &slot, Duration::from_secs(3600))
            .await
            .unwrap(),
        EvictOutcome::Evicted
    );
    assert!(!path.exists());
    assert!(
        !root.path().join("acme").exists(),
        "empty owner folder removed"
    );
    assert_eq!(read_warm_state(root.path(), "acme", "widget"), None);
    assert_eq!(
        evicted_origin_url(root.path(), "Acme", "Widget"),
        Some(file_url(origin.path())),
        "the clone URL stays so a revive can clone the cache again"
    );
}

#[test]
fn leftovers_are_removed() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join(".staging/acme/widget-1")).unwrap();
    std::fs::create_dir_all(root.path().join(".trash/x")).unwrap();
    std::fs::create_dir_all(root.path().join("acme/widget")).unwrap();
    remove_upkeep_leftovers(root.path());
    assert!(!root.path().join(".staging").exists());
    assert!(!root.path().join(".trash").exists());
    assert!(root.path().join("acme/widget").exists());
}

/// A slot made before the cache key was case-folded keeps its on-disk
/// casing; eviction must still see the folded lock a create holds.
#[tokio::test]
async fn evict_uses_the_folded_lock_of_a_case_variant_slot() {
    let origin = origin_with_ignored_target("upkeep-case");
    let root = tempfile::tempdir().unwrap();
    let on_disk = root.path().join("Acme").join("Widget");
    std::fs::create_dir_all(on_disk.parent().unwrap()).unwrap();
    git2::Repository::clone(&file_url(origin.path()), &on_disk).unwrap();
    let slot = list_cache_slots(root.path()).remove(0);
    assert_eq!(slot.path, on_disk);

    let folded = crate::repo_cache::cache_path_for(root.path(), "Acme", "Widget");
    let lock = lock_for(&folded);
    let held = lock.lock().await;
    assert_eq!(
        evict_cached_repo(root.path(), &slot, Duration::from_secs(3600))
            .await
            .unwrap(),
        EvictOutcome::Busy
    );
    drop(held);
    assert!(on_disk.exists());
}

/// Once the swap is done, an old slot that cannot be deleted does not turn
/// the warm into a failure.
#[cfg(unix)]
#[tokio::test]
async fn publish_succeeds_when_the_old_slot_cannot_be_deleted() {
    use std::os::unix::fs::PermissionsExt;
    let origin = origin_with_ignored_target("upkeep-trash");
    let root = tempfile::tempdir().unwrap();
    let url = file_url(origin.path());
    let slot = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
        .await
        .unwrap();
    let locked = slot.join("target/locked");
    std::fs::create_dir_all(&locked).unwrap();
    std::fs::write(locked.join("file"), "x").unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o500)).unwrap();

    let staged = stage_fresh_clone(root.path(), "acme", "widget", &url, None)
        .await
        .unwrap();
    let result = publish_staged_clone(staged).await;
    for dir in std::fs::read_dir(root.path().join(".trash"))
        .unwrap()
        .flatten()
    {
        let _ = std::fs::set_permissions(
            dir.path().join("target/locked"),
            std::fs::Permissions::from_mode(0o700),
        );
    }
    result.expect("the swap succeeded");
    assert!(read_warm_state(root.path(), "acme", "widget").is_some_and(|s| s.holds_output));
    assert!(
        !slot.join("target/locked").exists(),
        "the new clone is in place"
    );
}
