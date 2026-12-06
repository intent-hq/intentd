use super::*;
use std::ffi::OsString;
use std::path::PathBuf;

const DAY: u64 = 24 * 60 * 60 * 1000;
const NOW: u64 = 1_796_526_569_372;

fn env<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<OsString> + 'a {
    move |key| {
        pairs
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| OsString::from(v))
    }
}

fn config(answered_at: Option<u64>, options: &str) -> String {
    match answered_at {
        Some(at) => format!(
            r#"{{"additionalModelOptionsAnsweredAt":{at},"additionalModelOptionsCache":{options}}}"#
        ),
        None => format!(r#"{{"additionalModelOptionsCache":{options}}}"#),
    }
}

const FABLE: &str = r#"[{"value":"claude-fable-5-1[1m]","label":"Fable"}]"#;

#[test]
fn token_only_launch_reads_home_config() {
    let check = AccountModelsCheck::from_env(env(&[
        ("CLAUDE_CODE_OAUTH_TOKEN", "tok"),
        ("HOME", "/home/u"),
    ]))
    .expect("a token-only launch cannot refresh account models");
    assert_eq!(check.config_file, PathBuf::from("/home/u/.claude.json"));
}

#[test]
fn claude_config_dir_wins_over_home() {
    let check = AccountModelsCheck::from_env(env(&[
        ("CLAUDE_CODE_OAUTH_TOKEN", "tok"),
        ("CLAUDE_CONFIG_DIR", "/profiles/work"),
        ("HOME", "/home/u"),
    ]))
    .unwrap();
    assert_eq!(
        check.config_file,
        PathBuf::from("/profiles/work/.claude.json")
    );
}

#[test]
fn other_credentials_or_platforms_skip_the_check() {
    for extra in [
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
        "CLAUDE_CODE_USE_BEDROCK",
        "CLAUDE_CODE_USE_VERTEX",
        "CLAUDE_CODE_USE_FOUNDRY",
    ] {
        let pairs = [
            ("CLAUDE_CODE_OAUTH_TOKEN", "tok"),
            ("HOME", "/home/u"),
            (extra, "1"),
        ];
        assert!(
            AccountModelsCheck::from_env(env(&pairs)).is_none(),
            "{extra} must skip the check"
        );
    }
}

#[test]
fn full_sign_in_or_empty_token_skips_the_check() {
    assert!(AccountModelsCheck::from_env(env(&[("HOME", "/home/u")])).is_none());
    assert!(AccountModelsCheck::from_env(env(&[
        ("CLAUDE_CODE_OAUTH_TOKEN", ""),
        ("HOME", "/home/u")
    ]))
    .is_none());
}

#[test]
fn no_config_location_skips_the_check() {
    assert!(AccountModelsCheck::from_env(env(&[("CLAUDE_CODE_OAUTH_TOKEN", "tok")])).is_none());
}

#[test]
fn old_saved_account_models_are_stale() {
    assert_eq!(
        stale_days(&config(Some(NOW - 25 * DAY), FABLE), NOW),
        Some(25)
    );
    assert_eq!(
        stale_days(&config(Some(NOW - STALE_AFTER_MS), FABLE), NOW),
        Some(14)
    );
}

#[test]
fn recent_missing_or_empty_answers_are_not_stale() {
    assert_eq!(stale_days(&config(Some(NOW - 3 * DAY), FABLE), NOW), None);
    assert_eq!(stale_days(&config(Some(NOW + DAY), FABLE), NOW), None);
    assert_eq!(stale_days(&config(None, FABLE), NOW), None);
    assert_eq!(stale_days(&config(Some(NOW - 25 * DAY), "[]"), NOW), None);
    assert_eq!(stale_days(&config(Some(NOW - 25 * DAY), "null"), NOW), None);
    assert_eq!(stale_days("not json", NOW), None);
    assert_eq!(stale_days("[]", NOW), None);
}

#[test]
fn warning_fits_the_picker_row_and_names_the_fix() {
    let text = warning_text(1000);
    assert!(text.chars().count() <= 160, "{} chars: {text}", text.len());
    assert!(text.contains("1000 days"));
    assert!(text.contains("CLAUDE_CODE_OAUTH_TOKEN"));
    assert!(text.contains("Refresh the model list"));
}

#[tokio::test]
async fn warning_reads_the_launch_config_file() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().to_str().unwrap().to_owned();
    let pairs = [("CLAUDE_CODE_OAUTH_TOKEN", "tok"), ("HOME", home.as_str())];
    let check = AccountModelsCheck::from_env(env(&pairs)).unwrap();
    assert_eq!(check.warning(NOW).await, None, "missing file");

    std::fs::write(
        dir.path().join(".claude.json"),
        config(Some(NOW - 25 * DAY), FABLE),
    )
    .unwrap();
    assert_eq!(check.warning(NOW).await, Some(warning_text(25)));

    std::fs::write(
        dir.path().join(".claude.json"),
        config(Some(NOW - DAY), FABLE),
    )
    .unwrap();
    assert_eq!(check.warning(NOW).await, None, "refreshed by a sign-in");
}

fn check_in(dir: &std::path::Path) -> AccountModelsCheck {
    AccountModelsCheck {
        config_file: dir.join(".claude.json"),
    }
}

fn saved(dir: &std::path::Path) -> serde_json::Value {
    serde_json::from_str(&std::fs::read_to_string(dir.join(".claude.json")).unwrap()).unwrap()
}

#[tokio::test]
async fn refresh_clears_a_stale_saved_answer_and_keeps_everything_else() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join(".claude.json"),
        format!(
            r#"{{"numStartups":9,"oauthAccount":{{"accountUuid":"a"}},
                "additionalModelOptionsCache":{FABLE},
                "additionalModelOptionsAnsweredAt":{},"projects":{{}}}}"#,
            NOW - 25 * DAY
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            dir.path().join(".claude.json"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }

    assert!(check_in(dir.path()).clear_stale(NOW).await.unwrap());

    let after = saved(dir.path());
    let keys: Vec<_> = after.as_object().unwrap().keys().cloned().collect();
    assert_eq!(
        keys,
        ["numStartups", "oauthAccount", "projects"],
        "order kept"
    );
    assert_eq!(after["oauthAccount"]["accountUuid"], "a");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dir.path().join(".claude.json"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "the private mode survives");
    }
    assert_eq!(check_in(dir.path()).warning(NOW).await, None);
}

#[tokio::test]
async fn refresh_keeps_a_recent_or_unreadable_saved_answer() {
    let dir = tempfile::tempdir().unwrap();
    let check = check_in(dir.path());
    assert!(!check.clear_stale(NOW).await.unwrap(), "missing file");

    let recent = config(Some(NOW - DAY), FABLE);
    std::fs::write(dir.path().join(".claude.json"), &recent).unwrap();
    assert!(!check.clear_stale(NOW).await.unwrap());
    assert_eq!(
        std::fs::read_to_string(dir.path().join(".claude.json")).unwrap(),
        recent,
        "a recent answer from a full sign-in is left alone"
    );

    std::fs::write(dir.path().join(".claude.json"), "{ torn").unwrap();
    assert!(!check.clear_stale(NOW).await.unwrap());
    assert_eq!(
        std::fs::read_to_string(dir.path().join(".claude.json")).unwrap(),
        "{ torn"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn refresh_writes_through_a_symlinked_config() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real.json");
    std::fs::write(&real, config(Some(NOW - 25 * DAY), FABLE)).unwrap();
    std::os::unix::fs::symlink(&real, dir.path().join(".claude.json")).unwrap();

    assert!(check_in(dir.path()).clear_stale(NOW).await.unwrap());

    assert!(std::fs::symlink_metadata(dir.path().join(".claude.json"))
        .unwrap()
        .file_type()
        .is_symlink());
    let after: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&real).unwrap()).unwrap();
    assert!(after.get("additionalModelOptionsCache").is_none());
}

fn lock_dir(dir: &std::path::Path) -> PathBuf {
    dir.join(".claude.json.lock")
}

#[tokio::test]
async fn refresh_waits_for_claude_codes_config_lock_and_keeps_its_save() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(".claude.json");
    std::fs::write(&file, config(Some(NOW - 25 * DAY), FABLE)).unwrap();
    std::fs::create_dir(lock_dir(dir.path())).unwrap();

    let path = file.clone();
    let clearing = tokio::task::spawn_blocking(move || {
        clear_stale_at(&path, NOW, std::time::Duration::from_secs(600))
    });
    // Claude Code saves an unrelated change atomically under its lock, then releases it.
    let mut changed = saved(dir.path());
    changed["mcpServers"] = serde_json::json!({"docs": {"command": "docs-mcp"}});
    let mut tmp = tempfile::NamedTempFile::new_in(dir.path()).unwrap();
    std::io::Write::write_all(
        &mut tmp,
        serde_json::to_string(&changed).unwrap().as_bytes(),
    )
    .unwrap();
    tmp.persist(&file).unwrap();
    std::fs::remove_dir(lock_dir(dir.path())).unwrap();

    assert!(clearing.await.unwrap().unwrap());
    let after = saved(dir.path());
    assert_eq!(after["mcpServers"]["docs"]["command"], "docs-mcp");
    assert!(after.get("additionalModelOptionsCache").is_none());
    assert!(!lock_dir(dir.path()).exists(), "the lock is released");
}

#[tokio::test]
async fn refresh_gives_up_while_claude_code_holds_the_lock() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(".claude.json");
    let before = config(Some(NOW - 25 * DAY), FABLE);
    std::fs::write(&file, &before).unwrap();
    std::fs::create_dir(lock_dir(dir.path())).unwrap();

    let err = clear_stale_at(&file, NOW, std::time::Duration::ZERO).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
    assert_eq!(std::fs::read_to_string(&file).unwrap(), before);
    assert!(
        lock_dir(dir.path()).exists(),
        "another holder's lock is kept"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn refresh_takes_over_an_abandoned_lock() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(".claude.json");
    std::fs::write(&file, config(Some(NOW - 25 * DAY), FABLE)).unwrap();
    std::fs::create_dir(lock_dir(dir.path())).unwrap();
    let old = std::time::SystemTime::now() - LOCK_STALE - std::time::Duration::from_secs(5);
    std::fs::File::open(lock_dir(dir.path()))
        .unwrap()
        .set_modified(old)
        .unwrap();

    assert!(clear_stale_at(&file, NOW, std::time::Duration::ZERO).unwrap());
    assert!(!lock_dir(dir.path()).exists());
}

#[test]
fn a_refresh_that_outlives_its_lease_saves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(".claude.json");
    let before = config(Some(NOW - 25 * DAY), FABLE);
    std::fs::write(&file, &before).unwrap();

    let mut lock = ConfigLock::acquire(&file, std::time::Duration::ZERO).unwrap();
    lock.since = std::time::Instant::now().checked_sub(LOCK_STALE).unwrap();
    let err = rewrite_locked(&file, NOW, &lock).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    assert_eq!(std::fs::read_to_string(&file).unwrap(), before);
    drop(lock);
    assert!(!lock_dir(dir.path()).exists(), "its own lock is released");
}

#[cfg(unix)]
#[test]
fn a_stalled_refresh_keeps_its_successors_lock_and_save() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(".claude.json");
    std::fs::write(&file, config(Some(NOW - 25 * DAY), FABLE)).unwrap();

    let mut stalled = ConfigLock::acquire(&file, std::time::Duration::ZERO).unwrap();
    // It stops touching the lock; another writer takes it over and saves.
    let old = std::time::SystemTime::now() - LOCK_STALE - std::time::Duration::from_secs(5);
    std::fs::File::open(lock_dir(dir.path()))
        .unwrap()
        .set_modified(old)
        .unwrap();
    // As made that long ago: its stamp is the old folder's mtime. A stamp
    // from just now can equal the successor's folder mtime (both made in
    // one filesystem timestamp tick), so the stalled lock would still seem
    // to own the successor's folder.
    stalled.stamp = old;
    let successor = ConfigLock::acquire(&file, std::time::Duration::ZERO).unwrap();
    let mut changed = saved(dir.path());
    changed["mcpServers"] = serde_json::json!({"docs": {}});
    let successor_save = serde_json::to_string(&changed).unwrap();
    std::fs::write(&file, &successor_save).unwrap();

    let err = rewrite_locked(&file, NOW, &stalled).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    assert_eq!(std::fs::read_to_string(&file).unwrap(), successor_save);
    drop(stalled);
    assert!(
        lock_dir(dir.path()).exists(),
        "the successor's lock is kept"
    );
    assert!(successor.still_held());
    drop(successor);
    assert!(!lock_dir(dir.path()).exists());
}

#[cfg(unix)]
#[test]
fn a_stalled_refresh_detects_a_same_tick_proper_lockfile_takeover() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(".claude.json");
    std::fs::write(&file, config(Some(NOW - 25 * DAY), FABLE)).unwrap();

    let stalled = ConfigLock::acquire(&file, std::time::Duration::ZERO).unwrap();
    // Simulate Claude Code's proper-lockfile reclaiming the stale lock with
    // `rmdir` + `mkdir` inside the exact same coarse filesystem mtime tick.
    std::fs::remove_dir(lock_dir(dir.path())).expect("lock dir must stay empty for rmdir");
    std::fs::create_dir(lock_dir(dir.path())).unwrap();
    std::fs::File::open(lock_dir(dir.path()))
        .unwrap()
        .set_modified(stalled.stamp)
        .unwrap();
    let mut changed = saved(dir.path());
    changed["mcpServers"] = serde_json::json!({"docs": {}});
    let successor_save = serde_json::to_string(&changed).unwrap();
    std::fs::write(&file, &successor_save).unwrap();

    let err = rewrite_locked(&file, NOW, &stalled).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    assert_eq!(std::fs::read_to_string(&file).unwrap(), successor_save);
    drop(stalled);
    assert!(
        lock_dir(dir.path()).exists(),
        "the successor's same-tick lock is kept"
    );
    std::fs::remove_dir(lock_dir(dir.path())).unwrap();
}
