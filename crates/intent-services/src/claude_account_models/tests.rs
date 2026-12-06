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
    assert!(text.contains("/login"));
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
