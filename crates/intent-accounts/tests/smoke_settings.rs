//! The container image smoke test (`packaging/server/smoke.sh`) starts
//! `intentd-accounts serve` with a fixed set of variables. This reads that
//! set from the script and checks the settings it gives are accepted and
//! its keyring loads, so a new required setting cannot break the smoke
//! test unnoticed again (it once started with no keyring at all).
#![cfg(feature = "postgres")]

use std::collections::HashMap;
use std::path::PathBuf;

use base64::Engine as _;
use intent_accounts::env::{KeySource, ServeSettings, KEY_ENV, KEY_ID_ENV};

fn smoke_script() -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../packaging/server/smoke.sh");
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// Shell variables the script assigns: a random key for each
/// `$(openssl rand -base64 32)`, the default of each `${VAR:-default}`.
fn shell_vars(script: &str) -> HashMap<String, String> {
    let random_key = base64::engine::general_purpose::STANDARD.encode([7u8; 32]);
    let mut vars = HashMap::new();
    for line in script.lines() {
        let Some((name, value)) = line.split_once('=') else {
            continue;
        };
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            continue;
        }
        let value = if value.starts_with("$(openssl rand -base64 32)") {
            random_key.clone()
        } else if let Some(default) = value
            .strip_prefix("${")
            .and_then(|v| v.split_once(":-"))
            .and_then(|(_, rest)| rest.strip_suffix('}'))
        {
            default.to_owned()
        } else {
            "smoke-placeholder".to_owned()
        };
        vars.insert(name.to_owned(), value);
    }
    vars
}

/// The `-e NAME=VALUE` pairs of the `intentd-accounts serve` container,
/// with shell variables expanded.
fn serve_env(script: &str) -> HashMap<String, String> {
    let vars = shell_vars(script);
    let start = script
        .find("step \"intentd-accounts serve\"")
        .expect("smoke.sh starts intentd-accounts serve");
    let block = &script[start..];
    let block = &block[..block.find("wait_for").expect("then waits for it")];
    let mut env = HashMap::new();
    for line in block.lines() {
        let Some(pair) = line.trim().strip_prefix("-e ") else {
            continue;
        };
        let pair = pair.trim_end_matches('\\').trim();
        let (name, value) = pair.split_once('=').expect("-e NAME=VALUE");
        let mut value = value.trim_matches('"').to_owned();
        for (var, expanded) in &vars {
            value = value.replace(&format!("${var}"), expanded);
        }
        assert!(!value.contains('$'), "{name}: unexpanded {value}");
        env.insert(name.to_owned(), value);
    }
    env
}

#[test]
fn the_smoke_test_settings_are_accepted_and_their_keyring_loads() {
    let env = serve_env(&smoke_script());
    let settings = ServeSettings::from_env(|name| env.get(name).cloned())
        .unwrap_or_else(|e| panic!("smoke.sh settings refused: {e}"));
    assert!(
        matches!(settings.keys, KeySource::Inline { .. }),
        "the image runs as a non-root user, so the smoke test passes its key inline: {:?}",
        settings.keys
    );
    settings
        .keys
        .load()
        .unwrap_or_else(|e| panic!("smoke.sh keyring: {e}"));
}

#[test]
fn an_inline_key_must_be_32_bytes_of_base64() {
    let base = [
        ("INTENTD_ACCOUNTS_GITHUB_CLIENT_ID", "id".to_owned()),
        ("INTENTD_ACCOUNTS_GITHUB_CLIENT_SECRET", "s".to_owned()),
        (KEY_ID_ENV, "k1".to_owned()),
    ];
    let short = base64::engine::general_purpose::STANDARD.encode([1u8; 16]);
    for bad in ["not base64!".to_owned(), short] {
        let mut env: HashMap<&str, String> = base.iter().cloned().collect();
        env.insert(KEY_ENV, bad.clone());
        let settings = ServeSettings::from_env(|name| env.get(name).cloned()).unwrap();
        let error = settings.keys.load().map(|_| ()).unwrap_err();
        assert!(error.contains(KEY_ENV), "{error}");
        assert!(
            !error.contains(&bad),
            "the error must not echo the key: {error}"
        );
    }
}
