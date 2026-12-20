//! The container image smoke test (`packaging/server/smoke.sh`) starts
//! `intentd-accounts serve` with a fixed set of variables. This reads that
//! set from the script and checks the settings it gives are accepted and
//! its keyring loads, so a new required setting cannot break the smoke
//! test unnoticed again (it once started with no keyring at all).
#![cfg(feature = "postgres")]

use std::collections::HashMap;

use base64::Engine as _;
use intent_accounts::env::{KeySource, ServeSettings, KEY_ENV, KEY_ID_ENV};
use intentd_test_support::source_lint::workspace_root;

fn smoke_script() -> String {
    let path = workspace_root().join("packaging/server/smoke.sh");
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// Shell variables the script assigns: a random key for each
/// `$(openssl rand -base64 32)`, the default of each `${VAR:-default}`,
/// a plain literal as is, and a placeholder for anything else.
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
        } else if !value.contains('$') {
            value.trim_matches('"').to_owned()
        } else {
            "smoke-placeholder".to_owned()
        };
        vars.insert(name.to_owned(), value);
    }
    vars
}

/// `value` with each `$name` replaced from `vars`. A name runs to the
/// first character that cannot be in one, so `$key` never matches the
/// start of `$key_id`; an unknown or braced variable fails.
fn expand(value: &str, vars: &HashMap<String, String>) -> String {
    let mut out = String::new();
    let mut rest = value;
    while let Some(dollar) = rest.find('$') {
        out.push_str(&rest[..dollar]);
        let after = &rest[dollar + 1..];
        let len = after
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(after.len());
        let name = &after[..len];
        let expanded = vars
            .get(name)
            .unwrap_or_else(|| panic!("{value}: no variable ${name} assigned in smoke.sh"));
        out.push_str(expanded);
        rest = &after[len..];
    }
    out.push_str(rest);
    out
}

/// The `-e` / `--env` `NAME=VALUE` pairs of the `intentd-accounts serve`
/// container, with shell variables expanded. Reads words, not lines, so
/// several pairs on one line or a pair after its flag on the next line
/// both count.
fn serve_env(script: &str) -> HashMap<String, String> {
    let vars = shell_vars(script);
    let start = script
        .find("step \"intentd-accounts serve\"")
        .expect("smoke.sh starts intentd-accounts serve");
    let block = &script[start..];
    let block = &block[..block.find("wait_for").expect("then waits for it")];
    let mut words = block.split_whitespace().filter(|word| *word != "\\");
    let mut env = HashMap::new();
    while let Some(word) = words.next() {
        let pair = if word == "-e" || word == "--env" {
            words.next().expect("a flag takes NAME=VALUE")
        } else if let Some(pair) = word
            .strip_prefix("--env=")
            .or_else(|| word.strip_prefix("-e="))
        {
            pair
        } else {
            assert!(
                !word.starts_with("-e") && !word.starts_with("--env"),
                "unparsed docker env flag {word:?} in smoke.sh"
            );
            continue;
        };
        let (name, value) = pair
            .split_once('=')
            .unwrap_or_else(|| panic!("{pair:?}: expected NAME=VALUE"));
        env.insert(name.to_owned(), expand(value.trim_matches('"'), &vars));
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

#[test]
fn the_parser_reads_every_env_flag_form_and_whole_variable_names() {
    let script = "key=one\nkey_id=two\nstep \"intentd-accounts serve\"\n\
        docker run -d -e A=\"$key_id\" -e B=$key \\\n  --env C=x --env=D=\"$key:$key_id\" -e=E=y \\\n  -e\n  F=z img\n\
        wait_for x\n";
    let env = serve_env(script);
    let want: HashMap<String, String> = [
        ("A", "two"),
        ("B", "one"),
        ("C", "x"),
        ("D", "one:two"),
        ("E", "y"),
        ("F", "z"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect();
    assert_eq!(env, want);
}
