//! Guard: the cloud server crates spell no `intentapp.dev` name outside
//! `intent-cloud-auth/src/names.rs`, so staging (same binaries, other
//! names) is configured in one place. Read the name from
//! `intent_cloud_auth::names` instead; tests use example domains.

use std::path::{Path, PathBuf};

/// The server crates whose `src/` is checked.
const CRATES: &[&str] = &[
    "intent-accounts",
    "intent-cloud-auth",
    "intentd-router",
    "intentd-server",
];

/// The defaults module: the only file allowed the production names.
const DEFAULTS: &str = "intent-cloud-auth/src/names.rs";

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display())) {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn production_names_live_only_in_the_defaults_module() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let needle = ["intentapp", "dev"].join(".");
    let mut files = Vec::new();
    for name in CRATES {
        rust_files(&crates.join(name).join("src"), &mut files);
    }
    assert!(files.len() > 20, "found only {} files", files.len());
    let mut found = Vec::new();
    for path in files {
        let rel = path
            .strip_prefix(crates)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if rel == DEFAULTS {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        for (n, line) in text.lines().enumerate() {
            if line.to_ascii_lowercase().contains(&needle) {
                found.push(format!("{rel}:{}: {}", n + 1, line.trim()));
            }
        }
    }
    assert!(
        found.is_empty(),
        "hard-coded {needle} names outside {DEFAULTS}; use intent_cloud_auth::names \
         (or an example domain in tests):\n{}",
        found.join("\n")
    );
}

#[test]
fn the_defaults_module_still_holds_them() {
    let names = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/names.rs");
    let text = std::fs::read_to_string(names).unwrap();
    assert!(text.contains("\"https://accounts.intentapp.dev\""));
    assert!(text.contains("\"cloud.intentapp.dev\""));
}
