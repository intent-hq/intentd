//! Source lint: the cloud server crates spell no production cloud name.
//!
//! Staging runs the same images as production under other names, set with
//! `INTENTD_ACCOUNTS_ISSUER` and `INTENTD_CLOUD_DOMAIN` (intentd#4634).
//! Before that change, intent-accounts hard-coded the tenant host suffix and
//! every crate hard-coded the token issuer, so a staging deployment would
//! have issued production names.
//!
//! This lint fails naming `file:line` for every line in `src/` of
//! [`CRATES`] that contains the production domain (case-insensitive,
//! comments and test modules included), except [`DEFAULTS`], the one module
//! that holds the production defaults. Read the name from
//! `intent_cloud_auth::names` instead; tests use example domains. There is no
//! opt-out marker. Limits: only these crates' `src/` trees are scanned
//! (`tests/` may spell production names, for example in goldens), and a name
//! assembled from parts at runtime is not seen.

use intentd_test_support::source_lint::{rust_files, workspace_root};

/// The cloud server crates whose `src/` is scanned.
const CRATES: &[&str] = &[
    "intent-accounts",
    "intent-cloud-auth",
    "intentd-router",
    "intentd-server",
];

/// The defaults module: the only file allowed the production names.
const DEFAULTS: &str = "crates/intent-cloud-auth/src/names.rs";

/// Built at runtime so this file never holds the name it bans.
fn domain() -> String {
    ["intentapp", "dev"].join(".")
}

#[test]
fn production_cloud_names_live_only_in_the_defaults_module() {
    let root = workspace_root();
    let needle = domain();
    let mut scanned = 0;
    let mut found = Vec::new();
    for name in CRATES {
        for path in rust_files(&root.join("crates").join(name).join("src")) {
            scanned += 1;
            let rel = path
                .strip_prefix(&root)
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
    }
    assert!(scanned > 20, "scanned only {scanned} files");
    assert!(
        found.is_empty(),
        "production cloud names outside {DEFAULTS}; read them from \
         intent_cloud_auth::names (or use an example domain in tests):\n{}",
        found.join("\n")
    );
}

#[test]
fn the_defaults_module_holds_the_production_names() {
    let text = std::fs::read_to_string(workspace_root().join(DEFAULTS)).unwrap();
    let domain = domain();
    assert!(text.contains(&format!("\"https://accounts.{domain}\"")));
    assert!(text.contains(&format!("\"cloud.{domain}\"")));
}
