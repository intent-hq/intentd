//! The desktop daemon never links the cloud account crates, the
//! multi-tenant server or router, or their Postgres and NATS clients.

use std::process::Command;

/// Crates the desktop `intentd` graph must not contain.
const FORBIDDEN: &[&str] = &[
    "intent-accounts",
    "intent-cloud-auth",
    "intent-object-store",
    "intent-repo-engine",
    "intentd-server",
    "intentd-router",
    "sqlx-postgres",
    "async-nats",
    "aws-sdk-s3",
    "aws-sdk-sts",
];

#[test]
fn desktop_intentd_graph_has_no_cloud_server_crates() {
    let root = intentd_test_support::source_lint::workspace_root();
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let output = Command::new(cargo)
        .current_dir(&root)
        .args([
            "tree",
            "--locked",
            "-p",
            "intentd",
            "-e",
            "normal,build",
            "--target",
            "all",
            "--prefix",
            "none",
            "--format",
            "{p}",
        ])
        .output()
        .expect("run cargo tree");
    assert!(
        output.status.success(),
        "cargo tree failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let tree = String::from_utf8(output.stdout).expect("utf-8");
    assert!(
        tree.lines().any(|l| l.starts_with("intentd ")),
        "no intentd in:\n{tree}"
    );
    let found: Vec<&str> = tree
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|name| FORBIDDEN.contains(name))
        .collect();
    assert!(
        found.is_empty(),
        "desktop intentd links {found:?}; keep server-only crates out of its dependency graph (cargo tree -e normal,build -i <crate> finds the edge)"
    );
}
