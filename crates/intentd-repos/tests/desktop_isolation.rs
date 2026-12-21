//! The desktop `intentd` binary must never link `intentd-repos`.

use std::process::Command;

const FORBIDDEN: &[&str] = &["intentd-repos"];

#[test]
fn desktop_intentd_does_not_link_intentd_repos() {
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
    let found: Vec<&str> = tree
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|name| FORBIDDEN.contains(name))
        .collect();
    assert!(
        found.is_empty(),
        "desktop intentd links {found:?}; keep intentd-repos out of desktop intentd"
    );
}
