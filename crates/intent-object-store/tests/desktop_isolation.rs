//! The desktop `intentd` binary must never link `intent-object-store`,
//! `intent-repo-engine`, or the AWS SDK crates (`aws-sdk-s3`, `aws-sdk-sts`).

use std::process::Command;

const FORBIDDEN: &[&str] = &[
    "intent-object-store",
    "intent-repo-engine",
    "aws-sdk-s3",
    "aws-sdk-sts",
];

#[test]
fn desktop_intentd_does_not_link_object_store_or_aws_sdk() {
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
        tree.lines().any(|line| line.starts_with("intentd ")),
        "expected intentd in cargo tree output:\n{tree}"
    );
    let found: Vec<&str> = tree
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|name| FORBIDDEN.contains(name))
        .collect();
    assert!(
        found.is_empty(),
        "desktop intentd links {found:?}; keep intent-object-store and AWS SDK out of desktop intentd"
    );
}
