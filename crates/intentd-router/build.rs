//! Embeds the build commit as `INTENTD_EMBEDDED_BUILD_COMMIT` (`--version`, and
//! the router's `/health`): `INTENTD_BUILD_COMMIT` when set, else git HEAD in
//! release builds. intentd-server, intentd-router and intent-accounts keep
//! identical copies (each package must hold its own build script for
//! `cargo package`); `intentd-server/tests/build_script_parity.rs` checks it.

use std::process::Command;

const BUILD_COMMIT_OVERRIDE: &str = "INTENTD_BUILD_COMMIT";
const EMBEDDED_BUILD_COMMIT: &str = "INTENTD_EMBEDDED_BUILD_COMMIT";

fn git_output(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn valid_commit(value: &str) -> bool {
    (7..=64).contains(&value.len()) && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn emit_git_rerun_paths() {
    if let Some(head_path) = git_output(&["rev-parse", "--git-path", "HEAD"]) {
        println!("cargo:rerun-if-changed={head_path}");
    }
    if let Some(symbolic_ref) = git_output(&["symbolic-ref", "-q", "HEAD"]) {
        if let Some(ref_path) = git_output(&["rev-parse", "--git-path", &symbolic_ref]) {
            println!("cargo:rerun-if-changed={ref_path}");
        }
        if let Some(packed_refs_path) = git_output(&["rev-parse", "--git-path", "packed-refs"]) {
            println!("cargo:rerun-if-changed={packed_refs_path}");
        }
    }
}

fn main() {
    println!("cargo:rerun-if-env-changed={BUILD_COMMIT_OVERRIDE}");

    let override_commit = std::env::var(BUILD_COMMIT_OVERRIDE)
        .ok()
        .filter(|value| valid_commit(value));

    let build_commit = if let Some(commit) = override_commit {
        Some(commit)
    } else if std::env::var("PROFILE").ok().as_deref() == Some("release") {
        emit_git_rerun_paths();
        git_output(&["rev-parse", "--verify", "HEAD"]).filter(|value| valid_commit(value))
    } else {
        None
    };

    if let Some(build_commit) = build_commit {
        println!("cargo:rustc-env={EMBEDDED_BUILD_COMMIT}={build_commit}");
    }
}
