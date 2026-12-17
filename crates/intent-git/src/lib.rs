//! intent-git — git2 (libgit2) wrappers + worktree locking (§3.1, §9.5).
//!
//! Depends on `intent-core` only (§3.2). Provides the read/stage git operations
//! exposed over the wire (`git.status`, `git.stage`, `git.getBranches`) plus the
//! internal diff and worktree-lock helpers Cycle C consumes. Local git
//! operations live here, never in `intent-sourcecontrol` (the forge trait, §7).

use intent_core::Error;

pub use intent_core::{
    FileStatus, GitAgentCommitResult, GitBranchStatus, GitBranches, GitFileStatus,
    GitMergeConflicts, GitPullResult, GitStatus, Result,
};

pub use cow::{cow_clone, cow_probe, CowSupport, TEST_COW_CLONE_UNSUPPORTED_PATH_ENV};
pub use local_changes::{head_reached_by, local_changes, LocalChanges, MAX_UNPUSHED_COUNT};

pub mod attribution;
pub mod auth;
pub mod branches;
pub mod checkpoint;
pub mod commit;
pub mod conflicts;
pub mod cow;
pub mod cow_checkout;
pub mod diff;
pub mod fetch;
pub mod fs_remove;
pub mod history;
pub mod hub;
pub mod identity;
pub mod local_changes;
pub mod ls_remote;
pub mod native_checkout;
pub mod native_push;
pub mod node_git;
pub mod pull;
pub mod push;
pub mod rebase;
pub mod redact;
pub mod ref_storage;
pub mod refs;
pub mod remote;
pub mod repo_cache;
pub mod reset;
pub mod show;
pub mod squash;
pub mod stage;
pub mod standalone_work;
pub mod stash;
pub mod status;
pub mod submodule;
pub mod worktree;

#[cfg(test)]
mod testutil;

/// Threshold above which a single git read operation logs one warn-level line
/// so slow git work on large repos is visible in production (#963).
pub(crate) const SLOW_GIT_WARN_THRESHOLD: std::time::Duration = std::time::Duration::from_secs(5);

/// Map a libgit2 error into the domain [`Error::Internal`] (`-32603`).
// By-value so it slots point-free into `map_err(map_git_err)` everywhere.
#[expect(clippy::needless_pass_by_value)]
pub(crate) fn map_git_err(e: git2::Error) -> Error {
    if e.code() == git2::ErrorCode::Auth {
        Error::GitAuthorization(e.message().to_string())
    } else {
        Error::Internal(e.message().to_string())
    }
}

/// Whether `path` points at a git repository (a repo root or a linked
/// worktree). Read-only probe backing the `repoPath` validation of the
/// path-based branch reads (`git.getBranches`, `git.branchStatus`) in
/// `intent-services`.
#[must_use]
pub fn is_repository(path: &std::path::Path) -> bool {
    git2::Repository::open(path).is_ok()
}

/// Whether a libgit2 error represents a merge/checkout conflict, mirroring the TS
/// `message.includes('conflict')` classification (used to tell a conflicting
/// rebase/stash-pop apart from an unrelated failure). Checks the structured error
/// code first, then falls back to a case-insensitive message probe.
pub(crate) fn is_conflict_error(e: &git2::Error) -> bool {
    use git2::ErrorCode;
    matches!(e.code(), ErrorCode::Conflict | ErrorCode::MergeConflict)
        || e.message().to_lowercase().contains("conflict")
}

/// Build an enriched `PATH` value (`intent_core::path_utils::enhanced_path_dirs`)
/// for `git` subprocesses so helpers such as `git-lfs` or credential helpers
/// installed outside minimal GUI/service `PATH`s (e.g. Homebrew) are found.
/// Inherited `PATH` entries stay first so caller and test overrides keep precedence.
#[must_use]
pub fn enhanced_git_path() -> Option<std::ffi::OsString> {
    join_enhanced_path(intent_core::path_utils::enhanced_path_dirs())
}

fn join_enhanced_path(dirs: Vec<std::path::PathBuf>) -> Option<std::ffi::OsString> {
    if dirs.is_empty() {
        return None;
    }
    if let Ok(joined) = std::env::join_paths(&dirs) {
        return Some(joined);
    }
    let valid: Vec<_> = dirs
        .into_iter()
        .filter(|dir| std::env::join_paths([dir]).is_ok())
        .collect();
    (!valid.is_empty())
        .then(|| std::env::join_paths(valid).ok())
        .flatten()
}

/// Apply [`enhanced_git_path`] to a `std::process::Command` spawning `git`.
pub fn apply_enhanced_git_path(cmd: &mut std::process::Command) {
    if let Some(path) = enhanced_git_path() {
        cmd.env("PATH", path);
    }
}

/// Apply [`enhanced_git_path`] to a `tokio::process::Command` spawning `git`.
pub fn apply_enhanced_git_path_tokio(cmd: &mut tokio::process::Command) {
    if let Some(path) = enhanced_git_path() {
        cmd.env("PATH", path);
    }
}

/// Dead local proxy for every lib test: see
/// [`intentd_test_support::block_test_egress`].
#[cfg(test)]
#[ctor::ctor(unsafe)]
fn block_test_egress() {
    intentd_test_support::block_test_egress();
}

#[cfg(test)]
mod path_tests {
    use std::path::PathBuf;

    use super::{
        apply_enhanced_git_path, apply_enhanced_git_path_tokio, enhanced_git_path,
        join_enhanced_path,
    };

    #[test]
    fn join_enhanced_path_handles_empty_and_filters_unjoinable_entries() {
        assert_eq!(join_enhanced_path(Vec::new()), None);

        let good_a = PathBuf::from("dir-a");
        let good_b = PathBuf::from("dir-b");
        let invalid = if cfg!(windows) {
            PathBuf::from(r#"bad"entry"#)
        } else {
            PathBuf::from("bad:entry")
        };

        let joined = join_enhanced_path(vec![good_a.clone(), invalid, good_b.clone()])
            .expect("valid entries should survive filtering");
        let split: Vec<PathBuf> = std::env::split_paths(&joined).collect();
        assert_eq!(split, vec![good_a, good_b]);
    }

    #[test]
    fn enhanced_git_path_preserves_inherited_precedence_and_appends_tool_dirs() {
        let path = enhanced_git_path().expect("enhanced_git_path should produce a PATH");
        let dirs: Vec<PathBuf> = std::env::split_paths(&path).collect();
        let inherited: Vec<PathBuf> = intent_core::path_utils::inherited_path_dirs()
            .into_iter()
            .filter(|d| !d.as_os_str().is_empty())
            .collect();
        if let Some(first_inherited) = inherited.first() {
            assert_eq!(dirs.first(), Some(first_inherited));
        }
        #[cfg(unix)]
        {
            assert!(
                dirs.contains(&PathBuf::from("/opt/homebrew/bin")),
                "expected Homebrew bin in enhanced git PATH: {dirs:?}"
            );
            assert!(
                dirs.contains(&PathBuf::from("/usr/local/bin")),
                "expected /usr/local/bin in enhanced git PATH: {dirs:?}"
            );
        }
    }

    #[test]
    fn apply_enhanced_git_path_sets_path_on_std_and_tokio_commands() {
        let expected = enhanced_git_path();

        let mut std_cmd = std::process::Command::new("git");
        apply_enhanced_git_path(&mut std_cmd);
        let std_path = std_cmd
            .get_envs()
            .find(|(k, _)| k.to_str() == Some("PATH"))
            .and_then(|(_, v)| v.map(std::ffi::OsStr::to_os_string));
        assert_eq!(std_path, expected);

        let mut tokio_cmd = tokio::process::Command::new("git");
        apply_enhanced_git_path_tokio(&mut tokio_cmd);
        let tokio_path = tokio_cmd
            .as_std()
            .get_envs()
            .find(|(k, _)| k.to_str() == Some("PATH"))
            .and_then(|(_, v)| v.map(std::ffi::OsStr::to_os_string));
        assert_eq!(tokio_path, expected);
    }
}
