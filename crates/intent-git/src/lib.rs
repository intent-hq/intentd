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
pub use ref_name::{RefName, RefNameError};
pub use remote_url::{RemoteUrl, RemoteUrlError, RemoteUrlScheme};

pub mod attribution;
pub mod auth;
pub mod branches;
pub mod bundle;
pub mod checkpoint;
pub mod commit;
pub mod conflicts;
pub mod cow;
pub mod cow_checkout;
pub mod diff;
pub mod egress_proxy;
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
pub mod ref_name;
pub mod ref_storage;
pub mod refs;
pub mod remote;
pub mod remote_url;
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

/// A `git` command whose child sees [`enhanced_git_path`] as its `PATH`.
///
/// The program is the absolute `git` found in that `PATH`, not the bare name.
/// Rust's std can only use `posix_spawn` for a bare program name when the
/// child's `PATH` is unchanged; overriding `PATH` makes it `fork` instead.
/// A fork copies the page tables of the whole daemon and holds its memory-map
/// lock while it does, stalling every other thread: about 45 ms a spawn at
/// 2 GiB resident instead of 0.4 ms, and 13 parallel tests of one process
/// spawning ~250 git reads each took 6 s a read instead of 0.4 s. When no
/// absolute `PATH` entry holds `git`, the bare name keeps the old lookup.
#[must_use]
pub fn git_command() -> std::process::Command {
    let path = enhanced_git_path();
    let mut cmd = std::process::Command::new(git_program(path.as_deref()));
    if let Some(path) = path {
        cmd.env("PATH", path);
    }
    cmd
}

/// [`git_command`] as a `tokio::process::Command`.
#[must_use]
pub fn git_command_tokio() -> tokio::process::Command {
    tokio::process::Command::from(git_command())
}

/// The `git` a child with this `PATH` would run, as `execvp` searches it:
/// the first `PATH` entry holding a `git` file this process may execute
/// (`execvp` moves past one it is denied). A relative entry before it
/// resolves against the child's working directory, so the search stops there
/// and keeps the bare name, as does a missing `git` or `PATH`, or a candidate
/// whose permission cannot be checked.
#[cfg(unix)]
fn git_program(path: Option<&std::ffi::OsStr>) -> std::ffi::OsString {
    let bare = std::ffi::OsString::from("git");
    let Some(path) = path else { return bare };
    for dir in std::env::split_paths(path) {
        if !dir.is_absolute() {
            return bare;
        }
        let candidate = dir.join("git");
        if !std::fs::metadata(&candidate).is_ok_and(|meta| meta.is_file()) {
            continue;
        }
        match may_execute(&candidate) {
            Some(true) => return candidate.into_os_string(),
            Some(false) => {}
            None => return bare,
        }
    }
    bare
}

/// Whether this process, with its effective user and groups, may execute
/// `file` (`faccessat(.., X_OK, AT_EACCESS)`, the check `execve` makes);
/// `None` when the path cannot be passed to the kernel.
#[cfg(unix)]
fn may_execute(file: &std::path::Path) -> Option<bool> {
    use std::os::unix::ffi::OsStrExt;
    let file = std::ffi::CString::new(file.as_os_str().as_bytes()).ok()?;
    // SAFETY: `file` is a NUL-terminated path that outlives the call, which
    // only reads it.
    let rc =
        unsafe { libc::faccessat(libc::AT_FDCWD, file.as_ptr(), libc::X_OK, libc::AT_EACCESS) };
    Some(rc == 0)
}

/// Windows never forks, and its program search has its own rules (`PATHEXT`,
/// the application directory): keep the bare name.
#[cfg(not(unix))]
fn git_program(_path: Option<&std::ffi::OsStr>) -> std::ffi::OsString {
    "git".into()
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

    use super::{enhanced_git_path, git_command, git_command_tokio, join_enhanced_path};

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

    fn child_path(cmd: &std::process::Command) -> Option<std::ffi::OsString> {
        cmd.get_envs()
            .find(|(k, _)| k.to_str() == Some("PATH"))
            .and_then(|(_, v)| v.map(std::ffi::OsStr::to_os_string))
    }

    #[test]
    fn git_command_sets_enhanced_path_on_std_and_tokio_commands() {
        let expected = enhanced_git_path();
        assert_eq!(child_path(&git_command()), expected);
        assert_eq!(child_path(git_command_tokio().as_std()), expected);
    }

    /// With the child's `PATH` overridden, std spawns a bare program name by
    /// forking the whole process; an absolute program keeps `posix_spawn`.
    #[cfg(unix)]
    #[test]
    fn git_command_names_the_absolute_git_its_path_resolves() {
        let cmd = git_command();
        let program = PathBuf::from(cmd.get_program());
        // The suite's git reads need a git on PATH, so this is never the
        // bare-name fallback on a host that runs them.
        assert!(program.is_absolute(), "{program:?}");
        assert_eq!(program.file_name(), Some(std::ffi::OsStr::new("git")));
        assert_eq!(
            cmd.get_program(),
            super::git_program(enhanced_git_path().as_deref())
        );
        assert_eq!(
            git_command_tokio().as_std().get_program(),
            cmd.get_program()
        );
    }

    #[cfg(unix)]
    #[test]
    fn git_program_follows_execvp_search_order() {
        use std::ffi::OsString;
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let [empty, plain, others, first, second] =
            ["empty", "plain", "others", "first", "second"].map(|name| root.path().join(name));
        for dir in [&empty, &plain, &others, &first, &second] {
            std::fs::create_dir(dir).unwrap();
        }
        let write = |dir: &std::path::Path, mode: u32| {
            let file = dir.join("git");
            std::fs::write(&file, "#!/bin/sh\n").unwrap();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        // Not executable: execvp skips it.
        write(&plain, 0o644);
        // Executable by its group only. This process owns it, so the owner
        // bits apply and execve refuses it; execvp moves on. Root may
        // execute any file with an execute bit, and so may execvp.
        write(&others, 0o010);
        write(&first, 0o755);
        write(&second, 0o755);
        // A directory named git: execvp skips it too.
        std::fs::create_dir(empty.join("git")).unwrap();
        let path = |dirs: &[&std::path::Path]| std::env::join_paths(dirs).unwrap();

        assert_eq!(
            super::git_program(Some(&path(&[&empty, &plain, &first, &second]))),
            first.join("git").into_os_string()
        );
        // SAFETY: geteuid only reads this process's credentials.
        let root_user = unsafe { libc::geteuid() } == 0;
        assert_eq!(
            super::git_program(Some(&path(&[&others, &first]))),
            if root_user { &others } else { &first }
                .join("git")
                .into_os_string()
        );
        assert_eq!(
            super::git_program(Some(&path(&[&empty]))),
            OsString::from("git")
        );
        assert_eq!(super::git_program(None), OsString::from("git"));
        // A relative entry before any hit depends on the child's cwd; an
        // empty entry is the cwd too.
        for relative in ["relative", ""] {
            assert_eq!(
                super::git_program(Some(&path(&[
                    &empty,
                    std::path::Path::new(relative),
                    &first
                ]))),
                OsString::from("git"),
                "{relative:?}"
            );
        }
    }
}
