//! Crate-wide test-only scratch-directory helpers (mirrors
//! `intentd/tests/common::test_tempdir` / `test_tempdir_in`).
//!
//! Every test that needs a scratch path goes through these so the directory is
//! swept on drop (including on panic) and `INTENTD_TEST_KEEP_TMP` opts out of
//! the sweep for debugging. Each dir is also listed for `make test-stress`,
//! which prints it when nextest kills a test for running too long. Put
//! `SQLite` files *inside* the returned dir (`dir.path().join("x.db")`) so the
//! `-wal` / `-shm` sidecars are swept too.

/// `root` with symlinks resolved, so tests see the same paths the daemon
/// canonicalizes (macOS temp roots sit under the `/var` and `/tmp` symlinks),
/// without introducing a Windows `\\?\` verbatim prefix that breaks Node.js
/// `fs.realpathSync`.
fn canonical_root(root: &std::path::Path) -> std::path::PathBuf {
    #[cfg(windows)]
    {
        dunce::canonicalize(root).unwrap_or_else(|_| root.to_path_buf())
    }
    #[cfg(not(windows))]
    {
        std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf())
    }
}

fn keep_tmp() -> bool {
    std::env::var_os("INTENTD_TEST_KEEP_TMP").is_some_and(|v| !v.is_empty())
}

/// Create a temp dir with a recognizable `prefix` under the system temp root.
/// The returned guard removes the dir on drop (including on panic); set
/// `INTENTD_TEST_KEEP_TMP` (non-empty) to keep it around for debugging.
#[must_use = "dropping the guard deletes the directory"]
pub fn test_tempdir(prefix: &str) -> tempfile::TempDir {
    let mut dir = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(canonical_root(&std::env::temp_dir()))
        .expect("create test tempdir");
    if keep_tmp() {
        dir.disable_cleanup(true);
    }
    intentd_test_support::record_test_tempdir(dir.path());
    dir
}

/// Like [`test_tempdir`], but rooted at `base` instead of the system temp
/// root. Use with `"/tmp"` when the dir must stay short enough for a UDS
/// socket path (macOS caps them at ~104 bytes; `temp_dir()` resolves to a
/// long `/var/folders/...` path).
#[must_use = "dropping the guard deletes the directory"]
pub fn test_tempdir_in(base: &str, prefix: &str) -> tempfile::TempDir {
    let mut dir = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(canonical_root(std::path::Path::new(base)))
        .expect("create test tempdir");
    if keep_tmp() {
        dir.disable_cleanup(true);
    }
    intentd_test_support::record_test_tempdir(dir.path());
    dir
}
