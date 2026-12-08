//! Stale account-model warning for Claude Code catalogs.
//!
//! Claude Code lists account models (such as Fable) from a server answer it
//! saves in `.claude.json` (`additionalModelOptionsCache`, stamped
//! `additionalModelOptionsAnsweredAt`). It refreshes that answer only under a
//! full sign-in: a `CLAUDE_CODE_OAUTH_TOKEN` token lacks the profile scope and
//! the refresh is skipped with a 403, so the saved list never changes and the
//! catalog keeps offering superseded models. Without a saved answer Claude Code
//! falls back to its built-in list, which tracks the installed CLI, so an
//! explicit catalog refresh drops a stale answer.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// How old the saved answer may get before the catalog warns.
pub(crate) const STALE_AFTER_MS: u64 = 14 * 24 * 60 * 60 * 1000;

const DAY_MS: u64 = 24 * 60 * 60 * 1000;

const OPTIONS_KEY: &str = "additionalModelOptionsCache";
const ANSWERED_AT_KEY: &str = "additionalModelOptionsAnsweredAt";

/// Credentials that let Claude Code refresh, or that do not use account models.
const OTHER_AUTH: &[&str] = &[
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "CLAUDE_CODE_USE_BEDROCK",
    "CLAUDE_CODE_USE_VERTEX",
    "CLAUDE_CODE_USE_FOUNDRY",
];

/// A Claude launch that authenticates only with `CLAUDE_CODE_OAUTH_TOKEN`,
/// and the config file whose saved account models it cannot refresh.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AccountModelsCheck {
    pub(crate) config_file: PathBuf,
}

impl AccountModelsCheck {
    /// `None` unless the launch environment `get` is token-only.
    pub(crate) fn from_env(get: impl Fn(&str) -> Option<OsString>) -> Option<Self> {
        let set = |key: &str| get(key).filter(|v| !v.is_empty());
        if set("CLAUDE_CODE_OAUTH_TOKEN").is_none() || OTHER_AUTH.iter().any(|k| set(k).is_some()) {
            return None;
        }
        let dir = set("CLAUDE_CONFIG_DIR")
            .or_else(|| set("HOME"))
            .or_else(|| set("USERPROFILE"))?;
        Some(Self {
            config_file: PathBuf::from(dir).join(".claude.json"),
        })
    }

    /// The warning to serve with the catalog, when the saved answer is stale.
    pub(crate) async fn warning(&self, now_ms: u64) -> Option<String> {
        let path = self.config_file.clone();
        // The file holds Claude Code's project history and can be large.
        tokio::task::spawn_blocking(move || {
            let config = std::fs::read_to_string(path).ok()?;
            stale_days(&config, now_ms).map(warning_text)
        })
        .await
        .ok()
        .flatten()
    }

    /// Remove a stale saved answer, keeping every other key, its order and the
    /// file mode. `Ok(false)` when there is nothing stale to remove. A recent
    /// answer came from a full sign-in and may list models the built-in list
    /// lacks, so it stays. Runs under Claude Code's own config lock, so a save
    /// it makes meanwhile is never overwritten.
    pub(crate) async fn clear_stale(&self, now_ms: u64) -> std::io::Result<bool> {
        let path = self.config_file.clone();
        tokio::task::spawn_blocking(move || clear_stale_at(&path, now_ms, LOCK_WAIT))
            .await
            .map_err(std::io::Error::other)?
    }
}

/// How long a refresh waits for Claude Code to release its config lock.
const LOCK_WAIT: Duration = Duration::from_secs(3);

/// proper-lockfile's default, which Claude Code's config lock uses: a lock
/// folder not touched for this long belongs to a process that died.
const LOCK_STALE: Duration = Duration::from_secs(10);

fn clear_stale_at(path: &Path, now_ms: u64, wait: Duration) -> std::io::Result<bool> {
    match std::fs::read_to_string(path) {
        Ok(text) if stale_days(&text, now_ms).is_some() => {}
        Ok(_) => return Ok(false),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    }
    let lock = ConfigLock::acquire(path, wait)?;
    rewrite_locked(path, now_ms, &lock)
}

fn rewrite_locked(path: &Path, now_ms: u64, lock: &ConfigLock) -> std::io::Result<bool> {
    // Claude Code may have saved while this waited: decide on the current file.
    let target = intent_core::canonicalize(path)?;
    let text = std::fs::read_to_string(&target)?;
    if stale_days(&text, now_ms).is_none() {
        return Ok(false);
    }
    let Ok(serde_json::Value::Object(mut config)) = serde_json::from_str(&text) else {
        return Ok(false);
    };
    config.shift_remove(OPTIONS_KEY);
    config.shift_remove(ANSWERED_AT_KEY);
    let mut out = serde_json::to_string_pretty(&serde_json::Value::Object(config))?;
    out.push('\n');
    let dir = target.parent().unwrap_or_else(|| Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    std::io::Write::write_all(&mut tmp, out.as_bytes())?;
    tmp.as_file()
        .set_permissions(std::fs::metadata(&target)?.permissions())?;
    if !lock.still_held() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "lost Claude Code's config lock before saving; refresh again",
        ));
    }
    tmp.persist(&target).map_err(|e| e.error)?;
    Ok(true)
}

/// Claude Code's config lock: the empty folder `<config path>.lock`, made with
/// proper-lockfile next to the path it opens (not a symlink's target).
/// The folder must stay empty so proper-lockfile (`rmdir`) can reclaim a stale
/// lock. Other writers take over a lock untouched for [`LOCK_STALE`], so this
/// one is never refreshed and must commit well inside that lease.
struct ConfigLock {
    path: PathBuf,
    /// The lock folder's mtime at creation.
    stamp: std::time::SystemTime,
    /// On Unix, an open handle to the folder we created. Keeping it open pins
    /// `(dev, ino)` so no successor can reuse the inode while we live, and
    /// `rmdir` drops its link count to 0 even when a successor's `mkdir` lands
    /// in the same coarse filesystem mtime tick.
    #[cfg(unix)]
    identity: UnixLockIdentity,
    since: Instant,
}

#[cfg(unix)]
struct UnixLockIdentity {
    dir: std::fs::File,
    dev: u64,
    ino: u64,
}

impl ConfigLock {
    fn acquire(config: &Path, wait: Duration) -> std::io::Result<Self> {
        let mut lock = config.as_os_str().to_owned();
        lock.push(".lock");
        let lock = PathBuf::from(lock);
        let deadline = Instant::now() + wait;
        loop {
            let since = Instant::now();
            match std::fs::create_dir(&lock) {
                Ok(()) => return Self::finish_acquire(lock, since),
                Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err(e),
                Err(_) => {}
            }
            let abandoned = std::fs::symlink_metadata(&lock)
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .is_some_and(|age| age > LOCK_STALE);
            if abandoned && std::fs::remove_dir(&lock).is_ok() {
                continue;
            }
            if Instant::now() >= deadline {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "Claude Code is saving its config; refresh again",
                ));
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    #[cfg(unix)]
    fn finish_acquire(path: PathBuf, since: Instant) -> std::io::Result<Self> {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        let dir = match std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(&path)
        {
            Ok(dir) => dir,
            Err(e) => {
                if e.kind() != std::io::ErrorKind::NotFound && since.elapsed() < LOCK_STALE / 2 {
                    let _ = std::fs::remove_dir(&path);
                }
                return Err(e);
            }
        };
        let meta = match dir.metadata() {
            Ok(meta) => meta,
            Err(e) => {
                if since.elapsed() < LOCK_STALE / 2 {
                    let _ = std::fs::remove_dir(&path);
                }
                return Err(e);
            }
        };
        if meta.nlink() == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "lost Claude Code's config lock while acquiring; refresh again",
            ));
        }
        let stamp = match meta.modified() {
            Ok(stamp) => stamp,
            Err(e) => {
                if since.elapsed() < LOCK_STALE / 2 {
                    let _ = std::fs::remove_dir(&path);
                }
                return Err(e);
            }
        };
        Ok(Self {
            path,
            stamp,
            identity: UnixLockIdentity {
                dir,
                dev: meta.dev(),
                ino: meta.ino(),
            },
            since,
        })
    }

    #[cfg(not(unix))]
    fn finish_acquire(path: PathBuf, since: Instant) -> std::io::Result<Self> {
        match std::fs::symlink_metadata(&path).and_then(|m| m.modified()) {
            Ok(stamp) => Ok(Self { path, stamp, since }),
            Err(e) => {
                if e.kind() != std::io::ErrorKind::NotFound && since.elapsed() < LOCK_STALE / 2 {
                    let _ = std::fs::remove_dir(&path);
                }
                Err(e)
            }
        }
    }

    /// Inside half the lease, and no successor replaced the folder.
    fn still_held(&self) -> bool {
        self.since.elapsed() < LOCK_STALE / 2 && self.owns_folder()
    }

    #[cfg(unix)]
    fn owns_folder(&self) -> bool {
        use std::os::unix::fs::MetadataExt;
        if !self.identity.dir.metadata().is_ok_and(|m| m.nlink() > 0) {
            return false;
        }
        std::fs::symlink_metadata(&self.path).is_ok_and(|m| {
            m.dev() == self.identity.dev
                && m.ino() == self.identity.ino
                && m.modified().ok() == Some(self.stamp)
        })
    }

    #[cfg(not(unix))]
    fn owns_folder(&self) -> bool {
        std::fs::symlink_metadata(&self.path)
            .and_then(|m| m.modified())
            .is_ok_and(|t| t == self.stamp)
    }
}

impl Drop for ConfigLock {
    fn drop(&mut self) {
        if self.owns_folder() {
            let _ = std::fs::remove_dir(&self.path);
        }
    }
}

/// Whole days since a non-empty saved answer, when at least [`STALE_AFTER_MS`].
pub(crate) fn stale_days(config: &str, now_ms: u64) -> Option<u64> {
    let config: serde_json::Value = serde_json::from_str(config).ok()?;
    let has_options = config
        .get(OPTIONS_KEY)
        .and_then(serde_json::Value::as_array)
        .is_some_and(|options| !options.is_empty());
    let answered = config
        .get(ANSWERED_AT_KEY)
        .and_then(serde_json::Value::as_u64)?;
    let age = now_ms.checked_sub(answered)?;
    (has_options && age >= STALE_AFTER_MS).then_some(age / DAY_MS)
}

/// Kept under 160 characters so the model picker shows it inline.
pub(crate) fn warning_text(days: u64) -> String {
    format!(
        "Saved account models (like Fable) are {days} days old and \
         CLAUDE_CODE_OAUTH_TOKEN can't update them. Refresh the model list to reset them."
    )
}

#[cfg(test)]
mod tests;
