//! Persisted sitter state (`<data_dir>/sitter/state.json`).
//!
//! A missing, unreadable, corrupt, or unknown-schema `state.json` is treated
//! as "nothing installed" — [`load`] always returns a usable state and never
//! panics.

use std::fs;
use std::io;
use std::path::Path;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::cli::Channel;

/// Current `state.json` schema version.
pub const STATE_SCHEMA_VERSION: u32 = 1;

/// Serialize install/activation/prune and schedule mutations across updater
/// processes on every platform (`flock` on Unix, `LockFileEx` on Windows).
///
/// # Errors
/// Returns an I/O error if the lock cannot be created or acquired.
pub fn lock(path: &Path) -> io::Result<FileLock> {
    exclusive_lock(&path.with_extension("lock"))
}

/// Serialize the update-check endpoint transaction (read activity flags →
/// send → record success) across updater processes on every platform, so
/// concurrent checks never both send the first-of-period or install flags.
/// Lock order: take this before [`lock`], never while holding it.
///
/// # Errors
/// Returns an I/O error if the lock cannot be created or acquired.
pub fn activity_lock(state_path: &Path) -> io::Result<FileLock> {
    exclusive_lock(&state_path.with_file_name("activity.lock"))
}

/// Blocking exclusive lock on `lock_path` across processes on every
/// platform (`flock` on Unix, `LockFileEx` on Windows).
///
/// # Errors
/// Returns an I/O error if the lock cannot be created or acquired.
pub fn exclusive_lock(lock_path: &Path) -> io::Result<FileLock> {
    FileLock::acquire(lock_path, true)
        .and_then(|lock| lock.ok_or_else(|| io::Error::from(io::ErrorKind::WouldBlock)))
}

/// Non-blocking [`lock`]: `None` while another holder has it.
///
/// # Errors
/// Returns an I/O error if the lock file cannot be opened or locked.
#[cfg(test)]
pub(crate) fn try_lock(path: &Path) -> io::Result<Option<FileLock>> {
    FileLock::acquire(&path.with_extension("lock"), false)
}

/// Non-blocking [`activity_lock`]: `None` while another holder has it.
///
/// # Errors
/// Returns an I/O error if the lock file cannot be opened or locked.
#[cfg(test)]
pub(crate) fn try_activity_lock(state_path: &Path) -> io::Result<Option<FileLock>> {
    FileLock::acquire(&state_path.with_file_name("activity.lock"), false)
}

fn open_lock_file(lock_path: &Path) -> io::Result<fs::File> {
    if let Some(parent) = lock_path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(lock_path)
}

#[cfg(not(any(unix, windows)))]
compile_error!("intentd-sitter file locks are only implemented for unix and windows");

/// RAII exclusive lock on a lock file, held per open file
/// (description/handle), so it excludes other processes and other opens
/// in this process alike. Released on drop.
#[derive(Debug)]
pub struct FileLock {
    #[cfg(unix)]
    _lock: nix::fcntl::Flock<fs::File>,
    #[cfg(windows)]
    file: fs::File,
}

impl FileLock {
    /// `Ok(None)` only when `blocking` is false and the lock is held.
    fn acquire(lock_path: &Path, blocking: bool) -> io::Result<Option<Self>> {
        let file = open_lock_file(lock_path)?;
        #[cfg(unix)]
        {
            use nix::fcntl::{Flock, FlockArg};
            let arg = if blocking {
                FlockArg::LockExclusive
            } else {
                FlockArg::LockExclusiveNonblock
            };
            match Flock::lock(file, arg) {
                Ok(lock) => Ok(Some(Self { _lock: lock })),
                Err((_, nix::errno::Errno::EWOULDBLOCK)) if !blocking => Ok(None),
                Err((_, error)) => Err(io::Error::from(error)),
            }
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            use windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION;
            use windows_sys::Win32::Storage::FileSystem::{
                LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY,
            };
            let flags = if blocking {
                LOCKFILE_EXCLUSIVE_LOCK
            } else {
                LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY
            };
            let mut overlapped = windows_sys::Win32::System::IO::OVERLAPPED::default();
            // SAFETY: the handle is owned by `file`, which outlives the call;
            // `overlapped` is a valid zeroed OVERLAPPED (offset 0) and the
            // handle is synchronous, so the call completes before returning.
            let ok = unsafe {
                LockFileEx(
                    file.as_raw_handle(),
                    flags,
                    0,
                    u32::MAX,
                    u32::MAX,
                    &raw mut overlapped,
                )
            };
            if ok != 0 {
                return Ok(Some(Self { file }));
            }
            let error = io::Error::last_os_error();
            if !blocking && error.raw_os_error() == i32::try_from(ERROR_LOCK_VIOLATION).ok() {
                return Ok(None);
            }
            Err(error)
        }
    }
}

#[cfg(windows)]
impl Drop for FileLock {
    fn drop(&mut self) {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::UnlockFileEx;
        let mut overlapped = windows_sys::Win32::System::IO::OVERLAPPED::default();
        // SAFETY: unlocks the range locked in `acquire` on the still-open
        // handle; closing the handle afterwards would also release it.
        unsafe {
            UnlockFileEx(
                self.file.as_raw_handle(),
                0,
                u32::MAX,
                u32::MAX,
                &raw mut overlapped,
            );
        }
    }
}

/// Contents of `state.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SitterState {
    /// Schema version (see [`STATE_SCHEMA_VERSION`]).
    pub schema: u32,
    /// Channel the installed daemon was fetched from.
    pub channel: Channel,
    /// Currently installed daemon version (`versions/<version>/`), if any.
    pub current_version: Option<String>,
    /// When the last successful automatic update check ran (RFC 3339).
    /// Failed and manual checks leave it alone. On the stable channel a
    /// value on today's UTC date means the daily check is done.
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub last_check_at: Option<OffsetDateTime>,
    /// When the next scheduled check (alpha/beta) or local tick (stable)
    /// fires (RFC 3339).
    #[serde(default, with = "time::serde::rfc3339::option")]
    pub next_check_at: Option<OffsetDateTime>,
    /// UTC day (`YYYY-MM-DD`) of the last update check that reached the
    /// update-check endpoint; drives its first-check-of-the-day flag. A
    /// date only, never an identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_check_day: Option<String>,
    /// ISO week (`YYYY-Www`, UTC) of the last successful endpoint check;
    /// drives `w`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_week: Option<String>,
    /// UTC month (`YYYY-MM`) of the last successful endpoint check; drives
    /// `m`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_month: Option<String>,
    /// UTC day (`YYYY-MM-DD`) this install was first seen, for the `a` age
    /// bucket. `None` with [`Self::first_seen_estimated`] means unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_seen_day: Option<String>,
    /// Whether `first_seen_day` was estimated for an install that predates
    /// it (such installs never send `i=1`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub first_seen_estimated: bool,
}

impl Default for SitterState {
    fn default() -> Self {
        Self {
            schema: STATE_SCHEMA_VERSION,
            channel: Channel::default(),
            current_version: None,
            last_check_at: None,
            next_check_at: None,
            last_check_day: None,
            last_week: None,
            last_month: None,
            first_seen_day: None,
            first_seen_estimated: false,
        }
    }
}

/// Load state from `path`. Missing, unreadable, corrupt, or unknown-schema
/// files all yield the default "nothing installed" state.
pub fn load(path: &Path) -> SitterState {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) => {
            if e.kind() != io::ErrorKind::NotFound {
                tracing::warn!(path = %path.display(), error = %e, "failed to read state.json; treating as nothing installed");
            }
            return SitterState::default();
        }
    };
    match serde_json::from_slice::<SitterState>(&bytes) {
        Ok(state) if state.schema == STATE_SCHEMA_VERSION => state,
        Ok(state) => {
            tracing::warn!(path = %path.display(), schema = state.schema, "unknown state.json schema; treating as nothing installed");
            SitterState::default()
        }
        Err(e) => {
            tracing::warn!(path = %path.display(), error = %e, "corrupt state.json; treating as nothing installed");
            SitterState::default()
        }
    }
}

/// Persist state to `path` (creating parent directories), writing via a
/// temp file + rename so a crash never leaves a truncated `state.json`.
///
/// # Errors
///
/// Returns the underlying I/O error if serialization, creating parent directories, writing the temp file, or the rename fails.
pub fn save(path: &Path, state: &SitterState) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_vec_pretty(state).map_err(io::Error::other)?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, json)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::datetime;

    #[test]
    fn save_load_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter").join("state.json");
        let state = SitterState {
            schema: STATE_SCHEMA_VERSION,
            channel: Channel::Beta,
            current_version: Some("1.2.3".to_string()),
            last_check_at: Some(datetime!(2026-07-23 01:02:03 UTC)),
            next_check_at: Some(datetime!(2026-07-23 18:00:00 UTC)),
            last_check_day: Some("2026-07-23".to_string()),
            last_week: Some("2026-W30".to_string()),
            last_month: Some("2026-07".to_string()),
            first_seen_day: Some("2026-01-02".to_string()),
            first_seen_estimated: true,
        };
        save(&path, &state).unwrap();
        assert_eq!(load(&path), state);
    }

    #[test]
    fn missing_file_is_nothing_installed() {
        let dir = tempfile::tempdir().unwrap();
        let state = load(&dir.path().join("state.json"));
        assert_eq!(state, SitterState::default());
        assert_eq!(state.current_version, None);
    }

    #[test]
    fn corrupt_file_is_nothing_installed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        for corrupt in ["not json at all", "{\"schema\": \"one\"}", ""] {
            fs::write(&path, corrupt).unwrap();
            assert_eq!(load(&path), SitterState::default());
        }
    }

    #[test]
    fn unknown_schema_is_nothing_installed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let state = SitterState {
            schema: STATE_SCHEMA_VERSION + 1,
            current_version: Some("9.9.9".to_string()),
            ..SitterState::default()
        };
        save(&path, &state).unwrap();
        assert_eq!(load(&path), SitterState::default());
    }

    #[test]
    fn state_without_last_check_day_still_loads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        fs::write(
            &path,
            r#"{"schema":1,"channel":"beta","current_version":"1.0.0"}"#,
        )
        .unwrap();
        let state = load(&path);
        assert_eq!(state.current_version.as_deref(), Some("1.0.0"));
        assert_eq!(state.last_check_day, None);
    }

    #[test]
    fn state_without_activity_fields_still_loads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        fs::write(
            &path,
            r#"{"schema":1,"channel":"stable","current_version":"0.11.23","last_check_at":"2026-10-21T08:00:00Z","next_check_at":null,"last_check_day":"2026-10-21"}"#,
        )
        .unwrap();
        let state = load(&path);
        assert_eq!(state.current_version.as_deref(), Some("0.11.23"));
        assert_eq!(state.last_check_day.as_deref(), Some("2026-10-21"));
        assert_eq!(state.last_week, None);
        assert_eq!(state.last_month, None);
        assert_eq!(state.first_seen_day, None);
        assert!(!state.first_seen_estimated);
    }

    #[test]
    fn unset_activity_fields_are_not_written() {
        let json: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&SitterState::default()).unwrap()).unwrap();
        for key in [
            "last_week",
            "last_month",
            "first_seen_day",
            "first_seen_estimated",
        ] {
            assert!(json.get(key).is_none(), "{key}");
        }
    }

    #[test]
    fn timestamps_serialize_as_rfc3339() {
        let state = SitterState {
            last_check_at: Some(datetime!(2026-07-23 01:02:03 UTC)),
            ..SitterState::default()
        };
        let json: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
        assert_eq!(json["last_check_at"], "2026-07-23T01:02:03Z");
        assert_eq!(json["schema"], 1);
        assert_eq!(json["channel"], "stable");
    }

    #[test]
    fn state_lock_blocks_second_holder_until_released() {
        use std::sync::mpsc;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter").join("state.json");
        let first = lock(&path).unwrap();
        assert!(try_lock(&path).unwrap().is_none());

        let (started_tx, started_rx) = mpsc::channel();
        let (acquired_tx, acquired_rx) = mpsc::channel();
        let waiter_path = path.clone();
        let waiter = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            let _second = lock(&waiter_path).unwrap();
            acquired_tx
                .send(load(&waiter_path).current_version)
                .unwrap();
        });

        started_rx
            .recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
            .unwrap();
        assert!(matches!(
            acquired_rx.recv_timeout(intentd_test_support::test_timeout(Duration::from_millis(
                50
            ))),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        assert!(try_lock(&path).unwrap().is_none());

        save(
            &path,
            &SitterState {
                current_version: Some("2.0.0".to_string()),
                ..SitterState::default()
            },
        )
        .unwrap();
        drop(first);

        let seen = acquired_rx
            .recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
            .unwrap();
        assert_eq!(seen.as_deref(), Some("2.0.0"));
        waiter.join().unwrap();
        assert!(try_lock(&path).unwrap().is_some());
    }

    #[test]
    fn activity_lock_and_state_lock_are_independent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter").join("state.json");
        let activity = activity_lock(&path).unwrap();
        let state_guard = lock(&path).unwrap();
        assert!(try_activity_lock(&path).unwrap().is_none());
        assert!(try_lock(&path).unwrap().is_none());
        drop(state_guard);
        assert!(try_lock(&path).unwrap().is_some());
        assert!(try_activity_lock(&path).unwrap().is_none());
        drop(activity);
        assert!(try_activity_lock(&path).unwrap().is_some());
    }
}
