//! Tracks every `SQLite` connection intentd opens to its database (read pool,
//! write pool, startup WAL replay): its role, when it connected, and the
//! statements that opened its current transaction. A read left open then
//! names the code behind it, and a connection that left its pool while still
//! open is still counted (intent-hq/intent#10613).
//!
//! A `sqlite3_trace_v2` statement hook runs on the connection's worker thread
//! as each statement starts, before it takes a read lock. A statement started
//! outside any transaction (autocommit on, no read open) becomes the opener.
//! Inside a deferred `BEGIN` that holds no read yet, each statement replaces
//! the second entry, which ends as the one that took the read. The copy is
//! bounded and does not allocate.
//!
//! This module owns the connection's trace hook: another `sqlite3_trace_v2`
//! call on a tracked connection would leak the tracker and leave a stale
//! entry.

use std::collections::{BTreeMap, HashMap};
use std::ffi::{c_int, c_uint, c_void, CStr};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use libsqlite3_sys as ffi;

const SQL_BYTES: usize = 200;

#[derive(Clone, Copy)]
struct Sql {
    bytes: [u8; SQL_BYTES],
    len: usize,
}

impl Sql {
    fn copy(text: &[u8]) -> Self {
        let len = text.len().min(SQL_BYTES);
        let mut bytes = [0; SQL_BYTES];
        bytes[..len].copy_from_slice(&text[..len]);
        Self { bytes, len }
    }

    /// Copy at most [`SQL_BYTES`] of a NUL-terminated string, without
    /// scanning past them.
    ///
    /// # Safety
    /// `text` must point to a NUL-terminated string.
    unsafe fn copy_c(text: *const u8) -> Self {
        let mut len = 0;
        // SAFETY: the caller guarantees a terminator; reading stops at it or
        // at SQL_BYTES, whichever comes first.
        while len < SQL_BYTES && unsafe { *text.add(len) } != 0 {
            len += 1;
        }
        // SAFETY: the first `len` bytes were just read.
        Self::copy(unsafe { std::slice::from_raw_parts(text, len) })
    }

    fn text(&self) -> std::borrow::Cow<'_, str> {
        String::from_utf8_lossy(&self.bytes[..self.len])
    }
}

#[derive(Default)]
struct Opener {
    first: Option<Sql>,
    second: Option<Sql>,
    at: Option<Instant>,
}

struct Tracker {
    role: &'static str,
    /// The database file, to tell databases apart (tests open many).
    file: String,
    connected: Instant,
    opener: Mutex<Opener>,
    /// `SQLite` refused to close the connection, so it stays open.
    close_failed: std::sync::atomic::AtomicBool,
}

impl Opener {
    fn describe(&self) -> String {
        let mut sql = self
            .first
            .as_ref()
            .map_or_else(|| "unknown".to_string(), |s| s.text().into_owned());
        if let Some(second) = &self.second {
            sql.push_str(" | ");
            sql.push_str(&second.text());
        }
        sql
    }
}

/// Trackers by raw connection address; an entry leaves when `SQLite` closes
/// the connection.
fn registry() -> &'static Mutex<HashMap<usize, Arc<Tracker>>> {
    static REGISTRY: OnceLock<Mutex<HashMap<usize, Arc<Tracker>>>> = OnceLock::new();
    REGISTRY.get_or_init(Mutex::default)
}

/// Start tracking `conn` under `role` (`read`, `write`, `replay`).
///
/// # Errors
/// Returns an error when the connection handle cannot be locked.
pub(crate) async fn install(
    conn: &mut sqlx::SqliteConnection,
    role: &'static str,
) -> sqlx::Result<()> {
    let mut handle = conn.lock_handle().await?;
    let db = handle.as_raw_handle().as_ptr();
    // SAFETY: `handle` locks the connection; the returned name is copied
    // before the lock is released.
    let file = unsafe { database_file(db) };
    let tracker = Arc::new(Tracker {
        role,
        file,
        connected: Instant::now(),
        opener: Mutex::default(),
        close_failed: std::sync::atomic::AtomicBool::new(false),
    });
    if let Ok(mut registry) = registry().lock() {
        registry.insert(db as usize, tracker.clone());
    }
    let ctx = Arc::into_raw(tracker).cast_mut().cast::<c_void>();
    // SAFETY: `handle` locks the connection, so no statement runs while the
    // hook is installed. `ctx` owns one reference to the tracker; `trace`
    // releases it on SQLITE_TRACE_CLOSE, or it is released here on failure.
    let rc = unsafe {
        ffi::sqlite3_trace_v2(
            db,
            ffi::SQLITE_TRACE_STMT | ffi::SQLITE_TRACE_CLOSE,
            Some(trace),
            ctx,
        )
    };
    if rc != ffi::SQLITE_OK {
        // SAFETY: the hook was not installed, so `ctx` is still ours.
        drop(unsafe { Arc::from_raw(ctx.cast_const().cast::<Tracker>()) });
        forget(db);
        tracing::warn!(
            rc,
            role,
            "could not install the SQLite connection statement hook"
        );
    }
    Ok(())
}

/// The main database file of `db`.
///
/// # Safety
/// `db` must be a valid connection that no other thread uses meanwhile.
unsafe fn database_file(db: *mut ffi::sqlite3) -> String {
    // SAFETY: per the caller; the name is copied before returning.
    unsafe {
        let name = ffi::sqlite3_db_filename(db, c"main".as_ptr());
        if name.is_null() {
            String::new()
        } else {
            CStr::from_ptr(name).to_string_lossy().into_owned()
        }
    }
}

fn forget(db: *mut ffi::sqlite3) {
    if let Ok(mut registry) = registry().lock() {
        registry.remove(&(db as usize));
    }
}

/// The statements that opened the current transaction on `db`, and how long
/// ago. `None` when the connection is not tracked.
///
/// Call only while the connection's handle is locked, so no statement starts.
pub(crate) fn opened_by(db: *mut ffi::sqlite3) -> Option<(String, Option<Duration>)> {
    let tracker = registry().lock().ok()?.get(&(db as usize))?.clone();
    let opener = tracker.opener.lock().ok()?;
    Some((opener.describe(), opener.at.map(|at| at.elapsed())))
}

/// How many connections to name, oldest transaction first.
const REPORTED: usize = 5;

/// One tracked connection in a [`Report`].
pub(crate) struct OpenConnection {
    pub(crate) role: &'static str,
    pub(crate) opened_by: String,
    pub(crate) opened_ago: Option<Duration>,
    pub(crate) connected_ago: Duration,
    pub(crate) close_failed: bool,
}

/// Every open connection to one database: a count per role, and the ones
/// whose current or last transaction opened longest ago.
pub(crate) struct Report {
    pub(crate) counts: BTreeMap<&'static str, usize>,
    pub(crate) oldest: Vec<OpenConnection>,
}

impl Report {
    #[cfg(test)]
    pub(crate) fn count(&self, role: &str) -> usize {
        self.counts.get(role).copied().unwrap_or(0)
    }

    /// `read=3 write=1`
    pub(crate) fn counts_text(&self) -> String {
        self.counts
            .iter()
            .map(|(role, n)| format!("{role}={n}"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// `write connected 3600s ago, opened 3599s ago: BEGIN | SELECT ...; ...`
    pub(crate) fn oldest_text(&self) -> String {
        self.oldest
            .iter()
            .map(|c| {
                format!(
                    "{}{} connected {}s ago, opened {}: {}",
                    c.role,
                    if c.close_failed {
                        " (close failed)"
                    } else {
                        ""
                    },
                    c.connected_ago.as_secs(),
                    c.opened_ago.map_or_else(
                        || "never".to_string(),
                        |ago| format!("{}s ago", ago.as_secs())
                    ),
                    c.opened_by
                )
            })
            .collect::<Vec<_>>()
            .join("; ")
    }
}

impl std::fmt::Display for Report {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} | {}", self.counts_text(), self.oldest_text())
    }
}

/// Every tracked connection to the database `write_pool` opens.
pub(crate) async fn report(write_pool: &crate::StorePool) -> Report {
    let file = match write_pool.acquire().await {
        Ok(mut conn) => match conn.lock_handle().await {
            // SAFETY: the handle is locked while the name is copied.
            Ok(mut handle) => Some(unsafe { database_file(handle.as_raw_handle().as_ptr()) }),
            Err(_) => None,
        },
        Err(_) => None,
    };
    report_for(file.as_deref())
}

fn report_for(file: Option<&str>) -> Report {
    let trackers: Vec<Arc<Tracker>> = registry()
        .lock()
        .map(|registry| registry.values().cloned().collect())
        .unwrap_or_default();
    let mut counts = BTreeMap::new();
    let mut open = Vec::new();
    for tracker in trackers {
        if file.is_some_and(|file| tracker.file != file) {
            continue;
        }
        *counts.entry(tracker.role).or_insert(0) += 1;
        let Ok(opener) = tracker.opener.lock() else {
            continue;
        };
        open.push(OpenConnection {
            role: tracker.role,
            opened_by: opener.describe(),
            opened_ago: opener.at.map(|at| at.elapsed()),
            connected_ago: tracker.connected.elapsed(),
            close_failed: tracker
                .close_failed
                .load(std::sync::atomic::Ordering::Relaxed),
        });
    }
    // Oldest transaction first; connections that never ran one last.
    open.sort_by_key(|c| std::cmp::Reverse(c.opened_ago));
    open.truncate(REPORTED);
    Report {
        counts,
        oldest: open,
    }
}

/// Whether a connection is tracked, by raw address.
#[cfg(test)]
pub(crate) fn is_tracked(db: usize) -> bool {
    registry()
        .lock()
        .is_ok_and(|registry| registry.contains_key(&db))
}

/// The `sqlite3_trace_v2` hook. Never panics: a poisoned lock skips the
/// record.
unsafe extern "C" fn trace(
    event: c_uint,
    ctx: *mut c_void,
    p: *mut c_void,
    x: *mut c_void,
) -> c_int {
    let tracker = ctx.cast_const().cast::<Tracker>();
    match event {
        ffi::SQLITE_TRACE_STMT => {
            if x.is_null() {
                return 0;
            }
            // SAFETY: for SQLITE_TRACE_STMT, `p` is the starting statement
            // and `x` its SQL text, both valid for this call; `ctx` holds a
            // tracker reference until SQLITE_TRACE_CLOSE.
            unsafe {
                let db = ffi::sqlite3_db_handle(p.cast::<ffi::sqlite3_stmt>());
                // A statement started with a read already open cannot have
                // opened it; triggers ("-- " text) always run inside one.
                if ffi::sqlite3_txn_state(db, std::ptr::null()) != ffi::SQLITE_TXN_NONE {
                    return 0;
                }
                let autocommit = ffi::sqlite3_get_autocommit(db) != 0;
                let text = Sql::copy_c(x.cast_const().cast::<u8>());
                let Ok(mut opener) = (*tracker).opener.lock() else {
                    return 0;
                };
                if autocommit {
                    opener.first = Some(text);
                    opener.second = None;
                    opener.at = Some(Instant::now());
                } else if opener.first.is_some() {
                    opener.second = Some(text);
                }
            }
        }
        ffi::SQLITE_TRACE_CLOSE => {
            let db = p.cast::<ffi::sqlite3>();
            // SAFETY: SQLite fires this before it checks that the close can
            // proceed. A statement still open makes the close fail
            // (SQLITE_BUSY) and the connection stay open, so it stays tracked
            // and `ctx` stays valid. Otherwise the hook is removed first, so
            // `ctx` is never used after it is released.
            unsafe {
                let stmt = ffi::sqlite3_next_stmt(db, std::ptr::null_mut());
                if !stmt.is_null() {
                    (*tracker)
                        .close_failed
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                    let sql = ffi::sqlite3_sql(stmt);
                    let sql = if sql.is_null() {
                        String::new()
                    } else {
                        Sql::copy_c(sql.cast::<u8>()).text().into_owned()
                    };
                    tracing::warn!(
                        role = (*tracker).role,
                        open_statement = %sql,
                        "an intentd SQLite connection is closing with a statement still open; \
                         SQLite keeps it open, with any read it holds"
                    );
                    return 0;
                }
                ffi::sqlite3_trace_v2(db, 0, None, std::ptr::null_mut());
                drop(Arc::from_raw(tracker));
            }
            forget(db);
        }
        _ => {}
    }
    0
}
