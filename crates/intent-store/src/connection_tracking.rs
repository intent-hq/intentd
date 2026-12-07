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
//! A tracker leaves the registry only when `SQLite` actually closes the
//! connection: its client-data destructor runs after `sqlite3_close` has
//! checked that no statement is still open. One whose close was refused stays
//! listed as such.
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
    /// A close started. Still registered afterwards means `SQLite` refused
    /// it (a statement still open), so the connection stays open.
    closing: std::sync::atomic::AtomicBool,
}

/// Client data whose destructor `SQLite` runs once it commits to closing.
struct CloseGuard {
    db: *mut ffi::sqlite3,
    /// The trace hook's tracker reference.
    ctx: *const Tracker,
}

const CLIENT_DATA: &std::ffi::CStr = c"intentd_connection_tracking";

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
        closing: std::sync::atomic::AtomicBool::new(false),
    });
    if let Ok(mut registry) = registry().lock() {
        registry.insert(db as usize, tracker.clone());
    }
    let ctx = Arc::into_raw(tracker);
    // SAFETY: `handle` locks the connection, so no statement runs while the
    // hook is installed. `ctx` owns one reference to the tracker, released by
    // `release` once SQLite closes the connection, or here on failure.
    let installed = unsafe {
        ffi::sqlite3_trace_v2(
            db,
            ffi::SQLITE_TRACE_STMT | ffi::SQLITE_TRACE_CLOSE,
            Some(trace),
            ctx.cast_mut().cast::<c_void>(),
        ) == ffi::SQLITE_OK
            && ffi::sqlite3_set_clientdata(
                db,
                CLIENT_DATA.as_ptr(),
                Box::into_raw(Box::new(CloseGuard { db, ctx })).cast::<c_void>(),
                Some(release),
            ) == ffi::SQLITE_OK
    };
    if !installed {
        // SAFETY: a failed `sqlite3_set_clientdata` has already run the
        // destructor, which releases everything; otherwise the hook never
        // went in, so remove it and release `ctx` here.
        unsafe {
            if is_tracked(db as usize) {
                ffi::sqlite3_trace_v2(db, 0, None, std::ptr::null_mut());
                drop(Arc::from_raw(ctx));
                forget(db);
            }
        }
        tracing::warn!(
            role,
            "could not install the SQLite connection statement hook"
        );
    }
    Ok(())
}

/// The client-data destructor: `SQLite` is closing the connection for good.
///
/// # Safety
/// `data` must be the `CloseGuard` boxed by `install`, passed once.
unsafe extern "C" fn release(data: *mut c_void) {
    // SAFETY: per the contract; the hook is removed before its tracker
    // reference is released, so no later trace event can use it (with
    // `sqlite3_close_v2`, statements may still run after this).
    unsafe {
        let guard = Box::from_raw(data.cast::<CloseGuard>());
        ffi::sqlite3_trace_v2(guard.db, 0, None, std::ptr::null_mut());
        drop(Arc::from_raw(guard.ctx));
        forget(guard.db);
    }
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
const REPORTED: usize = 8;

/// One tracked connection in a [`Report`].
pub(crate) struct OpenConnection {
    pub(crate) role: &'static str,
    pub(crate) opened_by: String,
    pub(crate) opened_ago: Option<Duration>,
    pub(crate) connected_ago: Duration,
    /// A close started and the connection is still open: `SQLite` refused
    /// it, or (briefly) it is still closing.
    pub(crate) close_refused: bool,
}

/// Every open connection to one database: a count per role, and the ones
/// that started no transaction since the pin was seen, or whose close was
/// refused.
pub(crate) struct Report {
    pub(crate) counts: BTreeMap<&'static str, usize>,
    pub(crate) oldest: Vec<OpenConnection>,
}
impl Report {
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
                    if c.close_refused {
                        " (closing or close refused)"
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

/// The pooled write connection, read while the checkpoint held it.
pub(crate) struct Writer {
    db: usize,
    file: String,
}

impl Writer {
    pub(crate) async fn of(conn: &mut sqlx::SqliteConnection) -> sqlx::Result<Self> {
        let mut handle = conn.lock_handle().await?;
        let db = handle.as_raw_handle().as_ptr();
        // SAFETY: the handle is locked while the name is copied.
        let file = unsafe { database_file(db) };
        Ok(Self {
            db: db as usize,
            file,
        })
    }

    #[cfg(test)]
    pub(crate) fn db(&self) -> usize {
        self.db
    }
}

/// Every tracked connection to the writer's database. Names those that
/// could hold a read: idle for at least `idle_for`, and neither listed in
/// `without_read` (raw addresses checked to hold none) nor `writer`, the
/// pooled write connection the last forced checkpoint ran on. Without a
/// writer, connections to every database are counted.
pub(crate) fn report(
    writer: Option<&Writer>,
    idle_for: Duration,
    without_read: &[usize],
) -> Report {
    let mut skip = without_read.to_vec();
    skip.extend(writer.map(|w| w.db));
    report_for(writer.map(|w| w.file.as_str()), idle_for, &skip)
}

fn report_for(file: Option<&str>, idle_for: Duration, skip: &[usize]) -> Report {
    let trackers: Vec<(usize, Arc<Tracker>)> = registry()
        .lock()
        .map(|registry| {
            registry
                .iter()
                .map(|(db, tracker)| (*db, tracker.clone()))
                .collect()
        })
        .unwrap_or_default();
    let mut counts = BTreeMap::new();
    let mut open = Vec::new();
    for (db, tracker) in trackers {
        if file.is_some_and(|file| tracker.file != file) {
            continue;
        }
        *counts.entry(tracker.role).or_insert(0) += 1;
        let Ok(opener) = tracker.opener.lock() else {
            continue;
        };
        let opened_ago = opener.at.map(|at| at.elapsed());
        let close_refused = tracker.closing.load(std::sync::atomic::Ordering::Relaxed);
        if !close_refused && (skip.contains(&db) || opened_ago.is_none_or(|ago| ago < idle_for)) {
            continue;
        }
        open.push(OpenConnection {
            role: tracker.role,
            opened_by: opener.describe(),
            opened_ago,
            connected_ago: tracker.connected.elapsed(),
            close_refused,
        });
    }
    // Refused closes first, then the oldest transaction.
    open.sort_by_key(|c| {
        (
            std::cmp::Reverse(c.close_refused),
            std::cmp::Reverse(c.opened_ago),
        )
    });
    open.truncate(REPORTED);
    Report {
        counts,
        oldest: open,
    }
}

/// Whether a connection is tracked, by raw address.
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
            // SAFETY: `ctx` stays valid until `release` runs, after this.
            // SQLite fires this before it decides whether the close can
            // proceed, so only `release` removes the tracker.
            unsafe {
                (*tracker)
                    .closing
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }
        }
        _ => {}
    }
    0
}
