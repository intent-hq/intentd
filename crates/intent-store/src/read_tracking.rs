//! Records the statements that opened each read-pool connection's current
//! transaction, so a read left open names the code behind it
//! (intent-hq/intent#10613).
//!
//! A `sqlite3_trace_v2` statement hook runs on the connection's worker thread
//! as each statement starts. A statement started outside any transaction
//! (autocommit on, no read open) becomes the opener; when it was a `BEGIN`,
//! the first statement after it is kept too. The copy is bounded and does
//! not allocate.

use std::collections::HashMap;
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

type Tracker = Mutex<Opener>;

/// Trackers by raw connection address; an entry leaves when `SQLite` closes
/// the connection.
fn registry() -> &'static Mutex<HashMap<usize, Arc<Tracker>>> {
    static REGISTRY: OnceLock<Mutex<HashMap<usize, Arc<Tracker>>>> = OnceLock::new();
    REGISTRY.get_or_init(Mutex::default)
}

/// Start recording openers on `conn`.
///
/// # Errors
/// Returns an error when the connection handle cannot be locked.
pub(crate) async fn install(conn: &mut sqlx::SqliteConnection) -> sqlx::Result<()> {
    let mut handle = conn.lock_handle().await?;
    let db = handle.as_raw_handle().as_ptr();
    let tracker = Arc::new(Tracker::default());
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
        tracing::warn!(rc, "could not install the read-connection statement hook");
    }
    Ok(())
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
    let opener = tracker.lock().ok()?;
    let mut sql = opener
        .first
        .as_ref()
        .map_or_else(|| "unknown".to_string(), |s| s.text().into_owned());
    if let Some(second) = &opener.second {
        sql.push_str(" | ");
        sql.push_str(&second.text());
    }
    Some((sql, opener.at.map(|at| at.elapsed())))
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
                let autocommit = ffi::sqlite3_get_autocommit(db) != 0;
                let fresh = autocommit
                    && ffi::sqlite3_txn_state(db, std::ptr::null()) == ffi::SQLITE_TXN_NONE;
                let text = CStr::from_ptr(x.cast_const().cast()).to_bytes();
                let Ok(mut opener) = (*tracker).lock() else {
                    return 0;
                };
                if fresh {
                    opener.first = Some(Sql::copy(text));
                    opener.second = None;
                    opener.at = Some(Instant::now());
                } else if !autocommit
                    && opener.first.is_some()
                    && opener.second.is_none()
                    && !text.starts_with(b"--")
                {
                    opener.second = Some(Sql::copy(text));
                }
            }
        }
        ffi::SQLITE_TRACE_CLOSE => {
            let db = p.cast::<ffi::sqlite3>();
            // SAFETY: SQLite fires this before it checks that the close can
            // proceed, and the connection stays open on SQLITE_BUSY; removing
            // the hook first means `ctx` is never used after it is released.
            unsafe {
                ffi::sqlite3_trace_v2(db, 0, None, std::ptr::null_mut());
                drop(Arc::from_raw(tracker));
            }
            forget(db);
        }
        _ => {}
    }
    0
}
