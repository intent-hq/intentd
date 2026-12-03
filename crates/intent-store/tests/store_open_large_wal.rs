//! `Store::open` must survive a large leftover WAL (intent-hq/intent#10613).
//!
//! A daemon that stops without checkpointing leaves its `-wal` file behind.
//! The next open replays the whole WAL into the WAL index before its first
//! read: about 2 s per GB here, and 2.5 min for the reporter's 54 GB. That
//! replay ran inside the write pool's first connect, so startup failed with
//! "write pool exhausted (acquire timeout exceeded)" after 10 s.
//!
//! This binary installs a default `SQLite` VFS that stalls each WAL-header
//! read past that deadline. Only a WAL index rebuild reads the header from
//! the file, so this reproduces a slow replay without a multi-GB file and
//! counts how many rebuilds an open runs.

use std::ffi::{c_char, c_int, c_void};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use libsqlite3_sys as ffi;

/// Longer than the write pool's 10 s acquire timeout.
const STALL: Duration = Duration::from_secs(11);

/// While set, every read of a `-wal` file header stalls for [`STALL`].
static STALL_WAL_READ: AtomicBool = AtomicBool::new(false);
/// WAL-header reads that stalled: one per WAL index rebuild.
static STALLS: AtomicU64 = AtomicU64::new(0);
/// Serializes the tests: the VFS flag and the checkpoint threshold are process-global.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[repr(C)]
struct ShimFile {
    base: ffi::sqlite3_file,
    real: *mut ffi::sqlite3_file,
    wal: bool,
}

struct BaseVfs(*mut ffi::sqlite3_vfs);
// SAFETY: the platform VFS is a process-lifetime static that SQLite
// documents as safe to use from any thread.
unsafe impl Send for BaseVfs {}
unsafe impl Sync for BaseVfs {}

static BASE: OnceLock<BaseVfs> = OnceLock::new();

unsafe fn real(file: *mut ffi::sqlite3_file) -> *mut ffi::sqlite3_file {
    unsafe { (*file.cast::<ShimFile>()).real }
}

unsafe fn methods(file: *mut ffi::sqlite3_file) -> &'static ffi::sqlite3_io_methods {
    unsafe { &*(*real(file)).pMethods }
}

macro_rules! forward {
    ($name:ident, $method:ident, ($($arg:ident: $ty:ty),*) -> $ret:ty) => {
        unsafe extern "C" fn $name(file: *mut ffi::sqlite3_file $(, $arg: $ty)*) -> $ret {
            unsafe { (methods(file).$method.expect(stringify!($method)))(real(file) $(, $arg)*) }
        }
    };
}

forward!(shim_close, xClose, () -> c_int);
forward!(shim_write, xWrite, (buf: *const c_void, amount: c_int, offset: ffi::sqlite3_int64) -> c_int);
forward!(shim_truncate, xTruncate, (size: ffi::sqlite3_int64) -> c_int);
forward!(shim_file_size, xFileSize, (size: *mut ffi::sqlite3_int64) -> c_int);
forward!(shim_lock, xLock, (level: c_int) -> c_int);
forward!(shim_unlock, xUnlock, (level: c_int) -> c_int);
forward!(shim_check_reserved_lock, xCheckReservedLock, (out: *mut c_int) -> c_int);
forward!(shim_file_control, xFileControl, (op: c_int, arg: *mut c_void) -> c_int);
forward!(shim_sector_size, xSectorSize, () -> c_int);
forward!(shim_device_characteristics, xDeviceCharacteristics, () -> c_int);
forward!(shim_shm_map, xShmMap, (page: c_int, size: c_int, extend: c_int, out: *mut *mut c_void) -> c_int);
forward!(shim_shm_lock, xShmLock, (offset: c_int, n: c_int, flags: c_int) -> c_int);
forward!(shim_shm_unmap, xShmUnmap, (delete: c_int) -> c_int);
forward!(shim_fetch, xFetch, (offset: ffi::sqlite3_int64, amount: c_int, out: *mut *mut c_void) -> c_int);
forward!(shim_unfetch, xUnfetch, (offset: ffi::sqlite3_int64, page: *mut c_void) -> c_int);

unsafe extern "C" fn shim_shm_barrier(file: *mut ffi::sqlite3_file) {
    unsafe { (methods(file).xShmBarrier.expect("xShmBarrier"))(real(file)) }
}

unsafe extern "C" fn shim_read(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    amount: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    unsafe {
        if (*file.cast::<ShimFile>()).wal && offset == 0 && STALL_WAL_READ.load(Ordering::SeqCst) {
            STALLS.fetch_add(1, Ordering::SeqCst);
            // timing-guard: the stall IS the fixture — a WAL replay slower than the deadline.
            std::thread::sleep(STALL);
        }
        (methods(file).xRead.expect("xRead"))(real(file), buf, amount, offset)
    }
}

unsafe extern "C" fn shim_sync(file: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    unsafe { (methods(file).xSync.expect("xSync"))(real(file), flags) }
}
static SHIM_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 3,
    xClose: Some(shim_close),
    xRead: Some(shim_read),
    xWrite: Some(shim_write),
    xTruncate: Some(shim_truncate),
    xSync: Some(shim_sync),
    xFileSize: Some(shim_file_size),
    xLock: Some(shim_lock),
    xUnlock: Some(shim_unlock),
    xCheckReservedLock: Some(shim_check_reserved_lock),
    xFileControl: Some(shim_file_control),
    xSectorSize: Some(shim_sector_size),
    xDeviceCharacteristics: Some(shim_device_characteristics),
    xShmMap: Some(shim_shm_map),
    xShmLock: Some(shim_shm_lock),
    xShmBarrier: Some(shim_shm_barrier),
    xShmUnmap: Some(shim_shm_unmap),
    xFetch: Some(shim_fetch),
    xUnfetch: Some(shim_unfetch),
};

unsafe extern "C" fn shim_open(
    _vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    let base = BASE.get().expect("shim VFS installed").0;
    unsafe {
        let shim = file.cast::<ShimFile>();
        // `szOsFile` reserves the real file directly after `ShimFile`, whose
        // `repr(C)` size is a multiple of its (8-byte) alignment, so the real
        // file is as aligned as `sqlite3_file` needs.
        let real = shim.add(1).cast::<ffi::sqlite3_file>();
        (*shim).real = real;
        (*shim).wal = flags & ffi::SQLITE_OPEN_WAL != 0;
        (*real).pMethods = std::ptr::null();
        let rc = ((*base).xOpen.expect("xOpen"))(base, name, real, flags, out_flags);
        (*file).pMethods = if (*real).pMethods.is_null() {
            std::ptr::null()
        } else {
            &raw const SHIM_METHODS
        };
        rc
    }
}

/// Make the stalling shim the default VFS for every connection in this process.
fn install_shim() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| unsafe {
        let base = ffi::sqlite3_vfs_find(std::ptr::null());
        assert!(!base.is_null(), "no default SQLite VFS");
        assert!((*base).iVersion >= 1);
        BASE.set(BaseVfs(base)).ok().expect("base VFS set once");
        let mut shim = std::ptr::read(base);
        shim.szOsFile =
            c_int::try_from(std::mem::size_of::<ShimFile>()).unwrap() + (*base).szOsFile;
        shim.zName = c"intent-stall-wal-read".as_ptr();
        shim.pNext = std::ptr::null_mut();
        shim.xOpen = Some(shim_open);
        let rc = ffi::sqlite3_vfs_register(Box::into_raw(Box::new(shim)), 1);
        assert_eq!(rc, ffi::SQLITE_OK, "register shim VFS");
    });
}

fn wal_path(db: &Path) -> std::path::PathBuf {
    let mut path = db.as_os_str().to_os_string();
    path.push("-wal");
    path.into()
}

fn wal_len(db: &Path) -> u64 {
    std::fs::metadata(wal_path(db)).map_or(0, |meta| meta.len())
}

/// Leave `crashed` as a migrated store plus an uncheckpointed WAL holding
/// `ROWS` committed rows, as a daemon that died mid-run leaves it.
const ROWS: i64 = 2_000;

async fn crashed_store(dir: &Path) -> std::path::PathBuf {
    use sqlx::{ConnectOptions, Connection};
    let live = dir.join("live.db");
    intent_store::Store::open(&live)
        .await
        .unwrap_or_else(|error| panic!("open store: {error}"))
        .close()
        .await;
    let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&live)
        .pragma("wal_autocheckpoint", "0")
        .connect()
        .await
        .expect("connect writer");
    sqlx::query("CREATE TABLE wal_fixture(id INTEGER PRIMARY KEY, body BLOB)")
        .execute(&mut conn)
        .await
        .expect("create fixture table");
    sqlx::query(
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < ?) \
         INSERT INTO wal_fixture SELECT x, randomblob(3000) FROM n",
    )
    .bind(ROWS)
    .execute(&mut conn)
    .await
    .expect("grow WAL");
    let crashed = dir.join("crashed.db");
    std::fs::copy(&live, &crashed).expect("copy database");
    std::fs::copy(wal_path(&live), wal_path(&crashed)).expect("copy WAL");
    conn.close().await.expect("close writer");
    crashed
}

/// Open the crashed store as the daemon does while every WAL index rebuild
/// stalls past the write pool's acquire timeout. Returns the store and the
/// number of rebuilds the open ran.
async fn open_with_slow_replay(crashed: &Path) -> (intent_store::Store, u64) {
    let before = STALLS.load(Ordering::SeqCst);
    STALL_WAL_READ.store(true, Ordering::SeqCst);
    let opened = intent_store::Store::open_for_daemon(crashed).await;
    STALL_WAL_READ.store(false, Ordering::SeqCst);
    let store = opened.unwrap_or_else(|error| panic!("open daemon store: {error}"));
    (store, STALLS.load(Ordering::SeqCst) - before)
}

async fn fixture_rows(store: &intent_store::Store) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM wal_fixture")
        .fetch_one(store.read_pool())
        .await
        .expect("count replayed rows")
}

/// Regression (intent-hq/intent#10613 part 2): a large leftover WAL whose
/// replay takes longer than the write pool's acquire timeout must not fail
/// startup, must keep the WAL's committed rows, and is truncated before the
/// pools open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_open_survives_a_slow_leftover_wal_replay() {
    let _serial = SERIAL.lock().await;
    install_shim();
    let dir = tempfile::tempdir().unwrap();
    let crashed = crashed_store(dir.path()).await;
    let grown = wal_len(&crashed);
    assert!(grown > 4 << 20, "fixture WAL is only {grown} bytes");
    intent_store::set_pre_pool_checkpoint_wal_bytes_for_test(grown);

    let (store, rebuilds) = open_with_slow_replay(&crashed).await;
    assert_eq!(
        rebuilds, 1,
        "the open did not rebuild the WAL index exactly once"
    );
    assert_eq!(
        fixture_rows(&store).await,
        ROWS,
        "rows committed only in the WAL were lost"
    );
    let left = wal_len(&crashed);
    assert!(
        left < 1 << 20,
        "startup left a {left}-byte WAL (was {grown})"
    );
    store.close().await;
}

/// A leftover WAL below the checkpoint threshold is replayed once, outside
/// the acquire deadline, and the pools reuse that index: no second rebuild,
/// and no TRUNCATE copy slows the start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_open_reuses_the_replayed_index_for_a_small_wal() {
    let _serial = SERIAL.lock().await;
    install_shim();
    let dir = tempfile::tempdir().unwrap();
    let crashed = crashed_store(dir.path()).await;
    let grown = wal_len(&crashed);
    intent_store::set_pre_pool_checkpoint_wal_bytes_for_test(grown + 1);

    let (store, rebuilds) = open_with_slow_replay(&crashed).await;
    assert_eq!(rebuilds, 1, "the pools rebuilt the WAL index again");
    let left = wal_len(&crashed);
    assert!(
        left >= grown,
        "a {grown}-byte WAL was checkpointed to {left} bytes before the pools opened"
    );
    assert_eq!(
        fixture_rows(&store).await,
        ROWS,
        "rows committed only in the WAL were lost"
    );
    store.close().await;
}
