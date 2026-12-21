//! PTY id allocation that survives daemon restarts.
//!
//! Clients key terminal state (scrollback cursors, saved history) by the
//! `pty-{n}` wire id, so an id reused by a later daemon boot would graft one
//! session's output onto another's. With a data dir, the allocator leases ids
//! in blocks: `<data_dir>/pty-id-floor` records the first id no boot has been
//! promised, and is raised before any id at or past it is handed out. A crash
//! skips at most the rest of a block; it never reissues an id.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

pub(crate) const ID_LEASE_FILE: &str = "pty-id-floor";
pub(crate) const ID_LEASE_BLOCK: u64 = 4096;

struct Lease {
    path: PathBuf,
    until: u64,
}

#[derive(Default)]
pub(crate) struct IdAllocator {
    next: AtomicU64,
    lease: Mutex<Option<Lease>>,
}

impl IdAllocator {
    pub(crate) fn next(&self) -> u64 {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let mut lease = self.lease.lock().unwrap();
        if let Some(lease) = lease.as_mut().filter(|l| id >= l.until) {
            let until = (id / ID_LEASE_BLOCK + 1) * ID_LEASE_BLOCK;
            if let Err(err) = write_floor(&lease.path, until) {
                tracing::warn!(%err, path = %lease.path.display(), "pty id floor not saved; a restart may reuse ids");
            }
            lease.until = until;
        }
        id
    }

    /// Continue from the floor saved in `data_dir` and keep it ahead of every
    /// id handed out from now on.
    pub(crate) fn persist_in(&self, data_dir: &Path) -> std::io::Result<()> {
        let path = data_dir.join(ID_LEASE_FILE);
        let floor = match std::fs::read_to_string(&path) {
            Ok(text) => text.trim().parse::<u64>().map_err(|err| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("{}: {err}", path.display()),
                )
            })?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => 0,
            Err(err) => return Err(err),
        };
        let mut lease = self.lease.lock().unwrap();
        let start = self.next.fetch_max(floor, Ordering::Relaxed).max(floor);
        let until = start + ID_LEASE_BLOCK;
        write_floor(&path, until)?;
        *lease = Some(Lease { path, until });
        Ok(())
    }
}

fn write_floor(path: &Path, floor: u64) -> std::io::Result<()> {
    let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
    let mut file = std::fs::File::create(&tmp)?;
    write!(file, "{floor}")?;
    file.sync_all()?;
    std::fs::rename(&tmp, path)
}
