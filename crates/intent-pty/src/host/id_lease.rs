//! PTY id allocation that survives daemon restarts.
//!
//! Clients key terminal state (scrollback cursors, saved history) by the
//! `pty-{n}` wire id, so an id reused by a later daemon boot would graft one
//! session's output onto another's. With a data dir, the allocator leases ids
//! in blocks: `<data_dir>/pty-id-floor` records the first id no boot has been
//! promised, and is durably raised before any id at or past it is handed out.
//! A crash skips at most the rest of a block; it never reissues an id.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

pub(crate) const ID_LEASE_FILE: &str = "pty-id-floor";
pub(crate) const ID_LEASE_BLOCK: u64 = 4096;

struct Lease {
    /// `None` for a range reserved elsewhere: it cannot be extended here.
    path: Option<PathBuf>,
    until: u64,
}

#[derive(Default)]
struct State {
    next: u64,
    lease: Option<Lease>,
}

#[derive(Default)]
pub(crate) struct IdAllocator {
    state: Mutex<State>,
}

impl IdAllocator {
    /// The next id. With a lease, refuses rather than hand out an id the
    /// saved floor does not cover.
    pub(crate) fn next(&self) -> std::io::Result<u64> {
        let mut state = self.state.lock().unwrap();
        let id = state.next;
        if let Some(lease) = state.lease.as_mut().filter(|l| id >= l.until) {
            let path = lease.path.as_ref().ok_or_else(exhausted)?;
            let until = (id / ID_LEASE_BLOCK + 1)
                .checked_mul(ID_LEASE_BLOCK)
                .ok_or_else(exhausted)?;
            write_floor(path, until)?;
            lease.until = until;
        }
        state.next = id.checked_add(1).ok_or_else(exhausted)?;
        Ok(id)
    }

    /// Continue from the floor saved in `data_dir` and keep it ahead of every
    /// id handed out from now on.
    pub(crate) fn persist_in(&self, data_dir: &Path) -> std::io::Result<()> {
        let path = data_dir.join(ID_LEASE_FILE);
        let mut state = self.state.lock().unwrap();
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
        let start = state.next.max(floor);
        let until = start.checked_add(ID_LEASE_BLOCK).ok_or_else(exhausted)?;
        write_floor(&path, until)?;
        state.next = start;
        state.lease = Some(Lease {
            path: Some(path),
            until,
        });
        Ok(())
    }

    /// Hand out only ids in `[start, end)`, a range the caller reserved in
    /// shared storage, and refuse once it is used up.
    pub(crate) fn lease_range(&self, start: u64, end: u64) -> std::io::Result<()> {
        let mut state = self.state.lock().unwrap();
        let next = state.next.max(start);
        if next >= end {
            return Err(exhausted());
        }
        state.next = next;
        state.lease = Some(Lease {
            path: None,
            until: end,
        });
        Ok(())
    }
}

fn exhausted() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, "pty ids exhausted")
}

/// Atomically and durably replace the floor file. A mount that does not
/// support a directory sync is accepted; any other sync error fails the write.
fn write_floor(path: &Path, floor: u64) -> std::io::Result<()> {
    static WRITES: AtomicU64 = AtomicU64::new(0);
    let tmp = path.with_extension(format!(
        "tmp-{}-{}",
        std::process::id(),
        WRITES.fetch_add(1, Ordering::Relaxed)
    ));
    let written = (|| {
        let mut file = std::fs::File::create(&tmp)?;
        write!(file, "{floor}")?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, path)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written?;
    #[cfg(unix)]
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        if let Err(err) = std::fs::File::open(dir).and_then(|d| d.sync_all()) {
            if !dir_sync_unsupported(&err) {
                return Err(err);
            }
        }
    }
    Ok(())
}

/// Some mounts (FUSE, SMB, some network filesystems) refuse an fsync on a
/// directory; the rename is as durable as such a mount allows.
#[cfg(unix)]
fn dir_sync_unsupported(err: &std::io::Error) -> bool {
    use nix::errno::Errno;
    err.kind() == std::io::ErrorKind::Unsupported
        || [Errno::EINVAL, Errno::ENOTSUP, Errno::EOPNOTSUPP]
            .iter()
            .any(|e| err.raw_os_error() == Some(*e as i32))
}
