//! Anchored file system calls on Unix: every path is walked from `/` with
//! `openat(O_NOFOLLOW)`, and the last step runs relative to its parent's
//! handle.

use std::ffi::{OsStr, OsString};
use std::os::fd::{AsFd, OwnedFd};
use std::path::{Component, Path};

use nix::dir::Dir as NixDir;
use nix::fcntl::{openat, renameat, AtFlags, OFlag, AT_FDCWD};
use nix::sys::stat::{fstat, fstatat, mkdirat, FileStat, Mode, SFlag};
use nix::unistd::{unlinkat, UnlinkatFlags};

use super::{Io, Kind, Open, Stat};

fn io(e: nix::Error) -> std::io::Error {
    std::io::Error::from(e)
}

const DIR_FLAGS: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

/// An open directory handle.
#[derive(Debug)]
pub(crate) struct Dir(OwnedFd);

/// A symlink was met where none may be followed.
pub(crate) fn is_link_error(e: &std::io::Error) -> bool {
    e.raw_os_error() == Some(libc::ELOOP)
}

/// `rmdir` of a directory that still has entries.
pub(crate) fn is_not_empty(e: &std::io::Error) -> bool {
    e.raw_os_error() == Some(libc::ENOTEMPTY) || e.raw_os_error() == Some(libc::EEXIST)
}

fn root() -> Io<OwnedFd> {
    openat(AT_FDCWD, "/", DIR_FLAGS, Mode::empty()).map_err(io)
}

/// Open the directory `dir` (absolute) without following any symlink.
pub(crate) fn open_dir(dir: &Path) -> Io<Dir> {
    let mut fd = root()?;
    for comp in dir.components() {
        match comp {
            Component::RootDir => {}
            Component::Normal(name) => {
                fd = openat(&fd, name, DIR_FLAGS, Mode::empty()).map_err(io)?;
            }
            _ => return Err(std::io::Error::other("the path is not canonical")),
        }
    }
    Ok(Dir(fd))
}

/// The anchored parent handle and the last name of `path`.
pub(crate) fn parent(path: &Path) -> Io<(Dir, &OsStr)> {
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(std::io::Error::other("the path has no parent"));
    };
    Ok((open_dir(parent)?, name))
}

/// Open the file `name` in `dir`, never following a symlink.
pub(crate) fn open_in(dir: &Dir, name: &OsStr, how: Open) -> Io<std::fs::File> {
    let (flags, mode) = match how {
        Open::Read => (OFlag::O_RDONLY | OFlag::O_NONBLOCK, Mode::empty()),
        Open::CreateNew => (
            OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL,
            Mode::from_bits_truncate(0o644),
        ),
        Open::Append => (
            OFlag::O_WRONLY | OFlag::O_APPEND | OFlag::O_CREAT,
            Mode::from_bits_truncate(0o644),
        ),
    };
    let fd = openat(
        &dir.0,
        name,
        flags | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        mode,
    )
    .map_err(io)?;
    Ok(std::fs::File::from(fd))
}

fn to_stat(st: &FileStat) -> Stat {
    let fmt = SFlag::from_bits_truncate(st.st_mode) & SFlag::S_IFMT;
    let kind = if fmt == SFlag::S_IFLNK {
        Kind::Symlink
    } else if fmt == SFlag::S_IFDIR {
        Kind::Directory
    } else if fmt == SFlag::S_IFREG {
        Kind::File
    } else {
        Kind::Other
    };
    // The 64-bit Unix targets intentd ships for have 64-bit `time_t`,
    // `long` and `off_t`.
    #[cfg(target_os = "macos")]
    let created = Some((st.st_birthtime, st.st_birthtime_nsec));
    #[cfg(not(target_os = "macos"))]
    let created = None;
    Stat {
        kind,
        size: u64::try_from(st.st_size).unwrap_or(0),
        modified: Some((st.st_mtime, st.st_mtime_nsec)),
        created,
    }
}

/// `lstat` of `name` in `dir`.
pub(crate) fn lstat_in(dir: &Dir, name: &OsStr) -> Io<Stat> {
    fstatat(&dir.0, name, AtFlags::AT_SYMLINK_NOFOLLOW)
        .map(|st| to_stat(&st))
        .map_err(io)
}

/// `fstat` of the open directory itself.
pub(crate) fn stat_dir(dir: &Dir) -> Io<Stat> {
    fstat(&dir.0).map(|st| to_stat(&st)).map_err(io)
}

pub(crate) fn mkdir_in(dir: &Dir, name: &OsStr) -> Io<()> {
    mkdirat(&dir.0, name, Mode::from_bits_truncate(0o755)).map_err(io)
}

/// Create every missing directory of `path` (absolute, canonical up to its
/// existing part), anchored at each step.
pub(crate) fn mkdir_all(path: &Path) -> Io<()> {
    let mut fd = root()?;
    for comp in path.components() {
        match comp {
            Component::RootDir => {}
            Component::Normal(name) => {
                match mkdirat(&fd, name, Mode::from_bits_truncate(0o755)) {
                    Ok(()) | Err(nix::Error::EEXIST) => {}
                    Err(e) => return Err(io(e)),
                }
                fd = openat(&fd, name, DIR_FLAGS, Mode::empty()).map_err(io)?;
            }
            _ => return Err(std::io::Error::other("the path is not canonical")),
        }
    }
    Ok(())
}

pub(crate) fn unlink_in(dir: &Dir, name: &OsStr, is_dir: bool) -> Io<()> {
    let flag = if is_dir {
        UnlinkatFlags::RemoveDir
    } else {
        UnlinkatFlags::NoRemoveDir
    };
    unlinkat(&dir.0, name, flag).map_err(io)
}

/// Rename `from` to `to` in `dir`, replacing `to`.
pub(crate) fn rename_in(dir: &Dir, from: &OsStr, to: &OsStr) -> Io<()> {
    renameat(&dir.0, from, &dir.0, to).map_err(io)
}

/// The entries of `dir` (not `.` / `..`), with their `lstat`.
pub(crate) fn entries(dir: &Dir) -> Io<Vec<(OsString, Stat)>> {
    let dup = dir.0.as_fd().try_clone_to_owned()?;
    let mut d = NixDir::from_fd(dup).map_err(io)?;
    let mut out = Vec::new();
    for entry in d.iter() {
        let entry = entry.map_err(io)?;
        let name = entry.file_name().to_bytes();
        if name == b"." || name == b".." {
            continue;
        }
        let name = <OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(name).to_os_string();
        if let Ok(st) = lstat_in(dir, &name) {
            out.push((name, st));
        }
    }
    Ok(out)
}

/// Remove the directory `name` in `dir` and everything under it, never
/// following a symlink (a link is removed, its target untouched).
pub(crate) fn remove_tree_in(dir: &Dir, name: &OsStr) -> Io<()> {
    let sub = Dir(openat(&dir.0, name, DIR_FLAGS, Mode::empty()).map_err(io)?);
    for (child, st) in entries(&sub)? {
        if st.kind == Kind::Directory {
            remove_tree_in(&sub, &child)?;
        } else {
            unlink_in(&sub, &child, false)?;
        }
    }
    unlink_in(dir, name, true)
}
