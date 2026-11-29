//! Anchored file system calls on Windows (PROTOCOL §5.60 "Windows paths"):
//! every path is walked from its volume root, one component at a time, with
//! `NtCreateFile` relative to the parent directory's handle and
//! `FILE_OPEN_REPARSE_POINT`, so no reparse point is ever followed. A
//! name-surrogate reparse point (a symbolic link, a junction, a mount point)
//! counts as a symlink: the walk refuses it, `lstat` reports it, and a
//! delete removes the link itself. Every other call runs on a handle.
//!
//! Platform contracts:
//! - <https://learn.microsoft.com/en-us/windows-hardware/drivers/ddi/ntifs/nf-ntifs-ntcreatefile>
//! - <https://learn.microsoft.com/en-us/windows/win32/fileio/reparse-point-tags>
//! - <https://learn.microsoft.com/en-us/windows/win32/api/winbase/ns-winbase-file_full_dir_info>

use std::ffi::{OsStr, OsString};
use std::mem::size_of;
use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
use std::path::{Component, Path, Prefix};
use std::ptr::{null, null_mut};

use windows_sys::Wdk::Foundation::OBJECT_ATTRIBUTES;
use windows_sys::Wdk::Storage::FileSystem::{
    NtCreateFile, FILE_CREATE, FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_OPEN,
    FILE_OPEN_IF, FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT,
    NTCREATEFILE_CREATE_DISPOSITION, NTCREATEFILE_CREATE_OPTIONS,
};
use windows_sys::Win32::Foundation::{
    RtlNtStatusToDosError, ERROR_DIR_NOT_EMPTY, ERROR_INVALID_PARAMETER, ERROR_NOT_SUPPORTED,
    ERROR_NO_MORE_FILES, ERROR_STOPPED_ON_SYMLINK, HANDLE, INVALID_HANDLE_VALUE,
    OBJ_CASE_INSENSITIVE, UNICODE_STRING,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FileAttributeTagInfo, FileBasicInfo, FileDispositionInfo, FileDispositionInfoEx,
    FileFullDirectoryInfo, FileFullDirectoryRestartInfo, FileRenameInfo, FileStandardInfo,
    GetFileInformationByHandleEx, SetFileInformationByHandle, DELETE, FILE_APPEND_DATA,
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_REPARSE_POINT,
    FILE_ATTRIBUTE_TAG_INFO, FILE_BASIC_INFO, FILE_DISPOSITION_FLAG_DELETE,
    FILE_DISPOSITION_FLAG_IGNORE_READONLY_ATTRIBUTE, FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
    FILE_DISPOSITION_INFO, FILE_DISPOSITION_INFO_EX, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_OPEN_REPARSE_POINT, FILE_FULL_DIR_INFO, FILE_GENERIC_READ, FILE_GENERIC_WRITE,
    FILE_INFO_BY_HANDLE_CLASS, FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES, FILE_RENAME_INFO,
    FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_STANDARD_INFO, FILE_TRAVERSE,
    OPEN_EXISTING, SYNCHRONIZE,
};
use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;

use super::{Io, Kind, Open, Stat};

const SHARE_ALL: u32 = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
const DIR_ACCESS: u32 = FILE_LIST_DIRECTORY | FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
/// Microsoft's name-surrogate bit: the reparse point stands for another
/// named entity (a symbolic link, a junction, a mount point, a WSL link).
const NAME_SURROGATE: u32 = 0x2000_0000;
/// 100 ns ticks between 1601-01-01 and 1970-01-01.
const UNIX_EPOCH_TICKS: i64 = 116_444_736_000_000_000;

/// An open directory handle.
#[derive(Debug)]
pub(crate) struct Dir(OwnedHandle);

fn link_error() -> std::io::Error {
    std::io::Error::from_raw_os_error(ERROR_STOPPED_ON_SYMLINK.cast_signed())
}

/// A link was met where none may be followed.
pub(crate) fn is_link_error(e: &std::io::Error) -> bool {
    e.raw_os_error() == Some(ERROR_STOPPED_ON_SYMLINK.cast_signed())
}

/// Removing a directory that still has entries.
pub(crate) fn is_not_empty(e: &std::io::Error) -> bool {
    e.raw_os_error() == Some(ERROR_DIR_NOT_EMPTY.cast_signed())
}

fn wide(s: &OsStr) -> Vec<u16> {
    s.encode_wide().collect()
}

/// `NtCreateFile` of the single name `name` relative to `dir`. The name
/// never holds a separator (it is one path component).
fn nt_open(
    dir: &OwnedHandle,
    name: &OsStr,
    access: u32,
    disposition: NTCREATEFILE_CREATE_DISPOSITION,
    options: NTCREATEFILE_CREATE_OPTIONS,
) -> Io<OwnedHandle> {
    let mut name16 = wide(name);
    if name16.is_empty()
        || name16
            .iter()
            .any(|&c| c == u16::from(b'\\') || c == u16::from(b'/'))
    {
        return Err(std::io::Error::other("the path is not canonical"));
    }
    let bytes = u16::try_from(name16.len() * 2)
        .map_err(|_| std::io::Error::other("the name is too long"))?;
    let unicode = UNICODE_STRING {
        Length: bytes,
        MaximumLength: bytes,
        Buffer: name16.as_mut_ptr(),
    };
    let attrs = OBJECT_ATTRIBUTES {
        Length: u32::try_from(size_of::<OBJECT_ATTRIBUTES>()).expect("fits u32"),
        RootDirectory: dir.as_raw_handle(),
        ObjectName: &raw const unicode,
        // NTFS names compare case-insensitively, like every Win32 open.
        Attributes: OBJ_CASE_INSENSITIVE,
        SecurityDescriptor: null(),
        SecurityQualityOfService: null(),
    };
    let mut handle: HANDLE = null_mut();
    let mut status_block = IO_STATUS_BLOCK::default();
    // SAFETY: every pointer refers to a live local for the whole call; the
    // name buffer outlives `unicode`. The handle is written only on success.
    let status = unsafe {
        NtCreateFile(
            &raw mut handle,
            access,
            &raw const attrs,
            &raw mut status_block,
            null(),
            FILE_ATTRIBUTE_NORMAL,
            SHARE_ALL,
            disposition,
            options | FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
            null(),
            0,
        )
    };
    if status < 0 {
        // SAFETY: a pure status translation.
        let code = unsafe { RtlNtStatusToDosError(status) };
        return Err(std::io::Error::from_raw_os_error(code.cast_signed()));
    }
    // SAFETY: a successful NtCreateFile transfers the unique handle to us.
    let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
    Ok(handle)
}

fn query<T: Default>(h: &OwnedHandle, class: FILE_INFO_BY_HANDLE_CLASS) -> Io<T> {
    let mut out = T::default();
    // SAFETY: the buffer is a `T` of the layout the class documents.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            h.as_raw_handle(),
            class,
            std::ptr::from_mut(&mut out).cast(),
            u32::try_from(size_of::<T>()).expect("fits u32"),
        )
    };
    if ok == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(out)
}

fn is_link(attributes: u32, tag: u32) -> bool {
    attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 && tag & NAME_SURROGATE != 0
}

/// Refuse a handle that is a link (it was opened as the link itself).
fn refuse_link(h: OwnedHandle) -> Io<OwnedHandle> {
    let tag: FILE_ATTRIBUTE_TAG_INFO = query(&h, FileAttributeTagInfo)?;
    if is_link(tag.FileAttributes, tag.ReparseTag) {
        return Err(link_error());
    }
    Ok(h)
}

/// Open the subdirectory `name` of `dir`, refusing a link.
fn open_subdir(
    dir: &OwnedHandle,
    name: &OsStr,
    disposition: NTCREATEFILE_CREATE_DISPOSITION,
) -> Io<OwnedHandle> {
    refuse_link(nt_open(
        dir,
        name,
        DIR_ACCESS,
        disposition,
        FILE_DIRECTORY_FILE,
    )?)
}

/// The volume root handle of `path` and its remaining components. Only a
/// drive or UNC share root is accepted (the trust anchor, like `/`).
fn root_of(path: &Path) -> Io<(OwnedHandle, std::path::Components<'_>)> {
    let mut comps = path.components();
    let root = match comps.next() {
        Some(Component::Prefix(p)) => match p.kind() {
            Prefix::Disk(d) | Prefix::VerbatimDisk(d) => {
                format!("\\\\?\\{}:\\", char::from(d))
            }
            Prefix::UNC(server, share) | Prefix::VerbatimUNC(server, share) => format!(
                "\\\\?\\UNC\\{}\\{}\\",
                server.to_string_lossy(),
                share.to_string_lossy()
            ),
            _ => return Err(std::io::Error::other("the path is not canonical")),
        },
        _ => return Err(std::io::Error::other("the path is not canonical")),
    };
    if comps.next() != Some(Component::RootDir) {
        return Err(std::io::Error::other("the path is not canonical"));
    }
    let root16: Vec<u16> = root.encode_utf16().chain(std::iter::once(0)).collect();
    // SAFETY: a NUL-terminated path; no security attributes or template.
    let raw = unsafe {
        CreateFileW(
            root16.as_ptr(),
            DIR_ACCESS,
            SHARE_ALL,
            null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: a successful CreateFileW transfers the unique handle to us.
    Ok((unsafe { OwnedHandle::from_raw_handle(raw) }, comps))
}

/// Open the directory `dir` (absolute) without following any link.
pub(crate) fn open_dir(dir: &Path) -> Io<Dir> {
    let (mut h, rest) = root_of(dir)?;
    for comp in rest {
        match comp {
            Component::Normal(name) => h = open_subdir(&h, name, FILE_OPEN)?,
            _ => return Err(std::io::Error::other("the path is not canonical")),
        }
    }
    Ok(Dir(h))
}

/// The anchored parent handle and the last name of `path`.
pub(crate) fn parent(path: &Path) -> Io<(Dir, &OsStr)> {
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(std::io::Error::other("the path has no parent"));
    };
    Ok((open_dir(parent)?, name))
}

/// Open the file `name` in `dir`, never following a link.
pub(crate) fn open_in(dir: &Dir, name: &OsStr, how: Open) -> Io<std::fs::File> {
    let (access, disposition, options) = match how {
        // No type option: a directory opens too, and the caller refuses it
        // as "not a file".
        Open::Read => (FILE_GENERIC_READ, FILE_OPEN, 0),
        Open::CreateNew => (
            FILE_GENERIC_WRITE | FILE_GENERIC_READ,
            FILE_CREATE,
            FILE_NON_DIRECTORY_FILE,
        ),
        // Append-only access: every write goes to the end.
        Open::Append => (
            FILE_APPEND_DATA | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            FILE_OPEN_IF,
            FILE_NON_DIRECTORY_FILE,
        ),
    };
    let h = refuse_link(nt_open(&dir.0, name, access, disposition, options)?)?;
    Ok(std::fs::File::from(h))
}

fn ts(ticks: i64) -> Option<(i64, i64)> {
    if ticks <= 0 {
        return None;
    }
    let since = ticks - UNIX_EPOCH_TICKS;
    Some((
        since.div_euclid(10_000_000),
        since.rem_euclid(10_000_000) * 100,
    ))
}

fn kind(attributes: u32, tag: u32) -> Kind {
    if is_link(attributes, tag) {
        Kind::Symlink
    } else if attributes & FILE_ATTRIBUTE_DIRECTORY != 0 {
        Kind::Directory
    } else {
        Kind::File
    }
}

fn handle_stat(h: &OwnedHandle) -> Io<Stat> {
    let basic: FILE_BASIC_INFO = query(h, FileBasicInfo)?;
    let standard: FILE_STANDARD_INFO = query(h, FileStandardInfo)?;
    let tag: FILE_ATTRIBUTE_TAG_INFO = query(h, FileAttributeTagInfo)?;
    let kind = kind(basic.FileAttributes, tag.ReparseTag);
    Ok(Stat {
        size: if kind == Kind::File {
            u64::try_from(standard.EndOfFile).unwrap_or(0)
        } else {
            0
        },
        kind,
        modified: ts(basic.LastWriteTime),
        created: ts(basic.CreationTime),
    })
}

/// `lstat` of `name` in `dir`: the entry itself, never a link's target.
pub(crate) fn lstat_in(dir: &Dir, name: &OsStr) -> Io<Stat> {
    let h = nt_open(
        &dir.0,
        name,
        FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        FILE_OPEN,
        0,
    )?;
    handle_stat(&h)
}

/// The stat of the open directory itself.
pub(crate) fn stat_dir(dir: &Dir) -> Io<Stat> {
    handle_stat(&dir.0)
}

pub(crate) fn mkdir_in(dir: &Dir, name: &OsStr) -> Io<()> {
    nt_open(
        &dir.0,
        name,
        FILE_LIST_DIRECTORY | SYNCHRONIZE,
        FILE_CREATE,
        FILE_DIRECTORY_FILE,
    )
    .map(drop)
}

/// Create every missing directory of `path` (absolute, canonical up to its
/// existing part), anchored at each step.
pub(crate) fn mkdir_all(path: &Path) -> Io<()> {
    let (mut h, rest) = root_of(path)?;
    for comp in rest {
        match comp {
            Component::Normal(name) => h = open_subdir(&h, name, FILE_OPEN_IF)?,
            _ => return Err(std::io::Error::other("the path is not canonical")),
        }
    }
    Ok(())
}

fn set_info<T>(h: &OwnedHandle, class: FILE_INFO_BY_HANDLE_CLASS, info: &T, size: usize) -> Io<()> {
    // SAFETY: `info` is at least `size` bytes of the layout the class
    // documents and lives for the call.
    let ok = unsafe {
        SetFileInformationByHandle(
            h.as_raw_handle(),
            class,
            std::ptr::from_ref(info).cast(),
            u32::try_from(size).expect("fits u32"),
        )
    };
    if ok == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Delete the entry `name` of `dir` itself (a link, never its target).
/// `is_dir` deletes only a directory, like `rmdir`.
pub(crate) fn unlink_in(dir: &Dir, name: &OsStr, is_dir: bool) -> Io<()> {
    let h = nt_open(
        &dir.0,
        name,
        DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        FILE_OPEN,
        if is_dir { FILE_DIRECTORY_FILE } else { 0 },
    )?;
    // POSIX semantics: the name goes at once, so the parent can be removed
    // next. File systems without it take the classic disposition.
    let ex = FILE_DISPOSITION_INFO_EX {
        Flags: FILE_DISPOSITION_FLAG_DELETE
            | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS
            | FILE_DISPOSITION_FLAG_IGNORE_READONLY_ATTRIBUTE,
    };
    match set_info(
        &h,
        FileDispositionInfoEx,
        &ex,
        size_of::<FILE_DISPOSITION_INFO_EX>(),
    ) {
        Ok(()) => Ok(()),
        Err(e)
            if e.raw_os_error() == Some(ERROR_INVALID_PARAMETER.cast_signed())
                || e.raw_os_error() == Some(ERROR_NOT_SUPPORTED.cast_signed()) =>
        {
            let classic = FILE_DISPOSITION_INFO { DeleteFile: true };
            set_info(
                &h,
                FileDispositionInfo,
                &classic,
                size_of::<FILE_DISPOSITION_INFO>(),
            )
        }
        Err(e) => Err(e),
    }
}

/// Rename `from` to `to` in `dir`, replacing `to`.
pub(crate) fn rename_in(dir: &Dir, from: &OsStr, to: &OsStr) -> Io<()> {
    let h = nt_open(
        &dir.0,
        from,
        DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        FILE_OPEN,
        FILE_NON_DIRECTORY_FILE,
    )?;
    let to16 = wide(to);
    if to16.is_empty()
        || to16
            .iter()
            .any(|&c| c == u16::from(b'\\') || c == u16::from(b'/'))
    {
        return Err(std::io::Error::other("the path is not canonical"));
    }
    // FILE_RENAME_INFO ends in a variable-length name. A null root and a
    // bare name rename the entry inside its own directory.
    let header = std::mem::offset_of!(FILE_RENAME_INFO, FileName);
    let size = header + to16.len() * 2;
    let words = size.div_ceil(size_of::<u64>()).max(1);
    let mut buf = vec![0u64; words + 1];
    let info = buf.as_mut_ptr().cast::<FILE_RENAME_INFO>();
    // SAFETY: `buf` is 8-byte aligned and larger than the header plus the
    // name; every write stays inside it.
    unsafe {
        (*info).Anonymous.ReplaceIfExists = true;
        (*info).RootDirectory = null_mut();
        (*info).FileNameLength = u32::try_from(to16.len() * 2).expect("fits u32");
        std::ptr::copy_nonoverlapping(
            to16.as_ptr(),
            std::ptr::addr_of_mut!((*info).FileName).cast::<u16>(),
            to16.len(),
        );
    }
    // SAFETY: as above; `size` covers the header and the name.
    set_info(&h, FileRenameInfo, unsafe { &*info }, size)
}

/// The entries of `dir` (not `.` / `..`), from one directory read: name,
/// attributes, reparse tag, size and times, never a link's target.
pub(crate) fn entries(dir: &Dir) -> Io<Vec<(OsString, Stat)>> {
    let mut buf = vec![0u64; 64 * 1024 / size_of::<u64>()];
    let mut out = Vec::new();
    let mut class = FileFullDirectoryRestartInfo;
    loop {
        // SAFETY: `buf` is a writable, 8-byte aligned buffer of the size given.
        let ok = unsafe {
            GetFileInformationByHandleEx(
                dir.0.as_raw_handle(),
                class,
                buf.as_mut_ptr().cast(),
                u32::try_from(buf.len() * size_of::<u64>()).expect("fits u32"),
            )
        };
        if ok == 0 {
            let e = std::io::Error::last_os_error();
            if e.raw_os_error() == Some(ERROR_NO_MORE_FILES.cast_signed()) {
                return Ok(out);
            }
            return Err(e);
        }
        class = FileFullDirectoryInfo;
        let base = buf.as_ptr().cast::<u8>();
        let total = buf.len() * size_of::<u64>();
        let mut offset = 0usize;
        loop {
            let name_at = offset + std::mem::offset_of!(FILE_FULL_DIR_INFO, FileName);
            if offset + size_of::<FILE_FULL_DIR_INFO>() > total {
                return Err(std::io::Error::other("malformed directory entry"));
            }
            // SAFETY: the whole header lies inside `buf` (checked above); an
            // unaligned read makes no alignment assumption.
            let info =
                unsafe { std::ptr::read_unaligned(base.add(offset).cast::<FILE_FULL_DIR_INFO>()) };
            let len = info.FileNameLength as usize;
            if name_at + len > total {
                return Err(std::io::Error::other("malformed directory entry"));
            }
            // SAFETY: the name bytes lie inside `buf` (checked above).
            let bytes = unsafe { std::slice::from_raw_parts(base.add(name_at), len) };
            let name16: Vec<u16> = bytes
                .chunks_exact(2)
                .map(|c| u16::from_le_bytes([c[0], c[1]]))
                .collect();
            let dot = [u16::from(b'.')];
            let dotdot = [u16::from(b'.'), u16::from(b'.')];
            if name16 != dot && name16 != dotdot {
                // EaSize holds the reparse tag when the entry is a reparse
                // point (an entry cannot have both).
                let kind = kind(info.FileAttributes, info.EaSize);
                out.push((
                    OsString::from_wide(&name16),
                    Stat {
                        size: if kind == Kind::File {
                            u64::try_from(info.EndOfFile).unwrap_or(0)
                        } else {
                            0
                        },
                        kind,
                        modified: ts(info.LastWriteTime),
                        created: ts(info.CreationTime),
                    },
                ));
            }
            if info.NextEntryOffset == 0 {
                break;
            }
            offset += info.NextEntryOffset as usize;
        }
    }
}

/// Remove the directory `name` in `dir` and everything under it, never
/// following a link (a link is removed, its target untouched).
pub(crate) fn remove_tree_in(dir: &Dir, name: &OsStr) -> Io<()> {
    let sub = Dir(open_subdir(&dir.0, name, FILE_OPEN)?);
    for (child, st) in entries(&sub)? {
        if st.kind == Kind::Directory {
            remove_tree_in(&sub, &child)?;
        } else {
            unlink_in(&sub, &child, false)?;
        }
    }
    drop(sub);
    unlink_in(dir, name, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filetimes_convert_to_unix_time() {
        assert_eq!(ts(UNIX_EPOCH_TICKS), Some((0, 0)));
        assert_eq!(ts(UNIX_EPOCH_TICKS + 15_000_001), Some((1, 500_000_100)));
        assert_eq!(ts(0), None);
    }

    #[test]
    fn only_name_surrogates_are_links() {
        use windows_sys::Win32::System::SystemServices::{
            IO_REPARSE_TAG_MOUNT_POINT, IO_REPARSE_TAG_SYMLINK,
        };
        let r = FILE_ATTRIBUTE_REPARSE_POINT;
        assert!(is_link(r, IO_REPARSE_TAG_SYMLINK));
        assert!(is_link(
            r | FILE_ATTRIBUTE_DIRECTORY,
            IO_REPARSE_TAG_MOUNT_POINT
        ));
        // A OneDrive placeholder (IO_REPARSE_TAG_CLOUD_6) is a plain file.
        assert!(!is_link(r, 0x9000_601A));
        assert_eq!(
            kind(r | FILE_ATTRIBUTE_DIRECTORY, 0x9000_601A),
            Kind::Directory
        );
        assert!(!is_link(0, IO_REPARSE_TAG_SYMLINK));
    }
}
