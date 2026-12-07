//! The primary thread of a child created with `CREATE_SUSPENDED`, so the
//! caller can resume it after putting the child in a Job Object (the codex
//! diagnostics probe and `app.exec.run`).

use std::io;
use std::mem::size_of;
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::{ERROR_NO_MORE_FILES, INVALID_HANDLE_VALUE};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    CreateToolhelp32Snapshot, Thread32First, Thread32Next, TH32CS_SNAPTHREAD, THREADENTRY32,
};
use windows_sys::Win32::System::Threading::{
    GetProcessIdOfThread, OpenThread, THREAD_QUERY_LIMITED_INFORMATION, THREAD_SUSPEND_RESUME,
};

const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Stable Rust does not expose a Child's primary thread handle. The primary
/// thread of a process created with `CREATE_SUSPENDED` is its only thread;
/// enumerate without running the child's code.
/// An ambiguous snapshot fails closed instead of resuming an arbitrary thread.
pub(crate) fn suspended_primary_thread(pid: u32) -> io::Result<OwnedHandle> {
    let deadline = Instant::now() + LOOKUP_TIMEOUT;
    // SAFETY: SNAPTHREAD snapshots thread metadata, not the uninitialized loader.
    let raw = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful snapshot returns a unique owned handle.
    let snapshot = unsafe { OwnedHandle::from_raw_handle(raw) };
    let mut entry = THREADENTRY32 {
        dwSize: size_of::<THREADENTRY32>()
            .try_into()
            .expect("thread entry fits DWORD"),
        ..THREADENTRY32::default()
    };
    let mut thread_id = None;
    // SAFETY: snapshot is valid and dwSize describes the writable entry buffer.
    let mut found = unsafe { Thread32First(snapshot.as_raw_handle(), &raw mut entry) };
    while found != 0 {
        // Thread32First can reduce dwSize; do not use fields absent in its output.
        if usize::try_from(entry.dwSize).expect("DWORD fits usize")
            < std::mem::offset_of!(THREADENTRY32, th32OwnerProcessID) + size_of::<u32>()
        {
            return Err(io::Error::other("incomplete thread information"));
        }
        if entry.th32OwnerProcessID == pid && thread_id.replace(entry.th32ThreadID).is_some() {
            return Err(io::Error::other("ambiguous primary thread"));
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "thread lookup timed out",
            ));
        }
        entry.dwSize = size_of::<THREADENTRY32>()
            .try_into()
            .expect("thread entry fits DWORD");
        // SAFETY: same snapshot and initialized output buffer as Thread32First.
        found = unsafe { Thread32Next(snapshot.as_raw_handle(), &raw mut entry) };
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() != Some(ERROR_NO_MORE_FILES.try_into().expect("error fits i32")) {
        return Err(error);
    }
    let thread_id = thread_id.ok_or_else(|| io::Error::other("primary thread missing"))?;
    // SAFETY: request only resume and identity-query rights, without inheritance.
    let raw = unsafe {
        OpenThread(
            THREAD_SUSPEND_RESUME | THREAD_QUERY_LIMITED_INFORMATION,
            0,
            thread_id,
        )
    };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: a successful OpenThread transfers this unique handle to us.
    let thread = unsafe { OwnedHandle::from_raw_handle(raw) };
    // SAFETY: thread has query rights. Revalidate identity to reject a reused TID
    // if something outside the probe terminated the suspended process meanwhile.
    if unsafe { GetProcessIdOfThread(thread.as_raw_handle()) } != pid {
        return Err(io::Error::other("primary thread owner changed"));
    }
    Ok(thread)
}
