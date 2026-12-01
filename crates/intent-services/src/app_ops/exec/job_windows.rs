//! The Windows process group of an `app.exec.run` call (PROTOCOL §5.60
//! "Windows"): a private Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`
//! and no breakaway. The child is created suspended, put in the job, and
//! only then resumed, so every descendant starts inside the job. Closing
//! the last job handle (the guard drops, or the daemon exits for any
//! reason) makes Windows kill every process in it.
//!
//! - <https://learn.microsoft.com/en-us/windows/win32/procthread/job-objects>
//! - <https://learn.microsoft.com/en-us/windows/win32/procthread/nested-jobs>

use std::io;
use std::mem::size_of;
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
use std::ptr::null;

use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
    SetInformationJobObject, TerminateJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
};
use windows_sys::Win32::System::Threading::{ResumeThread, CREATE_NO_WINDOW, CREATE_SUSPENDED};

/// The creation flags of a contained child.
pub(super) const CREATION_FLAGS: u32 = CREATE_SUSPENDED | CREATE_NO_WINDOW;

/// The exit code a terminated job gives its processes.
const TERMINATED: u32 = 1;

pub(super) struct Job(OwnedHandle);

impl Job {
    pub(super) fn new() -> io::Result<Self> {
        // SAFETY: null security attributes make the unnamed handle
        // noninheritable.
        let raw = unsafe { CreateJobObjectW(null(), null()) };
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: a successful CreateJobObjectW transfers this unique handle.
        let job = Self(unsafe { OwnedHandle::from_raw_handle(raw) });
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        // No BREAKAWAY_OK or SILENT_BREAKAWAY_OK: no descendant can leave.
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: the handle is live; the buffer has the documented layout.
        let ok = unsafe {
            SetInformationJobObject(
                job.0.as_raw_handle(),
                JobObjectExtendedLimitInformation,
                std::ptr::from_ref(&limits).cast(),
                u32::try_from(size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>()).expect("fits u32"),
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(job)
    }

    /// Put the suspended `child` in the job, then resume it. On an error
    /// the child has run no code; the caller kills it.
    pub(super) fn adopt(&self, child: &tokio::process::Child) -> io::Result<()> {
        let (Some(process), Some(pid)) = (child.raw_handle(), child.id()) else {
            return Err(io::Error::other("the child has already exited"));
        };
        // SAFETY: both handles are live for the call. A nested-job
        // restriction fails here, before the child runs.
        if unsafe { AssignProcessToJobObject(self.0.as_raw_handle(), process) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let thread = crate::win_thread::suspended_primary_thread(pid)?;
        // SAFETY: the verified primary thread of the suspended child.
        match unsafe { ResumeThread(thread.as_raw_handle()) } {
            1 => Ok(()),
            u32::MAX => Err(io::Error::last_os_error()),
            _ => Err(io::Error::other("unexpected thread suspension state")),
        }
    }

    /// Kill every process in the job (also nested jobs).
    pub(super) fn terminate(&self) {
        // SAFETY: the job handle is live.
        let _ = unsafe { TerminateJobObject(self.0.as_raw_handle(), TERMINATED) };
    }
}
