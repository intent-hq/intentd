//! Nonblocking PTY I/O with event-driven cancellation and process-exit waits.
//! The duplicated master descriptors share `O_NONBLOCK`, so the writer retries
//! backpressure too.

use std::fs::File;
use std::io::{self, Read, Write};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::os::fd::FromRawFd;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nix::poll::{poll, PollFd, PollFlags, PollTimeout};
use portable_pty::MasterPty;

use super::{DRAIN_GRACE, REAP_POLL};

/// One-shot cancellation signal backed by a nonblocking `O_CLOEXEC` self-pipe.
///
/// Multiple threads (`Reader`, `Writer`, and `ExitWaiter`) can wait on
/// [`Self::wake_rx`] concurrently: [`Self::signal`] writes a single byte once
/// and waiters never drain the pipe, so every waiter wakes reliably without
/// losing a notification.
pub(super) struct CancelSignal {
    stopped: AtomicBool,
    wake_rx: OwnedFd,
    wake_tx: File,
}

impl CancelSignal {
    pub(super) fn new() -> io::Result<Self> {
        let (rx, tx) = std::io::pipe()?;
        let wake_rx = OwnedFd::from(rx);
        let wake_tx = OwnedFd::from(tx);
        set_nonblocking(wake_rx.as_fd())?;
        set_nonblocking(wake_tx.as_fd())?;
        Ok(Self {
            stopped: AtomicBool::new(false),
            wake_rx,
            wake_tx: File::from(wake_tx),
        })
    }

    pub(super) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    pub(super) fn signal(&self) {
        if !self.stopped.swap(true, Ordering::AcqRel) {
            let mut tx = &self.wake_tx;
            loop {
                match tx.write(&[1]) {
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    // WouldBlock means a wakeup byte is already queued.
                    Ok(_) | Err(_) => break,
                }
            }
        }
    }

    fn wake_rx(&self) -> BorrowedFd<'_> {
        self.wake_rx.as_fd()
    }
}

fn set_nonblocking(fd: BorrowedFd<'_>) -> io::Result<()> {
    // SAFETY: `fd` is live, and these fcntl commands take only integer arguments.
    let flags = unsafe { nix::libc::fcntl(fd.as_raw_fd(), nix::libc::F_GETFL) };
    if flags == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: same live fd and integer-only fcntl command as above.
    if unsafe {
        nix::libc::fcntl(
            fd.as_raw_fd(),
            nix::libc::F_SETFL,
            flags | nix::libc::O_NONBLOCK,
        )
    } == -1
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn set_cloexec(fd: BorrowedFd<'_>) -> io::Result<()> {
    // SAFETY: `fd` is live, and `F_GETFD` takes no additional arguments.
    let flags = unsafe { nix::libc::fcntl(fd.as_raw_fd(), nix::libc::F_GETFD) };
    if flags == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is live, and `F_SETFD` takes an integer flag mask.
    if unsafe {
        nix::libc::fcntl(
            fd.as_raw_fd(),
            nix::libc::F_SETFD,
            flags | nix::libc::FD_CLOEXEC,
        )
    } == -1
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(super) struct Reader {
    fd: Arc<File>,
    stop: Arc<CancelSignal>,
    drain_deadline: Option<Instant>,
    #[cfg(test)]
    wait_calls: Arc<AtomicUsize>,
}

impl Reader {
    #[cfg(test)]
    pub(super) fn wait_calls_counter(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.wait_calls)
    }
}

pub(super) struct Writer {
    inner: Box<dyn Write + Send>,
    fd: Arc<File>,
    stop: Arc<CancelSignal>,
}

pub(super) fn open(
    master: &dyn MasterPty,
    stop: &Arc<CancelSignal>,
) -> io::Result<(Reader, Writer)> {
    let raw = master
        .as_raw_fd()
        .ok_or_else(|| io::Error::other("PTY master has no Unix fd"))?;
    // SAFETY: master owns raw throughout this borrow; cloning gives the reader
    // its own descriptor, which remains valid when teardown releases master.
    let fd = unsafe { BorrowedFd::borrow_raw(raw) }.try_clone_to_owned()?;
    let fd = Arc::new(File::from(fd));
    // Nonblocking read is essential even after poll: a child may flush the
    // terminal between readiness and read, otherwise wedging cancellation.
    set_nonblocking(fd.as_fd())?;
    let inner = master.take_writer().map_err(io::Error::other)?;
    Ok((
        Reader {
            fd: Arc::clone(&fd),
            stop: Arc::clone(stop),
            drain_deadline: None,
            #[cfg(test)]
            wait_calls: Arc::new(AtomicUsize::new(0)),
        },
        Writer {
            inner,
            fd,
            stop: Arc::clone(stop),
        },
    ))
}

fn wait(fd: &File, stop: &CancelSignal, events: PollFlags) -> io::Result<()> {
    let mut fds = [
        PollFd::new(fd.as_fd(), events),
        PollFd::new(stop.wake_rx(), PollFlags::POLLIN),
    ];
    match poll(&mut fds, PollTimeout::NONE) {
        Ok(_) | Err(nix::errno::Errno::EINTR) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

impl Read for Reader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            if self.stop.is_stopped() {
                let deadline = self
                    .drain_deadline
                    .get_or_insert_with(|| Instant::now() + DRAIN_GRACE);
                if Instant::now() >= *deadline {
                    return Ok(0);
                }
            }
            match self.fd.as_ref().read(buf) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    // Cancellation drains bytes already queued, but must not
                    // wait for EOF from an escaped holder of the slave.
                    if self.drain_deadline.is_some() {
                        return Ok(0);
                    }
                    #[cfg(test)]
                    self.wait_calls.fetch_add(1, Ordering::Relaxed);
                    wait(&self.fd, &self.stop, PollFlags::POLLIN)?;
                }
                result => return result,
            }
        }
    }
}

impl Write for Writer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        loop {
            if self.stop.is_stopped() {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "PTY is shut down",
                ));
            }
            match self.inner.write(buf) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    wait(&self.fd, &self.stop, PollFlags::POLLOUT)?;
                }
                result => return result,
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// Event-driven process-exit waiter backed by `pidfd_open` + `poll` on Linux
/// and `kqueue` (`EVFILT_PROC` / `NOTE_EXIT` + `EVFILT_READ`) on macOS,
/// falling back gracefully to bounded polling on `wake_rx` when the kernel
/// primitive is unavailable (e.g. older Linux kernels with `ENOSYS`, or after
/// a one-shot exit notification when the caller still needs a re-check).
pub(super) enum ExitWaiter<'a> {
    #[cfg(target_os = "linux")]
    PidFd {
        pidfd: OwnedFd,
        wake: &'a CancelSignal,
    },
    #[cfg(target_os = "macos")]
    Kqueue {
        kq: OwnedFd,
        wake: &'a CancelSignal,
    },
    Fallback {
        wake: &'a CancelSignal,
    },
}

impl<'a> ExitWaiter<'a> {
    pub(super) fn new(pid: Option<u32>, wake: &'a CancelSignal) -> Self {
        #[cfg(target_os = "linux")]
        if let Some(pid) = pid {
            if let Ok(pidfd) = pidfd_open(pid) {
                return Self::PidFd { pidfd, wake };
            }
        }
        #[cfg(target_os = "macos")]
        if let Some(pid) = pid {
            if let Ok(kq) = open_kqueue_watcher(pid, wake) {
                return Self::Kqueue { kq, wake };
            }
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let _ = pid;
        Self::Fallback { wake }
    }

    #[cfg(test)]
    pub(super) fn is_fallback(&self) -> bool {
        matches!(self, Self::Fallback { .. })
    }

    /// Block until the watched process exits, `wake` is signalled, or (in
    /// fallback mode) `REAP_POLL` elapses.
    pub(super) fn wait(&mut self) {
        match self {
            #[cfg(target_os = "linux")]
            Self::PidFd { pidfd, wake } => {
                let mut fds = [
                    PollFd::new(pidfd.as_fd(), PollFlags::POLLIN),
                    PollFd::new(wake.wake_rx(), PollFlags::POLLIN),
                ];
                match poll(&mut fds, PollTimeout::NONE) {
                    Ok(_) => {
                        let pid_ready = fds[0].revents().is_some_and(|r| !r.is_empty());
                        let wake_ready = fds[1].revents().is_some_and(|r| !r.is_empty());
                        if pid_ready && !wake_ready {
                            // `pidfd` stays level-triggered `POLLIN` once the
                            // child exits. Switch to bounded fallback polling
                            // so if the caller still needs another iteration
                            // (e.g. `EINTR` or a stubbed child), it does not
                            // tight-spin.
                            let wake = *wake;
                            *self = Self::Fallback { wake };
                        }
                    }
                    Err(nix::errno::Errno::EINTR) => {}
                    Err(_) => {
                        let wake = *wake;
                        *self = Self::Fallback { wake };
                        wait_timeout_or_wake(wake, REAP_POLL);
                    }
                }
            }
            #[cfg(target_os = "macos")]
            Self::Kqueue { kq, wake } => {
                // SAFETY: `kevent` is a plain C struct where zeroing is valid.
                let mut events = [unsafe { std::mem::zeroed::<nix::libc::kevent>() }; 2];
                // SAFETY: `kq` is live, `events` is valid for 2 entries, and a
                // null timeout requests an indefinite wait.
                let rc = unsafe {
                    nix::libc::kevent(
                        kq.as_raw_fd(),
                        std::ptr::null(),
                        0,
                        events.as_mut_ptr(),
                        2,
                        std::ptr::null(),
                    )
                };
                if rc < 0 {
                    if io::Error::last_os_error().raw_os_error() == Some(nix::libc::EINTR) {
                        return;
                    }
                    let wake = *wake;
                    *self = Self::Fallback { wake };
                    wait_timeout_or_wake(wake, REAP_POLL);
                    return;
                }
                let count = usize::try_from(rc).unwrap_or(0).min(events.len());
                let proc_fired = events[..count]
                    .iter()
                    .any(|ev| ev.filter == nix::libc::EVFILT_PROC);
                if proc_fired {
                    // `EVFILT_PROC` uses `EV_ONESHOT`, so switch to bounded
                    // fallback polling if the caller still needs a re-check.
                    let wake = *wake;
                    *self = Self::Fallback { wake };
                }
            }
            Self::Fallback { wake } => {
                wait_timeout_or_wake(wake, REAP_POLL);
            }
        }
    }
}

fn wait_timeout_or_wake(wake: &CancelSignal, timeout: Duration) {
    let mut fds = [PollFd::new(wake.wake_rx(), PollFlags::POLLIN)];
    let ms = u16::try_from(timeout.as_millis()).unwrap_or(u16::MAX);
    let _ = poll(&mut fds, ms);
}

#[cfg(target_os = "linux")]
fn pidfd_open(pid: u32) -> io::Result<OwnedFd> {
    let pid_t = nix::libc::pid_t::try_from(pid)
        .map_err(|_| io::Error::from_raw_os_error(nix::libc::EINVAL))?;
    // SAFETY: `pidfd_open(pid_t, unsigned int)` takes scalar arguments and
    // returns a fresh `O_CLOEXEC` file descriptor or -1 with errno set.
    let raw =
        unsafe { nix::libc::syscall(nix::libc::SYS_pidfd_open, pid_t, 0 as nix::libc::c_uint) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    let fd = nix::libc::c_int::try_from(raw)
        .map_err(|_| io::Error::other("pidfd_open returned out-of-range fd"))?;
    // SAFETY: `pidfd_open` returned a fresh owned file descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(target_os = "macos")]
fn open_kqueue_watcher(pid: u32, wake: &CancelSignal) -> io::Result<OwnedFd> {
    // SAFETY: `kqueue()` takes no arguments and returns a fresh fd or -1.
    let raw_kq = unsafe { nix::libc::kqueue() };
    if raw_kq < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `kqueue()` returned a fresh owned file descriptor.
    let kq = unsafe { OwnedFd::from_raw_fd(raw_kq) };
    set_cloexec(kq.as_fd())?;

    let wake_ident = usize::try_from(wake.wake_rx().as_raw_fd())
        .map_err(|_| io::Error::from_raw_os_error(nix::libc::EINVAL))?;
    let pid_ident =
        usize::try_from(pid).map_err(|_| io::Error::from_raw_os_error(nix::libc::EINVAL))?;

    let changes = [
        nix::libc::kevent {
            ident: wake_ident,
            filter: nix::libc::EVFILT_READ,
            flags: nix::libc::EV_ADD | nix::libc::EV_ENABLE,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        },
        nix::libc::kevent {
            ident: pid_ident,
            filter: nix::libc::EVFILT_PROC,
            flags: nix::libc::EV_ADD | nix::libc::EV_ENABLE | nix::libc::EV_ONESHOT,
            fflags: nix::libc::NOTE_EXIT,
            data: 0,
            udata: std::ptr::null_mut(),
        },
    ];
    let rc = loop {
        // SAFETY: `kq` is live and `changes` points to 2 valid `kevent`s.
        let r = unsafe {
            nix::libc::kevent(
                kq.as_raw_fd(),
                changes.as_ptr(),
                2,
                std::ptr::null_mut(),
                0,
                std::ptr::null(),
            )
        };
        if r < 0 && io::Error::last_os_error().raw_os_error() == Some(nix::libc::EINTR) {
            continue;
        }
        break r;
    };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(kq)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::OpenOptionsExt;
    use std::os::unix::net::UnixStream;

    #[test]
    fn cancelled_reader_drains_queued_output_with_slave_still_open() {
        let pair = portable_pty::native_pty_system()
            .openpty(portable_pty::PtySize::default())
            .unwrap();
        let mut slave = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(nix::libc::O_NOCTTY)
            .open(pair.master.tty_name().unwrap())
            .unwrap();
        let stop = Arc::new(CancelSignal::new().unwrap());
        let (mut reader, _writer) = open(pair.master.as_ref(), &stop).unwrap();
        slave.write_all(b"queued-before-cancellation").unwrap();
        stop.signal();
        let mut output = Vec::new();
        reader.read_to_end(&mut output).unwrap();
        assert_eq!(output, b"queued-before-cancellation");
        // Both slave owners are still held here: finishing cannot rely on EOF.
        drop(slave);
        drop(pair.slave);
    }

    #[test]
    fn cancelled_reader_bounds_drain_even_when_output_never_stops() {
        let (socket, mut peer) = UnixStream::pair().unwrap();
        socket.set_nonblocking(true).unwrap();
        let stop = Arc::new(CancelSignal::new().unwrap());
        stop.signal();
        let mut reader = Reader {
            fd: Arc::new(File::from(socket.as_fd().try_clone_to_owned().unwrap())),
            stop,
            drain_deadline: None,
            wait_calls: Arc::new(AtomicUsize::new(0)),
        };
        let mut buf = [0; 4];
        // Every read has queued bytes: an escaped holder that continues
        // writing must not turn graceful drain into another unbounded join.
        // Inside the drain window queued output still drains. The window is
        // set directly, so no step has to finish within real DRAIN_GRACE.
        reader.drain_deadline = Some(Instant::now() + DRAIN_GRACE * 1000);
        peer.write_all(b"more").unwrap();
        assert_eq!(reader.read(&mut buf).unwrap(), 4, "queued output drains");
        assert_eq!(
            reader.read(&mut buf).unwrap(),
            0,
            "nothing queued ends the drain"
        );
        // Once the window has passed, the drain ends even with output queued.
        reader.drain_deadline = Some(Instant::now());
        peer.write_all(b"more").unwrap();
        assert_eq!(reader.read(&mut buf).unwrap(), 0, "drain did not stop");
        // The first cancelled read opens one DRAIN_GRACE window, whatever it
        // returns (a stalled runner may already see it expired).
        reader.drain_deadline = None;
        let before = Instant::now();
        let _ = reader.read(&mut buf).unwrap();
        let deadline = reader
            .drain_deadline
            .expect("cancelled read starts the drain");
        assert!(
            deadline >= before + DRAIN_GRACE && deadline <= Instant::now() + DRAIN_GRACE,
            "the drain window is one DRAIN_GRACE from the first cancelled read"
        );
    }

    #[test]
    fn idle_reader_blocks_without_polling_and_wakes_immediately_on_cancel() {
        let (socket, _peer) = UnixStream::pair().unwrap();
        socket.set_nonblocking(true).unwrap();
        let stop = Arc::new(CancelSignal::new().unwrap());
        let wait_calls = Arc::new(AtomicUsize::new(0));
        let mut reader = Reader {
            fd: Arc::new(File::from(socket.as_fd().try_clone_to_owned().unwrap())),
            stop: Arc::clone(&stop),
            drain_deadline: None,
            wait_calls: Arc::clone(&wait_calls),
        };
        let (tx, rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let mut buf = [0u8; 64];
            let _ = tx.send(reader.read(&mut buf));
        });

        // Wait long enough that a 20ms poll loop would wake ~12+ times.
        std::thread::sleep(Duration::from_millis(250));
        assert!(
            wait_calls.load(Ordering::Relaxed) <= 1,
            "idle reader must stay parked in poll without periodic wakeups, saw {} waits",
            wait_calls.load(Ordering::Relaxed)
        );

        stop.signal();
        let res = rx
            .recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
            .expect("reader must wake immediately on cancel signal")
            .unwrap();
        assert_eq!(res, 0);
        thread.join().unwrap();
        assert!(
            wait_calls.load(Ordering::Relaxed) <= 1,
            "cancel wakeup must not re-enter poll, saw {} waits",
            wait_calls.load(Ordering::Relaxed)
        );
    }

    #[test]
    fn exit_waiter_blocks_without_polling_and_wakes_on_cancel() {
        let cancel = Arc::new(CancelSignal::new().unwrap());
        let cancel_worker = Arc::clone(&cancel);
        let iterations = Arc::new(AtomicUsize::new(0));
        let iterations_worker = Arc::clone(&iterations);
        let (fallback_tx, fallback_rx) = std::sync::mpsc::channel();

        let thread = std::thread::spawn(move || {
            let mut waiter = ExitWaiter::new(Some(std::process::id()), &cancel_worker);
            let _ = fallback_tx.send(waiter.is_fallback());
            while !cancel_worker.is_stopped() {
                waiter.wait();
                iterations_worker.fetch_add(1, Ordering::Relaxed);
            }
        });

        let is_fallback = fallback_rx
            .recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
            .expect("exit waiter initialized");
        std::thread::sleep(Duration::from_millis(250));
        if !is_fallback {
            assert_eq!(
                iterations.load(Ordering::Relaxed),
                0,
                "kernel exit waiter must stay parked while process is alive"
            );
        }

        cancel.signal();
        thread.join().unwrap();
        if !is_fallback {
            assert_eq!(
                iterations.load(Ordering::Relaxed),
                1,
                "cancel signal must wake the exit waiter once"
            );
        }
    }

    /// Fill a real nonblocking descriptor before calling the Write adapter,
    /// so the tests exercise backpressure without a scheduling/sleep race.
    fn full_writer() -> (Writer, UnixStream, usize) {
        let (socket, peer) = UnixStream::pair().unwrap();
        socket.set_nonblocking(true).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let fd = Arc::new(File::from(socket.as_fd().try_clone_to_owned().unwrap()));
        let mut inner = fd.try_clone().unwrap();
        let mut filled = 0;
        loop {
            match inner.write(&[b'x'; 8192]) {
                Ok(n) => filled += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                other => panic!("could not fill writer: {other:?}"),
            }
        }
        (
            Writer {
                inner: Box::new(inner),
                fd,
                stop: Arc::new(CancelSignal::new().unwrap()),
            },
            peer,
            filled,
        )
    }

    #[test]
    fn writer_retries_backpressure_without_losing_bytes() {
        let (mut writer, mut peer, filled) = full_writer();
        let thread = std::thread::spawn(move || writer.write_all(b"after-backpressure"));
        let mut output = vec![0; filled + b"after-backpressure".len()];
        let result = peer.read_exact(&mut output);
        // Close on error too, so a panicking assertion cannot strand the writer.
        drop(peer);
        thread.join().unwrap().unwrap();
        result.unwrap();
        assert!(output[..filled].iter().all(|b| *b == b'x'));
        assert_eq!(&output[filled..], b"after-backpressure");
    }

    #[test]
    fn cancellation_releases_a_writer_under_backpressure() {
        let (mut writer, peer, _) = full_writer();
        let stop = Arc::clone(&writer.stop);
        let (tx, rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            tx.send(writer.write_all(b"blocked")).unwrap();
        });
        stop.signal();
        let result = rx.recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)));
        drop(peer);
        thread.join().unwrap();
        assert_eq!(
            result.unwrap().unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }
}
