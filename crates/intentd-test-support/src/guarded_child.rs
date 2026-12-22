use std::collections::HashSet;
use std::io;
use std::ops::{Deref, DerefMut};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use nix::sys::signal::{kill, killpg, Signal};
use nix::unistd::{getpgid, Pid};

use crate::process_group::{is_running, process_table, SWEEP_SCRIPT};

/// A `Child` spawned as the leader of its own process group and torn down
/// with that whole group on drop. A test that parks its fake daemon on a
/// [`Barrier`](crate::Barrier) and panics before releasing it would otherwise
/// drop a plain `Child` (no kill on drop) and the `TempDir` holding the
/// release file, leaving the process and its parked children behind forever.
/// Derefs to `Child` for the existing helpers (`id()`, `try_wait()`, `kill()`,
/// the stdio handles, ...).
///
/// Drop sweeps the group for as long as the kernel still owns the child:
/// while it runs, and also once it has exited but nobody has reaped it yet —
/// a test that SIGKILLs only the leader on purpose (to orphan its daemon)
/// still gets that daemon cleaned up; Drop used to reap such a leader first
/// and then skip the sweep, leaking one immortal fake per run. After the test
/// reaps the child itself, Drop signals nothing; see the crate docs for the
/// reaped-pid caveat. It kills the group and then the child pid itself, so a
/// child that left its group (`setpgid`) still dies instead of parking
/// `Drop` in `wait()` behind a failed `killpg`.
///
/// `Drop` never runs when the test process itself dies — a nextest timeout
/// (which signals only the test's own process group, not this one), a
/// SIGKILL, ctrl-c. For that, every guarded group also holds a watchdog: a
/// tiny `sh` that joins the group and blocks reading a pipe whose only write
/// end this process holds. When the process dies, however it dies, the
/// kernel closes that end, the read hits EOF, and the watchdog SIGKILLs its
/// group — itself included. Its membership also keeps the group id from
/// being reused before it fires. `Drop` and [`GuardedChild::disarm`] stop the
/// watchdog, so a finished test leaves nothing behind either way.
pub struct GuardedChild {
    /// `None` only once [`GuardedChild::disarm`] has moved the child out,
    /// which leaves `Drop` nothing to tear down; every other path sees `Some`.
    child: Option<Child>,
    /// `None` when the watchdog could not join the group (the child had
    /// already left it or exited) or once it has been stopped.
    watchdog: Option<Watchdog>,
}

/// Kills its process group once the test process dies (see [`GuardedChild`]).
struct Watchdog {
    process: Child,
    /// The write end the watchdog reads EOF from once this process is gone.
    /// Never written; `std` pipes are close-on-exec, so no other child
    /// inherits it and keeps the read end from seeing EOF.
    _lifeline: io::PipeWriter,
}

impl Watchdog {
    /// Spawn a watchdog into process group `group`; `None` if it cannot join.
    /// Ignores `SIGTERM`/`SIGHUP`/`SIGINT` so a graceful stop of the group
    /// does not drop the watchdog; on lifeline EOF it sweeps every member of
    /// `group` AND every transitive descendant in any process group before
    /// `kill -KILL 0`.
    fn spawn(group: u32) -> Option<Self> {
        let (reader, lifeline) = io::pipe().ok()?;
        let script = format!(
            "trap '' TERM HUP INT\nread -r _\nset -- {group} $$\n{SWEEP_SCRIPT}\nkill -KILL 0\n"
        );
        let process = Command::new("/bin/sh")
            .args(["-c", &script])
            .stdin(Stdio::from(reader))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(i32::try_from(group).ok()?)
            .spawn()
            .ok()?;
        Some(Self {
            process,
            _lifeline: lifeline,
        })
    }

    /// Kill and reap the watchdog: our unreaped child, so its pid is ours.
    fn stop(mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// The `Some` invariant [`GuardedChild::child`] documents.
const CHILD_TAKEN: &str = "GuardedChild holds its child until `disarm` consumes the guard";

impl GuardedChild {
    /// Spawn `cmd` in its own process group (`setpgid(0, 0)` in the child)
    /// and guard it, with a watchdog in that group for when the test process
    /// dies before `Drop` runs (see [`GuardedChild`]).
    ///
    /// # Errors
    ///
    /// Any error from [`Command::spawn`].
    pub fn spawn(cmd: &mut Command) -> io::Result<Self> {
        let child = cmd.process_group(0).spawn()?;
        // Best effort: a child that already left its group (or exited and
        // took the group with it) has nothing for a watchdog to join.
        let watchdog = Watchdog::spawn(child.id());
        Ok(Self {
            child: Some(child),
            watchdog,
        })
    }

    /// Poll `try_wait()` until the child exits or `timeout` elapses; `None`
    /// on timeout (the child keeps running and stays guarded).
    ///
    /// # Errors
    ///
    /// Any error from [`Child::try_wait`].
    pub fn wait_with_timeout(&mut self, timeout: Duration) -> io::Result<Option<ExitStatus>> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.try_wait()? {
                return Ok(Some(status));
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            // timing-guard: poll interval
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Send `signal` to the child process itself.
    ///
    /// # Errors
    ///
    /// Any error from `kill(2)`, e.g. `ESRCH` once the child is gone.
    pub fn signal(&self, signal: Signal) -> nix::Result<()> {
        kill(self.pid(), signal)
    }

    /// Send `signal` to the child's whole process group.
    ///
    /// # Errors
    ///
    /// Any error from `killpg(2)`, e.g. `ESRCH` once the group is gone.
    pub fn signal_group(&self, signal: Signal) -> nix::Result<()> {
        killpg(self.pid(), signal)
    }

    /// Force-kill the whole process tree — including descendants that moved
    /// into foreign process groups (e.g. ACP providers spawned with
    /// `process_group(0)`) — then reap the child: what `Drop` does, available
    /// while the guard is still in use. A test that gives up on its child must
    /// use this instead of `child.kill()` + `child.wait()`: that pair kills
    /// only the leader and then reaps it, after which `Drop` can no longer
    /// signal the group (the reaped-pid caveat), so a sitter's fake daemon
    /// outlived every timed-out sitter test this way. Like `Drop`, it also
    /// sweeps the group of a leader that exited but is not reaped yet, and
    /// signals nothing once the child has been reaped (see the crate docs for
    /// the reaped-pid caveat), just returning its status.
    ///
    /// # Errors
    ///
    /// Any error from [`Child::wait`].
    #[expect(
        clippy::missing_panics_doc,
        reason = "the child is only taken by `disarm`, which consumes the guard"
    )]
    pub fn kill_tree(&mut self) -> io::Result<ExitStatus> {
        let watchdog_pid = self.watchdog.as_ref().map(|w| w.process.id());
        let child = self.child.as_mut().expect(CHILD_TAKEN);
        if kernel_owns(child) {
            freeze_and_kill_tree(child.id(), watchdog_pid, &[]);
        }
        // Reaps it, or returns the status an earlier reap recorded.
        let status = child.wait();
        if let Some(watchdog) = self.watchdog.take() {
            watchdog.stop();
        }
        status
    }

    /// Ask the child to shut down gracefully (`SIGCONT`, then `SIGTERM`), wait
    /// up to `grace` for it to exit so it can tear down its own children, then
    /// freeze-and-sweep any leftover group members or escaped descendants with
    /// `SIGKILL` and reap the child.
    ///
    /// # Errors
    ///
    /// Any error from [`Child::wait`].
    #[expect(
        clippy::missing_panics_doc,
        reason = "the child is only taken by `disarm`, which consumes the guard"
    )]
    pub fn terminate(&mut self, grace: Duration) -> io::Result<ExitStatus> {
        let watchdog_pid = self.watchdog.as_ref().map(|w| w.process.id());
        let child = self.child.as_mut().expect(CHILD_TAKEN);
        if kernel_owns(child) {
            let child_pid = child.id();
            let child_i32 = child_pid.cast_signed();
            // Snapshot descendants before SIGTERM so an escaped provider that
            // outlives a cleanly-exiting child can still be swept afterwards.
            let pre_descendants: Vec<i32> = collect_tree(
                &process_table(),
                child_i32,
                watchdog_pid.map(u32::cast_signed),
            )
            .into_iter()
            .filter(|&pid| pid != child_i32)
            .collect();

            if peek_unreaped(child_pid) == Some(false) {
                let pid = Pid::from_raw(child_i32);
                let _ = kill(pid, Signal::SIGCONT);
                let _ = kill(pid, Signal::SIGTERM);
                let deadline = Instant::now() + grace;
                while peek_unreaped(child_pid) == Some(false) && Instant::now() < deadline {
                    // timing-guard: poll interval while child shuts down on SIGTERM
                    thread::sleep(Duration::from_millis(20));
                }
            }

            let still_running_pre: Vec<i32> = pre_descendants
                .into_iter()
                .filter(|&pid| u32::try_from(pid).is_ok_and(is_running))
                .collect();
            let exited = peek_unreaped(child_pid) == Some(true);
            if !exited || !still_running_pre.is_empty() {
                freeze_and_kill_tree(child_pid, watchdog_pid, &still_running_pre);
            } else {
                // Child exited cleanly and pre-snapshotted descendants are gone;
                // still sweep any same-group straggler spawned during shutdown.
                let group_stragglers = collect_tree(
                    &process_table(),
                    child_i32,
                    watchdog_pid.map(u32::cast_signed),
                );
                if !group_stragglers.is_empty() {
                    freeze_and_kill_tree(child_pid, watchdog_pid, &[]);
                }
            }
        }
        let status = child.wait();
        if let Some(watchdog) = self.watchdog.take() {
            watchdog.stop();
        }
        status
    }

    /// Hand the `Child` back and skip the kill on drop: the caller now owns
    /// its teardown (the watchdog is stopped too).
    #[must_use]
    #[expect(
        clippy::missing_panics_doc,
        reason = "the child is only ever taken here, on the consuming call"
    )]
    pub fn disarm(mut self) -> Child {
        // Taking the child leaves the guard's `Drop` (the kill) nothing to do.
        self.child.take().expect(CHILD_TAKEN)
    }

    fn pid(&self) -> Pid {
        Pid::from_raw(self.id().cast_signed())
    }
}

impl Deref for GuardedChild {
    type Target = Child;
    fn deref(&self) -> &Child {
        self.child.as_ref().expect(CHILD_TAKEN)
    }
}

impl DerefMut for GuardedChild {
    fn deref_mut(&mut self) -> &mut Child {
        self.child.as_mut().expect(CHILD_TAKEN)
    }
}

impl Drop for GuardedChild {
    fn drop(&mut self) {
        // Only while the kernel still owns the child (running, or exited and
        // unreaped) does its pid still name the group and cannot have been
        // reused; a reaped child is the test's own business. `disarm` took
        // the child: nothing left to tear down but the watchdog.
        let watchdog_pid = self.watchdog.as_ref().map(|w| w.process.id());
        if let Some(child) = self.child.as_mut() {
            if kernel_owns(child) {
                freeze_and_kill_tree(child.id(), watchdog_pid, &[]);
                let _ = child.wait();
            }
        }
        // Last, so it pins the group id through the sweep above.
        if let Some(watchdog) = self.watchdog.take() {
            watchdog.stop();
        }
    }
}

/// Whether the kernel still holds `child` for us: running, or exited but not
/// yet reaped. See [`peek_unreaped`].
fn kernel_owns(child: &Child) -> bool {
    peek_unreaped(child.id()).is_some()
}

/// Peek at our direct child `pid` with `waitid(WNOWAIT)`, which never reaps,
/// so the pid — and with it the process-group id — stays reserved until we
/// `wait()`: `None` once nobody owns it any more (`std` reaped it with
/// `try_wait()` / `wait()`, so the peek fails with `ECHILD`), otherwise
/// `Some(exited)`. The same peek guards the production sitter's session
/// cleanup (`child_exited` in intentd-sitter's `startup.rs`); `nix`'s
/// `waitid` wrapper is not available on macOS.
fn peek_unreaped(pid: u32) -> Option<bool> {
    use nix::libc;
    let mut info = std::mem::MaybeUninit::<libc::siginfo_t>::zeroed();
    // SAFETY: `info` points to writable, zeroed siginfo_t storage. P_PID
    // selects our own direct child, and WNOWAIT leaves it unreaped.
    let result = unsafe {
        libc::waitid(
            libc::P_PID,
            pid,
            info.as_mut_ptr(),
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if result != 0 {
        return None;
    }
    // SAFETY: the storage was zeroed and waitid succeeded. WNOHANG leaves
    // si_pid zero while the child runs; an exit event fills it on Linux and
    // macOS.
    Some(unsafe { info.assume_init().si_pid() } != 0)
}

/// Collect `child_pid`, every member of its process group, and every
/// transitive descendant in any process group — excluding this test process
/// and `watchdog_pid` (plus the watchdog's own descendants).
fn collect_tree(table: &[(i32, i32, i32)], child_pid: i32, watchdog_pid: Option<i32>) -> Vec<i32> {
    let self_pid = std::process::id().cast_signed();
    let mut excluded = HashSet::new();
    if let Some(w) = watchdog_pid {
        excluded.insert(w);
        loop {
            let mut grown = false;
            for &(pid, parent, _) in table {
                if !excluded.contains(&pid) && excluded.contains(&parent) {
                    excluded.insert(pid);
                    grown = true;
                }
            }
            if !grown {
                break;
            }
        }
    }
    excluded.insert(self_pid);

    let mut keep = HashSet::new();
    for &(pid, _, pgrp) in table {
        if pid > 1 && !excluded.contains(&pid) && (pgrp == child_pid || pid == child_pid) {
            keep.insert(pid);
        }
    }
    loop {
        let mut grown = false;
        for &(pid, parent, _) in table {
            if pid > 1 && !excluded.contains(&pid) && !keep.contains(&pid) && keep.contains(&parent)
            {
                keep.insert(pid);
                grown = true;
            }
        }
        if !grown {
            break;
        }
    }

    let mut out: Vec<i32> = keep.into_iter().collect();
    out.sort_unstable();
    out
}

/// Freeze (`SIGSTOP`) the unreaped `child_pid`'s process group and all
/// transitive descendants across foreign process groups until no new pid
/// appears, then `SIGKILL` all of them along with any surviving `extra_pids`,
/// the group, and the leader itself.
fn freeze_and_kill_tree(child_pid: u32, watchdog_pid: Option<u32>, extra_pids: &[i32]) {
    let child_i32 = child_pid.cast_signed();
    let w_i32 = watchdog_pid.map(u32::cast_signed);
    let self_pid = std::process::id().cast_signed();
    let own_pgid = getpgid(None).ok();

    let mut prev: Vec<i32> = Vec::new();
    for _ in 0..50 {
        let cur = collect_tree(&process_table(), child_i32, w_i32);
        for &p in &cur {
            let _ = kill(Pid::from_raw(p), Signal::SIGSTOP);
        }
        if cur == prev {
            break;
        }
        prev = cur;
    }

    let mut targets: HashSet<i32> = prev.into_iter().collect();
    for &p in extra_pids {
        if p <= 1 || p == self_pid || Some(p) == w_i32 {
            continue;
        }
        // Guard against signalling our own process group if a pre-SIGTERM pid
        // was recycled.
        if getpgid(Some(Pid::from_raw(p))).ok() == own_pgid {
            continue;
        }
        targets.insert(p);
    }

    for &p in &targets {
        let _ = kill(Pid::from_raw(p), Signal::SIGKILL);
    }
    // Also signal the process group and leader directly: covers a leader that
    // left its group (`setpgid`) or a member that appeared if `/proc`/`ps`
    // returned an empty table.
    let pid = Pid::from_raw(child_i32);
    let _ = killpg(pid, Signal::SIGKILL);
    let _ = kill(pid, Signal::SIGKILL);

    // Wait briefly for killed descendants to finish exiting so none can race
    // TempDir removal right after teardown returns.
    let descendants: Vec<u32> = targets
        .into_iter()
        .filter(|&p| p != child_i32)
        .filter_map(|p| u32::try_from(p).ok())
        .collect();
    if !descendants.is_empty() {
        let deadline = Instant::now() + Duration::from_millis(500);
        while descendants.iter().any(|&p| is_running(p)) && Instant::now() < deadline {
            // timing-guard: brief settle while SIGKILLed descendants exit
            thread::sleep(Duration::from_millis(10));
        }
    }
}

#[cfg(test)]
mod tests;
