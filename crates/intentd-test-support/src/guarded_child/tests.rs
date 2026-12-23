use std::io::{self, BufRead, BufReader};
use std::os::unix::process::CommandExt;
use std::panic::{self, AssertUnwindSafe};
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

use nix::errno::Errno;
use nix::sys::signal::{kill, killpg};
use nix::unistd::{getpgid, getpgrp, setpgid, Pid};

use super::GuardedChild;
use crate::Barrier;

fn bound() -> Duration {
    crate::test_timeout(Duration::from_secs(5))
}

/// Whether `pid` still names a process (signal 0 probe), zombies included.
#[track_caller]
fn alive(pid: u32) -> bool {
    match kill(Pid::from_raw(pid.cast_signed()), None) {
        Ok(()) => true,
        Err(Errno::ESRCH) => false,
        Err(e) => panic!("kill({pid}, 0): {e}"),
    }
}

/// Poll `cond` up to [`bound()`]; panic with `what` when it never holds.
#[track_caller]
fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let bound = bound();
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        // timing-guard: poll interval
        thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out after {bound:?} waiting for {what}");
}

/// Every child detaches its stdio so nextest's leak detector never sees an
/// inherited capture pipe (intent-hq/intent#4284).
fn detached(program: &str) -> Command {
    let mut cmd = Command::new(program);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    cmd
}

fn sh(script: &str) -> Command {
    let mut cmd = detached("sh");
    cmd.arg("-c").arg(script);
    cmd
}

/// A shell that parks a `sleep 60` grandchild and reports its pid on stdout.
fn spawn_with_grandchild() -> (GuardedChild, u32) {
    let mut cmd = sh("sleep 60 & echo $! ; wait");
    cmd.stdout(Stdio::piped());
    let mut guard = GuardedChild::spawn(&mut cmd).unwrap();
    let stdout = guard.stdout.take().unwrap();
    let mut line = String::new();
    BufReader::new(stdout).read_line(&mut line).unwrap();
    let grandchild: u32 = line.trim().parse().expect("grandchild pid on stdout");
    (guard, grandchild)
}

#[test]
fn drop_kills_child_and_grandchild() {
    let (guard, grandchild) = spawn_with_grandchild();
    let child = guard.id();
    assert!(alive(child) && alive(grandchild));

    drop(guard);

    wait_until("child and grandchild to be gone", || {
        !alive(child) && !alive(grandchild)
    });
}

/// Regression for the leaked sitter fakes: a test that gave up on its child
/// with `kill()` + `wait()` killed only the leader and reaped it, so `Drop`
/// could no longer reach the grandchild. `kill_tree` takes the tree down
/// before reaping.
#[test]
fn kill_tree_kills_child_and_grandchild_before_reaping() {
    use std::os::unix::process::ExitStatusExt as _;

    let (mut guard, grandchild) = spawn_with_grandchild();
    let child = guard.id();
    assert!(alive(child) && alive(grandchild));

    let status = guard.kill_tree().unwrap();
    assert_eq!(
        status.signal(),
        Some(nix::sys::signal::Signal::SIGKILL as i32)
    );
    wait_until("the grandchild to be gone", || !alive(grandchild));
    assert!(!alive(child), "kill_tree reaps the child");

    // Already reaped: neither a second call nor Drop signals anything.
    assert_eq!(guard.kill_tree().unwrap(), status);
    drop(guard);
}

/// After a reap the pid may belong to someone else: `kill_tree` signals
/// nothing and hands back the status the reap recorded.
#[test]
fn kill_tree_after_reap_returns_the_exit_status() {
    let mut guard = GuardedChild::spawn(&mut sh("exit 3")).unwrap();
    let status = guard
        .wait_with_timeout(bound())
        .unwrap()
        .expect("`exit 3` exits within the bound");
    assert_eq!(guard.kill_tree().unwrap(), status);
    assert_eq!(status.code(), Some(3));
}

/// SIGKILL only the leader, leaving it an unreaped zombie with its
/// `sleep 60` grandchild still running in the group.
#[track_caller]
fn spawn_with_grandchild_then_kill_the_leader() -> (GuardedChild, u32) {
    let (guard, grandchild) = spawn_with_grandchild();
    guard.signal(nix::sys::signal::Signal::SIGKILL).unwrap();
    // Wait for the exit without reaping, as the guard's own peek does.
    let leader = guard.id();
    wait_until("the leader to exit (unreaped)", || {
        super::peek_unreaped(leader) == Some(true)
    });
    assert!(alive(grandchild), "the grandchild outlives its leader");
    (guard, grandchild)
}

/// Regression for the leaked sitter fakes: a test that sent `SIGKILL` only to its
/// supervisor (to prove the daemon survives it) relied on the guard to clean
/// the daemon up, but Drop reaped the dead leader first and then skipped the
/// sweep — one immortal fake per run piled up under `systemd --user`.
#[test]
fn drop_sweeps_the_group_of_a_killed_but_unreaped_leader() {
    let (guard, grandchild) = spawn_with_grandchild_then_kill_the_leader();
    drop(guard);
    wait_until("the orphaned grandchild to be gone", || !alive(grandchild));
}

#[test]
fn kill_tree_sweeps_the_group_of_a_killed_but_unreaped_leader() {
    use std::os::unix::process::ExitStatusExt as _;

    let (mut guard, grandchild) = spawn_with_grandchild_then_kill_the_leader();
    let status = guard.kill_tree().unwrap();
    assert_eq!(
        status.signal(),
        Some(nix::sys::signal::Signal::SIGKILL as i32)
    );
    wait_until("the orphaned grandchild to be gone", || !alive(grandchild));
}

/// Env var naming the file [`guarded_group_probe_parks`] reports its pids to.
const PROBE_OUT_ENV: &str = "INTENTD_GUARDED_GROUP_PROBE_OUT";

/// Runs only as a child of `test_process_death_kills_the_guarded_group`:
/// guards a shell with a grandchild, reports `<child> <grandchild>`, then
/// parks until the parent test SIGKILLs this whole test process.
#[test]
#[ignore = "run by test_process_death_kills_the_guarded_group, which then kills it"]
fn guarded_group_probe_parks() {
    let Ok(out) = std::env::var(PROBE_OUT_ENV) else {
        eprintln!("skipped: run through test_process_death_kills_the_guarded_group");
        return;
    };
    let (guard, grandchild) = spawn_with_grandchild();
    let partial = format!("{out}.partial");
    std::fs::write(&partial, format!("{} {grandchild}", guard.id())).unwrap();
    std::fs::rename(&partial, &out).unwrap();
    // timing-guard: parks until the parent test kills this process
    thread::sleep(Duration::from_secs(60));
    drop(guard);
}

/// Regression for finding the fakes alive after a nextest timeout: nextest
/// kills only the test's own process group, and a killed process runs no
/// `Drop`, so a guarded child — in a group of its own — used to outlive it.
/// The group's watchdog must take it down once the test process is gone.
#[test]
fn test_process_death_kills_the_guarded_group() {
    let dir = tempfile::Builder::new()
        .prefix("intentd-test-support-")
        .tempdir()
        .unwrap();
    let out = dir.path().join("probe.pids");
    let mut probe = GuardedChild::spawn(
        detached(std::env::current_exe().unwrap().to_str().unwrap())
            .args([
                "--ignored",
                "--exact",
                "guarded_child::tests::guarded_group_probe_parks",
            ])
            .args(["--test-threads", "1"])
            .env(PROBE_OUT_ENV, &out),
    )
    .unwrap();
    let deadline = Instant::now() + crate::test_timeout(Duration::from_secs(15));
    let pids = loop {
        if let Ok(pids) = std::fs::read_to_string(&out) {
            break pids;
        }
        assert!(
            Instant::now() < deadline,
            "the probe never reported its pids"
        );
        // timing-guard: poll interval
        thread::sleep(Duration::from_millis(20));
    };
    let (child, grandchild) = pids.split_once(' ').unwrap();
    let (child, grandchild): (u32, u32) = (child.parse().unwrap(), grandchild.parse().unwrap());
    assert!(
        alive(child) && alive(grandchild),
        "the probe's guarded tree is up"
    );

    // Kill only the probe process, as nextest does: its guard never drops.
    probe.signal(nix::sys::signal::Signal::SIGKILL).unwrap();
    let _ = probe.wait();
    wait_until(
        "the probe's guarded child and grandchild to die with it",
        || !alive(child) && !alive(grandchild),
    );
}

#[test]
fn panic_after_spawn_still_reaps() {
    let pids = Mutex::new(None);
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
        let (guard, grandchild) = spawn_with_grandchild();
        *pids.lock().unwrap() = Some((guard.id(), grandchild));
        panic!("injected mid-test panic while the guard is live");
    }));
    assert!(outcome.is_err(), "the injected panic must unwind");
    let (child, grandchild) = pids
        .into_inner()
        .unwrap()
        .expect("spawned before panicking");

    wait_until("child and grandchild to be gone after unwinding", || {
        !alive(child) && !alive(grandchild)
    });
}

#[test]
fn disarm_leaves_child_running() {
    let guard = GuardedChild::spawn(detached("sleep").arg("60")).unwrap();
    let pid = guard.id();

    let mut child = guard.disarm();
    assert!(alive(pid), "disarmed child must still be running");

    child.kill().unwrap();
    child.wait().unwrap();
    wait_until("manually killed child to be gone", || !alive(pid));
}

#[test]
fn drop_kills_child_that_left_its_group() {
    // The child joins the test's own group after `spawn` made it a leader
    // (`process_group(0)` runs before `pre_exec`), so its original group is
    // empty and `killpg(pid, SIGKILL)` fails with ESRCH — the reviewer's
    // repro for intentd#1928, where Drop then blocked in `wait()`.
    let target = getpgrp();
    let mut cmd = detached("sleep");
    cmd.arg("60");
    // SAFETY: `setpgid` is async-signal-safe and touches no locks or heap
    // state, so it is safe to call between fork and exec.
    unsafe {
        cmd.pre_exec(move || setpgid(Pid::from_raw(0), target).map_err(io::Error::from));
    }
    let guard = GuardedChild::spawn(&mut cmd).unwrap();
    let pid = guard.id();
    let nix_pid = Pid::from_raw(pid.cast_signed());
    assert_eq!(
        getpgid(Some(nix_pid)).unwrap(),
        target,
        "child must have joined our group"
    );
    assert_eq!(
        killpg(nix_pid, None),
        Err(Errno::ESRCH),
        "the child's original group must be empty"
    );

    let dropping = thread::spawn(move || drop(guard));
    wait_until("drop to return after the group kill failed", || {
        dropping.is_finished()
    });
    dropping.join().unwrap();
    assert!(!alive(pid), "child must be dead once drop returned");
}

#[test]
fn drop_after_reap_is_noop() {
    let mut guard = GuardedChild::spawn(&mut detached("true")).unwrap();
    let status = guard.wait().unwrap();
    assert!(status.success());

    // A reaped pid may already belong to someone else: Drop must neither
    // signal nor fail.
    drop(guard);
}

#[test]
fn barrier_release_and_entered() {
    let dir = tempfile::Builder::new()
        .prefix("intentd-test-support-")
        .tempdir()
        .unwrap();
    let barrier = Barrier::new(dir.path(), "hold");
    assert_eq!(barrier.path(), dir.path().join("barrier-hold"));
    assert!(!barrier.entered());

    let script = format!("{}; {}; exit 0", barrier.sh_arrive(), barrier.sh_wait());
    let mut guard = GuardedChild::spawn(&mut sh(&script)).unwrap();

    wait_until("script to arrive at the barrier", || barrier.entered());
    assert!(
        matches!(guard.try_wait(), Ok(None)),
        "script must hold at the barrier until released"
    );

    barrier.release();
    let status = guard
        .wait_with_timeout(bound())
        .unwrap()
        .expect("released script exits within the bound");
    assert_eq!(status.code(), Some(0));
}

/// Wait for a guarded script to exit within [`bound()`]; panic naming `what`.
fn exit_code_within_bound(guard: &mut GuardedChild, what: &str) -> Option<i32> {
    guard
        .wait_with_timeout(bound())
        .unwrap()
        .unwrap_or_else(|| panic!("{what} did not exit within {:?}", bound()))
        .code()
}

/// Regression: a test that drops its `TempDir` without releasing used to
/// leave the script polling for a release file that can never appear.
#[test]
fn barrier_wait_gives_up_once_its_directory_is_gone() {
    let dir = tempfile::Builder::new()
        .prefix("intentd-test-support-")
        .tempdir()
        .unwrap();
    let barrier = Barrier::new(dir.path(), "hold");
    let script = format!("{}; {}; exit 0", barrier.sh_arrive(), barrier.sh_wait());
    let mut guard = GuardedChild::spawn(&mut sh(&script)).unwrap();
    wait_until("script to arrive at the barrier", || barrier.entered());

    dir.close().unwrap();
    assert_eq!(
        exit_code_within_bound(&mut guard, "a hold whose directory is gone"),
        Some(Barrier::ABANDONED_EXIT_CODE)
    );
}

/// Regression for the leaked sitter fakes: the hold runs inside a USR2 trap
/// (as `idle_restart_script` does), where the shell defers its TERM trap, so
/// the barrier's own exit is the only way out once the test is gone.
#[test]
fn barrier_wait_inside_a_trap_handler_gives_up_once_its_directory_is_gone() {
    let dir = tempfile::Builder::new()
        .prefix("intentd-test-support-")
        .tempdir()
        .unwrap();
    let ready = Barrier::new(dir.path(), "ready");
    let hold = Barrier::new(dir.path(), "hold");
    let script = format!(
        "trap 'exit 0' TERM; trap '{arrive}; {wait}; exit 75' USR2; {ready}; \
         while :; do sleep 0.05; done",
        arrive = hold.sh_arrive(),
        wait = hold.sh_wait(),
        ready = ready.sh_arrive(),
    );
    let mut guard = GuardedChild::spawn(&mut sh(&script)).unwrap();
    wait_until("traps to be installed", || ready.entered());
    guard.signal(nix::sys::signal::Signal::SIGUSR2).unwrap();
    wait_until("the USR2 handler to reach the hold", || hold.entered());

    dir.close().unwrap();
    assert_eq!(
        exit_code_within_bound(&mut guard, "a trapped hold whose directory is gone"),
        Some(Barrier::ABANDONED_EXIT_CODE)
    );
}

/// A hold whose directory survives (the test process got `SIGKILL`, so its
/// `TempDir` never dropped) still gives up after its deadline.
#[test]
fn barrier_wait_gives_up_after_its_deadline() {
    let dir = tempfile::Builder::new()
        .prefix("intentd-test-support-")
        .tempdir()
        .unwrap();
    for deadline in [Duration::ZERO, Duration::from_millis(200)] {
        let barrier = Barrier::new(dir.path(), "hold").with_deadline(deadline);
        let script = format!("{}; exit 0", barrier.sh_wait());
        let mut guard = GuardedChild::spawn(&mut sh(&script)).unwrap();
        assert_eq!(
            exit_code_within_bound(&mut guard, "a hold past its deadline"),
            Some(Barrier::ABANDONED_EXIT_CODE),
            "{deadline:?}"
        );
        assert!(dir.path().is_dir() && !barrier.path().exists());
    }
}

#[test]
fn barrier_sh_wait_expr_releases_and_abandons_under_set_e() {
    let dir = tempfile::Builder::new()
        .prefix("intentd-test-support-")
        .tempdir()
        .unwrap();
    let release = dir.path().join("expr-release");
    let arrive = dir.path().join("expr-arrived");
    let wait = Barrier::sh_wait_expr("$REL");
    let script = format!("set -e; : > \"{}\"; {wait}; exit 0", arrive.display());
    let mut cmd = sh(&script);
    cmd.env("REL", &release);
    let mut guard = GuardedChild::spawn(&mut cmd).unwrap();
    wait_until("expr wait to start", || arrive.exists());
    Barrier::at(&release).release();
    assert_eq!(
        exit_code_within_bound(&mut guard, "released expr barrier"),
        Some(0)
    );

    let missing_dir = tempfile::Builder::new()
        .prefix("intentd-test-support-")
        .tempdir()
        .unwrap();
    let missing_release = missing_dir.path().join("never");
    let missing_arrive = dir.path().join("missing-arrived");
    let wait_missing = Barrier::sh_wait_expr("$REL");
    let script_missing = format!(
        "set -e; : > \"{}\"; {wait_missing}; exit 0",
        missing_arrive.display()
    );
    let mut cmd_missing = sh(&script_missing);
    cmd_missing.env("REL", &missing_release);
    let mut guard_missing = GuardedChild::spawn(&mut cmd_missing).unwrap();
    wait_until("missing-dir expr wait to start", || missing_arrive.exists());
    missing_dir.close().unwrap();
    assert_eq!(
        exit_code_within_bound(&mut guard_missing, "expr barrier with removed dir"),
        Some(Barrier::ABANDONED_EXIT_CODE)
    );

    let wait_short = Barrier::sh_wait_expr_with_deadline("$1", Duration::from_millis(100));
    let mut cmd_short = Command::new("/bin/sh");
    cmd_short
        .args(["-c", &format!("set -e; {wait_short}; exit 0"), "sh"])
        .arg(dir.path().join("unreleased"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut guard_short = GuardedChild::spawn(&mut cmd_short).unwrap();
    assert_eq!(
        exit_code_within_bound(&mut guard_short, "expr barrier past deadline"),
        Some(Barrier::ABANDONED_EXIT_CODE)
    );
}

/// The poll budget a [`Barrier::sh_wait`] snippet gives up after.
fn sh_wait_polls(barrier: &Barrier) -> u64 {
    let wait = barrier.sh_wait();
    let (_, rest) = wait.split_once("-ge ").unwrap();
    rest.split_whitespace().next().unwrap().parse().unwrap()
}

/// Runs only as a child of
/// `barrier_default_deadline_scales_with_the_test_timeout`, which sets the
/// multiplier to 3: the default 120s hold must stretch to 360s (7200 polls).
#[test]
#[ignore = "run by barrier_default_deadline_scales_with_the_test_timeout with the multiplier at 3"]
fn barrier_default_deadline_probe() {
    // uncapped-budget: allow — reads the setting to skip outside the probe run, not a budget
    if std::env::var(crate::TIMEOUT_MULTIPLIER_ENV).as_deref() != Ok("3") {
        eprintln!("skipped: run through barrier_default_deadline_scales_with_the_test_timeout");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(sh_wait_polls(&Barrier::new(dir.path(), "hold")), 7200);
}

/// The default hold deadline is the base stretched by the test multiplier,
/// so coverage runs never abandon a hold a normal run would keep. Proven in a
/// child test process with the multiplier pinned, whatever this run uses.
#[test]
fn barrier_default_deadline_scales_with_the_test_timeout() {
    let dir = tempfile::Builder::new()
        .prefix("intentd-test-support-")
        .tempdir()
        .unwrap();
    assert_eq!(
        sh_wait_polls(&Barrier::new(dir.path(), "hold").with_deadline(Duration::ZERO)),
        1
    );

    let out_path = dir.path().join("probe.out");
    let out = std::fs::File::create(&out_path).unwrap();
    let mut probe = GuardedChild::spawn(
        detached(std::env::current_exe().unwrap().to_str().unwrap())
            .args([
                "--ignored",
                "--exact",
                "guarded_child::tests::barrier_default_deadline_probe",
            ])
            .args(["--test-threads", "1"])
            .env(crate::TIMEOUT_MULTIPLIER_ENV, "3")
            .stdout(out.try_clone().unwrap())
            .stderr(out),
    )
    .unwrap();
    let status = probe
        .wait_with_timeout(crate::test_timeout(Duration::from_secs(30)))
        .unwrap();
    let output = std::fs::read_to_string(&out_path).unwrap_or_default();
    assert!(
        status.is_some_and(|status| status.success())
            && output.contains("barrier_default_deadline_probe ... ok"),
        "probe failed ({status:?}):\n{output}"
    );
}

/// Spawn a guarded shell that starts a `sleep 600` grandchild in its OWN
/// process group (`setpgrp(0, 0)`, mirroring how `intent-acp` spawns provider
/// children with `process_group(0)`), writes the grandchild's pid to a file,
/// and runs `parent_script`. Returns the guard and the escaped grandchild pid.
fn spawn_with_escaped_grandchild(parent_script: &str) -> (GuardedChild, u32) {
    let dir = tempfile::Builder::new()
        .prefix("intentd-escaped-child-")
        .tempdir()
        .unwrap();
    let pid_file = dir.path().join("escaped.pid");
    let script = format!(
        "perl -e 'setpgrp(0, 0); exec @ARGV' sleep 600 </dev/null >/dev/null 2>&1 & \
         printf '%s' \"$!\" > '{tmp}' && mv '{tmp}' '{dst}'; {parent_script}",
        tmp = dir.path().join("escaped.pid.tmp").display(),
        dst = pid_file.display(),
    );
    let guard = GuardedChild::spawn(&mut sh(&script)).unwrap();
    let mut escaped = None;
    wait_until("escaped grandchild to report its pid", || {
        escaped = std::fs::read_to_string(&pid_file)
            .ok()
            .and_then(|text| text.trim().parse::<u32>().ok());
        escaped.is_some()
    });
    let escaped = escaped.unwrap();
    let child_pgid = Pid::from_raw(guard.id().cast_signed());
    wait_until("escaped grandchild to leave child's process group", || {
        getpgid(Some(Pid::from_raw(escaped.cast_signed()))).ok() != Some(child_pgid)
    });
    assert!(crate::is_running(escaped), "escaped grandchild is running");
    (guard, escaped)
}

#[test]
fn drop_kills_descendant_in_foreign_process_group() {
    let (guard, escaped) = spawn_with_escaped_grandchild("wait");
    let child = guard.id();

    drop(guard);

    wait_until("child and escaped grandchild to die on drop", || {
        !crate::is_running(child) && !crate::is_running(escaped)
    });
}

#[test]
fn kill_tree_kills_descendant_in_foreign_process_group() {
    use std::os::unix::process::ExitStatusExt as _;

    let (mut guard, escaped) = spawn_with_escaped_grandchild("wait");
    let child = guard.id();

    let status = guard.kill_tree().unwrap();
    assert_eq!(
        status.signal(),
        Some(nix::sys::signal::Signal::SIGKILL as i32)
    );
    wait_until("escaped grandchild to die on kill_tree", || {
        !crate::is_running(escaped)
    });
    assert!(!crate::is_running(child));
}

#[test]
fn terminate_exits_cleanly_on_sigterm_and_sweeps_escaped_descendant() {
    // 1. A child that handles SIGTERM exits cleanly without waiting out grace,
    //    and any escaped grandchild it left behind is still swept.
    let (mut polite, polite_escaped) =
        spawn_with_escaped_grandchild("trap 'exit 0' TERM; while :; do sleep 0.05; done"); // timing-guard: shell loop waiting for SIGTERM
    let polite_pid = polite.id();
    let (done, finished) = std::sync::mpsc::channel();
    // A grace far beyond the hang guard: returning within `bound()` proves
    // terminate stopped waiting once the child exited on SIGTERM.
    thread::spawn(move || {
        let status = polite.terminate(Duration::from_secs(3600)).unwrap();
        let _ = done.send(status);
    });
    let status = finished
        .recv_timeout(bound())
        .expect("terminate returns once the child exits on SIGTERM");
    assert!(status.success(), "polite child exited cleanly: {status:?}");
    wait_until("polite child and escaped grandchild to die", || {
        !crate::is_running(polite_pid) && !crate::is_running(polite_escaped)
    });

    // 2. A child that ignores SIGTERM is killed with its escaped grandchild
    //    once grace elapses.
    let (mut stubborn, stubborn_escaped) =
        spawn_with_escaped_grandchild("trap '' TERM; while :; do sleep 0.05; done"); // timing-guard: shell loop ignoring SIGTERM until grace expires
    let stubborn_pid = stubborn.id();
    let grace = Duration::from_millis(300);
    let started = Instant::now();
    let _ = stubborn.terminate(grace).unwrap();
    assert!(started.elapsed() >= grace);
    wait_until("stubborn child and escaped grandchild to die", || {
        !crate::is_running(stubborn_pid) && !crate::is_running(stubborn_escaped)
    });
}

/// Env var naming the file [`guarded_escaped_probe_parks`] reports its pids to.
const ESCAPED_PROBE_OUT_ENV: &str = "INTENTD_GUARDED_ESCAPED_PROBE_OUT";

/// Child probe for [`test_process_death_kills_escaped_descendant_in_foreign_group`].
#[test]
#[ignore = "run by test_process_death_kills_escaped_descendant_in_foreign_group, which then kills it"]
fn guarded_escaped_probe_parks() {
    let Ok(out) = std::env::var(ESCAPED_PROBE_OUT_ENV) else {
        eprintln!(
            "skipped: run through test_process_death_kills_escaped_descendant_in_foreign_group"
        );
        return;
    };
    let (guard, escaped) = spawn_with_escaped_grandchild("wait");
    let partial = format!("{out}.partial");
    std::fs::write(&partial, format!("{} {escaped}", guard.id())).unwrap();
    std::fs::rename(&partial, &out).unwrap();
    // timing-guard: parks until the parent test SIGKILLs this process
    thread::sleep(Duration::from_secs(60));
    drop(guard);
}

#[test]
fn test_process_death_kills_escaped_descendant_in_foreign_group() {
    let dir = tempfile::Builder::new()
        .prefix("intentd-test-support-")
        .tempdir()
        .unwrap();
    let out = dir.path().join("escaped-probe.pids");
    let mut probe = GuardedChild::spawn(
        detached(std::env::current_exe().unwrap().to_str().unwrap())
            .args([
                "--ignored",
                "--exact",
                "guarded_child::tests::guarded_escaped_probe_parks",
            ])
            .args(["--test-threads", "1"])
            .env(ESCAPED_PROBE_OUT_ENV, &out),
    )
    .unwrap();
    let deadline = Instant::now() + crate::test_timeout(Duration::from_secs(15));
    let pids = loop {
        if let Ok(pids) = std::fs::read_to_string(&out) {
            break pids;
        }
        assert!(
            Instant::now() < deadline,
            "the escaped probe never reported its pids"
        );
        // timing-guard: poll interval
        thread::sleep(Duration::from_millis(20));
    };
    let (child, escaped) = pids.split_once(' ').unwrap();
    let (child, escaped): (u32, u32) = (child.parse().unwrap(), escaped.parse().unwrap());
    assert!(
        crate::is_running(child) && crate::is_running(escaped),
        "probe's guarded child and escaped grandchild are running"
    );

    // Kill only the probe test process: Drop never runs, so the Watchdog must
    // sweep both the child's group and its foreign-group descendant.
    probe.signal(nix::sys::signal::Signal::SIGKILL).unwrap();
    let _ = probe.wait();
    wait_until(
        "probe's child and foreign-group grandchild to die with the probe",
        || !crate::is_running(child) && !crate::is_running(escaped),
    );
}

#[test]
fn recycled_pid_outside_runner_group_is_rejected_before_signalling() {
    // Spawn an unrelated decoy process in its OWN process group (outside our
    // test runner's `own_pgid`, matching a sibling parallel test process).
    let decoy = GuardedChild::spawn(detached("sleep").arg("600")).unwrap();
    let decoy_pid = decoy.id();
    let decoy_i32 = decoy_pid.cast_signed();
    assert_ne!(
        getpgid(Some(Pid::from_raw(decoy_i32))).ok(),
        getpgid(None).ok(),
        "decoy must live in a foreign process group"
    );

    // Spawn and immediately reap an unrelated short-lived child to get an
    // exited pid we pass as the sweep target.
    let mut ended = GuardedChild::spawn(&mut sh("exit 0")).unwrap();
    let ended_pid = ended.id();
    let _ = ended.wait().unwrap();

    // Case 1: SavedDescendant carries the decoy's PID with a stale start_id
    // (simulating a descendant that exited during SIGTERM grace whose PID was
    // reused by the decoy).
    let stale_start = super::SavedDescendant {
        pid: decoy_i32,
        start_id: "stale-start-identity-0".to_owned(),
        #[cfg(target_os = "linux")]
        pidfd: None,
    };
    // Case 2 (Linux): even if `start_id` matched, a pidfd pinned to an
    // already-exited process must reject signalling the replacement process.
    #[cfg(target_os = "linux")]
    let extras = {
        let mut doomed = GuardedChild::spawn(detached("sleep").arg("60")).unwrap();
        let doomed_i32 = doomed.id().cast_signed();
        let doomed_start = crate::process_group::linux_start_id(doomed_i32).unwrap();
        let doomed_fd = super::open_verified_pidfd(doomed_i32, &doomed_start);
        assert!(doomed_fd.is_some(), "pidfd_open available on Linux");
        let _ = doomed.kill_tree().unwrap();
        let real_decoy_start = crate::process_group::linux_start_id(decoy_i32).unwrap();
        vec![
            stale_start,
            super::SavedDescendant {
                pid: decoy_i32,
                start_id: real_decoy_start,
                pidfd: doomed_fd,
            },
        ]
    };
    #[cfg(not(target_os = "linux"))]
    let extras = vec![stale_start];

    super::freeze_and_kill_tree(ended_pid, None, &extras);

    // The decoy must still be running (neither SIGSTOPped nor SIGKILLed).
    assert!(
        crate::is_running(decoy_pid),
        "recycled PID outside runner group must never be signalled"
    );
    // Verify it was not left SIGSTOPped either (state must not be T on Linux).
    #[cfg(target_os = "linux")]
    {
        let stat = std::fs::read_to_string(format!("/proc/{decoy_pid}/stat")).unwrap();
        let state = stat.rsplit_once(')').unwrap().1.split_whitespace().next();
        assert_ne!(state, Some("T"), "decoy must not be SIGSTOPped");
    }
    drop(decoy);
}

#[test]
fn terminate_sweeps_children_spawned_by_escaped_descendant_during_grace() {
    let dir = tempfile::Builder::new()
        .prefix("intentd-escaped-nested-")
        .tempdir()
        .unwrap();
    let escaped_pid_file = dir.path().join("escaped.pid");
    let nested_pid_file = dir.path().join("nested.pid");
    let trigger_file = dir.path().join("child-got-term");

    // Escaped foreign-group child waits until `trigger_file` appears (written
    // by the polite parent's SIGTERM handler), then spawns a great-grandchild
    // in its own process group before the parent finishes exiting cleanly.
    let wait_trigger = Barrier::at(&trigger_file).sh_wait();
    let wait_nested = Barrier::at(&nested_pid_file).sh_wait();
    let escaped_script = format!(
        "printf '%s' \"$$\" > '{ep}.tmp' && mv '{ep}.tmp' '{ep}'; \
         {wait_trigger}; \
         perl -e 'setpgrp(0, 0); exec @ARGV' sleep 600 </dev/null >/dev/null 2>&1 & \
         printf '%s' \"$!\" > '{np}.tmp' && mv '{np}.tmp' '{np}'; \
         wait",
        ep = escaped_pid_file.display(),
        np = nested_pid_file.display(),
    );
    let parent_script = format!(
        "perl -e 'setpgrp(0, 0); exec @ARGV' sh -c '{escaped}' </dev/null >/dev/null 2>&1 & \
         trap 'touch \"{trig}\"; {wait_nested}; exit 0' TERM; \
         while :; do sleep 0.05; done",
        escaped = escaped_script.replace('\'', "'\\''"),
        trig = trigger_file.display(),
    ); // timing-guard: shell loop stays alive until SIGTERM arrives

    let mut guard = GuardedChild::spawn(&mut sh(&parent_script)).unwrap();
    let parent_pid = guard.id();
    let mut escaped = None;
    wait_until("escaped foreign-group child to report its pid", || {
        escaped = std::fs::read_to_string(&escaped_pid_file)
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok());
        escaped.is_some()
    });
    let escaped = escaped.unwrap();
    let parent_group = Pid::from_raw(parent_pid.cast_signed());
    wait_until("escaped child to leave parent's process group", || {
        getpgid(Some(Pid::from_raw(escaped.cast_signed()))).ok() != Some(parent_group)
    });

    // Parent exits cleanly on SIGTERM after the escaped child spawns its own
    // foreign-group nested child during grace. `terminate()` must freeze and
    // sweep BOTH the escaped child and the nested great-grandchild.
    let status = guard
        .terminate(crate::test_timeout(Duration::from_secs(10)))
        .unwrap();
    assert!(status.success(), "polite parent exited cleanly: {status:?}");

    let nested: u32 = std::fs::read_to_string(&nested_pid_file)
        .expect("nested great-grandchild pid file written during grace")
        .trim()
        .parse()
        .unwrap();
    wait_until(
        "escaped child and its nested great-grandchild to be swept",
        || !crate::is_running(escaped) && !crate::is_running(nested),
    );
}
