//! End-to-end supervisor tests: drive the real sitter binary against a
//! local HTTP fixture server and fake-daemon shell scripts (unix only; the
//! windows code paths are cfg-compiled but exercised via CI builds).
//!
//! Timing runs at millisecond scale through the `INTENTD_SITTER_*_MS` env
//! overrides so no test sleeps for hours. Positive-path waits go through a
//! [`Barrier`] or [`wait_until`]; the few fixed sleeps that remain carry a
//! `// timing-guard: <reason>` marker, enforced repo-wide by the
//! `fixed_sleep_lint` test in `intent-core`.

#![cfg(unix)]

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::panic::{self, AssertUnwindSafe};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use nix::errno::Errno;
use nix::sys::signal::kill;
use nix::unistd::Pid;
use sha2::{Digest, Sha256};

use intentd_sitter::cli::{Channel, CHANNEL_ENV};
use intentd_sitter::manifest::TARGET_TRIPLE;
use intentd_sitter::paths::{SitterPaths, DAEMON_BIN_NAME, DATA_DIR_ENV};
use intentd_sitter::state::{self, SitterState};
use intentd_sitter::supervisor::{
    BACKOFF_CAP_ENV, BACKOFF_INITIAL_ENV, BACKOFF_RESET_ENV, CHECK_MAX_ENV, CHECK_MIN_ENV,
    GIVE_UP_AFTER_ENV, IDLE_RESTART_ENV, KILL_TIMEOUT_ENV, MANIFEST_BASE_URL_ENV,
    RESTART_FOR_UPDATE_EXIT_CODE, STAGED_RESTART_AFTER_ENV, UPDATE_RESTART_ENV,
};
use intentd_test_support::{Barrier, GuardedChild};

const SITTER_BIN: &str = env!("CARGO_BIN_EXE_intentd-sitter");

/// Env var the fake daemon scripts log to (set on the sitter, inherited by
/// the child — which doubles as an env-inheritance check).
const FAKE_DAEMON_LOG: &str = "FAKE_DAEMON_LOG";

/// Serializes the load-sensitive serve-loop tests against one another. These
/// drive a real long-running sitter supervisor that respawns/updates its child
/// on wall-clock timers (backoff windows, periodic checks) and assert on the
/// resulting spawn counts. `cargo test` runs the tests within this binary in
/// parallel, so several live supervisors spawning children in tight loops
/// otherwise starve one another off-CPU — flaking the timing assertions (most
/// sharply `crash_respawn_backs_off_exponentially`, whose backed-off child can
/// miss its spawn budget under load). Holding this guard for each such test's
/// duration keeps only one live supervisor loop running at a time. Mirrors the
/// `CHILD_SPAWN_SERIAL` (`provider_models`) and `WATCHER_TEST_SERIAL`
/// (events/mod.rs) precedents. The brief one-shot tests (`doctor`, `restart`
/// without a live sitter, single-shot `serve`) spawn once and finish, so they
/// stay parallel. `unwrap_or_else(into_inner)` recovers from a poisoned lock so
/// one panicking test does not cascade into the rest.
static SERVE_LOOP_SERIAL: Mutex<()> = Mutex::new(());

type Routes = Arc<Mutex<HashMap<String, Vec<u8>>>>;
type RequestLog = Arc<Mutex<Vec<String>>>;

/// Minimal HTTP/1.1 fixture server over swappable routes: tests mutate the
/// map mid-run to publish a "new release".
fn serve(routes: Routes) -> String {
    serve_recording(routes).0
}

/// [`serve`] plus a log of every request path received, so tests can assert
/// the sitter made (or did not make) HTTP requests.
fn serve_recording(routes: Routes) -> (String, RequestLog) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let log: RequestLog = Arc::new(Mutex::new(Vec::new()));
    let server_log = Arc::clone(&log);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let routes = Arc::clone(&routes);
            let log = Arc::clone(&server_log);
            thread::spawn(move || handle(stream, &routes, &log));
        }
    });
    (format!("http://{addr}"), log)
}

fn handle(mut stream: TcpStream, routes: &Routes, log: &RequestLog) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).is_err() {
        return;
    }
    loop {
        let mut header = String::new();
        match reader.read_line(&mut header) {
            Ok(_) if header != "\r\n" && !header.is_empty() => {}
            _ => break,
        }
    }
    let path = request_line.split_whitespace().nth(1).unwrap_or("/");
    let (status, body) = match routes.lock().unwrap().get(path) {
        Some(body) => ("200 OK", body.clone()),
        None => ("404 Not Found", b"not found".to_vec()),
    };
    let _ = write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(&body);
    // Log only after the response is fully written: a logged request proves
    // its handler already read the route table, so a test that waits on the
    // log and then swaps a route knows the swap cannot have been seen by
    // that request.
    log.lock().unwrap().push(path.to_string());
}

/// A base URL whose port refuses requests (network down).
///
/// The listener stays bound for the life of the process and a detached
/// thread accepts each connection and immediately drops it, so the sitter's
/// update check deterministically fails. Binding and then dropping the
/// listener (the previous approach) released the ephemeral port back to the
/// OS, which could reassign it to a sibling test's fixture server before the
/// sitter connected — turning the "dead" URL into a live one under parallel
/// test load (intent-hq/monorepo#1158).
fn dead_url() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || {
        for stream in listener.incoming() {
            drop(stream);
        }
    });
    url
}

/// [`serve`] with a stall switch: while the returned flag is false requests
/// are served normally (so the sitter's startup check succeeds); once a test
/// sets it, each accepted socket is parked in a detached thread that sleeps
/// forever — a stalled update endpoint whose checks hang until the updater's
/// own (minutes-long) timeout instead of failing fast.
fn serve_stallable(routes: Routes) -> (String, Arc<std::sync::atomic::AtomicBool>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let stalled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server_stalled = Arc::clone(&stalled);
    thread::spawn(move || {
        let log: RequestLog = Arc::new(Mutex::new(Vec::new()));
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let routes = Arc::clone(&routes);
            let log = Arc::clone(&log);
            let stalled = Arc::clone(&server_stalled);
            thread::spawn(move || {
                if stalled.load(std::sync::atomic::Ordering::SeqCst) {
                    let _hold = stream;
                    // timing-guard: park forever
                    thread::sleep(Duration::from_secs(3600));
                } else {
                    handle(stream, &routes, &log);
                }
            });
        }
    });
    (url, stalled)
}

/// [`serve`] with a hold switch: while the returned flag is set, each
/// accepted socket is parked (and counted in the returned counter) until
/// the flag clears, then served normally — an update check a test can keep
/// in flight for as long as it needs and then release.
fn serve_holdable(
    routes: Routes,
) -> (
    String,
    Arc<std::sync::atomic::AtomicBool>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let hold = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let parked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let server_hold = Arc::clone(&hold);
    let server_parked = Arc::clone(&parked);
    thread::spawn(move || {
        let log: RequestLog = Arc::new(Mutex::new(Vec::new()));
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let routes = Arc::clone(&routes);
            let log = Arc::clone(&log);
            let hold = Arc::clone(&server_hold);
            let parked = Arc::clone(&server_parked);
            thread::spawn(move || {
                if hold.load(std::sync::atomic::Ordering::SeqCst) {
                    parked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    while hold.load(std::sync::atomic::Ordering::SeqCst) {
                        // timing-guard: poll interval
                        thread::sleep(Duration::from_millis(10));
                    }
                }
                handle(stream, &routes, &log);
            });
        }
    });
    (url, hold, parked)
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .fold(String::new(), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// `.tar.xz` with `intentd-<triple>/intentd` (mode 0755) — the cargo-dist
/// unix archive layout.
fn make_tar_xz(bin_contents: &[u8]) -> Vec<u8> {
    let mut header = tar::Header::new_gnu();
    header.set_size(bin_contents.len() as u64);
    header.set_mode(0o755);
    header.set_cksum();
    let encoder = liblzma::write::XzEncoder::new(Vec::new(), 6);
    let mut builder = tar::Builder::new(encoder);
    builder
        .append_data(
            &mut header,
            format!("intentd-{TARGET_TRIPLE}/{DAEMON_BIN_NAME}"),
            bin_contents,
        )
        .unwrap();
    builder.into_inner().unwrap().finish().unwrap()
}

/// Schema-v1 manifest with one platform entry for this build's triple.
fn manifest_json(version: &str, base_url: &str, asset: &str, sha256: &str) -> Vec<u8> {
    serde_json::json!({
        "schema": 1,
        "channel": "stable",
        "version": version,
        "tag": format!("v{version}"),
        "platforms": {
            TARGET_TRIPLE: {
                "asset": asset,
                "url": format!("{base_url}/{asset}"),
                "sha256": sha256,
            }
        }
    })
    .to_string()
    .into_bytes()
}

/// Manifest with no platform entries: enough for an "already current"
/// check, which never looks at `platforms`.
fn manifest_bare(version: &str) -> Vec<u8> {
    serde_json::json!({ "schema": 1, "version": version, "platforms": {} })
        .to_string()
        .into_bytes()
}

/// Install a fake daemon script as `versions/<version>/intentd` and point
/// `state.json` at it.
fn preinstall(paths: &SitterPaths, version: &str, script: &str) {
    let bin = paths.daemon_binary(version);
    fs::create_dir_all(bin.parent().unwrap()).unwrap();
    fs::write(&bin, script).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let state = SitterState {
        current_version: Some(version.to_string()),
        ..SitterState::default()
    };
    state::save(&paths.state_path, &state).unwrap();
}

/// Fake daemon: dump each arg on its own line, then exit 0.
fn args_dump_script() -> String {
    format!("#!/bin/sh\nprintf '%s\\n' \"$@\" >> \"${FAKE_DAEMON_LOG}\"\nexit 0\n")
}

/// Serve-mode [`args_dump_script`]: after the dump it stops its sitter, the
/// only way a serve sitter ends supervision, then exits 0 on the forwarded
/// SIGTERM.
fn args_dump_then_stop_sitter_script() -> String {
    format!(
        "#!/bin/sh\n{PARKED_CHILD_CLEANUP}\
         printf '%s\\n' \"$@\" >> \"${FAKE_DAEMON_LOG}\"\n\
         sleep 60 &\n\
         sleep_pid=$!\n\
         trap 'exit 0' TERM INT\n\
         kill -TERM \"$PPID\"\n\
         wait \"$sleep_pid\"\n\
         sleep_pid=\n\
         exit 0\n"
    )
}

/// macOS runs `#!/bin/sh` scripts with bash, where a SIGTERM that reaches the
/// forked `sleep` before its execve was lost and the cleanup `wait` hung for
/// the full sleep. Run the script under bash with a parent that forwards the
/// TERM back, as the sitter does.
#[test]
fn args_dump_then_stop_sitter_script_exits_promptly_under_bash() {
    if Command::new("bash").arg("-c").arg(":").status().is_err() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("daemon.sh");
    fs::write(&script, args_dump_then_stop_sitter_script()).unwrap();
    let log = dir.path().join("args.log");
    let parent = "trap 'kill -TERM %1' TERM\n\
                  bash \"$1\" a &\n\
                  wait $!; wait $!\n";
    for attempt in 0..40 {
        let mut command = Command::new("bash");
        command
            .arg("-c")
            .arg(parent)
            .arg("parent")
            .arg(&script)
            .env(FAKE_DAEMON_LOG, &log)
            .stdin(Stdio::null());
        let mut child = spawn_guarded(&mut command);
        // Unstretched: a lost TERM parks the fake on its 60 s sleep.
        let status = wait_exit_within(&mut child, Duration::from_secs(30));
        assert!(status.success(), "attempt {attempt}: {status}");
    }
}

/// Like [`long_running_script`] but the start line carries the daemon's own
/// pid, so a test can signal the daemon behind the sitter's back.
fn long_running_pid_script(version: &str) -> String {
    format!(
        "#!/bin/sh\n{PARKED_CHILD_CLEANUP}\
         printf 'start {version} pid %s\\n' \"$$\" >> \"${FAKE_DAEMON_LOG}\"\n\
         trap 'exit 0' TERM INT\n\
         sleep 60 &\n\
         sleep_pid=$!\n\
         wait \"$sleep_pid\"\n\
         sleep_pid=\n\
         exit 0\n"
    )
}

// The signal handlers exit the fake daemon while its wait is interrupted.
// Reap only the background sleep owned by this shell before preserving that exit.
// SIGKILL: bash (macOS /bin/sh) loses a TERM caught between fork and execve.
const PARKED_CHILD_CLEANUP: &str = r#"sleep_pid=
stop_sleep() {
    if [ -n "$sleep_pid" ]; then
        kill -KILL "$sleep_pid" 2>/dev/null || :
        wait "$sleep_pid" 2>/dev/null || :
        sleep_pid=
    fi
}
trap stop_sleep EXIT
"#;

/// Fake daemon: log a start line, then run until SIGTERM/SIGINT (both exit
/// 0 — a graceful daemon shutdown) or SIGUSR2 (idle restart exit code).
fn long_running_script(version: &str) -> String {
    format!(
        "#!/bin/sh\n{PARKED_CHILD_CLEANUP}\
         printf 'start {version} :: %s\\n' \"$*\" >> \"${FAKE_DAEMON_LOG}\"\n\
         trap 'exit 0' TERM INT\n\
         trap 'exit {RESTART_FOR_UPDATE_EXIT_CODE}' USR2\n\
         sleep 60 &\n\
         sleep_pid=$!\n\
         wait \"$sleep_pid\"\n\
         sleep_pid=\n\
         exit 0\n"
    )
}

/// Fake daemon: log one line and crash with `code`.
fn crash_script(code: i32) -> String {
    format!("#!/bin/sh\necho run >> \"${FAKE_DAEMON_LOG}\"\nexit {code}\n")
}

/// Like [`long_running_script`] but the start line records whether the
/// sitter injected the update-restart marker into the environment.
fn long_running_env_script(version: &str) -> String {
    format!(
        "#!/bin/sh\n{PARKED_CHILD_CLEANUP}\
         printf 'start {version} update_restart=%s\\n' \
         \"${{{UPDATE_RESTART_ENV}:-unset}}\" >> \"${FAKE_DAEMON_LOG}\"\n\
         trap 'exit 0' TERM INT\n\
         trap 'exit {RESTART_FOR_UPDATE_EXIT_CODE}' USR2\n\
         sleep 60 &\n\
         sleep_pid=$!\n\
         wait \"$sleep_pid\"\n\
         sleep_pid=\n\
         exit 0\n"
    )
}

/// Like [`crash_script`] but the run line records whether the sitter
/// injected the update-restart marker into the environment.
fn crash_env_script(code: i32) -> String {
    format!(
        "#!/bin/sh\n\
         printf 'run update_restart=%s\\n' \
         \"${{{UPDATE_RESTART_ENV}:-unset}}\" >> \"${FAKE_DAEMON_LOG}\"\n\
         exit {code}\n"
    )
}

/// Fake daemon speaking the idle-restart handshake: the start line records
/// the update-restart and idle-restart markers; SIGTERM/SIGINT log a `term`
/// line and exit 0; SIGUSR2 logs a `usr2` line, then holds at `release` —
/// so a test can assert the held state for as long as it needs — and only
/// once the test releases it exits with [`RESTART_FOR_UPDATE_EXIT_CODE`].
fn idle_restart_script(version: &str, release: &Barrier) -> String {
    format!(
        "#!/bin/sh\n{PARKED_CHILD_CLEANUP}\
         printf 'start {version} update_restart=%s idle_restart=%s\\n' \
         \"${{{UPDATE_RESTART_ENV}:-unset}}\" \"${{{IDLE_RESTART_ENV}:-unset}}\" \
         >> \"${FAKE_DAEMON_LOG}\"\n\
         trap 'echo \"term {version}\" >> \"${FAKE_DAEMON_LOG}\"; exit 0' TERM INT\n\
         trap 'echo \"usr2 {version}\" >> \"${FAKE_DAEMON_LOG}\"; {wait}; \
         exit {RESTART_FOR_UPDATE_EXIT_CODE}' USR2\n\
         sleep 60 &\n\
         sleep_pid=$!\n\
         wait \"$sleep_pid\"\n\
         sleep_pid=\n\
         exit 0\n",
        wait = release.sh_wait(),
    )
}

/// Like [`idle_restart_script`] but SIGUSR2 is only logged, never acted on:
/// a daemon that never gets idle.
fn never_idle_script(version: &str) -> String {
    format!(
        "#!/bin/sh\n{PARKED_CHILD_CLEANUP}\
         printf 'start {version} update_restart=%s idle_restart=%s\\n' \
         \"${{{UPDATE_RESTART_ENV}:-unset}}\" \"${{{IDLE_RESTART_ENV}:-unset}}\" \
         >> \"${FAKE_DAEMON_LOG}\"\n\
         trap 'echo \"term {version}\" >> \"${FAKE_DAEMON_LOG}\"; exit 0' TERM INT\n\
         trap 'echo \"usr2 {version}\" >> \"${FAKE_DAEMON_LOG}\"' USR2\n\
         while :; do sleep 60 & sleep_pid=$!; \
         if wait \"$sleep_pid\"; then sleep_pid=; else stop_sleep; fi; done\n"
    )
}

/// Fake daemon: the first run arrives at and holds on `release`, then exits
/// with [`RESTART_FOR_UPDATE_EXIT_CODE`] on its own once released (a daemon
/// that was already idle when asked); later runs behave like
/// [`long_running_script`]. The one-shot marker lives next to the log.
fn restart_once_script(version: &str, release: &Barrier) -> String {
    format!(
        "#!/bin/sh\n{PARKED_CHILD_CLEANUP}\
         printf 'start {version} update_restart=%s idle_restart=%s\\n' \
         \"${{{UPDATE_RESTART_ENV}:-unset}}\" \"${{{IDLE_RESTART_ENV}:-unset}}\" \
         >> \"${FAKE_DAEMON_LOG}\"\n\
         if [ ! -e \"${FAKE_DAEMON_LOG}.restarted\" ]; then\n\
         : > \"${FAKE_DAEMON_LOG}.restarted\"\n\
         {arrive}\n\
         {wait}\n\
         exit {RESTART_FOR_UPDATE_EXIT_CODE}\n\
         fi\n\
         trap 'exit 0' TERM INT\n\
         sleep 60 &\n\
         sleep_pid=$!\n\
         wait \"$sleep_pid\"\n\
         sleep_pid=\n\
         exit 0\n",
        arrive = release.sh_arrive(),
        wait = release.sh_wait(),
    )
}

/// Fake daemon: log its own pid, arrive at `release`, and hold there for
/// as long as the test lets it (the injected-panic test never releases it).
fn parked_pid_script(release: &Barrier) -> String {
    format!(
        "#!/bin/sh\n\
         echo \"pid $$\" >> \"${FAKE_DAEMON_LOG}\"\n\
         {arrive}\n\
         {wait}\n\
         exit 0\n",
        arrive = release.sh_arrive(),
        wait = release.sh_wait(),
    )
}

/// Fake daemon: log one line, stay up `secs`, then crash with `code` — a
/// daemon that serves for a while and dies, not one that can never start.
fn long_lived_crash_script(secs: &str, code: i32) -> String {
    // timing-guard: uptime > reset knob
    let stay_up = format!("sleep {secs}");
    format!(
        "#!/bin/sh\n\
         echo run >> \"${FAKE_DAEMON_LOG}\"\n\
         {stay_up}\n\
         exit {code}\n"
    )
}

/// A graceful fake-daemon exit must also close its parked child's stdout.
#[test]
fn fake_daemon_graceful_exit_stops_its_parked_child() {
    use nix::sys::signal::Signal;
    use std::io::Read as _;
    use std::os::fd::OwnedFd;

    let dir = tempfile::tempdir().unwrap();
    let release = Barrier::new(dir.path(), "restart");
    fs::write(release.path(), b"").unwrap();
    let scripts = [
        long_running_script("test"),
        long_running_env_script("test"),
        idle_restart_script("test", &release),
        never_idle_script("test"),
        restart_once_script("test", &release),
    ];
    for (index, script) in scripts.into_iter().enumerate() {
        let log = dir.path().join(format!("daemon-{index}.log"));
        // Exercise restart_once's long-running second invocation.
        fs::write(format!("{}.restarted", log.display()), b"").unwrap();
        // Parent readiness proves ownership of $!, but the child may still be
        // resetting inherited traps after fork. Require its own acknowledgement
        // after checked TERM reset before exercising graceful shutdown.
        let child_ready = Barrier::new(dir.path(), &format!("child-ready-{index}"));
        assert_eq!(script.matches("sleep 60 &").count(), 1);
        let parked_child = format!(
            // timing-guard: owned child parks until signalled; readiness and shutdown use explicit barriers
            "(trap - TERM && {arrive} && {{ {hold}; }} && printf ready >&2 && exec sleep 60) &",
            arrive = child_ready.sh_arrive(),
            hold = child_ready.sh_wait(),
        );
        let script = script.replace("sleep 60 &", &parked_child);
        // Preserve the parent's marker after it has assigned sleep_pid.
        let script = script
            .replace("wait $!", "printf ready; wait $!")
            .replace(
                "wait \"$sleep_pid\"\n",
                "printf ready; wait \"$sleep_pid\"\n",
            )
            .replace(
                "if wait \"$sleep_pid\";",
                "printf ready; if wait \"$sleep_pid\";",
            );
        let (mut reader, writer) = std::os::unix::net::UnixStream::pair().unwrap();
        reader
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let (mut child_reader, child_writer) = std::os::unix::net::UnixStream::pair().unwrap();
        child_reader
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg(script)
            .env(FAKE_DAEMON_LOG, &log)
            .stdin(Stdio::null())
            .stdout(Stdio::from(OwnedFd::from(writer)))
            .stderr(Stdio::from(OwnedFd::from(child_writer)));
        let mut child = spawn_guarded(&mut command);
        drop(command);
        // Hold the child before acknowledgement to prove the parent's marker
        // alone is insufficient. Release even if a held-phase assertion fails.
        let held = panic::catch_unwind(AssertUnwindSafe(|| {
            let mut ready = [0; 5];
            reader.read_exact(&mut ready).unwrap();
            assert_eq!(&ready, b"ready");
            wait_until(
                "child reached readiness hold",
                Duration::from_secs(3),
                || child_ready.entered(),
            );
            child_reader.set_nonblocking(true).unwrap();
            let error = child_reader.read(&mut [0; 1]).unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
            child_reader.set_nonblocking(false).unwrap();
        }));
        child_ready.release();
        if let Err(payload) = held {
            panic::resume_unwind(payload);
        }
        let mut ready = [0; 5];
        child_reader.read_exact(&mut ready).unwrap();
        assert_eq!(&ready, b"ready");
        child.signal(Signal::SIGTERM).unwrap();
        assert_eq!(
            wait_exit(&mut child, Duration::from_secs(3)).code(),
            Some(0)
        );
        let mut remaining = Vec::new();
        reader.read_to_end(&mut remaining).unwrap_or_else(|error| {
            panic!("script {index} left its child holding stdout: {error}")
        });
        assert!(remaining.is_empty(), "unexpected script {index} output");
    }
}

fn read_sitter_pid(path: &Path) -> Option<Pid> {
    intentd_sitter::supervisor::read_live_pid_for(path, &dunce::canonicalize(SITTER_BIN).unwrap())
}

/// Sitter command wired to a temp data dir, a manifest base URL, and the
/// fake-daemon log path; stderr goes to `<data_dir>/sitter-stderr.log`.
fn sitter_command(data_dir: &Path, base_url: &str) -> Command {
    let mut cmd = Command::new(SITTER_BIN);
    cmd.env(DATA_DIR_ENV, data_dir)
        .env(MANIFEST_BASE_URL_ENV, base_url)
        .env(FAKE_DAEMON_LOG, daemon_log_path(data_dir))
        .stdout(Stdio::null())
        .stderr(Stdio::from(
            fs::File::create(stderr_path(data_dir)).unwrap(),
        ));
    cmd
}

/// Spawn the sitter as a [`GuardedChild`]: the leader of its own process
/// group, torn down with that whole group (the sitter and its fake daemon)
/// if dropped while still running — e.g. by a test that parks its daemon on
/// a [`Barrier`] and panics before releasing it.
fn spawn_guarded(cmd: &mut Command) -> GuardedChild {
    GuardedChild::spawn(cmd).unwrap()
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

/// Whether an orphaned fake daemon `pid` is gone for good. Like [`alive`]
/// but a zombie counts as gone: once a test in this binary has made the test
/// process a child subreaper (plain `cargo test` runs every test in one
/// process), a killed orphan is re-parented to it and stays a zombie nobody
/// else reaps — so reap it here if it is ours.
#[track_caller]
fn gone(pid: u32) -> bool {
    use nix::sys::wait::{waitpid, WaitPidFlag, WaitStatus};
    match waitpid(Pid::from_raw(pid.cast_signed()), Some(WaitPidFlag::WNOHANG)) {
        Ok(WaitStatus::StillAlive) => false,
        Ok(_) => true,
        Err(Errno::ECHILD) => !alive(pid),
        Err(e) => panic!("waitpid({pid}): {e}"),
    }
}

fn daemon_log_path(data_dir: &Path) -> std::path::PathBuf {
    data_dir.join("fake-daemon.log")
}

fn stderr_path(data_dir: &Path) -> std::path::PathBuf {
    data_dir.join("sitter-stderr.log")
}

fn read_or_empty(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

/// Poll `cond` up to `timeout` stretched by `INTENTD_TEST_TIMEOUT_MULTIPLIER`
/// — a hang guard; panic with `what` when it never holds. A window that must
/// stay under a fixed production timer uses [`wait_until_within`] instead.
fn wait_until(what: &str, timeout: Duration, cond: impl FnMut() -> bool) {
    wait_until_within(what, intentd_test_support::test_timeout(timeout), cond);
}

/// Poll `cond` for exactly `window`, never stretched: for a timing proof
/// that must stay under a fixed production timer (a 30s crash backoff, the
/// 30s manifest timeout). Mark each call site
/// `// fixed-deadline: allow — stays under <timer>`.
#[track_caller]
fn wait_until_within(what: &str, window: Duration, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + window;
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        // timing-guard: poll interval
        thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out after {window:?} waiting for {what}");
}

/// Wait for the sitter to exit within `timeout` stretched by
/// `INTENTD_TEST_TIMEOUT_MULTIPLIER` — a hang guard — force-killing it on
/// timeout so a broken build never wedges the test run. A window that must
/// stay under a fixed production timer uses [`wait_exit_within`] instead.
///
/// The force-kill takes the sitter's whole process group down
/// ([`GuardedChild::kill_tree`]): killing and reaping only the sitter left
/// its fake daemon — often parked on a [`Barrier`] in a signal trap that
/// defers SIGTERM — running forever once the test's tempdir was gone.
fn wait_exit(child: &mut GuardedChild, timeout: Duration) -> ExitStatus {
    wait_exit_within(child, intentd_test_support::test_timeout(timeout))
}

/// [`wait_exit`] for exactly `window`, never stretched; see
/// [`wait_until_within`].
#[track_caller]
fn wait_exit_within(child: &mut GuardedChild, window: Duration) -> ExitStatus {
    let deadline = Instant::now() + window;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        // timing-guard: poll interval
        thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill_tree();
    panic!("sitter did not exit within {window:?}");
}

/// A serving sitter whose fake daemon ignores SIGTERM (it only logs it) and
/// never exits — the shape of every leaked fake. The sitter has been told to
/// stop and is sitting out its hour-long kill timeout. Returns the sitter and
/// the daemon's pid.
fn sitter_with_a_daemon_that_ignores_term(dir: &Path) -> (GuardedChild, u32) {
    let paths = SitterPaths::from_data_dir(dir);
    preinstall(
        &paths,
        "0.1.0",
        &format!(
            "#!/bin/sh\n\
             trap 'echo term >> \"${FAKE_DAEMON_LOG}\"' TERM\n\
             echo \"pid $$\" >> \"${FAKE_DAEMON_LOG}\"\n\
             # // timing-guard: the fake outlives SIGTERM until killed or its data dir is gone\n\
             while [ -d \"${DATA_DIR_ENV}\" ]; do sleep 0.05; done\n"
        ),
    );
    let mut sitter = spawn_guarded(
        sitter_command(dir, &dead_url())
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "3600000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir);
    wait_until("the daemon to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("pid ")
    });
    let daemon: u32 = read_or_empty(&log_path)
        .lines()
        .find_map(|line| line.strip_prefix("pid "))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    send_signal(&sitter, "TERM");
    wait_until(
        "the daemon to ignore the forwarded SIGTERM",
        Duration::from_secs(15),
        || read_or_empty(&log_path).contains("term"),
    );
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter waits on its daemon"
    );
    (sitter, daemon)
}

/// Regression for the leaked fake daemons: when `wait_exit` gave up on a
/// sitter it killed and reaped only the sitter, orphaning a daemon that
/// ignores `SIGTERM` under `systemd --user` forever. It must take the daemon
/// down with the sitter.
#[test]
fn wait_exit_giving_up_kills_the_fake_daemon_too() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let (mut sitter, daemon) = sitter_with_a_daemon_that_ignores_term(dir.path());

    let gave_up = panic::catch_unwind(AssertUnwindSafe(|| {
        // fixed-deadline: allow — stays under the sitter's hour-long KILL_TIMEOUT_ENV
        wait_exit_within(&mut sitter, Duration::from_millis(500))
    }));
    let survived = panic::catch_unwind(|| {
        wait_until("the daemon to be gone", Duration::from_secs(5), || {
            gone(daemon)
        });
    });
    if survived.is_err() {
        // Never leak the fake this test exists to catch.
        let _ = kill(
            Pid::from_raw(daemon.cast_signed()),
            nix::sys::signal::Signal::SIGKILL,
        );
    }
    assert!(
        gave_up.is_err(),
        "the sitter cannot exit inside its kill timeout"
    );
    assert!(
        survived.is_ok(),
        "wait_exit left the fake daemon {daemon} running"
    );
}

/// intent-hq/intent#11804: when the daemon does not stop within the kill
/// timeout, the force-kill must also take down the daemon's children that
/// share its process group (the tailcat tunnel sidecar), not only the daemon.
#[test]
fn force_kill_stops_the_daemons_process_group_children() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(
        &paths,
        "0.1.0",
        &format!(
            "#!/bin/sh\n\
             trap 'echo term >> \"${FAKE_DAEMON_LOG}\"' TERM\n\
             # // timing-guard: the sidecar outlives SIGTERM until killed or its data dir is gone\n\
             (trap '' TERM; while [ -d \"${DATA_DIR_ENV}\" ]; do sleep 0.05; done) &\n\
             echo \"sidecar $!\" >> \"${FAKE_DAEMON_LOG}\"\n\
             # // timing-guard: the fake outlives SIGTERM until killed or its data dir is gone\n\
             while [ -d \"${DATA_DIR_ENV}\" ]; do sleep 0.05; done\n"
        ),
    );
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &dead_url())
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "300")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until(
        "the daemon to start its sidecar",
        Duration::from_secs(15),
        || read_or_empty(&log_path).contains("sidecar "),
    );
    let sidecar: u32 = read_or_empty(&log_path)
        .lines()
        .find_map(|line| line.strip_prefix("sidecar "))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    send_signal(&sitter, "TERM");
    wait_exit(&mut sitter, Duration::from_secs(15));
    let survived = panic::catch_unwind(|| {
        wait_until("the sidecar to be gone", Duration::from_secs(5), || {
            gone(sidecar)
        });
    });
    if survived.is_err() {
        let _ = kill(
            Pid::from_raw(sidecar.cast_signed()),
            nix::sys::signal::Signal::SIGKILL,
        );
    }
    assert!(
        read_or_empty(&stderr_path(dir.path())).contains("; killing"),
        "the sitter force-killed the daemon"
    );
    assert!(
        survived.is_ok(),
        "the force-kill left the daemon's sidecar {sidecar} running"
    );
}

/// Runs only as a child of `wait_helpers_stretch_with_the_timeout_multiplier`,
/// which sets `INTENTD_TEST_TIMEOUT_MULTIPLIER` to its cap: every helper gets
/// a budget half as long as the event it waits for, so the stretching
/// helpers must succeed and the fixed-window `_within` helpers must time out.
#[test]
#[ignore = "run by wait_helpers_stretch_with_the_timeout_multiplier at the maximum multiplier"]
fn wait_helpers_scale_probe() {
    // uncapped-budget: allow — reads the multiplier to skip outside the probe run, not a budget
    if intentd_test_support::test_timeout_multiplier() < 4.0 {
        eprintln!("skipped: run through wait_helpers_stretch_with_the_timeout_multiplier");
        return;
    }
    let base = Duration::from_millis(200);
    let sleep_twice_base = || {
        spawn_guarded(
            Command::new("sh")
                // timing-guard: child exits after twice the base budget
                .args(["-c", "sleep 0.4"]),
        )
    };

    let started = Instant::now();
    wait_until("the probe condition", base, || {
        started.elapsed() >= base * 2
    });
    assert!(wait_exit(&mut sleep_twice_base(), base).success());

    let started = Instant::now();
    let fixed = panic::catch_unwind(AssertUnwindSafe(|| {
        wait_until_within("the fixed window", base, || started.elapsed() >= base * 2);
    }));
    assert!(fixed.is_err(), "wait_until_within must not stretch");
    let fixed = panic::catch_unwind(AssertUnwindSafe(|| {
        wait_exit_within(&mut sleep_twice_base(), base);
    }));
    assert!(fixed.is_err(), "wait_exit_within must not stretch");
}

/// Regression for intent-hq/intent#7704: `wait_until` / `wait_exit` take
/// their budget as a parameter, which the fixed-deadline lint cannot see, and
/// a raw 5s "owner indexing" wait timed out under coverage CI's 3x
/// multiplier. Re-run the probe in a child test process with the multiplier
/// at its cap: the hang-guard helpers must stretch, and the `_within` timing
/// proofs must not.
#[test]
fn wait_helpers_stretch_with_the_timeout_multiplier() {
    let dir = tempfile::tempdir().unwrap();
    let out_path = dir.path().join("probe.out");
    let out = fs::File::create(&out_path).unwrap();
    let mut probe = spawn_guarded(
        Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "wait_helpers_scale_probe"])
            .args(["--format", "pretty", "--test-threads", "1"])
            .env(
                intentd_test_support::TIMEOUT_MULTIPLIER_ENV,
                intentd_test_support::MAX_TIMEOUT_MULTIPLIER.to_string(),
            )
            .stdout(out.try_clone().unwrap())
            .stderr(out),
    );
    let status = probe
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(30)))
        .unwrap();
    let output = read_or_empty(&out_path);
    assert!(
        status.is_some_and(|status| status.success())
            && output.contains("test wait_helpers_scale_probe ... ok"),
        "probe failed ({status:?}):\n{output}"
    );
}

#[track_caller]
fn send_signal(child: &Child, signal: &str) {
    let status = Command::new("kill")
        .arg(format!("-{signal}"))
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(status.success(), "kill -{signal} failed");
}

const MANIFEST_PATH: &str = "/channel-stable/stable.json";
const BETA_MANIFEST_PATH: &str = "/channel-beta/beta.json";
const ALPHA_MANIFEST_PATH: &str = "/channel-alpha/alpha.json";

#[test]
fn forwards_args_verbatim_and_sitter_stop_exits_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &args_dump_then_stop_sitter_script());
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(routes);

    // No timing overrides: the persisted schedule must use the real stable
    // tick window (the fake daemon stops the sitter long before).
    let mut sitter = spawn_guarded(sitter_command(dir.path(), &base_url).args([
        "serve",
        "--sitter-channel=stable",
        "--resume-all",
        "--weird-flag=x y",
        "-v",
        "positional arg",
    ]));
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(status.code(), Some(0), "a stopped sitter exits cleanly");

    // All args verbatim and in order; --sitter-* stripped; nothing injected.
    assert_eq!(
        read_or_empty(&daemon_log_path(dir.path())),
        "serve\n--resume-all\n--weird-flag=x y\n-v\npositional arg\n"
    );

    // `serve` performs the startup update check.
    assert_eq!(
        requests.lock().unwrap().as_slice(),
        [MANIFEST_PATH.to_string()],
        "serve must fetch the channel manifest exactly once at startup"
    );

    let state = state::load(&paths.state_path);
    let last = state.last_check_at.expect("last_check_at persisted");
    let next = state.next_check_at.expect("next_check_at persisted");
    let delta_secs = (next - last).whole_seconds();
    assert!(
        (50 * 60..70 * 60).contains(&delta_secs),
        "stable tick jitter out of [50m,70m): {delta_secs}s"
    );
}

#[test]
fn no_network_startup_falls_back_to_installed_version() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &args_dump_then_stop_sitter_script());

    let mut sitter =
        spawn_guarded(sitter_command(dir.path(), &dead_url()).args(["serve", "--resume-all"]));
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(status.code(), Some(0));

    assert_eq!(
        read_or_empty(&daemon_log_path(dir.path())),
        "serve\n--resume-all\n"
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(stderr.contains("update check failed"), "stderr: {stderr}");
    assert!(
        stderr.contains("falling back to installed intentd 0.1.0"),
        "stderr: {stderr}"
    );
}

#[test]
fn no_network_and_nothing_installed_exits_nonzero() {
    let dir = tempfile::tempdir().unwrap();

    let mut sitter = spawn_guarded(sitter_command(dir.path(), &dead_url()).arg("serve"));
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(status.code(), Some(1), "expected a non-zero fail-fast exit");

    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(stderr.contains("update check failed"), "stderr: {stderr}");
    assert!(
        stderr.contains("no intentd daemon is installed for channel stable"),
        "stderr: {stderr}"
    );
    assert!(
        !daemon_log_path(dir.path()).exists(),
        "no daemon must have run"
    );
}

#[test]
fn update_mid_run_swaps_binary_and_preserves_args() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        BETA_MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHANNEL_ENV, "beta")
            .env(CHECK_MIN_ENV, "300")
            .env(CHECK_MAX_ENV, "301")
            .env(KILL_TIMEOUT_ENV, "5000")
            .args(["serve", "--resume-all", "--extra=flag"]),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    // Publish 0.2.0; the next periodic check installs it and restarts.
    let archive = make_tar_xz(long_running_script("0.2.0").as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            BETA_MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }
    wait_until("daemon 0.2.0 to start", Duration::from_secs(20), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    // Each version ran exactly once, with identical forwarded args.
    let expected_args = "serve --resume-all --extra=flag";
    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            format!("start 0.1.0 :: {expected_args}"),
            format!("start 0.2.0 :: {expected_args}"),
        ]
    );
    assert!(paths.daemon_binary("0.2.0").exists());
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.2.0")
    );
}

/// A mid-run periodic-check update respawns a different version than the
/// one that just ran: that respawn (and only it) must carry
/// `INTENTD_UPDATE_RESTART=1`; the first spawn must not.
#[test]
fn update_mid_run_respawn_sets_update_restart_env() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_env_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        BETA_MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHANNEL_ENV, "beta")
            .env_remove(UPDATE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "300")
            .env(CHECK_MAX_ENV, "301")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    // Publish 0.2.0; the next periodic check installs it and restarts.
    let archive = make_tar_xz(long_running_env_script("0.2.0").as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            BETA_MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }
    wait_until("daemon 0.2.0 to start", Duration::from_secs(20), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 update_restart=unset".to_string(),
            "start 0.2.0 update_restart=1".to_string(),
        ],
        "only the update-triggered respawn may carry the env var"
    );
}

/// A SIGHUP restart that re-resolves to the same version (plain
/// `intentd restart`, no update) must not mark the respawn as
/// update-triggered.
#[test]
fn sighup_same_version_respawn_does_not_set_update_restart_env() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_env_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    // Hour-long check interval: only the SIGHUP may restart the child.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(UPDATE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    send_signal(&sitter, "HUP");
    wait_until("daemon 0.1.0 to restart", Duration::from_secs(15), || {
        read_or_empty(&log_path).lines().count() >= 2
    });

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 update_restart=unset".to_string(),
            "start 0.1.0 update_restart=unset".to_string(),
        ],
        "a same-version SIGHUP respawn must not carry the env var"
    );
}

/// A sitter launched with the update-restart marker already in its own
/// environment (e.g. respawned by a wrapper that set it) must not leak it
/// to children: first spawns and same-version respawns clear it rather
/// than inherit it.
#[test]
fn inherited_update_restart_env_is_cleared_on_plain_spawns() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_env_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    // Hour-long check interval: only the SIGHUP may restart the child.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(UPDATE_RESTART_ENV, "1")
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    send_signal(&sitter, "HUP");
    wait_until("daemon 0.1.0 to restart", Duration::from_secs(15), || {
        read_or_empty(&log_path).lines().count() >= 2
    });

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 update_restart=unset".to_string(),
            "start 0.1.0 update_restart=unset".to_string(),
        ],
        "plain spawns must clear an inherited marker, not pass it through"
    );
}

/// Crash respawns of the same version are plain restarts: none of them
/// may carry the update-restart marker.
#[test]
fn crash_respawn_does_not_set_update_restart_env() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &crash_env_script(7));
    // "Already current" on every failed-start re-check: the loop keeps
    // respawning the same crashing 0.1.0.
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(UPDATE_RESTART_ENV)
            .env(BACKOFF_INITIAL_ENV, "50")
            .env(BACKOFF_CAP_ENV, "100")
            .env(GIVE_UP_AFTER_ENV, "10000")
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("two crash respawns", Duration::from_secs(15), || {
        read_or_empty(&log_path).lines().count() >= 3
    });

    send_signal(&sitter, "TERM");
    wait_exit(&mut sitter, Duration::from_secs(10));

    let contents = read_or_empty(&log_path);
    let lines: Vec<&str> = contents.lines().collect();
    assert!(lines.len() >= 3, "expected at least 3 runs: {lines:?}");
    for line in &lines {
        assert_eq!(
            *line, "run update_restart=unset",
            "crash respawns must not carry the env var: {lines:?}"
        );
    }
}

/// The CLI update path: an update installed out-of-band (new version in
/// `state.json`) followed by SIGHUP respawns a different version than the
/// one that just ran, so that respawn must carry the update-restart
/// marker.
#[test]
fn sighup_respawn_with_version_change_sets_update_restart_env() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_env_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    // Hour-long check interval: only the SIGHUP may restart the child.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(UPDATE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    // Simulate `intentd update`: install 0.2.0 and point state.json at it
    // while the sitter keeps running, then SIGHUP.
    preinstall(&paths, "0.2.0", &long_running_env_script("0.2.0"));
    send_signal(&sitter, "HUP");
    wait_until("daemon 0.2.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 update_restart=unset".to_string(),
            "start 0.2.0 update_restart=1".to_string(),
        ],
        "a SIGHUP respawn onto a new version must carry the env var"
    );
}

#[test]
fn config_channel_switch_applies_at_next_periodic_check() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(Arc::clone(&routes));

    // No --sitter-channel flag and no INTENTD_CHANNEL env: the channel comes
    // from config.toml / the stable default, so the supervisor re-resolves
    // it before each periodic check.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(CHANNEL_ENV)
            .env(CHECK_MIN_ENV, "300")
            .env(CHECK_MAX_ENV, "301")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    // Publish 0.2.0 on the beta channel only, then pin channel=beta in
    // config.toml mid-run (what `intentd sitter channel beta` writes).
    let archive = make_tar_xz(long_running_script("0.2.0").as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            BETA_MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }
    fs::write(&paths.config_path, "channel = \"beta\"\n").unwrap();
    wait_until("daemon 0.2.0 to start", Duration::from_secs(20), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let requests = requests.lock().unwrap();
    assert_eq!(
        requests.first().map(String::as_str),
        Some(MANIFEST_PATH),
        "startup check must use the stable default: {requests:?}"
    );
    assert!(
        requests.iter().any(|p| p == BETA_MANIFEST_PATH),
        "the check after the config switch must fetch beta.json: {requests:?}"
    );
    let state = state::load(&paths.state_path);
    assert_eq!(state.current_version.as_deref(), Some("0.2.0"));
    assert_eq!(state.channel, Channel::Beta);
    assert!(paths.daemon_binary("0.2.0").exists());
}

#[test]
fn flag_pinned_channel_ignores_config_switch_mid_run() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_script("0.1.0"));
    // Pinned to beta (whose periodic checks keep running all day). A fully
    // installable stable 0.2.0 is on offer; the flag-pinned sitter must
    // never even fetch its manifest.
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        BETA_MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(Arc::clone(&routes));
    let archive = make_tar_xz(long_running_script("0.2.0").as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHECK_MIN_ENV, "100")
            .env(CHECK_MAX_ENV, "101")
            .env(KILL_TIMEOUT_ENV, "5000")
            .args(["serve", "--sitter-channel=beta"]),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    // Write the config pin mid-run, then let several more checks elapse.
    fs::write(&paths.config_path, "channel = \"stable\"\n").unwrap();
    let checks_at_switch = requests.lock().unwrap().len();
    wait_until(
        "several more periodic checks",
        Duration::from_secs(15),
        || requests.lock().unwrap().len() >= checks_at_switch + 3,
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let requests = requests.lock().unwrap();
    assert!(
        requests.iter().all(|p| p == BETA_MANIFEST_PATH),
        "flag-pinned sitter must never fetch stable.json: {requests:?}"
    );
    let starts = read_or_empty(&log_path)
        .lines()
        .filter(|line| line.starts_with("start "))
        .count();
    assert_eq!(starts, 1, "pinned sitter must not install/restart");
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.1.0")
    );
}

#[test]
fn crash_respawn_backs_off_exponentially() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &crash_script(7));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &dead_url())
            .env(BACKOFF_INITIAL_ENV, "50")
            .env(BACKOFF_CAP_ENV, "400")
            .env(BACKOFF_RESET_ENV, "60000")
            // This test measures the backoff curve, not the give-up threshold:
            // raise the threshold out of reach so the loop runs for the whole
            // window (`permanent_startup_failure_gives_up_and_exits_zero` owns
            // the give-up behaviour).
            .env(GIVE_UP_AFTER_ENV, "10000")
            .arg("serve"),
    );
    // timing-guard: measurement window
    thread::sleep(Duration::from_secs(5));
    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_ne!(
        status.code(),
        Some(0),
        "crash-looping sitter must not exit 0"
    );

    // Doubling from 50ms, capped at 400ms (spawns at ~0/50/150/350/750/1150/
    // 1550/1950/2350ms, then every ~400ms), gives ~15 runs in 5s; a constant
    // 50ms delay would give ~100. Bound both sides to keep proving "backoff,
    // not a constant-delay flood" while leaving the floor low. The window is
    // deliberately generous (widened 2.4s -> 5s): `SERVE_LOOP_SERIAL` is inert
    // under nextest (each test is its own process), so the backed-off child
    // races the whole oversubscribed suite and can be starved to zero spawns
    // through the first several seconds — the longer window lets it accumulate
    // a safe margin of runs once that transient load clears.
    let runs = read_or_empty(&daemon_log_path(dir.path()))
        .lines()
        .filter(|line| *line == "run")
        .count();
    assert!(
        (3..=30).contains(&runs),
        "expected backed-off respawns, got {runs} runs"
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr.contains("exited unexpectedly (exit code 7)"),
        "stderr: {stderr}"
    );
    assert!(stderr.contains("respawning intentd in"), "stderr: {stderr}");
}

/// The bug this guards: a daemon that can never start (e.g. its data dir was
/// written by a newer intentd) used to be respawned forever, so the service
/// burned CPU and the user saw nothing but a timeout. After
/// `give_up_after_failures` failed starts the sitter must stop — with exit
/// **0**, because launchd (`KeepAlive`/`SuccessfulExit: false`) and systemd
/// (`Restart=on-failure`) both relaunch a non-zero exit.
#[test]
fn permanent_startup_failure_gives_up_and_exits_zero() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &crash_script(9));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &dead_url())
            .env(BACKOFF_INITIAL_ENV, "50")
            .env(BACKOFF_CAP_ENV, "100")
            // No start can ever reach this uptime, so nothing resets the count.
            .env(BACKOFF_RESET_ENV, "60000")
            .env(GIVE_UP_AFTER_ENV, "4")
            .arg("serve"),
    );

    // Nothing signals the sitter: it must exit on its own.
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(
        status.code(),
        Some(0),
        "giving up must exit 0 or the service manager relaunches the crash loop"
    );

    let runs = read_or_empty(&daemon_log_path(dir.path()))
        .lines()
        .filter(|line| *line == "run")
        .count();
    assert_eq!(runs, 4, "must stop at the give-up threshold, not before it");

    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr.contains("intentd 0.1.0 exited unexpectedly (exit code 9)"),
        "the daemon's actual failure must be logged: {stderr}"
    );
    assert!(
        stderr.contains("failed 4 times in a row")
            && stderr.contains("giving up instead of respawning it forever"),
        "stderr: {stderr}"
    );
}

/// The other half of the contract: a daemon that keeps serving for a while
/// before dying is transiently, not permanently, broken — every start that
/// outlives `backoff_reset_after` clears the counter, so it is respawned
/// forever exactly as before.
#[test]
fn crashes_after_a_healthy_run_never_trip_the_give_up() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    // Up for ~500ms (well past the 200ms reset window), then exit 1.
    preinstall(&paths, "0.1.0", &long_lived_crash_script("0.5", 1));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &dead_url())
            .env(BACKOFF_INITIAL_ENV, "50")
            .env(BACKOFF_CAP_ENV, "100")
            .env(BACKOFF_RESET_ENV, "200")
            .env(GIVE_UP_AFTER_ENV, "4")
            .arg("serve"),
    );

    // Six runs is past the threshold of 4: without the reset the sitter
    // would already have given up and this would time out.
    wait_until(
        "six respawns of the long-lived daemon",
        Duration::from_secs(30),
        || {
            read_or_empty(&daemon_log_path(dir.path()))
                .lines()
                .filter(|line| *line == "run")
                .count()
                >= 6
        },
    );
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must still be supervising a daemon that keeps recovering"
    );

    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        !stderr.contains("giving up"),
        "a recovering daemon must never trigger give-up: {stderr}"
    );

    send_signal(&sitter, "TERM");
    wait_exit(&mut sitter, Duration::from_secs(10));
}

/// The log lines `scripts/install.sh` and `scripts/install.ps1` grep for in
/// their post-timeout diagnosis: the give-up banner plus the failure
/// phrasings the serve loop emits. This is a prose contract, not a
/// machine-readable marker — the sitter binary and both install scripts ship
/// from the same `sitter-latest` release and the installer replaces the
/// sitter before (re)starting the service, so the emitter and the matchers
/// can never skew in version; these tests are what keeps the sides in
/// lockstep. Rewording a sitter line (or a script pattern) without updating
/// the other side fails here instead of silently degrading the installers
/// back to the misleading "may still be downloading" warning.
const INSTALL_LOG_CONTRACT: [&str; 4] = [
    "times in a row without ever staying up",
    "exited unexpectedly",
    "failed to spawn",
    "failed waiting on intentd",
];

/// Both install scripts and the supervisor source must carry every contract
/// substring. Substring presence in `supervisor.rs` is the only pin for the
/// "failed waiting on intentd" arm, which no test can trigger (it needs
/// `child.wait()` itself to fail); the other three are additionally proven
/// emitted, verbatim, by the two behavioral tests below.
#[test]
fn install_log_contract_scripts_and_supervisor_match() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let sources = [
        (root.join("src/supervisor.rs"), "//"),
        (root.join("../../scripts/install.sh"), "#"),
        (root.join("../../scripts/install.ps1"), "#"),
    ];
    for (path, comment_prefix) in &sources {
        let content =
            fs::read_to_string(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        // Comment lines also quote the contract substrings (the lockstep
        // pointers in supervisor.rs and both scripts), so scan only code
        // lines: rewording a real emission or grep pattern must fail here
        // even while a comment still carries the old text.
        let code = content
            .lines()
            .filter(|line| !line.trim_start().starts_with(comment_prefix))
            .collect::<Vec<_>>()
            .join("\n");
        for needle in INSTALL_LOG_CONTRACT {
            assert!(
                code.contains(needle),
                "{} lost the install log-contract substring {needle:?} from its \
                 code (comment lines are ignored); sitter lines and \
                 install-script patterns must change in lockstep",
                path.display()
            );
        }
    }
}

/// A permanently-crashing daemon must produce the "exited unexpectedly"
/// respawn line and the give-up banner carrying the contract substrings
/// verbatim — this is what pins the actually-emitted text, not just the
/// source.
#[test]
fn install_log_contract_crash_loop_lines_are_emitted_verbatim() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &crash_script(3));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &dead_url())
            .env(BACKOFF_INITIAL_ENV, "50")
            .env(BACKOFF_CAP_ENV, "100")
            .env(BACKOFF_RESET_ENV, "60000")
            .env(GIVE_UP_AFTER_ENV, "2")
            .arg("serve"),
    );
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(status.code(), Some(0));

    let stderr = read_or_empty(&stderr_path(dir.path()));
    for needle in [
        "exited unexpectedly",
        "times in a row without ever staying up",
    ] {
        assert!(
            stderr.contains(needle),
            "install.sh/install.ps1 grep for {needle:?}, which the sitter no \
             longer emits — update both scripts and INSTALL_LOG_CONTRACT in \
             lockstep; stderr: {stderr}"
        );
    }
}

/// Same pin for the spawn-failure arm: a binary that exists but cannot be
/// executed must produce the "failed to spawn" line verbatim.
#[test]
fn install_log_contract_spawn_failure_line_is_emitted_verbatim() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    // Preinstall, then strip the exec bit: the binary exists (so nothing
    // tries to download a replacement) but cannot be spawned.
    preinstall(&paths, "0.1.0", &crash_script(3));
    {
        use std::os::unix::fs::PermissionsExt;
        let bin = paths.daemon_binary("0.1.0");
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o644)).unwrap();
    }

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &dead_url())
            .env(BACKOFF_INITIAL_ENV, "50")
            .env(BACKOFF_CAP_ENV, "100")
            .env(BACKOFF_RESET_ENV, "60000")
            .env(GIVE_UP_AFTER_ENV, "1")
            .arg("serve"),
    );
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(status.code(), Some(0));

    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr.contains("failed to spawn"),
        "install.sh/install.ps1 grep for \"failed to spawn\", which the sitter \
         no longer emits — update both scripts and INSTALL_LOG_CONTRACT in \
         lockstep; stderr: {stderr}"
    );
}

/// The crash-loop self-heal (intent-hq/monorepo#3191): a daemon stuck in a
/// crash loop must force off-schedule channel re-checks so a fixed build
/// published on the channel is installed and respawned — without waiting
/// out the periodic schedule (12–24h in production, disabled here) and
/// without any give-up in play. Before the fix the sitter only re-ran the
/// startup check's version forever, so this test wedges until timeout.
/// Uses the env-recording scripts to also cover the third update path's
/// marker behavior: a fix adopted during failed-start backoff
/// (`FailedStartCheck::Respawn`) differs from the version that last ran,
/// so that respawn (and only it) must carry the update-restart marker.
#[test]
fn crash_loop_self_heals_when_the_channel_publishes_a_fix() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &crash_env_script(7));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(Arc::clone(&routes));

    // Periodic checks disabled (hour-long interval) and give-up out of
    // reach: only the failed-start re-check can find the fix.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(UPDATE_RESTART_ENV)
            .env(BACKOFF_INITIAL_ENV, "50")
            .env(BACKOFF_CAP_ENV, "200")
            .env(BACKOFF_RESET_ENV, "60000")
            .env(GIVE_UP_AFTER_ENV, "10000")
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());

    // Wait for the startup check plus at least one failed-start re-check
    // against the still-broken manifest, so the fix below is definitely
    // found by a re-check and not by the startup check.
    wait_until(
        "a failed-start re-check against the 0.1.0 manifest",
        Duration::from_secs(15),
        || read_or_empty(&log_path).contains("run") && requests.lock().unwrap().len() >= 2,
    );

    // Publish fixed 0.2.0; the crash loop's next re-check must install it.
    let archive = make_tar_xz(long_running_env_script("0.2.0").as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }
    wait_until("daemon 0.2.0 to start", Duration::from_secs(20), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must still be supervising after self-healing"
    );
    // Per-cause marker matrix: the crash respawns of broken 0.1.0 are plain
    // restarts (unmarked), while the fix adopted by a failed-start re-check
    // respawns a different version than the one that last ran — that spawn
    // (and only it) must carry the update-restart marker.
    let contents = read_or_empty(&log_path);
    let lines: Vec<&str> = contents.lines().collect();
    assert!(
        lines
            .iter()
            .filter(|l| l.starts_with("run"))
            .all(|l| *l == "run update_restart=unset"),
        "crash respawns must not carry the env var: {lines:?}"
    );
    assert_eq!(
        lines.last(),
        Some(&"start 0.2.0 update_restart=1"),
        "the adopted-fix respawn must carry the env var: {lines:?}"
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.2.0")
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        !stderr.contains("giving up"),
        "self-heal must not go through give-up: {stderr}"
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));
}

/// The give-up half of #3191: when the failure count reaches the give-up
/// threshold, the final failure's re-check runs first — a fix published on
/// the channel is installed and respawned instead of the sitter wedging
/// itself with a give-up exit. Before the fix the sitter gave up here.
#[test]
fn fix_published_at_the_give_up_threshold_heals_instead_of_giving_up() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &crash_script(9));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(Arc::clone(&routes));

    // The 1s backoff after the first crash is the window in which the test
    // publishes the fix, so the second (= threshold) failure's re-check
    // deterministically sees 0.2.0.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(BACKOFF_INITIAL_ENV, "1000")
            .env(BACKOFF_CAP_ENV, "2000")
            .env(BACKOFF_RESET_ENV, "60000")
            .env(GIVE_UP_AFTER_ENV, "2")
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());

    // Startup check + the first failure's re-check both saw 0.1.0: the fix
    // is published strictly between failure 1 and failure 2.
    wait_until(
        "the first failure's re-check against the 0.1.0 manifest",
        Duration::from_secs(15),
        || read_or_empty(&log_path).contains("run") && requests.lock().unwrap().len() >= 2,
    );
    let archive = make_tar_xz(long_running_script("0.2.0").as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }

    // Failure 2 hits the threshold, but its re-check finds and installs
    // 0.2.0: the sitter must respawn it, not give up.
    wait_until("daemon 0.2.0 to start", Duration::from_secs(20), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must survive: a published fix beats the give-up"
    );
    let runs = read_or_empty(&log_path)
        .lines()
        .filter(|line| *line == "run")
        .count();
    assert_eq!(runs, 2, "0.1.0 must have failed exactly twice");
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        !stderr.contains("giving up"),
        "a healed crash loop must never give up: {stderr}"
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));
}

/// Give-up still works when there is genuinely no fix: with a reachable
/// channel that keeps answering "0.1.0 is current", every failed start
/// re-checks (startup + one per failure) and the sitter still gives up at
/// the threshold with exit 0 — the re-checks must not reset the counter.
#[test]
fn give_up_still_fires_when_the_recheck_confirms_no_newer_version() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &crash_script(9));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(routes);

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(BACKOFF_INITIAL_ENV, "50")
            .env(BACKOFF_CAP_ENV, "100")
            .env(BACKOFF_RESET_ENV, "60000")
            .env(GIVE_UP_AFTER_ENV, "4")
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .arg("serve"),
    );
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(
        status.code(),
        Some(0),
        "an unfixable crash loop must still give up with exit 0"
    );

    let runs = read_or_empty(&daemon_log_path(dir.path()))
        .lines()
        .filter(|line| *line == "run")
        .count();
    assert_eq!(runs, 4, "must stop at the give-up threshold");
    // Startup check + one re-check per failed start: last_check_at keeps
    // moving while crash-looping, so the stall is diagnosable.
    assert_eq!(
        requests.lock().unwrap().len(),
        5,
        "expected the startup check plus one re-check per failure"
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr.contains("failed 4 times in a row")
            && stderr.contains("giving up instead of respawning it forever"),
        "stderr: {stderr}"
    );
    let state = state::load(&paths.state_path);
    assert!(
        state.last_check_at.is_some(),
        "re-checks must persist the check schedule"
    );
}

/// Same self-heal for the spawn-failure arm: a binary that exists but can
/// never be spawned must also trigger failed-start re-checks and pick up a
/// published fix.
#[test]
fn spawn_failure_loop_self_heals_when_the_channel_publishes_a_fix() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    // Preinstall, then strip the exec bit: the binary exists (so the
    // startup check stays AlreadyCurrent) but cannot be spawned.
    preinstall(&paths, "0.1.0", &crash_script(3));
    {
        use std::os::unix::fs::PermissionsExt;
        let bin = paths.daemon_binary("0.1.0");
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o644)).unwrap();
    }
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(Arc::clone(&routes));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(BACKOFF_INITIAL_ENV, "50")
            .env(BACKOFF_CAP_ENV, "200")
            .env(BACKOFF_RESET_ENV, "60000")
            .env(GIVE_UP_AFTER_ENV, "10000")
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let stderr = stderr_path(dir.path());
    wait_until(
        "a failed-spawn re-check against the 0.1.0 manifest",
        Duration::from_secs(15),
        || {
            read_or_empty(&stderr).contains("failed to spawn")
                && requests.lock().unwrap().len() >= 2
        },
    );

    let archive = make_tar_xz(long_running_script("0.2.0").as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.2.0 to start", Duration::from_secs(20), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must still be supervising after self-healing"
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.2.0")
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));
}

#[test]
fn sighup_during_crash_backoff_respawns_the_state_json_version() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    // 0.1.0 crash-loops; a 30s backoff (never elapsing within the test)
    // guarantees the SIGHUP below lands during the backoff sleep.
    preinstall(&paths, "0.1.0", &crash_script(7));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(CHANNEL_ENV)
            .env(BACKOFF_INITIAL_ENV, "30000")
            .env(BACKOFF_CAP_ENV, "30000")
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    let stderr = stderr_path(dir.path());
    wait_until(
        "the crashed daemon to enter backoff",
        Duration::from_secs(15),
        || {
            read_or_empty(&log_path).contains("run")
                && read_or_empty(&stderr).contains("respawning intentd in")
        },
    );

    // The recovery a crash-looping user reaches for: force-install a fixed
    // 0.2.0 (`sitter channel beta --redownload`), then `intentd restart`
    // (SIGHUP) while the sitter is still deep in its backoff sleep.
    let archive = make_tar_xz(long_running_script("0.2.0").as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            BETA_MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }
    let output = run_one_shot(
        dir.path(),
        &base_url,
        &["sitter", "channel", "beta", "--redownload"],
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.2.0")
    );

    send_signal(&sitter, "HUP");
    // Well under the 30s backoff: the SIGHUP must cut the sleep short AND
    // re-resolve the version from state.json, not respawn crashing 0.1.0.
    // fixed-deadline: allow — stays under the 30s BACKOFF_INITIAL_ENV crash backoff
    wait_until_within("daemon 0.2.0 to start", Duration::from_secs(10), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must survive the restart"
    );
    let runs = read_or_empty(&log_path)
        .lines()
        .filter(|line| *line == "run")
        .count();
    assert_eq!(runs, 1, "crashing 0.1.0 must not have been respawned");

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));
}

/// SIGUSR1 ("update now"): the on-demand check installs a newer published
/// version and restarts the daemon on it — an update-triggered respawn, so
/// it must carry the update-restart marker — without exiting the sitter.
#[test]
fn sigusr1_installs_newer_version_and_restarts_with_update_env() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_env_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    // Hour-long check interval: only the SIGUSR1 may check and restart.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(UPDATE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    // Publish 0.2.0, then `kill -USR1`: the sitter must check immediately,
    // install it, and restart the daemon on it.
    let archive = make_tar_xz(long_running_env_script("0.2.0").as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }
    send_signal(&sitter, "USR1");
    wait_until("daemon 0.2.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must survive the update restart"
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 update_restart=unset".to_string(),
            "start 0.2.0 update_restart=1".to_string(),
        ],
        "the SIGUSR1 update respawn must carry the env var"
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.2.0")
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr.contains("SIGUSR1 received; checking for updates now"),
        "stderr: {stderr}"
    );
}

/// SIGUSR1 when the channel has nothing newer: the check runs (one extra
/// manifest fetch) but the daemon is left untouched — no restart, no exit.
#[test]
fn sigusr1_when_already_current_leaves_daemon_running() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(routes);

    // Hour-long check interval: only the SIGUSR1 may trigger a check.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });
    let startup_requests = requests.lock().unwrap().len();

    let stderr = stderr_path(dir.path());
    send_signal(&sitter, "USR1");
    wait_until(
        "the SIGUSR1 check against the 0.1.0 manifest",
        Duration::from_secs(15),
        || {
            requests.lock().unwrap().len() > startup_requests
                && read_or_empty(&stderr).contains("intentd 0.1.0 is already current")
        },
    );
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "an already-current check must not exit the sitter"
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let starts = read_or_empty(&log_path)
        .lines()
        .filter(|line| line.starts_with("start "))
        .count();
    assert_eq!(starts, 1, "an already-current SIGUSR1 must not restart");
}

/// A SIGUSR1 check against a stalled update endpoint (accepts connections,
/// never responds) must not deafen the sitter: a SIGTERM arriving while that
/// check hangs shuts the sitter down promptly — the updater's own download
/// timeout is minutes long, so waiting the check out is not an option for
/// service management.
#[test]
fn sigterm_during_a_stalled_sigusr1_check_still_shuts_down() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, stall) = serve_stallable(routes);

    // Hour-long check interval: only the SIGUSR1 may trigger a check.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    // Stall the endpoint, then trigger the on-demand check; it hangs.
    stall.store(true, std::sync::atomic::Ordering::SeqCst);
    let stderr = stderr_path(dir.path());
    send_signal(&sitter, "USR1");
    wait_until(
        "the SIGUSR1 check to be in flight",
        Duration::from_secs(15),
        || read_or_empty(&stderr).contains("SIGUSR1 received; checking for updates now"),
    );

    // SIGTERM while the check hangs: the sitter must shut down promptly
    // (well under the stalled check's own timeout), forwarding the signal
    // to the daemon and exiting with its status as usual.
    send_signal(&sitter, "TERM");
    // fixed-deadline: allow — stays under the 30s updater::MANIFEST_TIMEOUT of the stalled check
    let status = wait_exit_within(&mut sitter, Duration::from_secs(10));
    assert_eq!(
        status.code(),
        Some(0),
        "SIGTERM during a stalled check must shut down promptly"
    );
}

/// A SIGUSR1 that lands during a crash-backoff sleep cuts the wait short:
/// the check runs immediately, installs the published fix, and respawns it
/// well before the backoff would have elapsed.
#[test]
fn sigusr1_during_crash_backoff_checks_and_respawns_the_fix() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    // 0.1.0 crash-loops; a 30s backoff (never elapsing within the test)
    // guarantees the SIGUSR1 below lands during the backoff sleep.
    preinstall(&paths, "0.1.0", &crash_script(7));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(BACKOFF_INITIAL_ENV, "30000")
            .env(BACKOFF_CAP_ENV, "30000")
            .env(GIVE_UP_AFTER_ENV, "10000")
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    let stderr = stderr_path(dir.path());
    wait_until(
        "the crashed daemon to enter backoff",
        Duration::from_secs(15),
        || {
            read_or_empty(&log_path).contains("run")
                && read_or_empty(&stderr).contains("respawning intentd in")
        },
    );

    // Publish the fixed 0.2.0, then `kill -USR1` while the sitter is still
    // deep in its 30s backoff sleep.
    let archive = make_tar_xz(long_running_script("0.2.0").as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }
    send_signal(&sitter, "USR1");
    // Well under the 30s backoff: the SIGUSR1 must cut the sleep short,
    // check, install 0.2.0, and respawn it.
    // fixed-deadline: allow — stays under the 30s BACKOFF_INITIAL_ENV crash backoff
    wait_until_within("daemon 0.2.0 to start", Duration::from_secs(10), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must survive the update restart"
    );
    let runs = read_or_empty(&log_path)
        .lines()
        .filter(|line| *line == "run")
        .count();
    assert_eq!(runs, 1, "crashing 0.1.0 must not have been respawned");
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.2.0")
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));
}

/// SIGUSR2 ("update when idle"): the on-demand check installs the newer
/// published version but hands it to the daemon as SIGUSR2 instead of a
/// SIGTERM; the daemon stays up until it exits with the restart-for-update
/// code, and only then does the sitter respawn — the new version, marked as
/// an update restart, immediately (no backoff). The child also sees the
/// handshake advertised via `INTENTD_SITTER_IDLE_RESTART=1`.
#[test]
fn sigusr2_stages_update_and_respawns_when_daemon_exits_for_restart() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    let release = Barrier::new(dir.path(), "release");
    preinstall(&paths, "0.1.0", &idle_restart_script("0.1.0", &release));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        BETA_MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    // Hour-long check interval: only the SIGUSR2 may check. A 30s backoff
    // (never elapsing within the test) proves the restart-for-update exit
    // respawns without one.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHANNEL_ENV, "beta")
            .env_remove(UPDATE_RESTART_ENV)
            .env_remove(IDLE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(BACKOFF_INITIAL_ENV, "30000")
            .env(BACKOFF_CAP_ENV, "30000")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    // Publish 0.2.0, then `kill -USR2`: the sitter installs it and asks the
    // daemon to restart when idle.
    let archive = make_tar_xz(idle_restart_script("0.2.0", &release).as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            BETA_MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }
    let stderr = stderr_path(dir.path());
    send_signal(&sitter, "USR2");
    wait_until(
        "daemon 0.1.0 to receive SIGUSR2 and the sitter to log the hand-off",
        Duration::from_secs(15),
        || {
            read_or_empty(&log_path).contains("usr2 0.1.0")
                && read_or_empty(&stderr).contains("asking daemon to restart when idle")
        },
    );
    // The daemon holds at the hand-off until the test releases it, so this
    // state is stable for as long as the assertions take: the sitter must
    // not have stopped it or respawned anything, and must still be
    // supervising it.
    let staged = read_or_empty(&log_path);
    assert!(
        !staged.contains("term") && !staged.contains("start 0.2.0"),
        "the staged daemon must be left running: {staged}"
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.2.0"),
        "the install must be committed before the daemon is asked to restart"
    );
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must keep supervising the daemon it asked to restart"
    );

    // Release the daemon: it exits with the restart-for-update code, and —
    // well under the 30s backoff — the staged version must respawn at once.
    release.release();
    // fixed-deadline: allow — stays under the 30s BACKOFF_INITIAL_ENV crash backoff
    wait_until_within("daemon 0.2.0 to start", Duration::from_secs(10), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must survive the staged restart"
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 update_restart=unset idle_restart=1".to_string(),
            "usr2 0.1.0".to_string(),
            "start 0.2.0 update_restart=1 idle_restart=1".to_string(),
            "term 0.2.0".to_string(),
        ],
        "SIGUSR2 hand-off, no SIGTERM to 0.1.0, update-marked respawn"
    );
    let stderr = read_or_empty(&stderr);
    assert!(
        stderr.contains("SIGUSR2 received; checking for updates now"),
        "stderr: {stderr}"
    );
    assert!(
        stderr.contains("installed intentd 0.2.0 (was 0.1.0); asking daemon to restart when idle"),
        "stderr: {stderr}"
    );
    assert!(
        stderr.contains("exited to restart for a staged update"),
        "stderr: {stderr}"
    );
    assert!(
        !stderr.contains("exited unexpectedly") && !stderr.contains("respawning intentd in"),
        "the restart exit is neither a crash nor backed off: {stderr}"
    );
}

/// SIGUSR2 when the channel has nothing newer: the check runs but nothing
/// is signaled to the child — no SIGUSR2, no SIGTERM, no restart.
#[test]
fn sigusr2_when_already_current_signals_nothing_to_the_daemon() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    // Never released: an already-current check must not even reach the hold.
    let release = Barrier::new(dir.path(), "release");
    preinstall(&paths, "0.1.0", &idle_restart_script("0.1.0", &release));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        BETA_MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(routes);

    // Hour-long check interval: only the SIGUSR2 may trigger a check.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHANNEL_ENV, "beta")
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });
    let startup_requests = requests.lock().unwrap().len();

    let stderr = stderr_path(dir.path());
    send_signal(&sitter, "USR2");
    wait_until(
        "the SIGUSR2 check against the 0.1.0 manifest",
        Duration::from_secs(15),
        || {
            requests.lock().unwrap().len() > startup_requests
                && read_or_empty(&stderr).contains("intentd 0.1.0 is already current")
        },
    );
    // Give a stray signal to the child time to be logged before asserting.
    // timing-guard: negative assertion
    thread::sleep(Duration::from_millis(200));
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "an already-current check must not exit the sitter"
    );
    assert_eq!(
        read_or_empty(&log_path).trim(),
        "start 0.1.0 update_restart=unset idle_restart=1",
        "an already-current SIGUSR2 must signal nothing to the daemon"
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));
}

/// SIGUSR1 ("update now") keeps its semantics when it lands while a
/// SIGUSR2 idle-mode check is still in flight: the running check is
/// escalated, so when it installs the new version the daemon is stopped
/// (SIGTERM) and the new version respawned at once — not handed a SIGUSR2
/// and left to restart when idle.
#[test]
fn sigusr1_during_an_idle_mode_check_escalates_it_to_restart_now() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    // Never released: the escalated check SIGTERMs the daemon instead.
    let release = Barrier::new(dir.path(), "release");
    preinstall(&paths, "0.1.0", &idle_restart_script("0.1.0", &release));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        BETA_MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, hold, parked) = serve_holdable(Arc::clone(&routes));

    // Hour-long check interval: only the signals may check.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHANNEL_ENV, "beta")
            .env_remove(UPDATE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    // Publish 0.2.0 but hold the endpoint so the SIGUSR2 check stays in
    // flight; once its manifest request is parked, send SIGUSR1.
    let archive = make_tar_xz(idle_restart_script("0.2.0", &release).as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            BETA_MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }
    hold.store(true, std::sync::atomic::Ordering::SeqCst);
    send_signal(&sitter, "USR2");
    wait_until(
        "the SIGUSR2 check to be parked at the endpoint",
        Duration::from_secs(15),
        || parked.load(std::sync::atomic::Ordering::SeqCst) >= 1,
    );
    let stderr = stderr_path(dir.path());
    send_signal(&sitter, "USR1");
    wait_until(
        "the in-flight check to be escalated",
        Duration::from_secs(15),
        || {
            read_or_empty(&stderr).contains(
                "SIGUSR1 received; an update check is already running, escalating it to restart now",
            )
        },
    );
    hold.store(false, std::sync::atomic::Ordering::SeqCst);

    wait_until("daemon 0.2.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must survive the escalated restart"
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 update_restart=unset idle_restart=1".to_string(),
            "term 0.1.0".to_string(),
            "start 0.2.0 update_restart=1 idle_restart=1".to_string(),
            "term 0.2.0".to_string(),
        ],
        "SIGUSR1 mid-check must SIGTERM 0.1.0 and respawn 0.2.0 — no SIGUSR2 hand-off"
    );
    let stderr = read_or_empty(&stderr);
    assert!(
        stderr.contains("installed intentd 0.2.0 (was 0.1.0); restarting daemon"),
        "stderr: {stderr}"
    );
    assert!(
        !stderr.contains("asking daemon to restart when idle"),
        "the escalated check must not promise an idle restart: {stderr}"
    );
}

/// A staged version the daemon never restarted into (`state.json` names an
/// installed version other than the running one) is handed over via SIGUSR2
/// by the periodic check first, and only force-restarted (graceful SIGTERM +
/// respawn, marked as an update restart) once `staged_restart_after` passes.
#[test]
fn periodic_check_force_restarts_a_staged_version_the_daemon_never_took() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &never_idle_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        BETA_MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHANNEL_ENV, "beta")
            .env_remove(UPDATE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "300")
            .env(CHECK_MAX_ENV, "301")
            .env(STAGED_RESTART_AFTER_ENV, "1500")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    // Stage 0.2.0 exactly as a concurrent updater leaves it behind a daemon
    // that never gets idle: installed and named by state.json, not running.
    // The 0.1.0 manifest is "not newer" than it, so the next periodic check
    // reports it as already current, hands it over via SIGUSR2 first, and
    // forces the restart only after the staged fallback window elapses.
    preinstall(&paths, "0.2.0", &never_idle_script("0.2.0"));
    wait_until(
        "daemon 0.1.0 to be asked to restart when idle",
        Duration::from_secs(15),
        || read_or_empty(&log_path).contains("usr2 0.1.0"),
    );
    wait_until("daemon 0.2.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must survive the forced restart"
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines.first().map(String::as_str),
        Some("start 0.1.0 update_restart=unset idle_restart=1"),
        "lines: {lines:?}"
    );
    let term_idx = lines
        .iter()
        .position(|line| line == "term 0.1.0")
        .expect("0.1.0 must eventually be stopped by SIGTERM after the fallback window");
    assert!(
        term_idx >= 2 && lines[1..term_idx].iter().all(|line| line == "usr2 0.1.0"),
        "periodic check must hand off via SIGUSR2 before forcing SIGTERM: {lines:?}"
    );
    assert_eq!(
        &lines[term_idx..],
        &[
            "term 0.1.0".to_string(),
            "start 0.2.0 update_restart=1 idle_restart=1".to_string(),
            "term 0.2.0".to_string(),
        ],
        "after the fallback window, the sitter must SIGTERM and respawn the staged version"
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr
            .contains("found staged intentd 0.2.0 (was 0.1.0); asking daemon to restart when idle"),
        "stderr: {stderr}"
    );
    assert!(
        stderr.contains("staged intentd 0.2.0 was not taken within"),
        "stderr: {stderr}"
    );
}

/// Alpha/beta periodic checks hand a found update to the daemon via SIGUSR2
/// ("restart when idle") instead of sending SIGTERM, and subsequent periodic
/// checks while the daemon stays busy do not force-restart it before
/// `staged_restart_after`.
#[test]
fn alpha_periodic_check_stages_the_update_and_restarts_when_idle() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    let release = Barrier::new(dir.path(), "release");
    preinstall(&paths, "0.1.0", &idle_restart_script("0.1.0", &release));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        ALPHA_MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(Arc::clone(&routes));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(UPDATE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "200")
            .env(CHECK_MAX_ENV, "201")
            .env(STAGED_RESTART_AFTER_ENV, "60000")
            .env(BACKOFF_INITIAL_ENV, "30000")
            .env(BACKOFF_CAP_ENV, "30000")
            .env(KILL_TIMEOUT_ENV, "5000")
            .args(["serve", "--sitter-channel=alpha"]),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    publish(
        &routes,
        &base_url,
        ALPHA_MANIFEST_PATH,
        "0.2.0",
        &idle_restart_script("0.2.0", &release),
    );
    let stderr = stderr_path(dir.path());
    wait_until(
        "the alpha periodic check to stage 0.2.0 and send SIGUSR2",
        Duration::from_secs(15),
        || {
            read_or_empty(&log_path).contains("usr2 0.1.0")
                && read_or_empty(&stderr).contains(
                    "installed intentd 0.2.0 (was 0.1.0); asking daemon to restart when idle",
                )
        },
    );

    // Let several more periodic checks fire while 0.1.0 is held busy: none
    // of them may force SIGTERM before `staged_restart_after`.
    let checks_after_stage = requests
        .lock()
        .unwrap()
        .iter()
        .filter(|p| *p == ALPHA_MANIFEST_PATH)
        .count();
    wait_until(
        "subsequent periodic checks to fire while 0.1.0 stays busy",
        Duration::from_secs(15),
        || {
            requests
                .lock()
                .unwrap()
                .iter()
                .filter(|p| *p == ALPHA_MANIFEST_PATH)
                .count()
                >= checks_after_stage + 2
        },
    );
    let staged = read_or_empty(&log_path);
    assert!(
        !staged.contains("term") && !staged.contains("start 0.2.0"),
        "subsequent periodic checks must not force-restart before staged_restart_after: {staged}"
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.2.0")
    );

    // Once the daemon becomes idle it exits with the restart-for-update code
    // and the sitter respawns 0.2.0 immediately without backoff.
    release.release();
    // fixed-deadline: allow — stays under the 30s BACKOFF_INITIAL_ENV crash backoff
    wait_until_within("daemon 0.2.0 to start", Duration::from_secs(10), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });
    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines.first().map(String::as_str),
        Some("start 0.1.0 update_restart=unset idle_restart=1"),
        "lines: {lines:?}"
    );
    let respawn_idx = lines
        .iter()
        .position(|line| line == "start 0.2.0 update_restart=1 idle_restart=1")
        .expect("0.2.0 must start after 0.1.0 exits for the staged update");
    assert!(
        respawn_idx >= 2
            && lines[1..respawn_idx]
                .iter()
                .all(|line| line == "usr2 0.1.0"),
        "alpha periodic checks must hand off via SIGUSR2 without SIGTERM: {lines:?}"
    );
    assert_eq!(
        &lines[respawn_idx..],
        &[
            "start 0.2.0 update_restart=1 idle_restart=1".to_string(),
            "term 0.2.0".to_string(),
        ],
        "alpha periodic check must wait for idle exit rather than sending SIGTERM"
    );
}

/// Beta: an update staged via SIGUSR2 (idle check) survives subsequent
/// periodic checks while busy and is only forced once `staged_restart_after`
/// elapses (even if the next periodic check is far in the future).
#[test]
fn beta_sigusr2_staged_update_forces_restart_only_after_fallback_window() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &never_idle_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        BETA_MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    // Hour-long periodic check interval with a short staged_restart_after:
    // proves the staged fallback deadline fires on its own without waiting
    // for the 12-24h periodic timer.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHANNEL_ENV, "beta")
            .env_remove(UPDATE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(STAGED_RESTART_AFTER_ENV, "1500")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    publish(
        &routes,
        &base_url,
        BETA_MANIFEST_PATH,
        "0.2.0",
        &never_idle_script("0.2.0"),
    );
    send_signal(&sitter, "USR2");
    wait_until(
        "daemon 0.1.0 to receive SIGUSR2",
        Duration::from_secs(15),
        || read_or_empty(&log_path).contains("usr2 0.1.0"),
    );
    wait_until(
        "the fallback window to force 0.2.0",
        Duration::from_secs(15),
        || read_or_empty(&log_path).contains("start 0.2.0"),
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 update_restart=unset idle_restart=1".to_string(),
            "usr2 0.1.0".to_string(),
            "term 0.1.0".to_string(),
            "start 0.2.0 update_restart=1 idle_restart=1".to_string(),
            "term 0.2.0".to_string(),
        ],
        "idle hand-off first, forced restart once staged_restart_after passes"
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr.contains("staged intentd 0.2.0 was not taken within"),
        "stderr: {stderr}"
    );
}

/// A child exiting with the restart-for-update code while `state.json` still
/// names the running version is respawned on that same version at once —
/// no backoff, not counted as a crash — and, being same-version, without
/// the update-restart marker.
#[test]
fn restart_for_update_exit_with_unchanged_state_respawns_same_version_unmarked() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    let release = Barrier::new(dir.path(), "release");
    preinstall(&paths, "0.1.0", &restart_once_script("0.1.0", &release));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(routes);

    // Hour-long check interval and a 30s backoff: the respawn below can
    // only happen promptly if the exit is neither checked nor backed off.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(UPDATE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(BACKOFF_INITIAL_ENV, "30000")
            .env(BACKOFF_CAP_ENV, "30000")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });
    let startup_requests = requests.lock().unwrap().len();

    // The daemon holds at the barrier before exiting: nothing may respawn
    // while it is still alive.
    wait_until(
        "daemon 0.1.0 to reach the hold",
        Duration::from_secs(10),
        || release.entered(),
    );
    assert_eq!(read_or_empty(&log_path).lines().count(), 1);
    assert!(sitter.try_wait().unwrap().is_none());

    release.release();
    // fixed-deadline: allow — stays under the 30s BACKOFF_INITIAL_ENV crash backoff
    wait_until_within(
        "daemon 0.1.0 to be respawned",
        Duration::from_secs(10),
        || read_or_empty(&log_path).lines().count() >= 2,
    );
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must survive the restart exit"
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 update_restart=unset idle_restart=1".to_string(),
            "start 0.1.0 update_restart=unset idle_restart=1".to_string(),
        ],
        "a same-version restart-for-update respawn must not carry the update marker"
    );
    assert_eq!(
        requests.lock().unwrap().len(),
        startup_requests,
        "the restart exit is not a failed start: no off-schedule re-check"
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr.contains("intentd 0.1.0 exited to restart for a staged update; respawning"),
        "stderr: {stderr}"
    );
    assert!(
        !stderr.contains("exited unexpectedly") && !stderr.contains("respawning intentd in"),
        "the restart exit is neither a crash nor backed off: {stderr}"
    );
}

/// Regression for the #1924 review ask: a test that panics while its sitter
/// is parked on a [`Barrier`] must not leave the sitter or its fake daemon
/// behind. The panic unwinds through the [`GuardedChild`] guard, which
/// `SIGKILL`s the sitter's whole process group (the daemon inherits it), so
/// both pids are gone within the bound even though the barrier is never
/// released.
#[test]
fn panic_mid_test_leaves_no_sitter_or_daemon_behind() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // Declared before the guard so the release file outlives the unwind:
    // nothing but the kill may unpark the daemon.
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    let release = Barrier::new(dir.path(), "release");
    preinstall(&paths, "0.1.0", &parked_pid_script(&release));
    let log_path = daemon_log_path(dir.path());

    let pids = Mutex::new(None);
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
        let sitter = spawn_guarded(
            sitter_command(dir.path(), &dead_url())
                .env(CHECK_MIN_ENV, "3600000")
                .env(CHECK_MAX_ENV, "3600001")
                .arg("serve"),
        );
        wait_until(
            "daemon 0.1.0 to reach the hold",
            Duration::from_secs(15),
            || release.entered(),
        );
        let daemon_pid: u32 = read_or_empty(&log_path)
            .lines()
            .find_map(|line| line.strip_prefix("pid "))
            .expect("fake daemon logs its pid before arriving")
            .trim()
            .parse()
            .unwrap();
        assert!(alive(sitter.id()) && alive(daemon_pid));
        *pids.lock().unwrap() = Some((sitter.id(), daemon_pid));
        panic!("injected mid-test panic while the sitter is parked on the barrier");
    }));
    assert!(outcome.is_err(), "the injected panic must unwind");
    let (sitter_pid, daemon_pid) = pids
        .into_inner()
        .unwrap()
        .expect("spawned and recorded pids before panicking");

    wait_until(
        "sitter and fake daemon to be gone after unwinding",
        Duration::from_secs(5),
        || gone(sitter_pid) && gone(daemon_pid),
    );
    assert!(
        !release.path().exists(),
        "the barrier must never have been released: only the guard's kill unparks the daemon"
    );
}

#[test]
fn one_shot_subcommand_nonzero_exit_passes_through_without_respawn() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &crash_script(7));

    // A non-`serve` invocation (e.g. `doctor`) is one-shot: a non-zero exit
    // is the daemon's answer, not a crash — no respawn, status passes through.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &dead_url())
            .env(BACKOFF_INITIAL_ENV, "50")
            .arg("doctor"),
    );
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(
        status.code(),
        Some(7),
        "one-shot exit status passes through"
    );

    let runs = read_or_empty(&daemon_log_path(dir.path()))
        .lines()
        .filter(|line| *line == "run")
        .count();
    assert_eq!(runs, 1, "one-shot subcommands must run exactly once");
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(!stderr.contains("respawning"), "stderr: {stderr}");
}

// ---- Stable channel: at most one successful automatic check per UTC day ----

/// Record a successful automatic check at `at` in `state.json`, under the
/// state lock and keeping every other field (what a check the sitter made
/// earlier would have left behind).
fn set_last_check_at(paths: &SitterPaths, at: time::OffsetDateTime) {
    let _lock = state::lock(&paths.state_path).unwrap();
    let mut s = state::load(&paths.state_path);
    s.last_check_at = Some(at);
    state::save(&paths.state_path, &s).unwrap();
}

/// The UTC day rolling over, without waiting for midnight: move the last
/// successful automatic check back to yesterday.
fn rewind_last_check_to_yesterday(paths: &SitterPaths) {
    set_last_check_at(
        paths,
        time::OffsetDateTime::now_utc() - time::Duration::days(1),
    );
}

/// Whether `state.json` records a successful automatic check today (UTC).
fn checked_today(paths: &SitterPaths) -> bool {
    state::load(&paths.state_path)
        .last_check_at
        .is_some_and(|at| at.date() == time::OffsetDateTime::now_utc().date())
}

/// Stage `version` exactly as a concurrent updater would: binary under
/// `versions/`, named by `state.json`, every other field (the recorded
/// check day included) kept.
fn stage_version(paths: &SitterPaths, version: &str, script: &str) {
    let bin = paths.daemon_binary(version);
    fs::create_dir_all(bin.parent().unwrap()).unwrap();
    fs::write(&bin, script).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let _lock = state::lock(&paths.state_path).unwrap();
    let mut s = state::load(&paths.state_path);
    s.current_version = Some(version.to_string());
    state::save(&paths.state_path, &s).unwrap();
}

/// Publish a fully installable `version` (archive + manifest at `path`).
fn publish(routes: &Routes, base_url: &str, path: &str, version: &str, script: &str) {
    let archive = make_tar_xz(script.as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    let mut routes = routes.lock().unwrap();
    routes.insert(format!("/{asset}"), archive);
    routes.insert(
        path.to_string(),
        manifest_json(version, base_url, &asset, &sha),
    );
}

/// Stable, already checked today: `serve` starts the installed daemon
/// without any network request.
#[test]
fn stable_startup_skips_the_check_when_already_checked_today() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &args_dump_then_stop_sitter_script());
    set_last_check_at(&paths, time::OffsetDateTime::now_utc());
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(routes);

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url).args(["serve", "--sitter-channel=stable"]),
    );
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(status.code(), Some(0));

    assert_eq!(read_or_empty(&daemon_log_path(dir.path())), "serve\n");
    assert!(
        requests.lock().unwrap().is_empty(),
        "no startup check once today's check is recorded: {:?}",
        requests.lock().unwrap()
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr.contains("already checked for updates today"),
        "stderr: {stderr}"
    );
}

/// Stable, last checked yesterday (UTC): the startup check is due, runs,
/// and records today.
#[test]
fn stable_startup_checks_when_the_last_check_was_yesterday() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &args_dump_then_stop_sitter_script());
    rewind_last_check_to_yesterday(&paths);
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(routes);

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url).args(["serve", "--sitter-channel=stable"]),
    );
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(status.code(), Some(0));

    assert_eq!(
        requests.lock().unwrap().as_slice(),
        [MANIFEST_PATH.to_string()]
    );
    assert!(checked_today(&paths), "the successful check is recorded");
}

/// Beta keeps today's cadence: the startup check always runs, even when a
/// check is already recorded today, and the next periodic check is 12–24 h
/// away.
#[test]
fn beta_startup_checks_even_when_already_checked_today() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &args_dump_then_stop_sitter_script());
    set_last_check_at(&paths, time::OffsetDateTime::now_utc());
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        BETA_MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(routes);

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url).args(["serve", "--sitter-channel=beta"]),
    );
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(status.code(), Some(0));

    assert_eq!(
        requests.lock().unwrap().as_slice(),
        [BETA_MANIFEST_PATH.to_string()]
    );
    let state = state::load(&paths.state_path);
    let delta_secs = (state.next_check_at.unwrap() - state.last_check_at.unwrap()).whole_seconds();
    assert!(
        (12 * 3600..24 * 3600).contains(&delta_secs),
        "beta periodic jitter out of [12h,24h): {delta_secs}s"
    );
}

/// Stable: a failed check (every base down) is not recorded, so the next
/// tick retries; once one succeeds, later ticks make no request.
#[test]
fn stable_failed_check_is_not_recorded_and_the_next_tick_retries() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_script("0.1.0"));
    // No manifest yet: every check 404s.
    let routes: Routes = Arc::new(Mutex::new(HashMap::new()));
    let (base_url, requests) = serve_recording(Arc::clone(&routes));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHECK_MIN_ENV, "200")
            .env(CHECK_MAX_ENV, "201")
            .env(KILL_TIMEOUT_ENV, "5000")
            .args(["serve", "--sitter-channel=stable"]),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });
    // Startup failed and fell back; the ticks keep retrying.
    wait_until(
        "ticks to retry the failed check",
        Duration::from_secs(15),
        || requests.lock().unwrap().len() >= 3,
    );
    assert_eq!(
        state::load(&paths.state_path).last_check_at,
        None,
        "a failed check must not count as today's check"
    );

    routes
        .lock()
        .unwrap()
        .insert(MANIFEST_PATH.to_string(), manifest_bare("0.1.0"));
    wait_until(
        "a tick to succeed and record today",
        Duration::from_secs(15),
        || checked_today(&paths),
    );
    let after_success = requests.lock().unwrap().len();
    // Several more 200 ms ticks elapse; none may fetch.
    // timing-guard: negative assertion
    thread::sleep(Duration::from_millis(1500));
    assert_eq!(
        requests.lock().unwrap().len(),
        after_success,
        "no further check once today's succeeded"
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));
}

/// Stable, already checked today: the daemon's idle request (SIGUSR2) makes
/// no network request, but still hands an already-staged version to the
/// daemon for its idle restart.
#[test]
fn stable_sigusr2_when_not_due_skips_the_network_but_applies_a_staged_version() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    let release = Barrier::new(dir.path(), "release");
    preinstall(&paths, "0.1.0", &idle_restart_script("0.1.0", &release));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(routes);

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(UPDATE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(BACKOFF_INITIAL_ENV, "30000")
            .env(BACKOFF_CAP_ENV, "30000")
            .env(KILL_TIMEOUT_ENV, "5000")
            .args(["serve", "--sitter-channel=stable"]),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });
    assert!(checked_today(&paths), "the startup check is today's check");
    let startup_requests = requests.lock().unwrap().len();
    let stderr = stderr_path(dir.path());

    // Nothing staged: nothing fetched, nothing signaled.
    send_signal(&sitter, "USR2");
    wait_until(
        "the not-due SIGUSR2 to be logged",
        Duration::from_secs(15),
        || read_or_empty(&stderr).contains("SIGUSR2 received; already checked for updates today"),
    );
    assert_eq!(requests.lock().unwrap().len(), startup_requests);
    assert!(!read_or_empty(&log_path).contains("usr2"));

    // A concurrent updater staged 0.2.0: the next SIGUSR2 hands it over.
    stage_version(&paths, "0.2.0", &idle_restart_script("0.2.0", &release));
    send_signal(&sitter, "USR2");
    wait_until(
        "daemon 0.1.0 to receive SIGUSR2",
        Duration::from_secs(15),
        || read_or_empty(&log_path).contains("usr2 0.1.0"),
    );
    release.release();
    // fixed-deadline: allow — stays under the 30s BACKOFF_INITIAL_ENV crash backoff
    wait_until_within("daemon 0.2.0 to start", Duration::from_secs(10), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    assert_eq!(
        requests.lock().unwrap().len(),
        startup_requests,
        "a not-due SIGUSR2 must never fetch"
    );
    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 update_restart=unset idle_restart=1".to_string(),
            "usr2 0.1.0".to_string(),
            "start 0.2.0 update_restart=1 idle_restart=1".to_string(),
            "term 0.2.0".to_string(),
        ]
    );
}

/// Stable: the first tick after the UTC day rolls over checks, stages the
/// new version, and asks the daemon to restart when idle — no SIGTERM.
#[test]
fn stable_daily_check_stages_the_update_and_restarts_when_idle() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    let release = Barrier::new(dir.path(), "release");
    preinstall(&paths, "0.1.0", &idle_restart_script("0.1.0", &release));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(Arc::clone(&routes));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(UPDATE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "200")
            .env(CHECK_MAX_ENV, "201")
            .env(BACKOFF_INITIAL_ENV, "30000")
            .env(BACKOFF_CAP_ENV, "30000")
            .env(KILL_TIMEOUT_ENV, "5000")
            .args(["serve", "--sitter-channel=stable"]),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });
    assert!(checked_today(&paths));
    let startup_requests = requests.lock().unwrap().len();

    publish(
        &routes,
        &base_url,
        MANIFEST_PATH,
        "0.2.0",
        &idle_restart_script("0.2.0", &release),
    );
    rewind_last_check_to_yesterday(&paths);
    let stderr = stderr_path(dir.path());
    wait_until(
        "the daily check to stage 0.2.0 and hand it to the daemon",
        Duration::from_secs(15),
        || {
            read_or_empty(&log_path).contains("usr2 0.1.0")
                && read_or_empty(&stderr).contains("asking daemon to restart when idle")
        },
    );
    let staged = read_or_empty(&log_path);
    assert!(
        !staged.contains("term") && !staged.contains("start 0.2.0"),
        "the staged daemon must be left running: {staged}"
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.2.0")
    );
    assert!(checked_today(&paths), "the daily check is recorded");
    assert_eq!(
        requests
            .lock()
            .unwrap()
            .iter()
            .skip(startup_requests)
            .filter(|p| *p == MANIFEST_PATH)
            .count(),
        1,
        "exactly one daily manifest check"
    );

    release.release();
    // fixed-deadline: allow — stays under the 30s BACKOFF_INITIAL_ENV crash backoff
    wait_until_within("daemon 0.2.0 to start", Duration::from_secs(10), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });
    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 update_restart=unset idle_restart=1".to_string(),
            "usr2 0.1.0".to_string(),
            "start 0.2.0 update_restart=1 idle_restart=1".to_string(),
            "term 0.2.0".to_string(),
        ]
    );
}

/// Stable: a staged update the daemon never takes (it never gets idle) is
/// forced after the fallback window (24 h in production) with the usual
/// graceful stop + respawn.
#[test]
fn stable_staged_update_forces_a_restart_after_the_fallback_window() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &never_idle_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(UPDATE_RESTART_ENV)
            .env(CHECK_MIN_ENV, "200")
            .env(CHECK_MAX_ENV, "201")
            .env(STAGED_RESTART_AFTER_ENV, "1500")
            .env(KILL_TIMEOUT_ENV, "5000")
            .args(["serve", "--sitter-channel=stable"]),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    publish(
        &routes,
        &base_url,
        MANIFEST_PATH,
        "0.2.0",
        &never_idle_script("0.2.0"),
    );
    rewind_last_check_to_yesterday(&paths);
    wait_until(
        "daemon 0.1.0 to be asked to restart when idle",
        Duration::from_secs(15),
        || read_or_empty(&log_path).contains("usr2 0.1.0"),
    );
    wait_until(
        "the fallback to force 0.2.0",
        Duration::from_secs(15),
        || read_or_empty(&log_path).contains("start 0.2.0"),
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 update_restart=unset idle_restart=1".to_string(),
            "usr2 0.1.0".to_string(),
            "term 0.1.0".to_string(),
            "start 0.2.0 update_restart=1 idle_restart=1".to_string(),
            "term 0.2.0".to_string(),
        ],
        "idle hand-off first, forced restart only after the window"
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr.contains("staged intentd 0.2.0 was not taken within"),
        "stderr: {stderr}"
    );
}

/// Stable, already checked today: a manual check (SIGUSR1, what
/// `intentd update` / `system.requestUpdate` send) still fetches at once,
/// and does not count as the day's automatic check.
#[test]
fn stable_sigusr1_checks_even_when_already_checked_today() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_script("0.1.0"));
    let marked = time::OffsetDateTime::now_utc()
        .replace_nanosecond(0)
        .unwrap();
    set_last_check_at(&paths, marked);
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let (base_url, requests) = serve_recording(routes);

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .args(["serve", "--sitter-channel=stable"]),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });
    assert!(
        requests.lock().unwrap().is_empty(),
        "no startup check today"
    );

    let stderr = stderr_path(dir.path());
    send_signal(&sitter, "USR1");
    wait_until("the manual check", Duration::from_secs(15), || {
        requests.lock().unwrap().len() == 1
            && read_or_empty(&stderr).contains("intentd 0.1.0 is already current")
    });
    assert_eq!(
        state::load(&paths.state_path).last_check_at,
        Some(marked),
        "a manual check is not the day's automatic check"
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));
}

/// Routes serving a fully installable 0.2.0 release (manifest + archive):
/// a one-shot must never even ask for it.
fn routes_with_release(base_url: &str, version: &str) -> (String, Vec<u8>, Vec<u8>) {
    let archive = make_tar_xz(args_dump_script().as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    let manifest = manifest_json(version, base_url, &asset, &sha);
    (asset, archive, manifest)
}

#[test]
fn one_shot_with_installed_version_never_touches_the_updater() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &args_dump_script());

    // A reachable manifest server offering a newer release: the one-shot
    // must make zero HTTP requests, install nothing, and leave state.json
    // untouched.
    let routes: Routes = Arc::new(Mutex::new(HashMap::new()));
    let (base_url, requests) = serve_recording(Arc::clone(&routes));
    let (asset, archive, manifest) = routes_with_release(&base_url, "0.2.0");
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(MANIFEST_PATH.to_string(), manifest);
    }

    let mut sitter =
        spawn_guarded(sitter_command(dir.path(), &base_url).args(["doctor", "--verbose"]));
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(status.code(), Some(0));

    assert_eq!(
        read_or_empty(&daemon_log_path(dir.path())),
        "doctor\n--verbose\n"
    );
    assert_eq!(
        requests.lock().unwrap().as_slice(),
        &[] as &[String],
        "one-shot must not make any HTTP requests"
    );
    let state = state::load(&paths.state_path);
    assert_eq!(state.current_version.as_deref(), Some("0.1.0"));
    assert!(
        state.last_check_at.is_none(),
        "state.json must not be rewritten"
    );
    assert!(
        state.next_check_at.is_none(),
        "state.json must not be rewritten"
    );
    assert!(
        !paths.daemon_binary("0.2.0").exists(),
        "one-shot must not install"
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        !stderr.contains("note: channel"),
        "no channel-mismatch notice when channels match; stderr: {stderr}"
    );
}

#[test]
fn daemon_help_serve_ignores_supervisor_ownership_and_updates() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(
        &paths,
        "0.1.0",
        "#!/bin/sh\n[ \"$*\" = 'help serve' ] || exit 2\nprintf 'Usage: intentd serve [OPTIONS]\\n'\n",
    );
    let before = fs::read(&paths.state_path).unwrap();
    let routes: Routes = Arc::new(Mutex::new(HashMap::new()));
    let (base_url, requests) = serve_recording(routes);
    let lock_path = paths.sitter_dir.join("sitter.lock");

    for locked in [false, true] {
        let _lock = locked.then(|| {
            let file = fs::File::create(&lock_path).unwrap();
            nix::fcntl::Flock::lock(file, nix::fcntl::FlockArg::LockExclusiveNonblock).unwrap()
        });
        let output = run_one_shot(dir.path(), &base_url, &["help", "serve"]);
        assert!(output.status.success(), "locked={locked}: {output:?}");
        assert_eq!(output.stdout, b"Usage: intentd serve [OPTIONS]\n");
        assert!(requests.lock().unwrap().is_empty());
        assert_eq!(fs::read(&paths.state_path).unwrap(), before);
        assert!(!paths.pid_path.exists());
        assert!(!paths.sitter_dir.join("start.log").exists());
        if !locked {
            assert!(!lock_path.exists());
        }
    }
}

#[test]
fn one_shot_channel_mismatch_warns_and_runs_installed_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    // preinstall records channel `stable` in state.json.
    preinstall(&paths, "0.1.0", &args_dump_script());
    let routes: Routes = Arc::new(Mutex::new(HashMap::new()));
    let (base_url, requests) = serve_recording(routes);

    // The channel flag only governs updater behavior, which one-shots don't
    // have: a mismatch prints a notice but still runs the installed daemon.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url).args(["--sitter-channel=beta", "doctor"]),
    );
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(status.code(), Some(0));

    assert_eq!(read_or_empty(&daemon_log_path(dir.path())), "doctor\n");
    assert_eq!(
        requests.lock().unwrap().as_slice(),
        &[] as &[String],
        "one-shot must not make any HTTP requests"
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr.contains(
            "note: channel beta requested but the installed daemon was installed \
             from channel stable"
        ),
        "stderr: {stderr}"
    );
}

#[test]
fn one_shot_with_nothing_installed_fails_fast_without_installing() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());

    // A reachable server could bootstrap-install, but a one-shot must fail
    // fast with guidance instead. Empty passthrough args are also one-shot.
    let routes: Routes = Arc::new(Mutex::new(HashMap::new()));
    let (base_url, requests) = serve_recording(Arc::clone(&routes));
    let (asset, archive, manifest) = routes_with_release(&base_url, "0.2.0");
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(MANIFEST_PATH.to_string(), manifest);
    }

    let mut sitter = spawn_guarded(&mut sitter_command(dir.path(), &base_url));
    let status = wait_exit(&mut sitter, Duration::from_secs(30));
    assert_eq!(status.code(), Some(1), "expected a non-zero fail-fast exit");

    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr.contains("no intentd daemon is installed for channel stable"),
        "stderr: {stderr}"
    );
    assert!(stderr.contains("intentd serve"), "stderr: {stderr}");
    assert!(
        stderr.contains("brew services start intentd"),
        "stderr: {stderr}"
    );
    assert_eq!(
        requests.lock().unwrap().as_slice(),
        &[] as &[String],
        "one-shot must not make any HTTP requests"
    );
    assert!(
        !daemon_log_path(dir.path()).exists(),
        "no daemon must have run"
    );
    assert!(
        !paths.daemon_binary("0.2.0").exists(),
        "one-shot must not install"
    );
}

/// Run a second sitter process to completion against the same data dir,
/// capturing stdout/stderr (without truncating the serve sitter's logs).
fn run_one_shot(data_dir: &Path, base_url: &str, args: &[&str]) -> std::process::Output {
    Command::new(SITTER_BIN)
        .env_remove(CHANNEL_ENV)
        .env(DATA_DIR_ENV, data_dir)
        .env(MANIFEST_BASE_URL_ENV, base_url)
        .env(FAKE_DAEMON_LOG, daemon_log_path(data_dir))
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn restart_command_respawns_state_version_without_exiting_sitter() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_script("0.1.0"));
    let routes: Routes = Arc::new(Mutex::new(HashMap::from([(
        MANIFEST_PATH.to_string(),
        manifest_bare("0.1.0"),
    )])));
    let base_url = serve(Arc::clone(&routes));

    // Hour-long check interval: only the SIGHUP may restart the child.
    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env_remove(CHANNEL_ENV)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon 0.1.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });
    assert_eq!(
        read_or_empty(&paths.pid_path).trim(),
        sitter.id().to_string(),
        "serve mode must write its pid to sitter.pid"
    );

    // Publish beta 0.2.0 and force-install it (`sitter channel beta
    // --redownload`); the running child must stay on 0.1.0.
    let archive = make_tar_xz(long_running_script("0.2.0").as_bytes());
    let asset = format!("intentd-{TARGET_TRIPLE}.tar.xz");
    let sha = sha256_hex(&archive);
    {
        let mut routes = routes.lock().unwrap();
        routes.insert(format!("/{asset}"), archive);
        routes.insert(
            BETA_MANIFEST_PATH.to_string(),
            manifest_json("0.2.0", &base_url, &asset, &sha),
        );
    }
    let output = run_one_shot(
        dir.path(),
        &base_url,
        &["sitter", "channel", "beta", "--redownload"],
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        state::load(&paths.state_path).current_version.as_deref(),
        Some("0.2.0")
    );
    assert!(
        !read_or_empty(&log_path).contains("start 0.2.0"),
        "--redownload must not restart the running daemon"
    );

    // `intentd restart` respawns the child on the state.json version.
    let output = run_one_shot(dir.path(), &base_url, &["restart"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("restarting intentd"), "stdout: {stdout}");
    wait_until("daemon 0.2.0 to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.2.0")
    });
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must survive the restart"
    );

    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    let lines: Vec<String> = read_or_empty(&log_path).lines().map(String::from).collect();
    assert_eq!(
        lines,
        vec![
            "start 0.1.0 :: serve".to_string(),
            "start 0.2.0 :: serve".to_string(),
        ],
        "each version must run exactly once"
    );
    assert!(
        !paths.pid_path.exists(),
        "the pidfile must be removed on exit"
    );
}

#[test]
fn shutdown_during_startup_check_releases_ownership_without_spawning() {
    use std::sync::atomic::Ordering;

    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (signal, code) in [("TERM", 143), ("INT", 130)] {
        let dir = tempfile::tempdir().unwrap();
        let paths = SitterPaths::from_data_dir(dir.path());
        preinstall(&paths, "0.1.0", &long_running_script("0.1.0"));
        let state_before = fs::read(&paths.state_path).unwrap();
        let (base_url, hold, parked) = serve_holdable(Arc::new(Mutex::new(HashMap::new())));
        hold.store(true, Ordering::SeqCst);
        let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
            let mut sitter = spawn_guarded(sitter_command(dir.path(), &base_url).arg("serve"));
            wait_until("startup check to stall", Duration::from_secs(10), || {
                parked.load(Ordering::SeqCst) > 0
            });
            assert_eq!(
                read_or_empty(&paths.pid_path).trim(),
                sitter.id().to_string()
            );
            send_signal(&sitter, signal);
            // fixed-deadline: allow — stays under the 30s updater::MANIFEST_TIMEOUT of the held startup check
            assert_eq!(
                wait_exit_within(&mut sitter, Duration::from_secs(3)).code(),
                Some(code)
            );
            assert!(
                !paths.pid_path.exists(),
                "shutdown must remove the PID record"
            );
            let lock = fs::OpenOptions::new()
                .write(true)
                .open(paths.pid_path.with_extension("lock"))
                .unwrap();
            assert!(
                nix::fcntl::Flock::lock(lock, nix::fcntl::FlockArg::LockExclusiveNonblock).is_ok()
            );
            assert!(read_or_empty(&daemon_log_path(dir.path())).is_empty());
            assert_eq!(fs::read(&paths.state_path).unwrap(), state_before);
        }));
        // Release the fixture on both pass and panic, after checking that
        // shutdown completed without waiting for its network response.
        hold.store(false, Ordering::SeqCst);
        if let Err(error) = outcome {
            panic::resume_unwind(error);
        }
    }
}

#[test]
fn duplicate_serve_preserves_live_sitter_discovery() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    // Model the daemon's exclusive data-directory claim. A duplicate child
    // exits unsuccessfully while the original remains alive.
    let script = long_running_script("0.1.0").replacen(
        "#!/bin/sh\n",
        "#!/bin/sh\nmkdir \"$INTENTD_DATA_DIR/daemon-owner\" 2>/dev/null || exit 1\n",
        1,
    );
    preinstall(&paths, "0.1.0", &script);
    let base_url = dead_url();
    let mut owner = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(CHECK_MIN_ENV, "3600000")
            .env(CHECK_MAX_ENV, "3600001")
            .arg("serve"),
    );
    wait_until("original daemon to start", Duration::from_secs(15), || {
        read_or_empty(&daemon_log_path(dir.path())).contains("start 0.1.0")
    });
    assert_eq!(
        read_or_empty(&paths.pid_path).trim(),
        owner.id().to_string()
    );
    let state_before = fs::read(&paths.state_path).unwrap();
    let mut duplicate = spawn_guarded(
        sitter_command(dir.path(), &base_url)
            .env(GIVE_UP_AFTER_ENV, "1")
            .arg("serve"),
    );
    let status = wait_exit(&mut duplicate, Duration::from_secs(15));
    assert!(owner.try_wait().unwrap().is_none());
    assert_eq!(
        read_or_empty(&paths.pid_path).trim(),
        owner.id().to_string(),
        "a failed duplicate start must preserve discovery of the live owner"
    );
    assert_eq!(status.code(), Some(1), "duplicate must fail immediately");
    assert!(read_or_empty(&stderr_path(dir.path())).contains("cannot claim serve ownership"));
    assert_eq!(
        fs::read(&paths.state_path).unwrap(),
        state_before,
        "duplicate must not perform a startup update check"
    );
    assert_eq!(
        read_sitter_pid(&paths.pid_path),
        Some(Pid::from_raw(owner.id().cast_signed()))
    );
    send_signal(&owner, "TERM");
    assert_eq!(
        wait_exit(&mut owner, Duration::from_secs(10)).code(),
        Some(0)
    );
    assert!(!paths.pid_path.exists());
}

#[test]
fn restart_without_installation_fails_and_cleans_up_stale_ownership() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    let base_url = dead_url();

    // No pidfile at all.
    let output = run_one_shot(dir.path(), &base_url, &["restart"]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("supervisor exited before readiness"),
        "stderr: {stderr}"
    );

    // Stale pidfile: the pid of an already-reaped process reads as absent.
    let mut dead = Command::new("true").spawn().unwrap();
    let dead_pid = dead.id();
    dead.wait().unwrap();
    fs::create_dir_all(paths.pid_path.parent().unwrap()).unwrap();
    fs::write(&paths.pid_path, format!("{dead_pid}\n")).unwrap();
    let output = run_one_shot(dir.path(), &base_url, &["restart"]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("supervisor exited before readiness"),
        "stderr: {stderr}"
    );

    assert!(
        !daemon_log_path(dir.path()).exists(),
        "no installed daemon can be spawned"
    );
}

#[test]
fn double_dash_restart_forwards_verbatim_to_the_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &args_dump_script());

    let output = run_one_shot(dir.path(), &dead_url(), &["--", "restart"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        read_or_empty(&daemon_log_path(dir.path())),
        "--\nrestart\n",
        "after `--` a literal restart must reach the daemon verbatim"
    );
}

#[test]
fn sitter_initiated_stop_does_not_respawn() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_script("0.1.0"));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &dead_url())
            .env(KILL_TIMEOUT_ENV, "5000")
            .args(["serve", "--resume-all"]),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon to start", Duration::from_secs(15), || {
        read_or_empty(&log_path).contains("start 0.1.0")
    });

    // Forwarded SIGINT: the daemon exits 0 gracefully, the sitter passes
    // that status through and never respawns.
    send_signal(&sitter, "INT");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));

    // timing-guard: negative assertion
    thread::sleep(Duration::from_millis(300));
    let starts = read_or_empty(&log_path)
        .lines()
        .filter(|line| line.starts_with("start "))
        .count();
    assert_eq!(starts, 1, "sitter-initiated stop must not respawn");
}

fn daemon_pids(log_path: &Path) -> Vec<i32> {
    read_or_empty(log_path)
        .lines()
        .filter_map(|line| line.split(" pid ").nth(1)?.trim().parse().ok())
        .collect()
}

/// The 2026-12-03 outage: a stray `kill $(pgrep -f '<version>/intentd serve')`
/// meant for a scratch daemon also sent SIGTERM to the live one. It exited 0 and
/// the sitter took that as a stop, so the service stayed down. Only stopping
/// the sitter may end supervision; any other child exit is respawned.
#[test]
fn child_stopped_behind_the_sitters_back_is_respawned() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_pid_script("0.1.0"));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &dead_url())
            .env(BACKOFF_INITIAL_ENV, "50")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon to start", Duration::from_secs(15), || {
        daemon_pids(&log_path).len() == 1
    });
    let first = daemon_pids(&log_path)[0];

    // SIGTERM to the daemon only: it exits 0, as it does for any requested stop.
    kill(Pid::from_raw(first), nix::sys::signal::Signal::SIGTERM).unwrap();
    wait_until("daemon to be respawned", Duration::from_secs(15), || {
        daemon_pids(&log_path).len() == 2
    });
    assert!(
        sitter.try_wait().unwrap().is_none(),
        "the sitter must keep supervising"
    );
    let stderr = read_or_empty(&stderr_path(dir.path()));
    assert!(
        stderr.contains("intentd 0.1.0 exited unexpectedly (exit code 0)"),
        "stderr: {stderr}"
    );

    // Stopping the sitter still stops everything, cleanly.
    send_signal(&sitter, "TERM");
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));
    assert_eq!(
        daemon_pids(&log_path).len(),
        2,
        "a stopped sitter must not respawn"
    );
}

/// Ctrl-C in a terminal (and a service manager stopping the whole cgroup)
/// signals the sitter and the daemon together. The daemon's clean exit must
/// not be mistaken for an unrequested one.
#[test]
fn process_group_interrupt_stops_without_respawn() {
    let _serial = SERVE_LOOP_SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(&paths, "0.1.0", &long_running_pid_script("0.1.0"));

    let mut sitter = spawn_guarded(
        sitter_command(dir.path(), &dead_url())
            .env(BACKOFF_INITIAL_ENV, "50")
            .env(KILL_TIMEOUT_ENV, "5000")
            .arg("serve"),
    );
    let log_path = daemon_log_path(dir.path());
    wait_until("daemon to start", Duration::from_secs(15), || {
        daemon_pids(&log_path).len() == 1
    });

    sitter
        .signal_group(nix::sys::signal::Signal::SIGINT)
        .unwrap();
    let status = wait_exit(&mut sitter, Duration::from_secs(10));
    assert_eq!(status.code(), Some(0));
    // timing-guard: negative assertion
    thread::sleep(Duration::from_millis(300));
    assert_eq!(
        daemon_pids(&log_path).len(),
        1,
        "an interrupted sitter must not respawn"
    );
}

/// Private background sessions need their own guard: the start caller exits,
/// so its `GuardedChild` cannot own the detached supervisor process group.
struct BackgroundFixture {
    paths: SitterPaths,
}

impl Drop for BackgroundFixture {
    fn drop(&mut self) {
        if let Some(pid) = read_sitter_pid(&self.paths.pid_path) {
            let _ = nix::sys::signal::killpg(pid, nix::sys::signal::Signal::SIGKILL);
        }
    }
}

fn background_fixture(dir: &Path) -> BackgroundFixture {
    let paths = SitterPaths::from_data_dir(dir);
    preinstall(
        &paths,
        "0.1.0",
        r#"#!/bin/sh
case "$1" in
  serve)
    shift
    for arg in "$@"; do
      case "$arg" in
        --help|-h) echo 'serve options'; exit 0 ;;
        --invalid) echo 'invalid option' >&2; exit 2 ;;
      esac
    done
    if [ "${FAKE_PARK_BEFORE_PID:-}" = 1 ]; then
      echo "$$" > "$INTENTD_DATA_DIR/daemon-parked"
      # Bounded by the test's data dir, not a count: it outlasts every scaled
      # test wait and still cannot outlive a failed test's tempdir.
      # // timing-guard: parked before recording its PID until the sitter kills it
      while [ -d "$INTENTD_DATA_DIR" ]; do sleep 0.05; done
      exit 1
    fi
    echo "$$" > "$INTENTD_DATA_DIR/daemon-pid"
    printf '%s\n' "$@" >> "$FAKE_DAEMON_LOG"
    echo "spawn $$" >> "$FAKE_DAEMON_LOG"
    trap 'rm -f "$INTENTD_DATA_DIR/ready"; exit 0' TERM INT
    if [ "${FAKE_NO_READY:-}" != 1 ]; then echo "$$" > "$INTENTD_DATA_DIR/ready"; fi
    # // timing-guard: the fake daemon remains alive until signalled
    while [ -d "$INTENTD_DATA_DIR" ]; do sleep 0.05; done
    ;;
  call|status)
    # Startup hold, for a test that launches a fresh supervisor: while
    # hold-startup exists and sitter.pid is live, answer like a booting
    # daemon. Both the start caller and the supervisor's initial-readiness
    # wait probe here, and each fresh reply renews that prober's readiness
    # budget. The caller's pre-launch probe runs before any supervisor
    # exists, so it still launches. A probe whose parent is the PID in
    # release-caller gets no reply, so only that caller's budget runs out.
    if [ -f "$INTENTD_DATA_DIR/hold-startup" ] &&
      kill -0 "$(cat "$INTENTD_DATA_DIR/sitter/sitter.pid" 2>/dev/null)" 2>/dev/null &&
      [ "$PPID" != "$(cat "$INTENTD_DATA_DIR/release-caller" 2>/dev/null)" ]; then
      echo '{"code":-32012,"message":"Daemon not ready","data":{"code":"daemon-not-ready","retryable":true,"retryAfterMs":1000,"startup":{"startupStatus":1,"attemptId":"boot-held","phase":"preparing","elapsedMs":10,"phaseElapsedMs":10,"progressAgeMs":10,"retryAfterMs":1000}}}' >&2
      exit 1
    fi
    test -f "$INTENTD_DATA_DIR/ready" || exit 1
    kill -0 "$(cat "$INTENTD_DATA_DIR/ready")" 2>/dev/null || exit 1
    echo '{"version":"0.1.0"}'
    ;;
  stop) kill -TERM "$(cat "$INTENTD_DATA_DIR/daemon-pid")" ;;
  *) exit 2 ;;
esac
"#,
    );
    BackgroundFixture { paths }
}

#[track_caller]
fn background_call(dir: &Path, base_url: &str, args: &[&str]) -> std::process::Output {
    let mut cmd = sitter_command(dir, base_url);
    cmd.args(args)
        .env(intentd_sitter::readiness::TIMEOUT_ENV, "5000")
        .env(KILL_TIMEOUT_ENV, "300")
        .env_remove(CHANNEL_ENV)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = spawn_guarded(&mut cmd);
    assert!(child
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(15)))
        .unwrap()
        .is_some());
    child.disarm().wait_with_output().unwrap()
}

#[test]
fn background_start_stop_during_update_or_backoff_confirms_supervisor_exit() {
    use std::sync::atomic::Ordering;
    for updating in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let paths = SitterPaths::from_data_dir(dir.path());
        // Like the real daemon, stop succeeds when no daemon PID exists.
        preinstall(
            &paths,
            "0.1.0",
            "#!/bin/sh\ncase \"$1\" in stop) exit 0;; serve) exit 7;; *) exit 1;; esac\n",
        );
        let (base, hold, parked) = serve_holdable(Arc::new(Mutex::new(HashMap::new())));
        hold.store(updating, Ordering::SeqCst);
        let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
            let mut owner = spawn_guarded(
                sitter_command(dir.path(), &base)
                    .env(BACKOFF_INITIAL_ENV, "30000")
                    .arg("serve"),
            );
            wait_until(
                "supervisor early lifecycle state",
                Duration::from_secs(10),
                || {
                    if updating {
                        parked.load(Ordering::SeqCst) > 0
                    } else {
                        read_or_empty(&stderr_path(dir.path())).contains("respawning intentd in")
                    }
                },
            );
            assert!(!dir.path().join("intentd.pid").exists());
            let out = background_call(dir.path(), &base, &["stop"]);
            assert!(out.status.success(), "{out:?}");
            assert!(
                owner
                    .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(1)))
                    .unwrap()
                    .expect("stop must wait for supervisor exit")
                    .success(),
                "private stop must exit cleanly so Restart=on-failure / SuccessfulExit=false do not relaunch"
            );
            assert!(!paths.pid_path.exists());
        }));
        hold.store(false, Ordering::SeqCst);
        if let Err(error) = outcome {
            panic::resume_unwind(error);
        }
    }
}

#[test]
fn background_start_stop_exits_cleanly_after_forced_child_cleanup() {
    for starting in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let paths = SitterPaths::from_data_dir(dir.path());
        preinstall(
            &paths,
            "0.1.0",
            r#"#!/bin/sh
case "$1" in
serve)
  trap '' TERM
  echo "$$" > "$INTENTD_DATA_DIR/owned-daemon"
  # // timing-guard: force the supervisor to exercise its bounded child-kill fallback
  while [ -d "$INTENTD_DATA_DIR" ]; do sleep 0.05; done
  ;;
*) exit 1;;
esac
"#,
        );
        let base = dead_url();
        let mut command = sitter_command(dir.path(), &base);
        command.env(KILL_TIMEOUT_ENV, "100").arg("serve");
        if starting {
            command.env(intentd_sitter::startup::STARTING_ENV, "1");
        }
        let mut owner = spawn_guarded(&mut command);
        let daemon_pid = wait_for_recorded_pid(
            "owned daemon",
            Duration::from_secs(10),
            &dir.path().join("owned-daemon"),
        );
        let out = background_call(dir.path(), &base, &["stop"]);
        assert!(out.status.success(), "{out:?}");
        assert!(
            owner
                .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(1)))
                .unwrap()
                .unwrap()
                .success(),
            "private stop must prevent restart-on-failure after forced cleanup (starting={starting})"
        );
        assert!(
            !alive(daemon_pid),
            "stop must confirm the owned daemon exit"
        );
    }
}

#[test]
fn background_start_stop_reports_supervisor_crash_with_live_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let paths = SitterPaths::from_data_dir(dir.path());
    preinstall(
        &paths,
        "0.1.0",
        r#"#!/bin/sh
case "$1" in
serve)
  # The record is the readiness signal the test stops on, so arm the trap
  # first: a forwarded stop must never land before it exists.
  trap 'echo stopping > "$INTENTD_DATA_DIR/stop-seen"' TERM
  echo "$$" > "$INTENTD_DATA_DIR/owned-daemon"
  # // timing-guard: fixture remains alive after TERM until its owned group is killed
  while [ -d "$INTENTD_DATA_DIR" ]; do sleep 0.05; done
  ;;
*) exit 1;;
esac
"#,
    );
    let base = dead_url();
    let owner = spawn_guarded(
        sitter_command(dir.path(), &base)
            .env(KILL_TIMEOUT_ENV, "30000")
            .arg("serve"),
    );
    let daemon_pid = wait_for_recorded_pid(
        "owned daemon",
        Duration::from_secs(10),
        &dir.path().join("owned-daemon"),
    );
    let mut stop = spawn_guarded(
        sitter_command(dir.path(), &base)
            .env(KILL_TIMEOUT_ENV, "500")
            .arg("stop"),
    );
    wait_until(
        "daemon received forwarded stop",
        Duration::from_secs(3),
        || dir.path().join("stop-seen").exists(),
    );
    // Kill only the supervisor. Nothing waits on `owner`, so it stays an
    // unreaped zombie and its process-group id stays reserved: the group
    // (the intentionally surviving daemon) can still be swept below, and the
    // guard's Drop sweeps it on any panic in between.
    send_signal(&owner, "KILL");
    let status = stop
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
        .unwrap()
        .unwrap();
    assert!(
        !status.success(),
        "supervisor crash was mistaken for successful stop"
    );
    assert!(
        alive(daemon_pid),
        "fixture must prove the daemon survived its supervisor"
    );
    // The daemon ignores SIGTERM and loops forever: every run used to leak one
    // under `systemd --user` because the guard reaped the dead supervisor
    // before sweeping its group. Sweep it explicitly and prove it is gone.
    owner
        .signal_group(nix::sys::signal::Signal::SIGKILL)
        .expect("the dead, unreaped supervisor's group still exists");
    drop(owner);
    wait_until(
        "the surviving daemon to be swept",
        Duration::from_secs(5),
        || gone(daemon_pid),
    );
}

// The CLI may reject a request before opening the private socket. That must
// fail the assertion with its output, never leave this fixture blocked in join.
#[track_caller]
fn serve_stop_eof(
    listener: &std::os::unix::net::UnixListener,
    finished: &std::sync::mpsc::Receiver<()>,
) -> bool {
    serve_stop_eof_outcome(listener, finished) == StopEof::Served
}

/// How [`serve_stop_eof`] ended.
#[derive(Debug, PartialEq, Eq)]
enum StopEof {
    /// The CLI connected and got the EOF.
    Served,
    /// The CLI finished (or its signal was dropped) before connecting.
    CliFinished,
    /// The fixture's own hang guard expired first.
    TimedOut,
}

#[track_caller]
fn serve_stop_eof_outcome(
    listener: &std::os::unix::net::UnixListener,
    finished: &std::sync::mpsc::Receiver<()>,
) -> StopEof {
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(15));
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                drop(stream); // Crash before the owned daemon has stopped.
                return StopEof::Served;
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) => panic!("stop fixture accept failed: {error}"),
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return StopEof::TimedOut;
        }
        if finished.recv_timeout(remaining.min(Duration::from_millis(20)))
            != Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        {
            return StopEof::CliFinished;
        }
    }
}

#[test]
fn stop_eof_fixture_finishes_when_cli_exits_before_connecting() {
    for disconnected in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let listener = std::os::unix::net::UnixListener::bind(dir.path().join("stop")).unwrap();
        let (finished, signal) = std::sync::mpsc::channel();
        if !disconnected {
            finished.send(()).unwrap();
        }
        drop(finished);
        // The fixture's deadline also ends it without serving; only the
        // finished signal ends it as CliFinished.
        assert_eq!(
            serve_stop_eof_outcome(&listener, &signal),
            StopEof::CliFinished,
            "fixture ignored the CLI-finished signal (disconnected: {disconnected})"
        );
    }
}

#[test]
fn background_start_stop_rejects_control_eof_without_shutdown_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = background_fixture(dir.path());
    let listener =
        std::os::unix::net::UnixListener::bind(fixture.paths.pid_path.with_extension("stop"))
            .unwrap();
    let owner_dir = tempfile::tempdir().unwrap();
    let owner = background_fixture(owner_dir.path());
    assert!(background_call(owner_dir.path(), &dead_url(), &["start"])
        .status
        .success());
    fs::copy(&owner.paths.pid_path, &fixture.paths.pid_path).unwrap();
    let (finished, signal) = std::sync::mpsc::channel();
    let server = thread::spawn(move || serve_stop_eof(&listener, &signal));
    let out = background_call(dir.path(), &dead_url(), &["stop"]);
    let _ = finished.send(());
    fs::remove_file(&fixture.paths.pid_path).unwrap();
    assert!(
        server.join().unwrap(),
        "stop never reached private control: {out:?}"
    );
    assert!(
        !out.status.success(),
        "early EOF is not confirmed shutdown: {out:?}"
    );
}

#[test]
fn background_start_stop_refuses_foreign_supervisor_pid() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = background_fixture(dir.path());
    let foreign = tempfile::tempdir().unwrap();
    let foreign_fixture = background_fixture(foreign.path());
    let base = dead_url();
    assert!(background_call(foreign.path(), &base, &["start"])
        .status
        .success());
    let record = fs::read(&foreign_fixture.paths.pid_path).unwrap();
    fs::write(&fixture.paths.pid_path, &record).unwrap();
    let out = background_call(dir.path(), &base, &["stop"]);
    // Clear the forged record before either fixture's failure cleanup runs.
    fs::remove_file(&fixture.paths.pid_path).unwrap();
    assert!(
        !out.status.success(),
        "unverified supervisor cannot confirm stop: {out:?}"
    );
    assert_eq!(fs::read(&foreign_fixture.paths.pid_path).unwrap(), record);
    assert!(background_call(foreign.path(), &base, &["status"])
        .status
        .success());
    assert!(background_call(foreign.path(), &base, &["stop"])
        .status
        .success());
}

#[test]
fn background_start_detaches_preserves_options_and_supports_restart_stop() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = background_fixture(dir.path());
    let (base, requests) = serve_recording(Arc::new(Mutex::new(HashMap::new())));
    let out = background_call(
        dir.path(),
        &base,
        &[
            "start",
            "--resume-all",
            "--specialists-dir",
            "with spaces",
            "--sitter-channel=beta",
        ],
    );
    assert!(out.status.success(), "{out:?}");
    let supervisor = read_sitter_pid(&fixture.paths.pid_path).unwrap();
    assert_eq!(nix::unistd::getsid(Some(supervisor)).unwrap(), supervisor);
    assert_eq!(nix::unistd::getpgid(Some(supervisor)).unwrap(), supervisor);
    let first = fs::read_to_string(dir.path().join("daemon-pid")).unwrap();
    let log = read_or_empty(&daemon_log_path(dir.path()));
    assert!(
        log.contains("--resume-all\n--specialists-dir\nwith spaces\n"),
        "{log}"
    );
    assert!(requests
        .lock()
        .unwrap()
        .iter()
        .any(|path| path == BETA_MANIFEST_PATH));
    assert!(background_call(dir.path(), &base, &["status"])
        .status
        .success());
    assert!(background_call(dir.path(), &base, &["start"])
        .status
        .success());
    assert_eq!(
        fs::read_to_string(dir.path().join("daemon-pid")).unwrap(),
        first
    );
    assert!(background_call(dir.path(), &base, &["restart"])
        .status
        .success());
    wait_until("replacement daemon", Duration::from_secs(5), || {
        recorded_pid(&dir.path().join("daemon-pid"))
            .is_some_and(|pid| pid.to_string() != first.trim())
            && dir.path().join("ready").exists()
    });
    assert_eq!(read_sitter_pid(&fixture.paths.pid_path), Some(supervisor));
    assert!(background_call(dir.path(), &base, &["stop"])
        .status
        .success());
    wait_until("supervisor cleanup", Duration::from_secs(5), || {
        !fixture.paths.pid_path.exists()
    });
    // User-requested behavior: restart of a stopped daemon starts it.
    assert!(background_call(dir.path(), &base, &["restart"])
        .status
        .success());
    assert!(background_call(dir.path(), &base, &["status"])
        .status
        .success());
    assert!(background_call(dir.path(), &base, &["stop"])
        .status
        .success());
    wait_until(
        "restarted supervisor cleanup",
        Duration::from_secs(5),
        || !fixture.paths.pid_path.exists(),
    );
}

#[test]
fn concurrent_start_and_restart_claim_one_supervisor_with_stale_pid() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = background_fixture(dir.path());
    let mut dead = spawn_guarded(&mut Command::new("true"));
    dead.wait().unwrap();
    fs::write(&fixture.paths.pid_path, format!("{}\n", dead.id())).unwrap();
    let base = dead_url();
    thread::scope(|scope| {
        let starts: Vec<_> = ["start", "start", "restart", "start"]
            .into_iter()
            .map(|verb| {
                let dir = dir.path();
                let base = &base;
                scope.spawn(move || background_call(dir, base, &[verb]))
            })
            .collect();
        for start in starts {
            let out = start.join().unwrap();
            assert!(out.status.success(), "{out:?}");
        }
    });
    // A concurrent restart may legitimately replace the daemon, but there is
    // still exactly one lifetime owner and subsequent start is a no-op.
    let owner = fs::read_to_string(&fixture.paths.pid_path).unwrap();
    assert!(background_call(dir.path(), &base, &["start"])
        .status
        .success());
    assert_eq!(fs::read_to_string(&fixture.paths.pid_path).unwrap(), owner);
    assert!(background_call(dir.path(), &base, &["stop"])
        .status
        .success());
    wait_until("concurrent owner cleanup", Duration::from_secs(5), || {
        !fixture.paths.pid_path.exists()
    });
}

#[test]
fn background_start_help_invalid_options_and_timeout_leave_no_supervisor() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = background_fixture(dir.path());
    let base = dead_url();
    assert!(background_call(dir.path(), &base, &["start", "--help"])
        .status
        .success());
    assert!(!fixture.paths.pid_path.exists());
    let invalid = background_call(dir.path(), &base, &["start", "--invalid"]);
    assert!(!invalid.status.success(), "{invalid:?}");
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("start.log"));
    assert!(!fixture.paths.pid_path.exists());
    let mut cmd = sitter_command(dir.path(), &base);
    cmd.arg("start")
        .env("FAKE_NO_READY", "1")
        .env(intentd_sitter::readiness::TIMEOUT_ENV, scaled_ms(500))
        .env(KILL_TIMEOUT_ENV, "200");
    let mut child = spawn_guarded(&mut cmd);
    assert!(!child
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(10)))
        .unwrap()
        .unwrap()
        .success());
    assert!(!fixture.paths.pid_path.exists());
    // On a loaded runner the short budget can expire before the supervisor
    // launches or before the fake daemon records its PID (intent-hq/intent#7703),
    // so the record is optional; the survivor check covers every ordering and
    // the next test forces the unrecorded one.
    assert_no_survivors(dir.path(), recorded_pid(&dir.path().join("daemon-pid")));
}

/// Deterministic form of the loaded-runner ordering in intent-hq/intent#7703:
/// the supervisor launches the daemon, but the readiness budget expires before
/// the daemon records its PID. Timeout cleanup must still kill it.
///
/// The fixture's startup hold renews both the start caller's and the
/// supervisor's readiness budgets, so neither deadline can fire while the test
/// waits for the park and scans `/proc`, however late it runs. Releasing only
/// the caller then makes its readiness timeout the one that ends the start.
#[test]
fn background_start_timeout_kills_a_daemon_that_never_recorded_its_pid() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = background_fixture(dir.path());
    fs::write(dir.path().join("hold-startup"), "").unwrap();
    let budget = intentd_test_support::test_timeout(Duration::from_secs(5));
    let mut cmd = sitter_command(dir.path(), &dead_url());
    cmd.arg("start")
        .env("FAKE_PARK_BEFORE_PID", "1")
        .env(
            intentd_sitter::readiness::TIMEOUT_ENV,
            budget.as_millis().to_string(),
        )
        .env(KILL_TIMEOUT_ENV, "200");
    let spawned = Instant::now();
    let mut child = spawn_guarded(&mut cmd);
    let parked = wait_for_recorded_pid(
        "parked daemon launch",
        Duration::from_secs(5),
        &dir.path().join("daemon-parked"),
    );
    // Outlast the unrenewed deadline, so the checks below prove the hold works:
    // without it, timeout cleanup would already have killed the parked daemon.
    let unheld_deadline = budget + intentd_test_support::test_timeout(Duration::from_secs(1));
    wait_until(
        "the unheld readiness deadline to pass",
        Duration::from_secs(10),
        || spawned.elapsed() > unheld_deadline,
    );
    assert!(
        child.try_wait().unwrap().is_none(),
        "held startup replies must keep the start caller waiting"
    );
    // Positive control: the scan sees what the sitter launched, so the
    // survivor check below cannot pass vacuously.
    #[cfg(target_os = "linux")]
    assert!(
        live_processes_with_data_dir(dir.path()).contains(&parked),
        "the scan must see the parked daemon"
    );
    // The supervisor's budget stays held, so the caller's timeout fires first.
    fs::write(dir.path().join("release-caller"), child.id().to_string()).unwrap();
    assert!(!child
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(15)))
        .unwrap()
        .unwrap()
        .success());
    assert!(
        read_or_empty(&stderr_path(dir.path())).contains("startup readiness timed out"),
        "the start caller's readiness timeout must end the start"
    );
    assert!(!fixture.paths.pid_path.exists());
    assert!(!dir.path().join("daemon-pid").exists());
    assert_no_survivors(dir.path(), Some(parked));
}

/// `ms` scaled like every other test wait, as a sitter `*_MS` env value.
fn scaled_ms(ms: u64) -> String {
    intentd_test_support::test_timeout(Duration::from_millis(ms))
        .as_millis()
        .to_string()
}

/// PID recorded in a fake-daemon file; `None` while it is missing or partly
/// written (a kill can land between the shell truncating and writing it).
fn recorded_pid(path: &Path) -> Option<u32> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// Wait for a fake daemon's PID record and return the PID that was read.
/// Waiting for the file to exist is not enough: `>` truncates before it
/// writes, so an existing record can still be empty.
fn wait_for_recorded_pid(what: &str, timeout: Duration, path: &Path) -> u32 {
    let mut pid = None;
    wait_until(what, timeout, || {
        pid = recorded_pid(path);
        pid.is_some()
    });
    pid.expect("wait_until returns only once the record parsed")
}

/// Whether `pid` has exited. An unreaped zombie still answers signal 0, so
/// Linux reads its state instead; elsewhere the caller's wait outlasts the reap.
fn exited(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        match fs::read_to_string(format!("/proc/{pid}/stat")) {
            Err(_) => true,
            Ok(stat) => stat
                .rsplit_once(") ")
                .is_some_and(|(_, fields)| fields.starts_with(['Z', 'X'])),
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        !alive(pid)
    }
}

/// After a failed `start`, wait until the recorded daemon (if any) has exited
/// and, on Linux, no live process carries `data_dir` — which also covers a
/// daemon that never recorded its PID, and the supervisor.
fn assert_no_survivors(data_dir: &Path, daemon: Option<u32>) {
    wait_until(
        "no live process from the timed-out start",
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        || daemon.is_none_or(exited) && no_live_process_with_data_dir(data_dir),
    );
}

#[cfg(target_os = "linux")]
fn no_live_process_with_data_dir(data_dir: &Path) -> bool {
    live_processes_with_data_dir(data_dir).is_empty()
}

/// Without `/proc`, only a recorded PID can be checked.
#[cfg(not(target_os = "linux"))]
fn no_live_process_with_data_dir(_data_dir: &Path) -> bool {
    true
}

/// PIDs of live processes whose environment carries `DATA_DIR_ENV=<data_dir>`,
/// which every process a sitter launches for that data dir inherits. Zombies
/// expose an empty environ, so exited-but-unreaped processes do not count;
/// vanished and unreadable PIDs are skipped. Unlike reaping with
/// `waitpid(-1)`, this never steals another in-process test's child status.
#[cfg(target_os = "linux")]
fn live_processes_with_data_dir(data_dir: &Path) -> Vec<u32> {
    use std::os::unix::ffi::OsStrExt;
    let mut marker = format!("{DATA_DIR_ENV}=").into_bytes();
    marker.extend_from_slice(data_dir.as_os_str().as_bytes());
    fs::read_dir("/proc")
        .unwrap()
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse::<u32>().ok())
        .filter(|pid| {
            fs::read(format!("/proc/{pid}/environ"))
                .is_ok_and(|environ| environ.split(|byte| *byte == 0).any(|var| var == marker))
        })
        .collect()
}

#[test]
fn background_start_timeout_cancels_a_stalled_initial_update() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = background_fixture(dir.path());
    let (base, stalled) = serve_stallable(Arc::new(Mutex::new(HashMap::new())));
    stalled.store(true, std::sync::atomic::Ordering::SeqCst);
    let mut cmd = sitter_command(dir.path(), &base);
    cmd.arg("start")
        .env(intentd_sitter::readiness::TIMEOUT_ENV, "300")
        .env(KILL_TIMEOUT_ENV, "100");
    let mut child = spawn_guarded(&mut cmd);
    assert!(!child
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
        .unwrap()
        .unwrap()
        .success());
    assert!(!fixture.paths.pid_path.exists());
    assert!(!dir.path().join("daemon-pid").exists());
}

#[test]
fn restart_clean_stopped_instance_and_start_with_foreground_owner() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = background_fixture(dir.path());
    let base = dead_url();
    assert!(background_call(dir.path(), &base, &["restart"])
        .status
        .success());
    assert!(background_call(dir.path(), &base, &["stop"])
        .status
        .success());
    wait_until("stopped restart", Duration::from_secs(5), || {
        !fixture.paths.pid_path.exists()
    });

    // Existing foreground supervision retains its session and PID.
    let mut foreground = spawn_guarded(sitter_command(dir.path(), &base).arg("serve"));
    wait_until("foreground readiness", Duration::from_secs(5), || {
        dir.path().join("ready").exists()
    });
    let pid = fs::read_to_string(dir.path().join("daemon-pid")).unwrap();
    assert!(background_call(dir.path(), &base, &["start"])
        .status
        .success());
    assert_eq!(
        fs::read_to_string(dir.path().join("daemon-pid")).unwrap(),
        pid
    );
    assert_eq!(
        read_sitter_pid(&fixture.paths.pid_path).unwrap().as_raw(),
        foreground.id().cast_signed()
    );
    assert!(background_call(dir.path(), &base, &["stop"])
        .status
        .success());
    assert!(foreground
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
        .unwrap()
        .unwrap()
        .success());
}

#[test]
fn start_and_restart_do_not_duplicate_an_unsupervised_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = background_fixture(dir.path());
    let mut cmd = Command::new(fixture.paths.daemon_binary("0.1.0"));
    cmd.arg("serve")
        .env(DATA_DIR_ENV, dir.path())
        .env(FAKE_DAEMON_LOG, daemon_log_path(dir.path()));
    let mut daemon = spawn_guarded(&mut cmd);
    wait_until("unsupervised readiness", Duration::from_secs(5), || {
        dir.path().join("ready").exists()
    });
    for verb in ["start", "restart"] {
        assert!(background_call(dir.path(), &dead_url(), &[verb])
            .status
            .success());
        assert!(!fixture.paths.pid_path.exists());
    }
    daemon.signal(nix::sys::signal::Signal::SIGTERM).unwrap();
    assert!(daemon
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
        .unwrap()
        .unwrap()
        .success());
}

/// Subreaping keeps the orphan's PID reserved until the test reaps it, making
/// both the cleanup guard and the liveness assertion independent of init timing.
#[cfg(target_os = "linux")]
fn supervisor_death_during_startup(ready: bool) {
    use nix::sys::signal::Signal;
    use nix::sys::wait::{waitid, waitpid, Id, WaitPidFlag, WaitStatus};

    struct AdoptedDaemon(Pid, Pid);
    impl Drop for AdoptedDaemon {
        fn drop(&mut self) {
            // This adopted child remains unreaped until this guard releases it.
            if waitid(
                Id::Pid(self.0),
                WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT,
            )
            .is_ok()
            {
                let _ = nix::sys::signal::killpg(self.1, Signal::SIGKILL);
                // Reap every adopted member of this private session, including
                // a shell fixture's short-lived sleep child.
                while waitpid(Pid::from_raw(-self.1.as_raw()), None).is_ok() {}
            }
        }
    }

    nix::sys::prctl::set_child_subreaper(true).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let fixture = background_fixture(dir.path());
    let mut unrelated = spawn_guarded(Command::new("sh").args(["-c", "exec sleep 60"])); // timing-guard: unrelated sentinel lives until its guard kills it
    let mut command = sitter_command(dir.path(), &dead_url());
    command
        .arg("start")
        .env("FAKE_NO_READY", "1")
        .env(intentd_sitter::readiness::TIMEOUT_ENV, "5000")
        .env(KILL_TIMEOUT_ENV, "100");
    let mut caller = spawn_guarded(&mut command);
    let daemon = wait_for_recorded_pid(
        "owned daemon launch",
        Duration::from_secs(5),
        &dir.path().join("daemon-pid"),
    );
    caller.signal(Signal::SIGSTOP).unwrap();
    let daemon = Pid::from_raw(daemon.cast_signed());
    let supervisor = read_sitter_pid(&fixture.paths.pid_path).unwrap();
    kill(supervisor, Signal::SIGKILL).unwrap();
    wait_until("orphan adoption", Duration::from_secs(5), || {
        waitid(
            Id::Pid(daemon),
            WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT,
        )
        .is_ok()
    });
    let _orphan = AdoptedDaemon(daemon, supervisor);
    if ready {
        fs::write(dir.path().join("ready"), daemon.to_string()).unwrap();
    }
    caller.signal(Signal::SIGCONT).unwrap();
    let status = caller
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(10)))
        .unwrap()
        .unwrap();
    wait_until("owned orphan termination", Duration::from_secs(1), || {
        waitid(
            Id::Pid(daemon),
            WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT,
        )
        .is_ok_and(|status| status != WaitStatus::StillAlive)
    });
    assert!(
        !status.success(),
        "a dead supervisor cannot count as a ready supervised launch"
    );
    assert!(
        unrelated.try_wait().unwrap().is_none(),
        "cleanup must not signal unrelated sessions"
    );
    assert!(
        !fixture.paths.pid_path.exists(),
        "dead owned PID record must be removed"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn background_start_rejects_and_cleans_ready_orphan_after_supervisor_death() {
    supervisor_death_during_startup(true);
}

#[cfg(target_os = "linux")]
#[test]
fn background_start_cleans_unready_orphan_after_supervisor_death() {
    supervisor_death_during_startup(false);
}

/// Status stays byte-for-byte unchanged while the real sitter owns a live child.
fn indexing_fixture(dir: &Path) -> BackgroundFixture {
    let fixture = background_fixture(dir);
    let binary = fixture.paths.daemon_binary("0.1.0");
    let source = fs::read_to_string(&binary).unwrap().replace(
        "echo '{\"version\":\"0.1.0\"}'",
        r#"if [ ! -f "$INTENTD_DATA_DIR/release-indexing" ]; then
      echo probe >> "$INTENTD_DATA_DIR/probes"
      test ! -f "$INTENTD_DATA_DIR/lost" || exit 1
      if [ -f "$INTENTD_DATA_DIR/failed" ]; then
        echo '{"code":-32012,"message":"Daemon startup failed","data":{"code":"daemon-startup-failed","retryable":false,"startup":{"startupStatus":1,"attemptId":"boot-a","phase":"failed","elapsedMs":10,"phaseElapsedMs":0,"progressAgeMs":0,"failure":{"code":"startup-failed","message":"Daemon startup failed. Check daemon logs."}}}}' >&2
      else
        echo '{"code":-32012,"message":"Daemon not ready","data":{"code":"daemon-not-ready","retryable":true,"retryAfterMs":1000,"startup":{"startupStatus":1,"attemptId":"boot-a","phase":"indexing","elapsedMs":10,"phaseElapsedMs":10,"progressAgeMs":10,"retryAfterMs":1000,"progress":{"completedNotes":0,"totalNotes":1,"processedSourceBytes":0,"totalSourceBytes":100}}}}' >&2
      fi
      echo 'Error: rpc error' >&2
      exit 1
    fi
    echo '{"version":"0.1.0"}'"#,
    );
    fs::write(binary, source).unwrap();
    fixture
}

fn live_indexing_deadline_case(detached: bool, terminal: &str) {
    let dir = tempfile::tempdir().unwrap();
    let fixture = indexing_fixture(dir.path());
    let base = dead_url();
    let mut cmd = sitter_command(dir.path(), &base);
    cmd.arg(if detached { "start" } else { "serve" })
        .env(intentd_sitter::readiness::TIMEOUT_ENV, "800")
        .env(KILL_TIMEOUT_ENV, "100");
    if !detached {
        cmd.env(intentd_sitter::startup::STARTING_ENV, "1");
    }
    let mut child = spawn_guarded(&mut cmd);
    wait_until("first indexing probe", Duration::from_secs(5), || {
        dir.path().join("probes").exists()
    });
    let started = Instant::now();
    wait_until(
        "live indexing beyond original deadline",
        Duration::from_secs(5),
        || {
            assert!(
                child.try_wait().unwrap().is_none(),
                "startup exited while indexing still answered"
            );
            started.elapsed() > Duration::from_millis(1800)
        },
    );
    assert!(fixture.paths.pid_path.exists());
    assert!(
        fs::read_to_string(dir.path().join("probes"))
            .unwrap()
            .lines()
            .count()
            > 3
    );
    if terminal != "ready" {
        if terminal == "cancel" {
            assert!(background_call(dir.path(), &base, &["stop"])
                .status
                .success());
        } else {
            fs::write(dir.path().join(terminal), "stop answering starting").unwrap();
        }
        let exit = child
            .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
            .unwrap()
            .unwrap();
        assert_eq!(
            exit.success(),
            terminal == "cancel" && !detached,
            "{terminal}, detached={detached}"
        );
        wait_until("owned startup cleanup", Duration::from_secs(5), || {
            !fixture.paths.pid_path.exists()
        });
        let pid = fs::read_to_string(dir.path().join("daemon-pid"))
            .unwrap()
            .trim()
            .parse::<i32>()
            .unwrap();
        assert_eq!(kill(Pid::from_raw(pid), None), Err(Errno::ESRCH));
        if terminal == "failed" {
            let logs = read_or_empty(&stderr_path(dir.path()))
                + &read_or_empty(&fixture.paths.sitter_dir.join("start.log"));
            assert!(logs.contains("daemon startup failed"), "{logs}");
        }
        return;
    }
    fs::write(dir.path().join("release-indexing"), "ready").unwrap();
    if detached {
        assert!(child
            .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
            .unwrap()
            .unwrap()
            .success());
    }
    assert!(background_call(dir.path(), &base, &["stop"])
        .status
        .success());
}

#[test]
fn live_indexing_concurrent_stop_during_first_probe_never_relaunches() {
    for contended in [true, false] {
        stop_during_probe_case(contended);
    }
}

fn stop_during_probe_case(contended: bool) {
    let dir = tempfile::tempdir().unwrap();
    let fixture = indexing_fixture(dir.path());
    let binary = fixture.paths.daemon_binary("0.1.0");
    let source = fs::read_to_string(&binary).unwrap().replace(
        "call|status)",
        r#"call|status)
    if [ "${BLOCK_START_PROBE:-}" = 1 ]; then
      touch "$INTENTD_DATA_DIR/probe-parked"
      # // timing-guard: deterministic probe barrier released after real stop
      while [ ! -f "$INTENTD_DATA_DIR/probe-release" ]; do sleep 0.01; done
    fi"#,
    );
    fs::write(binary, source).unwrap();
    let base = dead_url();
    let command = || {
        let mut command = sitter_command(dir.path(), &base);
        command
            .arg("start")
            .env(intentd_sitter::readiness::TIMEOUT_ENV, "5000")
            .env(KILL_TIMEOUT_ENV, "100");
        command
    };
    let mut first = spawn_guarded(&mut command());
    wait_until("owned indexing", Duration::from_secs(5), || {
        dir.path().join("probes").exists()
    });
    if !contended {
        fs::write(
            dir.path().join("release-indexing"),
            "ready before second start",
        )
        .unwrap();
        assert!(first
            .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
            .unwrap()
            .unwrap()
            .success());
    }
    let mut second_command = command();
    second_command.env("BLOCK_START_PROBE", "1");
    let mut second = spawn_guarded(&mut second_command);
    wait_until(
        "contender first probe barrier",
        Duration::from_secs(5),
        || dir.path().join("probe-parked").exists(),
    );
    assert!(background_call(dir.path(), &base, &["stop"])
        .status
        .success());
    if contended {
        assert!(!first
            .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
            .unwrap()
            .unwrap()
            .success());
    }
    fs::write(dir.path().join("probe-release"), "resume after stop").unwrap();
    assert!(!second
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(7)))
        .unwrap()
        .unwrap()
        .success());
    assert_eq!(
        read_or_empty(&daemon_log_path(dir.path()))
            .lines()
            .filter(|line| line.starts_with("spawn "))
            .count(),
        1,
        "stop must not be undone by contender"
    );
    assert!(!fixture.paths.pid_path.exists());
}

#[test]
fn live_indexing_concurrent_start_without_status_is_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = indexing_fixture(dir.path());
    let file = fs::File::create(fixture.paths.sitter_dir.join("start.lock")).unwrap();
    let _lock = nix::fcntl::Flock::lock(file, nix::fcntl::FlockArg::LockExclusiveNonblock).unwrap();
    let mut command = sitter_command(dir.path(), &dead_url());
    command
        .arg("start")
        .env(intentd_sitter::readiness::TIMEOUT_ENV, "800");
    let mut child = spawn_guarded(&mut command);
    assert!(!child
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
        .unwrap()
        .unwrap()
        .success());
    assert!(!fixture.paths.pid_path.exists());
    assert!(read_or_empty(&daemon_log_path(dir.path())).is_empty());
}

#[test]
fn live_indexing_concurrent_start_waits_for_owner_and_real_readiness() {
    for terminal in ["ready", "lost", "failed", "cancel"] {
        let dir = tempfile::tempdir().unwrap();
        let fixture = indexing_fixture(dir.path());
        let base = dead_url();
        let launch = || {
            let mut command = sitter_command(dir.path(), &base);
            command
                .arg("start")
                .env(intentd_sitter::readiness::TIMEOUT_ENV, "800")
                .env(KILL_TIMEOUT_ENV, "100");
            spawn_guarded(&mut command)
        };
        let mut first = launch();
        wait_until("owner indexing", Duration::from_secs(5), || {
            dir.path().join("probes").exists()
        });
        let owner = fs::read_to_string(&fixture.paths.pid_path).unwrap();
        let mut second = launch();
        let started = Instant::now();
        wait_until(
            "both callers beyond deadline",
            Duration::from_secs(5),
            || {
                assert!(
                    first.try_wait().unwrap().is_none(),
                    "owner exited: {terminal}"
                );
                assert!(
                    second.try_wait().unwrap().is_none(),
                    "contender exited: {terminal}"
                );
                assert_eq!(fs::read_to_string(&fixture.paths.pid_path).unwrap(), owner);
                started.elapsed() > Duration::from_millis(1800)
            },
        );
        match terminal {
            "ready" => fs::write(dir.path().join("release-indexing"), "ready").unwrap(),
            "cancel" => assert!(background_call(dir.path(), &base, &["stop"])
                .status
                .success()),
            _ => fs::write(dir.path().join(terminal), "stop answering").unwrap(),
        }
        for caller in [&mut first, &mut second] {
            assert_eq!(
                caller
                    .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
                    .unwrap()
                    .unwrap()
                    .success(),
                terminal == "ready",
                "{terminal}"
            );
        }
        assert_eq!(
            read_or_empty(&daemon_log_path(dir.path()))
                .lines()
                .filter(|line| line.starts_with("spawn "))
                .count(),
            1,
            "a contending caller must never spawn a replacement: {terminal}"
        );
        if terminal == "ready" {
            assert_eq!(fs::read_to_string(&fixture.paths.pid_path).unwrap(), owner);
            assert!(background_call(dir.path(), &base, &["stop"])
                .status
                .success());
        }
        wait_until("single owner cleaned", Duration::from_secs(5), || {
            !fixture.paths.pid_path.exists()
        });
    }
}

#[test]
fn live_indexing_preserves_outer_start_deadline_until_real_ready() {
    live_indexing_deadline_case(true, "ready");
}

#[test]
fn live_indexing_preserves_supervisor_deadline_until_real_ready() {
    live_indexing_deadline_case(false, "ready");
}

#[test]
fn live_indexing_lost_failed_and_cancelled_startup_clean_owned_children() {
    for detached in [true, false] {
        for terminal in ["lost", "failed", "cancel"] {
            live_indexing_deadline_case(detached, terminal);
        }
    }
}

#[test]
fn live_indexing_existing_unsupervised_owner_is_never_replaced_or_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = indexing_fixture(dir.path());
    let mut command = Command::new(fixture.paths.daemon_binary("0.1.0"));
    command
        .arg("serve")
        .env(DATA_DIR_ENV, dir.path())
        .env(FAKE_DAEMON_LOG, daemon_log_path(dir.path()));
    let mut daemon = spawn_guarded(&mut command);
    wait_until("unsupervised indexing", Duration::from_secs(5), || {
        dir.path().join("ready").exists()
    });
    let base = dead_url();
    let mut command = sitter_command(dir.path(), &base);
    command
        .arg("start")
        .env(intentd_sitter::readiness::TIMEOUT_ENV, "800");
    let mut caller = spawn_guarded(&mut command);
    let started = Instant::now();
    wait_until(
        "existing indexing exceeds silence budget",
        Duration::from_secs(5),
        || {
            assert!(caller.try_wait().unwrap().is_none());
            assert!(daemon.try_wait().unwrap().is_none());
            assert!(
                !fixture.paths.pid_path.exists(),
                "must not spawn a duplicate supervisor"
            );
            started.elapsed() > Duration::from_millis(1800)
        },
    );
    fs::write(dir.path().join("lost"), "disconnected").unwrap();
    assert!(!caller
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
        .unwrap()
        .unwrap()
        .success());
    assert!(
        daemon.try_wait().unwrap().is_none(),
        "cannot stop another owner on timeout"
    );
    daemon.signal(nix::sys::signal::Signal::SIGTERM).unwrap();
    assert!(daemon
        .wait_with_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
        .unwrap()
        .is_some());
}
