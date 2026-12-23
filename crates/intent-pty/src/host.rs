//! The unified PTY host (§12.1): spawn, attach (back-fill + live tail), write
//! (serialized stdin), resize, signal, and scope-scoped kill with no orphans.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
#[cfg(all(test, unix))]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use portable_pty::{
    native_pty_system, Child, ChildKiller, CommandBuilder, MasterPty, PtyPair,
    PtySize as PortablePtySize, SlavePty,
};
use tokio::sync::broadcast;

use intent_core::{Error, Result};

use crate::scrollback::{LineSnapshot, OutputChunk, Scrollback, DEFAULT_SCROLLBACK_BYTES};

#[cfg(any(windows, test))]
mod conpty_startup;
mod id_lease;
mod remote;
#[cfg(unix)]
mod unix_io;

pub use remote::{RemotePty, RemoteSpec};

/// Broadcast backlog of output chunks buffered per subscriber before lagging.
const FANOUT_CAPACITY: usize = 2048;
/// Read chunk size for the PTY reader loop.
const READ_CHUNK: usize = 8192;
/// Grace period between SIGTERM and SIGKILL during teardown (mirrors M5).
/// Defined on every platform so callers can budget for a teardown; only
/// Unix teardown waits it.
pub const TERM_GRACE: Duration = Duration::from_secs(2);
/// Poll interval while waiting for a signalled child to exit.
const REAP_POLL: Duration = Duration::from_millis(20);
/// Poll interval while the exit watcher waits for the reader to drain the
/// master queue after the child has been reaped (monorepo#587).
const DRAIN_POLL: Duration = Duration::from_millis(5);
/// Upper bound on that drain wait: the child is already dead, so the queue is
/// finite and normally empties within a few reads — the bound only guards
/// against a wedged reader keeping the held slave fd open forever.
const DRAIN_GRACE: Duration = Duration::from_secs(5);
/// Default bound on [`PtyHost::wait_exit`]'s wait for output EOF after the
/// reap: a copy of the terminal that outlives the child (a background job)
/// keeps the reader open, and must not hold the exit back for long.
pub const OUTPUT_EOF_WAIT: Duration = Duration::from_secs(2);
/// Cap on the chunks [`PtyHost::wait_exit`] collects from a live receiver,
/// so a straggler that keeps writing cannot hold the exit or grow the tail
/// without bound.
const EXIT_TAIL_MAX_CHUNKS: usize = 4096;
/// Attempt budget for `openpty`: transient pty/fd-pool exhaustion (e.g.
/// EMFILE/ENFILE-class errors under heavy parallel load — monorepo#653)
/// usually clears within milliseconds as other PTYs close, so a short
/// backed-off retry rides it out. A persistent failure still surfaces as the
/// same `Internal` error after the last attempt.
const OPENPTY_ATTEMPTS: u32 = 8;
/// Initial backoff between `openpty` attempts; doubles per retry up to
/// [`OPENPTY_BACKOFF_CAP`] (~0.8s worst-case total across all attempts).
const OPENPTY_BACKOFF: Duration = Duration::from_millis(10);
/// Ceiling for the per-attempt `openpty` backoff.
const OPENPTY_BACKOFF_CAP: Duration = Duration::from_millis(250);

/// Opaque identifier for a spawned PTY, unique within a [`PtyHost`] and, once
/// [`PtyHost::persist_ids_in`] is called, across hosts sharing a data dir.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, PartialOrd, Ord)]
pub struct PtyId(u64);

impl std::fmt::Display for PtyId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "pty-{}", self.0)
    }
}

impl PtyId {
    /// Parse the `pty-{n}` [`Display`](std::fmt::Display) form back into a
    /// `PtyId` (the wire id used by `terminal.*` / ACP `terminal/*`). Returns
    /// `None` for any other shape.
    pub fn parse(s: &str) -> Option<PtyId> {
        s.strip_prefix("pty-")
            .and_then(|n| n.parse::<u64>().ok())
            .map(PtyId)
    }
}

/// Visible terminal dimensions in character cells.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PtySize {
    pub rows: u16,
    pub cols: u16,
}

impl Default for PtySize {
    fn default() -> Self {
        Self { rows: 24, cols: 80 }
    }
}

impl PtySize {
    fn to_portable(self) -> PortablePtySize {
        PortablePtySize {
            rows: self.rows,
            cols: self.cols,
            pixel_width: 0,
            pixel_height: 0,
        }
    }
}

/// A terminated PTY child's exit status. `signal` is unavailable through the
/// `portable-pty` child abstraction, so only `exit_code` is populated; callers
/// that need richer parity treat a non-success code as the failure indicator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PtyExit {
    /// The raw process exit code as reported by the platform. When
    /// `observed` is `false` this is the placeholder failure code
    /// [`PtyExit::UNOBSERVABLE_CODE`], not anything the child reported.
    pub exit_code: u32,
    /// Whether the process exited successfully (code 0).
    pub success: bool,
    /// Whether the platform actually reported the status. `false` when the
    /// child is gone but its status could not be read — `waitpid` failed
    /// (e.g. `ECHILD` after an out-of-band reap) — so the exit is terminal but
    /// its real code is unknown; callers surface it as unobservable rather
    /// than trusting `exit_code`.
    pub observed: bool,
    /// Whether the workload memory limit killed a process in this PTY's leaf
    /// cgroup and the process did not succeed (intent-hq/intent#9809).
    pub memory_limit: bool,
}

impl PtyExit {
    /// Placeholder `exit_code` for an exit whose status could not be read.
    pub const UNOBSERVABLE_CODE: u32 = 1;

    /// The terminal-but-unobservable exit: the child is gone, its status is
    /// not readable, and consumers must not wait for it any longer.
    #[must_use]
    pub const fn unobservable() -> Self {
        Self {
            exit_code: Self::UNOBSERVABLE_CODE,
            success: false,
            observed: false,
            memory_limit: false,
        }
    }
}

/// How [`PtyHost::wait_exit`] ends a run once the child is reaped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExitWait {
    /// Longest wait for the output to reach EOF after the reap; `None` waits
    /// until EOF, which a kill always brings.
    pub output_eof: Option<Duration>,
    /// End process-group members that outlived the child before the EOF
    /// wait (monorepo#1300), so their copy of the terminal cannot hold the
    /// output open and no process outlives the run.
    pub reap_group: bool,
}

impl ExitWait {
    /// A script or setup run: end the group's stragglers, then wait up to
    /// [`OUTPUT_EOF_WAIT`] for EOF.
    pub const SCRIPT: Self = Self {
        output_eof: Some(OUTPUT_EOF_WAIT),
        reap_group: true,
    };

    /// An interactive terminal: a background job the user started keeps
    /// running. Unix only waits for EOF: a `ConPTY` reader reaches EOF only
    /// at teardown, so on Windows the wait would always run to its bound.
    pub const TERMINAL: Self = Self {
        output_eof: Some(if cfg!(unix) {
            OUTPUT_EOF_WAIT
        } else {
            Duration::ZERO
        }),
        reap_group: false,
    };
}

/// A finished run from [`PtyHost::wait_exit`]: the exit, with the output
/// that was still on the caller's live receiver.
#[derive(Debug)]
pub struct ExitTail {
    /// The latched exit; `None` when the host no longer tracks the PTY.
    pub exit: Option<PtyExit>,
    /// Live output not yet consumed, in order.
    pub output: Vec<TailOutput>,
}

/// One item of [`ExitTail::output`].
#[derive(Debug)]
pub enum TailOutput {
    /// An output chunk.
    Chunk(Arc<OutputChunk>),
    /// The receiver lagged here and skipped chunks.
    Lagged,
}

/// A signal to deliver to a PTY's process group.
#[derive(Clone, Copy, Debug)]
pub enum PtySignal {
    /// SIGINT — the Ctrl-C interrupt.
    Interrupt,
    /// SIGTERM — graceful termination request.
    Terminate,
    /// SIGKILL — unconditional kill.
    Kill,
}

/// Inputs for spawning a PTY. Both terminals and scripts use this shape.
#[derive(Clone, Debug)]
pub struct SpawnSpec {
    /// Lifetime scope (e.g. a session or workspace id); kill the scope to kill
    /// this PTY along with its peers.
    pub scope: String,
    /// Program to execute (argv[0]).
    pub command: String,
    /// Arguments passed to the program.
    pub args: Vec<String>,
    /// Working directory; inherits the daemon's cwd when `None`.
    pub cwd: Option<PathBuf>,
    /// Environment overrides layered onto the inherited environment.
    pub env: Vec<(String, String)>,
    /// Environment variable names to remove from the inherited environment.
    /// The overlay in `env` can only add/override keys, so scrubbing an
    /// inherited var (e.g. `npm_config_prefix`, which breaks nvm) needs an
    /// explicit removal applied via `CommandBuilder::env_remove`.
    pub env_remove: Vec<String>,
    /// Initial terminal size.
    pub size: PtySize,
    /// Scrollback retention budget in bytes.
    pub scrollback_bytes: usize,
    /// Optional display name surfaced through `terminal.list` (e.g. "Setup
    /// Script"); `None` for unnamed terminals.
    pub name: Option<String>,
    /// Whether this PTY is surfaced through `terminal.list`. Script-owned PTYs
    /// set this false because scripts have their own list/runtime UI.
    pub listed: bool,
    /// Optional lossless copy of the output: called on the reader thread with
    /// every chunk, in order, before it reaches scrollback or subscribers.
    pub output_sink: Option<OutputSink>,
    /// Optional stateful byte-stream transform applied to raw PTY output on the
    /// reader thread BEFORE bytes reach `output_sink`, scrollback, or live
    /// subscribers (e.g. streaming secret redaction).
    pub output_filter: Option<OutputFilter>,
    /// The workload this PTY runs (intent-hq/intent#9809): the child joins its
    /// memory-limited leaf cgroup through the `cgroup-exec` shim and starts at
    /// the workload's CPU priority. `None` spawns the command directly.
    pub workload: Option<intent_core::workload::Workload>,
}

/// Receives every output chunk of one PTY on its blocking reader thread, in
/// order and before fan-out, so it never lags or drops like a live
/// subscriber can. Blocking work (e.g. file writes) is fine here; it only
/// slows that PTY's reader. The sink is dropped when the reader thread ends.
#[derive(Clone)]
pub struct OutputSink(Arc<Mutex<SinkFn>>);

type SinkFn = dyn FnMut(&[u8]) + Send;

impl OutputSink {
    /// Wrap a chunk callback.
    pub fn new(f: impl FnMut(&[u8]) + Send + 'static) -> Self {
        Self(Arc::new(Mutex::new(f)))
    }

    fn write(&self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        let mut f = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (*f)(bytes);
    }
}

impl std::fmt::Debug for OutputSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OutputSink")
    }
}

/// Stateful byte-stream transform applied to PTY output in order before it
/// reaches `OutputSink`, scrollback, or live subscribers.
pub trait OutputTransform: Send + 'static {
    /// Transform one chunk of raw PTY bytes; implementations may hold back
    /// trailing bytes that could complete a cross-chunk match.
    fn push(&mut self, bytes: &[u8]) -> Vec<u8>;

    /// Flush any held trailing bytes at EOF.
    fn finish(&mut self) -> Vec<u8>;
}

/// Shared handle to an [`OutputTransform`] applied on the PTY reader thread
/// (or remote output path) ahead of every egress surface.
#[derive(Clone)]
pub struct OutputFilter(Arc<Mutex<Box<dyn OutputTransform>>>);

impl OutputFilter {
    /// Wrap a stateful byte-stream transform.
    pub fn new(transform: impl OutputTransform) -> Self {
        Self(Arc::new(Mutex::new(Box::new(transform))))
    }

    pub(crate) fn push(&self, bytes: &[u8]) -> Vec<u8> {
        let mut transform = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        transform.push(bytes)
    }

    pub(crate) fn finish(&self) -> Vec<u8> {
        let mut transform = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        transform.finish()
    }
}

impl std::fmt::Debug for OutputFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OutputFilter")
    }
}

impl SpawnSpec {
    /// A spec for `command` in `scope` with default size and scrollback.
    pub fn new(scope: impl Into<String>, command: impl Into<String>) -> Self {
        Self {
            scope: scope.into(),
            command: command.into(),
            args: Vec::new(),
            cwd: None,
            env: Vec::new(),
            env_remove: Vec::new(),
            size: PtySize::default(),
            scrollback_bytes: DEFAULT_SCROLLBACK_BYTES,
            name: None,
            listed: true,
            output_sink: None,
            output_filter: None,
            workload: None,
        }
    }
}

/// A client's view onto a PTY: the recent history to render first, then a live
/// receiver tailing every subsequent output chunk (§12.1 back-fill-then-tail).
pub struct Attachment {
    /// Recent scrollback captured at attach time, to be written before tailing.
    pub backlog: OutputChunk,
    /// Live output stream; each item is a shared output chunk.
    pub live: broadcast::Receiver<Arc<OutputChunk>>,
}

/// Scrollback + broadcast guarded together so attach (snapshot + subscribe) and
/// the reader (append + send) are atomic relative to each other — guaranteeing a
/// late subscriber sees each chunk exactly once (history XOR live, never both).
struct Fanout {
    eof: bool,
    eof_notify: Arc<tokio::sync::Notify>,
    framing: intent_core::script_output::LineDecoder,
    scrollback: Scrollback,
    tx: broadcast::Sender<Arc<OutputChunk>>,
}

/// A point-in-time view of a tracked PTY's metadata (`terminal.list` /
/// `terminal.readOutput`). `cwd` is the working directory resolved at spawn;
/// `alive` reflects whether the child has not yet exited; `name` is the
/// optional display name given at spawn (`SpawnSpec::name`).
#[derive(Clone, Debug)]
pub struct PtyInfo {
    /// Lifetime scope the PTY was spawned under (workspace or session id).
    pub scope: String,
    /// Working directory resolved at spawn, if one could be determined.
    pub cwd: Option<String>,
    /// Whether the child process has not yet exited.
    pub alive: bool,
    /// Display name given at spawn, if any (`SpawnSpec::name`).
    pub name: Option<String>,
    /// Foreground program state last seen by [`PtyHost::refresh_process`].
    pub process: PtyProcess,
    /// Where a remote terminal runs, as JSON text (`RemoteSpec::target`);
    /// `None` for local terminals and home ones.
    pub target: Option<String>,
}

/// The program a PTY's user is running, as seen through its foreground
/// process group. The spawned process itself (the shell) never counts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PtyProcess {
    /// Name of the foreground process group leader; `None` while only the
    /// spawned process holds the foreground.
    pub foreground: Option<String>,
    /// The most recent program that has since left the foreground.
    pub last: Option<String>,
}

struct PtySession {
    scope: String,
    /// Display name given at spawn (`SpawnSpec::name`), if any.
    name: Option<String>,
    /// `RemoteSpec::target`; `None` for local PTYs.
    target: Option<String>,
    /// Foreground program state, updated by [`PtyHost::refresh_process`].
    process: Mutex<PtyProcess>,
    /// Whether this PTY is surfaced through `terminal.list`.
    listed: bool,
    /// Working directory resolved at spawn (`spec.cwd`, else the daemon's cwd).
    cwd: Option<String>,
    pid: Option<u32>,
    master: Mutex<Option<Box<dyn MasterPty + Send>>>,
    /// Parent-side slave end, held open until the child is reaped and the
    /// reader has drained the master queue (monorepo#587): if the child's exit
    /// closed the *last* slave fd, macOS would discard any PTY output the
    /// reader had not yet read — a fast-exiting child's entire output could be
    /// lost. The exit watcher (or teardown) takes it so the reader still
    /// observes EOF and its thread exits.
    slave: Mutex<Option<Box<dyn SlavePty + Send>>>,
    writer: Arc<Mutex<Box<dyn Write + Send>>>,
    child: Mutex<Box<dyn Child + Send + Sync>>,
    killer: Mutex<Box<dyn ChildKiller + Send + Sync>>,
    fanout: Arc<Mutex<Fanout>>,
    reader: Mutex<Option<JoinHandle<()>>>,
    /// Ask the Unix reader, writer, and exit watcher to wake and stop without
    /// waiting for EOF. `None` for remote terminals that have no local Unix I/O.
    #[cfg(unix)]
    stop_reader: Option<Arc<unix_io::CancelSignal>>,
    /// Exit watcher thread: reaps the child, then releases `slave` once the
    /// reader has drained the queue (see `exit_watch_loop`).
    watcher: Mutex<Option<JoinHandle<()>>>,
    /// True while `exit_watch_loop` is running and responsible for notifying
    /// [`Self::exit_notify`] when the child exits.
    exit_watch_active: AtomicBool,
    /// Set for a terminal whose process runs on another machine (see
    /// `remote.rs`).
    remote: Option<remote::RemoteHandle>,
    /// Cached exit status, latched the first time the child is observed exited so
    /// it survives later teardown/removal (the `portable-pty` child only yields
    /// its status once).
    exit: Mutex<Option<PtyExit>>,
    /// Wakes async exit waiters (`wait_exit` / `wait`) once an exit is latched
    /// or `exit_watch_loop` terminates.
    exit_notify: Arc<tokio::sync::Notify>,
    /// The workload's leaf cgroup, when contained (intent-hq/intent#9809).
    leaf: Option<intent_core::workload::Leaf>,
    #[cfg(all(test, unix))]
    reader_waits: Arc<AtomicUsize>,
    #[cfg(all(test, unix))]
    watcher_waits: AtomicUsize,
}

/// Latch and return a session's exit status: returns the cached value, or polls
/// the child once (non-blocking) and caches the result when it has exited.
///
/// A `try_wait` failure other than `EINTR` (e.g. `ECHILD`: the child was
/// already reaped out of band, so its status is gone for good) is latched as
/// [`PtyExit::unobservable`] — terminal, so `wait()` and every exit-polling
/// consumer settle instead of reporting "still running" forever. So is a
/// child whose pid no longer exists while `try_wait` still reports it
/// running (`kill(pid, 0)` → `ESRCH`; a zombie still answers).
fn observe_exit(session: &PtySession) -> Option<PtyExit> {
    let mut cached = session.exit.lock().unwrap();
    if let Some(exit) = cached.as_ref() {
        return Some(exit.clone());
    }
    let status = session.child.lock().unwrap().try_wait();
    let exit = match status {
        Ok(Some(status)) => PtyExit {
            exit_code: status.exit_code(),
            success: status.success(),
            observed: true,
            memory_limit: !status.success()
                && session
                    .leaf
                    .as_ref()
                    .is_some_and(|leaf| leaf.oom_kills() > 0),
        },
        Ok(None) if !session.pid.is_some_and(pid_gone) => return None,
        Ok(None) => {
            tracing::warn!(pid = ?session.pid, "pty child gone without a status; latching exit");
            PtyExit::unobservable()
        }
        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => return None,
        Err(e) => {
            tracing::warn!(pid = ?session.pid, error = %e, "pty child status unobservable; latching exit");
            PtyExit::unobservable()
        }
    };
    *cached = Some(exit.clone());
    drop(cached);
    session.exit_notify.notify_waiters();
    Some(exit)
}

/// Whether `spec.command` names an executable file: as a path (relative to
/// `spec.cwd`), or found on the `PATH` the child will get.
fn program_resolves(spec: &SpawnSpec) -> bool {
    let program = Path::new(&spec.command);
    let executable = |path: &Path| {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            path.metadata()
                .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
        }
        #[cfg(not(unix))]
        path.is_file()
    };
    if program.components().count() > 1 || program.is_absolute() {
        let full = match &spec.cwd {
            Some(cwd) if program.is_relative() => cwd.join(program),
            _ => program.to_path_buf(),
        };
        return executable(&full);
    }
    let path = spec
        .env
        .iter()
        .rev()
        .find(|(key, _)| key == "PATH")
        .map(|(_, value)| std::ffi::OsString::from(value))
        .or_else(|| std::env::var_os("PATH"))
        .unwrap_or_default();
    std::env::split_paths(&path).any(|dir| executable(&dir.join(program)))
}

fn internal(e: impl std::fmt::Display) -> Error {
    Error::Internal(e.to_string())
}

/// An I/O error as the service error it carries (a remote terminal's
/// `home-unavailable`, say), else `Internal`.
fn io_error(e: std::io::Error) -> Error {
    let text = e.to_string();
    match e
        .into_inner()
        .map(<dyn std::error::Error + Send + Sync>::downcast::<Error>)
    {
        Some(Ok(error)) => *error,
        _ => Error::Internal(text),
    }
}

/// Open a fresh PTY pair, retrying transient failures with bounded backoff
/// (monorepo#653). `openpty` has no non-transient failure mode for a valid
/// size — an error means pty/fd pressure — so every failure is retried until
/// the attempt budget runs out, then the last error is returned unchanged.
fn openpty_with_retry(size: PortablePtySize) -> Result<PtyPair> {
    retry_transient(|| native_pty_system().openpty(size))
}

/// Run `op` up to [`OPENPTY_ATTEMPTS`] times, sleeping an exponentially
/// growing backoff between attempts; the final attempt's error is mapped to
/// [`Error::Internal`].
fn retry_transient<T, E: std::fmt::Display>(
    mut op: impl FnMut() -> std::result::Result<T, E>,
) -> Result<T> {
    let mut backoff = OPENPTY_BACKOFF;
    for _ in 1..OPENPTY_ATTEMPTS {
        if let Ok(value) = op() {
            return Ok(value);
        }
        std::thread::sleep(backoff);
        backoff = (backoff * 2).min(OPENPTY_BACKOFF_CAP);
    }
    op().map_err(internal)
}

/// The unified host owning every spawned PTY (terminals and scripts).
pub struct PtyHost {
    daemon_boot_id: String,
    sessions: Mutex<HashMap<PtyId, Arc<PtySession>>>,
    next_id: id_lease::IdAllocator,
    /// Latched by [`kill_all`](Self::kill_all) (clean daemon shutdown): once
    /// set, `spawn` refuses new sessions so a request already in flight when
    /// the shutdown sweep drains the map cannot register a PTY afterwards and
    /// leak its process group past daemon exit (monorepo#1526).
    closed: AtomicBool,
}

impl Default for PtyHost {
    fn default() -> Self {
        Self {
            daemon_boot_id: uuid::Uuid::new_v4().to_string(),
            sessions: Mutex::default(),
            next_id: id_lease::IdAllocator::default(),
            closed: AtomicBool::default(),
        }
    }
}

impl PtyHost {
    /// Create an empty host.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Never reuse a PTY id minted by an earlier host on `data_dir` (a daemon
    /// restart). Call once at startup, before the first spawn.
    ///
    /// # Errors
    ///
    /// Returns the I/O error when the saved floor cannot be read or raised;
    /// the host then keeps per-boot ids.
    pub fn persist_ids_in(&self, data_dir: &Path) -> std::io::Result<()> {
        self.next_id.persist_in(data_dir)
    }

    /// Hand out only ids in `[start, end)`, reserved in storage shared by
    /// every instance that can serve this host's tenant. Spawns fail once the
    /// range is used up.
    ///
    /// # Errors
    ///
    /// Returns an error, and changes nothing, when the range is empty or the
    /// host has already handed out `end - 1`.
    pub fn lease_ids(&self, start: u64, end: u64) -> std::io::Result<()> {
        self.next_id.lease_range(start, end)
    }

    /// The next PTY id, refused when it cannot be saved past a restart.
    fn allocate_id(&self) -> Result<PtyId> {
        self.next_id
            .next()
            .map(PtyId)
            .map_err(|err| internal(format!("reserve a pty id: {err}")))
    }

    /// Identity of this host lifetime, shared by terminal lists, snapshots and events.
    #[must_use]
    pub fn daemon_boot_id(&self) -> &str {
        &self.daemon_boot_id
    }

    /// Spawn a process attached to a fresh PTY and start fanning out its output.
    ///
    /// This is a blocking call (`openpty`/fork are blocking syscalls); on
    /// transient `openpty` failure it additionally sleeps between bounded
    /// retries (monorepo#653), up to ~0.8s worst-case before giving up. Async
    /// callers that cannot tolerate that on a runtime thread should wrap the
    /// call in `spawn_blocking`.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if `openpty` keeps failing after the bounded retries or spawning the child fails.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn spawn(&self, spec: SpawnSpec) -> Result<PtyId> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(internal("pty host is shut down"));
        }
        let id = self.allocate_id()?;
        let pair = openpty_with_retry(spec.size.to_portable())?;

        let launch = match &spec.workload {
            // A program that cannot be found spawns directly, so the spawn
            // fails with the same error as before the shim (#9809).
            Some(workload) if program_resolves(&spec) => {
                workload.pty_launch(&spec.command, &spec.args)
            }
            _ => intent_core::workload::PtyLaunch {
                program: spec.command.clone(),
                args: spec.args.clone(),
                leaf: None,
                after_spawn: spec
                    .workload
                    .as_ref()
                    .map(intent_core::workload::Workload::kind),
            },
        };
        let mut cmd = CommandBuilder::new(&launch.program);
        cmd.args(&launch.args);
        if let Some(cwd) = &spec.cwd {
            cmd.cwd(cwd);
        }
        for (k, v) in &spec.env {
            cmd.env(k, v);
        }
        for k in &spec.env_remove {
            cmd.env_remove(k);
        }

        // Prepare I/O before spawning: an fd/configuration failure must not
        // leave a child behind without a session to own its cleanup.
        #[cfg(unix)]
        let stop_reader = Arc::new(unix_io::CancelSignal::new().map_err(internal)?);
        #[cfg(unix)]
        let (reader, writer) =
            unix_io::open(pair.master.as_ref(), &stop_reader).map_err(internal)?;
        #[cfg(all(test, unix))]
        let reader_waits = reader.wait_calls_counter();
        #[cfg(unix)]
        let (reader, writer): (Box<dyn Read + Send>, Box<dyn Write + Send>) =
            (Box::new(reader), Box::new(writer));
        #[cfg(not(unix))]
        let writer = pair.master.take_writer().map_err(internal)?;
        #[cfg(not(unix))]
        let reader = pair.master.try_clone_reader().map_err(internal)?;

        let (tx, _rx) = broadcast::channel(FANOUT_CAPACITY);
        let fanout = Arc::new(Mutex::new(Fanout {
            eof: false,
            eof_notify: Arc::default(),
            framing: intent_core::script_output::LineDecoder::new(false),
            scrollback: Scrollback::new(spec.scrollback_bytes),
            tx,
        }));

        let writer = Arc::new(Mutex::new(writer));
        let reader_fanout = Arc::clone(&fanout);
        #[cfg(windows)]
        let handle = {
            // ConPTY can request its startup reply while the child is attaching.
            let reader_writer = Arc::clone(&writer);
            let sink = spec.output_sink.clone();
            let filter = spec.output_filter.clone();
            std::thread::spawn(move || {
                read_loop(
                    reader,
                    &reader_fanout,
                    sink,
                    filter.as_ref(),
                    &reader_writer,
                );
            })
        };
        let child = match pair.slave.spawn_command(cmd) {
            Ok(child) => child,
            Err(error) => {
                #[cfg(windows)]
                {
                    drop(pair);
                    drop(writer);
                    let _ = handle.join();
                }
                return Err(internal(error));
            }
        };
        // Keep the parent-side slave open (monorepo#587): if we dropped it
        // here, a fast-exiting child would close the *last* slave fd before
        // the reader thread's first read(), and macOS discards buffered PTY
        // output on last-slave close — the child's output would be lost
        // entirely. The exit watcher releases it once the child is reaped and
        // the reader has drained the queue, so the reader still observes EOF
        // and its thread exits (no fd or thread leak).

        let pid = child.process_id();
        launch.finish_spawn(pid);
        let leaf = launch.leaf;
        let killer = child.clone_killer();
        #[cfg(not(windows))]
        let handle = {
            let sink = spec.output_sink;
            let filter = spec.output_filter;
            std::thread::spawn(move || read_loop(reader, &reader_fanout, sink, filter.as_ref()))
        };

        let cwd = spec
            .cwd
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned())
            .or_else(|| {
                std::env::current_dir()
                    .ok()
                    .map(|p| p.to_string_lossy().into_owned())
            });

        let session = Arc::new(PtySession {
            scope: spec.scope,
            name: spec.name,
            target: None,
            process: Mutex::default(),
            listed: spec.listed,
            cwd,
            pid,
            master: Mutex::new(Some(pair.master)),
            slave: Mutex::new(Some(pair.slave)),
            writer,
            child: Mutex::new(child),
            killer: Mutex::new(killer),
            fanout,
            reader: Mutex::new(Some(handle)),
            #[cfg(unix)]
            stop_reader: Some(stop_reader),
            watcher: Mutex::new(None),
            exit_watch_active: AtomicBool::new(true),
            exit: Mutex::new(None),
            exit_notify: Arc::default(),
            remote: None,
            leaf,
            #[cfg(all(test, unix))]
            reader_waits,
            #[cfg(all(test, unix))]
            watcher_waits: AtomicUsize::new(0),
        });

        let watcher_session = Arc::clone(&session);
        let watcher = std::thread::spawn(move || exit_watch_loop(&watcher_session));
        *session.watcher.lock().unwrap() = Some(watcher);

        // Registration checks the shutdown latch under the same sessions lock
        // that `kill_all` drains: either this insert lands before the drain
        // (the sweep reaps it) or it observes `closed` and self-reaps here —
        // a spawn racing daemon shutdown can never leave an untracked group.
        {
            let mut sessions = self.sessions.lock().unwrap();
            if self.closed.load(Ordering::SeqCst) {
                drop(sessions);
                reap_refused_spawn(&session);
                return Err(internal("pty host is shut down"));
            }
            sessions.insert(id, session);
        }
        Ok(id)
    }

    /// Attach a new subscriber: capture recent scrollback to back-fill, then a
    /// live receiver for subsequent output. The snapshot and subscription are
    /// taken under one lock so no chunk is lost or duplicated across the seam.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if no session exists for `id`.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn attach(&self, id: PtyId) -> Result<Attachment> {
        let session = self.get(id)?;
        let guard = session.fanout.lock().unwrap();
        let backlog = guard.scrollback.positioned_snapshot(usize::MAX);
        let live = guard.tx.subscribe();
        drop(guard);
        Ok(Attachment { backlog, live })
    }

    /// Whether the process output reader has observed EOF.
    /// # Errors
    /// Returns `NotFound` if the session was removed.
    /// # Panics
    /// Panics if the output lock is poisoned.
    pub fn output_eof(&self, id: PtyId) -> Result<bool> {
        Ok(self.get(id)?.fanout.lock().unwrap().eof)
    }

    /// Wait for the output reader to finish.
    #[cfg(test)]
    pub(crate) async fn wait_output_eof(&self, id: PtyId) -> Result<()> {
        output_ended(&self.get(id)?.fanout).await;
        Ok(())
    }

    /// Atomically capture the output cursor and constant-sized framing state.
    /// # Errors
    /// Returns `NotFound` if the attempt no longer exists.
    /// # Panics
    /// Panics if the fanout lock was poisoned.
    pub fn observation_cursor(
        &self,
        id: PtyId,
    ) -> Result<(u64, intent_core::script_output::LineDecoder)> {
        let session = self.get(id)?;
        let guard = session.fanout.lock().unwrap();
        Ok((guard.scrollback.end_offset(), guard.framing.window()))
    }

    /// Snapshot the PTY's current scrollback for replay (`terminal.getBuffer` /
    /// ACP `terminal/output`), without subscribing to live output.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if no session exists for `id`.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn scrollback(&self, id: PtyId) -> Result<Vec<u8>> {
        let session = self.get(id)?;
        let guard = session.fanout.lock().unwrap();
        Ok(guard.scrollback.snapshot())
    }

    /// Snapshot at most the trailing `max_bytes` of retained scrollback without
    /// first cloning the retained prefix.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if no session exists for `id`.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned.
    pub fn scrollback_tail(&self, id: PtyId, max_bytes: usize) -> Result<Vec<u8>> {
        let session = self.get(id)?;
        let guard = session.fanout.lock().unwrap();
        Ok(guard.scrollback.snapshot_tail(max_bytes))
    }

    /// Atomically capture retained output and its byte positions.
    ///
    /// # Errors
    /// Returns `Error::NotFound` if no session exists for `id`.
    ///
    /// # Panics
    /// Panics if the session fanout mutex is poisoned.
    pub fn positioned_scrollback(&self, id: PtyId, max_bytes: usize) -> Result<OutputChunk> {
        let session = self.get(id)?;
        let guard = session.fanout.lock().unwrap();
        Ok(guard.scrollback.positioned_snapshot(max_bytes))
    }

    /// Snapshot an oldest-indexed line window from retained scrollback. The
    /// total line count and bytes come from one lock acquisition, so concurrent
    /// appends cannot make the header/cursor disagree with the copied range.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if no session exists for `id`.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned.
    pub fn scrollback_lines(
        &self,
        id: PtyId,
        max_lines: usize,
        end_line: Option<usize>,
    ) -> Result<LineSnapshot> {
        let session = self.get(id)?;
        let guard = session.fanout.lock().unwrap();
        Ok(guard.scrollback.snapshot_lines(max_lines, end_line))
    }

    /// Cumulative line-snapshot call and backward-scan counts for regression
    /// tests that exercise scrollback through the service surface.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if no session exists for `id`.
    ///
    /// # Panics
    ///
    /// Panics if the session fanout mutex is poisoned.
    #[doc(hidden)]
    pub fn scrollback_line_snapshot_metrics(&self, id: PtyId) -> Result<(usize, usize)> {
        let session = self.get(id)?;
        let guard = session.fanout.lock().unwrap();
        Ok(guard.scrollback.line_snapshot_metrics())
    }

    /// The PTY child's process id, if the platform reported one at spawn.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn pid(&self, id: PtyId) -> Option<u32> {
        self.sessions.lock().unwrap().get(&id).and_then(|s| s.pid)
    }

    /// The child's exit status if it has already exited, else `None`. Latches
    /// the status so it stays observable after the stream closes.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if no session exists for `id`.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn try_exit(&self, id: PtyId) -> Result<Option<PtyExit>> {
        let session = self.get(id)?;
        Ok(observe_exit(&session))
    }

    /// Wait until the child is reaped. The exit comes before the reader has
    /// drained the last output, so only tests that read no output use it;
    /// everything else uses [`PtyHost::wait_exit`].
    #[cfg(test)]
    pub(crate) async fn wait(&self, id: PtyId) -> Result<PtyExit> {
        let session = self.get(id)?;
        loop {
            let notified = session.exit_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(exit) = observe_exit(&session) {
                return Ok(exit);
            }
            if session.exit_watch_active.load(Ordering::Acquire) || session.remote.is_some() {
                notified.await;
            } else {
                tokio::time::sleep(REAP_POLL).await;
            }
        }
    }

    /// Wait until the child is reaped **and** its output has ended, then
    /// return the exit with the rest of `live`. The one way to observe an
    /// exit together with the output that came before it: the child is
    /// reaped before the reader has published its final chunks, so an exit
    /// taken at the reap can be reported ahead of that output.
    ///
    /// 1. Poll until the child is reaped. A kill meanwhile reaps it too.
    /// 2. With [`ExitWait::reap_group`], end the group's stragglers.
    /// 3. Wait for the reader to reach EOF, bounded by
    ///    [`ExitWait::output_eof`]. At EOF an output sink has every byte.
    /// 4. Take what is left on `live` without blocking.
    ///
    /// Chunks on `live` are collected through every step, at most
    /// `EXIT_TAIL_MAX_CHUNKS` in all; past the cap the rest stays unread.
    /// Call it with `live` once the child has exited (see
    /// [`PtyHost::try_exit`]), or output during the run is collected too.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub async fn wait_exit(
        &self,
        id: PtyId,
        wait: ExitWait,
        live: Option<&mut broadcast::Receiver<Arc<OutputChunk>>>,
    ) -> ExitTail {
        let mut tail = TailCollector {
            live,
            output: Vec::new(),
        };
        let Ok(session) = self.get(id) else {
            tail.drain();
            return ExitTail {
                exit: None,
                output: tail.output,
            };
        };
        let exit = loop {
            let notified = session.exit_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(exit) = observe_exit(&session) {
                break exit;
            }
            if session.exit_watch_active.load(Ordering::Acquire) || session.remote.is_some() {
                tail.collect_until(notified, None).await;
            } else {
                tail.collect_until(tokio::time::sleep(REAP_POLL), None)
                    .await;
            }
        };
        if wait.reap_group {
            reap_stragglers(&session).await;
        }
        let deadline = wait
            .output_eof
            .and_then(|bound| tokio::time::Instant::now().checked_add(bound));
        tail.collect_until(output_ended(&session.fanout), deadline)
            .await;
        // macOS can reach EOF while the watcher still holds the slave; let
        // it release before reporting the exit.
        tail.collect_until(exit_watch_done(&session), deadline)
            .await;
        tail.drain();
        ExitTail {
            exit: Some(exit),
            output: tail.output,
        }
    }

    /// Write input to the PTY master. The per-PTY writer mutex serializes
    /// concurrent writers so each write lands as one contiguous chunk (§12.1).
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if no session exists for `id`; `Error::Internal` if the write or flush fails.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn write(&self, id: PtyId, data: &[u8]) -> Result<()> {
        let session = self.get(id)?;
        let mut writer = session.writer.lock().unwrap();
        writer.write_all(data).map_err(io_error)?;
        writer.flush().map_err(io_error)?;
        Ok(())
    }

    /// Resize the PTY's visible area.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if no session exists for `id`; `Error::Internal` if the master is already torn down or the resize fails.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn resize(&self, id: PtyId, size: PtySize) -> Result<()> {
        let session = self.get(id)?;
        let guard = session.master.lock().unwrap();
        let master = guard
            .as_ref()
            .ok_or_else(|| internal("pty master already torn down"))?;
        master
            .resize(size.to_portable())
            .map_err(|e| match e.downcast::<std::io::Error>() {
                Ok(io) => io_error(io),
                Err(other) => internal(other),
            })
    }

    /// Deliver a signal to the PTY's process group (SIGINT/Ctrl-C, etc.).
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if no session exists for `id`; `Error::Internal` if the session has no process id or delivering the signal fails.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn signal(&self, id: PtyId, sig: PtySignal) -> Result<()> {
        let session = self.get(id)?;
        if let Some(remote) = &session.remote {
            return remote.signal(sig);
        }
        #[cfg(unix)]
        {
            let pid = session
                .pid
                .ok_or_else(|| internal("pty has no process id"))?;
            kill_group(pid, sig).map_err(internal)
        }
        #[cfg(not(unix))]
        {
            if matches!(sig, PtySignal::Terminate | PtySignal::Kill) {
                session.killer.lock().unwrap().kill().map_err(internal)?;
            }
            Ok(())
        }
    }

    /// Whether the PTY exists and its child has not yet exited.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn is_alive(&self, id: PtyId) -> bool {
        let session = self.sessions.lock().unwrap().get(&id).cloned();
        match session {
            Some(session) => matches!(session.child.lock().unwrap().try_wait(), Ok(None)),
            None => false,
        }
    }

    /// Metadata for one tracked PTY (`terminal.list` / `terminal.readOutput`):
    /// its `scope`, display name, working directory, and whether its child is
    /// still running. `None` when the id is unknown.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn info(&self, id: PtyId) -> Option<PtyInfo> {
        let session = self.sessions.lock().unwrap().get(&id).cloned()?;
        let alive = matches!(session.child.lock().unwrap().try_wait(), Ok(None));
        let process = session.process.lock().unwrap().clone();
        Some(PtyInfo {
            scope: session.scope.clone(),
            cwd: session.cwd.clone(),
            alive,
            name: session.name.clone(),
            process,
            target: session.target.clone(),
        })
    }

    /// Re-read the PTY's foreground process group and update its
    /// [`PtyProcess`]. Returns the new state only when it changed. When one
    /// program leaves the foreground it becomes `last`.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if no session exists for `id`.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn refresh_process(&self, id: PtyId) -> Result<Option<PtyProcess>> {
        let session = self.get(id)?;
        let foreground = foreground_program(&session);
        let mut process = session.process.lock().unwrap();
        if process.foreground == foreground {
            return Ok(None);
        }
        if let Some(previous) = process.foreground.take() {
            process.last = Some(previous);
        }
        process.foreground = foreground;
        Ok(Some(process.clone()))
    }

    /// Number of PTYs currently tracked.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn count(&self) -> usize {
        self.sessions.lock().unwrap().len()
    }

    /// The live, list-visible PTYs currently tracked under `scope`. Hidden and
    /// exited sessions remain addressable for output and explicit release.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub fn list_scope(&self, scope: &str) -> Vec<PtyId> {
        self.sessions
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, s)| s.scope == scope && s.listed && observe_exit(s).is_none())
            .map(|(id, _)| *id)
            .collect()
    }

    /// Kill one PTY and reap its whole process group. Returns whether it existed.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub async fn kill(&self, id: PtyId) -> bool {
        let session = self.sessions.lock().unwrap().remove(&id);
        match session {
            Some(session) => {
                teardown(&session).await;
                true
            }
            None => false,
        }
    }

    /// Reap process-group members that outlived the direct child: once the
    /// child has exited, any remaining group members get the same
    /// SIGTERM→grace→SIGKILL escalation as teardown, keyed on the group being
    /// empty (monorepo#1300). The session stays registered so its scrollback
    /// and latched exit status remain readable. No-op when the session is
    /// unknown, the child is still running (the group is legitimately
    /// alive), or the group is already empty. Callers get this through
    /// [`ExitWait::reap_group`].
    #[cfg(all(test, unix))]
    pub(crate) async fn reap_group_stragglers(&self, id: PtyId) {
        if let Ok(session) = self.get(id) {
            reap_stragglers(&session).await;
        }
    }

    /// Kill every PTY under `scope` (session/workspace teardown). Returns the
    /// number reaped. No process-group orphans are left behind.
    pub async fn kill_scope(&self, scope: &str) -> usize {
        self.kill_scopes(&[scope]).await
    }

    /// Kill every tracked PTY whose scope is in `scopes`. Teardowns run
    /// concurrently so draining multiple PTYs (across one or many agents)
    /// stays inside a single SIGTERM grace window.
    #[expect(
        clippy::missing_panics_doc,
        reason = "internal session map mutex is never poisoned across drops"
    )]
    pub async fn kill_scopes<S: AsRef<str>>(&self, scopes: &[S]) -> usize {
        if scopes.is_empty() {
            return 0;
        }
        let scope_set: std::collections::HashSet<&str> = scopes.iter().map(AsRef::as_ref).collect();
        let victims: Vec<Arc<PtySession>> = {
            let mut sessions = self.sessions.lock().unwrap();
            let ids: Vec<PtyId> = sessions
                .iter()
                .filter(|(_, s)| scope_set.contains(s.scope.as_str()))
                .map(|(id, _)| *id)
                .collect();
            ids.into_iter()
                .filter_map(|id| sessions.remove(&id))
                .collect()
        };
        let count = victims.len();
        let mut teardowns = tokio::task::JoinSet::new();
        for session in victims {
            teardowns.spawn(async move { teardown(&session).await });
        }
        while let Some(res) = teardowns.join_next().await {
            if let Err(e) = res {
                tracing::warn!(error = %e, "pty teardown task failed during kill_scopes");
            }
        }
        count
    }

    /// Kill every tracked PTY across all scopes (clean daemon shutdown —
    /// monorepo#1526). Teardowns run concurrently so the wall-clock cost of
    /// the sweep stays one SIGTERM grace, not one per session, keeping the
    /// whole shutdown inside the FE sidecar's own kill grace. Returns the
    /// number reaped. No process-group orphans are left behind.
    ///
    /// Permanently closes the host: a `spawn` racing the sweep (e.g. a
    /// `terminal.create` already in flight on an accepted connection when the
    /// listener stops) either registers before the drain and is reaped by it,
    /// or observes the latch and is refused with its child reaped in place.
    ///
    /// # Panics
    ///
    /// Panics if a per-session mutex is poisoned (a prior panic while holding the lock).
    pub async fn kill_all(&self) -> usize {
        self.closed.store(true, Ordering::SeqCst);
        let victims: Vec<Arc<PtySession>> = {
            let mut sessions = self.sessions.lock().unwrap();
            sessions.drain().map(|(_, session)| session).collect()
        };
        let count = victims.len();
        let mut teardowns = tokio::task::JoinSet::new();
        for session in victims {
            teardowns.spawn(async move { teardown(&session).await });
        }
        while let Some(res) = teardowns.join_next().await {
            if let Err(e) = res {
                tracing::warn!(error = %e, "pty teardown task failed during kill_all");
            }
        }
        count
    }

    /// SIGKILL every tracked session's process group immediately, without
    /// awaiting: the synchronous, drop-safe counterpart to
    /// [`kill_all`](Self::kill_all) for guards that run while a runtime is
    /// unwinding (a panicking test harness) and so cannot await the TERM
    /// grace. Latches the host closed exactly like `kill_all`, so a
    /// supervisor that observes the exit and respawns is refused and its
    /// child reaped in place. Sessions stay registered: each exit watcher
    /// reaps its direct child and latches the status. Tolerates a poisoned
    /// sessions lock so a panicking caller never double-panics. Returns the
    /// number of sessions signalled.
    pub fn kill_all_sync(&self) -> usize {
        self.closed.store(true, Ordering::SeqCst);
        let sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for session in sessions.values() {
            #[cfg(unix)]
            {
                if let Some(pid) = session.pid {
                    let _ = kill_group(pid, PtySignal::Kill);
                } else if let Ok(mut killer) = session.killer.lock() {
                    let _ = killer.kill();
                }
            }
            #[cfg(not(unix))]
            {
                if let Ok(mut killer) = session.killer.lock() {
                    let _ = killer.kill();
                }
            }
        }
        sessions.len()
    }

    fn get(&self, id: PtyId) -> Result<Arc<PtySession>> {
        self.sessions
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("{id}")))
    }

    /// Whether the PTY's reader thread has finished (leak inspection).
    #[cfg(all(test, unix))]
    fn reader_finished(&self, id: PtyId) -> bool {
        self.sessions.lock().unwrap().get(&id).is_none_or(|s| {
            s.reader
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(std::thread::JoinHandle::is_finished)
        })
    }

    /// Whether the parent-side slave fd is still held (leak inspection).
    #[cfg(all(test, unix))]
    fn slave_held(&self, id: PtyId) -> bool {
        self.sessions
            .lock()
            .unwrap()
            .get(&id)
            .is_some_and(|s| s.slave.lock().unwrap().is_some())
    }

    /// Blocking wait counts for `(reader, exit_watcher)` (zero-spin inspection).
    #[cfg(all(test, unix))]
    fn wakeup_counts(&self, id: PtyId) -> Option<(usize, usize)> {
        let session = self.sessions.lock().unwrap().get(&id).cloned()?;
        Some((
            session.reader_waits.load(Ordering::Relaxed),
            session.watcher_waits.load(Ordering::Relaxed),
        ))
    }
}

/// Whether the PTY master has unread output pending in the kernel queue
/// (`FIONREAD > 0`). `false` once the reader has reached EOF or drained
/// everything, or when the master is already torn down. `POLLIN` is not
/// used: macOS reports it at EOF with zero bytes queued. An ioctl error is
/// reported as *pending*: prematurely declaring "drained" would close the
/// held slave and could discard queued output (the exact loss this guards
/// against), while over-reporting only costs up to `DRAIN_GRACE`.
#[cfg(unix)]
fn master_pending(session: &PtySession) -> bool {
    if session.fanout.lock().unwrap().eof {
        return false;
    }
    let guard = session.master.lock().unwrap();
    let Some(fd) = guard.as_ref().and_then(|m| m.as_raw_fd()) else {
        return false;
    };
    let mut avail: nix::libc::c_int = 0;
    // SAFETY: `guard` keeps the master (and thus `fd`) open for the call;
    // FIONREAD writes one `c_int` into `avail`.
    let rc = unsafe { nix::libc::ioctl(fd, nix::libc::FIONREAD, &raw mut avail) };
    rc != 0 || avail > 0
}

#[cfg(not(unix))]
fn master_pending(_session: &PtySession) -> bool {
    false
}

/// Name of the PTY's foreground process group leader, or `None` when it is
/// the spawned process itself (the shell) or cannot be read.
#[cfg(unix)]
fn foreground_program(session: &PtySession) -> Option<String> {
    let leader = session
        .master
        .lock()
        .unwrap()
        .as_ref()?
        .process_group_leader()?;
    let leader = u32::try_from(leader).ok()?;
    if Some(leader) == session.pid {
        return None;
    }
    process_name(leader)
}

#[cfg(not(unix))]
fn foreground_program(_session: &PtySession) -> Option<String> {
    None
}

#[cfg(target_os = "linux")]
fn process_name(pid: u32) -> Option<String> {
    let comm = std::fs::read_to_string(format!("/proc/{pid}/comm")).ok()?;
    let name = comm.trim_end();
    (!name.is_empty()).then(|| name.to_string())
}

#[cfg(target_os = "macos")]
fn process_name(pid: u32) -> Option<String> {
    let pid = i32::try_from(pid).ok()?;
    let mut buf = [0u8; 256];
    let size = u32::try_from(buf.len()).ok()?;
    // SAFETY: `buf` is writable for `size` bytes for the duration of the call.
    let len = unsafe { libc::proc_name(pid, buf.as_mut_ptr().cast(), size) };
    let len = usize::try_from(len).ok().filter(|&n| n > 0)?;
    Some(String::from_utf8_lossy(&buf[..len]).into_owned())
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
fn process_name(_pid: u32) -> Option<String> {
    None
}

/// See [`PtyHost::reap_group_stragglers`].
#[cfg_attr(
    not(unix),
    expect(
        clippy::unused_async,
        reason = "async on every platform; the group escalation awaits only on unix"
    )
)]
async fn reap_stragglers(session: &PtySession) {
    #[cfg(unix)]
    {
        if observe_exit(session).is_none() {
            return;
        }
        if let Some(pid) = session.pid {
            escalate_group_kill(pid, session).await;
        }
    }
    #[cfg(not(unix))]
    let _ = session;
}

/// Resolve once the reader has reached EOF.
async fn output_ended(fanout: &Mutex<Fanout>) {
    let notify = fanout.lock().unwrap().eof_notify.clone();
    let notified = notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    if !fanout.lock().unwrap().eof {
        notified.await;
    }
}

/// Resolve once the exit watcher has finished (and released the slave).
async fn exit_watch_done(session: &PtySession) {
    loop {
        let notified = session.exit_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !session.exit_watch_active.load(Ordering::Acquire) {
            return;
        }
        notified.await;
    }
}

/// [`PtyHost::wait_exit`]'s collection of a caller's live receiver.
struct TailCollector<'a> {
    live: Option<&'a mut broadcast::Receiver<Arc<OutputChunk>>>,
    output: Vec<TailOutput>,
}

impl TailCollector<'_> {
    /// The receiver, while it is open and the cap is not reached.
    fn open(&mut self) -> Option<&mut broadcast::Receiver<Arc<OutputChunk>>> {
        if self.output.len() >= EXIT_TAIL_MAX_CHUNKS {
            return None;
        }
        self.live.as_deref_mut()
    }

    /// Collect until `until` resolves or `deadline` passes. The deadline is
    /// also checked after each chunk: a channel that never empties keeps
    /// `recv` ready, and the coop budget can then starve the timer.
    async fn collect_until(
        &mut self,
        until: impl std::future::Future<Output = ()>,
        deadline: Option<tokio::time::Instant>,
    ) {
        use broadcast::error::RecvError;
        tokio::pin!(until);
        let expired = async {
            match deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(expired);
        loop {
            let Some(live) = self.open() else {
                tokio::select! {
                    () = &mut until => return,
                    () = &mut expired => return,
                }
            };
            tokio::select! {
                biased;
                () = &mut until => return,
                () = &mut expired => return,
                recv = live.recv() => {
                    match recv {
                        Ok(chunk) => self.output.push(TailOutput::Chunk(chunk)),
                        Err(RecvError::Lagged(_)) => self.output.push(TailOutput::Lagged),
                        Err(RecvError::Closed) => self.live = None,
                    }
                    if deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                        return;
                    }
                }
            }
        }
    }

    /// Take what is already on the receiver, without blocking.
    fn drain(&mut self) {
        use broadcast::error::TryRecvError;
        while let Some(live) = self.open() {
            match live.try_recv() {
                Ok(chunk) => self.output.push(TailOutput::Chunk(chunk)),
                Err(TryRecvError::Lagged(_)) => self.output.push(TailOutput::Lagged),
                Err(TryRecvError::Empty | TryRecvError::Closed) => return,
            }
        }
    }
}

/// Whether `pid` no longer exists (`ESRCH`); a zombie still exists.
#[cfg(unix)]
fn pid_gone(pid: u32) -> bool {
    matches!(
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid.cast_signed()), None),
        Err(nix::errno::Errno::ESRCH)
    )
}

#[cfg(not(unix))]
fn pid_gone(_pid: u32) -> bool {
    false
}

/// Check whether teardown already took over (`Some(false)`) or the child has
/// exited and been latched (`Some(true)`).
fn check_exit_or_teardown(session: &PtySession) -> Option<bool> {
    #[cfg(unix)]
    if session
        .stop_reader
        .as_ref()
        .is_some_and(|stop| stop.is_stopped())
    {
        return Some(false);
    }
    if session.slave.lock().unwrap().is_none() {
        return Some(false);
    }
    if observe_exit(session).is_some() {
        return Some(true);
    }
    None
}

/// Wait until the child exits (`true`) or teardown takes over (`false`).
/// On Unix, registers a kernel exit waiter (`pidfd_open` on Linux, `kqueue`
/// `EVFILT_PROC`/`NOTE_EXIT` on macOS) and checks `observe_exit` immediately
/// afterwards to close the spawn-exit race without periodic polling.
#[cfg(unix)]
fn wait_for_child_exit(session: &PtySession) -> bool {
    let Some(wake) = session.stop_reader.as_deref() else {
        return false;
    };
    let mut waiter = unix_io::ExitWaiter::new(session.pid, wake);
    loop {
        if let Some(exited) = check_exit_or_teardown(session) {
            return exited;
        }
        #[cfg(test)]
        session.watcher_waits.fetch_add(1, Ordering::Relaxed);
        waiter.wait();
    }
}

#[cfg(not(unix))]
fn wait_for_child_exit(session: &PtySession) -> bool {
    loop {
        if let Some(exited) = check_exit_or_teardown(session) {
            return exited;
        }
        std::thread::sleep(REAP_POLL);
    }
}

/// Per-PTY exit watcher (own thread): wait until the child is reaped (latching
/// its exit status), then wait — bounded — for the reader to drain any output
/// still queued on the master, and release the held slave fd so the reader
/// observes EOF and its thread exits (monorepo#587). Returns early when
/// teardown has already started or released the slave.
fn exit_watch_loop(session: &PtySession) {
    struct ActiveGuard<'a>(&'a PtySession);
    impl Drop for ActiveGuard<'_> {
        fn drop(&mut self) {
            self.0.exit_watch_active.store(false, Ordering::Release);
            self.0.exit_notify.notify_waiters();
        }
    }
    let _active = ActiveGuard(session);

    if !wait_for_child_exit(session) {
        return; // torn down; teardown joins the reader itself
    }
    // The child is reaped, so no further output arrives from it — only unread
    // bytes can remain queued. Closing the held slave while bytes are queued
    // would discard them on macOS (the very loss this fd guards against), so
    // wait for the reader to drain the queue first. The bound only protects
    // against a wedged reader; a grandchild that inherited the slave keeps
    // the stream open regardless of when we release ours.
    let deadline = std::time::Instant::now() + DRAIN_GRACE;
    while session.slave.lock().unwrap().is_some()
        && master_pending(session)
        && std::time::Instant::now() < deadline
    {
        std::thread::sleep(DRAIN_POLL);
    }
    session.slave.lock().unwrap().take();
}

/// Blocking reader loop (own thread): append each chunk to scrollback and
/// broadcast it under one lock so attach sees a consistent history/live seam.
fn read_loop(
    mut reader: Box<dyn Read + Send>,
    fanout: &Arc<Mutex<Fanout>>,
    sink: Option<OutputSink>,
    filter: Option<&OutputFilter>,
    #[cfg(windows)] writer: &Arc<Mutex<Box<dyn Write + Send>>>,
) {
    // Declared before `sink` so it drops after it: EOF is signalled once
    // the sink is released, on a panic too.
    let _eof = SignalEof(fanout);
    let sink = sink;
    let publish_raw = |bytes: &[u8]| {
        if bytes.is_empty() {
            return;
        }
        if let Some(sink) = &sink {
            sink.write(bytes);
        }
        publish_output(fanout, bytes);
    };
    let publish = |bytes: &[u8]| {
        if let Some(filter) = filter {
            let filtered = filter.push(bytes);
            publish_raw(&filtered);
        } else {
            publish_raw(bytes);
        }
    };
    let mut buf = [0u8; READ_CHUNK];
    #[cfg(windows)]
    let mut handshake = conpty_startup::CursorHandshake::default();
    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                #[cfg(windows)]
                let output = match handshake.filter_with_reply(&buf[..n], |reply| {
                    let mut writer = writer.lock().unwrap();
                    writer.write_all(reply)?;
                    writer.flush()
                }) {
                    Ok(output) => output,
                    Err(error) => {
                        tracing::warn!(%error, "failed to answer ConPTY startup cursor query");
                        break;
                    }
                };
                #[cfg(windows)]
                let bytes = output.as_slice();
                #[cfg(not(windows))]
                let bytes = &buf[..n];
                publish(bytes);
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => break,
        }
    }
    #[cfg(windows)]
    publish(&handshake.finish());
    if let Some(filter) = filter {
        publish_raw(&filter.finish());
    }
}

/// Marks the reader's output ended when dropped.
struct SignalEof<'a>(&'a Arc<Mutex<Fanout>>);

impl Drop for SignalEof<'_> {
    fn drop(&mut self) {
        let mut fanout = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        fanout.eof = true;
        fanout.eof_notify.notify_waiters();
    }
}

fn publish_output(fanout: &Arc<Mutex<Fanout>>, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    let mut guard = fanout.lock().unwrap();
    let start_offset = guard.scrollback.end_offset();
    guard.scrollback.push(bytes);
    for byte in bytes {
        guard.framing.push(*byte);
    }
    let chunk = Arc::new(OutputChunk {
        bytes: bytes.to_vec(),
        start_offset,
        end_offset: guard.scrollback.end_offset(),
    });
    let _ = guard.tx.send(chunk);
}

/// Terminate a session's whole process group (SIGTERM→grace→SIGKILL), then
/// cancel and join its I/O threads. The PTY child is a setsid session leader,
/// so killpg also reaches descendants that remain in its process group.
async fn teardown(session: &Arc<PtySession>) {
    #[cfg(unix)]
    {
        if let Some(pid) = session.pid {
            escalate_group_kill(pid, session).await;
        } else {
            let _ = session.killer.lock().unwrap().kill();
        }
    }
    #[cfg(not(unix))]
    {
        let _ = session.killer.lock().unwrap().kill();
    }
    // Joining may wait for a bounded output drain; do not stall a runtime
    // worker (and other sessions' concurrent teardown) while that happens.
    let session = Arc::clone(session);
    if let Err(e) = tokio::task::spawn_blocking(move || finish_io(&session)).await {
        tracing::warn!(error = %e, "pty I/O cleanup task failed");
    }
}

/// Reap a session whose registration was refused by the shutdown latch
/// (monorepo#1526): the child is milliseconds old and the daemon is exiting,
/// so SIGKILL its group immediately — no TERM grace — reap the direct child
/// (no zombie), then release the fds and join the session threads, exactly
/// as `teardown` would. Synchronous because `spawn` is.
fn reap_refused_spawn(session: &PtySession) {
    #[cfg(unix)]
    {
        if let Some(pid) = session.pid {
            let _ = kill_group(pid, PtySignal::Kill);
        } else {
            let _ = session.killer.lock().unwrap().kill();
        }
    }
    #[cfg(not(unix))]
    {
        let _ = session.killer.lock().unwrap().kill();
    }
    // Blocking reap is fine: the child was just SIGKILLed, so `wait` returns
    // promptly, and this path only runs during daemon shutdown.
    let _ = session.child.lock().unwrap().wait();
    finish_io(session);
}

/// Join owned I/O threads without relying on every slave holder exiting. Keep
/// our slave open until queued output has drained (macOS discards it on close).
fn finish_io(session: &PtySession) {
    #[cfg(unix)]
    if let Some(stop) = &session.stop_reader {
        stop.signal();
    }
    #[cfg(not(unix))]
    {
        session.slave.lock().unwrap().take();
        session.master.lock().unwrap().take();
    }
    let reader = session.reader.lock().unwrap().take();
    if let Some(handle) = reader {
        let _ = handle.join();
    }
    session.slave.lock().unwrap().take();
    session.master.lock().unwrap().take();
    let watcher = session.watcher.lock().unwrap().take();
    if let Some(handle) = watcher {
        let _ = handle.join();
    }
    let _ = observe_exit(session);
}

/// SIGTERM the process group, then escalate to SIGKILL when the group is
/// non-empty after [`TERM_GRACE`]. Escalation is keyed on the *process
/// group* emptying, not on the direct child's exit: a descendant that
/// survives SIGTERM must still be `SIGKILLed` even when the shell itself
/// exited promptly (monorepo#1300). Keep reaping the direct child — a zombie
/// leader keeps the pgid occupied, so the ESRCH probe only reports empty
/// once the leader is reaped. Reap via `observe_exit` so the one-shot exit
/// status is latched for concurrent observers (`wait`/`try_exit`/the exit
/// watcher) instead of discarded.
#[cfg(unix)]
async fn escalate_group_kill(pid: u32, session: &PtySession) {
    let _ = kill_group(pid, PtySignal::Terminate);
    let mut group_empty = false;
    let iters = (TERM_GRACE.as_millis() / REAP_POLL.as_millis()).max(1);
    for _ in 0..iters {
        let _ = observe_exit(session);
        if process_group_empty(pid) {
            group_empty = true;
            break;
        }
        tokio::time::sleep(REAP_POLL).await;
    }
    if !group_empty {
        let _ = kill_group(pid, PtySignal::Kill);
    }
    // Processes that left the group (`setsid`, double fork) are still in the
    // workload's leaf cgroup.
    if let Some(leaf) = &session.leaf {
        leaf.kill();
    }
}

/// Signal a whole process group by its leader pid (pgid == pid via `setsid`).
#[cfg(unix)]
fn kill_group(pid: u32, sig: PtySignal) -> std::result::Result<(), nix::errno::Errno> {
    use nix::sys::signal::{killpg, Signal};
    use nix::unistd::Pid;
    let signal = match sig {
        PtySignal::Interrupt => Signal::SIGINT,
        PtySignal::Terminate => Signal::SIGTERM,
        PtySignal::Kill => Signal::SIGKILL,
    };
    #[cfg(test)]
    SENT_SIGNALS.with_borrow_mut(|sent| sent.push((pid, signal)));
    killpg(Pid::from_raw(pid.cast_signed()), signal)
}

#[cfg(all(test, unix))]
thread_local! {
    /// Every `(pgid, signal)` [`kill_group`] delivered from this thread, so a
    /// test can assert which signals a synchronous sweep sent instead of
    /// timing it. Per-thread so concurrent tests never see each other's kills.
    static SENT_SIGNALS: std::cell::RefCell<Vec<(u32, nix::sys::signal::Signal)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Whether the process group led by `pid` (pgid == pid via `setsid`) has no
/// members left: probe with `killpg(pgid, 0)` (signal 0) and treat `ESRCH` as
/// empty. A zombie leader still occupies the pgid, so callers must pair this
/// probe with reaping the direct child.
#[cfg(unix)]
fn process_group_empty(pid: u32) -> bool {
    use nix::sys::signal::killpg;
    use nix::unistd::Pid;
    matches!(
        killpg(Pid::from_raw(pid.cast_signed()), None),
        Err(nix::errno::Errno::ESRCH)
    )
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::time::Instant;

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        needle.is_empty() || haystack.windows(needle.len()).any(|w| w == needle)
    }

    /// Drain a live receiver until `needle` is seen or the deadline passes.
    async fn collect_until(
        rx: &mut broadcast::Receiver<Arc<OutputChunk>>,
        needle: &[u8],
        timeout: Duration,
    ) -> Vec<u8> {
        let mut acc = Vec::new();
        let deadline = Instant::now() + timeout;
        while !contains(&acc, needle) {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            match tokio::time::timeout(remaining, rx.recv()).await {
                Ok(Ok(chunk)) => acc.extend_from_slice(&chunk),
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => {}
                Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => break,
            }
        }
        acc
    }

    /// Drain a live receiver until every needle in `needles` is present or the
    /// deadline passes. Used when output arrives in an arbitrary order and no
    /// single chunk can serve as a completion sentinel.
    async fn collect_until_all(
        rx: &mut broadcast::Receiver<Arc<OutputChunk>>,
        needles: &[Vec<u8>],
        timeout: Duration,
    ) -> Vec<u8> {
        let mut acc = Vec::new();
        let deadline = Instant::now() + timeout;
        while !needles.iter().all(|n| contains(&acc, n)) {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            match tokio::time::timeout(remaining, rx.recv()).await {
                Ok(Ok(chunk)) => acc.extend_from_slice(&chunk),
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => {}
                Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => break,
            }
        }
        acc
    }

    fn pid_alive(pid: u32) -> bool {
        use nix::sys::signal::kill;
        use nix::unistd::Pid;
        matches!(
            kill(Pid::from_raw(pid.cast_signed()), None),
            Ok(()) | Err(nix::errno::Errno::EPERM)
        )
    }

    /// Spec for `cat`, which echoes its stdin back through the PTY.
    fn cat_spec(scope: &str) -> SpawnSpec {
        SpawnSpec::new(scope, "cat")
    }

    /// Without the `cgroup-exec` shim (no containment set up, as in unit
    /// tests and on macOS) a script PTY is lowered to the agents' CPU (and,
    /// on Linux, IO) priority right after spawn; a person's terminal keeps
    /// this process's priority.
    #[tokio::test]
    async fn script_pty_starts_at_agent_priority_and_terminal_does_not() {
        use intent_core::priority::{configured_agent_nice, nice_of, target_nice};
        use intent_core::workload::{Workload, WorkloadKind};
        let own = nice_of(0).expect("own nice");
        let host = PtyHost::new();
        let nice_for = |kind| {
            let mut spec = cat_spec("s");
            spec.workload = Some(Workload::new(kind, "nice test"));
            let id = host.spawn(spec).unwrap();
            let pid = host.pid(id).expect("child pid");
            (id, nice_of(pid).expect("child nice"))
        };
        let (script, script_nice) = nice_for(WorkloadKind::Script);
        let (terminal, terminal_nice) = nice_for(WorkloadKind::Terminal);
        assert_eq!(script_nice, target_nice(own, configured_agent_nice()));
        assert_eq!(terminal_nice, own);
        #[cfg(target_os = "linux")]
        {
            use intent_core::io_priority::{agent_io_priority, linux};
            let io_of = |id| {
                let pid = i32::try_from(host.pid(id).expect("child pid")).unwrap();
                linux::get_effective(pid).expect("child ioprio")
            };
            let own_io = linux::get_effective(0).expect("own ioprio");
            let want = linux::target(own_io, agent_io_priority()).unwrap_or(own_io);
            assert_eq!(linux::rank(io_of(script)), linux::rank(want));
            assert_eq!(linux::rank(io_of(terminal)), linux::rank(own_io));
        }
        host.kill(script).await;
        host.kill(terminal).await;
    }

    /// Transient failures inside the attempt budget are retried to success and
    /// never surface to the caller (monorepo#653).
    #[test]
    fn retry_transient_rides_out_transient_failures() {
        let mut attempts = 0u32;
        let out = retry_transient(|| {
            attempts += 1;
            if attempts < 3 {
                Err("pty pool exhausted")
            } else {
                Ok(attempts)
            }
        });
        assert_eq!(out.unwrap(), 3);
    }

    /// A persistent failure exhausts the whole attempt budget, then surfaces
    /// the last error as `Internal` — the same shape as before the retry.
    #[test]
    fn retry_transient_surfaces_persistent_failure_after_budget() {
        let mut attempts = 0u32;
        let out: Result<()> = retry_transient(|| {
            attempts += 1;
            Err::<(), _>("failed to openpty")
        });
        assert_eq!(attempts, OPENPTY_ATTEMPTS);
        match out {
            Err(Error::Internal(msg)) => assert!(msg.contains("failed to openpty")),
            other => panic!("expected Internal error, got {other:?}"),
        }
    }

    /// `SpawnSpec::name` is surfaced through `info()`; unnamed PTYs stay `None`.
    #[tokio::test]
    async fn spawn_name_is_surfaced_through_info() {
        let host = PtyHost::new();
        let mut named = cat_spec("s");
        named.name = Some("Setup Script".to_string());
        let named_id = host.spawn(named).unwrap();
        let unnamed_id = host.spawn(cat_spec("s")).unwrap();

        assert_eq!(
            host.info(named_id).unwrap().name.as_deref(),
            Some("Setup Script")
        );
        assert_eq!(host.info(unnamed_id).unwrap().name, None);

        host.kill(named_id).await;
        host.kill(unnamed_id).await;
    }

    /// Poll `refresh_process` until the tracked state matches `want`.
    async fn wait_for_process(host: &PtyHost, id: PtyId, want: &PtyProcess) -> PtyProcess {
        let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
        loop {
            let _ = host.refresh_process(id).unwrap();
            let seen = host.info(id).unwrap().process;
            if &seen == want || Instant::now() >= deadline {
                return seen;
            }
            tokio::time::sleep(REAP_POLL).await;
        }
    }

    /// A job started from an interactive shell becomes the foreground
    /// program, and moves to `last` once the shell takes the foreground back.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn refresh_process_tracks_foreground_job_then_last() {
        let host = PtyHost::new();
        let id = host.spawn(SpawnSpec::new("s", "sh")).unwrap();
        assert_eq!(
            wait_for_process(&host, id, &PtyProcess::default()).await,
            PtyProcess::default(),
            "only the shell is running"
        );

        host.write(id, b"sleep 30\n").unwrap();
        let running = PtyProcess {
            foreground: Some("sleep".to_string()),
            last: None,
        };
        assert_eq!(wait_for_process(&host, id, &running).await, running);
        assert_eq!(
            host.refresh_process(id).unwrap(),
            None,
            "no change, no update"
        );

        host.write(id, b"\x03").unwrap();
        let exited = PtyProcess {
            foreground: None,
            last: Some("sleep".to_string()),
        };
        assert_eq!(wait_for_process(&host, id, &exited).await, exited);

        host.kill(id).await;
    }

    /// The output sink sees every byte, in order, even when scrollback keeps
    /// only a small tail; the sink is released before EOF is signalled.
    #[cfg(unix)]
    #[tokio::test]
    async fn output_sink_receives_every_byte_beyond_scrollback() {
        let host = PtyHost::new();
        let seen = Arc::new(Mutex::new(Vec::<u8>::new()));
        let copy = Arc::clone(&seen);
        let mut spec = SpawnSpec::new("s", "sh");
        spec.args = vec!["-c".into(), "seq 1 20000".into()];
        spec.scrollback_bytes = 1024;
        spec.output_sink = Some(OutputSink::new(move |bytes| {
            copy.lock().unwrap().extend_from_slice(bytes);
        }));
        let id = host.spawn(spec).unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(60)),
            host.wait_output_eof(id),
        )
        .await
        .expect("reader reached EOF")
        .unwrap();
        assert_eq!(Arc::strong_count(&seen), 1, "sink dropped at EOF");
        let text = String::from_utf8(seen.lock().unwrap().clone()).unwrap();
        let expected = (1..=20000).fold(String::new(), |mut acc, n| {
            use std::fmt::Write as _;
            let _ = write!(acc, "{n}\r\n");
            acc
        });
        assert_eq!(text, expected);
        assert!(host.scrollback(id).unwrap().len() <= 1024);
        host.kill(id).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn output_filter_transforms_before_sink_and_scrollback() {
        struct MaskToken(Vec<u8>);
        impl OutputTransform for MaskToken {
            fn push(&mut self, bytes: &[u8]) -> Vec<u8> {
                self.0.extend_from_slice(bytes);
                Vec::new()
            }
            fn finish(&mut self) -> Vec<u8> {
                let text = String::from_utf8_lossy(&self.0).replace("SECRET123", "[REDACTED]");
                self.0.clear();
                text.into_bytes()
            }
        }

        let host = PtyHost::new();
        let seen = Arc::new(Mutex::new(Vec::<u8>::new()));
        let copy = Arc::clone(&seen);
        let mut spec = SpawnSpec::new("s", "sh");
        spec.args = vec!["-c".into(), "printf 'val=SECRET123\\n'".into()];
        spec.output_sink = Some(OutputSink::new(move |bytes| {
            copy.lock().unwrap().extend_from_slice(bytes);
        }));
        spec.output_filter = Some(OutputFilter::new(MaskToken(Vec::new())));
        let id = host.spawn(spec).unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(20)),
            host.wait_output_eof(id),
        )
        .await
        .expect("reader reached EOF")
        .unwrap();
        let sink_text = String::from_utf8_lossy(&seen.lock().unwrap()).into_owned();
        let sb_text = String::from_utf8_lossy(&host.scrollback(id).unwrap()).into_owned();
        assert!(sink_text.contains("val=[REDACTED]"), "sink={sink_text:?}");
        assert!(
            !sink_text.contains("SECRET123"),
            "sink leaked: {sink_text:?}"
        );
        assert!(sb_text.contains("val=[REDACTED]"), "sb={sb_text:?}");
        assert!(!sb_text.contains("SECRET123"), "sb leaked: {sb_text:?}");
        host.kill(id).await;
    }

    /// Hidden PTYs stay fully addressable by id while being omitted from the
    /// terminal-list view used by clients to build interactive terminal tabs.
    #[tokio::test]
    async fn hidden_pty_is_omitted_from_list_but_keeps_buffer_access() {
        let host = PtyHost::new();
        let mut hidden = cat_spec("s");
        hidden.listed = false;
        let hidden_id = host.spawn(hidden).unwrap();
        let visible_id = host.spawn(cat_spec("s")).unwrap();

        assert_eq!(host.list_scope("s"), vec![visible_id]);
        assert!(host.scrollback(hidden_id).is_ok());

        host.kill(hidden_id).await;
        host.kill(visible_id).await;
    }

    /// Every attached subscriber receives byte-identical fan-out (§12.1).
    #[tokio::test]
    async fn multi_subscriber_fan_out_is_identical() {
        let host = PtyHost::new();
        let id = host.spawn(cat_spec("s")).unwrap();
        let mut a = host.attach(id).unwrap().live;
        let mut b = host.attach(id).unwrap().live;

        host.write(id, b"ping-fanout\n").unwrap();

        let from_a = collect_until(&mut a, b"ping-fanout", Duration::from_secs(5)).await;
        let from_b = collect_until(&mut b, b"ping-fanout", Duration::from_secs(5)).await;
        assert!(contains(&from_a, b"ping-fanout"));
        assert_eq!(from_a, from_b, "subscribers must see identical output");

        host.kill(id).await;
    }

    /// A late subscriber back-fills history first, then tails live output, with
    /// no overlap across the seam (§12.1 back-fill-then-tail).
    #[tokio::test]
    async fn late_subscriber_backfills_history_then_tails_live() {
        let host = PtyHost::new();
        // Emit the history marker from the program's own stdout (one production),
        // not via stdin: a stdin write is echoed by the PTY line discipline AND by
        // `cat`, producing `HIST` twice. If an attach cut falls between those two
        // productions, the second copy is genuine post-snapshot output and lands
        // live — a test-marker race, not a seam bug. Sourcing it once keeps the
        // back-fill→tail seam deterministic without weakening the assertions.
        let mut spec = SpawnSpec::new("s", "sh");
        spec.args = vec!["-c".into(), "printf 'HIST\\n'; exec cat".into()];
        let id = host.spawn(spec).unwrap();

        // Poll fresh attachments until the reader has captured the history.
        let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(5));
        let mut attachment = host.attach(id).unwrap();
        while !contains(&attachment.backlog, b"HIST") {
            assert!(
                Instant::now() < deadline,
                "history never reached scrollback"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
            attachment = host.attach(id).unwrap();
        }

        // History is in the backlog; the live future must not have replayed it.
        assert!(contains(&attachment.backlog, b"HIST"));
        assert!(!contains(&attachment.backlog, b"LIVE"));

        host.write(id, b"LIVE\n").unwrap();
        let live = collect_until(&mut attachment.live, b"LIVE", Duration::from_secs(5)).await;
        assert!(
            contains(&live, b"LIVE"),
            "live tail must deliver new output"
        );
        assert!(
            !contains(&live, b"HIST"),
            "history must not be replayed live"
        );

        host.kill(id).await;
    }

    /// Concurrent writers are serialized: each write lands as one contiguous
    /// chunk, so every distinct payload survives intact (§12.1).
    #[tokio::test]
    async fn concurrent_writes_are_serialized() {
        let host = Arc::new(PtyHost::new());
        let id = host.spawn(cat_spec("s")).unwrap();
        let mut rx = host.attach(id).unwrap().live;

        let n: u8 = 12;
        let mut tasks = Vec::new();
        for i in 0..n {
            let host = Arc::clone(&host);
            tasks.push(tokio::spawn(async move {
                let mut line = vec![b'a' + i; 64];
                line.push(b'\n');
                host.write(id, &line).unwrap();
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }

        let payloads: Vec<Vec<u8>> = (0..n).map(|i| vec![b'a' + i; 64]).collect();
        let acc = collect_until_all(&mut rx, &payloads, Duration::from_secs(10)).await;
        for (i, payload) in payloads.iter().enumerate() {
            assert!(
                contains(&acc, payload),
                "payload {i} was split — writes interleaved"
            );
        }

        host.kill(id).await;
    }

    /// Resizing the PTY is reflected in the child's view of the terminal.
    #[tokio::test]
    async fn resize_updates_terminal_dimensions() {
        let host = PtyHost::new();
        let id = host.spawn(SpawnSpec::new("s", "sh")).unwrap();
        let mut rx = host.attach(id).unwrap().live;

        host.resize(
            id,
            PtySize {
                rows: 50,
                cols: 120,
            },
        )
        .unwrap();
        host.write(id, b"stty size\n").unwrap();

        let out = collect_until(&mut rx, b"50 120", Duration::from_secs(5)).await;
        assert!(
            contains(&out, b"50 120"),
            "resize not reflected by stty size"
        );

        host.write(id, b"exit\n").unwrap();
        host.kill(id).await;
    }

    /// Regression test for monorepo#587: a fast-exiting child's PTY output must
    /// not be lost. Pre-fix, `PtyHost::spawn` dropped the parent-side slave fd
    /// immediately, so when the child wrote and exited before the reader
    /// thread's first `read()` drained it, closing the last slave fd (the
    /// child's, at exit) discarded the buffered PTY output on macOS — the
    /// scrollback stayed empty forever even though `wait()` returned exit 0
    /// (see intentd#411 / monorepo#587). Concurrent spawn bursts of a bare
    /// `echo` (no shell startup) on a multi-threaded runtime amplify the repro
    /// odds under parallel host load.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn fast_exiting_child_output_is_captured() {
        let host = Arc::new(PtyHost::new());
        for round in 0..4 {
            let mut tasks = Vec::new();
            for i in 0..32 {
                let host = Arc::clone(&host);
                tasks.push(tokio::spawn(async move {
                    let marker = format!("pty587-fast-exit-{round}-{i}");
                    let mut spec = SpawnSpec::new("s", "echo");
                    spec.args = vec![marker.clone()];
                    let id = host.spawn(spec).unwrap();

                    // Exit codes must be unaffected by the race (or the fix).
                    let exit = host.wait(id).await.unwrap();
                    assert_eq!(exit.exit_code, 0, "{marker}: child must exit 0");
                    assert!(exit.success);

                    // Poll scrollback for the marker, event-driven rather than
                    // on a fixed clock (monorepo#648): the drain is provably
                    // over once the reader thread has exited (it only exits at
                    // EOF, after pushing everything it read into scrollback),
                    // so a missing marker at that point is genuine *loss*, not
                    // lateness. The generous deadline only guards against a
                    // drain that never completes on a badly overloaded host.
                    let deadline = Instant::now()
                        + intentd_test_support::test_timeout(Duration::from_secs(60));
                    loop {
                        let drained = host.reader_finished(id);
                        let out = host.scrollback(id).unwrap();
                        if contains(&out, marker.as_bytes()) {
                            break;
                        }
                        assert!(
                            !drained,
                            "{marker}: fast-exiting child's output was lost; \
                             exit 0 and reader drained to EOF but scrollback stayed {:?}",
                            String::from_utf8_lossy(&out)
                        );
                        assert!(
                            Instant::now() < deadline,
                            "{marker}: output drain never completed within deadline; \
                             scrollback so far {:?}",
                            String::from_utf8_lossy(&out)
                        );
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }

                    host.kill(id).await;
                }));
            }
            for t in tasks {
                t.await.unwrap();
            }
        }
        assert_eq!(host.count(), 0);
    }

    /// After a fast-exiting child is reaped and its output drained, the host
    /// releases the held slave fd on its own and the reader thread exits — no
    /// fd or reader-thread leak for naturally-exiting children (monorepo#587).
    #[tokio::test]
    async fn fast_exit_releases_slave_and_reader_without_kill() {
        let host = PtyHost::new();
        let mut spec = SpawnSpec::new("s", "echo");
        spec.args = vec!["pty587-leak-check".into()];
        let id = host.spawn(spec).unwrap();

        let exit = host.wait(id).await.unwrap();
        assert_eq!(exit.exit_code, 0);

        let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
        while host.slave_held(id) || !host.reader_finished(id) {
            assert!(
                Instant::now() < deadline,
                "held slave fd or reader thread leaked after natural exit \
                 (slave_held={}, reader_finished={})",
                host.slave_held(id),
                host.reader_finished(id)
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // The drained output must have reached scrollback before the release.
        assert!(contains(
            &host.scrollback(id).unwrap(),
            b"pty587-leak-check"
        ));
        host.kill(id).await;
        assert_eq!(host.count(), 0);
    }

    /// Once the reader has drained the master to EOF, nothing is pending:
    /// EOF readiness (POLLIN/POLLHUP with zero queued bytes) is not output.
    /// The slave is already released when `wait_exit` returns, so the
    /// watcher did not sit out `DRAIN_GRACE` (macOS POLLIN at EOF).
    #[tokio::test]
    async fn master_pending_is_false_once_output_drained() {
        let host = PtyHost::new();
        let mut spec = SpawnSpec::new("s", "sh");
        spec.args = vec!["-c".into(), "printf drained; exit 3".into()];
        let id = host.spawn(spec).unwrap();
        let tail = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            host.wait_exit(id, ExitWait::SCRIPT, None),
        )
        .await
        .expect("wait_exit settled");
        assert_eq!(tail.exit.expect("exit latched").exit_code, 3);
        assert!(host.output_eof(id).unwrap());
        let session = host.get(id).unwrap();
        assert!(!master_pending(&session), "EOF is not pending output");
        assert!(
            !host.slave_held(id),
            "slave released when wait_exit returns"
        );
        host.kill(id).await;
    }

    /// Stand-in for a child that was reaped out of band: every `waitpid`
    /// fails with `ECHILD`, so the real status is gone for good.
    #[derive(Debug)]
    struct ReapedElsewhere;

    impl ChildKiller for ReapedElsewhere {
        fn kill(&mut self) -> std::io::Result<()> {
            Ok(())
        }

        fn clone_killer(&self) -> Box<dyn ChildKiller + Send + Sync> {
            Box::new(ReapedElsewhere)
        }
    }

    impl Child for ReapedElsewhere {
        fn try_wait(&mut self) -> std::io::Result<Option<portable_pty::ExitStatus>> {
            Err(nix::errno::Errno::ECHILD.into())
        }

        fn wait(&mut self) -> std::io::Result<portable_pty::ExitStatus> {
            Err(nix::errno::Errno::ECHILD.into())
        }

        fn process_id(&self) -> Option<u32> {
            None
        }
    }

    /// A `try_wait` failure (the child was reaped by someone else, so
    /// `waitpid` reports `ECHILD` forever) is latched as a terminal,
    /// unobservable exit instead of being reported as "still running" on
    /// every poll — otherwise `wait()` and every exit-polling consumer would
    /// spin until the daemon dies.
    #[tokio::test]
    async fn try_exit_latches_unobservable_exit_when_try_wait_fails() {
        let host = PtyHost::new();
        let mut spec = SpawnSpec::new("s", "sleep");
        spec.args = vec!["30".into()];
        let id = host.spawn(spec).unwrap();
        assert_eq!(host.try_exit(id).unwrap(), None, "child is alive");

        let session = host.get(id).unwrap();
        *session.child.lock().unwrap() = Box::new(ReapedElsewhere);

        let exit = host
            .try_exit(id)
            .unwrap()
            .expect("try_wait failure is a terminal exit, not None");
        assert!(!exit.observed, "status could not be read: {exit:?}");
        assert!(!exit.success, "unobservable counts as failure: {exit:?}");
        assert_eq!(
            host.try_exit(id).unwrap().as_ref(),
            Some(&exit),
            "latched: later polls return the same exit"
        );
        let waited = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            host.wait(id),
        )
        .await
        .expect("wait() settles instead of spinning")
        .unwrap();
        assert_eq!(waited, exit);

        host.kill(id).await;
        assert_eq!(host.count(), 0);
    }

    /// Stand-in for a child that `try_wait` always reports running.
    #[derive(Debug)]
    struct NeverExits;

    impl ChildKiller for NeverExits {
        fn kill(&mut self) -> std::io::Result<()> {
            Ok(())
        }

        fn clone_killer(&self) -> Box<dyn ChildKiller + Send + Sync> {
            Box::new(NeverExits)
        }
    }

    impl Child for NeverExits {
        fn try_wait(&mut self) -> std::io::Result<Option<portable_pty::ExitStatus>> {
            Ok(None)
        }

        fn wait(&mut self) -> std::io::Result<portable_pty::ExitStatus> {
            Err(std::io::ErrorKind::Unsupported.into())
        }

        fn process_id(&self) -> Option<u32> {
            None
        }
    }

    /// A child whose pid no longer exists while `try_wait` still reports it
    /// running is latched as an unobservable exit, so no wait hangs on it.
    #[tokio::test]
    async fn try_exit_latches_unobservable_exit_when_the_pid_is_gone() {
        let host = PtyHost::new();
        let mut spec = SpawnSpec::new("s", "sleep");
        spec.args = vec!["30".into()];
        let id = host.spawn(spec).unwrap();
        let session = host.get(id).unwrap();
        let mut real = std::mem::replace(
            &mut *session.child.lock().unwrap(),
            Box::new(NeverExits) as Box<dyn Child + Send + Sync>,
        );
        assert_eq!(host.try_exit(id).unwrap(), None, "pid still exists");
        real.kill().unwrap();
        real.wait().unwrap();

        let exit = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            host.wait(id),
        )
        .await
        .expect("wait() settles once the pid is gone")
        .unwrap();
        assert_eq!(exit, PtyExit::unobservable());

        host.kill(id).await;
        assert_eq!(host.count(), 0);
    }

    /// A long-running child keeps the held slave and its reader thread until
    /// teardown; `kill()` releases both and joins the reader and watcher
    /// threads promptly (no leak on the kill path either).
    #[tokio::test]
    async fn long_running_child_holds_slave_until_kill() {
        let host = PtyHost::new();
        let id = host.spawn(cat_spec("s")).unwrap();
        let mut rx = host.attach(id).unwrap().live;

        host.write(id, b"still-alive\n").unwrap();
        let out = collect_until(&mut rx, b"still-alive", Duration::from_secs(5)).await;
        assert!(contains(&out, b"still-alive"));

        assert!(host.slave_held(id), "slave must stay held while running");
        assert!(
            !host.reader_finished(id),
            "reader must keep tailing a live child"
        );

        assert!(host.kill(id).await);
        assert_eq!(host.count(), 0);
    }

    /// Killing a scope reaps the whole process group: a backgrounded grandchild
    /// is terminated too, leaving no orphan (mirrors the M5 reaping test).
    #[tokio::test]
    async fn kill_scope_leaves_no_process_group_orphan() {
        let host = PtyHost::new();
        let mut spec = SpawnSpec::new("scope-x", "sh");
        spec.args = vec!["-c".into(), "sleep 300 & echo $!; sleep 300".into()];
        let id = host.spawn(spec).unwrap();

        // Poll the scrollback snapshot for the grandchild PID rather than
        // tailing a live receiver: the reader thread can capture the `echo $!`
        // line before `attach()` subscribes, in which case the PID only ever
        // exists in scrollback and a live tail would wait out the whole
        // deadline. Honor INTENTD_TEST_TIMEOUT_MULTIPLIER for coverage runs.
        let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));

        let grandchild: u32 = loop {
            let out = host.scrollback(id).unwrap();
            let text = String::from_utf8_lossy(&out);
            if let Some(pid) = text.split_whitespace().find_map(|t| t.parse().ok()) {
                break pid;
            }
            assert!(
                Instant::now() < deadline,
                "grandchild pid never printed within deadline; scrollback: {text:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };

        assert!(pid_alive(grandchild), "grandchild alive before teardown");

        let reaped = host.kill_scope("scope-x").await;
        assert_eq!(reaped, 1);
        assert_eq!(host.count(), 0);
        assert!(!host.is_alive(id));

        let mut dead = false;
        for _ in 0..100 {
            if !pid_alive(grandchild) {
                dead = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(dead, "grandchild must die with its process group");
    }

    /// SIGKILL escalation is keyed on the *process group* being empty, not on
    /// the direct child's exit: the shell dies to SIGTERM within the grace
    /// period while its signal-trapping descendant survives, so teardown must
    /// still escalate to SIGKILL (monorepo#1300).
    #[tokio::test]
    async fn teardown_kills_term_trapping_descendant_after_shell_exit() {
        let host = PtyHost::new();
        let mut spec = SpawnSpec::new("scope-trap", "sh");
        // The descendant prints its PID *after* installing the traps so the
        // test never signals it before TERM/HUP are ignored (HUP too: the
        // session leader's death sends SIGHUP to the foreground group). It
        // sleeps in a loop rather than one long `sleep`: the sleeps are
        // separate children, so even if the shell's wait is interrupted by a
        // sleep dying to SIGTERM, the trapped loop keeps running — only
        // SIGKILL removes the descendant.
        spec.args = vec![
            "-c".into(),
            r#"sh -c 'trap "" TERM HUP; echo "trapped-$$"; while :; do sleep 1; done' & sleep 300"#
                .into(),
        ];
        let id = host.spawn(spec).unwrap();

        // Poll the scrollback snapshot for the descendant PID (see
        // kill_scope_leaves_no_process_group_orphan for why not a live tail).
        let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
        let descendant: u32 = loop {
            let out = host.scrollback(id).unwrap();
            let text = String::from_utf8_lossy(&out);
            if let Some(pid) = text
                .split_whitespace()
                .find_map(|t| t.strip_prefix("trapped-").and_then(|p| p.parse().ok()))
            {
                break pid;
            }
            assert!(
                Instant::now() < deadline,
                "descendant pid never printed within deadline; scrollback: {text:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };

        assert!(pid_alive(descendant), "descendant alive before teardown");

        assert!(host.kill(id).await);
        assert_eq!(host.count(), 0);

        let mut dead = false;
        for _ in 0..100 {
            if !pid_alive(descendant) {
                dead = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            dead,
            "SIGKILL escalation must reap the TERM-trapping descendant"
        );
    }

    /// A slave retained outside the child's process group has the same EOF
    /// behavior as a descendant that escaped with `setsid()`. The watchdog owns
    /// that fd and releases it on failure, so even the unfixed blocking join
    /// cannot strand the test process. The outer test runner is bounded too.
    struct RetainedSlave {
        release: Option<std::sync::mpsc::Sender<()>>,
        holder: Option<JoinHandle<bool>>,
    }

    impl RetainedSlave {
        fn new(session: &PtySession) -> Self {
            use std::os::unix::fs::OpenOptionsExt;
            let path = session
                .master
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .tty_name()
                .unwrap();
            let slave = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(nix::libc::O_NOCTTY)
                .open(path)
                .unwrap();
            let (release, rx) = std::sync::mpsc::channel();
            let holder = std::thread::spawn(move || {
                let completed = rx
                    .recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(10)))
                    .is_ok();
                drop(slave);
                completed
            });
            Self {
                release: Some(release),
                holder: Some(holder),
            }
        }

        fn release(&mut self) -> bool {
            let _ = self.release.take().unwrap().send(());
            self.holder.take().unwrap().join().unwrap()
        }
    }

    impl Drop for RetainedSlave {
        fn drop(&mut self) {
            if self.holder.is_some() {
                let _ = self.release();
            }
        }
    }

    async fn teardown_with_retained_slave(mode: &str) {
        struct Cleanup(Arc<PtySession>);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                reap_refused_spawn(&self.0);
            }
        }
        let host = PtyHost::new();
        let id = host.spawn(cat_spec("retained-slave")).unwrap();
        let session = host.get(id).unwrap();
        // Declared before the holder so panic unwinding releases the external
        // slave before cleanup joins threads, including on unfixed code.
        let _cleanup = Cleanup(Arc::clone(&session));
        let mut holder = RetainedSlave::new(&session);
        let mut rx = host.attach(id).unwrap().live;
        host.write(id, b"reader-ready\n").unwrap();
        let output = collect_until(&mut rx, b"reader-ready", Duration::from_secs(5)).await;
        assert!(
            contains(&output, b"reader-ready"),
            "reader is running before teardown"
        );

        match mode {
            "all" => assert_eq!(host.kill_all().await, 1),
            "single" => assert!(host.kill(id).await),
            "refused" => {
                host.sessions.lock().unwrap().remove(&id);
                reap_refused_spawn(&session);
            }
            _ => unreachable!(),
        }
        assert_eq!(
            Arc::strong_count(&session.fanout),
            1,
            "reader released its fanout owner"
        );
        assert_eq!(
            Arc::strong_count(&session),
            2,
            "only the test and cleanup guard retain the joined session"
        );
        assert!(session.reader.lock().unwrap().is_none(), "reader joined");
        assert!(session.watcher.lock().unwrap().is_none(), "watcher joined");
        assert!(session.slave.lock().unwrap().is_none());
        assert!(session.master.lock().unwrap().is_none());
        assert!(observe_exit(&session).is_some(), "direct child reaped");
        assert_eq!(host.count(), 0);
        // Assert thread ownership above while the external slave is still
        // held: dropping a blocked JoinHandle is not a successful teardown.
        let completed_while_held = holder.release();
        assert!(
            completed_while_held,
            "{mode} teardown waited for the external slave holder to release its fd"
        );
    }

    #[tokio::test]
    async fn kill_all_finishes_with_retained_slave() {
        teardown_with_retained_slave("all").await;
    }

    #[tokio::test]
    async fn kill_finishes_with_retained_slave() {
        teardown_with_retained_slave("single").await;
    }

    #[tokio::test]
    async fn refused_spawn_cleanup_finishes_with_retained_slave() {
        teardown_with_retained_slave("refused").await;
    }

    /// Clean daemon shutdown (monorepo#1526): `kill_all` reaps every tracked
    /// session across all scopes — including a TERM+HUP-trapping descendant —
    /// leaving an empty host and no process-group orphans.
    #[tokio::test]
    async fn kill_all_reaps_every_scope_including_trapped_descendants() {
        let host = PtyHost::new();
        let plain = host.spawn(cat_spec("scope-a")).unwrap();
        let mut spec = SpawnSpec::new("scope-b", "sh");
        // Same trap shape as teardown_kills_term_trapping_descendant_...: the
        // descendant prints its PID only after TERM/HUP are ignored, and
        // sleeps in a loop so only SIGKILL removes it.
        spec.args = vec![
            "-c".into(),
            r#"sh -c 'trap "" TERM HUP; echo "trapped-$$"; while :; do sleep 1; done' & sleep 300"#
                .into(),
        ];
        let trapped = host.spawn(spec).unwrap();

        let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
        let descendant: u32 = loop {
            let out = host.scrollback(trapped).unwrap();
            let text = String::from_utf8_lossy(&out);
            if let Some(pid) = text
                .split_whitespace()
                .find_map(|t| t.strip_prefix("trapped-").and_then(|p| p.parse().ok()))
            {
                break pid;
            }
            assert!(
                Instant::now() < deadline,
                "descendant pid never printed within deadline; scrollback: {text:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(pid_alive(descendant), "descendant alive before kill_all");

        let reaped = host.kill_all().await;
        assert_eq!(reaped, 2);
        assert_eq!(host.count(), 0);
        assert!(!host.is_alive(plain));
        assert!(!host.is_alive(trapped));

        let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
        while pid_alive(descendant) {
            assert!(
                Instant::now() < deadline,
                "TERM-trapping descendant {descendant} survived kill_all"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// `kill_all_sync` (intent-hq/intentd#1822 follow-up): a synchronous
    /// sweep SIGKILLs every tracked process group — including a TERM+HUP
    /// trapping descendant — returns without awaiting, leaves the sessions
    /// registered with their exit latched by the watcher, and closes the host
    /// so a respawn racing the sweep is refused.
    #[tokio::test]
    async fn kill_all_sync_kills_every_group_and_closes_host() {
        let host = PtyHost::new();
        let plain = host.spawn(cat_spec("scope-a")).unwrap();
        let mut spec = SpawnSpec::new("scope-b", "sh");
        spec.args = vec![
            "-c".into(),
            r#"sh -c 'trap "" TERM HUP; echo "trapped-$$"; while :; do sleep 1; done' & sleep 300"#
                .into(),
        ];
        let trapped = host.spawn(spec).unwrap();
        let leader = host.pid(trapped).expect("leader pid");

        let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
        let descendant: u32 = loop {
            let out = host.scrollback(trapped).unwrap();
            let text = String::from_utf8_lossy(&out);
            if let Some(pid) = text
                .split_whitespace()
                .find_map(|t| t.strip_prefix("trapped-").and_then(|p| p.parse().ok()))
            {
                break pid;
            }
            assert!(
                Instant::now() < deadline,
                "descendant pid never printed within deadline; scrollback: {text:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(
            pid_alive(descendant),
            "descendant alive before kill_all_sync"
        );

        let plain_leader = host.pid(plain).expect("plain pid");
        SENT_SIGNALS.with_borrow_mut(Vec::clear);
        assert_eq!(host.kill_all_sync(), 2);
        // Only a SIGTERM opens a TERM grace: a sweep that sends nothing but
        // one SIGKILL per group never waits on one, however long it runs.
        let mut sent = SENT_SIGNALS.with_borrow_mut(std::mem::take);
        sent.sort_unstable_by_key(|(pgid, _)| *pgid);
        let mut expected = vec![
            (plain_leader, nix::sys::signal::Signal::SIGKILL),
            (leader, nix::sys::signal::Signal::SIGKILL),
        ];
        expected.sort_unstable_by_key(|(pgid, _)| *pgid);
        assert_eq!(
            sent, expected,
            "kill_all_sync must SIGKILL each group once, with no SIGTERM grace"
        );
        assert_eq!(host.count(), 2, "sessions stay registered");

        let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
        while pid_alive(descendant) || !process_group_empty(leader) {
            assert!(
                Instant::now() < deadline,
                "process group {leader} (descendant {descendant}) survived kill_all_sync"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for id in [plain, trapped] {
            let exit = host.wait(id).await.expect("exit latched");
            assert!(!exit.success, "{id} was killed: {exit:?}");
        }
        let err = host
            .spawn(cat_spec("scope-late"))
            .expect_err("spawn refused after kill_all_sync");
        assert!(err.to_string().contains("shut down"), "{err}");
    }

    /// A `spawn` racing `kill_all` (monorepo#1526): a request already in
    /// flight when the shutdown sweep drains the map must not register a PTY
    /// afterwards — the latched host refuses the spawn and the just-forked
    /// child is reaped in place, so no process group outlives the sweep.
    #[tokio::test]
    async fn spawn_after_kill_all_is_refused_and_reaped() {
        let host = PtyHost::new();
        assert_eq!(host.kill_all().await, 0);

        // The shell records its pid before exec'ing the long sleep; the
        // refused-spawn reap SIGKILLs the group and waits on the direct
        // child, so by the time `spawn` errors, any recorded pid is dead.
        let pidfile = std::env::temp_dir().join(format!(
            "intent-pty-late-pid-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut spec = SpawnSpec::new("scope-late", "sh");
        spec.args = vec![
            "-c".into(),
            format!("echo $$ > \"{}\"; exec sleep 300", pidfile.display()),
        ];
        let err = host.spawn(spec).expect_err("spawn refused after kill_all");
        assert!(
            err.to_string().contains("shut down"),
            "refusal names the shutdown: {err}"
        );
        assert_eq!(host.count(), 0, "nothing registered by the refused spawn");
        if let Some(pid) = std::fs::read_to_string(&pidfile)
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok())
        {
            assert!(!pid_alive(pid), "refused spawn's child {pid} was reaped");
        }
        let _ = std::fs::remove_file(&pidfile);
    }

    /// After the direct child exits on its own, `reap_group_stragglers`
    /// SIGKILLs group members that trapped both SIGTERM and SIGHUP, while the
    /// session (scrollback, latched exit) stays registered and readable
    /// (monorepo#1300).
    #[tokio::test]
    async fn reap_group_stragglers_kills_survivors_and_keeps_session() {
        let host = PtyHost::new();
        // The straggler touches `flag` only after installing its traps; the
        // leader echoes the straggler's pid while the tty is still attached,
        // waits for the flag, then exits — so by the time `wait()` returns
        // the pid is in scrollback and the traps are active.
        let flag = std::env::temp_dir().join(format!(
            "intent-pty-trap-flag-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let wait_flag = intentd_test_support::Barrier::at(&flag).sh_wait();
        let mut spec = SpawnSpec::new("scope-straggler", "sh");
        spec.args = vec![
            "-c".into(),
            format!(
                r#"sh -c 'trap "" TERM HUP; : > "{f}"; sleep 300' & echo "straggler-$!"; {wait_flag}; exit 0"#,
                f = flag.display()
            ),
        ];
        let id = host.spawn(spec).unwrap();
        let exit = host.wait(id).await.unwrap();
        let _ = std::fs::remove_file(&flag);
        assert!(exit.success, "shell exited cleanly");

        let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
        let straggler: u32 = loop {
            let out = host.scrollback(id).unwrap();
            let text = String::from_utf8_lossy(&out);
            if let Some(pid) = text
                .split_whitespace()
                .find_map(|t| t.strip_prefix("straggler-").and_then(|p| p.parse().ok()))
            {
                break pid;
            }
            assert!(
                Instant::now() < deadline,
                "straggler pid never printed within deadline; scrollback: {text:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(pid_alive(straggler), "straggler outlives the shell");

        host.reap_group_stragglers(id).await;
        let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
        while pid_alive(straggler) {
            assert!(
                Instant::now() < deadline,
                "straggler {straggler} still alive after reap"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // The session survives the reap: exit status and scrollback readable.
        assert_eq!(host.try_exit(id).unwrap(), Some(exit));
        assert!(host.scrollback(id).is_ok());
        assert!(host.kill(id).await);
    }

    /// Wait, without `kill`, for the reader thread to exit on its own. EOF is
    /// signalled from inside the thread (`SignalEof`), so the `JoinHandle`
    /// can still be running for a moment after `wait_exit` returns.
    async fn await_reader_finished(host: &PtyHost, id: PtyId, what: &str) {
        let deadline = Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
        while !host.reader_finished(id) {
            assert!(
                Instant::now() < deadline,
                "{what}: reader thread did not exit after EOF"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Regression test for the spawn-exit race with event-driven exit watchers:
    /// immediate-exit children must always have their exit code observed, full
    /// output drained, and held slave/reader cleaned up without needing `kill`.
    #[tokio::test]
    async fn fast_exit_event_driven_watcher_closes_spawn_exit_race() {
        let host = PtyHost::new();
        for i in 0..24 {
            let marker = format!("fast-race-{i}");
            let mut spec = SpawnSpec::new("s", "sh");
            spec.args = vec!["-c".into(), format!("printf '{marker}'; exit 7")];
            let id = host.spawn(spec).unwrap();
            let Attachment { backlog, mut live } = host.attach(id).unwrap();

            let tail = tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(10)),
                host.wait_exit(id, ExitWait::SCRIPT, Some(&mut live)),
            )
            .await
            .expect("wait_exit settled for fast-exiting child");

            let exit = tail.exit.expect("exit status latched");
            assert_eq!(exit.exit_code, 7, "{marker}: exit code mismatch");
            assert!(exit.observed, "{marker}: exit must be observed");
            assert!(!exit.success);
            assert!(host.output_eof(id).unwrap(), "{marker}: reader hit EOF");

            let mut combined = backlog.bytes;
            for item in tail.output {
                if let TailOutput::Chunk(chunk) = item {
                    combined.extend_from_slice(&chunk);
                }
            }
            assert!(
                contains(&combined, marker.as_bytes()),
                "{marker}: output missing: {:?}",
                String::from_utf8_lossy(&combined)
            );
            assert!(!host.slave_held(id), "{marker}: slave released");
            await_reader_finished(&host, id, &marker).await;
            host.kill(id).await;
        }
    }

    /// Normal child exit after the watcher is parked in its kernel wait: wakes
    /// `wait_exit`, preserves the exit code, drains multi-KB output completely,
    /// and releases the held slave and reader thread.
    #[tokio::test]
    async fn normal_child_exit_drains_full_output_and_notifies_wait_exit() {
        let host = PtyHost::new();
        let mut spec = SpawnSpec::new("s", "sh");
        spec.args = vec![
            "-c".into(),
            "sleep 0.1; seq 1 4000; printf 'NORMAL-EXIT-SENTINEL'; exit 42".into(),
        ];
        let id = host.spawn(spec).unwrap();
        let Attachment { backlog, mut live } = host.attach(id).unwrap();

        let tail = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(20)),
            host.wait_exit(id, ExitWait::SCRIPT, Some(&mut live)),
        )
        .await
        .expect("wait_exit woke on child exit");

        let exit = tail.exit.expect("exit status");
        assert_eq!(exit.exit_code, 42);
        assert!(exit.observed);
        assert!(!exit.success);
        assert!(host.output_eof(id).unwrap());

        let mut combined = backlog.bytes;
        for item in tail.output {
            if let TailOutput::Chunk(chunk) = item {
                combined.extend_from_slice(&chunk);
            }
        }
        assert!(contains(&combined, b"1\r\n"));
        assert!(contains(&combined, b"4000\r\n"));
        assert!(contains(&combined, b"NORMAL-EXIT-SENTINEL"));
        assert!(!host.slave_held(id));
        await_reader_finished(&host, id, "normal exit").await;
        host.kill(id).await;
    }

    /// Forced kill wakes a blocked reader and exit watcher immediately via the
    /// self-pipe even when an external holder keeps the slave fd open.
    #[tokio::test]
    async fn forced_kill_wakes_blocked_reader_and_watcher_without_delay() {
        let host = PtyHost::new();
        let id = host.spawn(cat_spec("s")).unwrap();
        let session = host.get(id).unwrap();
        let mut holder = RetainedSlave::new(&session);
        let mut rx = host.attach(id).unwrap().live;
        host.write(id, b"parked\n").unwrap();
        let out = collect_until(&mut rx, b"parked", Duration::from_secs(5)).await;
        assert!(contains(&out, b"parked"));

        // Let the reader re-enter its infinite poll before calling kill().
        tokio::time::sleep(Duration::from_millis(50)).await;
        let killed = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            host.kill(id),
        )
        .await
        .expect("kill completed without stalling on blocked reader/watcher");
        assert!(killed);
        assert!(session.reader.lock().unwrap().is_none());
        assert!(session.watcher.lock().unwrap().is_none());
        assert!(
            holder.release(),
            "teardown must complete while external slave is still held"
        );
    }

    /// An idle PTY must not spin its reader or exit-watcher threads on a 20ms
    /// timer: over 300ms of idle time, steady-state wakeups stay at zero.
    #[tokio::test]
    async fn idle_pty_performs_zero_polling_wakeups() {
        let host = PtyHost::new();
        let id = host.spawn(cat_spec("s")).unwrap();
        let mut rx = host.attach(id).unwrap().live;
        host.write(id, b"idle-ready\n").unwrap();
        let out = collect_until(&mut rx, b"idle-ready", Duration::from_secs(5)).await;
        assert!(contains(&out, b"idle-ready"));

        // Allow both threads to settle into their blocking kernel waits.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (r0, w0) = host.wakeup_counts(id).expect("tracked session");

        // 300ms idle window: old 20ms polling would trigger ~15 wakeups each.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let (r1, w1) = host.wakeup_counts(id).expect("tracked session");
        assert!(
            r1 - r0 <= 1,
            "idle reader woke {} times during 300ms idle window",
            r1 - r0
        );
        assert!(
            w1 - w0 <= 1,
            "idle exit watcher woke {} times during 300ms idle window",
            w1 - w0
        );

        // Verify the PTY is still live and responsive after sitting idle.
        host.write(id, b"after-idle\n").unwrap();
        let after = collect_until(&mut rx, b"after-idle", Duration::from_secs(5)).await;
        assert!(contains(&after, b"after-idle"));
        host.kill(id).await;
    }
}

#[cfg(all(test, unix))]
mod exit_wait_tests;
#[cfg(all(test, unix))]
mod id_lease_tests;
#[cfg(test)]
#[path = "replay_tests.rs"]
mod replay_tests;
