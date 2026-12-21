//! Supervisor loop: run the installed daemon, keep it updated, babysit it.
//!
//! Only a `serve` invocation ever talks to the updater. One-shot subcommands
//! (`status`, `stop`, `doctor`, `call`, …, including empty args) have zero
//! updater side effects — no manifest fetch, no `state.json` write, no prune:
//! they run the installed `state.current_version` directly, and when nothing
//! is installed they exit non-zero with guidance to run `intentd serve` (or
//! `brew services start intentd`) so the daemon gets installed.
//!
//! `serve` lifecycle:
//!
//! 1. startup update check (fail-fast, `k=startup`): on success run the
//!    manifest version; on failure fall back to `state.current_version`;
//!    nothing installed AND check failed → exit non-zero with a clear
//!    message. On the stable channel it runs only when a daily check is due
//!    (item 11); otherwise the installed version starts with no request
//!    (with nothing installed the check runs anyway)
//! 2. spawn `versions/<current>/intentd` with all forwarded args verbatim,
//!    inheriting stdio and environment. The sitter injects two env
//!    variables: respawning a version different from the one that just ran
//!    in this sitter's lifetime sets [`UPDATE_RESTART_ENV`]`=1` on the
//!    child, so the daemon can tell an update-triggered restart apart from
//!    a first spawn, a crash respawn, or a same-version SIGHUP restart (none
//!    of which set it); and serve mode on unix sets [`IDLE_RESTART_ENV`]`=1`
//!    to advertise the idle-restart handshake (item 10), clearing it on
//!    one-shot spawns and elsewhere
//! 3. after every check, pick the next scheduled check and persist it to
//!    `state.json`: on alpha/beta uniformly at random in
//!    [`SupervisorConfig::check_min`], [`SupervisorConfig::check_max`])
//!    (12–24 h), on stable the next local tick in
//!    [`SupervisorConfig::tick_min`], [`SupervisorConfig::tick_max`])
//!    (about hourly; item 11). A successful automatic check (startup,
//!    scheduled, failed-start, or idle) also records `last_check_at`;
//!    failed and manual checks do not
//! 4. update found mid-run by any automatic check (`k=daily`, daily on stable
//!    or 12–24 h periodic on alpha/beta): download/verify/install first, then
//!    on unix hand it to the child via SIGUSR2 ("staged; exit when idle",
//!    item 10) and force a graceful stop + respawn only if the child has not
//!    taken it within [`SupervisorConfig::staged_restart_after`] (24 h). A
//!    version that is already installed and named by `state.json` but is not
//!    the one running — staged by a concurrent updater or an earlier check —
//!    is handed over the same way without resetting the fallback clock. Off
//!    unix (no idle-restart handshake), a found version stops the child
//!    gracefully (local shutdown RPC on Windows, followed by a bounded kill
//!    fallback) and respawns it at once
//! 5. any child exit the sitter did not request (non-zero, signal, or on
//!    unix a clean exit 0, e.g. a stray SIGTERM sent to the daemon alone;
//!    `system.shutdown` under a sitter stops the sitter instead) → respawn
//!    the same version with exponential backoff — but not forever:
//!    [`SupervisorConfig::give_up_after_failures`] consecutive failed
//!    starts, none of which stayed up for
//!    [`SupervisorConfig::backoff_reset_after`] (spawn errors count too),
//!    make the sitter log the failure prominently and exit **0**. Zero is
//!    load-bearing: launchd's `KeepAlive`/`SuccessfulExit: false` and
//!    systemd's `Restart=on-failure` both relaunch a non-zero exit, so only
//!    a clean exit actually stops a daemon that can never start. Any start
//!    that lasts `backoff_reset_after`, an installed update, and a SIGHUP
//!    restart each clear the counter alongside the backoff, so healthy and
//!    transiently-failing daemons are supervised exactly as before. Only
//!    stopping the sitter itself (item 7, or `intentd stop` through its
//!    private stop endpoint) ends supervision; a stop that reaches the
//!    sitter together with the child (Ctrl-C, a service manager signalling
//!    the whole group) counts as one. On windows a clean exit only follows
//!    `system.shutdown`, so it still ends supervision. Only a
//!    `serve` invocation is babysat this way: one-shot subcommands
//!    (`status`, `stop`, `doctor`, `call`, …) legitimately exit non-zero, so
//!    they run exactly once and their exit status passes through
//! 6. every failed start (crash or spawn error) also forces an off-schedule
//!    channel re-check (`k=startup`, on every channel, due or not) before the respawn/give-up decision, persisting the
//!    check schedule as usual: a crash loop is the strongest signal that
//!    the pinned version is broken, so a fixed build published on the
//!    channel is installed and respawned instead of the sitter respawning
//!    the broken version until it gives up (intent-hq/monorepo#3191). The
//!    give-up only fires after the final failure's re-check found nothing
//!    newer (or could not be reached); an installed fix clears the backoff
//!    and the failure counter like any other installed update. The re-check
//!    honors shutdown/restart signals immediately (never deferring them
//!    behind the manifest fetch or a download) and adopts a version a
//!    concurrent updater (e.g. `sitter channel --redownload`) installed
//!    while the loop was crashing
//! 7. SIGINT/SIGTERM (ctrl-c on windows) are forwarded to the child and the
//!    sitter exits with the child's status
//! 8. `intentd restart` (SIGHUP on Unix, private control on Windows) stops the child
//!    gracefully and respawns it on the current `state.json` version —
//!    activating a prior `sitter channel --redownload` install — without
//!    the sitter exiting. A SIGHUP that lands during a crash-backoff sleep
//!    has the same semantics: it cuts the wait short, re-resolves the
//!    version from `state.json`, and resets the backoff. Serve mode
//!    advertises itself for this via `<data_dir>/sitter/sitter.pid`,
//!    written before the supervision loop and removed on exit
//! 9. SIGUSR1 (unix only) runs a manual update check (`k=manual`)
//!    immediately on every channel — the same
//!    path as the periodic check, rescheduling it — and, when a newer
//!    version installs (or a concurrently installed one is found), stops
//!    the child gracefully and respawns it on the new version (an
//!    update-triggered respawn, so [`UPDATE_RESTART_ENV`] is set) with
//!    the backoff and failure counter reset. Already current (or a
//!    failed check, which is logged and non-fatal) leaves the daemon
//!    running. A SIGUSR1 during a crash-backoff sleep cuts the wait
//!    short, checks, and respawns
//! 10. SIGUSR2 (unix only) is the idle-mode variant of item 9 (`k=idle`):
//!     the same immediate check — on stable only when a daily check is due
//!     (item 11) — but when a different version installs (or is found
//!     staged) the child is not stopped — it is sent SIGUSR2 ("staged; exit
//!     when idle") and supervision continues. The daemon exits with
//!     [`RESTART_FOR_UPDATE_EXIT_CODE`] once idle (no turn in flight and no
//!     command script running, the script wait capped at 90 minutes); that
//!     exit is neither a crash nor a clean exit: the sitter re-resolves the version from
//!     `state.json`, resets the backoff and failure counter, and respawns
//!     immediately (setting [`UPDATE_RESTART_ENV`] when the version
//!     differs) — the SIGHUP path without the stop. Serve mode advertises
//!     the handshake by setting [`IDLE_RESTART_ENV`]`=1` on the child; the
//!     daemon only sends SIGUSR2 to a sitter that did. The daemon sends one
//!     once no agent turn and no command-mode script run has been in flight
//!     for `updates.idleGraceSeconds` (default 120 s), at most every `updates.idleCheckIntervalMinutes`
//!     (default 60), so an idle daemon picks up a publish within about that
//!     interval instead of waiting for item 3's 12–24 h schedule; a daemon
//!     that never gets idle is caught by [`SupervisorConfig::staged_restart_after`]
//!     (24 h) once a version is staged. Setting
//!     `updates.checkOnIdle=false` on the daemon stops the requests (live,
//!     no restart) and leaves only the periodic path. A SIGUSR1 arriving
//!     while the idle-mode check is in flight escalates it to item 9's
//!     immediate restart; a SIGUSR2 never downgrades a SIGUSR1 check
//! 11. the stable channel makes at most one successful automatic check per
//!     UTC day ([`daily_check_due`]: no `last_check_at` on today's UTC
//!     date). Instead of item 3's 12–24 h timer, a cheap local tick (about
//!     hourly, jittered) makes a network check (`k=daily`) only when one is
//!     due, so rollover checks spread across the first hour of the UTC day;
//!     a failed check is not recorded, so the next tick retries. A found
//!     version is handed to the child via item 4/10 (idle restart on unix,
//!     forced after [`SupervisorConfig::staged_restart_after`]). A SIGUSR2
//!     when no check is due makes no request but still hands an
//!     already-staged version to the child. Manual checks (item 9,
//!     `intentd update`) always run and never count as the day's check.
//!     The rule follows the effective channel, re-resolved at every tick
//!     and request, so `intentd sitter channel` switches cadence on a
//!     running service
//!
//! When the startup channel came from `config.toml` or the stable default
//! (not the `--sitter-channel` flag or `INTENTD_CHANNEL` env), every update
//! check re-resolves the channel from `config.toml` first, so
//! `intentd sitter channel <value>` takes effect on a running service at its
//! next scheduled check or tick. Flag/env selections stay pinned for the process
//! lifetime.
//!
//! The updater API is blocking, so checks run on the blocking thread pool
//! (`spawn_blocking`) and never stall the supervisor's timers or signal
//! handling.

use std::ffi::OsString;
use std::io;
use std::path::Path;
use std::process::ExitStatus;
use std::sync::Arc;
use std::time::Duration;

use time::OffsetDateTime;
use tokio::time::Instant;

use crate::cli::Channel;
use crate::config::{self, ChannelOrigin, ResolvedChannel};
use crate::paths::SitterPaths;
use crate::state;
use crate::telemetry::{CheckTrigger, UpdateEndpoint};
use crate::updater::{UpdateError, UpdateOutcome, Updater};

/// Env override for the channel-manifest base URL — exactly one base, no
/// fallback (tests point this at a local fixture server; production never
/// sets it).
pub const MANIFEST_BASE_URL_ENV: &str = "INTENTD_SITTER_MANIFEST_BASE_URL";

/// Set to `1` in the child's environment when a respawn is
/// update-triggered: the version being spawned differs from the one that
/// just ran in this sitter's lifetime (periodic mid-run install, SIGHUP
/// after a CLI update, or a fix adopted after a failed start). First
/// spawns, crash respawns, and same-version SIGHUP restarts never set it.
/// The daemon reads it to force the startup interrupted-agent resume
/// sweep after updates.
pub const UPDATE_RESTART_ENV: &str = "INTENTD_UPDATE_RESTART";

/// Set to `1` in a supervised (`serve`) child's environment on unix to
/// advertise the idle-mode restart handshake: the daemon may send the sitter
/// SIGUSR2 to stage an update, and will itself receive SIGUSR2 once a
/// different version is staged, to exit with
/// [`RESTART_FOR_UPDATE_EXIT_CODE`] when idle. Cleared on one-shot spawns
/// and off unix.
pub const IDLE_RESTART_ENV: &str = "INTENTD_SITTER_IDLE_RESTART";
/// Signals that installer mutations are serialized with the daemon's exact updater.
pub const EXACT_UPDATE_ENV: &str = "INTENTD_SITTER_EXACT_UPDATE";

/// Exit code by which a supervised daemon asks to be respawned on the
/// `state.json` version (its answer to SIGUSR2 once idle). Outside 0/1/2
/// and the `128 + signal` range; mirrored in intentd. Not a crash: no
/// backoff, no failed-start re-check.
pub const RESTART_FOR_UPDATE_EXIT_CODE: i32 = 75;

/// Test-only env overrides (integer milliseconds) for the timing knobs in
/// [`SupervisorConfig`], so integration tests run at millisecond scale.
/// Production never sets these.
pub const CHECK_MIN_ENV: &str = "INTENTD_SITTER_CHECK_MIN_MS";
pub const CHECK_MAX_ENV: &str = "INTENTD_SITTER_CHECK_MAX_MS";
pub const BACKOFF_INITIAL_ENV: &str = "INTENTD_SITTER_BACKOFF_INITIAL_MS";
pub const BACKOFF_CAP_ENV: &str = "INTENTD_SITTER_BACKOFF_CAP_MS";
pub const BACKOFF_RESET_ENV: &str = "INTENTD_SITTER_BACKOFF_RESET_MS";
pub const KILL_TIMEOUT_ENV: &str = "INTENTD_SITTER_KILL_TIMEOUT_MS";
/// Test-only override for [`SupervisorConfig::staged_restart_after`].
pub const STAGED_RESTART_AFTER_ENV: &str = "INTENTD_SITTER_STAGED_RESTART_MS";

/// Test-only env override (a count, not milliseconds) for
/// [`SupervisorConfig::give_up_after_failures`]. Production never sets it.
/// `0` does not disable the give-up: the counter is checked after each
/// failure, so `0` behaves like `1` — give up on the first failed start.
pub const GIVE_UP_AFTER_ENV: &str = "INTENTD_SITTER_GIVE_UP_AFTER";

/// Timing knobs for the supervisor loop. Injectable so tests never sleep
/// for hours; production uses [`SupervisorConfig::default`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupervisorConfig {
    /// Lower bound (inclusive) of the randomized update-check interval.
    pub check_min: Duration,
    /// Upper bound (exclusive) of the randomized update-check interval.
    pub check_max: Duration,
    /// Lower bound (inclusive) of the stable channel's local tick, which
    /// makes a network check only when one is due (see [`daily_check_due`]).
    pub tick_min: Duration,
    /// Upper bound (exclusive) of the stable channel's local tick.
    pub tick_max: Duration,
    /// How long a version staged for an idle restart may wait before the
    /// sitter forces the restart.
    pub staged_restart_after: Duration,
    /// First respawn delay after an unexpected child exit.
    pub backoff_initial: Duration,
    /// Maximum respawn delay (doubling stops here).
    pub backoff_cap: Duration,
    /// Child uptime after which the backoff resets to `backoff_initial`.
    pub backoff_reset_after: Duration,
    /// Consecutive failed starts — none of which stayed up for
    /// `backoff_reset_after` — after which the sitter gives up instead of
    /// respawning forever. See [`Supervisor::report_give_up`].
    pub give_up_after_failures: u32,
    /// How long a graceful stop waits before force-killing the child.
    pub kill_timeout: Duration,
}

/// The default [`SupervisorConfig::kill_timeout`]. A stopping daemon first
/// stops the remote agents it runs for backends, each one's last work pushed
/// within a bound (intentd's executor shutdown drain, 75 s); this leaves room
/// for that and the rest of its shutdown (intent-hq/intent#8437).
pub const DEFAULT_KILL_TIMEOUT: Duration = Duration::from_secs(90);

impl Default for SupervisorConfig {
    fn default() -> Self {
        Self {
            check_min: Duration::from_secs(12 * 60 * 60),
            check_max: Duration::from_secs(24 * 60 * 60),
            tick_min: Duration::from_secs(50 * 60),
            tick_max: Duration::from_secs(70 * 60),
            staged_restart_after: Duration::from_secs(24 * 60 * 60),
            backoff_initial: Duration::from_secs(1),
            backoff_cap: Duration::from_secs(60),
            backoff_reset_after: Duration::from_secs(5 * 60),
            // Ten consecutive failures. With the backoff above (1s doubling
            // to a 60s cap) the tenth start lands ~4 minutes after the
            // first, which outlasts every transient cause we have seen — a
            // stale socket or lock left by a hard-killed daemon, a slow
            // first-boot or resume-from-sleep disk, an upgrade swapping the
            // binary underneath us — while still stopping a genuinely broken
            // install fast enough to leave one readable diagnosis instead of
            // an endless log. Any single start that survives
            // `backoff_reset_after` clears the count, so a daemon that works
            // at all can never trip it.
            give_up_after_failures: 10,
            kill_timeout: DEFAULT_KILL_TIMEOUT,
        }
    }
}

impl SupervisorConfig {
    /// Defaults with any test-only `INTENTD_SITTER_*_MS` env overrides
    /// applied.
    #[must_use]
    pub fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// [`Self::from_env`] with an injectable lookup so tests never mutate
    /// process state. Unset, empty, or unparseable values keep the default.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Self {
        let mut config = Self::default();
        let ms = |name: &str| {
            get(name)
                .and_then(|v| v.parse::<u64>().ok())
                .map(Duration::from_millis)
        };
        // One override drives both cadences, so a test runs either channel
        // at millisecond scale.
        if let Some(v) = ms(CHECK_MIN_ENV) {
            config.check_min = v;
            config.tick_min = v;
        }
        if let Some(v) = ms(CHECK_MAX_ENV) {
            config.check_max = v;
            config.tick_max = v;
        }
        if let Some(v) = ms(STAGED_RESTART_AFTER_ENV) {
            config.staged_restart_after = v;
        }
        if let Some(v) = ms(BACKOFF_INITIAL_ENV) {
            config.backoff_initial = v;
        }
        if let Some(v) = ms(BACKOFF_CAP_ENV) {
            config.backoff_cap = v;
        }
        if let Some(v) = ms(BACKOFF_RESET_ENV) {
            config.backoff_reset_after = v;
        }
        if let Some(v) = ms(KILL_TIMEOUT_ENV) {
            config.kill_timeout = v;
        }
        if let Some(v) = get(GIVE_UP_AFTER_ENV).and_then(|v| v.parse::<u32>().ok()) {
            config.give_up_after_failures = v;
        }
        config
    }
}

/// Delay until the next update check: uniformly distributed in
/// [`min`, `max`) driven by `random` (pure, so tests can assert the
/// distribution). Degenerate ranges (`max <= min`) collapse to `min`.
#[must_use]
pub fn next_check_delay(min: Duration, max: Duration, random: u64) -> Duration {
    let span = max.saturating_sub(min).as_nanos();
    if span == 0 {
        return min;
    }
    let offset = u128::from(random) % span;
    min + Duration::from_nanos(u64::try_from(offset).unwrap_or(u64::MAX))
}

/// How a channel's automatic update checks are paced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cadence {
    /// Stable: at most one successful automatic check per UTC day, polled
    /// by a cheap local tick; a found version restarts the daemon when idle.
    Daily,
    /// Alpha/beta: a check every 12–24 h plus a check on every idle request;
    /// a found version restarts the daemon when idle (forced after
    /// `staged_restart_after`).
    Periodic,
}

/// The cadence for `channel`: only stable checks once a day.
#[must_use]
pub fn cadence_for(channel: Channel) -> Cadence {
    match channel {
        Channel::Stable => Cadence::Daily,
        Channel::Beta | Channel::Alpha => Cadence::Periodic,
    }
}

/// Whether a daily (stable) check is due at `now`: no successful automatic
/// check is recorded for the current UTC date.
#[must_use]
pub fn daily_check_due(last_success: Option<OffsetDateTime>, now: OffsetDateTime) -> bool {
    last_success.is_none_or(|at| {
        at.to_offset(time::UtcOffset::UTC).date() != now.to_offset(time::UtcOffset::UTC).date()
    })
}

/// How an automatic check takes a found version, for log lines: the
/// idle-restart handshake on unix, an immediate restart elsewhere.
fn staged_restart_note() -> &'static str {
    if cfg!(unix) {
        "asking daemon to restart when idle"
    } else {
        "restarting daemon"
    }
}

/// A random `u64` from the standard library's randomly-keyed `SipHash`
/// (no `rand` dependency; jitter does not need cryptographic quality).
fn random_u64() -> u64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    RandomState::new().build_hasher().finish()
}

// Keep unknown owners distinct from stale records. Discovery must never
// signal an unverified PID, and startup must preserve inaccessible owners.
#[cfg(unix)]
fn sitter_alive(pid: nix::unistd::Pid, executable: &Path) -> io::Result<bool> {
    match nix::sys::signal::kill(pid, None) {
        Err(nix::errno::Errno::ESRCH) => return Ok(false),
        Err(error) => return Err(error.into()),
        Ok(()) => {}
    }
    #[cfg(target_os = "linux")]
    {
        let actual = match std::fs::read_link(format!("/proc/{pid}/exe")) {
            Ok(path) => path,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        // An atomic self-update leaves the old process on an unlinked inode.
        let mut deleted = executable.as_os_str().to_owned();
        deleted.push(" (deleted)");
        Ok(actual == executable || actual.as_os_str() == deleted)
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::ffi::OsStrExt;
        let mut buffer = [0_u8; 4096];
        // SAFETY: the writable buffer is valid for the supplied byte count.
        let size =
            unsafe { nix::libc::proc_pidpath(pid.as_raw(), buffer.as_mut_ptr().cast(), 4096) };
        if size <= 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(executable.as_os_str().as_bytes() == &buffer[..size.cast_unsigned() as usize])
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = executable;
        Ok(true)
    }
}

/// Read the live sitter PID for the current installation.
#[cfg(unix)]
#[must_use]
pub fn read_live_pid(path: &Path) -> Option<nix::unistd::Pid> {
    read_live_pid_for(path, &crate::self_update::running_exe().ok()?)
}

/// Read a sitter PID from a separate executable, such as a lifecycle test.
#[cfg(unix)]
#[must_use]
pub fn read_live_pid_for(path: &Path, executable: &Path) -> Option<nix::unistd::Pid> {
    let contents = std::fs::read_to_string(path).ok()?;
    let pid = contents.trim().parse::<i32>().ok().filter(|pid| *pid > 0)?;
    let pid = nix::unistd::Pid::from_raw(pid);
    sitter_alive(pid, executable).ok()?.then_some(pid)
}

#[cfg(windows)]
pub struct WindowsPid(u32);
#[cfg(windows)]
impl WindowsPid {
    #[must_use]
    pub fn as_raw(&self) -> i32 {
        self.0.cast_signed()
    }
}
#[cfg(windows)]
#[must_use]
pub fn read_live_pid(path: &Path) -> Option<WindowsPid> {
    let pid = std::fs::read_to_string(path)
        .ok()?
        .trim()
        .parse::<u32>()
        .ok()
        .filter(|pid| *pid > 0)?;
    // This is a conservative duplicate-start guard, not proof of ownership.
    // Windows control validates the saved identity on its retained handle before
    // opening any events. Access denied is not proof of death.
    let alive = crate::windows::Process::open(pid, false)
        .and_then(|process| process.exited())
        .map_or_else(|error| error.raw_os_error() != Some(87), |exited| !exited);
    alive.then_some(WindowsPid(pid))
}

/// Exclusive serve ownership, held until after the PID record is removed.
/// The separate lock file is never unlinked: removing a locked inode would
/// let another process lock a replacement while the original is still held.
/// On Unix the PID probe also protects older sitters that do not take the lock.
struct PidFile {
    path: std::path::PathBuf,
    #[cfg(unix)]
    _lock: nix::fcntl::Flock<std::fs::File>,
    #[cfg(unix)]
    stop: std::os::unix::net::UnixListener,
    #[cfg(not(unix))]
    _lock: std::fs::File,
}

impl PidFile {
    fn create(path: &Path) -> io::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut options = std::fs::OpenOptions::new();
        options.create(true).truncate(false).write(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // An exclusive handle is the Windows lifetime ownership lock.
            options.share_mode(0);
        }
        let lock = options.open(path.with_extension("lock"))?;
        #[cfg(unix)]
        let lock = nix::fcntl::Flock::lock(lock, nix::fcntl::FlockArg::LockExclusiveNonblock)
            .map_err(|(_, error)| io::Error::from(error))?;
        #[cfg(unix)]
        {
            let contents = match std::fs::read_to_string(path) {
                Ok(contents) => contents,
                Err(e) if e.kind() == io::ErrorKind::NotFound => String::new(),
                Err(e) => return Err(e),
            };
            if let Some(pid) = contents.trim().parse::<i32>().ok().filter(|pid| *pid > 0) {
                let executable = crate::self_update::running_exe()?;
                if sitter_alive(nix::unistd::Pid::from_raw(pid), &executable)? {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("another serve sitter owns {} (pid {pid})", path.display()),
                    ));
                }
            }
        }
        #[cfg(unix)]
        let stop = {
            use std::os::unix::fs::PermissionsExt;
            let socket = path.with_extension("stop");
            // The lifetime lock excludes another owner while stale control
            // state is replaced. Publish discovery only after control is ready.
            match std::fs::remove_file(&socket) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            let listener = std::os::unix::net::UnixListener::bind(&socket)?;
            std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))?;
            listener.set_nonblocking(true)?;
            listener
        };
        #[cfg(windows)]
        crate::windows::publish_identity(path)?;
        std::fs::write(path, format!("{}\n", std::process::id()))?;
        Ok(Self {
            path: path.to_path_buf(),
            _lock: lock,
            #[cfg(unix)]
            stop,
        })
    }
}

impl Drop for PidFile {
    fn drop(&mut self) {
        // Only remove the file when it still holds our pid: another serve
        // sitter may have overwritten it, and deleting its entry would
        // break `intentd restart` for that live sitter.
        let ours = std::process::id().to_string();
        if std::fs::read_to_string(&self.path).is_ok_and(|s| s.trim() == ours) {
            let _ = std::fs::remove_file(&self.path);
            #[cfg(unix)]
            let _ = std::fs::remove_file(self.path.with_extension("stop"));
        }
    }
}

/// The channel an update check should use. Flag/env selections stay pinned
/// for the process lifetime; config/default selections re-resolve from
/// `config.toml` so a running service follows `intentd sitter channel`
/// pins without a restart.
fn effective_channel(startup: ResolvedChannel, config_path: &Path) -> Channel {
    match startup.origin {
        ChannelOrigin::Flag | ChannelOrigin::Env => startup.channel,
        ChannelOrigin::Config | ChannelOrigin::Default => {
            config::resolve_channel(None, config::load_channel(config_path)).channel
        }
    }
}

/// Build a tokio runtime and drive the supervisor to completion, returning
/// the sitter's process exit code.
#[must_use]
pub fn run(
    paths: SitterPaths,
    channel: ResolvedChannel,
    passthrough: Vec<OsString>,
    config: SupervisorConfig,
    base_urls: Vec<String>,
    endpoint: Option<UpdateEndpoint>,
) -> i32 {
    let updater = match Updater::with_base_urls(paths.clone(), base_urls) {
        Ok(updater) => Arc::new(updater.with_update_endpoint(endpoint)),
        Err(e) => {
            eprintln!("intentd-sitter: {e}");
            return 1;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("intentd-sitter: failed to start async runtime: {e}");
            return 1;
        }
    };
    let supervisor = Supervisor {
        paths,
        channel,
        passthrough,
        config,
        updater,
    };
    let code = runtime.block_on(supervisor.supervise());
    // Dropping the runtime waits for in-flight `spawn_blocking` tasks — and
    // an update check abandoned mid-shutdown (its blocking HTTP client has a
    // minutes-long timeout against a stalled endpoint) must not wedge the
    // exit. Shut down in the background instead: the task is detached and
    // dies with the process.
    runtime.shutdown_background();
    code
}

struct Supervisor {
    paths: SitterPaths,
    channel: ResolvedChannel,
    passthrough: Vec<OsString>,
    config: SupervisorConfig,
    updater: Arc<Updater>,
}

impl Supervisor {
    async fn supervise(self) -> i32 {
        // Only a long-running `serve` child is babysat (startup + periodic
        // update checks, crash respawn, mid-run update restarts). One-shot
        // subcommands never touch the updater: they run the installed
        // version exactly once and their exit status passes through.
        let supervised = self.passthrough.first().is_some_and(|arg| arg == "serve");
        let mut starting = supervised && std::env::var_os(crate::startup::STARTING_ENV).is_some();
        let startup_deadline = Instant::now() + crate::readiness::timeout_from_env();

        #[cfg(windows)]
        if supervised {
            match crate::windows::ProcessTree::contain_current_process() {
                Ok(tree) => tree.retain_until_exit(),
                Err(error) => {
                    eprintln!("intentd-sitter: cannot contain supervisor process tree: {error}");
                    return 1;
                }
            }
        }
        let mut signals = match Signals::new(&self.paths.sitter_dir) {
            Ok(signals) => signals,
            Err(e) => {
                eprintln!("intentd-sitter: failed to install signal handlers: {e}");
                return 1;
            }
        };
        // Claim ownership before any startup update can mutate shared state.
        // Publish only after handlers exist, so discovery cannot expose a
        // sitter that would die to SIGHUP. Failure must not spawn a child.
        let pidfile = if supervised {
            match PidFile::create(&self.paths.pid_path) {
                Ok(guard) => Some(guard),
                Err(e) => {
                    eprintln!("intentd-sitter: cannot claim serve ownership: {e}");
                    return 1;
                }
            }
        } else {
            None
        };

        #[cfg(windows)]
        let _pidfile = pidfile;
        #[cfg(unix)]
        if let Some(pidfile) = &pidfile {
            let listener = pidfile
                .stop
                .try_clone()
                .and_then(tokio::net::UnixListener::from_std);
            match listener {
                Ok(listener) => signals.stop = Some(listener),
                Err(error) => {
                    eprintln!("intentd-sitter: cannot receive stop requests: {error}");
                    return 1;
                }
            }
        }

        let (mut current_version, mut next_check_at) = if supervised {
            let channel = self.effective_channel();
            // Stable checks at most once per UTC day: with today's check
            // already recorded, start the installed version without one.
            if let Some(version) = self
                .installed_version()
                .filter(|_| cadence_for(channel) == Cadence::Daily && !self.daily_check_is_due())
            {
                eprintln!(
                    "intentd-sitter: already checked for updates today; starting installed intentd {version}"
                );
                (version, self.finish_check(channel, false))
            } else {
                // Startup check: runs whenever one is due (always on alpha/beta).
                // Signal handlers are already installed for PID discovery. Keep
                // consuming them while network I/O is in flight, so service stop
                // never waits for a manifest/download timeout or spawns a child.
                let check = self.check(channel, CheckTrigger::Startup);
                tokio::pin!(check);
                let startup = loop {
                    tokio::select! {
                        biased;
                        event = signals.recv() => match event {
                            SignalEvent::Shutdown(signal) => { return signals.finish_stop(128 + signal); },
                            // No child exists yet; startup already checks for an
                            // update and will spawn the selected version once.
                            SignalEvent::Restart => {
                                eprintln!("intentd-sitter: restart requested during startup");
                            }
                            #[cfg(unix)]
                            SignalEvent::CheckNow | SignalEvent::CheckNowIdle => {
                                eprintln!("intentd-sitter: {} received; startup check is already running", event.name());
                            }
                        },
                        () = tokio::time::sleep_until(startup_deadline), if starting => {
                            eprintln!("intentd-sitter: startup update check timed out");
                            return 1;
                        }
                        outcome = &mut check => break outcome,
                    }
                };
                let next_check_at = self.finish_check(channel, startup.is_ok());
                let version = match startup {
                    Ok(UpdateOutcome::Installed { version, previous }) => {
                        match previous {
                            Some(previous) => {
                                eprintln!(
                                    "intentd-sitter: updated intentd {previous} -> {version}"
                                );
                            }
                            None => eprintln!("intentd-sitter: installed intentd {version}"),
                        }
                        version
                    }
                    Ok(UpdateOutcome::AlreadyCurrent { version }) => version,
                    Err(e) => {
                        eprintln!("intentd-sitter: update check failed: {e}");
                        let state = state::load(&self.paths.state_path);
                        if let Some(version) = state
                            .current_version
                            .filter(|v| self.paths.daemon_binary(v).exists())
                        {
                            eprintln!(
                                "intentd-sitter: falling back to installed intentd {version}"
                            );
                            version
                        } else {
                            eprintln!(
                                "intentd-sitter: no intentd daemon is installed for channel {} \
                             and the update check failed; cannot start (check network access \
                             and retry)",
                                self.channel.channel
                            );
                            return 1;
                        }
                    }
                };
                (version, next_check_at)
            }
        } else {
            // One-shot: resolve the installed version with no updater
            // activity (no manifest fetch, no state.json write, no prune).
            let state = state::load(&self.paths.state_path);
            let version = if let Some(version) = state
                .current_version
                .filter(|v| self.paths.daemon_binary(v).exists())
            {
                // The channel flag only governs updater behavior, which
                // one-shots don't have; surface a mismatch but run anyway.
                if state.channel != self.channel.channel {
                    eprintln!(
                        "intentd-sitter: note: channel {} requested but the installed \
                         daemon was installed from channel {}; one-shot commands run \
                         the installed daemon as-is",
                        self.channel.channel, state.channel
                    );
                }
                version
            } else {
                eprintln!(
                    "intentd-sitter: no intentd daemon is installed for channel {}; \
                     start the daemon first (`intentd serve` or \
                     `brew services start intentd`) so it gets installed",
                    self.channel.channel
                );
                return 1;
            };
            // Never polled: the periodic-check select arm is serve-only.
            (version, Instant::now())
        };

        let mut backoff = self.config.backoff_initial;
        // Failed starts since the last one that stayed up (see
        // `give_up_after_failures`); reset wherever the backoff resets.
        let mut failures: u32 = 0;
        // Version of the child that last ran (successfully spawned):
        // spawning a different one means the respawn is update-triggered,
        // which the child is told via UPDATE_RESTART_ENV. Failed spawns
        // don't count — retrying an updated version that couldn't spawn is
        // still update-triggered relative to the version that last ran.
        // Accepted trade-off: recorded at spawn, so if the freshly updated
        // version crashes before its startup resume sweep completes, the
        // subsequent respawn is same-version and unmarked — with
        // `agents.resumeInterruptedOnStart=off`, agents interrupted by the
        // update then stay unresumed (a crash respawn is a plain restart).
        let mut last_ran_version: Option<String> = None;
        // When a version was first handed to the running child for an idle
        // restart, so the fallback timer forces it once `staged_restart_after`
        // passes. Set to `None` on every spawn.
        let mut staged_at: Option<Instant>;

        loop {
            let binary = self.paths.daemon_binary(&current_version);
            let mut command = tokio::process::Command::new(&binary);
            command
                .args(&self.passthrough)
                .kill_on_drop(true)
                .env_remove(crate::startup::STARTING_ENV);
            if last_ran_version
                .as_ref()
                .is_some_and(|last| *last != current_version)
            {
                command.env(UPDATE_RESTART_ENV, "1");
            } else {
                // Clear rather than inherit: if the sitter itself was
                // launched with the marker set, a first spawn, crash
                // respawn, or same-version restart must not carry it.
                command.env_remove(UPDATE_RESTART_ENV);
            }
            // Advertise the SIGUSR2 idle-restart handshake only where the
            // sitter honors it: a supervised child on unix. Clear it
            // elsewhere so a one-shot never inherits a stale marker.
            if cfg!(unix) && supervised {
                command.env(IDLE_RESTART_ENV, "1");
                command.env(EXACT_UPDATE_ENV, "1");
            } else {
                command.env_remove(IDLE_RESTART_ENV);
                command.env_remove(EXACT_UPDATE_ENV);
            }
            let mut child = match command.spawn() {
                Ok(child) => child,
                Err(e) => {
                    // "failed to spawn" is part of the install-script log
                    // contract (see the `what` match in the wait arm below).
                    let what = format!("failed to spawn {}: {e}", binary.display());
                    if !supervised || starting {
                        eprintln!("intentd-sitter: {what}");
                        return 1;
                    }
                    // A binary that cannot be spawned at all (missing,
                    // truncated, wrong arch) is as permanent as one that
                    // starts and dies, so it feeds the same counter.
                    failures += 1;
                    eprintln!("intentd-sitter: {what}");
                    // A failed start forces an off-schedule channel re-check
                    // (see the module docs and the wait arm below): a fix
                    // published on the channel heals the loop.
                    match self
                        .check_after_failed_start(
                            &current_version,
                            &mut signals,
                            &mut next_check_at,
                        )
                        .await
                    {
                        FailedStartCheck::Respawn(version) => {
                            current_version = version;
                            backoff = self.config.backoff_initial;
                            failures = 0;
                            continue;
                        }
                        FailedStartCheck::Shutdown(code) => {
                            return signals.finish_stop(code);
                        }
                        FailedStartCheck::RestartRequested => {
                            self.refresh_version_from_state(&mut current_version);
                            backoff = self.config.backoff_initial;
                            failures = 0;
                            continue;
                        }
                        FailedStartCheck::NothingNewer => {}
                    }
                    if failures >= self.config.give_up_after_failures {
                        self.report_give_up(failures);
                        return 0;
                    }
                    match self.backoff_sleep(&mut backoff, &mut signals).await {
                        BackoffOutcome::Shutdown(code) => {
                            return signals.finish_stop(code);
                        }
                        BackoffOutcome::RestartRequested => {
                            self.refresh_version_from_state(&mut current_version);
                            backoff = self.config.backoff_initial;
                            failures = 0;
                            continue;
                        }
                        #[cfg(unix)]
                        BackoffOutcome::CheckNowRequested => {
                            match self
                                .check_now(
                                    self.effective_channel(),
                                    &current_version,
                                    RestartStyle::Now,
                                    &mut signals,
                                    &mut next_check_at,
                                )
                                .await
                            {
                                CheckNowOutcome::Shutdown(signal) => {
                                    return signals.finish_stop(128 + signal);
                                }
                                CheckNowOutcome::RestartRequested => {
                                    self.refresh_version_from_state(&mut current_version);
                                }
                                CheckNowOutcome::Respawn { version, .. } => {
                                    current_version = version;
                                }
                                CheckNowOutcome::Unchanged => {}
                            }
                            backoff = self.config.backoff_initial;
                            failures = 0;
                            continue;
                        }
                        BackoffOutcome::Elapsed => continue,
                    }
                }
            };
            #[cfg(windows)]
            let restart_pending = signals.restart_pending.is_some();
            #[cfg(unix)]
            let restart_pending = false;
            if starting || restart_pending {
                #[cfg(windows)]
                {
                    signals.restart_during_readiness = false;
                }
                if !self
                    .await_initial_readiness(&binary, &current_version, &mut child, &mut signals)
                    .await
                {
                    let exit = if self.graceful_stop(&mut child).await {
                        signals.finish_stop(1)
                    } else {
                        1
                    };
                    #[cfg(windows)]
                    if signals.restart_during_readiness {
                        self.refresh_version_from_state(&mut current_version);
                        continue;
                    }
                    return exit;
                }
                #[cfg(windows)]
                if let Some(nonce) = signals.restart_pending.take() {
                    if let Err(error) = signals.control.finish(&nonce) {
                        eprintln!("intentd-sitter: restart acknowledgment failed: {error}");
                    }
                }
                starting = false;
            }
            last_ran_version = Some(current_version.clone());
            staged_at = None;
            let spawned_at = Instant::now();

            // Supervise this child until it exits or the sitter stops it.
            loop {
                let staged_deadline =
                    staged_at.and_then(|at| at.checked_add(self.config.staged_restart_after));
                tokio::select! {
                    status = child.wait() => {
                        // The failure phrasings built here ("exited
                        // unexpectedly", "failed waiting on intentd", plus
                        // "failed to spawn" above) and the give-up banner in
                        // `report_give_up` are a detection contract with
                        // scripts/install.sh and scripts/install.ps1: their
                        // post-timeout diagnosis greps this run's service log
                        // for these substrings. Reword only in lockstep with
                        // both scripts and the `install_log_contract_*` tests
                        // in tests/supervisor_e2e.rs.
                        let what = match status {
                            Ok(status) if !supervised => return exit_code(status),
                            // On Windows a clean exit only follows
                            // `system.shutdown` (a kill exits non-zero), so it
                            // still ends supervision.
                            #[cfg(windows)]
                            Ok(status) if status.success() => return 0,
                            // The daemon's answer to SIGUSR2 (idle now):
                            // respawn on the state.json version at once —
                            // the SIGHUP path without the stop. Not a
                            // failure: no backoff, no re-check, no counter.
                            Ok(status) if is_restart_for_update(status) => {
                                eprintln!(
                                    "intentd-sitter: intentd {current_version} exited to restart for a staged update; respawning"
                                );
                                self.refresh_version_from_state(&mut current_version);
                                backoff = self.config.backoff_initial;
                                failures = 0;
                                break; // respawn (possibly a new version)
                            }
                            // A stop that reached the sitter with the child
                            // (Ctrl-C, a service manager signalling the whole
                            // group) is a stop. Any other exit, clean ones
                            // included, is respawned: a stray SIGTERM to the
                            // daemon alone must not take the service down.
                            Ok(status) => {
                                if pending_shutdown(&mut signals).await {
                                    return signals.finish_stop(exit_code(status));
                                }
                                format!(
                                    "intentd {current_version} exited unexpectedly ({})",
                                    describe_exit(status)
                                )
                            }
                            Err(e) if !supervised => {
                                eprintln!(
                                    "intentd-sitter: failed waiting on intentd {current_version}: {e}"
                                );
                                return 1;
                            }
                            Err(e) => format!(
                                "failed waiting on intentd {current_version}: {e}"
                            ),
                        };
                        // A start that lasted `backoff_reset_after` counts as
                        // a real serve: it clears both the backoff and the
                        // give-up counter, so a daemon that crashes only
                        // occasionally keeps being respawned forever.
                        if spawned_at.elapsed() >= self.config.backoff_reset_after {
                            backoff = self.config.backoff_initial;
                            failures = 0;
                        }
                        failures += 1;
                        eprintln!("intentd-sitter: {what}");
                        // A failed start forces an off-schedule channel
                        // re-check (see the module docs): a fix published on
                        // the channel is installed and respawned instead of
                        // respawning the broken version until give-up.
                        match self
                            .check_after_failed_start(&current_version, &mut signals, &mut next_check_at)
                            .await
                        {
                            FailedStartCheck::Respawn(version) => {
                                current_version = version;
                                backoff = self.config.backoff_initial;
                                failures = 0;
                                break; // respawn the fixed version immediately
                            }
                            FailedStartCheck::Shutdown(code) => { return signals.finish_stop(code); },
                                                        FailedStartCheck::RestartRequested => {
                                self.refresh_version_from_state(&mut current_version);
                                backoff = self.config.backoff_initial;
                                failures = 0;
                                break; // respawn the state.json version
                            }
                            FailedStartCheck::NothingNewer => {}
                        }
                        if failures >= self.config.give_up_after_failures {
                            self.report_give_up(failures);
                            return 0;
                        }
                        match self.backoff_sleep(&mut backoff, &mut signals).await {
                            BackoffOutcome::Shutdown(code) => { return signals.finish_stop(code); },
                                                        BackoffOutcome::RestartRequested => {
                                self.refresh_version_from_state(&mut current_version);
                                backoff = self.config.backoff_initial;
                                failures = 0;
                            }
                            #[cfg(unix)]
                            BackoffOutcome::CheckNowRequested => {
                                match self
                                    .check_now(self.effective_channel(), &current_version, RestartStyle::Now, &mut signals, &mut next_check_at)
                                    .await
                                {
                                    CheckNowOutcome::Shutdown(signal) => { return signals.finish_stop(128 + signal); },
                                    CheckNowOutcome::RestartRequested => {
                                        self.refresh_version_from_state(&mut current_version);
                                    }
                                    CheckNowOutcome::Respawn { version, .. } => current_version = version,
                                    CheckNowOutcome::Unchanged => {}
                                }
                                backoff = self.config.backoff_initial;
                                failures = 0;
                            }
                            BackoffOutcome::Elapsed => {}
                        }
                        break; // respawn (possibly a new version after SIGHUP)
                    }
                    () = async {
                        if let Some(deadline) = staged_deadline {
                            tokio::time::sleep_until(deadline).await;
                        }
                    }, if supervised && staged_deadline.is_some() => {
                        if let Some(version) = self.staged_version(&current_version) {
                            eprintln!(
                                "intentd-sitter: staged intentd {version} was not taken within {:?}; restarting daemon",
                                self.config.staged_restart_after
                            );
                            self.graceful_stop(&mut child).await;
                            current_version = version;
                            backoff = self.config.backoff_initial;
                            failures = 0;
                            break; // respawn the staged version
                        }
                        staged_at = None;
                    }
                    () = tokio::time::sleep_until(next_check_at), if supervised => {
                        let channel = self.effective_channel();
                        let cadence = cadence_for(channel);
                        let should_check = match cadence {
                            Cadence::Daily => self.daily_check_is_due(),
                            Cadence::Periodic => true,
                        };
                        let mut found = None;
                        let mut succeeded = false;
                        if should_check {
                            match self.check(channel, CheckTrigger::Daily).await {
                                Ok(UpdateOutcome::Installed { version, previous }) => {
                                    succeeded = true;
                                    eprintln!(
                                        "intentd-sitter: installed intentd {version} (was {}); {}",
                                        previous.as_deref().unwrap_or("none"),
                                        staged_restart_note()
                                    );
                                    found = Some(version);
                                }
                                // "Already current" relative to the manifest,
                                // but not the version running: a staged install
                                // (from an earlier check or a concurrent updater).
                                Ok(UpdateOutcome::AlreadyCurrent { version })
                                    if version != current_version
                                        && self.paths.daemon_binary(&version).exists() =>
                                {
                                    succeeded = true;
                                    eprintln!(
                                        "intentd-sitter: found staged intentd {version} (was {current_version}); {}",
                                        staged_restart_note()
                                    );
                                    found = Some(version);
                                }
                                Ok(UpdateOutcome::AlreadyCurrent { .. }) => succeeded = true,
                                Err(e) => eprintln!(
                                    "intentd-sitter: update check failed: {e}; {}",
                                    match cadence {
                                        Cadence::Daily => "will retry at the next tick",
                                        Cadence::Periodic => "will retry at the next scheduled check",
                                    }
                                ),
                            }
                        }
                        next_check_at = self.finish_check(channel, succeeded);
                        if let Some(version) = found {
                            // The idle-restart handshake is unix-only;
                            // elsewhere restart at once, as before.
                            #[cfg(unix)]
                            {
                                let _ = version;
                                forward_signal(&child, nix::sys::signal::Signal::SIGUSR2 as i32);
                                staged_at.get_or_insert_with(Instant::now);
                            }
                            #[cfg(not(unix))]
                            {
                                self.graceful_stop(&mut child).await;
                                current_version = version;
                                backoff = self.config.backoff_initial;
                                failures = 0;
                                break; // respawn the new version
                            }
                        }
                    }
                    event = signals.recv() => {
                        let signal = match event {
                            // `intentd restart` (SIGHUP): stop the child
                            // gracefully and respawn it on the current
                            // state.json version — activating a prior
                            // `sitter channel --redownload` install — with
                            // the backoff reset. The sitter never exits on
                            // SIGHUP; the channel pin is re-resolved by the
                            // next periodic check as usual. One-shots have
                            // no supervised child to restart.
                            SignalEvent::Restart => {
                                if !supervised {
                                    eprintln!("intentd-sitter: ignoring SIGHUP (one-shot invocation)");
                                    continue;
                                }
                                eprintln!("intentd-sitter: restart requested; restarting intentd");
                                self.graceful_stop(&mut child).await;
                                self.refresh_version_from_state(&mut current_version);
                                backoff = self.config.backoff_initial;
                                failures = 0;
                                break; // respawn (possibly a new version)
                            }
                            // `kill -USR1` (update now): run the update
                            // check immediately — the same path as the
                            // periodic check, rescheduling it — and
                            // restart the daemon only when a different
                            // version installed; already current or a
                            // failed check leaves it running. One-shots
                            // have no updater.
                            #[cfg(unix)]
                            SignalEvent::CheckNow => {
                                if !supervised {
                                    eprintln!("intentd-sitter: ignoring SIGUSR1 (one-shot invocation)");
                                    continue;
                                }
                                eprintln!("intentd-sitter: SIGUSR1 received; checking for updates now");
                                match self
                                    .check_now(self.effective_channel(), &current_version, RestartStyle::Now, &mut signals, &mut next_check_at)
                                    .await
                                {
                                    CheckNowOutcome::Respawn { version, .. } => {
                                        self.graceful_stop(&mut child).await;
                                        current_version = version;
                                        backoff = self.config.backoff_initial;
                                        failures = 0;
                                        break; // respawn the new version
                                    }
                                    CheckNowOutcome::Unchanged => continue, // daemon untouched
                                    CheckNowOutcome::RestartRequested => {
                                        self.graceful_stop(&mut child).await;
                                        self.refresh_version_from_state(&mut current_version);
                                        backoff = self.config.backoff_initial;
                                        failures = 0;
                                        break; // respawn (possibly a new version)
                                    }
                                    // Fall through to the shutdown handling
                                    // below, exactly as if the signal had
                                    // arrived outside the check.
                                    CheckNowOutcome::Shutdown(signal) => signal,
                                }
                            }
                            // `kill -USR2` (update when idle): the same
                            // check, but a staged version is handed to the
                            // daemon as SIGUSR2 instead of a SIGTERM; it
                            // exits with RESTART_FOR_UPDATE_EXIT_CODE once
                            // idle and the wait arm respawns it. The child
                            // keeps running here whatever the check found —
                            // unless a SIGUSR1 arrived mid-check and
                            // escalated the restart to "now".
                            #[cfg(unix)]
                            SignalEvent::CheckNowIdle => {
                                if !supervised {
                                    eprintln!("intentd-sitter: ignoring SIGUSR2 (one-shot invocation)");
                                    continue;
                                }
                                let channel = self.effective_channel();
                                // Stable, already checked today: no network
                                // check, but still hand over a staged version.
                                if cadence_for(channel) == Cadence::Daily && !self.daily_check_is_due() {
                                    // The channel may have just switched to
                                    // stable: keep the tick no further off.
                                    next_check_at = next_check_at.min(Instant::now() + self.tick_delay());
                                    if let Some(version) = self.staged_version(&current_version) {
                                        eprintln!(
                                            "intentd-sitter: SIGUSR2 received; already checked for updates today; \
                                             asking daemon to restart into staged intentd {version} when idle"
                                        );
                                        forward_signal(&child, nix::sys::signal::Signal::SIGUSR2 as i32);
                                        staged_at.get_or_insert_with(Instant::now);
                                    } else {
                                        eprintln!(
                                            "intentd-sitter: SIGUSR2 received; already checked for updates today; nothing staged"
                                        );
                                    }
                                    continue; // daemon untouched
                                }
                                eprintln!("intentd-sitter: SIGUSR2 received; checking for updates now (restart when idle)");
                                match self
                                    .check_now(channel, &current_version, RestartStyle::WhenIdle, &mut signals, &mut next_check_at)
                                    .await
                                {
                                    CheckNowOutcome::Respawn { style: RestartStyle::WhenIdle, .. } => {
                                        forward_signal(&child, nix::sys::signal::Signal::SIGUSR2 as i32);
                                        staged_at.get_or_insert_with(Instant::now);
                                        continue; // keep supervising until it exits
                                    }
                                    CheckNowOutcome::Respawn { version, style: RestartStyle::Now } => {
                                        self.graceful_stop(&mut child).await;
                                        current_version = version;
                                        backoff = self.config.backoff_initial;
                                        failures = 0;
                                        break; // respawn the new version
                                    }
                                    CheckNowOutcome::Unchanged => continue, // daemon untouched
                                    CheckNowOutcome::RestartRequested => {
                                        self.graceful_stop(&mut child).await;
                                        self.refresh_version_from_state(&mut current_version);
                                        backoff = self.config.backoff_initial;
                                        failures = 0;
                                        break; // respawn (possibly a new version)
                                    }
                                    CheckNowOutcome::Shutdown(signal) => signal,
                                }
                            }
                            SignalEvent::Shutdown(signal) => signal,
                        };
                        #[cfg(windows)]
                        {
                            let _ = signal;
                            self.graceful_stop(&mut child).await;
                            return 0;
                        }
                        #[cfg(unix)]
                        {
                            forward_signal(&child, signal);
                            let status = match tokio::time::timeout(self.config.kill_timeout, child.wait()).await {
                                Ok(Ok(status)) => status,
                                Ok(Err(e)) => {
                                    eprintln!("intentd-sitter: failed waiting on intentd: {e}");
                                    return 1;
                                }
                                Err(_) => {
                                    eprintln!(
                                        "intentd-sitter: intentd did not exit within {:?} of forwarded signal; killing",
                                        self.config.kill_timeout
                                    );
                                    return if force_kill(&mut child).await {
                                        signals.finish_stop(128 + signal)
                                    } else {
                                        128 + signal
                                    };
                                }
                            };
                            return signals.finish_stop(exit_code(status));
                        }
                    }
                }
            }
        }
    }

    /// The channel for the next check: re-resolved from `config.toml`
    /// unless flag/env pinned it (see [`effective_channel`]).
    fn effective_channel(&self) -> Channel {
        effective_channel(self.channel, &self.paths.config_path)
    }

    /// One blocking update check on the blocking pool (the updater's HTTP
    /// client is blocking; never run it on the async runtime).
    async fn check(
        &self,
        channel: Channel,
        trigger: CheckTrigger,
    ) -> Result<UpdateOutcome, UpdateError> {
        let updater = Arc::clone(&self.updater);
        let outcome =
            tokio::task::spawn_blocking(move || updater.check_and_install(channel, trigger))
                .await
                .map_err(|e| UpdateError::Io(io::Error::other(e)))?;
        // The sitter's own binary rides the same cadence, in the background
        // so no daemon check waits on it; it never restarts anything (the
        // next service start runs it).
        crate::self_update::spawn_check(Arc::clone(&self.updater));
        outcome
    }

    /// The next stable tick delay, in [`tick_min`, `tick_max`).
    fn tick_delay(&self) -> Duration {
        next_check_delay(self.config.tick_min, self.config.tick_max, random_u64())
    }

    /// Whether a stable daily check is due now ([`daily_check_due`] against
    /// the recorded `last_check_at`).
    fn daily_check_is_due(&self) -> bool {
        daily_check_due(
            state::load(&self.paths.state_path).last_check_at,
            OffsetDateTime::now_utc(),
        )
    }

    /// The installed `state.json` version, if its binary exists.
    fn installed_version(&self) -> Option<String> {
        state::load(&self.paths.state_path)
            .current_version
            .filter(|v| self.paths.daemon_binary(v).exists())
    }

    /// An installed `state.json` version other than the running one: staged
    /// for a restart the daemon has not made yet.
    fn staged_version(&self, running: &str) -> Option<String> {
        self.installed_version().filter(|v| v != running)
    }

    /// After a check (or a skipped one): pick the next check time for
    /// `channel`'s cadence — the stable tick in [`tick_min`, `tick_max`),
    /// otherwise [`check_min`, `check_max`) — and persist it, so restarts
    /// don't reset the clock. `record_success` (a successful automatic
    /// check) also sets `last_check_at = now`, which is what makes the
    /// stable daily check not due until the UTC day rolls over; failed and
    /// manual checks leave it alone.
    fn finish_check(&self, channel: Channel, record_success: bool) -> Instant {
        let delay = match cadence_for(channel) {
            Cadence::Daily => self.tick_delay(),
            Cadence::Periodic => {
                next_check_delay(self.config.check_min, self.config.check_max, random_u64())
            }
        };
        let now = OffsetDateTime::now_utc();
        let Ok(_lock) = state::lock(&self.paths.state_path) else {
            eprintln!("intentd-sitter: failed to lock update state; not persisting schedule");
            return Instant::now() + delay;
        };
        let mut state = state::load(&self.paths.state_path);
        if record_success {
            state.last_check_at = Some(now);
        }
        state.next_check_at = Some(now + delay);
        if let Err(e) = state::save(&self.paths.state_path, &state) {
            eprintln!("intentd-sitter: failed to persist state.json: {e}");
        }
        Instant::now() + delay
    }

    /// Re-resolve the version to respawn from `state.json` (the SIGHUP and
    /// restart-for-update semantics): picks up whatever `sitter channel
    /// --redownload` force-installed or a SIGUSR2 check staged, keeping the
    /// current version when `state.json` names nothing installed.
    fn refresh_version_from_state(&self, current_version: &mut String) {
        let state = state::load(&self.paths.state_path);
        match state
            .current_version
            .filter(|v| self.paths.daemon_binary(v).exists())
        {
            Some(version) => *current_version = version,
            None => eprintln!(
                "intentd-sitter: state.json names no installed version; \
                 respawning intentd {current_version}"
            ),
        }
    }

    /// One off-schedule channel check after a failed daemon start, on top
    /// of the periodic schedule (which it re-arms, persisting `state.json`
    /// so `last_check_at` keeps moving while crash-looping and the stall is
    /// diagnosable). Reports a version to respawn when the channel published
    /// a fix — or when the check finds a version a concurrent updater (e.g.
    /// `sitter channel --redownload`) installed while the loop was crashing;
    /// [`FailedStartCheck::NothingNewer`] sends the caller to its normal
    /// backoff/give-up handling.
    ///
    /// Signals are observed while the check runs: a shutdown or restart
    /// request must not be deferred behind the manifest fetch (30s timeout)
    /// or an update download (10min timeout), or service stop/restart could
    /// exceed the service manager's own timeout exactly when the daemon is
    /// crash-looping. The abandoned check finishes on the blocking pool (or
    /// dies with the process); an install it commits is adopted by the next
    /// respawn's re-check via the concurrent-updater arm above.
    async fn check_after_failed_start(
        &self,
        current_version: &str,
        signals: &mut Signals,
        next_check_at: &mut Instant,
    ) -> FailedStartCheck {
        let channel = self.effective_channel();
        let check = self.check(channel, CheckTrigger::Startup);
        tokio::pin!(check);
        #[cfg_attr(
            windows,
            expect(
                clippy::never_loop,
                reason = "Windows restart and shutdown both leave the failed-start check"
            )
        )]
        let outcome = loop {
            tokio::select! {
                outcome = &mut check => break outcome,
                event = signals.recv() => match event {
                    SignalEvent::Shutdown(signal) => {
                        return FailedStartCheck::Shutdown(128 + signal);
                    }
                    SignalEvent::Restart => {
                        eprintln!("intentd-sitter: restart requested; restarting intentd");
                        return FailedStartCheck::RestartRequested;
                    }
                    // A check is already in flight, which is exactly what
                    // SIGUSR1/SIGUSR2 ask for: let it finish (there is no
                    // running child to hand a staged version to anyway).
                    #[cfg(unix)]
                    SignalEvent::CheckNow | SignalEvent::CheckNowIdle => {
                        eprintln!(
                            "intentd-sitter: {} received; an update check is already running",
                            event.name()
                        );
                    }
                },
            }
        };
        *next_check_at = self.finish_check(channel, outcome.is_ok());
        match outcome {
            Ok(UpdateOutcome::Installed { version, previous }) => {
                eprintln!(
                    "intentd-sitter: installed intentd {version} (was {}); \
                     restarting daemon",
                    previous.as_deref().unwrap_or("none")
                );
                FailedStartCheck::Respawn(version)
            }
            // "Already current" relative to the manifest, but not the
            // version this loop has been respawning: a concurrent updater
            // installed it after the failed start. Respawn it instead of
            // sticking with (or giving up on) the crashing version.
            Ok(UpdateOutcome::AlreadyCurrent { version })
                if version != current_version && self.paths.daemon_binary(&version).exists() =>
            {
                eprintln!(
                    "intentd-sitter: found concurrently installed intentd {version} \
                     (was {current_version}); restarting daemon"
                );
                FailedStartCheck::Respawn(version)
            }
            Ok(UpdateOutcome::AlreadyCurrent { .. }) => FailedStartCheck::NothingNewer,
            Err(e) => {
                eprintln!("intentd-sitter: update check failed: {e}");
                FailedStartCheck::NothingNewer
            }
        }
    }

    /// The SIGUSR1 ("update now") / SIGUSR2 ("update when idle") check: one
    /// immediate on-demand check on top of the periodic schedule (which it
    /// re-arms, persisting `state.json` exactly like a periodic check).
    /// `style` is how a found version is to be taken: the caller performs
    /// the stop or the SIGUSR2 hand-off per the style the outcome carries.
    /// A SIGUSR1 arriving while an idle-mode check is in flight escalates
    /// it to [`RestartStyle::Now`] (SIGUSR1's "update now" always wins); a
    /// SIGUSR2 never downgrades an immediate check. Selects on
    /// `signals.recv()` while the check runs (like
    /// [`Supervisor::check_after_failed_start`]) so a stalled update
    /// endpoint — the updater's download timeout is minutes long — can never
    /// make SIGTERM/SIGHUP service management hang behind an in-flight
    /// check; a signal cutting the check short leaves the schedule
    /// untouched (the abandoned check re-arms nothing).
    #[cfg(unix)]
    async fn check_now(
        &self,
        channel: Channel,
        current_version: &str,
        mut style: RestartStyle,
        signals: &mut Signals,
        next_check_at: &mut Instant,
    ) -> CheckNowOutcome {
        let trigger = match style {
            RestartStyle::Now => CheckTrigger::Manual,
            RestartStyle::WhenIdle => CheckTrigger::Idle,
        };
        // Only the idle request is automatic; a manual check never counts
        // as the day's check.
        let automatic = trigger == CheckTrigger::Idle;
        let check = self.check(channel, trigger);
        tokio::pin!(check);
        let outcome = loop {
            tokio::select! {
                outcome = &mut check => break outcome,
                event = signals.recv() => match event {
                    SignalEvent::Shutdown(signal) => {
                        return CheckNowOutcome::Shutdown(signal);
                    }
                    SignalEvent::Restart => {
                        eprintln!("intentd-sitter: restart requested; restarting intentd");
                        return CheckNowOutcome::RestartRequested;
                    }
                    // A check is already in flight, which is exactly what
                    // SIGUSR1 asks for: let it finish, but restart at once
                    // when it finds something, even if the check started
                    // as an idle-mode one.
                    SignalEvent::CheckNow => {
                        if matches!(style, RestartStyle::WhenIdle) {
                            eprintln!(
                                "intentd-sitter: SIGUSR1 received; an update check is already \
                                 running, escalating it to restart now"
                            );
                            style = RestartStyle::Now;
                        } else {
                            eprintln!(
                                "intentd-sitter: SIGUSR1 received; an update check is already running"
                            );
                        }
                    }
                    // Never downgrades an immediate check to idle mode.
                    SignalEvent::CheckNowIdle => {
                        eprintln!(
                            "intentd-sitter: SIGUSR2 received; an update check is already running"
                        );
                    }
                },
            }
        };
        *next_check_at = self.finish_check(channel, automatic && outcome.is_ok());
        match outcome {
            Ok(UpdateOutcome::Installed { version, previous }) => {
                eprintln!(
                    "intentd-sitter: installed intentd {version} (was {}); {}",
                    previous.as_deref().unwrap_or("none"),
                    style.describe()
                );
                CheckNowOutcome::Respawn { version, style }
            }
            Ok(UpdateOutcome::AlreadyCurrent { version })
                if version != current_version && self.paths.daemon_binary(&version).exists() =>
            {
                eprintln!(
                    "intentd-sitter: found concurrently installed intentd {version} \
                     (was {current_version}); {}",
                    style.describe()
                );
                CheckNowOutcome::Respawn { version, style }
            }
            Ok(UpdateOutcome::AlreadyCurrent { version }) => {
                eprintln!("intentd-sitter: intentd {version} is already current");
                CheckNowOutcome::Unchanged
            }
            Err(e) => {
                eprintln!("intentd-sitter: update check failed: {e}");
                CheckNowOutcome::Unchanged
            }
        }
    }

    /// Report a permanently failing daemon on the way out of serve mode.
    ///
    /// The caller must `return 0` right after: launchd (`KeepAlive` with
    /// `SuccessfulExit: false`) and systemd (`Restart=on-failure`) both
    /// relaunch a non-zero exit, so giving up with a failure status would
    /// only move the respawn loop one level up. A clean exit is what makes
    /// the service stay down until a human fixes the cause.
    ///
    /// The daemon inherits the sitter's stdio, so its own error message is
    /// already in the same log directly above this banner (the supervise
    /// loop also logs each failure before its re-check) — point at it
    /// rather than trying to guess the cause.
    ///
    /// "times in a row without ever staying up" is how `scripts/install.sh`
    /// and `scripts/install.ps1` recognize this banner (the install-script
    /// log contract; see the wait arm in [`Supervisor::supervise`]): reword
    /// only in lockstep with both scripts and the `install_log_contract_*`
    /// tests in `tests/supervisor_e2e.rs`.
    fn report_give_up(&self, failures: u32) {
        eprintln!(
            "intentd-sitter: intentd failed {failures} times in a row without ever staying up \
             for {:?}; this looks permanent, not transient, so the sitter is giving up instead \
             of respawning it forever",
            self.config.backoff_reset_after
        );
        eprintln!(
            "intentd-sitter: the daemon's own error is logged above — read it first. A common \
             cause is a data dir written by a newer intentd (downgrades are unsupported): \
             install the newer version again, or point INTENTD_DATA_DIR at a different dir"
        );
        eprintln!(
            "intentd-sitter: exiting 0 so the service manager leaves it stopped; once the cause \
             is fixed, start it again (`intentd serve`, `brew services start intentd`, or \
             `systemctl --user restart intentd`)"
        );
    }

    /// Sleep the current backoff delay (doubling it, capped, for next
    /// time), reporting how the sleep ended so the caller can exit on a
    /// shutdown signal or re-resolve the version from `state.json` (and
    /// reset the backoff) on a restart request (SIGHUP).
    async fn backoff_sleep(&self, backoff: &mut Duration, signals: &mut Signals) -> BackoffOutcome {
        let delay = *backoff;
        *backoff = backoff.saturating_mul(2).min(self.config.backoff_cap);
        eprintln!("intentd-sitter: respawning intentd in {delay:?}");
        tokio::select! {
            () = tokio::time::sleep(delay) => BackoffOutcome::Elapsed,
            event = signals.recv() => match event {
                SignalEvent::Shutdown(signal) => BackoffOutcome::Shutdown(128 + signal),
                SignalEvent::Restart => {
                    eprintln!("intentd-sitter: restart requested; restarting intentd");
                    BackoffOutcome::RestartRequested
                }
                // No child is running during a backoff, so there is nothing
                // to hand a staged version to: SIGUSR2 checks and respawns
                // exactly like SIGUSR1 here.
                #[cfg(unix)]
                SignalEvent::CheckNow | SignalEvent::CheckNowIdle => {
                    eprintln!(
                        "intentd-sitter: {} received; checking for updates now",
                        event.name()
                    );
                    BackoffOutcome::CheckNowRequested
                }
            },
        }
    }

    /// A background launch must answer before entering normal crash recovery.
    async fn await_initial_readiness(
        &self,
        binary: &Path,
        version: &str,
        child: &mut tokio::process::Child,
        signals: &mut Signals,
    ) -> bool {
        use crate::readiness::{versions_match, ProbeStatus, StartupBudget};
        let mut budget = StartupBudget::new(crate::readiness::timeout_from_env());
        loop {
            let probe = crate::readiness::probe_status_async(binary);
            tokio::select! {
                biased;
                status = child.wait() => {
                    eprintln!("intentd-sitter: daemon exited before startup readiness: {status:?}");
                    return false;
                }
                event = signals.recv() => {
                    if matches!(event, SignalEvent::Shutdown(_)) {
                        return false;
                    }
                    #[cfg(windows)]
                    if matches!(event, SignalEvent::Restart) {
                        signals.restart_during_readiness = true;
                        return false;
                    }
                }
                () = tokio::time::sleep_until(budget.deadline.into()) => {
                    eprintln!("intentd-sitter: startup readiness timed out");
                    return false;
                }
                result = probe => {
                    budget.observe(&result);
                    if result == ProbeStatus::Failed {
                        eprintln!("intentd-sitter: daemon startup failed");
                        return false;
                    }
                    if matches!(result, ProbeStatus::Ready(actual) if versions_match(&actual, version)) {
                        // Another daemon can answer while this child has
                        // already exited but `child.wait()` has not woken yet
                        // (exit notification is asynchronous on every platform).
                        match child.try_wait() {
                            Ok(None) => {}
                            status => {
                                eprintln!(
                                    "intentd-sitter: daemon exited before startup readiness: {status:?}"
                                );
                                return false;
                            }
                        }
                        #[cfg(windows)]
                        if !child.id().is_some_and(|pid| {
                            crate::windows::Process::open(pid, false).is_ok_and(|process| {
                                process.matches_record(&self.paths.data_dir.join("intentd.pid"), pid)
                            })
                        }) {
                            // A booting unsupervised daemon can answer while
                            // our duplicate child is about to fail its lock.
                            continue;
                        }
                        return true;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }

    /// Sitter-initiated stop: graceful signal, then bounded force-kill.
    async fn graceful_stop(&self, child: &mut tokio::process::Child) -> bool {
        // Readiness can already have reaped a failed duplicate child. A shared
        // endpoint then belongs to another launch, never to this child.
        match child.try_wait() {
            Ok(Some(_)) => return true,
            Err(_) => return false,
            Ok(None) => {}
        }
        #[cfg(unix)]
        if let Some(id) = child.id() {
            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(id.cast_signed()),
                nix::sys::signal::Signal::SIGTERM,
            );
        }
        #[cfg(windows)]
        {
            // Reuse the existing graceful local RPC, with a bounded probe child.
            let owned_pid = child.id().filter(|pid| {
                crate::windows::Process::open(*pid, false).is_ok_and(|process| {
                    process.matches_record(&self.paths.data_dir.join("intentd.pid"), *pid)
                        && matches!(process.exited(), Ok(false))
                })
            });
            let version = crate::state::load(&self.paths.state_path).current_version;
            if let (Some(version), Some(pid)) = (version, owned_pid) {
                let mut command = tokio::process::Command::new(self.paths.daemon_binary(&version));
                command
                    .args(["call", "system.shutdown"])
                    .env("INTENTD_SHUTDOWN_EXPECTED_PID", pid.to_string())
                    .kill_on_drop(true)
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null());
                let _ = tokio::time::timeout(self.config.kill_timeout, command.status()).await;
            }
        }

        if let Ok(result) = tokio::time::timeout(self.config.kill_timeout, child.wait()).await {
            result.is_ok()
        } else {
            eprintln!(
                "intentd-sitter: intentd did not stop within {:?}; killing",
                self.config.kill_timeout
            );
            force_kill(child).await
        }
    }
}

/// How a failed-start channel re-check
/// ([`Supervisor::check_after_failed_start`]) ended.
enum FailedStartCheck {
    /// A fixed (or concurrently installed) version is available; respawn it
    /// with the backoff and failure counter reset.
    Respawn(String),
    /// Nothing newer than the crashing version; the caller proceeds to its
    /// normal backoff/give-up handling.
    NothingNewer,
    /// A restart request (SIGHUP) arrived during the check; the caller must
    /// re-resolve the version from `state.json` and reset the backoff
    /// before respawning.
    RestartRequested,
    /// A shutdown signal arrived during the check; exit with this code.
    Shutdown(i32),
}

/// How an on-demand check ([`Supervisor::check_now`]) takes a found
/// version. The style a check starts with can only escalate (a SIGUSR1
/// mid-check turns `WhenIdle` into `Now`); the outcome carries the
/// effective one and the caller acts on it.
#[cfg(unix)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RestartStyle {
    /// SIGUSR1: stop the child and respawn the new version at once.
    Now,
    /// SIGUSR2: hand the child SIGUSR2 and respawn when it exits idle.
    WhenIdle,
}

#[cfg(unix)]
impl RestartStyle {
    fn describe(self) -> &'static str {
        match self {
            Self::Now => "restarting daemon",
            Self::WhenIdle => "asking daemon to restart when idle",
        }
    }
}

/// How an on-demand update check ([`Supervisor::check_now`]) ended.
#[cfg(unix)]
enum CheckNowOutcome {
    /// The check installed (or found concurrently installed) a different
    /// version; the caller restarts onto it per the effective
    /// [`RestartStyle`] — respawn now with the backoff and failure counter
    /// reset, or hand the child SIGUSR2 and let the restart-for-update exit
    /// drive the respawn.
    Respawn {
        version: String,
        style: RestartStyle,
    },
    /// Already current or the check failed; both non-fatal — the caller
    /// leaves the daemon alone.
    Unchanged,
    /// A restart request (SIGHUP) cut the check short; the caller must
    /// re-resolve the version from `state.json` before respawning.
    RestartRequested,
    /// A shutdown signal cut the check short; the caller shuts down with
    /// this raw signal number, exactly as if it had arrived outside the
    /// check.
    Shutdown(i32),
}

/// How a crash-backoff sleep ([`Supervisor::backoff_sleep`]) ended.
enum BackoffOutcome {
    /// The full delay elapsed; respawn the current version.
    Elapsed,
    /// A restart request (SIGHUP) cut the wait short; the caller must
    /// re-resolve the version from `state.json` and reset the backoff
    /// before respawning.
    RestartRequested,
    /// An update-now request (SIGUSR1, or SIGUSR2 — with no child running
    /// the idle hand-off degenerates to this) cut the wait short; the caller
    /// must run the check ([`Supervisor::check_now`]) and respawn — the new
    /// version when one installed, the current one otherwise — with the
    /// backoff reset.
    #[cfg(unix)]
    CheckNowRequested,
    /// A shutdown signal arrived; exit with this code.
    Shutdown(i32),
}

/// What a received signal asks the sitter to do.
enum SignalEvent {
    /// Forward the raw signal number to the child and exit with its status
    /// (SIGTERM/SIGINT; ctrl-c on windows).
    Shutdown(i32),
    /// Restart the supervised child in place without exiting the sitter
    /// (SIGHUP, sent by `intentd restart`).
    Restart,
    /// Run the update check immediately, restarting the child only when a
    /// different version installs (SIGUSR1).
    #[cfg(unix)]
    CheckNow,
    /// Run the update check immediately; when a different version installs,
    /// send the child SIGUSR2 and let it exit for the restart once idle
    /// (SIGUSR2).
    #[cfg(unix)]
    CheckNowIdle,
}

#[cfg(unix)]
impl SignalEvent {
    /// The signal's name for log lines.
    fn name(&self) -> &'static str {
        match self {
            Self::Shutdown(signal) => nix::sys::signal::Signal::try_from(*signal)
                .map_or("shutdown signal", nix::sys::signal::Signal::as_str),
            Self::Restart => "SIGHUP",
            Self::CheckNow => "SIGUSR1",
            Self::CheckNowIdle => "SIGUSR2",
        }
    }
}

/// Signals the sitter reacts to. `recv()` resolves to the requested
/// [`SignalEvent`] (only ctrl-c/shutdown exists on windows).
#[cfg(unix)]
struct Signals {
    term: tokio::signal::unix::Signal,
    int: tokio::signal::unix::Signal,
    hup: tokio::signal::unix::Signal,
    usr1: tokio::signal::unix::Signal,
    usr2: tokio::signal::unix::Signal,
    stop: Option<tokio::net::UnixListener>,
    stop_connection: Option<tokio::net::UnixStream>,
}

#[cfg(unix)]
impl Signals {
    fn new(_dir: &Path) -> io::Result<Self> {
        use tokio::signal::unix::{signal, SignalKind};
        Ok(Self {
            term: signal(SignalKind::terminate())?,
            int: signal(SignalKind::interrupt())?,
            hup: signal(SignalKind::hangup())?,
            usr1: signal(SignalKind::user_defined1())?,
            usr2: signal(SignalKind::user_defined2())?,
            stop: None,
            stop_connection: None,
        })
    }

    /// A receipt proves orderly child cleanup; retaining the non-inherited
    /// connection after it is written makes EOF a separate process-exit barrier.
    /// Crash/early-close sends no receipt, so it cannot falsely confirm stop.
    fn finish_stop(&mut self, exit_code: i32) -> i32 {
        use std::io::Write;
        if let Some(connection) = self.stop_connection.take() {
            if let Ok(mut connection) = connection.into_std() {
                let configured = connection
                    .set_nonblocking(false)
                    .and_then(|()| connection.set_write_timeout(Some(Duration::from_secs(1))));
                if configured.is_ok() {
                    let _ = connection.write_all(b"stopped\n");
                }
                std::mem::forget(connection);
            }
            // Installed service managers restart on failure. A successful
            // private stop must leave the service stopped, even if the child
            // needed SIGKILL or no child existed yet. External signals retain
            // their original exit semantics because they have no connection.
            return 0;
        }
        exit_code
    }

    async fn recv(&mut self) -> SignalEvent {
        let stop = async {
            match &self.stop {
                Some(listener) => loop {
                    if let Ok((connection, _)) = listener.accept().await {
                        break connection;
                    }
                },
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            connection = stop => {
                self.stop_connection = Some(connection);
                SignalEvent::Shutdown(nix::sys::signal::Signal::SIGTERM as i32)
            },
            _ = self.term.recv() => SignalEvent::Shutdown(nix::sys::signal::Signal::SIGTERM as i32),
            _ = self.int.recv() => SignalEvent::Shutdown(nix::sys::signal::Signal::SIGINT as i32),
            _ = self.hup.recv() => SignalEvent::Restart,
            _ = self.usr1.recv() => SignalEvent::CheckNow,
            _ = self.usr2.recv() => SignalEvent::CheckNowIdle,
        }
    }
}

#[cfg(windows)]
struct Signals {
    control: crate::windows::RestartControl,
    restart_pending: Option<String>,
    restart_during_readiness: bool,
    interrupt: Option<tokio::signal::windows::CtrlC>,
}
#[cfg(windows)]
impl Signals {
    fn new(dir: &Path) -> io::Result<Self> {
        Ok(Self {
            control: crate::windows::RestartControl::create(dir)?,
            restart_pending: None,
            restart_during_readiness: false,
            // Detached/task-launched sitters need no console. Failure to install
            // a console handler must not masquerade as a shutdown request.
            interrupt: tokio::signal::windows::ctrl_c().ok(),
        })
    }
    #[expect(
        clippy::unused_self,
        reason = "Unix receipt hook; Windows stop waits on retained process handles"
    )]
    fn finish_stop(&mut self, exit_code: i32) -> i32 {
        exit_code
    }

    async fn recv(&mut self) -> SignalEvent {
        loop {
            if self.control.take_stop().unwrap_or(false) {
                return SignalEvent::Shutdown(0);
            }
            if let Ok(Some(nonce)) = self.control.take_request() {
                self.restart_pending = Some(nonce);
                return SignalEvent::Restart;
            }
            let interrupt = async {
                match &mut self.interrupt {
                    Some(signal) => {
                        signal.recv().await;
                    }
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                () = interrupt => return SignalEvent::Shutdown(2),
                () = tokio::time::sleep(Duration::from_millis(25)) => {},
            }
        }
    }
}

/// How long a child exit waits for a shutdown request that reached the
/// sitter at the same moment. The child's exit can wake the supervisor before
/// the runtime has delivered that signal (tokio's pidfd reaper is polled
/// before the signal driver), so a zero-wait poll can miss it.
const STOP_SIGNAL_GRACE: Duration = Duration::from_millis(250);

/// Whether a shutdown request arrives within [`STOP_SIGNAL_GRACE`]. Called
/// after the child exits, so a restart or update-check request read here is
/// dropped: the caller respawns anyway.
async fn pending_shutdown(signals: &mut Signals) -> bool {
    tokio::time::timeout(STOP_SIGNAL_GRACE, signals.recv())
        .await
        .is_ok_and(|event| matches!(event, SignalEvent::Shutdown(_)))
}

/// Forward a shutdown signal to the child. On windows the child shares the
/// sitter's console (ctrl-c reaches it directly), so terminate it instead.
#[cfg(unix)]
fn forward_signal(child: &tokio::process::Child, signal: i32) {
    let Some(id) = child.id() else { return };
    let Ok(signal) = nix::sys::signal::Signal::try_from(signal) else {
        return;
    };
    let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(id.cast_signed()), signal);
}

/// Force-kill the daemon together with its descendants that share its process
/// group, such as the tailcat tunnel sidecar (intent-hq/intent#11804).
///
/// The daemon stays in the sitter's process group, so a terminal's ctrl-c and
/// launchd's job cleanup still reach it; a `killpg` would therefore hit the
/// sitter too. The descendants are listed before the kill, because they are
/// re-parented once the daemon dies. Descendants that left the group on
/// purpose (agent CLIs, detached scripts) are left alone.
async fn force_kill(child: &mut tokio::process::Child) -> bool {
    // Off the runtime: it reads all of /proc (or runs `ps` on macOS).
    #[cfg(unix)]
    let group = match child.id() {
        Some(id) => tokio::task::spawn_blocking(move || group_descendants(id))
            .await
            .unwrap_or_default(),
        None => Vec::new(),
    };
    let killed = child.kill().await.is_ok();
    #[cfg(unix)]
    for pid in group {
        let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL);
    }
    killed
}

/// The descendants of `root` in `root`'s process group.
#[cfg(unix)]
fn group_descendants(root: u32) -> Vec<nix::unistd::Pid> {
    let Ok(root) = i32::try_from(root) else {
        return Vec::new();
    };
    let table = process_table();
    let Some(&(_, root_group)) = table.get(&root) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    let mut parents = vec![root];
    while let Some(parent) = parents.pop() {
        for (&process, &(its_parent, its_group)) in &table {
            if its_parent == parent && process != root && !found.contains(&process) {
                parents.push(process);
                if its_group == root_group {
                    found.push(process);
                }
            }
        }
    }
    found.into_iter().map(nix::unistd::Pid::from_raw).collect()
}

/// `pid -> (ppid, pgid)` for every visible process.
#[cfg(target_os = "linux")]
fn process_table() -> std::collections::HashMap<i32, (i32, i32)> {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return std::collections::HashMap::new();
    };
    entries
        .filter_map(|entry| {
            let process: i32 = entry.ok()?.file_name().to_str()?.parse().ok()?;
            let stat = std::fs::read_to_string(format!("/proc/{process}/stat")).ok()?;
            // The command name may hold spaces and parentheses.
            let mut fields = stat.rsplit_once(')')?.1.split_whitespace().skip(1);
            let parent = fields.next()?.parse().ok()?;
            let group = fields.next()?.parse().ok()?;
            Some((process, (parent, group)))
        })
        .collect()
}

/// `pid -> (ppid, pgid)` for every visible process.
#[cfg(all(unix, not(target_os = "linux")))]
fn process_table() -> std::collections::HashMap<i32, (i32, i32)> {
    let Ok(output) = std::process::Command::new("ps")
        .args(["-axo", "pid=,ppid=,pgid="])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
    else {
        return std::collections::HashMap::new();
    };
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace().map(str::parse::<i32>);
            let process = fields.next()?.ok()?;
            let parent = fields.next()?.ok()?;
            let group = fields.next()?.ok()?;
            Some((process, (parent, group)))
        })
        .collect()
}

/// The sitter's exit code for a child exit status: the code when there is
/// one, the shell convention `128 + signal` for signal deaths.
fn exit_code(status: ExitStatus) -> i32 {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return 128 + signal;
        }
    }
    status.code().unwrap_or(1)
}

/// Whether a child exit is the daemon's restart-for-update handshake
/// ([`RESTART_FOR_UPDATE_EXIT_CODE`]): an exit code, never a signal death.
fn is_restart_for_update(status: ExitStatus) -> bool {
    status.code() == Some(RESTART_FOR_UPDATE_EXIT_CODE)
}

/// Human-readable exit status for respawn logs.
fn describe_exit(status: ExitStatus) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return format!("killed by signal {signal}");
        }
    }
    match status.code() {
        Some(code) => format!("exit code {code}"),
        None => "unknown exit status".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: Duration = Duration::from_secs(60 * 60);

    #[test]
    fn defaults_are_the_documented_cadence() {
        let config = SupervisorConfig::default();
        assert_eq!(config.check_min, 12 * HOUR);
        assert_eq!(config.check_max, 24 * HOUR);
        assert_eq!(config.backoff_initial, Duration::from_secs(1));
        assert_eq!(config.backoff_cap, Duration::from_secs(60));
        assert_eq!(config.backoff_reset_after, Duration::from_secs(5 * 60));
        assert_eq!(config.give_up_after_failures, 10);
        assert_eq!(config.kill_timeout, Duration::from_secs(90));
        // Stable's local tick: about hourly, with jitter either side.
        assert_eq!(config.tick_min, Duration::from_secs(50 * 60));
        assert_eq!(config.tick_max, Duration::from_secs(70 * 60));
        assert_eq!(config.staged_restart_after, 24 * HOUR);
    }

    #[test]
    fn check_interval_overrides_also_drive_the_stable_tick() {
        let config = SupervisorConfig::from_lookup(|name| match name {
            CHECK_MIN_ENV => Some("100".to_string()),
            CHECK_MAX_ENV => Some("200".to_string()),
            STAGED_RESTART_AFTER_ENV => Some("750".to_string()),
            _ => None,
        });
        assert_eq!(config.tick_min, Duration::from_millis(100));
        assert_eq!(config.tick_max, Duration::from_millis(200));
        assert_eq!(config.check_min, Duration::from_millis(100));
        assert_eq!(config.check_max, Duration::from_millis(200));
        assert_eq!(config.staged_restart_after, Duration::from_millis(750));
    }

    #[test]
    fn only_the_stable_channel_checks_daily() {
        assert_eq!(cadence_for(Channel::Stable), Cadence::Daily);
        assert_eq!(cadence_for(Channel::Beta), Cadence::Periodic);
        assert_eq!(cadence_for(Channel::Alpha), Cadence::Periodic);
    }

    #[test]
    fn daily_check_is_due_once_per_utc_day() {
        use time::macros::datetime;
        // Never checked: due.
        assert!(daily_check_due(None, datetime!(2026-10-21 12:00 UTC)));
        // Checked earlier the same UTC day: not due, up to the last second.
        let checked = Some(datetime!(2026-10-21 00:00:01 UTC));
        assert!(!daily_check_due(checked, datetime!(2026-10-21 12:00 UTC)));
        assert!(!daily_check_due(
            checked,
            datetime!(2026-10-21 23:59:59 UTC)
        ));
        // The UTC day rolls over: due again, however recent the last check.
        let late = Some(datetime!(2026-10-21 23:59:59 UTC));
        assert!(daily_check_due(late, datetime!(2026-10-22 00:00:00 UTC)));
        // UTC, not the local offset: 20:00 at -05:00 is already the 22nd UTC.
        assert!(daily_check_due(checked, datetime!(2026-10-21 20:00 -05:00)));
        assert!(!daily_check_due(
            Some(datetime!(2026-10-21 23:30 +02:00)),
            datetime!(2026-10-21 22:00 UTC)
        ));
        // A clock that went backwards to an earlier day: due (a different day).
        assert!(daily_check_due(
            Some(datetime!(2026-10-22 08:00 UTC)),
            datetime!(2026-10-21 08:00 UTC)
        ));
    }

    #[test]
    fn env_overrides_apply_and_bad_values_keep_defaults() {
        let config = SupervisorConfig::from_lookup(|name| match name {
            CHECK_MIN_ENV => Some("100".to_string()),
            CHECK_MAX_ENV => Some("200".to_string()),
            BACKOFF_INITIAL_ENV => Some("not a number".to_string()),
            BACKOFF_CAP_ENV => Some(String::new()),
            KILL_TIMEOUT_ENV => Some("5000".to_string()),
            GIVE_UP_AFTER_ENV => Some("3".to_string()),
            _ => None,
        });
        assert_eq!(config.check_min, Duration::from_millis(100));
        assert_eq!(config.check_max, Duration::from_millis(200));
        assert_eq!(config.backoff_initial, Duration::from_secs(1));
        assert_eq!(config.backoff_cap, Duration::from_secs(60));
        assert_eq!(config.backoff_reset_after, Duration::from_secs(5 * 60));
        assert_eq!(config.give_up_after_failures, 3);
        assert_eq!(config.kill_timeout, Duration::from_secs(5));
    }

    #[test]
    fn effective_channel_pins_flag_env_and_follows_config_default() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config.toml");
        std::fs::write(&config_path, "channel = \"beta\"\n").unwrap();

        // Flag/env selections stay pinned regardless of the config file.
        for origin in [ChannelOrigin::Flag, ChannelOrigin::Env] {
            let startup = ResolvedChannel {
                channel: Channel::Stable,
                origin,
            };
            assert_eq!(effective_channel(startup, &config_path), Channel::Stable);
        }

        // Config/default selections re-resolve from the file each time.
        for origin in [ChannelOrigin::Config, ChannelOrigin::Default] {
            let startup = ResolvedChannel {
                channel: Channel::Stable,
                origin,
            };
            assert_eq!(effective_channel(startup, &config_path), Channel::Beta);
        }

        // Pin removed mid-run: back to the stable default.
        std::fs::remove_file(&config_path).unwrap();
        let startup = ResolvedChannel {
            channel: Channel::Beta,
            origin: ChannelOrigin::Config,
        };
        assert_eq!(effective_channel(startup, &config_path), Channel::Stable);
    }

    /// Deterministic 12h–24h jitter sweep: every draw lands in [min, max)
    /// and the draws spread across both halves of the window.
    #[test]
    fn jitter_lands_in_half_open_window_and_spreads() {
        let (min, max) = (12 * HOUR, 24 * HOUR);
        let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
        let (mut lower_half, mut upper_half) = (0u32, 0u32);
        for _ in 0..10_000 {
            // xorshift64* — deterministic, seeded, no dependencies.
            seed ^= seed >> 12;
            seed ^= seed << 25;
            seed ^= seed >> 27;
            let draw = seed.wrapping_mul(0x2545_f491_4f6c_dd1d);
            let delay = next_check_delay(min, max, draw);
            assert!(delay >= min && delay < max, "jitter {delay:?} out of range");
            if delay < 18 * HOUR {
                lower_half += 1;
            } else {
                upper_half += 1;
            }
        }
        assert!(
            lower_half > 3_000,
            "lower half underrepresented: {lower_half}"
        );
        assert!(
            upper_half > 3_000,
            "upper half underrepresented: {upper_half}"
        );
    }

    #[test]
    fn jitter_edge_draws_hit_window_bounds() {
        let (min, max) = (12 * HOUR, 24 * HOUR);
        assert_eq!(next_check_delay(min, max, 0), min);
        let span_nanos =
            u64::try_from(max.checked_sub(min).unwrap().as_nanos()).unwrap_or(u64::MAX);
        assert_eq!(
            next_check_delay(min, max, span_nanos - 1),
            max.checked_sub(Duration::from_nanos(1)).unwrap()
        );
        assert_eq!(next_check_delay(min, max, span_nanos), min);
    }

    #[test]
    fn degenerate_jitter_window_collapses_to_min() {
        assert_eq!(next_check_delay(HOUR, HOUR, 123), HOUR);
        assert_eq!(next_check_delay(2 * HOUR, HOUR, 123), 2 * HOUR);
    }

    #[cfg(unix)]
    #[test]
    fn read_live_pid_treats_missing_garbage_and_dead_pids_as_absent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter.pid");
        assert_eq!(read_live_pid(&path), None, "missing file");

        for garbage in ["", "not a pid", "-4", "0"] {
            std::fs::write(&path, garbage).unwrap();
            assert_eq!(read_live_pid(&path), None, "garbage {garbage:?}");
        }

        // A live pid (our own) is returned.
        std::fs::write(&path, format!("{}\n", std::process::id())).unwrap();
        assert_eq!(
            read_live_pid(&path),
            Some(nix::unistd::Pid::from_raw(std::process::id().cast_signed()))
        );

        // A stale pid (spawned and already reaped) is treated as absent.
        let mut dead = std::process::Command::new("true").spawn().unwrap();
        let dead_pid = dead.id();
        dead.wait().unwrap();
        std::fs::write(&path, dead_pid.to_string()).unwrap();
        assert_eq!(read_live_pid(&path), None, "stale pid must read as absent");
    }

    #[test]
    fn pidfile_guard_writes_own_pid_and_removes_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested").join("sitter.pid");
        let guard = PidFile::create(&path).expect("pidfile created");
        assert_eq!(
            std::fs::read_to_string(&path).unwrap().trim(),
            std::process::id().to_string()
        );
        drop(guard);
        assert!(!path.exists(), "pidfile must be removed on drop");
    }

    #[test]
    fn pidfile_guard_rejects_duplicate_owner() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter.pid");
        let owner = PidFile::create(&path).expect("first owner");
        let duplicate = PidFile::create(&path);
        let rejected = duplicate.is_err();
        drop(duplicate);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap_or_default().trim(),
            std::process::id().to_string(),
            "duplicate cleanup must not remove the original record"
        );
        assert!(rejected, "a second owner must be rejected");
        drop(owner);
    }

    #[test]
    fn pidfile_lock_survives_missing_record_and_can_be_reacquired_after_exit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter.pid");
        let owner = PidFile::create(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(PidFile::create(&path).is_err());
        assert!(!path.exists(), "a duplicate must not invent ownership");
        drop(owner);
        let successor = PidFile::create(&path).expect("lock released on exit");
        drop(successor);
        assert!(!path.exists());
        assert!(path.with_extension("lock").exists());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn pidfile_reclaims_pid_reused_by_an_unrelated_process() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter.pid");
        let mut child = intentd_test_support::GuardedChild::spawn(
            std::process::Command::new("sleep").arg("30"),
        )
        .unwrap();
        std::fs::write(&path, child.id().to_string()).unwrap();
        let discovered = read_live_pid(&path);
        let owner = PidFile::create(&path);
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(discovered, None);
        let _guard = owner.unwrap();
        assert_eq!(read_live_pid(&path), Some(nix::unistd::getpid()));
    }

    #[cfg(unix)]
    #[test]
    fn pidfile_guard_preserves_live_legacy_owner_without_a_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter.pid");
        let record = format!("{}\n", std::process::id());
        std::fs::write(&path, &record).unwrap();
        assert!(PidFile::create(&path).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), record);
    }

    #[cfg(unix)]
    #[test]
    fn pidfile_guard_reclaims_dead_legacy_owner() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter.pid");
        let mut dead = std::process::Command::new("true").spawn().unwrap();
        let pid = dead.id();
        dead.wait().unwrap();
        std::fs::write(&path, pid.to_string()).unwrap();
        let owner = PidFile::create(&path).expect("dead owner can be replaced");
        assert_eq!(
            read_live_pid(&path),
            Some(nix::unistd::Pid::from_raw(std::process::id().cast_signed()))
        );
        drop(owner);
        assert!(!path.exists());
    }

    #[test]
    fn pidfile_guard_drop_leaves_another_sitters_pid_alone() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter.pid");
        let guard = PidFile::create(&path).expect("pidfile created");
        // An external writer replaces the record; cleanup must not delete it.
        std::fs::write(&path, "999999\n").unwrap();
        drop(guard);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap().trim(),
            "999999",
            "drop must leave a pidfile it no longer owns in place"
        );
    }

    #[cfg(unix)]
    #[test]
    fn exit_codes_map_codes_and_signals() {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(exit_code(ExitStatus::from_raw(0)), 0);
        assert_eq!(exit_code(ExitStatus::from_raw(7 << 8)), 7);
        assert_eq!(exit_code(ExitStatus::from_raw(15)), 143); // SIGTERM
        assert_eq!(describe_exit(ExitStatus::from_raw(7 << 8)), "exit code 7");
        assert_eq!(describe_exit(ExitStatus::from_raw(9)), "killed by signal 9");
    }

    #[cfg(unix)]
    #[test]
    fn restart_for_update_exit_is_the_code_and_only_the_code() {
        use std::os::unix::process::ExitStatusExt;
        assert!(is_restart_for_update(ExitStatus::from_raw(
            RESTART_FOR_UPDATE_EXIT_CODE << 8
        )));
        assert!(!is_restart_for_update(ExitStatus::from_raw(0)));
        assert!(!is_restart_for_update(ExitStatus::from_raw(1 << 8)));
        assert!(!is_restart_for_update(ExitStatus::from_raw(7 << 8)));
        // A signal death whose raw status happens to equal the code is a
        // signal, not the handshake.
        assert!(!is_restart_for_update(ExitStatus::from_raw(
            RESTART_FOR_UPDATE_EXIT_CODE
        )));
        assert_eq!(
            exit_code(ExitStatus::from_raw(RESTART_FOR_UPDATE_EXIT_CODE << 8)),
            RESTART_FOR_UPDATE_EXIT_CODE,
            "a one-shot exiting with the code passes it through unchanged"
        );
    }
}
