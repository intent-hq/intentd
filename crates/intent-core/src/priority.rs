//! CPU priority demotion for processes the daemon starts.
//!
//! Agent CLIs and the background work they start (scripts, `host.exec`,
//! hooks) run at the daemon's nice plus [`agent_nice`], so none of them can
//! starve the daemon, and a test run an agent starts never outranks the agents
//! (`intent_acp::AgentPriority` adds the IO side for agent CLIs). Niceness is
//! only ever raised: a child never starts more favourably than the daemon.

/// Env var tuning how much agent children and background work are niced
/// relative to the daemon (added to the daemon's own nice value, capped at
/// 19). `0` disables the priority reduction; other values are clamped to
/// `0..=19`.
pub const AGENT_NICE_ENV: &str = "INTENTD_AGENT_NICE";

/// Nice increment agent children get when [`AGENT_NICE_ENV`] is unset.
pub const DEFAULT_AGENT_NICE: i32 = 5;

/// The nice increment agent children start with over the daemon's own nice
/// value: [`AGENT_NICE_ENV`] when set (clamped to `0..=19`; an unparseable
/// value falls back to the default), else [`DEFAULT_AGENT_NICE`]. The child's
/// nice is `min(daemon + increment, 19)`, so a child never outranks the daemon
/// even when the daemon is already niced. `0` leaves the child at the daemon's
/// priority. On Windows any non-zero value maps to the priority class one step
/// below the daemon's (see [`apply_reduced_priority`]).
#[must_use]
pub fn agent_nice() -> i32 {
    agent_nice_from(std::env::var(AGENT_NICE_ENV).ok().as_deref())
}

/// [`agent_nice`] read once per process, so a misconfigured value warns once
/// rather than on every spawn.
#[must_use]
pub fn configured_agent_nice() -> i32 {
    static RESOLVED: std::sync::OnceLock<i32> = std::sync::OnceLock::new();
    *RESOLVED.get_or_init(agent_nice)
}

/// [`agent_nice`] over an injected raw env value.
#[must_use]
pub fn agent_nice_from(raw: Option<&str>) -> i32 {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return DEFAULT_AGENT_NICE;
    };
    let Ok(n) = raw.parse::<i64>() else {
        tracing::warn!(
            env = AGENT_NICE_ENV,
            value = raw,
            default = DEFAULT_AGENT_NICE,
            "unparseable agent nice value; using the default"
        );
        return DEFAULT_AGENT_NICE;
    };
    i32::try_from(n.clamp(0, 19)).unwrap_or(DEFAULT_AGENT_NICE)
}

/// Cap on the nice value the demotion targets — the portable
/// least-favourable value (Linux's `PRIO_MAX`). Not every OS stops there
/// (macOS's `PRIO_MAX` is 20), so a parent already at or above it is left
/// where it is rather than pulled down to the cap.
#[cfg(unix)]
pub const MAX_NICE: i32 = 19;

/// The nice value of process `pid` (`0` = the calling process), or the raw
/// `errno` when it cannot be read. `getpriority` legitimately returns `-1`
/// for nice `-1`, so the error is told apart via `errno`, which is cleared
/// first. Only plain syscall wrappers and thread-local `errno` are touched,
/// so this is safe to call between fork and exec.
///
/// # Errors
///
/// The raw `errno` of a failed `getpriority` (`ESRCH` for a gone process).
#[cfg(unix)]
pub fn nice_of(pid: libc::id_t) -> Result<i32, i32> {
    use nix::errno::Errno;
    Errno::clear();
    // SAFETY: plain syscall wrapper with no pointer arguments.
    let got = unsafe { libc::getpriority(libc::PRIO_PROCESS, pid) };
    let errno = Errno::last_raw();
    if got == -1 && errno != 0 {
        Err(errno)
    } else {
        Ok(got)
    }
}

/// The nice value a child of a process at `parent` nice should run at for
/// increment `increment`: `parent + increment`, capped at [`MAX_NICE`], but
/// never below `parent` — a parent already at or past the cap (possible on
/// macOS, whose range reaches 20) keeps its value — so the child never
/// outranks the daemon.
#[cfg(unix)]
#[must_use]
pub fn target_nice(parent: i32, increment: i32) -> i32 {
    parent
        .saturating_add(increment.max(0))
        .min(MAX_NICE)
        .max(parent)
}

/// Raise process `pid` (`0` = the calling process) by `increment` over the
/// nice value it runs at now (see [`target_nice`]); never lowers it. Errors
/// are ignored: a missed demotion must never fail a spawn. Async-signal-safe,
/// so it may run between fork and exec.
#[cfg(unix)]
pub fn raise_nice(pid: libc::id_t, increment: i32) {
    if increment <= 0 {
        return;
    }
    if let Ok(current) = nice_of(pid) {
        let target = target_nice(current, increment);
        if target > current {
            // SAFETY: plain syscall wrapper with no pointer arguments.
            unsafe { libc::setpriority(libc::PRIO_PROCESS, pid, target) };
        }
    }
}

/// The priority class one step below this process's
/// (`REALTIME`→`HIGH`, `HIGH`→`ABOVE_NORMAL`, `ABOVE_NORMAL`→`NORMAL`,
/// `NORMAL`→`BELOW_NORMAL`, `BELOW_NORMAL`→`IDLE`; `IDLE` stays `IDLE`), as a
/// creation flag, or `0` when `increment <= 0` or the class is unknown.
#[cfg(windows)]
#[must_use]
pub fn reduced_priority_class(increment: i32) -> u32 {
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, GetPriorityClass, ABOVE_NORMAL_PRIORITY_CLASS,
        BELOW_NORMAL_PRIORITY_CLASS, HIGH_PRIORITY_CLASS, IDLE_PRIORITY_CLASS,
        NORMAL_PRIORITY_CLASS, REALTIME_PRIORITY_CLASS,
    };
    if increment <= 0 {
        return 0;
    }
    // SAFETY: both take no pointers; `GetCurrentProcess` returns a
    // pseudo-handle that needs no closing.
    let own = unsafe { GetPriorityClass(GetCurrentProcess()) };
    match own {
        REALTIME_PRIORITY_CLASS => HIGH_PRIORITY_CLASS,
        HIGH_PRIORITY_CLASS => ABOVE_NORMAL_PRIORITY_CLASS,
        ABOVE_NORMAL_PRIORITY_CLASS => NORMAL_PRIORITY_CLASS,
        NORMAL_PRIORITY_CLASS => BELOW_NORMAL_PRIORITY_CLASS,
        BELOW_NORMAL_PRIORITY_CLASS | IDLE_PRIORITY_CLASS => IDLE_PRIORITY_CLASS,
        // Unknown or unreadable: leave the default (never above the parent's
        // class) rather than guess.
        _ => 0,
    }
}

/// Configure `cmd` so the child starts at reduced scheduling priority
/// relative to the spawning daemon. `increment <= 0` leaves the command
/// untouched.
///
/// On Unix the child reads the nice value it inherited (the daemon's) in
/// `pre_exec` and raises it by `increment` (see [`raise_nice`]); it is never
/// lowered, so a daemon that is itself niced keeps its edge over the child.
/// On Windows the child gets [`reduced_priority_class`] as its creation flags,
/// which replaces any flags set before: a caller that sets its own must set
/// them after this call, OR-ing the class in.
///
/// A failure to lower the priority must never fail the spawn, so on Unix the
/// `getpriority`/`setpriority` results are deliberately ignored inside
/// `pre_exec` (logging is not async-signal-safe there).
pub fn apply_reduced_priority(cmd: &mut std::process::Command, increment: i32) {
    if increment <= 0 {
        return;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: `raise_nice` only calls `getpriority`/`setpriority`, plain
        // syscall wrappers that take no pointers and touch no locks or heap
        // state, so it is safe to call between fork and exec.
        unsafe {
            cmd.pre_exec(move || {
                raise_nice(0, increment);
                Ok(())
            });
        }
    }
    #[cfg(windows)]
    {
        let below = reduced_priority_class(increment);
        if below != 0 {
            std::os::windows::process::CommandExt::creation_flags(cmd, below);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_nice_defaults_when_unset_or_blank() {
        assert_eq!(agent_nice_from(None), DEFAULT_AGENT_NICE);
        assert_eq!(agent_nice_from(Some("")), DEFAULT_AGENT_NICE);
        assert_eq!(agent_nice_from(Some("  ")), DEFAULT_AGENT_NICE);
    }

    #[test]
    fn agent_nice_zero_disables() {
        assert_eq!(agent_nice_from(Some("0")), 0);
    }

    #[test]
    fn agent_nice_honours_and_clamps_values() {
        assert_eq!(agent_nice_from(Some("7")), 7);
        assert_eq!(agent_nice_from(Some(" 12 ")), 12);
        assert_eq!(agent_nice_from(Some("19")), 19);
        assert_eq!(agent_nice_from(Some("40")), 19);
        assert_eq!(agent_nice_from(Some("-3")), 0);
        assert_eq!(agent_nice_from(Some("99999999999999")), 19);
    }

    #[test]
    fn agent_nice_unparseable_falls_back_to_default() {
        assert_eq!(agent_nice_from(Some("high")), DEFAULT_AGENT_NICE);
        assert_eq!(agent_nice_from(Some("5.5")), DEFAULT_AGENT_NICE);
    }

    #[cfg(unix)]
    #[test]
    fn target_nice_is_parent_plus_increment_capped() {
        assert_eq!(target_nice(0, DEFAULT_AGENT_NICE), DEFAULT_AGENT_NICE);
        assert_eq!(target_nice(10, DEFAULT_AGENT_NICE), 15);
        assert_eq!(target_nice(-10, DEFAULT_AGENT_NICE), -5);
        assert_eq!(target_nice(15, DEFAULT_AGENT_NICE), MAX_NICE);
        assert_eq!(target_nice(19, DEFAULT_AGENT_NICE), MAX_NICE);
        assert_eq!(target_nice(3, 19), MAX_NICE);
        assert_eq!(target_nice(7, i32::MAX), MAX_NICE);
        // Never below the parent.
        assert_eq!(target_nice(7, 0), 7);
        assert_eq!(target_nice(7, -4), 7);
        // A parent past the portable cap (macOS PRIO_MAX is 20) stays put
        // rather than being pulled down to the cap.
        assert_eq!(target_nice(20, DEFAULT_AGENT_NICE), 20);
        assert_eq!(target_nice(20, 0), 20);
        assert_eq!(target_nice(i32::MAX, DEFAULT_AGENT_NICE), i32::MAX);
    }
}
