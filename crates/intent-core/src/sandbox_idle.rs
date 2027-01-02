//! Idle limit of a throwaway development daemon.
//!
//! `make dev-sandbox-stack` starts a real daemon with real provider and forge
//! credentials. A forgotten one would keep running hooks, polling pull
//! requests and waking agents. With [`SANDBOX_IDLE_TTL_ENV`] set, that daemon
//! starts no background job once nobody has used it for that long, and then
//! shuts itself down. Unset (every installed daemon), nothing changes.
//!
//! "Used" means a client changed something: an open window that only reads,
//! an agent's turn and a hook run do not count.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// Seconds without use after which a sandbox daemon stops. `0` is off.
pub const SANDBOX_IDLE_TTL_ENV: &str = "INTENTD_SANDBOX_IDLE_TTL_SECS";

struct Guard {
    ttl: Duration,
    started: Instant,
    /// Milliseconds after `started` of the last use.
    last_use: AtomicU64,
}

static GUARD: OnceLock<Guard> = OnceLock::new();

/// Turn the limit on when [`SANDBOX_IDLE_TTL_ENV`] asks for it; the clock
/// starts now. Returns the limit.
///
/// # Errors
///
/// The variable is not a whole number of seconds: refuse to start rather than
/// run a sandbox without its limit.
pub fn enable_from_env() -> Result<Option<Duration>, String> {
    let Ok(raw) = std::env::var(SANDBOX_IDLE_TTL_ENV) else {
        return Ok(None);
    };
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(None);
    }
    let secs: u64 = raw
        .parse()
        .map_err(|_| format!("{SANDBOX_IDLE_TTL_ENV} must be a number of seconds, got {raw:?}"))?;
    if secs == 0 {
        return Ok(None);
    }
    let ttl = Duration::from_secs(secs);
    let _ = GUARD.set(Guard {
        ttl,
        started: Instant::now(),
        last_use: AtomicU64::new(0),
    });
    Ok(Some(ttl))
}

/// A client changed something.
pub fn record_use() {
    if let Some(guard) = GUARD.get() {
        let now = u64::try_from(guard.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        guard.last_use.fetch_max(now, Ordering::Relaxed);
    }
}

/// How long until the limit, zero once it passed. `None` without a limit.
#[must_use]
pub fn remaining() -> Option<Duration> {
    let guard = GUARD.get()?;
    let last_use = Duration::from_millis(guard.last_use.load(Ordering::Relaxed));
    let idle = guard.started.elapsed().saturating_sub(last_use);
    Some(guard.ttl.saturating_sub(idle))
}

/// Whether the daemon has been idle past its limit.
#[must_use]
pub fn expired() -> bool {
    remaining().is_some_and(|left| left.is_zero())
}
