//! The rules of the forge rate-limit pause for the background sweeps
//! (monorepo#2961): how long a pause lasts and when a quota probe lifts it.
//!
//! When the PR-refresh sweep, the git-root sweep or the PR-monitor sweep
//! hits a forge rate limit (REST 403/429 with an exhausted quota, surfaced as
//! [`intent_core::Error::RateLimited`]), continuing to call the forge for
//! every remaining root/workspace on every tick both spams WARN logs and
//! burns the freshly-reset quota window. The pause lives on the shared
//! `forge_budget` row ([`crate::forge_budget`]), so the first rate-limited
//! call of any process pauses ALL forge-touching sweep work of every process
//! of the tenant until the quota window resets, and reporting coalesces to
//! one WARN per pause window (the call that opened it). Sweep-local work
//! (submodule auto-detect, prune, commit-sha backfill) never pauses — only
//! forge calls do.

use std::time::Duration;

/// Fallback pause when the forge cannot report its reset timestamp (host
/// without the signal, or the quota probe itself failed).
pub(crate) const RATE_LIMIT_FALLBACK_PAUSE: Duration = Duration::from_secs(5 * 60);

/// Safety margin added past the reported reset so the first post-pause sweep
/// lands after the window actually turned over (clock skew, coarse
/// second-granularity timestamps). Deterministic rather than random jitter:
/// one daemon process is the only client of its quota, so herd-avoidance
/// randomness buys nothing while making tests flaky.
pub(crate) const RATE_LIMIT_RESET_MARGIN: Duration = Duration::from_secs(30);

/// Lower bound on any pause: a reset timestamp in the past (already turned
/// over, or skewed) still backs off briefly instead of hammering the forge.
pub(crate) const RATE_LIMIT_MIN_PAUSE: Duration = Duration::from_secs(60);

/// Upper bound on any pause, defending against a nonsense reset timestamp
/// far in the future (GitHub's core window is hourly).
pub(crate) const RATE_LIMIT_MAX_PAUSE: Duration = Duration::from_secs(2 * 60 * 60);

/// Absolute floor on the remaining quota below which a paused gate is not
/// lifted early ([`quota_recovered`]): enough headroom for a full sweep
/// tick of every forge-touching sweep, so an early lift cannot trip the
/// limit again within seconds.
pub(crate) const RATE_LIMIT_LIFT_MIN_REMAINING: u64 = 500;

/// How long to pause given the forge-reported reset (unix seconds) and the
/// current unix time: until the reset plus [`RATE_LIMIT_RESET_MARGIN`],
/// clamped into `[RATE_LIMIT_MIN_PAUSE, RATE_LIMIT_MAX_PAUSE]`; without a
/// reported reset, [`RATE_LIMIT_FALLBACK_PAUSE`].
pub(crate) fn pause_duration(reset_unix: Option<u64>, now_unix: u64) -> Duration {
    let base = match reset_unix {
        // Saturating: a nonsense reset near `u64::MAX` must clamp to
        // [`RATE_LIMIT_MAX_PAUSE`], not overflow `Duration` and panic.
        Some(reset) => Duration::from_secs(reset.saturating_sub(now_unix))
            .saturating_add(RATE_LIMIT_RESET_MARGIN),
        None => RATE_LIMIT_FALLBACK_PAUSE,
    };
    base.clamp(RATE_LIMIT_MIN_PAUSE, RATE_LIMIT_MAX_PAUSE)
}

/// The remaining quota at or above which a paused gate lifts early:
/// `max(RATE_LIMIT_LIFT_MIN_REMAINING, 10% of limit)` — the absolute floor
/// for hosts without a reported limit (or a tiny one), a tenth of the
/// window otherwise.
pub(crate) fn lift_floor(limit: Option<u64>) -> u64 {
    RATE_LIMIT_LIFT_MIN_REMAINING.max(limit.unwrap_or(0) / 10)
}

/// Whether the forge's quota probe reports the quota recovered enough
/// to lift the pause before its deadline: a REPORTED `remaining` at or
/// above [`lift_floor`]. A host without the signal (`remaining: None`)
/// never lifts early — the deadline stands, as before the probe existed.
pub(crate) fn quota_recovered(remaining: Option<u64>, limit: Option<u64>) -> bool {
    remaining.is_some_and(|remaining| remaining >= lift_floor(limit))
}

/// The fixed prefix of the pause annotation carried in a PR monitor's
/// `lastError` while the gate is closed — the marker by which an earlier
/// annotation is found and replaced (a deadline extension, a re-stamp) or
/// cut off (a lift). The store owns the shape and every write of it: the
/// bulk stamp and clear are the only statements that put a deadline on a
/// row, and its guarded write-backs only keep or drop the row's own
/// (`intent_store::PrMonitorPollUpdate::last_error`).
pub(crate) use intent_store::{
    pr_monitor_pause_error as pause_error, PR_MONITOR_PAUSE_MARKER as PAUSE_ERROR_MARKER,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pause_duration_honors_reset_with_margin() {
        // Reset 10 minutes out → pause 10 min + margin.
        let d = pause_duration(Some(1_600), 1_000);
        assert_eq!(d, Duration::from_secs(600) + RATE_LIMIT_RESET_MARGIN);
    }

    #[test]
    fn pause_duration_clamps_past_and_far_resets() {
        // Reset already in the past still backs off the minimum.
        assert_eq!(pause_duration(Some(500), 1_000), RATE_LIMIT_MIN_PAUSE);
        // A nonsense far-future reset is capped.
        assert_eq!(
            pause_duration(Some(1_000 + 10 * 24 * 3600), 1_000),
            RATE_LIMIT_MAX_PAUSE
        );
    }

    #[test]
    fn pause_duration_falls_back_without_a_reset() {
        assert_eq!(pause_duration(None, 1_000), RATE_LIMIT_FALLBACK_PAUSE);
    }

    /// The pause annotation names the deadline behind the fixed marker, and
    /// is the bare marker without one.
    #[test]
    fn pause_annotation_names_the_deadline_behind_the_marker() {
        assert_eq!(
            pause_error(Some("2026-09-17T02:39:15Z")),
            "rate limited; PR monitor polling paused until 2026-09-17T02:39:15Z"
        );
        assert_eq!(pause_error(None), PAUSE_ERROR_MARKER);
    }

    #[test]
    fn pause_duration_saturates_on_a_near_max_reset() {
        // A forge-supplied reset near `u64::MAX` must clamp to the cap,
        // not overflow the margin addition and panic.
        assert_eq!(pause_duration(Some(u64::MAX), 0), RATE_LIMIT_MAX_PAUSE);
        // The margin addition itself must not overflow either: a reset one
        // second out near the top of the range clamps to the minimum.
        assert_eq!(
            pause_duration(Some(u64::MAX), u64::MAX - 1),
            RATE_LIMIT_MIN_PAUSE
        );
    }

    #[test]
    fn quota_recovered_honors_the_lift_floor() {
        assert_eq!(lift_floor(None), RATE_LIMIT_LIFT_MIN_REMAINING);
        assert_eq!(lift_floor(Some(1_000)), RATE_LIMIT_LIFT_MIN_REMAINING);
        assert_eq!(lift_floor(Some(5_000)), 500);
        assert_eq!(lift_floor(Some(15_000)), 1_500);

        // The evidence case (monorepo#2961): a full 5000/5000 window while
        // the daemon still sat on its deadline.
        assert!(quota_recovered(Some(5_000), Some(5_000)));
        assert!(quota_recovered(Some(500), Some(5_000)));
        assert!(!quota_recovered(Some(499), Some(5_000)));
        // A large window raises the floor to a tenth of it.
        assert!(!quota_recovered(Some(1_000), Some(15_000)));
        assert!(quota_recovered(Some(1_500), Some(15_000)));
        // Without a limit the absolute floor applies.
        assert!(quota_recovered(Some(500), None));
        assert!(!quota_recovered(Some(0), None));
        // No signal: the deadline stands.
        assert!(!quota_recovered(None, Some(5_000)));
        assert!(!quota_recovered(None, None));
    }
}
