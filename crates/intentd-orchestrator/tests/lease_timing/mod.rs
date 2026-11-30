//! The `LeaseTiming` every orchestrator test serves a tenant with.
//!
//! A self-fence step gets `SELF_FENCE_STEP_BUDGET` (1 s) in production, and
//! the tests assert that no step overran. A runner frozen for about a second
//! (a stalled CI machine) then reads as an overrun though the code is fine,
//! so tests stretch the step budget the way they stretch their other waits.
//! A truly hung step still overruns it: intent-core's
//! `a_hung_close_does_not_hold_up_the_rest` covers that path.
#![allow(dead_code, reason = "each test binary uses part of it")]

use std::time::Duration;

use intentd_orchestrator::serve::LeaseTiming;

/// The production lease with a stretched self-fence step budget.
pub fn lease_timing() -> LeaseTiming {
    LeaseTiming {
        step_budget: intentd_test_support::test_timeout(Duration::from_secs(5)),
        ..LeaseTiming::default()
    }
}

/// A short lease, so a fence fires (or a takeover proceeds) soon once
/// renewals stop.
pub fn short_lease(ttl: Duration, margin: Duration) -> LeaseTiming {
    LeaseTiming {
        ttl,
        margin,
        ..lease_timing()
    }
}
