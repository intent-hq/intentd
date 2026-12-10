//! The shared forge-call budget: one `forge_budget` row per forge instance
//! (per tenant on Postgres) that every background forge job of every
//! process draws from before it calls the forge.
//!
//! - **Token bucket.** [`Store::take_forge_budget`] refills the row's
//!   tokens for the time since the last refill, then grants the cost or
//!   says how long to wait. [`Store::settle_forge_budget`] refunds or
//!   charges the difference once the run counted its real requests.
//! - **A waiting list.** A denied take of at least `policy.hold_min_cost`
//!   (a repository list) marks the row with its cost until its wait plus
//!   `policy.hold_ttl`, renewed by each denied retry. While the mark lives,
//!   a smaller take is granted only if the bucket keeps the list's cost
//!   after it, so steady small takes cannot keep a list waiting forever;
//!   with no list waiting, small takes have the whole bucket. A granted
//!   take at least as large clears the mark, and a waiter that stopped
//!   retrying stops holding small takes back once its mark expires.
//! - **Refill rate.** `policy.rate_per_hour`, lowered while a fresh quota
//!   probe says the forge's remaining quota cannot serve it: at most
//!   `share_percent` of the probed `remaining`, spread over the time the
//!   probe had left to its reset.
//! - **Rate-limit pause.** [`Store::pause_forge_budget`] closes the bucket
//!   until a deadline (never moved earlier), [`Store::lift_forge_budget_pause`]
//!   reopens it early with a compare-and-set on the deadline the caller saw.
//! - **One probe per interval.** [`Store::claim_forge_probe`] is a
//!   compare-and-set on `probed_at`, so one process probes per interval;
//!   [`Store::record_forge_probe`] stores the result for every process.
//!
//! Each write locks the row (Postgres `SELECT … FOR UPDATE` in an owner
//! write), applies one of the pure transitions below and writes the row
//! back, so concurrent processes serialize. Times are Unix milliseconds of
//! the database clock (Postgres `clock_timestamp()`, the process clock on
//! `SQLite`). A missing row is created empty with a refill time at the epoch,
//! so its first take finds it full.

use std::time::Duration;

use intent_core::{Error, Result};

use crate::Store;

/// The longest wait a denied take reports: a job re-checks at least this
/// often, so a changed setting or a lifted pause is seen.
pub const FORGE_BUDGET_MAX_WAIT: Duration = Duration::from_secs(60 * 60);

/// The longest pause [`Store::pause_forge_budget`] records: a nonsense
/// duration is cut to this.
pub const FORGE_BUDGET_MAX_PAUSE: Duration = Duration::from_secs(24 * 60 * 60);

/// The furthest a recorded probe's reset may lie ahead (a quota window is
/// at most an hour on GitHub): a nonsense reset is cut to this.
pub const FORGE_PROBE_MAX_RESET: Duration = Duration::from_secs(2 * 60 * 60);

/// The refill and capacity of a forge budget, from settings
/// (`intent-services` `forge_budget`). Passed to every take, so a changed
/// setting applies at the next take.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ForgeBudgetPolicy {
    /// Tokens added per hour while no fresh probe lowers the rate.
    pub rate_per_hour: u64,
    /// The most tokens the bucket holds; also the overrun floor
    /// (`-capacity`).
    pub capacity: u64,
    /// The share of a probe's `remaining` quota the refill may spend
    /// before the probe's reset (1–100).
    pub share_percent: u64,
    /// How long a probe lowers the rate after it was recorded.
    pub probe_fresh_for: Duration,
    /// A take of at least this cost is a list take: when it is denied it
    /// marks the row as waiting, and while the mark lives a smaller take
    /// is granted only if the bucket keeps the waiting cost after it, so
    /// steady small takes cannot keep a list waiting forever.
    pub hold_min_cost: u64,
    /// How long a waiting mark outlives the wait its denial reported. Each
    /// denied retry renews it; a waiter that stopped retrying (its process
    /// died) stops holding small takes back once it expires.
    pub hold_ttl: Duration,
}

/// The answer to a take.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ForgeGrant {
    /// The cost was deducted; `tokens` is what is left (negative after an
    /// overrun).
    Granted { tokens: f64 },
    /// Not enough tokens: retry after this long (at most
    /// [`FORGE_BUDGET_MAX_WAIT`]). Nothing was deducted.
    Wait(Duration),
    /// The rate-limit pause is in force for this much longer. Nothing was
    /// deducted.
    Paused(Duration),
}

/// What a pause changed. The caller logs its one warning on `opened`, and
/// re-stamps the PR monitors' pause annotation on `opened || extended`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForgePauseChange {
    /// No pause was in force; this call opened one.
    pub opened: bool,
    /// A pause was in force and this call moved its deadline later.
    pub extended: bool,
    /// The deadline in force after the call (Unix milliseconds).
    pub paused_until_ms: i64,
}

/// A forge quota probe's result (`intent_sourcecontrol::RateLimitStatus`);
/// all `None` when the probe failed or the host has no signal.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ForgeProbe {
    pub remaining: Option<u64>,
    pub limit: Option<u64>,
    /// When the quota window resets (Unix seconds).
    pub reset_at: Option<u64>,
}

/// A forge budget row, for `pausedUntil` and diagnostics. `tokens` is the
/// stored count, before the refill the next take adds.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ForgeBudgetStatus {
    pub tokens: f64,
    pub refilled_at_ms: i64,
    /// The pause deadline, while it is in the future.
    pub paused_until_ms: Option<i64>,
    /// Whether a recovered probe may lift the pause before its deadline.
    pub pause_early_lift: bool,
    /// When the last probe result was recorded: the age of `probe`.
    pub probed_at_ms: Option<i64>,
    /// When the last probe was claimed. A claim later than `probed_at_ms`
    /// is a probe in flight (or one whose claimant died); its result is
    /// not in `probe` yet.
    pub probe_claimed_at_ms: Option<i64>,
    /// The last recorded probe (all `None` before one, or after a failed one).
    pub probe: ForgeProbe,
    /// The list take waiting for tokens, while its mark is live.
    pub waiting: Option<ForgeWaitingTake>,
    /// The database clock at the read.
    pub now_ms: i64,
}

/// A denied list take's mark on a forge budget row
/// ([`ForgeBudgetPolicy::hold_min_cost`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForgeWaitingTake {
    /// The waiting take's cost: smaller takes leave this many tokens.
    pub cost: u64,
    /// When the mark was first set (Unix milliseconds).
    pub since_ms: i64,
    /// When the mark expires unless a denied retry renews it.
    pub until_ms: i64,
}

impl ForgeBudgetStatus {
    /// How long the pause is still in force, `None` when the bucket is open.
    #[must_use]
    pub fn paused_for(&self) -> Option<Duration> {
        let until = self.paused_until_ms?;
        (until > self.now_ms).then(|| ms_duration(until - self.now_ms))
    }
}

/// The stored row, as both backends read and write it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct BudgetRow {
    pub(crate) tokens: f64,
    pub(crate) refilled_at_ms: i64,
    pub(crate) paused_until_ms: Option<i64>,
    pub(crate) pause_early_lift: bool,
    pub(crate) probed_at_ms: Option<i64>,
    pub(crate) probe_claimed_at_ms: Option<i64>,
    pub(crate) probe_remaining: Option<i64>,
    pub(crate) probe_limit: Option<i64>,
    pub(crate) probe_reset_at_ms: Option<i64>,
    pub(crate) waiting_cost: Option<i64>,
    pub(crate) waiting_since_ms: Option<i64>,
    pub(crate) waiting_until_ms: Option<i64>,
}

impl BudgetRow {
    /// A new row: no tokens, refilled at the epoch, so the first refill
    /// fills it.
    pub(crate) const EMPTY: Self = Self {
        tokens: 0.0,
        refilled_at_ms: 0,
        paused_until_ms: None,
        pause_early_lift: true,
        probed_at_ms: None,
        probe_claimed_at_ms: None,
        probe_remaining: None,
        probe_limit: None,
        probe_reset_at_ms: None,
        waiting_cost: None,
        waiting_since_ms: None,
        waiting_until_ms: None,
    };

    pub(crate) fn status(&self, now_ms: i64) -> ForgeBudgetStatus {
        ForgeBudgetStatus {
            tokens: self.tokens,
            refilled_at_ms: self.refilled_at_ms,
            paused_until_ms: self.paused_until_ms.filter(|until| *until > now_ms),
            pause_early_lift: self.pause_early_lift,
            probed_at_ms: self.probed_at_ms,
            probe_claimed_at_ms: self.probe_claimed_at_ms,
            probe: ForgeProbe {
                remaining: self.probe_remaining.and_then(|v| u64::try_from(v).ok()),
                limit: self.probe_limit.and_then(|v| u64::try_from(v).ok()),
                reset_at: self
                    .probe_reset_at_ms
                    .and_then(|ms| u64::try_from(ms / 1000).ok()),
            },
            waiting: self.waiting(now_ms),
            now_ms,
        }
    }

    /// The waiting mark, while it is live at `now_ms`.
    pub(crate) fn waiting(&self, now_ms: i64) -> Option<ForgeWaitingTake> {
        match (
            self.waiting_cost,
            self.waiting_since_ms,
            self.waiting_until_ms,
        ) {
            (Some(cost), Some(since_ms), Some(until_ms)) if until_ms > now_ms => {
                Some(ForgeWaitingTake {
                    cost: u64::try_from(cost).unwrap_or(0),
                    since_ms,
                    until_ms,
                })
            }
            _ => None,
        }
    }
}

fn ms_duration(ms: i64) -> Duration {
    Duration::from_millis(u64::try_from(ms).unwrap_or(0))
}

fn duration_ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

#[expect(
    clippy::cast_precision_loss,
    reason = "token counts and rates are far below 2^52"
)]
fn as_f64(v: u64) -> f64 {
    v as f64
}

/// The pure transitions every backend applies to a locked row.
pub(crate) mod rules {
    use super::FORGE_PROBE_MAX_RESET;
    use super::{as_f64, duration_ms, ms_duration, BudgetRow, ForgeBudgetPolicy, ForgeGrant};
    use super::{ForgePauseChange, ForgeProbe, FORGE_BUDGET_MAX_PAUSE, FORGE_BUDGET_MAX_WAIT};
    use std::time::Duration;

    /// Tokens per millisecond at `now`: the policy rate, lowered while a
    /// fresh probe's share of its `remaining`, spread over the time from
    /// the probe to its reset, is lower.
    #[cfg(test)]
    pub(crate) fn rate_per_ms(row: &BudgetRow, policy: &ForgeBudgetPolicy, now: i64) -> f64 {
        refill_rate(row, policy, now).0
    }

    /// The refill rate at `now` (tokens per millisecond), and while a probe
    /// lowers it, when that probe stops lowering it: at its reset, or once
    /// it is no longer fresh, whichever comes first.
    fn refill_rate(row: &BudgetRow, policy: &ForgeBudgetPolicy, now: i64) -> (f64, Option<i64>) {
        let base = as_f64(policy.rate_per_hour) / 3_600_000.0;
        let (Some(probed), Some(remaining), Some(reset)) =
            (row.probed_at_ms, row.probe_remaining, row.probe_reset_at_ms)
        else {
            return (base, None);
        };
        let stale_at = reset.min(probed.saturating_add(duration_ms(policy.probe_fresh_for)));
        if now < probed || now >= stale_at || reset <= probed {
            return (base, None);
        }
        let share = as_f64(policy.share_percent.min(100)) / 100.0;
        #[expect(clippy::cast_precision_loss, reason = "small counts and spans")]
        let probe_rate = (remaining.max(0) as f64) * share / ((reset - probed) as f64);
        if probe_rate < base {
            (probe_rate, Some(stale_at))
        } else {
            (base, None)
        }
    }

    /// Adds the tokens earned since the last refill, up to capacity: at the
    /// probe-lowered rate until the probe went stale, at the policy rate
    /// after. Every write that changes the probe refills first, so the
    /// probe in the row held over the whole span.
    pub(crate) fn refill(row: &mut BudgetRow, policy: &ForgeBudgetPolicy, now: i64) {
        let capacity = as_f64(policy.capacity);
        if now > row.refilled_at_ms {
            let start = row.refilled_at_ms;
            let (rate, lowered_until) = refill_rate(row, policy, start);
            let split = lowered_until.map_or(now, |at| at.min(now));
            #[expect(clippy::cast_precision_loss, reason = "elapsed milliseconds")]
            let earned = (split - start) as f64 * rate
                + (now - split) as f64 * refill_rate(row, policy, split).0;
            if row.tokens < capacity {
                row.tokens = (row.tokens + earned).min(capacity);
            }
            row.refilled_at_ms = now;
        }
        row.tokens = row.tokens.min(capacity);
    }

    fn wait(ms: f64) -> Duration {
        if !ms.is_finite()
            || ms >= as_f64(u64::try_from(FORGE_BUDGET_MAX_WAIT.as_millis()).unwrap_or(u64::MAX))
        {
            return FORGE_BUDGET_MAX_WAIT;
        }
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "finite, non-negative and below the cap"
        )]
        let ms = ms.max(1.0).ceil() as u64;
        Duration::from_millis(ms)
    }

    /// Refills, then grants `cost` when the bucket holds `min(cost,
    /// capacity)` tokens (a cost over capacity is granted on a full bucket
    /// and leaves it negative, at least `-capacity`), else reports the
    /// wait. A pause in force denies first; tokens keep refilling during
    /// a pause, as the forge's window resets behind it.
    ///
    /// While a list take waits (its live mark, see
    /// [`ForgeBudgetPolicy::hold_min_cost`]), a smaller take must also
    /// leave the list's cost in the bucket: one that cannot even from a
    /// full bucket waits for the list. A held take's wait ends no later
    /// than the mark's expiry. A list denied for tokens sets or renews the
    /// mark until its wait plus `hold_ttl`, one denied by a pause until the
    /// pause's end plus `hold_ttl`; a granted take at least as large clears
    /// it (one mark per bucket: another list's grant clears it too, and the
    /// waiting list re-marks at its next retry), and an expired mark is
    /// cleared.
    pub(crate) fn take(
        row: &mut BudgetRow,
        policy: &ForgeBudgetPolicy,
        now: i64,
        cost: u64,
    ) -> ForgeGrant {
        refill(row, policy, now);
        let mark = row.waiting(now);
        if mark.is_none() {
            clear_waiting(row);
        }
        // A smaller take leaves the waiting list's cost behind.
        let held_by = mark.filter(|mark| cost < mark.cost);
        let marks = cost >= policy.hold_min_cost && held_by.is_none();
        if let Some(until) = row.paused_until_ms.filter(|until| *until > now) {
            // The list keeps its place through the pause.
            if marks {
                set_waiting(row, policy, now, cost, mark, until);
            }
            return ForgeGrant::Paused(ms_duration(until - now));
        }
        let capacity = as_f64(policy.capacity);
        let need = as_f64(cost).min(capacity);
        // Uncapped: a held take that cannot leave the list's cost even
        // from a full bucket waits for the list (or its mark's expiry).
        let need = held_by.map_or(need, |mark| need + as_f64(mark.cost));
        if row.tokens >= need {
            row.tokens = (row.tokens - as_f64(cost)).max(-capacity);
            if mark.is_some_and(|mark| cost >= mark.cost) {
                clear_waiting(row);
            }
            return ForgeGrant::Granted { tokens: row.tokens };
        }
        let (rate, lowered_until) = refill_rate(row, policy, now);
        let mut wait_ms = if rate > 0.0 && need <= capacity {
            (need - row.tokens) / rate
        } else {
            f64::INFINITY
        };
        // A probe-lowered rate is re-read once the probe goes stale, so a
        // denied job comes back then, not after the lowered rate's wait.
        if let Some(at) = lowered_until {
            #[expect(clippy::cast_precision_loss, reason = "milliseconds")]
            let stale_in = (at - now) as f64;
            wait_ms = wait_ms.min(stale_in);
        }
        // A held take comes back when the mark expires.
        if let Some(mark) = held_by {
            #[expect(clippy::cast_precision_loss, reason = "milliseconds")]
            let expires_in = (mark.until_ms - now) as f64;
            wait_ms = wait_ms.min(expires_in);
        }
        let wait = wait(wait_ms);
        if marks {
            set_waiting(
                row,
                policy,
                now,
                cost,
                mark,
                now.saturating_add(duration_ms(wait)),
            );
        }
        ForgeGrant::Wait(wait)
    }

    /// Sets or renews the waiting mark of a denied list take of `cost`,
    /// expected back at `retry_at`: it lives `hold_ttl` past that, and keeps
    /// the first denial's time.
    fn set_waiting(
        row: &mut BudgetRow,
        policy: &ForgeBudgetPolicy,
        now: i64,
        cost: u64,
        mark: Option<super::ForgeWaitingTake>,
        retry_at: i64,
    ) {
        row.waiting_cost = Some(i64::try_from(cost).unwrap_or(i64::MAX));
        row.waiting_since_ms = Some(mark.map_or(now, |mark| mark.since_ms));
        row.waiting_until_ms = Some(retry_at.saturating_add(duration_ms(policy.hold_ttl)));
    }

    fn clear_waiting(row: &mut BudgetRow) {
        row.waiting_cost = None;
        row.waiting_since_ms = None;
        row.waiting_until_ms = None;
    }

    /// Refunds `reserved - used` (or charges the overrun), keeping the
    /// tokens within `[-capacity, capacity]`.
    pub(crate) fn settle(
        row: &mut BudgetRow,
        policy: &ForgeBudgetPolicy,
        reserved: u64,
        used: u64,
    ) {
        let capacity = as_f64(policy.capacity);
        row.tokens = (row.tokens + as_f64(reserved) - as_f64(used)).clamp(-capacity, capacity);
    }

    /// Opens a pause until `now + pause_for`, or extends one in force (never
    /// moving it earlier). An extension may only remove the early lift:
    /// either trigger's contradictory evidence keeps the whole window.
    pub(crate) fn pause(
        row: &mut BudgetRow,
        now: i64,
        pause_for: Duration,
        early_lift: bool,
    ) -> ForgePauseChange {
        let until = now.saturating_add(duration_ms(pause_for.min(FORGE_BUDGET_MAX_PAUSE)));
        let Some(current) = row.paused_until_ms.filter(|current| *current > now) else {
            row.paused_until_ms = Some(until);
            row.pause_early_lift = early_lift;
            return ForgePauseChange {
                opened: true,
                extended: false,
                paused_until_ms: until,
            };
        };
        row.pause_early_lift &= early_lift;
        let extended = until > current;
        if extended {
            row.paused_until_ms = Some(until);
        }
        ForgePauseChange {
            opened: false,
            extended,
            paused_until_ms: until.max(current),
        }
    }

    /// Lifts the pause early when it is still the one the caller saw
    /// (`expected_until`), still in force and allows an early lift.
    pub(crate) fn lift(row: &mut BudgetRow, now: i64, expected_until: i64) -> bool {
        let lifts = row.paused_until_ms == Some(expected_until)
            && expected_until > now
            && row.pause_early_lift;
        if lifts {
            row.paused_until_ms = None;
            row.pause_early_lift = true;
        }
        lifts
    }

    /// Claims the next probe when none was claimed or recorded within
    /// `min_interval`. The claim has its own timestamp: the last result
    /// keeps its age and its rate while the new probe is in flight.
    pub(crate) fn claim_probe(row: &mut BudgetRow, now: i64, min_interval: Duration) -> bool {
        let last = row.probed_at_ms.max(row.probe_claimed_at_ms);
        let due = last.is_none_or(|at| now >= at.saturating_add(duration_ms(min_interval)));
        if due {
            row.probe_claimed_at_ms = Some(now);
        }
        due
    }

    /// Stores a probe's result (a reset further than
    /// [`FORGE_PROBE_MAX_RESET`] ahead is cut to it); the next interval
    /// starts now.
    pub(crate) fn record_probe(
        row: &mut BudgetRow,
        policy: &ForgeBudgetPolicy,
        now: i64,
        probe: &ForgeProbe,
    ) {
        refill(row, policy, now);
        row.probed_at_ms = Some(now);
        row.probe_remaining = probe.remaining.and_then(|v| i64::try_from(v).ok());
        row.probe_limit = probe.limit.and_then(|v| i64::try_from(v).ok());
        row.probe_reset_at_ms = probe
            .reset_at
            .map(|s| i64::try_from(s).unwrap_or(i64::MAX))
            .map(|s| {
                s.saturating_mul(1000)
                    .min(now.saturating_add(duration_ms(FORGE_PROBE_MAX_RESET)))
            });
    }
}

/// One locked-row transition, applied by a backend's `forge_budget_write`.
pub(crate) enum BudgetOp<'a> {
    Take {
        policy: &'a ForgeBudgetPolicy,
        cost: u64,
    },
    Settle {
        policy: &'a ForgeBudgetPolicy,
        reserved: u64,
        used: u64,
    },
    Pause {
        pause_for: Duration,
        early_lift: bool,
    },
    Lift {
        expected_until_ms: i64,
    },
    ClaimProbe {
        min_interval: Duration,
    },
    RecordProbe {
        policy: &'a ForgeBudgetPolicy,
        probe: &'a ForgeProbe,
    },
    /// Answers the pause deadline in force, if any, changing no budget
    /// value (a missing row is still created empty, as by every op). Its
    /// follow-up sets every PR monitor pause annotation to that deadline:
    /// cleared when the bucket is open, else replaced (a stale later
    /// deadline included) by the one in force.
    Reconcile,
    /// Test seam: ends the pause as if its deadline passed, and/or forgets
    /// the probe and its claim.
    #[cfg(any(test, feature = "test-support"))]
    Expire {
        pause: bool,
        probe: bool,
    },
    /// Test seam: rewinds `refilled_at_ms` by `by`, simulating elapsed
    /// database-clock time without sleeping.
    #[cfg(any(test, feature = "test-support"))]
    RewindRefill {
        by: Duration,
    },
}

/// The PR monitors' pause annotation write that follows a transition in the
/// same transaction, so the rows always match the row that holds the pause:
/// a pause opened or extended stamps its deadline, a lift clears the
/// deadline it lifted, and a reconcile sets every annotation to the pause in
/// force (none when the bucket is open). Holding
/// the row lock through the annotation write orders it against every other
/// process's pause or lift (the process-local reconcile lock did this
/// before, intent-hq/intentd#1945).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MonitorPauseSync {
    /// [`Store::annotate_active_pr_monitors_pause`] with this annotation.
    Stamp(String),
    /// [`Store::clear_active_pr_monitors_pause`] with this lifted
    /// annotation (`None`: every annotation).
    Clear(Option<String>),
    /// Every annotation becomes this one: a clear of every annotation, then
    /// the stamp. Under the row lock the pause in force is authoritative, so
    /// a row naming another deadline (an earlier one, or a later one from a
    /// pause that was lifted and replaced by a shorter one) is stale.
    Replace(String),
}

/// The pause deadline `until_ms` (Unix milliseconds) as RFC 3339 in whole
/// seconds, the `pausedUntil` value every surface names.
#[must_use]
pub fn forge_pause_deadline_rfc3339(until_ms: i64) -> String {
    time::OffsetDateTime::from_unix_timestamp(until_ms.div_euclid(1000))
        .ok()
        .and_then(|at| {
            at.format(&time::format_description::well_known::Rfc3339)
                .ok()
        })
        .unwrap_or_default()
}

/// Only the legacy GitHub monitors carry the pause annotation, and they poll
/// the GitHub budget.
fn annotates_monitors(key: &str) -> bool {
    key.starts_with("github:")
}

/// What a [`BudgetOp`] answered.
pub(crate) enum BudgetAnswer {
    Grant(ForgeGrant),
    Settled,
    Pause(ForgePauseChange),
    Flag(bool),
    /// The pause deadline in force (Unix milliseconds), `None` when open.
    InForce(Option<i64>),
}

impl BudgetOp<'_> {
    /// Applies the transition to `row` at `now`; the backend writes the
    /// row back when it changed.
    pub(crate) fn apply(&self, row: &mut BudgetRow, now: i64) -> BudgetAnswer {
        match self {
            Self::Take { policy, cost } => {
                BudgetAnswer::Grant(rules::take(row, policy, now, *cost))
            }
            Self::Settle {
                policy,
                reserved,
                used,
            } => {
                rules::settle(row, policy, *reserved, *used);
                BudgetAnswer::Settled
            }
            Self::Pause {
                pause_for,
                early_lift,
            } => BudgetAnswer::Pause(rules::pause(row, now, *pause_for, *early_lift)),
            Self::Lift { expected_until_ms } => {
                BudgetAnswer::Flag(rules::lift(row, now, *expected_until_ms))
            }
            Self::ClaimProbe { min_interval } => {
                BudgetAnswer::Flag(rules::claim_probe(row, now, *min_interval))
            }
            Self::RecordProbe { policy, probe } => {
                rules::record_probe(row, policy, now, probe);
                BudgetAnswer::Settled
            }
            Self::Reconcile => {
                BudgetAnswer::InForce(row.paused_until_ms.filter(|until| *until > now))
            }
            #[cfg(any(test, feature = "test-support"))]
            Self::Expire { pause, probe } => {
                if *pause {
                    row.paused_until_ms = None;
                    row.pause_early_lift = true;
                }
                if *probe {
                    row.probed_at_ms = None;
                    row.probe_claimed_at_ms = None;
                    row.probe_remaining = None;
                    row.probe_limit = None;
                    row.probe_reset_at_ms = None;
                }
                BudgetAnswer::Settled
            }
            #[cfg(any(test, feature = "test-support"))]
            Self::RewindRefill { by } => {
                row.refilled_at_ms = row.refilled_at_ms.saturating_sub(duration_ms(*by)).max(0);
                BudgetAnswer::Settled
            }
        }
    }

    /// The annotation write that must follow `answer` in the same
    /// transaction, if any.
    pub(crate) fn monitor_sync(
        &self,
        key: &str,
        answer: &BudgetAnswer,
    ) -> Option<MonitorPauseSync> {
        if !annotates_monitors(key) {
            return None;
        }
        let annotation =
            |until_ms| crate::pr_monitor_pause_error(Some(&forge_pause_deadline_rfc3339(until_ms)));
        match (self, answer) {
            (Self::Pause { .. }, BudgetAnswer::Pause(change))
                if change.opened || change.extended =>
            {
                Some(MonitorPauseSync::Stamp(annotation(change.paused_until_ms)))
            }
            (Self::Lift { expected_until_ms }, BudgetAnswer::Flag(true)) => Some(
                MonitorPauseSync::Clear(Some(annotation(*expected_until_ms))),
            ),
            (Self::Reconcile, BudgetAnswer::InForce(None)) => Some(MonitorPauseSync::Clear(None)),
            (Self::Reconcile, BudgetAnswer::InForce(Some(until_ms))) => {
                Some(MonitorPauseSync::Replace(annotation(*until_ms)))
            }
            _ => None,
        }
    }
}

fn validate_key(key: &str) -> Result<()> {
    if key.is_empty() {
        return Err(Error::InvalidParams(
            "a forge budget needs a non-empty forge key".into(),
        ));
    }
    Ok(())
}

fn validate_policy(policy: &ForgeBudgetPolicy) -> Result<()> {
    if policy.capacity == 0 || policy.rate_per_hour == 0 {
        return Err(Error::InvalidParams(
            "a forge budget needs a capacity and an hourly rate of at least 1".into(),
        ));
    }
    if !(1..=100).contains(&policy.share_percent) {
        return Err(Error::InvalidParams(
            "a forge budget's quota share is a percentage from 1 to 100".into(),
        ));
    }
    if policy.hold_min_cost == 0 {
        return Err(Error::InvalidParams(
            "a forge budget's list cost is at least 1".into(),
        ));
    }
    Ok(())
}

fn unexpected(what: &str) -> Error {
    Error::Internal(format!("forge budget {what}: unexpected answer"))
}

impl Store {
    async fn forge_budget_write(&self, key: &str, op: BudgetOp<'_>) -> Result<BudgetAnswer> {
        validate_key(key)?;
        dispatch!(self, backend => backend.forge_budget_write(key, &op).await)
    }

    /// Takes `cost` tokens from forge budget `key` before a background
    /// job's forge calls: refills it under `policy`, then grants, or
    /// reports the wait (too few tokens) or the pause in force. A denied
    /// take deducts nothing; a denied list take marks the row as waiting
    /// and smaller takes leave its cost (see the module docs). An owner
    /// write.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty key, a zero capacity or rate, or
    /// a share outside 1–100; `Error::NotOwner` on a request handle or once
    /// this process lost the tenant; `Error::Internal` if the write fails.
    pub async fn take_forge_budget(
        &self,
        key: &str,
        cost: u64,
        policy: &ForgeBudgetPolicy,
    ) -> Result<ForgeGrant> {
        validate_policy(policy)?;
        match self
            .forge_budget_write(key, BudgetOp::Take { policy, cost })
            .await?
        {
            BudgetAnswer::Grant(grant) => Ok(grant),
            _ => Err(unexpected("take")),
        }
    }

    /// Settles a granted take once the run counted its requests: refunds
    /// `reserved - used`, or charges the overrun, keeping the tokens within
    /// `[-capacity, capacity]`.
    ///
    /// # Errors
    ///
    /// As [`Store::take_forge_budget`].
    pub async fn settle_forge_budget(
        &self,
        key: &str,
        reserved: u64,
        used: u64,
        policy: &ForgeBudgetPolicy,
    ) -> Result<()> {
        validate_policy(policy)?;
        if reserved == used {
            return Ok(());
        }
        match self
            .forge_budget_write(
                key,
                BudgetOp::Settle {
                    policy,
                    reserved,
                    used,
                },
            )
            .await?
        {
            BudgetAnswer::Settled => Ok(()),
            _ => Err(unexpected("settle")),
        }
    }

    /// Closes forge budget `key` for `pause_for` from now (at most
    /// [`FORGE_BUDGET_MAX_PAUSE`]) after a rate-limited call, or extends the
    /// pause in force (never earlier).
    /// `early_lift: false` keeps the whole window even if a probe recovers;
    /// an extension can clear the early lift but not set it. On a GitHub
    /// key, a pause opened or extended stamps its deadline on every active
    /// PR monitor ([`Store::annotate_active_pr_monitors_pause`]) in the same
    /// transaction.
    ///
    /// # Errors
    ///
    /// As [`Store::take_forge_budget`].
    pub async fn pause_forge_budget(
        &self,
        key: &str,
        pause_for: Duration,
        early_lift: bool,
    ) -> Result<ForgePauseChange> {
        match self
            .forge_budget_write(
                key,
                BudgetOp::Pause {
                    pause_for,
                    early_lift,
                },
            )
            .await?
        {
            BudgetAnswer::Pause(change) => Ok(change),
            _ => Err(unexpected("pause")),
        }
    }

    /// Lifts the pause of forge budget `key` before its deadline: `true`
    /// when the pause in force is still `expected_until_ms` (the deadline
    /// the caller read) and allows an early lift. A pause extended or
    /// reopened since the read stays. On a GitHub key, a lift clears the
    /// lifted deadline from the PR monitors
    /// ([`Store::clear_active_pr_monitors_pause`]) in the same transaction.
    ///
    /// # Errors
    ///
    /// As [`Store::take_forge_budget`].
    pub async fn lift_forge_budget_pause(&self, key: &str, expected_until_ms: i64) -> Result<bool> {
        match self
            .forge_budget_write(key, BudgetOp::Lift { expected_until_ms })
            .await?
        {
            BudgetAnswer::Flag(lifted) => Ok(lifted),
            _ => Err(unexpected("lift")),
        }
    }

    /// Claims the next quota probe of forge budget `key`: `true` (and the
    /// interval starts now) when no probe was claimed or recorded within
    /// `min_interval`, so one process probes per interval. The last result
    /// keeps its age and rate meanwhile; [`ForgeBudgetStatus`] shows the
    /// claim beside it.
    ///
    /// # Errors
    ///
    /// As [`Store::take_forge_budget`].
    pub async fn claim_forge_probe(&self, key: &str, min_interval: Duration) -> Result<bool> {
        match self
            .forge_budget_write(key, BudgetOp::ClaimProbe { min_interval })
            .await?
        {
            BudgetAnswer::Flag(claimed) => Ok(claimed),
            _ => Err(unexpected("claim probe")),
        }
    }

    /// Records a quota probe's result for every process (a reset more than
    /// [`FORGE_PROBE_MAX_RESET`] ahead is cut to it); the next probe
    /// interval starts now. `policy` refills the tokens earned under the
    /// previous result first.
    ///
    /// # Errors
    ///
    /// As [`Store::take_forge_budget`].
    pub async fn record_forge_probe(
        &self,
        key: &str,
        probe: &ForgeProbe,
        policy: &ForgeBudgetPolicy,
    ) -> Result<()> {
        validate_policy(policy)?;
        match self
            .forge_budget_write(key, BudgetOp::RecordProbe { policy, probe })
            .await?
        {
            BudgetAnswer::Settled => Ok(()),
            _ => Err(unexpected("record probe")),
        }
    }

    /// Sets every active PR monitor's pause annotation to forge budget
    /// `key`'s pause in force (a GitHub key): stripped when the bucket is
    /// open, else replaced by the deadline in force — a restart may find
    /// rows naming a pause that was lifted or never recorded, and a monitor
    /// write may carry a deadline read before a lift and a shorter
    /// replacement pause. Returns the deadline in force (Unix
    /// milliseconds), `None` when open. The read and the write share the
    /// row lock, so every other process's pause or lift lands before or
    /// after both.
    ///
    /// # Errors
    ///
    /// As [`Store::take_forge_budget`].
    pub async fn reconcile_pr_monitor_pauses_with_forge(&self, key: &str) -> Result<Option<i64>> {
        match self.forge_budget_write(key, BudgetOp::Reconcile).await? {
            BudgetAnswer::InForce(until_ms) => Ok(until_ms),
            _ => Err(unexpected("reconcile monitor pauses")),
        }
    }

    /// Test seam: ends forge budget `key`'s pause as if its deadline passed
    /// (no annotation write, as a natural expiry), and/or forgets its probe
    /// and the probe claim.
    ///
    /// # Errors
    ///
    /// As [`Store::take_forge_budget`].
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn expire_forge_budget_state(
        &self,
        key: &str,
        pause: bool,
        probe: bool,
    ) -> Result<()> {
        self.forge_budget_write(key, BudgetOp::Expire { pause, probe })
            .await
            .map(|_| ())
    }

    /// Test seam: rewinds forge budget `key`'s `refilled_at` timestamp by
    /// `by`, simulating `by` of elapsed database-clock time without sleeping.
    ///
    /// # Errors
    ///
    /// As [`Store::take_forge_budget`].
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn rewind_forge_budget_refill(&self, key: &str, by: Duration) -> Result<()> {
        self.forge_budget_write(key, BudgetOp::RewindRefill { by })
            .await
            .map(|_| ())
    }

    /// Forge budget `key`'s row, `None` before its first write. A read.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty key; `Error::Internal` if the
    /// read fails.
    pub async fn forge_budget_status(&self, key: &str) -> Result<Option<ForgeBudgetStatus>> {
        validate_key(key)?;
        dispatch!(self, backend => backend.forge_budget_status(key).await)
    }
}

fn internal(what: &str) -> impl Fn(sqlx::Error) -> Error + '_ {
    move |e| Error::Internal(format!("{what} failed: {e}"))
}

fn row_from_sqlite(r: &sqlx::sqlite::SqliteRow) -> BudgetRow {
    use sqlx::Row;
    BudgetRow {
        tokens: r.get("tokens"),
        refilled_at_ms: r.get("refilled_at"),
        paused_until_ms: r.get("paused_until"),
        pause_early_lift: r.get::<i64, _>("pause_early_lift") != 0,
        probed_at_ms: r.get("probed_at"),
        probe_claimed_at_ms: r.get("probe_claimed_at"),
        probe_remaining: r.get("probe_remaining"),
        probe_limit: r.get("probe_limit"),
        probe_reset_at_ms: r.get("probe_reset_at"),
        waiting_cost: r.get("waiting_cost"),
        waiting_since_ms: r.get("waiting_since"),
        waiting_until_ms: r.get("waiting_until"),
    }
}

const SQLITE_COLUMNS: &str = "tokens, refilled_at, paused_until, pause_early_lift, probed_at, \
     probe_claimed_at, probe_remaining, probe_limit, probe_reset_at, waiting_cost, \
     waiting_since, waiting_until";

impl crate::SqliteStore {
    pub(crate) async fn forge_budget_write(
        &self,
        key: &str,
        op: &BudgetOp<'_>,
    ) -> Result<BudgetAnswer> {
        let pool = self.write_pool().clone();
        crate::with_write_txn_retry(|| async {
            let mut tx = pool.begin().await.map_err(internal("forge budget begin"))?;
            let now = crate::job_repo::now_ms();
            let row = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT {SQLITE_COLUMNS} FROM forge_budget WHERE forge_key = ?"
            )))
            .bind(key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(internal("forge budget read"))?;
            let mut budget = row.as_ref().map_or(BudgetRow::EMPTY, row_from_sqlite);
            let before = budget;
            let answer = op.apply(&mut budget, now);
            if row.is_none() || budget != before {
                sqlx::query(
                    "INSERT INTO forge_budget (forge_key, tokens, refilled_at, paused_until, \
                     pause_early_lift, probed_at, probe_claimed_at, probe_remaining, probe_limit, \
                     probe_reset_at, waiting_cost, waiting_since, waiting_until, updated_at) \
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
                     ON CONFLICT (forge_key) DO UPDATE SET tokens = excluded.tokens, \
                     refilled_at = excluded.refilled_at, paused_until = excluded.paused_until, \
                     pause_early_lift = excluded.pause_early_lift, probed_at = excluded.probed_at, \
                     probe_claimed_at = excluded.probe_claimed_at, \
                     probe_remaining = excluded.probe_remaining, \
                     probe_limit = excluded.probe_limit, probe_reset_at = excluded.probe_reset_at, \
                     waiting_cost = excluded.waiting_cost, waiting_since = excluded.waiting_since, \
                     waiting_until = excluded.waiting_until, updated_at = excluded.updated_at",
                )
                .bind(key)
                .bind(budget.tokens)
                .bind(budget.refilled_at_ms)
                .bind(budget.paused_until_ms)
                .bind(i64::from(budget.pause_early_lift))
                .bind(budget.probed_at_ms)
                .bind(budget.probe_claimed_at_ms)
                .bind(budget.probe_remaining)
                .bind(budget.probe_limit)
                .bind(budget.probe_reset_at_ms)
                .bind(budget.waiting_cost)
                .bind(budget.waiting_since_ms)
                .bind(budget.waiting_until_ms)
                .bind(now)
                .execute(&mut *tx)
                .await
                .map_err(internal("forge budget write"))?;
            }
            if let Some(sync) = op.monitor_sync(key, &answer) {
                crate::pr_monitor_repo::sqlite_sync_monitor_pause(&mut tx, &sync).await?;
            }
            tx.commit().await.map_err(internal("forge budget commit"))?;
            Ok(answer)
        })
        .await
    }

    pub(crate) async fn forge_budget_status(&self, key: &str) -> Result<Option<ForgeBudgetStatus>> {
        crate::with_read_retry(|| async {
            let row = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT {SQLITE_COLUMNS} FROM forge_budget WHERE forge_key = ?"
            )))
            .bind(key)
            .fetch_optional(self.read_pool())
            .await
            .map_err(internal("forge budget status"))?;
            let now = crate::job_repo::now_ms();
            Ok(row.map(|r| row_from_sqlite(&r).status(now)))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::rules::*;
    use super::*;

    const HOUR_MS: i64 = 3_600_000;

    fn policy() -> ForgeBudgetPolicy {
        ForgeBudgetPolicy {
            rate_per_hour: 3600,
            capacity: 100,
            share_percent: 50,
            probe_fresh_for: Duration::from_secs(300),
            hold_min_cost: 40,
            hold_ttl: Duration::from_secs(360),
        }
    }

    fn full(now: i64) -> BudgetRow {
        let mut row = BudgetRow::EMPTY;
        refill(&mut row, &policy(), now);
        row
    }

    #[test]
    fn a_new_row_is_full_at_its_first_refill() {
        let row = full(HOUR_MS);
        assert!((row.tokens - 100.0).abs() < f64::EPSILON);
        assert_eq!(row.refilled_at_ms, HOUR_MS);
    }

    #[test]
    fn a_take_deducts_and_an_empty_bucket_reports_the_refill_wait() {
        let now = HOUR_MS;
        let mut row = full(now);
        assert_eq!(
            take(&mut row, &policy(), now, 98),
            ForgeGrant::Granted { tokens: 2.0 }
        );
        // 3600 per hour is one token a second: 3 more tokens in 3 s.
        assert_eq!(
            take(&mut row, &policy(), now, 5),
            ForgeGrant::Wait(Duration::from_secs(3)),
            "a denied take deducts nothing"
        );
        assert_eq!(
            take(&mut row, &policy(), now + 3000, 5),
            ForgeGrant::Granted { tokens: 0.0 }
        );
    }

    #[test]
    fn refill_stops_at_capacity_and_a_settle_refunds_or_charges() {
        let now = HOUR_MS;
        let mut row = full(now);
        assert!(matches!(
            take(&mut row, &policy(), now, 10),
            ForgeGrant::Granted { .. }
        ));
        refill(&mut row, &policy(), now + 10 * HOUR_MS);
        assert!(
            (row.tokens - 100.0).abs() < f64::EPSILON,
            "capped at capacity"
        );
        settle(&mut row, &policy(), 10, 4);
        assert!(
            (row.tokens - 100.0).abs() < f64::EPSILON,
            "a refund stays under capacity"
        );
        settle(&mut row, &policy(), 3, 500);
        assert!(
            (row.tokens + 100.0).abs() < f64::EPSILON,
            "an overrun floors at -capacity"
        );
    }

    #[test]
    fn a_cost_over_capacity_waits_for_a_full_bucket_and_overdraws() {
        let now = HOUR_MS;
        let mut row = full(now);
        assert_eq!(
            take(&mut row, &policy(), now, 130),
            ForgeGrant::Granted { tokens: -30.0 }
        );
        assert_eq!(
            take(&mut row, &policy(), now, 130),
            ForgeGrant::Wait(Duration::from_secs(130)),
            "it waits for capacity (100) from -30"
        );
        let mut row = full(now);
        assert_eq!(
            take(&mut row, &policy(), now, 250),
            ForgeGrant::Granted { tokens: -100.0 },
            "an overdraw stops at -capacity"
        );
    }

    #[test]
    fn a_claim_keeps_the_last_results_age_and_rate() {
        let now = HOUR_MS;
        let mut row = full(now);
        let low = ForgeProbe {
            remaining: Some(600),
            limit: Some(5000),
            reset_at: Some(u64::try_from((now + 1_200_000) / 1000).unwrap()),
        };
        record_probe(&mut row, &policy(), now, &low);
        let before = rate_per_ms(&row, &policy(), now + 60_000);
        assert!(claim_probe(&mut row, now + 60_000, Duration::from_secs(60)));
        assert_eq!(row.probed_at_ms, Some(now), "the result keeps its age");
        assert_eq!(row.probe_claimed_at_ms, Some(now + 60_000));
        assert!((rate_per_ms(&row, &policy(), now + 60_000) - before).abs() < 1e-15);
        // The claimant died: the old result still goes stale on time.
        assert!(
            (rate_per_ms(&row, &policy(), now + 300_000) * 1000.0 - 1.0).abs() < 1e-9,
            "stale 300 s after it was recorded, not after the claim"
        );
    }

    #[test]
    fn a_probe_replaced_between_takes_changes_only_the_rate_after_it() {
        let now = HOUR_MS;
        let mut row = full(now);
        row.tokens = 0.0;
        // 100 s at the policy rate (one a second), then a probe allowing
        // none: the 100 tokens earned before it stay.
        record_probe(
            &mut row,
            &policy(),
            now + 100_000,
            &ForgeProbe {
                remaining: Some(0),
                limit: Some(5000),
                reset_at: Some(u64::try_from((now + 1_200_000) / 1000).unwrap()),
            },
        );
        assert!((row.tokens - 100.0).abs() < 1e-6, "{}", row.tokens);
        row.tokens = 0.0;
        refill(&mut row, &policy(), now + 200_000);
        assert!(row.tokens.abs() < 1e-9, "nothing after it: {}", row.tokens);
    }

    #[test]
    fn a_refill_spanning_a_probes_staleness_splits_the_rates() {
        let now = HOUR_MS;
        let mut row = full(now);
        row.tokens = 0.0;
        // Remaining 0 keeps the rate at zero for the 300 s the probe is
        // fresh, then the policy rate (one a second) applies.
        record_probe(
            &mut row,
            &policy(),
            now,
            &ForgeProbe {
                remaining: Some(0),
                limit: Some(5000),
                reset_at: Some(u64::try_from((now + 1_200_000) / 1000).unwrap()),
            },
        );
        refill(&mut row, &policy(), now + 310_000);
        assert!(
            (row.tokens - 10.0).abs() < 1e-6,
            "only the 10 s after: {}",
            row.tokens
        );
    }

    #[test]
    fn nonsense_resets_and_pauses_are_cut() {
        let now = HOUR_MS;
        let mut row = full(now);
        record_probe(
            &mut row,
            &policy(),
            now,
            &ForgeProbe {
                remaining: Some(1),
                limit: None,
                reset_at: Some(u64::MAX),
            },
        );
        assert_eq!(row.probe_reset_at_ms, Some(now + 2 * HOUR_MS));
        let change = pause(&mut row, now, Duration::MAX, true);
        assert_eq!(change.paused_until_ms, now + 24 * HOUR_MS);
    }

    #[test]
    fn a_fresh_probe_lowers_the_rate_to_its_share_of_the_remaining_quota() {
        let now = HOUR_MS;
        let mut row = full(now);
        // 1200 left for 20 minutes at a 50 % share: 600 tokens over 1200 s,
        // half a token a second (the policy allows one).
        record_probe(
            &mut row,
            &policy(),
            now,
            &ForgeProbe {
                remaining: Some(1200),
                limit: Some(5000),
                reset_at: Some(u64::try_from((now + 1_200_000) / 1000).unwrap()),
            },
        );
        let rate = rate_per_ms(&row, &policy(), now);
        assert!((rate * 1000.0 - 0.5).abs() < 1e-9, "rate {rate}");
        // Stale after probe_fresh_for: back to the policy rate.
        let later = now + 300_000;
        assert!((rate_per_ms(&row, &policy(), later) * 1000.0 - 1.0).abs() < 1e-9);
        // A generous probe never raises the rate over the policy.
        record_probe(
            &mut row,
            &policy(),
            now,
            &ForgeProbe {
                remaining: Some(1_000_000),
                limit: None,
                reset_at: Some(u64::try_from((now + 60_000) / 1000).unwrap()),
            },
        );
        assert!((rate_per_ms(&row, &policy(), now) * 1000.0 - 1.0).abs() < 1e-9);
    }

    #[test]
    fn an_exhausted_probe_waits_until_the_probe_goes_stale() {
        let now = HOUR_MS;
        let mut row = full(now);
        row.tokens = 0.0;
        record_probe(
            &mut row,
            &policy(),
            now,
            &ForgeProbe {
                remaining: Some(0),
                limit: Some(5000),
                reset_at: Some(u64::try_from((now + 120_000) / 1000).unwrap()),
            },
        );
        assert_eq!(
            take(&mut row, &policy(), now, 3),
            ForgeGrant::Wait(Duration::from_secs(120)),
            "no refill until the reset"
        );
    }

    #[test]
    fn a_probe_lowered_wait_ends_when_the_probe_goes_stale() {
        let now = HOUR_MS;
        let mut row = full(now);
        row.tokens = 0.0;
        // 10 left for 20 minutes at 50 %: 5 tokens in 1200 s. Fifty tokens
        // would take two hours at that rate; the probe is stale in 300 s.
        record_probe(
            &mut row,
            &policy(),
            now,
            &ForgeProbe {
                remaining: Some(10),
                limit: Some(5000),
                reset_at: Some(u64::try_from((now + 1_200_000) / 1000).unwrap()),
            },
        );
        assert_eq!(
            take(&mut row, &policy(), now, 50),
            ForgeGrant::Wait(Duration::from_secs(300))
        );
    }

    #[test]
    fn a_pause_denies_opens_once_extends_only_later_and_keeps_a_lost_early_lift() {
        let now = HOUR_MS;
        let mut row = full(now);
        let opened = pause(&mut row, now, Duration::from_secs(60), true);
        assert_eq!(
            opened,
            ForgePauseChange {
                opened: true,
                extended: false,
                paused_until_ms: now + 60_000
            }
        );
        assert_eq!(
            take(&mut row, &policy(), now + 1000, 1),
            ForgeGrant::Paused(Duration::from_secs(59))
        );
        let earlier = pause(&mut row, now, Duration::from_secs(30), true);
        assert_eq!(
            earlier,
            ForgePauseChange {
                opened: false,
                extended: false,
                paused_until_ms: now + 60_000
            },
            "never moved earlier"
        );
        let later = pause(&mut row, now, Duration::from_secs(90), false);
        assert!(later.extended && !later.opened);
        assert!(
            !row.pause_early_lift,
            "contradictory evidence keeps the window"
        );
        pause(&mut row, now, Duration::from_secs(120), true);
        assert!(
            !row.pause_early_lift,
            "a later trigger does not restore the early lift"
        );
        assert!(!lift(&mut row, now, now + 120_000), "no early lift");
        // Once the deadline passed, the next pause opens a new window.
        let reopened = pause(&mut row, now + 200_000, Duration::from_secs(10), true);
        assert!(reopened.opened);
        assert!(row.pause_early_lift);
        assert!(matches!(
            take(&mut row, &policy(), now + 211_000, 1),
            ForgeGrant::Granted { .. }
        ));
    }

    #[test]
    fn a_lift_is_a_compare_and_set_on_the_deadline() {
        let now = HOUR_MS;
        let mut row = full(now);
        let change = pause(&mut row, now, Duration::from_secs(60), true);
        assert!(
            !lift(&mut row, now, change.paused_until_ms - 1),
            "another deadline"
        );
        pause(&mut row, now, Duration::from_secs(90), true);
        assert!(
            !lift(&mut row, now, change.paused_until_ms),
            "the pause was extended since the read"
        );
        assert!(lift(&mut row, now, now + 90_000));
        assert_eq!(row.paused_until_ms, None);
        assert!(!lift(&mut row, now, now + 90_000), "already open");
    }

    #[test]
    fn one_probe_is_claimed_per_interval() {
        let now = HOUR_MS;
        let mut row = BudgetRow::EMPTY;
        let interval = Duration::from_secs(60);
        assert!(claim_probe(&mut row, now, interval));
        assert!(!claim_probe(&mut row, now + 59_999, interval));
        record_probe(&mut row, &policy(), now + 10_000, &ForgeProbe::default());
        assert!(
            !claim_probe(&mut row, now + 60_000, interval),
            "the interval restarts at the record"
        );
        assert!(claim_probe(&mut row, now + 70_000, interval));
    }

    fn granted(grant: ForgeGrant) -> bool {
        matches!(grant, ForgeGrant::Granted { .. })
    }

    // Small takes (3 tokens, twelve a second against a refill of one a
    // second) keep the bucket near empty. A list (40) retrying once a minute
    // must still be served within a bounded time: its first denial marks
    // the row and the small takes leave its cost in the bucket.
    #[test]
    fn a_waiting_list_is_served_within_a_bounded_time_under_steady_small_takes() {
        let start = HOUR_MS;
        let mut row = full(start);
        row.tokens = 0.0;
        let mut served_at = None;
        let mut now = start;
        while now <= start + 10 * 60_000 {
            if (now - start) % 60_000 == 0 && granted(take(&mut row, &policy(), now, 40)) {
                served_at = Some(now - start);
                break;
            }
            take(&mut row, &policy(), now, 3);
            now += 250;
        }
        let served_at = served_at.expect("the list was never served under steady small takes");
        // 40 tokens at one a second, served at the next minute's retry.
        assert!(served_at <= 60_000, "served after {served_at} ms");
        assert_eq!(row.waiting(now), None, "a served list clears its mark");
    }

    #[test]
    fn small_takes_keep_full_burst_while_no_list_waits() {
        let now = HOUR_MS;
        let mut row = full(now);
        let mut grants = 0;
        while granted(take(&mut row, &policy(), now, 3)) {
            grants += 1;
        }
        assert_eq!(grants, 33, "the whole bucket (100) in takes of 3");
        // After a list was served, small takes have the whole bucket again.
        let mut row = full(now);
        row.tokens = 10.0;
        assert!(matches!(
            take(&mut row, &policy(), now, 40),
            ForgeGrant::Wait(_)
        ));
        assert!(row.waiting(now).is_some());
        let later = now + 30_000;
        assert!(granted(take(&mut row, &policy(), later, 40)));
        assert_eq!(row.waiting(later), None);
        row.tokens = 9.0;
        let mut grants = 0;
        while granted(take(&mut row, &policy(), later, 3)) {
            grants += 1;
        }
        assert_eq!(grants, 3, "down to zero with no list waiting");
    }

    #[test]
    fn a_denied_list_marks_the_row_and_holds_only_smaller_takes() {
        let now = HOUR_MS;
        let mut row = full(now);
        row.tokens = 10.0;
        assert_eq!(
            take(&mut row, &policy(), now, 40),
            ForgeGrant::Wait(Duration::from_secs(30))
        );
        assert_eq!(
            row.waiting(now),
            Some(ForgeWaitingTake {
                cost: 40,
                since_ms: now,
                until_ms: now + 30_000 + 360_000,
            })
        );
        // A small take must leave 40: it waits for 43, 33 s away.
        assert_eq!(
            take(&mut row, &policy(), now, 3),
            ForgeGrant::Wait(Duration::from_secs(33)),
            "a held take deducts nothing"
        );
        assert!((row.tokens - 10.0).abs() < f64::EPSILON);
        // A renewed denial keeps the first denial's time.
        let retry = now + 5_000;
        assert!(matches!(
            take(&mut row, &policy(), retry, 40),
            ForgeGrant::Wait(_)
        ));
        let mark = row.waiting(retry).expect("still waiting");
        assert_eq!(mark.since_ms, now);
        assert_eq!(mark.until_ms, retry + 25_000 + 360_000);
        // Once the bucket keeps the list's cost after it, a small take goes.
        let refilled = now + 33_000;
        assert!(granted(take(&mut row, &policy(), refilled, 3)));
        assert!(granted(take(&mut row, &policy(), refilled, 40)));
    }

    #[test]
    fn an_abandoned_list_mark_expires() {
        let now = HOUR_MS;
        let mut row = full(now);
        row.tokens = 0.0;
        assert!(matches!(
            take(&mut row, &policy(), now, 40),
            ForgeGrant::Wait(_)
        ));
        let until = row.waiting(now).expect("marked").until_ms;
        // The waiter never retries. Before the expiry, a held take's wait
        // ends no later than the expiry.
        row.tokens = 10.0;
        row.refilled_at_ms = until - 1_000;
        assert_eq!(
            take(&mut row, &policy(), until - 1_000, 3),
            ForgeGrant::Wait(Duration::from_secs(1))
        );
        // After it, small takes drain the bucket as if no list waited.
        row.tokens = 10.0;
        row.refilled_at_ms = until;
        let mut grants = 0;
        while granted(take(&mut row, &policy(), until, 3)) {
            grants += 1;
        }
        assert_eq!(grants, 3);
        assert_eq!(row.waiting(until), None);
        assert_eq!(row.waiting_cost, None, "an expired mark is cleared");
    }

    // A held take larger than the bucket's room beside the list (50 - 40)
    // is never granted while the list waits: it would leave less than the
    // list's cost. It comes back when the mark expires.
    #[test]
    fn a_held_take_never_leaves_less_than_the_list_cost() {
        let small = ForgeBudgetPolicy {
            capacity: 50,
            ..policy()
        };
        let now = HOUR_MS;
        let mut row = full(now);
        row.tokens = 0.0;
        assert!(matches!(
            take(&mut row, &small, now, 40),
            ForgeGrant::Wait(_)
        ));
        let until = row.waiting(now).expect("marked").until_ms;
        let later = now + 60_000;
        assert!((row.tokens - 0.0).abs() < f64::EPSILON);
        refill(&mut row, &small, later);
        assert!((row.tokens - 50.0).abs() < f64::EPSILON, "a full bucket");
        assert_eq!(
            take(&mut row, &small, later, 12),
            ForgeGrant::Wait(Duration::from_millis(u64::try_from(until - later).unwrap())),
            "12 would leave 38 of the list's 40"
        );
        assert!(granted(take(&mut row, &small, later, 10)), "10 leaves 40");
        assert!(granted(take(&mut row, &small, later, 40)));
    }

    // A list refused by a pause keeps (or sets) its mark past the pause, so
    // the small takes that retry first after the lift leave its cost.
    #[test]
    fn a_paused_list_keeps_its_mark_through_the_pause() {
        let now = HOUR_MS;
        let mut row = full(now);
        row.tokens = 0.0;
        pause(&mut row, now, Duration::from_secs(3600), true);
        assert!(matches!(
            take(&mut row, &policy(), now, 40),
            ForgeGrant::Paused(_)
        ));
        let mark = row.waiting(now).expect("a paused list is marked");
        assert_eq!(mark.until_ms, now + 3_600_000 + 360_000);
        let lifted = now + 3_600_000;
        row.tokens = 10.0;
        row.refilled_at_ms = lifted;
        assert!(matches!(
            take(&mut row, &policy(), lifted, 3),
            ForgeGrant::Wait(_)
        ));
        assert!(matches!(
            take(&mut row, &policy(), now + 1000, 3),
            ForgeGrant::Paused(_)
        ));
        assert_eq!(
            row.waiting(now + 1000),
            Some(mark),
            "a small take marks nothing"
        );
    }
}
