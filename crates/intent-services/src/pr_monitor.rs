//! Centralized PR monitoring (`ws.pr.monitor`). An agent registers a watch on
//! one pull request and the daemon polls it from a SINGLE loop, diffing each
//! refreshed merge-requirements checklist against the persisted EMIT baseline
//! — the PR state as of the last delivered wake (or registration).
//!
//! The pending set (`pendingChanges`, so the UI can surface "changes awaiting
//! emit") is RECOMPUTED each poll as `diff(baseline, fresh)` — a coalesced
//! net diff, never an accumulated log: a field that reverts to its baseline
//! value drops out of the set (a full revert goes silent, no wake at all)
//! and A→B→C renders as a single A→C line. The set is delivered as ONE
//! consolidated wake once the PR has been quiet for the debounce window —
//! via the automatic-delivery `agent.sendMessage` path, so a wake queues
//! behind an in-flight turn and never interrupts. A merged/closed PR is
//! terminal: monitoring stops with an IMMEDIATE (undebounced) final wake and
//! the row is retained in `completed` state so merged PRs stay visible.
//! Cancellation (`cancelled`) is excluded from list surfaces; a user/FE
//! cancel notifies the owning agent, an agent's own cancel does not.
//!
//! Monitors persist to the `pr_monitor` table and rehydrate at boot
//! ([`Services::rehydrate_pr_monitors`]): every resumed monitor polls
//! promptly, and anything that changed while the daemon was down — including
//! a pending emit that was persisted but never delivered — fires immediately,
//! without debounce. Debounce applies again from the next change onward.
//!
//! The loop's forge request rate is planned against
//! `prMonitor.hourlyRequestBudget` rather than growing with the number of
//! monitored PRs: the loop keeps ticking every `prMonitor.pollSeconds`, but
//! each distinct PR is revisited on the **effective** interval
//! ([`effective_pr_monitor_interval_secs`]) and each tick fetches at most a
//! capped, oldest-first subset of the due PRs
//! ([`pr_monitor_fetches_per_tick`]), so a large monitor set is spread
//! across ticks instead of burst-fetched. The budget is a **cost model**
//! that derives the cadence (each PR poll costed at
//! [`PR_MONITOR_REQUESTS_PER_POLL`] REST calls), not a hard ceiling: no
//! request is counted or blocked against it, and actual spend can differ
//! (the 3-call unit is a single-page estimate: a multi-page review list or
//! a degraded-path REST fallback costs more; GraphQL reads ride their own
//! quota). Ahead of genuine exhaustion, each due-sweep tick also consults the
//! shared quota probe and stretches the interval further when
//! the projected spend to the window's reset would exceed
//! `prMonitor.quotaSharePercent` of the REMAINING quota
//! ([`plan_quota_cadence`]) — and defers every poll until the window
//! resets once that share cannot pay for a single fetch. The quota is
//! shared with agents' own `gh` use and the PR-refresh sweep, so the
//! monitor slows down before the shared rate-limit gate has to stop it; a
//! host without the signal plans on the hourly budget alone. Genuine
//! quota exhaustion is handled by the shared rate-limit gate instead. The
//! debounce window is evaluated at that effective cadence, so a wake may
//! arrive up to one effective interval late.
//!
//! Actual spend on a quiet PR is lower than the cost model: every sweep
//! poll issues `get_pr`, but the sub-reads (merge-requirements probe,
//! reviews, review threads, conversation comments) are skipped while the
//! PR's change fingerprint — `updatedAt`, head/live base SHA, target/fork, lifecycle/draft flags,
//! mergeability — is unchanged since the last full fetch, bounded by
//! [`PR_MONITOR_MAX_CHEAP_POLLS`] and [`PR_MONITOR_MAX_CHEAP_AGE`] so
//! signals the fingerprint does not cover (check runs, merge-queue events)
//! are still re-read regularly. A forge that reports no `updatedAt` gets no
//! cheap polls at all: without it the fingerprint is blind to the comment /
//! review / thread movement the monitor exists to report.
//!
//! Every read lands in the shared PR cache ([`PrCache`], one per
//! [`Services`]): the sweep polls through it ([`PrReadPolicy::Poll`]), the
//! on-demand paths (registration, check-now, and — via
//! [`Services::read_pr`] — `github.pulls.get` / `ws.pr.snapshot`) fetch
//! fully or are served from it ([`PrReadPolicy::Serve`]), so a monitor poll
//! refreshes what the next hover serves and a hover seeds what the next
//! hover serves.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use intent_core::events::{
    PR_MONITOR_CANCELLED, PR_MONITOR_CHANGED, PR_MONITOR_COMPLETED, PR_MONITOR_EMITTED,
    PR_MONITOR_REFRESHED, PR_MONITOR_REGISTERED,
};
use intent_core::{
    now_iso, parse_iso, AgentId, AgentStatus, Error, PrMonitor, PrMonitorId, PrMonitorState,
    PullRequestInfo, PullRequestStatus, Result, WorkspaceId,
};
use intent_sourcecontrol::{
    PrObservation, PrState, PullRequest, RateLimitStatus, RepoRef, SourceControl,
};
use intent_store::{NewEvent, PrMonitorListEntry, PrMonitorPollUpdate, QuotaWrite};
use serde_json::{json, Value};

use crate::feature_ports::CancelSettlement;
use crate::pr_ops::{self, MergeRequirements};
use crate::rate_limit::RATE_LIMIT_MAX_PAUSE;
use crate::workspace_status::MonitorPrSignals;
use crate::{publish_event, system_actor, Services};

// Compiled storage/read primitives; the admitted caller directory wires these later.
mod observation_feed;
mod poll_lease;
#[expect(
    dead_code,
    reason = "qualified reads await admitted caller-directory wiring"
)]
pub(crate) mod qualified_cache;
mod qualified_events;
mod qualified_poll;
mod routing;
pub(crate) use observation_feed::ObservationFeed;
use qualified_cache::{CacheKey, CacheSlot};
pub(crate) use routing::wire as qualified_pr_monitor_wire;

use intent_core::config::{
    MAX_PR_CACHE_MAX_AGE_SECONDS, MAX_PR_MONITORS_PER_AGENT, MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET,
    MAX_PR_MONITOR_QUOTA_SHARE_PERCENT, MIN_PR_CACHE_MAX_AGE_SECONDS,
    MIN_PR_MONITOR_DEBOUNCE_SECONDS, MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET,
    MIN_PR_MONITOR_POLL_SECONDS, MIN_PR_MONITOR_QUOTA_SHARE_PERCENT,
};

/// Which active monitors one sweep considers: every monitor (deterministic
/// test sweeps), the due set (the loop tick), or one workspace's monitors
/// older than a minimum age (the `agent:idle` nudge).
#[derive(Clone, Debug)]
pub(crate) enum SweepScope {
    All,
    Due,
    Nudge {
        workspace_id: WorkspaceId,
        min_age_secs: u64,
    },
}

/// Whether `last_polled_at` lies within `secs` of `now`. A missing or
/// malformed stamp counts as never polled.
pub(crate) fn polled_within(
    last_polled_at: Option<&str>,
    secs: u64,
    now: time::OffsetDateTime,
) -> bool {
    last_polled_at.and_then(parse_iso).is_some_and(|at| {
        now - at < time::Duration::seconds(i64::try_from(secs).unwrap_or(i64::MAX))
    })
}

/// Forge REST calls one distinct-PR poll is COSTED at on the steady-state
/// GitHub path: the PR read, the reviews list, and the conversation-comment
/// list — a single-page estimate. The merge-requirements probe, review
/// decision, and review threads ride GraphQL (its own quota); the REST
/// check-runs read is a fallback taken only when the probe fails. This is
/// the unit of the `prMonitor.hourlyRequestBudget` cost model — a planning
/// constant for the cadence math, not a measured or enforced per-poll spend
/// (a PR whose review list spans several REST pages, or a degraded poll
/// taking a REST fallback, issues more calls than this; nothing counts them
/// against the budget).
pub(crate) const PR_MONITOR_REQUESTS_PER_POLL: u64 = 3;

/// The effective per-PR poll interval (seconds) for `distinct_prs` monitored
/// PRs: the configured `poll_secs`, stretched so that revisiting every PR
/// at that interval is MODELLED to spend at most `hourly_budget` REST calls
/// per hour — `max(poll_secs, ceil(distinct_prs × PR_MONITOR_REQUESTS_PER_POLL
/// × 3600 / hourly_budget))`. Both inputs are clamped to their floors first
/// (the budget's ceiling is applied by the settings getter). At the defaults
/// (60s, 1500/h) up to 8 PRs keep the configured 60s; 10 PRs → 72s, 20 PRs
/// → 144s. The budget is a cost model that sets the cadence; it is not a
/// limiter that counts or blocks requests.
pub(crate) fn effective_pr_monitor_interval_secs(
    distinct_prs: usize,
    poll_secs: u64,
    hourly_budget: u64,
) -> u64 {
    let poll_secs = poll_secs.max(MIN_PR_MONITOR_POLL_SECONDS);
    let hourly_budget = hourly_budget.max(MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET);
    let needed = (distinct_prs as u64)
        .saturating_mul(PR_MONITOR_REQUESTS_PER_POLL)
        .saturating_mul(3600)
        .div_ceil(hourly_budget);
    poll_secs.max(needed)
}

/// The forge's remaining quota as read by the tick's quota probe,
/// reduced to what the cadence math needs: the requests left in the window
/// and how long the window still runs. Absent whenever the probe failed or
/// the host lacks either signal, in which case the cadence falls back to
/// the hourly-budget model alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QuotaWindow {
    /// Requests left in the current window.
    pub(crate) remaining: u64,
    /// Seconds until the window resets, clamped into
    /// `[1, RATE_LIMIT_MAX_PAUSE]` — a reset already in the past (the
    /// window turned over between the forge's stamp and our read) is not a
    /// usable projection horizon and reads as absent.
    pub(crate) reset_in_secs: u64,
}

impl QuotaWindow {
    /// Reduce a probe result to a window, given the current unix time.
    pub(crate) fn from_status(status: &RateLimitStatus, now_unix: u64) -> Option<Self> {
        let remaining = status.remaining?;
        let reset_in_secs = status.reset_at?.saturating_sub(now_unix);
        (reset_in_secs > 0).then_some(Self {
            remaining,
            reset_in_secs: reset_in_secs.min(RATE_LIMIT_MAX_PAUSE.as_secs()),
        })
    }
}

/// What the remaining forge quota lets one due-sweep tick plan
/// ([`plan_quota_cadence`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuotaCadence {
    /// Poll each PR no more often than this many seconds (tick-aligned).
    Interval(u64),
    /// The allowed share cannot pay for a single fetch: nothing is due —
    /// however stale, catch-up-marked or never-polled — until the window
    /// resets, `reset_in_secs` from this tick's probe.
    DeferUntilReset { reset_in_secs: u64 },
}

/// The cadence the monitor loop last logged, so a change (interval to
/// interval, interval to deferral and back) is logged once — never per tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LoggedCadence {
    /// The effective per-PR poll interval, in seconds.
    Interval(u64),
    /// Polling deferred until the quota window resets.
    Deferred,
}

/// Plan the per-PR cadence that keeps the PROJECTED spend until the window
/// resets — `distinct_prs × PR_MONITOR_REQUESTS_PER_POLL × reset_in_secs /
/// interval` — within `share_percent` of the remaining quota (the share is
/// clamped into its catalog range first). With `allowed = remaining ×
/// share / 100` requests:
///
/// - `allowed < PR_MONITOR_REQUESTS_PER_POLL` — the share cannot cover even
///   one fetch: [`QuotaCadence::DeferUntilReset`]. A deferral is measured
///   from NOW (this tick's probe), never from a monitor's `lastPolledAt`:
///   an interval anchored on a stale stamp would fall due inside the
///   window as the horizon shrinks, and would not bind catch-up rows at
///   all.
/// - otherwise [`QuotaCadence::Interval`]`(ceil(distinct_prs × 3 ×
///   reset_in_secs / allowed))`, rounded UP to a whole number of
///   `poll_secs` ticks (the revisit lands on a tick boundary anyway, and
///   tick alignment keeps the once-per-change cadence INFO from re-logging
///   every tick as `remaining` drifts).
///
/// The plan is monotone non-increasing in `remaining`: less quota never
/// polls sooner (a deferral counts as slower than any interval). The
/// `pollSeconds` floor is the caller's: it takes the max with the
/// hourly-budget cadence, which is never below the configured cadence. A
/// `None` window (probe failed, host without the signal, reset already
/// passed) or no monitored PR plans nothing — the caller keeps today's
/// hourly-budget formula.
pub(crate) fn plan_quota_cadence(
    distinct_prs: usize,
    poll_secs: u64,
    window: Option<QuotaWindow>,
    share_percent: u64,
) -> Option<QuotaCadence> {
    let window = window?;
    if distinct_prs == 0 {
        return None;
    }
    let poll_secs = poll_secs.max(MIN_PR_MONITOR_POLL_SECONDS);
    let share_percent = share_percent.clamp(
        MIN_PR_MONITOR_QUOTA_SHARE_PERCENT,
        MAX_PR_MONITOR_QUOTA_SHARE_PERCENT,
    );
    let allowed = window.remaining.saturating_mul(share_percent) / 100;
    if allowed < PR_MONITOR_REQUESTS_PER_POLL {
        return Some(QuotaCadence::DeferUntilReset {
            reset_in_secs: window.reset_in_secs,
        });
    }
    let needed = (distinct_prs as u64)
        .saturating_mul(PR_MONITOR_REQUESTS_PER_POLL)
        .saturating_mul(window.reset_in_secs)
        .div_ceil(allowed);
    Some(QuotaCadence::Interval(
        needed.div_ceil(poll_secs).saturating_mul(poll_secs),
    ))
}

/// How many distinct PRs one due-sweep tick may fetch so that `distinct_prs`
/// PRs each get revisited about once per `effective_secs` while the loop
/// ticks every `poll_secs`: `ceil(distinct_prs × poll_secs / effective_secs)`,
/// never below 1. Equals `distinct_prs` whenever the interval is not
/// stretched, so small monitor sets keep polling everything due each tick.
///
/// Once the interval spaces successive fetches further apart than one tick
/// (`effective_secs / distinct_prs > poll_secs`), the minimum of one would
/// let a stale backlog — a restart, a long outage, a quota-stretched
/// interval — drain one PR per tick and spend the whole planned interval's
/// worth of requests in a few minutes. So the tick fetches NOTHING while
/// the newest `lastPolledAt` across the active monitors
/// (`newest_anchor_age_secs`; `None` = nothing ever polled) is younger than
/// that spacing: the backlog drains one fetch per spacing, i.e. within the
/// budget the interval was planned against. The hold is measured from the
/// stamps, so it survives a restart and needs no spend counter.
pub(crate) fn pr_monitor_fetches_per_tick(
    distinct_prs: usize,
    poll_secs: u64,
    effective_secs: u64,
    newest_anchor_age_secs: Option<u64>,
) -> usize {
    let effective_secs = effective_secs.max(1);
    let spacing = effective_secs.div_ceil((distinct_prs as u64).max(1));
    if spacing > poll_secs && newest_anchor_age_secs.is_some_and(|age| age < spacing) {
        return 0;
    }
    (distinct_prs as u64)
        .saturating_mul(poll_secs)
        .div_ceil(effective_secs)
        .max(1)
        .try_into()
        .unwrap_or(usize::MAX)
}

/// The distinct `(owner, repo, pr)` identity a sweep dedupes fetches on.
/// Forge slugs are case-insensitive, so the key is the [`RepoRef`] identity
/// ([`RepoRef::identity_parts`], matching the store's `COLLATE NOCASE`
/// identity) and case-variant siblings share a fetch.
type PrKey = (String, String, i64);

fn pr_key(m: &PrMonitor) -> PrKey {
    pr_key_for(&m.repo(), m.pr_number)
}

fn pr_key_for(repo_ref: &RepoRef, pr_number: i64) -> PrKey {
    let (owner, name) = repo_ref.identity_parts();
    (owner, name, pr_number)
}

/// One active monitor as the due-sweep sees it: its staleness anchor (parsed
/// `lastPolledAt`; registration and re-registration fetch their own baseline
/// and stamp the field; `None` = never polled, sorts oldest), whether its
/// restart catch-up marker is still unattempted, and whether another fresh
/// read saw its PR move since the monitor's last read ([`ObservationFeed`]).
#[derive(Clone)]
pub(crate) struct DueCandidate {
    pub(crate) anchor: Option<time::OffsetDateTime>,
    pub(crate) catch_up: bool,
    pub(crate) observed: bool,
    pub(crate) interval: time::Duration,
    pub(crate) monitor: PrMonitor,
}

/// Whether a monitor's catch-up marker still exempts it from the freshness
/// check: marked by boot rehydration at `marked_at` and not yet ATTEMPTED
/// since (its `lastPolledAt` predates the mark). A failed post-restart
/// attempt stamps `lastPolledAt` past the mark, so the monitor rejoins the
/// normal cadence — the marker itself survives until a successful poll
/// consumes it, keeping the undebounced-delivery guarantee for that poll.
fn catch_up_unattempted(
    monitor: &PrMonitor,
    catch_up: &HashMap<PrMonitorId, time::OffsetDateTime>,
) -> bool {
    catch_up.get(&monitor.monitor_id).is_some_and(|marked_at| {
        monitor
            .last_polled_at
            .as_deref()
            .and_then(parse_iso)
            .is_none_or(|at| at <= *marked_at)
    })
}

/// Pick the monitors one due-sweep tick polls. Monitors are grouped per
/// distinct PR: a PR's anchor is the OLDEST anchor among its sibling
/// monitors; the fastest interested workspace supplies the idle interval.
/// A PR is due when its anchor exceeds both that interval and the global
/// budget/configuration floor `interval` (or
/// missing, or any sibling is catch-up-unattempted, or another read observed
/// the PR move — [`ObservationFeed`]). Due PRs are ordered observed first,
/// then oldest anchor first (PR key breaks ties), the first `cap` are kept —
/// never fewer than the observed PRs, which a spacing hold or a small cap
/// must not leave showing a lifecycle the workspace PR state already moved
/// past — and EVERY active monitor on a kept PR is returned in that order — siblings
/// share the one fetch and leave the tick with aligned `lastPolledAt`
/// stamps, so a PR is fetched once per interval however many agents watch
/// it and however staggered their registrations were.
pub(crate) fn select_due_pr_monitors(
    candidates: Vec<DueCandidate>,
    now: time::OffsetDateTime,
    interval: time::Duration,
    cap: usize,
) -> Vec<PrMonitor> {
    struct Group {
        anchor: Option<time::OffsetDateTime>,
        catch_up: bool,
        observed: bool,
        interval: time::Duration,
        monitors: Vec<PrMonitor>,
    }
    let mut index: HashMap<PrKey, usize> = HashMap::new();
    let mut groups: Vec<(PrKey, Group)> = Vec::new();
    for c in candidates {
        let key = pr_key(&c.monitor);
        if let Some(&i) = index.get(&key) {
            let group = &mut groups[i].1;
            if c.anchor < group.anchor {
                group.anchor = c.anchor;
            }
            group.catch_up |= c.catch_up;
            group.observed |= c.observed;
            group.interval = group.interval.min(c.interval);
            group.monitors.push(c.monitor);
        } else {
            index.insert(key.clone(), groups.len());
            groups.push((
                key,
                Group {
                    anchor: c.anchor,
                    catch_up: c.catch_up,
                    observed: c.observed,
                    interval: c.interval,
                    monitors: vec![c.monitor],
                },
            ));
        }
    }
    let mut due: Vec<(bool, Option<time::OffsetDateTime>, PrKey, Vec<PrMonitor>)> = groups
        .into_iter()
        .filter(|(_, g)| {
            g.catch_up
                || g.observed
                || g.anchor
                    .is_none_or(|at| now - at >= interval.max(g.interval))
        })
        .map(|(key, g)| (!g.observed, g.anchor, key, g.monitors))
        .collect();
    due.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));
    let observed = due.iter().filter(|(unobserved, ..)| !unobserved).count();
    due.into_iter()
        .take(cap.max(observed))
        .flat_map(|(.., monitors)| monitors)
        .collect()
}

/// Upper bound on one shared `(repo, pr)` forge fetch within a sweep —
/// defense in depth above the client-level network timeouts, so a fetch
/// that pends indefinitely (e.g. a TCP connection that went dark) surfaces
/// as a recorded `lastError` on the affected monitors instead of wedging
/// the single serialized sweep loop for every monitor.
///
/// This is an *aggregate* budget over the whole multi-request snapshot fetch
/// (PR read, merge requirements, reviews, check runs, paged review threads /
/// comments), not a per-request bound — a legitimately slow forge or a very
/// large PR could exceed it without any dead connection, in which case the
/// monitor stays `active` with a visible "timed out" `lastError` each tick.
/// Accepted tradeoff: widen it (or make it per-request) only if dogfooding
/// shows repeated timeouts on healthy PRs.
///
/// Sweep-only by design: the registration path (`fetch_snapshot`) is caller-
/// scoped — a hang there blocks only the registering RPC, which the client-
/// level network timeouts already bound — so it is deliberately not wrapped
/// in this timeout.
pub(crate) const PR_MONITOR_FETCH_TIMEOUT: Duration = Duration::from_secs(60);
/// Bound on one sweep's informational open-PR files listing (the PR read
/// itself keeps [`PR_MONITOR_FETCH_TIMEOUT`]).
const OVERLAP_LISTING_TIMEOUT: Duration = Duration::from_secs(15);

/// One sweep's open-PR files listing per repository (`None`: unreadable).
type OverlapListings = HashMap<RepoRef, Option<Arc<intent_sourcecontrol::OpenPrFilesListing>>>;

/// Max-latency bound on the debounce hold, in debounce windows: a PR that
/// never goes quiet (a long CI matrix flipping one check at a time, an active
/// review conversation) still gets its consolidated wake once the OLDEST
/// pending change (`pendingSince`) has waited this many windows — standard
/// debounce-with-max-wait, so a wake can be late but never starved.
pub(crate) const PR_MONITOR_DEBOUNCE_MAX_WAIT_FACTOR: i32 = 5;

/// Monitors whose next poll must deliver WITHOUT waiting out the debounce
/// window, keyed to the instant they were marked: populated by boot
/// rehydration so a baseline that moved (or a pending emit that was persisted
/// but never delivered) while the daemon was down fires immediately. Shared
/// across [`Services`] clones; an entry is consumed by the first poll that
/// acts on it. The mark time lets the due-sweep exempt a monitor from the
/// freshness check only until its first post-restart ATTEMPT
/// ([`catch_up_unattempted`]), so a failing fetch cannot keep it perpetually
/// due and starve the rotation.
pub(crate) type PrMonitorCatchUp = Arc<Mutex<HashMap<PrMonitorId, time::OffsetDateTime>>>;

/// A monitor's last `changed` wake that went into its owner's queue instead
/// of starting a turn — the one entry a newer wake for the same monitor may
/// replace ([`Services::replace_queued_pr_monitor_wake`]).
///
/// The emit baseline advances when a wake is QUEUED, not when the agent
/// reads it, so the next wake's own change list only covers what moved
/// after the queued one. Replacing the queued wake with it would lose the
/// queued wake's changes; the replacement is instead rendered against
/// `reported_baseline` — the baseline the queued wake was diffed from, i.e.
/// the PR state the agent last actually read about.
///
/// Anything else that resets the baseline (re-registration, adoption, a
/// qualified refresh, cancellation) forgets the record
/// ([`Services::forget_queued_pr_monitor_wake`]): the agent has just read the
/// PR state, so the queued wake is no longer the last report it saw. A wake
/// that started a turn directly is delivered and records nothing.
///
/// In memory only, shared across [`Services`] clones. After a restart the
/// rehydrated queue entry has no record, so a newer wake queues behind it
/// (both delivered, the pre-fix behavior) rather than guessing its baseline.
#[derive(Debug, Clone)]
pub(crate) struct QueuedPrMonitorWake {
    agent_id: AgentId,
    message_id: String,
    /// The emit baseline the queued wake was rendered against.
    reported_baseline: Option<String>,
}

/// See [`QueuedPrMonitorWake`].
pub(crate) type PrMonitorQueuedWakes = Arc<Mutex<HashMap<PrMonitorId, QueuedPrMonitorWake>>>;

/// What [`Services::replace_queued_pr_monitor_wake`] did with the
/// monitor's queued `changed` wake.
enum QueuedWakeReplacement {
    /// Nothing replaced: deliver the wake as rendered, keeping both.
    None,
    /// The queued entry was swapped, in one queue step, for this wake at
    /// the back of the queue as entry `message_id`, which reports from
    /// `reported_baseline`.
    Requeued {
        message_id: String,
        reported_baseline: Option<String>,
    },
    /// The final wake was written into the queued entry's place.
    InPlace,
}

/// Which wake a monitor transition renders; both report the coalesced
/// `diff(baseline, snapshot)` and so can be re-rendered from an older
/// baseline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CoalescibleWake {
    /// `reason: "changed"` — the consolidated change wake.
    Changed,
    /// `reason: "completed"` — the merged/closed final wake. It may replace
    /// a queued `changed` wake but is itself never replaced or dropped.
    Completed,
}

impl CoalescibleWake {
    const fn reason(self) -> &'static str {
        match self {
            CoalescibleWake::Changed => "changed",
            CoalescibleWake::Completed => "completed",
        }
    }

    fn render(self, m: &PrMonitor, changes: &[String], snapshot: &PrMonitorSnapshot) -> String {
        match self {
            CoalescibleWake::Changed => render_change_wake(m, changes, snapshot),
            CoalescibleWake::Completed => render_terminal_wake(m, changes, snapshot),
        }
    }
}

/// The diffable state of one monitored PR: the merge-requirements checklist
/// plus the identity/comment-count fields the checklist itself does not
/// carry. Persisted (JSON) as the monitor's baseline.
// The bool fields are independent serde-defaulted persistence markers;
// grouping them would change the persisted JSON shape.
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PrMonitorSnapshot {
    pub title: String,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_sha: Option<String>,
    /// The PR's head branch name, so the agent snapshot can compare a local
    /// checkout of that branch to `head_sha` (its unpushed-commit hint).
    /// Never diffed and omitted from the public projection; absent on
    /// snapshots persisted before the field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_ref: Option<String>,
    pub conversation_count: i64,
    pub review_comment_count: i64,
    pub requirements: MergeRequirements,
    /// Whether this snapshot's `mergeQueueEjection` field reflects an actual
    /// merge-requirements probe answer (directly, or inherited through the
    /// degraded-probe hold in [`SharedPrSnapshot::materialize`]).
    /// Serde-defaulted so a baseline persisted before ejection tracking
    /// existed reads as UNTRACKED: any event the first tracked poll sees is
    /// history relative to such a baseline, not news, and the poll adopts it
    /// silently instead of emitting a false post-upgrade wake.
    #[serde(default)]
    pub ejection_tracked: bool,
    /// Whether this snapshot reports skipped checks as `skipped`. Baselines
    /// persisted before skipped checks were told apart read `false`: their
    /// skipped checks were encoded as `passed`, so the first tracked poll
    /// re-encodes them silently instead of reporting `passed → skipped`.
    #[serde(default)]
    pub skipped_tracked: bool,
    /// No authoritative checks have been observed for this head yet. Internal
    /// persisted bookkeeping only; old snapshots retain their known baseline.
    #[serde(default)]
    pub checks_unobserved: bool,
    /// Only the first unreadable registration may adopt checks silently.
    /// An unreadable head change after monitoring began must still report
    /// failures/completion when that head's checks become observable.
    #[serde(default)]
    pub checks_seed_pending: bool,
    /// Retained legacy statuses, or a frozen copy of the possible legacy checks
    /// from an older snapshot. Never absorbs later REST outcomes. Empty on a
    /// new head; absent only before upgrading old provenance. Internal JSON only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_checks: Option<Vec<pr_ops::MergeRequirementCheck>>,
    /// Names whose required flags are known, independently of new REST names
    /// with unknown flags. Older snapshots fall back to `required_known`.
    /// Internal persisted evidence only, omitted from public projections.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_check_names: Option<BTreeSet<String>>,
    /// When the forge read that produced this snapshot SUCCEEDED (RFC 3339).
    /// The freshness anchor for superseding the snapshot with a workspace
    /// copy ([`superseded_by_terminal_copy`]): the row's `last_polled_at`
    /// also advances on failed polls, which do not re-observe the PR.
    /// Absent on snapshots persisted before the field existed (unknown
    /// freshness: such a snapshot never holds a terminal copy off); never
    /// participates in the change diff.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<String>,
    /// The forge's own `updatedAt` for the PR (RFC 3339) as of the read that
    /// produced this snapshot. The workspace PR pool reports it as a
    /// monitor-derived entry's `updatedAt`, so same-state recency ordering
    /// compares PR activity rather than monitor bookkeeping
    /// ([`pr_monitor_pr_info`]). Absent on snapshots persisted before the
    /// field existed. Internal persisted evidence only: never part of the
    /// change diff (a bare `updatedAt` bump is not news) and omitted from
    /// the public `lastSnapshot` projection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pr_updated_at: Option<String>,
    /// The head whose never-started-CI wake was already DELIVERED: stamped
    /// on the snapshot that becomes the emit baseline and carried forward on
    /// the same head, so a degraded read that clears the flag (and an
    /// unrelated wake that moves the baseline meanwhile) never re-arms a
    /// second stall wake for that head. Internal persisted bookkeeping only;
    /// never part of the public projection or the change diff on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checks_not_started_delivered: Option<String>,
    /// `requirements.approvals.latestReviews` was carried forward from the
    /// previous snapshot because this read's review fetch degraded. The
    /// carried list keeps the emit anchor able to report a review submitted
    /// meanwhile, but it is not an observation: the rendered checklist omits
    /// it. Internal persisted bookkeeping only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub latest_reviews_carried: bool,
    /// The last known `requirements.branchUpdateRequired`, carried while
    /// reads report it unknown (GitHub recomputing after the base moves).
    /// The diff compares last known values, so an unknown blip that settles
    /// back is silent, even after an unrelated wake moved the emit baseline
    /// onto the unknown read (intent-hq/intent#8843). Internal persisted
    /// bookkeeping only; the checklist still renders the read as unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_update_required_last_known: Option<bool>,
    /// The last known `requirements.threads.unresolved`, carried while the
    /// thread read is unavailable; the same role as
    /// `branch_update_required_last_known`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unresolved_threads_last_known: Option<i64>,
    /// The last known `requirements.mergeable`, carried while GitHub
    /// recomputes mergeability; the same role as
    /// `branch_update_required_last_known`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mergeable_last_known: Option<bool>,
    /// The last known `requirements.mergeStateStatus` other than `UNKNOWN`,
    /// carried while GitHub recomputes; the same role as
    /// `branch_update_required_last_known`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_state_status_last_known: Option<String>,
    /// Conflicts were last known while GitHub recomputes mergeability (the
    /// recomputation resets `requirements.hasConflicts`); the same role as
    /// `branch_update_required_last_known`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_conflicts_last_known: bool,
    /// The last known `requirements.mergeBlockedReason` while GitHub
    /// recomputes mergeability (the recomputation resets it); the same role
    /// as `has_conflicts_last_known`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_blocked_reason_last_known: Option<String>,
    /// Every other open PR into the same base that edits this PR's files
    /// ([`crate::pr_overlap`]), carried while the listing is unreadable.
    /// The diff reports PRs that newly appear here. Absent until first
    /// known (snapshots persisted before the field existed included).
    /// Internal persisted evidence only; `ws.pr.snapshot` reads its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlapping_prs: Option<Vec<crate::pr_overlap::OverlapMark>>,
}

/// `baseline` (a serialized snapshot) with the last known values of `m`'s
/// emit baseline carried over the facts it reads unknown. Like the poll, a
/// row whose emit baseline does not parse falls back to its last snapshot.
/// Nothing to carry from, or an unparseable `baseline`, leaves it as it is.
fn carry_last_delivered(baseline: String, m: &PrMonitor) -> String {
    let parse = |s: &Option<String>| {
        s.as_deref()
            .and_then(|s| serde_json::from_str::<PrMonitorSnapshot>(s).ok())
    };
    let Some(previous) = parse(&m.baseline_snapshot).or_else(|| parse(&m.last_snapshot)) else {
        return baseline;
    };
    let Ok(mut snapshot) = serde_json::from_str::<PrMonitorSnapshot>(&baseline) else {
        return baseline;
    };
    snapshot.carry_last_known(Some(&previous));
    serde_json::to_string(&snapshot).unwrap_or(baseline)
}

/// A merge state that carries a verdict: GitHub reports `UNKNOWN` (or
/// nothing) while it recomputes.
pub(crate) fn known_merge_state(status: Option<&str>) -> Option<&str> {
    status.filter(|s| *s != "UNKNOWN")
}

impl PrMonitorSnapshot {
    /// Carry the last known value of each fact this read reports unknown
    /// from `previous`, so the diff compares last known values.
    pub(crate) fn carry_last_known(&mut self, previous: Option<&PrMonitorSnapshot>) {
        let r = &self.requirements;
        let unknown_update = r.branch_update_required.is_none();
        let unknown_threads = r.threads.unresolved.is_none();
        let unknown_mergeable = r.mergeable.is_none();
        let unknown_merge_state = known_merge_state(r.merge_state_status.as_deref()).is_none();
        let recomputing = self.merge_recomputing();
        self.branch_update_required_last_known = previous
            .filter(|_| unknown_update)
            .and_then(Self::branch_update_required_known);
        self.unresolved_threads_last_known = previous
            .filter(|_| unknown_threads)
            .and_then(Self::unresolved_threads_known);
        self.mergeable_last_known = previous
            .filter(|_| unknown_mergeable)
            .and_then(Self::mergeable_known);
        self.merge_state_status_last_known = previous
            .filter(|_| unknown_merge_state)
            .and_then(Self::merge_state_status_known)
            .map(str::to_string);
        self.has_conflicts_last_known =
            recomputing && previous.is_some_and(Self::has_conflicts_known);
        self.merge_blocked_reason_last_known = previous
            .filter(|_| recomputing)
            .and_then(Self::merge_blocked_reason_known)
            .map(str::to_string);
    }

    /// GitHub is still recomputing mergeability: `mergeable` or the merge
    /// state reads unknown, and the derived conflict / blocked signals are
    /// reset rather than observed.
    pub(crate) fn merge_recomputing(&self) -> bool {
        self.requirements.mergeable.is_none()
            || known_merge_state(self.requirements.merge_state_status.as_deref()).is_none()
    }

    /// Whether the PR has conflicts, keeping the last known verdict while
    /// GitHub recomputes (the read reports none then).
    pub(crate) fn has_conflicts_known(&self) -> bool {
        self.requirements.has_conflicts
            || (self.has_conflicts_last_known && self.merge_recomputing())
    }

    /// The merge-blocked reason, keeping the last known one while GitHub
    /// recomputes (the read reports none then).
    pub(crate) fn merge_blocked_reason_known(&self) -> Option<&str> {
        self.requirements.merge_blocked_reason.as_deref().or(self
            .merge_blocked_reason_last_known
            .as_deref()
            .filter(|_| self.merge_recomputing()))
    }

    /// The forge's tri-state mergeability, or the last known one while
    /// GitHub recomputes it.
    pub(crate) fn mergeable_known(&self) -> Option<bool> {
        self.requirements.mergeable.or(self.mergeable_last_known)
    }

    /// The merge state, or the last known one while GitHub recomputes it.
    pub(crate) fn merge_state_status_known(&self) -> Option<&str> {
        known_merge_state(self.requirements.merge_state_status.as_deref())
            .or(self.merge_state_status_last_known.as_deref())
    }

    /// The forge's branch-update verdict, or the last known one while the
    /// current read reports it unknown.
    pub(crate) fn branch_update_required_known(&self) -> Option<bool> {
        self.requirements
            .branch_update_required
            .or(self.branch_update_required_last_known)
    }

    /// The unresolved thread count, or the last known one while the current
    /// read cannot see threads.
    pub(crate) fn unresolved_threads_known(&self) -> Option<i64> {
        self.requirements
            .threads
            .unresolved
            .or(self.unresolved_threads_last_known)
    }

    /// The link of `check` when this snapshot knows it came from a check run,
    /// the only re-run evidence (intent-hq/intent#9852). A legacy status's
    /// link (by `status_checks`) never is, even when it looks like a
    /// check-run link, and neither is a link of unknown provenance (a
    /// snapshot persisted before `status_checks` existed).
    pub(crate) fn check_run_link<'a>(
        &'a self,
        check: &'a pr_ops::MergeRequirementCheck,
    ) -> Option<&'a str> {
        let url = check.url.as_deref()?;
        let statuses = self.status_checks.as_ref()?;
        (!statuses
            .iter()
            .any(|s| s.name == check.name && s.url.as_deref() == Some(url)))
        .then_some(url)
    }

    pub(crate) fn known_required_checks(&self) -> BTreeSet<String> {
        self.required_check_names.clone().unwrap_or_else(|| {
            self.requirements
                .checks
                .items
                .iter()
                .filter(|_| self.requirements.checks.required_known)
                .map(|c| c.name.clone())
                .collect()
        })
    }

    /// Whether the PR reached a terminal lifecycle (merged or closed) — the
    /// monitor's automatic-stop condition.
    fn is_terminal(&self) -> bool {
        matches!(self.requirements.state.as_str(), "merged" | "closed")
    }
}

/// One PR's freshly fetched state, shared by every monitor watching that
/// `(repo, pr)` within a single sweep. `conversation_count` is `None` when
/// the comment read degraded, so each monitor substitutes ITS OWN previous
/// count at materialization time rather than fabricating a "comments
/// removed" change from a sibling monitor's baseline.
#[derive(Debug, Clone)]
pub struct SharedPrSnapshot {
    ancestry_identity: Option<intent_sourcecontrol::PrAncestryIdentity>,
    pub(crate) title: String,
    pub(crate) url: String,
    pub(crate) head_sha: Option<String>,
    /// The PR's head branch; materialized into [`PrMonitorSnapshot::head_ref`].
    pub(crate) head_ref: Option<String>,
    /// The PR's base branch, which the overlapping-PR read compares against.
    pub(crate) base_ref: Option<String>,
    /// The forge's `updatedAt` for the PR (`None` when the forge reported
    /// none); materialized into [`PrMonitorSnapshot::pr_updated_at`].
    pub(crate) pr_updated_at: Option<String>,
    pub(crate) conversation_count: Option<i64>,
    pub(crate) review_comment_count: i64,
    pub(crate) requirements: MergeRequirements,
    /// Whether the merge-requirements probe answered this poll. The probe is
    /// the only source of `mergeQueueEjection`, so `false` means that field
    /// is "unknown", not "no ejection" (see [`Self::materialize`]).
    ejection_known: bool,
    /// Whether EVERY checklist sub-read answered
    /// ([`pr_ops::MergeRequirementsRead::complete`]): a degraded review,
    /// review-decision, check-run or review-thread read leaves a default in
    /// the checklist that the forge may answer on the next read.
    requirements_complete: bool,
    check_runs_known: bool,
    status_checks: Option<Vec<pr_ops::MergeRequirementCheck>>,
    /// The host's merge-queue state as reported by this read
    /// ([`pr_ops::MergeRequirementsRead::merge_queue_reported`]) — what
    /// `github.pulls.get` carries as `isInMergeQueue` (`None` → key absent).
    pub(crate) merge_queue_reported: Option<bool>,
    /// The read's inputs to the never-started-CI flag, re-derived against
    /// the clock every time the snapshot is materialized or served
    /// ([`Self::requirements_at`]).
    pub(crate) checks_start: pr_ops::ChecksStartEvidence,
}

impl SharedPrSnapshot {
    /// Materialize a per-monitor snapshot: a degraded conversation-comment
    /// read keeps the monitor's previous count rather than fabricating a
    /// "comments removed" change, and a degraded merge-requirements probe
    /// keeps the monitor's previously observed merge-queue ejection event
    /// rather than silently dropping it from the pending set (the event is
    /// monotonic — always reaches the wake — per intent-hq/monorepo#3479).
    pub(crate) fn materialize(&self, previous: Option<&PrMonitorSnapshot>) -> PrMonitorSnapshot {
        self.materialize_at(previous, time::OffsetDateTime::now_utc())
    }

    /// The checklist as served at `now` (`ws.pr.snapshot`): the cached
    /// requirements with the never-started-CI flag derived against the
    /// clock, so a cached read still crosses the threshold.
    pub(crate) fn requirements_at(&self, now: time::OffsetDateTime) -> MergeRequirements {
        let mut requirements = self.requirements.clone();
        requirements.checks_not_started = pr_ops::checks_not_started(
            &requirements,
            self.check_runs_known,
            &self.checks_start,
            now,
        );
        requirements
    }

    /// [`Self::materialize`] against an explicit clock.
    pub(crate) fn materialize_at(
        &self,
        previous: Option<&PrMonitorSnapshot>,
        now: time::OffsetDateTime,
    ) -> PrMonitorSnapshot {
        let mut requirements = self.requirements.clone();
        let mut checks_unobserved = !self.check_runs_known;
        let same_head = previous.filter(|p| {
            self.head_sha.as_ref().is_some_and(|h| !h.is_empty()) && self.head_sha == p.head_sha
        });
        let status_checks = self.status_checks.clone().unwrap_or_else(|| {
            same_head.map_or_else(Vec::new, |p| {
                p.status_checks
                    .clone()
                    .unwrap_or_else(|| p.requirements.checks.items.clone())
            })
        });
        let required_check_names = if self.requirements.checks.required_known {
            self.requirements
                .checks
                .items
                .iter()
                .map(|c| c.name.clone())
                .collect()
        } else {
            same_head
                .map(PrMonitorSnapshot::known_required_checks)
                .unwrap_or_default()
        };
        if checks_unobserved {
            if let Some(prev) = same_head {
                requirements.checks.clone_from(&prev.requirements.checks);
                checks_unobserved = prev.checks_unobserved;
            }
        } else if self.status_checks.is_none() {
            if let Some(prev) = same_head.filter(|p| !p.checks_unobserved) {
                requirements.checks.retain_status_evidence(
                    &prev.requirements.checks,
                    &status_checks,
                    &required_check_names,
                );
            }
        }
        let checks_seed_pending = checks_unobserved
            && (previous.is_none() || same_head.is_some_and(|p| p.checks_seed_pending));
        let required_check_names = Some(
            requirements
                .checks
                .items
                .iter()
                .filter(|c| required_check_names.contains(&c.name))
                .map(|c| c.name.clone())
                .collect(),
        );
        let ejection_tracked = if self.ejection_known {
            true
        } else {
            if requirements.merge_queue_ejection.is_none() {
                // Never resurrect a held event that records a merge (a
                // baseline persisted before merged removals were filtered,
                // or a PR that has since merged).
                requirements.merge_queue_ejection = previous
                    .and_then(|p| p.requirements.merge_queue_ejection.clone())
                    .filter(|e| !e.records_merge(&requirements.state));
            }
            // The hold carries the observation forward, so tracked-ness
            // carries with it; an untracked previous stays untracked until
            // a probe actually answers.
            previous.is_some_and(|p| p.ejection_tracked)
        };
        // A degraded review read keeps the previously observed per-reviewer
        // reviews (re-anchored to this read's head) rather than dropping
        // them: an emit baseline without them would let the next answered
        // read adopt a review submitted in between silently.
        let latest_reviews_carried = requirements.approvals.latest_reviews.is_none();
        if latest_reviews_carried {
            requirements.approvals.latest_reviews = previous
                .and_then(|p| p.requirements.approvals.latest_reviews.clone())
                .map(|mut reviews| {
                    for r in &mut reviews {
                        r.reanchor(self.head_sha.as_deref());
                    }
                    reviews
                });
        }
        let latest_reviews_carried =
            latest_reviews_carried && requirements.approvals.latest_reviews.is_some();
        // Only THIS read's own answered check runs count as observed — a
        // carried-forward empty list may be stale (CI may have started since)
        // — and only a head an earlier poll already saw may flag: the head's
        // commit time can predate its push, so the first sighting of a head
        // must not read "never started" before the forge registered its runs.
        // Derived against `now` so a cached read still crosses the threshold.
        requirements.checks_not_started = if same_head.is_some() {
            pr_ops::checks_not_started(
                &requirements,
                self.check_runs_known && !checks_unobserved,
                &self.checks_start,
                now,
            )
        } else {
            None
        };
        let mut snapshot = PrMonitorSnapshot {
            title: self.title.clone(),
            url: self.url.clone(),
            head_sha: self.head_sha.clone(),
            head_ref: self.head_ref.clone(),
            conversation_count: self
                .conversation_count
                .unwrap_or_else(|| previous.map_or(0, |p| p.conversation_count)),
            review_comment_count: self.review_comment_count,
            requirements,
            ejection_tracked,
            skipped_tracked: true,
            checks_unobserved,
            checks_seed_pending,
            status_checks: Some(status_checks),
            required_check_names,
            observed_at: None,
            pr_updated_at: self
                .pr_updated_at
                .clone()
                .or_else(|| previous.and_then(|p| p.pr_updated_at.clone())),
            latest_reviews_carried,
            checks_not_started_delivered: same_head
                .and_then(|p| p.checks_not_started_delivered.clone()),
            branch_update_required_last_known: None,
            unresolved_threads_last_known: None,
            mergeable_last_known: None,
            merge_state_status_last_known: None,
            has_conflicts_last_known: false,
            merge_blocked_reason_last_known: None,
            overlapping_prs: previous.and_then(|p| p.overlapping_prs.clone()),
        };
        // An unknown read keeps the last known value for the diff.
        snapshot.carry_last_known(previous);
        snapshot
    }
}

impl SharedPrSnapshot {
    /// Whether this read could feed the never-started-CI flag: zero checks
    /// on a base branch that requires them. Check runs do not bump the PR's
    /// `updatedAt`, so reusing such an entry could let a cached empty list
    /// override CI that has since started — every poll re-reads instead.
    fn awaits_first_check(&self) -> bool {
        self.checks_start.checks_required && self.requirements.checks.total == 0
    }

    /// Whether every read behind this snapshot answered — the precondition
    /// for a later poll to REUSE it instead of re-fetching: a degraded
    /// comment count, merge-requirements probe or any other checklist
    /// sub-read (reviews, review decision, check runs, review threads) must
    /// be retried on the next poll, not carried forward for as long as the
    /// PR stays quiet.
    fn is_complete(&self) -> bool {
        self.conversation_count.is_some() && self.ejection_known && self.requirements_complete
    }
}

/// The fields of the load-bearing `get_pr` read that move whenever the PR
/// changes in a way the monitor reports on: `updatedAt` (bumped by the forge
/// on every review, comment, thread, label, title, or push), the head SHA,
/// the lifecycle/draft flags and the forge's mergeability verdict. A poll
/// whose fingerprint equals the previous FULL fetch's reuses that fetch's
/// sub-reads ([`PrReadPolicy::Poll`]).
#[derive(Debug, Clone, PartialEq, Eq)]
struct PrFingerprint {
    updated_at: String,
    head_sha: Option<String>,
    target_branch: String,
    ancestry_identity: Option<intent_sourcecontrol::PrAncestryIdentity>,
    state: PrState,
    draft: bool,
    mergeable: Option<bool>,
    mergeable_state: Option<String>,
}

impl PrFingerprint {
    fn of(
        pr: &PullRequest,
        ancestry_identity: Option<&intent_sourcecontrol::PrAncestryIdentity>,
    ) -> Self {
        Self {
            updated_at: pr.updated_at.clone(),
            head_sha: pr.head_sha.clone(),
            target_branch: pr.target_branch.clone(),
            ancestry_identity: ancestry_identity.cloned(),
            state: pr.state,
            draft: pr.draft,
            mergeable: pr.mergeable,
            mergeable_state: pr.mergeable_state.clone(),
        }
    }

    /// Whether this fingerprint can stand in for the sub-reads at all. The
    /// head SHA, lifecycle flags and mergeability verdict do not move on a
    /// comment, review or thread — only `updatedAt` does — so a forge that
    /// does not report `updatedAt` leaves the fingerprint blind to exactly
    /// the movement the monitor reports on, and no poll may be cheap for it.
    fn detects_changes(&self) -> bool {
        !self.updated_at.is_empty()
    }
}

/// Consecutive fingerprint-unchanged polls that may reuse one full fetch
/// before the next poll re-fetches everything regardless. Check runs and
/// merge-queue events do not bump the PR's `updatedAt` on GitHub, so the
/// bound is what keeps those signals from going stale on a quiet PR.
pub(crate) const PR_MONITOR_MAX_CHEAP_POLLS: u32 = 5;

/// Age past which a full fetch is never reused, whatever the poll count —
/// so a long rate-limit pause or a stretched effective interval cannot
/// combine with the poll-count bound into an arbitrarily old checklist.
pub(crate) const PR_MONITOR_MAX_CHEAP_AGE: Duration = Duration::from_secs(15 * 60);

/// Retention of a cache entry no active monitor keeps alive: it is dropped
/// by the retention pass ([`retain_pr_cache`]) once its full fetch is this
/// old. Entries under an active monitor live as long as the monitor.
pub(crate) const PR_CACHE_MAX_IDLE: Duration = Duration::from_secs(10 * 60);

/// Hard bound on the UNMONITORED entries the cache holds, enforced by the
/// retention pass on every write ([`retain_pr_cache`]): past it the
/// unmonitored entries with the oldest full fetch are evicted down to the
/// cap. Monitored entries never count against it.
pub(crate) const PR_CACHE_MAX_ENTRIES: usize = 256;

/// How a PR read may use the shared cache ([`Services::read_pr`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrReadPolicy {
    /// Return the cached entry when a forge read confirmed it current less
    /// than `max_age` ago — no forge call; otherwise fetch fully (the folded
    /// observation, else the per-signal reads), store the result and return
    /// it. The on-demand readers' policy (`github.pulls.get`,
    /// `ws.pr.snapshot`) with `max_age` = `prCache.maxAgeSeconds`.
    Serve { max_age: Duration },
    /// Always read the PR record (the change detector: the folded
    /// observation, else `get_pr`); reuse the cached sub-reads while the
    /// fingerprint is unchanged (bounded by [`PR_MONITOR_MAX_CHEAP_POLLS`]
    /// and [`PR_MONITOR_MAX_CHEAP_AGE`]), else issue them; store the
    /// result unless an on-demand read superseded it meanwhile. The sweep's
    /// policy.
    Poll,
}

impl PrReadPolicy {
    /// A full fetch whatever the cache holds, stored for later reads — the
    /// registration, re-registration, adoption and check-now paths.
    pub const REFRESH: Self = Self::Serve {
        max_age: Duration::ZERO,
    };
}

/// One PR's last full read, remembered between reads.
#[derive(Debug, Clone)]
pub struct PrCacheEntry {
    authorization: Option<intent_sourcecontrol::cache_scope::CacheScope>,
    /// Start of the request that observed `pr`, before any checklist sub-reads.
    /// Comparable with discovery reads even when a full fetch finishes late.
    record_started_at: Instant,
    /// The PR record as of the newest read that confirmed this entry: the
    /// full fetch, or a later cheap poll whose record carried the same
    /// fingerprint.
    pub pr: PullRequest,
    /// The shared snapshot composed by the full fetch (materialize per
    /// monitor with [`SharedPrSnapshot::materialize`]).
    pub snapshot: SharedPrSnapshot,
    /// When the full fetch behind `snapshot` was issued — the cheap-poll age
    /// bound and the retention pass's order key.
    pub fetched_at: Instant,
    /// When a forge read last confirmed the entry current: `fetched_at`,
    /// or the newest cheap poll since — the freshness anchor
    /// [`PrReadPolicy::Serve`] ages against, so a PR under an active monitor
    /// is served from the monitor's last poll whether that poll was full
    /// or cheap.
    pub refreshed_at: Instant,
    fingerprint: PrFingerprint,
    /// Polls that reused `snapshot` since `fetched_at`.
    cheap_polls: u32,
}

impl PrCacheEntry {
    fn new(pr: PullRequest, snapshot: SharedPrSnapshot, now: Instant) -> Self {
        Self {
            authorization: None,
            record_started_at: now,
            fingerprint: PrFingerprint::of(&pr, snapshot.ancestry_identity.as_ref()),
            pr,
            snapshot,
            fetched_at: now,
            refreshed_at: now,
            cheap_polls: 0,
        }
    }

    /// Whether a poll that just read `fingerprint` at `now` may reuse this
    /// entry's sub-fetches: a fingerprint that can detect changes at all
    /// ([`PrFingerprint::detects_changes`]) and is unchanged, a complete
    /// snapshot, and both the poll-count and age bounds still open.
    fn reusable(&self, fingerprint: &PrFingerprint, now: Instant) -> bool {
        fingerprint.detects_changes()
            && self.fingerprint == *fingerprint
            && self.snapshot.is_complete()
            && self.cheap_polls < PR_MONITOR_MAX_CHEAP_POLLS
            && now.saturating_duration_since(self.fetched_at) < PR_MONITOR_MAX_CHEAP_AGE
            && !self.snapshot.awaits_first_check()
    }
}

/// One PR's slot in the cache: the last full read (if any is held) plus a
/// generation bumped by every on-demand full read of the PR (a `Serve`
/// miss, registration, re-registration, check-now). A sweep poll records
/// the generation before its `get_pr` and only stores its result if the
/// generation is unchanged when it finishes, so an on-demand read that
/// completed mid-sweep — and stored a NEWER snapshot — can never be
/// shadowed by the sweep's older result on later reads.
#[derive(Debug, Clone, Default)]
pub(crate) struct LegacyPrCacheSlot {
    generation: u64,
    entry: Option<PrCacheEntry>,
}

/// The shared PR cache: legacy GitHub reads use the in-sweep [`PrKey`];
/// qualified reads include admitted authority, connection and full target.
/// The representations share retention bounds but never share an entry.
/// Written by the sweep's polls and by
/// every on-demand read alike, so a monitor poll refreshes what the next
/// on-demand read serves and an on-demand read on an unmonitored PR seeds
/// the next one. Every write ends with the retention pass
/// ([`retain_pr_cache`]), which the sweep also runs at the top of each tick
/// to drop the entries of monitors that have since gone. In-memory only — a
/// daemon restart starts cold. Shared across [`Services`] clones.
pub(crate) type PrCacheSlot = CacheSlot<LegacyPrCacheSlot, intent_sourcecontrol::ReviewObservation>;
pub(crate) type PrCache = Arc<Mutex<HashMap<CacheKey<PrKey>, PrCacheSlot>>>;

/// Background discovery may borrow only a recent record observed in the same
/// authorization context; it never replaces the full snapshot with list fields.
pub(crate) fn cached_record_for_discovery(
    cache: &PrCache,
    repo: &RepoRef,
    number: u64,
    authorization: &intent_sourcecontrol::cache_scope::CacheScope,
    max_age: Duration,
) -> Option<(PullRequest, Instant)> {
    let entry = cached_pr_within(cache, &pr_key_for(repo, number.cast_signed()), max_age)?;
    (authorization.is_current()
        && entry.authorization.as_ref() == Some(authorization)
        && entry.record_started_at.elapsed() < max_age)
        .then_some((entry.pr, entry.record_started_at))
}

/// Store an on-demand full read and bump the slot's generation, so a sweep
/// poll already in flight for the PR does not overwrite it with its
/// (possibly older) result. `monitored` is the set of PRs under an active
/// monitor, for the write's retention pass ([`retain_pr_cache`]).
fn store_on_demand(
    cache: &PrCache,
    key: PrKey,
    pr: PullRequest,
    snapshot: SharedPrSnapshot,
    monitored: &HashSet<PrKey>,
    authorization: Option<intent_sourcecontrol::cache_scope::CacheScope>,
    record_started_at: Instant,
) -> PrCacheEntry {
    let now = Instant::now();
    let mut entry = PrCacheEntry::new(pr, snapshot, now);
    entry.authorization = authorization;
    entry.record_started_at = record_started_at;
    let mut cache = cache.lock().unwrap();
    let slot = cache
        .entry(CacheKey::Legacy(key))
        .or_default()
        .legacy_mut()
        .expect("legacy key");
    slot.generation += 1;
    slot.entry = Some(entry.clone());
    retain_pr_cache(&mut cache, monitored, now);
    entry
}

/// The retention pass, run under the cache lock after EVERY write (a
/// `Serve` miss, a registration / check-now refresh, a sweep poll) and at
/// the top of each sweep: slots under an active monitor (`monitored`) are
/// exempt from both rules and kept; any other slot is dropped once its full
/// read is [`PR_CACHE_MAX_IDLE`] old (or it holds none), and the
/// unmonitored slots left are then bounded by [`PR_CACHE_MAX_ENTRIES`],
/// evicting the oldest `fetched_at` first. Running on the write path — not
/// only in the sweep — is what makes the cap a hard bound: on-demand reads
/// keep landing while the sweep is skipped by the forge rate-limit pause.
fn retain_pr_cache(
    cache: &mut qualified_cache::CacheMap<
        PrKey,
        LegacyPrCacheSlot,
        intent_sourcecontrol::ReviewObservation,
    >,
    monitored: &HashSet<PrKey>,
    now: Instant,
) {
    qualified_cache::retain(
        cache,
        |slot| slot.entry.as_ref().map(|e| e.fetched_at),
        |key| monitored.contains(key),
        (PR_CACHE_MAX_IDLE, PR_CACHE_MAX_ENTRIES),
        now,
    );
}

/// The sweep's retention pass: [`retain_pr_cache`] against the active
/// monitors, so the entries of monitors cancelled or completed since the
/// last write stop being exempt.
fn prune_pr_cache(cache: &PrCache, monitored: &HashSet<PrKey>) {
    retain_pr_cache(&mut cache.lock().unwrap(), monitored, Instant::now());
}

#[cfg(test)]
fn backdate_pr_cache(cache: &PrCache, by: Duration) {
    for slot in cache.lock().unwrap().values_mut() {
        if let Some(entry) = slot.legacy_mut().and_then(|s| s.entry.as_mut()) {
            entry.fetched_at = entry.fetched_at.checked_sub(by).unwrap_or(entry.fetched_at);
            entry.refreshed_at = entry
                .refreshed_at
                .checked_sub(by)
                .unwrap_or(entry.refreshed_at);
        }
    }
}

#[cfg(test)]
fn pr_cache_len(cache: &PrCache) -> usize {
    cache
        .lock()
        .unwrap()
        .values()
        .filter(|slot| slot.legacy().is_some_and(|s| s.entry.is_some()))
        .count()
}

/// The "no active monitor" set for cache-level tests of [`read_pr_via`].
#[cfg(test)]
static NONE: std::sync::LazyLock<HashSet<PrKey>> = std::sync::LazyLock::new(HashSet::new);

/// Fetch the current state of one PR in full: the PR record plus the shared
/// snapshot — the merge-requirements checklist (which already degrades
/// per-signal) and the conversation-comment count (`None` when that read
/// fails). Quota exhaustion is the one non-degrading failure:
/// [`Error::RateLimited`] from ANY forge read — the load-bearing `get_pr`,
/// a checklist sub-read, or the comment count — propagates so the sweep
/// pauses the shared gate instead of persisting a degraded snapshot as a
/// successful poll.
///
/// Forge requests per fetch, measured with the stub forge (trait-level
/// reads; the GitHub HTTP count in parentheses where it differs):
///
/// | path | before | after |
/// |---|---|---|
/// | happy (host folds the read) | 6 — `get_pr`, `merge_requirements` (GraphQL + branch-rules REST = 2 HTTP), `list_reviews`, `review_decision`, `get_review_threads`, `list_comments` (7 HTTP) | up to 3 — `pr_observation` (1 GraphQL request), `branch_rules` (unless cached), `pr_ancestry` (one REST compare when live revisions are known and PR open) |
/// | host without a folded read | 6 (7 HTTP) | 6 (7 HTTP), unchanged |
/// | REST fallback (probe + threads down), host without a folded read | 8 | 8, unchanged |
/// | REST fallback, host with a folded read whose GraphQL is down | 8 | 9 — the failed `pr_observation` attempt, then the 8 |
/// | cached cheap poll (fingerprint unchanged) | 1 (`get_pr`) | 1 (`pr_observation`) |
async fn fetch_pr_full(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
) -> Result<(PullRequest, SharedPrSnapshot)> {
    if let Some(observation) = observe_pr(sc, repo_ref, number).await? {
        return shared_snapshot_from_observation(sc, repo_ref, number, observation).await;
    }
    intent_sourcecontrol::traffic::with_attempt(
        intent_sourcecontrol::traffic::Attempt::Fallback,
        async {
            // The load-bearing read: a PR the forge does not know is reported by
            // number and repo (the message `ws.pr.snapshot` documents), the rest
            // maps as every other forge error.
            let pr = sc.get_pr(repo_ref, number).await.map_err(|e| match e {
                intent_sourcecontrol::Error::NotFound(_) => Error::Internal(format!(
                    "PR #{number} not found in {}/{}",
                    repo_ref.owner, repo_ref.name
                )),
                other => pr_ops::map_sc_err(other),
            })?;
            let read =
                pr_ops::merge_requirements_for_pr_detailed(sc, repo_ref, number, &pr).await?;
            finish_shared_snapshot(sc, repo_ref, number, pr, read).await
        },
    )
    .await
}

/// The host's folded one-round-trip read
/// ([`SourceControl::pr_observation`]), or `None` when the host has none —
/// the per-signal reads are then issued instead. A failing folded read
/// (other than quota exhaustion, which propagates) also yields `None`: the
/// per-signal path's load-bearing `get_pr` then decides whether the forge
/// is reachable, so the observation never changes WHICH error a poll fails
/// with, only how many requests a successful one costs.
async fn observe_pr(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
) -> Result<Option<PrObservation>> {
    match sc.pr_observation(repo_ref, number).await {
        Ok(observation) => Ok(observation),
        Err(intent_sourcecontrol::Error::RateLimited(detail)) => Err(Error::RateLimited(detail)),
        Err(e) => {
            tracing::debug!(
                error = %e,
                pr_number = number,
                "pr monitor: folded PR observation failed, falling back to per-signal reads"
            );
            Ok(None)
        }
    }
}

/// The PR's head branch name, `None` when the forge reported none.
fn pr_head_ref(pr: &PullRequest) -> Option<String> {
    Some(pr.source_branch.clone()).filter(|branch| !branch.is_empty())
}

/// [`finish_shared_snapshot`] for a folded observation: the checklist is
/// composed from it (see [`pr_ops::merge_requirements_from_observation`])
/// and the conversation-comment count it carries needs no further read.
async fn shared_snapshot_from_observation(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
    observation: PrObservation,
) -> Result<(PullRequest, SharedPrSnapshot)> {
    let read =
        pr_ops::merge_requirements_from_observation(sc, repo_ref, number, &observation).await?;
    let snapshot = SharedPrSnapshot {
        ancestry_identity: observation.ancestry_identity.clone(),
        title: observation.pr.title.clone(),
        url: observation.pr.url.clone(),
        head_sha: observation.pr.head_sha.clone(),
        head_ref: pr_head_ref(&observation.pr),
        base_ref: Some(observation.pr.target_branch.clone()),
        pr_updated_at: forge_updated_at(&observation.pr),
        conversation_count: Some(observation.conversation_count),
        review_comment_count: read.review_comment_count,
        requirements: read.requirements,
        ejection_known: read.ejection_known,
        requirements_complete: read.complete,
        check_runs_known: read.check_runs_known,
        status_checks: read.status_checks,
        merge_queue_reported: read.merge_queue_reported,
        checks_start: read.checks_start,
    };
    Ok((observation.pr, snapshot))
}

/// Read one PR through the shared cache under `policy`
/// ([`PrReadPolicy`]); [`Services::read_pr`] with the source control
/// resolved by the caller (the sweep resolves it once per tick).
///
/// `Serve`: a cached entry confirmed within `max_age` is returned with no
/// forge call ([`cached_pr_within`]); otherwise the PR is fetched fully
/// ([`fetch_pr_full`]) and stored, bumping the slot's generation
/// ([`store_on_demand`]).
///
/// `Poll`: the PR record is always read (it is the change detector — the
/// folded observation where the host has one, else `get_pr`), but the
/// remaining reads — branch rules after a folded observation;
/// merge-requirements probe, reviews, review threads, conversation comments
/// after a `get_pr` — are skipped when the cache holds a reusable entry
/// with the same [`PrFingerprint`] (see [`PrCacheEntry::reusable`]); the
/// entry is then re-stamped as confirmed. A full fetch replaces the entry
/// unless an on-demand read stored a newer one meanwhile (see
/// [`PrCacheSlot`]); a failed one leaves it untouched (the next poll
/// decides again from a fresh read).
///
/// `monitored` — the PRs under an active monitor — feeds the retention pass
/// every store runs ([`retain_pr_cache`]).
pub(crate) async fn read_pr_via(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
    cache: &PrCache,
    policy: PrReadPolicy,
    monitored: &HashSet<PrKey>,
) -> Result<PrCacheEntry> {
    read_pr_via_with_fetched(sc, repo_ref, number, cache, policy, monitored)
        .await
        .map(|(entry, _)| entry)
}

/// [`read_pr_via`] also reporting whether the read reached the forge for
/// the PR record: `false` only for a `Serve` hit, decided by the branch that
/// returned the entry (never inferred from an earlier lookup), so a caller
/// with a side effect keyed on a real fetch sees the exact outcome even
/// when a concurrent reader filled the slot meanwhile. `Poll` always reads
/// the record and reports `true`.
pub(crate) async fn read_pr_via_with_fetched(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
    cache: &PrCache,
    policy: PrReadPolicy,
    monitored: &HashSet<PrKey>,
) -> Result<(PrCacheEntry, bool)> {
    let rules_max_age = match policy {
        PrReadPolicy::Poll => intent_sourcecontrol::branch_rules_cache::MAX_AGE,
        PrReadPolicy::Serve { max_age } => max_age,
    };
    intent_sourcecontrol::branch_rules_cache::with_freshness(rules_max_age, async {
        let authorization = sc.cache_scope();
        ensure_current_pr_authorization(authorization.as_ref())?;
        let key = pr_key_for(repo_ref, number.cast_signed());
        let max_age = match policy {
            PrReadPolicy::Poll => {
                let entry = poll_pr(sc, repo_ref, number, cache, key, monitored).await?;
                return Ok((entry, true));
            }
            PrReadPolicy::Serve { max_age } => max_age,
        };
        if let Some(entry) = cached_pr_within(cache, &key, max_age)
            .filter(|entry| entry.authorization == authorization)
        {
            intent_sourcecontrol::traffic::record_reuse(
                intent_sourcecontrol::traffic::Operation::PrDetail,
                intent_sourcecontrol::traffic::Reuse::CacheHit,
            );
            tracing::trace!(pr_number = number, "pr cache: serving the cached read");
            return Ok((entry, false));
        }
        let record_started_at = Instant::now();
        let (pr, snapshot) = fetch_pr_full(sc, repo_ref, number).await?;
        ensure_current_pr_authorization(authorization.as_ref())?;
        Ok((
            store_on_demand(
                cache,
                key,
                pr,
                snapshot,
                monitored,
                authorization,
                record_started_at,
            ),
            true,
        ))
    })
    .await
}

/// The cached entry for `key` when a forge read confirmed it current less
/// than `max_age` ago — what [`PrReadPolicy::Serve`] returns without a
/// forge call; `None` when the entry is absent or older.
fn cached_pr_within(cache: &PrCache, key: &PrKey, max_age: Duration) -> Option<PrCacheEntry> {
    let now = Instant::now();
    cache
        .lock()
        .unwrap()
        .get(&CacheKey::Legacy(key.clone()))
        .and_then(CacheSlot::legacy)
        .and_then(|slot| slot.entry.as_ref())
        .filter(|entry| now.saturating_duration_since(entry.refreshed_at) < max_age)
        .cloned()
}

fn ensure_current_pr_authorization(
    authorization: Option<&intent_sourcecontrol::cache_scope::CacheScope>,
) -> Result<()> {
    if authorization.is_some_and(|scope| !scope.is_current()) {
        return Err(Error::Internal(
            "PR authorization changed during read".into(),
        ));
    }
    Ok(())
}

/// [`read_pr_via`] under [`PrReadPolicy::Poll`].
async fn poll_pr(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
    cache: &PrCache,
    key: PrKey,
    monitored: &HashSet<PrKey>,
) -> Result<PrCacheEntry> {
    let authorization = sc.cache_scope();
    ensure_current_pr_authorization(authorization.as_ref())?;
    let record_started_at = Instant::now();
    let generation = cache
        .lock()
        .unwrap()
        .get(&CacheKey::Legacy(key.clone()))
        .and_then(CacheSlot::legacy)
        .map_or(0, |slot| slot.generation);
    let observation = observe_pr(sc, repo_ref, number).await?;
    let pr = match &observation {
        Some(observation) => observation.pr.clone(),
        None => intent_sourcecontrol::traffic::with_attempt(
            intent_sourcecontrol::traffic::Attempt::Fallback,
            sc.get_pr(repo_ref, number),
        )
        .await
        .map_err(pr_ops::map_sc_err)?,
    };
    ensure_current_pr_authorization(authorization.as_ref())?;
    let fingerprint = PrFingerprint::of(
        &pr,
        observation
            .as_ref()
            .and_then(|o| o.ancestry_identity.as_ref()),
    );
    let now = Instant::now();
    let reused = {
        let mut cache = cache.lock().unwrap();
        match cache
            .get_mut(&CacheKey::Legacy(key.clone()))
            .and_then(CacheSlot::legacy_mut)
            .and_then(|slot| slot.entry.as_mut())
        {
            Some(entry)
                if entry.authorization == authorization
                    && entry.record_started_at <= record_started_at
                    && entry.reusable(&fingerprint, now) =>
            {
                entry.cheap_polls += 1;
                entry.refreshed_at = now;
                entry.record_started_at = record_started_at;
                entry.authorization.clone_from(&authorization);
                entry.pr = pr.clone();
                // Queue movement need not change updatedAt or mergeability.
                // Keep the signal already returned by the folded observation
                // even when the remaining checklist reuses the full fetch —
                // the ejection too, or a re-queue before the next full fetch
                // would hide it as superseded (intent-hq/intent#7523).
                if let Some(observation) = &observation {
                    let queue = observation.signals.is_in_merge_queue;
                    entry.snapshot.merge_queue_reported = queue;
                    entry.snapshot.requirements.is_in_merge_queue = queue.filter(|&q| q);
                    entry.snapshot.requirements.merge_queue =
                        pr_ops::queued_merge_queue_entry(&observation.signals);
                    entry.snapshot.requirements.merge_queue_ejection = observation
                        .signals
                        .merge_queue_removal
                        .as_ref()
                        .and_then(|removal| {
                            pr_ops::MergeQueueEjection::from_removal(
                                removal,
                                &entry.snapshot.requirements.state,
                            )
                        });
                    // The observation answered, so its ejection is known.
                    entry.snapshot.ejection_known = true;
                }
                Some(entry.clone())
            }
            _ => None,
        }
    };
    if let Some(entry) = reused {
        intent_sourcecontrol::traffic::record_reuse(
            intent_sourcecontrol::traffic::Operation::PrDetail,
            intent_sourcecontrol::traffic::Reuse::DetailRefresh,
        );
        tracing::trace!(
            pr_number = number,
            "pr monitor: PR fingerprint unchanged; reusing previous full fetch"
        );
        return Ok(entry);
    }
    let (pr, snapshot) = match observation {
        Some(observation) => {
            shared_snapshot_from_observation(sc, repo_ref, number, observation).await?
        }
        None => {
            intent_sourcecontrol::traffic::with_attempt(
                intent_sourcecontrol::traffic::Attempt::Fallback,
                fetch_shared_snapshot_for(sc, repo_ref, number, pr),
            )
            .await?
        }
    };
    ensure_current_pr_authorization(authorization.as_ref())?;
    let mut entry = PrCacheEntry::new(pr, snapshot, now);
    entry.authorization = authorization;
    entry.record_started_at = record_started_at;
    let mut cache = cache.lock().unwrap();
    let slot = cache
        .entry(CacheKey::Legacy(key))
        .or_default()
        .legacy_mut()
        .expect("legacy key");
    if slot.generation == generation {
        slot.entry = Some(entry.clone());
    } else {
        tracing::trace!(
            pr_number = number,
            "pr monitor: on-demand read superseded this sweep read; not caching it"
        );
    }
    retain_pr_cache(&mut cache, monitored, now);
    Ok(entry)
}

/// The sub-reads of [`fetch_pr_full`] for an already-read `pr`.
async fn fetch_shared_snapshot_for(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
    pr: PullRequest,
) -> Result<(PullRequest, SharedPrSnapshot)> {
    let read = pr_ops::merge_requirements_for_pr_detailed(sc, repo_ref, number, &pr).await?;
    finish_shared_snapshot(sc, repo_ref, number, pr, read).await
}

/// The forge's `updatedAt` for `pr`, `None` when it reported none.
fn forge_updated_at(pr: &PullRequest) -> Option<String> {
    Some(pr.updated_at.clone()).filter(|at| !at.is_empty())
}

/// The conversation-comment read that completes a [`SharedPrSnapshot`]
/// once the checklist is composed.
async fn finish_shared_snapshot(
    sc: &dyn SourceControl,
    repo_ref: &RepoRef,
    number: u64,
    pr: PullRequest,
    read: pr_ops::MergeRequirementsRead,
) -> Result<(PullRequest, SharedPrSnapshot)> {
    let conversation_count = match sc.list_comments(repo_ref, number).await {
        Ok(comments) => Some(i64::try_from(comments.len()).expect("value fits in i64")),
        Err(intent_sourcecontrol::Error::RateLimited(detail)) => {
            return Err(Error::RateLimited(detail));
        }
        Err(e) => {
            tracing::debug!(
                error = %e,
                pr_number = number,
                "pr monitor: conversation comments unavailable, keeping previous count"
            );
            None
        }
    };
    let snapshot = SharedPrSnapshot {
        ancestry_identity: None,
        title: pr.title.clone(),
        url: pr.url.clone(),
        head_sha: pr.head_sha.clone(),
        head_ref: pr_head_ref(&pr),
        base_ref: Some(pr.target_branch.clone()),
        pr_updated_at: forge_updated_at(&pr),
        conversation_count,
        review_comment_count: read.review_comment_count,
        requirements: read.requirements,
        ejection_known: read.ejection_known,
        requirements_complete: read.complete,
        check_runs_known: read.check_runs_known,
        status_checks: read.status_checks,
        merge_queue_reported: read.merge_queue_reported,
        checks_start: read.checks_start,
    };
    Ok((pr, snapshot))
}

/// One human-readable line per detected change between two snapshots, in a
/// stable order (lifecycle → review → comments → checks → mergeability). An
/// empty result means "nothing moved" and the monitor stays quiet.
///
/// Per-check success transitions are NOT reported individually (see
/// [`diff_checks`]); instead, the moment the suite finishes — the old
/// snapshot still had pending checks and the new one has none — ONE
/// aggregate completion line summarizes the outcome. A poll whose only
/// movement is intermediate successes therefore produces an empty diff.
///
/// Per-check `required` flags only participate when BOTH snapshots report
/// `requiredKnown` — a degraded probe flips every flag to `false`, and
/// reporting that as "no longer required" would be a lie about the branch
/// rules rather than an observation about the PR.
pub(crate) fn diff_snapshots(old: &PrMonitorSnapshot, new: &PrMonitorSnapshot) -> Vec<String> {
    crate::harness::latest().pr_diff_lines(old, new)
}

/// Retired ancestry deltas can remain in rows persisted by older daemons.
/// Preserve other legacy lines, which may not be reconstructable from snapshots.
fn actionable_pending_changes(m: &PrMonitor) -> Vec<String> {
    m.pending_changes
        .iter()
        .filter(|line| {
            !line.starts_with("branch ancestry:")
                && !line.starts_with("branch ancestry available:")
                && line.as_str() != "branch ancestry unavailable"
        })
        .cloned()
        .collect()
}

/// Whether actionable persisted changes survive a coalescing poll's
/// `diff(baseline, last_snapshot)`. Boot rehydration handles other sets before
/// polling: obsolete ancestry-only sets are cleared, while legacy accumulated
/// actionable logs are delivered rather than silently discarded. Pre-coalescing
/// rows had `baseline_snapshot = last_snapshot` backfilled by migration.
fn pending_survives_recompute(m: &PrMonitor) -> bool {
    let parse = |s: &Option<String>| -> Option<PrMonitorSnapshot> {
        s.as_deref().and_then(|s| serde_json::from_str(s).ok())
    };
    let (Some(baseline), Some(last)) = (parse(&m.baseline_snapshot), parse(&m.last_snapshot))
    else {
        // No baseline/snapshot to recompute from: the poll preserves the
        // set until it can, so nothing is at risk.
        return true;
    };
    let pending = actionable_pending_changes(m);
    // An ancestry-only set should be cleared immediately without a wake.
    // Mixed coalesced rows still await a fresh poll, folding downtime changes
    // (including reverts) into one wake rather than replaying a stale alert.
    !pending.is_empty() && diff_snapshots(&baseline, &last) == pending
}

/// The refusal of a PR-monitor registration at the agent's cap: `active`
/// monitors counted, `cap` allowed.
pub(crate) fn pr_monitor_cap_error(active: u64, cap: u32) -> Error {
    Error::InvalidParams(format!(
        "pr.monitor: agent already monitors {active} PRs (max {cap}); configure prMonitor.maxPerAgent (1–100) for a larger inventory"
    ))
}

/// The `<owner>/<name>#<number>` label every wake and event payload uses.
/// Wording owned by the harness (H6).
pub(crate) fn monitor_label(m: &PrMonitor) -> String {
    crate::harness::latest().pr_monitor_label(&m.repo_owner, &m.repo_name, m.pr_number)
}

/// Outcome of [`Services::pr_monitor_try_register`]: the monitor was
/// registered (re-armed, or adopted from a dead owner), or the call was
/// refused because another LIVE agent in the workspace already holds the
/// PR's active monitor.
#[derive(Debug, Clone)]
pub enum PrMonitorRegistration {
    /// The caller now owns an active monitor on the PR.
    Registered {
        monitor: Box<PrMonitor>,
        /// The freshly fetched checklist, or `None` when the baseline fetch
        /// was DEFERRED because the forge quota is exhausted: the row is
        /// persisted without a baseline and the first post-pause poll
        /// adopts the PR's state then (nothing pending).
        requirements: Option<MergeRequirements>,
        /// `Some(previous owner)` when the row was ADOPTED from an agent
        /// that can no longer receive wakes (intent-hq/intent#5079);
        /// `None` for a fresh registration or the owner's own re-arm.
        adopted_from: Option<AgentId>,
    },
    /// Refused: one monitor per PR per workspace, and another agent holds it.
    Refused(PrMonitorRefusal),
}

/// Who holds the workspace's ACTIVE monitor on a PR when it is not the
/// caller: a live agent (the call is refused), an agent that can no longer
/// receive wakes — terminal status, soft-retired, or its session row gone —
/// whose monitor is orphaned and adoptable (intent-hq/intent#5079), or a
/// live DIRECT sub-agent of the caller that has settled (its task is
/// `complete`/`cancelled`, or it sits `RuntimeIdle` with no waiting reason
/// other than PR monitors) whose monitor the parent may take over — the
/// child is still woken with a transfer notice.
enum PrMonitorHolder {
    Live(PrMonitorRefusal),
    Orphaned(PrMonitor),
    SettledChild(PrMonitor),
}

/// A refused `pr.monitor` registration — the ACTIVE monitor another agent in
/// the same workspace already holds on the PR, plus that owner's session
/// name when it has one. `child_of_caller` marks an owner that is the
/// caller's own direct sub-agent, still mid-work: the refusal instruction
/// then names the settlement conditions under which a retry adopts.
/// `watch_agent` is set when the owner is the caller's sub-agent at any
/// depth: the caller's direct child on the owner's parent chain, which the
/// instruction tells the caller to `ws.agent.watch` instead of polling.
#[derive(Debug, Clone)]
pub struct PrMonitorRefusal {
    pub owner: PrMonitor,
    pub owner_agent_name: Option<String>,
    pub child_of_caller: bool,
    pub watch_agent: Option<AgentId>,
}

/// The lead of every parent-facing hint when the caller's own sub-agent
/// owns a PR's monitor: let the sub-agent report, never poll the PR.
pub(crate) fn sub_agent_report_instruction(
    label: &str,
    owner_display: &str,
    watch_agent: &AgentId,
) -> String {
    format!(
        "{label} is monitored by your sub-agent {owner_display}. Do not monitor or poll \
         this PR yourself (no ws.pr.monitor, no hook polling ws.pr.snapshot): ask the \
         sub-agent to report when the PR is approved and green (ws.agent.send, or say so \
         when delegating) and ws.agent.watch(\"{watch_agent}\"); its report wakes you."
    )
}

fn owner_display(owner: &PrMonitor, name: Option<&str>) -> String {
    match name {
        Some(name) => format!("{name} ({})", owner.agent_id),
        None => owner.agent_id.to_string(),
    }
}

impl PrMonitorRefusal {
    /// The structured `ws.pr.monitor` refusal payload: `ok: false` with
    /// `refused: true` and `reason: "already-monitored"`, naming the owner
    /// (`ownerAgentId`, `ownerAgentName` when known, `monitorId`) and
    /// carrying an `instruction` telling the model how to proceed.
    #[must_use]
    pub fn to_wire(&self) -> Value {
        let label = monitor_label(&self.owner);
        let owner_id = self.owner.agent_id.to_string();
        let owner_display = owner_display(&self.owner, self.owner_agent_name.as_deref());
        let report = self
            .watch_agent
            .as_ref()
            .map(|watch| sub_agent_report_instruction(&label, &owner_display, watch));
        let instruction = if let (true, Some(report)) = (self.child_of_caller, &report) {
            format!(
                "{report} The sub-agent is still working and keeps the monitor (one \
                 monitor per PR per workspace). To take the monitor over later, retry \
                 ws.pr.monitor once the sub-agent settles — its task is complete or \
                 cancelled, or it is idle with nothing pending but this monitor (the \
                 ws.agent.watch delivers that as its monitoring-idle advisory): the \
                 retry adopts the monitor and the sub-agent is notified of the \
                 transfer. For a one-shot read of the PR's current state use \
                 ws.pr.snapshot. Only if you need the monitor now, ask the sub-agent \
                 to relinquish it via ws.pr.unmonitor."
            )
        } else if let Some(report) = report {
            format!(
                "{report} One monitor per PR per workspace; for a one-shot read of the \
                 PR's current state use ws.pr.snapshot."
            )
        } else {
            format!(
                "{label} is already monitored in this workspace by agent {owner_display}; \
                 one monitor per PR per workspace. That agent receives the PR's wakes. \
                 Instead of registering a second monitor, use ws.agent.send to ask the \
                 owner either to relay the events you care about to you, or to relinquish \
                 the monitor via ws.pr.unmonitor so you can register your own; for a \
                 one-shot read of the PR's current state use ws.pr.snapshot. Retry \
                 ws.pr.monitor only after the owner cancels its monitor or finishes."
            )
        };
        let mut payload = json!({
            "ok": false,
            "refused": true,
            "reason": "already-monitored",
            "repo": format!("{}/{}", self.owner.repo_owner, self.owner.repo_name),
            "prNumber": self.owner.pr_number,
            "ownerAgentId": owner_id,
            "monitorId": self.owner.monitor_id,
            "instruction": instruction,
        });
        if let Some(name) = &self.owner_agent_name {
            payload["ownerAgentName"] = json!(name);
        }
        if let Some(watch) = &self.watch_agent {
            payload["watchAgentId"] = json!(watch.to_string());
        }
        payload
    }
}

/// Whether a snapshot's merge-requirements checklist reads as truly
/// mergeable — the `ready` signal gate. GitHub's `mergeable` flag alone
/// only means "no merge conflicts": a PR blocked by required checks,
/// missing reviews, or branch protection still reports `mergeable: true`,
/// so every checklist blocker must be clear — no failing/pending required
/// checks, no changes-requested/review-required approvals decision (nor a
/// `none` decision while the branch rules still demand approvals the PR
/// does not have), no unresolved threads when resolution is required (an
/// unreadable thread count — `threads.unresolved == None` — never promotes
/// while resolution is required, since the state is unknown, not clear), a
/// forge-confirmed `branch_update_required == Some(false)` (ancestry counts
/// never block), no `merge_blocked_reason`, and no blocked/behind/dirty/unknown
/// `merge_state_status` (`UNKNOWN` means the forge has not established
/// mergeability yet, so it never promotes). A PR already queued in the
/// merge queue is being handled by the queue, not awaiting action, so a
/// CLEAN-but-queued snapshot stays non-ready too.
pub(crate) fn requirements_ready(req: &MergeRequirements) -> bool {
    req.state == "open"
        && !req.is_draft
        && req.mergeable == Some(true)
        && !req.has_conflicts
        && !req.is_behind
        && req.branch_update_required == Some(false)
        && req.merge_blocked_reason.is_none()
        && req.checks.failing_required.is_empty()
        && req.checks.pending_required.is_empty()
        && !matches!(
            req.approvals.decision.as_str(),
            "changes_requested" | "review_required"
        )
        && !(req.approvals.decision == "none"
            && req
                .approvals
                .needed
                .is_some_and(|needed| req.approvals.have < i64::from(needed)))
        && !(req.threads.unresolved != Some(0) && req.threads.resolution_required == Some(true))
        && !matches!(
            req.merge_state_status.as_deref(),
            Some("BLOCKED" | "BEHIND" | "DIRTY" | "UNKNOWN")
        )
        && req.is_in_merge_queue != Some(true)
}

/// Fold a workspace's monitor rows into the displayStatus PR signals
/// (§6.5): an ACTIVE row whose persisted `last_snapshot` shows the PR
/// open/draft raises `open` — `queued` when the PR is open (not draft) and
/// sits in the merge queue (`isInMergeQueue`), and `ready` only when the
/// snapshot's full merge-requirements checklist is clear
/// ([`requirements_ready`]; truly mergeable, not just conflict-free — which
/// already excludes queued PRs) — while the LATEST
/// (most recently updated) COMPLETED row raises `merged` when its final
/// snapshot shows `merged` — matching linked-PR step-6 "latest" semantics,
/// so an older merged monitor never shadows a newer closed-unmerged one.
/// A row with no snapshot or an unparseable blob contributes nothing
/// (never fails the derivation), and cancelled rows are excluded by the
/// caller's SQL filter (which also bounds completed rows to the latest
/// one). An ACTIVE row already showing a terminal snapshot (a poll
/// observed the merge but lost its guarded terminalize write) contributes
/// nothing — the next tick re-detects and completes it.
///
/// `terminal_prs` are the workspace's own PR copies already persisted
/// merged/closed ([`crate::workspace_status::terminal_pr_copies`]): an
/// ACTIVE row whose snapshot names the same PR URL ([`pr_ops::same_pr_url`])
/// contributes nothing when that copy is fresher than the row's last poll
/// ([`superseded_by_terminal_copy`]) — the passive `github.pulls.get` fold
/// writes the copy straight from the forge, so the sidebar must not wait
/// for the monitor sweep to re-observe the merge. Only the derivation
/// yields; the row's snapshot, pending changes, and debounce state are
/// untouched, so the monitor's own terminal report still fires.
pub(crate) fn fold_monitor_pr_signals(
    monitors: &[PrMonitor],
    terminal_prs: &[&PullRequestInfo],
) -> MonitorPrSignals {
    let mut signals = MonitorPrSignals::default();
    let mut latest_completed: Option<&PrMonitor> = None;
    for m in monitors {
        match m.state {
            PrMonitorState::Active => {
                let Some(snapshot) = m
                    .last_snapshot
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<PrMonitorSnapshot>(s).ok())
                else {
                    continue;
                };
                if superseded_by_terminal_copy(&snapshot, terminal_prs) {
                    continue;
                }
                let req = &snapshot.requirements;
                if matches!(req.state.as_str(), "open" | "draft") {
                    signals.open = true;
                    if req.state == "open" && !req.is_draft && req.is_in_merge_queue == Some(true) {
                        signals.queued = true;
                    }
                    if requirements_ready(req) {
                        signals.ready = true;
                    }
                }
            }
            PrMonitorState::Completed => {
                if latest_completed.is_none_or(|prev| m.updated_at > prev.updated_at) {
                    latest_completed = Some(m);
                }
            }
            PrMonitorState::Cancelled => {}
        }
    }
    if let Some(m) = latest_completed {
        let merged = m
            .last_snapshot
            .as_deref()
            .and_then(|s| serde_json::from_str::<PrMonitorSnapshot>(s).ok())
            .is_some_and(|s| s.requirements.state == "merged");
        signals.merged = merged;
    }
    signals
}

/// Whether an ACTIVE monitor's snapshot is superseded by a workspace-owned
/// terminal copy of the same PR (by URL). A `Merged` copy always wins —
/// merged is the one irreversible forge state. A `Closed` copy wins only
/// when its forge `updatedAt` is later than the snapshot's own observation
/// time ([`snapshot_observed_at`]; unknown → the copy wins): a closed PR can
/// be reopened, and a monitor that re-observed the PR open after the copy's
/// timestamp is then the fresher observation. An unparseable copy timestamp
/// never supersedes.
fn superseded_by_terminal_copy(
    snapshot: &PrMonitorSnapshot,
    terminal_prs: &[&PullRequestInfo],
) -> bool {
    terminal_prs.iter().any(|pr| {
        pr_ops::same_pr_url(&pr.url, &snapshot.url)
            && match pr.status {
                PullRequestStatus::Merged => true,
                PullRequestStatus::Closed => parse_iso(&pr.updated_at).is_some_and(|updated| {
                    snapshot_observed_at(snapshot).is_none_or(|observed| updated > observed)
                }),
                PullRequestStatus::Open | PullRequestStatus::Draft => false,
            }
    })
}

/// When the monitor's persisted snapshot was actually read off the forge:
/// the snapshot's own `observed_at`, and nothing else. The row's
/// `last_polled_at` is NOT a stand-in for a snapshot persisted before the
/// field existed: a failed poll ([`Services::record_pr_monitor_error`])
/// advances it while keeping the previous snapshot, and the flush
/// ([`Services::emit_pending_changes`]) then clears `last_error` without
/// touching either, so neither column can vouch for the snapshot's age.
/// A legacy snapshot has unknown freshness and yields to any terminal copy.
fn snapshot_observed_at(snapshot: &PrMonitorSnapshot) -> Option<time::OffsetDateTime> {
    snapshot.observed_at.as_deref().and_then(parse_iso)
}

/// Light metadata for one ACTIVE PR monitor — the idle-visibility
/// `waitingOnPrMonitors` entry shape: `{ monitorId, repo, prNumber, title? }`.
/// `title` is read off the persisted baseline snapshot (absent until the
/// first successful poll) and omitted when unknown; no requirements
/// hydration otherwise, keeping payloads light (mirrors the hook manager's
/// `waiting_on_hooks_entry`).
pub(crate) fn waiting_on_pr_monitors_entry(m: &PrMonitor) -> Value {
    let mut v = json!({
        "monitorId": m.monitor_id,
        "repo": format!("{}/{}", m.repo_owner, m.repo_name),
        "prNumber": m.pr_number,
    });
    let title = m
        .last_snapshot
        .as_deref()
        .and_then(|s| serde_json::from_str::<PrMonitorSnapshot>(s).ok())
        .map(|s| s.title);
    if let Some(title) = title {
        v["title"] = Value::String(title);
    }
    v
}

/// Synthesize a [`PullRequestInfo`] from a monitor list-entry projection —
/// the monitor-derived entry the `workspace.list` / `workspace.subscribe`
/// seq-0 PR merge appends when no persisted source already carries the PR.
/// Everything is read off the persisted row's [`PrMonitorListEntry`]
/// projection (the snapshot scalars were extracted in SQL, never re-fetched
/// and never hydrated as a blob — intent-hq/monorepo#3878).
/// Mirrors the FE's `mergeMonitoredPRs` fallbacks: URL/title synthesized from
/// the repo identity when the monitor has no snapshot yet, and status
/// resolved as snapshot state → draft flag → `completed` ⇒ closed (terminal
/// covers both merged and closed; don't falsely claim merged) → open.
/// `updatedAt` deliberately diverges from the FE: it is the snapshot's
/// forge `prUpdatedAt` when persisted (the FE only sees the monitor row's
/// time, and uses it solely for a monitor not yet in the daemon pool).
pub(crate) fn pr_monitor_pr_info(m: &PrMonitorListEntry) -> PullRequestInfo {
    let status = match m.snapshot_state.as_deref() {
        Some("merged") => PullRequestStatus::Merged,
        Some("closed") => PullRequestStatus::Closed,
        Some("draft") => PullRequestStatus::Draft,
        _ if m.snapshot_is_draft == Some(true) => PullRequestStatus::Draft,
        _ if m.state == PrMonitorState::Completed => PullRequestStatus::Closed,
        _ => PullRequestStatus::Open,
    };
    let url = m.snapshot_url.clone().unwrap_or_else(|| {
        format!(
            "https://github.com/{}/{}/pull/{}",
            m.repo_owner, m.repo_name, m.pr_number
        )
    });
    let title = m
        .snapshot_title
        .clone()
        .unwrap_or_else(|| format!("{}/{}#{}", m.repo_owner, m.repo_name, m.pr_number));
    PullRequestInfo {
        id: m.pr_number.to_string(),
        number: m.pr_number.cast_unsigned(),
        url,
        title,
        status,
        // The snapshot's forge `updatedAt` when it carries one, so the
        // pool's same-state recency order compares PR activity: the
        // monitor row's own `updated_at` advances on every poll write and
        // would rank a monitor-only PR as the freshest. Snapshots persisted
        // before the field existed fall back to the row's timestamps. The
        // snapshot carries no `createdAt`; the row's stands in.
        created_at: m.created_at.clone(),
        updated_at: m
            .snapshot_pr_updated_at
            .clone()
            .unwrap_or_else(|| m.updated_at.clone()),
        base_ref: None,
        head_ref: None,
        head_sha: m.snapshot_head_sha.clone(),
        author: None,
        mergeable: m.snapshot_mergeable,
        mergeable_state: None,
        is_draft: m.snapshot_is_draft,
        is_in_merge_queue: m
            .snapshot_is_in_merge_queue
            .filter(|&queued| queued && status == PullRequestStatus::Open),
    }
}

/// The `messageMetadata` payload attached to every PR-monitor wake delivery
/// (PROTOCOL §5.42): `{ type: "pr_monitor_wake", monitorId, repo, prNumber,
/// reason, url? }`. `url` is the PR's HTML URL read off the monitor's
/// persisted baseline snapshot; the key is OMITTED (never null) when the
/// monitor has no baseline yet. The `transferred` wake
/// ([`Services::wake_former_owner_after_transfer`]) adds `adoptedBy`.
/// `paused_until` is the global rate-limit pause deadline
/// ([`Services::sweep_rate_limit_paused_until`]): the key `pausedUntil` is
/// present only while the gate is closed (never null).
fn pr_monitor_wake_metadata(m: &PrMonitor, reason: &str, paused_until: Option<&str>) -> Value {
    let mut metadata = json!({
        "type": "pr_monitor_wake",
        "monitorId": m.monitor_id,
        "repo": format!("{}/{}", m.repo_owner, m.repo_name),
        "prNumber": m.pr_number,
        "reason": reason,
    });
    let url = m
        .last_snapshot
        .as_deref()
        .and_then(|s| serde_json::from_str::<PrMonitorSnapshot>(s).ok())
        .map(|s| s.url);
    if let Some(url) = url {
        metadata["url"] = Value::String(url);
    }
    if let Some(until) = paused_until {
        metadata["pausedUntil"] = Value::String(until.to_string());
    }
    metadata
}

/// An unresolved imported row is inspectable under native workspace admission,
/// without treating its stored observation or pending text as authorized output.
pub(crate) fn unresolved_pr_monitor_wire(
    m: &PrMonitor,
    reason: intent_store::MonitorTargetUnresolvedReason,
) -> Value {
    use intent_core::review_monitor::ReviewMonitorUnresolvedReason as Reason;
    let reason = match reason {
        intent_store::MonitorTargetUnresolvedReason::MissingProvenance => Reason::MissingProvenance,
        intent_store::MonitorTargetUnresolvedReason::UnverifiedImport => Reason::UnverifiedImport,
        intent_store::MonitorTargetUnresolvedReason::InvalidTarget => Reason::InvalidTarget,
    };
    recovery_pr_monitor_wire(m, reason)
}

/// Safe recovery controls for an original row whose private observation cannot
/// presently be admitted. This does not change its persisted qualification.
pub(crate) fn recovery_pr_monitor_wire(
    m: &PrMonitor,
    reason: intent_core::review_monitor::ReviewMonitorUnresolvedReason,
) -> Value {
    let mut safe = m.clone();
    safe.pending_changes.clear();
    safe.last_snapshot = None;
    safe.last_error = None;
    let mut value = pr_monitor_wire(&safe, None);
    value["hasPendingChanges"] = json!(!m.pending_changes.is_empty());
    value["monitorAvailability"] =
        json!(intent_core::review_monitor::ReviewMonitorAvailability::Unresolved { reason });
    value
}

/// The list-surface projection of one monitor: identity + lifecycle plus the
/// hover/click fields the FE needs — PR title/URL and a compact summary of
/// the last-refresh snapshot, whether changes are accumulated awaiting the
/// debounce emit, and when the last change landed. Everything is read off the
/// persisted row (the baseline snapshot column is parsed, never re-fetched),
/// so a list stays O(rows returned).
///
/// `paused_until` is the global rate-limit pause deadline
/// ([`Services::sweep_rate_limit_paused_until`]), read once per call off the
/// in-memory gate: an ACTIVE row carries it as `pausedUntil` while the gate
/// is closed (its checklist is not being refreshed), and the key is absent
/// otherwise — never null, and never on a terminal row.
fn pr_monitor_wire(m: &PrMonitor, paused_until: Option<&str>) -> Value {
    let snapshot: Option<PrMonitorSnapshot> = m
        .last_snapshot
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok());
    let mut out = json!({
        "monitorId": m.monitor_id,
        "workspaceId": m.workspace_id,
        "agentId": m.agent_id,
        "repo": format!("{}/{}", m.repo_owner, m.repo_name),
        "prNumber": m.pr_number,
        "state": m.state,
        "pendingChanges": m.pending_changes,
        "hasPendingChanges": !m.pending_changes.is_empty(),
        "createdAt": m.created_at,
        "updatedAt": m.updated_at,
    });
    let obj = out.as_object_mut().expect("json object");
    for (key, value) in [
        ("pendingSince", &m.pending_since),
        ("lastChangeAt", &m.last_change_at),
        ("lastPolledAt", &m.last_polled_at),
        ("lastError", &m.last_error),
    ] {
        if let Some(v) = value {
            obj.insert(key.to_string(), Value::String(v.clone()));
        }
    }
    if let Some(until) = paused_until.filter(|_| m.state == PrMonitorState::Active) {
        obj.insert("pausedUntil".to_string(), Value::String(until.to_string()));
    }
    if let Some(s) = snapshot {
        let r = &s.requirements;
        obj.insert("title".to_string(), Value::String(s.title.clone()));
        obj.insert("url".to_string(), Value::String(s.url.clone()));
        let mut last = json!({
            "state": r.state,
            "isDraft": r.is_draft,
            "hasConflicts": r.has_conflicts,
            "isBehind": r.is_behind,
            "ancestry": r.ancestry,
            "mergeable": r.mergeable,
            "mergeBlockedReason": r.merge_blocked_reason,
            "checks": {
                "total": r.checks.total,
                "passed": r.checks.passed,
                "failed": r.checks.failed,
                "pending": r.checks.pending,
                "skipped": r.checks.skipped,
                "failingRequired": r.checks.failing_required.len(),
                "pendingRequired": r.checks.pending_required.len(),
                "requiredKnown": r.checks.required_known,
            },
            "approvals": {
                "decision": r.approvals.decision,
                "have": r.approvals.have,
                "needed": r.approvals.needed,
                "changesRequested": r.approvals.changes_requested,
            },
            "threads": {
                "resolutionRequired": r.threads.resolution_required,
            },
            "rulesKnown": r.rules_known,
        });
        if let Some(required) = r.branch_update_required {
            last["branchUpdateRequired"] = json!(required);
        }
        // Presence-detected: the count appears only when the thread
        // resolution state was readable (never null).
        if let Some(unresolved) = r.threads.unresolved {
            last["threads"]["unresolved"] = json!(unresolved);
        }
        // Presence-detected: the key appears only when the host reported
        // the PR queued (never null).
        if let Some(queued) = r.is_in_merge_queue {
            last["isInMergeQueue"] = json!(queued);
        }
        // Same presence rule: the queue position only while queued.
        if let Some(entry) = &r.merge_queue {
            last["mergeQueue"] = serde_json::to_value(entry).expect("serialize");
        }
        // Same presence rule: only when the host reported an ejection event.
        if let Some(ejection) = &r.merge_queue_ejection {
            last["mergeQueueEjection"] = serde_json::to_value(ejection).expect("serialize");
        }
        // Same presence rule: only while CI never started on the head.
        if let Some(stall) = &r.checks_not_started {
            last["checksNotStarted"] = serde_json::to_value(stall).expect("serialize");
        }
        obj.insert("lastSnapshot".to_string(), last);
    }
    out
}

/// Upgrade backfill for a persisted anchor (the emit baseline or the last
/// poll's snapshot) about to be diffed against `fresh`: an anchor persisted
/// before a field was tracked lacks it, so the first poll that reads the
/// field would either misreport history as news (a false post-upgrade wake)
/// or, behind a both-sides guard in [`diff_snapshots`], stay silent forever.
/// Each tracked-later field is adopted from `fresh` silently here, so only
/// changes observed after tracking began are reported. `last_observed` is
/// the last poll's snapshot before its own backfill.
///
/// Every optional persisted field is exercised by the
/// `every_optional_field_dropped_from_an_upgraded_baseline_still_reports_changes`
/// test: a new field that needs adoption here fails it.
fn backfill_upgraded_anchor(
    s: &mut PrMonitorSnapshot,
    fresh: &PrMonitorSnapshot,
    last_observed: Option<&PrMonitorSnapshot>,
) {
    // Overlaps first known now are history, not news.
    if s.overlapping_prs.is_none() {
        s.overlapping_prs.clone_from(&fresh.overlapping_prs);
    }
    // Freeze old combined evidence before adopting any fresh signals.
    // Both persisted anchors must retain their own original subset.
    if s.status_checks.is_none() {
        s.status_checks = Some(s.requirements.checks.items.clone());
    }
    // An initial unreadable result is not an observed empty suite.
    // Adopt its first complete checks silently, just like registration.
    if !fresh.checks_unobserved && s.checks_seed_pending && s.head_sha == fresh.head_sha {
        s.requirements.checks.clone_from(&fresh.requirements.checks);
        s.checks_unobserved = false;
        s.checks_seed_pending = false;
        s.status_checks.clone_from(&fresh.status_checks);
        s.required_check_names
            .clone_from(&fresh.required_check_names);
    }
    if fresh.head_sha.as_ref().is_some_and(|h| !h.is_empty()) && s.head_sha == fresh.head_sha {
        // Learning a formerly unknown flag is silent. Store that first
        // known value in the emit anchor too, so a later real flip is
        // reportable even if no unrelated wake advanced the anchor.
        let mut known = s.known_required_checks();
        for observed in last_observed
            .filter(|p| p.head_sha == fresh.head_sha)
            .into_iter()
            .chain(std::iter::once(fresh))
        {
            let observed_known = observed.known_required_checks();
            // A check first seen passing (or skipped) is silent too.
            // Retain it even while its flag is unknown. Copy only
            // missing passing/skipped names, keeping failures/removals
            // pending for delivery.
            let names: HashSet<_> = s
                .requirements
                .checks
                .items
                .iter()
                .map(|c| c.name.clone())
                .collect();
            s.requirements.checks.items.extend(
                observed
                    .requirements
                    .checks
                    .items
                    .iter()
                    .filter(|c| {
                        matches!(c.status.as_str(), "passed" | "skipped")
                            && !names.contains(&c.name)
                    })
                    .cloned(),
            );
            let by_name: HashMap<_, _> = observed
                .requirements
                .checks
                .items
                .iter()
                .map(|c| (&c.name, c.required))
                .collect();
            for check in &mut s.requirements.checks.items {
                if !known.contains(&check.name) && observed_known.contains(&check.name) {
                    if let Some(&required) = by_name.get(&check.name) {
                        check.required = required;
                        known.insert(check.name.clone());
                    }
                }
            }
        }
        let required_known = if s.requirements.checks.items.is_empty() {
            s.requirements.checks.required_known
        } else {
            s.requirements
                .checks
                .items
                .iter()
                .all(|c| known.contains(&c.name))
        };
        s.requirements.checks = pr_ops::MergeRequirementsChecks::from_items(
            std::mem::take(&mut s.requirements.checks.items),
            required_known,
        );
        s.required_check_names = Some(known);
    }
    if fresh.skipped_tracked && !s.skipped_tracked {
        adopt_skipped_encoding(s, fresh);
    }
    // An anchor persisted before per-reviewer reviews were tracked
    // (or registered on a degraded review read) has none: adopt the
    // fresh list silently so the NEXT review is reportable, instead
    // of the both-sides guard in the diff staying silent forever.
    if s.requirements.approvals.latest_reviews.is_none()
        && fresh.requirements.approvals.latest_reviews.is_some()
    {
        s.requirements
            .approvals
            .latest_reviews
            .clone_from(&fresh.requirements.approvals.latest_reviews);
    }
    // An anchor persisted before ejection tracking has no event field at
    // all: adopt whatever historical removal event the probe now reports,
    // so only ejections observed after tracking began are reportable.
    if fresh.ejection_tracked && !s.ejection_tracked {
        s.requirements
            .merge_queue_ejection
            .clone_from(&fresh.requirements.merge_queue_ejection);
        s.ejection_tracked = true;
    }
    // An ejection that predates the PR's current queue entry is
    // history, not news (intent-hq/intent#7523: first observed
    // after the re-queue, it was reported while the queue was about
    // to land the PR). Adopt it silently, like the backfill above;
    // persisting it in the baseline keeps the decision once a later
    // poll loses the queue state (degraded probe, queue exit,
    // terminal wake).
    if fresh
        .requirements
        .merge_queue_ejection
        .as_ref()
        .is_some_and(|e| e.superseded_by_queue_entry(&fresh.requirements))
    {
        s.requirements
            .merge_queue_ejection
            .clone_from(&fresh.requirements.merge_queue_ejection);
    }
}

/// Re-encode a baseline persisted before skipped checks were told apart:
/// a check it recorded as `passed` that the tracked `fresh` snapshot reports
/// as `skipped` was a skipped check under the old encoding, not a change.
fn adopt_skipped_encoding(s: &mut PrMonitorSnapshot, fresh: &PrMonitorSnapshot) {
    let skipped: HashSet<&str> = fresh
        .requirements
        .checks
        .names_with("skipped")
        .into_iter()
        .collect();
    let checks = &mut s.requirements.checks;
    for check in &mut checks.items {
        if check.status == "passed" && skipped.contains(check.name.as_str()) {
            check.status = "skipped".into();
            checks.passed -= 1;
            checks.skipped += 1;
        }
    }
    s.skipped_tracked = true;
}

/// Render the refreshed merge-requirements checklist as the wake's
/// "where the PR stands now" section. Wording owned by the harness (H6);
/// production callers ride [`render_change_wake`], which composes the
/// checklist inside the harness — this delegator remains for the golden
/// fixtures.
#[cfg(test)]
pub(crate) fn render_checklist(s: &PrMonitorSnapshot) -> String {
    crate::harness::latest().pr_checklist(s)
}

/// The consolidated change wake: what moved since the last emit, followed by
/// the refreshed checklist. Wording owned by the harness (H6).
pub(crate) fn render_change_wake(
    m: &PrMonitor,
    changes: &[String],
    snapshot: &PrMonitorSnapshot,
) -> String {
    crate::harness::latest().pr_change_wake(&monitor_label(m), changes, snapshot)
}

/// The terminal wake: the PR merged or closed, so monitoring stopped. States
/// that explicitly, with the reason, so the model does not keep waiting.
/// Wording owned by the harness (H6).
pub(crate) fn render_terminal_wake(
    m: &PrMonitor,
    changes: &[String],
    snapshot: &PrMonitorSnapshot,
) -> String {
    crate::harness::latest().pr_terminal_wake(&monitor_label(m), changes, snapshot)
}

impl Services {
    /// Read one PR through the shared cache under `policy` — the one entry
    /// point for every PR read that should see (and refresh) what the
    /// monitor's polls and the other on-demand readers saw. See
    /// [`read_pr_via`] for the policies.
    ///
    /// # Errors
    ///
    /// Returns an error when no source-control provider is configured or
    /// the forge read fails; a `Serve` hit never reaches the forge.
    pub(crate) async fn read_pr(
        &self,
        repo_ref: &RepoRef,
        number: u64,
        policy: PrReadPolicy,
    ) -> Result<PrCacheEntry> {
        self.read_pr_with_fetched(repo_ref, number, policy)
            .await
            .map(|(entry, _)| entry)
    }

    /// [`Self::read_pr`] also reporting whether the read reached the forge
    /// for the PR record ([`read_pr_via_with_fetched`]): `false` for a
    /// `Serve` hit — the preflight one that skips the source-control and
    /// store reads, or the shared path's authoritative one when a concurrent
    /// reader filled the slot between the two — decided by the branch that
    /// produced the entry, never inferred beforehand.
    ///
    /// # Errors
    ///
    /// As [`Self::read_pr`].
    pub(crate) async fn read_pr_with_fetched(
        &self,
        repo_ref: &RepoRef,
        number: u64,
        policy: PrReadPolicy,
    ) -> Result<(PrCacheEntry, bool)> {
        // A `Serve` hit costs neither a forge call nor a store read.
        if let PrReadPolicy::Serve { max_age } = policy {
            let key = pr_key_for(repo_ref, number.cast_signed());
            if let Some(entry) = cached_pr_within(&self.pr_cache, &key, max_age) {
                intent_sourcecontrol::traffic::record_reuse(
                    intent_sourcecontrol::traffic::Operation::PrDetail,
                    intent_sourcecontrol::traffic::Reuse::CacheHit,
                );
                tracing::trace!(pr_number = number, "pr cache: serving the cached read");
                return Ok((entry, false));
            }
        }
        let sc = pr_ops::resolve_source_control(
            self.source_control.clone(),
            self.github_api_base_uri.as_deref(),
            &self.secret_source(),
        )
        .await?;
        let monitored = self.monitored_pr_keys().await;
        // Test seam: park in the miss→fetch window so a test can land a
        // concurrent fill before the shared path's authoritative lookup.
        if let Some(park) = &self.pr_read_park {
            park.pause().await;
        }
        read_pr_via_with_fetched(
            sc.as_ref(),
            repo_ref,
            number,
            &self.pr_cache,
            policy,
            &monitored,
        )
        .await
    }

    /// [`Self::read_pr_with_fetched`] under the on-demand readers' policy —
    /// `Serve` at `prCache.maxAgeSeconds` ([`Self::pr_cache_max_age`]). The
    /// flag is exact: `false` whenever the cached entry was served, `true`
    /// only when this read fetched the record itself.
    ///
    /// Every successful serve passively folds the served snapshot into the
    /// daemon-owned PR state ([`Services::fold_served_pr`]) so
    /// `github.pulls.get` and `ws.pr.snapshot` behave identically: a fetch
    /// folds the fresh record whole, a hit projects only the queue signal
    /// onto same-head copies whose signal differs — a hit costs no forge
    /// call either way (intent-hq/intent#5654). The fold is fail-soft: the
    /// caller always gets its entry, a fold failure only costs the
    /// daemon-owned state its early refresh.
    ///
    /// # Errors
    ///
    /// As [`Self::read_pr`].
    pub(crate) async fn serve_pr(
        &self,
        repo_ref: &RepoRef,
        number: u64,
    ) -> Result<(PrCacheEntry, bool)> {
        let max_age = self.pr_cache_max_age();
        let (entry, fetched) = self
            .read_pr_with_fetched(repo_ref, number, PrReadPolicy::Serve { max_age })
            .await?;
        if fetched {
            self.observe_pr_record(repo_ref, &entry.pr);
        }
        if let Err(e) = self
            .fold_served_pr(
                repo_ref,
                &entry.pr,
                entry.snapshot.merge_queue_reported,
                fetched,
            )
            .await
        {
            tracing::warn!(
                owner = %repo_ref.owner,
                repo = %repo_ref.name,
                pr_number = number,
                fetched,
                error = %e,
                "pr serve: folding the served PR into workspace PR state failed"
            );
        }
        Ok((entry, fetched))
    }

    /// Feed a PR record another path just read fresh from the forge (the
    /// workspace PR refresh, an on-demand serve) to the monitor sweep: when
    /// it shows a monitored PR in a lifecycle the monitor has not read yet,
    /// the PR is marked and the loop is kicked so the monitor polls it now
    /// rather than on its idle cadence ([`ObservationFeed`]). This keeps the
    /// monitor card and wake in step with the workspace PR pill, which the
    /// same read updates.
    pub(crate) fn observe_pr_record(&self, repo_ref: &RepoRef, pr: &PullRequest) {
        let key = pr_key_for(repo_ref, pr.number.cast_signed());
        if self.pr_monitor_feed.lock().unwrap().observe(key, pr) {
            tracing::debug!(
                owner = %repo_ref.owner,
                repo = %repo_ref.name,
                pr_number = pr.number,
                state = ?pr.state,
                "pr monitor: another read saw a monitored PR move; polling it now"
            );
            self.pr_monitor_kick.notify_one();
        }
    }

    /// [`Self::observe_pr_record`] for a read that updates one monitor only
    /// (registration, check-now): seeds a missing baseline, otherwise
    /// observes ([`ObservationFeed::seed_or_observe`]).
    fn seed_or_observe_pr_record(&self, repo_ref: &RepoRef, pr: &PullRequest) {
        let key = pr_key_for(repo_ref, pr.number.cast_signed());
        if self
            .pr_monitor_feed
            .lock()
            .unwrap()
            .seed_or_observe(key, pr)
        {
            self.pr_monitor_kick.notify_one();
        }
    }

    /// Project a monitor observation into existing same-head workspace/root
    /// copies without replacing newer REST fields or making another forge call.
    /// Monitor-only PRs are projected separately from the persisted snapshot.
    async fn project_monitor_queue(&self, repo_ref: &RepoRef, entry: &PrCacheEntry) {
        if let Err(error) = self
            .fold_served_pr(
                repo_ref,
                &entry.pr,
                entry.snapshot.merge_queue_reported,
                false,
            )
            .await
        {
            tracing::warn!(
                owner = %repo_ref.owner,
                repo = %repo_ref.name,
                pr_number = entry.pr.number,
                error = %error,
                "pr monitor: projecting queue state into workspace PRs failed"
            );
        }
    }

    /// The PRs under an active monitor, for the cache's retention pass
    /// ([`retain_pr_cache`]). A store failure yields the empty set — the
    /// write then only bounds the cache harder, and the next sweep (which
    /// loads the same rows) re-exempts the monitored entries.
    async fn monitored_pr_keys(&self) -> HashSet<PrKey> {
        match self.store.load_active_pr_monitors().await {
            Ok(monitors) => monitors.iter().map(pr_key).collect(),
            Err(e) => {
                tracing::debug!(error = %e, "pr cache: could not load active monitors");
                HashSet::new()
            }
        }
    }

    /// How old a cached PR read may be and still be served to an on-demand
    /// reader without a forge call (`prCache.maxAgeSeconds`), clamped into
    /// [[`MIN_PR_CACHE_MAX_AGE_SECONDS`], [`MAX_PR_CACHE_MAX_AGE_SECONDS`]].
    /// Read live from the settings registry like the monitor knobs; an
    /// explicit override wins when wired.
    #[must_use]
    pub fn pr_cache_max_age(&self) -> Duration {
        let secs = self
            .pr_cache_max_age_seconds
            .unwrap_or_else(|| self.effective_settings().pr_cache.max_age_seconds)
            .clamp(MIN_PR_CACHE_MAX_AGE_SECONDS, MAX_PR_CACHE_MAX_AGE_SECONDS);
        Duration::from_secs(secs)
    }

    /// Active monitors allowed per owner. Read live on registration/adoption;
    /// existing watches and same-owner refreshes survive a lowered limit.
    fn pr_monitor_max_per_agent(&self) -> u32 {
        self.pr_monitors_max_per_agent
            .unwrap_or_else(|| self.effective_settings().pr_monitor.max_per_agent)
            .clamp(1, MAX_PR_MONITORS_PER_AGENT)
    }

    /// The tick cadence of the centralized monitor loop and the per-PR poll
    /// interval floor (`prMonitor.pollSeconds`), clamped to
    /// [`MIN_PR_MONITOR_POLL_SECONDS`]. Read live from the settings registry
    /// on every tick so a config change applies without a restart; an
    /// explicit override wins when wired. The interval a PR is actually
    /// revisited on is [`effective_pr_monitor_interval_secs`].
    pub(crate) fn pr_monitor_poll_interval(&self) -> Duration {
        let secs = self
            .pr_monitor_poll_seconds
            .unwrap_or_else(|| self.effective_settings().pr_monitor.poll_seconds)
            .max(MIN_PR_MONITOR_POLL_SECONDS);
        Duration::from_secs(secs)
    }

    /// The hourly forge request budget the monitor loop's cadence is
    /// modelled on (`prMonitor.hourlyRequestBudget`), clamped into
    /// [[`MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET`],
    /// [`MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET`]] so a hand-edited config
    /// file can neither divide by zero nor plan more polling than the forge
    /// quota serves. Read live on every tick like the poll cadence; an
    /// explicit override wins when wired.
    pub(crate) fn pr_monitor_hourly_request_budget(&self) -> u64 {
        self.pr_monitor_hourly_request_budget
            .unwrap_or_else(|| self.effective_settings().pr_monitor.hourly_request_budget)
            .clamp(
                MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET,
                MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET,
            )
    }

    /// The share of the forge's remaining quota the monitor loop may plan to
    /// spend before the window resets (`prMonitor.quotaSharePercent`),
    /// clamped into [[`MIN_PR_MONITOR_QUOTA_SHARE_PERCENT`],
    /// [`MAX_PR_MONITOR_QUOTA_SHARE_PERCENT`]]. Read live on every tick like
    /// the poll cadence; an explicit override wins when wired.
    pub(crate) fn pr_monitor_quota_share_percent(&self) -> u64 {
        self.pr_monitor_quota_share_percent
            .unwrap_or_else(|| self.effective_settings().pr_monitor.quota_share_percent)
            .clamp(
                MIN_PR_MONITOR_QUOTA_SHARE_PERCENT,
                MAX_PR_MONITOR_QUOTA_SHARE_PERCENT,
            )
    }

    /// The tick's one shared quota probe, reduced to the window
    /// the cadence plans on ([`QuotaWindow`]). `probed` is a status an
    /// earlier step of the same tick already paid for (the early lift,
    /// [`Services::maybe_lift_rate_limit_pause`]) — reused rather than
    /// probed again, so a tick never spends more than one probe. A failed
    /// probe is logged at DEBUG and reads as no window: the cadence falls
    /// back to the hourly-budget model, exactly as before the probe existed.
    async fn pr_monitor_quota_window(
        &self,
        sc: &Arc<dyn SourceControl>,
        probed: Option<RateLimitStatus>,
    ) -> Option<QuotaWindow> {
        let status = match probed {
            Some(status) => status,
            None => self.forge_quota_probe(sc.as_ref()).await?,
        };
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        QuotaWindow::from_status(&status, now_unix)
    }

    /// Log a quota deferral at INFO once per deferral run (never per tick):
    /// the share of the remaining quota cannot pay for one fetch, so no PR
    /// is polled until the window resets. The next interval cadence logs
    /// again when polling resumes.
    fn note_pr_monitor_deferral(&self, distinct_prs: usize, window: QuotaWindow) {
        let mut last = self.pr_monitor_logged_interval.lock().unwrap();
        if *last == Some(LoggedCadence::Deferred) {
            return;
        }
        *last = Some(LoggedCadence::Deferred);
        tracing::info!(
            distinct_prs,
            quota_remaining = window.remaining,
            quota_reset_in_secs = window.reset_in_secs,
            quota_share_percent = self.pr_monitor_quota_share_percent(),
            "pr monitor: {distinct_prs} distinct PRs monitored, polling deferred until the forge \
             quota window resets in {}s ({} requests left; the configured share does not cover \
             one fetch)",
            window.reset_in_secs,
            window.remaining
        );
    }

    /// Log the effective per-PR interval at INFO once per change (never per
    /// tick), so the daemon log shows when the monitored-PR count — or a
    /// running-low forge quota (`quota`, present only when the remaining
    /// quota is what stretched the interval past the hourly-budget cadence
    /// `budget_secs`) — stretched the cadence and back.
    fn note_pr_monitor_cadence(
        &self,
        distinct_prs: usize,
        effective_secs: u64,
        poll_secs: u64,
        budget_secs: u64,
        quota: Option<QuotaWindow>,
    ) {
        let mut last = self.pr_monitor_logged_interval.lock().unwrap();
        if *last == Some(LoggedCadence::Interval(effective_secs)) {
            return;
        }
        *last = Some(LoggedCadence::Interval(effective_secs));
        if let Some(window) = quota.filter(|_| effective_secs > budget_secs) {
            tracing::info!(
                distinct_prs,
                effective_secs,
                poll_secs,
                budget_secs,
                quota_remaining = window.remaining,
                quota_reset_in_secs = window.reset_in_secs,
                "pr monitor: {distinct_prs} distinct PRs monitored, effective poll interval \
                 {effective_secs}s (configured {poll_secs}s, hourly budget {budget_secs}s) — \
                 stretched by the remaining forge quota ({} requests left, window resets in {}s)",
                window.remaining,
                window.reset_in_secs
            );
        } else {
            tracing::info!(
                distinct_prs,
                effective_secs,
                poll_secs,
                "pr monitor: {distinct_prs} distinct PRs monitored, effective poll interval \
                 {effective_secs}s (configured {poll_secs}s)"
            );
        }
    }

    /// The effective debounce quiet window (`prMonitor.debounceSeconds`),
    /// clamped to [`MIN_PR_MONITOR_DEBOUNCE_SECONDS`]. Read live from the
    /// settings registry per evaluation so a config change applies to the
    /// next window; an explicit override wins when wired. Evaluated at the
    /// effective poll cadence, so a wake may arrive up to one effective
    /// interval after the window elapses.
    pub(crate) fn pr_monitor_debounce(&self) -> Duration {
        let secs = self
            .pr_monitor_debounce_seconds
            .unwrap_or_else(|| self.effective_settings().pr_monitor.debounce_seconds)
            .max(MIN_PR_MONITOR_DEBOUNCE_SECONDS);
        Duration::from_secs(secs)
    }

    /// Register (or idempotently re-arm) a monitor on `(repo, pr_number)` for
    /// `agent_id`, returning the row plus the freshly fetched checklist —
    /// `None` when the fetch was deferred under the forge rate-limit pause
    /// (see [`Services::pr_monitor_try_register`]). A re-register of an
    /// existing ACTIVE monitor never duplicates the row: it refreshes the
    /// baseline and clears any pending changes, so the agent's next wake
    /// reports only what moves from here.
    ///
    /// The direct-service convenience over [`Services::pr_monitor_try_register`]:
    /// a workspace-level refusal (another live agent already holds the PR's
    /// active monitor) surfaces as `Error::InvalidParams` naming the owner.
    /// The MCP op ([`Services::pr_monitor_start_op`]) uses the structured
    /// outcome instead so the model can act on it. An adoption from a dead
    /// owner is an ordinary success here.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidParams` when the agent is already at its monitor cap, the workspace is a plain folder, or another live agent in the workspace already monitors the PR, and propagates store or forge failures (e.g. when the PR cannot be fetched).
    pub async fn pr_monitor_register(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        repo_owner: &str,
        repo_name: &str,
        pr_number: u64,
    ) -> Result<(PrMonitor, Option<MergeRequirements>)> {
        match self
            .pr_monitor_try_register(workspace_id, agent_id, repo_owner, repo_name, pr_number)
            .await?
        {
            PrMonitorRegistration::Registered {
                monitor,
                requirements,
                ..
            } => Ok((*monitor, requirements)),
            PrMonitorRegistration::Refused(refusal) => Err(Error::InvalidParams(format!(
                "pr.monitor: {} is already monitored by agent {} in this workspace",
                monitor_label(&refusal.owner),
                refusal.owner.agent_id
            ))),
        }
    }

    /// Register (or idempotently re-arm) a monitor, or REFUSE when another
    /// LIVE agent in `workspace_id` already holds the ACTIVE monitor on the
    /// PR — one monitor per PR per workspace
    /// (`idx_pr_monitor_workspace_identity`). The refusal is decided before
    /// the forge fetch, so a refused call costs no forge request and
    /// persists nothing; the caller's OWN re-register is never refused (it
    /// re-arms).
    ///
    /// When the holder can no longer receive wakes — terminal status
    /// (`error` / `deleted` / `completed`), soft-retired, or its session row
    /// gone — the monitor is ORPHANED and the caller ADOPTS it instead
    /// (intent-hq/intent#5079): the same row is re-parented and re-armed
    /// under the caller (no second row, so the workspace-identity index
    /// holds), the outcome carries `adopted_from`, and the
    /// `prMonitor:registered` event marks the adoption. Adoption counts
    /// against the adopter's own cap exactly like a fresh registration.
    ///
    /// A LIVE holder that is the caller's DIRECT sub-agent and has SETTLED
    /// ([`Services::pr_monitor_child_settled`]: task `complete`/`cancelled`,
    /// or `RuntimeIdle` with no waiting reason other than PR monitors) is
    /// adopted the same way — parent takeover — and, unlike a dead owner,
    /// the child is woken once with a `transferred` notice naming the
    /// adopter. A grandparent, sibling, or the child itself (once the parent
    /// holds the row) is refused as before.
    ///
    /// The initial fetch is load-bearing — a forge that cannot read the PR
    /// (unsupported host, missing PR, no token) fails registration rather
    /// than persisting a monitor that could never poll — with ONE exception:
    /// forge quota exhaustion. A rate limit is transient and says nothing
    /// about the PR, so the registration is never lost to it
    /// ([`Services::fetch_registration_baseline`]): the row is persisted
    /// (or re-armed / adopted) WITHOUT a baseline — `lastSnapshot` /
    /// `baselineSnapshot` / `lastPolledAt` cleared, `lastError` naming the
    /// pause — the fetch joins the global forge rate-limit pause the sweeps
    /// share, and the outcome carries `requirements: None`; the first
    /// post-pause poll adopts the PR's state then with nothing pending
    /// (exactly the fresh-baseline semantics, delayed to the reset).
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidParams` when the agent is already at its monitor cap or the workspace is a plain folder, and propagates store or forge failures (e.g. when the PR cannot be fetched).
    pub async fn pr_monitor_try_register(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        repo_owner: &str,
        repo_name: &str,
        pr_number: u64,
    ) -> Result<PrMonitorRegistration> {
        // Plain folders have no PRs (§5.1): refuse before any forge call or
        // write, so no `prMonitor:*` event can follow.
        if self.is_plain_folder(workspace_id).await {
            return Err(crate::plain_folder::git_only_refusal("PR monitoring"));
        }
        let registration = self.pr_monitor_registration.enter(agent_id.clone());
        let _admission = registration.acquire().await;
        let _mutation = self.workspace_mutations.enter(workspace_id)?;
        let existing = self
            .store
            .find_active_pr_monitor(agent_id, repo_owner, repo_name, pr_number.cast_signed())
            .await?;
        let mut orphan = None;
        // The pre-adoption row image of a settled child's monitor: the
        // former owner is woken with the transfer notice after the adoption
        // lands (an orphan's dead owner is never woken).
        let mut transferred_from: Option<PrMonitor> = None;
        if existing.is_none() {
            match self
                .pr_monitor_holder(workspace_id, agent_id, repo_owner, repo_name, pr_number)
                .await?
            {
                Some(PrMonitorHolder::Live(refusal)) => {
                    return Ok(PrMonitorRegistration::Refused(refusal));
                }
                Some(PrMonitorHolder::Orphaned(m)) => orphan = Some(m),
                Some(PrMonitorHolder::SettledChild(m)) => {
                    transferred_from = Some(m.clone());
                    orphan = Some(m);
                }
                None => {}
            }
            // An early refusal before the forge read; the write below
            // counts again under the agent's quota lock, so two processes
            // that both pass here still admit one monitor between them.
            let cap = self.pr_monitor_max_per_agent();
            let active = self
                .store
                .list_pr_monitors_by_agent(agent_id)
                .await?
                .into_iter()
                .filter(|m| m.state == PrMonitorState::Active)
                .count();
            if active as u64 >= u64::from(cap) {
                return Err(pr_monitor_cap_error(active as u64, cap));
            }
        }

        let sc = pr_ops::resolve_source_control(
            self.source_control.clone(),
            self.github_api_base_uri.as_deref(),
            &self.secret_source(),
        )
        .await?;
        let repo_ref = RepoRef::new(repo_owner, repo_name);
        let target = intent_core::ReviewTarget {
            repository: intent_core::RepositoryTarget {
                provider: intent_core::RepositoryProvider::Github,
                instance_base_url: "https://github.com".into(),
                project_path: format!("{repo_owner}/{repo_name}"),
            },
            kind: intent_core::RepositoryResourceKind::PullRequest,
            number: pr_number,
        };
        // A full fetch, stored for the sweep and the on-demand readers
        // (the generation bump keeps an in-flight sweep read from
        // overwriting it) — or deferred while the forge quota is exhausted.
        let fetched = self
            .fetch_registration_baseline(&sc, &repo_ref, pr_number)
            .await?;
        let now = now_iso();
        let (baseline, requirements) = match fetched {
            Some(mut snapshot) => {
                snapshot.observed_at = Some(now.clone());
                let baseline = serde_json::to_string(&snapshot).ok();
                (baseline, Some(snapshot.requirements))
            }
            None => (None, None),
        };
        let deferred = requirements.is_none();

        let mut adopted_from = None;
        let mut monitor = match existing {
            Some(m) => {
                self.rearm_pr_monitor(m, &target, baseline.clone(), &now)
                    .await?
            }
            None => None,
        };
        if monitor.is_none() {
            let mut adoptable = orphan.take();
            if transferred_from.is_some() {
                // The settled-child verdict predates the forge fetch, and
                // a child that picked up work meanwhile (a queued message,
                // a new turn, a fresh hook) never touches the monitor row,
                // so the adoption CAS below cannot see it: re-evaluate the
                // holder at the write. Only the CAS itself remains as a
                // window between this check and the re-parenting.
                adoptable = None;
                transferred_from = None;
                match self
                    .pr_monitor_holder(workspace_id, agent_id, repo_owner, repo_name, pr_number)
                    .await?
                {
                    Some(PrMonitorHolder::Live(refusal)) => {
                        return Ok(PrMonitorRegistration::Refused(refusal));
                    }
                    Some(PrMonitorHolder::Orphaned(o)) => adoptable = Some(o),
                    Some(PrMonitorHolder::SettledChild(o)) => {
                        transferred_from = Some(o.clone());
                        adoptable = Some(o);
                    }
                    None => {}
                }
            }
            if let Some(o) = adoptable {
                let from = o.agent_id.clone();
                monitor = self
                    .adopt_pr_monitor(o, agent_id, &target, baseline.clone(), &now)
                    .await?;
                adopted_from = monitor.is_some().then_some(from);
            }
        }
        if monitor.is_none() {
            // A deferred baseline is no poll: the row sorts oldest for the
            // first post-pause due-sweep. It is born with the pause stamp
            // read from the budget row; a lift landing between that read
            // and the insert is reconciled after the write
            // ([`Services::reconcile_pause_after_monitor_write`]).
            let pause = if deferred {
                self.live_pause_annotation().await
            } else {
                None
            };
            let inserted = {
                let m = PrMonitor {
                    monitor_id: PrMonitorId::new(),
                    workspace_id: workspace_id.clone(),
                    agent_id: agent_id.clone(),
                    repo_owner: repo_owner.to_string(),
                    repo_name: repo_name.to_string(),
                    pr_number: pr_number.cast_signed(),
                    state: PrMonitorState::Active,
                    last_snapshot: baseline.clone(),
                    baseline_snapshot: baseline.clone(),
                    pending_changes: Vec::new(),
                    pending_since: None,
                    last_change_at: None,
                    last_polled_at: (!deferred).then(|| now.clone()),
                    last_error: pause.clone(),
                    created_at: now.clone(),
                    updated_at: now.clone(),
                };
                let cap = self.pr_monitor_max_per_agent();
                match self
                    .store
                    .insert_qualified_pr_monitor_within_quota(
                        &m,
                        &target,
                        intent_store::MonitorTargetProvenance::LegacyGithubWriter,
                        u64::from(cap),
                    )
                    .await?
                {
                    QuotaWrite::Written => Some(m),
                    QuotaWrite::Lost => None,
                    // A concurrent register of this same PR for this agent
                    // (a retry on another process) took the last slot: that
                    // is not a new monitor, so fall through and re-arm it,
                    // as a lost insert race does.
                    QuotaWrite::Full { active } => {
                        if self
                            .store
                            .find_active_pr_monitor(
                                agent_id,
                                repo_owner,
                                repo_name,
                                pr_number.cast_signed(),
                            )
                            .await?
                            .is_none()
                        {
                            return Err(pr_monitor_cap_error(active, cap));
                        }
                        None
                    }
                }
            };
            if pause.is_some() {
                self.reconcile_pause_after_monitor_write().await;
            }
            if let Some(m) = inserted {
                monitor = Some(m);
            } else if let Some(winner) = self
                .store
                .find_active_pr_monitor(agent_id, repo_owner, repo_name, pr_number.cast_signed())
                .await?
            {
                // Lost an insert race against a concurrent register of the
                // same triple: re-arm the winner's row instead of surfacing
                // the unique-index violation (the call stays idempotent).
                monitor = self
                    .rearm_pr_monitor(winner, &target, baseline, &now)
                    .await?;
            } else {
                match self
                    .pr_monitor_holder(workspace_id, agent_id, repo_owner, repo_name, pr_number)
                    .await?
                {
                    // Lost the insert race to ANOTHER live agent's
                    // registration in this workspace: the same refusal as
                    // the pre-fetch check.
                    Some(PrMonitorHolder::Live(refusal)) => {
                        return Ok(PrMonitorRegistration::Refused(refusal));
                    }
                    // The orphan's row moved under us (a poll tick landed
                    // between the read and the adoption CAS): adopt the
                    // fresh image once more before giving up.
                    Some(PrMonitorHolder::Orphaned(o)) => {
                        transferred_from = None;
                        let from = o.agent_id.clone();
                        monitor = self
                            .adopt_pr_monitor(o, agent_id, &target, baseline, &now)
                            .await?;
                        adopted_from = monitor.is_some().then_some(from);
                    }
                    Some(PrMonitorHolder::SettledChild(o)) => {
                        transferred_from = Some(o.clone());
                        let from = o.agent_id.clone();
                        monitor = self
                            .adopt_pr_monitor(o, agent_id, &target, baseline, &now)
                            .await?;
                        adopted_from = monitor.is_some().then_some(from);
                    }
                    None => {}
                }
            }
        }
        let mut monitor = monitor.ok_or_else(|| {
            Error::Internal(
                "pr.monitor: registration raced a concurrent monitor mutation; retry".to_string(),
            )
        })?;
        if deferred {
            // A re-armed / adopted row keeps the pause annotation the pause
            // write stamped on it (the guarded write composes with it in
            // SQL); re-read so the returned image names the pause too.
            monitor = self.store.get_pr_monitor(&monitor.monitor_id).await?;
            let paused_until = self.sweep_rate_limit_paused_until().await;
            tracing::info!(
                monitor = %monitor.monitor_id,
                label = %monitor_label(&monitor),
                paused_until = ?paused_until,
                "pr monitor: forge rate limited; registered without a baseline, \
                 first poll deferred to the end of the pause"
            );
        }
        let extra = adopted_from
            .as_ref()
            .map(|from| json!({ "adoptedFrom": from }));
        self.emit_pr_monitor_event(PR_MONITOR_REGISTERED, &monitor, extra)
            .await;
        if let Some(former) = transferred_from.filter(|_| adopted_from.is_some()) {
            self.wake_former_owner_after_transfer(&former, agent_id)
                .await;
        }
        // A newly persisted active monitor on an open PR can move the
        // derived displayStatus to `pr_open`/`pr_ready` (§6.5) and raise
        // the orthogonal `waiting` flag (§5.1).
        self.maybe_emit_display_status_changed(workspace_id).await;
        self.maybe_emit_waiting_changed(workspace_id).await;
        Ok(PrMonitorRegistration::Registered {
            monitor: Box::new(monitor),
            requirements,
            adopted_from,
        })
    }

    /// The registration fetch behind [`Services::pr_monitor_try_register`]:
    /// the PR's fresh snapshot, or `None` when the fetch is DEFERRED
    /// because the forge quota is exhausted. The gate is the same global
    /// rate-limit pause the sweeps share (monorepo#2961): while it is
    /// closed the call consults the shared quota probe
    /// ([`Services::maybe_lift_rate_limit_pause`]) — exactly like a sweep
    /// tick — and fetches only if that lifts the pause; and a fetch that
    /// fails with [`Error::RateLimited`] opens (or extends) the pause
    /// ([`Services::pause_sweeps_for_rate_limit`]) instead of failing the
    /// registration. Every other forge failure propagates unchanged — the
    /// fetch stays load-bearing for "can this PR be read at all". The fetch
    /// itself is a [`PrReadPolicy::REFRESH`] read through the shared cache
    /// ([`Services::read_pr`]), so the sweep and the on-demand readers see
    /// it.
    async fn fetch_registration_baseline(
        &self,
        sc: &Arc<dyn SourceControl>,
        repo_ref: &RepoRef,
        pr_number: u64,
    ) -> Result<Option<PrMonitorSnapshot>> {
        if self.sweeps_rate_limited().await && self.maybe_lift_rate_limit_pause(sc).await.is_none()
        {
            return Ok(None);
        }
        // The baseline knows the current overlaps, so the first poll reports
        // only PRs that start overlapping after registration.
        let (read, listing) = tokio::join!(
            self.read_pr(repo_ref, pr_number, PrReadPolicy::REFRESH),
            crate::pr_overlap::listing(sc.as_ref(), repo_ref)
        );
        match read {
            Ok(entry) => {
                // Seeds the feed baseline for a new PR; on a PR other monitors
                // already watch, only the sweep may advance it (it polls every
                // sibling), so this read is an observation.
                self.seed_or_observe_pr_record(repo_ref, &entry.pr);
                self.project_monitor_queue(repo_ref, &entry).await;
                let mut baseline = entry.snapshot.materialize(None);
                if !matches!(baseline.requirements.state.as_str(), "merged" | "closed") {
                    baseline.overlapping_prs = listing
                        .as_deref()
                        .and_then(|l| {
                            crate::pr_overlap::compute(l, pr_number, &entry.pr.target_branch)
                        })
                        .map(|o| o.marks);
                }
                Ok(Some(baseline))
            }
            Err(Error::RateLimited(detail)) => {
                self.pause_sweeps_for_rate_limit(sc, &detail).await;
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// The workspace-level duplicate check behind [`Services::pr_monitor_try_register`]:
    /// `Some(holder)` when an agent OTHER than `agent_id` holds the ACTIVE
    /// monitor on `(repo, pr_number)` in `workspace_id` — [`PrMonitorHolder::Live`]
    /// (a refusal naming that owner, session name included when it has one)
    /// while the owner can still receive wakes, [`PrMonitorHolder::Orphaned`]
    /// once it cannot (terminal status, soft-retired, or session row gone;
    /// intent-hq/intent#5079), or [`PrMonitorHolder::SettledChild`] when the
    /// live owner is the caller's DIRECT sub-agent that has settled
    /// ([`Services::pr_monitor_child_settled`]). `None` when the PR is
    /// unmonitored in the workspace or the holder is the caller itself. Any
    /// other session lookup error fails closed (propagated) rather than
    /// adopting a monitor whose owner might be live.
    async fn pr_monitor_holder(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        repo_owner: &str,
        repo_name: &str,
        pr_number: u64,
    ) -> Result<Option<PrMonitorHolder>> {
        let Some(owner) = self
            .store
            .find_active_pr_monitor_in_workspace(
                workspace_id,
                repo_owner,
                repo_name,
                pr_number.cast_signed(),
            )
            .await?
        else {
            return Ok(None);
        };
        self.classify_pr_monitor_holder(owner, agent_id).await
    }

    async fn classify_pr_monitor_holder(
        &self,
        owner: PrMonitor,
        agent_id: &AgentId,
    ) -> Result<Option<PrMonitorHolder>> {
        if owner.agent_id == *agent_id {
            return Ok(None);
        }
        let session = match self.store.get_agent_session_summary(&owner.agent_id).await {
            Ok(session)
                if session.retired_at.is_some()
                    || crate::agent_ops::is_terminal_status(session.status) =>
            {
                return Ok(Some(PrMonitorHolder::Orphaned(owner)));
            }
            Ok(session) => session,
            Err(Error::NotFound(_)) => return Ok(Some(PrMonitorHolder::Orphaned(owner))),
            Err(e) => return Err(e),
        };
        let child_of_caller = session.parent_agent_id.as_ref() == Some(agent_id);
        if child_of_caller && self.pr_monitor_child_settled(&session).await {
            return Ok(Some(PrMonitorHolder::SettledChild(owner)));
        }
        let owner_agent_name = Some(session.name.clone()).filter(|n| !n.trim().is_empty());
        let watch_agent = self.sub_agent_branch(&session, agent_id).await;
        Ok(Some(PrMonitorHolder::Live(PrMonitorRefusal {
            owner,
            owner_agent_name,
            child_of_caller,
            watch_agent,
        })))
    }

    /// The agent to watch when `owner` is the caller's sub-agent at any
    /// depth: the caller's DIRECT child on `owner`'s parent chain, or, when
    /// a hop between them has finished (terminal or retired) and so cannot
    /// relay a report, the highest agent below that hop (`owner` itself at
    /// worst). `None` when `owner` is not the caller's sub-agent. Advisory
    /// only, so a broken or cyclic chain, or a failed lookup, reads as "not
    /// a sub-agent".
    async fn sub_agent_branch(
        &self,
        owner: &intent_core::AgentSession,
        caller: &AgentId,
    ) -> Option<AgentId> {
        const MAX_DEPTH: usize = 16;
        let mut watch = owner.id.clone();
        let mut chain_live = true;
        let mut parent = owner.parent_agent_id.clone();
        for _ in 0..MAX_DEPTH {
            let next = parent.take()?;
            if &next == caller {
                return Some(watch);
            }
            let session = self.store.get_agent_session_summary(&next).await.ok()?;
            chain_live &= session.retired_at.is_none()
                && !crate::agent_ops::is_terminal_status(session.status);
            parent.clone_from(&session.parent_agent_id);
            if chain_live {
                watch = next;
            }
        }
        None
    }

    /// `ws.pr.snapshot` / `ws.hook.schedule` hint: when a sub-agent of
    /// `caller` (any depth) holds the workspace's active monitor on the PR,
    /// the owner plus an instruction to watch the sub-agent for its report
    /// instead of polling. `None` when no sub-agent holds it, and on any
    /// lookup failure: the hint never fails the call it rides on.
    pub(crate) async fn pr_monitor_sub_agent_hint_op(
        &self,
        workspace_id: &WorkspaceId,
        caller: &AgentId,
        pr_number: u64,
        repo: Option<String>,
    ) -> Option<Value> {
        let (repo_owner, repo_name) = self.resolve_monitor_repo(workspace_id, repo).await.ok()?;
        let owner = self
            .store
            .find_active_pr_monitor_in_workspace(
                workspace_id,
                &repo_owner,
                &repo_name,
                pr_number.cast_signed(),
            )
            .await
            .ok()??;
        if &owner.agent_id == caller {
            return None;
        }
        let session = self
            .store
            .get_agent_session_summary(&owner.agent_id)
            .await
            .ok()?;
        if session.retired_at.is_some() || crate::agent_ops::is_terminal_status(session.status) {
            return None;
        }
        let watch = self.sub_agent_branch(&session, caller).await?;
        let name = Some(session.name.as_str()).filter(|n| !n.trim().is_empty());
        let display = owner_display(&owner, name);
        let mut hint = json!({
            "repo": format!("{repo_owner}/{repo_name}"),
            "prNumber": pr_number,
            "ownerAgentId": owner.agent_id.to_string(),
            "monitorId": owner.monitor_id,
            "watchAgentId": watch.to_string(),
            "instruction": sub_agent_report_instruction(&monitor_label(&owner), &display, &watch),
        });
        if let Some(name) = name {
            hint["ownerAgentName"] = json!(name);
        }
        Some(hint)
    }

    /// The parent-takeover predicate behind [`PrMonitorHolder::SettledChild`]:
    /// a live direct sub-agent has SETTLED when its linked task note is
    /// `complete` or `cancelled`, or when the session is `RuntimeIdle` with
    /// no waiting reason other than its active PR monitors
    /// ([`Services::agent_has_non_monitor_waiting_reason`] — the same set the
    /// idle-target watch guard consults). A child that is still running,
    /// has a queued message, an unresolved attention request, pending
    /// questions, live watches/subscriptions, or active hooks keeps its
    /// monitor. Every store probe fails CLOSED (not settled → the ordinary
    /// refusal): a takeover is a re-parenting write on a live agent's row,
    /// so uncertainty must never adopt — the shared probe counts a failed
    /// read (the pending-question read included) as waiting. Registration evaluates
    /// it twice: at the pre-fetch precheck (so a still-working child's
    /// refusal costs no forge request) and again immediately before the
    /// adoption write, since none of those waiting reasons touch the
    /// monitor row the CAS guards; the window left is the CAS itself.
    async fn pr_monitor_child_settled(&self, child: &intent_core::AgentSession) -> bool {
        if let Some(task_note_id) = child.task_note_id.as_ref() {
            match self.store.get_note(&child.workspace_id, task_note_id).await {
                Ok(note) => {
                    if matches!(
                        note.metadata.task.as_ref().map(|t| t.status),
                        Some(
                            intent_core::TaskStatus::Complete | intent_core::TaskStatus::Cancelled
                        )
                    ) {
                        return true;
                    }
                }
                Err(Error::NotFound(_)) => {}
                Err(e) => {
                    tracing::warn!(
                        agent = %child.id.0,
                        error = %e,
                        "pr monitor takeover: task note lookup failed; refusing"
                    );
                    return false;
                }
            }
        }
        if !matches!(child.status, AgentStatus::RuntimeIdle) {
            return false;
        }
        !self.agent_has_non_monitor_waiting_reason(child).await
    }

    /// The pause annotation a monitor written now is born with: the
    /// deadline of the pause in force on the sweep budget, `None` while it
    /// is open.
    async fn live_pause_annotation(&self) -> Option<String> {
        self.sweep_rate_limit_paused_until()
            .await
            .map(|until| crate::rate_limit::pause_error(Some(&until)))
    }

    /// A monitor write that carried the live pause annotation raced any
    /// pause transition that landed after the read: its bulk write ran
    /// before the row existed (or was re-armed), so the row can name a
    /// lifted pause, or a deadline later than a shorter replacement pause
    /// whose lift will spare it. Setting every annotation to the pause in
    /// force, under the budget row's lock, leaves no row naming a pause the
    /// budget does not hold.
    async fn reconcile_pause_after_monitor_write(&self) {
        self.reconcile_pr_monitor_pauses().await;
    }

    /// Adopt an ORPHANED monitor for `agent_id` (intent-hq/intent#5079): the
    /// row is re-parented and re-armed in one guarded write (baseline
    /// refreshed, pending state cleared, debounce anchors reset — the
    /// [`Services::rearm_pr_monitor`] semantics), so the adopter's first wake
    /// reports only what moves from here rather than the dead owner's
    /// backlog. Returns `None` when the guarded write loses — the row was
    /// cancelled/completed/polled/adopted concurrently — so the caller can
    /// re-read instead of clobbering. A `None` baseline is a DEFERRED
    /// registration fetch (forge rate limited): the snapshots are cleared
    /// and `lastPolledAt` is NOT stamped, so the first post-pause sweep
    /// polls the row first and adopts the PR's state then.
    async fn adopt_pr_monitor(
        &self,
        mut m: PrMonitor,
        agent_id: &AgentId,
        target: &intent_core::ReviewTarget,
        baseline: Option<String>,
        now: &str,
    ) -> Result<Option<PrMonitor>> {
        let polled_at = baseline.is_some().then_some(now);
        let pause = self.live_pause_annotation().await;
        // The adoption counts against the adopter's quota in its own write.
        let cap = self.pr_monitor_max_per_agent();
        match self
            .store
            .rearm_legacy_pr_monitor_within_quota(
                &m,
                agent_id,
                target,
                baseline.as_deref(),
                now,
                pause.as_deref(),
                u64::from(cap),
            )
            .await?
        {
            QuotaWrite::Written => {}
            QuotaWrite::Lost => return Ok(None),
            QuotaWrite::Full { active } => return Err(pr_monitor_cap_error(active, cap)),
        }
        if pause.is_some() {
            self.reconcile_pause_after_monitor_write().await;
        }
        // A restart catch-up marker ([`Services::rehydrate_pr_monitors`])
        // belongs to the dead owner's pre-restart backlog, which the fresh
        // baseline just discarded; consume it so the adopter's first change
        // is debounced like any other, not fired immediately.
        self.consume_pr_monitor_catch_up(&m.monitor_id);
        self.forget_queued_pr_monitor_wake(&m.monitor_id);
        tracing::info!(
            monitor = %m.monitor_id,
            from = %m.agent_id.0,
            to = %agent_id.0,
            label = %monitor_label(&m),
            "pr monitor: orphaned monitor adopted"
        );
        m.agent_id = agent_id.clone();
        m.last_snapshot = baseline.clone();
        m.baseline_snapshot = baseline;
        m.pending_changes = Vec::new();
        m.pending_since = None;
        m.last_change_at = None;
        m.last_polled_at = polled_at.map(str::to_string);
        m.last_error = pause;
        m.updated_at = now.to_string();
        Ok(Some(m))
    }

    /// Re-arm an existing ACTIVE monitor row for an idempotent re-register:
    /// refresh the baseline, clear the pending state, and reset the debounce
    /// anchors. Returns `None` when the guarded write loses — the row was
    /// cancelled/completed/re-registered concurrently — so the caller can
    /// fall back instead of clobbering. A `None` baseline is a DEFERRED
    /// registration fetch (forge rate limited): the snapshots are cleared
    /// and `lastPolledAt` is NOT stamped, so the first post-pause sweep
    /// polls the row first and adopts the PR's state then.
    ///
    /// A baseline read mid-blip carries the values last DELIVERED to the
    /// same owner (the emit baseline, not the latest poll): settling back at
    /// them is not news, while a change still pending reports once the read
    /// settles at it. An adoption does not carry them, since the adopter was
    /// never told them.
    async fn rearm_pr_monitor(
        &self,
        mut m: PrMonitor,
        target: &intent_core::ReviewTarget,
        baseline: Option<String>,
        now: &str,
    ) -> Result<Option<PrMonitor>> {
        let baseline = baseline.map(|b| carry_last_delivered(b, &m));
        let polled_at = baseline.is_some().then_some(now);
        let pause = self.live_pause_annotation().await;
        let updated = self
            .store
            .rearm_legacy_pr_monitor(
                &m,
                &m.agent_id,
                target,
                baseline.as_deref(),
                now,
                pause.as_deref(),
            )
            .await?;
        if !updated {
            return Ok(None);
        }
        if pause.is_some() {
            self.reconcile_pause_after_monitor_write().await;
        }
        // The re-register's checklist is the owner's latest read.
        self.forget_queued_pr_monitor_wake(&m.monitor_id);
        m.last_snapshot = baseline.clone();
        m.baseline_snapshot = baseline;
        m.pending_changes = Vec::new();
        m.pending_since = None;
        m.last_change_at = None;
        m.last_polled_at = polled_at.map(str::to_string);
        m.last_error = pause;
        m.updated_at = now.to_string();
        Ok(Some(m))
    }

    /// Monitors owned by an agent, oldest first. Cancelled rows are excluded
    /// (they are removed from the UI); completed rows are retained so merged
    /// PRs stay visible.
    pub(crate) async fn pr_monitors_for_agent(&self, agent_id: &AgentId) -> Result<Vec<PrMonitor>> {
        Ok(self
            .store
            .list_pr_monitors_by_agent(agent_id)
            .await?
            .into_iter()
            .filter(|m| m.state != PrMonitorState::Cancelled)
            .collect())
    }

    /// Monitors in a workspace, oldest first, with the same cancelled-row
    /// exclusion as the per-agent view.
    pub(crate) async fn pr_monitors_for_workspace(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<PrMonitor>> {
        Ok(self
            .store
            .list_pr_monitors_by_workspace(workspace_id)
            .await?
            .into_iter()
            .filter(|m| m.state != PrMonitorState::Cancelled)
            .collect())
    }

    /// Whether the workspace owns any ACTIVE PR monitor — a
    /// `Workspace.waiting` signal (§5.1, via
    /// [`Services::workspace_is_waiting`]): an idle agent still watching a
    /// PR via a monitor reads as waiting. (The monitored PR's own state
    /// separately feeds the displayStatus PR rungs via
    /// [`Services::workspace_monitor_pr_signals`].) SQL-filtered to active
    /// rows so the hot list/get enrichment cost is O(active monitors),
    /// never O(all monitor history in the workspace). Best-effort: a store
    /// read failure is logged and fails open to `false` (mirrors
    /// [`Services::workspace_has_active_hooks_or_script_monitors`]) so list/get emission is
    /// never wedged and activity is never fabricated.
    pub(crate) async fn workspace_has_active_pr_monitors(
        &self,
        workspace_id: &WorkspaceId,
    ) -> bool {
        match self
            .store
            .list_active_pr_monitors_by_workspace(workspace_id)
            .await
        {
            Ok(monitors) => !monitors.is_empty(),
            Err(e) => {
                tracing::warn!(
                    workspace = %workspace_id.0,
                    error = %e,
                    "active-pr-monitors displayStatus lookup failed; reads as none"
                );
                false
            }
        }
    }

    /// Probe the workspace's agent-monitored PRs for the displayStatus PR
    /// rungs (§6.5, [`MonitorPrSignals`]): ACTIVE monitors whose persisted
    /// `last_snapshot` shows the PR open/draft raise `open` (and `ready`
    /// when the snapshot says mergeable and not draft); the LATEST COMPLETED
    /// monitor raises `merged` when its final snapshot shows the PR merged.
    /// Purely snapshot-derived — no forge calls — and SQL-bounded to active
    /// rows plus the single most recently updated completed row, so the cost
    /// stays O(active monitors) even though completed rows are retained
    /// indefinitely. Best-effort: a store read failure is logged and reads
    /// as no signals (mirrors
    /// [`Services::workspace_has_active_pr_monitors`]) so list/get emission
    /// is never wedged and PR stages are never fabricated. `terminal_prs`
    /// are the workspace's own merged/closed PR copies an active monitor's
    /// open snapshot yields to ([`fold_monitor_pr_signals`]).
    pub(crate) async fn workspace_monitor_pr_signals(
        &self,
        workspace_id: &WorkspaceId,
        terminal_prs: &[&PullRequestInfo],
    ) -> MonitorPrSignals {
        match self
            .store
            .list_display_status_pr_monitors_by_workspace(workspace_id)
            .await
        {
            Ok(monitors) => fold_monitor_pr_signals(&monitors, terminal_prs),
            Err(e) => {
                tracing::warn!(
                    workspace = %workspace_id.0,
                    error = %e,
                    "monitor-pr displayStatus lookup failed; reads as no signals"
                );
                MonitorPrSignals::default()
            }
        }
    }

    /// Cancel an active monitor. `caller` is the cancelling agent
    /// (`ws.pr.unmonitor`): a non-owner is rejected and the owner gets no
    /// self-wake. The FE path (`caller = None`, `prMonitor.cancel`) cancels
    /// any monitor and notifies the owning agent that its monitor is gone.
    ///
    /// # Errors
    ///
    /// Returns `Error::NotFound` if the monitor does not exist in the workspace; `Error::InvalidParams` if the caller does not own the monitor or the monitor is not active.
    pub async fn pr_monitor_cancel(
        &self,
        workspace_id: &WorkspaceId,
        monitor_id: &PrMonitorId,
        caller: Option<&AgentId>,
    ) -> Result<PrMonitor> {
        let monitor = self.store.get_pr_monitor(monitor_id).await?;
        if &monitor.workspace_id != workspace_id {
            return Err(Error::NotFound(format!(
                "pr monitor {} not found",
                monitor_id.0
            )));
        }
        if let Some(caller) = caller {
            if caller != &monitor.agent_id {
                return Err(Error::InvalidParams(format!(
                    "pr.unmonitor: monitor {} is owned by agent {} — you can only cancel your \
                     own monitors",
                    monitor_id.0, monitor.agent_id.0
                )));
            }
        }
        if monitor.state != PrMonitorState::Active {
            return Err(Error::InvalidParams(format!(
                "pr.unmonitor: monitor {} is not active",
                monitor_id.0
            )));
        }
        // FE-cancel (no agent caller) wakes the owner with a notice;
        // owner-side cancel (`ws.pr.unmonitor`) delivers no wake.
        let notice = caller.is_none().then(|| {
            crate::harness::latest().pr_monitor_cancelled_from_app_notice(&monitor_label(&monitor))
        });
        let settlement = match notice.as_deref() {
            Some(notice) => CancelSettlement::Notify(notice),
            None => CancelSettlement::Resettle,
        };
        match self.cancel_active_pr_monitor(monitor, settlement).await? {
            Some(monitor) => Ok(monitor),
            // A concurrent cancel/complete won between our read and the
            // guarded write; the monitor is no longer active either way.
            None => Err(Error::InvalidParams(format!(
                "pr.unmonitor: monitor {} is not active",
                monitor_id.0
            ))),
        }
    }

    /// Core cancel transition shared by [`Services::pr_monitor_cancel`] and
    /// the archive sweep ([`Services::cancel_workspace_pr_monitors`]),
    /// mirroring the runtime's `HookServicesExt::cancel_active_hook`: guarded CAS write to
    /// `cancelled`, catch-up-marker removal, `prMonitor:cancelled` emit. How
    /// the owner's deferred completion watches settle is the caller's
    /// [`CancelSettlement`] choice. Ends with the transition-only
    /// displayStatus recompute (§6.5). Returns `Ok(None)` when a concurrent
    /// cancel/complete won the CAS — the monitor is no longer active either
    /// way. The caller must have verified the monitor is ACTIVE.
    async fn cancel_active_pr_monitor(
        &self,
        mut monitor: PrMonitor,
        settlement: CancelSettlement<'_>,
    ) -> Result<Option<PrMonitor>> {
        let now = now_iso();
        if !self
            .store
            .update_pr_monitor_state(&monitor.monitor_id, PrMonitorState::Cancelled, &now)
            .await?
        {
            return Ok(None);
        }
        monitor.state = PrMonitorState::Cancelled;
        monitor.updated_at = now;
        self.pr_monitor_catch_up
            .lock()
            .unwrap()
            .remove(&monitor.monitor_id);
        // A queued change wake stays queued; nothing later replaces it.
        self.forget_queued_pr_monitor_wake(&monitor.monitor_id);
        self.emit_pr_monitor_event(PR_MONITOR_CANCELLED, &monitor, None)
            .await;
        match settlement {
            CancelSettlement::Notify(notice) => {
                self.wake_pr_monitor_owner(&monitor, notice, "cancelled")
                    .await;
            }
            CancelSettlement::Resettle => {
                self.resettle_owner_after_pr_monitor_terminal(&monitor)
                    .await;
            }
            CancelSettlement::Deferred => {}
        }
        // A cancelled monitor's open-PR signal lapses — the derived
        // displayStatus can drop off `pr_open`/`pr_ready` (§6.5) — and the
        // last active monitor settling drops the `waiting` flag (§5.1);
        // best-effort, transition-only emission.
        self.maybe_emit_display_status_changed(&monitor.workspace_id)
            .await;
        self.maybe_emit_waiting_changed(&monitor.workspace_id).await;
        Ok(Some(monitor))
    }

    /// Archive sweep (`workspace.archive`): cancel every ACTIVE PR monitor
    /// in the workspace through the shared cancel transition
    /// ([`Services::cancel_active_pr_monitor`]), mirroring the hook sweep
    /// (the runtime's `HookServicesExt::cancel_workspace_hooks`) — state persisted to
    /// `cancelled`, `prMonitor:cancelled` emitted, waiting recomputed
    /// (§5.1). Each cancel is SILENT (no per-monitor wake) and DEFERRED
    /// ([`CancelSettlement::Deferred`]: no per-item completion backstop
    /// either): the cancelled monitors are returned grouped by owner as
    /// `(label, monitor_id)` pairs, and the archive tail
    /// ([`crate::Services::notify_owners_of_archived_watches`]) folds them
    /// with the swept hooks into ONE consolidated notice per agent and only
    /// THEN runs the backstop, so a deferred completion watch on the owner
    /// stays armed behind the queued notice.
    /// Terminal monitors are untouched, and unarchive does NOT resurrect
    /// cancelled monitors — the notice tells the owner to re-register if the
    /// PR still matters. Best-effort per monitor: a store failure is logged
    /// and the sweep moves on — archiving must not fail because one monitor
    /// row would not update.
    pub(crate) async fn cancel_workspace_pr_monitors(
        &self,
        workspace_id: &WorkspaceId,
    ) -> BTreeMap<AgentId, Vec<(String, PrMonitorId)>> {
        let mut cancelled: BTreeMap<AgentId, Vec<(String, PrMonitorId)>> = BTreeMap::new();
        let monitors = match self
            .store
            .list_active_pr_monitors_by_workspace(workspace_id)
            .await
        {
            Ok(monitors) => monitors,
            Err(e) => {
                tracing::warn!(
                    workspace = %workspace_id.0,
                    error = %e,
                    "archive pr-monitor sweep: monitor list failed; skipping"
                );
                return cancelled;
            }
        };
        for monitor in monitors {
            let monitor_id = monitor.monitor_id.clone();
            match self
                .cancel_active_pr_monitor(monitor, CancelSettlement::Deferred)
                .await
            {
                Ok(Some(monitor)) => cancelled
                    .entry(monitor.agent_id.clone())
                    .or_default()
                    .push((monitor_label(&monitor), monitor.monitor_id)),
                // A concurrent cancel/complete won the CAS between the list
                // read and the guarded write; no longer active either way,
                // and not this sweep's to report.
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(
                        workspace = %workspace_id.0,
                        monitor = %monitor_id.0,
                        error = %e,
                        "archive pr-monitor sweep: cancel failed; continuing"
                    );
                }
            }
        }
        cancelled
    }

    /// Retire sweep (`ws.agent.retire`): cancel every ACTIVE PR monitor
    /// owned by the retiring agent through the shared cancel transition
    /// ([`Services::cancel_active_pr_monitor`]), mirroring the hook sweep
    /// (the runtime's `HookServicesExt::cancel_agent_hooks`) — state persisted to `cancelled`,
    /// `prMonitor:cancelled` emitted, waiting recomputed (§5.1). NO wake
    /// notice: the owner retired itself and is inert, so parking a notice
    /// in its queue is noise (the backstop in `cancel_active_pr_monitor`
    /// settles any deferred watches directly). Restore does NOT resurrect
    /// cancelled monitors (mirrors the unarchive precedent) — the agent
    /// re-registers if the PR still matters. Best-effort per monitor: a
    /// store failure is logged and the sweep moves on — retiring must not
    /// fail because one monitor row would not update.
    pub(crate) async fn cancel_agent_pr_monitors(&self, agent_id: &AgentId) {
        let monitors = match self.store.list_active_pr_monitors_by_agent(agent_id).await {
            Ok(monitors) => monitors,
            Err(e) => {
                tracing::warn!(
                    agent = %agent_id.0,
                    error = %e,
                    "retire pr-monitor sweep: monitor list failed; skipping"
                );
                return;
            }
        };
        for monitor in monitors {
            let monitor_id = monitor.monitor_id.clone();
            // `Ok(None)` = a concurrent cancel/complete won the CAS between
            // the list read and the guarded write; no longer active either way.
            if let Err(e) = self
                .cancel_active_pr_monitor(monitor, CancelSettlement::Resettle)
                .await
            {
                tracing::warn!(
                    agent = %agent_id.0,
                    monitor = %monitor_id.0,
                    error = %e,
                    "retire pr-monitor sweep: cancel failed; continuing"
                );
            }
        }
    }

    /// Deliver a monitor's pending consolidated wake right now, bypassing the
    /// remaining debounce window, and reset the debounce state. A no-op
    /// (`Ok(false)`) when nothing is pending.
    pub(crate) async fn pr_monitor_flush(
        &self,
        workspace_id: &WorkspaceId,
        monitor_id: &PrMonitorId,
    ) -> Result<bool> {
        let monitor = self.store.get_pr_monitor(monitor_id).await?;
        if &monitor.workspace_id != workspace_id {
            return Err(Error::NotFound(format!(
                "pr monitor {} not found",
                monitor_id.0
            )));
        }
        if monitor.state != PrMonitorState::Active || monitor.pending_changes.is_empty() {
            return Ok(false);
        }
        self.emit_pending_changes(&monitor).await
    }

    /// `check: true` variant of [`Services::pr_monitor_flush`]: first re-poll
    /// the one monitor on demand — fresh shared snapshot, recomputed
    /// coalesced pending set against the emit baseline, persisted through
    /// the same guarded CAS write as the sweep, terminalizing if the PR
    /// merged/closed — then deliver whatever is pending immediately,
    /// bypassing the debounce window. `Ok(false)` with no wake when the
    /// re-poll finds nothing changed vs. the emit baseline. A forge fetch
    /// failure records `lastError` (like a sweep poll) and propagates the
    /// error.
    pub(crate) async fn pr_monitor_check_and_flush(
        &self,
        workspace_id: &WorkspaceId,
        monitor_id: &PrMonitorId,
    ) -> Result<bool> {
        let monitor = self.store.get_pr_monitor(monitor_id).await?;
        if &monitor.workspace_id != workspace_id {
            return Err(Error::NotFound(format!(
                "pr monitor {} not found",
                monitor_id.0
            )));
        }
        if monitor.state != PrMonitorState::Active {
            return Ok(false);
        }
        let sc = pr_ops::resolve_source_control(
            self.source_control.clone(),
            self.github_api_base_uri.as_deref(),
            &self.secret_source(),
        )
        .await?;
        let repo_ref = monitor.repo();
        let monitored = self.monitored_pr_keys().await;
        // A full fetch, stored for the sweep and the on-demand readers.
        let shared = match read_pr_via(
            sc.as_ref(),
            &repo_ref,
            monitor.pr_number.cast_unsigned(),
            &self.pr_cache,
            PrReadPolicy::REFRESH,
            &monitored,
        )
        .await
        {
            Ok(entry) => {
                // A check-now polls only this monitor, so it must not advance
                // the baseline its sibling monitors (other workspaces) rely on.
                self.seed_or_observe_pr_record(&repo_ref, &entry.pr);
                self.project_monitor_queue(&repo_ref, &entry).await;
                entry.snapshot
            }
            Err(e) => {
                self.record_pr_monitor_error(&monitor, &e.to_string()).await;
                return Err(e);
            }
        };
        // The poll itself can deliver the wake (the terminal final wake, or
        // a debounce window that had already elapsed).
        let overlaps = self
            .read_monitor_overlaps(
                sc.as_ref(),
                &repo_ref,
                monitor.pr_number.cast_unsigned(),
                &shared,
                &mut OverlapListings::new(),
            )
            .await;
        if self
            .poll_one_pr_monitor(&monitor, &shared, overlaps.as_ref())
            .await?
        {
            return Ok(true);
        }
        // Otherwise flush the recomputed pending set (if any) immediately.
        let monitor = self.store.get_pr_monitor(monitor_id).await?;
        if monitor.state != PrMonitorState::Active || monitor.pending_changes.is_empty() {
            return Ok(false);
        }
        self.emit_pending_changes(&monitor).await
    }

    /// Spawn the ONE centralized poll loop: every `[prMonitor] pollSeconds`
    /// (re-read each tick), poll the DUE active monitors — each PR on its
    /// effective interval, at most a capped subset per tick (see the module
    /// docs). Returns the task handle so the composition root can
    /// hold/abort it.
    #[must_use]
    /// # Panics
    /// Panics if the monitor control mutex is poisoned.
    pub fn spawn_pr_monitor_loop(&self) -> tokio::task::JoinHandle<()> {
        let services = self.clone();
        let (sender, mut controls) = tokio::sync::mpsc::channel::<
            crate::repository_native_wire::monitor::flush::Command,
        >(32);
        let installed = {
            let mut current = self.review_monitor_controls.lock().unwrap();
            if current.as_ref().is_some_and(|sender| !sender.is_closed()) {
                false
            } else {
                *current = Some(sender);
                true
            }
        };
        intent_core::spawn_daemon(async move {
            if !installed {
                return;
            }
            let mut next = tokio::time::Instant::now() + services.pr_monitor_poll_interval();
            loop {
                tokio::select! {
                    biased;
                    () = services.settings_tasks.closed() => break,
                    () = tokio::time::sleep_until(next) => {
                        services.poll_due_pr_monitors().await;
                        next = tokio::time::Instant::now() + services.pr_monitor_poll_interval();
                    }
                    // Another read saw a monitored PR move: poll it now. The
                    // due-sweep picks only the marked PRs (everything else is
                    // still fresh), so the regular cadence is unchanged.
                    () = services.pr_monitor_kick.notified() => {
                        services.poll_due_pr_monitors().await;
                    }
                    Some(command) = controls.recv() => command.run().await,
                }
            }
        })
    }

    /// One pass over every active monitor, regardless of freshness.
    ///
    /// `pub` so integration tests can drive a deterministic single sweep
    /// instead of racing [`Self::spawn_pr_monitor_loop`]'s timer; the loop
    /// itself goes through [`Self::poll_due_pr_monitors`], which also skips
    /// monitors polled within the current interval.
    pub async fn poll_pr_monitors(&self) {
        self.sweep_pr_monitors(false).await;
    }

    /// The loop-driven sweep: like [`Self::poll_pr_monitors`] but skips
    /// PRs whose oldest sibling `lastPolledAt` is fresher than the
    /// **effective** poll interval — typically a PR whose monitor was just
    /// registered or re-registered, whose registration fetch already stamped
    /// a current baseline — and fetches at most
    /// [`pr_monitor_fetches_per_tick`] distinct due PRs, oldest
    /// `lastPolledAt` first, so the rest roll over to later ticks. A due PR
    /// polls EVERY sibling monitor on it. Catch-up-marked monitors (boot
    /// rehydration) skip the freshness check for their first post-restart
    /// attempt and sort first.
    ///
    /// `pub` for the same reason as [`Self::poll_pr_monitors`]: integration
    /// tests drive one deterministic due-sweep instead of racing the loop's
    /// timer.
    pub async fn poll_due_pr_monitors(&self) {
        self.sweep_pr_monitors(true).await;
    }

    /// Age every cache entry by `by` (both its full-fetch and confirmed
    /// stamps), so a test can cross [`PR_MONITOR_MAX_CHEAP_AGE`],
    /// [`PR_CACHE_MAX_IDLE`] or a `Serve` window without sleeping.
    #[cfg(test)]
    pub(crate) fn backdate_pr_cache(&self, by: Duration) {
        backdate_pr_cache(&self.pr_cache, by);
    }

    /// The number of PRs the cache currently holds a full read for.
    #[cfg(test)]
    pub(crate) fn pr_cache_len(&self) -> usize {
        pr_cache_len(&self.pr_cache)
    }

    /// One sweep over the active monitors. Per-monitor failures are logged
    /// and persisted as `lastError` — a forge outage must never kill the
    /// loop or terminalize a monitor.
    ///
    /// Forge fetches are deduplicated per distinct `(repo, pr)` WITHIN the
    /// sweep: the first monitor on a PR fetches its shared snapshot, every
    /// sibling monitor reuses it and diffs against its own baseline. A
    /// failed fetch is cached the same way and recorded on each affected
    /// monitor, so an unreachable PR costs one fetch attempt per tick, not
    /// one per monitor.
    ///
    /// Across sweeps, each fetch goes through the shared PR cache
    /// ([`PrReadPolicy::Poll`]): `get_pr` is always issued, and the
    /// sub-reads are skipped while the PR's change fingerprint is unchanged
    /// (bounded by [`PR_MONITOR_MAX_CHEAP_POLLS`] and
    /// [`PR_MONITOR_MAX_CHEAP_AGE`]), so a quiet PR costs one forge call per
    /// poll instead of five or six. The tick opens with the cache's
    /// retention pass ([`prune_pr_cache`]) against the active monitors.
    ///
    /// The sweep honours the global forge rate-limit gate shared with the
    /// PR-refresh and git-root sweeps (monorepo#2961): while the gate is
    /// paused the tick consults the shared quota probe
    /// ([`Services::maybe_lift_rate_limit_pause`]) and, unless that lifts
    /// the pause early, is skipped before any forge call (no `lastError`
    /// churn; catch-up markers survive for the post-pause sweep), and a
    /// fetch that fails with [`Error::RateLimited`] opens the pause — which
    /// annotates `lastError` with the pause on every active monitor, this
    /// sweep's and every other workspace's alike, keeping any genuine error
    /// a monitor recorded earlier in the tick — and stops fetching further
    /// PRs in this sweep; monitors not yet reached keep their baseline and
    /// `lastPolledAt`. The shared gate is re-consulted
    /// before EVERY vacant-cache fetch, not just at the top of the sweep, so
    /// a pause opened mid-sweep by a sibling sweep (PR refresh, git roots)
    /// stops this sweep's remaining fetches too.
    ///
    /// With the gate open, a due-sweep tick spends the same single probe on
    /// the cadence instead ([`Services::pr_monitor_quota_window`]): the
    /// effective interval is stretched ahead of exhaustion so the projected
    /// spend to the window's reset stays within `prMonitor.quotaSharePercent`
    /// of the remaining quota ([`plan_quota_cadence`]) — or, once that share
    /// cannot pay for one fetch, nothing is polled until the window resets. A tick
    /// that lifted the pause reuses the lift's probe — one probe per tick
    /// either way; a full sweep (`skip_fresh == false`) plans no cadence and
    /// spends none.
    async fn sweep_pr_monitors(&self, skip_fresh: bool) {
        self.sweep_pr_monitors_scoped(if skip_fresh {
            SweepScope::Due
        } else {
            SweepScope::All
        })
        .await;
    }

    /// The `agent:idle` nudge: poll the workspace's active monitors whose
    /// `lastPolledAt` is at least `min_age_secs` old (or missing) through
    /// the due-sweep lanes, skipping fresher ones. Freshness is per PR: a PR
    /// any workspace's monitor polled within `min_age_secs` is skipped, and a
    /// nudged PR's fetch also refreshes other workspaces' stale monitors on
    /// it (legacy lane). The shared rate-limit
    /// gate, the quota-share deferral, and the debounced wake delivery all
    /// apply exactly as on a loop tick; only the idle-tier cadence and the
    /// per-tick fetch cap are replaced by the minimum age, because the
    /// workspace was just active.
    pub(crate) async fn nudge_workspace_pr_monitors(
        &self,
        workspace_id: &WorkspaceId,
        min_age_secs: u64,
    ) {
        self.sweep_pr_monitors_scoped(SweepScope::Nudge {
            workspace_id: workspace_id.clone(),
            min_age_secs,
        })
        .await;
    }

    async fn sweep_pr_monitors_scoped(&self, scope: SweepScope) {
        let services = self.clone();
        if let Some(owner) =
            self.store_tasks
                .spawn_draining(intent_sourcecontrol::traffic::inherit_context(async move {
                    intent_sourcecontrol::traffic::with_caller(
                        intent_sourcecontrol::traffic::Caller::PrMonitor,
                        services.sweep_pr_monitors_accounted(scope),
                    )
                    .await;
                }))
        {
            if let Err(error) = owner.await {
                tracing::error!(%error, "PR monitor sweep failed");
            }
        }
    }

    async fn sweep_pr_monitors_accounted(&self, scope: SweepScope) {
        // Each configured connection owns its own in-flight lane. The periodic
        // loop never waits for GitLab before allowing another GitHub tick.
        let services = self.clone();
        let qualified_scope = scope.clone();
        let qualified = self.store_tasks.spawn_draining(async move {
            services
                .sweep_qualified_pr_monitors_scoped(
                    &qualified_scope,
                    time::OffsetDateTime::now_utc(),
                )
                .await;
        });
        self.sweep_legacy_pr_monitors_accounted(&scope).await;
        // Explicit deterministic sweeps await both lanes; the recurring loop
        // leaves its bounded qualified fetch with the finite-task supervisor.
        if !matches!(scope, SweepScope::Due) {
            if let Some(qualified) = qualified {
                let _ = qualified.await;
            }
        }
    }

    async fn sweep_legacy_pr_monitors_accounted(&self, scope: &SweepScope) {
        // Hold the lane through load, selection and every poll, so the
        // freshness each sweep reads cannot be invalidated by another sweep
        // polling the same monitors meanwhile. A nudge never waits: a running
        // sweep already covers whatever is due.
        let _lane = if matches!(scope, SweepScope::Nudge { .. }) {
            let Ok(lane) = (*self.legacy_pr_monitor_poll_lane).clone().try_lock_owned() else {
                return;
            };
            lane
        } else {
            (*self.legacy_pr_monitor_poll_lane)
                .clone()
                .lock_owned()
                .await
        };
        let mut probed = None;
        if self.sweeps_rate_limited().await {
            let lifted = match pr_ops::resolve_source_control(
                self.source_control.clone(),
                self.github_api_base_uri.as_deref(),
                &self.secret_source(),
            )
            .await
            {
                Ok(sc) => self.maybe_lift_rate_limit_pause(&sc).await,
                Err(_) => None,
            };
            if lifted.is_none() {
                tracing::debug!("pr monitor sweep: forge rate limit pause active; skipping tick");
                return;
            }
            probed = lifted;
        }
        let monitors = match self.store.load_active_qualified_pr_monitors().await {
            Ok(monitors) => monitors
                .into_iter()
                .filter(|row| {
                    matches!(
                        row.target(),
                        intent_store::PersistedMonitorTarget::Resolved {
                            provenance: intent_store::MonitorTargetProvenance::LegacyGithubWriter,
                            ..
                        }
                    )
                })
                .map(|row| row.monitor().clone())
                .collect::<Vec<_>>(),
            Err(e) => {
                tracing::warn!(error = %e, "pr monitor sweep: load failed; skipping tick");
                return;
            }
        };
        let monitored: HashSet<PrKey> = monitors.iter().map(pr_key).collect();
        prune_pr_cache(&self.pr_cache, &monitored);
        self.pr_monitor_feed.lock().unwrap().retain(&monitored);
        if monitors.is_empty() {
            return;
        }
        let sc = match pr_ops::resolve_source_control(
            self.source_control.clone(),
            self.github_api_base_uri.as_deref(),
            &self.secret_source(),
        )
        .await
        {
            Ok(sc) => sc,
            Err(e) => {
                tracing::debug!(error = %e, "pr monitor sweep: no source control; skipping tick");
                return;
            }
        };
        let monitors = match scope {
            SweepScope::All => monitors,
            SweepScope::Due => {
                let quota = self.pr_monitor_quota_window(&sc, probed).await;
                self.select_due_pr_monitors(monitors, quota, time::OffsetDateTime::now_utc())
                    .await
            }
            SweepScope::Nudge {
                workspace_id,
                min_age_secs,
            } => {
                let now = time::OffsetDateTime::now_utc();
                // Cheap pre-check before spending the shared quota probe.
                if !monitors.iter().any(|m| {
                    &m.workspace_id == workspace_id
                        && !polled_within(m.last_polled_at.as_deref(), *min_age_secs, now)
                }) {
                    return;
                }
                let quota = self.pr_monitor_quota_window(&sc, probed).await;
                self.select_due_pr_monitors_scoped(
                    monitors,
                    quota,
                    now,
                    Some((workspace_id, *min_age_secs)),
                )
                .await
            }
        };
        let mut shared: HashMap<PrKey, std::result::Result<SharedPrSnapshot, String>> =
            HashMap::new();
        let mut listings = OverlapListings::new();
        let mut rate_limited = false;
        let mut budget_spent = false;
        for monitor in monitors {
            let key = pr_key(&monitor);
            // The shared forge budget ran dry this tick: PRs not fetched
            // yet stay untouched (no `lastError`) and are due next tick.
            if !shared.contains_key(&key) && budget_spent {
                continue;
            }
            // The pause opened mid-sweep — by this sweep's own fetch or by
            // any other process sharing the budget: PRs not fetched yet stay
            // untouched until the pause window elapses.
            if !shared.contains_key(&key) && (rate_limited || self.sweeps_rate_limited().await) {
                if !rate_limited {
                    tracing::debug!(
                        "pr monitor sweep: forge rate limit pause opened mid-sweep; skipping remaining fetches"
                    );
                    rate_limited = true;
                }
                continue;
            }
            // Single-flight across processes; see `poll_lease`.
            let Some(lease) = self.take_monitor_poll_lease(&monitor).await else {
                continue;
            };
            let poll = async {
                let fetched = match shared.entry(key.clone()) {
                    std::collections::hash_map::Entry::Occupied(entry) => {
                        intent_sourcecontrol::traffic::record_reuse(
                            intent_sourcecontrol::traffic::Operation::PrDetail,
                            intent_sourcecontrol::traffic::Reuse::CacheHit,
                        );
                        entry.get().clone()
                    }
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        // One poll's reads come out of the shared forge
                        // budget; the take also sees a pause another sweep
                        // or process opened while the lease was taken.
                        let reservation = match self
                            .take_sweep_budget(crate::forge_budget::PR_MONITOR_POLL_COST)
                            .await
                        {
                            crate::forge_budget::SweepBudget::Granted(reservation) => reservation,
                            crate::forge_budget::SweepBudget::Wait(wait) => {
                                tracing::debug!(
                                    wait_secs = wait.as_secs(),
                                    "pr monitor sweep: forge budget spent; deferring remaining fetches"
                                );
                                budget_spent = true;
                                return;
                            }
                            crate::forge_budget::SweepBudget::Paused => {
                                rate_limited = true;
                                return;
                            }
                        };
                        let repo_ref = monitor.repo();
                        // Clear an observation mark before the fetch: a read that
                        // sees the PR move while this fetch is in flight marks it
                        // again (the baseline is still the pre-fetch state), so
                        // a merge racing the fetch is polled on the next tick.
                        let observed = self.pr_monitor_feed.lock().unwrap().take(&key);
                        // The timeout is defense in depth above the client-level
                        // network timeouts: a fetch that pends indefinitely maps
                        // to an error (recorded as `lastError` below) instead of
                        // wedging the sweep for every other monitor.
                        let attempts = reservation.attempts();
                        let admission: intent_sourcecontrol::request_budget::Admission = {
                            let attempts = attempts.clone();
                            let owner = self.clone();
                            Arc::new(move || {
                                if owner.forge_pause_seen_in_force() {
                                    return false;
                                }
                                attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                true
                            })
                        };
                        let (read, refused) =
                            intent_sourcecontrol::request_budget::with_admission_tracking(
                                admission,
                                tokio::time::timeout(
                                    self.pr_monitor_fetch_timeout,
                                    read_pr_via(
                                        sc.as_ref(),
                                        &repo_ref,
                                        monitor.pr_number.cast_unsigned(),
                                        &self.pr_cache,
                                        PrReadPolicy::Poll,
                                        &monitored,
                                    ),
                                ),
                            )
                            .await;
                        reservation.settle().await;
                        // The admission check refused an attempt: a pause
                        // this process saw opened mid-read. That is the
                        // pause, not a forge failure — leave the row (and its
                        // siblings) untouched, as for a pause seen before
                        // the fetch, so the monitor stays due.
                        if refused && !matches!(read, Ok(Ok(_))) {
                            if observed {
                                self.pr_monitor_feed.lock().unwrap().restore(key);
                            }
                            rate_limited = true;
                            return;
                        }
                        let fetched = match read {
                            Ok(Err(Error::RateLimited(detail))) => {
                                self.pause_sweeps_for_rate_limit(&sc, &detail).await;
                                rate_limited = true;
                                Err(self.rate_limit_pause_error().await)
                            }
                            Ok(Ok(read)) => {
                                self.pr_monitor_feed
                                    .lock()
                                    .unwrap()
                                    .record_poll(key.clone(), &read.pr);
                                self.project_monitor_queue(&repo_ref, &read).await;
                                Ok(read.snapshot)
                            }
                            Ok(Err(error)) => Err(error.to_string()),
                            Err(_) => Err(format!(
                                "PR fetch timed out after {:?}",
                                self.pr_monitor_fetch_timeout
                            )),
                        };
                        if observed && fetched.is_err() {
                            self.pr_monitor_feed.lock().unwrap().restore(key);
                        }
                        entry.insert(fetched).clone()
                    }
                };
                match fetched {
                    Ok(snapshot) => {
                        let overlaps = self
                            .read_monitor_overlaps(
                                sc.as_ref(),
                                &monitor.repo(),
                                monitor.pr_number.cast_unsigned(),
                                &snapshot,
                                &mut listings,
                            )
                            .await;
                        if let Err(e) = self
                            .poll_one_pr_monitor(&monitor, &snapshot, overlaps.as_ref())
                            .await
                        {
                            tracing::warn!(
                                monitor = %monitor.monitor_id.0,
                                error = %e,
                                "pr monitor poll failed; will retry next tick"
                            );
                        }
                    }
                    Err(error) => {
                        // A forge error records `lastError` without touching the
                        // baseline — the next tick retries against the same
                        // baseline, so a transient outage never fabricates or
                        // loses a change (backoff is the poll interval itself).
                        self.record_pr_monitor_error(&monitor, &error).await;
                    }
                }
            };
            lease.guard_writes(poll).await;
            lease.release(&self.store).await;
            tokio::time::sleep(crate::SWEEP_INTER_WORKSPACE_PAUSE).await;
        }
    }

    /// The due-sweep selection: compute the effective per-PR interval from
    /// the distinct active PR count (siblings on one PR count once) — the
    /// hourly-budget cadence, stretched further when the remaining forge
    /// quota (`quota`, this tick's probe) would not cover the projected
    /// spend to the window's reset — then keep the oldest-polled due PRs —
    /// every sibling monitor included — up to this tick's fetch cap
    /// ([`select_due_pr_monitors`]). When the quota share cannot pay for
    /// one fetch the tick selects NOTHING: the deferral is decided here,
    /// before the stale-anchor and catch-up rules, so neither an old
    /// `lastPolledAt` nor a catch-up marker spends against an exhausted
    /// window; both are honoured on the first tick after the reset. The
    /// fetch cap is likewise zero while a stretched interval's fetch
    /// spacing has not elapsed since the newest poll
    /// ([`pr_monitor_fetches_per_tick`]), so a stale or catch-up backlog
    /// drains within the planned budget instead of one PR per tick.
    async fn select_due_pr_monitors(
        &self,
        monitors: Vec<PrMonitor>,
        quota: Option<QuotaWindow>,
        now: time::OffsetDateTime,
    ) -> Vec<PrMonitor> {
        self.select_due_pr_monitors_scoped(monitors, quota, now, None)
            .await
    }

    /// [`Self::select_due_pr_monitors`], optionally narrowed to one
    /// workspace's monitors for the `agent:idle` nudge: `nudge` replaces only
    /// the workspace's idle-tier interval with its minimum age. The hourly
    /// budget and quota cadence, the quota deferral, the catch-up rule, and
    /// the per-tick fetch cap (with its spacing hold) are still computed over
    /// every active monitor, so a nudge never polls a PR sooner than the
    /// global budget allows.
    async fn select_due_pr_monitors_scoped(
        &self,
        monitors: Vec<PrMonitor>,
        quota: Option<QuotaWindow>,
        now: time::OffsetDateTime,
        nudge: Option<(&WorkspaceId, u64)>,
    ) -> Vec<PrMonitor> {
        let distinct_prs = monitors.iter().map(pr_key).collect::<HashSet<_>>().len();
        let poll_secs = self.pr_monitor_poll_interval().as_secs();
        let budget_secs = effective_pr_monitor_interval_secs(
            distinct_prs,
            poll_secs,
            self.pr_monitor_hourly_request_budget(),
        );
        let effective_secs = match plan_quota_cadence(
            distinct_prs,
            poll_secs,
            quota,
            self.pr_monitor_quota_share_percent(),
        ) {
            Some(QuotaCadence::DeferUntilReset { .. }) => {
                if let Some(window) = quota {
                    self.note_pr_monitor_deferral(distinct_prs, window);
                }
                return Vec::new();
            }
            Some(QuotaCadence::Interval(quota_secs)) => quota_secs.max(budget_secs),
            None => budget_secs,
        };
        self.note_pr_monitor_cadence(distinct_prs, effective_secs, poll_secs, budget_secs, quota);
        let interval = time::Duration::seconds(effective_secs.cast_signed());
        // The spacing hold is global: measured over every active monitor.
        let newest_anchor_age_secs = monitors
            .iter()
            .filter_map(|m| m.last_polled_at.as_deref().and_then(parse_iso))
            .max()
            .map(|at| u64::try_from((now - at).whole_seconds()).unwrap_or(0));
        let (monitors, intervals) = if let Some((workspace_id, min_age_secs)) = nudge {
            // The minimum age is a hard floor per PR across workspaces: a PR
            // any sibling monitor polled inside it is skipped (every stamp
            // kept), and a nudged PR carries EVERY sibling monitor — all
            // stale by construction — so the shared fetch leaves aligned
            // stamps and neither the next due sweep nor another workspace's
            // nudge fetches the PR again within the floor. No catch-up
            // marker can win the nudge's fetch.
            let fresh_prs: HashSet<PrKey> = monitors
                .iter()
                .filter(|m| polled_within(m.last_polled_at.as_deref(), min_age_secs, now))
                .map(pr_key)
                .collect();
            let nudged_prs: HashSet<PrKey> = monitors
                .iter()
                .filter(|m| &m.workspace_id == workspace_id)
                .map(pr_key)
                .filter(|key| !fresh_prs.contains(key))
                .collect();
            let monitors: Vec<_> = monitors
                .into_iter()
                .filter(|m| nudged_prs.contains(&pr_key(m)))
                .collect();
            let intervals = HashMap::from([(workspace_id.clone(), min_age_secs)]);
            (monitors, intervals)
        } else {
            let workspace_ids: Vec<_> = monitors
                .iter()
                .map(|m| m.workspace_id.clone())
                .collect::<HashSet<_>>()
                .into_iter()
                .collect();
            match self
                .workspace_automatic_check_intervals(&workspace_ids, now)
                .await
            {
                Ok(intervals) => (monitors, intervals),
                Err(error) => {
                    tracing::warn!(%error, "pr monitor activity read failed; skipping tick");
                    return Vec::new();
                }
            }
        };
        let catch_up = self.pr_monitor_catch_up.lock().unwrap().clone();
        let candidates: Vec<DueCandidate> = monitors
            .into_iter()
            .map(|monitor| DueCandidate {
                anchor: monitor.last_polled_at.as_deref().and_then(parse_iso),
                catch_up: nudge.is_none() && catch_up_unattempted(&monitor, &catch_up),
                observed: nudge.is_none()
                    && self
                        .pr_monitor_feed
                        .lock()
                        .unwrap()
                        .is_changed(&pr_key(&monitor)),
                interval: time::Duration::seconds(
                    i64::try_from(
                        intervals
                            .get(&monitor.workspace_id)
                            .copied()
                            .unwrap_or(poll_secs),
                    )
                    .unwrap_or(i64::MAX),
                ),
                monitor,
            })
            .collect();
        select_due_pr_monitors(
            candidates,
            now,
            interval,
            pr_monitor_fetches_per_tick(
                distinct_prs,
                poll_secs,
                effective_secs,
                newest_anchor_age_secs,
            ),
        )
    }

    /// The open PRs overlapping a monitored PR. Each repository's listing
    /// is read at most once per sweep (`listings`), on top of the shared
    /// cache ([`intent_sourcecontrol::open_pr_files_cache`]), so a failing or
    /// hanging listing costs one bounded attempt per sweep, not one per
    /// monitor. `None` — unknown, so the monitor keeps its last known set —
    /// for a PR that is no longer open, while the rate-limit pause is
    /// closed, or on any failure.
    async fn read_monitor_overlaps(
        &self,
        sc: &dyn SourceControl,
        repo: &RepoRef,
        number: u64,
        shared: &SharedPrSnapshot,
        listings: &mut OverlapListings,
    ) -> Option<crate::pr_overlap::Overlaps> {
        if matches!(shared.requirements.state.as_str(), "merged" | "closed")
            || self.sweeps_rate_limited().await
        {
            return None;
        }
        let base = shared.base_ref.as_deref()?;
        if !listings.contains_key(repo) {
            let listing = tokio::time::timeout(
                OVERLAP_LISTING_TIMEOUT,
                crate::pr_overlap::listing(sc, repo),
            )
            .await
            .ok()
            .flatten();
            listings.insert(repo.clone(), listing);
        }
        crate::pr_overlap::compute(listings.get(repo)?.as_deref()?, number, base)
    }

    /// Poll one monitor against the sweep's shared snapshot: RECOMPUTE the
    /// coalesced pending set against the persisted emit baseline, and either
    /// terminalize (PR merged/closed → immediate final wake) or evaluate the
    /// debounce window. Returns whether a wake was delivered (the terminal
    /// final wake, or the consolidated change wake on an elapsed window).
    async fn poll_one_pr_monitor(
        &self,
        monitor: &PrMonitor,
        shared: &SharedPrSnapshot,
        overlaps: Option<&crate::pr_overlap::Overlaps>,
    ) -> Result<bool> {
        let mut previous: Option<PrMonitorSnapshot> = monitor
            .last_snapshot
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok());
        let now = now_iso();
        let mut fresh = shared.materialize(previous.as_ref());
        fresh.observed_at = Some(now.clone());
        // An unreadable listing keeps the materialized last known set.
        if let Some(overlaps) = overlaps {
            fresh.overlapping_prs = Some(crate::pr_overlap::carry(
                fresh.overlapping_prs.as_deref(),
                overlaps,
            ));
        }
        // Older monitors may already have silently learned a passing name in
        // the last poll only. Recover that evidence before learning this poll's
        // values, which may have changed again in the meantime.
        let last_observed = previous.clone();

        if let Some(prev) = previous.as_mut() {
            backfill_upgraded_anchor(prev, &fresh, last_observed.as_ref());
        }

        // Per-poll activity (fresh vs the LAST POLL's snapshot) anchors the
        // debounce quiet-window; the pending set below is computed against
        // the EMIT baseline instead, so the two diffs serve distinct roles.
        let poll_activity = previous
            .as_ref()
            .is_some_and(|prev| !diff_snapshots(prev, &fresh).is_empty());
        // Informational queue movement since the last poll (position, size,
        // entry state, estimate): never a change line, only a UI re-read hint.
        let queue_moved = previous
            .as_ref()
            .is_some_and(|prev| prev.requirements.merge_queue != fresh.requirements.merge_queue);

        // The emit baseline: the PR state as of the last delivered wake (or
        // registration). A row missing one (unparseable column) anchors on
        // the last poll's snapshot; a row with neither adopts the fresh
        // snapshot below, with nothing pending.
        let mut baseline: Option<PrMonitorSnapshot> = monitor
            .baseline_snapshot
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok())
            .or(previous);
        if let Some(base) = baseline.as_mut() {
            backfill_upgraded_anchor(base, &fresh, last_observed.as_ref());
        }

        // The coalesced net set: REPLACED (never accumulated) each poll, so
        // a field that reverted to its baseline value drops out and A→B→C
        // renders as a single A→C line.
        let pending = baseline
            .as_ref()
            .map(|base| diff_snapshots(base, &fresh))
            .unwrap_or_default();

        // The catch-up marker is set by boot rehydration; the first poll
        // after a restart skips the debounce window. The marker is only
        // PEEKED here and consumed after the write-back/emit succeed, so a
        // transient store failure keeps the restart guarantee for the retry.
        let catch_up = self
            .pr_monitor_catch_up
            .lock()
            .unwrap()
            .contains_key(&monitor.monitor_id);

        // Anchors: `pending_since` marks when the coalesced set first became
        // non-empty; both anchors reset when it empties (a full revert
        // leaves nothing pending — and nothing to wake about).
        let (pending_since, last_change_at) = if pending.is_empty() {
            (None, None)
        } else {
            (
                monitor.pending_since.clone().or_else(|| Some(now.clone())),
                if poll_activity {
                    Some(now.clone())
                } else {
                    monitor.last_change_at.clone()
                },
            )
        };
        let fresh_json = serde_json::to_string(&fresh).ok();
        let baseline_json = match &baseline {
            Some(base) => serde_json::to_string(base).ok(),
            None => fresh_json.clone(),
        };
        // A success clears the genuine error — the store keeps the pause
        // annotation the row carries while the global rate-limit gate is
        // closed (this poll was in flight when the pause opened, or rode a
        // sibling's cached fetch): the first post-pause refresh clears it.
        if !self
            .store
            .update_pr_monitor_poll(
                &monitor.monitor_id,
                PrMonitorPollUpdate {
                    last_snapshot: fresh_json.as_deref(),
                    baseline_snapshot: baseline_json.as_deref(),
                    pending_changes: &pending,
                    pending_since: pending_since.as_deref(),
                    last_change_at: last_change_at.as_deref(),
                    last_polled_at: Some(&now),
                    last_error: None,
                    updated_at: &now,
                    expected_updated_at: &monitor.updated_at,
                },
            )
            .await?
        {
            // The row moved under this sweep's stale image (a concurrent
            // flush, cancel, or re-register): discard the write and its
            // side effects; the next tick re-reads and retries.
            return Ok(false);
        }
        let mut updated = monitor.clone();
        updated.last_snapshot = fresh_json;
        updated.baseline_snapshot = baseline_json;
        updated.pending_changes = pending;
        updated.pending_since = pending_since;
        updated.last_change_at = last_change_at;
        updated.last_polled_at = Some(now.clone());
        // What landed: the store dropped the genuine error and kept the
        // row's pause annotation — this image names the one the read saw.
        updated.last_error = monitor.last_error.as_deref().and_then(|e| {
            e.find(crate::rate_limit::PAUSE_ERROR_MARKER)
                .map(|at| e[at..].to_string())
        });
        updated.updated_at = now;

        // The FE's `pendingChanges` tracks the NET set: fire on any change
        // to it, including shrinking to empty on a revert.
        if updated.pending_changes != monitor.pending_changes {
            self.emit_pr_monitor_event(
                PR_MONITOR_CHANGED,
                &updated,
                Some(json!({ "changes": updated.pending_changes })),
            )
            .await;
        } else if queue_moved {
            // Queue movement is informational: no change line, no wake.
            // The UI-only re-read hint keeps the displayed position current
            // (agent-owned subscriptions can never receive it).
            self.emit_pr_monitor_event(PR_MONITOR_REFRESHED, &updated, None)
                .await;
        }

        // Terminal fast-path: a merged/closed PR stops monitoring with an
        // immediate, undebounced final wake. A lost guarded write inside
        // (a concurrent flush/cancel won the row) skips the wake, and that
        // outcome propagates so callers never report a delivery that did
        // not happen.
        if fresh.is_terminal() {
            let delivered = self.complete_pr_monitor(&updated, &fresh).await?;
            self.consume_pr_monitor_catch_up(&monitor.monitor_id);
            // The PR just merged/closed: refresh the owning workspace's PR
            // linkage right away (best-effort) so the persisted
            // `prStatus`/`activePullRequest` flip within the monitor's poll
            // cadence instead of waiting for the slower background sweep
            // tier (intent-hq/monorepo#2094). Runs on BOTH complete
            // outcomes — a lost guarded write only skips the wake, the PR
            // is terminal either way.
            self.refresh_workspace_pr_after_terminal(&monitor.workspace_id)
                .await;
            return Ok(delivered);
        }
        if updated.pending_changes.is_empty() {
            self.consume_pr_monitor_catch_up(&monitor.monitor_id);
            return Ok(false);
        }
        // Restart catch-up: anything accumulated across the downtime fires
        // now. Otherwise hold until the PR has been quiet for the window
        // (or the max-latency bound trips on a PR that never goes quiet).
        if (catch_up || self.pr_monitor_debounce_elapsed(&updated))
            && self.emit_pending_changes(&updated).await?
        {
            self.consume_pr_monitor_catch_up(&monitor.monitor_id);
            return Ok(true);
        }
        Ok(false)
    }

    /// Consume a monitor's restart catch-up marker once its post-restart
    /// state has been fully handled (delivered, terminalized, or found to
    /// have nothing pending).
    fn consume_pr_monitor_catch_up(&self, monitor_id: &PrMonitorId) {
        self.pr_monitor_catch_up.lock().unwrap().remove(monitor_id);
    }

    /// Whether a monitor's pending changes are due for delivery: the PR has
    /// been quiet for the configured debounce window since its most recent
    /// change, OR the oldest un-emitted change has waited out the max-latency
    /// bound ([`PR_MONITOR_DEBOUNCE_MAX_WAIT_FACTOR`] debounce windows since
    /// `pending_since`) — a busy PR whose coalesced set stays CONTINUOUSLY
    /// non-empty still gets its consolidated wake, late but never starved.
    /// (Coalescing weakens the bound: a full revert empties the set and
    /// resets `pending_since`, so churn that keeps netting out to nothing
    /// re-arms the clock rather than accruing toward the max-latency bound —
    /// by design, since a PR back at its baseline has nothing to report.)
    /// An unparseable/absent anchor emits immediately rather than stranding
    /// a pending wake forever.
    fn pr_monitor_debounce_elapsed(&self, monitor: &PrMonitor) -> bool {
        self.pr_monitor_debounce_elapsed_at(monitor, time::OffsetDateTime::now_utc())
    }

    pub(crate) fn pr_monitor_debounce_elapsed_at(
        &self,
        monitor: &PrMonitor,
        now: time::OffsetDateTime,
    ) -> bool {
        let window = time::Duration::seconds(self.pr_monitor_debounce().as_secs().cast_signed());
        if let Some(since) = monitor.pending_since.as_deref().and_then(parse_iso) {
            if now - since >= window * PR_MONITOR_DEBOUNCE_MAX_WAIT_FACTOR {
                return true;
            }
        }
        let Some(anchor) = monitor
            .last_change_at
            .as_deref()
            .or(monitor.pending_since.as_deref())
            .and_then(parse_iso)
        else {
            return true;
        };
        now - anchor >= window
    }

    /// Deliver the consolidated wake for a monitor's coalesced pending set,
    /// advance the emit baseline to the delivered snapshot, and reset the
    /// debounce state (pending cleared, anchors dropped). Returns `false`
    /// without waking when the guarded clear loses — the row moved (a
    /// concurrent poll recomputed the set, or a flush/cancel/re-register
    /// landed) between the caller's read and the clear — so no actionable line
    /// is cleared without being rendered into a delivered wake; the
    /// surviving pending state re-emits on a later tick. An EMPTY coalesced
    /// set (a PR that fully reverted to its baseline) also returns `false`:
    /// there is nothing to report, so no wake is sent.
    async fn emit_pending_changes(&self, monitor: &PrMonitor) -> Result<bool> {
        let services = self.clone();
        let monitor = monitor.clone();
        let caller = intent_core::current_caller().unwrap_or(intent_core::Caller::Daemon);
        let wire = intent_core::caller::current_wire_credential();
        let owner = self
            .store_tasks
            .spawn_draining(intent_core::with_caller(
                caller,
                intent_core::caller::with_wire_credential(wire, async move {
                    services.emit_pending_changes_owned(&monitor).await
                }),
            ))
            .ok_or_else(|| Error::Internal("PR monitor writers are shutting down".into()))?;
        owner
            .await
            .map_err(|error| Error::Internal(format!("PR monitor worker failed: {error}")))?
    }

    async fn emit_pending_changes_owned(&self, monitor: &PrMonitor) -> Result<bool> {
        if monitor.pending_changes.is_empty() {
            return Ok(false);
        }
        let snapshot: Option<PrMonitorSnapshot> = monitor
            .last_snapshot
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok());
        let Some(snapshot) = snapshot else {
            // No snapshot to describe: keep the pending changes rather than
            // dropping them; the next poll writes a snapshot and emits.
            return Ok(false);
        };
        // Older daemons persisted informational ancestry deltas. Rehydration
        // and explicit flush can deliver those without a fresh poll: remove
        // only those retired lines, preserving legacy actionable changes that
        // cannot necessarily be reconstructed from the stored snapshots.
        let changes = actionable_pending_changes(monitor);
        let message = render_change_wake(monitor, &changes, &snapshot);
        let now = now_iso();
        // A delivered never-started-CI flag is remembered for its head, so a
        // later degraded read cannot re-arm the same stall wake.
        let delivered_snapshot = snapshot
            .requirements
            .checks_not_started
            .as_ref()
            .filter(|stall| {
                snapshot.checks_not_started_delivered.as_deref() != Some(stall.head_sha.as_str())
            })
            .map(|stall| {
                let mut stamped = snapshot.clone();
                stamped.checks_not_started_delivered = Some(stall.head_sha.clone());
                serde_json::to_string(&stamped).expect("serialize snapshot")
            })
            .or_else(|| monitor.last_snapshot.clone());
        // The delivered snapshot becomes the new emit baseline: the next
        // wake reports only what moves from here.
        if !self
            .store
            .update_pr_monitor_poll(
                &monitor.monitor_id,
                PrMonitorPollUpdate {
                    last_snapshot: delivered_snapshot.as_deref(),
                    baseline_snapshot: delivered_snapshot.as_deref(),
                    pending_changes: &[],
                    last_polled_at: monitor.last_polled_at.as_deref(),
                    updated_at: &now,
                    expected_updated_at: &monitor.updated_at,
                    ..Default::default()
                },
            )
            .await?
        {
            return Ok(false);
        }
        #[cfg(test)]
        self.hold_periodic_commit("monitor").await;
        let mut emitted = monitor.clone();
        emitted.last_snapshot.clone_from(&delivered_snapshot);
        emitted.baseline_snapshot = delivered_snapshot;
        emitted.pending_changes = Vec::new();
        emitted.pending_since = None;
        emitted.last_change_at = None;
        emitted.updated_at = now;
        if changes.is_empty() {
            // Publish the cleared pending state, but do not wake the owner or
            // claim an emission when only obsolete informational lines remain.
            self.emit_pr_monitor_event(
                PR_MONITOR_CHANGED,
                &emitted,
                Some(json!({ "changes": [] })),
            )
            .await;
            return Ok(false);
        }
        self.wake_pr_monitor_owner_coalesced(
            monitor,
            &emitted,
            &message,
            &snapshot,
            CoalescibleWake::Changed,
        )
        .await;
        self.emit_pr_monitor_event(PR_MONITOR_EMITTED, &emitted, None)
            .await;
        Ok(true)
    }

    /// Terminalize a monitor whose PR merged or closed: persist `completed`
    /// (the row is RETAINED so merged PRs stay visible), clear the pending
    /// state, and deliver the immediate final wake. Its "Changes since the
    /// last report" section coalesces the same way as a change wake —
    /// `diff(baseline, final)` — so the journey to terminal never replays
    /// intermediate transitions. Returns whether the final wake was
    /// delivered — `false` when the lost guarded write (a concurrent
    /// flush/cancel/re-register/adoption moved the row, or a cancel already
    /// terminalized it and delivered its own notice) skipped it.
    async fn complete_pr_monitor(
        &self,
        monitor: &PrMonitor,
        snapshot: &PrMonitorSnapshot,
    ) -> Result<bool> {
        let services = self.clone();
        let monitor = monitor.clone();
        let snapshot = snapshot.clone();
        let caller = intent_core::current_caller().unwrap_or(intent_core::Caller::Daemon);
        let wire = intent_core::caller::current_wire_credential();
        let owner = self
            .store_tasks
            .spawn_draining(intent_core::with_caller(
                caller,
                intent_core::caller::with_wire_credential(wire, async move {
                    services
                        .complete_pr_monitor_owned(&monitor, &snapshot)
                        .await
                }),
            ))
            .ok_or_else(|| Error::Internal("PR monitor writers are shutting down".into()))?;
        owner
            .await
            .map_err(|error| Error::Internal(format!("PR monitor worker failed: {error}")))?
    }

    async fn complete_pr_monitor_owned(
        &self,
        monitor: &PrMonitor,
        snapshot: &PrMonitorSnapshot,
    ) -> Result<bool> {
        let changes = monitor
            .baseline_snapshot
            .as_deref()
            .and_then(|s| serde_json::from_str::<PrMonitorSnapshot>(s).ok())
            .map_or_else(
                || monitor.pending_changes.clone(),
                |base| diff_snapshots(&base, snapshot),
            );
        let message = render_terminal_wake(monitor, &changes, snapshot);
        let now = now_iso();
        // ONE guarded write for the state flip and the pending clear: the
        // final wake below goes to `monitor.agent_id`, so the image it was
        // rendered from must still be the row's owner when `completed`
        // lands — a two-statement terminalization left a window in which
        // an adoption (intent-hq/intent#5079) could re-parent the row
        // between them and have its only completion wake delivered to the
        // dead previous owner.
        if !self
            .store
            .complete_pr_monitor(&monitor.monitor_id, &now, &monitor.updated_at)
            .await?
        {
            // The row moved under us; skip the wake — the next tick
            // re-detects the terminal state under the row's current owner.
            return Ok(false);
        }
        #[cfg(test)]
        self.hold_periodic_commit("monitor").await;
        let mut completed = monitor.clone();
        completed.state = PrMonitorState::Completed;
        completed.pending_changes = Vec::new();
        completed.pending_since = None;
        completed.last_change_at = None;
        completed.updated_at = now;
        self.pr_monitor_catch_up
            .lock()
            .unwrap()
            .remove(&completed.monitor_id);
        self.wake_pr_monitor_owner_coalesced(
            monitor,
            &completed,
            &message,
            snapshot,
            CoalescibleWake::Completed,
        )
        .await;
        self.emit_pr_monitor_event(PR_MONITOR_COMPLETED, &completed, None)
            .await;
        // Completion flips the monitor's PR signal from open to merged, so
        // the derived displayStatus can transition (e.g. `pr_open` →
        // `pr_merged`, §6.5), and the last active monitor settling drops
        // the `waiting` flag (§5.1) — best-effort, transition-only emission.
        self.maybe_emit_display_status_changed(&completed.workspace_id)
            .await;
        self.maybe_emit_waiting_changed(&completed.workspace_id)
            .await;
        Ok(true)
    }

    /// Refresh linkage after monitor completion. The refresh owns its finite
    /// write/publication tail; only forge reads are subject to its fetch budget.
    async fn refresh_workspace_pr_after_terminal(&self, workspace_id: &WorkspaceId) {
        if let Err(error) = self.refresh_workspace_pr_cached(workspace_id).await {
            tracing::warn!(workspace = %workspace_id.0, %error,
                "pr monitor terminal: workspace PR refresh failed");
        }
    }

    /// Persist a failed poll's error without disturbing the baseline or the
    /// pending state; the store keeps the pause annotation the row carries
    /// while the global rate-limit gate is closed (an `error` that is itself
    /// the pause annotation — [`Services::rate_limit_pause_error`] — lands
    /// as no genuine error). Best-effort — a store failure on the error path
    /// is logged, never propagated.
    async fn record_pr_monitor_error(&self, monitor: &PrMonitor, error: &str) {
        let now = now_iso();
        if let Err(e) = self
            .store
            .update_pr_monitor_poll(
                &monitor.monitor_id,
                PrMonitorPollUpdate {
                    last_snapshot: monitor.last_snapshot.as_deref(),
                    baseline_snapshot: monitor.baseline_snapshot.as_deref(),
                    pending_changes: &monitor.pending_changes,
                    pending_since: monitor.pending_since.as_deref(),
                    last_change_at: monitor.last_change_at.as_deref(),
                    last_polled_at: Some(&now),
                    last_error: Some(error),
                    updated_at: &now,
                    expected_updated_at: &monitor.updated_at,
                },
            )
            .await
        {
            tracing::warn!(
                monitor = %monitor.monitor_id.0,
                error = %e,
                "pr monitor: failed to persist lastError"
            );
        }
    }

    /// Boot rehydration: every `active` monitor resumes. Rows whose owning
    /// agent is gone are cancelled instead. Each resumed monitor is marked
    /// for catch-up so its first poll delivers immediately — a baseline that
    /// moved during downtime, or a pending emit persisted but never
    /// delivered, must not wait out another debounce window. A pending set
    /// the recomputing poll could not reproduce (a pre-coalescing
    /// accumulated log left intact by the upgrade migration, which
    /// backfilled the baseline to the last poll's snapshot) is delivered
    /// as-is BEFORE that first poll — a wake awaiting delivery at upgrade
    /// time is never dropped. Returns the number of resumed monitors.
    ///
    /// A rate-limit pause annotation can outlive its pause (monorepo#2961):
    /// lifted while no process could reach the rows, or written before the
    /// pause lived on the shared budget row. With no pause in force the
    /// stale annotations are cleared first
    /// ([`Services::reconcile_pr_monitor_pauses`]), so the surfaces do not
    /// report a pause no process observes; a pause in force (another
    /// process opened it, or it survived the restart) is stamped with its
    /// deadline. The read and the write share the budget row's lock, so a
    /// pause opening between the two keeps its fresh stamp.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if loading the persisted monitors, an owner status lookup, or re-emitting pending changes fails.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub async fn rehydrate_pr_monitors(&self) -> Result<usize> {
        self.reconcile_pr_monitor_pauses().await;
        let monitors = self.store.load_active_qualified_pr_monitors().await?;
        let mut resumed = 0;
        for record in monitors {
            let legacy = matches!(
                record.target(),
                intent_store::PersistedMonitorTarget::Resolved {
                    provenance: intent_store::MonitorTargetProvenance::LegacyGithubWriter,
                    ..
                }
            );
            let mut monitor = record.monitor().clone();
            // Owner deleted, session row gone, or soft-retired — the
            // retire-time sweep ([`Services::cancel_agent_pr_monitors`])
            // could have been missed by a crash window.
            let owner_gone = match self
                .store
                .get_agent_session_summary(&monitor.agent_id)
                .await
            {
                Ok(session) => {
                    session.status == AgentStatus::Deleted || session.retired_at.is_some()
                }
                Err(Error::NotFound(_)) => true,
                Err(e) => return Err(e),
            };
            if owner_gone {
                let now = now_iso();
                let _ = self
                    .store
                    .update_pr_monitor_state(&monitor.monitor_id, PrMonitorState::Cancelled, &now)
                    .await;
                monitor.state = PrMonitorState::Cancelled;
                monitor.updated_at = now;
                self.emit_pr_monitor_event(PR_MONITOR_CANCELLED, &monitor, None)
                    .await;
                // The cancelled monitor's open-PR signal lapses (§6.5) and
                // the last active monitor settling drops the `waiting`
                // flag (§5.1).
                self.maybe_emit_display_status_changed(&monitor.workspace_id)
                    .await;
                self.maybe_emit_waiting_changed(&monitor.workspace_id).await;
                continue;
            }
            // Upgrade path: deliver legacy actionable lines the recompute would
            // lose, or silently clear retired ancestry-only pending sets.
            // Coalesced-era rows are a fixed point of the recompute and stay
            // on the normal catch-up poll, which folds downtime changes into
            // one consolidated wake.
            // A legacy-shaped snapshot does not establish its writer. Imports
            // and captured targets keep their exact pending bytes until their
            // own recovery path has independently admitted the original target.
            if legacy
                && !monitor.pending_changes.is_empty()
                && !pending_survives_recompute(&monitor)
            {
                self.emit_pending_changes(&monitor).await?;
            }
            if legacy {
                self.pr_monitor_catch_up
                    .lock()
                    .unwrap()
                    .insert(monitor.monitor_id.clone(), time::OffsetDateTime::now_utc());
            }
            resumed += 1;
        }
        Ok(resumed)
    }

    pub(crate) async fn settle_unresolved_monitor_cancel(&self, monitor: &PrMonitor) {
        self.pr_monitor_catch_up
            .lock()
            .unwrap()
            .remove(&monitor.monitor_id);
        self.resettle_owner_after_pr_monitor_terminal(monitor).await;
        self.maybe_emit_display_status_changed(&monitor.workspace_id)
            .await;
        self.maybe_emit_waiting_changed(&monitor.workspace_id).await;
    }

    /// Idle-visibility deferral backstop (mirrors
    /// the runtime's `HookServicesExt::resettle_owner_after_hook_terminal`):
    /// after a PR monitor reaches a terminal state, re-run the
    /// deferred-completion redelivery for the owner. A completion watch on
    /// an idle owner defers while it owns active PR monitors; the
    /// wake-carrying transitions (changed/completed/FE-cancel) resolve via
    /// the owner's wake turn ending, but a terminal transition whose wake
    /// was not delivered (owner-side `ws.pr.unmonitor` of the last monitor,
    /// or a failed wake delivery) would otherwise strand the deferred watch
    /// forever. Routes through
    /// [`Services::redeliver_completion_after_queue_mutation`], whose guards
    /// make this a no-op in every other situation.
    async fn resettle_owner_after_pr_monitor_terminal(&self, monitor: &PrMonitor) {
        self.redeliver_completion_after_queue_mutation(&monitor.agent_id)
            .await;
    }

    /// Wake a monitor's owning agent via the automatic-delivery
    /// `agent.sendMessage` path (queued behind an in-flight turn, never
    /// interrupts). Best-effort: a delivery failure is logged, never
    /// propagated — the monitor's own state transition already persisted.
    ///
    /// Every wake reason (`changed` / `completed` / `cancelled`) marks a
    /// terminal-or-progressing monitor transition; `cancelled` and
    /// `completed` are terminal, so the deferral backstop runs after the
    /// delivery attempt — a FAILED wake on an idle owner whose last monitor
    /// just terminated must still settle the owner's deferred completion
    /// watches (a successful wake makes the backstop a no-op — the
    /// queued/running wake turn owns the settlement).
    ///
    /// Returns the queue entry id when the wake was QUEUED (behind a busy
    /// turn, or parked on an archived workspace / retired session) rather
    /// than delivered into a turn, `None` otherwise.
    async fn wake_pr_monitor_owner(
        &self,
        monitor: &PrMonitor,
        message: &str,
        reason: &str,
    ) -> Option<String> {
        let paused_until = self.sweep_rate_limit_paused_until().await;
        let metadata = pr_monitor_wake_metadata(monitor, reason, paused_until.as_deref());
        let queued = match self
            .deliver_wake_message(
                &monitor.workspace_id,
                &monitor.agent_id,
                message,
                Some(&metadata),
            )
            .await
        {
            Ok(result) => (result["queued"] == json!(true))
                .then(|| result["queuedMessage"]["id"].as_str().map(str::to_string))
                .flatten(),
            Err(e) => {
                tracing::warn!(
                    monitor = %monitor.monitor_id.0,
                    agent = %monitor.agent_id.0,
                    error = %e,
                    "pr monitor owner wake delivery failed"
                );
                None
            }
        };
        if reason == "cancelled" || reason == "completed" {
            self.resettle_owner_after_pr_monitor_terminal(monitor).await;
        }
        queued
    }

    /// Deliver a `changed` / `completed` wake so the owner never reads a
    /// stale update for this monitor. When the monitor's previous `changed`
    /// wake is still waiting, undelivered, in the owner's queue
    /// ([`Services::replace_queued_pr_monitor_wake`]):
    ///
    /// - a newer `changed` wake takes its place at the BACK of the queue, in
    ///   one queue step, so a failure or restart never leaves neither;
    /// - the `completed` (merged/closed) wake takes over its PLACE in the
    ///   queue, so the final update is not delayed behind work queued after
    ///   the older one.
    ///
    /// Either way the wake is re-rendered to cover the replaced one's
    /// changes too. Otherwise `message`, rendered against `before`'s
    /// baseline, is delivered as usual. A `changed` wake that lands in the
    /// queue is remembered as the entry the next wake may replace.
    ///
    /// `before` is the row image the wake was computed from; `after` is the
    /// row as the emit / completion left it (its owner receives the wake).
    async fn wake_pr_monitor_owner_coalesced(
        &self,
        before: &PrMonitor,
        after: &PrMonitor,
        message: &str,
        snapshot: &PrMonitorSnapshot,
        wake: CoalescibleWake,
    ) {
        let queued = match self
            .replace_queued_pr_monitor_wake(after, snapshot, wake)
            .await
        {
            QueuedWakeReplacement::None => self
                .wake_pr_monitor_owner(after, message, wake.reason())
                .await
                .map(|id| (id, before.baseline_snapshot.clone())),
            QueuedWakeReplacement::Requeued {
                message_id,
                reported_baseline,
            } => Some((message_id, reported_baseline)),
            QueuedWakeReplacement::InPlace => {
                // The final wake now sits in the queue; same terminal
                // backstop as the ordinary completed delivery.
                self.forget_queued_pr_monitor_wake(&after.monitor_id);
                self.resettle_owner_after_pr_monitor_terminal(after).await;
                return;
            }
        };
        let mut wakes = self.pr_monitor_queued_wakes.lock().unwrap();
        match (wake, queued) {
            (CoalescibleWake::Changed, Some((message_id, reported_baseline))) => {
                wakes.insert(
                    after.monitor_id.clone(),
                    QueuedPrMonitorWake {
                        agent_id: after.agent_id.clone(),
                        message_id,
                        reported_baseline,
                    },
                );
            }
            _ => {
                wakes.remove(&after.monitor_id);
            }
        }
    }

    /// Replace the monitor's still-queued `changed` wake with this one,
    /// re-rendered against the queued wake's baseline: `changed` swaps the
    /// queued entry for a new one at the back of the queue in one queue step
    /// ([`Services::replace_pending_wake_at_tail`]), so no failure or restart
    /// can leave neither queued; `completed` rewrites the queued entry in
    /// place.
    ///
    /// The replacement reports `diff(reported_baseline, snapshot)` — every
    /// change since the last state the owner actually read about, so
    /// nothing only the replaced wake carried is lost — under the newer
    /// wake's reason and checklist. A queued `completed` (or any other) wake
    /// is never replaced, since only `changed` wakes are recorded and the
    /// queue helpers re-check the entry's metadata.
    ///
    /// Returns [`QueuedWakeReplacement::None`] (nothing touched; the caller
    /// delivers normally, keeping both) when there is no record, the record
    /// is for another owner, the entry was already popped for delivery or
    /// touched since it was queued, or a `changed` replacement would be
    /// empty because everything since the last report reverted.
    async fn replace_queued_pr_monitor_wake(
        &self,
        monitor: &PrMonitor,
        snapshot: &PrMonitorSnapshot,
        wake: CoalescibleWake,
    ) -> QueuedWakeReplacement {
        let Some(prior) = self
            .pr_monitor_queued_wakes
            .lock()
            .unwrap()
            .remove(&monitor.monitor_id)
        else {
            return QueuedWakeReplacement::None;
        };
        if prior.agent_id != monitor.agent_id {
            return QueuedWakeReplacement::None;
        }
        let Some(mut reported) = prior
            .reported_baseline
            .as_deref()
            .and_then(|s| serde_json::from_str::<PrMonitorSnapshot>(s).ok())
        else {
            return QueuedWakeReplacement::None;
        };
        backfill_upgraded_anchor(&mut reported, snapshot, None);
        let changes = diff_snapshots(&reported, snapshot);
        if wake == CoalescibleWake::Changed && changes.is_empty() {
            return QueuedWakeReplacement::None;
        }
        let message = wake.render(monitor, &changes, snapshot);
        let monitor_id = json!(monitor.monitor_id);
        let is_queued_change = |queued: &Value| {
            queued["type"] == "pr_monitor_wake"
                && queued["monitorId"] == monitor_id
                && queued["reason"] == "changed"
                && queued.get("resource").is_none()
                && queued.get("monitorAvailability").is_none()
        };
        let paused_until = self.sweep_rate_limit_paused_until().await;
        let metadata = pr_monitor_wake_metadata(monitor, wake.reason(), paused_until.as_deref());
        let replacement = match wake {
            CoalescibleWake::Changed => {
                let Some(queued) = self.replace_pending_wake_at_tail(
                    &monitor.agent_id,
                    &prior.message_id,
                    &message,
                    &metadata,
                    is_queued_change,
                ) else {
                    return QueuedWakeReplacement::None;
                };
                QueuedWakeReplacement::Requeued {
                    message_id: queued.id,
                    reported_baseline: prior.reported_baseline,
                }
            }
            CoalescibleWake::Completed => {
                if !self.rewrite_pending_wake(
                    &monitor.agent_id,
                    &prior.message_id,
                    &message,
                    &metadata,
                    is_queued_change,
                ) {
                    return QueuedWakeReplacement::None;
                }
                QueuedWakeReplacement::InPlace
            }
        };
        // One write-through of the swapped queue.
        self.publish_queue_updated(&monitor.agent_id).await;
        // The owner may have gone idle since the old entry was queued; the
        // drain's own busy/archived/retired gates make this a no-op otherwise.
        if let Some(manager) = self.agent_manager() {
            manager
                .try_drain_queue(monitor.agent_id.clone(), monitor.workspace_id.clone())
                .await;
        }
        tracing::debug!(
            monitor = %monitor.monitor_id.0,
            agent = %monitor.agent_id.0,
            reason = wake.reason(),
            "pr monitor: replaced the owner's undelivered queued wake with a newer one"
        );
        replacement
    }

    /// Forget the monitor's queued-wake record ([`QueuedPrMonitorWake`]):
    /// called wherever the baseline is reset outside a wake, so a later
    /// wake never re-reports changes the owner has since read.
    fn forget_queued_pr_monitor_wake(&self, monitor_id: &PrMonitorId) {
        self.pr_monitor_queued_wakes
            .lock()
            .unwrap()
            .remove(monitor_id);
    }

    /// Wake the FORMER owner of a monitor its parent just took over
    /// ([`PrMonitorHolder::SettledChild`]): `former` is the pre-adoption
    /// row image (still naming the child), `reason: "transferred"`, and the
    /// metadata carries `adoptedBy`. The transfer is terminal for the child
    /// — it no longer owns the monitor — so the same deferral backstop as
    /// `cancelled`/`completed` runs afterwards: a child whose last monitor
    /// just left it must settle its parent's deferred completion watch.
    /// Announce a monitor that `agent.handOff` moved from `former` to its
    /// new owner: `prMonitor:registered` with `adoptedFrom`, as an adoption.
    /// The former owner is not woken: it is about to retire.
    pub(crate) async fn announce_transferred_pr_monitor(
        &self,
        monitor_id: &intent_core::PrMonitorId,
        former: &AgentId,
    ) {
        let Ok(monitor) = self.store.get_pr_monitor(monitor_id).await else {
            return;
        };
        self.emit_pr_monitor_event(
            PR_MONITOR_REGISTERED,
            &monitor,
            Some(json!({ "adoptedFrom": former.0 })),
        )
        .await;
    }

    async fn wake_former_owner_after_transfer(&self, former: &PrMonitor, adopter: &AgentId) {
        let label = monitor_label(former);
        let message =
            crate::harness::latest().pr_monitor_transferred_to_parent_notice(&label, &adopter.0);
        let paused_until = self.sweep_rate_limit_paused_until().await;
        let mut metadata = pr_monitor_wake_metadata(former, "transferred", paused_until.as_deref());
        metadata["adoptedBy"] = json!(adopter);
        if let Err(e) = self
            .deliver_wake_message(
                &former.workspace_id,
                &former.agent_id,
                &message,
                Some(&metadata),
            )
            .await
        {
            tracing::warn!(
                monitor = %former.monitor_id.0,
                agent = %former.agent_id.0,
                error = %e,
                "pr monitor former-owner transfer wake delivery failed"
            );
        }
        self.resettle_owner_after_pr_monitor_terminal(former).await;
    }

    /// Resolve the `(owner, name)` a monitor call targets: an explicit
    /// `"owner/name"` override wins, otherwise the workspace's own repo.
    async fn resolve_monitor_repo(
        &self,
        workspace_id: &WorkspaceId,
        repo: Option<String>,
    ) -> Result<(String, String)> {
        if let Some(slug) = repo {
            pr_ops::parse_repo_slug(&slug)
        } else {
            let ws = self.store.get_workspace(workspace_id).await?;
            let RepoRef { owner, name } = pr_ops::repo_of(&ws)?;
            Ok((owner, name))
        }
    }

    /// `ws.pr.monitor`: register (idempotently) a monitor and return
    /// `{ ok, monitor, requirements, pausedUntil? }` — the row the UI lists
    /// plus the freshly fetched merge-requirements checklist the model acts
    /// on. `requirements` is `null` exactly when the baseline fetch was
    /// DEFERRED under the forge rate-limit pause
    /// ([`Services::pr_monitor_try_register`]); `pausedUntil` (RFC 3339)
    /// is present while that pause is closed AT RESULT TIME — alongside a
    /// `null` checklist unless a probe lifted the pause between the
    /// deferral and this sample (the row then carries no pause either and
    /// is due on the very next sweep), and alongside a fresh one only if a
    /// sibling sweep closed the gate between the fetch and this result —
    /// and omitted (never null) otherwise. The gate is one in-memory
    /// value read at distinct instants, so the two are never re-fetched
    /// into agreement; a consumer treats `requirements: null` as "deferred,
    /// poll pending" and `pausedUntil` as "and the pause still stands".
    /// When another agent in the workspace already holds the
    /// PR's active monitor the call is REFUSED with a structured, non-error
    /// payload (`ok: false, refused: true, reason: "already-monitored"`)
    /// naming the owner, so the model can coordinate instead of retrying.
    pub(crate) async fn pr_monitor_start_op(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        pr_number: u64,
        repo: Option<String>,
    ) -> Result<Value> {
        let (owner, name) = self.resolve_monitor_repo(workspace_id, repo).await?;
        match self
            .pr_monitor_try_register(workspace_id, agent_id, &owner, &name, pr_number)
            .await?
        {
            PrMonitorRegistration::Registered {
                monitor,
                requirements,
                adopted_from,
            } => {
                let paused_until = self.sweep_rate_limit_paused_until().await;
                let mut payload = json!({
                    "ok": true,
                    "monitor": pr_monitor_wire(&monitor, paused_until.as_deref()),
                    "requirements": requirements,
                });
                if let Some(until) = paused_until {
                    payload["pausedUntil"] = json!(until);
                }
                if let Some(from) = adopted_from {
                    payload["adoptedFrom"] = json!(from);
                }
                Ok(payload)
            }
            PrMonitorRegistration::Refused(refusal) => Ok(refusal.to_wire()),
        }
    }

    /// `ws.pr.unmonitor`: cancel the caller's own active monitor on
    /// `(repo, pr_number)`. Unknown/foreign PRs surface as `NotFound` naming
    /// the label, and the owner is never self-woken.
    pub(crate) async fn pr_monitor_stop_op(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        pr_number: u64,
        repo: Option<String>,
    ) -> Result<Value> {
        let (owner, name) = self.resolve_monitor_repo(workspace_id, repo).await?;
        let existing = self
            .store
            .find_active_pr_monitor(agent_id, &owner, &name, pr_number.cast_signed())
            .await?
            .ok_or_else(|| {
                Error::NotFound(format!(
                    "pr.unmonitor: no active monitor on {owner}/{name}#{pr_number}"
                ))
            })?;
        let monitor = self
            .pr_monitor_cancel(workspace_id, &existing.monitor_id, Some(agent_id))
            .await?;
        let paused_until = self.sweep_rate_limit_paused_until().await;
        Ok(json!({ "ok": true, "monitor": pr_monitor_wire(&monitor, paused_until.as_deref()) }))
    }

    /// `ws.pr.monitors` / wire `prMonitor.list`: `{ monitors: [...] }`.
    /// `agent_id` narrows to one owner (the MCP caller's own view); `None` is
    /// the workspace-wide FE view.
    pub(crate) async fn pr_monitor_list_op(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: Option<&AgentId>,
    ) -> Result<Value> {
        let monitors = match agent_id {
            Some(a) => self.pr_monitors_for_agent(a).await?,
            None => self.pr_monitors_for_workspace(workspace_id).await?,
        };
        let mut projected = Vec::new();
        for monitor in monitors
            .into_iter()
            .filter(|m| &m.workspace_id == workspace_id)
        {
            if let Some(value) = self.review_monitor_list_entry(&monitor).await? {
                projected.push(value);
            }
        }
        let monitors = projected;
        Ok(json!({ "monitors": monitors }))
    }

    /// Wire `prMonitor.cancel`: the FE cancel path — any monitor in the
    /// workspace, and the owning agent is notified.
    pub(crate) async fn pr_monitor_cancel_by_id_op(
        &self,
        workspace_id: &WorkspaceId,
        monitor_id: &PrMonitorId,
    ) -> Result<Value> {
        self.require_legacy_monitor_control(monitor_id).await?;
        let monitor = self
            .pr_monitor_cancel(workspace_id, monitor_id, None)
            .await?;
        let paused_until = self.sweep_rate_limit_paused_until().await;
        Ok(json!({ "ok": true, "monitor": pr_monitor_wire(&monitor, paused_until.as_deref()) }))
    }

    /// Wire `prMonitor.flush`: emit the pending debounced changes now.
    /// `flushed: false` when nothing was pending (a no-op, not an error).
    /// With `check: true`, an immediate on-demand re-poll of the monitor
    /// runs first, so the flush covers changes the loop has not seen yet.
    pub(crate) async fn pr_monitor_flush_op(
        &self,
        workspace_id: &WorkspaceId,
        monitor_id: &PrMonitorId,
        check: bool,
    ) -> Result<Value> {
        if let Some(result) = crate::repository_native_wire::monitor::flush::flush(
            self,
            workspace_id,
            monitor_id,
            check,
        )
        .await?
        {
            return Ok(result);
        }
        self.require_legacy_monitor_control(monitor_id).await?;
        let flushed = if check {
            self.pr_monitor_check_and_flush(workspace_id, monitor_id)
                .await?
        } else {
            self.pr_monitor_flush(workspace_id, monitor_id).await?
        };
        Ok(json!({ "ok": true, "flushed": flushed }))
    }

    /// Idle-visibility deferral (mirrors
    /// the runtime's `HookServicesExt::active_hooks_for_agent`):
    /// the caller's ACTIVE PR monitors, oldest first. Empty when the agent
    /// owns no active monitor; a store failure is logged and reads as empty
    /// (visibility is best-effort and must never block an idle emit or wake
    /// delivery).
    pub(crate) async fn active_pr_monitors_for_agent(&self, agent_id: &AgentId) -> Vec<PrMonitor> {
        match self.store.list_active_pr_monitors_by_agent(agent_id).await {
            Ok(monitors) => monitors,
            Err(e) => {
                tracing::warn!(
                    agent = %agent_id.0,
                    error = %e,
                    "active-pr-monitors lookup failed; pr-monitor-waiting reads as empty"
                );
                Vec::new()
            }
        }
    }

    /// Generic agent summaries can disclose only proven legacy producer rows.
    /// Keep internal waiting/adoption checks on the unfiltered method above.
    pub(crate) async fn legacy_pr_monitor_wait_entries(&self, agent_id: &AgentId) -> Vec<Value> {
        self.store
            .list_qualified_pr_monitors_by_agent(agent_id)
            .await
            .unwrap_or_default()
            .iter()
            .filter(|row| routing::legacy_output(row))
            .map(intent_store::QualifiedPrMonitor::monitor)
            .filter(|m| m.state == PrMonitorState::Active)
            .map(waiting_on_pr_monitors_entry)
            .collect()
    }

    /// Workspace-batched variant of
    /// [`active_pr_monitors_for_agent`](Self::active_pr_monitors_for_agent)
    /// for `agent.list`: one store query for the whole workspace, grouped by
    /// owning agent id as light `waitingOnPrMonitors` entries (agents with no
    /// active monitor are absent). A store failure is logged and reads as
    /// empty, mirroring
    /// the runtime's `HookServicesExt::active_hooks_by_agent`.
    pub(crate) async fn active_pr_monitors_by_agent(
        &self,
        workspace_id: &WorkspaceId,
    ) -> HashMap<String, Vec<Value>> {
        let monitors = match self
            .store
            .list_qualified_pr_monitors_by_workspace(workspace_id)
            .await
        {
            Ok(monitors) => monitors,
            Err(e) => {
                tracing::warn!(
                    workspace = %workspace_id.0,
                    error = %e,
                    "active-pr-monitors workspace lookup failed; waitingOnPrMonitors reads as empty"
                );
                return HashMap::new();
            }
        };
        let mut by_agent: HashMap<String, Vec<Value>> = HashMap::new();
        for record in monitors {
            if !routing::legacy_output(&record) || record.monitor().state != PrMonitorState::Active
            {
                continue;
            }
            let m = record.monitor();
            let agent = m.agent_id.0.clone();
            by_agent
                .entry(agent)
                .or_default()
                .push(waiting_on_pr_monitors_entry(m));
        }
        by_agent
    }

    /// Stamp `waitingOnPrMonitors` onto an `agent:idle`-style event `data`
    /// object when `agent_id` owns at least one active PR monitor (the field
    /// is omitted — never `[]` — otherwise, and an existing stamp is left
    /// untouched). Returns the stamped list (empty when nothing was stamped
    /// and no stamp was present). Mirrors
    /// the runtime's `HookServicesExt::annotate_waiting_on_hooks`.
    pub(crate) async fn annotate_waiting_on_pr_monitors(
        &self,
        agent_id: &AgentId,
        data: &mut Value,
    ) -> Vec<Value> {
        self.ports
            .runtime()
            .annotate_waiting_on_script_monitors(self, agent_id, data)
            .await;
        let records = self
            .store
            .list_qualified_pr_monitors_by_agent(agent_id)
            .await
            .unwrap_or_default();
        let legacy: Vec<_> = records
            .iter()
            .filter(|row| routing::legacy_output(row))
            .collect();
        let entries: Vec<Value> =
            if let Some(existing) = data.get("waitingOnPrMonitors").and_then(Value::as_array) {
                existing
                    .iter()
                    .filter(|entry| {
                        legacy.iter().any(|row| {
                            entry.get("monitorId").and_then(Value::as_str)
                                == Some(row.monitor().monitor_id.0.as_str())
                        })
                    })
                    .cloned()
                    .collect()
            } else {
                legacy
                    .iter()
                    .map(|row| row.monitor())
                    .filter(|m| m.state == PrMonitorState::Active)
                    .map(waiting_on_pr_monitors_entry)
                    .collect()
            };
        if entries.is_empty() {
            if let Some(obj) = data.as_object_mut() {
                obj.remove("waitingOnPrMonitors");
            }
        }
        if !entries.is_empty() {
            if let Some(obj) = data.as_object_mut() {
                obj.insert(
                    "waitingOnPrMonitors".to_string(),
                    Value::Array(entries.clone()),
                );
            }
        }
        entries
    }

    /// The per-turn snapshot's `prMonitors` field: one
    /// `"<owner>/<name>#<number>"` label per ACTIVE monitor this agent owns,
    /// suffixed with `" (changes pending)"` while a debounced emit is
    /// accumulating. O(this agent's monitors) — one indexed per-agent read,
    /// no snapshot parsing. Best-effort: a store failure reads as empty so a
    /// snapshot build never fails on it.
    pub(crate) async fn active_pr_monitor_labels(&self, agent_id: &AgentId) -> Vec<String> {
        let monitors = match self
            .store
            .list_qualified_pr_monitors_by_agent(agent_id)
            .await
        {
            Ok(monitors) => monitors,
            Err(e) => {
                tracing::warn!(
                    agent = %agent_id.0,
                    error = %e,
                    "pr-monitor snapshot lookup failed; prMonitors reads as empty"
                );
                return Vec::new();
            }
        };
        monitors
            .into_iter()
            .filter(routing::legacy_output)
            .filter(|row| row.monitor().state == PrMonitorState::Active)
            .map(|row| {
                let m = row.monitor();
                let label = monitor_label(m);
                if m.pending_changes.is_empty() {
                    label
                } else {
                    format!("{label} (changes pending)")
                }
            })
            .collect()
    }

    /// Emit one `prMonitor:*` lifecycle event with the canonical
    /// `{ workspaceId, agentId, monitorId, repo, prNumber, state }` payload
    /// plus any event-specific `extra` fields.
    async fn emit_pr_monitor_event(
        &self,
        event_type: &str,
        monitor: &PrMonitor,
        extra: Option<Value>,
    ) {
        // The global bus has consumers with no qualified recipient receipt.
        // Qualified lifecycle output must use its scoped native route instead.
        let Ok(record) = self
            .store
            .get_qualified_pr_monitor(&monitor.monitor_id)
            .await
        else {
            return;
        };
        if !routing::legacy_output(&record) {
            return;
        }
        let mut data = json!({
            "workspaceId": monitor.workspace_id,
            "agentId": monitor.agent_id,
            "monitorId": monitor.monitor_id,
            "repo": format!("{}/{}", monitor.repo_owner, monitor.repo_name),
            "prNumber": monitor.pr_number,
            "state": monitor.state,
        });
        if let (Some(obj), Some(Value::Object(extra))) = (data.as_object_mut(), extra) {
            obj.extend(extra);
        }
        let event = NewEvent {
            workspace_id: monitor.workspace_id.clone(),
            timestamp: now_iso(),
            event_type: event_type.to_string(),
            actor: system_actor(),
            session_id: Some(monitor.agent_id.0.clone()),
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data,
        };
        publish_event(self.event_bus.as_ref(), event).await;
    }
}

#[cfg(test)]
mod tests {
    use crate::test_support::fake_runtime::{scheduled_hook, FakeRuntime};
    mod ancestry_messages;
    mod ancestry_regression;
    mod compact_required_checks;
    mod home_queue_regression;
    mod implicit_repository;
    mod merge_queue_position;
    mod observation_feed_regression;
    mod overlapping_prs;
    mod qualified_isolation;
    mod qualified_recovery;
    mod queued_wake_coalescing;
    mod quota_regression;
    mod qwen_regression;
    mod registration_visibility;
    mod rerun_failed_again;
    mod unknown_blip;
    use std::path::PathBuf;

    use async_trait::async_trait;
    use intent_core::{AgentSession, Workspace};
    use intent_sourcecontrol::{
        AuthStatus, Branch, BranchRules, CheckRun, CheckState, Comment, CommentAnchor, Issue,
        IssueQuery, MergeMethod, MergeOptions, MergeOutcome, MergeRequirementSignals, Mergeability,
        NewPullRequest, Page, PageParams, PrObservation, PrPatch, PrQuery, PrState, PullRequest,
        RateLimitStatus, Repo, Review, ReviewComment, ReviewDecision, ReviewThread,
        ReviewThreadComment, ReviewThreadTally, ReviewVerdict, RollupCheck, RollupCheckKind,
        ScCapabilities, UserIdentity,
    };
    use intent_store::Store;

    use super::*;
    use crate::events::EventBus;

    /// [`fetch_pr_full`] without the PR record — an uncached full read.
    async fn fetch_shared_snapshot(
        sc: &dyn SourceControl,
        repo_ref: &RepoRef,
        number: u64,
    ) -> Result<SharedPrSnapshot> {
        Ok(fetch_pr_full(sc, repo_ref, number).await?.1)
    }

    struct TempDb {
        path: PathBuf,
    }

    impl TempDb {
        fn new() -> Self {
            let path =
                std::env::temp_dir().join(format!("intentd-prmon-{}.db", uuid::Uuid::new_v4()));
            Self { path }
        }
    }

    impl Drop for TempDb {
        fn drop(&mut self) {
            for suffix in ["", "-wal", "-shm"] {
                let _ =
                    std::fs::remove_file(PathBuf::from(format!("{}{suffix}", self.path.display())));
            }
        }
    }

    /// Mutable forge state one test can advance between polls.
    #[derive(Clone)]
    #[expect(clippy::struct_excessive_bools)]
    struct ForgeState {
        pr_state: PrState,
        draft: bool,
        head_sha: String,
        mergeable: Option<bool>,
        mergeable_state: String,
        /// The GraphQL `mergeStateStatus` when it differs from the REST
        /// `mergeable_state` (which REST can lag as `unknown`); `None`
        /// mirrors `mergeable_state`.
        merge_state_status: Option<String>,
        conversation_comments: usize,
        approvals: Vec<String>,
        /// Reviews served after the `approvals` stand-ins, verbatim (ids,
        /// commits, verdicts) — the per-reviewer latest-review tests.
        extra_reviews: Vec<Review>,
        threads: Vec<ReviewThread>,
        checks: Vec<RollupCheck>,
        merge_queue_removal: Option<intent_sourcecontrol::MergeQueueRemoval>,
        fail_get_pr: bool,
        fail_list_comments: bool,
        fail_merge_requirements: bool,
        /// `list_reviews` fails with an ordinary (degrading) error.
        fail_list_reviews: bool,
        /// `get_review_threads` fails with an ordinary (degrading) error.
        fail_get_review_threads: bool,
        /// `get_pr` fails with the forge's quota-exhausted error.
        rate_limit_get_pr: bool,
        /// `list_reviews` (a checklist sub-read) fails with the forge's
        /// quota-exhausted error while `get_pr` still answers.
        rate_limit_list_reviews: bool,
        /// `list_comments` (the conversation count) fails with the forge's
        /// quota-exhausted error while every other read still answers.
        rate_limit_list_comments: bool,
        /// PR number whose `get_pr` pends forever (hung-connection regression).
        hang_get_pr: Option<u64>,
        /// The forge-reported quota reset (unix seconds) answered by
        /// `rate_limit_status`; `None` is the host-without-signal default.
        rate_limit_reset_at: Option<u64>,
        /// The `remaining` / `limit` answered by `rate_limit_status`;
        /// `None` is the host-without-signal default (no early lift).
        rate_limit_remaining: Option<u64>,
        rate_limit_limit: Option<u64>,
        /// `rate_limit_status` itself fails (the quota probe erroring).
        fail_rate_limit_status: bool,
        /// A quota probe pends until its caller cancels the request.
        hang_rate_limit_status: bool,
        /// Metered hosts share a bounded probe cadence across all sweeps.
        rate_limit_probe_interval: Duration,
        /// A real RFC 3339 `updatedAt` for the PR record, overriding the
        /// opaque `rev-N` stand-in when a test needs a comparable timestamp.
        updated_at: Option<String>,
        /// How `pr_observation` answers; `None` (the default) is a host
        /// without a folded read, so every existing test keeps exercising
        /// the per-signal reads.
        folded: Option<FoldedRead>,
        /// The host's merge-queue report on the probe signals (`None` is
        /// a host not reporting it).
        in_merge_queue: Option<bool>,
        /// The host's merge-queue entry (position, estimate) on the probe
        /// signals; `None` while not queued or not reported.
        merge_queue_entry: Option<intent_sourcecontrol::MergeQueueEntry>,
        /// The repository's open-PR files listing (`None`: a host without one).
        open_prs: Option<Arc<intent_sourcecontrol::OpenPrFilesListing>>,
        /// The open-PR files listing fails.
        fail_open_prs: bool,
        /// Stands in for the forge's `updatedAt`: bumped by every
        /// [`StubForge::edit`] (as GitHub bumps it on reviews, comments,
        /// threads and pushes), left alone by [`StubForge::edit_quiet`] (as
        /// GitHub leaves it on check-run and merge-queue movement).
        revision: u64,
    }

    /// The ceiling the GitHub adapter's reads share, mirrored by the stub so
    /// the two fetch paths can be checked for parity past it: `list_comments`
    /// is one `per_page=100` page, a thread carries `comments(first: 100)`,
    /// and the folded `totalCount`s saturate to match (`observed_count`).
    const FORGE_PAGE_CEILING: usize = 100;

    /// The threads as a read returns them: each carrying at most
    /// [`FORGE_PAGE_CEILING`] comments.
    fn thread_page(threads: &[ReviewThread]) -> Vec<ReviewThread> {
        threads
            .iter()
            .map(|t| {
                let mut t = t.clone();
                t.comments.truncate(FORGE_PAGE_CEILING);
                t
            })
            .collect()
    }

    /// The stub's folded `pr_observation` answer, built from the same
    /// [`ForgeState`] the per-signal reads serve.
    #[derive(Clone, Copy, Default)]
    #[expect(clippy::struct_excessive_bools)]
    struct FoldedRead {
        /// The observation fails with an ordinary (degrading) error.
        fail: bool,
        /// The observation fails with the forge's quota-exhausted error.
        rate_limited: bool,
        /// The PR outgrew the reviews window (`reviews: None`).
        overflow_reviews: bool,
        /// The PR outgrew the review-threads window (`threads: None`).
        overflow_threads: bool,
    }

    impl Default for ForgeState {
        fn default() -> Self {
            Self {
                revision: 0,
                pr_state: PrState::Open,
                draft: false,
                head_sha: "aaaaaaaa".into(),
                mergeable: Some(true),
                mergeable_state: "clean".into(),
                merge_state_status: None,
                conversation_comments: 0,
                approvals: vec![],
                extra_reviews: vec![],
                threads: vec![],
                checks: vec![RollupCheck {
                    name: "build".into(),
                    kind: RollupCheckKind::CheckRun,
                    state: CheckState::Pending,
                    is_required: true,
                    url: None,
                    started_at: None,
                }],
                merge_queue_removal: None,
                fail_get_pr: false,
                fail_list_comments: false,
                fail_merge_requirements: false,
                fail_list_reviews: false,
                fail_get_review_threads: false,
                rate_limit_get_pr: false,
                rate_limit_list_reviews: false,
                rate_limit_list_comments: false,
                hang_get_pr: None,
                rate_limit_reset_at: None,
                rate_limit_remaining: None,
                rate_limit_limit: None,
                fail_rate_limit_status: false,
                hang_rate_limit_status: false,
                rate_limit_probe_interval: Duration::ZERO,
                updated_at: None,
                folded: None,
                in_merge_queue: None,
                merge_queue_entry: None,
                open_prs: None,
                fail_open_prs: false,
            }
        }
    }

    impl ForgeState {
        /// The PR record `get_pr` and the folded observation both serve.
        fn pr_record(&self, number: u64) -> PullRequest {
            PullRequest {
                number,
                url: format!("https://github.com/o/r/pull/{number}"),
                title: "Add thing".into(),
                body: None,
                state: self.pr_state,
                draft: self.draft,
                source_branch: "feature".into(),
                target_branch: "main".into(),
                author: "octocat".into(),
                mergeable: self.mergeable,
                mergeable_state: Some(self.mergeable_state.clone()),
                head_sha: Some(self.head_sha.clone()),
                created_at: String::new(),
                updated_at: self
                    .updated_at
                    .clone()
                    .unwrap_or_else(|| format!("rev-{}", self.revision)),
            }
        }

        /// The reviews `list_reviews` and the folded observation both serve.
        fn reviews(&self) -> Vec<Review> {
            self.approvals
                .iter()
                .map(|a| Review {
                    author: a.clone(),
                    verdict: ReviewVerdict::Approve,
                    body: None,
                    submitted_at: "2026-01-01T00:00:00Z".into(),
                    id: None,
                    commit_sha: None,
                })
                .chain(self.extra_reviews.iter().cloned())
                .collect()
        }

        /// The probe signals `merge_requirements` and the folded observation
        /// both serve — minus the branch rules, which `merge_requirements`
        /// folds in and the observation leaves to `branch_rules`.
        fn signals(&self) -> MergeRequirementSignals {
            MergeRequirementSignals {
                merge_state_status: Some(
                    self.merge_state_status
                        .clone()
                        .unwrap_or_else(|| self.mergeable_state.to_uppercase()),
                ),
                review_decision: (!self.approvals.is_empty()).then_some(ReviewDecision::Approved),
                checks: self.checks.clone(),
                checks_head_sha: None,
                checks_known: true,
                head_committed_at: None,
                branch_rules: None,
                is_in_merge_queue: self.in_merge_queue,
                merge_queue_removal: self.merge_queue_removal.clone(),
                merge_queue_entry: self.merge_queue_entry.clone(),
            }
        }
    }

    /// The base branch's rules every stub read reports.
    fn stub_branch_rules() -> BranchRules {
        BranchRules {
            required_approving_review_count: Some(1),
            required_conversation_resolution: Some(true),
            required_status_checks: vec!["build".into()],
        }
    }

    /// Side effect run at the start of every `get_pr` (with the PR number),
    /// standing in for work that happens elsewhere in the daemon while a
    /// sweep is mid-flight — e.g. a sibling sweep pausing the shared gate.
    type GetPrHook = Box<dyn Fn(u64) + Send + Sync>;

    #[derive(Clone)]
    struct StubForge {
        state: Arc<Mutex<ForgeState>>,
        get_pr_calls: Arc<std::sync::atomic::AtomicUsize>,
        get_pr_numbers: Arc<Mutex<Vec<u64>>>,
        on_get_pr: Arc<Mutex<Option<GetPrHook>>>,
        /// Calls per sub-read method name (the reads a fingerprint-unchanged
        /// poll is expected to skip).
        sub_fetch_calls: Arc<Mutex<HashMap<&'static str, usize>>>,
    }

    impl StubForge {
        fn new() -> Self {
            Self {
                state: Arc::new(Mutex::new(ForgeState::default())),
                get_pr_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                get_pr_numbers: Arc::new(Mutex::new(Vec::new())),
                on_get_pr: Arc::new(Mutex::new(None)),
                sub_fetch_calls: Arc::new(Mutex::new(HashMap::new())),
            }
        }

        /// Mutate the forge state AND bump the PR's `updatedAt` stand-in.
        fn edit(&self, f: impl FnOnce(&mut ForgeState)) {
            let mut s = self.state.lock().unwrap();
            f(&mut s);
            s.revision += 1;
        }

        /// Mutate the forge state WITHOUT bumping `updatedAt` — check-run
        /// and merge-queue movement, which the forge's PR record does not
        /// reflect.
        fn edit_quiet(&self, f: impl FnOnce(&mut ForgeState)) {
            f(&mut self.state.lock().unwrap());
        }

        fn count_sub_fetch(&self, method: &'static str) {
            *self
                .sub_fetch_calls
                .lock()
                .unwrap()
                .entry(method)
                .or_default() += 1;
        }

        /// Calls to one sub-read method so far.
        fn sub_fetches(&self, method: &'static str) -> usize {
            self.sub_fetch_calls
                .lock()
                .unwrap()
                .get(method)
                .copied()
                .unwrap_or_default()
        }

        /// Install (or clear) the per-`get_pr` side effect.
        fn set_on_get_pr(&self, hook: Option<GetPrHook>) {
            *self.on_get_pr.lock().unwrap() = hook;
        }

        /// Snapshot-fetch attempts so far: `get_pr` is called exactly once
        /// per [`fetch_pr_full`] attempt (successful or not).
        fn fetches(&self) -> usize {
            self.get_pr_calls.load(std::sync::atomic::Ordering::SeqCst)
        }

        /// Drain the PR numbers fetched since the last drain, in call order.
        fn take_fetched_numbers(&self) -> Vec<u64> {
            std::mem::take(&mut *self.get_pr_numbers.lock().unwrap())
        }
    }

    fn unsupported<T>(what: &str) -> intent_sourcecontrol::Result<T> {
        Err(intent_sourcecontrol::Error::Unsupported(what.to_string()))
    }

    #[async_trait]
    impl SourceControl for StubForge {
        fn provider_id(&self) -> &'static str {
            "stub"
        }
        fn capabilities(&self) -> ScCapabilities {
            ScCapabilities {
                draft_prs: true,
                squash_merge: true,
                rebase_merge: true,
                review_required_changes: true,
                check_runs: true,
                issues: true,
            }
        }
        async fn check_auth(&self) -> intent_sourcecontrol::Result<AuthStatus> {
            Ok(AuthStatus {
                authenticated: true,
                login: Some("octocat".into()),
                scopes: vec![],
            })
        }
        async fn get_user(&self) -> intent_sourcecontrol::Result<UserIdentity> {
            unsupported("get_user")
        }
        async fn list_repos(&self, _: PageParams) -> intent_sourcecontrol::Result<Page<Repo>> {
            unsupported("list_repos")
        }
        async fn search_repos(
            &self,
            _: &str,
            _: PageParams,
        ) -> intent_sourcecontrol::Result<Page<Repo>> {
            unsupported("search_repos")
        }
        async fn get_repo(&self, _: &str, _: &str) -> intent_sourcecontrol::Result<Repo> {
            unsupported("get_repo")
        }
        async fn list_remote_branches(
            &self,
            _: &str,
            _: &str,
            _: Option<&str>,
            _: PageParams,
        ) -> intent_sourcecontrol::Result<Page<Branch>> {
            unsupported("list_remote_branches")
        }
        async fn get_file_content(
            &self,
            _: &RepoRef,
            _: &str,
            _: Option<&str>,
        ) -> intent_sourcecontrol::Result<Option<String>> {
            Ok(None)
        }
        async fn create_pr(
            &self,
            _: &RepoRef,
            _: NewPullRequest,
        ) -> intent_sourcecontrol::Result<PullRequest> {
            unsupported("create_pr")
        }
        async fn rate_limit_status(&self) -> intent_sourcecontrol::Result<RateLimitStatus> {
            self.count_sub_fetch("rate_limit_status");
            let hangs = self.state.lock().unwrap().hang_rate_limit_status;
            if hangs {
                std::future::pending::<()>().await;
            }
            let s = self.state.lock().unwrap();
            if s.fail_rate_limit_status {
                return Err(intent_sourcecontrol::Error::Api(
                    "rate_limit probe down".into(),
                ));
            }
            Ok(RateLimitStatus {
                reset_at: s.rate_limit_reset_at,
                remaining: s.rate_limit_remaining,
                limit: s.rate_limit_limit,
            })
        }
        fn rate_limit_probe_interval(&self) -> Duration {
            self.state.lock().unwrap().rate_limit_probe_interval
        }
        async fn get_pr(
            &self,
            _: &RepoRef,
            number: u64,
        ) -> intent_sourcecontrol::Result<PullRequest> {
            self.get_pr_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.get_pr_numbers.lock().unwrap().push(number);
            if let Some(hook) = self.on_get_pr.lock().unwrap().as_ref() {
                hook(number);
            }
            let s = self.state.lock().unwrap().clone();
            if s.hang_get_pr == Some(number) {
                // A TCP connection that went dark: the future never resolves.
                std::future::pending::<()>().await;
            }
            if s.fail_get_pr {
                return Err(intent_sourcecontrol::Error::Unsupported(
                    "forge down".into(),
                ));
            }
            if s.rate_limit_get_pr {
                return Err(intent_sourcecontrol::Error::RateLimited(
                    "API rate limit exceeded".into(),
                ));
            }
            Ok(s.pr_record(number))
        }
        async fn list_prs(
            &self,
            _: &RepoRef,
            _: PrQuery,
        ) -> intent_sourcecontrol::Result<Page<PullRequest>> {
            // Empty page (not `Unsupported`): the terminal-refresh path runs
            // relink discovery for merged/closed linked PRs, and an empty
            // page exercises the clean "no matching open PR" branch instead
            // of the discovery-failure degrade arm.
            Ok(Page {
                items: vec![],
                next_cursor: None,
            })
        }
        async fn update_pr(
            &self,
            _: &RepoRef,
            _: u64,
            _: PrPatch,
        ) -> intent_sourcecontrol::Result<PullRequest> {
            unsupported("update_pr")
        }
        async fn merge_pr(
            &self,
            _: &RepoRef,
            _: u64,
            _: MergeMethod,
            _: MergeOptions,
        ) -> intent_sourcecontrol::Result<MergeOutcome> {
            unsupported("merge_pr")
        }
        async fn mergeability(
            &self,
            _: &RepoRef,
            _: u64,
        ) -> intent_sourcecontrol::Result<Mergeability> {
            unsupported("mergeability")
        }
        async fn update_branch(&self, _: &RepoRef, _: u64) -> intent_sourcecontrol::Result<()> {
            unsupported("update_branch")
        }
        async fn submit_review(
            &self,
            _: &RepoRef,
            _: u64,
            _: ReviewVerdict,
            _: Option<String>,
        ) -> intent_sourcecontrol::Result<Review> {
            unsupported("submit_review")
        }
        async fn list_reviews(
            &self,
            _: &RepoRef,
            _: u64,
        ) -> intent_sourcecontrol::Result<Vec<Review>> {
            self.count_sub_fetch("list_reviews");
            let s = self.state.lock().unwrap();
            if s.rate_limit_list_reviews {
                return Err(intent_sourcecontrol::Error::RateLimited(
                    "API rate limit exceeded".into(),
                ));
            }
            if s.fail_list_reviews {
                return Err(intent_sourcecontrol::Error::Unsupported(
                    "reviews down".into(),
                ));
            }
            Ok(s.reviews())
        }
        async fn merge_requirements(
            &self,
            _: &RepoRef,
            _: u64,
        ) -> intent_sourcecontrol::Result<MergeRequirementSignals> {
            self.count_sub_fetch("merge_requirements");
            let s = self.state.lock().unwrap().clone();
            if s.fail_merge_requirements {
                return Err(intent_sourcecontrol::Error::Unsupported(
                    "probe down".into(),
                ));
            }
            let mut signals = s.signals();
            signals.branch_rules = Some(stub_branch_rules());
            Ok(signals)
        }
        async fn branch_rules(
            &self,
            _: &RepoRef,
            _: &str,
        ) -> intent_sourcecontrol::Result<BranchRules> {
            self.count_sub_fetch("branch_rules");
            Ok(stub_branch_rules())
        }
        async fn open_pr_files(
            &self,
            _: &RepoRef,
        ) -> intent_sourcecontrol::Result<Option<Arc<intent_sourcecontrol::OpenPrFilesListing>>>
        {
            self.count_sub_fetch("open_pr_files");
            let s = self.state.lock().unwrap();
            if s.fail_open_prs {
                return Err(intent_sourcecontrol::Error::Api(
                    "open PR listing down".into(),
                ));
            }
            Ok(s.open_prs.clone())
        }
        async fn pr_observation(
            &self,
            _: &RepoRef,
            number: u64,
        ) -> intent_sourcecontrol::Result<Option<PrObservation>> {
            let s = self.state.lock().unwrap().clone();
            let Some(folded) = s.folded else {
                return Ok(None);
            };
            self.count_sub_fetch("pr_observation");
            if folded.rate_limited {
                return Err(intent_sourcecontrol::Error::RateLimited(
                    "API rate limit exceeded".into(),
                ));
            }
            if folded.fail {
                return Err(intent_sourcecontrol::Error::Api("folded read down".into()));
            }
            let (review_comment_count, unresolved) =
                crate::pr_ops::count_thread_comments(&thread_page(&s.threads));
            Ok(Some(PrObservation {
                ancestry_identity: None,
                pr: s.pr_record(number),
                signals: s.signals(),
                reviews: (!folded.overflow_reviews).then(|| s.reviews()),
                threads: (!folded.overflow_threads).then_some(ReviewThreadTally {
                    review_comment_count,
                    unresolved,
                }),
                conversation_count: i64::try_from(s.conversation_comments.min(FORGE_PAGE_CEILING))
                    .unwrap(),
            }))
        }
        async fn list_comments(
            &self,
            _: &RepoRef,
            _: u64,
        ) -> intent_sourcecontrol::Result<Vec<Comment>> {
            self.count_sub_fetch("list_comments");
            let (n, fail, rate_limited) = {
                let s = self.state.lock().unwrap();
                (
                    s.conversation_comments,
                    s.fail_list_comments,
                    s.rate_limit_list_comments,
                )
            };
            if rate_limited {
                return Err(intent_sourcecontrol::Error::RateLimited(
                    "API rate limit exceeded".into(),
                ));
            }
            if fail {
                return Err(intent_sourcecontrol::Error::Unsupported(
                    "comments down".into(),
                ));
            }
            Ok((0..n.min(FORGE_PAGE_CEILING))
                .map(|i| Comment {
                    id: i.to_string(),
                    author: "octocat".into(),
                    body: "hi".into(),
                    path: None,
                    line: None,
                    created_at: String::new(),
                    url: None,
                })
                .collect())
        }
        async fn add_comment(
            &self,
            _: &RepoRef,
            _: u64,
            _: &str,
            _: Option<CommentAnchor>,
        ) -> intent_sourcecontrol::Result<Comment> {
            unsupported("add_comment")
        }
        async fn review_decision(
            &self,
            _: &RepoRef,
            _: u64,
        ) -> intent_sourcecontrol::Result<Option<ReviewDecision>> {
            self.count_sub_fetch("review_decision");
            Ok(None)
        }
        async fn list_review_comments(
            &self,
            _: &RepoRef,
            _: u64,
            _: PageParams,
        ) -> intent_sourcecontrol::Result<Page<ReviewComment>> {
            self.count_sub_fetch("list_review_comments");
            unsupported("list_review_comments")
        }
        async fn reply_to_review_comment(
            &self,
            _: &RepoRef,
            _: u64,
            _: u64,
            _: &str,
        ) -> intent_sourcecontrol::Result<ReviewComment> {
            unsupported("reply_to_review_comment")
        }
        async fn get_review_threads(
            &self,
            _: &RepoRef,
            _: u64,
            _: PageParams,
        ) -> intent_sourcecontrol::Result<Page<ReviewThread>> {
            self.count_sub_fetch("get_review_threads");
            let s = self.state.lock().unwrap();
            if s.fail_get_review_threads {
                return Err(intent_sourcecontrol::Error::Unsupported(
                    "threads down".into(),
                ));
            }
            Ok(Page {
                items: thread_page(&s.threads),
                next_cursor: None,
            })
        }
        async fn resolve_thread(&self, _: &str) -> intent_sourcecontrol::Result<bool> {
            unsupported("resolve_thread")
        }
        async fn unresolve_thread(&self, _: &str) -> intent_sourcecontrol::Result<bool> {
            unsupported("unresolve_thread")
        }
        async fn check_runs(
            &self,
            _: &RepoRef,
            _: &str,
        ) -> intent_sourcecontrol::Result<Vec<CheckRun>> {
            self.count_sub_fetch("check_runs");
            Ok(Vec::new())
        }
        async fn create_issue(
            &self,
            _: &RepoRef,
            _: &str,
            _: Option<&str>,
        ) -> intent_sourcecontrol::Result<Issue> {
            unsupported("create_issue")
        }
        async fn get_issue(&self, _: &RepoRef, _: u64) -> intent_sourcecontrol::Result<Issue> {
            unsupported("get_issue")
        }
        async fn list_issues(
            &self,
            _: &RepoRef,
            _: IssueQuery,
        ) -> intent_sourcecontrol::Result<Page<Issue>> {
            unsupported("list_issues")
        }
    }

    fn workspace(id: &WorkspaceId) -> Workspace {
        let ts = now_iso();
        Workspace {
            id: id.clone(),
            title: "WS".to_string(),
            branch: "main".to_string(),
            created_at: ts.clone(),
            updated_at: ts,
            repository_owner: Some("o".into()),
            repository_name: Some("r".into()),
            ..Default::default()
        }
    }

    fn agent(ws: &WorkspaceId, id: &str) -> AgentSession {
        AgentSession {
            id: AgentId::from(id),
            workspace_id: ws.clone(),
            name: "Owner".to_string(),
            name_explicitly_set: true,
            status: AgentStatus::Active,
            created_at: now_iso(),
            updated_at: now_iso(),
            ..Default::default()
        }
    }

    /// Store + Services (event bus wired, stub forge injected) + workspace +
    /// owning agent. The debounce defaults to its floor so a test can drive
    /// coalescing without sleeping a minute.
    async fn setup() -> (
        TempDb,
        tempfile::TempDir,
        Services,
        StubForge,
        WorkspaceId,
        AgentId,
    ) {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws = WorkspaceId::new();
        store.insert_workspace(&workspace(&ws)).await.expect("ws");
        let owner = AgentId::from("agent-prmon");
        store
            .insert_agent_session(&agent(&ws, "agent-prmon"))
            .await
            .expect("agent");
        let bus = EventBus::new(store.clone());
        let forge = StubForge::new();
        let root = tempfile::tempdir().expect("temp workspaces root");
        let services = Services::new_with_file_secrets(
            store,
            intent_core::FileSecretStore::with_path(root.path().join("secrets.json")),
        )
        .with_event_bus(bus)
        .with_workspaces_root(root.path().to_path_buf())
        .with_source_control(Arc::new(forge.clone()));
        (tmp, root, services, forge, ws, owner)
    }

    /// A second process on the same tenant database: its own store handle,
    /// services and forge, sharing only the rows.
    async fn second_process(db: &TempDb, root: &tempfile::TempDir) -> (Services, StubForge) {
        let store = Store::open(&db.path).await.expect("open second store");
        let forge = StubForge::new();
        let services = Services::new_with_file_secrets(
            store,
            intent_core::FileSecretStore::with_path(root.path().join("secrets-b.json")),
        )
        .with_workspaces_root(root.path().to_path_buf())
        .with_source_control(Arc::new(forge.clone()));
        (services, forge)
    }

    /// The pause lives on the shared budget row (slice 3a2): process A's
    /// sweep hits the forge rate limit, and process B's next background
    /// forge job makes no forge call until the deadline, while every
    /// monitor row names the deadline both processes read.
    #[tokio::test]
    async fn a_pause_opened_by_one_process_stops_the_other() {
        let (db, root, a, forge, ws, owner) = setup().await;
        let monitor = register(&a, &ws, &owner).await;
        let (b, forge_b) = second_process(&db, &root).await;
        assert!(!b.sweeps_rate_limited().await);

        forge.edit(|s| s.rate_limit_get_pr = true);
        a.poll_pr_monitors().await;
        assert!(a.sweeps_rate_limited().await, "A's own sweep paused");
        assert!(b.sweeps_rate_limited().await, "B reads the pause A opened");
        let until = b.sweep_rate_limit_paused_until().await.expect("deadline");
        assert_eq!(a.sweep_rate_limit_paused_until().await, Some(until.clone()));

        forge_b.take_fetched_numbers();
        b.poll_pr_monitors().await;
        assert!(
            forge_b.take_fetched_numbers().is_empty(),
            "B's monitor sweep made no forge call during A's pause"
        );
        let row = b.store().get_pr_monitor(&monitor.monitor_id).await.unwrap();
        assert_eq!(
            row.last_error.as_deref(),
            Some(crate::rate_limit::pause_error(Some(&until)).as_str()),
            "the monitor row carries the pause annotation"
        );

        // The deadline passes: B polls again, and its poll clears the stamp.
        b.expire_forge_pause().await;
        b.poll_pr_monitors().await;
        assert_eq!(forge_b.take_fetched_numbers(), vec![42]);
        assert!(!a.sweeps_rate_limited().await);
    }

    /// Two processes draw background forge calls from one bucket: once
    /// process A spent it, process B's monitor sweep makes no forge call.
    #[tokio::test]
    async fn the_budget_is_shared_across_handles() {
        let (db, root, a, _forge, ws, owner) = setup().await;
        let monitor = register(&a, &ws, &owner).await;
        let (b, forge_b) = second_process(&db, &root).await;
        match b.take_sweep_budget(1).await {
            crate::forge_budget::SweepBudget::Granted(reservation) => reservation.settle().await,
            other => panic!("a new bucket is full: {other:?}"),
        }
        a.exhaust_forge_budget().await;
        assert!(matches!(
            b.take_sweep_budget(PR_MONITOR_REQUESTS_PER_POLL).await,
            crate::forge_budget::SweepBudget::Wait(_)
        ));
        forge_b.take_fetched_numbers();
        b.poll_pr_monitors().await;
        assert!(
            forge_b.take_fetched_numbers().is_empty(),
            "B found the shared bucket empty"
        );
        let row = b.store().get_pr_monitor(&monitor.monitor_id).await.unwrap();
        assert_eq!(row.last_error, None);
    }

    /// An empty bucket is a deferral, not a failure: the sweep makes no
    /// forge call, opens no pause and leaves the monitor row as it was, so
    /// the monitor is due again once tokens refill.
    #[tokio::test]
    async fn an_empty_bucket_defers_without_a_failure() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        let before = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        svc.exhaust_forge_budget().await;
        forge.take_fetched_numbers();
        svc.poll_pr_monitors().await;
        assert!(forge.take_fetched_numbers().is_empty(), "no forge call");
        assert!(!svc.sweeps_rate_limited().await, "no pause");
        let after = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(after.last_error, None, "no failure recorded");
        assert_eq!(after.last_polled_at, before.last_polled_at, "not a poll");
        assert_eq!(after.updated_at, before.updated_at);
    }

    async fn committed_monitor_tail(terminal: bool, closing_manager: bool) {
        use crate::periodic_shutdown_tests::{drain_held, entered, hold};
        let (db, _root, svc, forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        if terminal {
            forge.edit(|s| s.pr_state = PrState::Merged);
        } else {
            forge.edit(|s| s.conversation_comments = 2);
            svc.poll_pr_monitors().await;
            assert!(!svc
                .store()
                .get_pr_monitor(&monitor.monitor_id)
                .await
                .unwrap()
                .pending_changes
                .is_empty());
        }
        let commit = hold(&svc, "monitor");
        let service = svc.clone();
        let workspace = ws.clone();
        let id = monitor.monitor_id.clone();
        let task = intent_core::spawn_daemon(async move {
            if terminal {
                service.poll_pr_monitors().await;
            } else {
                service.pr_monitor_flush(&workspace, &id).await.unwrap();
            }
        });
        entered(&commit).await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(row.pending_changes.is_empty());
        assert_eq!(
            row.state,
            if terminal {
                PrMonitorState::Completed
            } else {
                PrMonitorState::Active
            }
        );
        if !terminal {
            assert_eq!(row.baseline_snapshot, row.last_snapshot);
        }
        let manager = closing_manager.then(|| {
            let manager = Arc::new(crate::agent_manager::AgentManager::new(
                svc.clone(),
                Arc::new(crate::agent_manager::BusEventSink::new(
                    svc.event_bus.clone().unwrap(),
                )),
                1,
            ));
            svc.attach_agent_manager(&manager);
            manager.begin_shutdown();
            manager
        });
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        drain_held(&svc, &commit).await;
        if let Some(manager) = manager {
            manager.shutdown().await;
        }
        svc.event_bus.as_ref().unwrap().shutdown().await.unwrap();
        svc.store().close().await;
        let reopened = Store::open(&db.path).await.unwrap();
        let session = reopened
            .get_agent_session_with_transcript(&owner)
            .await
            .unwrap();
        if closing_manager {
            let queue = reopened.load_all_agent_queues().await.unwrap();
            assert_eq!(queue.len(), 1);
            assert_eq!(queue[0].agent_id, owner);
            assert!(queue[0].payload.to_string().contains("[PR monitor o/r#42]"));
        } else {
            assert!(serde_json::to_string(&session.messages)
                .unwrap()
                .contains("[PR monitor o/r#42]"));
        }
        let events = reopened
            .query_events(&intent_store::EventQuery {
                workspace_id: Some(ws),
                event_types: vec![if terminal {
                    PR_MONITOR_COMPLETED.into()
                } else {
                    PR_MONITOR_EMITTED.into()
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        reopened.close().await;
    }

    #[tokio::test]
    async fn monitor_cleared_baseline_tail_survives_caller_abort() {
        committed_monitor_tail(false, false).await;
    }

    #[tokio::test]
    async fn monitor_completed_tail_survives_poll_abort() {
        committed_monitor_tail(true, false).await;
    }

    #[tokio::test]
    async fn workspace_pr_committed_delta_survives_job_runner_abort() {
        use crate::periodic_shutdown_tests::{drain_held, entered, hold};
        let (db, _root, svc, _forge, ws, _owner) = setup().await;
        let svc = svc.with_pr_refresh_fetch_timeout(Duration::from_millis(100));
        let mut workspace = svc.store().get_workspace(&ws).await.unwrap();
        workspace.repository_owner = Some("o".into());
        workspace.repository_name = Some("r".into());
        workspace.branch = "definitely-other-branch".into();
        workspace.pr_number = Some(42);
        svc.store().update_workspace(&workspace).await.unwrap();
        let commit = hold(&svc, "pr");
        let task = svc
            .spawn_job_runner(
                vec![std::sync::Arc::new(crate::pr_refresh_job::PrRefreshJob)],
                crate::jobs::JobLimits {
                    poll_min: Duration::from_millis(1),
                    poll_max: Duration::from_millis(10),
                    ..crate::jobs::JobLimits::default()
                },
            )
            .expect("an owner runs jobs");
        entered(&commit).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        // The held commit still owns its clone of the pause point: a fetch
        // deadline that cancelled the publication would have dropped it.
        assert!(
            std::sync::Arc::strong_count(&commit) > 1,
            "fetch deadline cancelled committed publication"
        );
        assert!(svc
            .store()
            .get_workspace(&ws)
            .await
            .unwrap()
            .pr_number
            .is_none());
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        drain_held(&svc, &commit).await;
        svc.event_bus.as_ref().unwrap().shutdown().await.unwrap();
        svc.store().close().await;
        let reopened = Store::open(&db.path).await.unwrap();
        let events = reopened
            .query_events(&intent_store::EventQuery {
                workspace_id: Some(ws.clone()),
                event_types: vec!["pr:unlinked".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert!(reopened
            .get_workspace(&ws)
            .await
            .unwrap()
            .pr_number
            .is_none());
        reopened.close().await;
    }

    #[tokio::test]
    async fn monitor_baseline_tail_queues_for_closing_manager() {
        committed_monitor_tail(false, true).await;
    }

    #[tokio::test]
    async fn monitor_completed_tail_queues_for_closing_manager() {
        committed_monitor_tail(true, true).await;
    }

    /// Register a monitor on PR 42 for the setup fixture's owner.
    async fn register(svc: &Services, ws: &WorkspaceId, owner: &AgentId) -> PrMonitor {
        svc.pr_monitor_register(ws, owner, "o", "r", 42)
            .await
            .expect("register")
            .0
    }

    /// The owner's persisted messages, serialized (wake assertions).
    async fn owner_messages(svc: &Services, owner: &AgentId) -> String {
        let session = svc
            .store()
            .get_agent_session_with_transcript(owner)
            .await
            .unwrap();
        serde_json::to_string(&session.messages).unwrap()
    }

    /// A baseline snapshot the diff tests mutate one field at a time.
    fn snapshot(f: impl FnOnce(&mut PrMonitorSnapshot)) -> PrMonitorSnapshot {
        let mut s = PrMonitorSnapshot {
            title: "Add thing".into(),
            url: "https://github.com/o/r/pull/42".into(),
            head_sha: Some("aaaaaaaa".into()),
            head_ref: None,
            conversation_count: 1,
            review_comment_count: 2,
            requirements: MergeRequirements {
                ancestry: intent_sourcecontrol::PrAncestry::Unknown,
                branch_update_required: None,
                state: "open".into(),
                is_draft: false,
                has_conflicts: false,
                is_behind: false,
                mergeable: Some(true),
                checks: pr_ops::MergeRequirementsChecks {
                    total: 1,
                    passed: 0,
                    failed: 0,
                    pending: 1,
                    skipped: 0,
                    items: vec![pr_ops::MergeRequirementCheck {
                        name: "build".into(),
                        status: "pending".into(),
                        required: true,
                        url: None,
                    }],
                    failing_required: vec![],
                    pending_required: vec!["build".into()],
                    required_known: true,
                },
                approvals: pr_ops::MergeRequirementsApprovals {
                    decision: "review_required".into(),
                    have: 0,
                    needed: Some(1),
                    changes_requested: 0,
                    latest_reviews: None,
                },
                threads: pr_ops::MergeRequirementsThreads {
                    unresolved: Some(1),
                    resolution_required: Some(true),
                },
                merge_state_status: Some("BLOCKED".into()),
                merge_blocked_reason: None,
                rules_known: true,
                is_in_merge_queue: None,
                checks_not_started: None,
                merge_queue_ejection: None,
                merge_queue: None,
            },
            ejection_tracked: true,
            skipped_tracked: true,
            checks_unobserved: false,
            checks_seed_pending: false,
            status_checks: Some(Vec::new()),
            required_check_names: None,
            observed_at: None,
            pr_updated_at: None,
            checks_not_started_delivered: None,
            latest_reviews_carried: false,
            branch_update_required_last_known: None,
            unresolved_threads_last_known: None,
            mergeable_last_known: None,
            merge_state_status_last_known: None,
            has_conflicts_last_known: false,
            merge_blocked_reason_last_known: None,
            overlapping_prs: None,
        };
        f(&mut s);
        s
    }

    /// Clear every merge-requirements blocker on the [`snapshot`] fixture —
    /// the truly-mergeable checklist shape [`requirements_ready`] accepts.
    fn ready_requirements(req: &mut MergeRequirements) {
        req.branch_update_required = Some(false);
        req.checks.passed = 1;
        req.checks.pending = 0;
        req.checks.items[0].status = "passed".into();
        req.checks.pending_required.clear();
        req.approvals.decision = "approved".into();
        req.approvals.have = 1;
        req.threads.unresolved = Some(0);
        req.merge_state_status = Some("CLEAN".into());
    }

    /// A merge-queued PR is being handled by the queue, not awaiting agent
    /// action: even a CLEAN, fully clear checklist must not read as ready,
    /// and the queued flag projects into the `lastSnapshot` wire summary
    /// (presence-detected — absent when not queued or unknown).
    #[test]
    fn a_queued_pr_is_not_ready_and_projects_into_last_snapshot() {
        let mut s = snapshot(|s| ready_requirements(&mut s.requirements));
        assert!(requirements_ready(&s.requirements), "fixture starts ready");
        s.requirements.is_in_merge_queue = Some(true);
        assert!(
            !requirements_ready(&s.requirements),
            "a queued PR never reads ready"
        );

        let ts = "2026-01-01T00:00:00Z".to_string();
        let mut m = PrMonitor {
            monitor_id: PrMonitorId::new(),
            workspace_id: WorkspaceId::from("ws-1"),
            agent_id: AgentId::from("agent-1"),
            repo_owner: "o".into(),
            repo_name: "r".into(),
            pr_number: 42,
            state: PrMonitorState::Active,
            last_snapshot: Some(serde_json::to_string(&s).unwrap()),
            baseline_snapshot: None,
            pending_changes: Vec::new(),
            pending_since: None,
            last_change_at: None,
            last_polled_at: None,
            last_error: None,
            created_at: ts.clone(),
            updated_at: ts,
        };
        let wire = pr_monitor_wire(&m, None);
        assert_eq!(wire["lastSnapshot"]["isInMergeQueue"], json!(true));

        // Not queued / unknown: the key is absent, never null.
        s.requirements.is_in_merge_queue = None;
        m.last_snapshot = Some(serde_json::to_string(&s).unwrap());
        let wire = pr_monitor_wire(&m, None);
        assert!(wire["lastSnapshot"].get("isInMergeQueue").is_none());
        // Same presence rule for the ejection event.
        assert!(wire["lastSnapshot"].get("mergeQueueEjection").is_none());
        s.requirements.merge_queue_ejection = Some(pr_ops::MergeQueueEjection {
            at: "2026-01-02T03:04:05Z".into(),
            reason: Some("failed_checks".into()),
        });
        m.last_snapshot = Some(serde_json::to_string(&s).unwrap());
        let wire = pr_monitor_wire(&m, None);
        assert_eq!(
            wire["lastSnapshot"]["mergeQueueEjection"],
            json!({ "at": "2026-01-02T03:04:05Z", "reason": "failed_checks" })
        );
    }

    /// `pausedUntil` follows the same presence rule: an ACTIVE row carries
    /// the global rate-limit pause deadline while the gate is closed, and
    /// the key is absent (never null) when the gate is open or the row is
    /// terminal — a completed monitor is not being polled either way.
    #[test]
    fn paused_until_projects_only_onto_active_rows_while_paused() {
        let ts = "2026-01-01T00:00:00Z".to_string();
        let mut m = PrMonitor {
            monitor_id: PrMonitorId::new(),
            workspace_id: WorkspaceId::from("ws-1"),
            agent_id: AgentId::from("agent-1"),
            repo_owner: "o".into(),
            repo_name: "r".into(),
            pr_number: 42,
            state: PrMonitorState::Active,
            last_snapshot: None,
            baseline_snapshot: None,
            pending_changes: Vec::new(),
            pending_since: None,
            last_change_at: None,
            last_polled_at: None,
            last_error: Some(
                "rate limited; PR monitor polling paused until 2026-09-17T02:39:15Z".into(),
            ),
            created_at: ts.clone(),
            updated_at: ts,
        };
        let wire = pr_monitor_wire(&m, Some("2026-09-17T02:39:15Z"));
        assert_eq!(wire["pausedUntil"], json!("2026-09-17T02:39:15Z"));
        assert_eq!(
            wire["lastError"],
            json!("rate limited; PR monitor polling paused until 2026-09-17T02:39:15Z")
        );

        let wire = pr_monitor_wire(&m, None);
        assert!(wire.get("pausedUntil").is_none(), "{wire}");

        m.state = PrMonitorState::Completed;
        let wire = pr_monitor_wire(&m, Some("2026-09-17T02:39:15Z"));
        assert!(wire.get("pausedUntil").is_none(), "{wire}");
    }

    /// An unreadable thread count (`threads.unresolved == None`) is unknown,
    /// not clear: it never promotes to ready while the branch requires
    /// resolution, reads ready when resolution is not required (the count is
    /// irrelevant to merging), and the `lastSnapshot` summary omits the key
    /// rather than serving `null` or `0`.
    #[test]
    fn an_unknown_thread_count_is_not_ready_when_resolution_is_required() {
        let mut s = snapshot(|s| ready_requirements(&mut s.requirements));
        assert!(requirements_ready(&s.requirements), "fixture starts ready");
        s.requirements.threads.unresolved = None;
        assert_eq!(s.requirements.threads.resolution_required, Some(true));
        assert!(
            !requirements_ready(&s.requirements),
            "unknown resolution state never reads ready while resolution is required"
        );
        s.requirements.threads.resolution_required = None;
        assert!(
            requirements_ready(&s.requirements),
            "unknown resolution state does not block when rules are unreadable"
        );
        s.requirements.threads.resolution_required = Some(false);
        assert!(requirements_ready(&s.requirements));

        s.requirements.threads.resolution_required = Some(true);
        let ts = "2026-01-01T00:00:00Z".to_string();
        let mut m = PrMonitor {
            monitor_id: PrMonitorId::new(),
            workspace_id: WorkspaceId::from("ws-1"),
            agent_id: AgentId::from("agent-1"),
            repo_owner: "o".into(),
            repo_name: "r".into(),
            pr_number: 42,
            state: PrMonitorState::Active,
            last_snapshot: Some(serde_json::to_string(&s).unwrap()),
            baseline_snapshot: None,
            pending_changes: Vec::new(),
            pending_since: None,
            last_change_at: None,
            last_polled_at: None,
            last_error: None,
            created_at: ts.clone(),
            updated_at: ts,
        };
        let wire = pr_monitor_wire(&m, None);
        assert!(wire["lastSnapshot"]["threads"].get("unresolved").is_none());
        assert_eq!(
            wire["lastSnapshot"]["threads"]["resolutionRequired"],
            json!(true)
        );

        s.requirements.threads.unresolved = Some(3);
        m.last_snapshot = Some(serde_json::to_string(&s).unwrap());
        let wire = pr_monitor_wire(&m, None);
        assert_eq!(wire["lastSnapshot"]["threads"]["unresolved"], json!(3));
    }

    /// A thread-count delta is never reported against an unknown count.
    /// Baseline `Some(1)` → degraded `None` is silent; a count never known
    /// before recovers as a neutral "readable again" line (no `thread(s)
    /// resolved` verb); a degraded read carrying the last known count
    /// reports only a recovered count that differs from it; the
    /// baseline→recovered diff (same count) has no thread line at all, and
    /// unknown→unknown is silent.
    #[test]
    fn diff_never_fabricates_a_thread_delta_across_an_unknown_count() {
        let baseline = snapshot(|_| {});
        assert_eq!(baseline.requirements.threads.unresolved, Some(1));
        let degraded = snapshot(|s| s.requirements.threads.unresolved = None);
        let carried = snapshot(|s| {
            s.requirements.threads.unresolved = None;
            s.unresolved_threads_last_known = Some(1);
        });
        let recovered = snapshot(|_| {});

        assert_eq!(diff_snapshots(&baseline, &degraded), Vec::<String>::new());
        assert_eq!(diff_snapshots(&baseline, &carried), Vec::<String>::new());
        assert_eq!(diff_snapshots(&carried, &recovered), Vec::<String>::new());
        let resolved = snapshot(|s| s.requirements.threads.unresolved = Some(0));
        assert_eq!(
            diff_snapshots(&carried, &resolved),
            vec!["thread(s) resolved: 1 → 0 unresolved"]
        );

        let changes = diff_snapshots(&degraded, &recovered);
        assert!(
            changes.iter().all(|c| !c.starts_with("thread(s)")),
            "no thread delta on recovery: {changes:?}"
        );
        assert!(changes
            .iter()
            .any(|c| c == "review threads readable again: 1 unresolved"));

        let changes = diff_snapshots(&baseline, &recovered);
        assert!(
            changes.iter().all(|c| !c.contains("thread")),
            "same count, no thread line: {changes:?}"
        );

        assert!(diff_snapshots(&degraded, &degraded).is_empty());
    }

    #[test]
    fn diff_reports_nothing_when_the_snapshot_is_unchanged() {
        let a = snapshot(|_| {});
        assert!(diff_snapshots(&a, &a).is_empty());
    }

    #[test]
    fn diff_detects_each_field_class() {
        let base = snapshot(|_| {});

        let merged = snapshot(|s| s.requirements.state = "merged".into());
        assert!(diff_snapshots(&base, &merged)
            .iter()
            .any(|c| c == "state: open → merged"));

        let draft = snapshot(|s| s.requirements.is_draft = true);
        assert!(diff_snapshots(&base, &draft)
            .iter()
            .any(|c| c == "marked as draft"));

        let pushed = snapshot(|s| s.head_sha = Some("bbbbbbbb".into()));
        assert!(diff_snapshots(&base, &pushed)
            .iter()
            .any(|c| c.contains("new commits pushed") && c.contains("bbbbbbbb")));

        let approved = snapshot(|s| {
            s.requirements.approvals.decision = "approved".into();
            s.requirements.approvals.have = 1;
        });
        let changes = diff_snapshots(&base, &approved);
        assert!(changes
            .iter()
            .any(|c| c == "review decision: review_required → approved"));
        assert!(changes.iter().any(|c| c.contains("new approval")));

        let withdrawn = snapshot(|s| {
            s.requirements.approvals.decision = "approved".into();
            s.requirements.approvals.have = 0;
        });
        assert!(diff_snapshots(&approved, &withdrawn)
            .iter()
            .any(|c| c.contains("approval withdrawn")));

        let requested = snapshot(|s| s.requirements.approvals.changes_requested = 1);
        assert!(diff_snapshots(&base, &requested)
            .iter()
            .any(|c| c == "changes-requested reviews: 0 → 1"));

        let commented = snapshot(|s| s.conversation_count = 3);
        assert!(diff_snapshots(&base, &commented)
            .iter()
            .any(|c| c.starts_with("+2 conversation comments")));

        let reviewed = snapshot(|s| s.review_comment_count = 3);
        assert!(diff_snapshots(&base, &reviewed)
            .iter()
            .any(|c| c.starts_with("+1 review comment ")));

        let resolved = snapshot(|s| s.requirements.threads.unresolved = Some(0));
        assert!(diff_snapshots(&base, &resolved)
            .iter()
            .any(|c| c.starts_with("thread(s) resolved")));

        let unresolved = snapshot(|s| s.requirements.threads.unresolved = Some(2));
        assert!(diff_snapshots(&base, &unresolved)
            .iter()
            .any(|c| c.starts_with("thread(s) unresolved/opened")));

        let conflicted = snapshot(|s| s.requirements.has_conflicts = true);
        assert!(diff_snapshots(&base, &conflicted)
            .iter()
            .any(|c| c == "merge conflicts appeared"));

        let behind = snapshot(|s| {
            s.requirements.is_behind = true;
            s.requirements.branch_update_required = Some(true);
        });
        assert!(diff_snapshots(&base, &behind)
            .iter()
            .any(|c| c == "forge branch-update requirement available: required before merging"));

        let queued = snapshot(|s| s.requirements.is_in_merge_queue = Some(true));
        assert!(diff_snapshots(&base, &queued)
            .iter()
            .any(|c| c == "entered the merge queue"));
        assert!(diff_snapshots(&queued, &base)
            .iter()
            .any(|c| c == "left the merge queue"));

        let unmergeable = snapshot(|s| s.requirements.mergeable = Some(false));
        assert!(diff_snapshots(&base, &unmergeable)
            .iter()
            .any(|c| c == "mergeable: true → false"));

        let restated = snapshot(|s| s.requirements.merge_state_status = Some("CLEAN".into()));
        assert!(diff_snapshots(&base, &restated)
            .iter()
            .any(|c| c == "merge state: BLOCKED → CLEAN"));

        let blocked =
            snapshot(|s| s.requirements.merge_blocked_reason = Some("merge conflicts".into()));
        assert!(diff_snapshots(&base, &blocked)
            .iter()
            .any(|c| c == "merge blocked: merge conflicts"));
        assert!(diff_snapshots(&blocked, &base)
            .iter()
            .any(|c| c == "merge is no longer blocked"));
    }

    /// `unknown` is a transient GitHub state ("still recomputing"), never an
    /// actionable signal: `mergeable`/`mergeStateStatus` transitions TO
    /// unknown are suppressed unconditionally — queued or not — so the
    /// merge-queue processing blip (mergeable → null, mergeStateStatus →
    /// UNKNOWN) never wakes the agent. Transitions FROM unknown to a known
    /// value still report.
    #[test]
    fn diff_suppresses_mergeable_and_merge_state_transitions_to_unknown() {
        // While queued: the recomputation blip produces no lines at all,
        // whether the merge state reads as the literal UNKNOWN enum…
        let queued = snapshot(|s| s.requirements.is_in_merge_queue = Some(true));
        let queued_blip = snapshot(|s| {
            s.requirements.is_in_merge_queue = Some(true);
            s.requirements.mergeable = None;
            s.requirements.merge_state_status = Some("UNKNOWN".into());
        });
        assert!(diff_snapshots(&queued, &queued_blip).is_empty());
        // …or as absent entirely.
        let queued_none = snapshot(|s| {
            s.requirements.is_in_merge_queue = Some(true);
            s.requirements.mergeable = None;
            s.requirements.merge_state_status = None;
        });
        assert!(diff_snapshots(&queued, &queued_none).is_empty());

        // Not queued: suppression is unconditional — the same blip stays
        // quiet.
        let base = snapshot(|_| {});
        let blip = snapshot(|s| {
            s.requirements.mergeable = None;
            s.requirements.merge_state_status = Some("UNKNOWN".into());
        });
        assert!(diff_snapshots(&base, &blip).is_empty());

        // Settling FROM a never-known value reports.
        let known = snapshot(|s| s.requirements.mergeable = Some(false));
        let changes = diff_snapshots(&blip, &known);
        assert!(changes.iter().any(|c| c == "mergeable: unknown → false"));
        assert!(changes
            .iter()
            .any(|c| c == "merge state: UNKNOWN → BLOCKED"));

        // A blip carrying the last known values (an unrelated wake moved the
        // emit baseline onto it) is silent when it settles at the same
        // values, and reports a different value against the last known one.
        let carried = snapshot(|s| {
            s.requirements.mergeable = None;
            s.requirements.merge_state_status = Some("UNKNOWN".into());
            s.mergeable_last_known = Some(true);
            s.merge_state_status_last_known = Some("BLOCKED".into());
        });
        assert!(diff_snapshots(&base, &carried).is_empty());
        assert!(diff_snapshots(&carried, &base).is_empty());
        let clean = snapshot(|s| s.requirements.merge_state_status = Some("CLEAN".into()));
        assert_eq!(
            diff_snapshots(&carried, &clean),
            vec!["merge state: BLOCKED → CLEAN"]
        );
        assert_eq!(
            diff_snapshots(&carried, &known),
            vec!["mergeable: true → false"]
        );
    }

    /// The same transient recomputation also clears the DERIVED fields
    /// (`hasConflicts` / `mergeBlockedReason`): while the NEW
    /// snapshot's mergeability is unknown, the clearing direction of those
    /// lines is suppressed too — a DIRTY/BEHIND/blocked PR blipping to
    /// UNKNOWN reports nothing (its unknown update verdict is not news).
    /// A real clear to a known state still reports, and the appearing direction reports even while unknown.
    #[test]
    fn diff_suppresses_derived_clears_while_mergeability_is_unknown() {
        let dirty = snapshot(|s| {
            s.requirements.has_conflicts = true;
            s.requirements.is_behind = true;
            s.requirements.branch_update_required = Some(true);
            s.requirements.mergeable = Some(false);
            s.requirements.merge_state_status = Some("DIRTY".into());
            s.requirements.merge_blocked_reason = Some("merge conflicts".into());
        });
        // DIRTY → UNKNOWN blip: the recomputation resets the derived fields
        // alongside the raw ones, and the unknown verdict is not news.
        let blip = snapshot(|s| {
            s.requirements.mergeable = None;
            s.requirements.merge_state_status = Some("UNKNOWN".into());
        });
        assert_eq!(diff_snapshots(&dirty, &blip), Vec::<String>::new());
        // Same with the merge state absent entirely.
        let blip_none = snapshot(|s| {
            s.requirements.mergeable = None;
            s.requirements.merge_state_status = None;
        });
        assert_eq!(diff_snapshots(&dirty, &blip_none), Vec::<String>::new());

        // A real clear to a known state still reports all three.
        let cleared = snapshot(|s| {
            s.requirements.merge_state_status = Some("CLEAN".into());
            s.requirements.branch_update_required = Some(false);
        });
        let changes = diff_snapshots(&dirty, &cleared);
        assert!(changes.iter().any(|c| c == "merge conflicts resolved"));
        assert!(changes
            .iter()
            .any(|c| c == "forge no longer requires a branch update before merging"));
        assert!(changes.iter().any(|c| c == "merge is no longer blocked"));

        // The appearing direction keeps reporting even while unknown.
        let base = snapshot(|_| {});
        let appearing = snapshot(|s| {
            s.requirements.has_conflicts = true;
            s.requirements.is_behind = true;
            s.requirements.branch_update_required = Some(true);
            s.requirements.merge_blocked_reason = Some("blocked".into());
            s.requirements.mergeable = None;
            s.requirements.merge_state_status = None;
        });
        let changes = diff_snapshots(&base, &appearing);
        assert!(changes.iter().any(|c| c == "merge conflicts appeared"));
        assert!(changes
            .iter()
            .any(|c| c == "forge branch-update requirement available: required before merging"));
        assert!(changes.iter().any(|c| c == "merge blocked: blocked"));

        // A blip carrying the last known verdict (an unrelated wake moved
        // the emit baseline onto it) is silent when it settles there, and a
        // later real clear reports against the last known verdict.
        let carried = snapshot(|s| {
            s.requirements.mergeable = None;
            s.requirements.merge_state_status = Some("UNKNOWN".into());
            s.branch_update_required_last_known = Some(true);
            s.mergeable_last_known = Some(false);
            s.merge_state_status_last_known = Some("DIRTY".into());
            s.has_conflicts_last_known = true;
            s.merge_blocked_reason_last_known = Some("merge conflicts".into());
        });
        assert!(carried.has_conflicts_known());
        assert!(!carried.requirements.has_conflicts);
        assert_eq!(diff_snapshots(&dirty, &carried), Vec::<String>::new());
        assert_eq!(diff_snapshots(&carried, &dirty), Vec::<String>::new());
        let changes = diff_snapshots(&carried, &cleared);
        assert!(changes.iter().any(|c| c == "merge conflicts resolved"));
        assert!(changes.iter().any(|c| c == "merge is no longer blocked"));
        // A carry left on a known read is never consulted.
        let stale = snapshot(|s| {
            s.has_conflicts_last_known = true;
            s.merge_blocked_reason_last_known = Some("merge conflicts".into());
        });
        assert_eq!(diff_snapshots(&base, &stale), Vec::<String>::new());
    }

    /// The ejection diff is keyed on the event identity (`at`): a new event
    /// fires (with the reason humanized, underscores → spaces), an unchanged
    /// event stays quiet, and an enter→eject pair that nets out on
    /// `isInMergeQueue` still yields a reportable change.
    #[test]
    fn diff_reports_merge_queue_ejection_keyed_on_event_identity() {
        let base = snapshot(|_| {});
        let ejected = snapshot(|s| {
            s.requirements.merge_queue_ejection = Some(pr_ops::MergeQueueEjection {
                at: "2026-01-02T03:04:05Z".into(),
                reason: Some("failed_checks".into()),
            });
        });
        assert!(diff_snapshots(&base, &ejected)
            .iter()
            .any(|c| c == "removed from the merge queue (failed checks)"));

        // Unchanged event: nothing to report.
        assert!(diff_snapshots(&ejected, &ejected).is_empty());

        // A later ejection is a new event and fires again; no reason drops
        // the parenthetical.
        let re_ejected = snapshot(|s| {
            s.requirements.merge_queue_ejection = Some(pr_ops::MergeQueueEjection {
                at: "2026-01-03T00:00:00Z".into(),
                reason: None,
            });
        });
        assert!(diff_snapshots(&ejected, &re_ejected)
            .iter()
            .any(|c| c == "removed from the merge queue"));

        // Enter→eject within one window: `isInMergeQueue` nets out to its
        // baseline (absent on both sides), so no entered/left line — but the
        // fresh ejection event still yields a reportable change.
        let changes = diff_snapshots(&base, &ejected);
        assert!(!changes
            .iter()
            .any(|c| c == "entered the merge queue" || c == "left the merge queue"));
        assert_eq!(
            changes,
            vec!["removed from the merge queue (failed checks)"]
        );
    }

    /// An ejection older than the PR's current queue entry is superseded
    /// (intent-hq/intent#7523), including across RFC 3339 offsets. Without a
    /// strictly later, comparable entry time — not queued, no entry, no
    /// `enqueuedAt`, unparseable, or an entry at or before the ejection —
    /// it is not, so the monitor still reports it.
    #[test]
    fn an_ejection_is_superseded_only_by_a_later_queue_entry() {
        let ejection = pr_ops::MergeQueueEjection {
            at: "2026-10-21T13:18:28Z".into(),
            reason: Some("failed_checks".into()),
        };
        let with = |queued: Option<bool>, enqueued_at: Option<&str>, entry: bool| {
            snapshot(|s| {
                s.requirements.merge_queue_ejection = Some(ejection.clone());
                s.requirements.is_in_merge_queue = queued;
                s.requirements.merge_queue = entry.then(|| intent_sourcecontrol::MergeQueueEntry {
                    position: 1,
                    queue_size: Some(1),
                    state: Some("awaiting_checks".into()),
                    enqueued_at: enqueued_at.map(Into::into),
                    estimated_time_to_merge: None,
                    failed_check: None,
                });
            })
            .requirements
        };

        for (label, requirements) in [
            (
                "re-queued",
                with(Some(true), Some("2026-10-21T13:21:58Z"), true),
            ),
            (
                "re-queued, other offset",
                with(Some(true), Some("2026-10-21T15:21:58+02:00"), true),
            ),
        ] {
            assert!(
                ejection.superseded_by_queue_entry(&requirements),
                "{label}: superseded"
            );
        }
        for (label, requirements) in [
            (
                "entry predates ejection",
                with(Some(true), Some("2026-10-21T13:00:00Z"), true),
            ),
            (
                "same instant",
                with(Some(true), Some("2026-10-21T13:18:28Z"), true),
            ),
            ("no enqueuedAt", with(Some(true), None, true)),
            (
                "unparseable enqueuedAt",
                with(Some(true), Some("soon"), true),
            ),
            ("queued without entry", with(Some(true), None, false)),
            ("not queued", with(None, Some("2026-10-21T13:21:58Z"), true)),
        ] {
            assert!(
                !ejection.superseded_by_queue_entry(&requirements),
                "{label}: still applies"
            );
        }
    }

    /// A persisted baseline written before `mergeQueueEjection` existed still
    /// parses (serde default) and produces no phantom diff line against a
    /// fresh snapshot that also has no event — and reads as UNTRACKED, so
    /// the poll's upgrade backfill knows to adopt history silently.
    #[test]
    fn old_baseline_without_ejection_field_parses_without_phantom_diff() {
        let mut wire = serde_json::to_value(snapshot(|_| {})).unwrap();
        wire.as_object_mut().unwrap().remove("ejectionTracked");
        let req = wire["requirements"].as_object_mut().unwrap();
        assert!(
            !req.contains_key("mergeQueueEjection"),
            "omitted when absent"
        );
        let old: PrMonitorSnapshot = serde_json::from_value(wire).unwrap();
        assert_eq!(old.requirements.merge_queue_ejection, None);
        assert!(!old.ejection_tracked, "pre-upgrade rows read as untracked");
        assert!(diff_snapshots(&old, &snapshot(|_| {})).is_empty());
    }

    /// [`SharedPrSnapshot`] with the [`snapshot`] fixture's fields; the
    /// materialize tests vary `ejection_known` and the previous snapshot.
    fn shared_from(s: &PrMonitorSnapshot, ejection_known: bool) -> SharedPrSnapshot {
        SharedPrSnapshot {
            ancestry_identity: None,
            title: s.title.clone(),
            url: s.url.clone(),
            head_sha: s.head_sha.clone(),
            head_ref: s.head_ref.clone(),
            base_ref: Some("main".into()),
            pr_updated_at: s.pr_updated_at.clone(),
            conversation_count: Some(s.conversation_count),
            review_comment_count: s.review_comment_count,
            requirements: s.requirements.clone(),
            ejection_known,
            requirements_complete: ejection_known,
            check_runs_known: true,
            status_checks: s.status_checks.clone(),
            merge_queue_reported: s.requirements.is_in_merge_queue,
            checks_start: pr_ops::ChecksStartEvidence::default(),
        }
    }

    // ── prUpdatedAt: the PR's own recency for the workspace PR pool ──

    fn list_entry(updated_at: &str, pr_updated_at: Option<&str>) -> PrMonitorListEntry {
        PrMonitorListEntry {
            workspace_id: WorkspaceId::from("ws-1"),
            repo_owner: "intent-hq".into(),
            repo_name: "intent".into(),
            pr_number: 7906,
            state: PrMonitorState::Active,
            created_at: "2026-10-27T01:25:13Z".into(),
            updated_at: updated_at.into(),
            snapshot_url: Some("https://github.com/intent-hq/intent/pull/7906".into()),
            snapshot_title: Some("docs: routing".into()),
            snapshot_head_sha: None,
            snapshot_state: Some("open".into()),
            snapshot_is_draft: Some(false),
            snapshot_mergeable: Some(true),
            snapshot_is_in_merge_queue: None,
            snapshot_pr_updated_at: pr_updated_at.map(Into::into),
        }
    }

    /// Regression: a monitor-only PR's pool entry used the monitor ROW's
    /// `updated_at`, which advances on every poll write, so it out-ranked a
    /// git-root PR GitHub had updated more recently on the same-state
    /// recency tie-break (intentd#2733 lost the workspace card to
    /// intent#7906). The entry now reports the forge's own `updatedAt`.
    #[test]
    fn monitor_pool_entry_reports_the_prs_updated_at_not_the_rows() {
        let info = pr_monitor_pr_info(&list_entry(
            "2026-10-27T08:45:53.044912803Z",
            Some("2026-10-27T01:34:23Z"),
        ));
        assert_eq!(info.updated_at, "2026-10-27T01:34:23Z");
        assert_eq!(info.created_at, "2026-10-27T01:25:13Z");
    }

    /// A snapshot persisted before `prUpdatedAt` existed (or a snapshotless
    /// row) keeps the monitor row's timestamp — the pre-fix behavior.
    #[test]
    fn monitor_pool_entry_falls_back_to_the_row_without_a_forge_timestamp() {
        let info = pr_monitor_pr_info(&list_entry("2026-10-27T08:45:53Z", None));
        assert_eq!(info.updated_at, "2026-10-27T08:45:53Z");
    }

    /// The forge `updatedAt` is materialized into the persisted snapshot, a
    /// read without one keeps the previous value, and a bare bump is never
    /// a reportable change.
    #[test]
    fn pr_updated_at_is_materialized_and_never_diffed() {
        let base = snapshot(|_| {});
        let mut read = shared_from(&base, true);
        read.pr_updated_at = Some("2026-10-27T01:00:00Z".into());
        let first = read.materialize(None);
        assert_eq!(first.pr_updated_at.as_deref(), Some("2026-10-27T01:00:00Z"));

        read.pr_updated_at = Some("2026-10-27T02:00:00Z".into());
        let bumped = read.materialize(Some(&first));
        assert_eq!(
            bumped.pr_updated_at.as_deref(),
            Some("2026-10-27T02:00:00Z")
        );
        assert!(
            diff_snapshots(&first, &bumped).is_empty(),
            "a bare updatedAt bump is not news"
        );

        read.pr_updated_at = None;
        let carried = read.materialize(Some(&bumped));
        assert_eq!(
            carried.pr_updated_at.as_deref(),
            Some("2026-10-27T02:00:00Z"),
            "a read without a forge timestamp keeps the previous one"
        );
    }

    /// `prUpdatedAt` round-trips through the persisted JSON (absent on old
    /// snapshots) and stays out of the public `lastSnapshot` projection.
    #[test]
    fn pr_updated_at_persists_but_is_not_on_the_wire() {
        let s = snapshot(|s| s.pr_updated_at = Some("2026-10-27T01:34:23Z".into()));
        let json = serde_json::to_value(&s).unwrap();
        assert_eq!(json["prUpdatedAt"], json!("2026-10-27T01:34:23Z"));
        let old: PrMonitorSnapshot =
            serde_json::from_value(serde_json::to_value(snapshot(|_| {})).unwrap()).unwrap();
        assert_eq!(old.pr_updated_at, None);

        let ts = "2026-01-01T00:00:00Z".to_string();
        let m = PrMonitor {
            monitor_id: PrMonitorId::new(),
            workspace_id: WorkspaceId::from("ws-1"),
            agent_id: AgentId::from("agent-1"),
            repo_owner: "o".into(),
            repo_name: "r".into(),
            pr_number: 42,
            state: PrMonitorState::Active,
            last_snapshot: Some(json.to_string()),
            baseline_snapshot: None,
            pending_changes: Vec::new(),
            pending_since: None,
            last_change_at: None,
            last_polled_at: None,
            last_error: None,
            created_at: ts.clone(),
            updated_at: ts,
        };
        let wire = pr_monitor_wire(&m, None);
        assert!(wire["lastSnapshot"].is_object());
        assert!(wire["lastSnapshot"].get("prUpdatedAt").is_none());
        assert!(!wire.to_string().contains("prUpdatedAt"));
    }

    // ── checksNotStarted: CI never started on the head (intentd#2531) ──

    const NO_CI_HEAD: &str = "8c0e5137c0000000000000000000000000000000";

    fn no_ci_now() -> time::OffsetDateTime {
        intent_core::parse_iso("2026-10-21T04:00:00Z").unwrap()
    }

    /// A fresh read of `head` committed at `committed_at`, carrying zero
    /// check runs on a base branch that requires checks.
    fn zero_run_read(head: &str, committed_at: &str) -> SharedPrSnapshot {
        let s = snapshot(|s| {
            s.head_sha = Some(head.into());
            s.requirements.checks = pr_ops::MergeRequirementsChecks::from_items(vec![], true);
        });
        let mut shared = shared_from(&s, true);
        shared.checks_start = pr_ops::ChecksStartEvidence {
            head_sha: Some(head.into()),
            head_committed_at: Some(committed_at.into()),
            checks_required: true,
        };
        shared
    }

    fn no_ci_lines(old: &PrMonitorSnapshot, new: &PrMonitorSnapshot) -> Vec<String> {
        diff_snapshots(old, new)
            .into_iter()
            .filter(|l| l.starts_with("no checks reported for head"))
            .collect()
    }

    #[test]
    fn zero_run_head_past_threshold_surfaces_stalled_state_and_wakes_once() {
        let read = zero_run_read(NO_CI_HEAD, "2026-10-20T23:12:00Z");
        // The baseline: the same head, observed before the threshold passed.
        let before = read.materialize_at(
            None,
            intent_core::parse_iso("2026-10-20T23:13:00Z").unwrap(),
        );
        assert_eq!(before.requirements.checks_not_started, None);

        let now = read.materialize_at(Some(&before), no_ci_now());
        let stall = now
            .requirements
            .checks_not_started
            .clone()
            .expect("flagged");
        assert_eq!(stall.head_sha, NO_CI_HEAD);
        assert_eq!(stall.head_committed_at, "2026-10-20T23:12:00Z");
        assert_eq!(stall.threshold_minutes, 15);
        assert_eq!(
            no_ci_lines(&before, &now),
            vec![
                "no checks reported for head 8c0e5137 after 15+ min — CI may never have \
                 started; push again (e.g. an empty commit) or rebase to trigger it \
                 (expected only if the required checks are path-filtered or run only in \
                 the merge queue)"
            ]
        );
        // Once delivered (the baseline now carries the flag), later polls of
        // the same stalled head stay quiet: one wake per head.
        let later = read.materialize_at(Some(&now), no_ci_now() + time::Duration::hours(5));
        assert!(later.requirements.checks_not_started.is_some());
        assert!(diff_snapshots(&now, &later).is_empty());
        // The wake's checklist carries the recovery hint while it holds.
        let checklist = render_checklist(&now);
        assert!(
            checklist.contains(
                "checks never started on head 8c0e5137 (none reported 15+ min after its \
                 commit) — push again or rebase to trigger CI"
            ),
            "{checklist}"
        );
        assert!(!render_checklist(&before).contains("checks never started"));
    }

    #[test]
    fn head_with_check_runs_never_reports_stalled_ci() {
        let mut read = zero_run_read(NO_CI_HEAD, "2026-10-20T23:12:00Z");
        read.requirements = snapshot(|_| {}).requirements;
        assert_eq!(read.requirements.checks.total, 1, "fixture carries a run");
        let baseline = read.materialize_at(None, no_ci_now());
        let later = read.materialize_at(Some(&baseline), no_ci_now() + time::Duration::hours(5));
        assert_eq!(later.requirements.checks_not_started, None);
        assert!(no_ci_lines(&baseline, &later).is_empty());
        assert_eq!(read.requirements_at(no_ci_now()).checks_not_started, None);
    }

    #[test]
    fn freshly_pushed_head_inside_threshold_is_not_stalled_until_it_passes() {
        // Pushed ten minutes ago: inside the threshold.
        let read = zero_run_read(NO_CI_HEAD, "2026-10-21T03:50:00Z");
        let fresh = read.materialize_at(None, no_ci_now());
        assert_eq!(fresh.requirements.checks_not_started, None);
        assert_eq!(read.requirements_at(no_ci_now()).checks_not_started, None);
        // The SAME cached read polled after the threshold flags it: the
        // verdict is derived against the clock, not frozen at fetch time.
        let later_at = no_ci_now() + time::Duration::minutes(6);
        let later = read.materialize_at(Some(&fresh), later_at);
        assert!(later.requirements.checks_not_started.is_some());
        assert_eq!(no_ci_lines(&fresh, &later).len(), 1);
        assert!(read.requirements_at(later_at).checks_not_started.is_some());
    }

    #[test]
    fn stalled_ci_on_a_new_head_wakes_again_and_unobserved_checks_never_flag() {
        let read = zero_run_read(NO_CI_HEAD, "2026-10-20T23:12:00Z");
        let seen = read.materialize_at(None, no_ci_now());
        let first = read.materialize_at(Some(&seen), no_ci_now());
        assert!(first.requirements.checks_not_started.is_some());
        // A re-push that also never started CI is a new head: its first
        // sighting never flags (its commit time can predate the push)...
        let next_head = "9d1f000000000000000000000000000000000000";
        let repushed = zero_run_read(next_head, "2026-10-21T03:00:00Z");
        let next_seen = repushed.materialize_at(Some(&first), no_ci_now());
        assert_eq!(next_seen.requirements.checks_not_started, None);
        // ...and the next poll of that head wakes again, once.
        let next = repushed.materialize_at(Some(&next_seen), no_ci_now());
        assert_eq!(
            next.requirements
                .checks_not_started
                .as_ref()
                .map(|s| s.head_sha.as_str()),
            Some(next_head)
        );
        assert_eq!(no_ci_lines(&first, &next).len(), 1);

        // A read whose check runs did not answer is unknown, not zero: the
        // same-head carry-forward of an earlier empty list is stale evidence
        // (CI may have started since) and never flags, matching the
        // `ws.pr.snapshot` view of the same cached read.
        let mut degraded = read.clone();
        degraded.check_runs_known = false;
        let carried = degraded.materialize_at(Some(&seen), no_ci_now());
        assert!(
            !carried.checks_unobserved,
            "carry-forward keeps the old list"
        );
        assert_eq!(carried.requirements.checks_not_started, None);
        assert_eq!(
            degraded.requirements_at(no_ci_now()).checks_not_started,
            None
        );
    }

    #[test]
    fn an_old_commit_pushed_just_now_is_not_flagged_on_first_sighting() {
        // Committed an hour before it was pushed: on the first poll that
        // sees the head GitHub may not have registered its runs yet.
        let read = zero_run_read(NO_CI_HEAD, "2026-10-21T03:00:00Z");
        let previous_head = snapshot(|_| {});
        let first = read.materialize_at(Some(&previous_head), no_ci_now());
        assert_eq!(first.requirements.checks_not_started, None);
        assert!(no_ci_lines(&previous_head, &first).is_empty());
        let registration = read.materialize_at(None, no_ci_now());
        assert_eq!(registration.requirements.checks_not_started, None);
    }

    #[test]
    fn delivered_stall_wake_survives_a_degraded_read_and_an_unrelated_wake() {
        let read = zero_run_read(NO_CI_HEAD, "2026-10-20T23:12:00Z");
        let seen = read.materialize_at(None, no_ci_now());
        let mut flagged = read.materialize_at(Some(&seen), no_ci_now());
        assert_eq!(no_ci_lines(&seen, &flagged).len(), 1);
        // Delivered: the emit stamps the head on the new baseline.
        flagged.checks_not_started_delivered = Some(NO_CI_HEAD.into());
        // A degraded rules read clears the flag; the marker rides along.
        let mut degraded = read.clone();
        degraded.checks_start.checks_required = false;
        let mut cleared = degraded.materialize_at(Some(&flagged), no_ci_now());
        assert_eq!(cleared.requirements.checks_not_started, None);
        assert_eq!(
            cleared.checks_not_started_delivered.as_deref(),
            Some(NO_CI_HEAD)
        );
        // An unrelated change is delivered meanwhile: the flagless snapshot
        // becomes the emit baseline.
        cleared.conversation_count += 1;
        let baseline = cleared.clone();
        // The read recovers on the same head: no second stall wake.
        let recovered = read.materialize_at(Some(&baseline), no_ci_now());
        assert!(recovered.requirements.checks_not_started.is_some());
        assert!(no_ci_lines(&baseline, &recovered).is_empty());
        // A new head starts clean: the marker never carries across heads.
        let other = zero_run_read(
            "9d1f000000000000000000000000000000000000",
            "2026-10-21T03:00:00Z",
        )
        .materialize_at(Some(&recovered), no_ci_now());
        assert_eq!(other.checks_not_started_delivered, None);
    }

    #[test]
    fn an_undelivered_stall_is_not_lost_to_a_degraded_read_and_an_unrelated_wake() {
        let read = zero_run_read(NO_CI_HEAD, "2026-10-20T23:12:00Z");
        let seen = read.materialize_at(None, no_ci_now());
        // Flagged, but the debounce window has not delivered it yet.
        let flagged = read.materialize_at(Some(&seen), no_ci_now());
        assert!(flagged.requirements.checks_not_started.is_some());
        // A degraded read clears it before delivery; an unrelated wake then
        // delivers the flagless snapshot (nothing stamps a marker).
        let mut degraded = read.clone();
        degraded.checks_start.checks_required = false;
        let mut baseline = degraded.materialize_at(Some(&flagged), no_ci_now());
        baseline.conversation_count += 1;
        assert_eq!(baseline.checks_not_started_delivered, None);
        // Recovery still reports the stall once.
        let recovered = read.materialize_at(Some(&baseline), no_ci_now());
        assert_eq!(no_ci_lines(&baseline, &recovered).len(), 1);
    }

    #[test]
    fn a_cached_empty_check_list_is_never_reused_while_ci_is_required() {
        let read = zero_run_read(NO_CI_HEAD, "2026-10-20T23:12:00Z");
        let mut pr = intent_sourcecontrol::PullRequest {
            number: 42,
            url: read.url.clone(),
            title: read.title.clone(),
            body: None,
            state: intent_sourcecontrol::PrState::Open,
            draft: false,
            source_branch: "feat".into(),
            target_branch: "main".into(),
            author: "a".into(),
            mergeable: Some(true),
            mergeable_state: Some("blocked".into()),
            head_sha: Some(NO_CI_HEAD.into()),
            created_at: String::new(),
            updated_at: "2026-10-21T03:59:00Z".into(),
        };
        let now = Instant::now();
        let fingerprint = PrFingerprint::of(&pr, None);
        // Zero checks on a base that requires them: always a full re-read,
        // so CI that started without bumping `updatedAt` is seen.
        let entry = PrCacheEntry::new(pr.clone(), read.clone(), now);
        assert!(!entry.reusable(&fingerprint, now));
        // Control: the same entry is reusable once CI is not required...
        let mut no_ci = read.clone();
        no_ci.checks_start.checks_required = false;
        assert!(PrCacheEntry::new(pr.clone(), no_ci, now).reusable(&fingerprint, now));
        // ...or once the head has a check.
        let mut with_run = read;
        with_run.requirements = snapshot(|_| {}).requirements;
        pr.head_sha = Some(NO_CI_HEAD.into());
        assert!(PrCacheEntry::new(pr, with_run, now).reusable(&fingerprint, now));
    }

    #[test]
    fn stalled_ci_projects_into_last_snapshot_and_old_baselines_stay_quiet() {
        let read = zero_run_read(NO_CI_HEAD, "2026-10-20T23:12:00Z");
        let s = read.materialize_at(Some(&read.materialize_at(None, no_ci_now())), no_ci_now());
        assert!(s.requirements.checks_not_started.is_some());
        let ts = "2026-01-01T00:00:00Z".to_string();
        let mut m = PrMonitor {
            monitor_id: PrMonitorId::new(),
            workspace_id: WorkspaceId::from("ws-1"),
            agent_id: AgentId::from("agent-1"),
            repo_owner: "o".into(),
            repo_name: "r".into(),
            pr_number: 42,
            state: PrMonitorState::Active,
            last_snapshot: Some(serde_json::to_string(&s).unwrap()),
            baseline_snapshot: None,
            pending_changes: Vec::new(),
            pending_since: None,
            last_change_at: None,
            last_polled_at: None,
            last_error: None,
            created_at: ts.clone(),
            updated_at: ts,
        };
        assert_eq!(
            pr_monitor_wire(&m, None)["lastSnapshot"]["checksNotStarted"],
            json!({
                "headSha": NO_CI_HEAD,
                "headCommittedAt": "2026-10-20T23:12:00Z",
                "thresholdMinutes": 15,
            })
        );
        // Absent → key omitted, never null.
        let quiet = snapshot(|_| {});
        m.last_snapshot = Some(serde_json::to_string(&quiet).unwrap());
        assert!(pr_monitor_wire(&m, None)["lastSnapshot"]
            .get("checksNotStarted")
            .is_none());
        // A baseline persisted before the field existed parses and diffs
        // silently against a fresh snapshot without the flag.
        let mut wire = serde_json::to_value(&quiet).unwrap();
        wire["requirements"]
            .as_object_mut()
            .unwrap()
            .remove("checksNotStarted");
        let old: PrMonitorSnapshot = serde_json::from_value(wire).unwrap();
        assert!(diff_snapshots(&old, &quiet).is_empty());
    }

    /// A degraded merge-requirements probe (`ejection_known == false`) must
    /// not read as "no ejection": materialize holds the monitor's previously
    /// observed event (and its tracked-ness), while an answering probe is
    /// authoritative on both.
    #[test]
    fn materialize_holds_previous_ejection_through_a_degraded_probe() {
        let event = pr_ops::MergeQueueEjection {
            at: "2026-01-02T03:04:05Z".into(),
            reason: Some("failed_checks".into()),
        };
        let prev = snapshot(|s| {
            s.requirements.merge_queue_ejection = Some(event.clone());
        });
        let degraded = shared_from(&snapshot(|_| {}), false);
        let m = degraded.materialize(Some(&prev));
        assert_eq!(
            m.requirements.merge_queue_ejection,
            Some(event.clone()),
            "the held event survives the degraded poll"
        );
        assert!(m.ejection_tracked, "tracked-ness carries with the hold");

        // An untracked previous (pre-upgrade baseline) stays untracked
        // through a degraded probe — only a real probe answer flips it.
        let untracked = snapshot(|s| s.ejection_tracked = false);
        assert!(!degraded.materialize(Some(&untracked)).ejection_tracked);
        assert!(!degraded.materialize(None).ejection_tracked);

        // An answering probe is authoritative: its (absent) event replaces
        // the previous one and the result is tracked.
        let known = shared_from(&snapshot(|_| {}), true);
        let m = known.materialize(Some(&prev));
        assert_eq!(m.requirements.merge_queue_ejection, None);
        assert!(m.ejection_tracked);
    }

    /// Regression (cloudlands-fe#3524): a degraded probe never carries a
    /// held event forward when it records a merge — a `merged` removal from
    /// a baseline persisted before the filter existed, or any held event once
    /// the PR itself has merged.
    #[test]
    fn materialize_never_holds_a_merge_as_an_ejection() {
        let merged_removal = snapshot(|s| {
            s.requirements.merge_queue_ejection = Some(pr_ops::MergeQueueEjection {
                at: "2026-10-19T17:57:04Z".into(),
                reason: Some("merged".into()),
            });
        });
        let degraded = shared_from(&snapshot(|_| {}), false);
        let m = degraded.materialize(Some(&merged_removal));
        assert_eq!(m.requirements.merge_queue_ejection, None);
        assert!(diff_snapshots(&merged_removal, &m)
            .iter()
            .all(|c| !c.starts_with("removed from the merge queue")));

        let real = snapshot(|s| {
            s.requirements.merge_queue_ejection = Some(pr_ops::MergeQueueEjection {
                at: "2026-10-19T17:00:00Z".into(),
                reason: Some("failed_checks".into()),
            });
        });
        let degraded_merged =
            shared_from(&snapshot(|s| s.requirements.state = "merged".into()), false);
        assert_eq!(
            degraded_merged
                .materialize(Some(&real))
                .requirements
                .merge_queue_ejection,
            None
        );
    }

    #[test]
    fn diff_detects_check_transitions_additions_and_removals() {
        let base = snapshot(|_| {});
        let failed = snapshot(|s| {
            let c = &mut s.requirements.checks;
            c.items[0].status = "failed".into();
            c.pending = 0;
            c.failed = 1;
            c.failing_required = vec!["build".into()];
            c.pending_required.clear();
        });
        assert!(diff_snapshots(&base, &failed)
            .iter()
            .any(|c| c == "check build: pending → failed"));

        // A failed → passed recovery resolves a previously reported failure
        // and IS reported (unlike a normal pending → passed success).
        let recovered = snapshot(|s| {
            let c = &mut s.requirements.checks;
            c.items[0].status = "passed".into();
            c.pending = 0;
            c.passed = 1;
            c.pending_required.clear();
        });
        assert!(diff_snapshots(&failed, &recovered)
            .iter()
            .any(|c| c == "check build: failed → passed"));

        let added = snapshot(|s| {
            s.requirements
                .checks
                .items
                .push(pr_ops::MergeRequirementCheck {
                    name: "lint".into(),
                    status: "failed".into(),
                    required: false,
                    url: None,
                });
        });
        assert!(diff_snapshots(&base, &added)
            .iter()
            .any(|c| c == "check started: lint (failed)"));
        assert!(diff_snapshots(&added, &base)
            .iter()
            .any(|c| c == "check removed: lint"));
    }

    #[test]
    fn intermediate_check_successes_are_suppressed() {
        let pending_lint = pr_ops::MergeRequirementCheck {
            name: "lint".into(),
            status: "pending".into(),
            required: false,
            url: None,
        };
        let two_pending = snapshot(|s| {
            let c = &mut s.requirements.checks;
            c.total = 2;
            c.pending = 2;
            c.items.push(pending_lint.clone());
        });
        let one_done = snapshot(|s| {
            let c = &mut s.requirements.checks;
            c.total = 2;
            c.pending = 1;
            c.passed = 1;
            c.items[0].status = "passed".into();
            c.items.push(pending_lint.clone());
            c.pending_required.clear();
        });
        assert!(
            diff_snapshots(&two_pending, &one_done).is_empty(),
            "an intermediate pending → passed transition must stay quiet"
        );
    }

    #[test]
    fn a_check_appearing_already_green_is_suppressed() {
        let base = snapshot(|_| {});
        let added_green = snapshot(|s| {
            let c = &mut s.requirements.checks;
            c.total = 2;
            c.passed = 1;
            c.items.push(pr_ops::MergeRequirementCheck {
                name: "lint".into(),
                status: "passed".into(),
                required: false,
                url: None,
            });
        });
        assert!(
            diff_snapshots(&base, &added_green).is_empty(),
            "a check that appears already passed must stay quiet"
        );
    }

    /// Incident intentd#2581 at 6c92d3256 (run 39724275631): 23 passed and
    /// `coverage-all` / `coverage-e2e` skipped must never read as
    /// "all checks passed".
    fn skipped_incident(done: bool) -> PrMonitorSnapshot {
        snapshot(|s| {
            let c = &mut s.requirements.checks;
            let names: Vec<String> = (1..=23)
                .map(|i| format!("job-{i:02}"))
                .chain(["coverage-all".to_string(), "coverage-e2e".to_string()])
                .collect();
            c.items = names
                .iter()
                .map(|name| pr_ops::MergeRequirementCheck {
                    name: name.clone(),
                    status: match (done, name.starts_with("coverage")) {
                        (false, _) => "pending",
                        (true, true) => "skipped",
                        (true, false) => "passed",
                    }
                    .into(),
                    required: false,
                    url: None,
                })
                .collect();
            c.total = 25;
            c.pending_required.clear();
            if done {
                (c.passed, c.skipped, c.pending) = (23, 2, 0);
            } else {
                c.pending = 25;
            }
        })
    }

    #[test]
    fn suite_completion_with_skipped_checks_names_them() {
        let changes = diff_snapshots(&skipped_incident(false), &skipped_incident(true));
        assert!(
            !changes.iter().any(|c| c.contains("all checks passed")),
            "{changes:?}"
        );
        assert_eq!(
            changes,
            vec![
                "all checks completed: 23 passed, 2 skipped (coverage-all, coverage-e2e)"
                    .to_string()
            ]
        );
        let checklist = render_checklist(&skipped_incident(true));
        assert!(
            checklist.contains(
                "checks: 23 passed, 0 failed, 0 pending, 2 skipped (of 25); \
                 skipped: coverage-all, coverage-e2e"
            ),
            "{checklist}"
        );
    }

    #[test]
    fn skipped_checks_completion_with_a_failure_lists_all_outcomes() {
        let mut done = skipped_incident(true);
        let c = &mut done.requirements.checks;
        c.items[0].status = "failed".into();
        (c.passed, c.failed) = (22, 1);
        let changes = diff_snapshots(&skipped_incident(false), &done);
        assert!(changes.iter().any(|c| {
            c == "all checks completed: 22 passed, 1 failed, 2 skipped (coverage-all, coverage-e2e)"
        }));
    }

    #[test]
    fn baseline_without_skipped_count_parses_without_diff_lines() {
        let current = snapshot(|_| {});
        let mut legacy = serde_json::to_value(&current).unwrap();
        legacy["requirements"]["checks"]
            .as_object_mut()
            .unwrap()
            .remove("skipped")
            .expect("current baselines carry a skipped count");
        let legacy: PrMonitorSnapshot = serde_json::from_value(legacy).unwrap();
        assert_eq!(legacy.requirements.checks.skipped, 0);
        assert!(diff_snapshots(&legacy, &current).is_empty());
    }

    #[test]
    fn suite_completion_reports_one_aggregate_line() {
        // Everything green: the last pending check finishing produces exactly
        // one aggregate line and no per-check success line.
        let base = snapshot(|_| {});
        let all_passed = snapshot(|s| {
            let c = &mut s.requirements.checks;
            c.items[0].status = "passed".into();
            c.pending = 0;
            c.passed = 1;
            c.pending_required.clear();
        });
        assert_eq!(
            diff_snapshots(&base, &all_passed),
            vec!["all checks passed (1)".to_string()]
        );

        // Mixed outcome: the failure line still reports, plus the completion
        // summary — but no line for the check that merely passed.
        let two_pending = snapshot(|s| {
            let c = &mut s.requirements.checks;
            c.total = 2;
            c.pending = 2;
            c.items.push(pr_ops::MergeRequirementCheck {
                name: "lint".into(),
                status: "pending".into(),
                required: false,
                url: None,
            });
        });
        let mixed = snapshot(|s| {
            let c = &mut s.requirements.checks;
            c.total = 2;
            c.pending = 0;
            c.passed = 1;
            c.failed = 1;
            c.items[0].status = "passed".into();
            c.items.push(pr_ops::MergeRequirementCheck {
                name: "lint".into(),
                status: "failed".into(),
                required: false,
                url: None,
            });
            c.pending_required.clear();
        });
        let changes = diff_snapshots(&two_pending, &mixed);
        assert!(changes.iter().any(|c| c == "check lint: pending → failed"));
        assert!(changes
            .iter()
            .any(|c| c == "all checks completed: 1 passed, 1 failed"));
        assert!(!changes.iter().any(|c| c.contains("check build")));
    }

    #[test]
    fn required_flag_flips_only_count_when_both_sides_know_them() {
        let base = snapshot(|_| {});
        // A degraded probe zeroes every `required` flag: that is missing
        // information, not the branch dropping the requirement.
        let degraded = snapshot(|s| {
            s.requirements.checks.required_known = false;
            s.requirements.checks.items[0].required = false;
            s.requirements.checks.pending_required.clear();
        });
        assert!(
            !diff_snapshots(&base, &degraded)
                .iter()
                .any(|c| c.contains("required to merge")),
            "a degraded probe must not report a requirement change"
        );
        // Both sides trustworthy: a genuine flip IS reported.
        let optional = snapshot(|s| {
            s.requirements.checks.items[0].required = false;
            s.requirements.checks.pending_required.clear();
        });
        assert!(diff_snapshots(&base, &optional)
            .iter()
            .any(|c| c == "check build is no longer required to merge"));
    }

    #[tokio::test]
    async fn register_captures_a_baseline_and_re_registers_idempotently() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let (first, requirements) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 42)
            .await
            .expect("register");
        assert_eq!(first.state, PrMonitorState::Active);
        assert_eq!(requirements.expect("baseline fetched").state, "open");
        assert!(first.last_snapshot.is_some(), "baseline captured");

        // A change lands, then the SAME (agent, repo, pr) re-registers: the
        // row is reused and its baseline refreshed, so nothing is pending.
        forge.edit(|s| s.conversation_comments = 2);
        let (second, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 42)
            .await
            .expect("re-register");
        assert_eq!(second.monitor_id, first.monitor_id, "no duplicate row");
        assert!(second.pending_changes.is_empty());
        assert_ne!(second.last_snapshot, first.last_snapshot, "baseline moved");
        assert_eq!(svc.pr_monitors_for_agent(&owner).await.unwrap().len(), 1);
    }

    /// Regression (intent-hq/intent#5372): a head carrying a live
    /// `completed/success` run AND an earlier `concurrency`-cancelled
    /// duplicate of the same workflow (whose gate job reports a genuine
    /// `failure`) lists every check name twice in the rollup — plus, here, an
    /// untimed run and a green legacy commit status under the gate's name.
    /// The same forge data poll after poll, in whichever order the host
    /// happens to list the nodes each time, must be a quiet poll — no
    /// `passed → failed` burst, nothing pending, no wake — and the checklist
    /// reports each name once as passed. The legacy status is independent
    /// evidence, though: when it turns red the gate reports `passed → failed`
    /// exactly once, however the live run's twins are ordered.
    #[tokio::test]
    async fn a_concurrency_cancelled_duplicate_run_does_not_flap_the_checks() {
        let run = |name: &str, state: CheckState, started_at: Option<&str>| RollupCheck {
            name: name.into(),
            kind: RollupCheckKind::CheckRun,
            state,
            is_required: name == "CI Gate",
            url: None,
            started_at: started_at.map(String::from),
        };
        let status = |state: CheckState| RollupCheck {
            kind: RollupCheckKind::StatusContext,
            ..run("CI Gate", state, None)
        };
        let cancelled_first = vec![
            run("CI Gate", CheckState::Failure, Some("2026-09-18T11:08:02Z")),
            run("route", CheckState::Cancelled, Some("2026-09-18T11:08:02Z")),
            run("CI Gate", CheckState::Success, Some("2026-09-18T11:32:04Z")),
            run("route", CheckState::Success, Some("2026-09-18T11:32:04Z")),
            run("CI Gate", CheckState::Failure, None),
            status(CheckState::Success),
        ];
        let cancelled_last = cancelled_first.iter().rev().cloned().collect::<Vec<_>>();
        let assert_one_passed_each = |checks: &pr_ops::MergeRequirementsChecks| {
            assert_eq!(checks.total, 2, "{checks:?}");
            assert_eq!((checks.passed, checks.failed), (2, 0), "{checks:?}");
            assert!(checks.failing_required.is_empty(), "{checks:?}");
        };

        let (_db, _root, svc, forge, ws, owner) = setup().await;
        // A window no poll here outlasts: every change stays pending until
        // the explicit flush at the end, so each step asserts one state.
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        forge.edit_quiet(|s| s.checks = cancelled_first.clone());
        let (monitor, requirements) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 42)
            .await
            .expect("register");
        assert_one_passed_each(&requirements.expect("baseline fetched").checks);

        // Same data, then reordered, then back: every poll is quiet. The
        // edits bump the PR's fingerprint so each poll is a FULL fetch that
        // re-reduces the rollup rather than reusing the cached checklist.
        for checks in [&cancelled_first, &cancelled_last, &cancelled_first] {
            let probes_before = forge.sub_fetches("merge_requirements");
            forge.edit(|s| s.checks = checks.clone());
            svc.poll_pr_monitors().await;
            assert_eq!(
                forge.sub_fetches("merge_requirements"),
                probes_before + 1,
                "the poll re-read the rollup"
            );
            let row = svc
                .store()
                .get_pr_monitor(&monitor.monitor_id)
                .await
                .unwrap();
            assert!(
                row.pending_changes.is_empty(),
                "identical forge data must be a quiet poll: {:?}",
                row.pending_changes
            );
            assert!(row.last_change_at.is_none(), "{row:?}");
            let snapshot: PrMonitorSnapshot =
                serde_json::from_str(row.last_snapshot.as_deref().expect("snapshot")).unwrap();
            assert_one_passed_each(&snapshot.requirements.checks);
        }
        let text = owner_messages(&svc, &owner).await;
        assert!(!text.contains("passed → failed"), "{text}");
        assert!(!text.contains("pr_monitor_wake"), "no wake: {text}");

        // The legacy status turns red: a real change, reported once, and the
        // live run's success no longer hides it in either twin order.
        let mut red = cancelled_last.clone();
        red.retain(|c| c.kind != RollupCheckKind::StatusContext);
        red.insert(0, status(CheckState::Failure));
        forge.edit(|s| s.checks = red.clone());
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        let snapshot: PrMonitorSnapshot =
            serde_json::from_str(row.last_snapshot.as_deref().expect("snapshot")).unwrap();
        let checks = &snapshot.requirements.checks;
        assert_eq!(
            (checks.total, checks.passed, checks.failed),
            (2, 1, 1),
            "{checks:?}"
        );
        assert_eq!(checks.failing_required, vec!["CI Gate".to_string()]);
        let red_line = "check CI Gate: passed → failed";
        assert_eq!(row.pending_changes, vec![red_line.to_string()]);
        let text = owner_messages(&svc, &owner).await;
        assert!(
            !text.contains("pr_monitor_wake"),
            "still debouncing: {text}"
        );

        // The twins reorder while the red status holds: no new change, so
        // the one pending line is neither duplicated nor reversed.
        red.reverse();
        forge.edit(|s| s.checks = red.clone());
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        let snapshot: PrMonitorSnapshot =
            serde_json::from_str(row.last_snapshot.as_deref().expect("snapshot")).unwrap();
        let checks = &snapshot.requirements.checks;
        assert_eq!((checks.passed, checks.failed), (1, 1), "{checks:?}");
        assert_eq!(row.pending_changes, vec![red_line.to_string()]);

        // Delivered exactly once, and only the red transition.
        assert_eq!(
            svc.pr_monitor_flush_op(&ws, &monitor.monitor_id, false)
                .await
                .unwrap()["flushed"],
            true
        );
        let text = owner_messages(&svc, &owner).await;
        assert_eq!(text.matches(red_line).count(), 1, "{text}");
        assert!(!text.contains("failed → passed"), "{text}");
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(row.pending_changes.is_empty(), "{:?}", row.pending_changes);
    }

    #[tokio::test]
    async fn register_enforces_the_per_agent_cap() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitors_max_per_agent(2);
        svc.pr_monitor_register(&ws, &owner, "o", "r", 1)
            .await
            .expect("first");
        svc.pr_monitor_register(&ws, &owner, "o", "r", 2)
            .await
            .expect("second");
        let err = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 3)
            .await
            .expect_err("third exceeds the cap");
        assert!(err.to_string().contains("max 2"), "{err}");
        // Re-registering an EXISTING monitor is exempt from the cap.
        svc.pr_monitor_register(&ws, &owner, "o", "r", 1)
            .await
            .expect("re-register at cap");
    }

    /// One monitor per PR per workspace: a second agent's `pr.monitor` on a
    /// PR another agent already watches is REFUSED with the structured
    /// payload naming the owner — no error, no forge fetch, no row, no
    /// `prMonitor:registered` event — while the owner's own re-register
    /// still re-arms idempotently.
    #[tokio::test]
    async fn a_second_agent_is_refused_and_told_who_owns_the_monitor() {
        async fn registered_events(svc: &Services, ws: &WorkspaceId) -> usize {
            svc.store()
                .query_events(&intent_store::EventQuery {
                    workspace_id: Some(ws.clone()),
                    event_types: vec![PR_MONITOR_REGISTERED.to_string()],
                    ..Default::default()
                })
                .await
                .unwrap()
                .len()
        }
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let first = register(&svc, &ws, &owner).await;
        let sibling = second_agent(&svc, &ws, "agent-sibling").await;
        let registered_before = registered_events(&svc, &ws).await;

        let fetches_before = forge.fetches();
        let refused = svc
            .pr_monitor_start_op(&ws, &sibling, 42, None)
            .await
            .expect("a refusal is a payload, not an error");
        assert_eq!(refused["ok"], json!(false), "{refused}");
        assert_eq!(refused["refused"], json!(true), "{refused}");
        assert_eq!(refused["reason"], json!("already-monitored"), "{refused}");
        assert_eq!(
            refused["ownerAgentId"],
            json!(owner.to_string()),
            "{refused}"
        );
        assert_eq!(refused["ownerAgentName"], json!("Owner"), "{refused}");
        assert_eq!(refused["monitorId"], json!(first.monitor_id), "{refused}");
        assert_eq!(refused["repo"], json!("o/r"), "{refused}");
        assert_eq!(refused["prNumber"], json!(42), "{refused}");
        let instruction = refused["instruction"].as_str().expect("instruction");
        assert!(instruction.contains("o/r#42"), "{instruction}");
        assert!(instruction.contains("Owner (agent-prmon)"), "{instruction}");
        assert!(instruction.contains("ws.agent.send"), "{instruction}");
        assert!(instruction.contains("relay the events"), "{instruction}");
        assert!(
            instruction.contains("relinquish the monitor via ws.pr.unmonitor"),
            "{instruction}"
        );
        assert!(
            instruction.contains("one-shot read of the PR's current state use ws.pr.snapshot"),
            "{instruction}"
        );
        assert!(refused.get("monitor").is_none(), "{refused}");
        assert!(refused.get("requirements").is_none(), "{refused}");

        assert_eq!(
            forge.fetches(),
            fetches_before,
            "refused before the forge fetch"
        );
        assert!(
            svc.pr_monitors_for_agent(&sibling)
                .await
                .unwrap()
                .is_empty(),
            "no row persisted for the refused caller"
        );
        let ws_view = svc.pr_monitor_list_op(&ws, None).await.expect("ws list");
        let rows = ws_view["monitors"].as_array().expect("array");
        assert_eq!(rows.len(), 1, "the workspace list stays single: {ws_view}");
        assert_eq!(rows[0]["agentId"], json!(owner.to_string()));
        assert_eq!(
            registered_events(&svc, &ws).await,
            registered_before,
            "no prMonitor:registered event for the refused attempt"
        );

        // The direct-service path surfaces the same refusal as InvalidParams.
        let err = svc
            .pr_monitor_register(&ws, &sibling, "o", "r", 42)
            .await
            .expect_err("service path refuses too");
        assert!(matches!(err, Error::InvalidParams(_)), "{err}");
        assert!(err.to_string().contains("agent-prmon"), "{err}");

        // The OWNER's own re-register is not a duplicate: it re-arms.
        let rearmed = svc
            .pr_monitor_start_op(&ws, &owner, 42, None)
            .await
            .expect("owner re-register");
        assert_eq!(rearmed["ok"], json!(true), "{rearmed}");
        assert_eq!(rearmed["monitor"]["monitorId"], json!(first.monitor_id));
    }

    /// An owner without a session name still yields a refusal —
    /// `ownerAgentName` is simply omitted and the instruction names the id.
    /// (A deleted owner session cascades its monitor rows away, so it can
    /// never be the holder.)
    #[tokio::test]
    async fn a_refusal_omits_the_owner_name_when_the_owner_is_unnamed() {
        let (_db, _root, svc, _forge, ws, _named) = setup().await;
        let mut unnamed = agent(&ws, "agent-unnamed");
        unnamed.name = String::new();
        unnamed.name_explicitly_set = false;
        svc.store()
            .insert_agent_session(&unnamed)
            .await
            .expect("unnamed owner");
        let owner = unnamed.id.clone();
        register(&svc, &ws, &owner).await;
        let sibling = second_agent(&svc, &ws, "agent-sibling").await;

        let refused = svc
            .pr_monitor_start_op(&ws, &sibling, 42, None)
            .await
            .expect("refusal");
        assert_eq!(refused["refused"], json!(true), "{refused}");
        assert_eq!(refused["ownerAgentId"], json!(owner.to_string()));
        assert!(refused.get("ownerAgentName").is_none(), "{refused}");
        assert!(
            refused["instruction"]
                .as_str()
                .unwrap()
                .contains("by agent agent-unnamed;"),
            "{refused}"
        );
    }

    /// How the fixture owner "dies" in the orphaned-monitor tests
    /// (intent-hq/intent#5079): a terminal session status, or soft-retire.
    #[derive(Clone, Copy, Debug)]
    enum OwnerDeath {
        Error,
        Deleted,
        Retired,
    }

    async fn kill_owner(svc: &Services, ws: &WorkspaceId, owner: &AgentId, how: OwnerDeath) {
        let now = now_iso();
        match how {
            OwnerDeath::Error | OwnerDeath::Deleted => {
                let status = match how {
                    OwnerDeath::Error => AgentStatus::Error,
                    _ => AgentStatus::Deleted,
                };
                svc.store()
                    .set_agent_session_status(ws, owner, status, false, &now, None)
                    .await
                    .expect("owner status");
            }
            OwnerDeath::Retired => {
                assert!(svc
                    .store()
                    .set_agent_session_retired_at(ws, owner, Some(&now), &now)
                    .await
                    .expect("owner retired"));
            }
        }
    }

    /// The `prMonitor:registered` event payloads in the workspace, newest first.
    async fn registered_event_data(svc: &Services, ws: &WorkspaceId) -> Vec<Value> {
        svc.store()
            .query_events(&intent_store::EventQuery {
                workspace_id: Some(ws.clone()),
                event_types: vec![PR_MONITOR_REGISTERED.to_string()],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.data)
            .collect()
    }

    /// A monitor whose owner can no longer receive wakes is ORPHANED: a
    /// live sibling's `ws.pr.monitor` adopts it (intent-hq/intent#5079) —
    /// the same row is re-armed under the caller (baseline refreshed,
    /// pending changes cleared), the result is a success payload carrying
    /// `adoptedFrom`, and `prMonitor:registered` marks the adoption. While
    /// the owner is still live, the same call is refused exactly as before.
    async fn assert_orphan_adopted_after(how: OwnerDeath) {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let first = register(&svc, &ws, &owner).await;
        let sibling = second_agent(&svc, &ws, "agent-sibling").await;
        forge.edit(|s| s.conversation_comments = 2);
        svc.poll_pr_monitors().await;
        let before = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert!(
            !before.pending_changes.is_empty(),
            "a change is pending: {before:?}"
        );

        let refused = svc
            .pr_monitor_start_op(&ws, &sibling, 42, None)
            .await
            .expect("payload");
        assert_eq!(refused["refused"], json!(true), "live owner: {refused}");

        kill_owner(&svc, &ws, &owner, how).await;
        let registered_before = registered_event_data(&svc, &ws).await.len();

        let adopted = svc
            .pr_monitor_start_op(&ws, &sibling, 42, None)
            .await
            .expect("adoption is a success payload");
        assert_eq!(adopted["ok"], json!(true), "{how:?}: {adopted}");
        assert!(adopted.get("refused").is_none(), "{how:?}: {adopted}");
        assert_eq!(
            adopted["adoptedFrom"],
            json!(owner.to_string()),
            "{how:?}: {adopted}"
        );
        assert_eq!(
            adopted["monitor"]["monitorId"],
            json!(first.monitor_id),
            "same row"
        );
        assert_eq!(adopted["monitor"]["agentId"], json!(sibling.to_string()));
        assert_eq!(adopted["monitor"]["state"], json!("active"));
        assert_eq!(adopted["requirements"]["state"], json!("open"), "{adopted}");

        let row = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert_eq!(row.agent_id, sibling, "{how:?}: owner re-parented");
        assert_eq!(row.state, PrMonitorState::Active);
        assert!(row.pending_changes.is_empty(), "pending cleared: {row:?}");
        assert_eq!(
            row.baseline_snapshot, row.last_snapshot,
            "baseline refreshed"
        );
        assert_ne!(
            row.baseline_snapshot, first.baseline_snapshot,
            "baseline moved"
        );

        let events = registered_event_data(&svc, &ws).await;
        assert_eq!(events.len(), registered_before + 1, "one registered event");
        let newest = events.first().unwrap();
        assert_eq!(newest["agentId"], json!(sibling.to_string()), "{newest}");
        assert_eq!(newest["adoptedFrom"], json!(owner.to_string()), "{newest}");
        assert_eq!(newest["monitorId"], json!(first.monitor_id), "{newest}");

        assert!(svc.pr_monitors_for_agent(&owner).await.unwrap().is_empty());
        assert_eq!(svc.pr_monitors_for_agent(&sibling).await.unwrap().len(), 1);
        let ws_view = svc.pr_monitor_list_op(&ws, None).await.expect("ws list");
        let rows = ws_view["monitors"].as_array().expect("array");
        assert_eq!(rows.len(), 1, "no second row: {ws_view}");
        assert_eq!(rows[0]["agentId"], json!(sibling.to_string()));
        assert!(
            !owner_messages(&svc, &owner).await.contains("transferred"),
            "{how:?}: a dead owner gets no transfer notice"
        );

        // The new owner's own re-register is the ordinary idempotent re-arm.
        let rearmed = svc
            .pr_monitor_start_op(&ws, &sibling, 42, None)
            .await
            .expect("re-register");
        assert_eq!(rearmed["ok"], json!(true), "{rearmed}");
        assert!(rearmed.get("adoptedFrom").is_none(), "{rearmed}");
        assert_eq!(rearmed["monitor"]["monitorId"], json!(first.monitor_id));
        assert_eq!(svc.pr_monitors_for_agent(&sibling).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_monitor_owned_by_a_failed_agent_is_adopted() {
        assert_orphan_adopted_after(OwnerDeath::Error).await;
    }

    #[tokio::test]
    async fn a_monitor_owned_by_a_deleted_agent_is_adopted() {
        assert_orphan_adopted_after(OwnerDeath::Deleted).await;
    }

    #[tokio::test]
    async fn a_monitor_owned_by_a_retired_agent_is_adopted() {
        assert_orphan_adopted_after(OwnerDeath::Retired).await;
    }

    /// Insert a live agent whose `parent_agent_id` is `parent`, in `status`.
    async fn child_agent(
        svc: &Services,
        ws: &WorkspaceId,
        id: &str,
        parent: &AgentId,
        status: AgentStatus,
    ) -> AgentId {
        let mut child = agent(ws, id);
        child.name = "Child".to_string();
        child.parent_agent_id = Some(parent.clone());
        child.status = status;
        svc.store()
            .insert_agent_session(&child)
            .await
            .expect("child agent");
        AgentId::from(id)
    }

    /// Insert a task note in `status` and link it to `agent` as its task.
    async fn link_task_note(
        svc: &Services,
        ws: &WorkspaceId,
        agent_id: &AgentId,
        status: intent_core::TaskStatus,
    ) {
        let ts = now_iso();
        let note_id = intent_core::NoteId::from(format!("task-{}", agent_id.0));
        let note = intent_core::Note {
            id: note_id.clone(),
            workspace_id: ws.clone(),
            title: "Task".to_string(),
            content: "body".to_string(),
            content_type: intent_core::ContentType::Markdown,
            tags: vec![],
            is_pinned: false,
            is_archived: false,
            is_default: false,
            parent_id: None,
            visibility: intent_core::NoteVisibility::Workspace,
            metadata: intent_core::NoteMetadata {
                task: Some(intent_core::TaskMetadata {
                    status,
                    ..Default::default()
                }),
            },
            created_at: ts.clone(),
            rev: 0,
            updated_at: ts,
        };
        svc.store().insert_note(&note).await.expect("task note");
        let mut session = svc
            .store()
            .get_agent_session_with_transcript(agent_id)
            .await
            .unwrap();
        session.task_note_id = Some(note_id);
        svc.store()
            .update_agent_session(ws, &session)
            .await
            .expect("link task");
    }

    /// The parent-takeover half of the holder decision: a live DIRECT
    /// sub-agent's monitor is adoptable by its parent once the child has
    /// settled — same re-arm semantics as orphan adoption, same
    /// `adoptedFrom` payload/event — and, unlike an orphan's dead owner,
    /// the child is woken exactly once with a `transferred` notice naming
    /// the adopter.
    async fn assert_parent_takeover(
        svc: &Services,
        ws: &WorkspaceId,
        parent: &AgentId,
        child: &AgentId,
        first: &PrMonitor,
    ) {
        let registered_before = registered_event_data(svc, ws).await.len();
        let adopted = svc
            .pr_monitor_start_op(ws, parent, 42, None)
            .await
            .expect("takeover is a success payload");
        assert_eq!(adopted["ok"], json!(true), "{adopted}");
        assert!(adopted.get("refused").is_none(), "{adopted}");
        assert_eq!(
            adopted["adoptedFrom"],
            json!(child.to_string()),
            "{adopted}"
        );
        assert_eq!(adopted["monitor"]["monitorId"], json!(first.monitor_id));
        assert_eq!(adopted["monitor"]["agentId"], json!(parent.to_string()));

        let row = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert_eq!(row.agent_id, *parent, "re-parented");
        assert_eq!(row.state, PrMonitorState::Active);
        assert!(row.pending_changes.is_empty(), "pending cleared: {row:?}");
        assert_eq!(
            row.baseline_snapshot, row.last_snapshot,
            "baseline refreshed"
        );
        assert_ne!(
            row.baseline_snapshot, first.baseline_snapshot,
            "baseline moved"
        );

        let events = registered_event_data(svc, ws).await;
        assert_eq!(events.len(), registered_before + 1, "one registered event");
        assert_eq!(
            events[0]["adoptedFrom"],
            json!(child.to_string()),
            "{}",
            events[0]
        );
        assert!(svc.pr_monitors_for_agent(child).await.unwrap().is_empty());
        assert_eq!(svc.pr_monitors_for_agent(parent).await.unwrap().len(), 1);

        let child_session = svc
            .store()
            .get_agent_session_with_transcript(child)
            .await
            .unwrap();
        assert_eq!(
            child_session.messages.len(),
            1,
            "one wake: {child_session:?}"
        );
        let text = owner_messages(svc, child).await;
        assert!(text.contains(r#""reason":"transferred""#), "{text}");
        assert!(
            text.contains(&format!(r#""adoptedBy":"{}""#, parent.0)),
            "{text}"
        );
        assert!(
            text.contains(&format!(r#""monitorId":"{}""#, first.monitor_id.0)),
            "{text}"
        );
        assert!(
            text.contains(r#""url":"https://github.com/o/r/pull/42""#),
            "{text}"
        );
        let notice = format!(
            "[PR monitor o/r#42] Your parent agent ({}) took over this monitor because \
             your work had settled — it now receives the PR's wakes and this monitor will \
             not report to you again. Do not re-register a monitor on this PR \
             (ws.pr.monitor would be refused while your parent holds it); no other action \
             is needed.",
            parent.0
        );
        assert!(text.contains(&notice), "{text}");
        assert!(
            !owner_messages(svc, parent)
                .await
                .contains("pr_monitor_wake"),
            "the adopter is not woken by its own takeover"
        );
    }

    #[tokio::test]
    async fn a_parent_adopts_the_monitor_of_a_child_whose_task_is_complete() {
        let (_db, _root, svc, forge, ws, parent) = setup().await;
        let child = child_agent(&svc, &ws, "agent-child", &parent, AgentStatus::Active).await;
        let first = register(&svc, &ws, &child).await;
        forge.edit(|s| s.conversation_comments = 2);
        svc.poll_pr_monitors().await;
        link_task_note(&svc, &ws, &child, intent_core::TaskStatus::Complete).await;
        assert_parent_takeover(&svc, &ws, &parent, &child, &first).await;
    }

    #[tokio::test]
    async fn a_parent_adopts_the_monitor_of_a_child_whose_task_is_cancelled() {
        let (_db, _root, svc, _forge, ws, parent) = setup().await;
        let child = child_agent(&svc, &ws, "agent-child", &parent, AgentStatus::Active).await;
        let first = register(&svc, &ws, &child).await;
        link_task_note(&svc, &ws, &child, intent_core::TaskStatus::Cancelled).await;
        assert_parent_takeover(&svc, &ws, &parent, &child, &first).await;
    }

    #[tokio::test]
    async fn a_parent_adopts_the_monitor_of_an_idle_child_with_nothing_else_pending() {
        let (_db, _root, svc, _forge, ws, parent) = setup().await;
        let child = child_agent(&svc, &ws, "agent-child", &parent, AgentStatus::RuntimeIdle).await;
        let first = register(&svc, &ws, &child).await;
        assert_parent_takeover(&svc, &ws, &parent, &child, &first).await;
    }

    /// A child still mid-work keeps its monitor: task `in_progress`, or idle
    /// with a waiting reason other than the monitor (a busy worker here).
    /// The refusal names the sub-agent relationship and the settlement
    /// conditions under which a retry adopts.
    #[tokio::test]
    async fn a_parent_is_refused_while_its_child_is_still_working() {
        let (_db, _root, svc, _forge, ws, parent) = setup().await;
        let svc = FakeRuntime::install(svc);
        let child = child_agent(&svc, &ws, "agent-child", &parent, AgentStatus::Active).await;
        let first = register(&svc, &ws, &child).await;
        link_task_note(&svc, &ws, &child, intent_core::TaskStatus::InProgress).await;

        let refused = svc
            .pr_monitor_start_op(&ws, &parent, 42, None)
            .await
            .expect("payload");
        assert_eq!(refused["refused"], json!(true), "{refused}");
        assert_eq!(refused["reason"], json!("already-monitored"), "{refused}");
        assert_eq!(refused["ownerAgentId"], json!(child.to_string()));
        assert_eq!(refused["monitorId"], json!(first.monitor_id));
        assert_eq!(refused["watchAgentId"], json!(child.to_string()));
        let instruction = refused["instruction"].as_str().unwrap();
        // The parent route leads: watch the child for its report, never poll.
        assert!(
            instruction.starts_with(
                "o/r#42 is monitored by your sub-agent Child (agent-child). Do not monitor or poll this PR yourself"
            ),
            "{instruction}"
        );
        assert!(
            instruction.contains("report when the PR is approved and green"),
            "{instruction}"
        );
        assert!(
            instruction.contains("ws.agent.watch(\"agent-child\")"),
            "{instruction}"
        );
        assert!(
            instruction.contains("its task is complete or cancelled, or it is idle with nothing pending but this monitor"),
            "{instruction}"
        );
        // Report route, then takeover, relinquish only as the explicit
        // "need it now" fallback.
        let watch_at = instruction.find("ws.agent.watch(").expect("watch");
        let retry_at = instruction.find("retry ws.pr.monitor").expect("retry");
        let relinquish_at = instruction
            .find("Only if you need the monitor now")
            .expect("fallback");
        assert!(
            watch_at < retry_at && retry_at < relinquish_at,
            "{instruction}"
        );
        let row = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert_eq!(row.agent_id, child, "not re-parented");
        assert!(
            !owner_messages(&svc, &child)
                .await
                .contains("pr_monitor_wake"),
            "no wake without a transfer"
        );

        // Idle, but a busy worker is a waiting reason: still refused.
        svc.store()
            .set_agent_session_status(
                &ws,
                &child,
                AgentStatus::RuntimeIdle,
                false,
                &now_iso(),
                None,
            )
            .await
            .unwrap();
        svc.set_test_busy(&child, true);
        let refused = svc
            .pr_monitor_start_op(&ws, &parent, 42, None)
            .await
            .expect("payload");
        assert_eq!(refused["refused"], json!(true), "busy child: {refused}");
        svc.set_test_busy(&child, false);

        // Idle holding an active hook: the hook is a waiting reason too.
        let hook = scheduled_hook(&ws, &child, "watcher");
        svc.store().insert_hook(&hook).await.expect("insert hook");
        let hook_id = hook.hook_id.clone();
        let refused = svc
            .pr_monitor_start_op(&ws, &parent, 42, None)
            .await
            .expect("payload");
        assert_eq!(
            refused["refused"],
            json!(true),
            "hook-holding child: {refused}"
        );
        FakeRuntime::of(&svc)
            .cancel_hook(&svc, &hook_id, Some(&child))
            .await;

        // Task still `in_progress`, but idle with nothing pending: the
        // predicates are OR'd, so the takeover proceeds.
        let adopted = svc
            .pr_monitor_start_op(&ws, &parent, 42, None)
            .await
            .expect("payload");
        assert_eq!(adopted["ok"], json!(true), "settled child: {adopted}");
        assert_eq!(adopted["adoptedFrom"], json!(child.to_string()));

        // The child's own re-register after the takeover is the ordinary
        // refusal — the parent is a live holder, not the child's child.
        let refused = svc
            .pr_monitor_start_op(&ws, &child, 42, None)
            .await
            .expect("payload");
        assert_eq!(
            refused["refused"],
            json!(true),
            "child after takeover: {refused}"
        );
        assert_eq!(refused["ownerAgentId"], json!(parent.to_string()));
        assert!(
            !refused["instruction"]
                .as_str()
                .unwrap()
                .contains("sub-agent"),
            "{refused}"
        );
    }

    /// The settled-child verdict is re-evaluated at the adoption write, not
    /// only at the pre-fetch precheck: a child that goes busy DURING the
    /// parent's forge fetch (a new turn, which never touches the monitor
    /// row the adoption CAS guards) is refused after the fetch, keeps its
    /// monitor, and receives no transfer notice.
    #[tokio::test]
    async fn a_child_that_resumes_work_during_the_parents_fetch_keeps_its_monitor() {
        let (_db, _root, svc, forge, ws, parent) = setup().await;
        let child = child_agent(&svc, &ws, "agent-child", &parent, AgentStatus::RuntimeIdle).await;
        let first = register(&svc, &ws, &child).await;
        let fetches_before = forge.fetches();

        // Settled at precheck; the child starts a turn while `get_pr` runs.
        let svc_in_fetch = svc.clone();
        let child_in_fetch = child.clone();
        forge.set_on_get_pr(Some(Box::new(move |_| {
            svc_in_fetch.set_test_busy(&child_in_fetch, true);
        })));
        let refused = svc
            .pr_monitor_start_op(&ws, &parent, 42, None)
            .await
            .expect("a refusal is a payload, not an error");
        forge.set_on_get_pr(None);
        assert_eq!(
            forge.fetches(),
            fetches_before + 1,
            "the precheck saw a settled child, so the fetch ran"
        );
        assert_eq!(refused["ok"], json!(false), "{refused}");
        assert_eq!(refused["refused"], json!(true), "{refused}");
        assert_eq!(refused["reason"], json!("already-monitored"), "{refused}");
        assert_eq!(refused["ownerAgentId"], json!(child.to_string()));
        assert_eq!(refused["monitorId"], json!(first.monitor_id));
        assert!(
            refused["instruction"]
                .as_str()
                .unwrap()
                .contains("still working"),
            "{refused}"
        );
        let row = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert_eq!(row.agent_id, child, "not re-parented");
        assert_eq!(row.state, PrMonitorState::Active);
        assert!(
            !owner_messages(&svc, &child)
                .await
                .contains("pr_monitor_wake"),
            "no transfer notice without a transfer"
        );

        // Once the child is idle again the same call adopts.
        svc.set_test_busy(&child, false);
        assert_parent_takeover(&svc, &ws, &parent, &child, &first).await;
    }

    /// Store probes on the takeover path fail CLOSED: an idle child whose
    /// pending-question state cannot be read (its newest transcript row no
    /// longer decodes, so the question derivation errors while every other
    /// probe succeeds) is refused, and the row keeps its owner. The
    /// convenience count would have collapsed that error to "none pending"
    /// and adopted.
    #[tokio::test]
    async fn a_parent_is_refused_when_the_childs_pending_question_state_is_unreadable() {
        let (_db, _root, svc, _forge, ws, parent) = setup().await;
        let child = child_agent(&svc, &ws, "agent-child", &parent, AgentStatus::RuntimeIdle).await;
        let first = register(&svc, &ws, &child).await;
        let msg = svc
            .store()
            .append_agent_message(&child, "assistant", &json!([]), &now_iso())
            .await
            .expect("assistant row");
        sqlx::query("UPDATE agent_message SET content = '{bad' WHERE id = ?")
            .bind(&msg.id)
            .execute(svc.store().write_pool())
            .await
            .expect("corrupt message content");
        assert!(
            svc.try_pending_question_count(&child).await.is_err(),
            "the propagating probe surfaces the decode error"
        );
        assert_eq!(
            svc.pending_question_count(&child).await,
            0,
            "the convenience count still fails open"
        );

        let refused = svc
            .pr_monitor_start_op(&ws, &parent, 42, None)
            .await
            .expect("payload");
        assert_eq!(refused["refused"], json!(true), "{refused}");
        assert_eq!(refused["reason"], json!("already-monitored"), "{refused}");
        assert_eq!(refused["ownerAgentId"], json!(child.to_string()));
        let row = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert_eq!(row.agent_id, child, "not re-parented");
        assert_eq!(row.state, PrMonitorState::Active);
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_message WHERE agent_id = ?")
            .bind(&child.0)
            .fetch_one(svc.store().write_pool())
            .await
            .expect("count child rows");
        assert_eq!(rows, 1, "no wake without a transfer");
    }

    /// Only the DIRECT parent may take over: the parent's own parent is
    /// refused even though the holder has settled.
    #[tokio::test]
    async fn a_grandparent_is_refused_a_settled_grandchilds_monitor() {
        let (_db, _root, svc, _forge, ws, grandparent) = setup().await;
        let parent = child_agent(
            &svc,
            &ws,
            "agent-parent",
            &grandparent,
            AgentStatus::RuntimeIdle,
        )
        .await;
        let child = child_agent(&svc, &ws, "agent-child", &parent, AgentStatus::RuntimeIdle).await;
        let first = register(&svc, &ws, &child).await;

        let refused = svc
            .pr_monitor_start_op(&ws, &grandparent, 42, None)
            .await
            .expect("payload");
        assert_eq!(refused["refused"], json!(true), "{refused}");
        assert_eq!(refused["ownerAgentId"], json!(child.to_string()));
        // Still the grandparent's sub-agent: watch the branch it delegated
        // (the middle agent), and no takeover is offered.
        assert_eq!(refused["watchAgentId"], json!(parent.to_string()));
        let instruction = refused["instruction"].as_str().unwrap();
        assert!(
            instruction.contains("ws.agent.watch(\"agent-parent\")"),
            "{instruction}"
        );
        assert!(
            !instruction.contains("retry ws.pr.monitor"),
            "{instruction}"
        );
        let row = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert_eq!(row.agent_id, child, "not re-parented");
    }

    /// The snapshot / hook hint names a monitor held by the caller's
    /// sub-agent at any depth and the branch to watch; the owner itself, a
    /// non-ancestor, another PR or another repo, and a retired holder get
    /// no hint.
    #[tokio::test]
    async fn the_sub_agent_hint_names_a_descendant_holder_and_the_branch_to_watch() {
        let (_db, _root, svc, _forge, ws, root) = setup().await;
        let middle = child_agent(&svc, &ws, "agent-middle", &root, AgentStatus::Active).await;
        let leaf = child_agent(&svc, &ws, "agent-leaf", &middle, AgentStatus::Active).await;
        let sibling = second_agent(&svc, &ws, "agent-sibling").await;
        let first = register(&svc, &ws, &leaf).await;

        let hint = svc
            .pr_monitor_sub_agent_hint_op(&ws, &middle, 42, None)
            .await
            .expect("direct parent hint");
        assert_eq!(hint["ownerAgentId"], json!(leaf.to_string()), "{hint}");
        assert_eq!(hint["ownerAgentName"], json!("Child"), "{hint}");
        assert_eq!(hint["monitorId"], json!(first.monitor_id), "{hint}");
        assert_eq!(hint["watchAgentId"], json!(leaf.to_string()), "{hint}");
        assert_eq!(hint["repo"], json!("o/r"), "{hint}");
        assert_eq!(hint["prNumber"], json!(42), "{hint}");
        let instruction = hint["instruction"].as_str().unwrap();
        assert!(
            instruction.starts_with("o/r#42 is monitored by your sub-agent Child (agent-leaf)."),
            "{instruction}"
        );
        assert!(
            instruction.contains("ws.agent.watch(\"agent-leaf\")"),
            "{instruction}"
        );

        let hint = svc
            .pr_monitor_sub_agent_hint_op(&ws, &root, 42, Some("o/r".to_string()))
            .await
            .expect("grandparent hint");
        assert_eq!(hint["watchAgentId"], json!(middle.to_string()), "{hint}");

        for (caller, pr, repo) in [
            (&leaf, 42, None),
            (&sibling, 42, None),
            (&root, 43, None),
            (&root, 42, Some("o/other".to_string())),
        ] {
            assert!(
                svc.pr_monitor_sub_agent_hint_op(&ws, caller, pr, repo.clone())
                    .await
                    .is_none(),
                "{caller} {pr} {repo:?}"
            );
        }

        // A finished middle agent cannot relay the leaf's report: the
        // grandparent watches the leaf itself.
        let now = now_iso();
        assert!(svc
            .store()
            .set_agent_session_retired_at(&ws, &middle, Some(&now), &now)
            .await
            .expect("retire middle"));
        let hint = svc
            .pr_monitor_sub_agent_hint_op(&ws, &root, 42, None)
            .await
            .expect("hint past a finished middle");
        assert_eq!(hint["watchAgentId"], json!(leaf.to_string()), "{hint}");
        assert!(
            hint["instruction"]
                .as_str()
                .unwrap()
                .contains("ws.agent.watch(\"agent-leaf\")"),
            "{hint}"
        );

        assert!(svc
            .store()
            .set_agent_session_retired_at(&ws, &leaf, Some(&now), &now)
            .await
            .expect("retire leaf"));
        assert!(
            svc.pr_monitor_sub_agent_hint_op(&ws, &root, 42, None)
                .await
                .is_none(),
            "a retired holder cannot report"
        );
    }

    /// Settlement only opens the monitor to the DIRECT parent: a sibling
    /// (or any non-parent) gets the ordinary refusal, no sub-agent wording.
    #[tokio::test]
    async fn a_non_parent_is_refused_a_settled_childs_monitor() {
        let (_db, _root, svc, _forge, ws, parent) = setup().await;
        let child = child_agent(&svc, &ws, "agent-child", &parent, AgentStatus::RuntimeIdle).await;
        let first = register(&svc, &ws, &child).await;
        let sibling = second_agent(&svc, &ws, "agent-sibling").await;

        let refused = svc
            .pr_monitor_start_op(&ws, &sibling, 42, None)
            .await
            .expect("payload");
        assert_eq!(refused["refused"], json!(true), "{refused}");
        let instruction = refused["instruction"].as_str().unwrap();
        assert!(
            instruction.contains("by agent Child (agent-child);"),
            "{instruction}"
        );
        assert!(!instruction.contains("sub-agent"), "{instruction}");
        let row = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert_eq!(row.agent_id, child, "not re-parented");
    }

    /// Adoption counts against the adopter's own cap, and the direct-service
    /// path adopts too (no `InvalidParams` for a dead owner).
    #[tokio::test]
    async fn adoption_honors_the_adopter_cap_and_the_service_path() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitors_max_per_agent(1);
        let first = register(&svc, &ws, &owner).await;
        let sibling = second_agent(&svc, &ws, "agent-sibling").await;
        svc.pr_monitor_register(&ws, &sibling, "o", "r", 7)
            .await
            .expect("sibling's own monitor");
        kill_owner(&svc, &ws, &owner, OwnerDeath::Error).await;

        let err = svc
            .pr_monitor_register(&ws, &sibling, "o", "r", 42)
            .await
            .expect_err("at cap");
        assert!(err.to_string().contains("max 1"), "{err}");
        let still = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert_eq!(still.agent_id, owner, "not adopted while at cap");

        let third = second_agent(&svc, &ws, "agent-third").await;
        let (adopted, _) = svc
            .pr_monitor_register(&ws, &third, "o", "r", 42)
            .await
            .expect("service path adopts");
        assert_eq!(adopted.monitor_id, first.monitor_id);
        assert_eq!(adopted.agent_id, third);
    }

    /// Terminalization is ONE guarded write (`Store::complete_pr_monitor`,
    /// whose guard has its own store test): a sweep holding the dead
    /// owner's pre-adoption image cannot complete the row an adoption
    /// re-parented (its final wake would go to the dead owner). The stale
    /// image's completion is a no-op — row still active under the adopter,
    /// no `prMonitor:completed`, nobody woken — and the next real poll
    /// completes the monitor under the adopter, waking the adopter.
    #[tokio::test]
    async fn a_stale_sweep_image_cannot_complete_an_adopted_monitor() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let first = register(&svc, &ws, &owner).await;
        let sibling = second_agent(&svc, &ws, "agent-sibling").await;
        // The sweep's image: the row as the poll loop read it.
        let stale = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();

        kill_owner(&svc, &ws, &owner, OwnerDeath::Error).await;
        let (adopted, _) = svc
            .pr_monitor_register(&ws, &sibling, "o", "r", 42)
            .await
            .expect("adopt");
        assert_eq!(adopted.agent_id, sibling);
        assert_ne!(adopted.updated_at, stale.updated_at, "the row moved");

        let merged = snapshot(|s| s.requirements.state = "merged".into());
        assert!(
            !svc.complete_pr_monitor(&stale, &merged)
                .await
                .expect("stale complete"),
            "the stale image loses the guarded write"
        );
        let row = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert_eq!(row.state, PrMonitorState::Active, "not completed: {row:?}");
        assert_eq!(row.agent_id, sibling, "still the adopter's");
        assert!(
            !owner_messages(&svc, &owner)
                .await
                .contains("[PR monitor o/r#42]"),
            "the dead owner is never woken"
        );
        assert!(
            !owner_messages(&svc, &sibling)
                .await
                .contains("[PR monitor o/r#42]"),
            "no wake without a completion"
        );
        let completed_events = svc
            .store()
            .query_events(&intent_store::EventQuery {
                workspace_id: Some(ws.clone()),
                event_types: vec![PR_MONITOR_COMPLETED.to_string()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(completed_events.is_empty(), "{completed_events:?}");

        // The next real sweep completes it under the adopter.
        forge.edit(|s| s.pr_state = PrState::Merged);
        svc.poll_pr_monitors().await;
        let row = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert_eq!(row.state, PrMonitorState::Completed);
        assert_eq!(row.agent_id, sibling);
        assert!(
            owner_messages(&svc, &sibling)
                .await
                .contains("[PR monitor o/r#42]"),
            "the adopter gets the final wake"
        );
        assert!(!owner_messages(&svc, &owner)
            .await
            .contains("[PR monitor o/r#42]"));
    }

    /// Adoption consumes the boot-rehydration catch-up marker: the marker
    /// belongs to the dead owner's pre-restart backlog, which the adoption's
    /// fresh baseline discards, so the adopter's first change is debounced
    /// like any other instead of firing on the next poll.
    #[tokio::test]
    async fn adoption_consumes_the_restart_catch_up_marker() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let first = register(&svc, &ws, &owner).await;
        let sibling = second_agent(&svc, &ws, "agent-sibling").await;
        kill_owner(&svc, &ws, &owner, OwnerDeath::Error).await;

        // A restart: the failed owner's monitor is rehydrated (not swept —
        // only deleted/retired/gone owners are) and marked for catch-up.
        assert_eq!(svc.rehydrate_pr_monitors().await.expect("rehydrate"), 1);
        assert!(
            svc.pr_monitor_catch_up
                .lock()
                .unwrap()
                .contains_key(&first.monitor_id),
            "marked for catch-up"
        );

        let (adopted, _) = svc
            .pr_monitor_register(&ws, &sibling, "o", "r", 42)
            .await
            .expect("adopt");
        assert_eq!(adopted.agent_id, sibling);
        assert!(
            !svc.pr_monitor_catch_up
                .lock()
                .unwrap()
                .contains_key(&first.monitor_id),
            "adoption consumed the marker"
        );

        // The adopter's first change holds for the debounce window.
        forge.edit(|s| s.conversation_comments = 2);
        svc.poll_pr_monitors().await;
        let row = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert!(!row.pending_changes.is_empty(), "pending: {row:?}");
        assert!(
            !owner_messages(&svc, &sibling)
                .await
                .contains("[PR monitor o/r#42]"),
            "debounced, not fired as catch-up"
        );
    }

    /// Only ACTIVE monitors block: once the owner cancels (or the monitor
    /// completes on merge), another agent registers successfully.
    #[tokio::test]
    async fn a_cancelled_or_completed_monitor_no_longer_blocks_another_agent() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let sibling = second_agent(&svc, &ws, "agent-sibling").await;

        // Cancelled by the owner (`ws.pr.unmonitor`) → sibling registers.
        register(&svc, &ws, &owner).await;
        svc.pr_monitor_stop_op(&ws, &owner, 42, None)
            .await
            .expect("owner unmonitor");
        let taken = svc
            .pr_monitor_start_op(&ws, &sibling, 42, None)
            .await
            .expect("sibling register after cancel");
        assert_eq!(taken["ok"], json!(true), "{taken}");
        assert_eq!(taken["monitor"]["agentId"], json!(sibling.to_string()));
        // ...and now the roles are reversed: the owner is refused.
        let refused = svc
            .pr_monitor_start_op(&ws, &owner, 42, None)
            .await
            .expect("refusal");
        assert_eq!(refused["refused"], json!(true), "{refused}");
        assert_eq!(refused["ownerAgentId"], json!(sibling.to_string()));

        // Completed on merge → the PR is unmonitored again in the workspace.
        forge.edit(|s| s.pr_state = PrState::Merged);
        svc.poll_pr_monitors().await;
        forge.edit(|s| s.pr_state = PrState::Open);
        let again = svc
            .pr_monitor_start_op(&ws, &owner, 42, None)
            .await
            .expect("register after completion");
        assert_eq!(again["ok"], json!(true), "{again}");
        assert_eq!(again["monitor"]["agentId"], json!(owner.to_string()));
    }

    /// The uniqueness is per WORKSPACE: the same PR monitored from two
    /// workspaces is two independent monitors.
    #[tokio::test]
    async fn the_same_pr_in_another_workspace_is_not_a_duplicate() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        register(&svc, &ws, &owner).await;
        let (ws2, other) = sibling_workspace(&svc, "agent-elsewhere").await;

        let started = svc
            .pr_monitor_start_op(&ws2, &other, 42, None)
            .await
            .expect("cross-workspace register");
        assert_eq!(started["ok"], json!(true), "{started}");
        assert_eq!(started["monitor"]["agentId"], json!(other.to_string()));
        assert_eq!(
            svc.pr_monitor_list_op(&ws, None).await.unwrap()["monitors"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        assert_eq!(
            svc.pr_monitor_list_op(&ws2, None).await.unwrap()["monitors"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
    }

    /// Forge repo slugs are case-insensitive: a `repo` override that differs
    /// from the monitored slug only by case is the SAME PR — the owner's
    /// re-register re-arms the existing row (no second monitor, stored
    /// casing untouched), a sibling's register is refused naming the owner,
    /// and the owner's `ws.pr.unmonitor` under the variant cancels the row.
    #[tokio::test]
    async fn repo_slug_case_variants_identify_the_same_monitor() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let first = register(&svc, &ws, &owner).await;
        let sibling = second_agent(&svc, &ws, "agent-sibling").await;

        let rearmed = svc
            .pr_monitor_start_op(&ws, &owner, 42, Some("O/R".into()))
            .await
            .expect("owner re-register under a case variant");
        assert_eq!(rearmed["ok"], json!(true), "{rearmed}");
        assert_eq!(rearmed["monitor"]["monitorId"], json!(first.monitor_id));
        assert_eq!(
            rearmed["monitor"]["repo"],
            json!("o/r"),
            "the stored casing is what the row reports"
        );
        assert_eq!(
            svc.pr_monitors_for_agent(&owner).await.unwrap().len(),
            1,
            "no second monitor"
        );

        let refused = svc
            .pr_monitor_start_op(&ws, &sibling, 42, Some("O/r".into()))
            .await
            .expect("refusal is a payload");
        assert_eq!(refused["refused"], json!(true), "{refused}");
        assert_eq!(refused["ownerAgentId"], json!(owner.to_string()));
        assert_eq!(refused["monitorId"], json!(first.monitor_id));

        let stopped = svc
            .pr_monitor_stop_op(&ws, &owner, 42, Some("o/R".into()))
            .await
            .expect("owner unmonitor under a case variant");
        assert_eq!(stopped["monitor"]["monitorId"], json!(first.monitor_id));
        assert_eq!(stopped["monitor"]["state"], json!("cancelled"));
        assert!(svc
            .store()
            .find_active_pr_monitor_in_workspace(&ws, "o", "r", 42)
            .await
            .unwrap()
            .is_none());
    }

    /// The sweep's per-PR fetch key folds slug case, so monitors on case
    /// variants of one PR (two workspaces here — one workspace never holds
    /// two) share a single forge fetch per tick.
    #[tokio::test]
    async fn case_variant_monitors_share_one_fetch_per_sweep() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        svc.pr_monitor_register(&ws, &owner, "o", "r", 42)
            .await
            .expect("register");
        let (ws2, other) = sibling_workspace(&svc, "agent-elsewhere").await;
        svc.pr_monitor_register(&ws2, &other, "O", "R", 42)
            .await
            .expect("register case variant");

        let before = forge.fetches();
        svc.poll_pr_monitors().await;
        assert_eq!(
            forge.fetches() - before,
            1,
            "one shared fetch for the case-variant pair"
        );
    }

    fn sc_review(author: &str, verdict: ReviewVerdict, at: &str, id: &str, commit: &str) -> Review {
        Review {
            author: author.into(),
            verdict,
            body: None,
            submitted_at: at.into(),
            id: Some(id.into()),
            commit_sha: Some(commit.into()),
        }
    }

    /// Regression for intentd#2605 (review 5639064405): the bot requested
    /// changes again on a newer commit. The decision and counts stayed
    /// `changes_requested` / 1, so the monitor used to report nothing; it now
    /// reports the second review and the commit it covers.
    #[tokio::test]
    async fn a_repeated_changes_requested_review_on_a_new_commit_wakes_the_owner() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        forge.edit(|s| {
            s.head_sha = "c0f1e6f11".into();
            s.extra_reviews = vec![sc_review(
                "review-bot",
                ReviewVerdict::RequestChanges,
                "2026-10-24T09:00:00Z",
                "5638000000",
                "8c0e5137c",
            )];
        });
        let monitor = register(&svc, &ws, &owner).await;
        let baseline = monitor.baseline_snapshot.clone().expect("baseline");
        assert!(
            baseline.contains("\"latestReviews\""),
            "the checklist carries per-reviewer reviews: {baseline}"
        );

        forge.edit(|s| {
            s.extra_reviews.push(sc_review(
                "review-bot",
                ReviewVerdict::RequestChanges,
                "2026-10-24T17:01:00Z",
                "5639064405",
                "c0f1e6f11",
            ));
        });
        assert!(svc
            .pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
            .await
            .expect("check"));
        let text = owner_messages(&svc, &owner).await;
        assert!(
            text.contains(
                "new review from review-bot: changes requested on c0f1e6f1 (current head)"
            ),
            "{text}"
        );
        assert!(
            !text.contains("review decision:"),
            "the decision did not change: {text}"
        );
        assert!(
            text.contains(
                "latest reviews: review-bot changes requested on c0f1e6f1 (current head)"
            ),
            "the wake checklist shows the latest review: {text}"
        );

        // A quiet re-check reports nothing more.
        assert!(!svc
            .pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
            .await
            .expect("re-check"));
    }

    /// A monitor registered before per-reviewer reviews were tracked has an
    /// emit baseline without `latestReviews`. The first poll adopts the
    /// current reviews silently; the NEXT review is reported (the review
    /// finding on the intentd#2605 fix: without the adoption the both-sides
    /// guard kept every upgraded monitor silent).
    #[tokio::test]
    async fn an_upgraded_monitor_without_latest_reviews_reports_the_next_review() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        forge.edit(|s| {
            s.extra_reviews = vec![sc_review(
                "review-bot",
                ReviewVerdict::RequestChanges,
                "2026-10-24T09:00:00Z",
                "1",
                "aaaaaaaa",
            )];
        });
        let monitor = register(&svc, &ws, &owner).await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        let strip = |col: &Option<String>| -> Option<String> {
            let mut v: Value = serde_json::from_str(col.as_deref()?).ok()?;
            v.pointer_mut("/requirements/approvals")?
                .as_object_mut()?
                .remove("latestReviews");
            serde_json::to_string(&v).ok()
        };
        let (last, baseline) = (strip(&row.last_snapshot), strip(&row.baseline_snapshot));
        assert!(!baseline.as_deref().unwrap().contains("latestReviews"));
        assert!(svc
            .store()
            .update_pr_monitor_poll(
                &monitor.monitor_id,
                PrMonitorPollUpdate {
                    last_snapshot: last.as_deref(),
                    baseline_snapshot: baseline.as_deref(),
                    pending_changes: &[],
                    pending_since: None,
                    last_change_at: None,
                    last_polled_at: row.last_polled_at.as_deref(),
                    last_error: None,
                    updated_at: &now_iso(),
                    expected_updated_at: &row.updated_at,
                },
            )
            .await
            .unwrap());

        assert!(
            !svc.pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
                .await
                .expect("adopting check"),
            "existing reviews are history to an upgraded baseline"
        );
        forge.edit(|s| {
            s.extra_reviews.push(sc_review(
                "review-bot",
                ReviewVerdict::RequestChanges,
                "2026-10-24T17:01:00Z",
                "2",
                "aaaaaaaa",
            ));
        });
        assert!(svc
            .pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
            .await
            .expect("check"));
        let text = owner_messages(&svc, &owner).await;
        assert!(
            text.contains("new review from review-bot: changes requested on aaaaaaaa"),
            "{text}"
        );
    }

    /// One of two fully populated [`PrMonitorSnapshot`]s for
    /// [`every_optional_field_dropped_from_an_upgraded_baseline_still_reports_changes`]:
    /// `b` gives every field a different value. Plain struct literals with
    /// no `..Default::default()`, so adding a persisted field anywhere in
    /// the snapshot is a compile error here until both samples give it a
    /// value (and the test then checks the upgrade path for it).
    fn upgrade_sample(b: bool) -> PrMonitorSnapshot {
        fn pick<T>(b: bool, a: T, other: T) -> T {
            if b {
                other
            } else {
                a
            }
        }
        let head = pick(b, "aaaaaaaa", "bbbbbbbb");
        PrMonitorSnapshot {
            title: pick(b, "Add thing", "Add other thing").into(),
            url: pick(
                b,
                "https://github.com/o/r/pull/42",
                "https://github.com/o/r/pull/43",
            )
            .into(),
            head_sha: Some(head.into()),
            head_ref: Some(pick(b, "feat", "feat-rebased").into()),
            overlapping_prs: Some(
                std::iter::once(7)
                    .chain(b.then_some(8))
                    .map(|number| crate::pr_overlap::OverlapMark {
                        number,
                        shared_files: 1,
                    })
                    .collect(),
            ),
            conversation_count: pick(b, 1, 3),
            review_comment_count: pick(b, 2, 5),
            requirements: MergeRequirements {
                state: pick(b, "open", "closed").into(),
                is_draft: b,
                has_conflicts: !b,
                is_behind: b,
                ancestry: intent_sourcecontrol::PrAncestry::Known {
                    base_sha: pick(b, "base1", "base2").into(),
                    head_sha: head.into(),
                    behind_by: pick(b, 0, 4),
                },
                branch_update_required: Some(b),
                mergeable: Some(!b),
                checks: pr_ops::MergeRequirementsChecks {
                    total: pick(b, 1, 2),
                    passed: pick(b, 1, 0),
                    failed: pick(b, 0, 1),
                    pending: pick(b, 0, 1),
                    skipped: pick(b, 1, 0),
                    items: vec![pr_ops::MergeRequirementCheck {
                        name: "build".into(),
                        status: pick(b, "passed", "failed").into(),
                        required: !b,
                        url: Some(pick(b, "https://ci/1", "https://ci/2").into()),
                    }],
                    failing_required: vec![pick(b, "lint", "build").into()],
                    pending_required: vec![pick(b, "docs", "lint").into()],
                    required_known: !b,
                },
                approvals: pr_ops::MergeRequirementsApprovals {
                    decision: pick(b, "approved", "changes_requested").into(),
                    have: pick(b, 1, 0),
                    needed: Some(pick(b, 1, 2)),
                    changes_requested: pick(b, 0, 1),
                    latest_reviews: Some(vec![pr_ops::LatestReview {
                        reviewer: pick(b, "alice", "bob").into(),
                        state: pick(b, "approved", "changes_requested").into(),
                        submitted_at: pick(b, "2026-10-24T09:00:00Z", "2026-10-25T09:00:00Z")
                            .into(),
                        commit_sha: Some(head.into()),
                        on_current_head: Some(!b),
                        id: Some(pick(b, "1", "2").into()),
                    }]),
                },
                threads: pr_ops::MergeRequirementsThreads {
                    unresolved: Some(pick(b, 0, 2)),
                    resolution_required: Some(!b),
                },
                merge_state_status: Some(pick(b, "CLEAN", "BLOCKED").into()),
                merge_blocked_reason: Some(pick(b, "none", "checks failing").into()),
                rules_known: !b,
                is_in_merge_queue: Some(!b),
                merge_queue_ejection: Some(pr_ops::MergeQueueEjection {
                    at: pick(b, "2026-10-24T10:00:00Z", "2026-10-25T10:00:00Z").into(),
                    reason: Some(pick(b, "failed_checks", "conflict").into()),
                }),
                merge_queue: Some(intent_sourcecontrol::MergeQueueEntry {
                    position: pick(b, 1, 3),
                    queue_size: Some(pick(b, 2, 4)),
                    state: Some(pick(b, "QUEUED", "AWAITING_CHECKS").into()),
                    // Before `a`'s ejection: an ejection that predates the
                    // queue entry is adopted as history regardless of upgrades.
                    enqueued_at: Some(
                        pick(b, "2026-10-24T09:30:00Z", "2026-10-25T09:30:00Z").into(),
                    ),
                    estimated_time_to_merge: Some(pick(b, 60, 120)),
                    failed_check: Some(Box::new(intent_sourcecontrol::MergeGroupFailedCheck {
                        name: pick(b, "check", "coverage-e2e").into(),
                        conclusion: pick(b, "failure", "cancelled").into(),
                        url: Some(pick(b, "https://ci.test/1", "https://ci.test/2").into()),
                    })),
                }),
                checks_not_started: Some(pr_ops::ChecksNotStarted {
                    head_sha: head.into(),
                    head_committed_at: pick(b, "2026-10-24T08:00:00Z", "2026-10-25T08:00:00Z")
                        .into(),
                    threshold_minutes: pick(b, 10, 20),
                }),
            },
            ejection_tracked: !b,
            skipped_tracked: !b,
            checks_unobserved: !b,
            checks_seed_pending: !b,
            status_checks: Some(vec![pr_ops::MergeRequirementCheck {
                name: pick(b, "legacy", "legacy-2").into(),
                status: "passed".into(),
                required: false,
                url: Some(pick(b, "https://ci/legacy", "https://ci/legacy-2").into()),
            }]),
            required_check_names: Some(BTreeSet::from([pick(b, "build", "lint").into()])),
            observed_at: Some(pick(b, "2026-10-24T12:00:00Z", "2026-10-25T12:00:00Z").into()),
            pr_updated_at: Some(pick(b, "2026-10-24T11:00:00Z", "2026-10-25T11:00:00Z").into()),
            checks_not_started_delivered: Some(head.into()),
            latest_reviews_carried: !b,
            branch_update_required_last_known: Some(!b),
            unresolved_threads_last_known: Some(pick(b, 4, 6)),
            mergeable_last_known: Some(b),
            merge_state_status_last_known: Some(pick(b, "BEHIND", "DIRTY").into()),
            // Matches `has_conflicts`: a stripped mergeability makes it live.
            has_conflicts_last_known: !b,
            merge_blocked_reason_last_known: Some(pick(b, "branch behind base", "draft").into()),
        }
    }

    /// The JSON pointers of every field a value's `Serialize` impl leaves
    /// out (`skip_serializing_if`) or writes as `null`, and of every empty
    /// list or map (whose item fields would go unvisited). Read from the
    /// TYPE's own serializer, so it covers fields a sample forgot to fill.
    /// Limit: `#[serde(flatten)]` fields serialize as map entries, so a
    /// skipped field inside one is not seen (none of the snapshot's types
    /// flatten today).
    mod field_paths {
        use std::cell::RefCell;
        use std::collections::BTreeSet;

        use serde::ser::{self, Serialize};

        pub fn empty<T: Serialize>(value: &T) -> BTreeSet<String> {
            let rec = Rec {
                path: RefCell::new(Vec::new()),
                empty: RefCell::new(BTreeSet::new()),
            };
            value.serialize(&rec).expect("record fields");
            rec.empty.into_inner()
        }

        struct Rec {
            path: RefCell<Vec<String>>,
            empty: RefCell<BTreeSet<String>>,
        }

        impl Rec {
            fn pointer(&self, key: &str) -> String {
                let path = self.path.borrow();
                let mut segments: Vec<&str> = path.iter().map(String::as_str).collect();
                segments.push(key);
                format!("/{}", segments.join("/"))
            }
            fn field<T: ?Sized + Serialize>(&self, key: &str, value: &T) -> Result<(), Error> {
                if value.serialize(Probe).is_err_and(|e| e.0 == NULL) {
                    self.skip(key);
                }
                self.nested(key, value)
            }
            fn empty_here(&self, len: Option<usize>) {
                if len == Some(0) {
                    let pointer: String = self
                        .path
                        .borrow()
                        .iter()
                        .map(|s| format!("/{s}"))
                        .collect::<Vec<_>>()
                        .concat();
                    self.empty.borrow_mut().insert(pointer);
                }
            }
            fn nested<T: ?Sized + Serialize>(&self, key: &str, value: &T) -> Result<(), Error> {
                self.path.borrow_mut().push(key.to_owned());
                let r = value.serialize(self);
                self.path.borrow_mut().pop();
                r
            }
            fn skip(&self, key: &str) {
                let pointer = self.pointer(key);
                self.empty.borrow_mut().insert(pointer);
            }
        }

        #[derive(Debug)]
        pub struct Error(String);
        impl std::fmt::Display for Error {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.0)
            }
        }
        impl std::error::Error for Error {}
        impl ser::Error for Error {
            fn custom<T: std::fmt::Display>(msg: T) -> Self {
                Self(msg.to_string())
            }
        }

        const NULL: &str = "null";

        /// Errs with [`NULL`] only on a top-level `null` (looking through
        /// newtypes), telling an empty `Option` apart. Compound values err
        /// otherwise and count as written; [`Rec`] checks their contents.
        struct Probe;

        macro_rules! leaves {
            ($($name:ident: $ty:ty),* $(,)?) => {
                $(fn $name(self, _: $ty) -> Result<(), Error> { Ok(()) })*
            };
        }

        impl ser::Serializer for Probe {
            type Ok = ();
            type Error = Error;
            type SerializeSeq = ser::Impossible<(), Error>;
            type SerializeTuple = ser::Impossible<(), Error>;
            type SerializeTupleStruct = ser::Impossible<(), Error>;
            type SerializeTupleVariant = ser::Impossible<(), Error>;
            type SerializeMap = ser::Impossible<(), Error>;
            type SerializeStruct = ser::Impossible<(), Error>;
            type SerializeStructVariant = ser::Impossible<(), Error>;
            leaves!(serialize_bool: bool, serialize_i8: i8, serialize_i16: i16, serialize_i32: i32,
                serialize_i64: i64, serialize_u8: u8, serialize_u16: u16, serialize_u32: u32,
                serialize_u64: u64, serialize_f32: f32, serialize_f64: f64, serialize_char: char,
                serialize_str: &str, serialize_bytes: &[u8]);
            fn serialize_none(self) -> Result<(), Error> {
                Err(ser::Error::custom(NULL))
            }
            fn serialize_some<T: ?Sized + Serialize>(self, _: &T) -> Result<(), Error> {
                Ok(())
            }
            fn serialize_unit(self) -> Result<(), Error> {
                Ok(())
            }
            fn serialize_unit_struct(self, _: &'static str) -> Result<(), Error> {
                Ok(())
            }
            fn serialize_unit_variant(
                self,
                _: &'static str,
                _: u32,
                _: &'static str,
            ) -> Result<(), Error> {
                Ok(())
            }
            fn serialize_newtype_struct<T: ?Sized + Serialize>(
                self,
                _: &'static str,
                v: &T,
            ) -> Result<(), Error> {
                v.serialize(self)
            }
            fn serialize_newtype_variant<T: ?Sized + Serialize>(
                self,
                _: &'static str,
                _: u32,
                _: &'static str,
                _: &T,
            ) -> Result<(), Error> {
                Ok(())
            }
            fn serialize_seq(self, _: Option<usize>) -> Result<Self::SerializeSeq, Error> {
                Err(ser::Error::custom("compound"))
            }
            fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, Error> {
                Err(ser::Error::custom("compound"))
            }
            fn serialize_tuple_struct(
                self,
                _: &'static str,
                _: usize,
            ) -> Result<Self::SerializeTupleStruct, Error> {
                Err(ser::Error::custom("compound"))
            }
            fn serialize_tuple_variant(
                self,
                _: &'static str,
                _: u32,
                _: &'static str,
                _: usize,
            ) -> Result<Self::SerializeTupleVariant, Error> {
                Err(ser::Error::custom("compound"))
            }
            fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, Error> {
                Err(ser::Error::custom("compound"))
            }
            fn serialize_struct(
                self,
                _: &'static str,
                _: usize,
            ) -> Result<Self::SerializeStruct, Error> {
                Err(ser::Error::custom("compound"))
            }
            fn serialize_struct_variant(
                self,
                _: &'static str,
                _: u32,
                _: &'static str,
                _: usize,
            ) -> Result<Self::SerializeStructVariant, Error> {
                Err(ser::Error::custom("compound"))
            }
        }

        impl ser::Serializer for &Rec {
            type Ok = ();
            type Error = Error;
            type SerializeSeq = Self;
            type SerializeTuple = Self;
            type SerializeTupleStruct = Self;
            type SerializeTupleVariant = Self;
            type SerializeMap = Self;
            type SerializeStruct = Self;
            type SerializeStructVariant = Self;
            leaves!(serialize_bool: bool, serialize_i8: i8, serialize_i16: i16, serialize_i32: i32,
                serialize_i64: i64, serialize_u8: u8, serialize_u16: u16, serialize_u32: u32,
                serialize_u64: u64, serialize_f32: f32, serialize_f64: f64, serialize_char: char,
                serialize_str: &str, serialize_bytes: &[u8]);
            fn serialize_none(self) -> Result<(), Error> {
                Ok(())
            }
            fn serialize_some<T: ?Sized + Serialize>(self, v: &T) -> Result<(), Error> {
                v.serialize(self)
            }
            fn serialize_unit(self) -> Result<(), Error> {
                Ok(())
            }
            fn serialize_unit_struct(self, _: &'static str) -> Result<(), Error> {
                Ok(())
            }
            fn serialize_unit_variant(
                self,
                _: &'static str,
                _: u32,
                _: &'static str,
            ) -> Result<(), Error> {
                Ok(())
            }
            fn serialize_newtype_struct<T: ?Sized + Serialize>(
                self,
                _: &'static str,
                v: &T,
            ) -> Result<(), Error> {
                v.serialize(self)
            }
            fn serialize_newtype_variant<T: ?Sized + Serialize>(
                self,
                _: &'static str,
                _: u32,
                variant: &'static str,
                v: &T,
            ) -> Result<(), Error> {
                self.field(variant, v)
            }
            fn serialize_seq(self, len: Option<usize>) -> Result<Self, Error> {
                self.empty_here(len);
                Ok(self)
            }
            fn serialize_tuple(self, _: usize) -> Result<Self, Error> {
                Ok(self)
            }
            fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self, Error> {
                Ok(self)
            }
            fn serialize_tuple_variant(
                self,
                _: &'static str,
                _: u32,
                _: &'static str,
                _: usize,
            ) -> Result<Self, Error> {
                Ok(self)
            }
            fn serialize_map(self, len: Option<usize>) -> Result<Self, Error> {
                self.empty_here(len);
                Ok(self)
            }
            fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self, Error> {
                Ok(self)
            }
            fn serialize_struct_variant(
                self,
                _: &'static str,
                _: u32,
                _: &'static str,
                _: usize,
            ) -> Result<Self, Error> {
                Ok(self)
            }
        }

        macro_rules! seq_like {
            ($($tr:ident :: $m:ident),*) => {$(
                impl ser::$tr for &Rec {
                    type Ok = ();
                    type Error = Error;
                    fn $m<T: ?Sized + Serialize>(&mut self, v: &T) -> Result<(), Error> {
                        self.nested("*", v)
                    }
                    fn end(self) -> Result<(), Error> {
                        Ok(())
                    }
                }
            )*};
        }
        seq_like!(
            SerializeSeq::serialize_element,
            SerializeTuple::serialize_element,
            SerializeTupleStruct::serialize_field,
            SerializeTupleVariant::serialize_field
        );

        impl ser::SerializeMap for &Rec {
            type Ok = ();
            type Error = Error;
            fn serialize_key<T: ?Sized + Serialize>(&mut self, _: &T) -> Result<(), Error> {
                Ok(())
            }
            fn serialize_value<T: ?Sized + Serialize>(&mut self, v: &T) -> Result<(), Error> {
                self.nested("*", v)
            }
            fn end(self) -> Result<(), Error> {
                Ok(())
            }
        }

        macro_rules! struct_like {
            ($($tr:ident),*) => {$(
                impl ser::$tr for &Rec {
                    type Ok = ();
                    type Error = Error;
                    fn serialize_field<T: ?Sized + Serialize>(&mut self, key: &'static str, v: &T) -> Result<(), Error> {
                        self.field(key, v)
                    }
                    fn skip_field(&mut self, key: &'static str) -> Result<(), Error> {
                        self.skip(key);
                        Ok(())
                    }
                    fn end(self) -> Result<(), Error> {
                        Ok(())
                    }
                }
            )*};
        }
        struct_like!(SerializeStruct, SerializeStructVariant);
    }

    /// Every JSON pointer under `v` that names an object key (array items
    /// by index), depth-first.
    fn json_key_pointers(v: &Value, at: &str, out: &mut Vec<String>) {
        match v {
            Value::Object(map) => {
                for (k, child) in map {
                    let p = format!("{at}/{k}");
                    out.push(p.clone());
                    json_key_pointers(child, &p, out);
                }
            }
            Value::Array(items) => {
                for (i, child) in items.iter().enumerate() {
                    json_key_pointers(child, &format!("{at}/{i}"), out);
                }
            }
            _ => {}
        }
    }

    fn remove_json_key(v: &mut Value, pointer: &str) {
        let (parent, key) = pointer.rsplit_once('/').unwrap();
        v.pointer_mut(parent)
            .and_then(Value::as_object_mut)
            .unwrap_or_else(|| panic!("{pointer}: parent is not an object"))
            .remove(key);
    }

    /// Persisted fields that never produce a change line of their own
    /// (internal bookkeeping, or state the diff deliberately ignores). For
    /// these the test only checks that an upgrade neither wakes falsely nor
    /// diverges from a monitor that always had the field. Matches the field
    /// pointer or anything under it (array indices written as `*`).
    const UPGRADE_FIELDS_WITHOUT_CHANGE_LINES: &[(&str, &str)] = &[
        (
            "/requirements/ancestry",
            "feeds the behind/branch-update lines, never its own",
        ),
        (
            "/requirements/checks/skipped",
            "a tally; per-check status lines carry the change",
        ),
        ("/requirements/checks/items/*/url", "a link, not PR state"),
        (
            "/requirements/approvals/latestReviews/*/commitSha",
            "rendered within the review line",
        ),
        (
            "/requirements/approvals/latestReviews/*/id",
            "identity only; new reviews key on time",
        ),
        (
            "/requirements/threads/resolutionRequired",
            "a rule flag; unresolved counts report",
        ),
        (
            "/branchUpdateRequiredLastKnown",
            "read only while the verdict is unknown",
        ),
        (
            "/unresolvedThreadsLastKnown",
            "read only while the thread count is unknown",
        ),
        (
            "/mergeableLastKnown",
            "read only while mergeability is unknown",
        ),
        (
            "/mergeStateStatusLastKnown",
            "read only while the merge state is unknown",
        ),
        (
            "/hasConflictsLastKnown",
            "read only while mergeability is recomputing",
        ),
        (
            "/mergeBlockedReasonLastKnown",
            "read only while mergeability is recomputing",
        ),
        (
            "/requirements/mergeQueueEjection/reason",
            "detail of the ejection event line",
        ),
        (
            "/requirements/mergeQueue",
            "informational queue movement, never a change line",
        ),
        ("/ejectionTracked", "persistence marker"),
        ("/skippedTracked", "persistence marker"),
        ("/checksUnobserved", "internal bookkeeping"),
        ("/checksSeedPending", "internal bookkeeping"),
        ("/statusChecks", "frozen legacy evidence, internal"),
        ("/requiredCheckNames", "internal required-flag evidence"),
        ("/observedAt", "freshness anchor; never diffed"),
        (
            "/headRef",
            "branch name for the local-branch hint; never diffed",
        ),
        (
            "/prUpdatedAt",
            "forge recency for pool ordering; never diffed",
        ),
        (
            "/checksNotStartedDelivered",
            "internal stall-wake bookkeeping",
        ),
        ("/latestReviewsCarried", "internal degraded-read marker"),
    ];

    /// Fields whose ABSENCE is a real persisted state, "unknown" (a degraded
    /// or pre-field read), and whose unknown → known transition the diff
    /// reports by design. An upgrade reads like a recovered degraded read:
    /// at most one wake, after which the baseline holds the field and later
    /// changes report normally (still checked). A new field must not be
    /// added here to paper over silence; only over that one wake.
    const UPGRADE_FIELDS_UNKNOWN_WHEN_ABSENT: &[(&str, &str)] = &[
        (
            "/headSha",
            "unknown head; a known head reports as pushed commits",
        ),
        (
            "/requirements/branchUpdateRequired",
            "reported when it becomes available",
        ),
        ("/requirements/mergeable", "unknown → known mergeability"),
        (
            "/requirements/approvals/needed",
            "unknown → known required approvals",
        ),
        ("/requirements/threads/unresolved", "threads readable again"),
        (
            "/requirements/mergeStateStatus",
            "unknown → known merge state",
        ),
        (
            "/requirements/mergeBlockedReason",
            "reported when it becomes known",
        ),
        ("/requirements/isInMergeQueue", "unknown queue membership"),
    ];

    /// Fields shipped together with a persistence flag that reads `false`
    /// on state saved before them. Removed alone, such a field reads as a
    /// genuine "tracked, nothing yet" state whose next event IS news, so it
    /// is tested removed together with its flags, as older state has it.
    const UPGRADE_FIELDS_WITH_FLAGS: &[(&str, &[&str], &str)] = &[(
        "/requirements/mergeQueueEjection",
        &["/ejectionTracked"],
        "ejection tracking (intentd#1519)",
    )];

    fn upgrade_field_listed(list: &[(&str, &str)], field: &str) -> bool {
        list.iter().any(|(prefix, _)| {
            field == *prefix
                || field
                    .strip_prefix(prefix)
                    .is_some_and(|rest| rest.starts_with('/'))
        })
    }

    /// The field-by-field generalization of the hand-written upgrade tests
    /// (intentd#1519 ejections, intentd#2623 skipped checks, intentd#2695
    /// latest reviews): a monitor persisted before a field existed must
    /// neither wake on the upgrade itself nor go quiet about later changes
    /// to that field. Each optional field (one the snapshot still loads
    /// without) is removed from a saved baseline in turn; the test then
    /// runs the same backfill and diff as two polls of an upgraded monitor
    /// and compares the change lines with a monitor that always had it.
    /// The field list is read from the types, so a new field is covered
    /// as soon as the samples above compile. Not covered: an upgrade that
    /// re-encodes an existing value instead of adding a field (intentd#2623
    /// stored skipped checks as `passed`); its own test guards that.
    #[test]
    fn every_optional_field_dropped_from_an_upgraded_baseline_still_reports_changes() {
        let (a, b) = (upgrade_sample(false), upgrade_sample(true));
        let (a_json, b_json) = (
            serde_json::to_value(&a).unwrap(),
            serde_json::to_value(&b).unwrap(),
        );
        // `a` is the saved state the fields are removed from, so it must
        // write every field the types declare; `b` only supplies new values
        // (a flag that is omitted while false is a valid one).
        let empty = field_paths::empty(&a);
        assert!(
            empty.is_empty(),
            "upgrade_sample(false) leaves {empty:?} empty: give every field (and every list) a \
             value so the upgrade test covers it"
        );
        let generic = |p: &str| {
            p.split('/')
                .map(|s| if s.parse::<usize>().is_ok() { "*" } else { s })
                .collect::<Vec<_>>()
                .join("/")
        };

        let mut pointers = Vec::new();
        json_key_pointers(&a_json, "", &mut pointers);
        let strip = |pointers: &[&String]| {
            let mut stripped = a_json.clone();
            for p in pointers {
                remove_json_key(&mut stripped, p);
            }
            serde_json::from_value::<PrMonitorSnapshot>(stripped).ok()
        };
        let optional: Vec<String> = pointers
            .into_iter()
            .filter(|p| strip(&[p]).is_some())
            .collect();
        let mut failures = Vec::new();
        let mut unknown_used = BTreeSet::new();
        for pointer in &optional {
            let field = generic(pointer);
            if strip(&[pointer]).as_ref() == Some(&a) {
                failures.push(format!(
                    "{pointer}: removing it changes nothing, so the upgrade is not exercised. \
                     Give it a non-default value in upgrade_sample(false)"
                ));
                continue;
            }
            let flags = UPGRADE_FIELDS_WITH_FLAGS
                .iter()
                .find(|(f, _, _)| *f == field)
                .map_or(&[][..], |(_, flags, _)| *flags);
            let mut removed = vec![pointer.clone()];
            removed.extend(flags.iter().map(|f| (*f).to_owned()));
            let old = strip(&removed.iter().collect::<Vec<_>>())
                .unwrap_or_else(|| panic!("{removed:?}: the stripped snapshot does not load"));

            // Upgrade poll: the PR still reads as `a`. Nothing changed, so
            // nothing may be pending against the backfilled baseline.
            let mut base = old.clone();
            backfill_upgraded_anchor(&mut base, &a, Some(&old));
            let false_wake = diff_snapshots(&base, &a);
            if !false_wake.is_empty() {
                if !upgrade_field_listed(UPGRADE_FIELDS_UNKNOWN_WHEN_ABSENT, &field) {
                    failures.push(format!(
                        "{pointer}: the upgrade poll itself reports {false_wake:?}. Adopt the \
                         field silently in backfill_upgraded_anchor (if it ships with a \
                         persistence flag, list both in UPGRADE_FIELDS_WITH_FLAGS)"
                    ));
                    continue;
                }
                if false_wake.len() != 1 {
                    failures.push(format!(
                        "{pointer}: an unknown → known field may cost one wake line, the \
                         upgrade poll reports {false_wake:?}"
                    ));
                    continue;
                }
                unknown_used.insert(field.clone());
                // That wake is delivered: the baseline advances to the read.
                base = a.clone();
            }

            // Change poll: the field now reads as in `b`.
            let mut changed_json = a_json.clone();
            match b_json.pointer(pointer) {
                Some(v) => *changed_json.pointer_mut(pointer).unwrap() = v.clone(),
                None => remove_json_key(&mut changed_json, pointer),
            }
            let changed: PrMonitorSnapshot = serde_json::from_value(changed_json)
                .unwrap_or_else(|e| panic!("{pointer}: b's value does not load: {e}"));
            let mut reference = a.clone();
            backfill_upgraded_anchor(&mut reference, &changed, Some(&a));
            let expected = diff_snapshots(&reference, &changed);
            backfill_upgraded_anchor(&mut base, &changed, Some(&a));
            let reported = diff_snapshots(&base, &changed);

            let silent = upgrade_field_listed(UPGRADE_FIELDS_WITHOUT_CHANGE_LINES, &field);
            if expected.is_empty() != silent {
                failures.push(if silent {
                    format!(
                        "{pointer} is in UPGRADE_FIELDS_WITHOUT_CHANGE_LINES but a change \
                         reports {expected:?}: remove it from the list"
                    )
                } else {
                    format!(
                        "{pointer}: changing it from upgrade_sample(false) to \
                         upgrade_sample(true) reports nothing even without an upgrade. Give \
                         the samples values the diff reports, or list the field in \
                         UPGRADE_FIELDS_WITHOUT_CHANGE_LINES with a reason"
                    )
                });
            } else if reported != expected {
                failures.push(format!(
                    "{pointer}: an upgraded monitor reports {reported:?}, one that always had \
                     the field reports {expected:?}. Adopt the field in \
                     backfill_upgraded_anchor"
                ));
            }
        }
        assert!(
            optional
                .iter()
                .any(|p| p == "/requirements/approvals/latestReviews"),
            "enumeration found {optional:?}"
        );
        // Every list entry must still name an optional field and still be
        // needed, so an exemption cannot outlive its reason.
        let fields: Vec<String> = optional.iter().map(|p| generic(p)).collect();
        let listed = UPGRADE_FIELDS_WITHOUT_CHANGE_LINES
            .iter()
            .chain(UPGRADE_FIELDS_UNKNOWN_WHEN_ABSENT)
            .map(|(f, _)| *f)
            .chain(
                UPGRADE_FIELDS_WITH_FLAGS
                    .iter()
                    .flat_map(|(f, flags, _)| std::iter::once(*f).chain(flags.iter().copied())),
            );
        for prefix in listed {
            if !fields
                .iter()
                .any(|f| upgrade_field_listed(&[(prefix, "")], f))
            {
                failures.push(format!("{prefix} is listed but is no optional field"));
            }
        }
        for (prefix, _) in UPGRADE_FIELDS_UNKNOWN_WHEN_ABSENT {
            if !unknown_used
                .iter()
                .any(|f| upgrade_field_listed(&[(prefix, "")], f))
            {
                failures.push(format!(
                    "{prefix} is in UPGRADE_FIELDS_UNKNOWN_WHEN_ABSENT but its upgrade no \
                     longer wakes: remove it from the list"
                ));
            }
        }
        for (field, _, _) in UPGRADE_FIELDS_WITH_FLAGS {
            let pointer = (*field).to_owned();
            let Some(alone) = strip(&[&pointer]) else {
                continue;
            };
            let mut base = alone.clone();
            backfill_upgraded_anchor(&mut base, &a, Some(&alone));
            if diff_snapshots(&base, &a).is_empty() {
                failures.push(format!(
                    "{field} is in UPGRADE_FIELDS_WITH_FLAGS but upgrades cleanly without its \
                     flags: remove it from the list"
                ));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// A baseline whose head was unknown still gets the older-commit line once
    /// the review is known to be behind the head.
    #[test]
    fn an_older_commit_review_is_reported_after_an_unknown_head() {
        let review = |on_head: Option<bool>| {
            Some(vec![pr_ops::LatestReview {
                reviewer: "review-bot".into(),
                state: "changes_requested".into(),
                submitted_at: "2026-10-24T09:00:00Z".into(),
                commit_sha: Some("aaaaaaaa".into()),
                on_current_head: on_head,
                id: None,
            }])
        };
        let unknown = snapshot(|s| {
            s.head_sha = None;
            s.requirements.approvals.latest_reviews = review(None);
        });
        let behind = snapshot(|s| {
            s.head_sha = Some("bbbbbbbb".into());
            s.requirements.approvals.latest_reviews = review(Some(false));
        });
        assert!(diff_snapshots(&unknown, &behind).iter().any(|l| l
            == "review-bot's latest review (changes requested) is on an older commit aaaaaaaa; head is bbbbbbbb"));
        assert!(
            !diff_snapshots(&behind, &behind)
                .iter()
                .any(|l| l.contains("older commit")),
            "reported once"
        );
    }

    /// A carried-forward list (degraded review read) keeps the emit anchor
    /// but is not rendered as if freshly read.
    #[test]
    fn a_carried_latest_review_list_is_not_rendered_in_the_checklist() {
        let mut s = snapshot(|s| {
            s.requirements.approvals.latest_reviews = Some(vec![pr_ops::LatestReview {
                reviewer: "alice".into(),
                state: "approved".into(),
                submitted_at: "2026-10-24T09:00:00Z".into(),
                commit_sha: Some("aaaaaaaa".into()),
                on_current_head: Some(true),
                id: None,
            }]);
        });
        let harness = crate::harness::latest();
        assert!(harness
            .pr_checklist(&s)
            .contains("latest reviews: alice approved"));
        s.latest_reviews_carried = true;
        assert!(!harness.pr_checklist(&s).contains("latest reviews"));
    }

    /// A push leaves an approval behind: reported once as an older-commit
    /// review, not on every poll.
    #[tokio::test]
    async fn a_push_past_an_approval_reports_the_review_as_on_an_older_commit() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        forge.edit(|s| {
            s.extra_reviews = vec![sc_review(
                "alice",
                ReviewVerdict::Approve,
                "2026-10-24T09:00:00Z",
                "1",
                "aaaaaaaa",
            )];
        });
        let monitor = register(&svc, &ws, &owner).await;
        forge.edit(|s| s.head_sha = "bbbbbbbb".into());
        assert!(svc
            .pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
            .await
            .expect("check"));
        let text = owner_messages(&svc, &owner).await;
        assert!(
            text.contains(
                "alice's latest review (approved) is on an older commit aaaaaaaa; head is bbbbbbbb"
            ),
            "{text}"
        );
        assert_eq!(text.matches("is on an older commit").count(), 1, "{text}");
        assert!(!svc
            .pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
            .await
            .expect("re-check"));
    }

    /// A degraded review read keeps the observed reviews in the snapshot, so
    /// a wake delivered meanwhile (which moves the emit baseline) cannot make
    /// the next answered read adopt a review submitted in between silently.
    #[tokio::test]
    async fn a_degraded_review_read_does_not_swallow_a_later_review() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        forge.edit(|s| {
            s.extra_reviews = vec![sc_review(
                "review-bot",
                ReviewVerdict::RequestChanges,
                "2026-10-24T09:00:00Z",
                "1",
                "aaaaaaaa",
            )];
        });
        let monitor = register(&svc, &ws, &owner).await;

        forge.edit(|s| {
            s.fail_list_reviews = true;
            s.conversation_comments = 1;
            s.extra_reviews.push(sc_review(
                "review-bot",
                ReviewVerdict::RequestChanges,
                "2026-10-24T17:01:00Z",
                "2",
                "aaaaaaaa",
            ));
        });
        assert!(svc
            .pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
            .await
            .expect("degraded check"));
        let before = owner_messages(&svc, &owner).await;
        assert!(before.contains("conversation comment"), "{before}");
        assert!(
            !before.contains("new review from"),
            "reviews unreadable: {before}"
        );

        forge.edit(|s| s.fail_list_reviews = false);
        assert!(svc
            .pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
            .await
            .expect("recovered check"));
        let after = owner_messages(&svc, &owner).await;
        assert!(
            after.contains(
                "new review from review-bot: changes requested on aaaaaaaa (current head)"
            ),
            "{after}"
        );
    }

    #[test]
    fn latest_review_lines_need_both_sides_and_stay_quiet_when_unchanged() {
        let reviews = |id: &str, commit: &str, on_head: bool| {
            Some(vec![pr_ops::LatestReview {
                reviewer: "review-bot".into(),
                state: "changes_requested".into(),
                submitted_at: format!("2026-10-24T17:0{id}:00Z"),
                commit_sha: Some(commit.into()),
                on_current_head: Some(on_head),
                id: Some(id.into()),
            }])
        };
        let legacy = snapshot(|_| {});
        let tracked =
            snapshot(|s| s.requirements.approvals.latest_reviews = reviews("1", "aaaaaaaa", true));
        assert!(
            !diff_snapshots(&legacy, &tracked)
                .iter()
                .any(|l| l.contains("review")),
            "a baseline persisted before the field existed is adopted silently"
        );
        assert!(
            !diff_snapshots(&tracked, &legacy)
                .iter()
                .any(|l| l.contains("review")),
            "unreadable reviews are not a change"
        );
        assert!(diff_snapshots(&tracked, &tracked).is_empty());

        let newer =
            snapshot(|s| s.requirements.approvals.latest_reviews = reviews("2", "aaaaaaaa", true));
        assert_eq!(
            diff_snapshots(&tracked, &newer),
            vec!["new review from review-bot: changes requested on aaaaaaaa (current head)"]
        );
        let on_older = snapshot(|s| {
            s.head_sha = Some("bbbbbbbbbb".into());
            s.requirements.approvals.latest_reviews = reviews("2", "aaaaaaaa", false);
        });
        assert!(diff_snapshots(&tracked, &on_older).iter().any(|l| l
            == "new review from review-bot: changes requested on aaaaaaaa (older commit; head is bbbbbbbb)"));
        let stale = snapshot(|s| {
            s.head_sha = Some("bbbbbbbbbb".into());
            s.requirements.approvals.latest_reviews = reviews("1", "aaaaaaaa", false);
        });
        assert!(diff_snapshots(&tracked, &stale).iter().any(|l| l
            == "review-bot's latest review (changes requested) is on an older commit aaaaaaaa; head is bbbbbbbb"));
        assert!(
            !diff_snapshots(&stale, &stale)
                .iter()
                .any(|l| l.contains("older commit")),
            "reported once per transition"
        );
    }

    #[tokio::test]
    async fn multiple_changes_coalesce_into_one_debounced_wake() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        // A long window so the first two polls only recompute the net set.
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        forge.edit(|s| s.conversation_comments = 1);
        svc.poll_pr_monitors().await;
        forge.edit(|s| {
            s.approvals.push("reviewer".into());
            s.checks[0].state = CheckState::Success;
        });
        svc.poll_pr_monitors().await;

        let held = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            held.pending_changes.len() >= 3,
            "the coalesced set covers both polls' changes: {:?}",
            held.pending_changes
        );
        assert!(held.pending_since.is_some());
        assert!(
            !owner_messages(&svc, &owner).await.contains("PR monitor"),
            "no wake while the PR is still churning"
        );

        // The window closes: exactly ONE consolidated wake carries everything.
        let svc = svc.with_pr_monitor_debounce_seconds(MIN_PR_MONITOR_DEBOUNCE_SECONDS);
        let stale = now_iso();
        assert!(svc
            .store()
            .update_pr_monitor_poll(
                &monitor.monitor_id,
                PrMonitorPollUpdate {
                    last_snapshot: held.last_snapshot.as_deref(),
                    baseline_snapshot: held.baseline_snapshot.as_deref(),
                    pending_changes: &held.pending_changes,
                    pending_since: Some("2020-01-01T00:00:00Z"),
                    last_change_at: Some("2020-01-01T00:00:00Z"),
                    last_polled_at: Some(&stale),
                    last_error: None,
                    updated_at: &stale,
                    expected_updated_at: &held.updated_at,
                },
            )
            .await
            .unwrap());
        svc.poll_pr_monitors().await;

        let text = owner_messages(&svc, &owner).await;
        assert_eq!(
            text.matches("[PR monitor o/r#42]").count(),
            1,
            "exactly one consolidated wake: {text}"
        );
        assert!(text.contains("new approval"), "{text}");
        assert!(text.contains("conversation comment"), "{text}");
        assert!(text.contains("Where the PR stands now"), "{text}");
        let drained = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(drained.pending_changes.is_empty(), "debounce state reset");
        assert!(drained.pending_since.is_none());
        assert_eq!(
            drained.baseline_snapshot, drained.last_snapshot,
            "emit advanced the baseline to the delivered snapshot"
        );
    }

    /// The coalescing property itself: a PR that churns A→B→A within one
    /// debounce window nets to an EMPTY pending set — no wake, anchors reset
    /// — and the FE's `PR_MONITOR_CHANGED` stream reflects the shrink to
    /// empty. Covers comment-count fluctuations that net to zero and a check
    /// removed then re-added with the same status.
    #[tokio::test]
    async fn a_full_revert_within_the_window_nets_to_no_wake() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        // B: comments +2 and the only check removed.
        forge.edit(|s| {
            s.conversation_comments = 2;
            s.checks.clear();
        });
        svc.poll_pr_monitors().await;
        let held = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(!held.pending_changes.is_empty(), "changes pending after B");
        assert!(held.pending_since.is_some());

        // Back to A: comments deleted, check re-added with the same status.
        forge.edit(|s| {
            s.conversation_comments = 0;
            s.checks = ForgeState::default().checks;
        });
        svc.poll_pr_monitors().await;
        let reverted = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            reverted.pending_changes.is_empty(),
            "a full revert empties the coalesced set: {:?}",
            reverted.pending_changes
        );
        assert!(reverted.pending_since.is_none(), "anchors reset");
        assert!(reverted.last_change_at.is_none(), "anchors reset");

        // Even with the window elapsed nothing emits — there is no pending
        // state left by construction.
        svc.clone()
            .with_pr_monitor_debounce_seconds(MIN_PR_MONITOR_DEBOUNCE_SECONDS)
            .poll_pr_monitors()
            .await;
        assert!(
            !owner_messages(&svc, &owner).await.contains("PR monitor"),
            "no wake for a PR that ended up back where it started"
        );

        // The changed-event stream tracked the net set, including the final
        // shrink to empty.
        let events = svc
            .store()
            .query_events(&intent_store::EventQuery {
                workspace_id: Some(ws.clone()),
                event_types: vec![PR_MONITOR_CHANGED.to_string()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(events.len(), 2, "one event per net-set change");
        assert_eq!(
            events[0].data["changes"],
            json!([]),
            "the newest event reports the shrink to empty"
        );
    }

    /// A field that moves A→B→C within one window reports a single
    /// `A → C` line — never the intermediate transitions. The intermediate
    /// state here is a (suppressed) success plus its completion aggregate;
    /// the recompute against the baseline drops both once the check fails.
    #[tokio::test]
    async fn a_field_that_moves_twice_reports_a_single_net_line() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        forge.edit(|s| s.checks[0].state = CheckState::Success);
        svc.poll_pr_monitors().await;
        forge.edit(|s| s.checks[0].state = CheckState::Failure);
        svc.poll_pr_monitors().await;

        let held = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        let check_lines: Vec<_> = held
            .pending_changes
            .iter()
            .filter(|c| c.starts_with("check build"))
            .collect();
        assert_eq!(
            check_lines,
            vec!["check build: pending → failed"],
            "single net line, no intermediate transitions: {:?}",
            held.pending_changes
        );
        assert!(
            !held
                .pending_changes
                .iter()
                .any(|c| c.contains("all checks passed")),
            "the intermediate all-green aggregate is dropped on recompute: {:?}",
            held.pending_changes
        );

        // The delivered wake renders the same net line.
        let stale = now_iso();
        assert!(svc
            .store()
            .update_pr_monitor_poll(
                &monitor.monitor_id,
                PrMonitorPollUpdate {
                    last_snapshot: held.last_snapshot.as_deref(),
                    baseline_snapshot: held.baseline_snapshot.as_deref(),
                    pending_changes: &held.pending_changes,
                    pending_since: Some("2020-01-01T00:00:00Z"),
                    last_change_at: Some("2020-01-01T00:00:00Z"),
                    last_polled_at: Some(&stale),
                    last_error: None,
                    updated_at: &stale,
                    expected_updated_at: &held.updated_at,
                },
            )
            .await
            .unwrap());
        svc.poll_pr_monitors().await;
        let text = owner_messages(&svc, &owner).await;
        assert!(text.contains("check build: pending → failed"), "{text}");
        assert!(!text.contains("pending → passed"), "{text}");
        assert!(!text.contains("passed → failed"), "{text}");
        assert!(!text.contains("all checks passed"), "{text}");
    }

    /// Suppression composed with coalescing: a suppressed intermediate
    /// success contributes only the completion aggregate to the net set,
    /// and that aggregate survives recomputation when a later poll adds
    /// an unrelated change.
    #[tokio::test]
    async fn completion_aggregate_survives_recompute_alongside_later_changes() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        forge.edit(|s| s.checks[0].state = CheckState::Success);
        svc.poll_pr_monitors().await;
        forge.edit(|s| s.conversation_comments = 1);
        svc.poll_pr_monitors().await;

        let held = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            held.pending_changes
                .iter()
                .any(|c| c == "all checks passed (1)"),
            "the aggregate line persists across recomputes: {:?}",
            held.pending_changes
        );
        assert!(
            held.pending_changes
                .iter()
                .any(|c| c.contains("conversation comment")),
            "the later change joins the same net set: {:?}",
            held.pending_changes
        );
        assert!(
            !held.pending_changes.iter().any(|c| c.starts_with("check ")),
            "no per-check success line anywhere in the set: {:?}",
            held.pending_changes
        );
    }

    /// A flush racing a revert: the coalesced set already emptied, so the
    /// flush is a no-op (`Ok(false)`) and no wake is sent.
    #[tokio::test]
    async fn flush_with_an_empty_coalesced_set_is_a_noop() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        forge.edit(|s| s.conversation_comments = 2);
        svc.poll_pr_monitors().await;
        forge.edit(|s| s.conversation_comments = 0);
        svc.poll_pr_monitors().await;

        assert!(
            !svc.pr_monitor_flush(&ws, &monitor.monitor_id)
                .await
                .unwrap(),
            "nothing pending after the revert"
        );
        assert!(!owner_messages(&svc, &owner).await.contains("PR monitor"));
    }

    /// The terminal wake's "Changes since the last report" section coalesces
    /// against the emit baseline: churn that reverted before the merge does
    /// not replay in the final wake.
    #[tokio::test]
    async fn terminal_wake_coalesces_changes_since_the_last_report() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        register(&svc, &ws, &owner).await;

        // Churn that fully reverts, then the check flips twice and the PR
        // merges: the final wake nets to the completion aggregate (the
        // per-check success is suppressed) and never mentions the reverted
        // comments or the intermediate failure.
        forge.edit(|s| s.conversation_comments = 2);
        svc.poll_pr_monitors().await;
        forge.edit(|s| {
            s.conversation_comments = 0;
            s.checks[0].state = CheckState::Failure;
        });
        svc.poll_pr_monitors().await;
        forge.edit(|s| {
            s.checks[0].state = CheckState::Success;
            s.pr_state = PrState::Merged;
        });
        svc.poll_pr_monitors().await;

        let text = owner_messages(&svc, &owner).await;
        assert!(text.contains("was MERGED"), "{text}");
        assert!(text.contains("Changes since the last report"), "{text}");
        assert!(text.contains("state: open → merged"), "{text}");
        assert!(text.contains("all checks passed (1)"), "{text}");
        assert!(!text.contains("check build"), "{text}");
        assert!(!text.contains("conversation comment"), "{text}");
        assert!(!text.contains("pending → failed"), "{text}");
    }

    #[tokio::test]
    async fn merge_stops_monitoring_with_an_immediate_final_wake() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        // A window long enough that a debounced path would emit nothing.
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        forge.edit(|s| s.pr_state = PrState::Merged);
        svc.poll_pr_monitors().await;

        let completed = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(
            completed.state,
            PrMonitorState::Completed,
            "row is retained in completed state"
        );
        assert!(completed.pending_changes.is_empty());
        let text = owner_messages(&svc, &owner).await;
        assert!(text.contains("was MERGED"), "{text}");
        assert!(text.contains("Monitoring has STOPPED"), "{text}");
        // The wake's messageMetadata carries the PR url from the baseline.
        assert!(text.contains("pr_monitor_wake"), "{text}");
        assert!(
            text.contains(r#""url":"https://github.com/o/r/pull/42""#),
            "{text}"
        );
        // Completed rows stay visible; the loop no longer polls them.
        assert_eq!(svc.pr_monitors_for_agent(&owner).await.unwrap().len(), 1);
        assert!(svc
            .store()
            .load_active_pr_monitors()
            .await
            .unwrap()
            .is_empty());
    }

    /// Terminalizing a monitor also refreshes the owning workspace's PR
    /// linkage (intent-hq/monorepo#2094): a linked PR that merges flips the
    /// persisted `prStatus` within the monitor's poll cadence — no explicit
    /// `pr.refresh` call — instead of waiting for the slower background
    /// refresh sweep tier.
    #[tokio::test]
    async fn terminal_completion_refreshes_the_workspace_pr_linkage() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        // Link the fixture workspace to the monitored PR; the branch matches
        // the stub PR's head ref so the refresh takes the update path.
        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        row.branch = "feature".into();
        row.pr_number = Some(42);
        row.pr_url = Some("https://github.com/o/r/pull/42".into());
        row.pr_status = Some(intent_core::PullRequestStatus::Open);
        svc.store()
            .update_workspace_with_branch(&row, Some(&row.branch))
            .await
            .unwrap();
        register(&svc, &ws, &owner).await;

        forge.edit(|s| s.pr_state = PrState::Merged);
        svc.poll_pr_monitors().await;

        let after = svc.store().get_workspace(&ws).await.unwrap();
        assert_eq!(
            after.pr_status,
            Some(intent_core::PullRequestStatus::Merged),
            "terminal wake refreshed the linkage without an explicit pr.refresh"
        );
        assert_eq!(after.pr_number, Some(42), "link retained");
        assert_eq!(
            after
                .active_pull_request
                .expect("active PR persisted")
                .status,
            intent_core::PullRequestStatus::Merged
        );
        // The refresh emitted the linkage delta on the event bus.
        let evs = svc
            .store()
            .query_events(&intent_store::EventQuery {
                workspace_id: Some(ws.clone()),
                event_types: vec![intent_core::events::PR_UPDATED.to_string()],
                ..Default::default()
            })
            .await
            .expect("query pr:updated events");
        assert!(
            !evs.is_empty(),
            "pr:updated emitted by the terminal refresh"
        );
    }

    #[test]
    fn wake_metadata_carries_the_pr_url_and_omits_it_without_a_baseline() {
        let now = now_iso();
        let mut m = PrMonitor {
            monitor_id: PrMonitorId::new(),
            workspace_id: WorkspaceId::from("ws-1"),
            agent_id: AgentId::from("agent-1"),
            repo_owner: "o".into(),
            repo_name: "r".into(),
            pr_number: 42,
            state: PrMonitorState::Active,
            last_snapshot: Some(serde_json::to_string(&snapshot(|_| {})).unwrap()),
            baseline_snapshot: None,
            pending_changes: Vec::new(),
            pending_since: None,
            last_change_at: None,
            last_polled_at: None,
            last_error: None,
            created_at: now.clone(),
            updated_at: now,
        };

        let metadata = pr_monitor_wake_metadata(&m, "changed", None);
        assert_eq!(metadata["type"], json!("pr_monitor_wake"));
        assert_eq!(metadata["repo"], json!("o/r"));
        assert_eq!(metadata["prNumber"], json!(42));
        assert_eq!(metadata["reason"], json!("changed"));
        assert_eq!(metadata["url"], json!("https://github.com/o/r/pull/42"));
        assert!(metadata.get("pausedUntil").is_none(), "{metadata}");

        // No baseline yet: the key is ABSENT, never null.
        m.last_snapshot = None;
        let metadata = pr_monitor_wake_metadata(&m, "cancelled", None);
        assert!(metadata.get("url").is_none(), "{metadata}");
        assert_eq!(metadata["reason"], json!("cancelled"));

        // While the global rate-limit pause is active the wake names it.
        let metadata = pr_monitor_wake_metadata(&m, "cancelled", Some("2026-09-17T02:39:15Z"));
        assert_eq!(metadata["pausedUntil"], json!("2026-09-17T02:39:15Z"));
    }

    #[tokio::test]
    async fn close_stops_monitoring_and_names_the_reason() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        forge.edit(|s| s.pr_state = PrState::Closed);
        svc.poll_pr_monitors().await;
        let completed = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(completed.state, PrMonitorState::Completed);
        let text = owner_messages(&svc, &owner).await;
        assert!(text.contains("was CLOSED without merging"), "{text}");
    }

    #[tokio::test]
    async fn flush_emits_the_pending_wake_immediately_and_is_a_noop_when_idle() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        assert!(
            !svc.pr_monitor_flush(&ws, &monitor.monitor_id)
                .await
                .unwrap(),
            "nothing pending yet"
        );

        forge.edit(|s| s.conversation_comments = 1);
        svc.poll_pr_monitors().await;
        assert!(svc
            .pr_monitor_flush(&ws, &monitor.monitor_id)
            .await
            .unwrap());

        let text = owner_messages(&svc, &owner).await;
        assert!(text.contains("[PR monitor o/r#42]"), "{text}");
        let drained = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(drained.pending_changes.is_empty());
        assert!(
            !svc.pr_monitor_flush(&ws, &monitor.monitor_id)
                .await
                .unwrap(),
            "second flush is a no-op"
        );
    }

    /// `check: true` re-polls on demand: a change the loop has NOT seen yet
    /// is fetched fresh and the wake delivered immediately, bypassing the
    /// debounce window entirely.
    #[tokio::test]
    async fn check_and_flush_repolls_and_delivers_unseen_changes_immediately() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        // The change lands AFTER the last sweep — a plain flush sees nothing.
        forge.edit(|s| s.conversation_comments = 1);
        assert!(
            !svc.pr_monitor_flush(&ws, &monitor.monitor_id)
                .await
                .unwrap(),
            "plain flush has no pending set to deliver"
        );

        assert!(svc
            .pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
            .await
            .unwrap());
        let text = owner_messages(&svc, &owner).await;
        assert!(text.contains("[PR monitor o/r#42]"), "{text}");
        assert!(text.contains("conversation comment"), "{text}");

        // The emit baseline advanced: pending drained, nothing left to flush.
        let drained = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(drained.pending_changes.is_empty());
        assert!(drained.last_polled_at.is_some());
    }

    /// `check: true` with nothing changed vs. the emit baseline: no wake,
    /// `Ok(false)` — but the poll still stamps `lastPolledAt`.
    #[tokio::test]
    async fn check_and_flush_with_no_changes_is_a_noop() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        assert!(
            !svc.pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
                .await
                .unwrap(),
            "nothing changed vs. the baseline"
        );
        assert!(!owner_messages(&svc, &owner).await.contains("PR monitor"));
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(row.pending_changes.is_empty());
        assert!(row.last_polled_at.is_some(), "the on-demand poll stamped");
    }

    /// `check: true` on a PR that merged since the last sweep terminalizes
    /// through the normal path: `completed` state, immediate final wake.
    #[tokio::test]
    async fn check_and_flush_terminalizes_a_merged_pr() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        forge.edit(|s| s.pr_state = PrState::Merged);
        assert!(
            svc.pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
                .await
                .unwrap(),
            "the terminal final wake counts as flushed"
        );
        let completed = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(completed.state, PrMonitorState::Completed);
        let text = owner_messages(&svc, &owner).await;
        assert!(text.contains("was MERGED"), "{text}");

        // A later check on the completed row is a plain no-op.
        assert!(!svc
            .pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
            .await
            .unwrap());
    }

    /// A forge fetch failure during the check records `lastError` and
    /// propagates the error — matching the wire layer's error-shape
    /// conventions — without touching the baseline.
    #[tokio::test]
    async fn check_and_flush_records_last_error_on_forge_failure() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        let baseline = monitor.last_snapshot.clone();

        forge.edit(|s| s.fail_get_pr = true);
        let err = svc
            .pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
            .await
            .expect_err("forge down surfaces as an error");
        assert!(err.to_string().contains("forge down"), "{err}");
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(row.state, PrMonitorState::Active, "still active");
        assert!(row.last_error.is_some(), "lastError recorded");
        assert_eq!(row.last_snapshot, baseline, "baseline untouched");
        assert!(!owner_messages(&svc, &owner).await.contains("PR monitor"));
    }

    /// The wire op: `check: false` preserves the exact existing semantics,
    /// `check: true` folds the on-demand poll in.
    #[tokio::test]
    async fn flush_op_with_check_repolls_and_without_check_is_unchanged() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        forge.edit(|s| s.conversation_comments = 1);
        // No check: the unseen change stays invisible.
        assert_eq!(
            svc.pr_monitor_flush_op(&ws, &monitor.monitor_id, false)
                .await
                .unwrap(),
            json!({ "ok": true, "flushed": false })
        );
        // Check: the re-poll picks it up and the wake goes out now.
        assert_eq!(
            svc.pr_monitor_flush_op(&ws, &monitor.monitor_id, true)
                .await
                .unwrap(),
            json!({ "ok": true, "flushed": true })
        );
        assert_eq!(
            svc.pr_monitor_flush_op(&ws, &monitor.monitor_id, true)
                .await
                .unwrap(),
            json!({ "ok": true, "flushed": false })
        );
    }

    #[tokio::test]
    async fn cancel_is_agent_owned_and_only_the_app_path_notifies() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let mine = register(&svc, &ws, &owner).await;

        let stranger = AgentId::from("agent-other");
        let err = svc
            .pr_monitor_cancel(&ws, &mine.monitor_id, Some(&stranger))
            .await
            .expect_err("non-owner rejected");
        assert!(err.to_string().contains("owned by agent"), "{err}");

        // An agent cancelling its OWN monitor gets no self-wake.
        let cancelled = svc
            .pr_monitor_cancel(&ws, &mine.monitor_id, Some(&owner))
            .await
            .expect("owner cancel");
        assert_eq!(cancelled.state, PrMonitorState::Cancelled);
        assert!(!owner_messages(&svc, &owner).await.contains("PR monitor"));
        // Cancelled rows leave the list surfaces.
        assert!(svc.pr_monitors_for_agent(&owner).await.unwrap().is_empty());
        assert!(svc.pr_monitors_for_workspace(&ws).await.unwrap().is_empty());

        // The FE path notifies the owning agent.
        let second = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 7)
            .await
            .expect("register")
            .0;
        svc.pr_monitor_cancel(&ws, &second.monitor_id, None)
            .await
            .expect("app cancel");
        let text = owner_messages(&svc, &owner).await;
        assert!(text.contains("cancelled from the app"), "{text}");
    }

    /// Insert a second agent in the fixture workspace (for a monitor on a
    /// DIFFERENT PR — a workspace holds one active monitor per PR).
    async fn second_agent(svc: &Services, ws: &WorkspaceId, id: &str) -> AgentId {
        svc.store()
            .insert_agent_session(&agent(ws, id))
            .await
            .expect("second agent");
        AgentId::from(id)
    }

    /// A second workspace on the same `o/r` repo with its own agent, so a
    /// sibling monitor can watch the SAME PR: monitors are unique per
    /// (workspace, repo, pr), and the shared-fetch sweep still groups
    /// siblings across workspaces.
    async fn sibling_workspace(svc: &Services, id: &str) -> (WorkspaceId, AgentId) {
        let ws = WorkspaceId::new();
        svc.store()
            .insert_workspace(&workspace(&ws))
            .await
            .expect("sibling workspace");
        svc.store()
            .insert_agent_session(&agent(&ws, id))
            .await
            .expect("sibling agent");
        (ws, AgentId::from(id))
    }

    #[tokio::test]
    async fn sweep_fetches_each_pr_once_across_sibling_monitors() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let first = register(&svc, &ws, &owner).await;
        let (ws2, sibling) = sibling_workspace(&svc, "agent-sibling").await;
        let second = svc
            .pr_monitor_register(&ws2, &sibling, "o", "r", 42)
            .await
            .expect("sibling register")
            .0;
        // A third monitor on a DIFFERENT PR still gets its own fetch.
        let other = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 7)
            .await
            .expect("other pr")
            .0;

        forge.edit(|s| s.conversation_comments = 1);
        let before = forge.fetches();
        svc.poll_pr_monitors().await;
        assert_eq!(
            forge.fetches() - before,
            2,
            "one fetch for o/r#42 shared by both monitors, one for o/r#7"
        );

        // Both siblings advanced their own baselines from the shared fetch.
        for id in [&first.monitor_id, &second.monitor_id, &other.monitor_id] {
            let row = svc.store().get_pr_monitor(id).await.unwrap();
            assert!(
                !row.pending_changes.is_empty(),
                "monitor {} saw the change: {:?}",
                id.0,
                row.pending_changes
            );
        }
    }

    /// The sub-reads a fingerprint-unchanged poll is expected to skip.
    const SUB_FETCHES: [&str; 4] = [
        "merge_requirements",
        "list_reviews",
        "get_review_threads",
        "list_comments",
    ];

    fn sub_fetch_totals(forge: &StubForge) -> Vec<(&'static str, usize)> {
        SUB_FETCHES
            .iter()
            .map(|m| (*m, forge.sub_fetches(m)))
            .collect()
    }

    /// Quiet PR: registration plus three consecutive sweeps issue four
    /// `get_pr` reads but exactly ONE set of sub-reads — registration's
    /// baseline read fetches fully and seeds the shared cache, and every
    /// sweep reuses it because the fingerprint did not move.
    #[tokio::test]
    async fn unchanged_fingerprint_polls_reuse_the_previous_sub_fetches() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let get_pr_before = forge.fetches();
        let subs_before = sub_fetch_totals(&forge);
        let monitor = register(&svc, &ws, &owner).await;

        for _ in 0..3 {
            svc.poll_pr_monitors().await;
        }
        assert_eq!(
            forge.fetches() - get_pr_before,
            4,
            "get_pr at registration and every poll"
        );
        for ((method, before), (_, after)) in subs_before.iter().zip(sub_fetch_totals(&forge)) {
            assert_eq!(after - before, 1, "{method}: one full fetch, three reused");
        }
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(row.state, PrMonitorState::Active);
        assert!(row.pending_changes.is_empty(), "nothing moved");
        assert!(row.last_error.is_none());
        assert_eq!(svc.pr_cache_len(), 1);
    }

    /// A change the forge reflects in the PR record (a review, which bumps
    /// `updatedAt`) forces the full fetch on the very next poll, and the
    /// monitor sees the change.
    #[tokio::test]
    async fn a_moved_fingerprint_refetches_fully_and_the_monitor_sees_the_change() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;
        svc.poll_pr_monitors().await;
        svc.poll_pr_monitors().await;

        forge.edit(|s| s.approvals = vec!["reviewer".into()]);
        let subs_before = sub_fetch_totals(&forge);
        svc.poll_pr_monitors().await;
        for ((method, before), (_, after)) in subs_before.iter().zip(sub_fetch_totals(&forge)) {
            assert_eq!(
                after - before,
                1,
                "{method}: re-fetched after the fingerprint moved"
            );
        }
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            row.pending_changes
                .iter()
                .any(|l| l.to_lowercase().contains("approv")),
            "approval reported: {:?}",
            row.pending_changes
        );
    }

    /// Check-run movement does not bump the PR's `updatedAt`, so a cheap
    /// poll cannot see it; the poll-count bound guarantees a full fetch after
    /// at most [`PR_MONITOR_MAX_CHEAP_POLLS`] reused polls, which picks the
    /// change up.
    #[tokio::test]
    async fn the_poll_count_bound_forces_a_full_fetch_on_a_quiet_pr() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;
        // Registration seeded the cache; age it out so the next sweep is a
        // full fetch that restarts the cheap-poll count from zero.
        svc.backdate_pr_cache(PR_MONITOR_MAX_CHEAP_AGE + Duration::from_secs(1));
        svc.poll_pr_monitors().await;

        forge.edit_quiet(|s| s.checks[0].state = CheckState::Failure);
        let subs_before = sub_fetch_totals(&forge);
        for i in 0..PR_MONITOR_MAX_CHEAP_POLLS {
            svc.poll_pr_monitors().await;
            let row = svc
                .store()
                .get_pr_monitor(&monitor.monitor_id)
                .await
                .unwrap();
            assert!(
                row.pending_changes.is_empty(),
                "cheap poll {i} reuses the cached checklist: {:?}",
                row.pending_changes
            );
        }
        assert_eq!(
            sub_fetch_totals(&forge),
            subs_before,
            "no sub-read during the reused polls"
        );

        svc.poll_pr_monitors().await;
        for ((method, before), (_, after)) in subs_before.iter().zip(sub_fetch_totals(&forge)) {
            assert_eq!(after - before, 1, "{method}: the bound forced a full fetch");
        }
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            row.pending_changes.iter().any(|l| l.contains("build")),
            "the check failure surfaced: {:?}",
            row.pending_changes
        );
    }

    /// The age bound: a cached full fetch older than
    /// [`PR_MONITOR_MAX_CHEAP_AGE`] is not reused even when the fingerprint
    /// is unchanged and the poll count is under its cap.
    #[tokio::test]
    async fn the_age_bound_forces_a_full_fetch_on_a_quiet_pr() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        register(&svc, &ws, &owner).await;
        svc.poll_pr_monitors().await;

        svc.poll_pr_monitors().await;
        let subs_after_cheap = sub_fetch_totals(&forge);
        svc.backdate_pr_cache(PR_MONITOR_MAX_CHEAP_AGE + Duration::from_secs(1));
        svc.poll_pr_monitors().await;
        for ((method, before), (_, after)) in subs_after_cheap.iter().zip(sub_fetch_totals(&forge))
        {
            assert_eq!(
                after - before,
                1,
                "{method}: the age bound forced a full fetch"
            );
        }
    }

    /// A degraded full fetch (a sub-read that failed) is never reused: the
    /// next poll re-issues the sub-reads even though the fingerprint is
    /// unchanged, so a transient degradation cannot persist on a quiet PR.
    #[tokio::test]
    async fn a_degraded_full_fetch_is_not_reused() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        register(&svc, &ws, &owner).await;
        forge.edit(|s| s.fail_list_comments = true);
        svc.poll_pr_monitors().await;

        let before = forge.sub_fetches("list_comments");
        svc.poll_pr_monitors().await;
        assert_eq!(
            forge.sub_fetches("list_comments") - before,
            1,
            "the degraded comment read is retried, not carried forward"
        );
    }

    /// A forge that reports no `updatedAt` never gets a cheap poll: the
    /// remaining fingerprint fields do not move on a comment, so reusing the
    /// sub-reads would hide it. Every poll re-issues the sub-reads and a
    /// quiet comment bump surfaces on the very next one (regression:
    /// intent-hq/intentd#1923 merge-queue ejection — the WSS e2e forge
    /// serves an empty `updated_at`).
    #[tokio::test]
    async fn a_forge_without_updated_at_never_gets_a_cheap_poll() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        forge.edit(|s| s.updated_at = Some(String::new()));
        let monitor = register(&svc, &ws, &owner).await;
        svc.poll_pr_monitors().await;

        let subs_before = sub_fetch_totals(&forge);
        svc.poll_pr_monitors().await;
        for ((method, before), (_, after)) in subs_before.iter().zip(sub_fetch_totals(&forge)) {
            assert_eq!(
                after - before,
                1,
                "{method}: re-fetched although the fingerprint is unchanged"
            );
        }

        forge.edit_quiet(|s| s.conversation_comments = 1);
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(
            row.pending_changes,
            vec!["+1 conversation comment (1 total)".to_string()],
            "the quiet comment surfaced on the next poll"
        );
    }

    /// A checklist sub-read that degraded while the probe still answered —
    /// `list_reviews` (zero approvals) or `get_review_threads` (unknown
    /// resolution) — makes the fetch incomplete: the next poll re-issues
    /// every sub-read even though the fingerprint is unchanged, and once the
    /// read recovers (quietly — no `updatedAt` bump) the poll sees the
    /// signal the degraded checklist lacked.
    #[tokio::test]
    async fn a_fetch_with_a_degraded_review_or_thread_read_is_not_reused() {
        for toggle in [
            (|s: &mut ForgeState, on: bool| s.fail_list_reviews = on) as fn(&mut ForgeState, bool),
            |s: &mut ForgeState, on: bool| s.fail_get_review_threads = on,
        ] {
            let (_db, _root, svc, forge, ws, owner) = setup().await;
            let svc = svc.with_pr_monitor_debounce_seconds(3600);
            forge.edit(|s| {
                s.approvals = vec!["reviewer".into()];
                toggle(s, true);
            });
            let monitor = register(&svc, &ws, &owner).await;
            svc.poll_pr_monitors().await;
            let baseline = svc
                .store()
                .get_pr_monitor(&monitor.monitor_id)
                .await
                .unwrap();
            assert!(baseline.pending_changes.is_empty(), "degraded but quiet");

            forge.edit_quiet(|s| toggle(s, false));
            let subs_before = sub_fetch_totals(&forge);
            svc.poll_pr_monitors().await;
            for ((method, before), (_, after)) in subs_before.iter().zip(sub_fetch_totals(&forge)) {
                assert_eq!(after - before, 1, "{method}: degraded fetch not reused");
            }
            let row = svc
                .store()
                .get_pr_monitor(&monitor.monitor_id)
                .await
                .unwrap();
            let last: PrMonitorSnapshot =
                serde_json::from_str(row.last_snapshot.as_deref().unwrap()).unwrap();
            assert_eq!(
                last.requirements.approvals.have, 1,
                "the recovered review read is reflected"
            );
            assert!(
                last.requirements.threads.unresolved.is_some(),
                "the recovered thread read is reflected"
            );

            // Complete now: the following poll is cheap again.
            let subs_before = sub_fetch_totals(&forge);
            svc.poll_pr_monitors().await;
            assert_eq!(
                sub_fetch_totals(&forge),
                subs_before,
                "complete fetch reused"
            );
        }
    }

    /// An on-demand full fetch (check-now) stores its result in the shared
    /// cache: a check that moved quietly (no `updatedAt` bump) and was
    /// delivered by check-now must not be "reversed" on the next sweep by
    /// an older cached checklist — that sweep reuses check-now's fresh
    /// entry (the fingerprint is unchanged) and issues no sub-read.
    #[tokio::test]
    async fn check_now_stores_the_fresh_fetch_for_the_sweep() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;
        svc.poll_pr_monitors().await;
        assert_eq!(svc.pr_cache_len(), 1, "seeded");

        forge.edit_quiet(|s| s.checks[0].state = CheckState::Failure);
        svc.poll_pr_monitors().await;
        assert!(
            svc.store()
                .get_pr_monitor(&monitor.monitor_id)
                .await
                .unwrap()
                .pending_changes
                .is_empty(),
            "the cheap poll cannot see the quiet check movement"
        );

        assert!(
            svc.pr_monitor_check_and_flush(&ws, &monitor.monitor_id)
                .await
                .unwrap(),
            "check-now fetches fully and delivers the failure"
        );
        assert!(owner_messages(&svc, &owner).await.contains("build"));
        assert_eq!(svc.pr_cache_len(), 1, "check-now's fetch is the entry");

        let subs_before = sub_fetch_totals(&forge);
        svc.poll_pr_monitors().await;
        assert_eq!(
            sub_fetch_totals(&forge),
            subs_before,
            "the sweep reuses check-now's fresh fetch"
        );
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            row.pending_changes.is_empty(),
            "no false reversal from a stale cache: {:?}",
            row.pending_changes
        );
        assert_eq!(svc.pr_cache_len(), 1);
    }

    /// Re-registration (the same agent re-arming its monitor) is an
    /// on-demand full fetch too, and stores its result the same way.
    #[tokio::test]
    async fn re_registration_stores_the_fresh_fetch_for_the_sweep() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        register(&svc, &ws, &owner).await;
        svc.poll_pr_monitors().await;
        assert_eq!(svc.pr_cache_len(), 1);

        forge.edit_quiet(|s| s.checks[0].state = CheckState::Failure);
        let subs_before = sub_fetch_totals(&forge);
        register(&svc, &ws, &owner).await;
        for ((method, before), (_, after)) in subs_before.iter().zip(sub_fetch_totals(&forge)) {
            assert_eq!(after - before, 1, "{method}: re-registration fetches fully");
        }
        assert_eq!(
            svc.pr_cache_len(),
            1,
            "re-registration's fetch is the entry"
        );
        let subs_before = sub_fetch_totals(&forge);
        svc.poll_pr_monitors().await;
        assert_eq!(
            sub_fetch_totals(&forge),
            subs_before,
            "the sweep reuses re-registration's fresh fetch"
        );
    }

    /// The generation guard: a sweep read that was in flight when an
    /// on-demand read stored a newer entry must not overwrite that entry
    /// with its own (potentially older) result.
    #[tokio::test]
    async fn an_in_flight_sweep_read_does_not_overwrite_a_newer_on_demand_entry() {
        let forge = StubForge::new();
        let cache: PrCache = Arc::default();
        let repo = RepoRef::new("o", "r");
        let key = pr_key_for(&repo, 42);
        let (mut pr, mut snapshot) = fetch_pr_full(&forge, &repo, 42).await.expect("fetch");
        // The on-demand read saw a NEWER PR record than the sweep's read,
        // so the sweep cannot reuse it and fetches fully.
        pr.updated_at = format!("{}-later", pr.updated_at);
        snapshot.conversation_count = Some(99);
        let key_for_hook = key.clone();
        let cache_for_hook = cache.clone();
        // The on-demand read "completes" while the sweep's `get_pr` runs.
        forge.set_on_get_pr(Some(Box::new(move |_| {
            store_on_demand(
                &cache_for_hook,
                key_for_hook.clone(),
                pr.clone(),
                snapshot.clone(),
                &HashSet::new(),
                None,
                Instant::now(),
            );
        })));
        let polled = read_pr_via(&forge, &repo, 42, &cache, PrReadPolicy::Poll, &NONE)
            .await
            .expect("poll");
        assert_ne!(polled.snapshot.conversation_count, Some(99));
        let guard = cache.lock().unwrap();
        let slot = guard
            .get(&CacheKey::Legacy(key))
            .and_then(CacheSlot::legacy)
            .expect("slot");
        assert_eq!(slot.generation, 1);
        assert_eq!(
            slot.entry
                .as_ref()
                .expect("entry")
                .snapshot
                .conversation_count,
            Some(99),
            "the on-demand entry survives the sweep read"
        );
    }

    // -----------------------------------------------------------------------
    // Forge requests per fetch — the folded observation vs the per-signal
    // reads (the table on `fetch_shared_snapshot`).
    // -----------------------------------------------------------------------

    /// Every forge read one full fetch can issue, in the order the fetch
    /// path tries them.
    const ALL_FORGE_READS: [&str; 10] = [
        "pr_observation",
        "branch_rules",
        "get_pr",
        "merge_requirements",
        "list_reviews",
        "review_decision",
        "check_runs",
        "get_review_threads",
        "list_review_comments",
        "list_comments",
    ];

    /// The reads issued so far, as `method → count`, omitting the zero rows
    /// so an assertion spells out exactly the reads a path costs.
    fn forge_reads(forge: &StubForge) -> Vec<(&'static str, usize)> {
        ALL_FORGE_READS
            .iter()
            .map(|m| {
                let n = if *m == "get_pr" {
                    forge.fetches()
                } else {
                    forge.sub_fetches(m)
                };
                (*m, n)
            })
            .filter(|(_, n)| *n > 0)
            .collect()
    }

    /// A review thread with `comments` placeholder comments.
    fn thread(id: &str, is_resolved: bool, comments: usize) -> ReviewThread {
        ReviewThread {
            id: id.into(),
            is_resolved,
            comments: (0..comments)
                .map(|i| ReviewThreadComment {
                    id: format!("{id}-c{i}"),
                    body: "nit".into(),
                    author: "reviewer".into(),
                    path: "src/lib.rs".into(),
                    line: Some(1),
                    created_at: "2026-01-01T00:00:00Z".into(),
                })
                .collect(),
        }
    }

    /// A PR with every kind of signal populated, so the two paths have
    /// something to disagree on.
    fn busy_pr(s: &mut ForgeState) {
        s.approvals = vec!["reviewer".into()];
        s.conversation_comments = 3;
        s.threads = vec![
            thread("t1", false, 2),
            thread("t2", true, 1),
            thread("t3", false, 1),
        ];
        s.checks.push(RollupCheck {
            name: "lint".into(),
            kind: RollupCheckKind::CheckRun,
            state: CheckState::Failure,
            is_required: false,
            url: None,
            started_at: None,
        });
        s.merge_queue_removal = Some(intent_sourcecontrol::MergeQueueRemoval {
            at: "2026-08-26T22:26:36Z".into(),
            reason: Some("failed_checks".into()),
        });
    }

    /// A host without a folded read (the per-signal path): the baseline the
    /// folded read is measured against. Six reads on the happy path — and
    /// the probe's `None` review decision costs a seventh-read-worthy
    /// standalone `review_decision` — eight on the REST fallback.
    #[tokio::test]
    async fn per_signal_fetch_costs_six_reads_and_the_rest_fallback_eight() {
        let repo = RepoRef::new("o", "r");
        let forge = StubForge::new();
        forge.edit(busy_pr);
        forge.edit(|s| s.approvals.clear());
        fetch_shared_snapshot(&forge, &repo, 42)
            .await
            .expect("fetch");
        assert_eq!(
            forge_reads(&forge),
            vec![
                ("get_pr", 1),
                ("merge_requirements", 1),
                ("list_reviews", 1),
                ("review_decision", 1),
                ("get_review_threads", 1),
                ("list_comments", 1),
            ]
        );

        let forge = StubForge::new();
        forge.edit(|s| {
            s.fail_merge_requirements = true;
            s.fail_get_review_threads = true;
        });
        fetch_shared_snapshot(&forge, &repo, 42)
            .await
            .expect("fetch");
        assert_eq!(
            forge_reads(&forge),
            vec![
                ("get_pr", 1),
                ("merge_requirements", 1),
                ("list_reviews", 1),
                ("review_decision", 1),
                ("check_runs", 1),
                ("get_review_threads", 1),
                ("list_review_comments", 1),
                ("list_comments", 1),
            ]
        );
    }

    /// A host with a folded read: one full fetch is the observation plus
    /// the branch rules — two reads — and yields the SAME snapshot, byte for
    /// byte, as the per-signal path composes for the same forge state.
    #[tokio::test]
    async fn a_folded_fetch_costs_two_reads_and_matches_the_per_signal_snapshot() {
        let repo = RepoRef::new("o", "r");
        let per_signal = StubForge::new();
        per_signal.edit(busy_pr);
        let expected = fetch_shared_snapshot(&per_signal, &repo, 42)
            .await
            .expect("per-signal fetch");

        let folded = StubForge::new();
        folded.edit(busy_pr);
        // Turning on the folded host capability is not a PR change: keep the
        // PR record's `updatedAt` equal to the per-signal forge's.
        folded.edit_quiet(|s| s.folded = Some(FoldedRead::default()));
        let snapshot = fetch_shared_snapshot(&folded, &repo, 42)
            .await
            .expect("folded fetch");
        assert_eq!(
            forge_reads(&folded),
            vec![("pr_observation", 1), ("branch_rules", 1)]
        );
        assert_eq!(
            serde_json::to_string(&snapshot.materialize(None)).unwrap(),
            serde_json::to_string(&expected.materialize(None)).unwrap(),
            "the folded snapshot is byte-identical to the per-signal one"
        );
        assert!(snapshot.requirements_complete);
        assert!(snapshot.ejection_known);
        assert_eq!(snapshot.conversation_count, Some(3));
        assert_eq!(snapshot.review_comment_count, 4);
        assert_eq!(snapshot.requirements.threads.unresolved, Some(2));
    }

    /// The sweep's cached path on a folded host: the observation IS the
    /// change detector, so a fingerprint-unchanged poll costs exactly one
    /// read (as the per-signal `get_pr` did) and a moved fingerprint costs
    /// the observation plus the branch rules.
    #[tokio::test]
    async fn a_folded_cheap_poll_costs_one_read_and_a_full_refetch_two() {
        let repo = RepoRef::new("o", "r");
        let forge = StubForge::new();
        forge.edit(busy_pr);
        forge.edit(|s| s.folded = Some(FoldedRead::default()));
        let cache: PrCache = Arc::default();
        for expected in [
            vec![("pr_observation", 1), ("branch_rules", 1)],
            vec![("pr_observation", 2), ("branch_rules", 1)],
            vec![("pr_observation", 3), ("branch_rules", 1)],
        ] {
            read_pr_via(&forge, &repo, 42, &cache, PrReadPolicy::Poll, &NONE)
                .await
                .expect("fetch");
            assert_eq!(forge_reads(&forge), expected);
        }
        forge.edit(|s| s.conversation_comments += 1);
        let entry = read_pr_via(&forge, &repo, 42, &cache, PrReadPolicy::Poll, &NONE)
            .await
            .expect("fetch");
        assert_eq!(
            forge_reads(&forge),
            vec![("pr_observation", 4), ("branch_rules", 2)]
        );
        assert_eq!(entry.snapshot.conversation_count, Some(4));
    }

    // -----------------------------------------------------------------------
    // The shared PR cache's on-demand policy (`Serve`) and retention.
    // -----------------------------------------------------------------------

    /// A `Serve` read within `max_age` of the cached entry issues no forge
    /// request at all; a miss (cold cache) or an expired entry costs one
    /// full fetch, which is stored for the next read.
    #[tokio::test]
    async fn serve_hits_issue_no_forge_read_and_misses_fetch_fully_once() {
        let repo = RepoRef::new("o", "r");
        let forge = StubForge::new();
        forge.edit(busy_pr);
        forge.edit(|s| s.folded = Some(FoldedRead::default()));
        let cache: PrCache = Arc::default();
        let serve = PrReadPolicy::Serve {
            max_age: Duration::from_secs(60),
        };

        let first = read_pr_via(&forge, &repo, 42, &cache, serve, &NONE)
            .await
            .expect("cold read");
        assert_eq!(
            forge_reads(&forge),
            vec![("pr_observation", 1), ("branch_rules", 1)],
            "a miss costs one folded full fetch"
        );
        assert_eq!(pr_cache_len(&cache), 1, "stored");
        assert_eq!(first.pr.number, 42);

        forge.edit(|s| s.conversation_comments += 1);
        let second = read_pr_via(&forge, &repo, 42, &cache, serve, &NONE)
            .await
            .expect("warm read");
        assert_eq!(
            forge_reads(&forge),
            vec![("pr_observation", 1), ("branch_rules", 1)],
            "a hit issues no forge read"
        );
        assert_eq!(
            second.snapshot.conversation_count, first.snapshot.conversation_count,
            "served as cached, forge movement unseen"
        );

        backdate_pr_cache(&cache, Duration::from_secs(61));
        let third = read_pr_via(&forge, &repo, 42, &cache, serve, &NONE)
            .await
            .expect("expired read");
        assert_eq!(
            forge_reads(&forge),
            vec![("pr_observation", 2), ("branch_rules", 2)],
            "an expired entry is fetched fully again"
        );
        assert_eq!(third.snapshot.conversation_count, Some(4));
    }

    /// A `Serve` fetch seeds the cache for the sweep: a `Poll` that follows
    /// it reuses its sub-reads while the fingerprint is unchanged, exactly
    /// as after a sweep's own full fetch.
    #[tokio::test]
    async fn a_poll_after_a_serve_fetch_reuses_its_sub_reads() {
        let repo = RepoRef::new("o", "r");
        let forge = StubForge::new();
        forge.edit(busy_pr);
        forge.edit(|s| s.folded = Some(FoldedRead::default()));
        let cache: PrCache = Arc::default();
        read_pr_via(&forge, &repo, 42, &cache, PrReadPolicy::REFRESH, &NONE)
            .await
            .expect("on-demand read");
        assert_eq!(
            forge_reads(&forge),
            vec![("pr_observation", 1), ("branch_rules", 1)]
        );
        read_pr_via(&forge, &repo, 42, &cache, PrReadPolicy::Poll, &NONE)
            .await
            .expect("poll");
        assert_eq!(
            forge_reads(&forge),
            vec![("pr_observation", 2), ("branch_rules", 1)],
            "the poll read the record only"
        );
    }

    /// A monitor poll refreshes the entry a later `Serve` returns: the
    /// forge moves, the sweep's full re-fetch stores the new state, and the
    /// on-demand read serves it without a forge request.
    #[tokio::test]
    async fn a_monitor_poll_refreshes_what_serve_returns() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitor_debounce_seconds(3600)
            .with_pr_cache_max_age_seconds(60);
        register(&svc, &ws, &owner).await;
        let repo = RepoRef::new("o", "r");
        let serve = PrReadPolicy::Serve {
            max_age: svc.pr_cache_max_age(),
        };
        let before = svc.read_pr(&repo, 42, serve).await.expect("serve");

        forge.edit(|s| s.conversation_comments += 1);
        svc.poll_pr_monitors().await;
        let get_pr_after_poll = forge.fetches();
        let after = svc.read_pr(&repo, 42, serve).await.expect("serve");
        assert_eq!(
            forge.fetches(),
            get_pr_after_poll,
            "served without a forge read"
        );
        assert_eq!(
            after.snapshot.conversation_count,
            before.snapshot.conversation_count.map(|n| n + 1),
            "the sweep's refresh is what Serve returns"
        );
    }

    /// The registration paths' full fetch (`REFRESH`) is served to a
    /// following `Serve` read: registering a monitor seeds the entry the
    /// on-demand readers use.
    #[tokio::test]
    async fn registration_seeds_the_entry_serve_returns() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        register(&svc, &ws, &owner).await;
        let fetches = forge.fetches();
        let repo = RepoRef::new("o", "r");
        let entry = svc
            .read_pr(
                &repo,
                42,
                PrReadPolicy::Serve {
                    max_age: svc.pr_cache_max_age(),
                },
            )
            .await
            .expect("serve");
        assert_eq!(
            forge.fetches(),
            fetches,
            "served from the registration fetch"
        );
        assert_eq!(entry.pr.number, 42);
    }

    /// `serve_pr`'s flag is the read's exact outcome: a cold read fetches
    /// (`true`), a read within `max_age` is served (`false`), and an entry
    /// aged past the window is fetched again (`true`).
    #[tokio::test]
    async fn serve_pr_reports_fetch_versus_hit_exactly() {
        let (_db, _root, svc, forge, _ws, _owner) = setup().await;
        let svc = svc.with_pr_cache_max_age_seconds(60);
        let repo = RepoRef::new("o", "r");

        let (cold, fetched) = svc.serve_pr(&repo, 42).await.expect("cold");
        assert!(fetched, "a cold read fetches");
        assert_eq!(cold.pr.number, 42);
        assert_eq!(forge.fetches(), 1);

        let (_, fetched) = svc.serve_pr(&repo, 42).await.expect("hit");
        assert!(!fetched, "a read within max_age is a hit");
        assert_eq!(forge.fetches(), 1, "a hit costs no forge request");

        svc.backdate_pr_cache(Duration::from_secs(61));
        let (_, fetched) = svc.serve_pr(&repo, 42).await.expect("aged");
        assert!(fetched, "an entry older than max_age is fetched again");
        assert_eq!(forge.fetches(), 2);
    }

    /// Regression (intent-hq/intentd#2064 review): a concurrent fill landing
    /// between `read_pr_with_fetched`'s preflight miss and the shared path's
    /// authoritative lookup makes that lookup a hit — and the flag says so.
    /// The parked read answers the concurrently stored entry, costs no forge
    /// request of its own, and reports `false`; a flag inferred from the
    /// preflight miss would have reported a fetch that never happened.
    #[tokio::test]
    async fn serve_pr_reports_a_hit_when_a_concurrent_fill_lands_in_the_miss_window() {
        let park = crate::CompletionClassifyPark::new("pr read");
        let (_db, _root, svc, forge, _ws, _owner) = setup().await;
        let svc = svc
            .with_pr_cache_max_age_seconds(60)
            .with_pr_read_park(park.clone());
        let repo = RepoRef::new("o", "r");

        let parked = tokio::spawn({
            let svc = svc.clone();
            let repo = repo.clone();
            async move { svc.serve_pr(&repo, 42).await }
        });
        park.wait_reached().await;
        assert_eq!(forge.fetches(), 0, "parked before its own fetch");

        // The concurrent fill: another reader stores #42 while the first
        // sits parked past its preflight miss.
        forge.edit(|s| s.conversation_comments += 1);
        let filled = read_pr_via(
            &forge,
            &repo,
            42,
            &svc.pr_cache,
            PrReadPolicy::REFRESH,
            &NONE,
        )
        .await
        .expect("concurrent fill");
        assert_eq!(forge.fetches(), 1);
        park.release();

        let (entry, fetched) = parked.await.expect("join").expect("serve_pr");
        assert!(!fetched, "the authoritative lookup hit the concurrent fill");
        assert_eq!(
            forge.fetches(),
            1,
            "the parked read costs no forge request of its own"
        );
        assert_eq!(
            entry.snapshot.conversation_count, filled.snapshot.conversation_count,
            "the parked read answers the concurrently stored entry"
        );
    }

    /// `prCache.maxAgeSeconds` is clamped into [10, 600] at read time; the
    /// production wiring reads the schema default.
    #[tokio::test]
    async fn pr_cache_max_age_is_clamped() {
        let (_db, _root, svc, _forge, _ws, _owner) = setup().await;
        assert_eq!(svc.pr_cache_max_age(), Duration::from_secs(60));
        assert_eq!(
            svc.clone()
                .with_pr_cache_max_age_seconds(0)
                .pr_cache_max_age(),
            Duration::from_secs(10)
        );
        assert_eq!(
            svc.clone()
                .with_pr_cache_max_age_seconds(10_000)
                .pr_cache_max_age(),
            Duration::from_secs(600)
        );
        assert_eq!(
            svc.with_pr_cache_max_age_seconds(120).pr_cache_max_age(),
            Duration::from_secs(120)
        );
    }

    /// Retention: an unmonitored entry expires once its full fetch is
    /// [`PR_CACHE_MAX_IDLE`] old; a monitored one of the same age is kept.
    #[tokio::test]
    async fn unmonitored_entries_expire_and_monitored_ones_are_kept() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        register(&svc, &ws, &owner).await;
        let repo = RepoRef::new("o", "r");
        svc.read_pr(&repo, 7, PrReadPolicy::REFRESH)
            .await
            .expect("unmonitored read");
        assert_eq!(svc.pr_cache_len(), 2);

        svc.poll_pr_monitors().await;
        assert_eq!(svc.pr_cache_len(), 2, "young entries survive the sweep");

        svc.backdate_pr_cache(PR_CACHE_MAX_IDLE + Duration::from_secs(1));
        svc.poll_pr_monitors().await;
        assert_eq!(svc.pr_cache_len(), 1, "o/r#7 expired, o/r#42 is monitored");
        assert!(svc
            .pr_cache
            .lock()
            .unwrap()
            .contains_key(&CacheKey::Legacy(pr_key_for(&repo, 42))));
    }

    /// Retention: [`PR_CACHE_MAX_ENTRIES`] is a hard bound on the
    /// UNMONITORED entries, enforced by the write itself with no sweep in
    /// between — including while the forge rate-limit pause skips the
    /// sweep entirely — evicting the oldest full fetch first. Monitored
    /// entries neither count against the cap nor expire: one older than
    /// [`PR_CACHE_MAX_IDLE`] survives both rules while every unmonitored
    /// entry of that age is dropped by the next write.
    #[tokio::test]
    async fn the_cap_bounds_unmonitored_entries_on_every_write() {
        fn unmonitored_len(svc: &Services, monitored: &PrKey) -> usize {
            svc.pr_cache
                .lock()
                .unwrap()
                .iter()
                .filter(|(key, slot)| {
                    *key != &CacheKey::Legacy(monitored.clone())
                        && slot.legacy().is_some_and(|s| s.entry.is_some())
                })
                .count()
        }
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let repo = RepoRef::new("o", "r");
        let monitored = 5_000_u64;
        let monitored_key = pr_key_for(&repo, monitored.cast_signed());
        svc.pr_monitor_register(&ws, &owner, "o", "r", monitored)
            .await
            .expect("register");
        // No sweep runs from here on: the pause gate is closed by a
        // rate-limited sweep, and the on-demand reads below do not consult it.
        forge.edit(|s| s.rate_limit_get_pr = true);
        svc.poll_pr_monitors().await;
        assert!(svc.sweeps_rate_limited().await, "the sweep is paused");
        forge.edit(|s| s.rate_limit_get_pr = false);
        forge.take_fetched_numbers();

        let oldest = 1_000_u64;
        svc.read_pr(&repo, oldest, PrReadPolicy::REFRESH)
            .await
            .expect("oldest read");
        svc.backdate_pr_cache(Duration::from_secs(30));
        let overflow = 8;
        for written in 1..=PR_CACHE_MAX_ENTRIES + overflow {
            let number = written as u64;
            svc.read_pr(&repo, number, PrReadPolicy::REFRESH)
                .await
                .expect("read");
            assert_eq!(
                unmonitored_len(&svc, &monitored_key),
                (written + 1).min(PR_CACHE_MAX_ENTRIES),
                "bounded after write #{number}"
            );
        }
        {
            let cache = svc.pr_cache.lock().unwrap();
            assert_eq!(cache.len(), PR_CACHE_MAX_ENTRIES + 1, "cap + monitored");
            assert!(
                !cache.contains_key(&CacheKey::Legacy(pr_key_for(&repo, oldest.cast_signed()))),
                "the oldest full fetch went first"
            );
            for number in 1..=overflow as u64 {
                assert!(
                    !cache.contains_key(&CacheKey::Legacy(pr_key_for(&repo, number.cast_signed()))),
                    "#{number} was evicted in fetch order"
                );
            }
            assert!(
                cache.contains_key(&CacheKey::Legacy(monitored_key.clone())),
                "monitored kept"
            );
        }
        assert!(svc.sweeps_rate_limited().await, "no sweep ran meanwhile");

        // Idle expiry on the write path: age everything past the idle
        // window; the next write drops every unmonitored entry but its own
        // and keeps the monitored one, which is just as old.
        svc.backdate_pr_cache(PR_CACHE_MAX_IDLE + Duration::from_secs(1));
        svc.read_pr(&repo, oldest, PrReadPolicy::REFRESH)
            .await
            .expect("another read");
        let cache = svc.pr_cache.lock().unwrap();
        assert_eq!(cache.len(), 2, "the fresh write and the monitored entry");
        assert!(
            cache.contains_key(&CacheKey::Legacy(monitored_key.clone())),
            "monitored survives expiry"
        );
        assert!(cache.contains_key(&CacheKey::Legacy(pr_key_for(&repo, oldest.cast_signed()))));
    }

    /// A PR that outgrew the observation's windows falls back to the paged
    /// reads for THAT piece only, and still composes the per-signal snapshot.
    #[tokio::test]
    async fn an_overflowing_observation_pages_only_the_exhausted_window() {
        let repo = RepoRef::new("o", "r");
        let per_signal = StubForge::new();
        per_signal.edit(busy_pr);
        let expected = fetch_shared_snapshot(&per_signal, &repo, 42)
            .await
            .expect("per-signal fetch");

        let forge = StubForge::new();
        forge.edit(busy_pr);
        forge.edit_quiet(|s| {
            s.folded = Some(FoldedRead {
                overflow_reviews: true,
                ..FoldedRead::default()
            });
        });
        let snapshot = fetch_shared_snapshot(&forge, &repo, 42).await.unwrap();
        assert_eq!(
            forge_reads(&forge),
            vec![
                ("pr_observation", 1),
                ("branch_rules", 1),
                ("list_reviews", 1),
            ]
        );
        assert_eq!(snapshot.materialize(None), expected.materialize(None));

        let forge = StubForge::new();
        forge.edit(busy_pr);
        forge.edit_quiet(|s| {
            s.folded = Some(FoldedRead {
                overflow_threads: true,
                ..FoldedRead::default()
            });
        });
        let snapshot = fetch_shared_snapshot(&forge, &repo, 42).await.unwrap();
        assert_eq!(
            forge_reads(&forge),
            vec![
                ("pr_observation", 1),
                ("branch_rules", 1),
                ("get_review_threads", 1),
            ]
        );
        assert_eq!(snapshot.materialize(None), expected.materialize(None));
    }

    /// A failing folded read (other than quota exhaustion) falls back to
    /// the per-signal reads, so a host whose GraphQL is down but whose REST
    /// answers still gets its snapshot — at the cost of the failed attempt
    /// on top of the fallback's own reads (nine when GraphQL is entirely
    /// down); quota exhaustion on the folded read propagates like a
    /// rate-limited `get_pr` (no further read is issued).
    #[tokio::test]
    async fn a_failing_folded_read_falls_back_and_a_rate_limited_one_propagates() {
        let repo = RepoRef::new("o", "r");
        let forge = StubForge::new();
        forge.edit_quiet(|s| {
            s.folded = Some(FoldedRead {
                fail: true,
                ..FoldedRead::default()
            });
        });
        fetch_shared_snapshot(&forge, &repo, 42)
            .await
            .expect("per-signal fallback");
        assert_eq!(
            forge_reads(&forge)[..2],
            [("pr_observation", 1), ("get_pr", 1)]
        );
        assert_eq!(forge.sub_fetches("merge_requirements"), 1);

        // GraphQL entirely down (folded read, probe and threads all fail):
        // the failed observation attempt precedes the per-signal REST
        // fallback's eight reads, so this host pays nine, not eight.
        let forge = StubForge::new();
        forge.edit_quiet(|s| {
            s.folded = Some(FoldedRead {
                fail: true,
                ..FoldedRead::default()
            });
            s.fail_merge_requirements = true;
            s.fail_get_review_threads = true;
        });
        fetch_shared_snapshot(&forge, &repo, 42)
            .await
            .expect("REST fallback");
        assert_eq!(
            forge_reads(&forge),
            vec![
                ("pr_observation", 1),
                ("get_pr", 1),
                ("merge_requirements", 1),
                ("list_reviews", 1),
                ("review_decision", 1),
                ("check_runs", 1),
                ("get_review_threads", 1),
                ("list_review_comments", 1),
                ("list_comments", 1),
            ]
        );

        let forge = StubForge::new();
        forge.edit(|s| {
            s.folded = Some(FoldedRead {
                rate_limited: true,
                ..FoldedRead::default()
            });
        });
        let err = fetch_shared_snapshot(&forge, &repo, 42)
            .await
            .expect_err("quota exhaustion propagates");
        assert!(matches!(err, Error::RateLimited(_)), "{err:?}");
        assert_eq!(forge_reads(&forge), vec![("pr_observation", 1)]);
    }

    /// Count parity past the per-signal ceilings: a PR with more than 100
    /// conversation comments and more than 100 replies in one thread reports
    /// the SAME (saturated) counts from the folded read and the per-signal
    /// fallback, so a transient folded failure on an unchanged PR — folded →
    /// fallback → folded — composes identical snapshots and the monitor
    /// records no comment change.
    #[tokio::test]
    async fn an_unchanged_pr_past_the_count_ceilings_survives_a_folded_fallback_round_trip() {
        let repo = RepoRef::new("o", "r");
        let forge = StubForge::new();
        forge.edit(busy_pr);
        forge.edit(|s| {
            s.conversation_comments = 2426;
            s.threads = vec![thread("t1", false, 250), thread("t2", true, 1)];
            s.folded = Some(FoldedRead::default());
        });
        let folded = fetch_shared_snapshot(&forge, &repo, 42).await.unwrap();
        forge.edit_quiet(|s| s.folded.as_mut().unwrap().fail = true);
        let fallback = fetch_shared_snapshot(&forge, &repo, 42).await.unwrap();
        forge.edit_quiet(|s| s.folded.as_mut().unwrap().fail = false);
        let folded_again = fetch_shared_snapshot(&forge, &repo, 42).await.unwrap();
        assert_eq!(forge.sub_fetches("pr_observation"), 3);
        assert_eq!(forge.sub_fetches("list_comments"), 1);
        assert_eq!(folded.conversation_count, Some(100), "saturated, not 2426");
        assert_eq!(folded.review_comment_count, 101, "100 + 1, not 251");
        assert_eq!(fallback.materialize(None), folded.materialize(None));
        assert_eq!(folded_again.materialize(None), folded.materialize(None));

        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        forge.edit(|s| {
            s.conversation_comments = 2426;
            s.threads = vec![thread("t1", false, 250), thread("t2", true, 1)];
            s.folded = Some(FoldedRead::default());
        });
        let monitor = register(&svc, &ws, &owner).await;
        svc.poll_pr_monitors().await;
        forge.edit(|s| s.folded.as_mut().unwrap().fail = true);
        svc.poll_pr_monitors().await;
        forge.edit(|s| s.folded.as_mut().unwrap().fail = false);
        svc.poll_pr_monitors().await;
        assert!(
            !svc.pr_monitor_flush(&ws, &monitor.monitor_id)
                .await
                .unwrap(),
            "no comment delta pending after the round trip"
        );
        assert!(!owner_messages(&svc, &owner).await.contains("PR monitor"));
    }

    /// Cache hygiene: an entry outlives its monitor — a cancelled monitor's
    /// PR stays served to on-demand readers — until its full fetch is
    /// [`PR_CACHE_MAX_IDLE`] old, when the next sweep evicts it; a PR still
    /// under a monitor is kept at any age.
    #[tokio::test]
    async fn a_cancelled_monitors_entry_expires_after_the_idle_window() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;
        let other = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 7)
            .await
            .expect("other pr")
            .0;
        svc.poll_pr_monitors().await;
        assert_eq!(svc.pr_cache_len(), 2);

        svc.pr_monitor_cancel(&ws, &other.monitor_id, Some(&owner))
            .await
            .expect("cancel");
        svc.poll_pr_monitors().await;
        assert_eq!(svc.pr_cache_len(), 2, "o/r#7 outlives its monitor");

        svc.backdate_pr_cache(PR_CACHE_MAX_IDLE + Duration::from_secs(1));
        svc.poll_pr_monitors().await;
        assert_eq!(svc.pr_cache_len(), 1, "o/r#7 expired; o/r#42 monitored");

        svc.pr_monitor_cancel(&ws, &monitor.monitor_id, Some(&owner))
            .await
            .expect("cancel");
        svc.backdate_pr_cache(PR_CACHE_MAX_IDLE + Duration::from_secs(1));
        svc.poll_pr_monitors().await;
        assert_eq!(svc.pr_cache_len(), 0, "no active monitors, all idle");
        let _ = &forge;
    }

    #[tokio::test]
    async fn sweep_dedupes_failed_fetches_and_records_the_error_on_every_sibling() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let first = register(&svc, &ws, &owner).await;
        let (ws2, sibling) = sibling_workspace(&svc, "agent-sibling").await;
        let second = svc
            .pr_monitor_register(&ws2, &sibling, "o", "r", 42)
            .await
            .expect("sibling register")
            .0;

        forge.edit(|s| s.fail_get_pr = true);
        let before = forge.fetches();
        svc.poll_pr_monitors().await;
        assert_eq!(
            forge.fetches() - before,
            1,
            "an unreachable PR costs ONE fetch attempt per sweep, not one per monitor"
        );
        for id in [&first.monitor_id, &second.monitor_id] {
            let row = svc.store().get_pr_monitor(id).await.unwrap();
            assert_eq!(row.state, PrMonitorState::Active);
            assert!(row.last_error.is_some(), "error recorded on {}", id.0);
        }
    }

    /// Regression for intent-hq/monorepo#1988: a forge fetch that pends
    /// forever (a TCP connection gone dark) must not wedge the sweep. The
    /// per-fetch timeout maps the hang to an error — `lastError` set,
    /// `lastPolledAt` stamped, baseline untouched, monitor still active —
    /// and the sweep proceeds to poll the remaining monitors.
    #[tokio::test]
    async fn a_hung_fetch_times_out_and_the_sweep_still_polls_other_monitors() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_fetch_timeout(Duration::from_millis(50));
        // The hung monitor registers FIRST so the sweep (created_at order)
        // hits the hang before the healthy monitor — forward progress past
        // the hang is exactly what the test proves.
        let hung = register(&svc, &ws, &owner).await;
        let baseline = hung.last_snapshot.clone();
        let healthy = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 43)
            .await
            .expect("register healthy")
            .0;

        forge.edit(|s| s.hang_get_pr = Some(42));
        let before = forge.fetches();
        svc.poll_pr_monitors().await;
        assert_eq!(
            forge.fetches() - before,
            2,
            "the sweep completes: one hung attempt on PR 42, one healthy fetch on PR 43"
        );

        let hung_row = svc.store().get_pr_monitor(&hung.monitor_id).await.unwrap();
        assert_eq!(hung_row.state, PrMonitorState::Active, "the loop survives");
        assert!(
            hung_row
                .last_error
                .as_deref()
                .is_some_and(|e| e.contains("timed out")),
            "timeout recorded as lastError: {:?}",
            hung_row.last_error
        );
        assert!(hung_row.last_polled_at.is_some(), "lastPolledAt stamped");
        assert_eq!(hung_row.last_snapshot, baseline, "baseline untouched");

        let healthy_row = svc
            .store()
            .get_pr_monitor(&healthy.monitor_id)
            .await
            .unwrap();
        assert_eq!(healthy_row.state, PrMonitorState::Active);
        assert!(
            healthy_row.last_error.is_none(),
            "the healthy monitor polled cleanly: {:?}",
            healthy_row.last_error
        );
    }

    /// The property `SharedPrSnapshot` exists for: when the comment read
    /// degrades, each sibling materializes the shared snapshot against ITS
    /// OWN previous count. Siblings register around a comment bump so their
    /// baselines DIVERGE (0 vs 2); an implementation that materialized once
    /// with the first sibling's baseline and reused the result would
    /// fabricate a "comments removed" change on the other.
    #[tokio::test]
    async fn a_degraded_comment_read_keeps_each_siblings_own_baseline() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let first = register(&svc, &ws, &owner).await;
        // Comments move BETWEEN the registrations: first's baseline stays at
        // 0 comments, the sibling's registration fetch stamps 2.
        forge.edit(|s| s.conversation_comments = 2);
        let (ws2, sibling) = sibling_workspace(&svc, "agent-sibling").await;
        let second = svc
            .pr_monitor_register(&ws2, &sibling, "o", "r", 42)
            .await
            .expect("sibling register")
            .0;

        // The shared comment read degrades: each sibling keeps its own
        // previous count, so neither fabricates a comment change (first
        // does NOT see the +2 through the degraded read either).
        forge.edit(|s| s.fail_list_comments = true);
        svc.poll_pr_monitors().await;
        for id in [&first.monitor_id, &second.monitor_id] {
            let row = svc.store().get_pr_monitor(id).await.unwrap();
            assert!(
                !row.pending_changes.iter().any(|c| c.contains("comment")),
                "no fabricated comment change on {}: {:?}",
                id.0,
                row.pending_changes
            );
        }

        // Recovery diffs each monitor against ITS OWN kept count: the first
        // sees the +2 it never observed, the sibling sees nothing.
        forge.edit(|s| s.fail_list_comments = false);
        svc.poll_pr_monitors().await;
        let first_row = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert!(
            first_row
                .pending_changes
                .iter()
                .any(|c| c.contains("+2 conversation comment")),
            "first monitor catches up from its own baseline: {:?}",
            first_row.pending_changes
        );
        let second_row = svc
            .store()
            .get_pr_monitor(&second.monitor_id)
            .await
            .unwrap();
        assert!(
            !second_row
                .pending_changes
                .iter()
                .any(|c| c.contains("comment")),
            "the sibling already had the comments in its baseline: {:?}",
            second_row.pending_changes
        );
    }

    #[tokio::test]
    async fn due_sweep_skips_freshly_polled_monitors_but_never_catch_up_ones() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;

        // Registration just stamped `lastPolledAt`: the loop-driven sweep
        // skips the monitor (no fetch), while the explicit test-driven sweep
        // still polls everything.
        let before = forge.fetches();
        svc.poll_due_pr_monitors().await;
        assert_eq!(forge.fetches(), before, "fresh monitor skipped");
        svc.poll_pr_monitors().await;
        assert_eq!(forge.fetches(), before + 1, "explicit sweep never skips");

        // Backdate `lastPolledAt` beyond the poll interval: due again.
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        let stale = now_iso();
        assert!(svc
            .store()
            .update_pr_monitor_poll(
                &monitor.monitor_id,
                PrMonitorPollUpdate {
                    last_snapshot: row.last_snapshot.as_deref(),
                    baseline_snapshot: row.baseline_snapshot.as_deref(),
                    pending_changes: &row.pending_changes,
                    pending_since: row.pending_since.as_deref(),
                    last_change_at: row.last_change_at.as_deref(),
                    last_polled_at: Some("2020-01-01T00:00:00Z"),
                    last_error: None,
                    updated_at: &stale,
                    expected_updated_at: &row.updated_at,
                },
            )
            .await
            .unwrap());
        let before = forge.fetches();
        svc.poll_due_pr_monitors().await;
        assert_eq!(forge.fetches(), before + 1, "stale monitor polled");

        // A catch-up-marked monitor (boot rehydration) is never skipped,
        // however fresh its `lastPolledAt` — downtime changes must deliver
        // on the first post-restart tick.
        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 1);
        let before = forge.fetches();
        svc.poll_due_pr_monitors().await;
        assert_eq!(forge.fetches(), before + 1, "catch-up monitor polled");
    }

    /// Interval math table: the configured cadence holds until the monitored
    /// PR count would overspend the hourly budget, then stretches linearly;
    /// a higher configured cadence wins over the derived value, a smaller
    /// budget stretches further, and a sub-floor budget clamps to the floor.
    #[test]
    fn effective_interval_scales_with_distinct_prs_and_budget() {
        for (prs, expected) in [(0, 30), (1, 30), (4, 30), (5, 36), (10, 72), (20, 144)] {
            assert_eq!(
                effective_pr_monitor_interval_secs(prs, 30, 1500),
                expected,
                "{prs} PRs at 30s / 1500 per hour"
            );
        }
        // A configured cadence above the derived value is the floor.
        assert_eq!(effective_pr_monitor_interval_secs(10, 120, 1500), 120);
        // A smaller budget stretches the interval further.
        assert_eq!(effective_pr_monitor_interval_secs(10, 30, 500), 216);
        // A sub-floor budget clamps to the floor (60/h), never divides by 0.
        assert_eq!(
            effective_pr_monitor_interval_secs(10, 30, 0),
            effective_pr_monitor_interval_secs(10, 30, MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET)
        );
        assert_eq!(effective_pr_monitor_interval_secs(10, 30, 0), 1800);
        // A sub-floor cadence clamps to its floor too.
        assert_eq!(
            effective_pr_monitor_interval_secs(1, 0, 1500),
            MIN_PR_MONITOR_POLL_SECONDS
        );

        // The per-tick fetch cap spreads the stretched set across ticks.
        // A fetch spacing within one tick never holds, however fresh the
        // newest poll.
        assert_eq!(pr_monitor_fetches_per_tick(4, 30, 30, Some(0)), 4);
        assert_eq!(pr_monitor_fetches_per_tick(10, 30, 72, Some(0)), 5);
        assert_eq!(pr_monitor_fetches_per_tick(20, 30, 144, Some(0)), 5);
        assert_eq!(pr_monitor_fetches_per_tick(0, 30, 30, None), 1);
        // A spacing beyond one tick (1800s / 1 PR; 25,200s / 14 PRs =
        // 1800s) holds the tick until it has elapsed since the newest poll;
        // nothing ever polled never holds.
        assert_eq!(pr_monitor_fetches_per_tick(1, 30, 1800, None), 1);
        assert_eq!(pr_monitor_fetches_per_tick(1, 30, 1800, Some(1800)), 1);
        assert_eq!(pr_monitor_fetches_per_tick(1, 30, 1800, Some(1799)), 0);
        assert_eq!(pr_monitor_fetches_per_tick(14, 30, 25_200, Some(30)), 0);
        assert_eq!(pr_monitor_fetches_per_tick(14, 30, 25_200, Some(1800)), 1);
        // A spacing of exactly one tick is the tick itself: no hold.
        assert_eq!(pr_monitor_fetches_per_tick(3, 30, 90, Some(0)), 1);
    }

    /// Quota-window math table: a full window plans nothing beyond the
    /// hourly budget (the caller takes the max), a low one stretches the
    /// interval so the projected spend to reset fits the share, the interval
    /// is tick-aligned, a share that cannot pay for one fetch defers until
    /// the window resets (and the plan is monotone non-increasing in the
    /// remaining quota — less quota never polls sooner), and no usable
    /// window (probe failed, host without the signal, reset already passed,
    /// no PRs) plans nothing at all.
    #[test]
    fn quota_cadence_scales_with_remaining_quota_and_defers_below_one_fetch() {
        use QuotaCadence::{DeferUntilReset, Interval};
        let window = |remaining, reset_in_secs| {
            Some(QuotaWindow {
                remaining,
                reset_in_secs,
            })
        };
        // The 2026-09-16 shape: 14 PRs at the 30s floor. A full 5,000
        // window an hour out is plenty — 90s, below the budget's 101s.
        assert_eq!(
            plan_quota_cadence(14, 30, window(4_000, 3_600), 50),
            Some(Interval(90))
        );
        assert_eq!(effective_pr_monitor_interval_secs(14, 30, 1500), 101);
        // 300 left with half an hour to go: 14 × 3 × 1800 / 150 = 504 → the
        // 510s tick.
        assert_eq!(
            plan_quota_cadence(14, 30, window(300, 1_800), 50),
            Some(Interval(510))
        );
        // A larger share stretches less; the floor share stretches most.
        assert_eq!(
            plan_quota_cadence(14, 30, window(300, 1_800), 100),
            Some(Interval(270))
        );
        assert_eq!(
            plan_quota_cadence(14, 30, window(300, 1_800), 1),
            Some(Interval(25_200))
        );
        // Out-of-range shares clamp into the catalog range.
        assert_eq!(
            plan_quota_cadence(14, 30, window(300, 1_800), 0),
            plan_quota_cadence(14, 30, window(300, 1_800), 1)
        );
        assert_eq!(
            plan_quota_cadence(14, 30, window(300, 1_800), 250),
            plan_quota_cadence(14, 30, window(300, 1_800), 100)
        );
        // The share must pay for a whole fetch (3 requests): 6 left at 50%
        // is the last interval regime (3 allowed → 14 × 3 × 1800 / 3);
        // 5, 2, 1 and 0 left all defer to the reset — never an interval
        // shorter than the one more quota planned.
        assert_eq!(
            plan_quota_cadence(14, 30, window(6, 1_800), 50),
            Some(Interval(25_200))
        );
        for remaining in [5, 2, 1, 0] {
            assert_eq!(
                plan_quota_cadence(14, 30, window(remaining, 1_800), 50),
                Some(DeferUntilReset {
                    reset_in_secs: 1_800
                }),
                "remaining {remaining}"
            );
        }
        assert_eq!(
            plan_quota_cadence(14, 30, window(1, 1_000), 50),
            Some(DeferUntilReset {
                reset_in_secs: 1_000
            })
        );
        // Monotone non-increasing in the remaining quota across the whole
        // window (a deferral counts as slower than any interval).
        let slowness = |remaining| match plan_quota_cadence(14, 30, window(remaining, 1_800), 50) {
            Some(Interval(secs)) => secs,
            Some(DeferUntilReset { .. }) => u64::MAX,
            None => unreachable!("a window and PRs always plan"),
        };
        let mut previous = slowness(0);
        for remaining in 1..=5_000 {
            let current = slowness(remaining);
            assert!(
                current <= previous,
                "remaining {remaining} plans {current}s after {} planned {previous}s",
                remaining - 1
            );
            previous = current;
        }
        // Tick alignment follows the configured cadence (floor-clamped).
        assert_eq!(
            plan_quota_cadence(14, 100, window(300, 1_800), 50),
            Some(Interval(600))
        );
        assert_eq!(
            plan_quota_cadence(1, 0, window(3, 15), 100),
            Some(Interval(MIN_PR_MONITOR_POLL_SECONDS * 2))
        );
        // No window, or no PRs: nothing planned.
        assert_eq!(plan_quota_cadence(14, 30, None, 50), None);
        assert_eq!(plan_quota_cadence(0, 30, window(300, 1_800), 50), None);

        // The window reduces the probe: both signals required, a reset in
        // the past is unusable, a nonsense reset clamps to the pause cap.
        let status = |remaining, reset_at| RateLimitStatus {
            remaining,
            reset_at,
            limit: Some(5_000),
        };
        assert_eq!(
            QuotaWindow::from_status(&status(Some(300), Some(1_000 + 1_800)), 1_000),
            window(300, 1_800)
        );
        assert_eq!(
            QuotaWindow::from_status(&status(None, Some(2_800)), 1_000),
            None
        );
        assert_eq!(
            QuotaWindow::from_status(&status(Some(300), None), 1_000),
            None
        );
        assert_eq!(
            QuotaWindow::from_status(&status(Some(300), Some(1_000)), 1_000),
            None
        );
        assert_eq!(
            QuotaWindow::from_status(&status(Some(300), Some(999)), 1_000),
            None
        );
        assert_eq!(
            QuotaWindow::from_status(&status(Some(300), Some(u64::MAX)), 1_000),
            window(300, RATE_LIMIT_MAX_PAUSE.as_secs())
        );
    }

    /// Backdate a monitor's `lastPolledAt` so the due-sweep sees it as stale.
    async fn backdate(svc: &Services, id: &PrMonitorId, last_polled_at: &str) {
        let row = svc.store().get_pr_monitor(id).await.unwrap();
        assert!(svc
            .store()
            .update_pr_monitor_poll(
                id,
                PrMonitorPollUpdate {
                    last_snapshot: row.last_snapshot.as_deref(),
                    baseline_snapshot: row.baseline_snapshot.as_deref(),
                    pending_changes: &row.pending_changes,
                    pending_since: row.pending_since.as_deref(),
                    last_change_at: row.last_change_at.as_deref(),
                    last_polled_at: Some(last_polled_at),
                    last_error: None,
                    updated_at: &now_iso(),
                    expected_updated_at: &row.updated_at,
                },
            )
            .await
            .unwrap());
    }

    /// Rewrite every active monitor's `lastPolledAt` through `restamp`,
    /// preserving the rest of its poll state (a missing stamp stays missing).
    async fn restamp_all(
        svc: &Services,
        restamp: impl Fn(time::OffsetDateTime) -> time::OffsetDateTime,
    ) {
        for row in svc.store().load_active_pr_monitors().await.unwrap() {
            let Some(at) = row.last_polled_at.as_deref().and_then(parse_iso) else {
                continue;
            };
            let restamped = restamp(at)
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap();
            assert!(svc
                .store()
                .update_pr_monitor_poll(
                    &row.monitor_id,
                    PrMonitorPollUpdate {
                        last_snapshot: row.last_snapshot.as_deref(),
                        baseline_snapshot: row.baseline_snapshot.as_deref(),
                        pending_changes: &row.pending_changes,
                        pending_since: row.pending_since.as_deref(),
                        last_change_at: row.last_change_at.as_deref(),
                        last_polled_at: Some(&restamped),
                        last_error: row.last_error.as_deref(),
                        updated_at: &now_iso(),
                        expected_updated_at: &row.updated_at,
                    },
                )
                .await
                .unwrap());
        }
    }

    /// Simulate `secs` of wall-clock passing for the due-sweep: shift every
    /// active monitor's `lastPolledAt` back by that much. The shift is
    /// relative to the stored stamp, so real time elapsed since that stamp
    /// adds to it: use [`polled_ago_all`] when a test needs a monitor to stay
    /// FRESH against a threshold.
    async fn age_all(svc: &Services, secs: i64) {
        restamp_all(svc, |at| at - time::Duration::seconds(secs)).await;
    }

    /// Stamp every active monitor's `lastPolledAt` exactly `secs` before
    /// now. Unlike [`age_all`], the result does not depend on how much real
    /// time passed since registration, so a test asserting "fresh" vs
    /// "stale" against a minimum age keeps a wide margin on both sides of
    /// the threshold on a loaded runner.
    async fn polled_ago_all(svc: &Services, secs: i64) {
        let at = time::OffsetDateTime::now_utc() - time::Duration::seconds(secs);
        restamp_all(svc, |_| at).await;
    }

    #[tokio::test]
    async fn idle_due_selection_has_exact_boundaries_and_quota_precedence() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let mut monitor = register(&svc, &ws, &owner).await;
        let now = time::OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let ago = |seconds| intent_core::iso_from_unix_secs(now.unix_timestamp() - seconds);
        for (idle, interval) in [
            (899, 60),
            (900, 120),
            (3599, 120),
            (3600, 300),
            (21599, 300),
            (21600, 600),
            (86399, 600),
            (86400, 900),
        ] {
            sqlx::query("UPDATE workspace SET last_content_activity = ? WHERE id = ?")
                .bind(ago(idle))
                .bind(&ws.0)
                .execute(svc.store().write_pool())
                .await
                .unwrap();
            monitor.last_polled_at = Some(ago(interval - 1));
            assert!(
                svc.select_due_pr_monitors(vec![monitor.clone()], None, now)
                    .await
                    .is_empty(),
                "idle={idle}, before due"
            );
            monitor.last_polled_at = Some(ago(interval));
            assert_eq!(
                svc.select_due_pr_monitors(vec![monitor.clone()], None, now)
                    .await
                    .len(),
                1,
                "idle={idle}, exactly due"
            );
        }
        // The 15-minute idle cap never shortens a longer quota or user floor.
        let quota = Some(QuotaWindow {
            remaining: 6,
            reset_in_secs: 1800,
        });
        assert!(svc
            .select_due_pr_monitors(vec![monitor.clone()], quota, now)
            .await
            .is_empty());
        let slower = svc.clone().with_pr_monitor_poll_seconds(1800);
        assert!(slower
            .select_due_pr_monitors(vec![monitor.clone()], None, now)
            .await
            .is_empty());
        monitor.last_polled_at = Some(ago(1800));
        assert_eq!(
            svc.select_due_pr_monitors(vec![monitor.clone()], quota, now)
                .await
                .len(),
            1
        );
        assert_eq!(
            slower
                .select_due_pr_monitors(vec![monitor.clone()], None, now)
                .await
                .len(),
            1
        );
        // Missing stamps and restart catch-up cannot spend a zero quota share.
        monitor.last_polled_at = None;
        svc.pr_monitor_catch_up
            .lock()
            .unwrap()
            .insert(monitor.monitor_id.clone(), now);
        assert!(svc
            .select_due_pr_monitors(
                vec![monitor.clone()],
                Some(QuotaWindow {
                    remaining: 0,
                    reset_in_secs: 1800
                }),
                now
            )
            .await
            .is_empty());
        assert_eq!(
            svc.select_due_pr_monitors(vec![monitor], None, now)
                .await
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn idle_workspace_does_not_poll_at_active_cadence() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        sqlx::query("UPDATE workspace SET created_at = '2020-01-01T00:00:00Z', last_content_activity = '2020-01-01T00:00:00Z' WHERE id = ?")
            .bind(&ws.0)
            .execute(svc.store().write_pool()).await.unwrap();
        age_all(&svc, 120).await;
        forge.take_fetched_numbers();
        let before = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        svc.poll_due_pr_monitors().await;
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "a day-idle workspace waits fifteen minutes"
        );
        assert_eq!(
            svc.store()
                .get_pr_monitor(&monitor.monitor_id)
                .await
                .unwrap()
                .last_polled_at,
            before.last_polled_at
        );
    }

    /// A workspace whose own PRs all merged is not settled while it monitors
    /// an open PR: the monitor keeps the plain idle tier (5 min after an idle
    /// hour), not the 15-minute settled floor that delayed a reviewer reply.
    #[tokio::test]
    async fn active_monitor_keeps_a_merged_workspace_off_the_settled_tier() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let mut monitor = register(&svc, &ws, &owner).await;
        let now = time::OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let ago = |seconds| intent_core::iso_from_unix_secs(now.unix_timestamp() - seconds);
        sqlx::query(
            "UPDATE workspace SET last_content_activity = ?, pr_status = 'Merged', \
             pr_url = 'https://github.com/o/r/pull/7' WHERE id = ?",
        )
        .bind(ago(3700))
        .bind(&ws.0)
        .execute(svc.store().write_pool())
        .await
        .unwrap();
        monitor.last_polled_at = Some(ago(300));
        assert_eq!(
            svc.select_due_pr_monitors(vec![monitor.clone()], None, now)
                .await
                .len(),
            1
        );
        svc.store()
            .update_pr_monitor_state(&monitor.monitor_id, PrMonitorState::Cancelled, &now_iso())
            .await
            .unwrap();
        assert!(svc
            .store()
            .workspaces_with_settled_pull_requests(std::slice::from_ref(&ws))
            .await
            .unwrap()
            .contains(&ws));
    }

    /// An `agent:idle` nudge polls the workspace's monitors whose last poll
    /// is at least 60 s old even when the idle tier would wait, skips
    /// fresher ones, other workspaces' PRs, and a rate-limit pause.
    #[tokio::test]
    async fn idle_nudge_polls_only_stale_monitors_in_the_workspace() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_poll_seconds(60);
        let monitor = register(&svc, &ws, &owner).await;
        let other_ws = WorkspaceId::new();
        svc.store()
            .insert_workspace(&workspace(&other_ws))
            .await
            .unwrap();
        svc.store()
            .insert_agent_session(&agent(&other_ws, "agent-other"))
            .await
            .unwrap();
        let (other, _) = svc
            .pr_monitor_register(&other_ws, &AgentId::from("agent-other"), "o", "r", 7)
            .await
            .expect("register");
        make_workspace_idle(&svc, &ws).await;
        make_workspace_idle(&svc, &other_ws).await;
        let stamp = |id: PrMonitorId| {
            let svc = svc.clone();
            async move {
                svc.store()
                    .get_pr_monitor(&id)
                    .await
                    .unwrap()
                    .last_polled_at
            }
        };

        // Absolute stamps, well clear of the 60 s minimum age on both sides:
        // a stamp relative to registration (e.g. "59 s older") turns stale
        // after one real second of setup on a loaded runner.
        polled_ago_all(&svc, 30).await;
        forge.take_fetched_numbers();
        let fresh = stamp(monitor.monitor_id.clone()).await;
        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert!(forge.take_fetched_numbers().is_empty(), "polled < 60 s ago");
        assert_eq!(stamp(monitor.monitor_id.clone()).await, fresh);

        polled_ago_all(&svc, 120).await;
        svc.pause_forge_budget_for(std::time::Duration::from_secs(3600), false)
            .await;
        let paused = stamp(monitor.monitor_id.clone()).await;
        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert!(forge.take_fetched_numbers().is_empty(), "rate-limit pause");
        assert_eq!(stamp(monitor.monitor_id.clone()).await, paused);
        svc.expire_forge_pause().await;

        let other_before = stamp(other.monitor_id.clone()).await;
        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert_eq!(forge.take_fetched_numbers(), vec![42], "one stale poll");
        assert_ne!(stamp(monitor.monitor_id.clone()).await, paused);
        assert_eq!(
            stamp(other.monitor_id.clone()).await,
            other_before,
            "another workspace's PR is untouched"
        );
        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert!(forge.take_fetched_numbers().is_empty(), "just polled");
    }

    /// The nudge replaces only the idle tier: the hourly-budget cadence, the
    /// quota-stretched cadence, and the per-tick fetch cap still bound it.
    #[tokio::test]
    async fn idle_nudge_honours_budget_quota_cadence_and_fetch_cap() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitor_poll_seconds(60)
            .with_pr_monitor_hourly_request_budget(100)
            .with_pr_monitor_quota_share_percent(50);
        let mut ids = Vec::new();
        for pr in 1_u64..=3 {
            let (m, _) = svc
                .pr_monitor_register(&ws, &owner, "o", "r", pr)
                .await
                .expect("register");
            ids.push(m.monitor_id);
        }
        make_workspace_idle(&svc, &ws).await;
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let stale = |secs: u64| {
            let svc = svc.clone();
            let ids = ids.clone();
            async move {
                let at = intent_core::iso_from_unix_secs((now_unix - secs).cast_signed());
                for id in &ids {
                    backdate(&svc, id, &at).await;
                }
            }
        };
        forge.take_fetched_numbers();

        // Budget only (no quota signal): 3 PRs × 3 requests × 3600 / 100 =
        // 324 s per PR. Two minutes stale is past the 60 s floor but not due.
        stale(120).await;
        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert!(forge.take_fetched_numbers().is_empty(), "budget cadence");
        // Past the budget cadence the fetch cap allows one PR per nudge.
        stale(400).await;
        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert_eq!(forge.take_fetched_numbers().len(), 1, "fetch cap");

        // Low quota: 20 requests left for an hour at a 50 % share pays for
        // 3 × 3 × 3600 / 10 = 3240 s per PR; ten-minute-stale PRs wait.
        forge.edit(|s| {
            s.rate_limit_remaining = Some(20);
            s.rate_limit_limit = Some(5_000);
            s.rate_limit_reset_at = Some(now_unix + 3600);
        });
        stale(600).await;
        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert!(forge.take_fetched_numbers().is_empty(), "quota cadence");
        stale(2 * 86_400).await;
        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert_eq!(
            forge.take_fetched_numbers().len(),
            1,
            "a stretched cadence still caps the nudge at one fetch"
        );
        // A share that cannot pay for one fetch defers everything.
        forge.edit(|s| s.rate_limit_remaining = Some(2));
        stale(2 * 86_400).await;
        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert!(forge.take_fetched_numbers().is_empty(), "quota deferral");
    }

    /// The 60 s floor holds per monitor: a fresh monitor's catch-up marker
    /// does not win the nudge a fetch, and its `lastPolledAt` is kept.
    #[tokio::test]
    async fn idle_nudge_ignores_fresh_catch_up_monitors() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_poll_seconds(60);
        let stale_monitor = register(&svc, &ws, &owner).await;
        let (caught_up, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 7)
            .await
            .expect("register");
        make_workspace_idle(&svc, &ws).await;
        let now_unix = time::OffsetDateTime::now_utc().unix_timestamp();
        let stale = intent_core::iso_from_unix_secs(now_unix - 120);
        let fresh = intent_core::iso_from_unix_secs(now_unix - 10);
        backdate(&svc, &stale_monitor.monitor_id, &stale).await;
        backdate(&svc, &caught_up.monitor_id, &fresh).await;
        svc.pr_monitor_catch_up.lock().unwrap().insert(
            caught_up.monitor_id.clone(),
            time::OffsetDateTime::now_utc(),
        );
        forge.take_fetched_numbers();
        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert_eq!(forge.take_fetched_numbers(), vec![42], "only the stale PR");
        let polled = |id: PrMonitorId| {
            let svc = svc.clone();
            async move {
                svc.store()
                    .get_pr_monitor(&id)
                    .await
                    .unwrap()
                    .last_polled_at
            }
        };
        assert_ne!(
            polled(stale_monitor.monitor_id.clone()).await.as_deref(),
            Some(stale.as_str())
        );
        assert_eq!(
            polled(caught_up.monitor_id.clone()).await.as_deref(),
            Some(fresh.as_str()),
            "a fresh catch-up monitor is not nudged"
        );
    }

    /// Two workspaces watching one PR share its freshness: nudging A polls
    /// the PR once and stamps B's stale sibling too, so neither the next due
    /// sweep nor B's own nudge fetches the PR again within the 60 s floor.
    #[tokio::test]
    async fn idle_nudge_shares_pr_freshness_across_workspaces() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_poll_seconds(60);
        let a = register(&svc, &ws, &owner).await;
        let other_ws = WorkspaceId::new();
        svc.store()
            .insert_workspace(&workspace(&other_ws))
            .await
            .unwrap();
        svc.store()
            .insert_agent_session(&agent(&other_ws, "agent-other"))
            .await
            .unwrap();
        let b = register(&svc, &other_ws, &AgentId::from("agent-other")).await;
        make_workspace_idle(&svc, &ws).await;
        let stamp = |id: PrMonitorId| {
            let svc = svc.clone();
            async move {
                svc.store()
                    .get_pr_monitor(&id)
                    .await
                    .unwrap()
                    .last_polled_at
            }
        };
        age_all(&svc, 120).await;
        forge.take_fetched_numbers();
        let b_before = stamp(b.monitor_id.clone()).await;

        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert_eq!(forge.take_fetched_numbers(), vec![42], "one shared fetch");
        assert_ne!(
            stamp(b.monitor_id.clone()).await,
            b_before,
            "the stale sibling shares the fetch"
        );
        assert!(polled_within(
            stamp(a.monitor_id.clone()).await.as_deref(),
            60,
            time::OffsetDateTime::now_utc()
        ));

        svc.poll_due_pr_monitors().await;
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "the due sweep sees the PR as fresh"
        );
        svc.nudge_workspace_pr_monitors(&other_ws, 60).await;
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "B's nudge sees the PR as fresh"
        );
    }

    /// The 60 s floor is per PR: a sibling polled inside it keeps A's nudge
    /// from fetching the PR, and both monitors keep their timestamps.
    #[tokio::test]
    async fn idle_nudge_skips_a_pr_with_a_fresh_sibling() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_poll_seconds(60);
        let a = register(&svc, &ws, &owner).await;
        let other_ws = WorkspaceId::new();
        svc.store()
            .insert_workspace(&workspace(&other_ws))
            .await
            .unwrap();
        svc.store()
            .insert_agent_session(&agent(&other_ws, "agent-other"))
            .await
            .unwrap();
        let b = register(&svc, &other_ws, &AgentId::from("agent-other")).await;
        let now_unix = time::OffsetDateTime::now_utc().unix_timestamp();
        let stale = intent_core::iso_from_unix_secs(now_unix - 120);
        let fresh = intent_core::iso_from_unix_secs(now_unix - 30);
        backdate(&svc, &a.monitor_id, &stale).await;
        backdate(&svc, &b.monitor_id, &fresh).await;
        forge.take_fetched_numbers();

        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "PR polled 30 s ago"
        );
        let polled = |id: PrMonitorId| {
            let svc = svc.clone();
            async move {
                svc.store()
                    .get_pr_monitor(&id)
                    .await
                    .unwrap()
                    .last_polled_at
            }
        };
        assert_eq!(
            polled(a.monitor_id.clone()).await.as_deref(),
            Some(stale.as_str())
        );
        assert_eq!(
            polled(b.monitor_id.clone()).await.as_deref(),
            Some(fresh.as_str())
        );
    }

    /// Across processes a monitor is polled under its poll lease: while
    /// another process holds it, a sweep leaves the monitor alone; once it
    /// is free the monitor is polled and the lease released.
    #[tokio::test]
    async fn a_monitor_another_process_polls_is_skipped() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        forge.take_fetched_numbers();
        let ttl = Duration::from_secs(600);
        let held = svc
            .store()
            .acquire_lease("pr-monitor-poll", &monitor.monitor_id.0, ttl)
            .await
            .unwrap()
            .expect("the other process takes the poll lease");
        svc.poll_pr_monitors().await;
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "a monitor another process polls is not polled"
        );
        svc.store().release_lease(held).await.unwrap();
        svc.poll_pr_monitors().await;
        assert_eq!(forge.take_fetched_numbers(), vec![42]);
        assert!(
            svc.store()
                .acquire_lease("pr-monitor-poll", &monitor.monitor_id.0, ttl)
                .await
                .unwrap()
                .is_some(),
            "the poll released its lease"
        );
    }

    /// A sweep picks monitors from a row it read earlier. If the row moved
    /// before the poll lease was taken (another process polled it), the
    /// stale image is not polled again, and the lease is left free.
    #[tokio::test]
    async fn a_monitor_whose_row_moved_since_the_sweep_read_it_is_not_polled() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let stale = register(&svc, &ws, &owner).await;
        svc.poll_pr_monitors().await;
        forge.take_fetched_numbers();
        assert!(svc.take_monitor_poll_lease(&stale).await.is_none());
        let current = svc.store().get_pr_monitor(&stale.monitor_id).await.unwrap();
        let lease = svc
            .take_monitor_poll_lease(&current)
            .await
            .expect("the current row is polled, and the lease was left free");
        lease.release(svc.store()).await;
    }

    /// The nudge and the legacy sweep share one lane: a nudge skips while a
    /// sweep holds it, a sweep waits for it, and the nudge after the sweep
    /// re-reads `lastPolledAt` and does not poll the PR again.
    #[tokio::test]
    async fn idle_nudge_and_due_sweep_never_poll_concurrently() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_poll_seconds(60);
        register(&svc, &ws, &owner).await;
        age_all(&svc, 120).await;
        forge.take_fetched_numbers();

        let held = (*svc.legacy_pr_monitor_poll_lane)
            .clone()
            .lock_owned()
            .await;
        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "a nudge never overlaps a running sweep"
        );
        let sweep = {
            let svc = svc.clone();
            tokio::spawn(async move { svc.poll_due_pr_monitors().await })
        };
        assert!(
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_millis(200)),
                async {
                    while !sweep.is_finished() {
                        tokio::task::yield_now().await;
                    }
                }
            )
            .await
            .is_err(),
            "the sweep waits for the lane"
        );
        assert!(forge.take_fetched_numbers().is_empty());
        drop(held);
        sweep.await.unwrap();
        assert_eq!(forge.take_fetched_numbers(), vec![42]);
        svc.nudge_workspace_pr_monitors(&ws, 60).await;
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "the nudge re-reads the sweep's poll"
        );
    }

    async fn make_workspace_idle(svc: &Services, ws: &WorkspaceId) {
        sqlx::query("UPDATE workspace SET created_at = '2020-01-01T00:00:00Z', last_content_activity = '2020-01-01T00:00:00Z' WHERE id = ?")
            .bind(&ws.0)
            .execute(svc.store().write_pool()).await.unwrap();
    }

    #[tokio::test]
    async fn idle_monitor_resumes_for_note_conversation_and_running_work() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        register(&svc, &ws, &owner).await;
        forge.take_fetched_numbers();
        for work in ["note", "user", "assistant", "running"] {
            make_workspace_idle(&svc, &ws).await;
            age_all(&svc, 120).await;
            svc.poll_due_pr_monitors().await;
            assert!(
                forge.take_fetched_numbers().is_empty(),
                "idle before {work}"
            );
            match work {
                "note" => {
                    let mut note =
                        task_note(&ws, "resumed-work", intent_core::TaskStatus::NotStarted);
                    note.parent_id = None;
                    svc.store().insert_note(&note).await.unwrap();
                }
                "running" => svc.agent_activity_begin(&ws).await,
                role => {
                    svc.store()
                        .append_agent_message(&owner, role, &json!([]), &now_iso())
                        .await
                        .unwrap();
                }
            }
            svc.poll_due_pr_monitors().await;
            assert_eq!(forge.take_fetched_numbers(), vec![42], "resumed by {work}");
        }
    }

    #[tokio::test]
    async fn idle_poll_and_metadata_do_not_reset_content_clock() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        register(&svc, &ws, &owner).await;
        make_workspace_idle(&svc, &ws).await;
        age_all(&svc, 3601).await;
        forge.take_fetched_numbers();
        svc.poll_due_pr_monitors().await;
        assert_eq!(forge.take_fetched_numbers(), vec![42]);
        let persisted = svc.store().get_workspace(&ws).await.unwrap();
        assert_eq!(
            persisted.last_content_activity.as_deref(),
            Some("2020-01-01T00:00:00Z")
        );
        sqlx::query("UPDATE workspace SET updated_at = ?, last_activity = ? WHERE id = ?")
            .bind(now_iso())
            .bind(now_iso())
            .bind(&ws.0)
            .execute(svc.store().write_pool())
            .await
            .unwrap();
        age_all(&svc, 120).await;
        svc.poll_due_pr_monitors().await;
        assert!(forge.take_fetched_numbers().is_empty());
        let intervals = svc
            .workspace_automatic_check_intervals(
                &[ws.clone(), WorkspaceId::from("missing")],
                time::OffsetDateTime::now_utc(),
            )
            .await
            .unwrap();
        assert_eq!(intervals[&ws], 3600);
        assert_eq!(intervals[&WorkspaceId::from("missing")], 60);
    }

    #[tokio::test]
    async fn shared_pr_uses_active_workspace_cadence_and_one_fetch() {
        let (_db, _root, svc, forge, active, owner) = setup().await;
        register(&svc, &active, &owner).await;
        let idle = WorkspaceId::new();
        svc.store()
            .insert_workspace(&workspace(&idle))
            .await
            .unwrap();
        let idle_owner = AgentId::from("idle-owner");
        svc.store()
            .insert_agent_session(&agent(&idle, &idle_owner.0))
            .await
            .unwrap();
        svc.pr_monitor_register(&idle, &idle_owner, "o", "r", 42)
            .await
            .unwrap();
        svc.pr_monitor_register(&idle, &idle_owner, "o", "r", 43)
            .await
            .unwrap();
        make_workspace_idle(&svc, &idle).await;
        age_all(&svc, 120).await;
        forge.take_fetched_numbers();
        let started = time::OffsetDateTime::now_utc();
        svc.poll_due_pr_monitors().await;
        assert_eq!(
            forge.take_fetched_numbers(),
            vec![42],
            "active sibling admits one shared fetch; idle-only PR waits"
        );
        let rows = svc.store().load_active_pr_monitors().await.unwrap();
        let shared: Vec<_> = rows.iter().filter(|r| r.pr_number == 42).collect();
        let a = shared[0]
            .last_polled_at
            .as_deref()
            .and_then(parse_iso)
            .unwrap();
        let b = shared[1]
            .last_polled_at
            .as_deref()
            .and_then(parse_iso)
            .unwrap();
        assert!(
            a >= started && b >= started,
            "both siblings stamped by one tick"
        );
        assert!(
            rows.iter()
                .find(|r| r.pr_number == 43)
                .unwrap()
                .last_polled_at
                .as_deref()
                .and_then(parse_iso)
                .unwrap()
                < a
        );
    }

    /// Ten distinct PRs at the defaults stretch the interval to 72s, so one
    /// tick fetches only ceil(10 × 30 / 72) = 5 PRs — the five with the
    /// oldest `lastPolledAt`, in strictly oldest-first forge-call order and
    /// regardless of registration order — and successive ticks rotate
    /// through the rest before any PR repeats.
    #[tokio::test]
    async fn due_sweep_fetches_the_oldest_capped_subset_and_rotates() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitors_max_per_agent(20)
            .with_pr_monitor_poll_seconds(30)
            .with_pr_monitor_hourly_request_budget(1500);
        for pr in 1..=10_u64 {
            let (m, _) = svc
                .pr_monitor_register(&ws, &owner, "o", "r", pr)
                .await
                .expect("register");
            // PR 10 is the oldest-polled, PR 1 the freshest (still stale) —
            // the reverse of registration order.
            let stamp = format!("2020-01-01T00:00:{:02}Z", 10 - pr);
            backdate(&svc, &m.monitor_id, &stamp).await;
        }
        forge.take_fetched_numbers();

        svc.poll_due_pr_monitors().await;
        assert_eq!(
            forge.take_fetched_numbers(),
            vec![10, 9, 8, 7, 6],
            "oldest five PRs first, oldest-first call order"
        );

        svc.poll_due_pr_monitors().await;
        assert_eq!(
            forge.take_fetched_numbers(),
            vec![5, 4, 3, 2, 1],
            "the rest on the next tick, oldest-first call order"
        );

        // Every PR was polled once within the effective interval, so the
        // next tick has nothing due — no PR is fetched twice before all
        // were fetched once.
        svc.poll_due_pr_monitors().await;
        assert!(forge.take_fetched_numbers().is_empty(), "all fresh");
    }

    /// Catch-up markers (boot rehydration) exempt a monitor from the
    /// freshness check only until its first post-restart ATTEMPT: when the
    /// forge is down the marked set still rotates through the cap oldest
    /// first, a failed attempt rejoins the normal cadence instead of staying
    /// perpetually due, and the marker itself survives until a successful
    /// poll consumes it — so the changed-state catch-up wake is still
    /// delivered (undebounced) once the forge answers again.
    #[tokio::test]
    async fn catch_up_rotation_rate_limits_failed_attempts() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        // A window that would suppress the wake if debounce still applied.
        let svc = svc
            .with_pr_monitors_max_per_agent(20)
            .with_pr_monitor_poll_seconds(30)
            .with_pr_monitor_hourly_request_budget(1500)
            .with_pr_monitor_debounce_seconds(3600);
        let mut ids = Vec::new();
        for pr in 1..=10_u64 {
            let (m, _) = svc
                .pr_monitor_register(&ws, &owner, "o", "r", pr)
                .await
                .expect("register");
            backdate(
                &svc,
                &m.monitor_id,
                &format!("2020-01-01T00:00:{:02}Z", 10 - pr),
            )
            .await;
            ids.push(m.monitor_id);
        }
        forge.take_fetched_numbers();
        // The PRs move while the daemon is "down", then the daemon boots
        // into a failing forge.
        forge.edit(|s| {
            s.approvals.push("reviewer".into());
            s.fail_get_pr = true;
        });
        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 10);
        let marked = || svc.pr_monitor_catch_up.lock().unwrap().len();
        assert_eq!(marked(), 10);

        svc.poll_due_pr_monitors().await;
        assert_eq!(
            forge.take_fetched_numbers(),
            vec![10, 9, 8, 7, 6],
            "catch-up attempts rotate oldest first under the cap"
        );
        svc.poll_due_pr_monitors().await;
        assert_eq!(
            forge.take_fetched_numbers(),
            vec![5, 4, 3, 2, 1],
            "the rest are attempted before any PR is retried"
        );
        // Every attempt failed and stamped `lastPolledAt`: nothing is due
        // again inside the effective interval, so the failing forge is not
        // hammered — but the markers survive for the eventual delivery.
        svc.poll_due_pr_monitors().await;
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "failed attempts are rate-limited"
        );
        assert_eq!(marked(), 10, "markers survive failed attempts");
        assert!(
            !owner_messages(&svc, &owner).await.contains("[PR monitor"),
            "no wake while every attempt fails"
        );

        // Forge back: the next due tick delivers and consumes the markers
        // of the PRs it reached.
        forge.edit(|s| s.fail_get_pr = false);
        for (i, id) in ids.iter().enumerate() {
            backdate(&svc, id, &format!("2020-01-01T00:00:{:02}Z", 9 - i)).await;
        }
        svc.poll_due_pr_monitors().await;
        assert_eq!(forge.take_fetched_numbers(), vec![10, 9, 8, 7, 6]);
        assert_eq!(marked(), 5, "successful polls consume their markers");
        let text = owner_messages(&svc, &owner).await;
        for pr in 6..=10 {
            assert!(
                text.contains(&format!("[PR monitor o/r#{pr}]")),
                "the surviving marker delivers the changed-state wake undebounced for #{pr}: {text}"
            );
        }
        for pr in 1..=5 {
            assert!(
                !text.contains(&format!("[PR monitor o/r#{pr}]")),
                "PRs not yet reached keep their marker and have not woken: {text}"
            );
        }
    }

    /// The `lastError` every active monitor carries while the global
    /// rate-limit pause is active, naming the gate's wall-clock deadline.
    async fn expected_pause_error(svc: &Services) -> String {
        let until = svc
            .sweep_rate_limit_paused_until()
            .await
            .expect("the gate is paused");
        assert!(
            parse_iso(&until).is_some(),
            "pausedUntil is RFC 3339: {until}"
        );
        format!("rate limited; PR monitor polling paused until {until}")
    }

    /// Simulate the pause window elapsing without waiting out the minimum
    /// pause: the gate re-opens, and every active row's pause annotation
    /// is rewritten to name a deadline in the past — in production the same
    /// text simply ages past `now`, which is all the store's write-back
    /// floor looks at when deciding whether an annotation still stands.
    async fn elapse_pause(svc: &Services) {
        svc.expire_forge_pause().await;
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            .cast_signed();
        let elapsed =
            crate::rate_limit::pause_error(Some(&intent_core::iso_from_unix_secs(now_unix - 60)));
        sqlx::query(
            "UPDATE pr_monitor SET last_error = substr(last_error, 1, instr(last_error, ?2) - 1) || ?1 \
             WHERE state = 'active' AND instr(COALESCE(last_error, ''), ?2) > 0",
        )
        .bind(&elapsed)
        .bind(crate::rate_limit::PAUSE_ERROR_MARKER)
        .execute(svc.store().write_pool())
        .await
        .expect("age the pause annotations");
    }

    /// A forge fetch failing with the quota-exhausted error pauses the
    /// global sweep rate-limit gate (monorepo#2961): the sweep stops
    /// fetching further PRs, EVERY active monitor — the rate-limited PR's
    /// and the ones not reached alike — records the pause as `lastError`
    /// naming the deadline, later sweeps make zero forge calls while paused,
    /// and the first successful post-pause poll clears the error.
    #[tokio::test]
    async fn a_rate_limited_fetch_pauses_the_gate_and_skips_the_rest_of_the_sweep() {
        async fn row(svc: &Services, id: &PrMonitorId) -> PrMonitor {
            svc.store().get_pr_monitor(id).await.unwrap()
        }
        async fn last_error(svc: &Services, id: &PrMonitorId) -> Option<String> {
            row(svc, id).await.last_error
        }
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitor_poll_seconds(30)
            .with_pr_monitor_hourly_request_budget(1500);
        let (ws2, sibling) = sibling_workspace(&svc, "agent-prmon-sibling").await;
        let mut ids = Vec::new();
        for (pr, ws, who) in [
            (1_u64, &ws, &owner),
            (1, &ws2, &sibling),
            (2, &ws, &owner),
            (3, &ws, &owner),
        ] {
            let (m, _) = svc
                .pr_monitor_register(ws, who, "o", "r", pr)
                .await
                .expect("register");
            backdate(&svc, &m.monitor_id, &format!("2020-01-01T00:00:0{pr}Z")).await;
            ids.push(m.monitor_id);
        }
        forge.take_fetched_numbers();
        let before: Vec<PrMonitor> = {
            let mut rows = Vec::new();
            for id in &ids {
                rows.push(row(&svc, id).await);
            }
            rows
        };

        forge.edit(|s| s.rate_limit_get_pr = true);
        svc.poll_due_pr_monitors().await;
        assert_eq!(
            forge.take_fetched_numbers(),
            vec![1],
            "the sweep stops at the rate-limited PR"
        );
        assert!(svc.sweeps_rate_limited().await, "the global gate is paused");
        let pause_error = expected_pause_error(&svc).await;
        let mut paused_rows = Vec::new();
        for id in &ids[..2] {
            let paused = row(&svc, id).await;
            assert_eq!(
                paused.last_error.as_deref(),
                Some(pause_error.as_str()),
                "both monitors on the rate-limited PR record the pause"
            );
            paused_rows.push(paused);
        }
        for (id, previous) in ids[2..].iter().zip(&before[2..]) {
            let paused = row(&svc, id).await;
            assert_eq!(
                paused.last_error.as_deref(),
                Some(pause_error.as_str()),
                "monitors not reached carry the pause too"
            );
            assert_eq!(
                paused.last_polled_at, previous.last_polled_at,
                "the stamp is not a poll"
            );
            assert_eq!(paused.last_snapshot, previous.last_snapshot);
            paused_rows.push(paused);
        }

        // While paused, sweeps skip the forge entirely — even a due sweep
        // over backdated rows, and even once the forge would answer again —
        // and never rewrite the paused rows (no lastError / timestamp churn).
        svc.poll_due_pr_monitors().await;
        svc.poll_pr_monitors().await;
        forge.edit(|s| s.rate_limit_get_pr = false);
        svc.poll_due_pr_monitors().await;
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "no forge calls while the gate is paused"
        );
        for (id, paused) in ids.iter().zip(&paused_rows) {
            assert_eq!(
                &row(&svc, id).await,
                paused,
                "the pause error is recorded once; paused sweeps leave the row untouched"
            );
        }

        // Pause window over: polling resumes and the first successful poll
        // clears the pause error.
        elapse_pause(&svc).await;
        svc.poll_pr_monitors().await;
        let mut fetched = forge.take_fetched_numbers();
        fetched.sort_unstable();
        assert_eq!(fetched, vec![1, 2, 3]);
        for id in &ids {
            assert_eq!(last_error(&svc, id).await, None);
        }
    }

    /// A registration whose baseline fetch hits the exhausted forge quota
    /// is NOT lost to it: the row is persisted without a baseline (no
    /// snapshots, no `lastPolledAt`, the pause as `lastError`), the fetch
    /// opens the shared rate-limit pause, and the outcome carries no
    /// checklist. While the gate stays closed, a re-register of a monitor
    /// that already has a baseline defers the same way — clearing the
    /// baseline instead of keeping a stale one — and spends one quota
    /// probe and no PR fetch; the MCP payload reports `requirements: null`
    /// plus the pause deadline as `pausedUntil`.
    #[tokio::test]
    async fn a_rate_limited_registration_persists_the_monitor_and_defers_its_baseline() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let probes = || forge.sub_fetches("rate_limit_status");

        // A monitor registered BEFORE the quota ran out has a baseline.
        let (armed, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 7)
            .await
            .expect("register 7");
        assert!(armed.last_snapshot.is_some());
        forge.take_fetched_numbers();

        forge.edit(|s| s.rate_limit_get_pr = true);
        let (m, requirements) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 42)
            .await
            .expect("a rate limit never fails registration");
        assert_eq!(
            forge.take_fetched_numbers(),
            vec![42],
            "the fetch was attempted"
        );
        assert_eq!(probes(), 1, "opening the pause reads the reset once");
        assert!(
            svc.sweeps_rate_limited().await,
            "the fetch opened the shared pause"
        );
        assert!(requirements.is_none(), "no checklist to return");
        let pause_error = expected_pause_error(&svc).await;
        assert_eq!(m.state, PrMonitorState::Active);
        assert_eq!(m.last_snapshot, None);
        assert_eq!(m.baseline_snapshot, None);
        assert_eq!(m.last_polled_at, None, "a deferred fetch is no poll");
        assert_eq!(m.last_error.as_deref(), Some(pause_error.as_str()));
        let row = svc.store().get_pr_monitor(&m.monitor_id).await.unwrap();
        assert_eq!(row, m, "the returned image is the persisted row");
        assert_eq!(
            svc.pr_monitors_for_agent(&owner).await.unwrap().len(),
            2,
            "both monitors are active"
        );

        // Re-registering the armed monitor while paused: one quota probe, no
        // PR fetch, the same row re-armed WITHOUT its now-unobservable
        // baseline, still naming the pause.
        let (rearmed, requirements) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 7)
            .await
            .expect("re-register 7");
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "no PR fetch while paused"
        );
        assert_eq!(probes(), 2, "one lift probe per paused registration");
        assert!(requirements.is_none());
        assert_eq!(rearmed.monitor_id, armed.monitor_id, "no duplicate row");
        assert_eq!(rearmed.last_snapshot, None, "the stale baseline is cleared");
        assert_eq!(rearmed.baseline_snapshot, None);
        assert_eq!(rearmed.last_polled_at, None);
        assert_eq!(rearmed.last_error.as_deref(), Some(pause_error.as_str()));

        // The MCP payload: `requirements: null`, `pausedUntil` on the
        // payload and the row, the same monitor.
        let until = svc.sweep_rate_limit_paused_until().await.unwrap();
        let payload = svc
            .pr_monitor_start_op(&ws, &owner, 42, Some("o/r".into()))
            .await
            .expect("op");
        assert_eq!(payload["ok"], json!(true), "{payload}");
        assert!(payload["requirements"].is_null(), "{payload}");
        assert_eq!(payload["pausedUntil"], json!(until), "{payload}");
        assert_eq!(
            payload["monitor"]["monitorId"],
            json!(m.monitor_id),
            "{payload}"
        );
        assert_eq!(payload["monitor"]["pausedUntil"], json!(until), "{payload}");
        assert_eq!(
            payload["monitor"]["lastError"],
            json!(pause_error),
            "{payload}"
        );
        assert!(
            payload["monitor"].get("lastSnapshot").is_none(),
            "{payload}"
        );
        assert!(payload.get("adoptedFrom").is_none(), "{payload}");
        assert!(forge.take_fetched_numbers().is_empty());

        // Any OTHER fetch failure still fails registration: the fetch stays
        // load-bearing for "can this PR be read at all".
        elapse_pause(&svc).await;
        forge.edit(|s| {
            s.rate_limit_get_pr = false;
            s.fail_get_pr = true;
        });
        svc.pr_monitor_register(&ws, &owner, "o", "r", 43)
            .await
            .expect_err("a forge that cannot read the PR fails registration");
        assert!(
            svc.store()
                .find_active_pr_monitor(&owner, "o", "r", 43)
                .await
                .unwrap()
                .is_none(),
            "nothing persisted"
        );
    }

    /// A deferred registration is born with the live pause read from the
    /// budget row. A lift landing after that read (on any process) clears
    /// the rows that exist, which misses the new row; the write is followed
    /// by a clear under the budget row's lock once no pause is in force, so
    /// no row keeps a released pause until its old deadline (successful
    /// polls keep an annotation whose deadline has not passed).
    #[tokio::test]
    async fn a_deferred_registration_stamps_the_live_pause_and_reconciles_a_lift() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        forge.edit(|s| s.rate_limit_get_pr = true);
        svc.pr_monitor_register(&ws, &owner, "o", "r", 42)
            .await
            .expect("the first registration opens the pause");
        assert!(svc.sweeps_rate_limited().await);
        let pause_error = expected_pause_error(&svc).await;
        forge.take_fetched_numbers();
        let (m, requirements) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 43)
            .await
            .expect("register 43");
        assert!(requirements.is_none(), "deferred");
        assert!(forge.take_fetched_numbers().is_empty(), "no PR fetch");
        assert_eq!(m.last_polled_at, None);
        assert_eq!(m.last_error.as_deref(), Some(pause_error.as_str()));

        // The race's outcome: the pause lifted (its clear ran), and a row
        // written from the earlier read still names it.
        let until = svc
            .store()
            .forge_budget_status(&svc.sweep_forge_key())
            .await
            .unwrap()
            .unwrap()
            .paused_until_ms
            .unwrap();
        assert!(svc
            .store()
            .lift_forge_budget_pause(&svc.sweep_forge_key(), until)
            .await
            .unwrap());
        svc.store()
            .annotate_active_pr_monitors_pause(&pause_error)
            .await
            .unwrap();
        svc.reconcile_pause_after_monitor_write().await;
        assert_eq!(
            svc.store()
                .get_pr_monitor(&m.monitor_id)
                .await
                .unwrap()
                .last_error,
            None,
            "no row keeps the released pause"
        );

        // While a pause is in force the stamp stays.
        svc.pause_forge_budget_for(Duration::from_secs(300), true)
            .await;
        let pause_error = expected_pause_error(&svc).await;
        svc.reconcile_pause_after_monitor_write().await;
        assert_eq!(
            svc.store()
                .get_pr_monitor(&m.monitor_id)
                .await
                .unwrap()
                .last_error,
            Some(pause_error)
        );
    }

    /// A deferred registration reads pause T1; before its insert T1 is
    /// lifted and a SHORTER T2 opens, so both bulk stamps miss the row and
    /// it lands naming T1. The reconcile after the write replaces T1 with
    /// T2, so T2's lift (which spares later deadlines) clears it.
    #[tokio::test]
    async fn a_registration_racing_a_lift_and_a_shorter_pause_takes_the_new_deadline() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let key = svc.sweep_forge_key();
        let error_of = |svc: &Services, id: PrMonitorId| {
            let svc = svc.clone();
            async move { svc.store().get_pr_monitor(&id).await.unwrap().last_error }
        };
        let (m, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 42)
            .await
            .expect("register");
        forge.take_fetched_numbers();
        let paused_until = |svc: &Services| {
            let svc = svc.clone();
            let key = key.clone();
            async move {
                svc.store()
                    .forge_budget_status(&key)
                    .await
                    .unwrap()
                    .unwrap()
                    .paused_until_ms
                    .unwrap()
            }
        };
        svc.pause_forge_budget_for(Duration::from_secs(1800), true)
            .await;
        let t1 = paused_until(&svc).await;
        let stale = expected_pause_error(&svc).await;
        assert!(svc.store().lift_forge_budget_pause(&key, t1).await.unwrap());
        svc.pause_forge_budget_for(Duration::from_secs(300), true)
            .await;
        let t2 = paused_until(&svc).await;
        assert!(t2 < t1, "the replacement pause is shorter");
        let current = expected_pause_error(&svc).await;
        // The registration's write, carrying the deadline it read first.
        svc.store()
            .annotate_active_pr_monitors_pause(&stale)
            .await
            .unwrap();
        assert_eq!(error_of(&svc, m.monitor_id.clone()).await, Some(stale));

        svc.reconcile_pause_after_monitor_write().await;
        assert_eq!(
            error_of(&svc, m.monitor_id.clone()).await,
            Some(current),
            "the row names the pause in force"
        );
        assert!(svc.store().lift_forge_budget_pause(&key, t2).await.unwrap());
        assert_eq!(
            error_of(&svc, m.monitor_id.clone()).await,
            None,
            "the replacement's lift clears it"
        );
    }

    /// The first post-pause poll of a baseline-less monitor adopts the PR's
    /// state as its baseline with NOTHING pending and no wake — exactly what
    /// a registration fetch would have recorded, delayed to the reset — and
    /// clears the pause error; the monitor then reports only what moves
    /// from there. A never-polled row is due on the first sweep, so the
    /// deferral costs no extra interval once the gate opens.
    #[tokio::test]
    async fn the_first_post_pause_poll_adopts_the_deferred_baseline_without_a_wake() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        forge.edit(|s| s.rate_limit_get_pr = true);
        let (m, requirements) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 42)
            .await
            .expect("register");
        assert!(requirements.is_none());
        forge.take_fetched_numbers();

        // Paused: the due-sweep spends nothing on the forge and leaves the
        // baseline-less row alone.
        svc.poll_due_pr_monitors().await;
        assert!(forge.take_fetched_numbers().is_empty(), "paused: no fetch");
        assert_eq!(svc.store().get_pr_monitor(&m.monitor_id).await.unwrap(), m);

        // The PR moved while the quota was exhausted: that history is not
        // reportable — the monitor never observed the earlier state.
        forge.edit(|s| s.conversation_comments = 5);
        elapse_pause(&svc).await;
        forge.edit(|s| s.rate_limit_get_pr = false);
        svc.poll_due_pr_monitors().await;
        assert_eq!(
            forge.take_fetched_numbers(),
            vec![42],
            "due on the first open sweep"
        );
        let row = svc.store().get_pr_monitor(&m.monitor_id).await.unwrap();
        assert!(row.last_snapshot.is_some(), "baseline adopted");
        assert_eq!(row.baseline_snapshot, row.last_snapshot);
        assert!(row.pending_changes.is_empty(), "nothing pending: {row:?}");
        assert!(row.last_polled_at.is_some());
        assert_eq!(row.last_error, None, "the pause error is cleared");
        assert!(
            !owner_messages(&svc, &owner).await.contains("PR monitor"),
            "adopting a baseline is not a change"
        );

        // From here the monitor diffs against the adopted baseline.
        forge.edit(|s| s.conversation_comments = 6);
        svc.poll_pr_monitors().await;
        let row = svc.store().get_pr_monitor(&m.monitor_id).await.unwrap();
        assert_eq!(row.pending_changes.len(), 1, "{:?}", row.pending_changes);
    }

    /// The shared gate is re-consulted before EVERY vacant-cache fetch, not
    /// only at the top of the sweep: when a sibling sweep (PR refresh, git
    /// roots) pauses the gate while this sweep is mid-flight, the PRs not
    /// fetched yet are skipped — no further forge calls, rows untouched —
    /// while the PR fetched before the pause still completes its poll. The
    /// sibling's transition is simulated bare (no stamp): the poll landing
    /// on the still-bare row introduces no annotation of its own — the
    /// stamp is the sibling's, landed right behind its transition under
    /// the reconcile lock — and composes with it once it lands.
    #[tokio::test]
    async fn a_pause_opened_mid_sweep_by_another_process_stops_the_remaining_fetches() {
        let (db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitor_poll_seconds(30)
            .with_pr_monitor_hourly_request_budget(1500);
        let mut ids = Vec::new();
        for pr in [1_u64, 2, 3] {
            let (m, _) = svc
                .pr_monitor_register(&ws, &owner, "o", "r", pr)
                .await
                .expect("register");
            backdate(&svc, &m.monitor_id, &format!("2020-01-01T00:00:0{pr}Z")).await;
            ids.push(m.monitor_id);
        }
        let before: Vec<PrMonitor> = {
            let mut rows = Vec::new();
            for id in &ids {
                rows.push(svc.store().get_pr_monitor(id).await.unwrap());
            }
            rows
        };
        forge.take_fetched_numbers();

        // The first PR's fetch succeeds, but another process pauses the
        // shared budget while it is in flight.
        let (db, key) = (db.path.clone(), svc.sweep_forge_key());
        forge.set_on_get_pr(Some(Box::new(move |_| {
            crate::forge_budget::edit_forge_budget_from_another_process(
                &db,
                &key,
                crate::forge_budget::OtherProcessBudgetEdit::Pause(Duration::from_secs(300)),
            );
        })));
        forge.edit(|s| s.conversation_comments = 7);
        svc.poll_due_pr_monitors().await;
        forge.set_on_get_pr(None);

        assert_eq!(
            forge.take_fetched_numbers(),
            vec![1],
            "the sweep stops at the first vacant fetch after the gate closed"
        );
        let first = svc.store().get_pr_monitor(&ids[0]).await.unwrap();
        assert_ne!(
            first.last_polled_at, before[0].last_polled_at,
            "the PR fetched before the pause completes its poll"
        );
        // The other process's pause stamped every active row in its own
        // write, the one polled meanwhile included: its write-back keeps the
        // row's unexpired annotation.
        let pause_error = expected_pause_error(&svc).await;
        assert_eq!(first.last_error.as_deref(), Some(pause_error.as_str()));
        for (id, previous) in ids[1..].iter().zip(&before[1..]) {
            let mut expected = previous.clone();
            expected.last_error = Some(pause_error.clone());
            assert_eq!(
                svc.store().get_pr_monitor(id).await.unwrap(),
                expected,
                "PRs not reached before the pause keep their row, stamped"
            );
        }
        assert_eq!(
            svc.store()
                .get_pr_monitor(&ids[0])
                .await
                .unwrap()
                .last_error,
            Some(pause_error)
        );

        // Pause window over: the skipped PRs are polled on the next sweep.
        elapse_pause(&svc).await;
        svc.poll_pr_monitors().await;
        let mut fetched = forge.take_fetched_numbers();
        fetched.sort_unstable();
        assert_eq!(fetched, vec![1, 2, 3]);
    }

    /// Quota exhaustion on a SECONDARY read — a checklist sub-read
    /// (`list_reviews`) or the conversation-comment count (`list_comments`)
    /// — is not a degraded-but-successful poll: it propagates as
    /// `RateLimited`, pauses the shared gate, records the pause `lastError`
    /// and leaves the baseline untouched, exactly like a rate-limited
    /// `get_pr`. Ordinary secondary failures still degrade (covered by
    /// `list_comments_failure_keeps_previous_conversation_count` and the
    /// probe-degradation tests).
    #[tokio::test]
    async fn a_rate_limited_secondary_read_pauses_the_gate_like_get_pr() {
        for rate_limit_read in ["list_reviews", "list_comments"] {
            let (_db, _root, svc, forge, ws, owner) = setup().await;
            let svc = svc
                .with_pr_monitor_poll_seconds(30)
                .with_pr_monitor_hourly_request_budget(1500);
            let mut ids = Vec::new();
            for pr in [1_u64, 2] {
                let (m, _) = svc
                    .pr_monitor_register(&ws, &owner, "o", "r", pr)
                    .await
                    .expect("register");
                backdate(&svc, &m.monitor_id, &format!("2020-01-01T00:00:0{pr}Z")).await;
                ids.push(m.monitor_id);
            }
            let baseline = svc.store().get_pr_monitor(&ids[0]).await.unwrap();
            forge.take_fetched_numbers();

            // A real change lands alongside the quota hit: it must NOT be
            // persisted as a successful poll.
            forge.edit(|s| {
                s.approvals = vec!["reviewer".into()];
                match rate_limit_read {
                    "list_reviews" => s.rate_limit_list_reviews = true,
                    _ => s.rate_limit_list_comments = true,
                }
            });
            svc.poll_due_pr_monitors().await;

            assert_eq!(
                forge.take_fetched_numbers(),
                vec![1],
                "{rate_limit_read}: the sweep stops at the rate-limited PR"
            );
            assert!(
                svc.sweeps_rate_limited().await,
                "{rate_limit_read}: the global gate is paused"
            );
            let pause_error = expected_pause_error(&svc).await;
            let paused = svc.store().get_pr_monitor(&ids[0]).await.unwrap();
            assert_eq!(
                paused.last_error.as_deref(),
                Some(pause_error.as_str()),
                "{rate_limit_read}: the pause is recorded as lastError"
            );
            assert_eq!(
                paused.last_snapshot, baseline.last_snapshot,
                "{rate_limit_read}: the baseline is untouched"
            );
            let not_reached = svc.store().get_pr_monitor(&ids[1]).await.unwrap();
            assert_eq!(
                not_reached.last_error.as_deref(),
                Some(pause_error.as_str()),
                "{rate_limit_read}: the monitor not reached carries the pause too"
            );
            assert_eq!(
                not_reached.last_polled_at.as_deref(),
                Some("2020-01-01T00:00:02Z"),
                "{rate_limit_read}: the stamp is not a poll"
            );

            // Pause window over and quota back: the poll succeeds, clears
            // the pause error and only now records the change.
            elapse_pause(&svc).await;
            forge.edit(|s| {
                s.rate_limit_list_reviews = false;
                s.rate_limit_list_comments = false;
            });
            svc.poll_pr_monitors().await;
            let recovered = svc.store().get_pr_monitor(&ids[0]).await.unwrap();
            assert_eq!(recovered.last_error, None, "{rate_limit_read}");
            assert_ne!(
                recovered.last_snapshot, baseline.last_snapshot,
                "{rate_limit_read}: the change is observed once quota is back"
            );
        }
    }

    /// Regression (2026-09-17 incident): the pause was opened by the
    /// PR-REFRESH sweep, not by a monitor fetch, so no monitor's own fetch
    /// ever recorded it — every row sat on `lastError = NULL` with a frozen
    /// `lastPolledAt` and a checklist going stale for an hour. Whichever
    /// sweep trips the limit, EVERY active monitor across workspaces must
    /// carry the pause `lastError` naming the deadline, `ws.pr.monitors`
    /// rows must expose `pausedUntil` while the gate is closed, and the
    /// first post-pause sweep clears the error — completing a PR that
    /// merged during the blackout and waking its owner.
    #[tokio::test]
    async fn a_pause_opened_by_the_pr_refresh_sweep_is_surfaced_on_every_active_monitor() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitor_poll_seconds(30)
            .with_pr_monitor_hourly_request_budget(1500);
        let (ws2, sibling) = sibling_workspace(&svc, "agent-prmon-sibling").await;
        let (first, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 1)
            .await
            .expect("register");
        let (second, _) = svc
            .pr_monitor_register(&ws2, &sibling, "o", "r", 2)
            .await
            .expect("register");
        backdate(&svc, &first.monitor_id, "2020-01-01T00:00:01Z").await;
        backdate(&svc, &second.monitor_id, "2020-01-01T00:00:02Z").await;
        forge.take_fetched_numbers();

        // The workspace is linked to PR 42 on a feature branch, so the
        // PR-refresh sweep re-fetches it — and hits the exhausted quota.
        let mut linked = svc.store().get_workspace(&ws).await.unwrap();
        linked.branch = "feature".into();
        linked.pr_number = Some(42);
        linked.pr_url = Some("https://github.com/o/r/pull/42".into());
        svc.store()
            .update_workspace_with_branch(&linked, Some(&linked.branch))
            .await
            .unwrap();
        forge.edit(|s| s.rate_limit_get_pr = true);
        svc.run_due_pr_refresh_jobs().await;
        assert!(
            svc.sweeps_rate_limited().await,
            "the PR-refresh sweep opened the global pause"
        );
        assert_eq!(
            forge.take_fetched_numbers(),
            vec![42],
            "no monitor fetch was involved"
        );

        let pause_error = expected_pause_error(&svc).await;
        let paused_until = svc.sweep_rate_limit_paused_until().await.unwrap();
        for (monitor, polled) in [
            (&first, "2020-01-01T00:00:01Z"),
            (&second, "2020-01-01T00:00:02Z"),
        ] {
            let row = svc
                .store()
                .get_pr_monitor(&monitor.monitor_id)
                .await
                .unwrap();
            assert_eq!(
                row.last_error.as_deref(),
                Some(pause_error.as_str()),
                "every active monitor, in every workspace, carries the pause"
            );
            assert_eq!(row.last_polled_at.as_deref(), Some(polled), "not a poll");
            assert_eq!(
                row.last_snapshot, monitor.last_snapshot,
                "baseline untouched"
            );
        }

        // `ws.pr.monitors` labels the stale checklist with the deadline.
        for (ws, who, monitor) in [(&ws, &owner, &first), (&ws2, &sibling, &second)] {
            let listed = svc.pr_monitor_list_op(ws, Some(who)).await.unwrap();
            let rows = listed["monitors"].as_array().unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["monitorId"], json!(monitor.monitor_id));
            assert_eq!(rows[0]["pausedUntil"], json!(paused_until));
            assert_eq!(rows[0]["lastError"], json!(pause_error));
        }

        // The monitor sweep honours the pause: no forge calls.
        svc.poll_due_pr_monitors().await;
        assert!(forge.take_fetched_numbers().is_empty());

        // Pause window over and quota back: PR 1 merged during the blackout.
        // The first post-pause sweep clears the pause on every monitor,
        // completes PR 1's monitor and wakes its owner; `pausedUntil` is
        // gone from the rows.
        elapse_pause(&svc).await;
        forge.edit(|s| {
            s.rate_limit_get_pr = false;
            s.pr_state = PrState::Merged;
        });
        svc.poll_pr_monitors().await;
        let completed = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        assert_eq!(completed.state, PrMonitorState::Completed);
        assert_eq!(completed.last_error, None);
        assert!(
            owner_messages(&svc, &owner)
                .await
                .contains("[PR monitor o/r#1]"),
            "the owner gets the final wake once polling resumes"
        );
        let recovered = svc
            .store()
            .get_pr_monitor(&second.monitor_id)
            .await
            .unwrap();
        assert_eq!(recovered.last_error, None);
        let listed = svc.pr_monitor_list_op(&ws2, Some(&sibling)).await.unwrap();
        let row = &listed["monitors"].as_array().unwrap()[0];
        assert!(row.get("pausedUntil").is_none(), "{row}");
        assert!(row.get("lastError").is_none(), "{row}");
    }

    /// A pause opened mid-sweep must not hide a genuine fetch error from the
    /// same tick: PR 1 fails with an ordinary forge error, then PR 2's fetch
    /// hits the quota and opens the pause. PR 1's row keeps its error with
    /// the pause appended, PR 2's carries the bare pause, the paused ticks
    /// touch neither, and after resume each `lastError` follows its own
    /// fetch again — PR 1 still failing keeps only the genuine error, PR 2
    /// succeeding clears.
    #[tokio::test]
    async fn a_pause_opened_mid_sweep_preserves_a_genuine_fetch_error_from_that_tick() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitor_poll_seconds(30)
            .with_pr_monitor_hourly_request_budget(1500);
        let (first, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 1)
            .await
            .expect("register");
        let (second, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 2)
            .await
            .expect("register");
        backdate(&svc, &first.monitor_id, "2020-01-01T00:00:01Z").await;
        backdate(&svc, &second.monitor_id, "2020-01-01T00:00:02Z").await;
        forge.take_fetched_numbers();

        // PR 1 answers "forge down"; PR 2 answers with the exhausted quota.
        let state = Arc::clone(&forge.state);
        forge.set_on_get_pr(Some(Box::new(move |number| {
            let mut s = state.lock().unwrap();
            s.fail_get_pr = number == 1;
            s.rate_limit_get_pr = number == 2;
        })));
        svc.poll_due_pr_monitors().await;
        forge.set_on_get_pr(None);
        assert_eq!(forge.take_fetched_numbers(), vec![1, 2]);
        assert!(svc.sweeps_rate_limited().await);

        let pause_error = expected_pause_error(&svc).await;
        let failed = svc.store().get_pr_monitor(&first.monitor_id).await.unwrap();
        let annotated = failed.last_error.clone().expect("PR 1 recorded its error");
        let genuine = annotated
            .strip_suffix(&format!("; {pause_error}"))
            .unwrap_or_else(|| panic!("the pause is appended to the genuine error: {annotated}"));
        assert!(genuine.contains("forge down"), "{genuine}");
        assert!(!genuine.contains("rate limited"), "{genuine}");
        let paused = svc
            .store()
            .get_pr_monitor(&second.monitor_id)
            .await
            .unwrap();
        assert_eq!(paused.last_error.as_deref(), Some(pause_error.as_str()));

        // Paused ticks fetch nothing and leave both rows as they are.
        svc.poll_pr_monitors().await;
        assert!(forge.take_fetched_numbers().is_empty());
        assert_eq!(
            svc.store().get_pr_monitor(&first.monitor_id).await.unwrap(),
            failed
        );
        assert_eq!(
            svc.store()
                .get_pr_monitor(&second.monitor_id)
                .await
                .unwrap(),
            paused
        );

        // Resume: PR 1 still fails, PR 2 answers — each `lastError` is its
        // own fetch's again, with no pause annotation left over.
        elapse_pause(&svc).await;
        let state = Arc::clone(&forge.state);
        forge.set_on_get_pr(Some(Box::new(move |number| {
            let mut s = state.lock().unwrap();
            s.fail_get_pr = number == 1;
            s.rate_limit_get_pr = false;
        })));
        svc.poll_pr_monitors().await;
        forge.set_on_get_pr(None);
        let mut fetched = forge.take_fetched_numbers();
        fetched.sort_unstable();
        assert_eq!(fetched, vec![1, 2]);
        assert_eq!(
            svc.store()
                .get_pr_monitor(&first.monitor_id)
                .await
                .unwrap()
                .last_error
                .as_deref(),
            Some(genuine),
            "the genuine error stands on its own merits after resume"
        );
        assert_eq!(
            svc.store()
                .get_pr_monitor(&second.monitor_id)
                .await
                .unwrap()
                .last_error,
            None
        );
    }

    /// An in-flight poll must not strip the pause: the production stamp
    /// ([`Services::pause_sweeps_for_rate_limit`], as the PR-refresh sweep
    /// calls it) leaves the guard token alone, so a poll that read the row
    /// before the stamp still lands — and lands WITH the pause annotation
    /// while the gate is closed, so `lastError` and `pausedUntil` both name
    /// the deadline until the first post-pause poll. A genuine error
    /// recorded mid-pause composes the same way.
    #[tokio::test]
    async fn an_in_flight_poll_landing_mid_pause_keeps_the_annotation() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let (monitor, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 1)
            .await
            .expect("register");
        // The row image a sweep read, and the fetch it completed, before the
        // pause opened.
        let in_flight = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        forge.edit(|s| s.conversation_comments = 3);
        let shared = fetch_shared_snapshot(sc.as_ref(), &monitor.repo(), 1)
            .await
            .expect("fetch");

        // Another sweep's forge call trips the limit: the pause opens and is
        // stamped on the row without moving its guard token.
        svc.pause_sweeps_for_rate_limit(&sc, "API rate limit exceeded")
            .await;
        let pause_error = expected_pause_error(&svc).await;
        let paused_until = svc.sweep_rate_limit_paused_until().await.unwrap();
        let stamped = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(stamped.last_error.as_deref(), Some(pause_error.as_str()));
        assert_eq!(stamped.updated_at, in_flight.updated_at);

        // The in-flight write-back lands against the pre-stamp image — and
        // keeps the annotation, since the gate is still closed.
        svc.poll_one_pr_monitor(&in_flight, &shared, None)
            .await
            .expect("the guarded write-back lands");
        let landed = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_ne!(landed.updated_at, in_flight.updated_at, "the poll landed");
        assert_ne!(landed.last_snapshot, in_flight.last_snapshot);
        assert_eq!(
            landed.last_error.as_deref(),
            Some(pause_error.as_str()),
            "a success mid-pause does not strip the pause"
        );
        let listed = svc.pr_monitor_list_op(&ws, Some(&owner)).await.unwrap();
        let row = &listed["monitors"].as_array().unwrap()[0];
        assert_eq!(row["pausedUntil"], json!(paused_until));
        assert_eq!(row["lastError"], json!(pause_error));

        // A genuine error recorded mid-pause keeps the annotation too.
        svc.record_pr_monitor_error(&landed, "forge down").await;
        assert_eq!(
            svc.store()
                .get_pr_monitor(&monitor.monitor_id)
                .await
                .unwrap()
                .last_error,
            Some(format!("forge down; {pause_error}"))
        );

        // The first post-pause poll clears everything the pause left.
        elapse_pause(&svc).await;
        svc.poll_pr_monitors().await;
        let resumed = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(resumed.last_error, None);
        let listed = svc.pr_monitor_list_op(&ws, Some(&owner)).await.unwrap();
        let row = &listed["monitors"].as_array().unwrap()[0];
        assert!(row.get("pausedUntil").is_none(), "{row}");
        assert!(row.get("lastError").is_none(), "{row}");
    }

    /// The gate-to-SQL schedules: `poll_one_pr_monitor` and
    /// `record_pr_monitor_error` read the row in Rust, then issue a guarded
    /// UPDATE the bulk stamp cannot fail (it leaves `updated_at` alone). A
    /// pause that OPENS between the two (the row was read bare) or EXTENDS
    /// between the two (the row was read at T1, is at T2 by the write) must
    /// land as the row now has it — the write-back carries no annotation of
    /// its own and must neither strip nor roll back the row's. Driven
    /// deterministically: the gate is held at what the read saw while the
    /// production stamp is landed on the row ahead of the write-back — to
    /// the UPDATE, indistinguishable from the stamp racing in after the
    /// read.
    #[tokio::test]
    async fn a_stamp_landing_between_the_gate_read_and_the_write_back_is_kept() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let (monitor, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 1)
            .await
            .expect("register");
        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            .cast_signed();
        let read = |svc: &Services| {
            let store = svc.store().clone();
            let id = monitor.monitor_id.clone();
            async move { store.get_pr_monitor(&id).await.unwrap() }
        };
        let pause_at = |secs_from_now: i64| {
            crate::rate_limit::pause_error(Some(&intent_core::iso_from_unix_secs(
                now_unix + secs_from_now,
            )))
        };

        // Schedule 1 — the pause OPENS after the gate read: the gate is
        // open (the capture is `None`), the row carries the fresh stamp.
        let t1 = pause_at(600);
        let in_flight = read(&svc).await;
        assert!(svc.sweep_rate_limit_paused_until().await.is_none());
        forge.edit(|s| s.conversation_comments = 3);
        let shared = fetch_shared_snapshot(sc.as_ref(), &monitor.repo(), 1)
            .await
            .expect("fetch");
        assert_eq!(
            svc.store()
                .annotate_active_pr_monitors_pause(&t1)
                .await
                .unwrap(),
            1
        );
        svc.poll_one_pr_monitor(&in_flight, &shared, None)
            .await
            .expect("the guarded write-back lands");
        let landed = read(&svc).await;
        assert_ne!(landed.updated_at, in_flight.updated_at, "the poll landed");
        assert_eq!(
            landed.last_error.as_deref(),
            Some(t1.as_str()),
            "a `None` captured before the pause opened must not clobber it"
        );
        svc.record_pr_monitor_error(&landed, "forge down").await;
        assert_eq!(
            read(&svc).await.last_error,
            Some(format!("forge down; {t1}")),
            "an error captured before the pause opened composes with it"
        );

        // Schedule 2 — the pause EXTENDS after the gate read: the gate says
        // T1 (the capture composes T1), the row already names T2.
        svc.pause_forge_budget_for(Duration::from_secs(600), true)
            .await;
        let gate_t1 = expected_pause_error(&svc).await;
        assert!(gate_t1 >= t1, "{gate_t1} >= {t1}");
        let t2 = pause_at(1800);
        assert!(t2 > gate_t1, "{t2} > {gate_t1}");
        let in_flight = read(&svc).await;
        forge.edit(|s| s.conversation_comments = 4);
        let shared = fetch_shared_snapshot(sc.as_ref(), &monitor.repo(), 1)
            .await
            .expect("fetch");
        assert_eq!(
            svc.store()
                .annotate_active_pr_monitors_pause(&t2)
                .await
                .unwrap(),
            1
        );
        svc.poll_one_pr_monitor(&in_flight, &shared, None)
            .await
            .expect("the guarded write-back lands");
        let landed = read(&svc).await;
        assert_ne!(landed.updated_at, in_flight.updated_at, "the poll landed");
        assert_eq!(
            landed.last_error.as_deref(),
            Some(t2.as_str()),
            "a T1 captured before the extension must not roll the row back"
        );
        svc.record_pr_monitor_error(&landed, "forge down").await;
        assert_eq!(
            read(&svc).await.last_error,
            Some(format!("forge down; {t2}")),
            "an error composed with T1 lands in front of the row's T2"
        );

        // The first post-pause poll still clears everything.
        elapse_pause(&svc).await;
        svc.poll_pr_monitors().await;
        assert_eq!(read(&svc).await.last_error, None);
    }

    /// A trigger that EXTENDS an active pause re-annotates every active row
    /// with the new deadline (the WARN stays coalesced to the opening
    /// trigger): no row keeps naming a deadline `pausedUntil` has moved past.
    /// A genuine error survives the re-stamp, a trigger that does not move
    /// the deadline leaves the rows alone, and terminal rows are never
    /// touched.
    #[tokio::test]
    async fn an_extended_pause_re_stamps_every_active_monitor_with_the_new_deadline() {
        async fn errors(
            svc: &Services,
            first: &PrMonitorId,
            second: &PrMonitorId,
        ) -> (Option<String>, Option<String>) {
            (
                svc.store().get_pr_monitor(first).await.unwrap().last_error,
                svc.store().get_pr_monitor(second).await.unwrap().last_error,
            )
        }
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let (ws2, sibling) = sibling_workspace(&svc, "agent-prmon-sibling").await;
        let (first, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 1)
            .await
            .expect("register");
        let (second, _) = svc
            .pr_monitor_register(&ws2, &sibling, "o", "r", 2)
            .await
            .expect("register");
        let mut completed = first.clone();
        completed.monitor_id = PrMonitorId::new();
        completed.pr_number = 3;
        completed.state = PrMonitorState::Completed;
        completed.last_error = Some("old failure".into());
        assert!(svc.store().insert_pr_monitor(&completed).await.unwrap());
        // PR 1 carries a genuine error from before the pause.
        svc.record_pr_monitor_error(&first, "forge down").await;

        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let ids = (&first.monitor_id, &second.monitor_id);

        // The window opens at T1.
        forge.edit(|s| s.rate_limit_reset_at = Some(now_unix + 600));
        svc.pause_sweeps_for_rate_limit(&sc, "quota").await;
        let t1 = svc.sweep_rate_limit_paused_until().await.unwrap();
        let pause_t1 = expected_pause_error(&svc).await;
        assert_eq!(
            errors(&svc, ids.0, ids.1).await,
            (
                Some(format!("forge down; {pause_t1}")),
                Some(pause_t1.clone())
            )
        );

        // A later reset extends the window to T2: every active row is
        // re-annotated with T2, the genuine error still in front.
        forge.edit(|s| s.rate_limit_reset_at = Some(now_unix + 1800));
        svc.pause_sweeps_for_rate_limit(&sc, "quota").await;
        let t2 = svc.sweep_rate_limit_paused_until().await.unwrap();
        assert!(t2 > t1, "{t2} > {t1}");
        let pause_t2 = expected_pause_error(&svc).await;
        assert_eq!(
            errors(&svc, ids.0, ids.1).await,
            (
                Some(format!("forge down; {pause_t2}")),
                Some(pause_t2.clone())
            )
        );
        for (ws, who) in [(&ws, &owner), (&ws2, &sibling)] {
            let listed = svc.pr_monitor_list_op(ws, Some(who)).await.unwrap();
            for row in listed["monitors"].as_array().unwrap() {
                if row["state"] == json!("active") {
                    assert_eq!(row["pausedUntil"], json!(t2), "{row}");
                } else {
                    assert!(row.get("pausedUntil").is_none(), "{row}");
                }
            }
        }

        // An earlier reset does not move the deadline: nothing is re-stamped.
        forge.edit(|s| s.rate_limit_reset_at = Some(now_unix + 300));
        svc.pause_sweeps_for_rate_limit(&sc, "quota").await;
        assert_eq!(svc.sweep_rate_limit_paused_until().await.unwrap(), t2);
        assert_eq!(
            errors(&svc, ids.0, ids.1).await,
            (Some(format!("forge down; {pause_t2}")), Some(pause_t2))
        );

        let terminal = svc
            .store()
            .get_pr_monitor(&completed.monitor_id)
            .await
            .unwrap();
        assert_eq!(terminal.last_error.as_deref(), Some("old failure"));
    }

    #[tokio::test]
    async fn preview_reads_keep_the_fresh_cache_and_ungated_refresh_contract() {
        let (_db, _root, svc, forge, _ws, _owner) = setup().await;
        let repo = RepoRef::new("o", "r");
        svc.serve_pr(&repo, 42).await.expect("prime fresh cache");
        forge.take_fetched_numbers();
        forge.edit(|s| {
            s.rate_limit_get_pr = true;
            s.rate_limit_remaining = Some(0);
            s.rate_limit_limit = Some(5000);
        });
        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        svc.pause_sweeps_for_rate_limit(&sc, "API rate limit exceeded")
            .await;
        let probes = forge.sub_fetches("rate_limit_status");

        let (_, fetched) = svc.serve_pr(&repo, 42).await.expect("fresh cache survives");
        assert!(!fetched);
        assert!(forge.take_fetched_numbers().is_empty());
        assert!(matches!(
            svc.serve_pr(&repo, 43).await,
            Err(Error::RateLimited(_))
        ));
        assert_eq!(
            forge.take_fetched_numbers(),
            vec![43],
            "on-demand misses remain ungated"
        );

        svc.backdate_pr_cache(svc.pr_cache_max_age() + Duration::from_secs(1));
        assert!(matches!(
            svc.serve_pr(&repo, 42).await,
            Err(Error::RateLimited(_))
        ));
        assert_eq!(
            forge.take_fetched_numbers(),
            vec![42],
            "expired cache must refresh"
        );
        assert_eq!(
            forge.sub_fetches("rate_limit_status"),
            probes,
            "hovers never probe quota"
        );

        forge.edit(|s| s.rate_limit_get_pr = false);
        let (_, fetched) = svc
            .serve_pr(&repo, 43)
            .await
            .expect("later success resumes previews");
        assert!(fetched);
        assert!(
            svc.sweeps_rate_limited().await,
            "one-shot success does not lift the background gate"
        );
        assert_eq!(forge.take_fetched_numbers(), vec![43]);
    }

    /// A quota rejection followed immediately by a healthy probe is not
    /// evidence of recovery: the rejection may be a secondary limit or a
    /// resource the probe cannot measure. Keep the fallback pause instead
    /// of resuming and re-opening it on every tick (intent#5837).
    #[tokio::test]
    async fn a_healthy_probe_contradicting_a_rejection_cannot_lift_its_pause() {
        let (_db, _root, svc, forge, _ws, _owner) = setup().await;
        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        forge.edit(|s| {
            s.rate_limit_remaining = Some(4999);
            s.rate_limit_limit = Some(5000);
            s.rate_limit_reset_at = Some(u64::MAX);
        });
        svc.pause_sweeps_for_rate_limit(&sc, "API rate limit exceeded")
            .await;
        let until = svc.sweep_rate_limit_paused_until().await;
        for _ in 0..2 {
            assert!(svc.maybe_lift_rate_limit_pause(&sc).await.is_none());
            assert_eq!(svc.sweep_rate_limit_paused_until().await, until);
        }
        assert!(
            svc.sweep_rate_limit_remaining().await.unwrap()
                <= crate::rate_limit::RATE_LIMIT_FALLBACK_PAUSE
        );
    }

    #[tokio::test]
    async fn metered_quota_probes_are_shared_across_concurrent_sweeps_and_recovery() {
        let (_db, _root, svc, forge, _ws, _owner) = setup().await;
        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        forge.edit(|s| {
            s.rate_limit_probe_interval = Duration::from_secs(60);
            s.rate_limit_remaining = Some(0);
            s.rate_limit_limit = Some(5000);
        });
        svc.pause_sweeps_for_rate_limit(&sc, "API rate limit exceeded")
            .await;
        let mut calls = tokio::task::JoinSet::new();
        for _ in 0..12 {
            let (svc, sc) = (svc.clone(), sc.clone());
            calls.spawn(async move {
                assert!(svc.maybe_lift_rate_limit_pause(&sc).await.is_none());
                svc.pr_monitor_quota_window(&sc, None).await;
                svc.pause_sweeps_for_rate_limit(&sc, "quota").await;
            });
        }
        while let Some(result) = calls.join_next().await {
            result.expect("probe caller");
        }
        assert_eq!(forge.sub_fetches("rate_limit_status"), 1);

        forge.edit(|s| s.rate_limit_remaining = Some(4500));
        assert!(
            svc.maybe_lift_rate_limit_pause(&sc).await.is_none(),
            "respect the probe interval"
        );
        svc.expire_forge_probe().await;
        assert!(
            svc.maybe_lift_rate_limit_pause(&sc).await.is_some(),
            "a later healthy probe lifts"
        );
        assert_eq!(forge.sub_fetches("rate_limit_status"), 2);
        assert!(!svc.sweeps_rate_limited().await);

        // A cached healthy cadence result cannot lift a NEW rejection.
        svc.pause_sweeps_for_rate_limit(&sc, "secondary rate limit")
            .await;
        assert!(svc.maybe_lift_rate_limit_pause(&sc).await.is_none());
        assert_eq!(forge.sub_fetches("rate_limit_status"), 2);
        assert!(svc.sweeps_rate_limited().await);
    }

    #[tokio::test]
    async fn metered_probe_failures_also_keep_the_shared_probe_interval() {
        let (_db, _root, svc, forge, _ws, _owner) = setup().await;
        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        forge.edit(|s| {
            s.rate_limit_probe_interval = Duration::from_secs(60);
            s.fail_rate_limit_status = true;
        });
        svc.pause_sweeps_for_rate_limit(&sc, "quota").await;
        for _ in 0..3 {
            assert!(svc.maybe_lift_rate_limit_pause(&sc).await.is_none());
            assert!(svc.pr_monitor_quota_window(&sc, None).await.is_none());
        }
        assert_eq!(forge.sub_fetches("rate_limit_status"), 1);
        svc.expire_forge_probe().await;
        assert!(svc.maybe_lift_rate_limit_pause(&sc).await.is_none());
        assert_eq!(forge.sub_fetches("rate_limit_status"), 2);
    }

    #[tokio::test]
    async fn cancelled_metered_probe_keeps_the_interval_and_cannot_claim_recovery() {
        let (_db, _root, svc, forge, _ws, _owner) = setup().await;
        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        forge.edit(|s| {
            s.rate_limit_probe_interval = Duration::from_secs(60);
            s.hang_rate_limit_status = true;
            s.rate_limit_remaining = Some(5_000);
            s.rate_limit_limit = Some(5_000);
        });
        svc.pause_forge_budget_for(Duration::from_secs(300), true)
            .await;

        // Start a recovery probe, then cancel its caller while the network
        // read is pending, as a workspace API evaluation timeout can do.
        // The lift reads the budget row first, so drive it until the probe
        // is in flight.
        let request = tokio::spawn({
            let (svc, sc) = (svc.clone(), sc.clone());
            async move { svc.maybe_lift_rate_limit_pause(&sc).await }
        });
        let deadline =
            std::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
        while forge.sub_fetches("rate_limit_status") < 1 {
            assert!(
                std::time::Instant::now() < deadline,
                "the probe never started"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(!request.is_finished());
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        assert_eq!(forge.sub_fetches("rate_limit_status"), 1);

        forge.edit(|s| s.hang_rate_limit_status = false);
        for _ in 0..3 {
            assert!(svc.maybe_lift_rate_limit_pause(&sc).await.is_none());
        }
        assert!(
            svc.sweeps_rate_limited().await,
            "cancellation is not recovery"
        );
        assert_eq!(forge.sub_fetches("rate_limit_status"), 1);

        svc.expire_forge_probe().await;
        assert!(svc.maybe_lift_rate_limit_pause(&sc).await.is_some());
        assert!(!svc.sweeps_rate_limited().await);
        svc.pr_monitor_quota_window(&sc, None).await;
        assert_eq!(
            forge.sub_fetches("rate_limit_status"),
            2,
            "completed evidence retains its own shared interval"
        );
    }

    /// While paused, each sweep tick spends exactly one quota
    /// `rate_limit` probe and lifts the gate EARLY — before the `reset +
    /// margin` deadline — once the probe reports the quota recovered
    /// (`remaining ≥ max(500, 10% of limit)`): the lifted tick polls right
    /// away, and the pause annotation every active monitor carried (which
    /// the guarded write-back would otherwise keep until its now-stale
    /// deadline aged out) is cleared, so `pausedUntil` / the pause
    /// `lastError` stop being reported. A failing probe, a host without
    /// the signal, or a quota still below the floor keep the deadline: no
    /// forge fetch, rows untouched.
    #[tokio::test]
    async fn a_paused_sweep_probes_once_per_tick_and_lifts_early_once_the_quota_recovered() {
        async fn errors(svc: &Services, ids: &[PrMonitorId]) -> Vec<Option<String>> {
            let mut out = Vec::new();
            for id in ids {
                out.push(svc.store().get_pr_monitor(id).await.unwrap().last_error);
            }
            out
        }
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitor_poll_seconds(30)
            .with_pr_monitor_hourly_request_budget(1500);
        let (ws2, sibling) = sibling_workspace(&svc, "agent-prmon-sibling").await;
        let mut ids = Vec::new();
        for (pr, ws, who) in [(1_u64, &ws, &owner), (2, &ws2, &sibling), (3, &ws, &owner)] {
            let (m, _) = svc
                .pr_monitor_register(ws, who, "o", "r", pr)
                .await
                .expect("register");
            backdate(&svc, &m.monitor_id, &format!("2020-01-01T00:00:0{pr}Z")).await;
            ids.push(m.monitor_id);
        }
        forge.take_fetched_numbers();
        let probes = || forge.sub_fetches("rate_limit_status");
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();

        // The window opens an hour out; the open-gate tick spends its
        // cadence probe (#1), the fetch trips the gate, and the trigger's
        // own probe reads the reset (#2); every active row is stamped.
        forge.edit(|s| {
            s.rate_limit_get_pr = true;
            s.rate_limit_reset_at = Some(now_unix + 3600);
        });
        svc.poll_due_pr_monitors().await;
        assert_eq!(forge.take_fetched_numbers(), vec![1]);
        assert!(svc.sweeps_rate_limited().await, "the gate is paused");
        assert_eq!(probes(), 2);
        let pause_error = expected_pause_error(&svc).await;
        let deadline = svc.sweep_rate_limit_paused_until().await.unwrap();
        assert_eq!(
            errors(&svc, &ids).await,
            vec![Some(pause_error.clone()); 3],
            "every active monitor names the deadline"
        );
        // The forge would answer again; only the probe decides when.
        forge.edit(|s| s.rate_limit_get_pr = false);

        // No `remaining` signal: one probe, deadline kept, no fetch.
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 3, "a paused tick spends exactly one probe");
        assert!(forge.take_fetched_numbers().is_empty());
        assert_eq!(svc.sweep_rate_limit_paused_until().await.unwrap(), deadline);

        // The probe itself failing: deadline kept, no fetch.
        forge.edit(|s| s.fail_rate_limit_status = true);
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 4);
        assert!(forge.take_fetched_numbers().is_empty());
        assert!(svc.sweeps_rate_limited().await);

        // Quota reported but below the floor (499 < max(500, 10% of 5000)).
        forge.edit(|s| {
            s.fail_rate_limit_status = false;
            s.rate_limit_remaining = Some(499);
            s.rate_limit_limit = Some(5_000);
        });
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 5);
        assert!(forge.take_fetched_numbers().is_empty());
        assert_eq!(svc.sweep_rate_limit_paused_until().await.unwrap(), deadline);
        assert_eq!(
            errors(&svc, &ids).await,
            vec![Some(pause_error.clone()); 3],
            "the rows are untouched while the deadline stands"
        );

        // The evidence case: a full window while the deadline is still an
        // hour out → the gate lifts, this very tick polls every monitor,
        // and the persisted annotations are gone.
        forge.edit(|s| s.rate_limit_remaining = Some(5_000));
        svc.poll_pr_monitors().await;
        assert_eq!(probes(), 6);
        assert!(
            svc.sweep_rate_limit_paused_until().await.is_none(),
            "the pause lifted before its deadline"
        );
        let mut fetched = forge.take_fetched_numbers();
        fetched.sort_unstable();
        assert_eq!(fetched, vec![1, 2, 3], "the lifted tick polls right away");
        assert_eq!(errors(&svc, &ids).await, vec![None, None, None]);
        for (ws, who) in [(&ws, &owner), (&ws2, &sibling)] {
            let listed = svc.pr_monitor_list_op(ws, Some(who)).await.unwrap();
            for row in listed["monitors"].as_array().unwrap() {
                assert!(row.get("pausedUntil").is_none(), "{row}");
                assert!(row.get("lastError").is_none(), "{row}");
            }
        }

        // An open gate spends no probes on a FULL sweep: the next tick just
        // polls (the due-sweep's cadence probe is the other test's subject).
        svc.poll_pr_monitors().await;
        assert_eq!(probes(), 6);
        assert_eq!(forge.take_fetched_numbers().len(), 3);
    }

    /// The due-sweep plans its cadence on the tick's one quota probe: with
    /// plenty of quota the hourly-budget cadence stands (every due PR is
    /// polled); with the quota running low the interval stretches so the
    /// projected spend to reset fits the configured share (PRs due on the
    /// budget cadence are no longer due, and even far-overdue ones are
    /// spread across ticks by the fetch cap); a failed probe or a host
    /// without the signal falls back to the hourly-budget formula alone. A
    /// tick that lifted the pause reuses the lift's probe — never two probes
    /// per tick.
    #[tokio::test]
    async fn the_due_sweep_stretches_the_cadence_on_the_remaining_quota() {
        async fn backdate_all(svc: &Services, ids: &[PrMonitorId], at: &str) {
            for id in ids {
                backdate(svc, id, at).await;
            }
        }
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitor_poll_seconds(30)
            .with_pr_monitor_hourly_request_budget(1500)
            .with_pr_monitor_quota_share_percent(50);
        let mut ids = Vec::new();
        for pr in 1_u64..=3 {
            let (m, _) = svc
                .pr_monitor_register(&ws, &owner, "o", "r", pr)
                .await
                .expect("register");
            ids.push(m.monitor_id);
        }
        forge.take_fetched_numbers();
        let probes = || forge.sub_fetches("rate_limit_status");
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        // Ten minutes stale: due on the 30s budget cadence (3 PRs at
        // 1500/h keep the configured 30s), not on a quota-stretched one.
        let ten_minutes_ago = intent_core::iso_from_unix_secs((now_unix - 600).cast_signed());
        let stale = || backdate_all(&svc, &ids, &ten_minutes_ago);

        // Host without the signal (the stub default): one probe, today's
        // formula, every due PR polled.
        stale().await;
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 1, "a due-sweep tick spends exactly one probe");
        assert_eq!(forge.take_fetched_numbers().len(), 3);

        // Plenty of quota: a full window an hour out plans 3 × 3 × 3600 /
        // 2500 = 13s → the 30s tick; the budget cadence stands.
        forge.edit(|s| {
            s.rate_limit_remaining = Some(5_000);
            s.rate_limit_limit = Some(5_000);
            s.rate_limit_reset_at = Some(now_unix + 3600);
        });
        stale().await;
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 2);
        assert_eq!(forge.take_fetched_numbers().len(), 3, "no stretch");

        // Low quota: 20 requests left with an hour to go → half of them
        // cover 3 × 3 × 3600 / 10 = 3240s of polling; ten-minute-stale PRs
        // are not due anymore.
        forge.edit(|s| s.rate_limit_remaining = Some(20));
        stale().await;
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 3);
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "the quota-stretched interval made the stale PRs not due"
        );
        // Far-overdue PRs are due, but the fetch cap (ceil(3 × 30 / 3240)
        // = 1) spreads them across ticks.
        for id in &ids {
            backdate(&svc, id, "2020-01-01T00:00:00Z").await;
        }
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 4);
        assert_eq!(forge.take_fetched_numbers().len(), 1, "one PR per tick");

        // Never below the configured cadence, however much quota is left.
        forge.edit(|s| s.rate_limit_remaining = Some(u64::MAX / 8));
        stale().await;
        svc.poll_due_pr_monitors().await;
        assert_eq!(forge.take_fetched_numbers().len(), 3);

        // The probe failing: the budget formula alone, every due PR polled.
        forge.edit(|s| {
            s.rate_limit_remaining = Some(20);
            s.fail_rate_limit_status = true;
        });
        stale().await;
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 6);
        assert_eq!(
            forge.take_fetched_numbers().len(),
            3,
            "a failed probe falls back to the hourly-budget cadence"
        );
        // A `remaining` without a reset is no projection horizon either.
        forge.edit(|s| {
            s.fail_rate_limit_status = false;
            s.rate_limit_reset_at = None;
        });
        stale().await;
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 7);
        assert_eq!(forge.take_fetched_numbers().len(), 3);

        // A paused tick that lifts the pause plans on the lift's probe: one
        // probe for the tick, and the plenty-of-quota cadence applies.
        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        forge.edit(|s| s.rate_limit_reset_at = Some(now_unix + 3600));
        svc.pause_sweeps_for_rate_limit(&sc, "quota").await;
        assert!(svc.sweeps_rate_limited().await);
        assert_eq!(probes(), 8, "the trigger reads the reset");
        forge.edit(|s| s.rate_limit_remaining = Some(5_000));
        stale().await;
        svc.poll_due_pr_monitors().await;
        assert!(
            svc.sweep_rate_limit_paused_until().await.is_none(),
            "lifted"
        );
        assert_eq!(probes(), 9, "the lift's probe is reused for the cadence");
        assert_eq!(forge.take_fetched_numbers().len(), 3);
    }

    /// A share of the remaining quota that cannot pay for one fetch defers
    /// EVERY poll until the window resets — measured from each tick's probe,
    /// not from `lastPolledAt`: rows older than the reset horizon and
    /// catch-up-marked rows (which bypass the interval) are not fetched
    /// either, and the deferral holds as the horizon shrinks tick after
    /// tick. Each tick still spends its single quota probe, the
    /// catch-up markers survive, and the first tick under a fresh window
    /// polls the stale and catch-up rows.
    #[tokio::test]
    async fn a_zero_budget_defers_every_poll_until_the_window_resets() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitor_poll_seconds(30)
            .with_pr_monitor_hourly_request_budget(1500)
            .with_pr_monitor_quota_share_percent(50);
        let mut ids = Vec::new();
        for pr in 1_u64..=3 {
            let (m, _) = svc
                .pr_monitor_register(&ws, &owner, "o", "r", pr)
                .await
                .expect("register");
            ids.push(m.monitor_id);
        }
        forge.take_fetched_numbers();
        let probes = || forge.sub_fetches("rate_limit_status");
        let marked = || svc.pr_monitor_catch_up.lock().unwrap().len();
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        // Older than the whole reset horizon: an interval anchored on this
        // stamp would already have elapsed.
        let forty_minutes_ago = intent_core::iso_from_unix_secs((now_unix - 2_400).cast_signed());
        for id in &ids {
            backdate(&svc, id, &forty_minutes_ago).await;
        }
        // Idle clocks cannot bypass quota deferral; restart still catches up
        // immediately once the quota gate opens.
        make_workspace_idle(&svc, &ws).await;
        // And catch-up marked, as after a daemon restart.
        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 3);
        assert_eq!(marked(), 3);

        // 2 requests left at 50%: one allowed request cannot cover a fetch.
        forge.edit(|s| {
            s.rate_limit_remaining = Some(2);
            s.rate_limit_limit = Some(5_000);
            s.rate_limit_reset_at = Some(now_unix + 1_800);
        });
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 1, "a deferred tick still spends its one probe");
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "neither the stale anchors nor the catch-up markers are fetched"
        );
        // The horizon shrinks across the following ticks: still deferred.
        forge.edit(|s| s.rate_limit_reset_at = Some(now_unix + 900));
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 2);
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "a shrinking horizon does not make the stale rows due"
        );
        forge.edit(|s| {
            s.rate_limit_remaining = Some(0);
            s.rate_limit_reset_at = Some(now_unix + 60);
        });
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 3);
        assert!(
            forge.take_fetched_numbers().is_empty(),
            "nothing left near the reset: still nothing fetched"
        );
        assert_eq!(marked(), 3, "the catch-up markers survive the deferral");
        for id in &ids {
            let row = svc.store().get_pr_monitor(id).await.unwrap();
            assert_eq!(
                row.last_polled_at.as_deref(),
                Some(forty_minutes_ago.as_str()),
                "a deferred tick stamps nothing"
            );
        }

        // A fresh window: the stale, catch-up rows are polled on the next
        // tick.
        forge.edit(|s| {
            s.rate_limit_remaining = Some(5_000);
            s.rate_limit_reset_at = Some(now_unix + 3_600);
        });
        svc.poll_due_pr_monitors().await;
        assert_eq!(probes(), 4);
        let mut fetched = forge.take_fetched_numbers();
        fetched.sort_unstable();
        assert_eq!(fetched, vec![1, 2, 3]);
        assert_eq!(marked(), 0, "the catch-up polls cleared the markers");
    }

    /// A stale backlog drains WITHIN the quota share, not one PR per tick:
    /// fourteen far-overdue PRs with 6 requests left at 50% and 1800s to
    /// the reset get one fetch (3 requests) before the reset — the planned
    /// 25,200s interval spaces successive fetches 1800s apart, so the ticks
    /// up to the reset fetch exactly one PR however overdue the other
    /// thirteen are (the per-tick cap alone would drain them one per 30s
    /// tick: 14 fetches, 42 requests against an allowance of 3). The
    /// spacing is measured from the newest poll, so the next PR is fetched
    /// once it has elapsed.
    #[tokio::test]
    async fn a_stale_backlog_drains_within_the_quota_share() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitors_max_per_agent(20)
            .with_pr_monitor_poll_seconds(30)
            .with_pr_monitor_hourly_request_budget(1500)
            .with_pr_monitor_quota_share_percent(50);
        for pr in 1_u64..=14 {
            let (m, _) = svc
                .pr_monitor_register(&ws, &owner, "o", "r", pr)
                .await
                .expect("register");
            backdate(&svc, &m.monitor_id, &format!("2020-01-01T00:00:{pr:02}Z")).await;
        }
        forge.take_fetched_numbers();
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        forge.edit(|s| {
            s.rate_limit_remaining = Some(6);
            s.rate_limit_limit = Some(5_000);
            s.rate_limit_reset_at = Some(now_unix + 1_800);
        });

        // Sixty ticks 30s apart span the 1800s to the reset.
        let mut fetched = Vec::new();
        for tick in 0..60 {
            if tick > 0 {
                age_all(&svc, 30).await;
            }
            svc.poll_due_pr_monitors().await;
            fetched.extend(forge.take_fetched_numbers());
        }
        assert_eq!(
            fetched,
            vec![1],
            "the share pays for one fetch before the reset, the oldest PR"
        );
        // 1800s after that poll the spacing has elapsed: the next-oldest
        // PR is fetched.
        age_all(&svc, 30).await;
        svc.poll_due_pr_monitors().await;
        assert_eq!(forge.take_fetched_numbers(), vec![2]);
    }

    /// The early lift clears the annotation even on a monitor the lifted
    /// tick does NOT poll (not due yet): the reconciliation is the bulk
    /// clear, not a side effect of the post-lift poll — and a genuine
    /// error the row carried in front of the annotation survives it.
    #[tokio::test]
    async fn an_early_lift_clears_the_annotation_on_monitors_it_does_not_poll() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitor_poll_seconds(3600)
            .with_pr_monitor_hourly_request_budget(1500);
        let (fresh, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 1)
            .await
            .expect("register");
        let (failing, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 2)
            .await
            .expect("register");
        svc.record_pr_monitor_error(&failing, "forge down").await;
        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        forge.edit(|s| s.rate_limit_reset_at = Some(now_unix + 3600));
        svc.pause_sweeps_for_rate_limit(&sc, "quota").await;
        let pause_error = expected_pause_error(&svc).await;
        let stamped = svc.store().get_pr_monitor(&fresh.monitor_id).await.unwrap();
        assert_eq!(stamped.last_error.as_deref(), Some(pause_error.as_str()));
        forge.take_fetched_numbers();

        // Both rows were polled at registration and the cadence is an hour:
        // the lifted due-sweep has nothing due, yet the annotations go.
        forge.edit(|s| {
            s.rate_limit_remaining = Some(5_000);
            s.rate_limit_limit = Some(5_000);
        });
        svc.poll_due_pr_monitors().await;
        assert!(svc.sweep_rate_limit_paused_until().await.is_none());
        assert!(forge.take_fetched_numbers().is_empty(), "nothing was due");
        let cleared = svc.store().get_pr_monitor(&fresh.monitor_id).await.unwrap();
        assert_eq!(cleared.last_error, None);
        assert_eq!(
            cleared.last_polled_at, stamped.last_polled_at,
            "the clear is not a poll"
        );
        assert_eq!(
            cleared.updated_at, stamped.updated_at,
            "the guard token is untouched"
        );
        let kept = svc
            .store()
            .get_pr_monitor(&failing.monitor_id)
            .await
            .unwrap();
        assert_eq!(kept.last_error.as_deref(), Some("forge down"));
    }

    /// A pause annotation persisted by the previous process outlives the
    /// in-memory gate: boot rehydration, running with an open gate, clears
    /// it from every active row (a genuine error in front survives, a
    /// terminal row is untouched), so the surfaces do not report a pause
    /// the new process is not observing. Rehydration while the gate IS
    /// paused (a transfer import mid-pause) leaves the annotations alone.
    #[tokio::test]
    async fn rehydration_clears_a_persisted_pause_annotation_when_the_gate_is_open() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let (clean, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 1)
            .await
            .expect("register");
        let (failing, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 2)
            .await
            .expect("register");
        svc.record_pr_monitor_error(&failing, "forge down").await;
        let mut completed = clean.clone();
        completed.monitor_id = PrMonitorId::new();
        completed.pr_number = 3;
        completed.state = PrMonitorState::Completed;
        // The previous process stamped a deadline still an hour out.
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            .cast_signed();
        let persisted =
            crate::rate_limit::pause_error(Some(&intent_core::iso_from_unix_secs(now_unix + 3600)));
        completed.last_error = Some(persisted.clone());
        assert!(svc.store().insert_pr_monitor(&completed).await.unwrap());
        assert_eq!(
            svc.store()
                .annotate_active_pr_monitors_pause(&persisted)
                .await
                .unwrap(),
            2
        );
        let errors = |svc: &Services| {
            let ids = [
                clean.monitor_id.clone(),
                failing.monitor_id.clone(),
                completed.monitor_id.clone(),
            ];
            let svc = svc.clone();
            async move {
                let mut out = Vec::new();
                for id in &ids {
                    out.push(svc.store().get_pr_monitor(id).await.unwrap().last_error);
                }
                out
            }
        };
        assert_eq!(
            errors(&svc).await,
            vec![
                Some(persisted.clone()),
                Some(format!("forge down; {persisted}")),
                Some(persisted.clone()),
            ]
        );

        // The new process boots with an open gate.
        assert!(svc.sweep_rate_limit_paused_until().await.is_none());
        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 2);
        assert_eq!(
            errors(&svc).await,
            vec![
                None,
                Some("forge down".to_string()),
                Some(persisted.clone())
            ]
        );
        let listed = svc.pr_monitor_list_op(&ws, Some(&owner)).await.unwrap();
        for row in listed["monitors"].as_array().unwrap() {
            assert!(row.get("pausedUntil").is_none(), "{row}");
        }

        // Rehydrating while the gate is paused keeps the stamps in place.
        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        forge.edit(|s| s.rate_limit_reset_at = Some(now_unix.cast_unsigned() + 3600));
        svc.pause_sweeps_for_rate_limit(&sc, "quota").await;
        let pause_error = expected_pause_error(&svc).await;
        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 2);
        assert_eq!(
            errors(&svc).await,
            vec![
                Some(pause_error.clone()),
                Some(format!("forge down; {pause_error}")),
                Some(persisted),
            ]
        );
    }

    /// intent-hq/intentd#1945 (review r4033765063): a write-back that read
    /// the gate closed BEFORE an early lift lands after the lift's clear —
    /// the clear moves no guard token — carrying the lifted, unexpired
    /// annotation. It must not resurrect it: the row was cleared, so the
    /// landed `lastError` is empty (a genuine error lands alone), and the
    /// next sweep stays clean. Driven deterministically like
    /// [`a_stamp_landing_between_the_gate_read_and_the_write_back_is_kept`]:
    /// the gate is held at what the capture saw while the production clear
    /// is landed ahead of the write-back — to the UPDATE, indistinguishable
    /// from the lift racing in after the gate read.
    #[tokio::test]
    async fn a_stale_pre_lift_capture_landing_after_the_clear_introduces_no_pause() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let (monitor, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 1)
            .await
            .expect("register");
        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        forge.edit(|s| s.rate_limit_reset_at = Some(now_unix + 3600));
        svc.pause_sweeps_for_rate_limit(&sc, "quota").await;
        let pause_error = expected_pause_error(&svc).await;
        let read = |svc: &Services| {
            let store = svc.store().clone();
            let id = monitor.monitor_id.clone();
            async move { store.get_pr_monitor(&id).await.unwrap() }
        };

        // The row image a sweep read mid-pause, and the fetch it completed.
        let in_flight = read(&svc).await;
        assert_eq!(in_flight.last_error.as_deref(), Some(pause_error.as_str()));
        forge.edit(|s| s.conversation_comments = 3);
        let shared = fetch_shared_snapshot(sc.as_ref(), &monitor.repo(), 1)
            .await
            .expect("fetch");

        // The lift's reconciliation lands first; the write-back still
        // captures the closed gate.
        assert_eq!(
            svc.store()
                .clear_active_pr_monitors_pause(Some(&pause_error))
                .await
                .unwrap(),
            1
        );
        assert!(
            svc.sweeps_rate_limited().await,
            "the capture reads the gate closed"
        );
        svc.poll_one_pr_monitor(&in_flight, &shared, None)
            .await
            .expect("the guarded write-back lands");
        let landed = read(&svc).await;
        assert_ne!(landed.updated_at, in_flight.updated_at, "the poll landed");
        assert_ne!(landed.last_snapshot, in_flight.last_snapshot);
        assert_eq!(
            landed.last_error, None,
            "the stale capture does not resurrect the cleared pause"
        );

        // A genuine error captured with the stale annotation lands alone.
        svc.record_pr_monitor_error(&landed, "forge down").await;
        assert_eq!(read(&svc).await.last_error.as_deref(), Some("forge down"));

        // The pause is open (the lift the clear belonged to); the next sweep
        // finds nothing to clear and reports no pause.
        svc.expire_forge_pause().await;
        svc.poll_pr_monitors().await;
        assert_eq!(read(&svc).await.last_error, None);
        let listed = svc.pr_monitor_list_op(&ws, Some(&owner)).await.unwrap();
        let row = &listed["monitors"].as_array().unwrap()[0];
        assert!(row.get("pausedUntil").is_none(), "{row}");
        assert!(row.get("lastError").is_none(), "{row}");
    }

    /// intent-hq/intentd#1945: the PR monitor rows follow the pause on the
    /// budget row — a trigger's pause stamps them, a lift clears them, and
    /// boot clears them only while no pause is in force — each in the write
    /// that moves the pause (`Store::pause_forge_budget`,
    /// `Store::lift_forge_budget_pause`), so no other process's transition
    /// can land between a transition and its annotation write.
    #[tokio::test]
    async fn pause_transitions_carry_their_annotation_write() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let (monitor, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 1)
            .await
            .expect("register");
        let sc: Arc<dyn SourceControl> = Arc::new(forge.clone());
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        forge.edit(|s| s.rate_limit_reset_at = Some(now_unix + 3600));
        let last_error = |svc: &Services| {
            let store = svc.store().clone();
            let id = monitor.monitor_id.clone();
            async move { store.get_pr_monitor(&id).await.unwrap().last_error }
        };

        svc.pause_sweeps_for_rate_limit(&sc, "quota").await;
        let pause_error = expected_pause_error(&svc).await;
        assert_eq!(last_error(&svc).await, Some(pause_error.clone()));

        // Boot while the pause is in force keeps the stamp.
        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 1);
        assert_eq!(last_error(&svc).await, Some(pause_error.clone()));

        forge.edit(|s| {
            s.rate_limit_remaining = Some(5_000);
            s.rate_limit_limit = Some(5_000);
        });
        svc.expire_forge_probe().await;
        assert!(
            svc.maybe_lift_rate_limit_pause(&sc).await.is_some(),
            "the pause lifted"
        );
        assert!(!svc.sweeps_rate_limited().await);
        assert_eq!(last_error(&svc).await, None);

        // Boot with no pause in force strips a stale stamp.
        assert_eq!(
            svc.store()
                .annotate_active_pr_monitors_pause(&pause_error)
                .await
                .unwrap(),
            1
        );
        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 1);
        assert_eq!(last_error(&svc).await, None);
    }

    /// Sibling monitors on one PR count once toward the effective interval
    /// and share the one fetch: two agents each watching the same four PRs
    /// keep the configured 30s cadence and one tick fetches all four.
    #[tokio::test]
    async fn sibling_monitors_on_one_pr_count_once_toward_the_cadence() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitor_poll_seconds(30)
            .with_pr_monitor_hourly_request_budget(1500);
        let (ws2, sibling) = sibling_workspace(&svc, "agent-prmon-sibling").await;
        for pr in 1..=4_u64 {
            for (ws, who) in [(&ws, &owner), (&ws2, &sibling)] {
                let (m, _) = svc
                    .pr_monitor_register(ws, who, "o", "r", pr)
                    .await
                    .expect("register");
                backdate(&svc, &m.monitor_id, "2020-01-01T00:00:00Z").await;
            }
        }
        forge.take_fetched_numbers();

        // 8 monitors, 4 distinct PRs: not stretched (4 × 3 × 3600 / 1500 =
        // 28.8 < 30), so the cap is 4 and every PR is fetched exactly once.
        svc.poll_due_pr_monitors().await;
        assert_eq!(
            forge.take_fetched_numbers(),
            vec![1, 2, 3, 4],
            "one fetch per distinct PR, PR key breaks the anchor tie"
        );
    }

    /// Staggered siblings: two agents watching the same ten PRs, one
    /// sibling stale and the other fresh. A due PR polls BOTH siblings off
    /// the one fetch (aligning their `lastPolledAt`), so over a simulated
    /// stretch the distinct-PR fetch count stays within the hourly budget —
    /// per-monitor freshness would have polled the two siblings on separate
    /// ticks and spent twice the budget.
    #[tokio::test]
    async fn staggered_siblings_share_fetches_and_respect_the_budget() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc
            .with_pr_monitors_max_per_agent(20)
            .with_pr_monitor_poll_seconds(30)
            .with_pr_monitor_hourly_request_budget(1500);
        let (ws2, sibling) = sibling_workspace(&svc, "agent-prmon-sibling").await;
        let fresh_stamp = (time::OffsetDateTime::now_utc() - time::Duration::seconds(50))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        for pr in 1..=10_u64 {
            let (stale, _) = svc
                .pr_monitor_register(&ws, &owner, "o", "r", pr)
                .await
                .expect("register");
            backdate(
                &svc,
                &stale.monitor_id,
                &format!("2020-01-01T00:00:{:02}Z", 10 - pr),
            )
            .await;
            let (fresh, _) = svc
                .pr_monitor_register(&ws2, &sibling, "o", "r", pr)
                .await
                .expect("register sibling");
            backdate(&svc, &fresh.monitor_id, &fresh_stamp).await;
        }
        forge.take_fetched_numbers();
        let started = time::OffsetDateTime::now_utc();

        // 10 distinct PRs → 72s effective interval, cap 5 per tick. The
        // first tick reaches the five stalest PRs and stamps BOTH siblings.
        svc.poll_due_pr_monitors().await;
        assert_eq!(forge.take_fetched_numbers(), vec![10, 9, 8, 7, 6]);
        for row in svc.store().load_active_pr_monitors().await.unwrap() {
            let polled_at = row.last_polled_at.as_deref().and_then(parse_iso).unwrap();
            if row.pr_number >= 6 {
                assert!(polled_at >= started, "PR {} sibling stamped", row.pr_number);
            } else {
                assert!(polled_at < started, "PR {} untouched", row.pr_number);
            }
        }

        // Eight more ticks 30s apart (4.5 simulated minutes in total): the
        // budget allows 1500 × 4.5 / 60 = 112 REST calls = 37 fetches.
        let mut fetches = 5;
        for _ in 0..8 {
            age_all(&svc, 30).await;
            svc.poll_due_pr_monitors().await;
            fetches += forge.take_fetched_numbers().len();
        }
        let per_poll = usize::try_from(PR_MONITOR_REQUESTS_PER_POLL).unwrap();
        assert!(
            fetches * per_poll <= 1500 * 9 * 30 / 3600,
            "{fetches} fetches over 9 ticks exceed the hourly budget"
        );
    }

    /// The pure selection helper: PRs are grouped across siblings (oldest
    /// sibling anchor wins, a `None` anchor sorts oldest), a PR whose only
    /// stale sibling is fresh but catch-up-unattempted is still due, fresh
    /// PRs are skipped, due PRs are ordered oldest anchor then PR key, the
    /// first `cap` are kept, and every monitor on a kept PR is returned in
    /// that order so siblings share one fetch.
    #[test]
    fn select_due_pr_monitors_orders_by_oldest_anchor_and_keeps_siblings() {
        let mk = |pr: i64| PrMonitor {
            monitor_id: PrMonitorId::new(),
            workspace_id: WorkspaceId::from("ws-1"),
            agent_id: AgentId::from("agent-1"),
            repo_owner: "o".into(),
            repo_name: "r".into(),
            pr_number: pr,
            state: PrMonitorState::Active,
            last_snapshot: None,
            baseline_snapshot: None,
            pending_changes: Vec::new(),
            pending_since: None,
            last_change_at: None,
            last_polled_at: None,
            last_error: None,
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
        };
        let now = time::OffsetDateTime::from_unix_timestamp(1_600_000_100).unwrap();
        let at = |secs: i64| {
            Some(time::OffsetDateTime::from_unix_timestamp(1_600_000_000 + secs).unwrap())
        };
        let candidate = |anchor, catch_up, pr| DueCandidate {
            anchor,
            catch_up,
            observed: false,
            interval: time::Duration::ZERO,
            monitor: mk(pr),
        };
        let interval = time::Duration::seconds(60);
        assert!(select_due_pr_monitors(vec![], now, interval, 1).is_empty());
        let candidates = vec![
            candidate(at(30), false, 1),
            candidate(at(10), false, 2),
            // PR 3: a fresh sibling (20s old) plus a sibling whose own
            // anchor is the oldest of all — it drags PR 3 to the front and
            // both PR-3 monitors come along.
            candidate(at(80), false, 3),
            candidate(at(0), false, 3),
            candidate(None, false, 4),
            // PR 5 is fresh but catch-up-unattempted: due regardless.
            candidate(at(90), true, 5),
            // PR 6 is fresh: skipped.
            candidate(at(90), false, 6),
            // PR 7 ties PR 2's anchor: the PR key breaks the tie.
            candidate(at(10), false, 7),
        ];
        let kept = |cap| -> Vec<i64> {
            select_due_pr_monitors(candidates.clone(), now, interval, cap)
                .into_iter()
                .map(|m| m.pr_number)
                .collect()
        };
        assert_eq!(kept(2), vec![4, 3, 3]);
        assert_eq!(kept(usize::MAX), vec![4, 3, 3, 2, 7, 1, 5]);
    }

    #[tokio::test]
    async fn a_forge_error_records_last_error_without_touching_the_baseline() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        let baseline = monitor.last_snapshot.clone();

        forge.edit(|s| s.fail_get_pr = true);
        svc.poll_pr_monitors().await;
        let failed = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(failed.state, PrMonitorState::Active, "the loop survives");
        assert!(failed.last_error.is_some(), "error recorded");
        assert_eq!(failed.last_snapshot, baseline, "baseline untouched");
        assert!(
            !svc.sweeps_rate_limited().await,
            "an ordinary forge error never pauses the rate-limit gate"
        );

        // Recovery clears the error and resumes diffing from that baseline.
        forge.edit(|s| {
            s.fail_get_pr = false;
            s.conversation_comments = 1;
        });
        svc.poll_pr_monitors().await;
        let recovered = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(recovered.last_error.is_none());
        assert!(!recovered.pending_changes.is_empty());
    }

    /// Regression (intentd#1923 re-review, round 2): a snapshot persisted
    /// before `observedAt` existed has UNKNOWN freshness, so it must never
    /// hold a workspace-owned Closed copy off. `last_error == None` is not a
    /// stand-in for "the last poll succeeded": the flush
    /// (`emit_pending_changes`) clears the error while keeping both the
    /// stale snapshot and the failed attempt's `last_polled_at`.
    #[tokio::test]
    async fn a_flushed_legacy_row_never_blocks_a_newer_closed_copy() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        // Forge the pre-upgrade row: open snapshot without `observedAt`, a
        // pending set awaiting its debounced wake, last successful poll T1.
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        let strip = |col: &Option<String>| -> Option<String> {
            let mut v: Value = serde_json::from_str(col.as_deref()?).ok()?;
            v.as_object_mut()?.remove("observedAt");
            serde_json::to_string(&v).ok()
        };
        let (last, baseline) = (strip(&row.last_snapshot), strip(&row.baseline_snapshot));
        assert!(!last.as_deref().unwrap().contains("observedAt"));
        let pending = vec!["conversation comments: 0 → 1".to_string()];
        assert!(svc
            .store()
            .update_pr_monitor_poll(
                &monitor.monitor_id,
                PrMonitorPollUpdate {
                    last_snapshot: last.as_deref(),
                    baseline_snapshot: baseline.as_deref(),
                    pending_changes: &pending,
                    pending_since: Some("2026-01-03T00:00:00Z"),
                    last_change_at: Some("2026-01-03T00:00:00Z"),
                    last_polled_at: Some("2026-01-03T00:00:00Z"),
                    last_error: None,
                    updated_at: &now_iso(),
                    expected_updated_at: &row.updated_at,
                },
            )
            .await
            .unwrap());

        // The PR closes at T2; the hover fold writes the workspace copy.
        let closed_copy = PullRequestInfo {
            id: "42".into(),
            number: 42,
            url: "https://github.com/o/r/pull/42".into(),
            title: "Add thing".into(),
            status: PullRequestStatus::Closed,
            created_at: String::new(),
            updated_at: "2026-01-04T00:00:00Z".into(),
            base_ref: None,
            head_ref: None,
            head_sha: None,
            author: None,
            mergeable: None,
            mergeable_state: None,
            is_draft: None,
            is_in_merge_queue: None,
        };

        // T3: a failed poll advances `last_polled_at` past T2 with an error.
        forge.edit(|s| s.fail_get_pr = true);
        svc.poll_pr_monitors().await;
        let errored = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(errored.last_error.is_some());
        assert_eq!(
            fold_monitor_pr_signals(std::slice::from_ref(&errored), &[&closed_copy]),
            MonitorPrSignals::default(),
            "under a recorded error the legacy row yields to the copy"
        );

        // The flush delivers the pending set and clears `last_error` while
        // keeping the stale snapshot and the failed attempt's poll time.
        assert!(svc
            .pr_monitor_flush(&ws, &monitor.monitor_id)
            .await
            .unwrap());
        let flushed = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(flushed.last_error.is_none());
        assert!(flushed.pending_changes.is_empty());
        assert_eq!(flushed.last_polled_at, errored.last_polled_at);
        assert_eq!(flushed.last_snapshot, errored.last_snapshot);
        assert_eq!(
            fold_monitor_pr_signals(std::slice::from_ref(&flushed), &[&closed_copy]),
            MonitorPrSignals::default(),
            "a flushed legacy row still yields to the newer closed copy"
        );
    }

    #[tokio::test]
    async fn rehydration_resumes_active_monitors_and_delivers_downtime_changes_immediately() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        // A window that would suppress the wake if debounce still applied.
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        // The PR moves while the daemon is "down", then the daemon boots.
        forge.edit(|s| s.approvals.push("reviewer".into()));
        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 1);
        svc.poll_pr_monitors().await;

        let text = owner_messages(&svc, &owner).await;
        assert!(
            text.contains("[PR monitor o/r#42]"),
            "the catch-up wake fires without debounce: {text}"
        );
        let drained = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(drained.pending_changes.is_empty());

        // Debounce applies again from the next change onward.
        forge.edit(|s| s.conversation_comments = 1);
        svc.poll_pr_monitors().await;
        let held = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(!held.pending_changes.is_empty(), "held for the window");
        assert_eq!(
            owner_messages(&svc, &owner)
                .await
                .matches("[PR monitor o/r#42]")
                .count(),
            1,
            "no second wake yet"
        );
    }

    /// Restart catch-up only fires on a NON-EMPTY net diff: downtime churn
    /// that reverted before the daemon came back nets to nothing pending,
    /// so the first post-restart poll stays silent.
    #[tokio::test]
    async fn rehydration_catch_up_stays_silent_when_the_net_diff_is_empty() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        // Churn lands and reverts across two polls, then the daemon
        // "restarts": the net diff against the emit baseline is empty.
        forge.edit(|s| s.conversation_comments = 2);
        svc.poll_pr_monitors().await;
        forge.edit(|s| s.conversation_comments = 0);
        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 1);
        svc.poll_pr_monitors().await;

        assert!(
            !owner_messages(&svc, &owner).await.contains("PR monitor"),
            "no catch-up wake for a net-empty diff"
        );
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(row.pending_changes.is_empty());
        assert!(row.pending_since.is_none());
    }

    /// The upgrade path: a pre-coalescing row carries an accumulated
    /// pending log, and the migration backfills `baseline_snapshot =
    /// last_snapshot` — so the first recomputing poll would find an empty
    /// net diff and silently discard the wake awaiting delivery. Boot
    /// rehydration must deliver that legacy set as-is instead.
    #[tokio::test]
    async fn rehydration_delivers_a_legacy_pending_set_the_recompute_would_drop() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        // Forge a post-migration legacy row: an accumulated log that the
        // (baseline == last_snapshot) recompute cannot reproduce.
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        let legacy = vec![
            "check build: pending → failed".to_string(),
            "check build: failed → passed".to_string(),
        ];
        assert!(svc
            .store()
            .update_pr_monitor_poll(
                &monitor.monitor_id,
                PrMonitorPollUpdate {
                    last_snapshot: row.last_snapshot.as_deref(),
                    baseline_snapshot: row.last_snapshot.as_deref(),
                    pending_changes: &legacy,
                    pending_since: Some(&now_iso()),
                    last_change_at: Some(&now_iso()),
                    last_polled_at: row.last_polled_at.as_deref(),
                    last_error: None,
                    updated_at: &now_iso(),
                    expected_updated_at: &row.updated_at,
                },
            )
            .await
            .unwrap());

        // Boot: the legacy set is delivered by rehydration itself, before
        // any poll gets a chance to recompute it away.
        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 1);
        let text = owner_messages(&svc, &owner).await;
        assert!(
            text.contains("check build: failed → passed"),
            "the legacy accumulated lines are delivered, not dropped: {text}"
        );

        // The first poll then finds nothing pending and stays silent.
        svc.poll_pr_monitors().await;
        let drained = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(drained.pending_changes.is_empty());
        assert_eq!(
            owner_messages(&svc, &owner)
                .await
                .matches("[PR monitor o/r#42]")
                .count(),
            1,
            "exactly one wake: the legacy delivery"
        );
    }

    /// Strip the ejection-tracking fields from a monitor's persisted
    /// snapshot columns, forging a row written before the upgrade.
    async fn strip_ejection_tracking(svc: &Services, id: &PrMonitorId) {
        let row = svc.store().get_pr_monitor(id).await.unwrap();
        let strip = |col: &Option<String>| -> Option<String> {
            let mut v: Value = serde_json::from_str(col.as_deref()?).ok()?;
            let obj = v.as_object_mut()?;
            obj.remove("ejectionTracked");
            obj.get_mut("requirements")?
                .as_object_mut()?
                .remove("mergeQueueEjection");
            serde_json::to_string(&v).ok()
        };
        let (last, baseline) = (strip(&row.last_snapshot), strip(&row.baseline_snapshot));
        assert!(svc
            .store()
            .update_pr_monitor_poll(
                id,
                PrMonitorPollUpdate {
                    last_snapshot: last.as_deref(),
                    baseline_snapshot: baseline.as_deref(),
                    pending_changes: &row.pending_changes,
                    pending_since: row.pending_since.as_deref(),
                    last_change_at: row.last_change_at.as_deref(),
                    last_polled_at: row.last_polled_at.as_deref(),
                    last_error: None,
                    updated_at: &now_iso(),
                    expected_updated_at: &row.updated_at,
                },
            )
            .await
            .unwrap());
    }

    /// Rewrite a monitor's persisted snapshot columns into the encoding used
    /// before skipped checks were told apart: no `skippedTracked` marker, no
    /// `skipped` count, and every skipped check recorded as `passed`.
    async fn forge_pre_skipped_encoding(svc: &Services, id: &PrMonitorId) {
        let row = svc.store().get_pr_monitor(id).await.unwrap();
        let legacy = |col: &Option<String>| -> Option<String> {
            let mut v: Value = serde_json::from_str(col.as_deref()?).ok()?;
            v.as_object_mut()?.remove("skippedTracked");
            let checks = v["requirements"]["checks"].as_object_mut()?;
            let skipped = checks.remove("skipped")?.as_i64()?;
            let passed = checks["passed"].as_i64()?;
            checks.insert("passed".into(), json!(passed + skipped));
            for item in checks.get_mut("items")?.as_array_mut()? {
                if item["status"] == "skipped" {
                    item["status"] = json!("passed");
                }
            }
            serde_json::to_string(&v).ok()
        };
        let (last, baseline) = (legacy(&row.last_snapshot), legacy(&row.baseline_snapshot));
        assert!(
            last.is_some() && baseline.is_some(),
            "both columns rewritten"
        );
        assert!(svc
            .store()
            .update_pr_monitor_poll(
                id,
                PrMonitorPollUpdate {
                    last_snapshot: last.as_deref(),
                    baseline_snapshot: baseline.as_deref(),
                    pending_changes: &row.pending_changes,
                    pending_since: row.pending_since.as_deref(),
                    last_change_at: row.last_change_at.as_deref(),
                    last_polled_at: row.last_polled_at.as_deref(),
                    last_error: None,
                    updated_at: &now_iso(),
                    expected_updated_at: &row.updated_at,
                },
            )
            .await
            .unwrap());
    }

    /// The upgrade path for skipped checks: a baseline persisted before them
    /// recorded `coverage-all` as `passed`. The first post-upgrade poll sees
    /// it as `skipped` and must re-encode the baseline silently; a later real
    /// `passed → skipped` transition is still reported.
    #[tokio::test]
    async fn a_pre_upgrade_baseline_adopts_skipped_checks_silently() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(MIN_PR_MONITOR_DEBOUNCE_SECONDS);
        let check = |name: &str, state: CheckState| RollupCheck {
            name: name.into(),
            kind: RollupCheckKind::CheckRun,
            state,
            is_required: false,
            url: None,
            started_at: None,
        };
        forge.edit(|s| {
            s.checks = vec![
                check("build", CheckState::Success),
                check("coverage-all", CheckState::Skipped),
                check("lint", CheckState::Success),
            ];
        });
        let monitor = register(&svc, &ws, &owner).await;
        forge_pre_skipped_encoding(&svc, &monitor.monitor_id).await;

        forge.edit(|s| s.mergeable_state = "clean".into());
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            !row.pending_changes.iter().any(|c| c.contains("skipped")),
            "the legacy encoding is adopted, not reported: {:?}",
            row.pending_changes
        );
        let baseline: PrMonitorSnapshot =
            serde_json::from_str(row.baseline_snapshot.as_deref().unwrap()).unwrap();
        assert!(baseline.skipped_tracked);
        assert_eq!(
            (
                baseline.requirements.checks.passed,
                baseline.requirements.checks.skipped
            ),
            (2, 1)
        );

        forge.edit(|s| s.checks[2].state = CheckState::Skipped);
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            row.pending_changes
                .iter()
                .any(|c| c == "check lint: passed → skipped"),
            "a real transition after adoption is reported: {:?}",
            row.pending_changes
        );
    }

    /// A check first seen already skipped on an unchanged head is silent,
    /// like one first seen passing, but it must still be adopted into the
    /// emit baseline so its later removal or required-flag flip reports.
    #[tokio::test]
    async fn a_check_first_seen_skipped_is_adopted_into_the_baseline() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(MIN_PR_MONITOR_DEBOUNCE_SECONDS);
        let monitor = register(&svc, &ws, &owner).await;
        let skipped = |name: &str| RollupCheck {
            name: name.into(),
            kind: RollupCheckKind::CheckRun,
            state: CheckState::Skipped,
            is_required: false,
            url: None,
            started_at: None,
        };
        forge.edit(|s| {
            s.checks.push(skipped("coverage-all"));
            s.checks.push(skipped("coverage-e2e"));
        });
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            row.pending_changes.is_empty(),
            "checks first seen skipped are silent: {:?}",
            row.pending_changes
        );

        forge.edit(|s| {
            s.checks.retain(|c| c.name != "coverage-all");
            s.checks
                .iter_mut()
                .find(|c| c.name == "coverage-e2e")
                .unwrap()
                .is_required = true;
        });
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            row.pending_changes
                .iter()
                .any(|c| c == "check removed: coverage-all"),
            "{:?}",
            row.pending_changes
        );
        assert!(
            row.pending_changes
                .iter()
                .any(|c| c == "check coverage-e2e is now required to merge"),
            "{:?}",
            row.pending_changes
        );
    }

    /// The upgrade path for ejection tracking: a baseline persisted before
    /// `mergeQueueEjection` existed carries no event, so the first
    /// post-upgrade poll would misread whatever HISTORICAL removal event the
    /// probe reports as news and emit a false wake. The poll must adopt the
    /// event into the pre-upgrade baseline silently; only a LATER event (new
    /// `at`) is reportable.
    #[tokio::test]
    async fn a_pre_upgrade_baseline_adopts_a_historical_ejection_silently() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(MIN_PR_MONITOR_DEBOUNCE_SECONDS);
        let monitor = register(&svc, &ws, &owner).await;
        strip_ejection_tracking(&svc, &monitor.monitor_id).await;

        // The PR was ejected long before the upgrade: the probe reports the
        // stale event on the first post-upgrade poll.
        forge.edit(|s| {
            s.merge_queue_removal = Some(intent_sourcecontrol::MergeQueueRemoval {
                at: "2020-01-01T00:00:00Z".into(),
                reason: Some("failed_checks".into()),
            });
        });
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            !row.pending_changes
                .iter()
                .any(|c| c.contains("merge queue")),
            "the historical event is adopted, not reported: {:?}",
            row.pending_changes
        );
        assert!(
            !owner_messages(&svc, &owner).await.contains("PR monitor"),
            "no false post-upgrade wake"
        );

        // A NEW ejection after adoption is real news: it enters the pending
        // set (the debounce window then carries it to the wake as usual).
        forge.edit(|s| {
            s.merge_queue_removal = Some(intent_sourcecontrol::MergeQueueRemoval {
                at: "2026-02-03T04:05:06Z".into(),
                reason: Some("failed_checks".into()),
            });
        });
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            row.pending_changes
                .iter()
                .any(|c| c == "removed from the merge queue (failed checks)"),
            "a post-adoption ejection is reportable: {:?}",
            row.pending_changes
        );
    }

    /// A transient merge-requirements probe failure after an ejection was
    /// observed must not read as "no ejection": the pending line survives
    /// the degraded poll, reaches the wake exactly once, and does not
    /// re-report after the probe recovers with the same event.
    #[tokio::test]
    async fn a_degraded_probe_holds_an_observed_ejection_until_the_wake() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        forge.edit(|s| {
            s.merge_queue_removal = Some(intent_sourcecontrol::MergeQueueRemoval {
                at: "2026-01-02T03:04:05Z".into(),
                reason: Some("failed_checks".into()),
            });
        });
        svc.poll_pr_monitors().await;

        // The probe degrades (get_pr still answers): the observed event
        // must survive the recompute instead of emptying the pending set.
        forge.edit(|s| s.fail_merge_requirements = true);
        svc.poll_pr_monitors().await;
        let held = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            held.pending_changes
                .iter()
                .any(|c| c == "removed from the merge queue (failed checks)"),
            "the ejection line survives the degraded probe: {:?}",
            held.pending_changes
        );

        // Recovery reports the SAME event: still pending, not duplicated.
        forge.edit(|s| s.fail_merge_requirements = false);
        svc.poll_pr_monitors().await;
        let recovered = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(
            recovered
                .pending_changes
                .iter()
                .filter(|c| c.contains("merge queue"))
                .count(),
            1,
            "one ejection line, no duplicate: {:?}",
            recovered.pending_changes
        );

        // The window closes: the wake carries the ejection exactly once.
        let svc = svc.with_pr_monitor_debounce_seconds(MIN_PR_MONITOR_DEBOUNCE_SECONDS);
        let stale = now_iso();
        assert!(svc
            .store()
            .update_pr_monitor_poll(
                &monitor.monitor_id,
                PrMonitorPollUpdate {
                    last_snapshot: recovered.last_snapshot.as_deref(),
                    baseline_snapshot: recovered.baseline_snapshot.as_deref(),
                    pending_changes: &recovered.pending_changes,
                    pending_since: Some("2020-01-01T00:00:00Z"),
                    last_change_at: Some("2020-01-01T00:00:00Z"),
                    last_polled_at: Some(&stale),
                    last_error: None,
                    updated_at: &stale,
                    expected_updated_at: &recovered.updated_at,
                },
            )
            .await
            .unwrap());
        svc.poll_pr_monitors().await;
        let text = owner_messages(&svc, &owner).await;
        assert_eq!(
            text.matches("removed from the merge queue (failed checks)")
                .count(),
            1,
            "the held event reaches the wake exactly once: {text}"
        );

        // Post-wake polls with the same event stay quiet.
        svc.poll_pr_monitors().await;
        let text = owner_messages(&svc, &owner).await;
        assert_eq!(
            text.matches("removed from the merge queue (failed checks)")
                .count(),
            1,
            "no re-report after the wake: {text}"
        );
    }

    /// A merge-queue ejection is news on the very next poll, even when that
    /// poll reuses the previous full fetch: GitHub leaves `updatedAt` alone
    /// on queue movement, so the fingerprint is unchanged and only the
    /// folded observation sees the removal. Waiting for the next FULL fetch
    /// let a re-queue land first, and the ejection was then suppressed as
    /// superseded (intent-hq/intent#7523). A removal that records a merge
    /// is still never an ejection.
    #[tokio::test]
    async fn a_cheap_poll_reports_a_merge_queue_ejection() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        forge.edit(|s| {
            s.folded = Some(FoldedRead::default());
            s.in_merge_queue = Some(true);
            s.merge_queue_entry = Some(intent_sourcecontrol::MergeQueueEntry {
                position: 1,
                queue_size: Some(1),
                state: Some("awaiting_checks".into()),
                enqueued_at: Some("2026-10-21T13:10:00Z".into()),
                estimated_time_to_merge: None,
                failed_check: None,
            });
        });
        let monitor = register(&svc, &ws, &owner).await;
        svc.poll_pr_monitors().await;
        let _ = svc
            .pr_monitor_flush(&ws, &monitor.monitor_id)
            .await
            .unwrap();

        let eject = |reason: &str| {
            let removal = intent_sourcecontrol::MergeQueueRemoval {
                at: "2026-10-21T13:18:28Z".into(),
                reason: Some(reason.into()),
            };
            move |s: &mut ForgeState| {
                s.in_merge_queue = Some(false);
                s.merge_queue_entry = None;
                s.merge_queue_removal = Some(removal);
            }
        };
        let poll_cheaply = async |reason: &str| {
            forge.edit_quiet(eject(reason));
            let rules_before = forge.sub_fetches("branch_rules");
            svc.poll_pr_monitors().await;
            assert_eq!(
                forge.sub_fetches("branch_rules"),
                rules_before,
                "the poll reused the previous full fetch: {:?}",
                forge_reads(&forge)
            );
            svc.store()
                .get_pr_monitor(&monitor.monitor_id)
                .await
                .unwrap()
                .pending_changes
        };

        let merged = poll_cheaply("merged").await;
        assert!(
            !merged
                .iter()
                .any(|c| c.starts_with("removed from the merge queue")),
            "a merge-recording removal is no ejection: {merged:?}"
        );
        let _ = svc
            .pr_monitor_flush(&ws, &monitor.monitor_id)
            .await
            .unwrap();
        forge.edit_quiet(|s| {
            s.in_merge_queue = Some(true);
            s.merge_queue_removal = None;
        });
        svc.poll_pr_monitors().await;
        let _ = svc
            .pr_monitor_flush(&ws, &monitor.monitor_id)
            .await
            .unwrap();

        let ejected = poll_cheaply("failed_checks").await;
        assert!(
            ejected
                .iter()
                .any(|c| c == "removed from the merge queue (failed checks)"),
            "the cheap poll reports the ejection: {ejected:?}"
        );
    }

    /// intent-hq/intent#7523 regression: the PR was ejected (13:18:28Z) and
    /// re-queued (13:21:58Z) before the monitor first observed the ejection.
    /// The stale event predates the current queue entry, so it is adopted as
    /// history and never reported — not even once a later poll loses the
    /// queue state — while a later ejection is still news.
    #[tokio::test]
    async fn an_ejection_older_than_the_current_queue_entry_is_not_reported() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;

        let stale = intent_sourcecontrol::MergeQueueRemoval {
            at: "2026-10-21T13:18:28Z".into(),
            reason: Some("failed_checks".into()),
        };
        forge.edit(|s| {
            s.merge_queue_removal = Some(stale.clone());
            s.in_merge_queue = Some(true);
            s.merge_queue_entry = Some(intent_sourcecontrol::MergeQueueEntry {
                position: 1,
                queue_size: Some(1),
                state: Some("awaiting_checks".into()),
                enqueued_at: Some("2026-10-21T13:21:58Z".into()),
                estimated_time_to_merge: None,
                failed_check: None,
            });
        });
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            row.pending_changes
                .iter()
                .any(|c| c == "entered the merge queue"),
            "the re-queue itself is observed: {:?}",
            row.pending_changes
        );
        assert!(
            !row.pending_changes
                .iter()
                .any(|c| c.starts_with("removed from the merge queue")),
            "the superseded ejection is not reported: {:?}",
            row.pending_changes
        );
        let last: PrMonitorSnapshot =
            serde_json::from_str(row.last_snapshot.as_deref().unwrap()).unwrap();
        assert_eq!(
            last.requirements
                .merge_queue_ejection
                .as_ref()
                .map(|e| e.at.as_str()),
            Some(stale.at.as_str()),
            "the stale event stays in the snapshot as history"
        );

        // The decision persists once the queue state is lost before the
        // wake: a degraded probe (the event is held, the queue state is
        // not), then the PR leaving the queue with the stale event still
        // the latest.
        let assert_no_stale_line = |row: &PrMonitor, when: &str| {
            assert!(
                !row.pending_changes
                    .iter()
                    .any(|c| c.starts_with("removed from the merge queue")),
                "{when}: the superseded ejection stays unreported: {:?}",
                row.pending_changes
            );
        };
        forge.edit(|s| s.fail_merge_requirements = true);
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_no_stale_line(&row, "degraded probe");
        forge.edit(|s| {
            s.fail_merge_requirements = false;
            s.in_merge_queue = None;
            s.merge_queue_entry = None;
        });
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_no_stale_line(&row, "left the queue");

        // The queue ejects the PR again: a NEW event, after the entry, is
        // reported.
        forge.edit(|s| {
            s.merge_queue_removal = Some(intent_sourcecontrol::MergeQueueRemoval {
                at: "2026-10-21T13:30:00Z".into(),
                reason: Some("failed_checks".into()),
            });
            s.in_merge_queue = None;
            s.merge_queue_entry = None;
        });
        svc.poll_pr_monitors().await;
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(
            row.pending_changes
                .iter()
                .any(|c| c == "removed from the merge queue (failed checks)"),
            "a fresh ejection is still reported: {:?}",
            row.pending_changes
        );
    }

    #[tokio::test]
    async fn rehydration_cancels_monitors_whose_owner_is_gone() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        svc.store()
            .set_agent_session_status(&ws, &owner, AgentStatus::Deleted, false, &now_iso(), None)
            .await
            .expect("delete owner");

        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 0);
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(row.state, PrMonitorState::Cancelled);
    }

    /// Retire sweep (`ws.agent.retire`): the retiring agent's ACTIVE PR
    /// monitors are cancelled with NO wake notice (the owner retired itself
    /// and is inert); a sibling agent's monitor survives, and
    /// `agent.restore` does NOT resurrect the cancelled monitor.
    #[tokio::test]
    async fn retire_cancels_active_pr_monitors_without_waking_the_owner() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        let sibling = second_agent(&svc, &ws, "agent-sibling").await;
        let sibling_monitor = svc
            .pr_monitor_register(&ws, &sibling, "o", "r", 7)
            .await
            .expect("sibling register")
            .0;

        let res = svc
            .agent_retire_op(owner.clone(), None, None)
            .await
            .expect("retire");
        assert_eq!(res["success"], json!(true));

        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(row.state, PrMonitorState::Cancelled);
        let row = svc
            .store()
            .get_pr_monitor(&sibling_monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(row.state, PrMonitorState::Active, "sibling untouched");
        // NO wake notice for the retired owner (contrast `pr.unmonitor`'s
        // app-path notify and the archive sweep's notice).
        assert!(
            !owner_messages(&svc, &owner).await.contains("PR monitor"),
            "no cancellation wake for the retired owner"
        );

        // Restore does NOT resurrect: the row stays cancelled and boot
        // rehydration resumes only the sibling's active monitor.
        svc.agent_restore_op(owner.clone(), None)
            .await
            .expect("restore");
        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 1);
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(row.state, PrMonitorState::Cancelled);
    }

    /// Restart backstop: boot rehydration cancels active monitors whose
    /// owner is soft-retired — a crash window could have missed the
    /// retire-time sweep ([`Services::cancel_agent_pr_monitors`]).
    #[tokio::test]
    async fn rehydration_cancels_monitors_of_retired_owner() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        assert!(svc
            .store()
            .set_agent_session_retired_at(&ws, &owner, Some(&now_iso()), &now_iso())
            .await
            .unwrap());

        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 0);
        let row = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(row.state, PrMonitorState::Cancelled);
    }

    /// The MCP/wire op surface: `pr.monitor` defaults the repo to the
    /// workspace's own, `pr.monitors` projects the list-surface fields the FE
    /// hover needs, and `pr.unmonitor` resolves the caller's monitor by
    /// `(repo, prNumber)`.
    #[tokio::test]
    async fn monitor_ops_resolve_the_workspace_repo_and_project_the_list_payload() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;

        // No `repo` override → the workspace's own `o/r`.
        let started = svc
            .pr_monitor_start_op(&ws, &owner, 42, None)
            .await
            .expect("start");
        assert_eq!(started["ok"], json!(true));
        assert_eq!(started["monitor"]["repo"], json!("o/r"));
        assert_eq!(started["monitor"]["state"], json!("active"));
        assert_eq!(started["requirements"]["state"], json!("open"));

        // An accumulated (undelivered) change surfaces on the list payload.
        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        forge.edit(|s| s.conversation_comments = 1);
        svc.poll_pr_monitors().await;

        let listed = svc
            .pr_monitor_list_op(&ws, Some(&owner))
            .await
            .expect("list");
        let rows = listed["monitors"].as_array().expect("array");
        assert_eq!(rows.len(), 1, "one monitor: {listed}");
        let row = &rows[0];
        assert_eq!(row["prNumber"], json!(42));
        assert_eq!(row["title"], json!("Add thing"));
        assert_eq!(row["url"], json!("https://github.com/o/r/pull/42"));
        assert_eq!(row["hasPendingChanges"], json!(true));
        assert!(row["lastChangeAt"].is_string(), "{row}");
        assert_eq!(row["lastSnapshot"]["state"], json!("open"));
        assert_eq!(row["lastSnapshot"]["checks"]["total"], json!(1));
        assert_eq!(row["lastSnapshot"]["approvals"]["needed"], json!(1));
        // Workspace-scoped view sees the same row.
        let ws_view = svc.pr_monitor_list_op(&ws, None).await.expect("ws list");
        assert_eq!(ws_view["monitors"].as_array().map(Vec::len), Some(1));

        // Flush delivers the held wake now; a second flush is a no-op.
        let monitor_id = PrMonitorId::from(row["monitorId"].as_str().unwrap());
        assert_eq!(
            svc.pr_monitor_flush_op(&ws, &monitor_id, false)
                .await
                .unwrap(),
            json!({ "ok": true, "flushed": true })
        );
        assert_eq!(
            svc.pr_monitor_flush_op(&ws, &monitor_id, false)
                .await
                .unwrap(),
            json!({ "ok": true, "flushed": false })
        );

        // `pr.unmonitor` resolves by (repo, prNumber) and drops the row from
        // the list surfaces; a second call reports NotFound.
        let stopped = svc
            .pr_monitor_stop_op(&ws, &owner, 42, Some("o/r".into()))
            .await
            .expect("stop");
        assert_eq!(stopped["monitor"]["state"], json!("cancelled"));
        assert_eq!(
            svc.pr_monitor_list_op(&ws, Some(&owner)).await.unwrap(),
            json!({ "monitors": [] })
        );
        let err = svc
            .pr_monitor_stop_op(&ws, &owner, 42, None)
            .await
            .expect_err("no active monitor");
        assert!(err.to_string().contains("no active monitor"), "{err}");
    }

    /// `prMonitor.cancel` (the FE path, no agent caller) notifies the owner.
    #[tokio::test]
    async fn cancel_by_id_op_notifies_the_owning_agent() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        let out = svc
            .pr_monitor_cancel_by_id_op(&ws, &monitor.monitor_id)
            .await
            .expect("cancel");
        assert_eq!(out["monitor"]["state"], json!("cancelled"));
        assert!(owner_messages(&svc, &owner)
            .await
            .contains("cancelled from the app"));
    }

    /// Idle-visibility gating: the `waitingOnPrMonitors` stamp applied by
    /// every `agent:idle` emit site carries the owner's ACTIVE monitors only
    /// — light `{ monitorId, repo, prNumber, title? }` metadata, no
    /// requirements/pendingChanges — and is omitted entirely (never `[]`)
    /// when the agent owns no active monitor. Mirrors
    /// `annotate_waiting_on_hooks_stamps_only_when_active_hooks_exist` in
    /// `hook_manager.rs`.
    #[tokio::test]
    async fn annotate_waiting_on_pr_monitors_stamps_only_when_active_monitors_exist() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        // No monitors at all: nothing stamped.
        let mut data = json!({ "agentId": owner.0 });
        let stamped = svc.annotate_waiting_on_pr_monitors(&owner, &mut data).await;
        assert!(stamped.is_empty());
        assert!(
            data.get("waitingOnPrMonitors").is_none(),
            "field omitted when no active monitors: {data}"
        );

        // An active monitor stamps the light entry.
        let monitor = register(&svc, &ws, &owner).await;
        let mut data = json!({ "agentId": owner.0 });
        let stamped = svc.annotate_waiting_on_pr_monitors(&owner, &mut data).await;
        assert_eq!(stamped.len(), 1);
        let entry = &data["waitingOnPrMonitors"][0];
        assert_eq!(entry["monitorId"], json!(monitor.monitor_id));
        assert_eq!(entry["repo"], json!("o/r"));
        assert_eq!(entry["prNumber"], json!(42));
        assert_eq!(entry["title"], json!("Add thing"), "{entry}");
        // Payloads stay light: no requirements/pendingChanges.
        assert!(entry.get("lastSnapshot").is_none());
        assert!(entry.get("pendingChanges").is_none());

        // A cancelled monitor is not active: nothing stamped.
        svc.pr_monitor_cancel(&ws, &monitor.monitor_id, Some(&owner))
            .await
            .expect("cancel");
        let mut data = json!({ "agentId": owner.0 });
        svc.annotate_waiting_on_pr_monitors(&owner, &mut data).await;
        assert!(
            data.get("waitingOnPrMonitors").is_none(),
            "cancelled monitors never stamp: {data}"
        );

        // Another agent's idle is unaffected by this owner's monitors.
        register(&svc, &ws, &owner).await;
        let other = AgentId::from("agent-other");
        let mut data = json!({ "agentId": other.0 });
        svc.annotate_waiting_on_pr_monitors(&other, &mut data).await;
        assert!(data.get("waitingOnPrMonitors").is_none());
    }

    /// Workspace-batched variant used by `agent.list`/`agent.diagnostics`:
    /// one query groups active monitors by owning agent, and an agent with
    /// none is absent from the map.
    #[tokio::test]
    async fn active_pr_monitors_by_agent_groups_by_owner() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        assert!(svc.active_pr_monitors_by_agent(&ws).await.is_empty());

        let monitor = register(&svc, &ws, &owner).await;
        let by_agent = svc.active_pr_monitors_by_agent(&ws).await;
        assert_eq!(by_agent.len(), 1);
        let entries = &by_agent[&owner.0];
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["monitorId"], json!(monitor.monitor_id));

        svc.pr_monitor_cancel(&ws, &monitor.monitor_id, Some(&owner))
            .await
            .expect("cancel");
        assert!(svc.active_pr_monitors_by_agent(&ws).await.is_empty());
    }

    /// The per-turn snapshot's `prMonitors` labels: active monitors only, with
    /// the pending-changes marker while a debounced emit is accumulating.
    #[tokio::test]
    async fn snapshot_labels_cover_active_monitors_and_mark_pending_changes() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        assert!(svc.active_pr_monitor_labels(&owner).await.is_empty());

        let svc = svc.with_pr_monitor_debounce_seconds(3600);
        let monitor = register(&svc, &ws, &owner).await;
        assert_eq!(
            svc.active_pr_monitor_labels(&owner).await,
            vec!["o/r#42".to_string()]
        );

        forge.edit(|s| s.conversation_comments = 1);
        svc.poll_pr_monitors().await;
        assert_eq!(
            svc.active_pr_monitor_labels(&owner).await,
            vec!["o/r#42 (changes pending)".to_string()]
        );

        // Cancelled monitors leave the snapshot.
        svc.pr_monitor_cancel(&ws, &monitor.monitor_id, Some(&owner))
            .await
            .expect("cancel");
        assert!(svc.active_pr_monitor_labels(&owner).await.is_empty());
    }

    /// The labels reach the wire: `ws.agent.snapshot()` serializes them as
    /// `prMonitors`, an active monitor alone makes the snapshot non-trivial
    /// (so the turn-prompt line injects), and the field is omitted entirely
    /// once no monitor is active.
    #[tokio::test]
    async fn snapshot_serializes_pr_monitors_and_injects_the_turn_line() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;

        // No monitors → field omitted and the snapshot stays trivial.
        let empty = svc
            .agent_snapshot_op(ws.clone(), owner.clone())
            .await
            .expect("snapshot");
        assert!(
            !empty
                .as_object()
                .expect("object")
                .contains_key("prMonitors"),
            "empty prMonitors omitted: {empty}"
        );
        assert!(
            svc.agent_state_snapshot_line(&owner).await.is_none(),
            "trivial snapshot must not inject"
        );

        let monitor = register(&svc, &ws, &owner).await;
        let v = svc
            .agent_snapshot_op(ws.clone(), owner.clone())
            .await
            .expect("snapshot");
        assert_eq!(v["prMonitors"], json!(["o/r#42"]), "serialized: {v}");

        let line = svc
            .agent_state_snapshot_line(&owner)
            .await
            .expect("an active monitor makes the snapshot non-trivial");
        let json_part = line
            .strip_prefix("current ws.agent.snapshot() => ")
            .expect("JSON payload");
        let parsed: Value = serde_json::from_str(json_part).expect("valid JSON");
        assert_eq!(parsed["prMonitors"], json!(["o/r#42"]), "line: {line}");

        svc.pr_monitor_cancel(&ws, &monitor.monitor_id, Some(&owner))
            .await
            .expect("cancel");
        let after = svc
            .agent_snapshot_op(ws.clone(), owner.clone())
            .await
            .expect("snapshot");
        assert!(
            !after
                .as_object()
                .expect("object")
                .contains_key("prMonitors"),
            "cancelled monitor leaves the snapshot: {after}"
        );
    }

    /// Direct child task note of the spec, so it counts into `taskStats`.
    fn task_note(ws: &WorkspaceId, id: &str, status: intent_core::TaskStatus) -> intent_core::Note {
        let ts = now_iso();
        intent_core::Note {
            id: intent_core::NoteId::from(id),
            workspace_id: ws.clone(),
            title: format!("Task {id}"),
            content: String::new(),
            content_type: intent_core::ContentType::Markdown,
            tags: vec![],
            is_pinned: false,
            is_archived: false,
            is_default: false,
            parent_id: Some(intent_core::NoteId::from("spec")),
            visibility: intent_core::NoteVisibility::Workspace,
            metadata: intent_core::NoteMetadata {
                task: Some(intent_core::TaskMetadata {
                    status,
                    ..Default::default()
                }),
            },
            created_at: ts.clone(),
            rev: 0,
            updated_at: ts,
        }
    }

    /// An ACTIVE PR monitor on an open PR both sets the orthogonal
    /// `waiting` flag on the list/get enrichment path AND feeds the PR
    /// rungs of the derived `displayStatus`: with every task done the
    /// rollup reads `pr_ready` (the stub PR is open, not draft, and its
    /// merge-requirements checklist is clear once the required check
    /// passes) instead of falling through to `complete`. Cancelling the
    /// monitor lapses both — the flag drops and the rollup returns to the
    /// base `complete`.
    #[tokio::test]
    async fn active_pr_monitor_sets_waiting_and_feeds_the_pr_rungs() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        svc.store()
            .insert_note(&task_note(&ws, "t1", intent_core::TaskStatus::Complete))
            .await
            .expect("insert task");
        forge.edit(|s| {
            s.checks[0].state = CheckState::Success;
            s.approvals.push("reviewer".into());
        });
        let monitor = register(&svc, &ws, &owner).await;

        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        svc.enrich_workspace_aggregates(&mut row).await;
        assert!(
            row.waiting,
            "idle owner with an active PR monitor must read waiting"
        );
        assert_eq!(
            row.display_status,
            Some(intent_core::WorkspaceDisplayStatus::PrReady),
            "an active monitor on an open mergeable PR reads pr_ready"
        );

        // Settle the monitor: the waiting flag lapses and the rollup
        // returns to the base `complete`.
        svc.pr_monitor_cancel(&ws, &monitor.monitor_id, Some(&owner))
            .await
            .expect("cancel");
        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        svc.enrich_workspace_aggregates(&mut row).await;
        assert!(!row.waiting, "terminal monitors never read waiting");
        assert_eq!(
            row.display_status,
            Some(intent_core::WorkspaceDisplayStatus::Complete),
            "a cancelled monitor's open-PR signal lapses"
        );
    }

    /// Regression: an active monitor on an open PR that is merely
    /// conflict-free (`mergeable: true`) but still blocked by its
    /// merge-requirements checklist (the default stub: a pending required
    /// check) reads `pr_open`, never `pr_ready`.
    #[tokio::test]
    async fn active_pr_monitor_blocked_checklist_reads_pr_open() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        register(&svc, &ws, &owner).await;
        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        svc.enrich_workspace_aggregates(&mut row).await;
        assert_eq!(
            row.display_status,
            Some(intent_core::WorkspaceDisplayStatus::PrOpen),
            "a blocked checklist keeps the rollup at pr_open"
        );
    }

    /// The snapshot→signal fold: active open/draft rows raise `open` (and
    /// `ready` only when the full merge-requirements checklist is clear +
    /// not draft), completed merged rows raise `merged`, and rows with
    /// no/unparseable snapshots, non-merged completed rows, or active rows
    /// already showing a terminal snapshot contribute nothing.
    #[test]
    fn fold_monitor_pr_signals_maps_rows_to_signals() {
        let ws = WorkspaceId::new();
        let owner = AgentId::from("agent-fold");
        let ts = "2026-01-01T00:00:00Z".to_string();
        let mk = |state: PrMonitorState, snap: Option<String>| PrMonitor {
            monitor_id: PrMonitorId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            repo_owner: "o".into(),
            repo_name: "r".into(),
            pr_number: 42,
            state,
            last_snapshot: snap,
            baseline_snapshot: None,
            pending_changes: Vec::new(),
            pending_since: None,
            last_change_at: None,
            last_polled_at: None,
            last_error: None,
            created_at: ts.clone(),
            updated_at: ts.clone(),
        };
        let snap = |f: fn(&mut PrMonitorSnapshot)| {
            let mut s = snapshot(|_| {});
            f(&mut s);
            Some(serde_json::to_string(&s).unwrap())
        };

        // Active + open + clear checklist + not draft → open and ready.
        let ready = mk(
            PrMonitorState::Active,
            snap(|s| ready_requirements(&mut s.requirements)),
        );
        assert_eq!(
            fold_monitor_pr_signals(std::slice::from_ref(&ready), &[]),
            MonitorPrSignals {
                queued: false,
                open: true,
                ready: true,
                merged: false
            }
        );
        // Active + open + in the merge queue + not draft → open and queued
        // (never ready: `requirements_ready` excludes queued PRs, even on
        // an otherwise clear checklist).
        let queued = mk(
            PrMonitorState::Active,
            snap(|s| s.requirements.is_in_merge_queue = Some(true)),
        );
        let queued_clear = mk(
            PrMonitorState::Active,
            snap(|s| {
                ready_requirements(&mut s.requirements);
                s.requirements.is_in_merge_queue = Some(true);
            }),
        );
        for m in [&queued, &queued_clear] {
            assert_eq!(
                fold_monitor_pr_signals(std::slice::from_ref(m), &[]),
                MonitorPrSignals {
                    queued: true,
                    open: true,
                    ready: false,
                    merged: false
                }
            );
        }
        // A draft never reads queued, whatever the flag says.
        let queued_draft = mk(
            PrMonitorState::Active,
            snap(|s| {
                s.requirements.state = "draft".into();
                s.requirements.is_draft = true;
                s.requirements.is_in_merge_queue = Some(true);
            }),
        );
        assert_eq!(
            fold_monitor_pr_signals(std::slice::from_ref(&queued_draft), &[]),
            MonitorPrSignals {
                queued: false,
                open: true,
                ready: false,
                merged: false
            }
        );
        // Draft, not mergeable, or a blocked checklist (the default
        // fixture: pending required check, review required, unresolved
        // thread, BLOCKED merge state — despite `mergeable: Some(true)`,
        // the intent-hq/intentd#1350 regression shape) → open only.
        let draft = mk(
            PrMonitorState::Active,
            snap(|s| {
                s.requirements.state = "draft".into();
                s.requirements.is_draft = true;
            }),
        );
        let unmergeable = mk(
            PrMonitorState::Active,
            snap(|s| s.requirements.mergeable = Some(false)),
        );
        let blocked = mk(PrMonitorState::Active, snap(|_| {}));
        // A `none` decision (provider reviewDecision unavailable) while the
        // branch rules still demand an approval the PR does not have.
        let missing_required_approval = mk(
            PrMonitorState::Active,
            snap(|s| {
                ready_requirements(&mut s.requirements);
                s.requirements.approvals.decision = "none".into();
                s.requirements.approvals.have = 0;
                s.requirements.approvals.needed = Some(1);
            }),
        );
        // GraphQL `UNKNOWN` merge state: mergeability not yet established.
        let unknown_state = mk(
            PrMonitorState::Active,
            snap(|s| {
                ready_requirements(&mut s.requirements);
                s.requirements.merge_state_status = Some("UNKNOWN".into());
            }),
        );
        for m in [
            &draft,
            &unmergeable,
            &blocked,
            &missing_required_approval,
            &unknown_state,
        ] {
            assert_eq!(
                fold_monitor_pr_signals(std::slice::from_ref(m), &[]),
                MonitorPrSignals {
                    queued: false,
                    open: true,
                    ready: false,
                    merged: false
                }
            );
        }
        // Completed + merged → merged; completed + closed → nothing.
        let merged = mk(
            PrMonitorState::Completed,
            snap(|s| s.requirements.state = "merged".into()),
        );
        assert_eq!(
            fold_monitor_pr_signals(std::slice::from_ref(&merged), &[]),
            MonitorPrSignals {
                queued: false,
                open: false,
                ready: false,
                merged: true
            }
        );
        let closed = mk(
            PrMonitorState::Completed,
            snap(|s| s.requirements.state = "closed".into()),
        );
        // An active row already showing a terminal snapshot (lost the
        // terminalize write) contributes nothing either.
        let active_terminal = mk(
            PrMonitorState::Active,
            snap(|s| s.requirements.state = "merged".into()),
        );
        let no_snapshot = mk(PrMonitorState::Active, None);
        let bad_blob = mk(PrMonitorState::Active, Some("{not json".into()));
        assert_eq!(
            fold_monitor_pr_signals(&[closed, active_terminal, no_snapshot, bad_blob], &[]),
            MonitorPrSignals::default()
        );
        // Signals aggregate across rows.
        assert_eq!(
            fold_monitor_pr_signals(&[ready.clone(), queued, merged.clone()], &[]),
            MonitorPrSignals {
                queued: true,
                open: true,
                ready: true,
                merged: true
            }
        );
        // Latest-completed semantics (linked-PR step 6): an older merged
        // monitor never shadows a newer closed-unmerged one — only the most
        // recently updated completed row decides `merged`.
        let mut newer_closed = mk(
            PrMonitorState::Completed,
            snap(|s| s.requirements.state = "closed".into()),
        );
        newer_closed.updated_at = "2026-01-02T00:00:00Z".into();
        assert_eq!(
            fold_monitor_pr_signals(&[merged.clone(), newer_closed.clone()], &[]),
            MonitorPrSignals::default(),
            "newer closed-unmerged monitor wins over an older merged one"
        );
        // Order-independent: the fold picks the latest by updated_at, not
        // by slice position.
        assert_eq!(
            fold_monitor_pr_signals(&[newer_closed, merged.clone()], &[]),
            MonitorPrSignals::default()
        );
        // And the reverse: a newer merged monitor after an older closed one.
        let mut newer_merged = mk(
            PrMonitorState::Completed,
            snap(|s| s.requirements.state = "merged".into()),
        );
        newer_merged.updated_at = "2026-01-03T00:00:00Z".into();
        let older_closed = mk(
            PrMonitorState::Completed,
            snap(|s| s.requirements.state = "closed".into()),
        );
        assert_eq!(
            fold_monitor_pr_signals(&[older_closed, newer_merged], &[]),
            MonitorPrSignals {
                queued: false,
                open: false,
                ready: false,
                merged: true
            }
        );

        // Regression (intent-hq/intentd#1923 review): a workspace-owned
        // terminal copy of the monitored PR — written by the passive
        // `github.pulls.get` fold — supersedes the ACTIVE row's stale open
        // snapshot, so the rollup never waits for the monitor sweep.
        let copy = |status: PullRequestStatus, url: &str, updated_at: &str| PullRequestInfo {
            id: "42".into(),
            number: 42,
            url: url.into(),
            title: "Add thing".into(),
            status,
            created_at: String::new(),
            updated_at: updated_at.into(),
            base_ref: None,
            head_ref: None,
            head_sha: None,
            author: None,
            mergeable: None,
            mergeable_state: None,
            is_draft: None,
            is_in_merge_queue: None,
        };
        let mut polled = mk(
            PrMonitorState::Active,
            snap(|s| {
                ready_requirements(&mut s.requirements);
                s.observed_at = Some("2026-01-05T00:00:00Z".into());
            }),
        );
        polled.last_polled_at = Some("2026-01-05T00:00:00Z".into());
        // Merged is irreversible: it supersedes whatever the observation
        // timing, and the URL match folds ASCII case.
        let merged_copy = copy(
            PullRequestStatus::Merged,
            "https://github.com/O/R/pull/42",
            "2026-01-01T00:00:00Z",
        );
        assert_eq!(
            fold_monitor_pr_signals(std::slice::from_ref(&polled), &[&merged_copy]),
            MonitorPrSignals::default(),
            "a merged workspace copy silences the stale open monitor"
        );
        // Closed can be reopened: only a copy fresher than the snapshot's
        // observation supersedes; an older one (or an unparseable timestamp)
        // does not.
        let fresh_closed = copy(
            PullRequestStatus::Closed,
            "https://github.com/o/r/pull/42",
            "2026-01-06T00:00:00Z",
        );
        let stale_closed = copy(
            PullRequestStatus::Closed,
            "https://github.com/o/r/pull/42",
            "2026-01-04T00:00:00Z",
        );
        let undated_closed = copy(
            PullRequestStatus::Closed,
            "https://github.com/o/r/pull/42",
            "",
        );
        assert_eq!(
            fold_monitor_pr_signals(std::slice::from_ref(&polled), &[&fresh_closed]),
            MonitorPrSignals::default()
        );
        for stale in [&stale_closed, &undated_closed] {
            assert_eq!(
                fold_monitor_pr_signals(std::slice::from_ref(&polled), &[stale]),
                MonitorPrSignals {
                    queued: false,
                    open: true,
                    ready: true,
                    merged: false
                },
                "an older closed copy yields to the fresher open observation"
            );
        }
        // Regression (intentd#1923 re-review): freshness is the snapshot's
        // OWN observation time, not the last poll attempt. Open snapshot
        // observed at T1 → PR closed at T2 → a failed poll at T3 advanced
        // `last_polled_at` (with a recorded error) but kept the T1 snapshot:
        // the T2 copy is fresher than anything the monitor saw and wins.
        let open_signal = MonitorPrSignals {
            queued: false,
            open: true,
            ready: true,
            merged: false,
        };
        let mut errored = mk(
            PrMonitorState::Active,
            snap(|s| {
                ready_requirements(&mut s.requirements);
                s.observed_at = Some("2026-01-03T00:00:00Z".into());
            }),
        );
        errored.last_polled_at = Some("2026-01-05T00:00:00Z".into());
        errored.last_error = Some("rate limited".into());
        assert_eq!(
            fold_monitor_pr_signals(std::slice::from_ref(&errored), &[&stale_closed]),
            MonitorPrSignals::default(),
            "a closed copy newer than the last SUCCESSFUL observation supersedes"
        );
        // ...while a snapshot that re-observed the PR open AFTER the copy's
        // timestamp stays the fresher observation, failed poll or not.
        let mut reopened = errored.clone();
        reopened.last_snapshot = snap(|s| {
            ready_requirements(&mut s.requirements);
            s.observed_at = Some("2026-01-04T12:00:00Z".into());
        });
        assert_eq!(
            fold_monitor_pr_signals(std::slice::from_ref(&reopened), &[&stale_closed]),
            open_signal,
            "the reopened-state protection survives a later failed poll"
        );
        // Legacy snapshot without `observedAt`: unknown freshness. Neither a
        // clean `last_polled_at` nor a recorded error stands in for it — the
        // flush clears `last_error` while keeping the failed attempt's poll
        // time — so the copy wins regardless of the row's poll columns.
        let mut legacy = ready.clone();
        legacy.last_polled_at = Some("2026-01-05T00:00:00Z".into());
        let mut legacy_errored = legacy.clone();
        legacy_errored.last_error = Some("rate limited".into());
        for (row, case) in [(&legacy, "clean poll"), (&legacy_errored, "failed poll")] {
            assert_eq!(
                fold_monitor_pr_signals(std::slice::from_ref(row), &[&stale_closed]),
                MonitorPrSignals::default(),
                "legacy row, {case}: unknown freshness yields to the copy"
            );
        }
        assert_eq!(
            fold_monitor_pr_signals(std::slice::from_ref(&legacy), &[&undated_closed]),
            open_signal,
            "an unparseable copy timestamp never supersedes, legacy or not"
        );
        // A terminal copy of ANOTHER PR leaves the monitor's signal alone.
        let other = copy(
            PullRequestStatus::Merged,
            "https://github.com/o/r/pull/7",
            "2026-01-06T00:00:00Z",
        );
        assert_eq!(
            fold_monitor_pr_signals(std::slice::from_ref(&polled), &[&other]),
            MonitorPrSignals {
                queued: false,
                open: true,
                ready: true,
                merged: false
            }
        );
    }

    /// Regression (intent-hq/intentd#1923 review), end to end: a workspace
    /// whose linked PR #42 is also watched by an ACTIVE monitor (open
    /// snapshot) reads `pr_merged` right after `github.pulls.get` folds the
    /// merge — the stale monitor signal yields to the fresh terminal copy
    /// instead of holding the sidebar at `pr_open` until the next sweep —
    /// while the monitor row itself (snapshot, state) is left for the sweep.
    #[intent_test_macros::daemon_test]
    async fn pulls_get_terminal_fold_overrides_stale_active_monitor_signal() {
        use intent_core::WorkspaceApi;
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        let open =
            crate::pr_ops::build_pr_info(&forge.get_pr(&RepoRef::new("o", "r"), 42).await.unwrap());
        row.pr_number = Some(42);
        row.pr_url = Some(open.url.clone());
        row.pr_status = Some(PullRequestStatus::Open);
        row.active_pull_request = Some(open.clone());
        row.pull_requests = Some(vec![open]);
        svc.store().update_workspace_pr_linkage(&row).await.unwrap();
        let mut before = svc.store().get_workspace(&ws).await.unwrap();
        svc.enrich_workspace_aggregates(&mut before).await;
        assert_eq!(
            before.display_status,
            Some(intent_core::WorkspaceDisplayStatus::PrReady),
            "linked clean PR + open monitor read pr_ready before the fold"
        );

        forge.edit(|s| s.pr_state = PrState::Merged);
        // The hover must MISS the cache (registration seeded it) to reach
        // the forge and fold: age the entry past `prCache.maxAgeSeconds`.
        svc.backdate_pr_cache(svc.pr_cache_max_age() + Duration::from_secs(1));
        svc.github_pulls_get("o".into(), "r".into(), 42)
            .await
            .expect("pulls.get");

        let mut after = svc.store().get_workspace(&ws).await.unwrap();
        assert_eq!(after.pr_status, Some(PullRequestStatus::Merged));
        svc.enrich_workspace_aggregates(&mut after).await;
        assert_eq!(
            after.display_status,
            Some(intent_core::WorkspaceDisplayStatus::PrMerged),
            "the fresh terminal fold outranks the monitor's stale open snapshot"
        );
        let list = svc
            .list_workspaces(intent_core::WorkspaceListFilter::ACTIVE)
            .await
            .unwrap();
        assert_eq!(
            list.iter().find(|w| w.id == ws).unwrap().display_status,
            Some(intent_core::WorkspaceDisplayStatus::PrMerged),
            "the list path folds the same way"
        );
        let untouched = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert_eq!(untouched.state, PrMonitorState::Active);
        assert_eq!(untouched.last_snapshot, monitor.last_snapshot);
        assert!(untouched.pending_changes.is_empty());
    }

    /// Regression (intentd#1923 re-review), end to end — the rate-limit
    /// pause case: the monitor observes the PR open (T1), the PR closes on
    /// the forge (T2), a poll FAILS (T3: `last_polled_at` advances, the T1
    /// snapshot stays), then `github.pulls.get` folds the closed copy (T4).
    /// The copy is newer than the monitor's last successful observation, so
    /// the rollup leaves the PR stage instead of holding `pr_ready` on the
    /// stale open snapshot until the forge answers again.
    #[intent_test_macros::daemon_test]
    async fn pulls_get_closed_fold_overrides_monitor_stale_across_failed_poll() {
        use intent_core::WorkspaceApi;
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        let monitor = register(&svc, &ws, &owner).await;
        let observed_at: PrMonitorSnapshot =
            serde_json::from_str(monitor.last_snapshot.as_deref().unwrap()).unwrap();
        let observed_at = observed_at
            .observed_at
            .expect("registration stamps observedAt");
        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        let open =
            crate::pr_ops::build_pr_info(&forge.get_pr(&RepoRef::new("o", "r"), 42).await.unwrap());
        row.pr_number = Some(42);
        row.pr_url = Some(open.url.clone());
        row.pr_status = Some(PullRequestStatus::Open);
        row.active_pull_request = Some(open.clone());
        row.pull_requests = Some(vec![open]);
        svc.store().update_workspace_pr_linkage(&row).await.unwrap();

        // T2: closed on the forge, strictly after the T1 observation.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let closed_at = now_iso();
        assert!(parse_iso(&closed_at) > parse_iso(&observed_at));
        forge.edit(|s| {
            s.pr_state = PrState::Closed;
            s.updated_at = Some(closed_at.clone());
        });
        // T3: the poll fails; the row records the error and the attempt
        // time, but the snapshot is still the T1 open one.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        forge.edit(|s| s.fail_get_pr = true);
        svc.poll_pr_monitors().await;
        let failed = svc
            .store()
            .get_pr_monitor(&monitor.monitor_id)
            .await
            .unwrap();
        assert!(failed.last_error.is_some(), "error recorded");
        assert_eq!(failed.last_snapshot, monitor.last_snapshot, "snapshot kept");
        assert!(
            parse_iso(failed.last_polled_at.as_deref().unwrap()) > parse_iso(&closed_at),
            "the failed attempt is later than the close"
        );

        // T4: the passive fold reads the closed PR straight from the forge
        // — the cached registration read must have aged out first.
        forge.edit(|s| s.fail_get_pr = false);
        svc.backdate_pr_cache(svc.pr_cache_max_age() + Duration::from_secs(1));
        svc.github_pulls_get("o".into(), "r".into(), 42)
            .await
            .expect("pulls.get");
        let mut after = svc.store().get_workspace(&ws).await.unwrap();
        assert_eq!(after.pr_status, Some(PullRequestStatus::Closed));
        svc.enrich_workspace_aggregates(&mut after).await;
        assert!(
            !matches!(
                after.display_status,
                Some(
                    intent_core::WorkspaceDisplayStatus::PrReady
                        | intent_core::WorkspaceDisplayStatus::PrOpen
                        | intent_core::WorkspaceDisplayStatus::PrQueued
                )
            ),
            "the closed fold outranks the stale open snapshot despite the failed poll: {:?}",
            after.display_status
        );
    }

    /// `github.pulls.get` is served from the shared PR cache: the first
    /// hover MISSES (one full read, `isInMergeQueue` carried from the
    /// monitor's own checklist), a second hover within `prCache.maxAgeSeconds`
    /// costs no forge call and answers the same object, and once the entry
    /// ages out the hover re-reads and reflects the forge's merge-queue
    /// movement.
    #[intent_test_macros::daemon_test]
    async fn pulls_get_serves_the_shared_cache_with_is_in_merge_queue() {
        use intent_core::WorkspaceApi;
        let (_db, _root, svc, forge, _ws, _owner) = setup().await;
        forge.edit_quiet(|s| s.in_merge_queue = Some(true));

        let first = svc
            .github_pulls_get("o".into(), "r".into(), 42)
            .await
            .expect("pulls.get");
        assert_eq!(first["pull"]["number"], 42);
        assert_eq!(
            first["pull"]["isInMergeQueue"],
            serde_json::json!(true),
            "the hover carries the checklist's merge-queue report: {first}"
        );
        let reads = forge_reads(&forge);
        assert_eq!(forge.fetches(), 1, "a miss is one PR read: {reads:?}");
        assert_eq!(svc.pr_cache_len(), 1, "the miss seeded the cache");

        // A hover within the cache window reads nothing from the forge, even
        // though the forge has since moved (the entry is what it answers).
        forge.edit_quiet(|s| s.in_merge_queue = Some(false));
        let second = svc
            .github_pulls_get("o".into(), "r".into(), 42)
            .await
            .expect("pulls.get again");
        assert_eq!(second, first, "a hit answers the cached object");
        assert_eq!(
            forge_reads(&forge),
            reads,
            "a hit within prCache.maxAgeSeconds costs no forge call"
        );

        // Aged out: the hover re-reads and carries the movement.
        svc.backdate_pr_cache(svc.pr_cache_max_age() + Duration::from_secs(1));
        let third = svc
            .github_pulls_get("o".into(), "r".into(), 42)
            .await
            .expect("pulls.get after expiry");
        assert_eq!(third["pull"]["isInMergeQueue"], serde_json::json!(false));
        assert_eq!(forge.fetches(), 2, "the expired entry cost one more read");
    }

    /// Presence detection survives the cache: a host that does not report
    /// the merge-queue flag on its probe signals (REST-only) yields a hover
    /// card WITHOUT `isInMergeQueue`, hit or miss — never a fabricated
    /// `false`.
    #[intent_test_macros::daemon_test]
    async fn pulls_get_omits_is_in_merge_queue_when_the_host_does_not_report_it() {
        use intent_core::WorkspaceApi;
        let (_db, _root, svc, forge, _ws, _owner) = setup().await;
        assert_eq!(forge.state.lock().unwrap().in_merge_queue, None);
        for pass in ["miss", "hit"] {
            let v = svc
                .github_pulls_get("o".into(), "r".into(), 42)
                .await
                .expect("pulls.get");
            assert_eq!(v["pull"]["number"], 42);
            assert!(
                v["pull"].get("isInMergeQueue").is_none(),
                "{pass}: an unreported flag stays absent: {v}"
            );
        }
        assert_eq!(forge.fetches(), 1);
    }

    /// The cache is one object shared by every reader: a hover, a
    /// `ws.pr.snapshot`, a registration and a poll all serve and refresh the
    /// same entry, so a snapshot right after a hover costs no forge call and
    /// carries the hover's `isInMergeQueue`, a hover right after a poll
    /// carries the poll's, and the two RPCs describe the same PR object
    /// (each in its own projection of the merge-queue flag).
    #[intent_test_macros::daemon_test]
    async fn snapshot_and_pulls_get_share_one_cache_entry() {
        use intent_core::WorkspaceApi;
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        forge.edit_quiet(|s| s.in_merge_queue = Some(true));

        // Hover seeds; the snapshot is served from the hover's entry.
        let hover = svc
            .github_pulls_get("o".into(), "r".into(), 42)
            .await
            .expect("pulls.get");
        assert_eq!(forge.fetches(), 1);
        let snap = svc
            .pr_state(ws.clone(), 42, Some("o/r".into()))
            .await
            .expect("snapshot");
        assert_eq!(forge.fetches(), 1, "the snapshot reused the hover's read");
        assert_eq!(snap["repo"], "o/r");
        assert_eq!(snap["prNumber"], 42);
        assert_eq!(
            snap["requirements"]["isInMergeQueue"],
            serde_json::json!(true)
        );
        assert_eq!(snap["state"], "open");
        assert_eq!(snap["headSha"], hover["pull"]["headSha"]);
        assert_eq!(snap["updatedAt"], hover["pull"]["updatedAt"]);
        assert_eq!(snap["title"], hover["pull"]["title"]);

        // Registration always takes a fresh baseline read (REFRESH) and
        // writes the same entry: the monitor's stored checklist is the
        // object the two RPCs answer from now on.
        let monitor = register(&svc, &ws, &owner).await;
        assert_eq!(forge.fetches(), 2, "registration re-read the PR");
        let stored: PrMonitorSnapshot =
            serde_json::from_str(monitor.last_snapshot.as_deref().unwrap()).unwrap();
        assert_eq!(stored.requirements.is_in_merge_queue, Some(true));
        assert_eq!(
            serde_json::to_value(&stored.requirements).unwrap(),
            snap["requirements"],
            "the snapshot's checklist IS the monitor's"
        );
        let snap = svc
            .pr_state(ws.clone(), 42, Some("o/r".into()))
            .await
            .expect("snapshot after registration");
        assert_eq!(
            forge.fetches(),
            2,
            "the snapshot reused the registration's read"
        );
        assert_eq!(
            snap["requirements"],
            serde_json::to_value(&stored.requirements).unwrap()
        );

        // The queue ejects the PR (no `updatedAt` bump); a FULL poll — past
        // the cheap-poll age bound, so the sub-reads are re-issued —
        // observes it and rewrites the shared entry, so the next hover and
        // snapshot carry the ejection without a forge call of their own.
        forge.edit_quiet(|s| s.in_merge_queue = Some(false));
        svc.backdate_pr_cache(
            PR_MONITOR_MAX_CHEAP_AGE.max(svc.pr_cache_max_age()) + Duration::from_secs(1),
        );
        svc.poll_pr_monitors().await;
        let polled = forge.fetches();
        assert_eq!(polled, 3, "the poll re-read the aged entry");
        let hover = svc
            .github_pulls_get("o".into(), "r".into(), 42)
            .await
            .expect("pulls.get after poll");
        let snap = svc
            .pr_state(ws, 42, Some("o/r".into()))
            .await
            .expect("snapshot after poll");
        assert_eq!(forge.fetches(), polled, "both served from the poll's write");
        // Same entry, two projections: the hover card keeps the reported
        // `false`; the checklist is presence-only and drops the key.
        assert_eq!(hover["pull"]["isInMergeQueue"], serde_json::json!(false));
        assert!(
            snap["requirements"].get("isInMergeQueue").is_none(),
            "an ejected PR is no longer queued on the checklist: {snap}"
        );
        assert_eq!(snap["headSha"], hover["pull"]["headSha"]);
    }

    /// Orthogonality with the PR stages: a workspace whose linked PR reads
    /// `pr_ready` keeps that rollup while an active monitor sets `waiting`.
    #[tokio::test]
    async fn waiting_coexists_with_pr_ready_display_status() {
        let (_db, _root, svc, _forge, ws, owner) = setup().await;
        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        row.active_pull_request = Some(intent_core::PullRequestInfo {
            id: "pr-42".into(),
            number: 42,
            url: "https://github.com/o/r/pull/42".into(),
            title: "Ready PR".into(),
            status: intent_core::PullRequestStatus::Open,
            created_at: now_iso(),
            updated_at: now_iso(),
            base_ref: None,
            head_ref: None,
            head_sha: None,
            author: None,
            mergeable: Some(true),
            mergeable_state: Some("clean".into()),
            is_draft: Some(false),
            is_in_merge_queue: None,
        });
        svc.store().update_workspace(&row).await.expect("update");
        register(&svc, &ws, &owner).await;

        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        svc.enrich_workspace_aggregates(&mut row).await;
        assert!(row.waiting, "the wait flag coexists with pr_ready");
        assert_eq!(
            row.display_status,
            Some(intent_core::WorkspaceDisplayStatus::PrReady),
        );
    }

    /// `workspace_has_active_pr_monitors` is the waiting signal: true only
    /// while a monitor is ACTIVE, false with no monitors and false again once
    /// every monitor is terminal (cancelled/completed).
    #[tokio::test]
    async fn workspace_has_active_pr_monitors_tracks_active_rows_only() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        assert!(!svc.workspace_has_active_pr_monitors(&ws).await);

        let monitor = register(&svc, &ws, &owner).await;
        assert!(svc.workspace_has_active_pr_monitors(&ws).await);

        svc.pr_monitor_cancel(&ws, &monitor.monitor_id, Some(&owner))
            .await
            .expect("cancel");
        assert!(
            !svc.workspace_has_active_pr_monitors(&ws).await,
            "cancelled monitors never promote"
        );

        // A completed monitor (merged PR) is terminal too.
        register(&svc, &ws, &owner).await;
        assert!(svc.workspace_has_active_pr_monitors(&ws).await);
        forge.edit(|s| s.pr_state = PrState::Merged);
        svc.poll_pr_monitors().await;
        assert!(
            !svc.workspace_has_active_pr_monitors(&ws).await,
            "completed monitors never promote"
        );
    }

    /// Persisted `workspace:displayStatus-changed` payload statuses for a
    /// workspace, oldest-first.
    async fn display_status_events(svc: &Services, ws: &WorkspaceId) -> Vec<String> {
        let mut evs =
            svc.store()
                .query_events(&intent_store::EventQuery {
                    workspace_id: Some(ws.clone()),
                    event_types: vec![
                        intent_core::events::WORKSPACE_DISPLAY_STATUS_CHANGED.to_string()
                    ],
                    ..Default::default()
                })
                .await
                .expect("query displayStatus events");
        evs.reverse();
        evs.into_iter()
            .map(|e| e.data["displayStatus"].as_str().unwrap().to_string())
            .collect()
    }

    /// Monitor lifecycle transitions move the derived `displayStatus`
    /// through the PR rungs (§6.5): registering on an open PR with a clear
    /// merge-requirements checklist emits the `pr_ready` promotion, a
    /// no-op recompute stays silent, and cancelling emits the demotion
    /// back to the base rollup (`idle` here: no tasks, no linked PR).
    #[tokio::test]
    async fn monitor_transitions_emit_display_status_through_the_pr_rungs() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        forge.edit(|s| {
            s.checks[0].state = CheckState::Success;
            s.approvals.push("reviewer".into());
        });
        // Seed the last-observed baseline (a seed never emits).
        svc.maybe_emit_display_status_changed(&ws).await;
        assert_eq!(display_status_events(&svc, &ws).await, Vec::<String>::new());

        let monitor = register(&svc, &ws, &owner).await;
        assert!(svc.workspace_is_waiting(&ws).await);
        assert_eq!(
            display_status_events(&svc, &ws).await,
            vec!["pr_ready".to_string()],
            "an active monitor on an open truly-mergeable PR promotes to pr_ready"
        );

        // Re-running the recompute without a transition emits nothing.
        svc.maybe_emit_display_status_changed(&ws).await;
        assert_eq!(
            display_status_events(&svc, &ws).await,
            vec!["pr_ready".to_string()]
        );

        svc.pr_monitor_cancel(&ws, &monitor.monitor_id, Some(&owner))
            .await
            .expect("cancel");
        assert!(!svc.workspace_is_waiting(&ws).await);
        assert_eq!(
            display_status_events(&svc, &ws).await,
            vec!["pr_ready".to_string(), "idle".to_string()],
            "a cancelled monitor's open-PR signal lapses back to the base rollup"
        );
    }

    /// The poll loop's terminal completion (merged PR) drops the waiting
    /// flag and transitions the derived displayStatus from the open-PR rung
    /// to `pr_merged`; a rehydration cancel of an owner-gone monitor drops
    /// the flag while the completed monitor's merged signal persists.
    #[tokio::test]
    async fn completion_and_rehydration_cancel_drop_the_waiting_flag() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        forge.edit(|s| {
            s.checks[0].state = CheckState::Success;
            s.approvals.push("reviewer".into());
        });
        svc.maybe_emit_display_status_changed(&ws).await;

        register(&svc, &ws, &owner).await;
        assert!(svc.workspace_is_waiting(&ws).await);

        forge.edit(|s| s.pr_state = PrState::Merged);
        svc.poll_pr_monitors().await;
        assert!(!svc.workspace_is_waiting(&ws).await);
        assert_eq!(
            display_status_events(&svc, &ws).await,
            vec!["pr_ready".to_string(), "pr_merged".to_string()],
            "completion transitions the derivation to pr_merged"
        );

        // Rehydration cancel (owner gone) drops the flag too; the completed
        // monitor's merged signal keeps the rollup at pr_merged.
        svc.pr_monitor_register(&ws, &owner, "o", "r", 7)
            .await
            .expect("register");
        assert!(svc.workspace_is_waiting(&ws).await);
        svc.store()
            .set_agent_session_status(&ws, &owner, AgentStatus::Deleted, false, &now_iso(), None)
            .await
            .expect("delete owner");
        assert_eq!(svc.rehydrate_pr_monitors().await.unwrap(), 0);
        assert!(!svc.workspace_is_waiting(&ws).await);
        assert_eq!(
            display_status_events(&svc, &ws).await,
            vec!["pr_ready".to_string(), "pr_merged".to_string()]
        );
    }

    /// Persisted `workspace:waiting-changed` payload flags for a workspace,
    /// oldest-first.
    async fn waiting_events(svc: &Services, ws: &WorkspaceId) -> Vec<bool> {
        let mut evs = svc
            .store()
            .query_events(&intent_store::EventQuery {
                workspace_id: Some(ws.clone()),
                event_types: vec![intent_core::events::WORKSPACE_WAITING_CHANGED.to_string()],
                ..Default::default()
            })
            .await
            .expect("query waiting events");
        evs.reverse();
        evs.into_iter()
            .map(|e| e.data["waiting"].as_bool().unwrap())
            .collect()
    }

    /// Monitor lifecycle transitions emit `workspace:waiting-changed`
    /// exactly once per actual transition: register raises the flag, a
    /// no-op recompute stays silent, cancel drops it, and the poll loop's
    /// terminal completion (merged PR) drops it too.
    #[tokio::test]
    async fn monitor_transitions_emit_waiting_changed_on_transition_only() {
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        // Seed the last-observed baseline (a seed never emits).
        svc.maybe_emit_waiting_changed(&ws).await;
        assert_eq!(waiting_events(&svc, &ws).await, Vec::<bool>::new());

        let monitor = register(&svc, &ws, &owner).await;
        assert_eq!(waiting_events(&svc, &ws).await, vec![true]);

        // Re-running the recompute without a transition emits nothing.
        svc.maybe_emit_waiting_changed(&ws).await;
        assert_eq!(waiting_events(&svc, &ws).await, vec![true]);

        svc.pr_monitor_cancel(&ws, &monitor.monitor_id, Some(&owner))
            .await
            .expect("cancel");
        assert_eq!(waiting_events(&svc, &ws).await, vec![true, false]);

        // The poll loop's terminal completion emits the drop transition too.
        forge.edit(|s| s.pr_state = PrState::Open);
        register(&svc, &ws, &owner).await;
        assert_eq!(waiting_events(&svc, &ws).await, vec![true, false, true]);
        forge.edit(|s| s.pr_state = PrState::Merged);
        svc.poll_pr_monitors().await;
        assert!(!svc.workspace_is_waiting(&ws).await);
        assert_eq!(
            waiting_events(&svc, &ws).await,
            vec![true, false, true, false]
        );
    }

    /// `workspace.retire` on an Active workspace runs the archive teardown
    /// first (cancelling every ACTIVE PR monitor as on archive), then deletes
    /// the retired workspace's finished (`completed` / `cancelled`) monitor
    /// rows so retired workspaces do not accumulate stale monitor history.
    #[intent_test_macros::daemon_test]
    async fn workspace_retire_from_active_cancels_active_pr_monitors() {
        use intent_core::WorkspaceApi;
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        forge.edit(|s| s.pr_state = PrState::Open);
        let (active, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 7)
            .await
            .expect("register");
        let completed = PrMonitor {
            monitor_id: PrMonitorId::new(),
            workspace_id: ws.clone(),
            agent_id: owner.clone(),
            repo_owner: "o".into(),
            repo_name: "r".into(),
            pr_number: 8,
            state: PrMonitorState::Completed,
            last_snapshot: None,
            baseline_snapshot: None,
            pending_changes: Vec::new(),
            pending_since: None,
            last_change_at: None,
            last_polled_at: None,
            last_error: None,
            created_at: now_iso(),
            updated_at: now_iso(),
        };
        assert!(svc.store().insert_pr_monitor(&completed).await.unwrap());
        assert!(svc.workspace_has_active_pr_monitors(&ws).await);
        // Retire only admits a git worktree checkout: give the row one.
        let scratch = crate::test_support::test_tempdir("intentd-retire-wt-");
        let mut row = svc.store().get_workspace(&ws).await.unwrap();
        row.repository_path = Some(scratch.path().join("repo").to_string_lossy().into_owned());
        row.worktree_path = Some(
            svc.workspaces_root
                .clone()
                .expect("test workspaces root")
                .join(ws.as_str())
                .join("wt")
                .to_string_lossy()
                .into_owned(),
        );
        row.checkout_mode = Some(intent_core::CheckoutMode::Worktree);
        svc.store().update_workspace(&row).await.unwrap();

        let retired = svc
            .retire_workspace(ws.clone(), None)
            .await
            .expect("retire");
        assert_eq!(retired.status, intent_core::WorkspaceStatus::Retired);
        assert!(matches!(
            svc.store().get_pr_monitor(&active.monitor_id).await,
            Err(Error::NotFound(_))
        ));
        assert!(matches!(
            svc.store().get_pr_monitor(&completed.monitor_id).await,
            Err(Error::NotFound(_))
        ));
        assert!(svc
            .store()
            .list_pr_monitors_by_workspace(&ws)
            .await
            .unwrap()
            .is_empty());
        assert!(!svc.workspace_has_active_pr_monitors(&ws).await);
    }

    /// Regression for intent-hq/monorepo#1828: `workspace.archive` cancels
    /// every ACTIVE PR monitor in the workspace — state persisted to
    /// `cancelled`, `prMonitor:cancelled` emitted, owner told why — while
    /// terminal monitors are untouched, so an archived workspace never
    /// reads `waiting` off a stale monitor signal indefinitely.
    #[intent_test_macros::daemon_test]
    async fn archive_cancels_active_pr_monitors_and_drops_waiting() {
        use intent_core::WorkspaceApi;
        let (_db, _root, svc, forge, ws, owner) = setup().await;
        forge.edit(|s| {
            s.checks[0].state = CheckState::Success;
            s.approvals.push("reviewer".into());
        });
        // Seed the last-observed baseline (a seed never emits).
        svc.maybe_emit_display_status_changed(&ws).await;
        // A terminal (`completed`, not `cancelled`) monitor first — merged
        // via the poll path — so a sweep that (incorrectly) re-touched
        // terminal rows would be observable below.
        let terminal = register(&svc, &ws, &owner).await;
        forge.edit(|s| s.pr_state = PrState::Merged);
        svc.poll_pr_monitors().await;
        let completed_row = svc
            .store()
            .get_pr_monitor(&terminal.monitor_id)
            .await
            .unwrap();
        assert_eq!(completed_row.state, PrMonitorState::Completed);
        // And one ACTIVE monitor promoting the rollup.
        forge.edit(|s| s.pr_state = PrState::Open);
        let (active, _) = svc
            .pr_monitor_register(&ws, &owner, "o", "r", 7)
            .await
            .expect("register");
        assert!(svc.workspace_has_active_pr_monitors(&ws).await);

        let archived = svc
            .archive_workspace(ws.clone(), None)
            .await
            .expect("archive");
        assert!(archived.archived, "workspace archived");

        let row = svc
            .store()
            .get_pr_monitor(&active.monitor_id)
            .await
            .unwrap();
        assert_eq!(row.state, PrMonitorState::Cancelled);
        assert!(
            !svc.workspace_has_active_pr_monitors(&ws).await,
            "no active monitors survive the archive sweep"
        );
        // The terminal monitor is untouched: same state, same updated_at.
        let untouched = svc
            .store()
            .get_pr_monitor(&terminal.monitor_id)
            .await
            .unwrap();
        assert_eq!(untouched.state, PrMonitorState::Completed);
        assert_eq!(
            untouched.updated_at, completed_row.updated_at,
            "the sweep never re-touches terminal rows"
        );
        // The sweep emitted `prMonitor:cancelled` for the swept monitor only.
        let cancelled_events = svc
            .store()
            .query_events(&intent_store::EventQuery {
                workspace_id: Some(ws.clone()),
                event_types: vec![PR_MONITOR_CANCELLED.to_string()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(cancelled_events.len(), 1, "one cancel, one event");
        assert_eq!(
            cancelled_events[0].data["monitorId"],
            json!(active.monitor_id.as_str())
        );
        assert_eq!(cancelled_events[0].data["state"], json!("cancelled"));
        // The owner learns why its watch stopped (store-only wake here: no
        // manager attached, so nothing can spawn a turn; the wake parks
        // behind the archived gate at most).
        let deadline =
            std::time::Instant::now() + intentd_test_support::test_timeout(Duration::from_secs(10));
        loop {
            let text = owner_messages(&svc, &owner).await;
            if text.contains("workspace was archived") {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "archive wake never delivered; last = {text}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        // The lifecycle walked the PR rungs: register promoted to
        // `pr_ready`, completion flipped to `pr_merged`, the re-register
        // promoted again, and the archive sweep's cancel lapsed the open
        // signal back to `pr_merged` (the completed monitor's merged signal
        // persists). The wait flag dropped with the sweep.
        assert!(!svc.workspace_is_waiting(&ws).await);
        assert_eq!(
            display_status_events(&svc, &ws).await,
            vec!["pr_ready", "pr_merged", "pr_ready", "pr_merged"]
        );
    }

    /// Wire `svc` to a settings registry loaded from a hand-edited
    /// `[prMonitor]` config section, the input the read-time clamps guard
    /// (the test overrides refuse out-of-range values instead). The `TempDir`
    /// must outlive the returned service.
    fn with_pr_monitor_config(svc: &Services, section: &str) -> (tempfile::TempDir, Services) {
        let dir = crate::test_support::test_tempdir("intentd-pr-monitor-clamp-");
        let path = dir.path().join("config.toml");
        std::fs::write(&path, format!("[prMonitor]\n{section}")).unwrap();
        let registry = Arc::new(crate::settings_registry::SettingsRegistry::load(&path).unwrap());
        (dir, svc.clone().with_settings_registry(registry))
    }

    #[tokio::test]
    async fn poll_and_debounce_intervals_clamp_to_their_floors() {
        use intent_core::config::{
            DEFAULT_PR_MONITOR_DEBOUNCE_SECONDS, DEFAULT_PR_MONITOR_POLL_SECONDS,
        };
        let (_db, _root, svc, _forge, _ws, _owner) = setup().await;
        assert_eq!(
            svc.pr_monitor_poll_interval(),
            Duration::from_secs(DEFAULT_PR_MONITOR_POLL_SECONDS)
        );
        assert_eq!(
            svc.pr_monitor_debounce(),
            Duration::from_secs(DEFAULT_PR_MONITOR_DEBOUNCE_SECONDS)
        );
        let (_dir, clamped) =
            with_pr_monitor_config(&svc, "pollSeconds = 1\ndebounceSeconds = 0\n");
        let effective = clamped.effective_settings().pr_monitor;
        assert_eq!((effective.poll_seconds, effective.debounce_seconds), (1, 0));
        assert_eq!(
            clamped.pr_monitor_poll_interval(),
            Duration::from_secs(MIN_PR_MONITOR_POLL_SECONDS)
        );
        assert_eq!(
            clamped.pr_monitor_debounce(),
            Duration::from_secs(MIN_PR_MONITOR_DEBOUNCE_SECONDS)
        );
    }

    /// The test overrides refuse a value the daemon would not honour: the
    /// read-time clamp would otherwise turn it into the nearest bound
    /// silently, e.g. a `0` debounce into a 10s wait that a test expecting
    /// an immediate wake mistakes for a delivery bug (intentd#2915).
    #[tokio::test]
    #[should_panic(expected = "with_pr_monitor_debounce_seconds(0) is below the 10s floor")]
    async fn debounce_override_below_the_floor_panics_at_the_call_site() {
        let (_db, _root, svc, _forge, _ws, _owner) = setup().await;
        let _ = svc.with_pr_monitor_debounce_seconds(0);
    }

    #[tokio::test]
    #[should_panic(expected = "with_pr_monitor_poll_seconds(1) is below the 10s floor")]
    async fn poll_override_below_the_floor_panics_at_the_call_site() {
        let (_db, _root, svc, _forge, _ws, _owner) = setup().await;
        let _ = svc.with_pr_monitor_poll_seconds(1);
    }

    #[tokio::test]
    #[should_panic(
        expected = "with_pr_monitor_hourly_request_budget(0) is below the 60 requests/hour floor"
    )]
    async fn hourly_budget_override_below_the_floor_panics_at_the_call_site() {
        let (_db, _root, svc, _forge, _ws, _owner) = setup().await;
        let _ = svc.with_pr_monitor_hourly_request_budget(0);
    }

    #[tokio::test]
    #[should_panic(
        expected = "with_pr_monitor_hourly_request_budget(5001) is above the 5000 requests/hour ceiling"
    )]
    async fn hourly_budget_override_above_the_ceiling_panics_at_the_call_site() {
        let (_db, _root, svc, _forge, _ws, _owner) = setup().await;
        let _ = svc.with_pr_monitor_hourly_request_budget(MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET + 1);
    }

    #[tokio::test]
    #[should_panic(expected = "with_pr_monitor_quota_share_percent(0) is below the 1% floor")]
    async fn quota_share_override_below_the_floor_panics_at_the_call_site() {
        let (_db, _root, svc, _forge, _ws, _owner) = setup().await;
        let _ = svc.with_pr_monitor_quota_share_percent(0);
    }

    #[tokio::test]
    #[should_panic(expected = "with_pr_monitor_quota_share_percent(101) is above the 100% ceiling")]
    async fn quota_share_override_above_the_ceiling_panics_at_the_call_site() {
        let (_db, _root, svc, _forge, _ws, _owner) = setup().await;
        let _ = svc.with_pr_monitor_quota_share_percent(MAX_PR_MONITOR_QUOTA_SHARE_PERCENT + 1);
    }

    /// Every bound itself is a legal override and reads back unchanged.
    #[tokio::test]
    async fn overrides_at_their_bounds_are_honoured() {
        let (_db, _root, svc, _forge, _ws, _owner) = setup().await;
        assert_eq!(
            svc.clone()
                .with_pr_monitor_debounce_seconds(MIN_PR_MONITOR_DEBOUNCE_SECONDS)
                .pr_monitor_debounce(),
            Duration::from_secs(MIN_PR_MONITOR_DEBOUNCE_SECONDS)
        );
        assert_eq!(
            svc.clone()
                .with_pr_monitor_poll_seconds(MIN_PR_MONITOR_POLL_SECONDS)
                .pr_monitor_poll_interval(),
            Duration::from_secs(MIN_PR_MONITOR_POLL_SECONDS)
        );
        for budget in [
            MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET,
            MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET,
        ] {
            assert_eq!(
                svc.clone()
                    .with_pr_monitor_hourly_request_budget(budget)
                    .pr_monitor_hourly_request_budget(),
                budget
            );
        }
        for percent in [
            MIN_PR_MONITOR_QUOTA_SHARE_PERCENT,
            MAX_PR_MONITOR_QUOTA_SHARE_PERCENT,
        ] {
            assert_eq!(
                svc.clone()
                    .with_pr_monitor_quota_share_percent(percent)
                    .pr_monitor_quota_share_percent(),
                percent
            );
        }
    }

    /// The hourly request budget getter clamps into [floor, ceiling]: a
    /// hand-edited config below 60 reads as 60 and one above GitHub's
    /// 5,000/h core quota reads as 5000, so the cadence math never plans
    /// more polling than the forge serves.
    #[tokio::test]
    async fn hourly_request_budget_clamps_to_floor_and_ceiling() {
        use intent_core::config::DEFAULT_PR_MONITOR_HOURLY_REQUEST_BUDGET;
        let (_db, _root, svc, _forge, _ws, _owner) = setup().await;
        assert_eq!(
            svc.pr_monitor_hourly_request_budget(),
            DEFAULT_PR_MONITOR_HOURLY_REQUEST_BUDGET
        );
        for (configured, read) in [
            (0, MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET),
            (1_000_000, MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET),
        ] {
            let (_dir, clamped) =
                with_pr_monitor_config(&svc, &format!("hourlyRequestBudget = {configured}\n"));
            assert_eq!(
                clamped
                    .effective_settings()
                    .pr_monitor
                    .hourly_request_budget,
                configured
            );
            assert_eq!(clamped.pr_monitor_hourly_request_budget(), read);
        }
    }

    /// The quota share getter clamps into [1, 100] the same way.
    #[tokio::test]
    async fn quota_share_percent_clamps_to_floor_and_ceiling() {
        use intent_core::config::DEFAULT_PR_MONITOR_QUOTA_SHARE_PERCENT;
        let (_db, _root, svc, _forge, _ws, _owner) = setup().await;
        assert_eq!(
            svc.pr_monitor_quota_share_percent(),
            DEFAULT_PR_MONITOR_QUOTA_SHARE_PERCENT
        );
        for (configured, read) in [
            (0, MIN_PR_MONITOR_QUOTA_SHARE_PERCENT),
            (250, MAX_PR_MONITOR_QUOTA_SHARE_PERCENT),
        ] {
            let (_dir, clamped) =
                with_pr_monitor_config(&svc, &format!("quotaSharePercent = {configured}\n"));
            assert_eq!(
                clamped.effective_settings().pr_monitor.quota_share_percent,
                configured
            );
            assert_eq!(clamped.pr_monitor_quota_share_percent(), read);
        }
    }
    #[intent_test_macros::daemon_test]
    async fn qualified_and_legacy_identical_names_numbers_keep_independent_records() {
        use crate::repository_read_source::tests::{run, ActualRead, ReadServer};
        fn body(reply: &Value) -> Value {
            assert_eq!(reply["result"]["isError"], false, "{reply}");
            serde_json::from_str(reply["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
        }
        let provider = ReadServer::new().await;
        let mut f = ActualRead::new(&provider).await;
        let forge = StubForge::new();
        f.auth.service = Arc::new(
            f.auth
                .service
                .as_ref()
                .clone()
                .with_source_control(Arc::new(forge.clone())),
        );
        f.auth
            .registry
            .apply(&[
                ("workspaceApi.toonOutput".into(), json!(false)),
                ("workspaceApi.maxOutputChars".into(), json!(0)),
            ])
            .unwrap();
        let gl = body(&run(&f.server(), "return await ws.mr.monitor(4);").await);
        let gh = body(
            &run(
                &f.server(),
                "return await ws.pr.monitor(4,{repo:'group/project'});",
            )
            .await,
        );
        assert_ne!(gl["monitor"]["monitorId"], gh["monitor"]["monitorId"]);
        assert_eq!(gl["monitor"]["repo"], gh["monitor"]["repo"]);
        assert_eq!(gl["monitor"]["prNumber"], gh["monitor"]["prNumber"]);
        assert_eq!(
            gl["monitor"]["resource"]["repository"]["provider"],
            "gitlab"
        );
        assert!(
            gh["monitor"].get("resource").is_none(),
            "legacy shape remains unchanged"
        );
        let all = body(&run(&f.server(), "return await ws.pr.monitors();").await);
        assert_eq!(all.as_array().unwrap().len(), 2);
        let before = forge.get_pr_calls.load(std::sync::atomic::Ordering::SeqCst);
        let stopped = body(
            &run(
                &f.server(),
                "return await ws.pr.unmonitor(4,{repo:'group/project'});",
            )
            .await,
        );
        assert_eq!(stopped["monitor"]["monitorId"], gh["monitor"]["monitorId"]);
        let left = body(&run(&f.server(), "return await ws.mr.monitors();").await);
        assert_eq!(left.as_array().unwrap().len(), 1);
        assert_eq!(left[0]["monitorId"], gl["monitor"]["monitorId"]);
        assert_eq!(
            forge.get_pr_calls.load(std::sync::atomic::Ordering::SeqCst),
            before
        );
    }
}
