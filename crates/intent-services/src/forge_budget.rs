//! The policy of the shared forge-call budget (`intent_store`
//! `forge_budget_repo`): which bucket a forge call draws from, how fast it
//! refills, how much it holds, and what each background forge job costs.
//!
//! - **Scope.** One bucket per tenant per forge instance
//!   ([`forge_budget_key`]): a tenant has one connection per instance, and
//!   the account identity (`CacheScope`) is process-local, so it is not a
//!   key.
//! - **Rate.** `prMonitor.hourlyRequestBudget` tokens an hour for every
//!   background forge job, lowered while a fresh quota probe says the
//!   forge's remaining quota cannot serve it: at most
//!   `prMonitor.quotaSharePercent` of the probed `remaining` until its
//!   reset. Capacity is a tenth of the hourly rate, at least
//!   [`FORGE_BUDGET_MIN_CAPACITY`].
//! - **Costs.** Reserved before a forge read and settled after it with the
//!   read's counted requests: a PR monitor poll [`PR_MONITOR_POLL_COST`], a
//!   PR record read [`RECORD_READ_COST`], a repository list
//!   [`REPOSITORY_LIST_COST`]. A background PR refresh run
//!   (`crate::pr_refresh_job`) is charged through the reads it makes.
//! - **Lists are not starved.** A denied repository list marks the bucket
//!   as waiting; until it is served (or its mark expires,
//!   [`FORGE_LIST_HOLD_TTL`] after its wait), smaller takes leave its cost
//!   in the bucket. With no list waiting, small takes have the whole
//!   bucket.
//! - On-demand (user) forge calls take no tokens. The probe's `remaining`
//!   counts them, so the refill slows when users spend quota.
//! - **Pause.** A rate-limited background call closes the bucket
//!   ([`Services::pause_sweeps_for_rate_limit`]) for every process of the
//!   tenant, and a recovered quota probe reopens it early
//!   ([`Services::maybe_lift_rate_limit_pause`]). The PR monitors' pause
//!   annotation is written in the same transaction as the pause or lift.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use intent_core::config::{
    MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET, MAX_PR_MONITOR_QUOTA_SHARE_PERCENT,
    MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET, MIN_PR_MONITOR_QUOTA_SHARE_PERCENT,
};
use intent_sourcecontrol::{RateLimitStatus, SourceControl};
use intent_store::{ForgeBudgetPolicy, ForgeBudgetStatus, ForgeGrant, ForgeProbe};

use crate::{rate_limit, Services};

/// The GitHub API the background sweeps call when no base URI is set.
const DEFAULT_GITHUB_API: &str = "https://api.github.com";

/// How long a background job waits when the budget cannot be read or
/// written (the store is unavailable, or this process lost the tenant).
const FORGE_BUDGET_UNAVAILABLE_WAIT: Duration = Duration::from_secs(60);

/// The smallest bucket: enough for a repository list plus a few polls.
pub(crate) const FORGE_BUDGET_MIN_CAPACITY: u64 = 50;

/// How long a recorded quota probe lowers the refill rate. GitHub's probe
/// runs at most once a minute; a probe older than this no longer describes
/// the window.
pub(crate) const FORGE_PROBE_FRESH_FOR: Duration = Duration::from_secs(5 * 60);

/// How long a denied repository list's mark outlives the wait it was told.
/// A deferred list is retried by a later sweep once its cached deferral
/// ages out ([`crate::pr_discovery::WINDOW`]), so two windows cover a live
/// waiter; a waiter that stopped retrying holds small takes back no longer.
pub(crate) const FORGE_LIST_HOLD_TTL: Duration =
    Duration::from_secs(2 * crate::pr_discovery::WINDOW.as_secs());

/// One PR monitor poll: the PR read, its reviews and its comments.
pub(crate) const PR_MONITOR_POLL_COST: u64 = crate::pr_monitor::PR_MONITOR_REQUESTS_PER_POLL;

/// One background PR record read (the record, plus retry and redirect hops).
pub(crate) const RECORD_READ_COST: u64 = 4;

/// A capped repository-wide PR list (every page).
pub(crate) const REPOSITORY_LIST_COST: u64 = crate::pr_discovery::LIST_RESERVATION as u64;

/// The bucket of a forge instance: `<provider>:<instance base URL>`, the
/// provider and the URL's scheme and host lowercased, without a trailing
/// slash, so spellings of one instance share a bucket.
pub(crate) fn forge_budget_key(provider: &str, instance_base_url: &str) -> String {
    let url = instance_base_url.trim().trim_end_matches('/');
    let (origin, path) = match url.find("://") {
        Some(scheme_end) => {
            let rest = &url[scheme_end + 3..];
            let split = scheme_end + 3 + rest.find('/').unwrap_or(rest.len());
            url.split_at(split)
        }
        None => (url, ""),
    };
    format!(
        "{}:{}{path}",
        provider.trim().to_ascii_lowercase(),
        origin.to_ascii_lowercase()
    )
}

/// The budget policy for an hourly rate and a quota share, each clamped
/// into its setting's range.
pub(crate) fn forge_budget_policy(rate_per_hour: u64, share_percent: u64) -> ForgeBudgetPolicy {
    let rate_per_hour = rate_per_hour.clamp(
        MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET,
        MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET,
    );
    ForgeBudgetPolicy {
        rate_per_hour,
        capacity: (rate_per_hour / 10).max(FORGE_BUDGET_MIN_CAPACITY),
        share_percent: share_percent.clamp(
            MIN_PR_MONITOR_QUOTA_SHARE_PERCENT,
            MAX_PR_MONITOR_QUOTA_SHARE_PERCENT,
        ),
        probe_fresh_for: FORGE_PROBE_FRESH_FOR,
        hold_min_cost: REPOSITORY_LIST_COST,
        hold_ttl: FORGE_LIST_HOLD_TTL,
    }
}

/// The answer to a background job's take ([`Services::take_sweep_budget`]).
#[derive(Debug)]
pub(crate) enum SweepBudget {
    /// The cost was reserved; settle it with the counted requests.
    Granted(SweepReservation),
    /// Too few tokens (or the budget is unavailable): make no forge call
    /// and come back after this long. Not a failure.
    Wait(Duration),
    /// The rate-limit pause is in force.
    Paused,
}

/// A granted take: the run counts its HTTP attempts on [`Self::attempts`]
/// and settles them ([`Self::settle`]). A reservation dropped unsettled (the
/// run was cancelled) settles in the background with the attempts counted
/// so far, as the in-memory budget's lease refunded on drop.
pub(crate) struct SweepReservation {
    services: Option<Box<Services>>,
    reserved: u64,
    attempts: Arc<AtomicU64>,
}

impl std::fmt::Debug for SweepReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SweepReservation")
            .field("reserved", &self.reserved)
            .field("attempts", &self.attempts)
            .finish_non_exhaustive()
    }
}

impl SweepReservation {
    /// The reserved cost.
    pub(crate) fn reserved(&self) -> u64 {
        self.reserved
    }

    /// The counter the run's admission check increments per HTTP attempt.
    pub(crate) fn attempts(&self) -> Arc<AtomicU64> {
        self.attempts.clone()
    }

    /// Refunds or charges the difference between the reservation and the
    /// counted attempts.
    pub(crate) async fn settle(mut self) {
        if let Some(services) = self.services.take() {
            services
                .settle_sweep_budget(self.reserved, self.attempts.load(Ordering::SeqCst))
                .await;
        }
    }
}

impl Drop for SweepReservation {
    fn drop(&mut self) {
        let Some(services) = self.services.take() else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let (reserved, used) = (self.reserved, self.attempts.load(Ordering::SeqCst));
        drop(intent_core::spawn_daemon(async move {
            services.settle_sweep_budget(reserved, used).await;
        }));
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn status_from_probe(probe: ForgeProbe) -> Option<RateLimitStatus> {
    (probe != ForgeProbe::default()).then_some(RateLimitStatus {
        reset_at: probe.reset_at,
        remaining: probe.remaining,
        limit: probe.limit,
    })
}

impl Services {
    /// The forge budget policy from the live settings
    /// (`prMonitor.hourlyRequestBudget`, `prMonitor.quotaSharePercent`).
    pub(crate) fn forge_budget_policy(&self) -> ForgeBudgetPolicy {
        forge_budget_policy(
            self.pr_monitor_hourly_request_budget(),
            self.pr_monitor_quota_share_percent(),
        )
    }

    /// The budget the background sweeps draw from: the configured GitHub
    /// instance, the one the sweeps' source control calls.
    pub(crate) fn sweep_forge_key(&self) -> String {
        forge_budget_key(
            "github",
            self.github_api_base_uri
                .as_deref()
                .unwrap_or(DEFAULT_GITHUB_API),
        )
    }

    /// Records a deadline a row-locked write answered (a take, pause or
    /// lift): it may lower the copy.
    fn note_forge_pause(&self, paused_until_ms: Option<i64>) {
        self.forge_pause_seen
            .store(paused_until_ms.unwrap_or(0), Ordering::SeqCst);
    }

    /// Records a deadline a plain read saw: it only raises the copy, so a
    /// read that started before a pause and returns after it cannot reopen
    /// the per-attempt check. A lift elsewhere is seen at the next take.
    fn note_forge_pause_read(&self, paused_until_ms: Option<i64>) {
        if let Some(until) = paused_until_ms {
            self.forge_pause_seen.fetch_max(until, Ordering::SeqCst);
        }
    }

    /// Whether the last pause this process saw on the budget row is still
    /// in force: the synchronous check a running background read makes
    /// before each HTTP attempt. Every run starts with a take, which
    /// reads the row itself.
    pub(crate) fn forge_pause_seen_in_force(&self) -> bool {
        self.forge_pause_seen.load(Ordering::SeqCst) > now_ms()
    }

    /// The sweep budget row, `None` before its first write or when the
    /// store cannot be read (logged; a take then decides).
    async fn sweep_forge_status(&self) -> Option<ForgeBudgetStatus> {
        match self
            .store
            .forge_budget_status(&self.sweep_forge_key())
            .await
        {
            Ok(status) => {
                self.note_forge_pause_read(status.and_then(|s| s.paused_until_ms));
                status
            }
            // Fail open: callers that only read the pause (a user refresh,
            // the `pausedUntil` surfaces) go on; every background run still
            // takes from the budget first, and a failed take defers it.
            Err(error) => {
                tracing::debug!(%error, "forge budget: reading the pause failed");
                None
            }
        }
    }

    /// True while the forge rate-limit pause on the sweep budget is in
    /// force (monorepo#2961), whichever process opened it: forge-touching
    /// background work is skipped, silently — the one WARN for the window
    /// was logged when the pause opened.
    pub(crate) async fn sweeps_rate_limited(&self) -> bool {
        self.sweep_forge_status()
            .await
            .and_then(|s| s.paused_for())
            .is_some()
    }

    /// How long the pause is still in force, `None` while it is open.
    pub(crate) async fn sweep_rate_limit_remaining(&self) -> Option<Duration> {
        self.sweep_forge_status().await.and_then(|s| s.paused_for())
    }

    /// The RFC 3339 (whole-second) deadline of the pause in force, or
    /// `None` while it is open — the `pausedUntil` value the PR-monitor
    /// surfaces carry so a checklist can be labelled stale.
    pub(crate) async fn sweep_rate_limit_paused_until(&self) -> Option<String> {
        let status = self.sweep_forge_status().await?;
        status.paused_for()?;
        status
            .paused_until_ms
            .map(intent_store::forge_pause_deadline_rfc3339)
    }

    /// The pause annotation a PR monitor carries as `lastError` while the
    /// pause is in force, naming its deadline: the error a rate-limited
    /// fetch resolves to. It is never the annotation a write-back lands —
    /// the store keeps the row's own (`PrMonitorPollUpdate::last_error`);
    /// the rows are stamped and cleared only with the pause and lift writes.
    pub(crate) async fn rate_limit_pause_error(&self) -> String {
        rate_limit::pause_error(self.sweep_rate_limit_paused_until().await.as_deref())
    }

    /// Takes `cost` tokens from the sweep budget before a background forge
    /// run. A store failure answers
    /// [`SweepBudget::Wait`] (fail closed): without the budget no
    /// background call is made.
    pub(crate) async fn take_sweep_budget(&self, cost: u64) -> SweepBudget {
        let policy = self.forge_budget_policy();
        match self
            .store
            .take_forge_budget(&self.sweep_forge_key(), cost, &policy)
            .await
        {
            Ok(ForgeGrant::Granted { .. }) => {
                self.note_forge_pause(None);
                SweepBudget::Granted(SweepReservation {
                    services: Some(Box::new(self.clone())),
                    reserved: cost,
                    attempts: Arc::new(AtomicU64::new(0)),
                })
            }
            Ok(ForgeGrant::Wait(wait)) => {
                self.note_forge_pause(None);
                SweepBudget::Wait(wait)
            }
            Ok(ForgeGrant::Paused(left)) => {
                self.note_forge_pause(Some(
                    now_ms().saturating_add(i64::try_from(left.as_millis()).unwrap_or(i64::MAX)),
                ));
                SweepBudget::Paused
            }
            Err(error) => {
                tracing::debug!(%error, "forge budget: take failed; deferring the background call");
                SweepBudget::Wait(FORGE_BUDGET_UNAVAILABLE_WAIT)
            }
        }
    }

    /// Settles a granted take once the run counted its HTTP attempts.
    async fn settle_sweep_budget(&self, reserved: u64, used: u64) {
        let policy = self.forge_budget_policy();
        if let Err(error) = self
            .store
            .settle_forge_budget(&self.sweep_forge_key(), reserved, used, &policy)
            .await
        {
            tracing::debug!(%error, reserved, used, "forge budget: settle failed");
        }
    }

    /// The forge's quota, probed at most once per provider interval across
    /// every process of the tenant: the process that claims the probe asks
    /// the forge and records the result; the others reuse the recorded
    /// result while it is younger than the interval. A claim whose probe
    /// is in flight (or whose claimant died) reads as no evidence until the
    /// interval ends.
    pub(crate) async fn forge_quota_probe(
        &self,
        sc: &dyn SourceControl,
    ) -> Option<RateLimitStatus> {
        let key = self.sweep_forge_key();
        let interval = sc.rate_limit_probe_interval();
        match self.store.claim_forge_probe(&key, interval).await {
            Ok(true) => {
                let status = match sc.rate_limit_status().await {
                    Ok(status) => Some(status),
                    Err(error) => {
                        tracing::debug!(%error, "forge quota probe failed; quota remains unknown");
                        None
                    }
                };
                let probe = status.map_or_else(ForgeProbe::default, |s| ForgeProbe {
                    remaining: s.remaining,
                    limit: s.limit,
                    reset_at: s.reset_at,
                });
                if let Err(error) = self
                    .store
                    .record_forge_probe(&key, &probe, &self.forge_budget_policy())
                    .await
                {
                    tracing::debug!(%error, "forge budget: recording the quota probe failed");
                }
                status
            }
            Ok(false) => {
                let status = self.store.forge_budget_status(&key).await.ok().flatten()?;
                let probed = status.probed_at_ms?;
                let age = u64::try_from(status.now_ms.saturating_sub(probed)).unwrap_or(0);
                (Duration::from_millis(age) < interval)
                    .then(|| status_from_probe(status.probe))
                    .flatten()
            }
            Err(error) => {
                tracing::debug!(%error, "forge budget: claiming the quota probe failed");
                None
            }
        }
    }

    /// A background forge call failed with `Error::RateLimited`: close the
    /// sweep budget for every process of the tenant until the quota window
    /// resets — the forge-reported reset plus a margin, clamped, else a
    /// fixed fallback ([`rate_limit::pause_duration`]). Exactly one WARN
    /// per pause window (the call that opened it); a repeat trigger
    /// extends the deadline silently. Opening or extending the pause stamps
    /// the deadline on every active PR monitor's `lastError` in the same
    /// transaction (`Store::pause_forge_budget`), so a monitor whose
    /// checklist goes stale says so; the stamp leaves the rows'
    /// concurrency token alone and the first successful post-pause poll
    /// clears it. The probe runs before the write, never under it.
    pub(crate) async fn pause_sweeps_for_rate_limit(
        &self,
        sc: &Arc<dyn SourceControl>,
        detail: &str,
    ) {
        let status = self.forge_quota_probe(sc.as_ref()).await;
        // A rejection followed by already-healthy counters is contradictory
        // evidence, not recovery (secondary limits and unmeasured resources
        // also look this way). Keep a bounded fallback pause; those same
        // counters cannot lift it early.
        let allow_early_lift =
            !status.is_some_and(|s| rate_limit::quota_recovered(s.remaining, s.limit));
        let reset_unix = status.filter(|_| allow_early_lift).and_then(|s| s.reset_at);
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let pause = rate_limit::pause_duration(reset_unix, now_unix);
        match self
            .store
            .pause_forge_budget(&self.sweep_forge_key(), pause, allow_early_lift)
            .await
        {
            Ok(change) => {
                self.note_forge_pause(Some(change.paused_until_ms));
                if change.opened {
                    tracing::warn!(
                        pause_secs = pause.as_secs(),
                        reset_unix,
                        detail,
                        "forge rate limit hit: pausing pr refresh, git root + pr monitor sweeps \
                         for every process"
                    );
                }
            }
            // A request handle (a replica) cannot write the budget; the
            // owner's own background calls hit the limit and pause it.
            Err(error @ intent_core::Error::NotOwner(_)) => tracing::debug!(
                %error,
                detail,
                "forge rate limit hit: this handle cannot record the pause"
            ),
            Err(error) => tracing::warn!(
                %error,
                detail,
                "forge rate limit hit: recording the pause failed"
            ),
        }
    }

    /// While the pause in force allows an early lift, consult the shared
    /// quota probe and lift it once the PR-read quota recovered
    /// ([`rate_limit::quota_recovered`]: a reported `remaining` at or above
    /// `max(500, 10% of limit)`), instead of sitting out the full `reset +
    /// margin` window. A probe failure, a host without the signal, or a
    /// quota still below the floor keeps the deadline.
    ///
    /// Returns the probe's status when this call lifted the pause (so the
    /// caller can plan its cadence on it without a second probe) and `None`
    /// otherwise. The lift is a compare-and-set on the deadline read before
    /// the probe, so a pause another process extended or reopened meanwhile
    /// stays; it clears that deadline's annotation from the PR monitors in
    /// the same transaction (`Store::lift_forge_budget_pause`), so a newer
    /// pause's stamp is never erased.
    pub(crate) async fn maybe_lift_rate_limit_pause(
        &self,
        sc: &Arc<dyn SourceControl>,
    ) -> Option<RateLimitStatus> {
        let read = self.sweep_forge_status().await?;
        read.paused_for()?;
        let until_ms = read.paused_until_ms?;
        if !read.pause_early_lift {
            return None;
        }
        let status = self.forge_quota_probe(sc.as_ref()).await?;
        if !rate_limit::quota_recovered(status.remaining, status.limit) {
            tracing::debug!(
                remaining = status.remaining,
                limit = status.limit,
                until_ms,
                "forge rate limit pause: quota not recovered; keeping the deadline"
            );
            return None;
        }
        match self
            .store
            .lift_forge_budget_pause(&self.sweep_forge_key(), until_ms)
            .await
        {
            Ok(true) => {
                self.note_forge_pause(None);
                tracing::info!(
                    remaining = status.remaining,
                    limit = status.limit,
                    until_ms,
                    "forge quota recovered: lifting the sweep rate-limit pause early"
                );
                Some(status)
            }
            Ok(false) => {
                tracing::debug!(
                    until_ms,
                    "forge rate limit pause: the window moved during the probe; not lifting"
                );
                None
            }
            Err(error) => {
                tracing::debug!(%error, "forge rate limit pause: lifting failed");
                None
            }
        }
    }

    /// Sets every active PR monitor's pause annotation to the sweep budget's
    /// pause in force: stripped when none is (a restart can find rows
    /// naming a pause that was lifted, or a deadline from before the budget
    /// kept the pause), else the deadline in force (a monitor write can
    /// carry a deadline read before a lift and a shorter replacement
    /// pause). The read and the write share the budget row's lock, so every
    /// other process's pause or lift lands before or after both. Fail-soft:
    /// the first successful poll after the deadline clears each row anyway.
    pub(crate) async fn reconcile_pr_monitor_pauses(&self) {
        match self
            .store
            .reconcile_pr_monitor_pauses_with_forge(&self.sweep_forge_key())
            .await
        {
            Ok(until_ms) => {
                self.note_forge_pause(until_ms);
                tracing::debug!(
                    paused = until_ms.is_some(),
                    "forge rate limit pause: reconciled the pr monitors"
                );
            }
            Err(error @ intent_core::Error::NotOwner(_)) => tracing::debug!(
                %error,
                "forge rate limit pause: this handle cannot reconcile the pr monitors"
            ),
            Err(error) => tracing::warn!(
                %error,
                "forge rate limit pause: failed to reconcile the pause on active pr monitors"
            ),
        }
    }
}

#[cfg(test)]
impl Services {
    /// Test seam: spends the sweep budget down to its floor, so every take
    /// waits for minutes (the default rate refills a token in seconds).
    pub(crate) async fn exhaust_forge_budget(&self) {
        let policy = self.forge_budget_policy();
        let key = self.sweep_forge_key();
        // Create and refill the row first (a new row's first take refills it
        // from the epoch), then an overrun charge takes it to `-capacity`.
        self.store
            .take_forge_budget(&key, 1, &policy)
            .await
            .expect("take from the forge budget");
        self.store
            .settle_forge_budget(&key, 0, policy.capacity.saturating_mul(2), &policy)
            .await
            .expect("charge the forge budget");
        assert!(
            matches!(
                self.store.take_forge_budget(&key, 1, &policy).await,
                Ok(ForgeGrant::Wait(_))
            ),
            "the forge budget ran dry"
        );
    }

    /// Test seam: opens (or extends) the pause as a rate-limited call of
    /// this process would, without the probe.
    pub(crate) async fn pause_forge_budget_for(
        &self,
        pause: Duration,
        early_lift: bool,
    ) -> intent_store::ForgePauseChange {
        let change = self
            .store
            .pause_forge_budget(&self.sweep_forge_key(), pause, early_lift)
            .await
            .expect("pause the forge budget");
        self.note_forge_pause(Some(change.paused_until_ms));
        change
    }

    /// Test seam: the pause deadline elapses now (no annotation write, as a
    /// natural expiry).
    pub(crate) async fn expire_forge_pause(&self) {
        self.store
            .expire_forge_budget_state(&self.sweep_forge_key(), true, false)
            .await
            .expect("expire the forge pause");
        self.note_forge_pause(None);
    }

    /// Test seam: the next probe is due now.
    pub(crate) async fn expire_forge_probe(&self) {
        self.store
            .expire_forge_budget_state(&self.sweep_forge_key(), false, true)
            .await
            .expect("expire the forge probe");
    }
}

/// A budget edit made by another process (test seam).
#[cfg(test)]
pub(crate) enum OtherProcessBudgetEdit {
    /// A rate-limited call opens (or extends) the pause.
    Pause(Duration),
    /// The pause deadline elapses.
    EndPause,
}

/// Test seam: another process edits the budget row of the database at
/// `db` — its own store handle on its own runtime thread — while the caller
/// blocks, e.g. inside a synchronous forge hook.
#[cfg(test)]
pub(crate) fn edit_forge_budget_from_another_process(
    db: &std::path::Path,
    key: &str,
    edit: OtherProcessBudgetEdit,
) {
    let db = db.to_path_buf();
    let key = key.to_string();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let store = intent_store::Store::open(&db).await.expect("open store");
            match edit {
                OtherProcessBudgetEdit::Pause(pause) => {
                    store
                        .pause_forge_budget(&key, pause, true)
                        .await
                        .expect("pause");
                }
                OtherProcessBudgetEdit::EndPause => store
                    .expire_forge_budget_state(&key, true, false)
                    .await
                    .expect("end the pause"),
            }
        });
    })
    .join()
    .expect("the other process's edit");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_policy_follows_the_settings_within_their_ranges() {
        let default = forge_budget_policy(1500, 50);
        assert_eq!(default.rate_per_hour, 1500);
        assert_eq!(default.capacity, 150, "a tenth of the hourly rate");
        assert_eq!(default.share_percent, 50);
        assert_eq!(default.probe_fresh_for, FORGE_PROBE_FRESH_FOR);
        let small = forge_budget_policy(0, 0);
        assert_eq!(small.rate_per_hour, MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET);
        assert_eq!(small.capacity, FORGE_BUDGET_MIN_CAPACITY, "at least 50");
        assert_eq!(small.share_percent, MIN_PR_MONITOR_QUOTA_SHARE_PERCENT);
        let large = forge_budget_policy(u64::MAX, 1000);
        assert_eq!(large.rate_per_hour, MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET);
        assert_eq!(large.capacity, 500);
        assert_eq!(large.share_percent, 100);
    }

    #[test]
    fn every_job_cost_fits_the_smallest_bucket() {
        for cost in [PR_MONITOR_POLL_COST, REPOSITORY_LIST_COST, RECORD_READ_COST] {
            assert!(cost <= FORGE_BUDGET_MIN_CAPACITY, "cost {cost}");
        }
        assert_eq!(PR_MONITOR_POLL_COST, 3);
        assert_eq!(REPOSITORY_LIST_COST, 40);
    }

    // Only a repository list marks the budget as waiting; every smaller
    // background take holds back for it, and the smallest bucket still
    // fits a list plus the largest small take, so a held take is never
    // denied forever while the list waits.
    #[test]
    fn small_background_takes_hold_back_for_a_waiting_list() {
        let policy = forge_budget_policy(MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET, 50);
        assert_eq!(policy.hold_min_cost, REPOSITORY_LIST_COST);
        for small in [PR_MONITOR_POLL_COST, RECORD_READ_COST] {
            assert!(small < policy.hold_min_cost, "cost {small}");
            assert!(
                small + REPOSITORY_LIST_COST <= policy.capacity,
                "cost {small}"
            );
        }
        assert!(FORGE_LIST_HOLD_TTL >= 2 * crate::pr_discovery::WINDOW);
    }

    #[test]
    fn spellings_of_one_instance_share_a_key() {
        let key = forge_budget_key("github", "https://api.github.com");
        assert_eq!(key, "github:https://api.github.com");
        assert_eq!(forge_budget_key("GitHub", "HTTPS://API.GitHub.com/"), key);
        assert_eq!(
            forge_budget_key("gitlab", "https://Git.Example.com/GitLab/"),
            "gitlab:https://git.example.com/GitLab",
            "a path keeps its case"
        );
        assert_ne!(forge_budget_key("gitlab", "https://api.github.com"), key);
    }

    #[tokio::test]
    async fn the_services_policy_reads_the_live_settings() {
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("test.db"))
            .await
            .unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            "[prMonitor]\nhourlyRequestBudget = 3000\nquotaSharePercent = 20\n",
        )
        .unwrap();
        let registry =
            std::sync::Arc::new(crate::settings_registry::SettingsRegistry::load(&path).unwrap());
        let svc = Services::new(store).with_settings_registry(registry);
        let policy = svc.forge_budget_policy();
        assert_eq!(
            (policy.rate_per_hour, policy.capacity, policy.share_percent),
            (3000, 300, 20)
        );
    }

    /// Replaces the deleted cadence-planner quota math tests: verifies that
    /// the shared `forge_budget` bucket slows its refill rate monotonically
    /// as probed remaining quota drops, defers when remaining quota is zero,
    /// clamps out-of-range share/rate settings, and falls back to the hourly
    /// budget rate when the probe has no future reset window.
    #[tokio::test]
    async fn probed_remaining_quota_slows_refill_monotonically_and_clamps_settings() {
        assert_eq!(
            forge_budget_policy(1500, 0).share_percent,
            MIN_PR_MONITOR_QUOTA_SHARE_PERCENT
        );
        assert_eq!(
            forge_budget_policy(1500, 250).share_percent,
            MAX_PR_MONITOR_QUOTA_SHARE_PERCENT
        );
        assert_eq!(
            forge_budget_policy(0, 50).rate_per_hour,
            MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET
        );

        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("budget.db"))
            .await
            .unwrap();
        let policy = forge_budget_policy(1500, 50);
        let wait_for_probe = |key: &str, probe: Option<ForgeProbe>| {
            let store = store.clone();
            let key = key.to_string();
            async move {
                // Drain the bucket completely first so the next take returns Wait.
                assert!(matches!(
                    store
                        .take_forge_budget(&key, policy.capacity, &policy)
                        .await
                        .unwrap(),
                    ForgeGrant::Granted { .. }
                ));
                if let Some(p) = probe {
                    store.record_forge_probe(&key, &p, &policy).await.unwrap();
                }
                match store
                    .take_forge_budget(&key, PR_MONITOR_POLL_COST, &policy)
                    .await
                    .unwrap()
                {
                    ForgeGrant::Wait(wait) => wait,
                    other => panic!("expected Wait on empty bucket, got {other:?}"),
                }
            }
        };

        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let reset_in_half_hour = now_secs + 1_800;
        let baseline_wait = wait_for_probe("github:baseline", None).await;
        // A probe whose reset is already in the past falls back to hourly budget alone.
        let past_reset_wait = wait_for_probe(
            "github:past-reset",
            Some(ForgeProbe {
                remaining: Some(10),
                limit: Some(5000),
                reset_at: Some(now_secs - 10),
            }),
        )
        .await;
        assert!(
            past_reset_wait.abs_diff(baseline_wait) <= Duration::from_secs(1),
            "past reset falls back to hourly rate: past={past_reset_wait:?}, baseline={baseline_wait:?}"
        );

        // Monotone non-increasing wait as remaining quota grows (0 -> 4000),
        // and low remaining quota stretches the wait beyond the hourly budget.
        let mut prev_wait = Duration::MAX;
        for (idx, remaining) in [0_u64, 6, 30, 300, 4000].into_iter().enumerate() {
            let wait = wait_for_probe(
                &format!("github:rem-{idx}"),
                Some(ForgeProbe {
                    remaining: Some(remaining),
                    limit: Some(5000),
                    reset_at: Some(reset_in_half_hour),
                }),
            )
            .await;
            assert!(
                wait <= prev_wait.saturating_add(Duration::from_millis(50)),
                "remaining {remaining} waited {wait:?} > previous {prev_wait:?}"
            );
            prev_wait = wait;
        }
        let low_wait = wait_for_probe(
            "github:low-300",
            Some(ForgeProbe {
                remaining: Some(300),
                limit: Some(5000),
                reset_at: Some(reset_in_half_hour),
            }),
        )
        .await;
        assert!(
            low_wait > baseline_wait * 3,
            "300 remaining / 50% / 1800s must slow refill well past hourly budget: low={low_wait:?}, baseline={baseline_wait:?}"
        );
    }
}
