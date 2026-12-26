//! PR monitors as the keyed `pr.monitor` job, [`PR_MONITOR_JOB`]
//! ([`PrMonitorPollJob`]), on the job runner of both daemons (`crate::jobs`).
//!
//! Each monitored PR with at least one active, target-resolved monitor has one
//! `pr.monitor` job row keyed by `<provider>:<instance>/<project>#<n>`, which
//! triggers on `pr_monitor` keep in step with the monitors (`intent_store`'s
//! `pr_monitor_job_repo`). One run ([`Services::poll_pr_monitor_job_key`]):
//! 1. Loads every active, target-resolved monitor for that PR key. If none
//!    remain, returns [`JobNext::Remove`].
//! 2. Cancels monitors whose owning agent is deleted or retired without making
//!    a forge call (replacing the old boot rehydration's owner-gone sweep).
//! 3. Computes the PR's cadence interval: `max(pollSeconds, workspace tier)`,
//!    taking the shortest interval across the PR's active workspaces.
//! 4. For legacy GitHub monitors on the key:
//!    - Delivers/clears any pre-coalescing upgrade pending sets.
//!    - Checks the shared forge rate-limit pause (and attempts an early lift
//!      via the shared quota probe); while paused, defers with jitter and makes
//!      no forge call.
//!    - Takes [`PR_MONITOR_POLL_COST`] from the shared forge budget (which also
//!      honors the list hold); an empty bucket or active list hold defers with
//!      jitter without a forge call, job failure, or `lastError`.
//!    - Performs ONE shared fetch for all legacy monitors on the PR, computes
//!      stateless catch-up from stored `lastPolledAt` stamps (`> 2 * interval`
//!      skips debounce), diffs/persists/delivers each monitor, and settles the
//!      budget reservation with actual HTTP attempts.
//! 5. For qualified (`CapturedRequest`) monitors on the key: runs each monitor
//!    under its retained authority (still under the PR key's job lease, with no
//!    separate poll lane or per-monitor poll lease).
//! 6. Returns [`JobNext::Remove`] if no active monitors remain for the key, or
//!    [`JobNext::After`] the minimum of the cadence interval and any remaining
//!    debounce deadline.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use intent_core::{
    now_iso, parse_iso, AgentStatus, Error, PrMonitor, PrMonitorState, Result, WorkspaceId,
};
use intent_store::{
    JobState, MonitorTargetProvenance, PersistedMonitorTarget, QualifiedPrMonitor,
    PR_MONITOR_JOB_KIND,
};
use time::OffsetDateTime;

use crate::jobs::{JobClass, JobContext, JobFuture, JobHandler, JobNext, JobPlacement, JobSpec};
use crate::pr_monitor::{
    pending_survives_recompute, polled_within, pr_key, prune_pr_cache, read_pr_via,
    OverlapListings, PrReadPolicy,
};
use crate::{pr_ops, Services};

/// The job kind of a PR monitor's background poll; the key is
/// `<provider>:<instance>/<project>#<n>`.
pub const PR_MONITOR_JOB: &str = PR_MONITOR_JOB_KIND;

/// How long a run waits when the pause's end cannot be read.
const PAUSE_FALLBACK_WAIT: Duration = Duration::from_secs(60);

/// The background PR monitor poll of one PR key per run. See the
/// [module docs](self).
#[derive(Debug, Default)]
pub struct PrMonitorPollJob;

impl JobHandler for PrMonitorPollJob {
    fn spec(&self) -> JobSpec {
        JobSpec::keyed(PR_MONITOR_JOB, JobClass::Forge).with_placement(JobPlacement::RuntimeHost)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        Box::pin(async move { ctx.services().poll_pr_monitor_job_key(&ctx.run().key).await })
    }
}

/// `wait` plus up to a tenth of `interval`, so keys deferred together by a
/// pause or an empty bucket do not all wake at once.
fn spread(wait: Duration, interval: Duration) -> Duration {
    wait + interval.mul_f64(0.1 * crate::jobs::unit_random())
}

impl Services {
    /// One background poll of every active monitor sharing `key`
    /// (`<provider>:<instance>/<project>#<n>`). Runs under the PR key's job
    /// lease with write guarding active.
    pub(crate) async fn poll_pr_monitor_job_key(&self, key: &str) -> Result<JobNext> {
        let now = OffsetDateTime::now_utc();
        self.poll_pr_monitor_job_key_at(key, now).await
    }

    pub(crate) async fn poll_pr_monitor_job_key_at(
        &self,
        key: &str,
        now: OffsetDateTime,
    ) -> Result<JobNext> {
        let rows = self.store.load_active_pr_monitors_for_key(key).await?;
        if rows.is_empty() {
            return Ok(JobNext::Remove);
        }

        // Owner-gone check (replaces the old boot rehydration): cancel monitors
        // whose owning agent is deleted or retired without touching the forge.
        let mut active = Vec::with_capacity(rows.len());
        for record in rows {
            let legacy = matches!(
                record.target(),
                PersistedMonitorTarget::Resolved {
                    provenance: MonitorTargetProvenance::LegacyGithubWriter,
                    ..
                }
            );
            let mut monitor = record.monitor().clone();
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
                let stamp = now_iso();
                self.store
                    .update_pr_monitor_state(&monitor.monitor_id, PrMonitorState::Cancelled, &stamp)
                    .await?;
                monitor.state = PrMonitorState::Cancelled;
                monitor.updated_at = stamp;
                if legacy {
                    self.emit_pr_monitor_event(
                        intent_core::events::PR_MONITOR_CANCELLED,
                        &monitor,
                        None,
                    )
                    .await;
                }
                self.maybe_emit_display_status_changed(&monitor.workspace_id)
                    .await;
                self.maybe_emit_waiting_changed(&monitor.workspace_id).await;
                continue;
            }
            active.push(record);
        }
        if active.is_empty() {
            return Ok(JobNext::Remove);
        }

        let workspace_ids: Vec<WorkspaceId> = active
            .iter()
            .map(|r| r.monitor().workspace_id.clone())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let intervals = self
            .workspace_automatic_check_intervals(&workspace_ids, now)
            .await?;
        let poll_secs = self.pr_monitor_poll_interval().as_secs();
        let pr_interval_secs = active
            .iter()
            .map(|r| {
                poll_secs.max(
                    intervals
                        .get(&r.monitor().workspace_id)
                        .copied()
                        .unwrap_or(poll_secs),
                )
            })
            .min()
            .unwrap_or(poll_secs);
        let interval = Duration::from_secs(pr_interval_secs);

        let mut legacy_monitors = Vec::new();
        let mut qualified_rows = Vec::new();
        for record in active {
            match record.target() {
                PersistedMonitorTarget::Resolved {
                    provenance: MonitorTargetProvenance::LegacyGithubWriter,
                    ..
                } => legacy_monitors.push(record.monitor().clone()),
                PersistedMonitorTarget::Resolved {
                    provenance: MonitorTargetProvenance::CapturedRequest,
                    ..
                } => qualified_rows.push(record),
                _ => {}
            }
        }

        let mut next_delay = interval;
        let mut any_remaining = false;

        if !legacy_monitors.is_empty() {
            let (remaining, legacy_next) = Box::pin(self.poll_legacy_pr_monitor_group(
                legacy_monitors,
                pr_interval_secs,
                interval,
                now,
            ))
            .await?;
            any_remaining |= remaining;
            next_delay = next_delay.min(legacy_next);
        }

        if !qualified_rows.is_empty() {
            let (remaining, qual_next) =
                Box::pin(self.poll_qualified_pr_monitor_group(qualified_rows, interval, now)).await;
            any_remaining |= remaining;
            next_delay = next_delay.min(qual_next);
        }

        if !any_remaining
            && self
                .store
                .load_active_pr_monitors_for_key(key)
                .await?
                .is_empty()
        {
            self.prune_unmonitored_pr_cache().await;
            return Ok(JobNext::Remove);
        }

        Ok(JobNext::After(next_delay))
    }

    async fn prune_unmonitored_pr_cache(&self) {
        if let Ok(active) = self.store.load_active_pr_monitors().await {
            let monitored: HashSet<_> = active.iter().map(pr_key).collect();
            prune_pr_cache(&self.pr_cache, &monitored);
        }
    }

    async fn poll_legacy_pr_monitor_group(
        &self,
        monitors: Vec<PrMonitor>,
        pr_interval_secs: u64,
        interval: Duration,
        now: OffsetDateTime,
    ) -> Result<(bool, Duration)> {
        let live_monitors = monitors;
        if live_monitors.is_empty() {
            return Ok((false, interval));
        }

        let sc = match pr_ops::resolve_source_control(
            self.source_control.clone(),
            self.github_api_base_uri.as_deref(),
            &self.secret_source(),
            &self.egress_policy(),
        )
        .await
        {
            Ok(sc) => sc,
            Err(e) => {
                tracing::debug!(error = %e, "pr monitor job: no source control; deferring");
                return Ok((true, interval));
            }
        };

        // Shared rate-limit pause check + early lift probe.
        if self.sweeps_rate_limited().await {
            let _ = intent_sourcecontrol::traffic::with_caller(
                intent_sourcecontrol::traffic::Caller::PrMonitor,
                self.maybe_lift_rate_limit_pause(&sc),
            )
            .await;
        }
        if let Some(left) = self.sweep_rate_limit_remaining().await {
            tracing::debug!("pr monitor job: forge rate limit pause active; deferring");
            return Ok((true, spread(left.min(interval), interval)));
        }

        // Draw from the shared forge budget (cost 3, honors the list hold).
        let reservation = match self
            .take_sweep_budget(crate::forge_budget::PR_MONITOR_POLL_COST)
            .await
        {
            crate::forge_budget::SweepBudget::Granted(reservation) => reservation,
            crate::forge_budget::SweepBudget::Wait(wait) => {
                tracing::debug!(
                    wait_secs = wait.as_secs(),
                    "pr monitor job: forge budget spent; deferring"
                );
                return Ok((true, spread(wait, interval)));
            }
            crate::forge_budget::SweepBudget::Paused => {
                let left = self
                    .sweep_rate_limit_remaining()
                    .await
                    .unwrap_or(PAUSE_FALLBACK_WAIT);
                return Ok((true, spread(left.min(interval), interval)));
            }
        };

        // Stateless catch-up from stored stamps: when the PR's newest
        // `lastPolledAt` is older than 2 * interval (or missing), skip the
        // debounce window on this poll.
        let newest_polled = live_monitors
            .iter()
            .filter_map(|m| m.last_polled_at.as_deref().and_then(parse_iso))
            .max();
        let catch_up_threshold = time::Duration::seconds(
            i64::try_from(pr_interval_secs.saturating_mul(2)).unwrap_or(i64::MAX),
        );
        let catch_up = newest_polled.is_none_or(|at| now - at > catch_up_threshold);

        let first = &live_monitors[0];
        let key = pr_key(first);
        let repo_ref = first.repo();
        let pr_number = first.pr_number.cast_unsigned();
        let monitored = HashSet::from([key.clone()]);

        let observed = self.pr_monitor_feed.lock().unwrap().take(&key);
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
        let (read, refused) = intent_sourcecontrol::traffic::with_caller(
            intent_sourcecontrol::traffic::Caller::PrMonitor,
            intent_sourcecontrol::request_budget::with_admission_tracking(
                admission,
                tokio::time::timeout(
                    self.pr_monitor_fetch_timeout,
                    read_pr_via(
                        sc.as_ref(),
                        &repo_ref,
                        pr_number,
                        &self.pr_cache,
                        PrReadPolicy::Poll,
                        &monitored,
                    ),
                ),
            ),
        )
        .await;
        reservation.settle().await;

        if refused && !matches!(read, Ok(Ok(_))) {
            if observed {
                self.pr_monitor_feed.lock().unwrap().restore(key);
            }
            let left = self
                .sweep_rate_limit_remaining()
                .await
                .unwrap_or(PAUSE_FALLBACK_WAIT);
            return Ok((true, spread(left.min(interval), interval)));
        }

        let fetched = match read {
            Ok(Err(Error::RateLimited(detail))) => {
                if observed {
                    self.pr_monitor_feed.lock().unwrap().restore(key);
                }
                intent_sourcecontrol::traffic::with_caller(
                    intent_sourcecontrol::traffic::Caller::PrMonitor,
                    self.pause_sweeps_for_rate_limit(&sc, &detail),
                )
                .await;
                let err = self.rate_limit_pause_error().await;
                for monitor in &live_monitors {
                    self.record_pr_monitor_error(monitor, &err).await;
                }
                let left = self
                    .sweep_rate_limit_remaining()
                    .await
                    .unwrap_or(PAUSE_FALLBACK_WAIT);
                return Ok((true, spread(left.min(interval), interval)));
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

        match fetched {
            Ok(snapshot) => {
                let mut listings = OverlapListings::new();
                let overlaps = self
                    .read_monitor_overlaps(
                        sc.as_ref(),
                        &repo_ref,
                        pr_number,
                        &snapshot,
                        &mut listings,
                    )
                    .await;
                let mut any_active = false;
                let mut next_delay = interval;
                for (index, monitor) in live_monitors.iter().enumerate() {
                    if index > 0 {
                        intent_sourcecontrol::traffic::record_reuse(
                            intent_sourcecontrol::traffic::Operation::PrDetail,
                            intent_sourcecontrol::traffic::Reuse::CacheHit,
                        );
                    }
                    // Pre-coalescing upgrade path: deliver legacy actionable
                    // lines the recompute would lose, or clear retired
                    // ancestry-only pending sets, before `poll_one_pr_monitor`
                    // recomputes `pending_changes` from the baseline.
                    let monitor = if !monitor.pending_changes.is_empty()
                        && !pending_survives_recompute(monitor)
                    {
                        self.emit_pending_changes(monitor).await?;
                        match self.store.get_pr_monitor(&monitor.monitor_id).await {
                            Ok(reloaded) if reloaded.state == PrMonitorState::Active => {
                                if !reloaded.pending_changes.is_empty()
                                    && !pending_survives_recompute(&reloaded)
                                {
                                    // The guarded clear lost its comparison; keep
                                    // the monitor out of recomputation so the
                                    // undelivered lines are not overwritten, and
                                    // retry delivery on the next run.
                                    any_active = true;
                                    continue;
                                }
                                reloaded
                            }
                            Ok(_) => continue,
                            Err(e) => return Err(e),
                        }
                    } else {
                        monitor.clone()
                    };
                    if let Err(e) = self
                        .poll_one_pr_monitor(&monitor, &snapshot, overlaps.as_ref(), catch_up)
                        .await
                    {
                        tracing::warn!(
                            monitor = %monitor.monitor_id.0,
                            error = %e,
                            "pr monitor poll failed; will retry next run"
                        );
                    }
                    if let Ok(after) = self.store.get_pr_monitor(&monitor.monitor_id).await {
                        if after.state == PrMonitorState::Active {
                            any_active = true;
                            if let Some(rem) = self.pr_monitor_debounce_remaining(&after, now) {
                                next_delay = next_delay.min(rem);
                            }
                        }
                    }
                }
                Ok((any_active, next_delay))
            }
            Err(error) => {
                if observed {
                    self.pr_monitor_feed.lock().unwrap().restore(key);
                }
                for monitor in &live_monitors {
                    self.record_pr_monitor_error(monitor, &error).await;
                }
                // On a failed observed wake, retry on the active poll interval
                // rather than a dormant workspace tier.
                let retry = if observed {
                    interval.min(self.pr_monitor_poll_interval())
                } else {
                    interval
                };
                Ok((true, retry))
            }
        }
    }

    async fn poll_qualified_pr_monitor_group(
        &self,
        rows: Vec<QualifiedPrMonitor>,
        interval: Duration,
        now: OffsetDateTime,
    ) -> (bool, Duration) {
        self.review_monitor_deliveries
            .lock()
            .unwrap()
            .retain(|_, record| !record.acknowledged());
        let mut any_active = false;
        let mut next_delay = interval;
        for row in rows {
            let monitor = row.monitor();
            let authority = self
                .review_monitor_authorities
                .lock()
                .unwrap()
                .get(&monitor.monitor_id)
                .cloned();
            let Some(authority) = authority else {
                any_active = true;
                continue;
            };
            let Ok(original) = authority.original_services() else {
                any_active = true;
                continue;
            };
            let delivery = self
                .review_monitor_deliveries
                .lock()
                .unwrap()
                .get(&monitor.monitor_id)
                .cloned();
            if let Some(delivery) = delivery {
                if !delivery.active() && delivery.transferred() {
                    if let Ok(stamp) = now.format(&time::format_description::well_known::Rfc3339) {
                        let _ = delivery.acknowledge(&stamp).await;
                    }
                }
                if delivery.acknowledged() || (!delivery.active() && !delivery.transferred()) {
                    let mut records = self.review_monitor_deliveries.lock().unwrap();
                    if records
                        .get(&monitor.monitor_id)
                        .is_some_and(|r| Arc::ptr_eq(r, &delivery))
                    {
                        records.remove(&monitor.monitor_id);
                    }
                }
                any_active = true;
                continue;
            }
            if authority.requires_explicit_recovery() {
                any_active = true;
                continue;
            }
            let polled = authority
                .run_poll(Box::pin(
                    original.poll_qualified_monitor(&row, &authority, now, None),
                ))
                .await;
            let result = match polled {
                Ok(Some((observed, delivery))) => original
                    .queue_qualified_monitor_wake(&observed, &authority, delivery, now, false)
                    .await
                    .map(|_| ()),
                Ok(None) => Ok(()),
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                tracing::debug!(monitor = %monitor.monitor_id.0, ?error, "qualified monitor poll withheld");
            }
            if let Ok(after) = self.store.get_pr_monitor(&monitor.monitor_id).await {
                if after.state == PrMonitorState::Active {
                    any_active = true;
                    if let Some(rem) = self.pr_monitor_debounce_remaining(&after, now) {
                        next_delay = next_delay.min(rem);
                    }
                }
            }
        }
        (any_active, next_delay)
    }

    /// Remaining time until a monitor's debounce window (or max-latency bound)
    /// elapses, so the job schedules no later than the debounce deadline.
    pub(crate) fn pr_monitor_debounce_remaining(
        &self,
        monitor: &PrMonitor,
        now: OffsetDateTime,
    ) -> Option<Duration> {
        if monitor.state != PrMonitorState::Active || monitor.pending_changes.is_empty() {
            return None;
        }
        let window = time::Duration::seconds(self.pr_monitor_debounce().as_secs().cast_signed());
        let mut deadline: Option<OffsetDateTime> = None;
        if let Some(since) = monitor.pending_since.as_deref().and_then(parse_iso) {
            let max_at = since + window * crate::pr_monitor::PR_MONITOR_DEBOUNCE_MAX_WAIT_FACTOR;
            deadline = Some(deadline.map_or(max_at, |d| d.min(max_at)));
        }
        if let Some(anchor) = monitor
            .last_change_at
            .as_deref()
            .or(monitor.pending_since.as_deref())
            .and_then(parse_iso)
        {
            let quiet_at = anchor + window;
            deadline = Some(deadline.map_or(quiet_at, |d| d.min(quiet_at)));
        }
        let deadline = deadline?;
        let rem = Duration::try_from(deadline - now).unwrap_or(Duration::ZERO);
        Some(rem.max(Duration::from_secs(1)))
    }

    /// The `agent:idle` nudge for PR monitors: pulls every stale `pr.monitor`
    /// job row in `workspace_id` due now without making any forge calls.
    pub(crate) async fn nudge_workspace_pr_monitors(
        &self,
        workspace_id: &WorkspaceId,
        min_age_secs: u64,
    ) {
        let Ok(rows) = self
            .store
            .list_qualified_pr_monitors_by_workspace(workspace_id)
            .await
        else {
            return;
        };
        let now = OffsetDateTime::now_utc();
        let mut keys = HashSet::new();
        for row in &rows {
            if row.monitor().state != PrMonitorState::Active {
                continue;
            }
            if !matches!(
                row.target(),
                PersistedMonitorTarget::Resolved {
                    provenance: MonitorTargetProvenance::LegacyGithubWriter
                        | MonitorTargetProvenance::CapturedRequest,
                    ..
                }
            ) {
                continue;
            }
            if let Some(key) = intent_store::qualified_pr_monitor_job_key(row) {
                keys.insert(key);
            }
        }
        for key in keys {
            let Ok(Some(status)) = self.store.job_status(PR_MONITOR_JOB, &key).await else {
                continue;
            };
            if status.state != JobState::Scheduled {
                continue;
            }
            let running = status.started && !status.finished;
            if running {
                continue;
            }
            // Freshness is per PR across all workspaces: if any active monitor
            // on this PR was polled within `min_age_secs`, skip the nudge.
            let Ok(siblings) = self.store.load_active_pr_monitors_for_key(&key).await else {
                continue;
            };
            if siblings
                .iter()
                .any(|s| polled_within(s.monitor().last_polled_at.as_deref(), min_age_secs, now))
            {
                continue;
            }
            if let Err(error) = self
                .pull_job_due(PR_MONITOR_JOB, &key, Duration::ZERO)
                .await
            {
                tracing::debug!(
                    workspace = %workspace_id,
                    key = %key,
                    %error,
                    "idle PR monitor nudge: waking the job failed"
                );
            }
        }
    }

    /// An agent started in an idle workspace: pull its active `pr.monitor`
    /// job rows due within the active poll interval.
    pub(crate) fn pull_pr_monitors_on_activity(&self, workspace_id: &WorkspaceId) {
        let services = self.clone();
        let workspace_id = workspace_id.clone();
        let within = self.pr_monitor_poll_interval();
        let _ = self.store_tasks.spawn_draining(async move {
            let Ok(rows) = services
                .store
                .list_qualified_pr_monitors_by_workspace(&workspace_id)
                .await
            else {
                return;
            };
            let keys: HashSet<String> = rows
                .iter()
                .filter(|r| r.monitor().state == PrMonitorState::Active)
                .filter_map(intent_store::qualified_pr_monitor_job_key)
                .collect();
            for key in keys {
                if let Err(error) = services.pull_job_due(PR_MONITOR_JOB, &key, within).await {
                    tracing::debug!(
                        workspace = %workspace_id,
                        key = %key,
                        %error,
                        "pr monitor: pulling job on activity failed"
                    );
                }
            }
        });
    }

    /// One deterministic pass over every active `pr.monitor` job, regardless
    /// of due time, running each through [`Services::run_job_now`] (under its
    /// job lease and write guard). Qualified (`CapturedRequest`) PR keys run
    /// concurrently with legacy GitHub keys so a slow GitLab host cannot stall
    /// healthy GitHub progress, while legacy keys run on the caller's task so
    /// traffic accounting context is preserved.
    pub async fn poll_pr_monitors(&self) {
        self.prune_unmonitored_pr_cache().await;
        let Ok(rows) = self.store.load_active_qualified_pr_monitors().await else {
            return;
        };
        let mut legacy_keys: Vec<String> = Vec::new();
        let mut qualified_keys: Vec<String> = Vec::new();
        let mut seen_legacy = HashSet::new();
        let mut seen_qualified = HashSet::new();
        for row in &rows {
            let Some(key) = intent_store::qualified_pr_monitor_job_key(row) else {
                continue;
            };
            match row.target() {
                PersistedMonitorTarget::Resolved {
                    provenance: MonitorTargetProvenance::CapturedRequest,
                    ..
                } => {
                    if seen_qualified.insert(key.clone()) {
                        qualified_keys.push(key);
                    }
                }
                _ => {
                    if seen_legacy.insert(key.clone()) {
                        legacy_keys.push(key);
                    }
                }
            }
        }
        // A key with both legacy and qualified monitors runs on the caller's
        // task (which preserves task-local traffic context and polls both
        // groups), never concurrently on both tasks.
        qualified_keys.retain(|k| !seen_legacy.contains(k));
        let qualified = if qualified_keys.is_empty() {
            None
        } else {
            let services = self.clone();
            self.store_tasks.spawn_draining(async move {
                for key in qualified_keys {
                    let _ = services
                        .run_job_now(
                            PR_MONITOR_JOB,
                            &key,
                            JobClass::Forge,
                            true,
                            |_| true,
                            |_| async {
                                let next = Box::pin(services.poll_pr_monitor_job_key(&key)).await?;
                                Ok((next, ()))
                            },
                        )
                        .await;
                }
            })
        };
        for key in legacy_keys {
            let _ = self
                .run_job_now(
                    PR_MONITOR_JOB,
                    &key,
                    JobClass::Forge,
                    true,
                    |_| true,
                    |_| async {
                        let next = Box::pin(self.poll_pr_monitor_job_key(&key)).await?;
                        Ok((next, ()))
                    },
                )
                .await;
        }
        if let Some(qualified) = qualified {
            let _ = qualified.await;
        }
    }

    /// One deterministic pass over every due `pr.monitor` job, running each
    /// through [`Services::run_job_now`] (under its job lease and write guard).
    pub async fn poll_due_pr_monitors(&self) {
        self.prune_unmonitored_pr_cache().await;
        let Ok(due) = self.store.due_jobs_fair(&[PR_MONITOR_JOB], u32::MAX).await else {
            return;
        };
        for job in due {
            let key = job.key;
            let _ = self
                .run_job_now(
                    PR_MONITOR_JOB,
                    &key,
                    JobClass::Forge,
                    true,
                    |status| status.due_in.is_zero(),
                    |_| async {
                        let next = Box::pin(self.poll_pr_monitor_job_key(&key)).await?;
                        Ok((next, ()))
                    },
                )
                .await;
        }
    }

    /// Test helper: poll qualified monitors at a fixed timestamp `now` through
    /// the keyed `pr.monitor` job path.
    #[cfg(test)]
    pub(crate) async fn sweep_qualified_pr_monitors_at(
        &self,
        skip_fresh: bool,
        now: OffsetDateTime,
    ) {
        let Ok(rows) = self.store.load_active_qualified_pr_monitors().await else {
            return;
        };
        let workspace_ids: Vec<WorkspaceId> = rows
            .iter()
            .map(|r| r.monitor().workspace_id.clone())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let intervals = self
            .workspace_automatic_check_intervals(&workspace_ids, now)
            .await
            .unwrap_or_default();
        let poll_secs = self.pr_monitor_poll_interval().as_secs();
        let mut keys = Vec::new();
        let mut seen = HashSet::new();
        for row in &rows {
            if skip_fresh {
                let floor = poll_secs.max(
                    intervals
                        .get(&row.monitor().workspace_id)
                        .copied()
                        .unwrap_or(poll_secs),
                );
                if polled_within(row.monitor().last_polled_at.as_deref(), floor, now) {
                    continue;
                }
            }
            if let Some(key) = intent_store::qualified_pr_monitor_job_key(row) {
                if seen.insert(key.clone()) {
                    keys.push(key);
                }
            }
        }
        for key in keys {
            let _ = self
                .run_job_now(
                    PR_MONITOR_JOB,
                    &key,
                    JobClass::Forge,
                    true,
                    |_| true,
                    |_| async {
                        let next = Box::pin(self.poll_pr_monitor_job_key_at(&key, now)).await?;
                        Ok((next, ()))
                    },
                )
                .await;
        }
    }
}
