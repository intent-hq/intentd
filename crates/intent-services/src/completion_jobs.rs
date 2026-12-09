//! Completion delivery and startup completion recovery as keyed background jobs
//! (`completion.child` and `completion.group`, slice 4a).
//!
//! - **Live triggers:** Every publish of the four completion events
//!   (`agent:idle`, `agent:failed`, `agent:deleted`, `agent:retired`) flows
//!   through `publish_agent_event` or `publish_agent_mutation_event`, which
//!   directly calls [`Services::agent_completion_triggers`] after the publish
//!   returns. A lagged broadcast ring cannot drop a completion wake.
//! - **Startup seeding:** `prepare_startup_completion_recovery` restores the
//!   in-memory watch and group registries before listeners open and stashes the
//!   recovered set; [`Services::seed_startup_completion_jobs`] (called from
//!   `intent_app::tenant::seed_startup_jobs`) seeds one-shot `completion.group`
//!   and `completion.child` rows with `origin: "recovery"`.
//! - **Leases:** The job lease (`job.completion.child` / `job.completion.group`)
//!   keeps each run single-flight; the existing `completion-watch` and
//!   `delegation-group` delivery claims and deterministic wake ids stay the
//!   exactly-once fence across both job and non-job paths.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use intent_core::events::{AGENT_DELETED, AGENT_FAILED, AGENT_IDLE, AGENT_RETIRED};
use intent_core::{AgentId, Error, Event, WorkspaceId};
use intent_store::{COMPLETION_CHILD_JOB_KIND, COMPLETION_GROUP_JOB_KIND};
use serde::{Deserialize, Serialize};

use crate::agent_subscriptions::WatchReconcileCallSite;
use crate::jobs::{JobClass, JobContext, JobFuture, JobHandler, JobNext, JobPlacement, JobSpec};
use crate::{completion_event_child_id, Services};

/// First retry delay for failed completion-delivery jobs (`JobClass::Agent`).
pub const COMPLETION_RETRY_BASE: Duration = Duration::from_secs(1);

/// Maximum attempts for a one-shot completion job before going dead.
/// With `retry_base = 1 s` doubling up to 1 h, 20 attempts spans ~9 hours of
/// transient failures while permanently gone parents drop their watches
/// immediately on the first attempt.
const COMPLETION_MAX_ATTEMPTS: u32 = 20;

/// Base delay for `PendingScriptWake` deferral (`JobNext::After`), doubling
/// per attempt up to [`PENDING_DEFER_MAX`].
const PENDING_DEFER_BASE: Duration = Duration::from_millis(500);

/// Maximum delay for `PendingScriptWake` deferral.
const PENDING_DEFER_MAX: Duration = Duration::from_secs(5);

/// Delay when a delivery claim is held by another pass/process
/// (`JobNext::After`).
const CLAIM_CONTENDED_RETRY: Duration = Duration::from_secs(1);

const ORIGIN_LIVE: &str = "live";
const ORIGIN_RECOVERY: &str = "recovery";
const ORIGIN_PENDING_REDELIVERY: &str = "pending_redelivery";

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if requires a reference"
)]
const fn is_zero(n: &u32) -> bool {
    *n == 0
}

const fn default_true() -> bool {
    true
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if requires a reference"
)]
const fn is_true(b: &bool) -> bool {
    *b
}

/// Synthesized completion event + marker snapshot returned when
/// `redeliver_completion_after_queue_mutation_inner` consumed the interim
/// marker and delivery must retry due to claim contention or transient failure.
#[derive(Debug)]
pub(crate) struct SynthesizedPendingRetry {
    pub(crate) event: Event,
    pub(crate) allow_advisory: bool,
    pub(crate) turn: crate::agent_session::IdleTurnFields,
    pub(crate) had_stale_report: bool,
}

/// Outcome of `Services::redeliver_completion_after_queue_mutation_inner`.
#[derive(Debug, Default)]
pub(crate) struct PendingRedeliveryOutcome {
    pub(crate) classification: crate::CompletionIdleClassification,
    /// Synthesized event and marker restore snapshot to persist into the job
    /// row (or restore the marker if persistence fails).
    pub(crate) synthesized_retry: Option<SynthesizedPendingRetry>,
}

/// Payload stored on a `completion.child` job row.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CompletionChildPayload {
    /// `"live"`, `"recovery"`, or `"pending_redelivery"`.
    pub origin: String,
    /// Watch ids restored at startup (boot rule applies to these watches).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub watch_ids: Vec<String>,
    /// Fallback workspace id when a recovered child's session row is gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_workspace_id: Option<String>,
    /// Live completion event, present for `"live"` rows and for `"recovery"`
    /// rows onto which a live event landed before the recovery job ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<Event>,
    /// Whether live-event delivery may emit a monitoring-idle advisory.
    /// Defaults to `true` for live events; `false` when retrying a synthesized
    /// pending-redelivery event whose marker had no advisory-pending provenance.
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub allow_advisory: bool,
    /// Deferral attempt count for `PendingScriptWake` (`JobNext::After` resets
    /// `job.attempt` to 0).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub defer_attempt: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CompletionGroupPayload {
    #[serde(default)]
    origin: String,
}

/// Outcome of one `try_fire_group` attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum GroupFireOutcome {
    /// Group was not ready (unsealed or missing children) or already gone.
    NotReady,
    /// Group wake delivered and settled.
    Settled,
    /// Parent permanently gone (retired/deleted); group swept.
    DroppedGoneParent,
    /// Another holder owns the `delegation-group` delivery claim.
    ClaimContended,
    /// Transient failure (claim error, wake send failed, or settlement failed).
    Failed(String),
}

fn pending_defer_delay(attempt: u32) -> Duration {
    let shift = attempt.min(4);
    PENDING_DEFER_BASE
        .saturating_mul(1u32 << shift)
        .min(PENDING_DEFER_MAX)
}

fn parse_child_payload(raw: Option<&str>) -> Option<CompletionChildPayload> {
    let raw = raw?;
    if let Ok(payload) = serde_json::from_str::<CompletionChildPayload>(raw) {
        return Some(payload);
    }
    // Fallback: a bare serialized `Event` JSON.
    serde_json::from_str::<Event>(raw)
        .ok()
        .map(|event| CompletionChildPayload {
            origin: ORIGIN_LIVE.to_owned(),
            watch_ids: Vec::new(),
            fallback_workspace_id: None,
            event: Some(event),
            allow_advisory: true,
            defer_attempt: 0,
        })
}

fn is_recovery_group_payload(raw: Option<&str>) -> bool {
    raw.and_then(|s| serde_json::from_str::<CompletionGroupPayload>(s).ok())
        .is_some_and(|p| p.origin == ORIGIN_RECOVERY)
}

/// Whether `event_type` is one of the four agent completion event types.
#[must_use]
pub(crate) fn is_completion_event_type(event_type: &str) -> bool {
    matches!(
        event_type,
        AGENT_IDLE | AGENT_FAILED | AGENT_DELETED | AGENT_RETIRED
    )
}

/// Keyed job handler for per-child completion delivery (`completion.child`).
pub struct CompletionChildJob;

impl JobHandler for CompletionChildJob {
    fn spec(&self) -> JobSpec {
        JobSpec::keyed(COMPLETION_CHILD_JOB_KIND, JobClass::Agent)
            .with_placement(JobPlacement::RuntimeHost)
            .with_retry_base(COMPLETION_RETRY_BASE)
            .with_max_attempts(COMPLETION_MAX_ATTEMPTS)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        Box::pin(async move {
            #[cfg(any(test, feature = "test-hooks"))]
            if std::env::var_os("INTENTD_TEST_COMPLETION_JOB_PARK").is_some() {
                tracing::info!(
                    kind = ctx.run().kind,
                    key = ctx.run().key,
                    "completion job parked for test"
                );
                std::future::pending::<()>().await;
            }
            let services = ctx.services();
            let child = AgentId::from(ctx.run().key.as_str());
            let Some(mut payload) = parse_child_payload(ctx.run().payload.as_deref()) else {
                tracing::warn!(
                    child = %child.0,
                    "completion.child job missing or invalid payload; removing row"
                );
                return Ok(JobNext::Remove);
            };

            let has_watches = !services.find_watches_for_child(&child).is_empty();
            let has_open_group = services.has_open_group_for_parent(&child);
            if !has_watches && !has_open_group {
                return Ok(JobNext::Remove);
            }

            let mut pending_script_wake = false;
            let mut claim_contended = false;
            let mut ungrouped_delivery_failed = false;
            let mut recovery_needs_retry = false;
            let mut synthesized_retry = None;

            match payload.origin.as_str() {
                ORIGIN_PENDING_REDELIVERY => {
                    let outcome = services
                        .redeliver_completion_after_queue_mutation_inner(&child, true)
                        .await;
                    pending_script_wake |= outcome.classification.pending_script_wake;
                    claim_contended |= outcome.classification.claim_contended;
                    ungrouped_delivery_failed |= outcome.classification.ungrouped_delivery_failed;
                    synthesized_retry = outcome.synthesized_retry;
                }
                ORIGIN_RECOVERY => {
                    let watch_id_set: HashSet<String> = payload.watch_ids.iter().cloned().collect();
                    let fallback_ws =
                        WorkspaceId::from(payload.fallback_workspace_id.as_deref().unwrap_or(""));
                    let scope = (!watch_id_set.is_empty()).then_some(&watch_id_set);
                    let rec = services
                        .reconcile_watch_child_for_watches_inner(
                            &child,
                            &fallback_ws,
                            WatchReconcileCallSite::Rehydration,
                            scope,
                            true,
                        )
                        .await;
                    pending_script_wake |= rec.pending_script_wake;
                    claim_contended |= rec.claim_contended;
                    ungrouped_delivery_failed |= rec.ungrouped_delivery_failed;
                    recovery_needs_retry = rec.claim_contended || rec.ungrouped_delivery_failed;

                    if let Some(live_event) = payload.event.as_ref() {
                        let live = services
                            .deliver_completion_to_watches_inner(
                                &child, live_event, true, true, None, None, true,
                            )
                            .await;
                        pending_script_wake |= live.pending_script_wake;
                        claim_contended |= live.claim_contended;
                        ungrouped_delivery_failed |= live.ungrouped_delivery_failed;
                        if live_event.event_type == AGENT_IDLE && !live.queue_interim {
                            if let Some(gid) = services.seal_group_for_parent(&child).await {
                                services
                                    .enqueue_completion_group_job(&gid, Duration::ZERO, false)
                                    .await;
                            }
                        }
                    }
                }
                _ => {
                    let Some(event) = payload.event.as_ref() else {
                        return Ok(JobNext::Remove);
                    };
                    let live = services
                        .deliver_completion_to_watches_inner(
                            &child,
                            event,
                            payload.allow_advisory,
                            true,
                            None,
                            None,
                            true,
                        )
                        .await;
                    pending_script_wake |= live.pending_script_wake;
                    claim_contended |= live.claim_contended;
                    ungrouped_delivery_failed |= live.ungrouped_delivery_failed;
                    if event.event_type == AGENT_IDLE && !live.queue_interim {
                        if let Some(gid) = services.seal_group_for_parent(&child).await {
                            if live.hook_waiting || live.pr_monitor_waiting {
                                tracing::debug!(
                                    parent = %child.0,
                                    group = %gid,
                                    "sealed after_all group at a hook-/pr-monitor-waiting queue-idle (monorepo#1483)"
                                );
                            }
                            services
                                .enqueue_completion_group_job(&gid, Duration::ZERO, false)
                                .await;
                        }
                    }
                }
            }

            if pending_script_wake {
                let delay = pending_defer_delay(payload.defer_attempt);
                payload.defer_attempt = payload.defer_attempt.saturating_add(1);
                if !recovery_needs_retry {
                    ORIGIN_PENDING_REDELIVERY.clone_into(&mut payload.origin);
                }
                if let Ok(updated) = serde_json::to_string(&payload) {
                    if let Err(e) = services
                        .store
                        .set_job_payload_if_unwoken(COMPLETION_CHILD_JOB_KIND, &child.0, &updated)
                        .await
                    {
                        tracing::debug!(
                            child = %child.0,
                            error = %e,
                            "completion.child: could not persist defer_attempt counter"
                        );
                    }
                }
                return Ok(JobNext::After(delay));
            }
            if let Some(retry) = synthesized_retry {
                ORIGIN_LIVE.clone_into(&mut payload.origin);
                payload.event = Some(retry.event);
                payload.allow_advisory = retry.allow_advisory;
                payload.defer_attempt = 0;
                let persisted = match serde_json::to_string(&payload) {
                    Ok(updated) => services
                        .store
                        .set_completion_child_retry_payload(&child.0, &updated)
                        .await
                        .map_err(|e| e.to_string()),
                    Err(e) => Err(e.to_string()),
                };
                if let Err(err) = persisted {
                    // Persistence failed after the interim marker was consumed:
                    // restore the marker so the next `pending_redelivery` run
                    // retains retry ownership without a new child event.
                    services.restore_interim_skipped_idle_if_absent(
                        &child,
                        retry.turn,
                        retry.had_stale_report,
                        retry.allow_advisory,
                    );
                    tracing::warn!(
                        child = %child.0,
                        error = %err,
                        "completion.child: failed to persist synthesized retry payload; restored interim marker"
                    );
                    return Err(Error::Internal(format!(
                        "completion retry payload save failed for child {}: {err}",
                        child.0
                    )));
                }
                // `Ok(true)` durably transferred retry ownership to the
                // synthesized live payload (even across wake-only updates);
                // `Ok(false)` means a genuinely superseding `live`/`recovery`
                // payload already replaced the row.
            }
            if claim_contended {
                return Ok(JobNext::After(CLAIM_CONTENDED_RETRY));
            }
            if ungrouped_delivery_failed {
                return Err(Error::Internal(format!(
                    "completion wake delivery failed for child {}",
                    child.0
                )));
            }
            Ok(JobNext::Period)
        })
    }
}

/// Keyed job handler for delegation-group aggregated wake delivery
/// (`completion.group`).
pub struct CompletionGroupJob;

impl JobHandler for CompletionGroupJob {
    fn spec(&self) -> JobSpec {
        JobSpec::keyed(COMPLETION_GROUP_JOB_KIND, JobClass::Agent)
            .with_placement(JobPlacement::RuntimeHost)
            .with_retry_base(COMPLETION_RETRY_BASE)
            .with_max_attempts(COMPLETION_MAX_ATTEMPTS)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        Box::pin(async move {
            #[cfg(any(test, feature = "test-hooks"))]
            if std::env::var_os("INTENTD_TEST_COMPLETION_JOB_PARK").is_some() {
                tracing::info!(
                    kind = ctx.run().kind,
                    key = ctx.run().key,
                    "completion job parked for test"
                );
                std::future::pending::<()>().await;
            }
            let services = ctx.services();
            let group_id = ctx.run().key.as_str();
            if !services.has_delegation_group(group_id) {
                return Ok(JobNext::Remove);
            }
            if is_recovery_group_payload(ctx.run().payload.as_deref()) {
                services.reconcile_group_on_rehydration(group_id).await;
            }
            match services.try_fire_group_inner(group_id, true).await {
                GroupFireOutcome::NotReady
                | GroupFireOutcome::Settled
                | GroupFireOutcome::DroppedGoneParent => Ok(JobNext::Period),
                GroupFireOutcome::ClaimContended => Ok(JobNext::After(CLAIM_CONTENDED_RETRY)),
                GroupFireOutcome::Failed(msg) => Err(Error::Internal(msg)),
            }
        })
    }
}

/// Completion job handlers registered on both `intentd` and orchestrator
/// runners (`shared_jobs`).
#[must_use]
pub fn completion_job_handlers() -> Vec<Arc<dyn JobHandler>> {
    vec![Arc::new(CompletionChildJob), Arc::new(CompletionGroupJob)]
}

impl Services {
    /// Direct trigger point called after publishing any of the four completion
    /// events (`agent:idle`, `agent:failed`, `agent:deleted`, `agent:retired`).
    /// On `agent:idle`, nudges the workspace's `pr.refresh` and stale
    /// `pr.monitor` job rows and enqueues the idle agent onto the workspace's
    /// `git.auto-commit` job row. Writes the keyed `completion.child` row when
    /// the child has an armed watch or an open unsealed delegation group (as
    /// parent on `agent:idle`), and wakes the in-process job runner.
    pub(crate) async fn agent_completion_triggers(&self, event: &Event) {
        if !is_completion_event_type(&event.event_type) {
            return;
        }
        if self.delivery_tasks.is_closed() {
            return;
        }
        if event.event_type == AGENT_IDLE {
            crate::stack_frame::boxed_await(|| async {
                self.refresh_prs_on_agent_idle(&event.workspace_id).await;
                self.trigger_auto_commit_on_agent_idle(event).await;
            })
            .await;
        }
        let Some(child_id) = completion_event_child_id(event) else {
            tracing::warn!(
                event_type = %event.event_type,
                "completion event missing child agent id; skipping trigger"
            );
            return;
        };
        let child = AgentId::from(child_id.as_str());
        let has_watch = !self.find_watches_for_child(&child).is_empty();
        let has_open_group =
            event.event_type == AGENT_IDLE && self.has_open_group_for_parent(&child);
        if !has_watch && !has_open_group {
            return;
        }
        self.enqueue_completion_child_live_job(&child, Duration::ZERO, event)
            .await;
    }

    /// Ensure a live `completion.child` job row for `child` due in `due_in`
    /// and wake the runner. Preserves an existing recovery row's origin and
    /// `watchIds`.
    pub(crate) async fn enqueue_completion_child_live_job(
        &self,
        child: &AgentId,
        due_in: Duration,
        event: &Event,
    ) {
        if self.delivery_tasks.is_closed() {
            return;
        }
        let Ok(event_json) = serde_json::to_string(event) else {
            tracing::warn!(
                child = %child.0,
                "failed to serialize completion event for completion.child job"
            );
            return;
        };
        if let Err(e) = self
            .store
            .ensure_completion_child_live_job(&child.0, due_in, &event_json)
            .await
        {
            if matches!(e, Error::NotOwner(_) | Error::TenantClosed(_)) {
                tracing::debug!(
                    child = %child.0,
                    error = %e,
                    "completion.child trigger skipped (not tenant owner)"
                );
            } else {
                tracing::warn!(
                    child = %child.0,
                    error = %e,
                    "failed to enqueue completion.child job"
                );
            }
            return;
        }
        self.job_wake.notify_one();
    }

    /// Ensure a `completion.child` job row to retry `PendingScriptWake`
    /// deferral via `redeliver_completion_after_queue_mutation`. Preserves any
    /// existing scheduled payload (recovery, live, or deferral counter).
    pub(crate) async fn enqueue_completion_child_pending_job(
        &self,
        child: &AgentId,
        due_in: Duration,
    ) {
        if self.delivery_tasks.is_closed() {
            return;
        }
        if let Err(e) = self
            .store
            .ensure_completion_child_pending_job(&child.0, due_in)
            .await
        {
            if !matches!(e, Error::NotOwner(_) | Error::TenantClosed(_)) {
                tracing::warn!(
                    child = %child.0,
                    error = %e,
                    "failed to enqueue pending-redelivery completion.child job"
                );
            }
            return;
        }
        self.job_wake.notify_one();
    }

    /// Ensure a `completion.group` job row for `group_id` due in `due_in` and
    /// wake the runner.
    pub(crate) async fn enqueue_completion_group_job(
        &self,
        group_id: &str,
        due_in: Duration,
        recovery: bool,
    ) {
        if self.delivery_tasks.is_closed() {
            return;
        }
        if let Err(e) = self
            .store
            .ensure_completion_group_job(group_id, due_in, recovery)
            .await
        {
            if !matches!(e, Error::NotOwner(_) | Error::TenantClosed(_)) {
                tracing::warn!(
                    group = %group_id,
                    error = %e,
                    "failed to enqueue completion.group job"
                );
            }
            return;
        }
        self.job_wake.notify_one();
    }

    /// Seed one-shot `completion.group` and `completion.child` recovery rows
    /// for the bookkeeping restored by
    /// [`Self::prepare_startup_completion_recovery`].
    ///
    /// # Panics
    ///
    /// Panics if an internal startup-recovery mutex is poisoned.
    pub async fn seed_startup_completion_jobs(&self) {
        if self.refuse_owner_start("seed_startup_completion_jobs") {
            return;
        }
        let Some(recovery) = self
            .startup_completion_recovery
            .lock()
            .expect("startup completion recovery poisoned")
            .take()
        else {
            return;
        };
        let groups_count = recovery.groups.len();
        let children_count = recovery.children.len();
        let mut seeded_groups = Vec::with_capacity(groups_count);
        let mut seeded_children = Vec::with_capacity(children_count);
        for group_id in recovery.groups {
            if let Err(e) = self
                .store
                .ensure_completion_group_job(&group_id, Duration::ZERO, true)
                .await
            {
                tracing::warn!(
                    group = %group_id,
                    error = %e,
                    "failed to seed completion.group recovery job"
                );
            } else {
                seeded_groups.push(group_id);
            }
        }
        for (child, workspace) in recovery.children {
            let watch_ids: Vec<String> = self
                .find_watches_for_child(&child)
                .into_iter()
                .filter(|w| recovery.watch_ids.contains(&w.id))
                .map(|w| w.id)
                .collect();
            if watch_ids.is_empty() {
                continue;
            }
            let payload = CompletionChildPayload {
                origin: ORIGIN_RECOVERY.to_owned(),
                watch_ids,
                fallback_workspace_id: Some(workspace.0),
                event: None,
                allow_advisory: true,
                defer_attempt: 0,
            };
            let Ok(payload_json) = serde_json::to_string(&payload) else {
                continue;
            };
            if let Err(e) = self
                .store
                .ensure_keyed_job(
                    COMPLETION_CHILD_JOB_KIND,
                    &child.0,
                    Duration::ZERO,
                    None,
                    Some(&payload_json),
                )
                .await
            {
                tracing::warn!(
                    child = %child.0,
                    error = %e,
                    "failed to seed completion.child recovery job"
                );
            } else {
                seeded_children.push(child.0);
            }
        }
        if !seeded_groups.is_empty() || !seeded_children.is_empty() {
            *self
                .startup_completion_seeded_keys
                .lock()
                .expect("startup completion seeded keys poisoned") =
                (seeded_groups, seeded_children);
            self.job_wake.notify_one();
            tracing::info!(
                groups = groups_count,
                children = children_count,
                "seeded startup completion recovery jobs"
            );
        }
    }

    /// Whether any `completion.group` or `completion.child` row seeded at
    /// startup is still scheduled (waiting or running). Used by
    /// `run_startup_resume_sweep` to keep completion recovery ahead of
    /// interrupted-agent resume until slice 4e moves resumes onto jobs.
    ///
    /// # Panics
    ///
    /// Panics if the internal startup-recovery mutex is poisoned.
    pub async fn has_pending_startup_completion_jobs(&self) -> bool {
        let (groups, children) = self
            .startup_completion_seeded_keys
            .lock()
            .expect("startup completion seeded keys poisoned")
            .clone();
        if groups.is_empty() && children.is_empty() {
            return false;
        }
        let group_refs: Vec<&str> = groups.iter().map(String::as_str).collect();
        let child_refs: Vec<&str> = children.iter().map(String::as_str).collect();
        let groups_left = if group_refs.is_empty() {
            false
        } else {
            self.store
                .job_rows_exist(COMPLETION_GROUP_JOB_KIND, &group_refs)
                .await
                .is_ok_and(|set| !set.is_empty())
        };
        if groups_left {
            return true;
        }
        let children_left = if child_refs.is_empty() {
            false
        } else {
            self.store
                .job_rows_exist(COMPLETION_CHILD_JOB_KIND, &child_refs)
                .await
                .is_ok_and(|set| !set.is_empty())
        };
        if !children_left {
            let mut guard = self
                .startup_completion_seeded_keys
                .lock()
                .expect("startup completion seeded keys poisoned");
            guard.0.clear();
            guard.1.clear();
        }
        children_left
    }

    /// Test helper: spawn a fast in-process job runner wired with
    /// [`completion_job_handlers`] for unit and integration tests.
    #[cfg(any(test, feature = "test-hooks"))]
    #[must_use]
    pub fn spawn_completion_job_runner_for_test(&self) -> Option<tokio::task::JoinHandle<()>> {
        let limits = crate::jobs::JobLimits {
            poll_min: Duration::from_millis(20),
            poll_max: Duration::from_millis(200),
            ..crate::jobs::JobLimits::default()
        };
        self.spawn_job_runner(completion_job_handlers(), limits)
    }

    /// Test helper: publish an `agent:idle` event through the direct publish
    /// choke point (`publish_agent_event`), firing `agent_completion_triggers`.
    #[cfg(any(test, feature = "test-hooks"))]
    pub async fn publish_agent_idle_for_test(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
    ) {
        self.publish_agent_event(
            workspace_id,
            agent_id,
            AGENT_IDLE,
            serde_json::json!({ "agentId": agent_id.0, "finishReason": "end_turn" }),
        )
        .await;
    }
}

#[cfg(test)]
mod tests;
