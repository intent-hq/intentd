//! Event-subscription registry + delivery (monorepo#937).
//!
//! Backs the deprecated-alias `event.subscribe` / `event.unsubscribe`
//! service surface (and the `agent.subscribe` / `agent.unsubscribe`
//! aliases): a daemon-global in-memory registry of live subscriptions, each
//! with its own bus delivery task that matches published workspace events
//! (category wildcards + exact types via [`crate::events::SubscriptionFilter`]),
//! coalesces them over the subscription's `batchWindow` (default 500ms), and
//! delivers one wake message per batch to the subscriber agent.
//!
//! Persistence mirrors the completion-watch pattern
//! (`agent_subscriptions.rs`): agent-owned subscriptions are written through
//! to the `event_subscription` table (best-effort async — NOT
//! durable-before-observable) and rehydrated by
//! [`Services::heal_event_subscriptions_on_startup`]; rows whose subscriber
//! agent is gone are pruned. Subscriptions with no subscriber agent (front
//! door callers) are in-memory only — there is no wake target to survive a
//! restart for.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use intent_core::{now_iso, AgentId, Error, Event, Result, WorkspaceId};
use intent_store::{EventSeq, PersistedEventSubscription};
use uuid::Uuid;

use crate::events::{self, SubscriptionFilter};
use crate::jobs::{JobClass, JobContext, JobFuture, JobHandler, JobNext, JobPlacement, JobSpec};
use crate::Services;

/// Job kind for startup catch-up of persisted event subscriptions (Jobs slice 4s).
pub const EVENT_SUBSCRIPTION_CATCH_UP_JOB: &str = "event-subscription.catch-up";

/// Maximum number of matched events included in a single catch-up wake; any
/// beyond this cap are summarized in a trailing `and N more` line.
const CATCH_UP_EVENT_CAP: usize = 200;

/// Page size for `Store::events_after` scans during catch-up.
const CATCH_UP_PAGE_SIZE: i64 = 500;

/// First retry delay for failed catch-up wakes (matches the Agent class pace).
const CATCH_UP_RETRY_BASE: Duration = Duration::from_secs(1);

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::struct_field_names,
    reason = "JSON payload keys match the *Seq naming convention"
)]
struct CatchUpPayload {
    #[serde(default)]
    from_seq: Option<EventSeq>,
    to_seq: EventSeq,
    /// Newer log head observed on re-seeding while `(from_seq, to_seq]` was
    /// still unfinished. Preserves `event-sub-wake:<sub_id>:<to_seq>` until
    /// `(from_seq, to_seq]` completes, then schedules `(to_seq, next_to_seq]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    next_to_seq: Option<EventSeq>,
}

/// Subscribe-time guard for AGENT callers (monorepo#1229): every explicit
/// `agent:`-prefixed entry (exact types, the `agent:*` wildcard, and the
/// observability events), `discussion:`-prefixed entries, `chat:stream:delta`,
/// and the UI-only `prMonitor:refreshed` hint are rejected with `InvalidParams`.
/// Agents watch other agents via `ws.agent.watch`, not the event bus. A bare `*`
/// passes: it is silently narrowed to the non-agent categories at resolution time
/// ([`events::resolve_event_types_for_agent`]).
pub(crate) fn validate_agent_event_types(event_types: &[String]) -> Result<()> {
    for t in event_types {
        if t.starts_with("discussion:") {
            return Err(Error::InvalidParams(format!(
                "\"{t}\" is not subscribable by agents: workspace discussions are human-only."
            )));
        }
        if t == intent_core::events::PR_MONITOR_REFRESHED {
            return Err(Error::InvalidParams(format!(
                "\"{t}\" is not subscribable by agents: it is a UI-only re-read hint for \
                 merge-queue movement, which never wakes agents. Read the queue position on \
                 demand with ws.pr.snapshot(prNumber) or ws.pr.monitors()."
            )));
        }
        if events::is_agent_restricted_event_type(t) {
            return Err(Error::InvalidParams(format!(
                "\"{t}\" is not subscribable by agents: agent events are internal. Use \
                 ws.agent.watch(agentId) to be woken when another agent completes, fails, \
                 or raises a blocker/discussion; non-agent categories (\"file:*\", \
                 \"task:*\", \"git:*\", \"note:*\", ...) remain available."
            )));
        }
    }
    Ok(())
}

/// One live `event.subscribe` registration.
#[derive(Debug, Clone)]
pub(crate) struct EventSubscriptionRecord {
    pub id: String,
    /// Workspace whose events this subscription matches — also where the
    /// wake is delivered.
    pub workspace_id: WorkspaceId,
    /// Wake target. `None` (front-door caller): the subscription is
    /// registered for id-tracking parity but delivers nowhere.
    pub subscriber_agent_id: Option<AgentId>,
    /// Resolved event-type patterns (bare `*` already expanded).
    pub event_types: Vec<String>,
    pub exclude_self: bool,
    pub batch_window_ms: i64,
    pub created_at: String,
    pub delivered_seq: EventSeq,
}

/// Registry slot: the record plus the running bus delivery task (absent when
/// no event bus is wired or the subscription has no wake target), and a flag
/// holding back live `delivered_seq` advances until startup catch-up settles.
#[derive(Debug)]
pub(crate) struct EventSubscriptionEntry {
    pub record: EventSubscriptionRecord,
    task: Option<tokio::task::JoinHandle<()>>,
    catch_up_pending: Arc<AtomicBool>,
}

impl Services {
    /// Validate a caller-supplied subscriber identity before registering
    /// (fail closed, mirroring the monorepo#568 `agent.watchCompletion`
    /// precedent): the agent must exist and not be deleted or soft-retired
    /// (a retired wake target is inert — the retire cascade tears
    /// subscriptions down, so registering a new one against it would just
    /// leak), and a subscriber outside `workspace_id` is only allowed from
    /// the chief workspace (the same scope rule as `check_watch_scope`).
    /// Transient store errors are treated as valid — never reject a live
    /// subscribe on a flaky read.
    pub(crate) async fn validate_event_subscriber(
        &self,
        workspace_id: &WorkspaceId,
        subscriber: &AgentId,
    ) -> Result<()> {
        match self.store.get_agent_session_summary(subscriber).await {
            Ok(session) => {
                if matches!(session.status, intent_core::AgentStatus::Deleted) {
                    return Err(Error::InvalidParams(format!(
                        "subscriber agent {} is deleted",
                        subscriber.0
                    )));
                }
                if session.retired_at.is_some() {
                    return Err(Error::InvalidParams(format!(
                        "subscriber agent {} is retired; restore it with agent.restore \
                         before subscribing",
                        subscriber.0
                    )));
                }
                if &session.workspace_id != workspace_id && !session.workspace_id.is_chief() {
                    return Err(Error::InvalidParams(format!(
                        "subscriber agent {} belongs to workspace {}, not {}; only \
                         chief-workspace agents may subscribe to another workspace's events",
                        subscriber.0, session.workspace_id.0, workspace_id.0
                    )));
                }
                Ok(())
            }
            Err(intent_store::Error::NotFound(_)) => Err(Error::InvalidParams(format!(
                "subscriber agent {} not found",
                subscriber.0
            ))),
            Err(e) => {
                tracing::warn!(
                    "event.subscribe: subscriber liveness check failed for {}: {e}",
                    subscriber.0
                );
                Ok(())
            }
        }
    }

    /// Register a subscription: resolve wildcards, insert into the registry,
    /// spawn its delivery task, and (for agent-owned subscriptions) persist
    /// the row with an AWAITED upsert — the row is committed before this
    /// returns, so an immediately following `event.unsubscribe` (whose
    /// delete is also awaited) can never lose the INSERT/DELETE race and
    /// resurrect the subscription on the next restart. A failed persist only
    /// logs: the in-memory subscription still delivers live. Returns
    /// `(subscription_id, resolved_types)`.
    pub(crate) async fn register_event_subscription(
        &self,
        workspace_id: &WorkspaceId,
        subscriber_agent_id: Option<AgentId>,
        event_types: &[String],
        exclude_self: Option<bool>,
        batch_window: Option<i64>,
    ) -> (String, Vec<String>) {
        // Agent subscribers get the narrowed bare-`*` expansion (no `agent:*`,
        // monorepo#1229); front-door subscriptions keep the full category list.
        let resolved_types = if subscriber_agent_id.is_some() {
            events::resolve_event_types_for_agent(event_types)
        } else {
            events::resolve_event_types(event_types)
        };
        let initial_delivered_seq = if subscriber_agent_id.is_some() {
            match self.store.max_event_seq().await {
                Ok(seq) => Some(seq),
                Err(e) => {
                    tracing::warn!(
                        "event_subscription max_event_seq failed; skipping persist: {e}"
                    );
                    None
                }
            }
        } else {
            None
        };
        let record = EventSubscriptionRecord {
            id: Uuid::new_v4().to_string(),
            workspace_id: workspace_id.clone(),
            subscriber_agent_id,
            event_types: resolved_types,
            // TS default: excludeSelf true (subscribers skip their own events).
            exclude_self: exclude_self.unwrap_or(true),
            batch_window_ms: normalize_batch_window_ms(batch_window),
            created_at: now_iso(),
            delivered_seq: initial_delivered_seq.unwrap_or(0),
        };
        if initial_delivered_seq.is_some() {
            if let Some(persisted) = record_to_persisted(&record) {
                if let Err(e) = self.store.upsert_event_subscription(&persisted).await {
                    tracing::warn!("event_subscription upsert failed {}: {e}", record.id);
                }
            }
        }
        self.insert_event_subscription(record.clone(), false);
        (record.id, record.event_types)
    }

    /// Insert one record into the registry, spawning its delivery task.
    /// Shared by live registration (`catch_up_pending = false`) and startup
    /// rehydration (`catch_up_pending = true`, holding back live cursor
    /// advances until startup catch-up settles).
    fn insert_event_subscription(&self, record: EventSubscriptionRecord, catch_up_pending: bool) {
        let catch_up_pending = Arc::new(AtomicBool::new(catch_up_pending));
        let task = self.spawn_event_subscription_delivery(&record, Arc::clone(&catch_up_pending));
        self.event_subscriptions
            .lock()
            .expect("event subscription registry poisoned")
            .insert(
                record.id.clone(),
                EventSubscriptionEntry {
                    record,
                    task,
                    catch_up_pending,
                },
            );
    }

    /// Record catch-up progress on a live subscription entry, advancing its
    /// in-memory `delivered_seq` snapshot and (when `clear_pending` is true)
    /// releasing the startup hold so subsequent contiguous live deliveries may
    /// advance `delivered_seq`.
    fn record_event_subscription_catch_up(
        &self,
        subscription_id: &str,
        delivered_seq: Option<EventSeq>,
        clear_pending: bool,
    ) {
        if let Some(entry) = self
            .event_subscriptions
            .lock()
            .expect("event subscription registry poisoned")
            .get_mut(subscription_id)
        {
            if let Some(seq) = delivered_seq {
                entry.record.delivered_seq = entry.record.delivered_seq.max(seq);
            }
            if clear_pending {
                entry.catch_up_pending.store(false, Ordering::Release);
            }
        }
    }

    /// Remove a subscription: abort its delivery task and delete the
    /// persisted row (AWAITED, so the registration-time awaited upsert and
    /// this delete are strictly ordered — no resurrection on restart).
    /// Removing the subscriber's LAST subscription re-runs the
    /// deferred-completion redelivery, so a watch deferred on its
    /// subscription-waiting idle settles now. Returns `false` when the id is
    /// unknown.
    pub(crate) async fn remove_event_subscription(&self, subscription_id: &str) -> bool {
        let entry = self
            .event_subscriptions
            .lock()
            .expect("event subscription registry poisoned")
            .remove(subscription_id);
        let Some(entry) = entry else {
            return false;
        };
        if let Some(task) = entry.task {
            task.abort();
        }
        if let Some(subscriber) = &entry.record.subscriber_agent_id {
            if let Err(e) = self.store.delete_event_subscription(&entry.record.id).await {
                tracing::warn!("event_subscription delete failed {}: {e}", entry.record.id);
            }
            if self
                .list_event_subscriptions_for_agent(subscriber)
                .is_empty()
            {
                Box::pin(self.redeliver_completion_after_queue_mutation(subscriber)).await;
            }
        }
        true
    }

    /// Remove every subscription owned by `agent_id` (subscriber deleted /
    /// `agent.cancelSubscriptions`) — aborts delivery tasks and clears the
    /// persisted rows (AWAITED, same INSERT/DELETE ordering guarantee as
    /// [`Services::remove_event_subscription`]).
    pub(crate) async fn remove_event_subscriptions_for_agent(&self, agent_id: &AgentId) -> usize {
        let removed: Vec<EventSubscriptionEntry> = {
            let mut guard = self
                .event_subscriptions
                .lock()
                .expect("event subscription registry poisoned");
            let ids: Vec<String> = guard
                .iter()
                .filter(|(_, e)| e.record.subscriber_agent_id.as_ref() == Some(agent_id))
                .map(|(id, _)| id.clone())
                .collect();
            ids.iter().filter_map(|id| guard.remove(id)).collect()
        };
        for entry in &removed {
            if let Some(task) = &entry.task {
                task.abort();
            }
        }
        if !removed.is_empty() {
            if let Err(e) = self
                .store
                .delete_event_subscriptions_for_agent(agent_id)
                .await
            {
                tracing::warn!(
                    "event_subscription delete for agent {} failed: {e}",
                    agent_id.0
                );
            }
        }
        removed.len()
    }

    /// Remove every subscription scoped to `workspace_id` (workspace deleted
    /// — the workspace-scoped filter can never match again, monorepo#947).
    /// Aborts delivery tasks and clears the persisted rows (AWAITED, same
    /// INSERT/DELETE ordering guarantee as
    /// [`Services::remove_event_subscription`]).
    pub(crate) async fn remove_event_subscriptions_for_workspace(
        &self,
        workspace_id: &WorkspaceId,
    ) -> usize {
        let removed: Vec<EventSubscriptionEntry> = {
            // Recover through a poisoned lock (`into_inner`), unlike the
            // panicking `.expect()` used elsewhere in this file: this runs on
            // the workspace-delete path, the last chance to unlink this
            // state, so best-effort teardown outweighs propagating a
            // mutex-poison panic (mirrors the `agent_subscriptions` sweep in
            // `delete_workspace`).
            let mut guard = self
                .event_subscriptions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let ids: Vec<String> = guard
                .iter()
                .filter(|(_, e)| &e.record.workspace_id == workspace_id)
                .map(|(id, _)| id.clone())
                .collect();
            ids.iter().filter_map(|id| guard.remove(id)).collect()
        };
        for entry in &removed {
            if let Some(task) = &entry.task {
                task.abort();
            }
        }
        // Unconditional row delete: a persisted row may exist without a live
        // registry entry (rehydration raced or was skipped), and the delete
        // is idempotent.
        if let Err(e) = self
            .store
            .delete_event_subscriptions_for_workspace(workspace_id)
            .await
        {
            tracing::warn!(
                "event_subscription delete for workspace {} failed: {e}",
                workspace_id.0
            );
        }
        // A live subscriber outside the deleted workspace (a chief agent)
        // may just have lost its last subscription: settle a watch deferred
        // on its subscription-waiting idle, as `remove_event_subscription`
        // does.
        let mut subscribers: Vec<AgentId> = Vec::new();
        for entry in &removed {
            if let Some(id) = &entry.record.subscriber_agent_id {
                if !subscribers.contains(id) {
                    subscribers.push(id.clone());
                }
            }
        }
        for subscriber in subscribers {
            if self
                .list_event_subscriptions_for_agent(&subscriber)
                .is_empty()
                && self.agent_is_live(&subscriber).await
            {
                Box::pin(self.redeliver_completion_after_queue_mutation(&subscriber)).await;
            }
        }
        removed.len()
    }

    /// Snapshot the live subscriptions owned by `agent_id` (introspection —
    /// `agent.getSubscriptions`, monorepo#947), oldest first.
    pub(crate) fn list_event_subscriptions_for_agent(
        &self,
        agent_id: &AgentId,
    ) -> Vec<EventSubscriptionRecord> {
        let mut records: Vec<EventSubscriptionRecord> = self
            .event_subscriptions
            .lock()
            .expect("event subscription registry poisoned")
            .values()
            .filter(|e| e.record.subscriber_agent_id.as_ref() == Some(agent_id))
            .map(|e| e.record.clone())
            .collect();
        records.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        records
    }

    /// The subscriber's live subscriptions as `waitingOnEventSubscriptions`
    /// entries (`{ subscriptionId, eventTypes }`), oldest first. Non-empty
    /// means an idle `agent_id` is still waiting on events, not complete.
    pub(crate) fn event_subscription_wait_entries(
        &self,
        agent_id: &AgentId,
    ) -> Vec<serde_json::Value> {
        self.list_event_subscriptions_for_agent(agent_id)
            .into_iter()
            .map(|r| {
                serde_json::json!({
                    "subscriptionId": r.id,
                    "eventTypes": r.event_types,
                })
            })
            .collect()
    }

    /// Snapshot the live subscriptions scoped to `workspace_id`
    /// (introspection — `agent.diagnostics`, monorepo#947), oldest first.
    pub(crate) fn list_event_subscriptions_for_workspace(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Vec<EventSubscriptionRecord> {
        let mut records: Vec<EventSubscriptionRecord> = self
            .event_subscriptions
            .lock()
            .expect("event subscription registry poisoned")
            .values()
            .filter(|e| &e.record.workspace_id == workspace_id)
            .map(|e| e.record.clone())
            .collect();
        records.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        records
    }

    /// Spawn the per-subscription bus delivery task: attach synchronously to
    /// the event bus before returning, match events against the subscription's
    /// filter, coalesce over its batch window, and wake the subscriber once
    /// per batch. Returns `None` when no event bus is wired, the subscription
    /// has no wake target, or delivery tasks are closed.
    fn spawn_event_subscription_delivery(
        &self,
        record: &EventSubscriptionRecord,
        catch_up_pending: Arc<AtomicBool>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let bus = self.event_bus.as_ref()?;
        let subscriber = record.subscriber_agent_id.clone()?;
        if self.delivery_tasks.is_closed() {
            return None;
        }
        let filter = build_subscription_filter(
            &record.workspace_id,
            &subscriber,
            &record.event_types,
            record.exclude_self,
            Some(Duration::from_millis(
                record.batch_window_ms.cast_unsigned(),
            )),
        );
        // Subscribe synchronously before spawning so callers cannot publish
        // ahead of receiver attachment.
        let mut sub = bus.subscribe(filter);
        let services = self.clone();
        let workspace_id = record.workspace_id.clone();
        let subscription_id = record.id.clone();
        self.delivery_tasks.spawn(async move {
            // Once a batch containing a stored event fails delivery, pin
            // `delivered_seq` at the last contiguously delivered boundary so a
            // later successful batch cannot advance past the gap.
            let mut gap_open = false;
            while let Some(next) = sub.recv_batch_or_lag().await {
                let (batch, max_seq) = match next {
                    Ok(batch) => batch,
                    // The ring dropped envelopes, possibly durable events this
                    // subscription matches. Pin `delivered_seq` like a failed
                    // delivery: the next start's catch-up replays from it.
                    Err(skipped) => {
                        gap_open = true;
                        tracing::warn!(
                            subscription = %subscription_id,
                            skipped,
                            "event subscription lagged; delivered_seq pinned until catch-up"
                        );
                        continue;
                    }
                };
                if batch.is_empty() {
                    continue;
                }
                let refs: Vec<&Event> = batch
                    .iter()
                    .map(Arc::as_ref)
                    .filter(|event| !event.event_type.starts_with("desktop:"))
                    .collect();
                if refs.is_empty() {
                    continue;
                }
                let wake = format_event_subscription_wake(&refs);
                let metadata = crate::build_event_notification_metadata(&refs);
                match services
                    .deliver_parent_wake(&workspace_id, subscriber.clone(), wake, Some(metadata))
                    .await
                {
                    Ok(_) => {
                        if let Some(seq) = max_seq {
                            if !gap_open && !catch_up_pending.load(Ordering::Acquire) {
                                if let Err(e) = services
                                    .store
                                    .advance_event_subscription_delivered_seq(&subscription_id, seq)
                                    .await
                                {
                                    tracing::warn!(
                                        error = %e,
                                        subscription = %subscription_id,
                                        delivered_seq = seq,
                                        "failed to advance event_subscription delivered_seq"
                                    );
                                }
                            }
                        }
                    }
                    Err(e) => {
                        if max_seq.is_some() {
                            gap_open = true;
                        }
                        tracing::warn!(
                            error = %e,
                            subscriber = %subscriber.0,
                            subscription = %subscription_id,
                            "failed to deliver event-subscription wake"
                        );
                    }
                }
            }
        })
    }

    /// Rehydrate persisted event subscriptions at daemon startup: load every
    /// surviving row, prune rows whose subscriber agent is gone (deleted or
    /// missing — no wake could ever be delivered) or whose workspace no
    /// longer exists (the workspace-scoped filter can never match again,
    /// monorepo#947; the `__chief__` anchor is exempt — it has no workspace
    /// row by design), and load the rest into the registry, spawning each
    /// one's delivery task. Idempotent: subscriptions already present in
    /// memory (by id) are skipped.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if listing the persisted event subscriptions fails.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub async fn heal_event_subscriptions_on_startup(&self) -> intent_core::Result<usize> {
        let persisted = self.store.list_event_subscriptions().await?;
        let mut loaded = 0usize;
        for p in persisted {
            if !self.agent_is_live(&p.subscriber_agent_id).await {
                tracing::info!(
                    subscription = %p.id,
                    subscriber = %p.subscriber_agent_id.0,
                    "pruning persisted event subscription — subscriber agent gone"
                );
                let _ = self.store.delete_event_subscription(&p.id).await;
                continue;
            }
            // A soft-retired subscriber is inert too: the retire-time
            // teardown (`remove_event_subscriptions_for_agent`) already
            // dropped the row on the happy path, so a surviving row means a
            // crash window — prune it rather than rehydrate a delivery task
            // for a wake target that cannot run. Lookup failures read as
            // not-retired (conservative, mirrors `agent_is_live`).
            if let Ok(Some(_)) = self
                .store
                .get_agent_session_retired_at(&p.subscriber_agent_id)
                .await
            {
                tracing::info!(
                    subscription = %p.id,
                    subscriber = %p.subscriber_agent_id.0,
                    "pruning persisted event subscription — subscriber agent retired"
                );
                let _ = self.store.delete_event_subscription(&p.id).await;
                continue;
            }
            if !self
                .workspace_exists_for_subscription(&p.workspace_id)
                .await
            {
                tracing::info!(
                    subscription = %p.id,
                    workspace = %p.workspace_id.0,
                    "pruning persisted event subscription — workspace gone"
                );
                let _ = self.store.delete_event_subscription(&p.id).await;
                continue;
            }
            let already_live = self
                .event_subscriptions
                .lock()
                .expect("event subscription registry poisoned")
                .contains_key(&p.id);
            if already_live {
                continue;
            }
            self.insert_event_subscription(persisted_to_record(&p), true);
            loaded += 1;
        }
        Ok(loaded)
    }

    /// Seed one-shot `event-subscription.catch-up` job rows for every
    /// restored persisted event subscription whose `delivered_seq` lags the
    /// current event log head. Called from `seed_startup_jobs` after
    /// [`Self::heal_event_subscriptions_on_startup`] and before the job runner
    /// starts.
    ///
    /// # Errors
    ///
    /// Returns an error if reading the event log head, listing persisted
    /// subscriptions, or writing a job row fails.
    ///
    /// # Panics
    ///
    /// Panics if the internal event-subscription registry mutex is poisoned.
    pub async fn seed_event_subscription_catch_up_jobs(&self) -> Result<usize> {
        let restored: HashMap<String, EventSeq> = self
            .event_subscriptions
            .lock()
            .expect("event subscription registry poisoned")
            .iter()
            .filter(|(_, entry)| entry.record.subscriber_agent_id.is_some())
            .map(|(id, entry)| (id.clone(), entry.record.delivered_seq))
            .collect();
        if restored.is_empty() {
            return Ok(0);
        }
        let head_seq = self.store.max_event_seq().await?;
        let persisted = self.store.list_event_subscriptions().await?;
        let mut seeded = 0usize;
        for sub in persisted {
            let Some(&pre_live_seq) = restored.get(&sub.id) else {
                continue;
            };
            let existing = self
                .store
                .job_payload(EVENT_SUBSCRIPTION_CATCH_UP_JOB, &sub.id)
                .await?
                .and_then(|raw| serde_json::from_str::<CatchUpPayload>(&raw).ok());
            let base_seq = pre_live_seq.min(sub.delivered_seq);
            let next_payload = match existing {
                Some(prev) => {
                    // Preserve the unfinished range and its deterministic wake
                    // id (`event-sub-wake:<sub_id>:<prev.to_seq>`); record any
                    // newer log head in `next_to_seq` so the tail runs right
                    // after `(from_seq, prev.to_seq]` completes.
                    let prev_from = prev.from_seq.map_or(base_seq, |f| f.min(base_seq));
                    let next_to_seq = prev
                        .next_to_seq
                        .into_iter()
                        .chain(std::iter::once(head_seq))
                        .max()
                        .filter(|&seq| seq > prev.to_seq);
                    Some(CatchUpPayload {
                        from_seq: Some(prev_from),
                        to_seq: prev.to_seq,
                        next_to_seq,
                    })
                }
                None if base_seq < head_seq => Some(CatchUpPayload {
                    from_seq: Some(base_seq),
                    to_seq: head_seq,
                    next_to_seq: None,
                }),
                None => None,
            };
            let Some(payload) = next_payload else {
                self.record_event_subscription_catch_up(&sub.id, Some(sub.delivered_seq), true);
                continue;
            };
            let encoded = serde_json::to_string(&payload)
                .map_err(|e| Error::Internal(format!("encode catch-up payload: {e}")))?;
            self.store
                .ensure_keyed_job(
                    EVENT_SUBSCRIPTION_CATCH_UP_JOB,
                    &sub.id,
                    Duration::ZERO,
                    None,
                    Some(&encoded),
                )
                .await?;
            seeded += 1;
        }
        Ok(seeded)
    }

    /// Whether a persisted subscription's workspace still exists. The
    /// `__chief__` anchor has no workspace row and is always kept; transient
    /// store errors are treated as existing — never prune a row on a flaky
    /// read (mirrors [`Services::agent_is_live`]).
    async fn workspace_exists_for_subscription(&self, workspace_id: &WorkspaceId) -> bool {
        if workspace_id.is_chief() {
            return true;
        }
        match self.store.get_workspace(workspace_id).await {
            Ok(_) => true,
            Err(intent_store::Error::NotFound(_)) => false,
            Err(e) => {
                tracing::warn!(
                    "event-subscription rehydration: workspace check failed for {}: {e}",
                    workspace_id.0
                );
                true
            }
        }
    }
}

/// One-shot startup catch-up job for a persisted event subscription
/// (`event-subscription.catch-up`, `JobClass::Agent`,
/// `JobPlacement::RuntimeHost`).
///
/// Reads durable events in `(from_seq, to_seq]`, filters them with the
/// subscription's filter, delivers at most one wake under deterministic id
/// `event-sub-wake:<subscription>:<to_seq>` (capped at 200 events plus an
/// `and N more` line), and advances `delivered_seq` under the job lease.
pub struct EventSubscriptionCatchUpJob;

impl JobHandler for EventSubscriptionCatchUpJob {
    fn spec(&self) -> JobSpec {
        JobSpec::keyed(EVENT_SUBSCRIPTION_CATCH_UP_JOB, JobClass::Agent)
            .with_placement(JobPlacement::RuntimeHost)
            .with_retry_base(CATCH_UP_RETRY_BASE)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        Box::pin(async move {
            let services = ctx.services();
            let subscription_id = ctx.run().key.clone();
            let Some(raw_payload) = ctx.run().payload.as_deref() else {
                tracing::warn!(
                    subscription = %subscription_id,
                    "event-subscription.catch-up job missing payload; removing"
                );
                return Ok(JobNext::Remove);
            };
            let payload: CatchUpPayload = match serde_json::from_str(raw_payload) {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(
                        subscription = %subscription_id,
                        error = %e,
                        "event-subscription.catch-up job malformed payload; removing"
                    );
                    return Ok(JobNext::Remove);
                }
            };
            let Some(sub) = services
                .store
                .get_event_subscription(&subscription_id)
                .await?
            else {
                return Ok(JobNext::Remove);
            };
            if !services.agent_is_live(&sub.subscriber_agent_id).await {
                return Ok(JobNext::Remove);
            }
            if let Ok(Some(_)) = services
                .store
                .get_agent_session_retired_at(&sub.subscriber_agent_id)
                .await
            {
                return Ok(JobNext::Remove);
            }
            if !services
                .workspace_exists_for_subscription(&sub.workspace_id)
                .await
            {
                return Ok(JobNext::Remove);
            }
            let start_seq = payload.from_seq.unwrap_or(sub.delivered_seq);
            if start_seq >= payload.to_seq {
                return Ok(JobNext::Period);
            }
            let filter = build_subscription_filter(
                &sub.workspace_id,
                &sub.subscriber_agent_id,
                &sub.event_types,
                sub.exclude_self,
                None,
            );
            let mut cursor = start_seq;
            let mut matched: Vec<Event> = Vec::new();
            let mut overflow: usize = 0;
            while cursor < payload.to_seq {
                let page = services
                    .store
                    .events_after(cursor, CATCH_UP_PAGE_SIZE)
                    .await?;
                if page.is_empty() {
                    break;
                }
                let mut reached_end = false;
                for (ev, seq) in page {
                    if seq > payload.to_seq {
                        reached_end = true;
                        break;
                    }
                    cursor = seq;
                    if events::filter::event_matches(&filter, &ev)
                        && !ev.event_type.starts_with("desktop:")
                    {
                        if matched.len() < CATCH_UP_EVENT_CAP {
                            matched.push(ev);
                        } else {
                            overflow += 1;
                        }
                    }
                }
                if reached_end {
                    break;
                }
            }
            if !matched.is_empty() {
                let refs: Vec<&Event> = matched.iter().collect();
                let mut wake = format_event_subscription_wake(&refs);
                if overflow > 0 {
                    let _ = write!(wake, "\nand {overflow} more");
                }
                let metadata = crate::build_event_notification_metadata(&refs);
                let message_id = format!("event-sub-wake:{}:{}", sub.id, payload.to_seq);
                services
                    .deliver_parent_wake_durable(
                        &sub.workspace_id,
                        sub.subscriber_agent_id.clone(),
                        wake,
                        Some(metadata),
                        message_id,
                    )
                    .await?;
            }
            services
                .store
                .advance_event_subscription_delivered_seq(&sub.id, payload.to_seq)
                .await?;
            if let Some(next_to_seq) = payload.next_to_seq.filter(|&seq| seq > payload.to_seq) {
                services.record_event_subscription_catch_up(&sub.id, Some(payload.to_seq), false);
                let tail = serde_json::to_string(&CatchUpPayload {
                    from_seq: Some(payload.to_seq),
                    to_seq: next_to_seq,
                    next_to_seq: None,
                })
                .map_err(|e| Error::Internal(format!("encode catch-up tail payload: {e}")))?;
                // Lowering `wake_due_at` during this run keeps the one-shot
                // row alive so the runner immediately executes the tail range.
                services
                    .store
                    .ensure_keyed_job(
                        EVENT_SUBSCRIPTION_CATCH_UP_JOB,
                        &sub.id,
                        Duration::ZERO,
                        None,
                        Some(&tail),
                    )
                    .await?;
            } else {
                services.record_event_subscription_catch_up(&sub.id, Some(payload.to_seq), true);
            }
            Ok(JobNext::Period)
        })
    }
}

fn build_subscription_filter(
    workspace_id: &WorkspaceId,
    subscriber: &AgentId,
    event_types: &[String],
    exclude_self: bool,
    batch_window: Option<Duration>,
) -> SubscriptionFilter {
    SubscriptionFilter {
        event_types: event_types.to_vec(),
        exclude_actor_ids: if exclude_self {
            vec![subscriber.0.clone()]
        } else {
            Vec::new()
        },
        workspace_id: Some(workspace_id.0.clone()),
        batch_window,
        // Match-time guard (monorepo#1229): agent-owned subscriptions —
        // including rehydrated rows persisted before the subscribe-time
        // guard existed — never match restricted streams or human discussions.
        exclude_agent_events: true,
        ..Default::default()
    }
}

/// Normalize the caller-supplied `batchWindow` (ms): non-positive / absent
/// values fall back to the default (TS `batchWindow || 500`).
fn normalize_batch_window_ms(batch_window: Option<i64>) -> i64 {
    match batch_window {
        Some(ms) if ms > 0 => ms,
        _ => i64::try_from(events::DEFAULT_BATCH_WINDOW.as_millis()).unwrap_or(i64::MAX),
    }
}

/// Human-readable wake text summarizing one delivered batch (the FE-visible
/// `event_notification` metadata carries the structured per-event payload).
/// Wording owned by the harness (H6); this resolves the deduplicated
/// first-seen type list.
pub(crate) fn format_event_subscription_wake(events: &[&Event]) -> String {
    let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
    let mut types: Vec<&str> = Vec::new();
    for e in events {
        if seen.insert(e.event_type.as_str()) {
            types.push(e.event_type.as_str());
        }
    }
    crate::harness::latest().event_subscription_wake(events.len(), &types)
}

/// In-memory → persisted row. `None` for front-door subscriptions (no
/// subscriber agent): they are never persisted.
fn record_to_persisted(record: &EventSubscriptionRecord) -> Option<PersistedEventSubscription> {
    Some(PersistedEventSubscription {
        id: record.id.clone(),
        workspace_id: record.workspace_id.clone(),
        subscriber_agent_id: record.subscriber_agent_id.clone()?,
        event_types: record.event_types.clone(),
        exclude_self: record.exclude_self,
        batch_window_ms: record.batch_window_ms,
        created_at: record.created_at.clone(),
        delivered_seq: record.delivered_seq,
    })
}

fn persisted_to_record(p: &PersistedEventSubscription) -> EventSubscriptionRecord {
    EventSubscriptionRecord {
        id: p.id.clone(),
        workspace_id: p.workspace_id.clone(),
        subscriber_agent_id: Some(p.subscriber_agent_id.clone()),
        event_types: p.event_types.clone(),
        exclude_self: p.exclude_self,
        // Re-run the registration-time guard: a non-positive stored window
        // (hand-edited DB, migration bug) would otherwise wrap through the
        // `as u64` cast into an astronomically large batch window.
        batch_window_ms: normalize_batch_window_ms(Some(p.batch_window_ms)),
        created_at: p.created_at.clone(),
        delivered_seq: p.delivered_seq,
    }
}

#[cfg(test)]
mod merge_queue_hint_tests {
    use super::validate_agent_event_types;

    #[test]
    fn agents_cannot_subscribe_to_the_ui_only_queue_hint() {
        let err = validate_agent_event_types(&["prMonitor:refreshed".to_string()])
            .expect_err("the UI-only hint is off-limits to agents");
        assert!(err.to_string().contains("ws.pr.snapshot"), "{err}");
        // A mixed list registers nothing.
        assert!(validate_agent_event_types(&[
            "note:*".to_string(),
            "prMonitor:refreshed".to_string()
        ])
        .is_err());
        // The reportable monitor events stay subscribable.
        assert!(validate_agent_event_types(&["prMonitor:changed".to_string()]).is_ok());
    }
}

#[cfg(test)]
mod catch_up_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use intent_core::{
        now_iso, ActorType, AgentId, AgentSession, AgentStatus, EventActor, WorkspaceId,
    };
    use intent_store::{NewEvent, PersistedEventSubscription, Store};

    use super::{EventSubscriptionCatchUpJob, EVENT_SUBSCRIPTION_CATCH_UP_JOB};
    use crate::events::EventBus;
    use crate::jobs::{JobCaps, JobHandler, JobLimits, JobPlacement};
    use crate::Services;

    fn fast_limits() -> JobLimits {
        JobLimits {
            caps: JobCaps::all(4),
            poll_min: Duration::from_millis(10),
            poll_max: Duration::from_millis(50),
            stop_grace: Duration::from_secs(5),
        }
    }

    async fn seed_ws_and_agent(
        store: &Store,
        ws_id: &str,
        agent_id: &str,
    ) -> (WorkspaceId, AgentId) {
        let ws = WorkspaceId::from(ws_id);
        let agent = AgentId::from(agent_id);
        let now = now_iso();
        store
            .insert_workspace(&crate::test_support::fixtures::workspace(&ws))
            .await
            .expect("insert workspace");
        store
            .insert_agent_session(&AgentSession {
                id: agent.clone(),
                workspace_id: ws.clone(),
                name: agent_id.into(),
                name_explicitly_set: true,
                status: AgentStatus::Idle,
                created_at: now.clone(),
                updated_at: now,
                ..AgentSession::default()
            })
            .await
            .expect("insert subscriber agent");
        (ws, agent)
    }

    fn durable_event(ws: &WorkspaceId, event_type: &str, actor_id: Option<&str>) -> NewEvent {
        NewEvent {
            workspace_id: ws.clone(),
            event_type: event_type.into(),
            actor: EventActor {
                actor_type: if actor_id.is_some() {
                    ActorType::Agent
                } else {
                    ActorType::System
                },
                id: actor_id.map(str::to_owned),
                ..EventActor::default()
            },
            timestamp: now_iso(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data: serde_json::json!({ "ok": true }),
        }
    }

    async fn wait_job_gone(store: &Store, kind: &str, key: &str) {
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            async {
                loop {
                    if store.job_status(kind, key).await.unwrap().is_none() {
                        break;
                    }
                    // timing-guard: poll interval while waiting for the runner
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
        )
        .await
        .expect("catch-up job finishes and is removed");
    }

    /// Durable events inside the batch window when the owner crashes are
    /// delivered once at start under `event-sub-wake:<sub_id>:<to_seq>` and
    /// `delivered_seq` advances so a subsequent start delivers nothing more.
    #[tokio::test]
    async fn a_subscription_catches_up_after_a_crash() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("store.db");
        let store1 = Store::open(&db_path).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store1, "ws-crash", "agent-sub").await;

        let bus1 = EventBus::new(store1.clone());
        let svc1 = Services::new_isolated(store1.clone()).with_event_bus(bus1.clone());
        // Long batch window so the events stay buffered in memory when svc1 "crashes".
        let (sub_id, _) = svc1
            .register_event_subscription(
                &ws,
                Some(subscriber.clone()),
                &["note:*".into()],
                Some(true),
                Some(60_000),
            )
            .await;
        let initial_seq = store1
            .get_event_subscription(&sub_id)
            .await
            .unwrap()
            .unwrap()
            .delivered_seq;

        bus1.publish(&durable_event(&ws, "note:created", Some("other-agent")))
            .await
            .unwrap();
        bus1.publish(&durable_event(&ws, "note:updated", Some("other-agent")))
            .await
            .unwrap();
        let to_seq = store1.max_event_seq().await.unwrap();
        assert!(to_seq > initial_seq);
        // Simulate crash before the 60s batch window flushes.
        drop(svc1);
        drop(bus1);
        drop(store1);

        // Restart on the same database.
        let store2 = Store::open(&db_path).await.unwrap();
        let bus2 = EventBus::new(store2.clone());
        let svc2 = Services::new_isolated(store2.clone()).with_event_bus(bus2);
        assert_eq!(svc2.heal_event_subscriptions_on_startup().await.unwrap(), 1);
        assert_eq!(
            svc2.seed_event_subscription_catch_up_jobs().await.unwrap(),
            1
        );

        let runner = svc2
            .spawn_job_runner(vec![Arc::new(EventSubscriptionCatchUpJob)], fast_limits())
            .expect("runner starts");
        wait_job_gone(&store2, EVENT_SUBSCRIPTION_CATCH_UP_JOB, &sub_id).await;
        runner.abort();

        let msgs = store2.get_agent_messages(&subscriber, None).await.unwrap();
        assert_eq!(msgs.len(), 1, "expected exactly one catch-up wake");
        assert_eq!(msgs[0].id, format!("event-sub-wake:{sub_id}:{to_seq}"));
        let text = msgs[0].content[0]["text"].as_str().unwrap();
        assert!(
            text.contains("2 event(s) matched your subscription: note:created, note:updated"),
            "unexpected wake text: {text}"
        );
        let meta = msgs[0].metadata.as_ref().expect("event metadata");
        assert_eq!(meta["eventCount"], 2);

        let updated = store2
            .get_event_subscription(&sub_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(updated.delivered_seq, to_seq);

        // Second startup seed sees delivered_seq == to_seq and seeds nothing.
        assert_eq!(
            svc2.seed_event_subscription_catch_up_jobs().await.unwrap(),
            0
        );
    }

    /// More than 200 matching events in catch-up are capped at 200 in the wake
    /// payload plus a trailing `and N more` line.
    #[tokio::test]
    async fn catch_up_caps_at_200_events_with_overflow_line() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store, "ws-cap", "agent-cap").await;

        store
            .upsert_event_subscription(&PersistedEventSubscription {
                id: "sub-cap".into(),
                workspace_id: ws.clone(),
                subscriber_agent_id: subscriber.clone(),
                event_types: vec!["note:*".into()],
                exclude_self: true,
                batch_window_ms: 500,
                created_at: now_iso(),
                delivered_seq: 0,
            })
            .await
            .unwrap();

        let events: Vec<NewEvent> = (0..205)
            .map(|_| durable_event(&ws, "note:updated", Some("other")))
            .collect();
        store.insert_events(&events).await.unwrap();
        let to_seq = store.max_event_seq().await.unwrap();

        let bus = EventBus::new(store.clone());
        let svc = Services::new_isolated(store.clone()).with_event_bus(bus);
        assert_eq!(svc.heal_event_subscriptions_on_startup().await.unwrap(), 1);
        assert_eq!(
            svc.seed_event_subscription_catch_up_jobs().await.unwrap(),
            1
        );

        let runner = svc
            .spawn_job_runner(vec![Arc::new(EventSubscriptionCatchUpJob)], fast_limits())
            .expect("runner starts");
        wait_job_gone(&store, EVENT_SUBSCRIPTION_CATCH_UP_JOB, "sub-cap").await;
        runner.abort();

        let msgs = store.get_agent_messages(&subscriber, None).await.unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].id, format!("event-sub-wake:sub-cap:{to_seq}"));
        let text = msgs[0].content[0]["text"].as_str().unwrap();
        assert!(
            text.contains("200 event(s) matched your subscription"),
            "unexpected wake text: {text}"
        );
        assert!(
            text.ends_with("\nand 5 more"),
            "expected overflow line, got: {text}"
        );
        let meta = msgs[0].metadata.as_ref().unwrap();
        assert_eq!(meta["events"].as_array().unwrap().len(), 200);
        assert_eq!(
            store
                .get_event_subscription("sub-cap")
                .await
                .unwrap()
                .unwrap()
                .delivered_seq,
            to_seq
        );
    }

    /// Live delivery advances `delivered_seq` for stored events and leaves it
    /// unchanged for transient (broadcast-only) events.
    #[tokio::test]
    async fn live_delivery_advances_delivered_seq_for_stored_events_only() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store, "ws-live", "agent-live").await;
        let bus = EventBus::new(store.clone());
        let svc = Services::new_isolated(store.clone()).with_event_bus(bus.clone());

        let (sub_id, _) = svc
            .register_event_subscription(
                &ws,
                Some(subscriber.clone()),
                &["file:changed".into(), "note:created".into()],
                Some(true),
                Some(10),
            )
            .await;
        let initial_seq = store
            .get_event_subscription(&sub_id)
            .await
            .unwrap()
            .unwrap()
            .delivered_seq;

        // Publish a transient event (`file:changed` by System is broadcast-only).
        let _ = bus.publish_transient(&durable_event(&ws, "file:changed", None));
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                loop {
                    if !store
                        .get_agent_messages(&subscriber, None)
                        .await
                        .unwrap()
                        .is_empty()
                    {
                        break;
                    }
                    // timing-guard: poll interval while waiting for live batch window
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
        )
        .await
        .expect("transient event delivered");
        assert_eq!(
            store
                .get_event_subscription(&sub_id)
                .await
                .unwrap()
                .unwrap()
                .delivered_seq,
            initial_seq,
            "transient event must not advance delivered_seq"
        );

        // Publish a durable event (`note:created`).
        bus.publish(&durable_event(&ws, "note:created", Some("other")))
            .await
            .unwrap();
        let expected_seq = store.max_event_seq().await.unwrap();
        assert!(expected_seq > initial_seq);

        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                loop {
                    let cur = store
                        .get_event_subscription(&sub_id)
                        .await
                        .unwrap()
                        .unwrap()
                        .delivered_seq;
                    if cur == expected_seq {
                        break;
                    }
                    // timing-guard: poll interval while waiting for live batch window
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
        )
        .await
        .expect("durable event advances delivered_seq");
    }

    /// Catch-up applies the same filter rules as live delivery: workspace scope,
    /// `exclude_self`, and exclusion of agent/discussion/desktop events.
    #[tokio::test]
    async fn catch_up_respects_subscription_filter() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws1, subscriber) = seed_ws_and_agent(&store, "ws-f1", "agent-f1").await;
        let (ws2, _) = seed_ws_and_agent(&store, "ws-f2", "agent-f2").await;

        store
            .upsert_event_subscription(&PersistedEventSubscription {
                id: "sub-filter".into(),
                workspace_id: ws1.clone(),
                subscriber_agent_id: subscriber.clone(),
                event_types: vec![
                    "note:*".into(),
                    "agent:*".into(),
                    "discussion:*".into(),
                    "desktop:*".into(),
                ],
                exclude_self: true,
                batch_window_ms: 500,
                created_at: now_iso(),
                delivered_seq: 0,
            })
            .await
            .unwrap();

        store
            .insert_events(&[
                durable_event(&ws1, "note:created", Some("other")),
                durable_event(&ws1, "note:updated", Some(&subscriber.0)),
                durable_event(&ws2, "note:created", Some("other")),
                durable_event(&ws1, "agent:idle", Some("other")),
                durable_event(&ws1, "discussion:message", Some("other")),
                durable_event(&ws1, "desktop:focus", Some("other")),
            ])
            .await
            .unwrap();
        let to_seq = store.max_event_seq().await.unwrap();

        let bus = EventBus::new(store.clone());
        let svc = Services::new_isolated(store.clone()).with_event_bus(bus);
        assert_eq!(svc.heal_event_subscriptions_on_startup().await.unwrap(), 1);
        assert_eq!(
            svc.seed_event_subscription_catch_up_jobs().await.unwrap(),
            1
        );

        let runner = svc
            .spawn_job_runner(vec![Arc::new(EventSubscriptionCatchUpJob)], fast_limits())
            .expect("runner starts");
        wait_job_gone(&store, EVENT_SUBSCRIPTION_CATCH_UP_JOB, "sub-filter").await;
        runner.abort();

        let msgs = store.get_agent_messages(&subscriber, None).await.unwrap();
        assert_eq!(msgs.len(), 1);
        let meta = msgs[0].metadata.as_ref().unwrap();
        assert_eq!(meta["eventCount"], 1);
        assert_eq!(meta["eventTypes"], serde_json::json!(["note:created"]));
        assert_eq!(
            store
                .get_event_subscription("sub-filter")
                .await
                .unwrap()
                .unwrap()
                .delivered_seq,
            to_seq
        );
    }

    /// Re-running catch-up for the same `(sub_id, to_seq)` delivers no second
    /// wake because `event-sub-wake:<sub_id>:<to_seq>` is idempotent.
    #[tokio::test]
    async fn catch_up_is_idempotent_across_retry() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store, "ws-idem", "agent-idem").await;

        store
            .upsert_event_subscription(&PersistedEventSubscription {
                id: "sub-idem".into(),
                workspace_id: ws.clone(),
                subscriber_agent_id: subscriber.clone(),
                event_types: vec!["note:*".into()],
                exclude_self: true,
                batch_window_ms: 500,
                created_at: now_iso(),
                delivered_seq: 0,
            })
            .await
            .unwrap();
        store
            .insert_events(&[durable_event(&ws, "note:created", Some("other"))])
            .await
            .unwrap();
        let to_seq = store.max_event_seq().await.unwrap();

        let payload = serde_json::json!({ "fromSeq": 0, "toSeq": to_seq }).to_string();
        let svc = Services::new_isolated(store.clone());

        for _ in 0..2 {
            store
                .ensure_keyed_job(
                    EVENT_SUBSCRIPTION_CATCH_UP_JOB,
                    "sub-idem",
                    Duration::ZERO,
                    None,
                    Some(&payload),
                )
                .await
                .unwrap();
            let runner = svc
                .spawn_job_runner(vec![Arc::new(EventSubscriptionCatchUpJob)], fast_limits())
                .expect("runner starts");
            wait_job_gone(&store, EVENT_SUBSCRIPTION_CATCH_UP_JOB, "sub-idem").await;
            runner.abort();
        }

        let msgs = store.get_agent_messages(&subscriber, None).await.unwrap();
        assert_eq!(msgs.len(), 1, "retry must not duplicate the catch-up wake");
        assert_eq!(msgs[0].id, format!("event-sub-wake:sub-idem:{to_seq}"));
    }

    /// Deleting the subscription before catch-up runs causes the job to remove
    /// its own row without delivering a wake.
    #[tokio::test]
    async fn catch_up_removes_row_when_subscription_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store, "ws-del", "agent-del").await;
        store
            .insert_events(&[durable_event(&ws, "note:created", Some("other"))])
            .await
            .unwrap();
        let to_seq = store.max_event_seq().await.unwrap();
        let payload = serde_json::json!({ "fromSeq": 0, "toSeq": to_seq }).to_string();
        store
            .ensure_keyed_job(
                EVENT_SUBSCRIPTION_CATCH_UP_JOB,
                "sub-gone",
                Duration::ZERO,
                None,
                Some(&payload),
            )
            .await
            .unwrap();

        let svc = Services::new_isolated(store.clone());
        let runner = svc
            .spawn_job_runner(vec![Arc::new(EventSubscriptionCatchUpJob)], fast_limits())
            .expect("runner starts");
        wait_job_gone(&store, EVENT_SUBSCRIPTION_CATCH_UP_JOB, "sub-gone").await;
        runner.abort();

        assert!(store
            .get_agent_messages(&subscriber, None)
            .await
            .unwrap()
            .is_empty());
    }

    #[test]
    fn catch_up_spec_is_agent_class_runtime_host_with_1s_retry() {
        let spec = EventSubscriptionCatchUpJob.spec();
        assert_eq!(spec.kind, EVENT_SUBSCRIPTION_CATCH_UP_JOB);
        assert!(spec.keyed);
        assert_eq!(spec.placement, JobPlacement::RuntimeHost);
        assert_eq!(spec.class, crate::jobs::JobClass::Agent);
        assert_eq!(spec.retry_base, Duration::from_secs(1));
    }

    /// Regression for PR #4263 [P1]: if live delivery fails for a stored batch,
    /// a subsequent successful batch must NOT advance `delivered_seq` past the
    /// gap, so startup catch-up still recovers the missed event.
    #[tokio::test]
    async fn live_delivery_does_not_advance_cursor_past_failed_batch() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store, "ws-gap", "agent-gap").await;
        let bus = EventBus::new(store.clone());
        let svc = Services::new_isolated(store.clone()).with_event_bus(bus.clone());

        let (sub_id, _) = svc
            .register_event_subscription(
                &ws,
                Some(subscriber.clone()),
                &["note:*".into()],
                Some(true),
                Some(10),
            )
            .await;
        let initial_seq = store
            .get_event_subscription(&sub_id)
            .await
            .unwrap()
            .unwrap()
            .delivered_seq;

        // Force live delivery of batch 1 to fail by temporarily removing the
        // subscriber session row (`get_agent_session_summary` returns NotFound).
        store.delete_agent_session(&ws, &subscriber).await.unwrap();
        bus.publish(&durable_event(&ws, "note:created", Some("other")))
            .await
            .unwrap();
        // Wait past the 10ms batch window so batch 1 attempts delivery and fails.
        // timing-guard: let the 10ms live batch window fire and fail delivery
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Restore the subscriber session so batch 2 succeeds live.
        let now = now_iso();
        store
            .insert_agent_session(&AgentSession {
                id: subscriber.clone(),
                workspace_id: ws.clone(),
                name: "agent-gap".into(),
                name_explicitly_set: true,
                status: AgentStatus::Idle,
                created_at: now.clone(),
                updated_at: now,
                ..AgentSession::default()
            })
            .await
            .unwrap();
        bus.publish(&durable_event(&ws, "note:updated", Some("other")))
            .await
            .unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                loop {
                    if !store
                        .get_agent_messages(&subscriber, None)
                        .await
                        .unwrap()
                        .is_empty()
                    {
                        break;
                    }
                    // timing-guard: poll interval while waiting for batch 2 delivery
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
        )
        .await
        .expect("batch 2 delivered live");

        // `delivered_seq` must stay pinned at `initial_seq` (not advance past batch 1).
        assert_eq!(
            store
                .get_event_subscription(&sub_id)
                .await
                .unwrap()
                .unwrap()
                .delivered_seq,
            initial_seq,
            "live delivery must not advance delivered_seq across a failed stored batch"
        );
    }

    /// Regression for PR #4263 [P1]: a live durable event delivered between
    /// `heal_event_subscriptions_on_startup` and `seed_event_subscription_catch_up_jobs`
    /// must not advance `delivered_seq` past pre-crash events, and once
    /// catch-up completes, subsequent live events advance `delivered_seq` again.
    #[tokio::test]
    async fn live_delivery_between_restore_and_seed_does_not_skip_pre_crash_events() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store, "ws-race", "agent-race").await;

        store
            .upsert_event_subscription(&PersistedEventSubscription {
                id: "sub-race".into(),
                workspace_id: ws.clone(),
                subscriber_agent_id: subscriber.clone(),
                event_types: vec!["note:*".into()],
                exclude_self: true,
                batch_window_ms: 10,
                created_at: now_iso(),
                delivered_seq: 0,
            })
            .await
            .unwrap();
        // Pre-crash durable event stored before restart.
        store
            .insert_events(&[durable_event(&ws, "note:created", Some("other"))])
            .await
            .unwrap();

        let bus = EventBus::new(store.clone());
        let svc = Services::new_isolated(store.clone()).with_event_bus(bus.clone());
        assert_eq!(svc.heal_event_subscriptions_on_startup().await.unwrap(), 1);

        // Live event arrives and delivers BEFORE `seed_event_subscription_catch_up_jobs`.
        bus.publish(&durable_event(&ws, "note:updated", Some("other")))
            .await
            .unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                loop {
                    if !store
                        .get_agent_messages(&subscriber, None)
                        .await
                        .unwrap()
                        .is_empty()
                    {
                        break;
                    }
                    // timing-guard: poll interval while waiting for live batch window
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
        )
        .await
        .expect("live event delivered before seed");

        // Live delivery held back `delivered_seq` while startup catch-up is pending.
        assert_eq!(
            store
                .get_event_subscription("sub-race")
                .await
                .unwrap()
                .unwrap()
                .delivered_seq,
            0
        );

        let head_at_seed = store.max_event_seq().await.unwrap();
        assert_eq!(
            svc.seed_event_subscription_catch_up_jobs().await.unwrap(),
            1
        );
        let runner = svc
            .spawn_job_runner(vec![Arc::new(EventSubscriptionCatchUpJob)], fast_limits())
            .expect("runner starts");
        wait_job_gone(&store, EVENT_SUBSCRIPTION_CATCH_UP_JOB, "sub-race").await;
        runner.abort();

        let msgs = store.get_agent_messages(&subscriber, None).await.unwrap();
        assert!(
            msgs.iter()
                .any(|m| m.id == format!("event-sub-wake:sub-race:{head_at_seed}")),
            "catch-up must deliver pre-crash event even after live delivery between heal and seed"
        );
        assert_eq!(
            store
                .get_event_subscription("sub-race")
                .await
                .unwrap()
                .unwrap()
                .delivered_seq,
            head_at_seed
        );

        // After catch-up finishes, live delivery resumes advancing `delivered_seq`.
        bus.publish(&durable_event(&ws, "note:deleted", Some("other")))
            .await
            .unwrap();
        let after_seq = store.max_event_seq().await.unwrap();
        assert!(after_seq > head_at_seed);
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                loop {
                    if store
                        .get_event_subscription("sub-race")
                        .await
                        .unwrap()
                        .unwrap()
                        .delivered_seq
                        == after_seq
                    {
                        break;
                    }
                    // timing-guard: poll interval while waiting for live batch window
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
        )
        .await
        .expect("live delivery resumes advancing delivered_seq after catch-up");
    }

    /// Regression for PR #4263 [P2]: if a catch-up wake for `(0, seq1]` was
    /// already persisted before a crash and a new event `seq2` lands before
    /// the next startup re-seed, re-seeding preserves `(0, seq1]` (so
    /// `event-sub-wake:<sub>:<seq1>` dedupes without replaying `seq1`) and
    /// chains `(seq1, seq2]` right after it.
    #[tokio::test]
    async fn reseeding_preserves_unfinished_catch_up_identity_and_chains_tail() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store, "ws-reseed", "agent-reseed").await;

        store
            .upsert_event_subscription(&PersistedEventSubscription {
                id: "sub-reseed".into(),
                workspace_id: ws.clone(),
                subscriber_agent_id: subscriber.clone(),
                event_types: vec!["note:*".into()],
                exclude_self: true,
                batch_window_ms: 60_000,
                created_at: now_iso(),
                delivered_seq: 0,
            })
            .await
            .unwrap();
        store
            .insert_events(&[durable_event(&ws, "note:created", Some("other"))])
            .await
            .unwrap();
        let seq1 = store.max_event_seq().await.unwrap();

        let svc1 =
            Services::new_isolated(store.clone()).with_event_bus(EventBus::new(store.clone()));
        assert_eq!(svc1.heal_event_subscriptions_on_startup().await.unwrap(), 1);
        assert_eq!(
            svc1.seed_event_subscription_catch_up_jobs().await.unwrap(),
            1
        );
        // Simulate crash AFTER the catch-up wake for `(0, seq1]` was persisted
        // to the transcript, BEFORE `delivered_seq` advanced or the job finished.
        svc1.deliver_parent_wake_durable(
            &ws,
            subscriber.clone(),
            "[WORKSPACE EVENTS] 1 event(s) matched your subscription: note:created.".into(),
            None,
            format!("event-sub-wake:sub-reseed:{seq1}"),
        )
        .await
        .unwrap();
        drop(svc1);

        // Event 2 arrives before the next owner starts and re-seeds.
        store
            .insert_events(&[durable_event(&ws, "note:updated", Some("other"))])
            .await
            .unwrap();
        let seq2 = store.max_event_seq().await.unwrap();
        assert!(seq2 > seq1);

        let svc2 =
            Services::new_isolated(store.clone()).with_event_bus(EventBus::new(store.clone()));
        assert_eq!(svc2.heal_event_subscriptions_on_startup().await.unwrap(), 1);
        assert_eq!(
            svc2.seed_event_subscription_catch_up_jobs().await.unwrap(),
            1
        );
        let runner = svc2
            .spawn_job_runner(vec![Arc::new(EventSubscriptionCatchUpJob)], fast_limits())
            .expect("runner starts");
        wait_job_gone(&store, EVENT_SUBSCRIPTION_CATCH_UP_JOB, "sub-reseed").await;
        runner.abort();

        let msgs = store.get_agent_messages(&subscriber, None).await.unwrap();
        assert_eq!(
            msgs.len(),
            2,
            "expected original :seq1 wake (deduped) + tail :seq2 wake, got: {msgs:?}"
        );
        assert_eq!(msgs[0].id, format!("event-sub-wake:sub-reseed:{seq1}"));
        assert_eq!(msgs[1].id, format!("event-sub-wake:sub-reseed:{seq2}"));
        let tail_meta = msgs[1].metadata.as_ref().expect("tail metadata");
        assert_eq!(
            tail_meta["eventCount"], 1,
            "tail wake must contain only seq2, not replay seq1"
        );
        assert_eq!(tail_meta["eventTypes"], serde_json::json!(["note:updated"]));
        assert_eq!(
            store
                .get_event_subscription("sub-reseed")
                .await
                .unwrap()
                .unwrap()
                .delivered_seq,
            seq2
        );
    }

    /// Multi-page scan (> `CATCH_UP_PAGE_SIZE = 500`) collects matching events
    /// across pages and stops at `to_seq` without including later events.
    #[tokio::test]
    async fn catch_up_paginates_across_multiple_pages_and_stops_at_to_seq() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store, "ws-page", "agent-page").await;

        store
            .upsert_event_subscription(&PersistedEventSubscription {
                id: "sub-page".into(),
                workspace_id: ws.clone(),
                subscriber_agent_id: subscriber.clone(),
                event_types: vec!["note:*".into()],
                exclude_self: true,
                batch_window_ms: 500,
                created_at: now_iso(),
                delivered_seq: 0,
            })
            .await
            .unwrap();

        // 550 events: 547 non-matching (`task:updated`) + 3 matching (`note:updated`)
        // spread across page 1 and page 2.
        let mut batch: Vec<NewEvent> = (0..550)
            .map(|i| {
                let ty = if i == 10 || i == 510 || i == 549 {
                    "note:updated"
                } else {
                    "task:updated"
                };
                durable_event(&ws, ty, Some("other"))
            })
            .collect();
        store.insert_events(&batch).await.unwrap();
        let to_seq = store.max_event_seq().await.unwrap();

        // Events inserted after `to_seq` must NOT be included in this catch-up.
        batch.clear();
        for _ in 0..3 {
            batch.push(durable_event(&ws, "note:created", Some("other")));
        }
        store.insert_events(&batch).await.unwrap();

        let payload = serde_json::json!({ "fromSeq": 0, "toSeq": to_seq }).to_string();
        store
            .ensure_keyed_job(
                EVENT_SUBSCRIPTION_CATCH_UP_JOB,
                "sub-page",
                Duration::ZERO,
                None,
                Some(&payload),
            )
            .await
            .unwrap();

        let svc = Services::new_isolated(store.clone());
        let runner = svc
            .spawn_job_runner(vec![Arc::new(EventSubscriptionCatchUpJob)], fast_limits())
            .expect("runner starts");
        wait_job_gone(&store, EVENT_SUBSCRIPTION_CATCH_UP_JOB, "sub-page").await;
        runner.abort();

        let msgs = store.get_agent_messages(&subscriber, None).await.unwrap();
        assert_eq!(msgs.len(), 1);
        let meta = msgs[0].metadata.as_ref().unwrap();
        assert_eq!(meta["eventCount"], 3);
        assert_eq!(meta["eventTypes"], serde_json::json!(["note:updated"]));
        assert_eq!(
            store
                .get_event_subscription("sub-page")
                .await
                .unwrap()
                .unwrap()
                .delivered_seq,
            to_seq
        );
    }

    /// When `(from_seq, to_seq]` contains only non-matching events, catch-up
    /// delivers 0 wakes and still advances `delivered_seq` to `to_seq`.
    #[tokio::test]
    async fn catch_up_advances_cursor_when_zero_events_match() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store, "ws-zero", "agent-zero").await;

        store
            .upsert_event_subscription(&PersistedEventSubscription {
                id: "sub-zero".into(),
                workspace_id: ws.clone(),
                subscriber_agent_id: subscriber.clone(),
                event_types: vec!["note:*".into()],
                exclude_self: true,
                batch_window_ms: 500,
                created_at: now_iso(),
                delivered_seq: 0,
            })
            .await
            .unwrap();
        store
            .insert_events(&[durable_event(&ws, "task:updated", Some("other"))])
            .await
            .unwrap();
        let to_seq = store.max_event_seq().await.unwrap();

        let svc =
            Services::new_isolated(store.clone()).with_event_bus(EventBus::new(store.clone()));
        assert_eq!(svc.heal_event_subscriptions_on_startup().await.unwrap(), 1);
        assert_eq!(
            svc.seed_event_subscription_catch_up_jobs().await.unwrap(),
            1
        );
        let runner = svc
            .spawn_job_runner(vec![Arc::new(EventSubscriptionCatchUpJob)], fast_limits())
            .expect("runner starts");
        wait_job_gone(&store, EVENT_SUBSCRIPTION_CATCH_UP_JOB, "sub-zero").await;
        runner.abort();

        assert!(store
            .get_agent_messages(&subscriber, None)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            store
                .get_event_subscription("sub-zero")
                .await
                .unwrap()
                .unwrap()
                .delivered_seq,
            to_seq
        );
    }

    async fn delivered_seq(store: &Store, id: &str) -> intent_store::EventSeq {
        store
            .get_event_subscription(id)
            .await
            .unwrap()
            .unwrap()
            .delivered_seq
    }

    async fn wait_messages(store: &Store, agent: &AgentId, at_least: usize) {
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            async {
                loop {
                    if store.get_agent_messages(agent, None).await.unwrap().len() >= at_least {
                        break;
                    }
                    // timing-guard: poll interval while waiting for a live wake
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
        )
        .await
        .expect("live wake delivered");
    }

    /// N4: a durable event another process committed reaches this process
    /// as a remote envelope with its seq. It wakes the subscriber and
    /// advances `delivered_seq` like a local one.
    #[tokio::test]
    async fn remote_durable_event_wakes_and_advances_delivered_seq() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store, "ws-remote", "agent-remote").await;
        let (bus, fabric) = EventBus::with_remote_seam(store.clone());
        let svc = Services::new_isolated(store.clone()).with_event_bus(bus.clone());
        let (sub_id, _) = svc
            .register_event_subscription(
                &ws,
                Some(subscriber.clone()),
                &["note:*".into()],
                Some(true),
                Some(10),
            )
            .await;
        // Prove the delivery task is subscribed before the injection.
        bus.publish(&durable_event(&ws, "note:created", Some("other")))
            .await
            .unwrap();
        wait_messages(&store, &subscriber, 1).await;

        // The other process's commit: in the shared log, then on the fabric.
        store
            .insert_events(&[durable_event(&ws, "note:updated", Some("other"))])
            .await
            .unwrap();
        let remote_seq = store.max_event_seq().await.unwrap();
        let (remote, seq) = store
            .events_after(remote_seq - 1, 1)
            .await
            .unwrap()
            .pop()
            .expect("remote row");
        assert_eq!(seq, remote_seq);
        fabric.inject_remote(remote, Some(remote_seq), "proc-b");

        wait_messages(&store, &subscriber, 2).await;
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            async {
                while delivered_seq(&store, &sub_id).await != remote_seq {
                    // timing-guard: poll interval while waiting for the cursor write
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
        )
        .await
        .expect("delivered_seq advances to the remote event's seq");
    }

    /// N4: a lag (`Delivery::Lagged`) means the ring dropped envelopes,
    /// durable ones included. Live delivery must not advance
    /// `delivered_seq` past them, so the next start's catch-up replays them.
    #[tokio::test]
    async fn lag_pins_delivered_seq_before_dropped_events() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store, "ws-lag", "agent-lag").await;
        let bus = EventBus::new(store.clone());
        let svc = Services::new_isolated(store.clone()).with_event_bus(bus.clone());
        let (sub_id, _) = svc
            .register_event_subscription(
                &ws,
                Some(subscriber.clone()),
                &["note:*".into()],
                Some(true),
                Some(10),
            )
            .await;
        bus.publish(&durable_event(&ws, "note:created", Some("other")))
            .await
            .unwrap();
        wait_messages(&store, &subscriber, 1).await;
        let before = store.max_event_seq().await.unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            async {
                while delivered_seq(&store, &sub_id).await != before {
                    // timing-guard: poll interval while waiting for the cursor write
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
        )
        .await
        .expect("delivered_seq reaches the first event");

        // A durable event the lag drops: committed, but its envelope is
        // pushed off the ring before the delivery task reads it.
        store
            .insert_events(&[durable_event(&ws, "note:updated", Some("other"))])
            .await
            .unwrap();
        let dropped = store.max_event_seq().await.unwrap();
        for _ in 0..(crate::events::bus::BROADCAST_CAPACITY + 8) {
            let _ = bus.publish_transient(&durable_event(&ws, "terminal:output", None));
        }
        bus.publish(&durable_event(&ws, "note:deleted", Some("other")))
            .await
            .unwrap();
        wait_messages(&store, &subscriber, 2).await;
        // A later wake proves the task has handled the batch before it.
        bus.publish(&durable_event(&ws, "note:archived", Some("other")))
            .await
            .unwrap();
        wait_messages(&store, &subscriber, 3).await;

        let pinned = delivered_seq(&store, &sub_id).await;
        assert!(
            pinned < dropped,
            "delivered_seq {pinned} advanced past the dropped event {dropped}"
        );
    }

    /// `register_event_subscription` and `heal_event_subscriptions_on_startup`
    /// must attach their broadcast receiver to the event bus before returning,
    /// so a transient event published immediately afterward (with no
    /// intervening yield) is never dropped.
    #[tokio::test]
    async fn registration_and_startup_rehydration_attach_to_bus_before_returning() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        let (ws, subscriber) = seed_ws_and_agent(&store, "ws-attach", "agent-attach").await;
        let bus1 = EventBus::new(store.clone());
        let svc1 = Services::new_isolated(store.clone()).with_event_bus(bus1.clone());

        let _ = svc1
            .register_event_subscription(
                &ws,
                Some(subscriber.clone()),
                &["file:changed".into()],
                Some(true),
                Some(10),
            )
            .await;
        assert_eq!(
            bus1.subscriber_count(),
            1,
            "register_event_subscription must attach to the event bus before returning"
        );
        let _ = bus1.publish_transient(&durable_event(&ws, "file:changed", None));
        wait_messages(&store, &subscriber, 1).await;
        drop(svc1);
        drop(bus1);

        let bus2 = EventBus::new(store.clone());
        let svc2 = Services::new_isolated(store.clone()).with_event_bus(bus2.clone());
        assert_eq!(svc2.heal_event_subscriptions_on_startup().await.unwrap(), 1);
        assert_eq!(
            bus2.subscriber_count(),
            1,
            "heal_event_subscriptions_on_startup must attach to the event bus before returning"
        );
        let _ = bus2.publish_transient(&durable_event(&ws, "file:changed", None));
        wait_messages(&store, &subscriber, 2).await;

        let bus3 = EventBus::new(store.clone());
        let svc3 = Services::new_isolated(store.clone()).with_event_bus(bus3.clone());
        svc3.delivery_tasks.close();
        let _ = svc3
            .register_event_subscription(
                &ws,
                Some(subscriber.clone()),
                &["file:changed".into()],
                Some(true),
                Some(10),
            )
            .await;
        assert_eq!(
            bus3.subscriber_count(),
            0,
            "closed delivery_tasks must not attach an orphaned bus receiver"
        );
    }
}
