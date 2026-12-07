//! Idle auto-compaction (PROTOCOL §5.5 "Auto-compaction",
//! intent-hq/intent#10787).
//!
//! With `agents.autoCompactEnabled` on, a scheduler compacts a large idle
//! agent shortly before its prompt cache expires, so the next message does
//! not re-send the whole context uncached. The compaction is the same bare
//! `/compact` turn as `agent.compact` (no `thenMessage`, `trigger: "auto"`),
//! so it is not a completion either.
//!
//! [`auto_compact_due`] is the whole rule over plain facts and an injected
//! `now`; [`Services::sweep_auto_compact_at`] gathers the facts for every
//! agent with a recorded context usage and compacts the due ones. The loop
//! ([`Services::spawn_auto_compact_loop`]) sweeps every
//! [`SWEEP_INTERVAL`], with the first sweep one interval after startup
//! hydration, so an agent that was already in its window when the daemon
//! restarted is considered.
//!
//! "At most once per idle period" is read from the transcript, so it
//! survives a restart: a compaction writes only a transcript-only notice
//! row, and any new user or agent turn writes ordinary rows after it. An
//! agent whose newest non-notice row is older than a compaction notice has
//! already been compacted in this idle period.

use std::sync::Arc;
use std::time::Duration;

use intent_core::{AgentId, Result};
use time::OffsetDateTime;

use super::compaction::{CompactionTrigger, NOTICE_TYPE};
use crate::Services;

/// Auto-compaction runs only within this long before `cacheExpiresAt`.
pub(crate) const WINDOW: Duration = Duration::from_secs(5 * 60);

/// Sweep period. The window is five minutes, so a 30 s sweep lands in it
/// several times.
pub(crate) const SWEEP_INTERVAL: Duration = Duration::from_secs(30);

/// Overrides [`SWEEP_INTERVAL`] in milliseconds (test seam).
pub(crate) const SWEEP_INTERVAL_ENV: &str = "INTENTD_AUTO_COMPACT_TICK_MS";

/// Path of a file holding whole seconds the scheduler adds to the wall
/// clock (test seam: end-to-end tests move the scheduler's "now" into an
/// agent's window without waiting an hour). A missing or unreadable file
/// adds nothing.
pub(crate) const CLOCK_OFFSET_FILE_ENV: &str = "INTENTD_AUTO_COMPACT_CLOCK_OFFSET_FILE";

/// How many newest transcript rows the once-per-idle-period check reads
/// past trailing system rows before treating the period as fresh.
const TAIL_ROWS: i64 = 20;

/// The scheduler's clock.
pub(crate) type AutoCompactClock = Arc<dyn Fn() -> OffsetDateTime + Send + Sync>;

/// The wall clock, shifted by [`CLOCK_OFFSET_FILE_ENV`] when it is set.
#[must_use]
pub(crate) fn default_clock() -> AutoCompactClock {
    let offset_file = std::env::var_os(CLOCK_OFFSET_FILE_ENV);
    Arc::new(move || {
        let offset = offset_file
            .as_ref()
            .and_then(|path| std::fs::read_to_string(path).ok())
            .and_then(|text| text.trim().parse::<i64>().ok())
            .unwrap_or(0);
        OffsetDateTime::now_utc() + time::Duration::seconds(offset)
    })
}

fn sweep_interval() -> Duration {
    std::env::var(SWEEP_INTERVAL_ENV)
        .ok()
        .and_then(|ms| ms.parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .map_or(SWEEP_INTERVAL, Duration::from_millis)
}

/// Everything the rule looks at for one agent.
#[derive(Debug, Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent facts the rule checks one by one, not a state machine"
)]
pub(crate) struct AutoCompactFacts {
    /// `agents.autoCompactThresholdTokens` when auto-compaction is on.
    pub threshold: Option<u64>,
    pub provider: String,
    pub model: Option<String>,
    /// `contextUsage.used`.
    pub used: u64,
    /// `contextUsage.updatedAt`, from which the cache expiry follows.
    pub usage_updated_at: OffsetDateTime,
    pub compactable: bool,
    pub retired: bool,
    /// No turn in flight or compaction running, an empty queue, and no
    /// pending permission or question.
    pub idle: bool,
    /// A compaction already ran since the agent's last turn.
    pub compacted_this_idle_period: bool,
}

/// Why an agent is not compacted now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotDue {
    Off,
    /// The provider's cache lifetime is under 30 minutes.
    ShortCache,
    BelowThreshold,
    NotCompactable,
    Retired,
    Busy,
    BeforeWindow,
    /// The cache already expired: compacting now saves nothing.
    Expired,
    AlreadyCompacted,
}

/// The auto-compaction rule: `Ok` when the agent should be compacted at
/// `now`. The window is `[cacheExpiresAt − 5 min, cacheExpiresAt]`.
pub(crate) fn auto_compact_due(
    facts: &AutoCompactFacts,
    now: OffsetDateTime,
) -> std::result::Result<(), NotDue> {
    let Some(threshold) = facts.threshold else {
        return Err(NotDue::Off);
    };
    if !intent_providers::auto_compact_eligible(&facts.provider, facts.model.as_deref()) {
        return Err(NotDue::ShortCache);
    }
    if facts.used < threshold {
        return Err(NotDue::BelowThreshold);
    }
    if !facts.compactable {
        return Err(NotDue::NotCompactable);
    }
    if facts.retired {
        return Err(NotDue::Retired);
    }
    if !facts.idle {
        return Err(NotDue::Busy);
    }
    let Some(lifetime) = intent_providers::cache_lifetime(&facts.provider, facts.model.as_deref())
    else {
        return Err(NotDue::ShortCache);
    };
    let expires = facts.usage_updated_at + lifetime;
    if now > expires {
        return Err(NotDue::Expired);
    }
    if now < expires - WINDOW {
        return Err(NotDue::BeforeWindow);
    }
    if facts.compacted_this_idle_period {
        return Err(NotDue::AlreadyCompacted);
    }
    Ok(())
}

impl Services {
    /// Spawn the auto-compaction loop with the [`default_clock`]. Returns
    /// the task handle so the composition root can hold and abort it.
    #[must_use]
    pub fn spawn_auto_compact_loop(&self) -> tokio::task::JoinHandle<()> {
        let services = self.clone();
        let clock = default_clock();
        let interval = sweep_interval();
        intent_core::spawn_daemon(async move {
            loop {
                tokio::select! {
                    biased;
                    () = services.settings_tasks.closed() => break,
                    () = tokio::time::sleep(interval) => {}
                }
                let started = services.sweep_auto_compact_at(clock()).await;
                if started > 0 {
                    tracing::info!(started, "auto-compaction: sweep started compactions");
                }
            }
        })
    }

    /// One sweep at `now`: compact every agent the rule finds due. Returns
    /// how many compactions started. Reads the settings live.
    pub async fn sweep_auto_compact_at(&self, now: OffsetDateTime) -> usize {
        let Some(threshold) = crate::settings::auto_compact_threshold(&self.effective_settings())
        else {
            return 0;
        };
        let Some(manager) = self.agent_manager() else {
            return 0;
        };
        let candidates: Vec<(AgentId, intent_core::ContextUsage)> = self
            .context_usages
            .lock()
            .map(|states| {
                states
                    .iter()
                    .filter(|(_, state)| state.compactable)
                    .filter_map(|(id, state)| {
                        state
                            .usage
                            .as_ref()
                            .filter(|usage| usage.used >= threshold)
                            .map(|usage| (id.clone(), usage.clone()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let mut started = 0;
        for (agent_id, usage) in candidates {
            match self
                .auto_compact_agent(&manager, &agent_id, &usage, threshold, now)
                .await
            {
                Ok(true) => started += 1,
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!(agent = %agent_id, error = %e, "auto-compaction failed to start");
                }
            }
        }
        started
    }

    async fn auto_compact_agent(
        &self,
        manager: &Arc<super::AgentManager>,
        agent_id: &AgentId,
        usage: &intent_core::ContextUsage,
        threshold: u64,
        now: OffsetDateTime,
    ) -> Result<bool> {
        let Some(usage_updated_at) = intent_core::parse_iso(&usage.updated_at) else {
            return Ok(false);
        };
        let Ok(session) = self.store.get_agent_session_summary(agent_id).await else {
            return Ok(false);
        };
        let mut facts = AutoCompactFacts {
            threshold: Some(threshold),
            provider: session.provider.clone().unwrap_or_default(),
            model: session.model.clone(),
            used: usage.used,
            usage_updated_at,
            compactable: self.compactable_for(agent_id),
            retired: session.retired_at.is_some(),
            idle: self.idle_for_auto_compact(manager, agent_id),
            compacted_this_idle_period: false,
        };
        if auto_compact_due(&facts, now).is_err() {
            return Ok(false);
        }
        // The store-backed checks run only for an otherwise due agent.
        if self.try_pending_question_count(agent_id).await? > 0 {
            return Ok(false);
        }
        facts.compacted_this_idle_period = self.compacted_since_last_turn(agent_id).await?;
        if auto_compact_due(&facts, now).is_err() {
            return Ok(false);
        }
        if self
            .parked_for_auto_compact(&session.workspace_id, agent_id)
            .await
        {
            return Ok(false);
        }
        tracing::info!(agent = %agent_id, used = usage.used, "auto-compacting an idle agent before its cache expires");
        match manager
            .compact(
                agent_id.clone(),
                session.workspace_id.clone(),
                None,
                CompactionTrigger::Auto,
            )
            .await
        {
            Ok(_) => Ok(true),
            // Lost a race with a turn that started meanwhile, or the
            // adapter stopped advertising the command: not an error.
            Err(intent_core::Error::AgentCompact { .. }) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Whether auto-compaction must leave this agent alone because its
    /// workspace is parked: archived, retired or deleted, or the workspace
    /// or the agent is waiting out a pending delete. A compaction turn must
    /// never un-archive or revive a workspace. Fails closed: a lookup error
    /// skips this sweep, and the next one retries.
    pub(crate) async fn parked_for_auto_compact(
        &self,
        workspace_id: &intent_core::WorkspaceId,
        agent_id: &AgentId,
    ) -> bool {
        use crate::delete_grace::PendingDeleteSubject;
        if !matches!(
            self.pending_agent_deletes
                .deadline(&PendingDeleteSubject::Agent {
                    workspace_id: workspace_id.clone(),
                    agent_id: agent_id.clone(),
                }),
            Ok(None)
        ) {
            return true;
        }
        if workspace_id.is_chief() {
            return false;
        }
        if !matches!(
            self.pending_workspace_deletes
                .deadline(&PendingDeleteSubject::Workspace(workspace_id.clone())),
            Ok(None)
        ) {
            return true;
        }
        match self.store.get_workspace(workspace_id).await {
            Ok(ws) => {
                ws.archived
                    || matches!(
                        ws.status,
                        intent_core::WorkspaceStatus::Archived
                            | intent_core::WorkspaceStatus::Retired
                            | intent_core::WorkspaceStatus::Deleted
                    )
            }
            Err(_) => true,
        }
    }

    /// No turn in flight or compaction running, nothing queued or
    /// draining, and no permission prompt waiting.
    fn idle_for_auto_compact(&self, manager: &super::AgentManager, agent_id: &AgentId) -> bool {
        if manager.is_busy(agent_id) || self.compaction_running(agent_id) {
            return false;
        }
        let queued = self
            .agent_queues
            .lock()
            .is_ok_and(|queues| queues.get(agent_id).is_some_and(|q| !q.is_empty()));
        let draining = self
            .draining_queue_entries
            .lock()
            .is_ok_and(|entries| entries.get(agent_id).is_some_and(|q| !q.is_empty()));
        if queued || draining {
            return false;
        }
        !manager
            .pending_permissions()
            .iter()
            .any(|p| p.session_id == agent_id.0)
    }

    /// Whether a compaction ran since the agent's last turn: walking back
    /// from the newest row, a `context_compaction` notice comes before any
    /// non-system row.
    async fn compacted_since_last_turn(&self, agent_id: &AgentId) -> Result<bool> {
        let count = self.store.count_agent_messages(agent_id).await?;
        let start = (count - TAIL_ROWS).max(0);
        let rows = self
            .store
            .get_agent_messages_page_as_stored(agent_id, start, TAIL_ROWS)
            .await?;
        for row in rows.iter().rev() {
            if row.role != "system" {
                return Ok(false);
            }
            let notice = row
                .metadata
                .as_ref()
                .and_then(|m| m.get("type"))
                .and_then(serde_json::Value::as_str)
                == Some(NOTICE_TYPE);
            if notice {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LONG: &str = "claude-code";

    fn at(minutes: i64) -> OffsetDateTime {
        OffsetDateTime::UNIX_EPOCH + time::Duration::minutes(minutes)
    }

    /// Due at minute 57 of a 60-minute cache whose report came at minute 0.
    fn due() -> AutoCompactFacts {
        AutoCompactFacts {
            threshold: Some(200_000),
            provider: LONG.to_string(),
            model: Some("claude-opus-5-5".to_string()),
            used: 250_000,
            usage_updated_at: at(0),
            compactable: true,
            retired: false,
            idle: true,
            compacted_this_idle_period: false,
        }
    }

    #[test]
    fn all_conditions_true_is_due() {
        assert_eq!(auto_compact_due(&due(), at(57)), Ok(()));
    }

    #[test]
    fn each_false_condition_prevents_the_compaction() {
        type Case = (NotDue, fn(&mut AutoCompactFacts));
        let cases: Vec<Case> = vec![
            (NotDue::Off, |f| f.threshold = None),
            (NotDue::BelowThreshold, |f| f.used = 199_999),
            (NotDue::NotCompactable, |f| f.compactable = false),
            (NotDue::Retired, |f| f.retired = true),
            (NotDue::Busy, |f| f.idle = false),
            (NotDue::AlreadyCompacted, |f| {
                f.compacted_this_idle_period = true;
            }),
        ];
        for (want, change) in cases {
            let mut facts = due();
            change(&mut facts);
            assert_eq!(auto_compact_due(&facts, at(57)), Err(want));
        }
    }

    #[test]
    fn the_threshold_is_inclusive() {
        let mut facts = due();
        facts.used = 200_000;
        assert_eq!(auto_compact_due(&facts, at(57)), Ok(()));
    }

    #[test]
    fn the_window_is_the_five_minutes_before_expiry_inclusive() {
        let facts = due();
        let second = time::Duration::seconds(1);
        assert_eq!(
            auto_compact_due(&facts, at(55) - second),
            Err(NotDue::BeforeWindow)
        );
        assert_eq!(auto_compact_due(&facts, at(55)), Ok(()));
        assert_eq!(auto_compact_due(&facts, at(60)), Ok(()));
        assert_eq!(
            auto_compact_due(&facts, at(60) + second),
            Err(NotDue::Expired)
        );
        assert_eq!(auto_compact_due(&facts, at(5)), Err(NotDue::BeforeWindow));
    }

    #[test]
    fn a_provider_with_a_cache_under_thirty_minutes_is_never_compacted() {
        for provider in ["codex", "pi", "antigravity", "mock", "unknown"] {
            let mut facts = due();
            facts.provider = provider.to_string();
            facts.model = None;
            // Not in any window either: 5-minute caches expire at minute 5.
            for minute in [0, 1, 4, 5, 57] {
                assert_eq!(
                    auto_compact_due(&facts, at(minute)),
                    Err(NotDue::ShortCache),
                    "{provider} at {minute}"
                );
            }
        }
    }

    #[test]
    fn once_per_idle_period() {
        // Compacted at minute 56; no turn since: the next sweeps skip it
        // even though the usage report (and so the window) did not move.
        let mut facts = due();
        assert_eq!(auto_compact_due(&facts, at(56)), Ok(()));
        facts.compacted_this_idle_period = true;
        for minute in [57, 58, 60] {
            assert_eq!(
                auto_compact_due(&facts, at(minute)),
                Err(NotDue::AlreadyCompacted)
            );
        }
        // A new turn reported usage at minute 70 and opened a new period.
        facts.compacted_this_idle_period = false;
        facts.usage_updated_at = at(70);
        assert_eq!(auto_compact_due(&facts, at(127)), Ok(()));
    }

    /// The once-per-idle-period fact comes from the transcript, so it
    /// survives a restart: a compaction notice newer than the last turn's
    /// rows (other system rows ignored) means "already compacted"; a new
    /// turn's rows after it open a new period.
    #[tokio::test]
    async fn compacted_since_last_turn_reads_the_transcript_tail() {
        use crate::test_support::fixtures::{session, workspace, TempDb};
        use serde_json::json;
        let tmp = TempDb::new();
        let store = intent_store::Store::open(&tmp.path)
            .await
            .expect("open store");
        let ws = intent_core::WorkspaceId::new();
        store.insert_workspace(&workspace(&ws)).await.expect("ws");
        let agent = AgentId::new();
        store
            .insert_agent_session(&session(&agent, &ws))
            .await
            .expect("session");
        let svc = Services::new_isolated(store.clone());
        let append = |role: &'static str, metadata: Option<serde_json::Value>| {
            let store = store.clone();
            let agent = agent.clone();
            async move {
                store
                    .append_agent_message_with_metadata(
                        &agent,
                        role,
                        &json!([{ "type": "text", "text": role }]),
                        metadata.as_ref(),
                        &intent_core::now_iso(),
                    )
                    .await
                    .expect("append");
            }
        };
        assert!(
            !svc.compacted_since_last_turn(&agent).await.unwrap(),
            "empty"
        );
        append("user", None).await;
        append("assistant", None).await;
        assert!(!svc.compacted_since_last_turn(&agent).await.unwrap());
        append(
            "system",
            Some(json!({ "type": NOTICE_TYPE, "trigger": "auto", "status": "completed" })),
        )
        .await;
        assert!(svc.compacted_since_last_turn(&agent).await.unwrap());
        // A later unrelated system notice does not reopen the period.
        append("system", Some(json!({ "type": "model_changed" }))).await;
        assert!(svc.compacted_since_last_turn(&agent).await.unwrap());
        // A new turn does.
        append("user", None).await;
        assert!(!svc.compacted_since_last_turn(&agent).await.unwrap());
    }

    /// `(case name, the rows in order, already compacted?)`.
    type Case = (
        &'static str,
        Vec<(&'static str, Option<serde_json::Value>)>,
        bool,
    );

    /// Any compaction counts toward once per idle period whatever its
    /// outcome: a failed or cancelled compaction notice newer than the last
    /// turn's rows means "already compacted", so auto-compaction does not
    /// retry in that idle period. A notice older than the last user or
    /// assistant row belongs to an earlier period and does not count.
    #[tokio::test]
    async fn every_compaction_outcome_counts_and_an_older_one_does_not() {
        use crate::test_support::fixtures::{session, workspace, TempDb};
        use serde_json::json;
        let tmp = TempDb::new();
        let store = intent_store::Store::open(&tmp.path)
            .await
            .expect("open store");
        let ws = intent_core::WorkspaceId::new();
        store.insert_workspace(&workspace(&ws)).await.expect("ws");
        let svc = Services::new_isolated(store.clone());
        let notice =
            |status: &str| json!({ "type": NOTICE_TYPE, "trigger": "auto", "status": status });
        // Each case: the rows in order, and whether the agent counts as
        // already compacted in its current idle period.
        let cases: [Case; 6] = [
            (
                "failed after the turn",
                vec![
                    ("user", None),
                    ("assistant", None),
                    ("system", Some(notice("failed"))),
                ],
                true,
            ),
            (
                "cancelled after the turn",
                vec![
                    ("user", None),
                    ("assistant", None),
                    ("system", Some(notice("cancelled"))),
                ],
                true,
            ),
            (
                "completed before the last user row",
                vec![("system", Some(notice("completed"))), ("user", None)],
                false,
            ),
            (
                "failed before the last assistant row",
                vec![
                    ("user", None),
                    ("system", Some(notice("failed"))),
                    ("assistant", None),
                ],
                false,
            ),
            (
                "cancelled before the last turn",
                vec![
                    ("user", None),
                    ("assistant", None),
                    ("system", Some(notice("cancelled"))),
                    ("user", None),
                    ("assistant", None),
                ],
                false,
            ),
            (
                "failed, then an unrelated system row",
                vec![
                    ("user", None),
                    ("system", Some(notice("failed"))),
                    ("system", Some(json!({ "type": "model_changed" }))),
                ],
                true,
            ),
        ];
        for (name, rows, expected) in cases {
            let agent = AgentId::new();
            store
                .insert_agent_session(&session(&agent, &ws))
                .await
                .expect("session");
            for (role, metadata) in rows {
                store
                    .append_agent_message_with_metadata(
                        &agent,
                        role,
                        &json!([{ "type": "text", "text": role }]),
                        metadata.as_ref(),
                        &intent_core::now_iso(),
                    )
                    .await
                    .expect("append");
            }
            assert_eq!(
                svc.compacted_since_last_turn(&agent).await.unwrap(),
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn the_long_cache_mock_model_is_eligible() {
        let mut facts = due();
        facts.provider = "mock".to_string();
        facts.model = Some(intent_providers::MOCK_LONG_CACHE_MODEL.to_string());
        assert_eq!(auto_compact_due(&facts, at(57)), Ok(()));
    }
}
