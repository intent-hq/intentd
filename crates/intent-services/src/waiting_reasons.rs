//! The one answer to "is this idle agent really done, or still waiting?"
//! (intentd#3942).
//!
//! Every caller that decides whether an idle agent has settled asks
//! [`Services::agent_waiting_reasons`] with its own [`WaitPolicy`]. The
//! policy's [`WaitPolicy::counts`] is an exhaustive match, so a new
//! [`WaitingKind`] does not compile until every caller has decided whether
//! it counts — the callers can no longer drift apart (the event-subscription
//! wait was missing from two of them before).

use intent_core::{AgentId, AgentSession, WorkspaceApi as _};
use serde_json::Value;

use crate::Services;

macro_rules! waiting_kinds {
    ($($(#[$doc:meta])* $kind:ident,)+) => {
        /// One kind of live wait that keeps an idle agent from being settled.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub(crate) enum WaitingKind {
            $($(#[$doc])* $kind,)+
        }

        impl WaitingKind {
            /// Every kind, in declaration order.
            pub(crate) const ALL: &'static [WaitingKind] = &[$(WaitingKind::$kind,)+];
        }
    };
}

waiting_kinds! {
    /// A queued message is ready to send: the agent is about to run.
    ReadyToSend,
    /// The agent's worker is running a turn.
    Busy,
    /// A finished script monitor still owns an undelivered wake.
    PendingScriptWake,
    /// Active background hooks (TTL-bounded).
    Hooks,
    /// Active script monitors (TTL-bounded).
    ScriptMonitors,
    /// Active PR monitors (no TTL).
    PrMonitors,
    /// Live `event.subscribe` subscriptions (no TTL).
    EventSubscriptions,
    /// Live outgoing completion watches on other, unsettled agents.
    OutgoingWatches,
    /// An unresolved blocker or discussion request.
    AttentionRequest,
    /// Structured questions waiting for the user.
    PendingQuestions,
    /// A secret request waiting for the user.
    PendingSecret,
    /// An interrupted turn the resume sweep re-runs.
    Interrupted,
}

/// How a [`WaitingKind`] ends, which decides how callers react to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitingClass {
    /// The agent is about to run (or is running) again.
    Redrive,
    /// An external wait with a TTL; it wakes the agent itself.
    BoundedExternal,
    /// An external wait with no TTL; watchers get an advisory.
    UnboundedExternal,
    /// The agent waits on other agents to settle.
    OtherAgents,
    /// The agent waits on the user.
    User,
    /// An interrupted turn is resumed.
    Resume,
}

impl WaitingKind {
    pub(crate) const fn class(self) -> WaitingClass {
        match self {
            Self::ReadyToSend | Self::Busy | Self::PendingScriptWake => WaitingClass::Redrive,
            Self::Hooks | Self::ScriptMonitors => WaitingClass::BoundedExternal,
            Self::PrMonitors | Self::EventSubscriptions => WaitingClass::UnboundedExternal,
            Self::OutgoingWatches => WaitingClass::OtherAgents,
            Self::AttentionRequest | Self::PendingQuestions | Self::PendingSecret => {
                WaitingClass::User
            }
            Self::Interrupted => WaitingClass::Resume,
        }
    }

    /// Hooks, script monitors, PR monitors and event subscriptions: waits
    /// that wake the agent from outside.
    pub(crate) const fn is_external(self) -> bool {
        matches!(
            self.class(),
            WaitingClass::BoundedExternal | WaitingClass::UnboundedExternal
        )
    }
}

macro_rules! wait_policies {
    ($($(#[$doc:meta])* $policy:ident,)+) => {
        /// The caller asking, which decides the kinds it counts.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum WaitPolicy {
            $($(#[$doc])* $policy,)+
        }

        impl WaitPolicy {
            /// Every caller policy, in declaration order.
            #[cfg(test)]
            pub(crate) const ALL: &'static [WaitPolicy] = &[$(WaitPolicy::$policy,)+];
        }
    };
}

wait_policies! {
    /// Live watch delivery of an `agent:idle`
    /// (`deliver_completion_to_watches_inner`).
    CompletionDelivery,
    /// The worker's group record before it publishes `agent:idle`
    /// (`record_group_completion_pre_publish`).
    GroupRecord,
    /// The reconcile of a newly registered watch
    /// (`reconcile_watch_child_for_watches`, registration call site).
    WatchRegistration,
    /// The reconcile of a watch restored at boot
    /// (`reconcile_watch_child_for_watches`, rehydration call site).
    WatchRehydration,
    /// The deferred-completion redelivery
    /// (`redeliver_completion_after_queue_mutation`).
    CompletionRedelivery,
    /// The explicit-registration idle-target guard
    /// (`check_idle_target_watchable`).
    IdleTargetWatch,
    /// The PR-monitor parent takeover (`agent_has_non_monitor_waiting_reason`).
    PrMonitorTakeover,
    /// The turn-end check for background jobs nothing will wake the agent
    /// about (`unwatched_background_jobs`).
    BackgroundJobReminder,
}

/// Where a policy reads the agent's active hooks from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HookSource {
    /// The runtime's hook entries (a store failure reads as none).
    Runtime,
    /// The `waitingOnHooks` stamp on the idle event about to publish.
    IdleStamp,
    /// The store's active-hook count (a store failure counts as waiting).
    StoreCount,
}

impl WaitPolicy {
    /// Whether this caller treats `kind` as "still waiting". No wildcard:
    /// adding a [`WaitingKind`] forces a decision here for every caller.
    pub(crate) const fn counts(self, kind: WaitingKind) -> bool {
        use WaitingKind as K;
        match self {
            Self::CompletionDelivery => match kind {
                K::ReadyToSend
                | K::Busy
                | K::PendingScriptWake
                | K::Hooks
                | K::ScriptMonitors
                | K::PrMonitors
                | K::EventSubscriptions
                | K::OutgoingWatches => true,
                K::AttentionRequest | K::PendingQuestions | K::PendingSecret | K::Interrupted => {
                    false
                }
            },
            // The worker holds its own busy slot while it records, and a
            // queued message still records for groups (it reopens a fresh
            // turn, not this settlement).
            Self::GroupRecord => match kind {
                K::PendingScriptWake
                | K::Hooks
                | K::ScriptMonitors
                | K::PrMonitors
                | K::EventSubscriptions
                | K::OutgoingWatches => true,
                K::ReadyToSend
                | K::Busy
                | K::AttentionRequest
                | K::PendingQuestions
                | K::PendingSecret
                | K::Interrupted => false,
            },
            Self::WatchRegistration => match kind {
                K::Hooks
                | K::ScriptMonitors
                | K::PrMonitors
                | K::EventSubscriptions
                | K::OutgoingWatches
                | K::Interrupted => true,
                K::ReadyToSend
                | K::Busy
                | K::PendingScriptWake
                | K::AttentionRequest
                | K::PendingQuestions
                | K::PendingSecret => false,
            },
            // At boot a reported child's report is its settlement: a missed
            // wake must deliver even while external waits remain.
            Self::WatchRehydration => match kind {
                K::OutgoingWatches | K::Interrupted => true,
                K::ReadyToSend
                | K::Busy
                | K::PendingScriptWake
                | K::Hooks
                | K::ScriptMonitors
                | K::PrMonitors
                | K::EventSubscriptions
                | K::AttentionRequest
                | K::PendingQuestions
                | K::PendingSecret => false,
            },
            // The redelivered idle runs `CompletionDelivery`, which applies
            // the agent-waiting deferral itself.
            Self::CompletionRedelivery => match kind {
                K::ReadyToSend
                | K::Busy
                | K::PendingScriptWake
                | K::Hooks
                | K::ScriptMonitors
                | K::PrMonitors
                | K::EventSubscriptions => true,
                K::OutgoingWatches
                | K::AttentionRequest
                | K::PendingQuestions
                | K::PendingSecret
                | K::Interrupted => false,
            },
            Self::IdleTargetWatch => match kind {
                K::ReadyToSend
                | K::Busy
                | K::PendingScriptWake
                | K::Hooks
                | K::ScriptMonitors
                | K::PrMonitors
                | K::EventSubscriptions
                | K::OutgoingWatches
                | K::AttentionRequest
                | K::PendingQuestions
                | K::PendingSecret
                | K::Interrupted => true,
            },
            // The takeover asks whether the child holds anything BESIDES the
            // PR monitor being taken over.
            Self::PrMonitorTakeover => match kind {
                K::PrMonitors => false,
                K::ReadyToSend
                | K::Busy
                | K::PendingScriptWake
                | K::Hooks
                | K::ScriptMonitors
                | K::EventSubscriptions
                | K::OutgoingWatches
                | K::AttentionRequest
                | K::PendingQuestions
                | K::PendingSecret
                | K::Interrupted => true,
            },
            // The agent's own worker is still busy ending this turn; any
            // other wait already wakes it, or parks it on the user.
            Self::BackgroundJobReminder => match kind {
                K::Busy => false,
                K::ReadyToSend
                | K::PendingScriptWake
                | K::Hooks
                | K::ScriptMonitors
                | K::PrMonitors
                | K::EventSubscriptions
                | K::OutgoingWatches
                | K::AttentionRequest
                | K::PendingQuestions
                | K::PendingSecret
                | K::Interrupted => true,
            },
        }
    }

    /// Whether a completion report settles `kind` for this caller
    /// (monorepo#1945): an explicit report outranks a still-armed external
    /// wait, which stays armed as a courtesy watch.
    pub(crate) const fn report_settles(self, kind: WaitingKind) -> bool {
        match self {
            Self::CompletionDelivery | Self::GroupRecord => kind.is_external(),
            Self::WatchRegistration
            | Self::WatchRehydration
            | Self::CompletionRedelivery
            | Self::IdleTargetWatch
            | Self::PrMonitorTakeover
            | Self::BackgroundJobReminder => false,
        }
    }

    const fn hook_source(self) -> HookSource {
        match self {
            Self::CompletionDelivery
            | Self::WatchRegistration
            | Self::WatchRehydration
            | Self::CompletionRedelivery => HookSource::Runtime,
            Self::GroupRecord => HookSource::IdleStamp,
            Self::IdleTargetWatch | Self::PrMonitorTakeover | Self::BackgroundJobReminder => {
                HookSource::StoreCount
            }
        }
    }

    fn probes(self, kind: WaitingKind, completion_reported: bool) -> bool {
        self.counts(kind) && !(completion_reported && self.report_settles(kind))
    }
}

/// The agent a [`Services::agent_waiting_reasons`] call probes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WaitingProbe<'a> {
    agent_id: &'a AgentId,
    session: Option<&'a AgentSession>,
    completion_reported: bool,
    idle_event_data: Option<&'a Value>,
}

impl<'a> WaitingProbe<'a> {
    /// Probe by id. Policies that count the user kinds need
    /// [`WaitingProbe::session`] instead.
    pub(crate) const fn agent(agent_id: &'a AgentId) -> Self {
        Self {
            agent_id,
            session: None,
            completion_reported: false,
            idle_event_data: None,
        }
    }

    pub(crate) const fn session(session: &'a AgentSession) -> Self {
        Self {
            agent_id: &session.id,
            session: Some(session),
            completion_reported: false,
            idle_event_data: None,
        }
    }

    /// The agent's idle carries a non-empty completion report.
    pub(crate) const fn completion_reported(mut self, reported: bool) -> Self {
        self.completion_reported = reported;
        self
    }

    /// The data of the `agent:idle` about to publish (its `waitingOnHooks`
    /// stamp is the group record's hook source).
    pub(crate) const fn idle_event_data(mut self, data: &'a Value) -> Self {
        self.idle_event_data = Some(data);
        self
    }
}

/// The live waits of one agent under one [`WaitPolicy`]. A probe that
/// fails counts its kind as waiting (an uncertain agent is not settled) and
/// is logged.
#[derive(Debug, Default)]
pub(crate) struct WaitingReasons {
    kinds: Vec<WaitingKind>,
    /// The runtime's `waitingOnHooks` entries (runtime hook source only).
    pub(crate) hooks: Vec<Value>,
    /// The `waitingOnEventSubscriptions` entries.
    pub(crate) event_subscriptions: Vec<Value>,
}

impl WaitingReasons {
    pub(crate) fn has(&self, kind: WaitingKind) -> bool {
        self.kinds.contains(&kind)
    }

    pub(crate) fn any(&self, class: WaitingClass) -> bool {
        self.kinds.iter().any(|k| k.class() == class)
    }

    pub(crate) fn any_external(&self) -> bool {
        self.kinds.iter().any(|k| k.is_external())
    }

    pub(crate) fn is_waiting(&self) -> bool {
        !self.kinds.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn kinds(&self) -> &[WaitingKind] {
        &self.kinds
    }

    fn push(&mut self, kind: WaitingKind, present: bool) {
        if present {
            self.kinds.push(kind);
        }
    }

    fn push_result<E: std::fmt::Display>(
        &mut self,
        kind: WaitingKind,
        agent_id: &AgentId,
        result: std::result::Result<bool, E>,
    ) {
        match result {
            Ok(present) => self.push(kind, present),
            Err(e) => {
                tracing::warn!(
                    agent = %agent_id.0,
                    error = %e,
                    ?kind,
                    "waiting-reason probe failed; counting the agent as still waiting"
                );
                self.kinds.push(kind);
            }
        }
    }
}

impl Services {
    /// The live reasons `probe`'s agent is still waiting, limited to the
    /// kinds `policy` counts (and, when the probe says the idle carries a
    /// completion report, minus the kinds the report settles). Only those
    /// kinds are probed.
    pub(crate) async fn agent_waiting_reasons(
        &self,
        probe: WaitingProbe<'_>,
        policy: WaitPolicy,
    ) -> WaitingReasons {
        let agent_id = probe.agent_id;
        let mut reasons = WaitingReasons::default();
        for &kind in WaitingKind::ALL {
            if !policy.probes(kind, probe.completion_reported) {
                continue;
            }
            match kind {
                WaitingKind::ReadyToSend => reasons.push(kind, self.has_ready_to_send(agent_id)),
                WaitingKind::Busy => reasons.push(kind, self.agent_is_busy(agent_id.clone())),
                WaitingKind::PendingScriptWake => {
                    let pending = self.store.script_monitor_pending_for_agent(agent_id).await;
                    reasons.push_result(kind, agent_id, pending);
                }
                WaitingKind::Hooks => match policy.hook_source() {
                    HookSource::Runtime => {
                        reasons.hooks = self
                            .ports
                            .runtime()
                            .active_hooks_for_agent(self, agent_id)
                            .await;
                        let present = !reasons.hooks.is_empty();
                        reasons.push(kind, present);
                    }
                    HookSource::IdleStamp => {
                        let stamped = probe
                            .idle_event_data
                            .and_then(|d| d.get("waitingOnHooks"))
                            .and_then(Value::as_array)
                            .is_some_and(|hooks| !hooks.is_empty());
                        reasons.push(kind, stamped);
                    }
                    HookSource::StoreCount => {
                        let count = self.store.count_active_hooks_by_agent(agent_id).await;
                        reasons.push_result(kind, agent_id, count.map(|n| n > 0));
                    }
                },
                WaitingKind::ScriptMonitors => {
                    let monitors = self
                        .ports
                        .runtime()
                        .active_script_monitors_for_agent(self, agent_id)
                        .await;
                    reasons.push(kind, !monitors.is_empty());
                }
                WaitingKind::PrMonitors => {
                    let monitors = self.active_pr_monitors_for_agent(agent_id).await;
                    reasons.push(kind, !monitors.is_empty());
                }
                WaitingKind::EventSubscriptions => {
                    reasons.event_subscriptions = self.event_subscription_wait_entries(agent_id);
                    let present = !reasons.event_subscriptions.is_empty();
                    reasons.push(kind, present);
                }
                WaitingKind::OutgoingWatches => {
                    reasons.push(kind, self.agent_is_waiting_on_agents(agent_id));
                }
                WaitingKind::AttentionRequest => {
                    reasons.push(
                        kind,
                        probe
                            .session
                            .is_some_and(|s| s.attention_request_kind.is_some()),
                    );
                }
                WaitingKind::PendingQuestions => {
                    let count = self.try_pending_question_count(agent_id).await;
                    reasons.push_result(kind, agent_id, count.map(|n| n > 0));
                }
                WaitingKind::PendingSecret => {
                    reasons.push(
                        kind,
                        probe.session.is_some_and(|s| {
                            self.secret_vault.has_pending(&s.workspace_id, agent_id)
                        }),
                    );
                }
                WaitingKind::Interrupted => {
                    let row = self.store.get_interrupted_agent(agent_id).await;
                    reasons.push_result(kind, agent_id, row.map(|r| r.is_some()));
                }
            }
            debug_assert!(
                probe.session.is_some()
                    || !matches!(
                        kind,
                        WaitingKind::AttentionRequest | WaitingKind::PendingSecret
                    ),
                "{policy:?} counts {kind:?}, which needs WaitingProbe::session"
            );
        }
        reasons
    }
}

#[cfg(test)]
mod tests {
    use super::{WaitPolicy, WaitingKind};

    /// The decision every caller makes for every kind, in
    /// [`WaitPolicy::ALL`] order: `CompletionDelivery`, `GroupRecord`,
    /// `WatchRegistration`, `WatchRehydration`, `CompletionRedelivery`,
    /// `IdleTargetWatch`, `PrMonitorTakeover`, `BackgroundJobReminder`.
    const DECISIONS: &[(WaitingKind, [bool; 8])] = &[
        (
            WaitingKind::ReadyToSend,
            [true, false, false, false, true, true, true, true],
        ),
        (
            WaitingKind::Busy,
            [true, false, false, false, true, true, true, false],
        ),
        (
            WaitingKind::PendingScriptWake,
            [true, true, false, false, true, true, true, true],
        ),
        (
            WaitingKind::Hooks,
            [true, true, true, false, true, true, true, true],
        ),
        (
            WaitingKind::ScriptMonitors,
            [true, true, true, false, true, true, true, true],
        ),
        (
            WaitingKind::PrMonitors,
            [true, true, true, false, true, true, false, true],
        ),
        (
            WaitingKind::EventSubscriptions,
            [true, true, true, false, true, true, true, true],
        ),
        (
            WaitingKind::OutgoingWatches,
            [true, true, true, true, false, true, true, true],
        ),
        (
            WaitingKind::AttentionRequest,
            [false, false, false, false, false, true, true, true],
        ),
        (
            WaitingKind::PendingQuestions,
            [false, false, false, false, false, true, true, true],
        ),
        (
            WaitingKind::PendingSecret,
            [false, false, false, false, false, true, true, true],
        ),
        (
            WaitingKind::Interrupted,
            [false, false, true, true, false, true, true, true],
        ),
    ];

    /// Adding a waiting kind or a caller fails here until the new row or
    /// column records, for every caller, whether it counts the kind — so no
    /// caller silently ignores a new wait (intentd#3942).
    #[test]
    fn every_caller_decides_every_waiting_kind() {
        assert_eq!(
            WaitPolicy::ALL.len(),
            DECISIONS[0].1.len(),
            "a caller policy was added: add its column to DECISIONS"
        );
        let table: Vec<WaitingKind> = DECISIONS.iter().map(|(k, _)| *k).collect();
        assert_eq!(
            table,
            WaitingKind::ALL,
            "a waiting kind was added: add its row to DECISIONS and decide it for every caller"
        );
        for (kind, decisions) in DECISIONS {
            for (policy, expected) in WaitPolicy::ALL.iter().zip(decisions) {
                assert_eq!(
                    policy.counts(*kind),
                    *expected,
                    "{policy:?} changed its decision for {kind:?}"
                );
            }
        }
    }

    /// The external waits are the ones that drifted: each live settlement
    /// path counts every one of them. The only exemptions are a takeover's
    /// own PR monitor and boot rehydration, where a report is settlement.
    #[test]
    fn settlement_paths_count_every_external_wait() {
        for &kind in WaitingKind::ALL.iter().filter(|k| k.is_external()) {
            for &policy in WaitPolicy::ALL {
                let exempt = matches!(policy, WaitPolicy::WatchRehydration)
                    || (policy == WaitPolicy::PrMonitorTakeover && kind == WaitingKind::PrMonitors);
                assert!(
                    exempt || policy.counts(kind),
                    "{policy:?} ignores the external wait {kind:?}"
                );
            }
        }
    }
}
