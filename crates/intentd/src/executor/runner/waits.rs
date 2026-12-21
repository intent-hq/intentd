//! What a runner waits on now, for `system.status.runnerWaits` (monorepo
//! `docs/protocol/methods/nodes.md`, "Diagnose a stuck runner"): launches
//! whose agent has not started yet, and the home and checkout-cache locks
//! with the operation holding each. Waiting tasks have no stack to read,
//! and the intent1 hang (2026-12-20) took hours of log reading to
//! attribute.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use intent_core::{AgentId, WorkspaceId};

use super::homes::millis;
use super::{lock, Runner};

/// Where a launch is on its way to a started agent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LaunchStage {
    /// The removal of the agent's previous checkout.
    CheckoutRemoval,
    /// Idle local agents being taken back for the shared limits.
    Reclaim,
    /// Another operation holding the agent's home (a reopen after a
    /// restart waits for it).
    HomeLock,
    /// The home's setup script.
    HomeSetup,
    /// The agent's own checkout: fetches, the caches' lock, its setup.
    Checkout,
    /// The provider process and its ACP session.
    Provider,
}

impl LaunchStage {
    fn name(self) -> &'static str {
        match self {
            Self::CheckoutRemoval => "checkoutRemoval",
            Self::Reclaim => "reclaim",
            Self::HomeLock => "homeLock",
            Self::HomeSetup => "homeSetup",
            Self::Checkout => "checkout",
            Self::Provider => "provider",
        }
    }
}

/// An agent's launch, from its arrival until its provider session is ready.
pub(super) struct LaunchProgress {
    since: Instant,
    stage: Mutex<(LaunchStage, Instant)>,
}

impl LaunchProgress {
    pub(super) fn new(since: Instant, stage: LaunchStage) -> Self {
        Self {
            since,
            stage: Mutex::new((stage, Instant::now())),
        }
    }

    pub(super) fn enter(&self, stage: LaunchStage) {
        let mut current = lock(&self.stage);
        if current.0 != stage {
            *current = (stage, Instant::now());
        }
    }
}

struct Pending {
    agent_id: AgentId,
    workspace_id: WorkspaceId,
    stage: LaunchStage,
    since: Instant,
    stage_since: Instant,
}

/// Launches waiting before their agent exists.
#[derive(Default)]
pub(super) struct PendingLaunches {
    next: std::sync::atomic::AtomicU64,
    waiting: Arc<Mutex<HashMap<u64, Pending>>>,
}

/// A listed pending launch, unlisted when dropped.
pub(super) struct PendingEntry {
    id: u64,
    since: Instant,
    waiting: Arc<Mutex<HashMap<u64, Pending>>>,
}

impl PendingEntry {
    /// When the launch arrived.
    pub(super) fn since(&self) -> Instant {
        self.since
    }
}

impl Drop for PendingEntry {
    fn drop(&mut self) {
        lock(&self.waiting).remove(&self.id);
    }
}

impl PendingLaunches {
    pub(super) fn enter(
        &self,
        agent_id: &AgentId,
        workspace_id: &WorkspaceId,
        stage: LaunchStage,
        since: Instant,
    ) -> PendingEntry {
        let id = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        lock(&self.waiting).insert(
            id,
            Pending {
                agent_id: agent_id.clone(),
                workspace_id: workspace_id.clone(),
                stage,
                since,
                stage_since: Instant::now(),
            },
        );
        PendingEntry {
            id,
            since,
            waiting: self.waiting.clone(),
        }
    }
}

impl Runner {
    /// What this runner, running agents for `backend`, waits on now.
    pub(in crate::executor) fn waits(&self, backend: &str) -> intent_transport::RunnerWaits {
        let now = Instant::now();
        let launch = |agent_id: &AgentId,
                      workspace_id: &WorkspaceId,
                      home_id: Option<String>,
                      stage: LaunchStage,
                      (since, stage_since): (Instant, Instant)| {
            intent_transport::LaunchWait {
                agent_id: agent_id.to_string(),
                workspace_id: workspace_id.to_string(),
                stage: stage.name().to_owned(),
                home_id,
                waited_ms: millis(now.saturating_duration_since(since)),
                stage_ms: millis(now.saturating_duration_since(stage_since)),
            }
        };
        let mut launches: Vec<_> = lock(&self.inner.pending_launches.waiting)
            .values()
            .map(|pending| {
                launch(
                    &pending.agent_id,
                    &pending.workspace_id,
                    None,
                    pending.stage,
                    (pending.since, pending.stage_since),
                )
            })
            .collect();
        let starting: Vec<_> = lock(&self.inner.state)
            .agents
            .values()
            .filter(|agent| agent.ready.borrow().is_none())
            .cloned()
            .collect();
        launches.extend(starting.iter().map(|agent| {
            let (stage, stage_since) = *lock(&agent.launch.stage);
            launch(
                &agent.id,
                &agent.workspace_id,
                agent.home.as_ref().map(|home| home.home_id.to_string()),
                stage,
                (agent.launch.since, stage_since),
            )
        }));
        launches.sort_by_key(|launch| std::cmp::Reverse(launch.waited_ms));
        let mut home_locks = self.inner.home_opens.snapshot("home");
        home_locks.extend(self.inner.home_stops.snapshot("stop"));
        let cache_lock = self.inner.checkouts.lock_status().and_then(|status| {
            (status.holder.is_some() || !status.waiters.is_empty()).then(|| {
                intent_transport::LockWait {
                    holder: status
                        .holder
                        .map(|(op, held)| intent_transport::LockHolder {
                            op: op.to_owned(),
                            held_ms: millis(held),
                        }),
                    waiters: status
                        .waiters
                        .into_iter()
                        .map(|(op, waited)| intent_transport::LockWaiter {
                            op: op.to_owned(),
                            waited_ms: millis(waited),
                        })
                        .collect(),
                }
            })
        });
        intent_transport::RunnerWaits {
            backend: backend.to_owned(),
            launches,
            home_locks,
            cache_lock,
        }
    }
}
