//! The owner's agent counts, published for the tenant's replicas.
//!
//! A replica's agent manager is not the tenant's (agent turns are in-memory
//! state of the process holding the tenant lease), so its `system.status`
//! cannot count the tenant's agents itself. The owner publishes its
//! `agents`, `maxAgents` and `busyAgents` to the tenant's store row
//! (`Store::publish_agent_counts`, owner-only) when they change, at most
//! once per [`DEBOUNCE`], and every heartbeat ([`HEARTBEAT`] by default)
//! while they do not. Each write stays live for [`STALE_HEARTBEATS`]
//! heartbeats. A replica's listener reads the row
//! (`Store::owner_agent_counts`) and reports 0 when it finds none live: no
//! owner, an owner that stopped publishing, or one that lost the lease.

#[cfg(feature = "postgres")]
use std::sync::{Arc, Weak};
#[cfg(any(unix, feature = "postgres"))]
use std::time::Duration;

#[cfg(feature = "postgres")]
use intent_app::tenant::Admission;
#[cfg(feature = "postgres")]
use intent_core::tenant_fence::SelfFence;
#[cfg(feature = "postgres")]
use intent_core::Error;
#[cfg(any(unix, feature = "postgres"))]
use intent_services::AgentManager;
#[cfg(feature = "postgres")]
use intent_services::Services;
#[cfg(any(unix, feature = "postgres"))]
use intent_store::{AgentCounts, Store};

/// How often an owner republishes unchanged counts.
#[cfg(feature = "postgres")]
pub const HEARTBEAT: Duration = Duration::from_secs(15);

/// How often the owner reads its counts: the most a change waits.
#[cfg(feature = "postgres")]
pub const DEBOUNCE: Duration = Duration::from_secs(1);

/// How many heartbeats a published row stays live.
#[cfg(feature = "postgres")]
pub const STALE_HEARTBEATS: u32 = 3;

/// The counts `system.status` reports for `agents`.
#[cfg(any(unix, feature = "postgres"))]
pub(crate) fn counts_of(agents: &AgentManager) -> AgentCounts {
    AgentCounts {
        agents: agents.registry().local_size() as u64,
        max_agents: agents.registry().cap() as u64,
        busy_agents: agents.list_busy().len() as u64,
    }
}

#[cfg(feature = "postgres")]
/// Start publishing the owner's counts of `agents` every `heartbeat` (and
/// on change), stopped by `runner`'s fence. Nothing starts once
/// `admission` refuses, or on a replica.
pub(crate) fn start(
    services: &Services,
    agents: &Arc<AgentManager>,
    admission: &impl Admission,
    heartbeat: Duration,
    runner: &mut SelfFence,
) {
    if !admission.allowed() || services.refuse_owner_start("agent_counts::start") {
        return;
    }
    runner.adopt_task(intent_core::spawn_daemon(publish(
        services.store().clone(),
        reader(Arc::downgrade(agents)),
        heartbeat,
    )));
}

#[cfg(feature = "postgres")]
/// What one tick of [`publish`] does with the counts it read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Due {
    /// Nothing changed and the heartbeat has not come round.
    Skip,
    /// Write them.
    Write,
}

#[cfg(feature = "postgres")]
/// Whether `now` must be written, given what was last written and when
/// (`None`: nothing yet, or the last write failed).
fn due(
    last: Option<(AgentCounts, tokio::time::Instant)>,
    now: AgentCounts,
    heartbeat: Duration,
) -> Due {
    match last {
        Some((written, at)) if written == now && at.elapsed() < heartbeat => Due::Skip,
        _ => Due::Write,
    }
}

#[cfg(feature = "postgres")]
/// Publish `read()`'s counts until it returns `None` (the agent manager is
/// gone) or the store refuses this process as the owner.
async fn publish(store: Store, read: impl Fn() -> Option<AgentCounts>, heartbeat: Duration) {
    let fresh_for = heartbeat.saturating_mul(STALE_HEARTBEATS);
    let mut tick = tokio::time::interval(DEBOUNCE.min(heartbeat));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last = None;
    let mut failing = false;
    loop {
        tick.tick().await;
        let Some(now) = read() else { return };
        if due(last, now, heartbeat) == Due::Skip {
            continue;
        }
        match store.publish_agent_counts(now, fresh_for).await {
            Ok(_) => {
                last = Some((now, tokio::time::Instant::now()));
                failing = false;
            }
            // This process no longer owns the tenant, or the tenant is
            // closing: its fence stops the rest of its work.
            Err(error @ (Error::NotOwner(_) | Error::TenantClosed(_) | Error::LeaseLost(_))) => {
                tracing::debug!(%error, "stopped publishing the agent counts");
                return;
            }
            Err(error) => {
                // Retried next tick; replicas report 0 once the row expires.
                last = None;
                if !failing {
                    tracing::warn!(%error, "could not publish the agent counts for replicas");
                }
                failing = true;
            }
        }
    }
}

#[cfg(unix)]
/// The owner's live counts for a replica's `system.status`, read within
/// `budget`: `None` (reported as 0) when there are none, or the read fails
/// or overruns.
pub(crate) async fn read_owner_counts(store: &Store, budget: Duration) -> Option<AgentCounts> {
    match tokio::time::timeout(budget, store.owner_agent_counts()).await {
        Ok(Ok(counts)) => counts,
        Ok(Err(error)) => {
            tracing::debug!(%error, "could not read the owner's agent counts");
            None
        }
        Err(_) => None,
    }
}

#[cfg(feature = "postgres")]
/// The counts of `agents` while it lives: weak, so publishing never keeps a
/// stopped tenant's agent manager alive.
fn reader(agents: Weak<AgentManager>) -> impl Fn() -> Option<AgentCounts> {
    move || agents.upgrade().map(|agents| counts_of(&agents))
}

#[cfg(all(test, feature = "postgres"))]
mod tests {
    use super::*;

    const ONE: AgentCounts = AgentCounts {
        agents: 1,
        max_agents: 8,
        busy_agents: 1,
    };

    #[tokio::test(start_paused = true)]
    async fn a_change_is_due_at_once_and_unchanged_counts_once_a_heartbeat() {
        let heartbeat = Duration::from_secs(15);
        assert_eq!(due(None, ONE, heartbeat), Due::Write, "nothing written yet");
        let at = tokio::time::Instant::now();
        assert_eq!(due(Some((ONE, at)), ONE, heartbeat), Due::Skip);
        let idle = AgentCounts {
            busy_agents: 0,
            ..ONE
        };
        assert_eq!(
            due(Some((ONE, at)), idle, heartbeat),
            Due::Write,
            "a change"
        );
        tokio::time::advance(heartbeat.saturating_sub(Duration::from_millis(1))).await;
        assert_eq!(due(Some((ONE, at)), ONE, heartbeat), Due::Skip);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(
            due(Some((ONE, at)), ONE, heartbeat),
            Due::Write,
            "the heartbeat"
        );
    }

    /// The publisher ends once its agent manager is gone; on `SQLite` its
    /// writes are no-ops.
    #[tokio::test]
    async fn the_publisher_ends_with_its_agent_manager() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("db.sqlite")).await.unwrap();
        let agents: Weak<AgentManager> = Weak::new();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            publish(store.clone(), reader(agents), HEARTBEAT),
        )
        .await
        .expect("the publisher ends");
        assert_eq!(store.owner_agent_counts().await.unwrap(), None);
        assert!(!store.publish_agent_counts(ONE, HEARTBEAT).await.unwrap());
    }
}
