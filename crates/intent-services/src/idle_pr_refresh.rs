//! The `agent:idle` PR nudge ([`Services::spawn_idle_pr_refresh_loop`]):
//! when an agent finishes, its workspace's `pr.refresh` job row
//! ([`crate::pr_refresh_job`]) is made due now, so the job runner refreshes
//! the branch PR and the git roots soon, unless a run finished within the
//! idle gate or one is in flight; its stale PR monitors are nudged too. The
//! loop itself makes no forge call for the refresh.
use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::events::AGENT_IDLE;
use intent_core::{now_iso, WorkspaceId};

use crate::events::SubscriptionFilter;
use crate::{pr_ops, pr_refresh_job, Services};

/// The idle gate's floor: an idle nudge never re-checks a workspace or PR
/// monitor that any automatic path checked less than 60 s ago.
pub(crate) const IDLE_REFRESH_MIN_AGE_SECS: u64 = 60;
/// Idle events arriving together are delivered as one batch, so a team of
/// agents finishing at once becomes one nudge per workspace.
const IDLE_REFRESH_BATCH_WINDOW: Duration = Duration::from_millis(250);

impl Services {
    /// The idle gate: max(60 s, the configured active interval). It
    /// deliberately ignores the idle tier, because the workspace was just
    /// active.
    pub(crate) fn idle_pr_refresh_gate_secs(&self) -> u64 {
        self.pr_monitor_poll_interval()
            .as_secs()
            .max(IDLE_REFRESH_MIN_AGE_SECS)
    }

    /// Spawn the `agent:idle` PR refresh worker. Each batch of idle events is
    /// reduced to its distinct workspaces; a workspace whose refresh is still
    /// running is not started twice. Each refresh is a draining store task, so
    /// shutdown waits for it to finish. No-op-safe without an event bus.
    ///
    /// # Panics
    /// Panics if the in-flight workspace set's mutex is poisoned.
    pub fn spawn_idle_pr_refresh_loop(&self) -> tokio::task::JoinHandle<()> {
        let Some(bus) = self.event_bus.clone() else {
            tracing::info!("idle PR refresh loop disabled: no event bus");
            return intent_core::spawn_daemon(async {});
        };
        let services = self.clone();
        intent_core::spawn_daemon(async move {
            let filter = SubscriptionFilter {
                event_types: vec![AGENT_IDLE.to_string()],
                batch_window: Some(IDLE_REFRESH_BATCH_WINDOW),
                ..Default::default()
            };
            let mut sub = bus.subscribe(filter);
            // Stamped after subscribing: the replay window starts here.
            let mut lag = crate::event_lag::EventLagState::new(now_iso());
            let running: Arc<Mutex<HashSet<WorkspaceId>>> = Arc::default();
            loop {
                let delivery = tokio::select! {
                    biased;
                    () = services.settings_tasks.closed() => break,
                    delivery = sub.recv_delivery() => delivery,
                };
                let Some(delivery) = delivery else {
                    break;
                };
                // A lagged ring replays the dropped `agent:idle` events from
                // the event log, so a busy bus does not drop a nudge.
                let flow = services
                    .deliver_with_lag_replay(
                        delivery,
                        &mut lag,
                        &[AGENT_IDLE],
                        "idle PR refresh loop",
                        |event| {
                            let services = services.clone();
                            let running = running.clone();
                            async move {
                                if services.settings_tasks.is_closed() {
                                    return ControlFlow::Break(());
                                }
                                if event.event_type != AGENT_IDLE
                                    || !running.lock().unwrap().insert(event.workspace_id.clone())
                                {
                                    return ControlFlow::Continue(());
                                }
                                // Owned by the store writers, so daemon
                                // shutdown drains an in-flight nudge (and its
                                // monitor tail) instead of leaving it detached.
                                let job = {
                                    let services = services.clone();
                                    let running = running.clone();
                                    let workspace_id = event.workspace_id.clone();
                                    async move {
                                        services.refresh_prs_on_agent_idle(&workspace_id).await;
                                        running.lock().unwrap().remove(&workspace_id);
                                    }
                                };
                                if services.store_tasks.spawn_draining(job).is_none() {
                                    running.lock().unwrap().remove(&event.workspace_id);
                                    return ControlFlow::Break(());
                                }
                                ControlFlow::Continue(())
                            }
                        },
                    )
                    .await;
                if flow.is_break() {
                    break;
                }
            }
        })
    }

    /// The nudge after an agent in `workspace_id` went idle: its `pr.refresh`
    /// row is made due now unless a run finished within the idle gate or
    /// one is in flight ([`Services::nudge_pr_refresh_job`]); the job run
    /// refreshes the branch PR and each registered git root through the
    /// shared forge budget and pause. Then the workspace's stale PR monitors
    /// are polled at the same gate. Skips archived, deleted, remote,
    /// missing, or plain-folder workspaces, and the monitors when source
    /// control is unconfigured. Errors are logged, never returned.
    pub(crate) async fn refresh_prs_on_agent_idle(&self, workspace_id: &WorkspaceId) {
        let Ok(ws) = self.store.get_workspace(workspace_id).await else {
            return;
        };
        if !pr_refresh_job::served(&ws) {
            return;
        }
        let gate = self.idle_pr_refresh_gate_secs();
        self.nudge_pr_refresh_job(&ws.id, Duration::from_secs(gate))
            .await;
        if pr_ops::resolve_source_control(
            self.source_control.clone(),
            self.github_api_base_uri.as_deref(),
            &self.secret_source(),
        )
        .await
        .is_err()
        {
            return;
        }
        self.nudge_workspace_pr_monitors(&ws.id, gate).await;
    }
}
