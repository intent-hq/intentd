//! The `agent:idle` PR nudge ([`Services::refresh_prs_on_agent_idle`]):
//! called directly from [`Services::agent_completion_triggers`] when an agent
//! goes idle (no event-bus loop), making its workspace's `pr.refresh` job row
//! ([`crate::pr_refresh_job`]) due now so the job runner refreshes the branch
//! PR and the git roots soon — unless a run finished within the idle gate or
//! one is in flight — and nudging its stale `pr.monitor` job rows at the same
//! gate. Makes no forge call.
use std::time::Duration;

use intent_core::WorkspaceId;

use crate::{pr_refresh_job, Services};

/// The idle gate's floor: an idle nudge never re-checks a workspace or PR
/// monitor that any automatic path checked less than 60 s ago.
pub(crate) const IDLE_REFRESH_MIN_AGE_SECS: u64 = 60;

impl Services {
    /// The idle gate: max(60 s, the configured active interval). It
    /// deliberately ignores the idle tier, because the workspace was just
    /// active.
    pub(crate) fn idle_pr_refresh_gate_secs(&self) -> u64 {
        self.pr_monitor_poll_interval()
            .as_secs()
            .max(IDLE_REFRESH_MIN_AGE_SECS)
    }

    /// The nudge after an agent in `workspace_id` went idle: its `pr.refresh`
    /// row is made due now unless a run finished within the idle gate or
    /// one is in flight ([`Services::nudge_pr_refresh_job`]); the job run
    /// refreshes the branch PR and each registered git root through the
    /// shared forge budget and pause. Then the workspace's stale PR monitors
    /// are nudged at the same gate. Skips archived, deleted, remote,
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
        self.nudge_workspace_pr_monitors(&ws.id, gate).await;
    }
}
