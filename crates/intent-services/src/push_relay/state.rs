//! Pure policy for the push publisher: the published workspace facts, the
//! notice decisions (the app's alert suppression rules) and the per-workspace
//! debounce.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use intent_core::{
    AgentId, AgentLite, AgentStatus, Workspace, WorkspaceActivity, WorkspaceAttention, WorkspaceId,
};
use serde::Serialize;
use tokio::time::Instant;

use crate::presence::Desk;

pub(crate) const DEBOUNCE: Duration = Duration::from_secs(1);
pub(crate) const ATTENTION_IDLE_SUPPRESS: Duration = Duration::from_secs(5);
const MAX_TITLE: usize = 300;
const MAX_TEXT: usize = 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum NoticeKind {
    Done,
    NeedsAttention,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Notice {
    pub id: String,
    pub kind: NoticeKind,
    pub agent_id: Option<String>,
    pub agent_name: Option<String>,
    pub at: String,
}

/// `state` in `PUT /v1/daemons/:daemonId/workspaces/:workspaceId`. Never
/// carries note or transcript content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WorkspaceState {
    pub title: String,
    pub status_message: Option<String>,
    pub running: bool,
    pub display_status: Option<String>,
    pub attention: Option<String>,
    pub agent_id: Option<String>,
    pub agent_name: Option<String>,
    pub last_activity: String,
    /// Someone linked to the relay has an Intent window open on a computer.
    /// Phones can stay quiet for this workspace while it is set.
    pub desktop_active: bool,
    pub notice: Option<Notice>,
}

fn truncate(text: &str, max: usize) -> String {
    text.chars().take(max).collect()
}

fn snake<T: Serialize>(value: &T) -> Option<String> {
    serde_json::to_value(value)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
}

/// The app's `AgentSession.isActive`: a live turn or any streaming flag.
pub(crate) fn agent_is_active(agent: &AgentLite) -> bool {
    agent.is_streaming
        || agent.is_processing
        || agent.is_responding
        || agent.status.is_running_turn()
}

/// Whether an agent is eligible to raise iOS notifications: top-level (no
/// delegating parent or creator, not background), not retired or deleted, and
/// not muted.
pub(crate) fn is_top_level_notifiable(agent: &AgentLite) -> bool {
    agent.parent_agent_id.is_none()
        && agent.metadata.created_by_agent_id.is_none()
        && !agent.metadata.is_background
        && agent.retired_at.is_none()
        && agent.status != AgentStatus::Deleted
        && !agent.notifications_muted
}

pub(crate) fn agent_has_pending_question(agent: &AgentLite) -> bool {
    match agent.metadata.pending_questions_message_id.as_deref() {
        Some(pending) if !pending.is_empty() => {
            agent.metadata.dismissed_questions_message_id.as_deref() != Some(pending)
        }
        _ => false,
    }
}

pub(crate) fn agent_is_waiting_externally(agent: &AgentLite) -> bool {
    agent.is_waiting_for_other_agents
        || !agent.waiting_for_agent_ids.is_empty()
        || !agent.waiting_on_hooks.is_empty()
        || !agent.waiting_on_pr_monitors.is_empty()
        || !agent.waiting_on_script_monitors.is_empty()
}

/// Whether a workspace is published at all; anything else publishes
/// `{state: null}`.
pub(crate) fn is_published(ws: &Workspace) -> bool {
    !ws.id.is_chief() && !ws.archived && !ws.is_retired()
}

/// The workspace's published facts. `agents` may be empty when the caller
/// skipped the read (no running agent).
pub(crate) fn build_state(ws: &Workspace, agents: &[AgentLite], now: &str) -> WorkspaceState {
    let title = ws.title.trim();
    let title = if title.is_empty() {
        ws.branch.trim()
    } else {
        title
    };
    let agent = agents
        .iter()
        .filter(|a| agent_is_active(a) && !a.notifications_muted)
        .max_by_key(|a| {
            (
                is_top_level_notifiable(a),
                !a.metadata.is_background,
                a.last_activity.as_deref().unwrap_or(""),
            )
        });
    let only_muted_active = agents.iter().any(agent_is_active) && agent.is_none();
    let last_activity = ws
        .last_activity
        .as_deref()
        .filter(|s| !s.is_empty())
        .or(Some(ws.updated_at.as_str()).filter(|s| !s.is_empty()))
        .unwrap_or(now);
    WorkspaceState {
        title: truncate(
            if title.is_empty() { "Workspace" } else { title },
            MAX_TITLE,
        ),
        status_message: ws
            .status_message
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| truncate(s, MAX_TEXT)),
        running: ws.activity == WorkspaceActivity::AgentRunning && !only_muted_active,
        display_status: ws.display_status.as_ref().and_then(snake),
        attention: match ws.attention {
            WorkspaceAttention::None => None,
            other => snake(&other),
        },
        agent_id: agent.map(|a| a.id.0.clone()),
        agent_name: agent.map(|a| truncate(&a.name, MAX_TITLE)),
        last_activity: last_activity.to_string(),
        desktop_active: false,
        notice: None,
    }
}

/// Whether `idle` should raise a completion alert: the agent must be present
/// in `agents`, top-level, unmuted, not waiting on sub-agents/hooks/monitors,
/// and no other unmuted top-level agent in the workspace is still active.
pub(crate) fn idle_alert_allowed(idle: &AgentId, agents: &[AgentLite]) -> bool {
    let Some(agent) = agents.iter().find(|a| &a.id == idle) else {
        return false;
    };
    if !is_top_level_notifiable(agent) || agent_is_waiting_externally(agent) {
        return false;
    }
    !agents
        .iter()
        .any(|a| &a.id != idle && agent_is_active(a) && is_top_level_notifiable(a))
}

/// An agent that went idle, kept until its workspace flushes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IdleAgent {
    pub id: AgentId,
    pub name: Option<String>,
}

/// A top-level attention trigger observed before the workspace flushes:
/// blocker, discussion, or pending question.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AttentionTrigger {
    Request { id: AgentId, name: Option<String> },
    Question { id: AgentId, message_id: String },
}

/// Queued notification triggers coalesced for one workspace debounce window.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct PendingEvents {
    pub idle: Vec<IdleAgent>,
    pub attention: Vec<AttentionTrigger>,
}

/// Verify an attention trigger against the current workspace agents: only
/// top-level unmuted agents whose blocker, discussion, or question is still
/// pending qualify.
pub(crate) fn attention_trigger_allowed(
    trigger: &AttentionTrigger,
    agents: &[AgentLite],
) -> Option<IdleAgent> {
    let (id, fallback_name) = match trigger {
        AttentionTrigger::Request { id, name } => (id, name.clone()),
        AttentionTrigger::Question { id, .. } => (id, None),
    };
    let agent = agents.iter().find(|a| &a.id == id)?;
    if !is_top_level_notifiable(agent) {
        return None;
    }
    let active = match trigger {
        AttentionTrigger::Request { .. } => matches!(
            agent.metadata.attention_request_kind.as_deref(),
            Some("blocker" | "discussion")
        ),
        AttentionTrigger::Question { message_id, .. } => {
            agent_has_pending_question(agent)
                && agent.metadata.pending_questions_message_id.as_deref()
                    == Some(message_id.as_str())
        }
    };
    active.then(|| IdleAgent {
        id: agent.id.clone(),
        name: fallback_name.or_else(|| Some(agent.name.clone())),
    })
}

/// The notice to attach: an eligible top-level question/blocker/discussion wins
/// over a completion; completions for agents that just raised an attention
/// notice are suppressed.
pub(crate) fn choose_notice(
    events: &PendingEvents,
    agents: &[AgentLite],
    suppressed_idle: &HashSet<AgentId>,
) -> Option<(NoticeKind, IdleAgent)> {
    if let Some(who) = events
        .attention
        .iter()
        .rev()
        .find_map(|trigger| attention_trigger_allowed(trigger, agents))
    {
        return Some((NoticeKind::NeedsAttention, who));
    }
    events
        .idle
        .iter()
        .rev()
        .find(|a| !suppressed_idle.contains(&a.id) && idle_alert_allowed(&a.id, agents))
        .map(|a| {
            let name = a.name.clone().or_else(|| {
                agents
                    .iter()
                    .find(|row| row.id == a.id)
                    .map(|row| row.name.clone())
            });
            (
                NoticeKind::Done,
                IdleAgent {
                    id: a.id.clone(),
                    name,
                },
            )
        })
}

/// Tracks agents that recently emitted an attention/question notice so a
/// paired turn-end `agent:idle` landing in the next debounce window does not
/// emit a duplicate `Done` notice.
#[derive(Debug, Default)]
pub(crate) struct RecentAttention(HashMap<AgentId, Instant>);

impl RecentAttention {
    pub(crate) fn record(&mut self, agent_id: AgentId, now: Instant) {
        self.0.insert(agent_id, now);
    }

    pub(crate) fn active_ids(&mut self, now: Instant) -> HashSet<AgentId> {
        self.0.retain(|_, at| now < *at + ATTENTION_IDLE_SUPPRESS);
        self.0.keys().cloned().collect()
    }
}

/// How long an Intent window still counts as in use after it was last
/// visible, so a quick switch to another app does not wake the phone.
pub(crate) const DESKTOP_GRACE: Duration = Duration::from_secs(120);

/// Whether someone is using Intent on a computer: a window was visible
/// within [`DESKTOP_GRACE`], and the computer did not report itself idle
/// since. Idle already means two minutes without input, so it ends the
/// grace at once.
#[derive(Debug, Default)]
pub(crate) struct DesktopActivity {
    active: bool,
    last_visible: Option<Instant>,
}

impl DesktopActivity {
    /// Record the desk at `now`. Returns `true` when [`Self::active`]
    /// changed.
    pub(crate) fn observe(&mut self, desk: Desk, now: Instant) -> bool {
        match desk {
            Desk::InUse => self.last_visible = Some(now),
            Desk::Idle => self.last_visible = None,
            Desk::Away => {}
        }
        let active = self.last_visible.is_some_and(|at| now < at + DESKTOP_GRACE);
        let changed = active != self.active;
        self.active = active;
        changed
    }

    pub(crate) fn active(&self) -> bool {
        self.active
    }

    /// When the grace window ends, while it is open.
    pub(crate) fn expires_at(&self) -> Option<Instant> {
        self.last_visible
            .filter(|_| self.active)
            .map(|at| at + DESKTOP_GRACE)
    }
}

/// Observed running state of a workspace for [`Settled::running`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WorkspaceRun {
    /// Workspace is idle or only muted agents are active.
    Idle,
    /// Workspace is in intentd's 3 s idle grace window with no unmuted turn in flight.
    Grace { was_running: bool, noticed: bool },
    /// An unmuted turn is actively in flight.
    InFlight,
}

/// Workspaces whose agents finished while intentd's idle grace window still
/// reports `AgentRunning`. Any notice ends `running` at once, so the phone
/// gets the alert and the end of the Live Activity together.
#[derive(Debug, Default)]
pub(crate) struct Settled(HashSet<WorkspaceId>);

impl Settled {
    /// The `running` value to publish. A turn in flight always runs and clears
    /// the mark; during the grace window a notice sets it, and a workspace that
    /// was not already published as running (e.g. a muted-only run) never flips
    /// `false -> true` during the grace window.
    pub(crate) fn running(&mut self, workspace: &WorkspaceId, run: WorkspaceRun) -> bool {
        match run {
            WorkspaceRun::InFlight => {
                self.0.remove(workspace);
                true
            }
            WorkspaceRun::Idle => {
                self.0.remove(workspace);
                false
            }
            WorkspaceRun::Grace {
                was_running,
                noticed,
            } => {
                if noticed || !was_running {
                    self.0.insert(workspace.clone());
                }
                !self.0.contains(workspace)
            }
        }
    }
}

/// Per-workspace coalescing: the first change opens a one-second window;
/// later changes in the window join it, so a busy workspace still publishes
/// once a second.
#[derive(Debug, Default)]
pub(crate) struct Pending {
    entries: HashMap<WorkspaceId, (Instant, PendingEvents)>,
}

impl Pending {
    pub(crate) fn note(
        &mut self,
        workspace: WorkspaceId,
        now: Instant,
        idle: Option<IdleAgent>,
        attention: Option<AttentionTrigger>,
    ) {
        let entry = self
            .entries
            .entry(workspace)
            .or_insert_with(|| (now + DEBOUNCE, PendingEvents::default()));
        if let Some(agent) = idle {
            entry.1.idle.retain(|a| a.id != agent.id);
            entry.1.idle.push(agent);
        }
        if let Some(trigger) = attention {
            entry.1.attention.push(trigger);
        }
    }

    pub(crate) fn next_due(&self) -> Option<Instant> {
        self.entries.values().map(|(due, _)| *due).min()
    }

    pub(crate) fn take_due(&mut self, now: Instant) -> Vec<(WorkspaceId, PendingEvents)> {
        let due: Vec<WorkspaceId> = self
            .entries
            .iter()
            .filter(|(_, (at, _))| *at <= now)
            .map(|(id, _)| id.clone())
            .collect();
        due.into_iter()
            .filter_map(|id| self.entries.remove(&id).map(|(_, events)| (id, events)))
            .collect()
    }

    pub(crate) fn clear(&mut self) {
        self.entries.clear();
    }
}
