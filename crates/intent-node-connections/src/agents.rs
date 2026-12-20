//! Where ingested journal records go: one sink per remote agent attached on
//! head, feeding that agent's runtime.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, oneshot, watch, Mutex as TokioMutex, Notify};

use intent_acp::transport::IncomingNotification;
use intent_core::node_link::{JournalBody, JournalRecord};
use intent_core::{AgentId, WorkspaceId};

use crate::lock;

/// The shared notification stream an agent runtime hands the manager.
pub type Notifications = Arc<TokioMutex<mpsc::UnboundedReceiver<IncomingNotification>>>;

/// How a turn ended on the node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnEnd {
    pub stop_reason: String,
    pub error: Option<String>,
    /// The provider's end-of-turn `usage` and `_meta`, as the node sent them.
    pub usage: Option<serde_json::Value>,
    pub meta: Option<serde_json::Value>,
}

/// How the agent's provider exited on the node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exit {
    pub exit_code: Option<i32>,
    pub error: Option<String>,
}

#[derive(Default)]
struct SinkState {
    /// Turns a prompt is waiting on, by turn id.
    turns: HashMap<String, oneshot::Sender<TurnEnd>>,
    exit: Option<Exit>,
    /// Head stopped the agent: no new turn waits, none still waiting.
    closed: bool,
}

/// One remote agent's inbox.
pub struct AgentSink {
    pub workspace_id: WorkspaceId,
    notes_tx: mpsc::UnboundedSender<IncomingNotification>,
    pub notes: Notifications,
    state: Mutex<SinkState>,
    /// Turn ends received; the runtime's response watermark.
    pub responses: watch::Sender<u64>,
    /// Records received that may come from provider side effects (prompts
    /// sent and notifications received); the runtime's request watermark.
    pub requests: AtomicU64,
    /// Signalled whenever a waiting turn goes away.
    turns_changed: Notify,
    /// Link generation on which this sink's process was launched or claimed
    /// (`0` while a fresh launch has not yet been sent on a link).
    launched_generation: AtomicU64,
}

impl AgentSink {
    fn new(workspace_id: WorkspaceId) -> Self {
        let (notes_tx, notes_rx) = mpsc::unbounded_channel();
        Self {
            workspace_id,
            notes_tx,
            notes: Arc::new(TokioMutex::new(notes_rx)),
            state: Mutex::new(SinkState::default()),
            responses: watch::channel(0).0,
            requests: AtomicU64::new(0),
            turns_changed: Notify::new(),
            launched_generation: AtomicU64::new(0),
        }
    }

    pub(crate) fn mark_launched(&self, generation: u64) {
        if generation != 0 {
            self.launched_generation.store(generation, Ordering::SeqCst);
        }
    }

    pub(crate) fn mark_launched_if_unset(&self, generation: u64) {
        if generation != 0 {
            let _ = self.launched_generation.compare_exchange(
                0,
                generation,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        }
    }

    pub(crate) fn launched_generation(&self) -> u64 {
        self.launched_generation.load(Ordering::SeqCst)
    }

    /// Wait for `turn_id`'s end. The receiver fails when the agent exits.
    /// `None` when it already exited.
    pub fn expect_turn(&self, turn_id: &str) -> Option<oneshot::Receiver<TurnEnd>> {
        let mut state = lock(&self.state);
        if state.exit.is_some() || state.closed {
            return None;
        }
        let (tx, rx) = oneshot::channel();
        state.turns.insert(turn_id.to_owned(), tx);
        Some(rx)
    }

    /// Stop waiting for `turn_id` (its prompt was dropped or gave up).
    pub fn forget_turn(&self, turn_id: &str) {
        lock(&self.state).turns.remove(turn_id);
        self.turns_changed.notify_waiters();
    }

    /// Returns once no prompt waits for a turn of this live agent.
    pub async fn turns_over(&self) {
        loop {
            let changed = self.turns_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = lock(&self.state);
                if state.turns.is_empty() || state.exit.is_some() || state.closed {
                    return;
                }
            }
            changed.await;
        }
    }

    /// Head stopped the agent: fail every waiting prompt and refuse new
    /// turns.
    pub fn close(&self) {
        let mut state = lock(&self.state);
        state.closed = true;
        state.turns.clear();
        drop(state);
        self.turns_changed.notify_waiters();
    }

    /// The machine ended the agent without an exit record reaching head
    /// (it revoked this backend's credential, or restarted without journaling
    /// an exit): it exits with `error`, so waiting prompts fail and it is no
    /// longer live. A recorded exit wins.
    pub(crate) fn end(&self, error: &str) {
        let mut state = lock(&self.state);
        if state.exit.is_none() {
            state.exit = Some(Exit {
                exit_code: None,
                error: Some(error.to_owned()),
            });
        }
        state.turns.clear();
        drop(state);
        self.turns_changed.notify_waiters();
    }

    /// Whether head closed the sink (the agent was stopped from here).
    pub fn is_closed(&self) -> bool {
        lock(&self.state).closed
    }

    pub fn exit(&self) -> Option<Exit> {
        lock(&self.state).exit.clone()
    }

    /// Neither exited on the node nor stopped by head.
    pub(crate) fn is_live(&self) -> bool {
        let state = lock(&self.state);
        state.exit.is_none() && !state.closed
    }

    fn deliver(&self, record: JournalRecord) {
        match record.body {
            // The connector records these on the agent's placement.
            JournalBody::Started { .. }
            | JournalBody::SetupStarted { .. }
            | JournalBody::SetupFinished { .. }
            | JournalBody::Skills { .. }
            | JournalBody::WorkerSession { .. }
            | JournalBody::WorkerEvent { .. }
            | JournalBody::Steering { .. }
            // A home's record; never routed to an agent.
            | JournalBody::HomePushed { .. } => {}
            JournalBody::Notification { notification } => {
                self.requests.fetch_add(1, Ordering::SeqCst);
                // The manager may have dropped the stream; nothing to do then.
                let _ = self.notes_tx.send(IncomingNotification {
                    method: "session/update".into(),
                    params: notification,
                });
            }
            JournalBody::TurnEnded {
                stop_reason,
                error,
                usage,
                meta,
            } => {
                let waiter = record
                    .turn_id
                    .as_deref()
                    .and_then(|turn| lock(&self.state).turns.remove(turn));
                if let Some(waiter) = waiter {
                    let _ = waiter.send(TurnEnd {
                        stop_reason,
                        error,
                        usage,
                        meta,
                    });
                }
                self.responses.send_modify(|count| *count += 1);
                self.turns_changed.notify_waiters();
            }
            JournalBody::Exited {
                exit_code, error, ..
            } => {
                let mut state = lock(&self.state);
                state.exit = Some(Exit { exit_code, error });
                // Dropping the waiters fails every pending prompt.
                state.turns.clear();
                drop(state);
                self.turns_changed.notify_waiters();
            }
        }
    }
}

/// Every attached remote agent.
#[derive(Default)]
pub struct Agents {
    sinks: Mutex<HashMap<AgentId, Arc<AgentSink>>>,
}

impl Agents {
    /// Attach `agent_id`, replacing any earlier sink.
    pub fn attach(&self, agent_id: &AgentId, workspace_id: WorkspaceId) -> Arc<AgentSink> {
        let sink = Arc::new(AgentSink::new(workspace_id));
        lock(&self.sinks).insert(agent_id.clone(), sink.clone());
        sink
    }

    /// The workspace of attached agent `agent_id`.
    pub fn workspace_of(&self, agent_id: &AgentId) -> Option<WorkspaceId> {
        lock(&self.sinks)
            .get(agent_id)
            .map(|sink| sink.workspace_id.clone())
    }

    /// Whether `agent_id` has a sink.
    pub fn is_attached(&self, agent_id: &AgentId) -> bool {
        lock(&self.sinks).contains_key(agent_id)
    }

    /// Attached agents that neither exited nor were stopped: the node slots
    /// head counts as taken.
    pub fn live_count(&self) -> usize {
        lock(&self.sinks)
            .values()
            .filter(|sink| sink.is_live())
            .count()
    }

    /// Live attached agents with a turn in flight (a prompt waiting for its
    /// turn's end).
    pub fn turns_in_flight(&self) -> usize {
        lock(&self.sinks)
            .values()
            .filter(|sink| sink.is_live() && !lock(&sink.state).turns.is_empty())
            .count()
    }

    /// The attached agents that are still live.
    pub fn live_ids(&self) -> Vec<AgentId> {
        lock(&self.sinks)
            .iter()
            .filter(|(_, sink)| sink.is_live())
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Mark `agent_id`'s sink as launched on `generation` if it has not been
    /// stamped yet.
    pub(crate) fn mark_launched_if_unset(&self, agent_id: &AgentId, generation: u64) {
        let sink = lock(&self.sinks).get(agent_id).cloned();
        if let Some(sink) = sink {
            sink.mark_launched_if_unset(generation);
        }
    }

    /// The attached agents that are still live, with their current sinks.
    pub(crate) fn live_sinks(&self) -> Vec<(AgentId, Arc<AgentSink>)> {
        lock(&self.sinks)
            .iter()
            .filter(|(_, sink)| sink.is_live())
            .map(|(id, sink)| (id.clone(), sink.clone()))
            .collect()
    }

    /// End every live agent with `error`; returns the ended agent IDs.
    pub fn end_all(&self, error: &str) -> Vec<AgentId> {
        let sinks = lock(&self.sinks);
        let live: Vec<_> = sinks
            .iter()
            .filter(|(_, sink)| sink.is_live())
            .map(|(id, sink)| (id.clone(), sink))
            .collect();
        let mut ended = Vec::with_capacity(live.len());
        for (id, sink) in live {
            sink.end(error);
            ended.push(id);
        }
        ended
    }

    /// End `agent_id`'s sink: waiting prompts fail and it is no longer live.
    pub fn close(&self, agent_id: &AgentId) {
        let sink = lock(&self.sinks).remove(agent_id);
        if let Some(sink) = sink {
            sink.close();
        }
    }

    /// Returns once no prompt waits for a turn of `agent_id` (at once when
    /// it is not attached).
    pub async fn turns_over(&self, agent_id: &AgentId) {
        let sink = lock(&self.sinks).get(agent_id).cloned();
        if let Some(sink) = sink {
            sink.turns_over().await;
        }
    }

    /// Detach `agent_id` if `sink` is still its sink.
    pub fn detach(&self, agent_id: &AgentId, sink: &Arc<AgentSink>) {
        let mut sinks = lock(&self.sinks);
        if sinks
            .get(agent_id)
            .is_some_and(|current| Arc::ptr_eq(current, sink))
        {
            sinks.remove(agent_id);
        }
    }

    /// Hand an ingested record to its agent. Records of agents not
    /// attached on head (stopped, or from before a head restart) and records
    /// naming a different workspace than the agent's are dropped.
    pub fn deliver(&self, agent_id: &AgentId, record: JournalRecord) {
        let sink = lock(&self.sinks).get(agent_id).cloned();
        let Some(sink) = sink else {
            tracing::debug!(agent = %agent_id, seq = record.seq.0, "remote node: record for an agent not attached here; dropped");
            return;
        };
        if sink.workspace_id != record.workspace_id {
            tracing::warn!(agent = %agent_id, seq = record.seq.0, "remote node: record names another workspace; dropped");
            return;
        }
        sink.deliver(record);
    }
}
