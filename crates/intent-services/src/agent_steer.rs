//! Per-agent steer support (PROTOCOL §5.5 "Steering a running turn").
//!
//! The registry records how each live provider session takes a steer, set at
//! the provider handshake and cleared when the provider process stops (the
//! [`SteerLease`] in the agent handle). It also holds the pending
//! concurrent-prompt handoffs of Antigravity steers: each steer sends a second
//! `session/prompt`, which resolves the running one at once, so the turn loop
//! awaits the handoffs in order and ends the turn only when the last resolves.
//!
//! A `_session/steering` steer can make Claude move the running command to
//! the background and end the prompt early; the rest of the work arrives
//! after the task ends. The steer hold records which background tasks the
//! steer caused (tasks that appeared between the steer and the end of the
//! steered prompt), so only those keep the following implicit turn open.
//!
//! A steer also splits the running turn's assistant output: the open prompt
//! turn takes split requests, persists the output so far as its own row, and
//! continues the turn in a new assistant row. The steered user row is
//! persisted between them, so every read shows it where it was sent.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_acp::error::AcpResult;
use intent_acp::session::{ActivityTracker, PromptOutcome};
use intent_acp::steering::SteerMethod;
use intent_core::{AgentId, WorkspaceId};
use serde_json::json;
use tokio::sync::{mpsc, oneshot};

/// The result of one concurrent `session/prompt` steer.
pub(crate) type HandoffResult = AcpResult<PromptOutcome>;

/// `messageMetadata.delivery` stamped on a steered user row.
pub(crate) const STEER_DELIVERY: &str = "steer";

/// A request to split the running turn's assistant row at a steer. The turn
/// answers whether it split, once the output so far is persisted.
pub(crate) type SplitRequest = oneshot::Sender<bool>;

/// How long a steer waits for the running turn to persist its output so far.
/// The turn loop serves the request between `session/update`s, so this is a
/// safety bound, never the normal wait.
const SPLIT_WAIT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy)]
struct Route {
    method: SteerMethod,
    generation: u64,
}

/// An armed concurrent-prompt steer handoff: carries the oneshot sender for
/// the prompt's outcome along with the open turn's revocable cancel fence and
/// shared activity tracker for `intent_acp::session::prompt_fenced`.
pub(crate) struct ArmedHandoff {
    pub(crate) sender: oneshot::Sender<HandoffResult>,
    pub(crate) cancel_fence: Arc<AtomicBool>,
    pub(crate) activity: ActivityTracker,
}

struct PromptTurnState {
    token: u64,
    turn_id: Option<String>,
    /// Flipped before `session/cancel` on interrupt/stop (and on turn close),
    /// so any armed concurrent-prompt steer not yet written to stdin is
    /// withheld instead of starting work after cancellation.
    cancel_fence: Arc<AtomicBool>,
    /// Shared activity tracker updated on every `session/update` of the open
    /// prompt turn so streaming concurrent-prompt steers do not idle-timeout.
    activity: ActivityTracker,
    handoffs: VecDeque<oneshot::Receiver<HandoffResult>>,
}

/// Steer routes and pending handoffs, keyed by agent.
#[derive(Default)]
pub(crate) struct AgentSteer {
    routes: Mutex<HashMap<AgentId, Route>>,
    /// The open `session/prompt` turn of each agent, including its cancel
    /// fence, activity tracker, and queued concurrent-prompt handoffs.
    prompt_turns: Mutex<HashMap<AgentId, PromptTurnState>>,
    /// Background tasks a steer moved to the background, per agent.
    holds: Mutex<HashMap<AgentId, SteerHold>>,
    /// The split-request channel of each open prompt turn: (token, sender).
    splits: Mutex<HashMap<AgentId, (u64, mpsc::UnboundedSender<SplitRequest>)>>,
    next_generation: AtomicU64,
    /// Serializes `steerable` publications, so the last one sent always
    /// carries the route state at its send time.
    publish: tokio::sync::Mutex<()>,
}

/// The background tasks attributed to a steer.
#[derive(Debug)]
struct SteerHold {
    /// Tasks already running when the steer was injected (never held).
    baseline: HashSet<String>,
    /// Tasks that appeared after the steer, fixed once the steered prompt
    /// turn has ended; `None` until then.
    caused: Option<HashSet<String>>,
}

impl AgentSteer {
    /// Record the steer method of a fresh provider handshake. Returns the
    /// generation the caller's lease clears, and whether `steerable` changed.
    pub(crate) fn set(&self, agent_id: &AgentId, method: Option<SteerMethod>) -> (u64, bool) {
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed) + 1;
        let mut routes = self.routes.lock().unwrap();
        let was = routes.contains_key(agent_id);
        match method {
            Some(method) => {
                routes.insert(agent_id.clone(), Route { method, generation });
            }
            None => {
                routes.remove(agent_id);
            }
        }
        (generation, was != method.is_some())
    }

    /// Forget the route of `generation` (the provider process stopped).
    /// Returns whether `steerable` changed. A newer handshake's route stays.
    pub(crate) fn clear(&self, agent_id: &AgentId, generation: u64) -> bool {
        let mut routes = self.routes.lock().unwrap();
        if routes
            .get(agent_id)
            .is_some_and(|r| r.generation == generation)
        {
            routes.remove(agent_id);
            drop(routes);
            if let Some(state) = self.prompt_turns.lock().unwrap().get_mut(agent_id) {
                state.cancel_fence.store(true, Ordering::SeqCst);
                state.handoffs.clear();
            }
            self.holds.lock().unwrap().remove(agent_id);
            return true;
        }
        false
    }

    /// The generation of the agent's current route, if any.
    pub(crate) fn generation(&self, agent_id: &AgentId) -> Option<u64> {
        self.routes
            .lock()
            .unwrap()
            .get(agent_id)
            .map(|r| r.generation)
    }

    /// How the agent's live provider session takes a steer.
    pub(crate) fn method(&self, agent_id: &AgentId) -> Option<SteerMethod> {
        self.routes.lock().unwrap().get(agent_id).map(|r| r.method)
    }

    /// The wire `steerable` value.
    pub(crate) fn steerable(&self, agent_id: &AgentId) -> bool {
        self.method(agent_id).is_some()
    }

    /// Register a concurrent-prompt handoff BEFORE its `session/prompt` is
    /// written, so the running prompt's early `end_turn` always finds it, and
    /// return the open turn's revocable cancel fence and shared activity
    /// tracker. Returns `None` when no prompt turn is open or its cancel fence
    /// has already been revoked.
    pub(crate) fn arm_handoff(&self, agent_id: &AgentId) -> Option<ArmedHandoff> {
        let mut turns = self.prompt_turns.lock().unwrap();
        let state = turns.get_mut(agent_id)?;
        if state.cancel_fence.load(Ordering::SeqCst) {
            return None;
        }
        let (sender, rx) = oneshot::channel();
        state.handoffs.push_back(rx);
        Some(ArmedHandoff {
            sender,
            cancel_fence: Arc::clone(&state.cancel_fence),
            activity: state.activity.clone(),
        })
    }

    /// Flip the open prompt turn's cancel fence so any armed concurrent-prompt
    /// steer that has not yet been written to stdin is withheld, and no new
    /// handoff can arm on the cancelling turn. Call before sending
    /// `session/cancel` or aborting the turn worker.
    pub(crate) fn revoke_cancel_fence(&self, agent_id: &AgentId) {
        if let Some(state) = self.prompt_turns.lock().unwrap().get(agent_id) {
            state.cancel_fence.store(true, Ordering::SeqCst);
        }
    }

    /// Record an injected `_session/steering` steer; `running` are the task
    /// ids running at that moment. An earlier unresolved hold is kept.
    pub(crate) fn mark_steered(&self, agent_id: &AgentId, running: Vec<String>) {
        self.holds
            .lock()
            .unwrap()
            .entry(agent_id.clone())
            .or_insert_with(|| SteerHold {
                baseline: running.into_iter().collect(),
                caused: None,
            });
    }

    /// Whether a background task a steer caused is still running, so an
    /// implicit turn must not settle. `running` are the running task ids now.
    /// The hold is dropped once none of its tasks runs.
    pub(crate) fn holds_turn(&self, agent_id: &AgentId, running: Vec<String>) -> bool {
        let prompt_open = self.prompt_turns.lock().unwrap().contains_key(agent_id);
        let mut holds = self.holds.lock().unwrap();
        let Some(hold) = holds.get_mut(agent_id) else {
            return false;
        };
        let running: HashSet<String> = running.into_iter().collect();
        if hold.caused.is_none() {
            if prompt_open {
                // The steered prompt still runs: it owns the turn.
                return false;
            }
            hold.caused = Some(running.difference(&hold.baseline).cloned().collect());
        }
        let live = hold
            .caused
            .as_ref()
            .is_some_and(|caused| caused.iter().any(|id| running.contains(id)));
        if !live {
            holds.remove(agent_id);
        }
        live
    }

    /// Mark a `session/prompt` turn open until the guard drops (or closes
    /// atomically when its handoff queue drains). A concurrent-prompt steer
    /// needs one: only an open prompt turn awaits handoffs and owns the
    /// revocable cancel fence + shared activity tracker.
    pub(crate) fn begin_prompt_turn<'a>(
        &'a self,
        agent_id: &AgentId,
        turn_id: Option<&str>,
        activity: ActivityTracker,
    ) -> PromptTurnGuard<'a> {
        let token = self.next_generation.fetch_add(1, Ordering::Relaxed) + 1;
        let state = PromptTurnState {
            token,
            turn_id: turn_id.map(str::to_owned),
            cancel_fence: Arc::new(AtomicBool::new(false)),
            activity,
            handoffs: VecDeque::new(),
        };
        let previous = self
            .prompt_turns
            .lock()
            .unwrap()
            .insert(agent_id.clone(), state);
        if let Some(previous) = previous {
            previous.cancel_fence.store(true, Ordering::SeqCst);
        }
        PromptTurnGuard {
            registry: self,
            agent_id: agent_id.clone(),
            token,
        }
    }

    /// Take split requests for the prompt turn `guard` marks, until it drops.
    pub(crate) fn accept_splits(
        &self,
        guard: &PromptTurnGuard<'_>,
    ) -> mpsc::UnboundedReceiver<SplitRequest> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.splits
            .lock()
            .unwrap()
            .insert(guard.agent_id.clone(), (guard.token, tx));
        rx
    }

    /// Ask the open prompt turn to persist its output so far. `None` when no
    /// prompt turn takes splits.
    pub(crate) fn request_split(&self, agent_id: &AgentId) -> Option<oneshot::Receiver<bool>> {
        let splits = self.splits.lock().unwrap();
        let (_, tx) = splits.get(agent_id)?;
        let (reply, done) = oneshot::channel();
        tx.send(reply).ok()?;
        Some(done)
    }

    /// The open `session/prompt` turn, if any and not yet fenced for cancel.
    pub(crate) fn prompt_turn(&self, agent_id: &AgentId) -> Option<OpenPromptTurn> {
        self.prompt_turns
            .lock()
            .unwrap()
            .get(agent_id)
            .filter(|state| !state.cancel_fence.load(Ordering::SeqCst))
            .map(|state| OpenPromptTurn {
                turn_id: state.turn_id.clone(),
            })
    }
}

/// An open `session/prompt` turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OpenPromptTurn {
    /// The turn correlation id, when the caller gave one.
    pub(crate) turn_id: Option<String>,
}

/// Closes the prompt-turn mark, revokes its cancel fence, and drops handoffs
/// nobody will await.
pub(crate) struct PromptTurnGuard<'a> {
    registry: &'a AgentSteer,
    agent_id: AgentId,
    token: u64,
}

impl PromptTurnGuard<'_> {
    /// Pop the oldest pending concurrent-prompt handoff, or atomically close
    /// this prompt turn (revoking its cancel fence and clearing its split
    /// channel) when no handoff is queued.
    pub(crate) fn take_handoff_or_close(&self) -> Option<oneshot::Receiver<HandoffResult>> {
        let mut turns = self.registry.prompt_turns.lock().unwrap();
        let state = turns.get_mut(&self.agent_id)?;
        if state.token != self.token {
            return None;
        }
        if let Some(next) = state.handoffs.pop_front() {
            return Some(next);
        }
        state.cancel_fence.store(true, Ordering::SeqCst);
        turns.remove(&self.agent_id);
        drop(turns);
        let mut splits = self.registry.splits.lock().unwrap();
        if splits
            .get(&self.agent_id)
            .is_some_and(|(t, _)| *t == self.token)
        {
            splits.remove(&self.agent_id);
        }
        None
    }
}

impl Drop for PromptTurnGuard<'_> {
    fn drop(&mut self) {
        let mut turns = self.registry.prompt_turns.lock().unwrap();
        if turns
            .get(&self.agent_id)
            .is_some_and(|state| state.token == self.token)
        {
            if let Some(state) = turns.remove(&self.agent_id) {
                state.cancel_fence.store(true, Ordering::SeqCst);
            }
        }
        drop(turns);
        let mut splits = self.registry.splits.lock().unwrap();
        if splits
            .get(&self.agent_id)
            .is_some_and(|(t, _)| *t == self.token)
        {
            splits.remove(&self.agent_id);
        }
    }
}

/// Held by the live agent handle: clears the route and publishes
/// `agent:updated { steerable: false }` when the provider process goes away.
pub(crate) struct SteerLease {
    services: crate::Services,
    registry: Arc<AgentSteer>,
    agent_id: AgentId,
    workspace_id: WorkspaceId,
    generation: u64,
}

impl SteerLease {
    pub(crate) fn new(
        services: crate::Services,
        registry: Arc<AgentSteer>,
        agent_id: AgentId,
        workspace_id: WorkspaceId,
        generation: u64,
    ) -> Self {
        Self {
            services,
            registry,
            agent_id,
            workspace_id,
            generation,
        }
    }
}

impl Drop for SteerLease {
    fn drop(&mut self) {
        if !self.registry.clear(&self.agent_id, self.generation) {
            return;
        }
        // `spawn_daemon` needs a runtime; a drop outside one has no client
        // to tell.
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let services = self.services.clone();
        let (agent_id, workspace_id) = (self.agent_id.clone(), self.workspace_id.clone());
        // Daemon work: the provider process stopped, no request caused it.
        intent_core::spawn_daemon(async move {
            services
                .publish_steerable_changed(&workspace_id, &agent_id)
                .await;
        });
    }
}

impl crate::Services {
    /// The process-local steer registry.
    pub(crate) fn agent_steer(&self) -> &Arc<AgentSteer> {
        &self.agent_steer
    }

    /// After a prompt resolves, await each pending concurrent-prompt steer in
    /// order; the last result is the turn's result. When no handoff remains on
    /// an `Ok` result, `steer_turn` closes atomically so late steers cannot
    /// arm on a finishing turn. An error result ends the chain (the turn's
    /// ordinary error handling takes it).
    pub(crate) async fn follow_steer_handoffs(
        &self,
        agent_id: &AgentId,
        steer_turn: &PromptTurnGuard<'_>,
        mut result: HandoffResult,
    ) -> HandoffResult {
        while result.is_ok() {
            let Some(next) = steer_turn.take_handoff_or_close() else {
                break;
            };
            tracing::debug!(agent = %agent_id, "steer handoff: the turn continues on the steering prompt");
            result = next.await.unwrap_or_else(|_| {
                Err(intent_acp::AcpError::Transport(
                    "steering prompt ended without a result".into(),
                ))
            });
        }
        result
    }

    /// Split the running prompt turn's assistant row before a steer is
    /// delivered, so the steered user row lands between the output before it
    /// and the output after it. Returns once the turn persisted its output so
    /// far, or at once when no prompt turn takes splits.
    pub(crate) async fn split_turn_for_steer(&self, agent_id: &AgentId) {
        let Some(done) = self.agent_steer.request_split(agent_id) else {
            return;
        };
        match tokio::time::timeout(SPLIT_WAIT, done).await {
            Ok(Ok(true)) => {}
            Ok(_) => {
                tracing::debug!(agent = %agent_id, "steer: the running turn did not split; the steered row precedes its reply");
            }
            Err(_) => {
                tracing::warn!(agent = %agent_id, "steer: the running turn did not split in time; the steered row precedes its reply");
            }
        }
    }

    /// Whether a background task a steer caused still runs for `agent_id`
    /// (see [`AgentSteer::holds_turn`]).
    pub(crate) fn steer_holds_turn(&self, agent_id: &AgentId) -> bool {
        let running = self.agent_workers().running_worker_ids(agent_id);
        self.agent_steer.holds_turn(agent_id, running)
    }

    /// Publish the agent's current `steerable` value as `agent:updated`.
    /// The value is read from the registry under the publication lock, never
    /// passed in: a stale clean-up that runs after a newer route was
    /// installed then publishes `true`, and no older value can follow a
    /// newer one.
    pub(crate) async fn publish_steerable_changed(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
    ) {
        let _ordered = self.agent_steer.publish.lock().await;
        let steerable = self.agent_steer.steerable(agent_id);
        self.invalidate_agent_list_cache(workspace_id);
        self.publish_agent_mutation_event(
            workspace_id,
            agent_id,
            intent_core::events::AGENT_UPDATED,
            json!({ "agentId": agent_id.0, "steerable": steerable }),
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn agent() -> AgentId {
        AgentId("a1".into())
    }

    #[test]
    fn set_and_clear_track_generations() {
        let reg = AgentSteer::default();
        let (g1, changed) = reg.set(&agent(), Some(SteerMethod::Steering));
        assert!(changed);
        assert!(reg.steerable(&agent()));
        let (g2, changed) = reg.set(&agent(), Some(SteerMethod::Steering));
        assert!(!changed);
        // The old process's lease must not clear the new route.
        assert!(!reg.clear(&agent(), g1));
        assert!(reg.steerable(&agent()));
        assert!(reg.clear(&agent(), g2));
        assert!(!reg.steerable(&agent()));
        let (_, changed) = reg.set(&agent(), None);
        assert!(!changed);
    }

    #[test]
    fn prompt_turn_guard_clears_its_own_mark_and_revokes_fence() {
        let reg = AgentSteer::default();
        let fence = {
            let _g = reg.begin_prompt_turn(
                &agent(),
                Some("t1"),
                intent_acp::session::ActivityTracker::new(),
            );
            assert_eq!(
                reg.prompt_turn(&agent()).and_then(|t| t.turn_id),
                Some("t1".into())
            );
            let armed = reg.arm_handoff(&agent()).expect("open turn arms handoff");
            assert!(!armed.cancel_fence.load(Ordering::SeqCst));
            armed.cancel_fence
        };
        assert!(
            fence.load(Ordering::SeqCst),
            "dropping the prompt turn guard revokes its cancel fence"
        );
        assert!(reg.prompt_turn(&agent()).is_none());
        assert!(reg.arm_handoff(&agent()).is_none());
    }

    #[tokio::test]
    async fn split_requests_reach_only_the_open_prompt_turn() {
        let reg = AgentSteer::default();
        assert!(reg.request_split(&agent()).is_none());
        let turn = reg.begin_prompt_turn(
            &agent(),
            Some("t1"),
            intent_acp::session::ActivityTracker::new(),
        );
        let mut rx = reg.accept_splits(&turn);
        let done = reg.request_split(&agent()).expect("open turn takes splits");
        rx.recv().await.expect("request").send(true).unwrap();
        assert!(done.await.expect("answered"));
        drop(turn);
        assert!(reg.request_split(&agent()).is_none());
    }

    #[test]
    fn steer_hold_keeps_only_tasks_the_steer_caused() {
        let reg = AgentSteer::default();
        let ids = |v: &[&str]| v.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();
        // No steer: a running dev server never holds a turn.
        assert!(!reg.holds_turn(&agent(), ids(&["dev-server"])));
        let turn = reg.begin_prompt_turn(
            &agent(),
            Some("t1"),
            intent_acp::session::ActivityTracker::new(),
        );
        reg.mark_steered(&agent(), ids(&["dev-server"]));
        // While the steered prompt runs, the prompt owns the turn.
        assert!(!reg.holds_turn(&agent(), ids(&["dev-server", "bg-2"])));
        drop(turn);
        assert!(reg.holds_turn(&agent(), ids(&["dev-server", "bg-2"])));
        // A task started later is not attributed to the steer.
        assert!(reg.holds_turn(&agent(), ids(&["dev-server", "bg-2", "bg-3"])));
        assert!(!reg.holds_turn(&agent(), ids(&["dev-server", "bg-3"])));
        // The hold is gone once its task ended.
        assert!(!reg.holds_turn(&agent(), ids(&["dev-server", "bg-2"])));
    }

    #[test]
    fn steer_without_a_new_task_holds_nothing() {
        let reg = AgentSteer::default();
        reg.mark_steered(&agent(), vec!["dev-server".into()]);
        assert!(!reg.holds_turn(&agent(), vec!["dev-server".into()]));
        assert!(!reg.holds_turn(&agent(), vec!["dev-server".into(), "bg-9".into()]));
    }

    #[test]
    fn handoffs_are_fifo_and_respect_cancel_fence_and_atomic_close() {
        let reg = AgentSteer::default();
        // Idle: cannot arm a handoff.
        assert!(reg.arm_handoff(&agent()).is_none());

        let turn = reg.begin_prompt_turn(
            &agent(),
            Some("t1"),
            intent_acp::session::ActivityTracker::new(),
        );
        let _splits = reg.accept_splits(&turn);
        let armed1 = reg.arm_handoff(&agent()).expect("handoff 1");
        let armed2 = reg.arm_handoff(&agent()).expect("handoff 2");
        assert!(Arc::ptr_eq(&armed1.cancel_fence, &armed2.cancel_fence));
        assert!(!armed1.cancel_fence.load(Ordering::SeqCst));

        let mut rx1 = turn.take_handoff_or_close().expect("pop 1");
        let mut rx2 = turn.take_handoff_or_close().expect("pop 2");
        assert!(reg.prompt_turn(&agent()).is_some());

        drop(armed2.sender);
        assert!(rx2.try_recv().is_err());
        armed1
            .sender
            .send(Err(intent_acp::AcpError::Transport("x".into())))
            .ok()
            .unwrap();
        assert!(rx1.try_recv().unwrap().is_err());

        // Revoking the cancel fence flips the shared atomic and blocks new arms.
        reg.revoke_cancel_fence(&agent());
        assert!(armed1.cancel_fence.load(Ordering::SeqCst));
        assert!(reg.prompt_turn(&agent()).is_none());
        assert!(reg.arm_handoff(&agent()).is_none());

        // Queue empty: take_handoff_or_close atomically closes the turn and its split channel.
        assert!(turn.take_handoff_or_close().is_none());
        assert!(reg.request_split(&agent()).is_none());
        assert!(reg.arm_handoff(&agent()).is_none());
    }
}
